#!/usr/bin/env bash
# =============================================================================
# QRelay 部署冒烟测试 —— 验证服务端在本机可正常收发、位点正确
#
#   bash smoke-test.sh [服务端地址]      地址缺省 127.0.0.1:15367
#   服务端启用了认证时：QRELAY_TOKEN=<运维 token> bash smoke-test.sh
#   （qrelay-cli 自动读取环境变量 QRELAY_TOKEN）
#
# 流程：建 4 分区测试题 → 生产 40 条（其中 8 条用 acks=2 落盘确认）→ 查水位
#       → 新消费组从头回读 → 核对条数 → 查消费组位点。
# 通过标准：回读条数 = 生产条数（40）；各分区最后一条的 offset 之和 = 36
#           （offset 从 0 起，4 个分区各 10 条 → 每分区最后一条 offset = 9）。
# 会留下一个名为 smoke-<时间戳> 的小 topic（约 40 条，可忽略；无删除 topic 的
# 命令，随保留策略自动清理，或把 retention.max_age_ms 临时调小清掉）。
# =============================================================================
set -euo pipefail

ADDR=${1:-127.0.0.1:15367}
CLI=$(command -v qrelay-cli 2>/dev/null || echo /opt/qrelay/bin/qrelay-cli)
[ -x "$CLI" ] || { echo "!! 找不到 qrelay-cli（$CLI）"; exit 1; }

TOPIC="smoke-$(date +%s)-$$"
GROUP="smoke-$$"
PARTS=4
TOTAL=40

step() { printf '\n==> %s\n' "$*"; }

step "0/5 连通性：$ADDR"
"$CLI" -a "$ADDR" topic list >/dev/null || { echo "!! 连不上服务端（服务未启动？地址/端口不对？）"; exit 1; }

step "1/5 建测试题 $TOPIC（$PARTS 分区）"
"$CLI" -a "$ADDR" topic create "$TOPIC" -p "$PARTS"

step "2/5 生产 $TOTAL 条（轮转 $PARTS 个分区；前 8 条用 acks=2 落盘确认）"
for i in $(seq 1 "$TOTAL"); do
    p=$((i % PARTS))
    if [ "$i" -le 8 ]; then
        "$CLI" -a "$ADDR" produce "$TOPIC" -p "$p" --key "k$i" --value "{\"seq\":$i,\"ack\":\"durable\"}" --acks 2 >/dev/null             || { echo "!! 生产第 $i 条失败（acks=2）"; exit 1; }
    else
        "$CLI" -a "$ADDR" produce "$TOPIC" -p "$p" --key "k$i" --value "{\"seq\":$i}" >/dev/null             || { echo "!! 生产第 $i 条失败"; exit 1; }
    fi
done
echo "已生产 $TOTAL 条"

step "3/5 各分区水位"
INFO=$("$CLI" -a "$ADDR" topic info "$TOPIC")
echo "$INFO"
LATEST=$(echo "$INFO" | grep -oE 'offset [0-9]+' | awk '{s+=$2} END{print s+0}')
EXPECT=$((TOTAL - PARTS))
[ "$LATEST" -eq "$EXPECT" ] || { echo "!! 各分区最后 offset 之和 $LATEST ≠ $EXPECT"; exit 1; }
echo "各分区最后 offset 之和: $LATEST（期望 $EXPECT）"

step "4/5 新消费组从头回读"
OUT=$("$CLI" -a "$ADDR" consume "$TOPIC" -g "$GROUP" --from-beginning --max "$TOTAL")
GOT=$(echo "$OUT" | grep -c '^\[partition=' || :)
echo "回读条数: $GOT（$(echo "$OUT" | tail -1)）"
[ "$GOT" -eq "$TOTAL" ] || { echo "!! 回读 $GOT 条 ≠ $TOTAL"; exit 1; }
echo "$OUT" | grep -m1 '^\[partition=' | cut -c1-120

step "5/5 消费组位点（回读并提交后，每分区下一条应 = 10）"
GL=$("$CLI" -a "$ADDR" group list "$TOPIC")
echo "$GL" | grep -E 'GROUP|^-'
echo "$GL" | grep -F "$GROUP" || { echo "!! 未找到消费组 $GROUP"; exit 1; }

# 可选：指标端点（配置了 metrics 段时）
if command -v curl >/dev/null 2>&1 && curl -s -m 2 http://127.0.0.1:16369/metrics 2>/dev/null | grep -q qrelay_build_info; then
    echo
    echo "指标端点正常：$(curl -s -m 2 http://127.0.0.1:16369/metrics | grep '^qrelay_build_info')"
fi

echo
echo "PASS：服务端收发、落盘确认、位点均正常（测试题 $TOPIC）"
