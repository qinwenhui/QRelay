#!/usr/bin/env bash
# QRelay 性能压测编排脚本（Linux）
#
# 职责：构建 release → 准备独立数据目录与配置 → 启动 qrelay 服务器 →
#       后台采样服务器 RSS → 运行 examples/bench 全场景矩阵 → 汇总输出。
# harness 本体见 examples/bench.rs（纯客户端，可单独对任一服务器使用）。
#
# 用法：
#   bash bench/run_bench.sh [数据目录] [端口]
#
# 环境变量：
#   BENCH_DURATION   每轮时长秒数（默认 10）
#   BENCH_ROUNDS     每配置轮数，取中位（默认 3）
#   BENCH_PARTITIONS 分区数（默认 4）
#   BENCH_SEED       预灌消息数（默认 500000）
#   BENCH_SCENARIO   场景（默认 all；见 bench --scenario）
#
# 例（固态盘上跑标准矩阵）：
#   bash bench/run_bench.sh /ssd/qrelay-bench/data 18930

set -euo pipefail
cd "$(dirname "$0")/.."

DATA_DIR=${1:-/tmp/qrelay-bench-data}
PORT=${2:-18930}
DURATION=${BENCH_DURATION:-10}
ROUNDS=${BENCH_ROUNDS:-3}
PARTITIONS=${BENCH_PARTITIONS:-4}
SEED=${BENCH_SEED:-500000}
SCENARIO=${BENCH_SCENARIO:-all}
ADDR="127.0.0.1:${PORT}"

echo "[1/6] release 构建 ..."
cargo build --release --example bench
cargo build --release

echo "[2/6] 准备数据目录: ${DATA_DIR}"
rm -rf "${DATA_DIR}"
mkdir -p "${DATA_DIR}/data"

# 压测配置：256MB segment（体验滚动）、异步刷盘 500ms、retention 放开（避免中途清理）
CONFIG="${DATA_DIR}/bench.yaml"
cat > "${CONFIG}" <<EOF
server:
  bind_address: "127.0.0.1:${PORT}"
  max_connections: 0

storage:
  data_dir: "${DATA_DIR}/data"
  segment_size: 268435456
  sync_write: false
  index_interval: 1000
  flush_interval_ms: 500
  # 压测禁用磁盘水位（v0.6 引入，缺省 90）：数据盘本身高占用（如 92%）时
  # 预灌就会被 1015 拒掉——压测脚本按"往死里写"语义放行
  disk_watermark_percent: 0

retention:
  max_age_ms: 315360000000
  max_bytes: 1099511627776

log:
  level: "warn"
EOF

echo "[3/6] 启动 qrelay (${ADDR}) ..."
./target/release/qrelay "${CONFIG}" > "${DATA_DIR}/server.log" 2>&1 &
SERVER_PID=$!
trap 'kill ${SERVER_PID} 2>/dev/null || true' EXIT

for i in $(seq 1 100); do
    if (echo > /dev/tcp/127.0.0.1/${PORT}) 2>/dev/null; then break; fi
    if ! kill -0 ${SERVER_PID} 2>/dev/null; then
        echo "服务器启动失败，日志："; cat "${DATA_DIR}/server.log"; exit 1
    fi
    sleep 0.2
done

echo "[4/6] RSS 采样器（每 2s）..."
: > "${DATA_DIR}/rss.log"
(
    while kill -0 ${SERVER_PID} 2>/dev/null; do
        ps -o rss= -p ${SERVER_PID} >> "${DATA_DIR}/rss.log" 2>/dev/null || true
        sleep 2
    done
) &
RSS_PID=$!

echo "[5/6] 压测矩阵（每轮 ${DURATION}s × ${ROUNDS} 轮）..."
RESULTS_DIR="bench/results"
mkdir -p "${RESULTS_DIR}"
CSV="${RESULTS_DIR}/$(date +%Y%m%d-%H%M%S).csv"
./target/release/examples/bench \
    --server "${ADDR}" \
    --scenario "${SCENARIO}" \
    --duration "${DURATION}" \
    --rounds "${ROUNDS}" \
    --partitions "${PARTITIONS}" \
    --seed-messages "${SEED}" \
    --csv "${CSV}"

kill ${RSS_PID} 2>/dev/null || true
kill ${SERVER_PID} 2>/dev/null || true
wait ${SERVER_PID} 2>/dev/null || true

echo "[6/6] 汇总 ..."
RSS_INITIAL=$(head -1 "${DATA_DIR}/rss.log" || echo 0)
RSS_PEAK=$(sort -n "${DATA_DIR}/rss.log" | tail -1 || echo 0)
RSS_END=$(tail -1 "${DATA_DIR}/rss.log" 2>/dev/null || echo 0)
echo "服务器内存（RSS）: 初始 $((RSS_INITIAL/1024))MB / 峰值 $((RSS_PEAK/1024))MB / 结束 $((RSS_END/1024))MB"
echo "服务器日志: ${DATA_DIR}/server.log"
echo "明细 CSV:   ${CSV}"

# 吞吐中位数一览（e2e 行只有延迟，无 rate）
echo
echo "—— 各配置吞吐中位数（msg/s）——"
awk -F, 'NR>1 && $7+0>0 {k=$2" conns="$3; if($7>m[k]) m[k]=$7} END{for(k in m) printf "%-28s %10.0f\n",k,m[k]}' "${CSV}" | sort
