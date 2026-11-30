#!/usr/bin/env bash
# =============================================================================
# QRelay 离线安装脚本（麒麟 V10 ARM64 部署包）—— 在解包目录内以 root 执行
#
#   bash install.sh              安装 + 设为开机自启 + 启动 + 自动冒烟
#   bash install.sh --no-start   只安装（改完配置再手动启动）
#
# 目录约定：
#   程序   /opt/qrelay/bin/{qrelay,qrelay-cli,qrelay-tui}
#   配置   /etc/qrelay/config.yaml        （已存在则不覆盖——升级安全）
#   数据   /var/lib/qrelay/data
#   服务   systemd  qrelay.service        （日志走 journald）
# 可用环境变量覆盖：QRELAY_BIN / QRELAY_CONF / QRELAY_DATA
# 升级：新包解压后再跑一遍本脚本即可（旧二进制自动留 .bak.<时间戳> 备份）。
# =============================================================================
set -euo pipefail

HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
START=1
[ "${1:-}" = "--no-start" ] && START=0

BIN=${QRELAY_BIN:-/opt/qrelay/bin}
CONF_DIR=${QRELAY_CONF:-/etc/qrelay}
DATA_DIR=${QRELAY_DATA:-/var/lib/qrelay/data}
UNIT=/etc/systemd/system/qrelay.service

say() { printf '\n==> %s\n' "$*"; }
die() { echo "!! $*" >&2; exit 1; }

# ---------------------------------------------------------------------------
say "0/6 环境检查"
# 本包是 aarch64 全静态产物（musl）：不依赖系统 glibc，与内核页大小（4K/64K）无关
[ "$(uname -m)" = "aarch64" ] || die "本包为 ARM64（aarch64）产物，当前架构：$(uname -m)"
[ "$(id -u)" = 0 ] || die "请以 root 执行"
command -v systemctl >/dev/null || die "未检测到 systemd，无法安装服务"
for f in "$HERE"/bin/qrelay "$HERE"/bin/qrelay-cli; do
    [ -x "$f" ] || chmod +x "$f"
done
"$HERE/bin/qrelay" --version >/dev/null 2>&1 || die "bin/qrelay 无法在本机运行（$("$HERE/bin/qrelay" --version 2>&1 | tail -1)）"
echo "系统: $(. /etc/os-release 2>/dev/null && echo "$PRETTY_NAME") / 内核 $(uname -r) / 页大小 $(getconf PAGE_SIZE) / $(nproc) 核 / $(free -g | awk 'NR==2{print $2}')G 内存"
echo "QRelay: $("$HERE/bin/qrelay" --version 2>&1 | tail -1)"

# ---------------------------------------------------------------------------
say "1/6 用户与目录"
id qrelay >/dev/null 2>&1 || useradd -r -s /sbin/nologin qrelay
mkdir -p "$BIN" "$CONF_DIR" "$DATA_DIR" /var/log/qrelay

# ---------------------------------------------------------------------------
say "2/6 安装程序 → $BIN"
for f in "$HERE"/bin/*; do
    n=$(basename "$f")
    if [ -f "$BIN/$n" ]; then
        cp -f "$BIN/$n" "$BIN/$n.bak.$(date +%Y%m%d-%H%M%S)"
    fi
    install -m 755 "$f" "$BIN/$n"
done
chown -R root:root "$BIN"
# 便捷入口：任意目录可直接敲 qrelay-cli / qrelay-tui（覆盖旧链接）
ln -sf "$BIN/qrelay-cli" /usr/local/bin/qrelay-cli
ln -sf "$BIN/qrelay-tui" /usr/local/bin/qrelay-tui
ls -la "$BIN"

# ---------------------------------------------------------------------------
say "3/6 安装配置 → $CONF_DIR/config.yaml"
if [ -f "$CONF_DIR/config.yaml" ]; then
    echo "配置已存在，保持不变（升级不覆盖生产配置）。新模板见：$HERE/config/qrelay.yaml"
else
    install -m 600 -o qrelay -g qrelay "$HERE/config/qrelay.yaml" "$CONF_DIR/config.yaml"
    echo "已安装性能预设配置。部署前请核对："
    echo "    - server.bind_address        监听地址/端口（默认 0.0.0.0:15367）"
    echo "    - storage.data_dir           数据目录（默认 $DATA_DIR，建议独立数据盘）"
    echo "    - retention                  保留策略（默认 7 天 / 每分区 50GB）"
    echo "    - auth                       认证（默认未启用；生产建议开启，见配置文件注释）"
fi

# ---------------------------------------------------------------------------
say "4/6 安装 systemd 服务"
install -m 644 "$HERE/systemd/qrelay.service" "$UNIT"
if command -v getenforce >/dev/null 2>&1 && [ "$(getenforce)" = "Enforcing" ]; then
    restorecon -rv "$BIN" "$CONF_DIR" "$(dirname "$DATA_DIR")" /var/log/qrelay >/dev/null 2>&1 || true
    echo "SELinux Enforcing：已恢复安全上下文"
fi
chown -R qrelay:qrelay "$(dirname "$DATA_DIR")"
systemctl daemon-reload
systemctl enable qrelay >/dev/null 2>&1 && echo "已设为开机自启"

# ---------------------------------------------------------------------------
if [ "$START" = 0 ]; then
    say "完成（未启动）"
    echo "确认配置后启动： systemctl start qrelay && bash $HERE/checks/smoke-test.sh"
    exit 0
fi

say "5/6 启动服务"
systemctl restart qrelay
sleep 2
systemctl is-active qrelay >/dev/null || {
    echo "!! 服务未进入运行状态，最近日志："
    journalctl -u qrelay -n 30 --no-pager
    exit 1
}
systemctl --no-pager status qrelay | sed -n '1,4p'

# ---------------------------------------------------------------------------
say "6/6 冒烟测试（建题 → 生产 → 回读 → 位点）"
if bash "$HERE/checks/smoke-test.sh"; then
    say "部署完成"
else
    echo "!! 冒烟未通过，请查看：journalctl -u qrelay -n 100 --no-pager"
    exit 1
fi

PORT=$(ss -tln 2>/dev/null | awk '$4 ~ /:15367$/ {print $4}' | head -1)
cat <<EOF

程序 $BIN | 配置 $CONF_DIR/config.yaml | 数据 $DATA_DIR
端口与防火墙：服务监听 ${PORT:-0.0.0.0:15367（未探测到，若改过端口以此为准）}
  如启用了 firewalld 且需远程访问：
    firewall-cmd --permanent --add-port=15367/tcp && firewall-cmd --reload
常用命令：
  状态 / 日志跟随   systemctl status qrelay | journalctl -u qrelay -f
  启动 / 停止 / 重启  systemctl start|stop|restart qrelay     （停止 = 优雅关停，回收连接并落盘）
  热重载日志级别与 token   kill -HUP \$(systemctl show -p MainPID --value qrelay)
  指标              curl http://127.0.0.1:16369/metrics
完整说明见 $HERE/README-DEPLOY.md
EOF
