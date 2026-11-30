#!/usr/bin/env bash
# QRelay 离线一键安装（目标机 root 执行）
# 用法：bash install-offline.sh <发行包目录或 qrelay-<ver>-<目标>.tar.gz> [平台目录名]
#   平台目录名 ∈ x86_64-gnu | x86_64-musl | aarch64-gnu | aarch64-musl | armv7-musl（传 tar.gz 时自动探测架构）
# 详见 docs/08-deployment-guide.md §3
set -euo pipefail

SRC=${1:?用法: bash install-offline.sh <tar.gz 或 解包目录> [x86_64-gnu|x86_64-musl|aarch64-gnu|aarch64-musl|armv7-musl]}
ARCH=${2:-}

WORK=$(mktemp -d)
if [ -d "$SRC" ]; then
  ROOT=$SRC
else
  tar xzf "$SRC" -C "$WORK"
  ROOT=$(find "$WORK" -maxdepth 2 -type d -name 'qrelay-*' | head -1)
  [ -n "$ROOT" ] || { echo "!! 包里找不到 qrelay-* 目录"; exit 1; }
fi

# 平台自动探测：按本机架构优先，包里没有则回退到包内唯一存在的平台目录
if [ -z "$ARCH" ]; then
  case $(uname -m) in
    x86_64) ARCH=x86_64-gnu ;;
    aarch64) ARCH=aarch64-gnu ;;
    armv7l|armv7ve) ARCH=armv7-musl ;;
    *) : ;;
  esac
  if [ ! -d "$ROOT/$ARCH/bin" ]; then
    ARCH=""
    for d in "$ROOT"/*/; do
      case $(basename "$d") in x86_64-gnu|x86_64-musl|aarch64-gnu|aarch64-musl|armv7-musl) ARCH=$(basename "$d"); break ;; esac
    done
  fi
  [ -n "$ARCH" ] || { echo "!! 探测失败，请显式传平台目录名 [x86_64-gnu|x86_64-musl|aarch64-gnu|aarch64-musl|armv7-musl]"; exit 1; }
fi
[ -x "$ROOT/$ARCH/bin/qrelay" ] || { echo "!! $ROOT/$ARCH/bin/qrelay 不存在"; exit 1; }
echo "==> 使用平台产物: $ARCH"

BIN=${QRELAY_BIN:-/opt/qrelay/bin}
CONF_DIR=${QRELAY_CONF:-/etc/qrelay}
DATA_DIR=${QRELAY_DATA:-/var/lib/qrelay}

# 1) 用户与目录
id qrelay >/dev/null 2>&1 || useradd -r -s /sbin/nologin qrelay
mkdir -p "$BIN" "$CONF_DIR" "$DATA_DIR" /var/log/qrelay

# 2) 二进制（先备份在跑版本，原子替换）
for f in "$ROOT/$ARCH/bin/"*; do
  n=$(basename "$f")
  [ -f "$BIN/$n" ] && cp -f "$BIN/$n" "$BIN/$n.bak.$(date +%s)" || true
  install -m 755 "$f" "$BIN/$n"
done

# 3) 配置模板（已存在则不动——升级不覆盖生产配置）
if [ ! -f "$CONF_DIR/config.yaml" ]; then
  SRC_YAML="$ROOT/config-full-example.yaml"
  [ -f "$SRC_YAML" ] || SRC_YAML=$(find "$ROOT" -maxdepth 1 -name '*example*.yaml' | head -1)
  [ -n "$SRC_YAML" ] && install -m 600 -o qrelay -g qrelay "$SRC_YAML" "$CONF_DIR/config.yaml"
fi

# 4) systemd + logrotate
if [ -f "$ROOT/qrelay.service" ]; then cp -f "$ROOT/qrelay.service" /etc/systemd/system/qrelay.service; fi
if [ -f "$ROOT/logrotate-qrelay.conf" ]; then cp -f "$ROOT/logrotate-qrelay.conf" /etc/logrotate.d/qrelay; fi
systemctl daemon-reload

# 5) 属主与 SELinux（信创/麒麟常开 SELinux）
chown -R qrelay:qrelay "$CONF_DIR" "$DATA_DIR" /var/log/qrelay
chown root:root "$BIN"/* && chmod 755 "$BIN"/*
command -v restorecon >/dev/null 2>&1 && restorecon -R "$BIN" "$CONF_DIR" /etc/systemd/system/qrelay.service || true

# 6) musl 产物自检（静态应报 not a dynamic executable）
if [[ $ARCH == *musl* ]]; then
  ldd "$BIN/qrelay" 2>&1 | grep -q "not a dynamic executable" \
    && echo "==> 静态自检通过" || echo "!! 警告：musl 产物 ldd 未报静态，请核对"
fi

echo "==> 安装完成。下一步："
echo "  1) 编辑 $CONF_DIR/config.yaml（必改：bind_address / data_dir / auth token）"
echo "  2) systemctl enable --now qrelay && journalctl -u qrelay -f"
echo "  3) 按验收清单走一遍：docs/08-deployment-guide.md §8"
