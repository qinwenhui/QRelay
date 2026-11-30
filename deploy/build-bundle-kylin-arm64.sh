#!/usr/bin/env bash
# =============================================================================
# 组装 QRelay 部署包（麒麟 V10 ARM64）—— 在 Linux 或 WSL 中执行
#
#   bash deploy/build-bundle-kylin-arm64.sh <版本> <aarch64-musl bin 目录> <输出目录>
#   例：bash deploy/build-bundle-kylin-arm64.sh 1.0.0 \
#         dist/qrelay-1.0.0/aarch64-musl/bin dist
#
# 模板来自 deploy/bundle-kylin-arm64/（README / install.sh / smoke-test.sh /
# config），systemd 单元取 deploy/qrelay.service，文档取 docs/ 的 6 篇。
# 产物：<输出目录>/qrelay-<版本>-kylin-v10-arm64.tar.gz + 同名 .md5（压缩包
# 校验）；包内另有 MD5SUMS（逐文件校验）。文本文件统一 LF。
# =============================================================================
set -euo pipefail

VER=${1:?用法: build-bundle-kylin-arm64.sh <版本> <aarch64-musl bin 目录> <输出目录>}
BINDIR=${2:?缺少 bin 目录}
OUT=${3:?缺少输出目录}
ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
TPL="$ROOT/deploy/bundle-kylin-arm64"
NAME="qrelay-$VER-kylin-v10-arm64"

for f in qrelay qrelay-cli qrelay-tui; do
    [ -f "$BINDIR/$f" ] || { echo "!! 缺少 $BINDIR/$f"; exit 1; }
done

WORK=$(mktemp -d)
trap 'rm -rf "$WORK"' EXIT
D="$WORK/$NAME"
mkdir -p "$D/bin" "$D/config" "$D/systemd" "$D/checks" "$D/docs"

cp -f "$BINDIR/qrelay" "$BINDIR/qrelay-cli" "$BINDIR/qrelay-tui" "$D/bin/"
cp -f "$TPL/README-DEPLOY.md" "$D/"
cp -f "$TPL/install.sh" "$D/"
cp -f "$TPL/checks/smoke-test.sh" "$D/checks/"
cp -f "$TPL/config/qrelay.yaml" "$D/config/"
cp -f "$ROOT/deploy/qrelay.service" "$D/systemd/"
for d in 02-protocol 03-user-guide 07-disaster-recovery 08-deployment-guide \
         09-operations-runbook 10-client-integration; do
    cp -f "$ROOT/docs/$d.md" "$D/docs/"
done

# 行尾统一 LF（Windows 工作区可能带 CRLF）；脚本可执行
find "$D" -type f \( -name '*.sh' -o -name '*.yaml' -o -name '*.service' -o -name '*.md' \) \
    -exec sed -i 's/\r$//' {} +
chmod +x "$D/install.sh" "$D/checks/smoke-test.sh" "$D/bin/"*

# 产物自检：aarch64 架构 + 全静态（无 INTERP / NEEDED）
if command -v readelf >/dev/null 2>&1; then
    for f in "$D"/bin/*; do
        # readelf 的架构描述随 binutils 版本不同：老版本 "ARM aarch64"，新版本 "AArch64"
        readelf -h "$f" | grep -qiE 'Machine:.*(ARM aarch64|AArch64)' || { echo "!! $f 不是 aarch64"; exit 1; }
        [ "$(readelf -ld "$f" | grep -cE '(INTERP|NEEDED)')" = 0 ] || { echo "!! $f 不是静态链接"; exit 1; }
    done
    echo "产物自检通过：aarch64 全静态"
fi

( cd "$D" && find . -type f ! -name MD5SUMS -exec md5sum {} + | sort -k2 > MD5SUMS )

mkdir -p "$OUT"
tar czf "$OUT/$NAME.tar.gz" -C "$WORK" "$NAME"
( cd "$OUT" && md5sum "$NAME.tar.gz" > "$NAME.tar.gz.md5" && cat "$NAME.tar.gz.md5" )
ls -la "$OUT/$NAME.tar.gz" | awk '{print "大小:", $5, "字节"}'
echo "OK: $OUT/$NAME.tar.gz"
