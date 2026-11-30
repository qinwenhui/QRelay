#!/usr/bin/env bash
# =============================================================================
# QRelay aarch64-musl 交叉构建（在 WSL / Linux 构建机上执行）
#
#   bash deploy/build-aarch64-musl-wsl.sh <版本> [源码包] [输出 bin 目录]
#   例：bash deploy/build-aarch64-musl-wsl.sh 1.0.0
#
# 前置（首次）：rustup（stable）+ musl.cc 的 aarch64-linux-musl-cross 工具链
# （脚本自动下载到 ~/toolchains/）。产物为全静态，不依赖目标机 glibc，与
# 内核页大小无关——glibc 低于 2.30 的 ARM64 系统（如部分国产发行版）只能用
# 这个，aarch64-gnu 动态产物覆盖不到。
#
# 源码包：dist/qrelay-<版本>-src.tar.gz（`git archive --format=tar.gz
# -o dist/qrelay-<版本>-src.tar.gz v<版本>`）；缺省取仓库目录下的
# dist/qrelay-<版本>-src.tar.gz，可用第 2 个参数覆盖。输出缺省
# dist/qrelay-<版本>/aarch64-musl/bin/{qrelay,qrelay-cli,qrelay-tui}（相对仓库目录）。
# 组部署包：deploy/build-bundle-kylin-arm64.sh。
#
# 在 WSL 里访问 Windows 盘用 /mnt/<盘符>/... 路径；若从 Windows 的 Git Bash
# 调用 wsl.exe，需设 MSYS_NO_PATHCONV=1（否则路径参数会被转换规则搅坏）。
# =============================================================================
set -euo pipefail

ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
set -euo pipefail

VER=${1:?用法: build-aarch64-musl-wsl.sh <版本> [源码包] [输出 bin 目录]}
SRC=${2:-$ROOT/dist/qrelay-$VER-src.tar.gz}
OUT=${3:-$ROOT/dist/qrelay-$VER/aarch64-musl/bin}
TC="$HOME/toolchains/aarch64-linux-musl-cross"
WORK="$HOME/build-qrelay-aarch64"

echo "== start $(date +%T) =="
[ -f "$SRC" ] || { echo "!! 找不到源码包 $SRC"; exit 1; }
. "$HOME/.cargo/env"
rustup target add aarch64-unknown-linux-musl 2>&1 | tail -1
mkdir -p "$HOME/toolchains"
if [ ! -x "$TC/bin/aarch64-linux-musl-gcc" ]; then
    (cd "$HOME/toolchains" && curl -sSL -o atc.tgz https://musl.cc/aarch64-linux-musl-cross.tgz \
        && tar xzf atc.tgz && rm -f atc.tgz)
fi
"$TC/bin/aarch64-linux-musl-gcc" --version | head -1

rm -rf "$WORK" && mkdir -p "$WORK"
tar xzf "$SRC" -C "$WORK"
cd "$WORK"
find . -type f \( -name '*.rs' -o -name '*.toml' -o -name '*.lock' -o -name '*.sh' \) -exec sed -i 's/\r$//' {} +
export CC_aarch64_unknown_linux_musl="$TC/bin/aarch64-linux-musl-gcc"
export AR_aarch64_unknown_linux_musl="$TC/bin/aarch64-linux-musl-ar"
# ⚠ 最终链接 LINKER 必须显式指定：不设回退宿主 cc → x86 ld 不认识 ARM 的
#   --fix-cortex-a53-843419
export CARGO_TARGET_AARCH64_UNKNOWN_LINUX_MUSL_LINKER="$TC/bin/aarch64-linux-musl-gcc"

echo "== server =="; cargo build --release --target aarch64-unknown-linux-musl 2>&1 | tail -1
echo "== cli ==";   (cd cli && cargo build --release --target aarch64-unknown-linux-musl 2>&1 | tail -1)
echo "== tui ==";   (cd tui && cargo build --release --target aarch64-unknown-linux-musl 2>&1 | tail -1)

mkdir -p "$OUT"
cp -f target/aarch64-unknown-linux-musl/release/qrelay \
      cli/target/aarch64-unknown-linux-musl/release/qrelay-cli \
      tui/target/aarch64-unknown-linux-musl/release/qrelay-tui "$OUT/"

echo "== verify =="
for f in "$OUT"/*; do
    # readelf 的架构描述随 binutils 版本不同：老版本 "ARM aarch64"，新版本 "AArch64"
    readelf -h "$f" | grep -qiE 'Machine:.*(ARM aarch64|AArch64)' || { echo "!! $f 不是 aarch64"; exit 1; }
    [ "$(readelf -ld "$f" | grep -cE '(INTERP|NEEDED)')" = 0 ] || { echo "!! $f 不是静态链接"; exit 1; }
done
echo "产物自检通过：aarch64 全静态"
md5sum "$OUT"/*
rm -rf "$WORK"
echo "== done $(date +%T) =="
