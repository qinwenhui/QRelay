#!/usr/bin/env bash
# QRelay 四产物构建打包（在最低基线构建机上执行：CentOS 7.9 + devtoolset-11）
#
# 产物（dist/）：
#   x86_64-gnu    glibc 2.17 动态（≥2.17 任意 x86_64 Linux）
#   x86_64-musl   全静态（任意 x86_64 Linux，零依赖保底）
#   aarch64-gnu   glibc 2.30 动态（openEuler 22.03+/Ubuntu 20.04+ 等；ARM 性能优先；
#                 ⚠ 麒麟 V10 ARM 是 2.28，交叉 gnu 最低只能到 2.30——走 aarch64-musl 或原生构建）
#   aarch64-musl  全静态（任意 ARM Linux，零依赖保底；麒麟 V10 ARM 用这个）
#   armv7-musl    全静态 32 位 ARM（Luckfox RV1103/树莓派 Zero 等 armv7 嵌入式；
#                 RV1103 单核 A7 实测：produce-batch 3.7 万 msg/s / fetch 3.2 万，RSS 2.6MB）
#
# 依赖：rustup、devtoolset-11、musl.cc 三套 + Arm GNU 9.2-2019.12 工具链（自动下载）
# 实测记录：v0.9.1 于 CentOS 7.9 构建机（docs/08 §2.5）
set -euo pipefail
cd "$(dirname "$0")/.."

# tr -d '\r' 自防：源码包若经 CRLF 渠道而来（autocrlf archive 等），
# sed 的 "\(.*\)" 不吃引号后的 \r，VER 会带不可见 CR 污染目录/包名
VER=$(grep -m1 '^version' Cargo.toml | sed 's/^version = "\(.*\)"/\1/' | tr -d '\r')
DIST=dist/qrelay-$VER
XTC=${XTC:-$PWD/dist/toolchains/x86_64-linux-musl-cross}
ATC=${ATC:-$PWD/dist/toolchains/aarch64-linux-musl-cross}
AGTC=${AGTC:-$PWD/dist/toolchains/gcc-arm-9.2-aarch64}
mkdir -p "$DIST"

echo "== [1/6] x86_64 gnu（最低基线 glibc 2.17）=="
source /opt/rh/devtoolset-11/enable
cargo build --release
(cd cli && cargo build --release)
if [ -d tui ]; then (cd tui && cargo build --release); fi
mkdir -p "$DIST/x86_64-gnu/bin"
cp -f target/release/qrelay cli/target/release/qrelay-cli "$DIST/x86_64-gnu/bin/"
[ -f tui/target/release/qrelay-tui ] && cp -f tui/target/release/qrelay-tui "$DIST/x86_64-gnu/bin/"

echo "== [2/6] x86_64 musl 静态 =="
mkdir -p "$(dirname "$XTC")"
if [ ! -x "$XTC/bin/x86_64-linux-musl-gcc" ]; then
  curl -sSL -o /tmp/xtc.tgz https://musl.cc/x86_64-linux-musl-cross.tgz
  tar xzf /tmp/xtc.tgz -C "$(dirname "$XTC")" && rm -f /tmp/xtc.tgz
fi
export PATH="$XTC/bin:$PATH"
rustup target add x86_64-unknown-linux-musl
export CC_x86_64_unknown_linux_musl=x86_64-linux-musl-gcc \
       AR_x86_64_unknown_linux_musl=x86_64-linux-musl-ar \
       CARGO_TARGET_X86_64_UNKNOWN_LINUX_MUSL_LINKER=x86_64-linux-musl-gcc
cargo build --release --target x86_64-unknown-linux-musl
(cd cli && cargo build --release --target x86_64-unknown-linux-musl)
if [ -d tui ]; then (cd tui && cargo build --release --target x86_64-unknown-linux-musl); fi
mkdir -p "$DIST/x86_64-musl/bin"
cp -f target/x86_64-unknown-linux-musl/release/qrelay \
      cli/target/x86_64-unknown-linux-musl/release/qrelay-cli "$DIST/x86_64-musl/bin/"
[ -f tui/target/x86_64-unknown-linux-musl/release/qrelay-tui ] \
  && cp -f tui/target/x86_64-unknown-linux-musl/release/qrelay-tui "$DIST/x86_64-musl/bin/"
# 静态校验：ldd 对静态产物报 "statically linked"（musl 静态 PIE 形态，
# file 会误导性地显示 "dynamically linked"——ET_DYN 无 PT_INTERP/NEEDED）；
# glibc 静态则为 "not a dynamic executable"。两种都放行，其余中止。
# 两个坑（CentOS 7 构建机实测）：
#   ① LC_ALL=C：异架构静态产物 ldd 走 glibc 本地化消息（zh_CN 打印中文
#     "不是动态可执行文件"），英文 grep 匹配不到
#   ② ldd 对 "not a dynamic executable" 退出码是 1——set -o pipefail 会把
#     它算进管线状态，grep 命中也判失败。必须先吸收退出码再匹配文本
static_check() {
  local out
  out=$(LC_ALL=C ldd "$1" 2>&1) || true
  printf '%s' "$out" | grep -qE "statically linked|not a dynamic executable"
}
static_check "$DIST/x86_64-musl/bin/qrelay" \
  || { echo "!! x86_64-musl 产物不是静态，中止"; exit 1; }

echo "== [3/6] aarch64 gnu 动态（glibc 2.30 基线，ARM 性能优先）=="
# 交叉 gnu 产物的 glibc 基线 = 工具链 sysroot 的 glibc（v0.9.1 实测）：
#   Arm GNU 9.2-2019.12 → 产物 2.30（官方交叉工具链可达的最低基线）
#   Arm GNU 10.3-2021.07 → 产物 2.33；12.x/13.x → 2.36+
# 故选 9.2；麒麟 V10 ARM（2.28）交叉 gnu 覆盖不到——用 aarch64-musl 或原生构建
# curl 加 -k：CentOS 7 老 CA bundle 验不过 developer.arm.com 证书（实测踩坑）
if [ ! -x "$AGTC/bin/aarch64-none-linux-gnu-gcc" ]; then
  curl -sSLk -o /tmp/agtc.tar.xz https://developer.arm.com/-/media/Files/downloads/gnu-a/9.2-2019.12/binrel/gcc-arm-9.2-2019.12-x86_64-aarch64-none-linux-gnu.tar.xz
  mkdir -p "$AGTC" && tar xJf /tmp/agtc.tar.xz -C "$AGTC" --strip-components=1 && rm -f /tmp/agtc.tar.xz
fi
export PATH="$AGTC/bin:$PATH"
rustup target add aarch64-unknown-linux-gnu
export CC_aarch64_unknown_linux_gnu=aarch64-none-linux-gnu-gcc \
       AR_aarch64_unknown_linux_gnu=aarch64-none-linux-gnu-ar \
       CARGO_TARGET_AARCH64_UNKNOWN_LINUX_GNU_LINKER=aarch64-none-linux-gnu-gcc
cargo build --release --target aarch64-unknown-linux-gnu
(cd cli && cargo build --release --target aarch64-unknown-linux-gnu)
if [ -d tui ]; then (cd tui && cargo build --release --target aarch64-unknown-linux-gnu); fi
mkdir -p "$DIST/aarch64-gnu/bin"
cp -f target/aarch64-unknown-linux-gnu/release/qrelay \
      cli/target/aarch64-unknown-linux-gnu/release/qrelay-cli "$DIST/aarch64-gnu/bin/"
[ -f tui/target/aarch64-unknown-linux-gnu/release/qrelay-tui ] \
  && cp -f tui/target/aarch64-unknown-linux-gnu/release/qrelay-tui "$DIST/aarch64-gnu/bin/"
# glibc 基线校验：产物 GLIBC 符号需求最高版本必须 ≤ 2.30（9.2 工具链实测即 2.30；
# 出现更高说明工具链被换新了——基线上移会让 openEuler 等目标机跑不起来）
GLIBC_MAX=$("$AGTC/bin/aarch64-none-linux-gnu-readelf" --version-info \
  "$DIST/aarch64-gnu/bin/qrelay" | grep -oE 'GLIBC_[0-9.]+' | sort -uV | tail -1)
echo "  产物 glibc 需求最高版本: $GLIBC_MAX"
case $GLIBC_MAX in
  GLIBC_2.1[0-9]|GLIBC_2.2[0-9]|GLIBC_2.30|GLIBC_2.[0-9]|GLIBC_[0-9]) : ;;
  *) echo "!! glibc 基线超 2.30（$GLIBC_MAX），中止（检查工具链版本）"; exit 1 ;;
esac
file "$DIST/aarch64-gnu/bin/qrelay" | grep -q "ARM aarch64" \
  || { echo "!! aarch64-gnu 产物架构不对，中止"; exit 1; }

echo "== [4/6] aarch64 musl 静态（交叉，零依赖保底）=="
if [ ! -x "$ATC/bin/aarch64-linux-musl-gcc" ]; then
  curl -sSL -o /tmp/atc.tgz https://musl.cc/aarch64-linux-musl-cross.tgz
  tar xzf /tmp/atc.tgz -C "$(dirname "$ATC")" && rm -f /tmp/atc.tgz
fi
export PATH="$ATC/bin:$PATH"
rustup target add aarch64-unknown-linux-musl
export CC_aarch64_unknown_linux_musl=aarch64-linux-musl-gcc \
       AR_aarch64_unknown_linux_musl=aarch64-linux-musl-ar \
       CARGO_TARGET_AARCH64_UNKNOWN_LINUX_MUSL_LINKER=aarch64-linux-musl-gcc
# ⚠ 最终链接 LINKER 必须显式指定：不设回退宿主 cc → x86 ld 不认识
#   ARM 的 --fix-cortex-a53-843419（v0.9.1 CentOS 7 实测踩坑）
cargo build --release --target aarch64-unknown-linux-musl
(cd cli && cargo build --release --target aarch64-unknown-linux-musl)
if [ -d tui ]; then (cd tui && cargo build --release --target aarch64-unknown-linux-musl); fi
mkdir -p "$DIST/aarch64-musl/bin"
cp -f target/aarch64-unknown-linux-musl/release/qrelay \
      cli/target/aarch64-unknown-linux-musl/release/qrelay-cli "$DIST/aarch64-musl/bin/"
[ -f tui/target/aarch64-unknown-linux-musl/release/qrelay-tui ] \
  && cp -f tui/target/aarch64-unknown-linux-musl/release/qrelay-tui "$DIST/aarch64-musl/bin/"
file "$DIST/aarch64-musl/bin/qrelay" | grep -q "ARM aarch64" \
  || { echo "!! aarch64 产物架构不对，中止"; exit 1; }

echo "== [5/6] armv7 musl 静态（32 位 ARM 嵌入式：Luckfox RV1103 等）=="
MTC=${MTC:-$PWD/dist/toolchains/arm-linux-musleabihf-cross}
if [ ! -x "$MTC/bin/arm-linux-musleabihf-gcc" ]; then
  curl -sSL -o /tmp/mtc.tgz https://musl.cc/arm-linux-musleabihf-cross.tgz
  tar xzf /tmp/mtc.tgz -C "$(dirname "$MTC")" && rm -f /tmp/mtc.tgz
fi
export PATH="$MTC/bin:$PATH"
rustup target add armv7-unknown-linux-musleabihf
export CC_armv7_unknown_linux_musleabihf=arm-linux-musleabihf-gcc \
       AR_armv7_unknown_linux_musleabihf=arm-linux-musleabihf-ar \
       CARGO_TARGET_ARMV7_UNKNOWN_LINUX_MUSLEABIHF_LINKER=arm-linux-musleabihf-gcc
cargo build --release --target armv7-unknown-linux-musleabihf
(cd cli && cargo build --release --target armv7-unknown-linux-musleabihf)
if [ -d tui ]; then (cd tui && cargo build --release --target armv7-unknown-linux-musleabihf); fi
mkdir -p "$DIST/armv7-musl/bin"
cp -f target/armv7-unknown-linux-musleabihf/release/qrelay \
      cli/target/armv7-unknown-linux-musleabihf/release/qrelay-cli "$DIST/armv7-musl/bin/"
[ -f tui/target/armv7-unknown-linux-musleabihf/release/qrelay-tui ] \
  && cp -f tui/target/armv7-unknown-linux-musleabihf/release/qrelay-tui "$DIST/armv7-musl/bin/"
static_check "$DIST/armv7-musl/bin/qrelay" \
  || { echo "!! armv7-musl 产物不是静态，中止"; exit 1; }
# 32 位 ARM 架构校验：file(1) 老版本（CentOS 7 的 5.11）不识别 EABI5，
# 只打 "executable, ARM"——改用交叉工具链 readelf（输出随版本稳定）：
# ELF32 + Machine: ARM + Flags 带 Version5 EABI（注意 readelf 打印
# "Version5 EABI"，EABI5 是 file(1) 的格式）
ARMV7_HDR=$("$MTC/bin/arm-linux-musleabihf-readelf" -h "$DIST/armv7-musl/bin/qrelay")
echo "$ARMV7_HDR" | grep -q 'Class:.*ELF32' \
  && echo "$ARMV7_HDR" | grep -q 'Machine:.*\<ARM\>' \
  && echo "$ARMV7_HDR" | grep -q 'Version5 EABI' \
  || { echo "!! armv7-musl 产物架构不对（应 32 位 ARM EABI5），中止"; exit 1; }

echo "== [6/6] 打包 + MD5 =="
cp -f config-full-example.yaml deploy/qrelay.service deploy/logrotate-qrelay.conf deploy/install-offline.sh "$DIST/"
sed -i 's/\r$//' "$DIST/install-offline.sh" 2>/dev/null || true
chmod +x "$DIST/install-offline.sh"
cd dist
tar czf "qrelay-$VER-all.tar.gz" "qrelay-$VER"
md5sum "qrelay-$VER-all.tar.gz" > MD5SUMS
cat MD5SUMS
echo "完成：dist/qrelay-$VER-all.tar.gz（五平台产物 + 配置模板 + systemd/logrotate + 安装脚本）"
echo "目标机安装：tar xzf → bash install-offline.sh <解包目录> [x86_64-gnu|x86_64-musl|aarch64-gnu|aarch64-musl|armv7-musl]"
