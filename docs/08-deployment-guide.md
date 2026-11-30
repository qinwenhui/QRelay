# QRelay 部署手册

面向对象：部署/运维工程师。覆盖单机、主备（灾备）两种形态的安装、配置、
升级与平台适配（含信创：麒麟 V10 / aarch64 / 统信 UOS）。

配套文件：`deploy/qrelay.service`（systemd 单元）、`deploy/logrotate-qrelay.conf`
（日志轮转）、`deploy/build-all.sh`（多平台构建）、`deploy/install-offline.sh`
（离线安装）。配置字段全解见 [用户手册 §2](./03-user-guide.md#2-配置参考)
与仓库根目录 **config-full-example.yaml**（全字段注释模板）。

---

## 1. 产品形态与运行要求

### 1.1 形态

| 组件 | 产物 | 说明 |
|------|------|------|
| 服务端 | `qrelay`（单二进制，约 9-11MB） | 消息中继本体；`配置文件路径` 是唯一启动参数 |
| CLI | `qrelay-cli` | 运维命令行（topic/produce/consume/failover 等） |
| TUI | `qrelay-tui`（可选） | 运维监控台（四页签 + 命令面板） |
| SDK | `qrelay-sdk`（Rust crate）/ QRelay4j（Java） | 应用接入，见 [客户端接入指南](./10-client-integration.md) |

零运行时依赖：不依赖 Java/Python/数据库/外部消息系统；TLS 用 rustls
（静态链入，不需要系统 OpenSSL）。

### 1.2 环境要求

| 项 | 要求 | 说明 |
|----|------|------|
| 操作系统 | Linux x86_64 / aarch64 / armv7 | x86_64 gnu 产物需 glibc ≥ **2.17**（CentOS/RHEL 7+、麒麟 V10、统信 UOS、openEuler、Ubuntu/Debian 全系）；aarch64 gnu 产物需 glibc ≥ **2.30**（openEuler 22.03+/Ubuntu 20.04+ 等；⚠ 麒麟 V10 ARM 是 2.28，交叉 gnu 产物最低只能做到 2.30——**麒麟 V10 ARM 请用 musl 静态产物或在麒麟上原生构建**，见 §2.3）；musl 静态产物**无 libc 版本要求**（任意 Linux，含 32 位 armv7 嵌入式——Luckfox RV1103 实测可跑，见 §2 表） |
| CPU | 2 核起步 | 生产建议 4 核+；单核亦可达 20 万+ msg/s（攒批）；**嵌入式单核 A7（Luckfox RV1103）实测 3.7 万 msg/s 攒批 / 3.2 万 fetch，常驻 RSS 2.6MB**；指令集兼容性见 §1.5（无需按 CPU 型号选产物） |
| 内存 | ≥ 256MB | 服务端常驻 16MB（空载）～ 67MB（320 万 msg/s 满载实测）；按 `max_connections × 每连接缓冲` 预留 |
| 磁盘 | 数据盘按保留策略估算（§1.3） | 建议独立数据盘 + 配置 `disk_watermark_percent: 90` |
| 端口 | 明文端口（如 15367）/ TLS 端口（可选）/ metrics 端口（可选） | 三者独立，可只开明文 |

### 1.3 磁盘容量估算

```
磁盘占用 ≈ 日写入量 × 保留天数 × 1.1（索引+位点的开销系数）
日写入量 ≈ 每秒消息数 × 平均消息字节数 × 86400
```

示例：5,000 msg/s × 500B ≈ 216GB/天 → 保留 3 天 ≈ **650GB**（含 10% 开销）。
压实 topic（compact: true）另算：稳态 ≈ 去重后 key 数 × 最新值大小 + 墓碑保留期内的删除标记。

### 1.4 性能基线（供容量规划参考）

16C/62G/NVMe CentOS 7 实测（release 构建，回环网卡，~200B/条）：

| 场景 | 吞吐 |
|------|------|
| 攒批生产（100 条/批，1 连接） | 232 万 msg/s |
| 攒批生产（4 连接） | ~277 万 msg/s |
| 消费（FETCH，1 连接） | 110 万 msg/s |
| 消费（4 连接，同组） | 322 万 msg/s |
| 逐条生产（每条应答，1 连接） | 7.4 万 msg/s |
| durable 生产（acks=2，100 条/批） | 2.3 万 msg/s（受 fsync 频率限制） |
| 生产应答延迟 P99 | < 1ms |

**gnu vs musl 实测对比**（v0.9.1，同机同源码 A/B，只换服务端二进制；
4s×3 轮取中位，数据盘占用 92% 时段——写场景受 NVMe 回写衰减轮间波动大，
**读场景（fetch）数据最可信**）：

| 场景 | gnu（动态） | musl（静态） | 差异 |
|------|------------|-------------|------|
| fetch 1 连接 | 110.0 万 msg/s | 105.1 万 | -4.5% |
| fetch 4 连接 | 335.8 万 | 344.3 万 | **+2.5%** |
| produce-batch 4 连接 | 450～582 万（波动） | 502～637 万 | 区间重叠 |
| produce 逐条 1 连接 | 7.28 万 | 7.69 万 | +5.6% |
| RSS 峰值 | 89～116MB | 84～113MB | 同级 |

结论：**musl 无系统性性能回退**（差异在噪声范围内，多连接场景 musl 因静态
链接反而持平或略优）。原因：普遍认知的"musl 慢"主要来自其 malloc——
而 QRelay 全局替换 mimalloc、CRC32 走硬件指令、热路径不依赖 libc 分配器。
gnu 仍为首选（动态链接调试友好、DNS/nsswitch 完整），musl 定位是
**无性能代价的零依赖保底**，可放心在麒麟 V10 等老 glibc 环境使用。

### 1.5 CPU 指令集兼容性（无需按 CPU 型号选产物）

- **x86_64**：编译基线 SSE2（任何 x86_64 CPU 都有，2000 年后全系）。唯一
  硬件加速点是段文件 CRC32 校验，用 SSE4.2 硬件 CRC 指令（2008 年后 CPU
  均集成），**运行时检测、缺失自动回退软件实现**——同一产物通吃新老 CPU，
  老机器只损失部分校验吞吐，无非法指令风险。
- **aarch64**：ARMv8-A 基线；NEON/FP 是 aarch64 架构标配（非可选扩展，
  不存在 x86 那种分代问题）；CRC 扩展指令同样运行时检测（ARMv8.1 起标配，
  鲲鹏 920 / 飞腾 2000+ 均支持）。
- **未使用 AVX / AVX2 / AVX-512 / FMA**：热路径没有可向量化的数值计算，
  内存拷贝由编译器按基线指令集自动处理；AVX-512 降频等隐患不适用。
- 指令集由**编译目标**决定，与 gnu/musl 产物线无关——两条产物线的
  指令集行为完全一致。

---

## 2. 构建产物与平台矩阵

四种官方产物，按目标环境选择（**gnu 优先、musl 为零依赖保底**——gnu 动态
链接成熟度高、调试友好、DNS/nsswitch 完整；musl 静态产物应对任何环境且
**实测无性能代价**（§1.4 对比表），可放心作保底）：

| 产物 | 目标三元组 | 运行环境 | 构建方式 |
|------|-----------|---------|---------|
| **gnu 动态**（缺省） | x86_64-unknown-linux-gnu | glibc ≥ 2.17 的任意 x86_64 Linux | 在 CentOS 7（glibc 2.17 + devtoolset-11）上原生构建——**在最低目标系统上构建，产物向上兼容一切新系统** |
| **musl 静态** | x86_64-unknown-linux-musl | 任意 x86_64 Linux（零 libc 依赖，`ldd` 显示 statically linked） | musl.cc 交叉工具链构建，见 §2.2 |
| **gnu 动态（ARM）** | aarch64-unknown-linux-gnu | glibc ≥ 2.30 的 aarch64 Linux（openEuler 22.03+、Ubuntu 20.04+ 等）——**ARM 性能优先选它**；⚠ 麒麟 V10 ARM（2.28）覆盖不到，走 musl 或原生构建 | x86_64 主机交叉（Arm GNU 9.2-2019.12 工具链，产物基线 2.30=官方交叉可达最低，见 §2.3 实测表）或 ARM 原生构建 |
| **musl 静态（ARM）** | aarch64-unknown-linux-musl | 任意 aarch64 Linux（含更老 glibc 的环境；零依赖保底） | x86_64 主机交叉构建或 aarch64 原生构建，见 §2.3 |
| **musl 静态（32 位 ARM）** | armv7-unknown-linux-musleabihf | 任意 armv7 Linux（Luckfox RV1103/树莓派 Zero/各种 Cortex-A7-A9 嵌入式） | musl.cc arm-linux-musleabihf 工具链交叉（build-all.sh [5/6]）。**Luckfox RV1103 实测（2026-11）**：单核 A7 + SD 卡 + USB 网络，produce-batch(100/批) 3.7 万 msg/s（4 连接 4.0 万）、fetch 3.2 万 msg/s、闲置/满载 RSS 2.6MB（板总内存 34MB）、连续 7 分钟满载 1170 万条零故障 |

一键构建全部产物：`bash deploy/build-all.sh`（脚本内含每条命令的说明，
也可按 §2.1-2.3 手工执行）。

### 2.1 gnu 动态构建（在 CentOS 7 构建机上）

```bash
# 构建机要求：CentOS 7.9、Rust（rustup 安装）、devtoolset-11（gcc 11）
# （mimalloc/ring 含 C 源码，CentOS 7 自带 gcc 4.8 编不过；只约束构建期，
#   产物在任何 glibc ≥ 2.17 系统正常运行）
yum install -y centos-release-scl && yum install -y devtoolset-11-gcc devtoolset-11-gcc-c++
source /opt/rh/devtoolset-11/enable

git clone <仓库> && cd QRelay
cargo build --release            # 服务端 qrelay + 示例
(cd cli && cargo build --release)   # qrelay-cli
(cd tui && cargo build --release)   # qrelay-tui（可选）
```

产物：`target/release/qrelay` 等。验证：`ldd qrelay` 列出的 libc.so.6
版本要求 ≤ 目标系统即可（在 CentOS 7 上构建 = 2.17，最低主流基线）。

### 2.2 x86_64 musl 静态构建

```bash
# 1) musl.cc 交叉工具链（提供 musl-gcc 给 mimalloc/ring 编 C 源）
curl -sSL -o xtc.tgz https://musl.cc/x86_64-linux-musl-cross.tgz
tar xzf xtc.tgz -C /usr/local/          # 得到 /usr/local/x86_64-linux-musl-cross/
export PATH=/usr/local/x86_64-linux-musl-cross/bin:$PATH

# 2) Rust 目标 + 交叉编译器绑定
rustup target add x86_64-unknown-linux-musl
export CC_x86_64_unknown_linux_musl=x86_64-linux-musl-gcc
export AR_x86_64_unknown_linux_musl=x86_64-linux-musl-ar
# 最终链接器必须显式指定（CC_ 只喂给 mimalloc/ring 的 build script）；
# 不设会回退宿主 cc——x86_64 上碰巧能用，aarch64 上必炸，见 §2.3
export CARGO_TARGET_X86_64_UNKNOWN_LINUX_MUSL_LINKER=x86_64-linux-musl-gcc

# 3) 构建
cargo build --release --target x86_64-unknown-linux-musl
# 产物 target/x86_64-unknown-linux-musl/release/qrelay
file qrelay    # statically linked
ldd  qrelay    # statically linked —— 拷到任意 Linux 直接运行
# 注：musl 静态 PIE 的 file 输出会显示 "dynamically linked"（ELF 类型
# ET_DYN），属误导——判静态以 ldd（statically linked）或 readelf
# （无 NEEDED / 无 PT_INTERP）为准
```

### 2.3 aarch64 构建（gnu 交叉 / musl 交叉 / 原生三种方式）

**方式 A：gnu 动态交叉构建**（x86_64 主机；产物 glibc 基线 = 工具链 sysroot 的 glibc）

工具链版本决定产物基线（v0.9.1 于 CentOS 7 交叉实测，产物 GLIBC 符号需求
最高版本与 sysroot 一致）：

| Arm GNU 工具链 | sysroot glibc | 产物基线 |
|---------------|--------------|---------|
| **9.2-2019.12**（推荐） | 2.30 | **2.30**（官方交叉工具链可达的最低基线） |
| 10.3-2021.07 | 2.33 | 2.33 |
| 12.x / 13.x | 更新 | 2.36+ |

⚠ **麒麟 V10 ARM 的 glibc 是 2.28——交叉 gnu 产物最低 2.30，覆盖不到**。
麒麟 V10 ARM 的两条路：方式 B（musl 静态，无性能代价，见 §1.4 实测）或
方式 C（在麒麟机器上原生构建，产物绑定本机 2.28）。要更低基线的交叉 gnu
只能自拼 sysroot（拿目标系统 glibc + headers 喂给交叉 gcc），工程量大，
不值得——直接用 musl。

```bash
# Arm GNU Toolchain 9.2-2019.12（官方交叉可达的最低 glibc 基线 2.30）
# curl 加 -k：CentOS 7 老 CA bundle 验不过 developer.arm.com 证书（实测踩坑）
curl -sSLk -o armtc.tar.xz https://developer.arm.com/-/media/Files/downloads/gnu-a/9.2-2019.12/binrel/gcc-arm-9.2-2019.12-x86_64-aarch64-none-linux-gnu.tar.xz
mkdir armtc && tar xJf armtc.tar.xz -C armtc --strip-components=1
export PATH=$PWD/armtc/bin:$PATH
rustup target add aarch64-unknown-linux-gnu
export CC_aarch64_unknown_linux_gnu=aarch64-none-linux-gnu-gcc
export AR_aarch64_unknown_linux_gnu=aarch64-none-linux-gnu-ar
# ⚠ 最终链接 LINKER 必须显式指定（同下方 musl 的坑，交叉构建通病）
export CARGO_TARGET_AARCH64_UNKNOWN_LINUX_GNU_LINKER=aarch64-none-linux-gnu-gcc
cargo build --release --target aarch64-unknown-linux-gnu
# 验证 glibc 基线：最高版本必须 ≤ 目标系统 glibc（9.2 工具链实测 = GLIBC_2.30）
aarch64-none-linux-gnu-readelf --version-info \
  target/aarch64-unknown-linux-gnu/release/qrelay \
  | grep -oE 'GLIBC_[0-9.]+' | sort -uV | tail -1
```

**方式 B：musl 静态交叉构建**（零依赖保底）

```bash
curl -sSL -o atc.tgz https://musl.cc/aarch64-linux-musl-cross.tgz
tar xzf atc.tgz -C /usr/local/
export PATH=/usr/local/aarch64-linux-musl-cross/bin:$PATH
rustup target add aarch64-unknown-linux-musl
export CC_aarch64_unknown_linux_musl=aarch64-linux-musl-gcc
export AR_aarch64_unknown_linux_musl=aarch64-linux-musl-ar
# ⚠ 关键：最终链接必须显式指定 LINKER。不设时 rustc 回退宿主 cc →
# x86 的 /usr/bin/ld 不认识 ARM 专属的 --fix-cortex-a53-843419，报
# "unrecognized option"（v0.9.1 在 CentOS 7 + musl.cc 工具链实测踩坑）
export CARGO_TARGET_AARCH64_UNKNOWN_LINUX_MUSL_LINKER=aarch64-linux-musl-gcc
cargo build --release --target aarch64-unknown-linux-musl
# 产物验证：file 输出 "ARM aarch64 ... statically linked" 即成功（v0.9.1 交叉实测 5.3MB）
```

**方式 C：aarch64 机器原生构建**（性能最优：编译器按本机 CPU 优化）

```bash
# 在麒麟 V10 ARM / 鲲鹏机器上（装 rustup 后）：
cargo build --release                     # 直接 gnu target，产物即本机 glibc 基线
# 要零依赖静态产物则同样可 --target aarch64-unknown-linux-musl（原生无需交叉工具链）
```

### 2.4 musl 构建注意事项

- **DNS 解析**：musl 的 getaddrinfo 不支持 nsswitch.conf 插件（无 mDNS/LDAP）。
  musl 产物的配置文件里建议**直接写 IP 地址**（bind_address 用 `0.0.0.0`、
  replication.primary_address 用 IP）；必须用主机名的场景选 gnu 产物。
- **性能**：普遍认知的"musl malloc 慢"对 QRelay 不适用——全局已替换
  mimalloc、CRC32 走硬件指令；§1.4 实测 gnu/musl 差异在噪声范围内
  （多连接场景 musl 持平或略优）。线程栈默认较小（128KB），tokio 运行时
  已验证正常。
- **静态产物体积**略大于 gnu 动态（libc 链入），约 +2MB。

### 2.5 平台验证状态

| 平台 | 构建 | 运行验证 |
|------|------|---------|
| CentOS 7.9 x86_64（glibc 2.17） | ✅ 常规构建路径（v0.3 起全部版本） | ✅ 全功能 + 灾备主备演练 + 57M 条复制逐位一致 |
| CentOS 7 x86_64 musl 静态 | ✅ v0.9.1 实测（ldd: statically linked，5.7MB） | ✅ 起服 + topic/produce/consume 往返 + 与 gnu 同机 A/B 压测无回退（v0.9.1 实测，§1.4） |
| aarch64 gnu 动态（交叉） | ✅ v0.9.1 实测（9.2-2019.12→基线 2.30、10.3→2.33 双工具链验证；build-all.sh 用 9.2） | ⏳ 待实机（x86 主机无法运行 ARM 产物；qemu-user-static 于 CentOS 7 EPEL 不可用）——按 §8.3 清单于 openEuler/鲲鹏执行 |
| aarch64 musl 静态（交叉） | ✅ v0.9.1 实测（file: ARM aarch64 statically linked，5.3MB；LINKER 坑见 §2.3） | ⏳ 待麒麟 V10/鲲鹏实机跑验收清单（§8.3）——**麒麟 V10 ARM 的推荐产物** |
| 麒麟 V10 / 统信 UOS / openEuler | —（x86_64 用 gnu≥2.17 或 musl；ARM 用 musl 或原生构建） | ⏳ 同上，按 §8.3 清单执行 |

---

## 3. 安装（离线）

生产环境多为无外网，按"构建机打包 → U 盘/内网拷贝 → 目标机安装"流程。

### 3.1 目录规范

| 路径 | 内容 | 属主 |
|------|------|------|
| `/opt/qrelay/bin/` | qrelay、qrelay-cli、qrelay-tui | qrelay:qrelay 755 |
| `/etc/qrelay/` | config.yaml（600，含 token） | qrelay:qrelay |
| `/var/lib/qrelay/` | 数据目录（storage.data_dir） | qrelay:qrelay |
| `/run/qrelay/` | （预留） | — |

### 3.2 打包（构建机上）

```bash
bash deploy/build-all.sh          # 产出 dist/qrelay-<版本>-<目标>.tar.gz + MD5
```

### 3.3 安装（目标机上，root 执行）

```bash
# 一键安装（自动建用户/目录/装 systemd 单元）：
bash install-offline.sh qrelay-0.9.1-x86_64-musl.tar.gz

# 或手工安装：
tar xzf qrelay-0.9.1-x86_64-musl.tar.gz -C /opt/qrelay
useradd -r -s /sbin/nologin qrelay
mkdir -p /etc/qrelay /var/lib/qrelay
cp config-full-example.yaml /etc/qrelay/config.yaml && chmod 600 /etc/qrelay/config.yaml
chown -R qrelay:qrelay /opt/qrelay /etc/qrelay /var/lib/qrelay
cp deploy/qrelay.service /etc/systemd/system/
systemctl daemon-reload
```

### 3.4 首次配置检查清单

1. `server.bind_address`——生产建议 `0.0.0.0:15367` 或内网 IP；
2. `storage.data_dir` 指向独立数据盘挂载点（如 `/data/qrelay`）；
3. `storage.disk_watermark_percent`——数据盘上有其他租户时按需下调；
4. `auth.enabled: true` + 随机长 token（`openssl rand -hex 24`）——**生产必须开**；
5. `metrics.bind_address`——只绑内网/本机（端点无认证，见用户手册 §7.1）；
6. 灾备：standby 机配置 `replication:` 段（主备 `cluster_id` 必须一致）。

### 3.5 启动与开机自启

```bash
systemctl enable --now qrelay
systemctl status qrelay
journalctl -u qrelay -f          # 看启动日志（配置回显 + 校验）
```

启动日志会完整回显生效配置（token 打码）、列出校验问题、未知字段告警。
配置错误会在日志中一次性列出全部问题并拒绝启动。

### 3.6 防火墙

```bash
# firewalld（麒麟/RHEL 系）
firewall-cmd --permanent --add-port=15367/tcp     # 明文数据面
firewall-cmd --permanent --add-port=15400/tcp     # TLS（如启用）
firewall-cmd --permanent --add-rich-rule='rule family=ipv4 source address=10.0.0.0/8 port=16369 accept'  # metrics 仅内网
firewall-cmd --reload

# iptables（无 firewalld 时）
iptables -I INPUT -p tcp --dport 15367 -j ACCEPT
```

---

## 4. systemd 托管

`deploy/qrelay.service` 全文：

```ini
[Unit]
Description=QRelay CDC Message Relay
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
User=qrelay
Group=qrelay
ExecStart=/opt/qrelay/bin/qrelay -c /etc/qrelay/config.yaml
Restart=on-failure
RestartSec=5
# 优雅关停用 SIGINT：服务端只处理 SIGINT / SIGHUP，SIGTERM 是默认动作——
# 进程直接终止，不走"回收连接 + 最终 flush"。SIGINT 后回收连接（最长 5s）
# + 最终 flush；预留余量，超时强杀（强杀安全：段文件有 CRC32 撕裂尾自动截断）
KillSignal=SIGINT
TimeoutStopSec=30
LimitNOFILE=100000
# 日志走 journald（journalctl -u qrelay）；要落文件见 §5
StandardOutput=journal
StandardError=journal

[Install]
WantedBy=multi-user.target
```

要点：

- **SIGHUP 热重载**配合 systemd：`systemctl kill -s HUP qrelay` —— 热应用
  `log.level` 与 `auth.tokens`（v0.9.1，详见用户手册 §2.3）。
- `Restart=on-failure`：进程异常退出 5s 后自动拉起（数据安全——
  kill -9 崩溃注入测试通过，重启后自动截断撕裂尾）。

---

## 5. 日志

服务端日志输出到 **stdout**（tracing 结构化文本），两种落盘方案：

**方案 A（推荐）：journald 托管**（systemd 缺省，如上）。查询/轮转/持久化
由 journald 负责：

```bash
journalctl -u qrelay -f                       # 跟踪
journalctl -u qrelay --since "1 hour ago"     # 时间窗
# 限制占用：/etc/systemd/journald.conf 里 SystemMaxUse=500M
```

**方案 B：直接落文件**（unit 里改）：

```ini
StandardOutput=append:/var/log/qrelay/qrelay.log
StandardError=append:/var/log/qrelay/qrelay.log
```

配合 `deploy/logrotate-qrelay.conf`（copytruncate 方案，无需重启服务）：

```
/var/log/qrelay/*.log {
    daily
    rotate 14
    missingok
    notifempty
    compress
    delaycompress
    copytruncate
}
```

放至 `/etc/logrotate.d/qrelay` 即生效。

---

## 6. TLS 证书

配置 `server.tls` 段后额外监听 TLS 端口（rustls，支持 TLS 1.2/1.3）。

企业 CA 签发最简流程（或用已有证书）：

```bash
# 自签（内网快速启用；正式环境用企业 CA）
openssl req -x509 -newkey rsa:2048 -nodes -keyout server.key -out server.crt \
  -days 3650 -subj "/CN=qrelay.internal" \
  -addext "subjectAltName=IP:10.0.0.5,DNS:qrelay.internal"

# 证书/私钥放 /etc/qrelay/tls/，config.yaml 里：
#   server:
#     tls:
#       bind_address: "0.0.0.0:15400"
#       cert_file: "/etc/qrelay/tls/server.crt"
#       key_file:  "/etc/qrelay/tls/server.key"
chmod 600 /etc/qrelay/tls/server.key
```

证书轮换：替换文件后 **systemctl restart qrelay**（TLS 配置不在 SIGHUP
热更集内，v0.9.1 起重读时会明确提示"其余段需重启生效"）。

---

## 7. 升级与回滚

### 7.1 二进制升级（数据格式 0.9 → 1.0 无变更）

```bash
systemctl stop qrelay
cp /opt/qrelay/bin/qrelay /opt/qrelay/bin/qrelay.bak-0.9.1   # 保留回滚位
cp qrelay-new /opt/qrelay/bin/qrelay
systemctl start qrelay
journalctl -u qrelay | grep -E "校验|配置文件|已就绪"          # 确认起来
```

### 7.2 回滚

换回 `qrelay.bak-*` 二进制重启即可——数据目录格式自 v0.9 起未变更，
新旧二进制可交替使用。

### 7.3 主备滚动升级顺序

1. **先备后主**：standby 停止 → 升级二进制 → 启动（自动重新追赶复制，
   断线退避重连，无需人工干预）；
2. 确认 `qrelay_replication_lag_messages` 回落到 0 附近；
3. （可选，更稳）先 `qrelay-cli failover` 计划内切换，升完旧主再重做
   standby——切换 SOP 见 [灾备文档 §6](./07-disaster-recovery.md)。
4. 升级 primary 时若开了 `failover: auto`：**先停 standby 或临时改回
   manual**，避免升级窗口内 standby 判定超时自动提升造成非计划切换。

### 7.4 注意事项

- 升级前备份 `/etc/qrelay/config.yaml` 与 `/var/lib/qrelay/offsets/`
  （消费位点）；数据目录大时按 [运维手册 §7](./09-operations-runbook.md)
  的冷备流程。
- 被围栏过的节点（cluster.meta role=fenced）升级后**保持 fenced 只读**，
  恢复主身份按灾备文档 §6 的 runbook，不要直接删 cluster.meta 强行回主。

---

## 8. 验收与信创专项

### 8.1 部署后验收（每台必做）

```bash
# 1) 进程与端口
systemctl is-active qrelay && ss -lntp | grep -E "15367|15400|16369"
# 2) 指标端点（配了 metrics 才有）
curl -s http://127.0.0.1:16369/metrics | head -5
# 3) 数据面往返
qrelay-cli topic create __healthz -p 1
qrelay-cli produce __healthz -v '{"ok":1}' -p 0
qrelay-cli consume __healthz -g healthz-g          # 能读到即通
# 4) 认证生效（开了 auth 时）：错 token 应 1013
qrelay-cli --token wrong topic list
```

### 8.2 高优验证（生产首套环境加做）

- 灾备对：主备同时跑 §8.1 + 主侧观察 `qrelay_replication_lag_messages` 收敛；
- kill -9 服务端后 `systemctl` 自动拉起、produce/fetch 恢复（崩溃安全验证）；
- 磁盘水位：临时把 watermark 调到当前使用率以下验证 1015 拒写、读正常，
  验完调回。

### 8.3 信创平台验收清单（麒麟 V10 / 统信 UOS / aarch64）

```bash
# 环境信息
cat /etc/os-release /etc/kylin-release 2>/dev/null; uname -m; ldd --version | head -1
# SELinux：/opt 下自研二进制默认不受限；受阻时（audit.log 有 AVC denied）：
#   restorecon -R /opt/qrelay 或临时 setenforce 0 定位
getenforce
# 产物形态检查
file /opt/qrelay/bin/qrelay        # musl 产物应显示 statically linked
# 功能清单（按序执行，全过即验收通过）
/opt/qrelay/bin/qrelay --version
# → 起服务 → §8.1 全部四步 → 长稳建议：以生产预期流量的 50% 持续压 2h，
#   观察 RSS 稳定（<100MB）、无 errors_total 增长、磁盘增长符合估算
```

---

## 9. 卸载

```bash
systemctl disable --now qrelay
rm /etc/systemd/system/qrelay.service && systemctl daemon-reload
rm -rf /opt/qrelay /etc/qrelay /var/log/qrelay
# 数据目录确认无价值后再删：
# rm -rf /var/lib/qrelay
userdel qrelay
```

---

## 10. 常见部署问题

| 症状 | 原因 | 处置 |
|------|------|------|
| 启动即退出，日志列"配置校验失败" | 地址/数值/TLS 文件问题 | 按日志逐条修配置（v0.9.1 起一次性报全） |
| `error while loading shared libraries: libc.so.6` | gnu 产物跑在低于构建机 glibc 的系统 | 换 musl 静态产物（§2.2） |
| 端口占用起不来 | 明文/TLS/metrics 端口冲突 | `ss -lntp` 查占用改 bind_address |
| metrics 抓不到 | 端点未配或被防火墙拦 | 检查 metrics.bind_address 与防火墙规则 |
| SELinux 拒绝（audit.log AVC denied） | 麒麟/UOS 默认 enforcing | `restorecon -Rv /opt/qrelay /var/lib/qrelay` |
| musl 产物连不上主机名地址 | musl getaddrinfo 不走 nsswitch | 配置改用 IP，或换 gnu 产物 |
| systemd 反复重启 | 配置错误 fail-fast | `journalctl -u qrelay` 看配置校验输出 |
