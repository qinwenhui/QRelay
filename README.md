# QRelay

[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)
[![Version](https://img.shields.io/badge/version-1.0.1-green.svg)](CHANGELOG.md)
[![Rust](https://img.shields.io/badge/rust-stable-orange.svg)](Cargo.toml)

**QRelay 是一个单机超高性能的消息中继（message relay）**：上游把事件写进来，
QRelay 以追加写的方式落盘，并替每个消费组记位点；下游按消费组拉取，追平后
挂在服务端等新消息。单二进制、零外部依赖，常驻内存几十 MB。

它不是通用的消息队列——没有多节点仲裁、路由、事务——只把一件事做到极致：
**把海量事件可靠、极快地交给消费者。** 适合 CDC 事件分发、日志与事件管道、
服务间事件流。

```
生产者（CDC / 业务服务）──PRODUCE──▶ ┌──────────── QRelay ────────────┐
                                     │ 追加写日志段 · CRC32 校验       │
                                     │ 稀疏索引 + 时间索引             │
                                     │ 消费组 · 分区独占 · 位点持久化  │
                                     └────────────────────────────────┘
消费者（Flink / Spark / 自研服务）◀──FETCH（长轮询）── COMMIT 位点
                    ▲
         standby 节点 ◀──（可选）异步复制──┘
```

## 特性

- **高吞吐、低延迟**：服务端热路径走二进制线格式，消费应答可直接透传磁盘上的
  原始记录；单机每条消息的服务端处理成本在 1 微秒以内（见下方性能）。
- **不丢数据**：日志段只追加、带 CRC32 校验，崩溃后自动截断撕裂的尾部；生产端
  可按请求选择“写入即确认”或“落盘后确认”。
- **消费组与位点**：分区独占分配，消费位点保存在服务端，消费者重启续读；成员
  离开时其分区自动由其余成员接管；支持长轮询、按时间点定位起始位点。
- **生产可用**：token 认证与访问控制、TLS、流量配额、磁盘水位保护、死信队列、
  日志压实、Prometheus 指标、在线备份。
- **可灾备**：单主 + 单备异步复制，支持自动故障转移与围栏仲裁。
- **客户端**：官方 Rust SDK、Java 客户端、命令行工具与终端监控面板；线协议文档
  完整，可自行实现客户端。

## 性能

同机同盘对照 Apache Kafka 4.4（16 核 / 62G / NVMe，回环网络，~200B 消息）：

| 场景 | QRelay | Apache Kafka 4.4 |
|------|--------|------------------|
| 攒批生产（100 条/批，单连接） | **232 万 msg/s** | 82 万 |
| 消费（4 连接同组） | **322 万 msg/s** | ~56 万 |
| 常驻内存（满载峰值） | **67 MB** | ~1.06 GB |
| 生产应答 P99 | 18 µs | — |

- 服务端每条消息的 CPU 成本（原生客户端逐级加压实测）：攒批生产约
  0.6–0.9 µs/条，消费约 0.5 µs/条；加压到 8 连接时单机生产 441 万 msg/s、
  消费 264 万 msg/s。
- 落盘后确认（`acks=2`）的吞吐由磁盘 fsync 能力决定：100 条/批单连接约
  2.3 万 msg/s，攒更大的批近线性提升。
- 复现脚本：`bash bench/run_bench.sh <data_dir> <port>`。

> 上表为 x86_64 实测。aarch64（鲲鹏 / 飞腾）与 armv7 另有全静态交叉构建
> 产物：armv7 已在开发板上实测运行，aarch64 已在用户态模拟下做过功能验证，
> 服务器级 ARM64 的真机性能数据尚未给出。

## 快速开始

需要较新的 Rust 稳定版工具链（含 C 编译器，用于编译内置的分配器）。

```bash
git clone https://github.com/qinwenhui/QRelay.git
cd QRelay
cargo build --release                                   # 服务端
cargo build --release --manifest-path cli/Cargo.toml     # 命令行工具

./target/release/qrelay config.yaml                     # 启动（默认监听 0.0.0.0:15367）
```

另开终端，用命令行工具走一遍：

```bash
CLI=cli/target/release/qrelay-cli   # Windows 下为 qrelay-cli.exe
$CLI topic create orders --partitions 4
$CLI produce orders -p 0 --key o1 --value '{"order_id": 1, "amount": 99}'
$CLI consume orders -g etl --from-beginning --max 1
```

服务端关闭用 `Ctrl+C`，会先回收连接并落盘再退出。配置示例见
[config.yaml](config.yaml)（最小配置）与
[config-full-example.yaml](config-full-example.yaml)（全部配置项逐项注释）。

> **安全**：`config.yaml` 缺省监听所有网卡且**不启用认证**——能连上端口的客户端可以执行
> 全部操作（包括管理类操作）。请只在受信网络内这样使用；跨网段或对外暴露时启用认证与
> ACL（[config-auth-example.yaml](config-auth-example.yaml)、[用户指南](docs/03-user-guide.md) §5）。
> 主备复制中的主节点还要用 `dr.standbys` 声明备节点，只有声明的地址才能对它发起围栏
> （独立单机一律拒绝围栏），见[灾备与仲裁](docs/07-disaster-recovery.md)。

## 客户端

**Rust SDK**（[sdk/](sdk/)）：

```toml
[dependencies]
qrelay-sdk = { git = "https://github.com/qinwenhui/QRelay", tag = "v1.0.1" }
```

```rust
use qrelay_sdk::{ConnectionOptions, ConsumerBuilder};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let opts = ConnectionOptions::new("127.0.0.1:15367");
    let mut consumer = ConsumerBuilder::new("orders", "etl")
        .from_latest()
        .connect(&opts)
        .await?;
    consumer.run(|rec| {
        println!("[p{} o{}] {}", rec.partition, rec.offset, rec.as_str());
        Ok(())
    }).await?;
    Ok(())
}
```

- **Java**：[qrelay4j](https://github.com/qinwenhui/qrelay4j)，Kafka 风格的
  Producer / Consumer API，附 Spring Boot Starter。
- **命令行**：`qrelay-cli`，覆盖建题、收发、查位点、死信、主备切换、备份。
- **终端监控**：`qrelay-tui`（[tui/](tui/)）。
- **自研客户端**：线协议见 [协议文档](docs/02-protocol.md)，实现要点见
  [客户端实现指南](docs/04-sdk-guide.md)。最小实现只需 JSON 格式即可工作。

## 文档

| 文档 | 内容 |
|------|------|
| [用户指南](docs/03-user-guide.md) | 安装、配置项、认证与 ACL、压实、死信、指标 |
| [协议文档](docs/02-protocol.md) | 帧格式、全部消息类型、二进制线格式、错误码 |
| [客户端实现指南](docs/04-sdk-guide.md) | 用任意语言实现客户端的步骤与要点 |
| [部署指南](docs/08-deployment-guide.md) | 多平台构建、离线安装、平台兼容性、systemd |
| [运维手册](docs/09-operations-runbook.md) | 巡检、告警规则、故障处置、备份恢复 |
| [灾备与仲裁](docs/07-disaster-recovery.md) | 主备复制、自动故障转移、演练流程 |
| [客户端接入](docs/10-client-integration.md) | 各客户端的接入方式与推荐配置 |
| [更新日志](CHANGELOG.md) | 版本变更与 1.x 兼容承诺 |

## 部署

- `deploy/build-all.sh`：一次产出五个平台的发布包——x86_64（glibc ≥ 2.17 动态
  链接 / 全静态）与 aarch64（glibc ≥ 2.30 动态链接 / 全静态），以及 armv7
  全静态——含 systemd 单元、logrotate 配置与离线安装脚本。
- `deploy/bundle-kylin-arm64/`：面向国产 ARM64 服务器的一键部署包模板（逐项
  注释的配置、安装脚本、冒烟测试、运维手册）。
- 全静态产物不依赖系统 glibc，与内核页大小无关，可运行在任意 Linux 上。

## 许可

[MIT](LICENSE)
