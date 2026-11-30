//! # QRelay 官方 Rust SDK
//!
//! QRelay（超高性能单机消息中继）的客户端库：生产者 / 消费者 / 管理面，
//! 复用服务端 crate 的协议层——二进制热路径（v0.5）、durable acks
//! （v0.6.2）、长轮询（v0.6）、LZ4 传输压缩（v0.8）开箱即用。
//!
//! ```no_run
//! use qrelay_sdk::{Admin, ConnectionOptions, ConsumerBuilder, Producer};
//!
//! # async fn demo() -> qrelay_sdk::SdkResult<()> {
//! let addr = "127.0.0.1:15367";
//!
//! // 管理面：建题
//! let mut admin = Admin::connect(&ConnectionOptions::new(addr)).await?;
//! admin.create_topic("orders", 4).await?;
//!
//! // 生产：自动轮询分区，攒批走高吞吐路径
//! let mut producer = Producer::connect(&ConnectionOptions::new(addr)).await?;
//! let offset = producer.send("orders", Some("order-1"), br#"{"amount": 99}"#).await?;
//!
//! // 消费：消费组拉模式（已提交位点续读，长轮询，自动提交）
//! let mut consumer = ConsumerBuilder::new("orders", "etl-group")
//!     .from_beginning()
//!     .connect(&ConnectionOptions::new(addr))
//!     .await?;
//! let stop = consumer.stop_handle();
//! consumer.run(|rec| {
//!     println!("[p{} o{}] {}", rec.partition, rec.offset, rec.as_str());
//!     Ok(())
//! })
//! .await?;
//! # Ok(()) }
//! ```
//!
//! 能力矩阵（对照服务端版本）：
//!
//! | 能力 | 说明 |
//! |------|------|
//! | 二进制热路径 | Produce/ProduceBatch/Fetch 自动走 v0.5 线格式（无需握手） |
//! | durable 生产 | `Producer::with_acks(2)` → fsync 后应答（0x07/0x08） |
//! | 压缩生产 | `send_values_lz4` → 0x0E（服务端恒可收）；连接级协商后 FETCH 应答 0x0F |
//! | 长轮询消费 | 其余分区追平后 FETCH 挂服务端等新消息（v0.6） |
//! | 消费组 | steal-half 分配、1010 自动重连、心跳、自动提交 |
//! | 时间点回放 | `from_timestamp_ms`（OffsetForTime，v0.8） |
//! | 压实 topic | `Admin::create_compact_topic` / `compact_topic`（v0.8） |
//! | 认证 / TLS | `ConnectionOptions::with_token` / `with_tls`（v0.6） |
//!
//! 连接模型：一条连接同一时刻只能有一个在途请求（请求-应答严格配对）；
//! 需要管道化请开多条连接（每连接一个 Producer/Consumer 实例）。

pub mod admin;
pub mod connection;
pub mod consumer;
pub mod error;
pub mod producer;

pub use admin::Admin;
pub use connection::{ConnectionOptions, QRelayConnection, DEFAULT_ADDRESS};
pub use consumer::{Consumer, ConsumerBuilder, Record, StartFrom, StopHandle};
pub use error::{SdkError, SdkResult};
pub use producer::{ProduceRecord, Producer};

/// 协议层数据结构再导出（TopicInfo/GroupInfo 等）：下游工具（TUI 等）
/// 无需直接依赖服务端 crate 即可持有管理面应答类型
pub use qrelay::protocol::{GroupInfo, PartitionOffset, TopicInfo};
