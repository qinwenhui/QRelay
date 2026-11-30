//! 协议层模块
//!
//! 负责消息的编解码和消息类型定义

pub mod binfmt;
pub mod codec;
pub mod messages;

// 重新导出方便使用
pub use messages::{
    parse_client_message, raw_json, BatchItem, BatchMessage, ClientMessage, GroupInfo, Message,
    PartitionAssignment, PartitionCompactionStats, PartitionOffset, RawJson, ServerMessage,
    SpanBlock, Status, TopicInfo,
};
