//! 存储层模块
//!
//! 负责消息的持久化和 Offset 管理

pub mod backup;
pub mod log_store;
pub mod offset_store;
pub mod segment;

// 重新导出方便使用
pub use backup::{backup_data_dir, verify_backup, BackupReport};
pub use log_store::{LogStore, PartitionMetrics, SpanFetchResult};
pub use offset_store::{OffsetEntry, OffsetStore};
pub use segment::{ReplicatedRecord, SegmentMeta, SegmentReader, SegmentWriter};
