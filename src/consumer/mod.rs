//! Consumer 管理模块
//!
//! 负责 Consumer 注册和 Consumer Group 管理

pub mod group;

// 重新导出方便使用
pub use group::{Consumer, ConsumerGroupManager};
