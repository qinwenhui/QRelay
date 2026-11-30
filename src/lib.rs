//! QRelay - 轻量级消息中间件
//!
//! QRelay 是一个轻量级的消息代理，支持：
//! - Topic/Partition 分区机制
//! - Consumer Group 消费组（组内负载均衡）
//! - 持久化 + Offset 管理
//! - 多生产者、多消费者
//! - 认证与 ACL / TLS 双监听 / 长轮询 FETCH / 磁盘水位防护（v0.6）

pub mod auth;
pub mod banner;
pub mod cluster;
pub mod config;
pub mod connection_tracker;
pub mod consumer;
pub mod disk_guard;
pub mod error;
pub mod logging;
pub mod metrics;
pub mod protocol;
pub mod quota;
pub mod replication;
pub mod runtime;
pub mod server;
pub mod storage;

/// 排障追踪开关（QRELAY_TRACE_FETCH=1）：存储读路径关键分支 eprintln。
/// 进程首查后缓存，未启用时热路径仅一次原子读。
pub(crate) fn trace_enabled() -> bool {
    use std::sync::atomic::{AtomicU8, Ordering};
    static STATE: AtomicU8 = AtomicU8::new(0);
    match STATE.load(Ordering::Relaxed) {
        0 => {
            let on = std::env::var_os("QRELAY_TRACE_FETCH")
                .map(|v| v == "1")
                .unwrap_or(false);
            STATE.store(if on { 2 } else { 1 }, Ordering::Relaxed);
            on
        }
        2 => true,
        _ => false,
    }
}
