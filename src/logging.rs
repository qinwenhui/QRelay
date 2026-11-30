//! 日志初始化与热调级（v0.9.1）
//!
//! 日志层带 reload Handle：SIGHUP 热重载时用 `set_level` 换 EnvFilter
//! 指令，无需重启进程。优先级：
//! - **启动时**：`RUST_LOG` 环境变量优先（调试用），`log.level` 配置兜底；
//! - **热调级**（SIGHUP）：一律换成新的 `log.level`（RUST_LOG 只在启动时
//!   生效——热加载语义就是"以配置文件为准"）。
//!
//! Handle 经闭包擦除具体 subscriber 类型后存进 OnceLock（进程一次），
//! lib 内任何位置可 `set_level`，不向 Runtime 传句柄。

use std::sync::OnceLock;

use tracing_subscriber::{fmt, prelude::*, reload, EnvFilter};

type ReloadFn = Box<dyn Fn(&str) -> Result<(), String> + Send + Sync>;

static RELOAD: OnceLock<ReloadFn> = OnceLock::new();

/// 初始化全局日志（进程一次，main 启动期调用）
pub fn init(level: &str) {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new(level));

    let (filter_layer, handle) = reload::Layer::new(filter);
    tracing_subscriber::registry()
        .with(fmt::layer().with_target(true).with_thread_ids(true))
        .with(filter_layer)
        .init();

    let _ = RELOAD.set(Box::new(move |lvl: &str| {
        let filter = EnvFilter::try_new(lvl)
            .map_err(|e| format!("无法解析日志级别指令 '{}': {}", lvl, e))?;
        handle
            .reload(filter)
            .map_err(|e| format!("日志层替换失败: {}", e))
    }));
}

/// 热调级：换成新的 level 指令（如 "info"/"debug"/"qrelay=trace"）。
/// 级别非法或日志层未初始化时返回 Err（调用方 warn 并保持原级别）。
pub fn set_level(level: &str) -> Result<(), String> {
    RELOAD
        .get()
        .ok_or_else(|| "日志层未初始化（logging::init 未调用）".to_string())?(level)
}
