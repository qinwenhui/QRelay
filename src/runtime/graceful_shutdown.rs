//! 优雅关闭与信号处理模块
//!
//! 负责处理进程的优雅退出，确保所有连接和资源被正确清理；
//! v0.9.1 起另带 **SIGHUP 配置热重载**通道（Unix）：
//! `kill -HUP <pid>` → 重读配置文件，热应用 `log.level` 与 `auth.tokens`
//! 两段（其余段提示需重启）。Windows 无 SIGHUP，热重载不可用（重启生效）。

use tokio::sync::watch;
use tracing::info;
// warn 仅在 Unix 的 SIGHUP 注册失败分支使用
#[cfg(unix)]
use tracing::warn;

/// 优雅关闭管理器
pub struct GracefulShutdown {
    shutdown_tx: watch::Sender<()>,
    shutdown_rx: watch::Receiver<()>,
    /// SIGHUP 通知（与关停通道分离：一次关停、可多次热加载）；
    /// Windows 无 SIGHUP，发送端只在 Unix 信号任务里读（编译告警抑制）
    #[cfg_attr(not(unix), allow(dead_code))]
    hup_tx: watch::Sender<()>,
    hup_rx: watch::Receiver<()>,
}

impl GracefulShutdown {
    /// 创建新的优雅关闭管理器
    pub fn new() -> Self {
        let (shutdown_tx, shutdown_rx) = watch::channel(());
        let (hup_tx, hup_rx) = watch::channel(());
        Self {
            shutdown_tx,
            shutdown_rx,
            hup_tx,
            hup_rx,
        }
    }

    /// 获取关闭信号的接收端
    pub fn receiver(&mut self) -> watch::Receiver<()> {
        self.shutdown_rx.clone()
    }

    /// 获取 SIGHUP 热重载信号的接收端（v0.9.1）
    pub fn receiver_reload(&mut self) -> watch::Receiver<()> {
        self.hup_rx.clone()
    }

    /// 触发关闭
    pub fn shutdown(&self) {
        info!("触发优雅关闭...");
        let _ = self.shutdown_tx.send(());
    }

    /// 关停句柄（可克隆）：供嵌入方 / 测试在 `run` 运行期间从外部触发优雅关停
    pub fn handle(&self) -> ShutdownHandle {
        ShutdownHandle {
            shutdown_tx: self.shutdown_tx.clone(),
        }
    }

    /// 启动信号监听：Ctrl+C 关停；SIGHUP 热重载（Unix）
    pub fn start_signal_handler(&self) {
        let shutdown_tx = self.shutdown_tx.clone();
        tokio::spawn(async move {
            tokio::signal::ctrl_c().await.expect("监听Ctrl+C信号失败");
            info!("收到Ctrl+C信号，开始优雅关闭...");
            let _ = shutdown_tx.send(());
        });

        // v0.9.1：SIGHUP → 配置热重载（log.level + auth.tokens）
        #[cfg(unix)]
        {
            let hup_tx = self.hup_tx.clone();
            tokio::spawn(async move {
                use tokio::signal::unix::{signal, SignalKind};
                let mut stream = match signal(SignalKind::hangup()) {
                    Ok(s) => s,
                    Err(e) => {
                        warn!("注册 SIGHUP 监听失败（热重载不可用）: {}", e);
                        return;
                    }
                };
                loop {
                    if stream.recv().await.is_some() {
                        info!("[Reload] 收到 SIGHUP，重读配置文件...");
                        let _ = hup_tx.send(());
                    } else {
                        return; // 流关闭（进程退出中）
                    }
                }
            });
        }
    }
}

impl Default for GracefulShutdown {
    fn default() -> Self {
        Self::new()
    }
}

/// 关停句柄（可克隆、跨任务）：从外部触发优雅关停，与 Ctrl+C / SIGINT 走
/// 同一条路径（`Runtime::run` 收到后回收连接、最终 flush、正常返回）。
#[derive(Clone)]
pub struct ShutdownHandle {
    shutdown_tx: watch::Sender<()>,
}

impl ShutdownHandle {
    /// 触发优雅关停（等价于收到 SIGINT；重复调用无副作用）
    pub fn shutdown(&self) {
        info!("触发优雅关闭...");
        let _ = self.shutdown_tx.send(());
    }
}
