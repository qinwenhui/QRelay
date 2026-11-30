//! TCP 服务器
//!
//! 负责监听端口、接受连接、管理连接生命周期

use anyhow::{Context, Result};
use socket2::SockRef;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::net::{TcpListener, TcpSocket};
use tokio::sync::{broadcast, Semaphore};
use tracing::{error, info, warn};

use crate::config::ServerConfig;
use crate::server::connection::{Connection, ConnectionHandler};
use crate::server::stream::ServerStream;

/// 单个监听端口的接受循环（明文与 TLS 共用；TLS 握手在连接任务内完成）。
/// 循环退出后限时回收本端口的全部连接任务。
async fn accept_loop(
    listener: TcpListener,
    tls: Option<tokio_rustls::TlsAcceptor>,
    handler: Arc<dyn ConnectionHandler + Send + Sync>,
    conn_sema: Arc<Semaphore>,
    max_conn: usize,
    max_request_bytes: u64,
    mut shutdown_rx: broadcast::Receiver<()>,
) {
    // 连接任务集（关停时追踪并回收，不再依赖进程退出兜底）
    let mut tasks: tokio::task::JoinSet<()> = tokio::task::JoinSet::new();

    loop {
        tokio::select! {
            result = listener.accept() => {
                match result {
                    Ok((stream, addr)) => {
                        // 满员时直接关闭新连接（
                        // 旧实现 max_connections 仅打日志不生效）
                        let permit = if max_conn > 0 {
                            match conn_sema.clone().try_acquire_owned() {
                                Ok(p) => Some(p),
                                Err(_) => {
                                    warn!("连接数已达上限 ({}), 拒绝新连接: {}", max_conn, addr);
                                    continue;
                                }
                            }
                        } else {
                            None
                        };

                        info!("新客户端连接: {}{}", addr, if tls.is_some() { " (TLS)" } else { "" });

                        // 启用 TCP_NODELAY 减少延迟
                        if let Err(e) = stream.set_nodelay(true) {
                            warn!("设置 TCP_NODELAY 失败: {}", e);
                        }

                        // 启用 TCP keepalive，确保能检测到死连接（如进程被 kill）
                        let sock_ref = SockRef::from(&stream);
                        if let Err(e) = sock_ref.set_keepalive(true) {
                            warn!("设置 SO_KEEPALIVE 失败: {}", e);
                        }

                        // 处理连接（permit 随连接任务结束自动释放；
                        // 每连接一个关停信号订阅，读循环可感知关停）
                        let handler = Arc::clone(&handler);
                        let conn_shutdown = shutdown_rx.resubscribe();
                        let tls = tls.clone();
                        tasks.spawn(async move {
                            let _permit = permit;
                            // TLS：握手在连接任务内完成（accept 循环不被慢握手阻塞）
                            let stream = match tls {
                                Some(acceptor) => match acceptor.accept(stream).await {
                                    Ok(s) => ServerStream::Tls(s),
                                    Err(e) => {
                                        warn!("TLS 握手失败 ({}): {}", addr, e);
                                        return;
                                    }
                                },
                                None => ServerStream::Plain(stream),
                            };
                            let mut conn =
                                Connection::new(stream, handler, conn_shutdown, max_request_bytes);
                            if let Err(e) = conn.handle().await {
                                error!("连接处理错误: {}", e);
                            }
                        });
                    }
                    Err(e) => {
                        error!("接受连接失败: {}", e);
                    }
                }
            }
            _ = shutdown_rx.recv() => {
                info!("接收到关闭信号，停止接受新连接");
                break;
            }
        }
    }

    // 停止接受：关闭监听套接字
    drop(listener);

    // 回收：关停信号已广播到每个连接（读循环退出、流关闭发 FIN），
    // 限时等待全部退出，超时部分强制回收
    let live = tasks.len();
    if live > 0 {
        info!("等待 {} 个在线连接退出（最多 5s）", live);
    }
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        if tasks.is_empty() {
            info!("全部连接任务已退出");
            break;
        }
        match tokio::time::timeout_at(deadline, tasks.join_next()).await {
            Ok(_) => {}
            Err(_) => {
                let remaining = tasks.len();
                warn!("{} 个连接任务未在 5s 内退出，强制回收", remaining);
                tasks.abort_all();
                while tasks.join_next().await.is_some() {}
                break;
            }
        }
    }
}

/// TCP 服务器
pub struct TcpServer {
    /// 配置
    config: ServerConfig,
    /// 关闭信号
    shutdown_tx: broadcast::Sender<()>,
}

impl TcpServer {
    /// 创建 TCP 服务器
    pub fn new(config: ServerConfig) -> Result<Self> {
        let (shutdown_tx, _) = broadcast::channel(1);

        Ok(Self {
            config,
            shutdown_tx,
        })
    }

    /// 启动服务器
    pub async fn start<H>(&self, handler: H) -> Result<()>
    where
        H: ConnectionHandler + Send + Sync + 'static,
    {
        let listener = self.bind(&self.config.bind_address)?;
        info!("TCP 服务器监听中: {}", self.config.bind_address);

        // TLS 监听（可选，v0.6）：配置了 server.tls 时额外监听一个 TLS 端口；
        // 明文端口行为不变（可按需只保留 TLS 端口）
        let tls = match &self.config.tls {
            Some(tls_cfg) => {
                let acceptor = crate::server::stream::build_tls_acceptor(tls_cfg)?;
                let listener = self.bind(&tls_cfg.bind_address)?;
                info!("TCP/TLS 服务器监听中: {}", tls_cfg.bind_address);
                Some((listener, acceptor))
            }
            None => None,
        };

        // 克隆共享数据
        let shutdown_rx = self.shutdown_tx.subscribe();
        let handler: Arc<dyn ConnectionHandler + Send + Sync> = Arc::new(handler);

        // 并发连接上限：max_connections 为 0 表示不限制。
        // 信号量许可与连接任务同生命周期——连接结束时释放，腾出名额。
        let max_conn = self.config.max_connections;
        let conn_sema = Arc::new(Semaphore::new(max_conn));
        if max_conn > 0 {
            info!("最大并发连接数: {}", max_conn);
        } else {
            info!("最大并发连接数: 不限制");
        }

        // 单请求帧上限：每连接解码缓冲的上界，小内存部署护栏
        let max_request_bytes = self.config.max_request_bytes;
        if max_request_bytes < crate::protocol::codec::MAX_FRAME_LEN as u64 {
            info!(
                "单请求帧上限: {} 字节（低于 64MB 绝对上限，超限帧回 1007 并断连）",
                max_request_bytes
            );
        }

        // 连接任务集（关停时追踪并回收，不再依赖进程退出兜底）
        let mut tasks: tokio::task::JoinSet<()> = tokio::task::JoinSet::new();

        // TLS accept 任务：与明文循环共享信号量与关停信号，各自回收连接
        if let Some((tls_listener, acceptor)) = tls {
            let handler = Arc::clone(&handler);
            let conn_sema = Arc::clone(&conn_sema);
            let tls_shutdown = self.shutdown_tx.subscribe();
            tasks.spawn(async move {
                accept_loop(
                    tls_listener,
                    Some(acceptor),
                    handler,
                    conn_sema,
                    max_conn,
                    max_request_bytes,
                    tls_shutdown,
                )
                .await;
                info!("TLS 监听已停止");
            });
        }

        // 明文接受连接循环（内联于 start，随关停信号退出）
        accept_loop(
            listener,
            None,
            Arc::clone(&handler),
            Arc::clone(&conn_sema),
            max_conn,
            max_request_bytes,
            shutdown_rx,
        )
        .await;

        // 回收：关停信号已广播到每个连接（读循环退出、流关闭发 FIN），
        // 限时等待全部退出，超时部分强制回收
        let live = tasks.len();
        if live > 0 {
            info!("等待 {} 个在线连接退出（最多 5s）", live);
        }
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        loop {
            if tasks.is_empty() {
                info!("全部连接任务已退出");
                break;
            }
            match tokio::time::timeout_at(deadline, tasks.join_next()).await {
                Ok(_) => {}
                Err(_) => {
                    let remaining = tasks.len();
                    warn!("{} 个连接任务未在 5s 内退出，强制回收", remaining);
                    tasks.abort_all();
                    while tasks.join_next().await.is_some() {}
                    break;
                }
            }
        }

        info!("TCP 服务器关闭完成");
        Ok(())
    }

    /// 绑定监听套接字（SO_REUSEADDR + 1024 backlog）
    fn bind(&self, addr_str: &str) -> Result<tokio::net::TcpListener> {
        let addr: SocketAddr = addr_str
            .parse()
            .with_context(|| format!("解析绑定地址失败: {}", addr_str))?;
        let socket = if addr.is_ipv6() {
            TcpSocket::new_v6()?
        } else {
            TcpSocket::new_v4()?
        };
        socket.set_reuseaddr(true)?;
        socket.bind(addr)?;
        Ok(socket.listen(1024)?)
    }

    /// 关闭服务器
    pub fn shutdown(&self) {
        let _ = self.shutdown_tx.send(());
    }
}
