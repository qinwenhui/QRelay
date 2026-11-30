//! TCP 连接处理
//!
//! 负责处理单个客户端连接的消息收发

use anyhow::{Context, Result};
use bytes::BytesMut;
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::broadcast;
use tracing::{debug, error, info, warn};

use crate::protocol::codec::Decoder;
use crate::protocol::{ClientMessage, ServerMessage};
use crate::server::stream::ServerStream;

/// 单个连接处理器
pub struct Connection {
    /// 连接流（明文 TCP 或 TLS，v0.6 起统一抽象）
    stream: ServerStream,
    /// 地址
    addr: String,
    /// 解码器
    decoder: Decoder,
    /// 消息处理器（Arc 引用以共享）
    handler: Arc<dyn ConnectionHandler + Send + Sync>,
    /// 服务器关停信号（读循环感知关停，主动关闭而非进程退出回收）
    shutdown_rx: broadcast::Receiver<()>,
    /// v0.8 传输压缩：本连接已协商（发过 CompressionOk）→ 二进制
    /// FetchResponse 记录块满阈值压 0x0F。连接级状态，断开即失效。
    fetch_lz4: bool,
}

impl Connection {
    /// 创建新连接
    ///
    /// `max_request_bytes`：单请求帧上限（`server.max_request_bytes`）。
    /// 服务端为每条连接最多缓冲一帧，上限即每连接的解码缓冲上界——
    /// 小内存部署的内存护栏（Luckfox 34MB 板合法 1MB 帧 ×
    /// 4 连接曾把匿名内存推到 16.4MB 触发 OOM kill；缺省 64MB 行为不变）。
    pub fn new(
        stream: ServerStream,
        handler: Arc<dyn ConnectionHandler + Send + Sync>,
        shutdown_rx: broadcast::Receiver<()>,
        max_request_bytes: u64,
    ) -> Self {
        let addr = match &stream {
            ServerStream::Plain(s) => s.peer_addr(),
            ServerStream::Tls(s) => s.get_ref().0.peer_addr(),
        }
        .map(|a| a.to_string())
        .unwrap_or_else(|_| "unknown".to_string());

        Self {
            stream,
            addr,
            decoder: Decoder::with_limit(max_request_bytes as usize),
            handler,
            shutdown_rx,
            fetch_lz4: false,
        }
    }

    /// 处理连接
    pub async fn handle(&mut self) -> Result<()> {
        info!("客户端连接: {}", self.addr);
        // v0.6.1：连接打开即计数（含未发任何消息的连接）
        self.handler.on_connection_open(&self.addr).await;

        let mut buf = vec![0u8; 8192];
        let result = self.handle_loop(&mut buf).await;

        // 无论成功还是失败，都通知 on_disconnect
        debug!(
            "[Connection] handle_loop 结束, result={:?}, 调用 on_disconnect",
            result
        );
        self.handler.on_disconnect(&self.addr).await;

        result
    }

    /// 消息处理循环
    async fn handle_loop(&mut self, buf: &mut [u8]) -> Result<()> {
        loop {
            // 读取数据（与关停信号竞争——服务器关停时主动退出，
            // 流随 drop 关闭并向对端发 FIN，而非被进程退出强行回收）
            let n = tokio::select! {
                r = self.stream.read(buf) => r.context("读取连接数据失败")?,
                _ = self.shutdown_rx.recv() => {
                    info!("服务器关停，关闭连接: {}", self.addr);
                    return Ok(());
                }
            };

            if n == 0 {
                info!("客户端断开: {}", self.addr);
                return Ok(());
            }

            // 放入解码器
            self.decoder.push(&buf[..n]);

            // 循环处理所有完整消息
            while let Some(msg_data) = self.decode_one().await? {
                // 解析（v0.5 起双格式自动识别：首字节 0x01/0x02/0x05 走二进制
                // 线格式，其余 JSON 两阶段直通——见 protocol::binfmt / messages）
                let binary = crate::protocol::binfmt::is_client_binary(&msg_data);
                let client_msg = match crate::protocol::parse_client_message(&msg_data) {
                    Ok(msg) => msg,
                    Err(e) => {
                        // 解析失败的帧：回 1007（JSON，错误应答恒 JSON）说明原因，
                        // 连接保持。帧由长度前缀定界，坏帧不影响后续帧的边界。
                        // 此前这里直接以 Err 结束读循环——JSON 不合法 / 缺必填字段 /
                        // 未知消息类型一律静默断连，对端拿不到任何应答，与协议文档
                        // "畸形输入 1007" 的约定和二进制路径（handler 层 1007、连接
                        // 保持）不一致；新客户端对老服务端发新消息类型时，靠这个
                        // 应答才能优雅降级（SDK 的压缩 / Span 协商均按 1007 降级）
                        let brief = format!("invalid client message: {}", brief_text(&e.to_string()));
                        warn!(
                            "[Connection] {} 无法解析客户端消息（已回 1007，连接保持）: {}",
                            self.addr, brief
                        );
                        let code = crate::error::ErrorCode::PROTOCOL_ERROR.0;
                        self.handler.on_connection_error(code).await;
                        let error_resp = ServerMessage::Error {
                            code,
                            message: brief,
                        };
                        self.send_response(&error_resp, false).await?;
                        continue;
                    }
                };

                debug!("收到消息: {:?}", client_msg);

                // 连接追踪：Connect 消息时触发 on_connect
                if matches!(client_msg, ClientMessage::Connect { .. }) {
                    self.handler.on_connect(&self.addr, &client_msg).await;
                }

                // 处理消息（传连接地址：认证会话按连接记，v0.6）
                match self.handler.handle_message(&self.addr, &client_msg).await {
                    Ok(None) => {
                        // 有些消息不需要响应
                    }
                    Ok(response) => {
                        // 发送响应（热路径应答跟随请求格式：二进制请求→二进制
                        // 应答；错误与管理类应答永远 JSON，客户端自动识别）
                        if let Some(resp) = response {
                            // v0.8：协商确认落定后，本连接后续 FetchResponse 进入可压缩模式
                            if matches!(resp, ServerMessage::CompressionOk { .. }) {
                                self.fetch_lz4 = true;
                            }
                            self.send_response(&resp, binary).await?;
                        }
                    }
                    Err(e) => {
                        error!("处理消息失败: {}", e);
                        // 根因是 I/O 错误（存储读写失败）→ 1006，客户端据此退避重试
                        // 并告警；其余是请求无法执行（如同一 client_id 加入第二个组）
                        // → 1007。此前一律 1007：磁盘故障会被客户端当成不可重试的
                        // 协议错误
                        let code = internal_error_code(&e);
                        self.handler.on_connection_error(code).await;
                        let error_resp = ServerMessage::Error {
                            code,
                            message: brief_text(&format!("{:#}", e)),
                        };
                        self.send_response(&error_resp, false).await?;
                    }
                }
            }
        }
    }

    /// 解码一条完整消息；帧超限（长度前缀声明超过 max_request_bytes
    /// 或协议绝对上限 64MB）时**先回 1007 再关闭连接**——客户端能收到
    /// 明确原因（"帧长度 N 超过上限 M 字节"）而不是无解释的 TCP 断开。
    async fn decode_one(&mut self) -> Result<Option<BytesMut>> {
        match self.decoder.decode() {
            Ok(frame) => Ok(frame),
            Err(e) => {
                error!("[Connection] {} 帧超限/解码失败: {}", self.addr, e);
                let code = crate::error::ErrorCode::PROTOCOL_ERROR.0;
                self.handler.on_connection_error(code).await;
                let error_resp = ServerMessage::Error {
                    code,
                    message: brief_text(&e.to_string()),
                };
                // 尽力送达后随 Err 关闭连接（写失败不影响关停语义）
                let _ = self.send_response(&error_resp, false).await;
                Err(e.context("解码消息失败"))
            }
        }
    }

    /// 发送响应。`binary` = 请求为二进制线格式：三类热路径应答
    /// （ProduceAck / ProduceBatchAck / FetchResponse）以二进制编码，
    /// 其余类型与所有错误应答回退 JSON（encode_server 返回 None）。
    /// v0.8：协商过压缩的连接，FetchResponse 记录块满阈值压 0x0F
    /// （不足阈值/压不动逐帧回退 0x06）。
    async fn send_response(&mut self, msg: &ServerMessage, binary: bool) -> Result<()> {
        let payload = match crate::protocol::binfmt::encode_server(msg, binary, self.fetch_lz4) {
            Some(p) => p,
            None => serde_json::to_vec(msg)?,
        };
        let encoded = crate::protocol::codec::encode(&payload);

        self.stream
            .write_all(&encoded)
            .await
            .context("发送响应失败")?;

        Ok(())
    }
}

/// 错误应答里的 message：截断并去掉控制字符。message 可能回显对端提供的内容
/// （未知消息类型的类型名），不能让它把应答或日志撑大、伪造日志行
fn brief_text(text: &str) -> String {
    const MAX: usize = 200;
    let visible = || text.chars().filter(|c| !c.is_control());
    let mut s: String = visible().take(MAX).collect();
    if visible().count() > MAX {
        s.push('…');
    }
    s
}

/// 处理器内部错误 → 错误码：根因是 I/O 错误（存储读写失败）→ 1006
/// STORAGE_WRITE_FAIL，客户端应退避重试并告警；其余是请求无法执行（如同一
/// client_id 加入第二个消费组）→ 1007
fn internal_error_code(e: &anyhow::Error) -> i32 {
    if e.root_cause().downcast_ref::<std::io::Error>().is_some() {
        crate::error::ErrorCode::STORAGE_WRITE_FAIL.0
    } else {
        crate::error::ErrorCode::PROTOCOL_ERROR.0
    }
}

/// 连接处理器 trait
#[async_trait::async_trait]
pub trait ConnectionHandler: Send + Sync {
    /// 处理客户端消息（`addr` 为连接唯一键——认证会话按连接记录，v0.6）
    async fn handle_message(
        &self,
        addr: &str,
        msg: &ClientMessage,
    ) -> Result<Option<ServerMessage>>;

    /// 连接层产生了错误应答（消息无法解析 / 帧超限 / 处理器内部错误）。
    /// 默认不做事；`MessageHandler` 实现为计入 `qrelay_errors_total`
    async fn on_connection_error(&self, _code: i32) {}

    /// 连接断开回调
    async fn on_disconnect(&self, _addr: &str) {}

    /// 连接建立回调（可选）
    async fn on_connect(&self, _addr: &str, _msg: &ClientMessage) {}

    /// 连接任务启动回调（可选，v0.6.1 metrics：连接 gauge +1）
    async fn on_connection_open(&self, _addr: &str) {}
}

#[cfg(test)]
mod tests {
    use super::*;
    use anyhow::Context as _;

    #[test]
    fn internal_error_code_distinguishes_io_failures() {
        // 请求无法执行（纯字符串错误）→ 1007
        assert_eq!(
            internal_error_code(&anyhow::anyhow!("Consumer c1 is already in group g1")),
            1007
        );
        // 存储读写失败（根因 io::Error，任意层 context 包装）→ 1006
        let e = Err::<(), _>(std::io::Error::other("No space left on device (os error 28)"))
            .context("追加失败")
            .context("处理失败")
            .unwrap_err();
        assert_eq!(internal_error_code(&e), 1006);
    }

    #[test]
    fn brief_text_truncates_and_strips_control_chars() {
        assert_eq!(brief_text("plain"), "plain");
        assert_eq!(brief_text("a\nb\r\nc\u{0}"), "abc");
        let brief = brief_text(&"x".repeat(5000));
        assert_eq!(brief.chars().count(), 201);
        assert!(brief.ends_with('…'));
        // 被去掉的控制字符不占配额
        assert_eq!(brief_text(&"\n".repeat(5000)), "");
    }
}
