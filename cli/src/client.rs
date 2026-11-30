//! TCP 客户端封装
//!
//! 封装与 QRelay Broker 的 TCP/TLS 连接和消息收发（v0.6：TLS 与 token 认证）。
//!
//! - `--tls`：连接服务端 TLS 监听端口（rustls，系统根证书校验）；
//!   自签证书用 `--tls-insecure` 跳过校验（仅限内网/测试）；
//! - `--token`：连接后第一个消息发 AUTH；服务端认证未启用时不必传。

use anyhow::{Context, Result};
use qrelay::protocol::codec::Decoder;
use qrelay::protocol::{ClientMessage, ServerMessage};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context as TaskContext, Poll};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio::net::TcpStream;

/// 默认连接地址
const DEFAULT_ADDR: &str = "127.0.0.1:15367";

/// 连接选项（CLI 全局旗标聚合）
#[derive(Debug, Clone, Default)]
pub struct ConnectOptions {
    /// Broker 地址（空串用默认）
    pub address: String,
    /// 认证 token（None = 不发 AUTH）
    pub token: Option<String>,
    /// 使用 TLS
    pub tls: bool,
    /// TLS 跳过证书校验（自签证书）
    pub tls_insecure: bool,
}

/// 客户端流：明文 TCP 或 TLS
enum ClientStream {
    Plain(TcpStream),
    Tls(tokio_rustls::client::TlsStream<TcpStream>),
}

impl AsyncRead for ClientStream {
    fn poll_read(self: Pin<&mut Self>, cx: &mut TaskContext<'_>, buf: &mut ReadBuf<'_>) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            ClientStream::Plain(s) => Pin::new(s).poll_read(cx, buf),
            ClientStream::Tls(s) => Pin::new(s).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for ClientStream {
    fn poll_write(self: Pin<&mut Self>, cx: &mut TaskContext<'_>, buf: &[u8]) -> Poll<std::io::Result<usize>> {
        match self.get_mut() {
            ClientStream::Plain(s) => Pin::new(s).poll_write(cx, buf),
            ClientStream::Tls(s) => Pin::new(s).poll_write(cx, buf),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            ClientStream::Plain(s) => Pin::new(s).poll_flush(cx),
            ClientStream::Tls(s) => Pin::new(s).poll_flush(cx),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            ClientStream::Plain(s) => Pin::new(s).poll_shutdown(cx),
            ClientStream::Tls(s) => Pin::new(s).poll_shutdown(cx),
        }
    }
}

/// QRelay TCP 客户端
pub struct QRelayClient {
    stream: ClientStream,
    decoder: Decoder,
    /// 常驻读缓冲：旧实现每收一帧都新分配 8KB 并按 8KB 分片读
    /// ——1MiB 的 FETCH 应答要 128 次 read；现按连接复用 64KB（16 次）
    read_buf: Vec<u8>,
}

/// 每连接常驻读缓冲大小
const READ_BUF_SIZE: usize = 64 * 1024;

impl QRelayClient {
    /// 连接到 QRelay Broker（带 TLS / token 选项）
    pub async fn connect(opts: &ConnectOptions) -> Result<Self> {
        let address = if opts.address.is_empty() {
            DEFAULT_ADDR.to_string()
        } else {
            opts.address.clone()
        };

        let tcp = TcpStream::connect(&address)
            .await
            .with_context(|| format!("Failed to connect to {}", address))?;
        tcp.set_nodelay(true).ok();

        let stream = if opts.tls {
            let tls_stream = Self::tls_handshake(tcp, &address, opts.tls_insecure).await?;
            ClientStream::Tls(tls_stream)
        } else {
            ClientStream::Plain(tcp)
        };

        let mut client = Self {
            stream,
            decoder: Decoder::new(),
            read_buf: vec![0u8; READ_BUF_SIZE],
        };

        // 认证：连接后第一个消息（服务端启用认证时必须；未启用时服务端会
        // 明确报错提示，这里只在给了 token 时才发）
        if let Some(token) = &opts.token {
            client.auth(token).await?;
        }

        Ok(client)
    }

    /// TLS 握手（服务端名取地址 host 部分；insecure = 接受任意证书）
    async fn tls_handshake(
        tcp: TcpStream,
        address: &str,
        insecure: bool,
    ) -> Result<tokio_rustls::client::TlsStream<TcpStream>> {
        let host = address
            .rsplit(':')
            .next_back()
            .map(|s| s.to_string())
            .unwrap_or_else(|| address.to_string());

        let builder = rustls::ClientConfig::builder();
        let config = if insecure {
            // 自签证书：接受任意服务端证书（危险选项，仅限内网/测试）
            builder
                .dangerous()
                .with_custom_certificate_verifier(Arc::new(danger::NoVerify))
                .with_no_client_auth()
        } else {
            let mut roots = rustls::RootCertStore::empty();
            for cert in rustls_native_certs::load_native_certs()? {
                roots.add(cert).ok();
            }
            builder
                .with_root_certificates(roots)
                .with_no_client_auth()
        };
        let connector = tokio_rustls::TlsConnector::from(Arc::new(config));
        let server_name = rustls::pki_types::ServerName::try_from(host.clone())
            .with_context(|| format!("Invalid TLS server name '{}'", host))?
            .to_owned();
        connector
            .connect(server_name, tcp)
            .await
            .with_context(|| format!("TLS handshake with {} failed", address))
    }

    /// 发送 AUTH 并校验应答
    async fn auth(&mut self, token: &str) -> Result<()> {
        let resp = self
            .send(&ClientMessage::Auth { token: token.to_string() })
            .await?;
        match resp {
            ServerMessage::AuthOk { principal } => {
                eprintln!("Authenticated as '{}'", principal);
                Ok(())
            }
            ServerMessage::Error { code, message } => {
                anyhow::bail!("Authentication failed ({}): {}", code, message)
            }
            other => anyhow::bail!("Unexpected response to AUTH: {:?}", other),
        }
    }

    /// 协商 Span 应答：本连接 FETCH 应答改 0x10 原始字节直通
    /// （parse 侧透明解码，业务无感）。老服务端 1007 → 降级照样能用
    pub async fn negotiate_span(&mut self) -> Result<()> {
        match self.send(&ClientMessage::SpanFetch { enable: true }).await? {
            ServerMessage::SpanFetchOk { enabled } => {
                if !enabled {
                    anyhow::bail!("server declined SPAN_FETCH");
                }
                Ok(())
            }
            ServerMessage::Error { code, .. } if code == 1007 => {
                eprintln!("server does not support SPAN_FETCH, falling back to 0x06");
                Ok(())
            }
            other => anyhow::bail!("Unexpected response to SPAN_FETCH: {:?}", other),
        }
    }

    /// 发送消息并等待响应。
    ///
    /// 热路径消息（Produce / ProduceBatch / Fetch）自动用二进制线格式
    /// （v0.5，服务端应答跟随请求格式）；其余类型与名字超长场景回退 JSON。
    pub async fn send(&mut self, msg: &ClientMessage) -> Result<ServerMessage> {
        // 序列化：二进制优先（encode_client 返回 None 的类型走 JSON）
        let payload = qrelay::protocol::binfmt::encode_client(msg)
            .unwrap_or_else(|| serde_json::to_vec(msg).expect("ServerMessage 序列化不会失败"));

        // 编码（Length-prefixed）
        let encoded = qrelay::protocol::codec::encode(&payload);

        // 发送
        self.stream
            .write_all(&encoded)
            .await
            .context("Failed to send message")?;

        // 接收响应
        self.recv_response().await
    }

    /// 接收响应消息（v0.5 双格式自动识别：二进制应答走 binfmt，其余 JSON）
    async fn recv_response(&mut self) -> Result<ServerMessage> {
        loop {
            let n = self
                .stream
                .read(&mut self.read_buf)
                .await
                .context("Failed to read response")?;

            if n == 0 {
                anyhow::bail!("Connection closed by server");
            }

            self.decoder.push(&self.read_buf[..n]);

            if let Some(msg_data) = self.decoder.decode()? {
                let resp = qrelay::protocol::binfmt::parse_server(&msg_data)
                    .map_err(|e| anyhow::anyhow!("Failed to parse response: {}", e))?;
                return Ok(resp);
            }
            // 继续接收...
        }
    }
}

/// 跳过证书校验的实现（--tls-insecure）
mod danger {
    use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
    use rustls::pki_types::{CertificateDer, ServerName, UnixTime};

    #[derive(Debug)]
    pub(super) struct NoVerify;

    impl ServerCertVerifier for NoVerify {
        fn verify_server_cert(
            &self,
            _end_entity: &CertificateDer<'_>,
            _intermediates: &[CertificateDer<'_>],
            _server_name: &ServerName<'_>,
            _ocsp_response: &[u8],
            _now: UnixTime,
        ) -> Result<ServerCertVerified, rustls::Error> {
            Ok(ServerCertVerified::assertion())
        }

        fn verify_tls12_signature(
            &self,
            _message: &[u8],
            _cert: &CertificateDer<'_>,
            _dss: &rustls::DigitallySignedStruct,
        ) -> Result<HandshakeSignatureValid, rustls::Error> {
            Ok(HandshakeSignatureValid::assertion())
        }

        fn verify_tls13_signature(
            &self,
            _message: &[u8],
            _cert: &CertificateDer<'_>,
            _dss: &rustls::DigitallySignedStruct,
        ) -> Result<HandshakeSignatureValid, rustls::Error> {
            Ok(HandshakeSignatureValid::assertion())
        }

        fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
            vec![
                rustls::SignatureScheme::RSA_PKCS1_SHA256,
                rustls::SignatureScheme::ECDSA_NISTP256_SHA256,
                rustls::SignatureScheme::ED25519,
                rustls::SignatureScheme::RSA_PSS_SHA256,
                rustls::SignatureScheme::RSA_PKCS1_SHA384,
                rustls::SignatureScheme::ECDSA_NISTP384_SHA384,
                rustls::SignatureScheme::RSA_PSS_SHA384,
                rustls::SignatureScheme::RSA_PSS_SHA512,
                rustls::SignatureScheme::RSA_PKCS1_SHA512,
            ]
        }
    }
}
