//! 连接层：TCP/TLS + AUTH + 可选传输压缩协商 + 双格式收发
//!
//! 从 CLI 客户端泛化而来（去掉 CLI 假设）：
//! - 热路径消息（Produce/ProduceBatch/Fetch）自动走二进制线格式（v0.5），
//!   `send_raw` 支持直接投递 binfmt 构建器产物（含 durable 0x07/0x08、
//!   LZ4 0x0E 帧）；
//! - 应答双格式自动识别（含 0x0F 压缩应答透明解压，协商过即可能收到）；
//! - `compression: true` 时连接后协商 LZ4：老服务端（1007）自动降级
//!   不压缩，不报错——与灾备复制同一兼容策略。

use crate::error::{SdkError, SdkResult};
use qrelay::protocol::codec::Decoder;
use qrelay::protocol::{ClientMessage, ServerMessage};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context as TaskContext, Poll};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio::net::TcpStream;

/// 默认连接地址
pub const DEFAULT_ADDRESS: &str = "127.0.0.1:15367";

/// 连接选项
///
/// ```no_run
/// use qrelay_sdk::ConnectionOptions;
/// let opts = ConnectionOptions::new("10.0.0.1:15367")
///     .with_token("secret")
///     .with_compression();
/// ```
#[derive(Debug, Clone)]
pub struct ConnectionOptions {
    /// Broker 地址（host:port）
    pub address: String,
    /// 认证 token（None = 不发 AUTH；服务端未启用认证时无需）
    pub token: Option<String>,
    /// 使用 TLS（连服务端 TLS 监听端口）
    pub tls: bool,
    /// TLS 跳过证书校验（自签证书，仅限内网/测试）
    pub tls_insecure: bool,
    /// 协商传输压缩（FETCH 应答 0x0F；老服务端自动降级）
    pub compression: bool,
    /// 协商 Span 应答（FETCH 应答 0x10 原始字节直通，服务端
    /// 组帧成本降一个量级；应答透明解码，业务代码无感）。老服务端
    /// 1007 自动降级。注意：span 优先于压缩——同时开启时 FETCH 应答
    /// 不压缩（生产方向 0x0E 不受影响）
    pub span: bool,
}

impl Default for ConnectionOptions {
    fn default() -> Self {
        ConnectionOptions {
            address: DEFAULT_ADDRESS.to_string(),
            token: None,
            tls: false,
            tls_insecure: false,
            compression: false,
            span: false,
        }
    }
}

impl ConnectionOptions {
    pub fn new(address: &str) -> Self {
        ConnectionOptions {
            address: address.to_string(),
            ..Default::default()
        }
    }

    pub fn with_token(mut self, token: &str) -> Self {
        self.token = Some(token.to_string());
        self
    }

    pub fn with_tls(mut self, insecure: bool) -> Self {
        self.tls = true;
        self.tls_insecure = insecure;
        self
    }

    pub fn with_compression(mut self) -> Self {
        self.compression = true;
        self
    }

    pub fn with_span(mut self) -> Self {
        self.span = true;
        self
    }
}

/// 客户端流：明文 TCP 或 TLS
enum ClientStream {
    Plain(TcpStream),
    Tls(tokio_rustls::client::TlsStream<TcpStream>),
}

impl AsyncRead for ClientStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            ClientStream::Plain(s) => Pin::new(s).poll_read(cx, buf),
            ClientStream::Tls(s) => Pin::new(s).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for ClientStream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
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

/// 与单个 Broker 的一条连接（请求-应答严格配对：一条连接同时只能有
/// 一个在途请求——多路复用请开多条连接）
/// 每连接常驻读缓冲大小
const READ_BUF_SIZE: usize = 64 * 1024;

pub struct QRelayConnection {
    stream: ClientStream,
    decoder: Decoder,
    /// 常驻读缓冲：旧实现每收一帧都新分配并清零 64KB——小应答
    /// （生产确认）白付一次分配清零，1MiB 应答再付 16 次 read；现按连接复用
    read_buf: Vec<u8>,
    /// 协商成功 = 服务端会对 FETCH 应答发 0x0F 压缩帧（parse 侧无需
    /// 感知，透明解压）；生产方向 0x0E 无需协商随时可用
    pub(crate) compression: bool,
}

impl QRelayConnection {
    /// 建立连接（TCP/TLS → AUTH → 可选 Compression 协商）
    pub async fn connect(opts: &ConnectionOptions) -> SdkResult<Self> {
        let tcp = TcpStream::connect(&opts.address).await.map_err(|e| {
            SdkError::Io(std::io::Error::new(
                e.kind(),
                format!("connect {}: {}", opts.address, e),
            ))
        })?;
        tcp.set_nodelay(true).ok();

        let stream = if opts.tls {
            ClientStream::Tls(Self::tls_handshake(tcp, &opts.address, opts.tls_insecure).await?)
        } else {
            ClientStream::Plain(tcp)
        };

        let mut conn = QRelayConnection {
            stream,
            decoder: Decoder::new(),
            read_buf: vec![0u8; READ_BUF_SIZE],
            compression: false,
        };

        // 认证：连接后第一个消息（服务端启用认证时必须）
        if let Some(token) = &opts.token {
            conn.auth(token).await?;
        }

        // 压缩协商：老服务端 1007 → 静默降级（不压缩照样能用）
        if opts.compression {
            match conn
                .send(&ClientMessage::Compression {
                    codecs: vec!["lz4".to_string()],
                })
                .await?
            {
                ServerMessage::CompressionOk { .. } => conn.compression = true,
                ServerMessage::Error { code, .. } if code == 1007 => { /* 老服务端：降级 */ }
                ServerMessage::Error { code, message } => {
                    return Err(SdkError::Server { code, message })
                }
                other => {
                    return Err(SdkError::Protocol(format!(
                        "unexpected response to COMPRESSION: {:?}",
                        other
                    )))
                }
            }
        }

        // Span 应答协商：老服务端 1007 → 静默降级（0x06 照样能用）。
        // 应答在 parse 侧透明解码为普通 FetchResponse，业务代码无感
        if opts.span {
            match conn.send(&ClientMessage::SpanFetch { enable: true }).await? {
                ServerMessage::SpanFetchOk { .. } => {}
                ServerMessage::Error { code, .. } if code == 1007 => { /* 老服务端：降级 */ }
                ServerMessage::Error { code, message } => {
                    return Err(SdkError::Server { code, message })
                }
                other => {
                    return Err(SdkError::Protocol(format!(
                        "unexpected response to SPAN_FETCH: {:?}",
                        other
                    )))
                }
            }
        }

        Ok(conn)
    }

    async fn tls_handshake(
        tcp: TcpStream,
        address: &str,
        insecure: bool,
    ) -> SdkResult<tokio_rustls::client::TlsStream<TcpStream>> {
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
            builder.with_root_certificates(roots).with_no_client_auth()
        };
        let connector = tokio_rustls::TlsConnector::from(Arc::new(config));
        let server_name = rustls::pki_types::ServerName::try_from(host.clone())
            .map_err(|_| SdkError::Protocol(format!("invalid TLS server name '{}'", host)))?
            .to_owned();
        connector.connect(server_name, tcp).await.map_err(|e| {
            SdkError::Io(std::io::Error::new(
                std::io::ErrorKind::ConnectionAborted,
                format!("TLS handshake with {} failed: {}", address, e),
            ))
        })
    }

    /// 发送 AUTH 并校验应答
    async fn auth(&mut self, token: &str) -> SdkResult<()> {
        match self
            .send(&ClientMessage::Auth {
                token: token.to_string(),
            })
            .await?
        {
            ServerMessage::AuthOk { .. } => Ok(()),
            ServerMessage::Error { code, message } => {
                Err(SdkError::Auth(format!("{}: {}", code, message)))
            }
            other => Err(SdkError::Protocol(format!(
                "unexpected response to AUTH: {:?}",
                other
            ))),
        }
    }

    /// 发送消息（冷路径/管理面）：热路径类型自动二进制，其余 JSON；
    /// 服务端 Error 应答原样返回（由调用方决定如何映射）
    pub async fn send(&mut self, msg: &ClientMessage) -> SdkResult<ServerMessage> {
        let payload = qrelay::protocol::binfmt::encode_client(msg)
            .unwrap_or_else(|| serde_json::to_vec(msg).expect("ClientMessage 序列化不会失败"));
        self.send_raw(payload).await
    }

    /// 发送消息，把服务端 Error 应答映射为 [`SdkError::Server`]
    pub async fn request(&mut self, msg: &ClientMessage) -> SdkResult<ServerMessage> {
        match self.send(msg).await? {
            ServerMessage::Error { code, message } => Err(SdkError::Server { code, message }),
            resp => Ok(resp),
        }
    }

    /// 投递已编码的 payload（binfmt 构建器产物，二进制热路径专用）并等待应答
    pub async fn send_raw(&mut self, payload: Vec<u8>) -> SdkResult<ServerMessage> {
        let frame = qrelay::protocol::codec::encode(&payload);
        self.stream
            .write_all(&frame)
            .await
            .map_err(|e| SdkError::Io(std::io::Error::new(e.kind(), format!("send: {}", e))))?;
        self.recv_response().await
    }

    /// 接收一帧应答（双格式自动识别：二进制/压缩走 binfmt，其余 JSON）
    async fn recv_response(&mut self) -> SdkResult<ServerMessage> {
        loop {
            let n = self
                .stream
                .read(&mut self.read_buf)
                .await
                .map_err(|e| {
                    SdkError::Io(std::io::Error::new(e.kind(), format!("recv: {}", e)))
                })?;
            if n == 0 {
                return Err(SdkError::Closed);
            }
            self.decoder.push(&self.read_buf[..n]);
            if let Some(msg_data) = self
                .decoder
                .decode()
                .map_err(|e| SdkError::Protocol(format!("frame decode: {}", e)))?
            {
                return qrelay::protocol::binfmt::parse_server(&msg_data)
                    .map_err(SdkError::Protocol);
            }
        }
    }
}

/// 跳过证书校验的实现（tls_insecure）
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
                rustls::SignatureScheme::RSA_PSS_SHA384,
                rustls::SignatureScheme::ECDSA_NISTP384_SHA384,
                rustls::SignatureScheme::RSA_PSS_SHA512,
                rustls::SignatureScheme::RSA_PKCS1_SHA512,
            ]
        }
    }
}
