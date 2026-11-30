//! 服务端连接流（明文 TCP / TLS 统一抽象，v0.6）
//!
//! [`Connection`](super::connection::Connection) 只面对本类型，明文与
//! TLS 走同一读写循环；TLS 握手在连接任务内完成（accept 循环不阻塞）。

use std::pin::Pin;
use std::task::{Context, Poll};

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::TcpStream;

/// 服务端流：明文 TCP 或 TLS
pub enum ServerStream {
    Plain(TcpStream),
    Tls(tokio_rustls::server::TlsStream<TcpStream>),
}

impl AsyncRead for ServerStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            ServerStream::Plain(s) => Pin::new(s).poll_read(cx, buf),
            ServerStream::Tls(s) => Pin::new(s).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for ServerStream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        match self.get_mut() {
            ServerStream::Plain(s) => Pin::new(s).poll_write(cx, buf),
            ServerStream::Tls(s) => Pin::new(s).poll_write(cx, buf),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            ServerStream::Plain(s) => Pin::new(s).poll_flush(cx),
            ServerStream::Tls(s) => Pin::new(s).poll_flush(cx),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            ServerStream::Plain(s) => Pin::new(s).poll_shutdown(cx),
            ServerStream::Tls(s) => Pin::new(s).poll_shutdown(cx),
        }
    }
}

/// 从 PEM 文件构建 TLS 接受器（证书 + 私钥）
pub fn build_tls_acceptor(
    config: &crate::config::TlsConfig,
) -> anyhow::Result<tokio_rustls::TlsAcceptor> {
    use anyhow::Context;
    use std::fs::File;
    use std::io::BufReader;

    let certs: Vec<rustls::pki_types::CertificateDer<'static>> = {
        let mut f = BufReader::new(
            File::open(&config.cert_file)
                .with_context(|| format!("打开 TLS 证书失败: {}", config.cert_file))?,
        );
        rustls_pemfile::certs(&mut f)
            .collect::<Result<Vec<_>, _>>()
            .context("解析 TLS 证书 PEM 失败")?
    };
    anyhow::ensure!(
        !certs.is_empty(),
        "证书文件不含任何证书: {}",
        config.cert_file
    );

    let key = {
        let mut f = BufReader::new(
            File::open(&config.key_file)
                .with_context(|| format!("打开 TLS 私钥失败: {}", config.key_file))?,
        );
        rustls_pemfile::private_key(&mut f)
            .with_context(|| format!("解析 TLS 私钥 PEM 失败: {}", config.key_file))?
            .context("私钥文件不含任何私钥")?
    };

    let server_config = rustls::ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .context("TLS 证书/私钥组装失败（可能不匹配）")?;
    Ok(tokio_rustls::TlsAcceptor::from(std::sync::Arc::new(
        server_config,
    )))
}
