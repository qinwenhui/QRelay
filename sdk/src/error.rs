//! SDK 错误类型
//!
//! 库 API 不用 anyhow（调用方需要可编程匹配的错误）——这里给一组窄而
//! 够用的变体，服务端业务错误统一收进 [`SdkError::Server`]，用
//! [`SdkError::is`] 对照 `qrelay::error::ErrorCode` 常量判定。

use std::fmt;

/// SDK 错误
#[derive(Debug)]
pub enum SdkError {
    /// 网络 / TLS I/O 错误（连接断开归 [`SdkError::Closed`])
    Io(std::io::Error),
    /// 线格式解析失败 / 值不合法（如批量生产的 value 不是合法 JSON）
    Protocol(String),
    /// 服务端业务错误（code 对照 `qrelay::error::ErrorCode` 常量，1001-1015）
    Server { code: i32, message: String },
    /// 认证失败（1013 包装在此，message 带服务端原文）
    Auth(String),
    /// 连接已被服务端关闭
    Closed,
}

impl SdkError {
    /// 服务端错误码（仅 [`SdkError::Server`] / [`SdkError::Auth`] 有值）
    pub fn code(&self) -> Option<i32> {
        match self {
            SdkError::Server { code, .. } => Some(*code),
            // 认证失败 = 1013
            SdkError::Auth(_) => Some(1013),
            _ => None,
        }
    }

    /// 是否为指定服务端错误码（用 `qrelay::error::ErrorCode` 常量对照，
    /// 如 `err.is(qrelay::error::ErrorCode::TOPIC_NOT_FOUND.0)`）
    pub fn is(&self, code: i32) -> bool {
        self.code() == Some(code)
    }

    fn describe(&self) -> String {
        match self {
            SdkError::Io(e) => format!("io: {}", e),
            SdkError::Protocol(m) => format!("protocol: {}", m),
            SdkError::Server { code, message } => format!("server error {}: {}", code, message),
            SdkError::Auth(m) => format!("auth failed: {}", m),
            SdkError::Closed => "connection closed by server".to_string(),
        }
    }
}

impl fmt::Display for SdkError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.describe())
    }
}

impl std::error::Error for SdkError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            SdkError::Io(e) => Some(e),
            _ => None,
        }
    }
}

impl From<std::io::Error> for SdkError {
    fn from(e: std::io::Error) -> Self {
        SdkError::Io(e)
    }
}

/// SDK 结果别名
pub type SdkResult<T> = Result<T, SdkError>;
