//! produce 命令实现
//!
//! 向指定 Topic 生产消息

use anyhow::{Context, Result};
use clap::Parser;
use qrelay::protocol::{ClientMessage, ServerMessage};
use serde_json::Value;

use crate::client::QRelayClient;

/// Produce 命令参数
#[derive(Parser, Debug)]
#[command(about = "Produce a message to a topic")]
pub struct ProduceOpts {
    /// Topic 名称
    #[arg(value_name = "TOPIC")]
    pub topic: String,

    /// 消息 key
    #[arg(short = 'k', long)]
    pub key: Option<String>,

    /// 消息值 (JSON 格式)
    #[arg(short = 'v', long, value_name = "VALUE")]
    pub value: String,

    /// 分区号
    #[arg(short = 'p', long, default_value = "0")]
    pub partition: i32,

    /// 持久化等级（v0.6.2）：1 = page cache 即应答（缺省）；2 = fsync 后应答（掉电不丢）
    #[arg(short = 'a', long, default_value = "1")]
    pub acks: u8,
}

/// 执行 produce 命令
pub async fn execute(conn: &crate::client::ConnectOptions, opts: ProduceOpts) -> Result<()> {
    let mut client = QRelayClient::connect(conn).await?;

    // 解析 value 为 JSON
    // Windows cmd.exe 会将单引号当作字面量传入，去掉可能的外层引号
    let value_str = opts.value.trim();
    let value_str = if (value_str.starts_with('\'') && value_str.ends_with('\''))
        || (value_str.starts_with('"') && value_str.ends_with('"') && value_str.len() >= 2)
    {
        &value_str[1..value_str.len() - 1]
    } else {
        value_str
    };
    let json_value: Value = serde_json::from_str(value_str)
        .context("Failed to parse value as JSON")?;

    if opts.acks != 1 && opts.acks != 2 {
        anyhow::bail!("Invalid --acks {}: must be 1 (page-cache ack) or 2 (fsync ack)", opts.acks);
    }

    let req = ClientMessage::Produce {
        topic: opts.topic.clone(),
        partition: opts.partition,
        key: opts.key,
        value: qrelay::protocol::raw_json(&json_value),
        acks: opts.acks,
    };

    let resp = client.send(&req).await?;

    match resp {
        ServerMessage::ProduceAck { offset, status, .. } => {
            if status == qrelay::protocol::Status::Ok {
                // 二进制应答（0x03）只带 status+offset：应答对象里的 topic/partition
                // 是解码缺省值（空串/0），回显请求值
                println!(
                    "Message produced to {} [{}] at offset {}",
                    opts.topic, opts.partition, offset
                );
            } else {
                anyhow::bail!(
                    "Failed to produce message to {} [{}]",
                    opts.topic,
                    opts.partition
                );
            }
        }
        ServerMessage::Error { code, message } => {
            anyhow::bail!("Error {}: {}", code, message);
        }
        _ => {
            anyhow::bail!("Unexpected response: {:?}", resp);
        }
    }

    Ok(())
}
