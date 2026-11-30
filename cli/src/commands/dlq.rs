//! dlq 命令实现（v0.6.3）
//!
//! 把一条处理失败的消息转入死信 topic（服务端从存储直读搬运，
//! 本命令只发送位置 + 失败上下文）

use anyhow::Result;
use clap::Parser;
use qrelay::protocol::{ClientMessage, ServerMessage};

use crate::client::QRelayClient;

/// dlq 命令参数
#[derive(Parser, Debug)]
#[command(about = "Move a failed message to the dead-letter topic ({topic}.dlq)")]
pub struct DlqOpts {
    /// Topic 名称
    #[arg(value_name = "TOPIC")]
    pub topic: String,

    /// 消息所在的分区号
    #[arg(short = 'p', long, default_value = "0")]
    pub partition: i32,

    /// 失败消息的 offset
    #[arg(long)]
    pub offset: i64,

    /// 报告失败的消费组（写入信封追溯字段）
    #[arg(short = 'g', long)]
    pub group: String,

    /// 失败原因（写入信封追溯字段）
    #[arg(short = 'r', long, default_value = "")]
    pub reason: String,

    /// 已重试次数（写入信封追溯字段）
    #[arg(long, default_value = "0")]
    pub retry_count: u32,

    /// 持久化等级（v0.6.2）：1 = page cache 即应答（缺省）；2 = fsync 后应答
    #[arg(short = 'a', long, default_value = "1")]
    pub acks: u8,
}

/// 执行 dlq 命令
pub async fn execute(conn: &crate::client::ConnectOptions, opts: DlqOpts) -> Result<()> {
    let mut client = QRelayClient::connect(conn).await?;

    if opts.acks != 1 && opts.acks != 2 {
        anyhow::bail!("Invalid --acks {}: must be 1 (page-cache ack) or 2 (fsync ack)", opts.acks);
    }

    let req = ClientMessage::Dlq {
        topic: opts.topic.clone(),
        partition: opts.partition,
        offset: opts.offset,
        group: opts.group,
        reason: opts.reason,
        retry_count: opts.retry_count,
        acks: opts.acks,
    };

    let resp = client.send(&req).await?;

    match resp {
        ServerMessage::DlqAck { dlq_topic, partition, offset, status } => {
            if status == qrelay::protocol::Status::Ok {
                println!(
                    "Message moved to DLQ {} [{}] at offset {}",
                    dlq_topic, partition, offset
                );
            } else {
                anyhow::bail!("Failed to move message to DLQ {} [{}]", dlq_topic, partition);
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
