//! topic 命令实现
//!
//! 支持: topic create, topic list, topic info, topic compact

use anyhow::Result;
use clap::Parser;
use qrelay::protocol::{ClientMessage, ServerMessage};

use crate::client::QRelayClient;

/// Topic 管理命令
#[derive(Parser, Debug)]
pub enum TopicCommands {
    /// 创建 Topic
    Create {
        /// Topic 名称
        #[arg(value_name = "TOPIC")]
        name: String,

        /// 分区数
        #[arg(short, long, default_value = "1")]
        partitions: i32,

        /// 启用日志压实（v0.8）：每 key 只保留最新版本（topic 变成
        /// "按 key 的最新状态表"，适合 CDC 行状态/配置快照）
        #[arg(long)]
        compact: bool,
    },
    /// 列出所有 Topic
    List,
    /// 查看 Topic 详情
    Info {
        /// Topic 名称
        #[arg(value_name = "TOPIC")]
        name: String,
    },
    /// 手动触发日志压实（v0.8）：立即对该 topic 全部分区压实一轮
    Compact {
        /// Topic 名称（需创建时 --compact 启用过压实）
        #[arg(value_name = "TOPIC")]
        name: String,
    },
}

/// 执行 topic 命令
pub async fn execute(conn: &crate::client::ConnectOptions, cmd: TopicCommands) -> Result<()> {
    let mut client = QRelayClient::connect(conn).await?;

    match cmd {
        TopicCommands::Create { name, partitions, compact } => {
            let msg = ClientMessage::CreateTopic {
                topic: name.clone(),
                partitions,
                compact,
            };
            let resp = client.send(&msg).await?;

            match resp {
                ServerMessage::CreateTopicAck { topic, partitions, status } => {
                    if status == qrelay::protocol::Status::Ok {
                        println!(
                            "Topic '{}' created with {} partitions{}",
                            topic,
                            partitions,
                            if compact { " (compacted)" } else { "" }
                        );
                    } else {
                        anyhow::bail!("Failed to create topic: {}", topic);
                    }
                }
                ServerMessage::Error { code, message } => {
                    anyhow::bail!("Error {}: {}", code, message);
                }
                _ => {
                    anyhow::bail!("Unexpected response: {:?}", resp);
                }
            }
        }
        TopicCommands::List => {
            let msg = ClientMessage::ListTopics;
            let resp = client.send(&msg).await?;

            match resp {
                ServerMessage::TopicsList { topics, .. } => {
                    if topics.is_empty() {
                        println!("No topics found");
                    } else {
                        println!("{:<32} {:>10} {:>10}", "TOPIC", "PARTITIONS", "COMPACT");
                        println!("{}", "-".repeat(56));
                        for info in topics {
                            println!(
                                "{:<32} {:>10} {:>10}",
                                info.name,
                                info.partitions,
                                if info.compact { "yes" } else { "-" }
                            );
                        }
                    }
                }
                ServerMessage::Error { code, message } => {
                    anyhow::bail!("Error {}: {}", code, message);
                }
                _ => {
                    anyhow::bail!("Unexpected response: {:?}", resp);
                }
            }
        }
        TopicCommands::Info { name } => {
            // 获取 Topic 信息
            let msg = ClientMessage::ListTopics;
            let resp = client.send(&msg).await?;

            match resp {
                ServerMessage::TopicsList { topics, .. } => {
                    if let Some(info) = topics.iter().find(|t| t.name == name) {
                        println!("Topic: {}", info.name);
                        println!("Partitions: {}", info.partitions);
                        println!("Compacted: {}", if info.compact { "yes" } else { "no" });
                        if !info.latest_offsets.is_empty() {
                            println!("Latest Offsets:");
                            for (i, offset) in info.latest_offsets.iter().enumerate() {
                                if *offset < 0 {
                                    println!("  Partition {}: 无消息", i);
                                } else {
                                    println!("  Partition {}: offset {}", i, offset);
                                }
                            }
                        }
                    } else {
                        anyhow::bail!("Topic '{}' not found", name);
                    }
                }
                ServerMessage::Error { code, message } => {
                    anyhow::bail!("Error {}: {}", code, message);
                }
                _ => {
                    anyhow::bail!("Unexpected response: {:?}", resp);
                }
            }
        }
        TopicCommands::Compact { name } => {
            let msg = ClientMessage::CompactTopic { topic: name };
            let resp = client.send(&msg).await?;

            match resp {
                ServerMessage::CompactTopicOk { topic, stats } => {
                    if stats.is_empty() {
                        println!(
                            "Topic '{}' 未启用压实（创建时需 --compact），本轮无操作",
                            topic
                        );
                        return Ok(());
                    }
                    println!("Topic '{}' 压实完成:", topic);
                    println!(
                        "{:>10} {:>12} {:>12} {:>14} {:>13} {:>8}",
                        "PARTITION", "REMOVED", "SCANNED", "BYTES(before)", "BYTES(after)", "TOOK"
                    );
                    let mut tot_removed: u64 = 0;
                    let mut tot_before: u64 = 0;
                    let mut tot_after: u64 = 0;
                    for s in &stats {
                        tot_removed += s.records_removed;
                        tot_before += s.bytes_before;
                        tot_after += s.bytes_after;
                        println!(
                            "{:>10} {:>12} {:>12} {:>14} {:>13} {:>5}ms",
                            s.partition,
                            s.records_removed,
                            s.records_scanned,
                            s.bytes_before,
                            s.bytes_after,
                            s.took_ms
                        );
                    }
                    println!(
                        "合计: 删除 {} 条, {} -> {} 字节（释放 {}）",
                        tot_removed,
                        tot_before,
                        tot_after,
                        tot_before.saturating_sub(tot_after)
                    );
                }
                ServerMessage::Error { code, message } => {
                    anyhow::bail!("Error {}: {}", code, message);
                }
                _ => {
                    anyhow::bail!("Unexpected response: {:?}", resp);
                }
            }
        }
    }

    Ok(())
}
