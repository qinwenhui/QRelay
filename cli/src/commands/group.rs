//! group 命令实现
//!
//! 支持: group list, group offset

use anyhow::Result;
use clap::Parser;
use qrelay::protocol::{ClientMessage, ServerMessage};

use crate::client::QRelayClient;

/// Group 管理命令
#[derive(Parser, Debug)]
pub enum GroupCommands {
    /// 列出消费组
    List {
        /// Topic 名称
        #[arg(value_name = "TOPIC")]
        topic: String,
    },
    /// 查看消费组的 offset
    Offset {
        /// Topic 名称
        #[arg(value_name = "TOPIC")]
        topic: String,
        /// 消费组名称
        #[arg(value_name = "GROUP")]
        group: String,
    },
}

/// 执行 group 命令
pub async fn execute(conn: &crate::client::ConnectOptions, cmd: GroupCommands) -> Result<()> {
    let mut client = QRelayClient::connect(conn).await?;

    match cmd {
        GroupCommands::List { topic } => {
            let msg = ClientMessage::ListGroups { topic: topic.clone() };
            let resp = client.send(&msg).await?;

            match resp {
                ServerMessage::GroupsList { groups } => {
                    if groups.is_empty() {
                        println!("No consumer groups found for topic '{}'", topic);
                    } else {
                        println!("{:<32} {:>15}", "GROUP", "PARTITIONS/OFFSETS");
                        println!("{}", "-".repeat(60));
                        for info in groups {
                            let offsets_str = info
                                .offsets
                                .iter()
                                .map(|o| format!("p{}=>{}", o.partition, o.offset))
                                .collect::<Vec<_>>()
                                .join(", ");
                            println!("{:<32} {:>15}", info.name, offsets_str);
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
        GroupCommands::Offset { topic, group } => {
            let msg = ClientMessage::GetGroupOffsets {
                topic: topic.clone(),
                group: group.clone(),
            };
            let resp = client.send(&msg).await?;

            match resp {
                ServerMessage::GroupOffsets { topic, group, offsets } => {
                    println!("Consumer Group: {}", group);
                    println!("Topic: {}", topic);
                    if offsets.is_empty() {
                        println!("No committed offsets found.");
                    } else {
                        // 拉取各分区 latest offset，计算消费积压（lag）：
                        // lag = latest + 1 - committed（committed 为下一个待读 offset）
                        let latest_by_partition: std::collections::HashMap<i32, i64> =
                            match client.send(&ClientMessage::ListTopics).await {
                                Ok(ServerMessage::TopicsList { topics, .. }) => topics
                                    .into_iter()
                                    .find(|t| t.name == topic)
                                    .map(|t| {
                                        t.latest_offsets
                                            .into_iter()
                                            .enumerate()
                                            .map(|(i, off)| (i as i32, off))
                                            .collect()
                                    })
                                    .unwrap_or_default(),
                                _ => std::collections::HashMap::new(),
                            };

                        println!("{:<12} {:>12} {:>12} {:>10}", "PARTITION", "COMMITTED", "LATEST", "LAG");
                        let mut total_lag: i64 = 0;
                        let mut lag_known = false;
                        for o in &offsets {
                            match latest_by_partition.get(&o.partition) {
                                Some(&latest) => {
                                    let lag = (latest + 1 - o.offset).max(0);
                                    total_lag += lag;
                                    lag_known = true;
                                    println!(
                                        "{:<12} {:>12} {:>12} {:>10}",
                                        o.partition, o.offset, latest, lag
                                    );
                                }
                                None => {
                                    println!(
                                        "{:<12} {:>12} {:>12} {:>10}",
                                        o.partition, o.offset, "-", "-"
                                    );
                                }
                            }
                        }
                        if lag_known {
                            println!("{:<12} {:>12} {:>12} {:>10}", "TOTAL", "", "", total_lag);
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
    }

    Ok(())
}
