//! 管理面：Topic / 压实 / 消费组位点 / 按时间查 offset 的薄封装
//!
//! 全部走 JSON 冷路径（管理类消息本就 JSON 应答）。

use crate::connection::{ConnectionOptions, QRelayConnection};
use crate::error::{SdkError, SdkResult};
use qrelay::protocol::{ClientMessage, PartitionCompactionStats, ServerMessage, TopicInfo};

/// 管理客户端（单连接）
pub struct Admin {
    conn: QRelayConnection,
}

impl Admin {
    pub async fn connect(opts: &ConnectionOptions) -> SdkResult<Self> {
        Ok(Admin {
            conn: QRelayConnection::connect(opts).await?,
        })
    }

    /// 创建 topic（普通）
    pub async fn create_topic(&mut self, topic: &str, partitions: i32) -> SdkResult<()> {
        self.create(topic, partitions, false).await
    }

    /// 创建压实 topic（v0.8：每 key 只留最新版，见 docs/03 §6.5）
    pub async fn create_compact_topic(&mut self, topic: &str, partitions: i32) -> SdkResult<()> {
        self.create(topic, partitions, true).await
    }

    async fn create(&mut self, topic: &str, partitions: i32, compact: bool) -> SdkResult<()> {
        let resp = self
            .conn
            .request(&ClientMessage::CreateTopic {
                topic: topic.to_string(),
                partitions,
                compact,
            })
            .await?;
        match resp {
            ServerMessage::CreateTopicAck { status, .. }
                if matches!(status, qrelay::protocol::Status::Ok) =>
            {
                Ok(())
            }
            ServerMessage::CreateTopicAck { .. } => Err(SdkError::Server {
                code: 1006,
                message: format!("create topic '{}' failed", topic),
            }),
            other => Err(SdkError::Protocol(format!(
                "unexpected create ack: {:?}",
                other
            ))),
        }
    }

    /// 列出全部 topic（含分区数/各分区水位/压实标记）
    pub async fn list_topics(&mut self) -> SdkResult<Vec<TopicInfo>> {
        Ok(self.list_topics_and_term().await?.0)
    }

    /// 列出全部 topic 并带出集群仲裁 term（v0.9 经 TopicsList 广播；
    /// 老服务端缺省 0）。TUI 等监控工具显示集群状态用。
    pub async fn list_topics_and_term(&mut self) -> SdkResult<(Vec<TopicInfo>, i64)> {
        match self.conn.request(&ClientMessage::ListTopics).await? {
            ServerMessage::TopicsList {
                topics,
                cluster_term,
                ..
            } => Ok((topics, cluster_term)),
            other => Err(SdkError::Protocol(format!(
                "unexpected topics list: {:?}",
                other
            ))),
        }
    }

    /// 列出某 topic 的全部消费组（含各组已提交位点）
    pub async fn list_groups(
        &mut self,
        topic: &str,
    ) -> SdkResult<Vec<qrelay::protocol::GroupInfo>> {
        match self
            .conn
            .request(&ClientMessage::ListGroups {
                topic: topic.to_string(),
            })
            .await?
        {
            ServerMessage::GroupsList { groups, .. } => Ok(groups),
            other => Err(SdkError::Protocol(format!(
                "unexpected groups list: {:?}",
                other
            ))),
        }
    }

    /// 手动触发压实（同步；未启用压实的 topic 返回空 stats）
    pub async fn compact_topic(&mut self, topic: &str) -> SdkResult<Vec<PartitionCompactionStats>> {
        match self
            .conn
            .request(&ClientMessage::CompactTopic {
                topic: topic.to_string(),
            })
            .await?
        {
            ServerMessage::CompactTopicOk { stats, .. } => Ok(stats),
            other => Err(SdkError::Protocol(format!(
                "unexpected compact ack: {:?}",
                other
            ))),
        }
    }

    /// 消费组各分区已提交位点（无记录的分区不在返回里）
    pub async fn group_offsets(
        &mut self,
        topic: &str,
        group: &str,
    ) -> SdkResult<Vec<qrelay::protocol::PartitionOffset>> {
        match self
            .conn
            .request(&ClientMessage::GetGroupOffsets {
                topic: topic.to_string(),
                group: group.to_string(),
            })
            .await?
        {
            ServerMessage::GroupOffsets { offsets, .. } => Ok(offsets),
            other => Err(SdkError::Protocol(format!(
                "unexpected group offsets: {:?}",
                other
            ))),
        }
    }

    /// 按时间查 offset（v0.8）：该分区首条 timestamp ≥ 目标的消息 offset。
    /// None = 无命中（目标晚于全部数据——调用方可从 latest 起等新数据）
    pub async fn offset_for_time(
        &mut self,
        topic: &str,
        partition: i32,
        timestamp_ms: i64,
    ) -> SdkResult<Option<(i64, i64)>> {
        match self
            .conn
            .request(&ClientMessage::OffsetForTime {
                topic: topic.to_string(),
                partition,
                timestamp_ms,
            })
            .await?
        {
            ServerMessage::OffsetForTimeOk {
                offset,
                match_timestamp,
                ..
            } => Ok(offset.map(|o| (o, match_timestamp.unwrap_or(0)))),
            other => Err(SdkError::Protocol(format!(
                "unexpected offset_for_time: {:?}",
                other
            ))),
        }
    }

    /// 计划内提升（v0.9）：发 `Promote` 把**本连接目标节点**提升为主。
    /// 注意：要提升 standby 就把连接指到 standby 地址（与当前监控对象
    /// 不是同一节点）。返回 `(新 term, 老主围栏是否送达, 过程说明)`。
    /// ACL：`admin:cluster:*`（replication.token 通常已具备）。
    pub async fn promote(&mut self, reason: &str) -> SdkResult<(i64, bool, String)> {
        match self
            .conn
            .request(&ClientMessage::Promote {
                reason: reason.to_string(),
            })
            .await?
        {
            ServerMessage::PromoteOk {
                term,
                fenced,
                message,
            } => Ok((term, fenced, message)),
            other => Err(SdkError::Protocol(format!(
                "unexpected promote ack: {:?}",
                other
            ))),
        }
    }
}
