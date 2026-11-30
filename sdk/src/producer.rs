//! 生产者：单条（任意字节）/ 批量（每记录独立 key，value 须合法 JSON）/
//! 同 key 批量（LZ4 压缩帧 0x0E，服务端无需协商恒可收）
//!
//! 路径选择：
//! - `send`/`send_to`：binfmt 直构二进制帧（acks=2 → 0x07 durable）
//! - `send_batch`：`ClientMessage::ProduceBatch`（encode_client → 0x02/0x08），
//!   每记录独立 key；value 按线格式契约必须是合法 JSON 字节
//! - `send_values_lz4`：`build_produce_batch_lz4`（≥阈值且压得动 → 0x0E，
//!   否则内部回退 0x02；acks=1）——同 key 大批量上传（CDC 按主键）最优路径
//!
//! 分区策略：`send` 不指定分区时自动轮询（round-robin），分区数经
//! ListTopics 发现并缓存（topic 消失后 1002/1001 自动刷新一次重试）。

use crate::connection::{ConnectionOptions, QRelayConnection};
use crate::error::{SdkError, SdkResult};
use qrelay::protocol::binfmt;
use qrelay::protocol::{ClientMessage, ServerMessage};
use std::collections::HashMap;

/// 批量生产的一条记录（借用形态）
pub struct ProduceRecord<'a> {
    pub key: Option<&'a str>,
    /// 必须是合法 JSON 字节（线格式契约：发送方保证）
    pub value: &'a [u8],
}

impl<'a> ProduceRecord<'a> {
    pub fn new(key: Option<&'a str>, value: &'a [u8]) -> Self {
        ProduceRecord { key, value }
    }
}

/// 生产者（单连接，请求-应答配对；高并发请多连接或多 Producer）
pub struct Producer {
    conn: QRelayConnection,
    acks: u8,
    rr: u64,
    /// topic → 分区数缓存
    partitions: HashMap<String, i32>,
}

impl std::fmt::Debug for Producer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Producer")
            .field("acks", &self.acks)
            .finish_non_exhaustive()
    }
}

impl Producer {
    pub async fn connect(opts: &ConnectionOptions) -> SdkResult<Self> {
        Ok(Producer {
            conn: QRelayConnection::connect(opts).await?,
            acks: 1,
            rr: 0,
            partitions: HashMap::new(),
        })
    }

    /// 持久化等级：1 = page cache 即应答（缺省）；2 = fsync 后应答（掉电不丢，
    /// 吞吐 = fsync 频率 × 批大小，单条慎用）。对后续所有发送生效
    /// （含 `send` 的 0x07 与 `send_batch` 的 0x08 durable 帧）
    pub fn with_acks(&mut self, acks: u8) -> &mut Self {
        self.acks = if acks == 2 { 2 } else { 1 };
        self
    }

    /// 发送单条（分区自动轮询），返回分配的 offset
    pub async fn send(&mut self, topic: &str, key: Option<&str>, value: &[u8]) -> SdkResult<i64> {
        let p = self.next_partition(topic).await?;
        self.send_to(topic, p, key, value).await
    }

    /// 发送单条到指定分区，返回分配的 offset
    pub async fn send_to(
        &mut self,
        topic: &str,
        partition: i32,
        key: Option<&str>,
        value: &[u8],
    ) -> SdkResult<i64> {
        let payload = binfmt::build_produce_with_acks(topic, partition, key, value, self.acks);
        match self.conn.send_raw(payload).await? {
            ServerMessage::ProduceAck { offset, status, .. }
                if matches!(status, qrelay::protocol::Status::Ok) =>
            {
                Ok(offset)
            }
            ServerMessage::ProduceAck { .. } => Err(SdkError::Server {
                code: 1006,
                message: "produce failed (status=error)".into(),
            }),
            ServerMessage::Error { code, message } => Err(SdkError::Server { code, message }),
            other => Err(SdkError::Protocol(format!(
                "unexpected produce ack: {:?}",
                other
            ))),
        }
    }

    /// 批量发送（每记录独立 key），返回 (first_offset, count)——
    /// offsets 恒连续 ≡ first..first+count
    pub async fn send_batch(
        &mut self,
        topic: &str,
        partition: i32,
        records: &[ProduceRecord<'_>],
    ) -> SdkResult<(i64, u32)> {
        if records.is_empty() {
            return Err(SdkError::Protocol("send_batch: empty batch".into()));
        }
        // value 借用字节 → RawJson（校验合法 JSON，一次扫描）
        let messages = records
            .iter()
            .map(|r| {
                let value = serde_json::from_slice::<'_, Box<serde_json::value::RawValue>>(r.value)
                    .map_err(|_| {
                        SdkError::Protocol(
                            "send_batch: value 不是合法 JSON 字节（线格式契约要求）".into(),
                        )
                    })?;
                Ok(qrelay::protocol::BatchMessage {
                    key: r.key.map(|s| s.to_string()),
                    value,
                })
            })
            .collect::<SdkResult<Vec<_>>>()?;

        let msg = ClientMessage::ProduceBatch {
            topic: topic.to_string(),
            partition,
            messages,
            acks: self.acks,
        };
        match self.conn.request(&msg).await? {
            ServerMessage::ProduceBatchAck {
                offsets, status, ..
            } if matches!(status, qrelay::protocol::Status::Ok) => {
                let first = offsets.first().copied().unwrap_or(0);
                Ok((first, offsets.len() as u32))
            }
            ServerMessage::ProduceBatchAck { .. } => Err(SdkError::Server {
                code: 1006,
                message: "produce batch failed".into(),
            }),
            other => Err(SdkError::Protocol(format!(
                "unexpected batch ack: {:?}",
                other
            ))),
        }
    }

    /// 同 key 批量上传（LZ4 压缩帧 0x0E：记录块 ≥ 阈值且压得动才压，
    /// 服务端无需协商恒可收；acks 恒 1），返回 (first_offset, count)。
    /// CDC 按主键同步场景的最优路径。
    pub async fn send_values_lz4(
        &mut self,
        topic: &str,
        partition: i32,
        key: Option<&str>,
        values: &[Vec<u8>],
    ) -> SdkResult<(i64, u32)> {
        if values.is_empty() {
            return Err(SdkError::Protocol("send_values_lz4: empty batch".into()));
        }
        let payload = binfmt::build_produce_batch_lz4(topic, partition, key, values);
        match self.conn.send_raw(payload).await? {
            ServerMessage::ProduceBatchAck {
                offsets, status, ..
            } if matches!(status, qrelay::protocol::Status::Ok) => {
                let first = offsets.first().copied().unwrap_or(0);
                Ok((first, offsets.len() as u32))
            }
            ServerMessage::ProduceBatchAck { .. } => Err(SdkError::Server {
                code: 1006,
                message: "produce batch failed".into(),
            }),
            other => Err(SdkError::Protocol(format!(
                "unexpected batch ack: {:?}",
                other
            ))),
        }
    }

    /// topic 分区数（首次经 ListTopics 发现后缓存；分区只增不减，
    /// 扩容的新分区在缓存刷新后参与轮询——重启或换 Producer 即可）
    async fn partition_count(&mut self, topic: &str) -> SdkResult<i32> {
        if let Some(n) = self.partitions.get(topic) {
            return Ok(*n);
        }
        match self.conn.request(&ClientMessage::ListTopics).await? {
            ServerMessage::TopicsList { topics, .. } => {
                let n = topics
                    .iter()
                    .find(|t| t.name == topic)
                    .map(|t| t.partitions)
                    .ok_or_else(|| SdkError::Server {
                        code: 1001,
                        message: format!("topic '{}' not found", topic),
                    })?;
                self.partitions.insert(topic.to_string(), n);
                Ok(n)
            }
            other => Err(SdkError::Protocol(format!(
                "unexpected list_topics: {:?}",
                other
            ))),
        }
    }

    /// 轮询选分区（round-robin）
    async fn next_partition(&mut self, topic: &str) -> SdkResult<i32> {
        let n = self.partition_count(topic).await?;
        let p = (self.rr % n.max(1) as u64) as i32;
        self.rr += 1;
        Ok(p)
    }
}
