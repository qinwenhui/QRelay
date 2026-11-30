//! 协议消息定义
//!
//! 定义客户端与 Broker 之间通信的消息类型

use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;

/// 原始 JSON 值：序列化时原样输出字节，不做语法树构建与再序列化。
///
/// value 在 ingest 时已校验过一次 JSON 合法性；存储与转发路径直接搬运字节。
/// 线格式与 `serde_json::Value` 完全一致（任意合法 JSON），客户端无感。
pub type RawJson = Box<RawValue>;

/// 便捷构造：从 serde_json::Value 生成 RawJson（测试/示例/客户端用；
/// 服务端热路径不经此转换）
pub fn raw_json(v: &serde_json::Value) -> RawJson {
    RawValue::from_string(v.to_string()).expect("Value 序列化必为合法 JSON")
}

/// `#[serde(skip_serializing_if)]` 用：零值省略
fn is_zero(v: &i64) -> bool {
    *v == 0
}

/// 反序列化助手：serde 内部标签枚举（tag = "type"）会把字段缓冲进
/// Content 再重放，RawValue 的 visitor 不接受该路径（newtype 报错）。
/// 这里经 Value 中转一次——仅客户端解析 ServerMessage（FetchResponse
/// 里嵌套的 Message.value）时使用；服务端入站已改走两阶段解析
/// （`parse_client_message`），不经此路径。
fn de_raw_json<'de, D>(d: D) -> Result<RawJson, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let v = serde_json::Value::deserialize(d)?;
    RawValue::from_string(v.to_string()).map_err(serde::de::Error::custom)
}

/// 消息类型枚举 - 客户端 -> Broker
///
/// 只派生 `Serialize`：serde 的内部标签枚举（tag = "type"）反序列化时会把
/// variant 字段缓冲进 `serde::private::de::Content` 树再重放，RawValue 无法
/// 在该路径直通（v0.3.2 前经 `Value` 中转，profile 实测为 produce 路径
/// 最大 JSON 开销）。入站解析统一走 [`parse_client_message`] 两阶段直通。
#[derive(Debug, Clone, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ClientMessage {
    /// 生产者发送消息
    Produce {
        topic: String,
        partition: i32,
        key: Option<String>,
        value: RawJson,
        /// 持久化等级（v0.6.2 acks 分级）：
        /// - 1（缺省）：write() 落 OS page cache 即应答——进程崩溃不丢，
        ///   掉电至多丢一个 flush 周期（现行为，18µs 级）；
        /// - 2：追加后对该分区 segment fsync，完成才应答——掉电不丢
        ///   （单分区串行 fsync，毫秒级；跨分区不受影响）。
        /// 其他值服务端返回 1007。
        acks: u8,
    },
    /// 生产者批量发送消息
    ProduceBatch {
        topic: String,
        partition: i32,
        /// 消息批次，每条消息的 key 和 value
        messages: Vec<BatchMessage>,
        /// 持久化等级（v0.6.2，整批统一生效）：1 = page cache 即应答（缺省），
        /// 2 = 整批追加后 fsync 再应答。见 `Produce::acks`。
        acks: u8,
    },
    /// 二进制线格式的单条生产（v0.5，热路径专用）
    ///
    /// 仅由 [`super::binfmt`] 解析 0x01/0x07 帧产生，不经 JSON 序列化——
    /// value 是原始字节，服务端**不校验 JSON**（省掉逐字节扫描，
    /// 契约：调用方保证合法 JSON 字节，消费端读回时兜底校验）。
    /// v0.6.2：acks=2 走新类型码 0x07（0x01 帧 = acks 1，字节级不变）。
    ProduceBin {
        topic: String,
        partition: i32,
        key: Option<String>,
        value: Vec<u8>,
        acks: u8,
    },
    /// 二进制线格式的批量生产（v0.5，热路径专用）
    ///
    /// body 保持原始字节块（`{ i32 klen, key, u32 vlen, value } × count`），
    /// 存储层逐条借用解码（零逐条 RawJson 分配）；体畸形在 handler 层
    /// 整批拒绝（与 JSON 畸形在解析层整体拒绝语义一致）。
    /// v0.6.2：acks=2 走新类型码 0x08（0x02 帧 = acks 1，字节级不变）。
    ProduceBatchBin {
        topic: String,
        partition: i32,
        count: u32,
        body: Vec<u8>,
        acks: u8,
    },
    /// 消费者连接注册
    Connect {
        topic: String,
        group: String,
        client_id: String,
    },
    /// 拉取消息
    Fetch {
        topic: String,
        partition: i32,
        offset: i64,
        max_bytes: i32,
        group: String,
        client_id: String,
        /// 长轮询等待毫秒数（v0.6，默认 0 = 立即返回）：无新消息时服务端
        /// 挂起本次请求至多 wait_ms，期间有新消息立即唤醒返回——拉模式
        /// 拿到推模式的低延迟，省掉客户端轮询空转
        wait_ms: u32,
    },
    /// 提交消费进度
    Commit {
        topic: String,
        partition: i32,
        group: String,
        client_id: String,
        offset: i64,
    },
    /// 列出所有 Topic
    ListTopics,
    /// 心跳
    Heartbeat { group: String, client_id: String },
    /// 创建 Topic
    CreateTopic {
        topic: String,
        partitions: i32,
        /// 启用日志压实（v0.8）：缺省 false，序列化时省略（老服务端/
        /// 老客户端互发不报错——serde 双向宽松兼容）
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        compact: bool,
    },
    /// 列出消费组
    ListGroups { topic: String },
    /// 获取消费组的 offset
    GetGroupOffsets { topic: String, group: String },
    /// 认证（v0.6）：连接的第一个消息，token 命中绑定身份
    ///
    /// 仅 JSON 线格式（管理类消息，非热路径）
    Auth { token: String },
    /// 压缩协商（v0.8，仅 JSON，连接级）：客户端声明支持的压缩算法列表
    /// （优先级从高到低），服务端选定一种回 `CompressionOk`。此后本连接的
    /// 二进制 FETCH 应答记录块满阈值即压 `0x0F`（不足阈值/压不动的帧
    /// 仍回未压缩 0x06，逐帧自适应，客户端两种都要认）。
    /// 协商一次、连接生命周期内有效；未协商 = 永不压缩（v0.5 语义）。
    /// 生产方向（0x0E）无需协商——服务端总是接受并解压。
    /// 老服务端收到 → 1007（或断连），客户端应回退不压缩重连。
    Compression { codecs: Vec<String> },
    /// Span 应答协商（仅 JSON，连接级）：开启后本连接的二进制
    /// FETCH 应答改用 0x10——服务端把 .log v2 段内**原始记录字节整段
    /// 直通**（frame_len+CRC 随行，省去逐条解码-再编码，消费侧组帧
    /// 成本从 ~1.8ms/MiB 降到接近 memcpy）。再次发送 `enable=false`
    /// 关闭回 0x06。未协商连接永远收 0x06（v0.5 语义）。
    /// 老服务端收到 → 1007，客户端应回退重连（与 Compression 同契约）。
    SpanFetch { enable: bool },
    /// 死信投递（v0.6.3）：把一条处理失败的消息转入死信 topic
    ///
    /// 客户端只报位置（topic/partition/offset）与失败上下文（group/reason/
    /// retry_count），**消息体由服务端从存储直读搬运**（客户端无需把已
    /// 拿到的消息体再发回来）。服务端写入 `{topic}.dlq`（不存在则按原
    /// topic 分区数自动创建），落库的是 JSON 信封（original_* 追溯字段 +
    /// 原始 value 内嵌）。acks 语义同 Produce（信封写入的持久化等级）。
    /// 仅 JSON 线格式（低频管理类消息）。
    Dlq {
        topic: String,
        partition: i32,
        offset: i64,
        /// 报告失败的消费组（信封追溯字段；不做组注册校验）
        group: String,
        /// 失败原因（信封追溯字段，可空）
        reason: String,
        /// 已重试次数（信封追溯字段，由客户端累计）
        retry_count: u32,
        /// 持久化等级（v0.6.2 语义）：1 = page cache 即应答（缺省），
        /// 2 = fsync 后应答。作用于信封写入。
        acks: u8,
    },
    /// 按时间查 offset（v0.8，仅 JSON）：给定目标时间戳（epoch 毫秒），
    /// 服务端经 `.tidx` 时间戳索引定位首条 `timestamp >= 目标` 的消息，
    /// 返回其 offset（`OffsetForTimeOk`）。消费端拿 offset 走正常 FETCH，
    /// 实现"从某时刻开始消费"的时间点回放；全部分区数据早于目标时
    /// offset 为 null（客户端可从 latest 起等新数据）。
    /// timestamp 为服务端接收时间（分片锁内单调），非法负值 → 1003。
    OffsetForTime {
        topic: String,
        partition: i32,
        /// 目标时间戳（epoch 毫秒）
        timestamp_ms: i64,
    },
    /// 手动触发日志压实（v0.8，仅 JSON）：对该 topic 的全部分区立即执行
    /// 一轮压实（每 key 只留最新版本，详见 `CompactTopicOk`）。
    /// 未启用压实的 topic（创建时未带 `compact: true`）为 no-op（返回空
    /// 统计）。同步执行——大分区可能耗时较长，连接会阻塞等待结果；
    /// 常规运维建议走后台自动压实（`storage.compact_interval_secs`）。
    CompactTopic { topic: String },
    /// 提升当前节点为主（v0.9 自动仲裁，仅 JSON）：要求该节点是 standby
    /// （配置了 replication 段）。执行：term+1 持久化 cluster.meta →
    /// 写闸开放 → 尽力向老主投递 `Demote`（fence）。计划内切换的标准
    /// 入口（CLI `failover` 命令）；自动模式（`failover: auto`）由复制
    /// 任务在超时+滞后护栏通过后自行触发，无需本消息。
    /// ACL：`admin:cluster:*`。
    Promote {
        /// 人工触发的原因说明（记入日志/应答，便于审计追溯）
        #[serde(default)]
        reason: String,
    },
    /// 仲裁降级（v0.9，仅 JSON）：新主提升后向老主投递的围栏指令。
    /// 老主校验 `cluster_id` 与 `term > 本地 term` 后转 fenced（写路径
    /// 1016、读路径不变），应答 `DemoteOk{accepted: true}`；term 不更高
    /// 拒绝（过时/回放）。ACL：`admin:cluster:*`。
    Demote {
        /// 集群标识（主备两侧 replication.cluster_id 须一致，不匹配拒绝）
        cluster_id: String,
        /// 新主的仲裁 term（老主本地 term 更低才接受）
        term: i64,
        /// 新主地址（信息字段，记日志便于运维定位）
        new_primary: String,
    },
}

impl ClientMessage {
    /// 获取消息类型名称
    pub fn get_type(&self) -> &'static str {
        match self {
            ClientMessage::Produce { .. } => "produce",
            ClientMessage::ProduceBatch { .. } => "produce_batch",
            ClientMessage::ProduceBin { .. } => "produce_bin",
            ClientMessage::ProduceBatchBin { .. } => "produce_batch_bin",
            ClientMessage::Connect { .. } => "connect",
            ClientMessage::Fetch { .. } => "fetch",
            ClientMessage::Commit { .. } => "commit",
            ClientMessage::ListTopics => "list_topics",
            ClientMessage::Heartbeat { .. } => "heartbeat",
            ClientMessage::CreateTopic { .. } => "create_topic",
            ClientMessage::ListGroups { .. } => "list_groups",
            ClientMessage::GetGroupOffsets { .. } => "get_group_offsets",
            ClientMessage::Auth { .. } => "auth",
            ClientMessage::Compression { .. } => "compression",
            ClientMessage::SpanFetch { .. } => "span_fetch",
            ClientMessage::Dlq { .. } => "dlq",
            ClientMessage::OffsetForTime { .. } => "offset_for_time",
            ClientMessage::CompactTopic { .. } => "compact_topic",
            ClientMessage::Promote { .. } => "promote",
            ClientMessage::Demote { .. } => "demote",
        }
    }
}

// ==================== 两阶段入站解析（RawValue 直通路径） ====================
//
// 背景：`#[serde(tag = "type")]` 内部标签枚举反序列化时，serde 把 variant
// 字段缓冲进 `serde::private::de::Content` 树再重放——RawValue 无法在该
// 路径直通（历史上经 `serde_json::Value` 中转 = 每条 value 完整 DOM 解析 +
// 重新序列化，v0.3.2 profile 实测为 produce 路径最大 JSON 开销，~11% CPU）。
//
// 方案：两次轻量扫描替代一次重解析——
//   第一遍：信封只提取 `type`（其余字段 serde 忽略 = 跳值边界扫描）；
//   第二遍：按 type 把同一 payload 解到具体 body struct——普通 struct
//   字段流式直达，value / BatchMessage.value 走 RawValue 官方直通
//   （只扫值边界，不建树、不转字符串）。
// 线格式字节级不变；出站（ServerMessage 序列化）本就直通，不受影响。

/// 第一阶段信封：只取 `type` 字段（借用 payload，零分配）
#[derive(Deserialize)]
struct TypeEnvelope<'a> {
    #[serde(rename = "type", borrow)]
    kind: &'a str,
}

/// 前缀快速路径：compact 序列化 + `type` 为首字段时直接切片取出，
/// 跳过信封对整个 payload 的 ignore 扫描（profile 实测该扫描占
/// produce 路径 ~9% CPU——serde 序列化的 tagged enum 恒定把 type
/// 放在对象首位，本 crate 所有客户端都走 serde 序列化）。
/// 不匹配（字段乱序/带空白的第三方客户端）返回 None，由调用方
/// fallback 到全量信封解析，行为不变。
#[inline]
fn peek_type(payload: &[u8]) -> Option<&str> {
    let rest = payload.strip_prefix(b"{\"type\":\"")?;
    let end = rest.iter().position(|&b| b == b'"')?;
    std::str::from_utf8(&rest[..end]).ok()
}

#[derive(Deserialize)]
struct ProduceBody {
    topic: String,
    partition: i32,
    key: Option<String>,
    value: RawJson,
    /// v0.6.2 acks 分级：缺省 1（旧客户端 wire 兼容）
    #[serde(default = "default_acks")]
    acks: u8,
}

#[derive(Deserialize)]
struct ProduceBatchBody {
    topic: String,
    partition: i32,
    messages: Vec<BatchMessage>,
    #[serde(default = "default_acks")]
    acks: u8,
}

fn default_acks() -> u8 {
    1
}

#[derive(Deserialize)]
struct ConnectBody {
    topic: String,
    group: String,
    client_id: String,
}

#[derive(Deserialize)]
struct FetchBody {
    topic: String,
    partition: i32,
    offset: i64,
    max_bytes: i32,
    group: String,
    client_id: String,
    /// v0.6 长轮询：缺省 0 = 立即返回（旧客户端 wire 兼容）
    #[serde(default)]
    wait_ms: u32,
}

#[derive(Deserialize)]
struct CommitBody {
    topic: String,
    partition: i32,
    group: String,
    client_id: String,
    offset: i64,
}

#[derive(Deserialize)]
struct HeartbeatBody {
    group: String,
    client_id: String,
}

#[derive(Deserialize)]
struct CreateTopicBody {
    topic: String,
    partitions: i32,
    /// 启用日志压实（v0.8）：缺省 false（老客户端零改动）。
    /// 已存在的 topic 请求 compact=true 会补上标记（开启）；请求 false
    /// 不会移除已有标记（关闭压实需人工删 `{data_dir}/topics/{topic}/compacted`）
    #[serde(default)]
    compact: bool,
}

#[derive(Deserialize)]
struct CompactTopicBody {
    topic: String,
}

#[derive(Deserialize)]
struct PromoteBody {
    #[serde(default)]
    reason: String,
}

#[derive(Deserialize)]
struct DemoteBody {
    cluster_id: String,
    term: i64,
    new_primary: String,
}

#[derive(Deserialize)]
struct ListTopicsBody {}

#[derive(Deserialize)]
struct ListGroupsBody {
    topic: String,
}

#[derive(Deserialize)]
struct GetGroupOffsetsBody {
    topic: String,
    group: String,
}

#[derive(Deserialize)]
struct AuthBody {
    token: String,
}

#[derive(Deserialize)]
struct CompressionBody {
    /// 客户端支持的算法列表（空列表 = 询问服务端能力，服务端只认 lz4）
    codecs: Vec<String>,
}

#[derive(Deserialize)]
struct SpanFetchBody {
    enable: bool,
}

#[derive(Deserialize)]
struct DlqBody {
    topic: String,
    partition: i32,
    offset: i64,
    group: String,
    /// 失败原因缺省空串（wire 兼容：老客户端少写字段不报错）
    #[serde(default)]
    reason: String,
    /// 已重试次数缺省 0
    #[serde(default)]
    retry_count: u32,
    /// 持久化等级缺省 1（同 Produce 语义）
    #[serde(default = "default_acks")]
    acks: u8,
}

#[derive(Deserialize)]
struct OffsetForTimeBody {
    topic: String,
    partition: i32,
    timestamp_ms: i64,
}

/// 两阶段解析客户端消息（服务端入站解析唯一入口）
///
/// 错误语义与直接 `from_slice::<ClientMessage>` 一致（含未知 type 报错），
/// 调用方按 PROTOCOL_ERROR 处理。
pub fn parse_client_message(payload: &[u8]) -> Result<ClientMessage, serde_json::Error> {
    // 二进制线格式分派（v0.5）：首字节是已知的二进制类型码 → 走 binfmt；
    // 其余（含 `{` 与任意畸形字节）保持 JSON 语义不变——第三方带空白
    // 前缀的 JSON 与畸形输入的报错行为与旧版完全一致
    if super::binfmt::is_client_binary(payload) {
        return super::binfmt::parse_client(payload).map_err(serde::de::Error::custom);
    }
    // 快路径：前缀 peek（type 首字段）；慢路径兜底：全量信封扫描
    let kind = match peek_type(payload) {
        Some(k) => k,
        None => serde_json::from_slice::<TypeEnvelope>(payload)?.kind,
    };
    match kind {
        "produce" => {
            let b: ProduceBody = serde_json::from_slice(payload)?;
            Ok(ClientMessage::Produce {
                topic: b.topic,
                partition: b.partition,
                key: b.key,
                value: b.value,
                acks: b.acks,
            })
        }
        "produce_batch" => {
            let b: ProduceBatchBody = serde_json::from_slice(payload)?;
            Ok(ClientMessage::ProduceBatch {
                topic: b.topic,
                partition: b.partition,
                messages: b.messages,
                acks: b.acks,
            })
        }
        "connect" => {
            let b: ConnectBody = serde_json::from_slice(payload)?;
            Ok(ClientMessage::Connect {
                topic: b.topic,
                group: b.group,
                client_id: b.client_id,
            })
        }
        "fetch" => {
            let b: FetchBody = serde_json::from_slice(payload)?;
            Ok(ClientMessage::Fetch {
                topic: b.topic,
                partition: b.partition,
                offset: b.offset,
                max_bytes: b.max_bytes,
                group: b.group,
                client_id: b.client_id,
                wait_ms: b.wait_ms,
            })
        }
        "commit" => {
            let b: CommitBody = serde_json::from_slice(payload)?;
            Ok(ClientMessage::Commit {
                topic: b.topic,
                partition: b.partition,
                group: b.group,
                client_id: b.client_id,
                offset: b.offset,
            })
        }
        "list_topics" => {
            let _: ListTopicsBody = serde_json::from_slice(payload)?;
            Ok(ClientMessage::ListTopics)
        }
        "heartbeat" => {
            let b: HeartbeatBody = serde_json::from_slice(payload)?;
            Ok(ClientMessage::Heartbeat {
                group: b.group,
                client_id: b.client_id,
            })
        }
        "create_topic" => {
            let b: CreateTopicBody = serde_json::from_slice(payload)?;
            Ok(ClientMessage::CreateTopic {
                topic: b.topic,
                partitions: b.partitions,
                compact: b.compact,
            })
        }
        "list_groups" => {
            let b: ListGroupsBody = serde_json::from_slice(payload)?;
            Ok(ClientMessage::ListGroups { topic: b.topic })
        }
        "get_group_offsets" => {
            let b: GetGroupOffsetsBody = serde_json::from_slice(payload)?;
            Ok(ClientMessage::GetGroupOffsets {
                topic: b.topic,
                group: b.group,
            })
        }
        "auth" => {
            let b: AuthBody = serde_json::from_slice(payload)?;
            Ok(ClientMessage::Auth { token: b.token })
        }
        "compression" => {
            let b: CompressionBody = serde_json::from_slice(payload)?;
            Ok(ClientMessage::Compression { codecs: b.codecs })
        }
        "span_fetch" => {
            let b: SpanFetchBody = serde_json::from_slice(payload)?;
            Ok(ClientMessage::SpanFetch { enable: b.enable })
        }
        "dlq" => {
            let b: DlqBody = serde_json::from_slice(payload)?;
            Ok(ClientMessage::Dlq {
                topic: b.topic,
                partition: b.partition,
                offset: b.offset,
                group: b.group,
                reason: b.reason,
                retry_count: b.retry_count,
                acks: b.acks,
            })
        }
        "offset_for_time" => {
            let b: OffsetForTimeBody = serde_json::from_slice(payload)?;
            Ok(ClientMessage::OffsetForTime {
                topic: b.topic,
                partition: b.partition,
                timestamp_ms: b.timestamp_ms,
            })
        }
        "compact_topic" => {
            let b: CompactTopicBody = serde_json::from_slice(payload)?;
            Ok(ClientMessage::CompactTopic { topic: b.topic })
        }
        "promote" => {
            let b: PromoteBody = serde_json::from_slice(payload)?;
            Ok(ClientMessage::Promote { reason: b.reason })
        }
        "demote" => {
            let b: DemoteBody = serde_json::from_slice(payload)?;
            Ok(ClientMessage::Demote {
                cluster_id: b.cluster_id,
                term: b.term,
                new_primary: b.new_primary,
            })
        }
        other => Err(serde::de::Error::custom(format!("未知消息类型: {other}"))),
    }
}

/// 消息类型枚举 - Broker -> 客户端
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ServerMessage {
    /// 生产确认
    ProduceAck {
        topic: String,
        partition: i32,
        offset: i64,
        status: Status,
    },
    /// 批量生产确认
    ProduceBatchAck {
        topic: String,
        partition: i32,
        /// 每条消息的偏移量
        offsets: Vec<i64>,
        status: Status,
    },
    /// 连接成功
    ConnectOk {
        topic: String,
        /// 分区分配列表
        assignments: Vec<PartitionAssignment>,
    },
    /// 拉取响应
    FetchResponse {
        topic: String,
        partition: i32,
        next_offset: i64,
        messages: Vec<Message>,
    },
    /// Span 拉取响应（仅二进制 0x10；**服务端内部形态**——
    /// 客户端侧 `parse_server` 把 0x10 帧解码回普通 `FetchResponse`，
    /// SDK/CLI 消费代码零改动）。`spans` 是 .log v2 段内连续原始记录
    /// 字节直通，`count` 为记录总数。协商过 SpanFetch 的连接且请求为
    /// 二进制 FETCH 时产出；legacy 段自动回退逐条 FetchResponse。
    FetchResponseSpan {
        topic: String,
        partition: i32,
        next_offset: i64,
        count: u32,
        spans: Vec<SpanBlock>,
    },
    /// 提交确认
    CommitAck { status: Status },
    /// Topic 列表
    TopicsList {
        topics: Vec<TopicInfo>,
        /// 发送方的仲裁 term（v0.9）：standby 据此保证"wipe 后重新提升"
        /// 的 term 单调（本地 cluster.meta 已删，但见过老主的 term）。
        /// 0 = 不序列化（独立单机 term 无意义，线格式与 v0.5~v0.8 一致；
        /// 老客户端/老服务端互发缺省 0，双向兼容）。
        #[serde(default, skip_serializing_if = "is_zero")]
        cluster_term: i64,
    },
    /// 心跳响应
    HeartbeatAck,
    /// Topic 创建结果
    CreateTopicAck {
        topic: String,
        partitions: i32,
        status: Status,
    },
    /// 消费组列表
    GroupsList { groups: Vec<GroupInfo> },
    /// 消费组 offset
    GroupOffsets {
        topic: String,
        group: String,
        offsets: Vec<PartitionOffset>,
    },
    /// 认证成功（v0.6，仅 JSON）
    AuthOk {
        /// 绑定的身份名
        principal: String,
    },
    /// 压缩协商确认（v0.8，仅 JSON）：服务端从客户端列表选定的算法
    /// （当前恒 "lz4"）。收到后本连接 FETCH 应答进入可压缩模式。
    CompressionOk { codec: String },
    /// Span 应答协商确认（仅 JSON）：回显生效状态。
    /// 收到 `enabled=true` 后本连接二进制 FETCH 应答为 0x10。
    /// 注意与压缩的交互：span 优先（0x10 恒不压缩；同时协商两者时
    /// 压缩对 FETCH 应答失效，生产方向 0x0E 不受影响）。
    SpanFetchOk { enabled: bool },
    /// 死信投递确认（v0.6.3，仅 JSON）
    DlqAck {
        /// 死信 topic 名（恒 `{原topic}.dlq`）
        dlq_topic: String,
        /// 写入的分区（与原消息同分区号，便于回放映射）
        partition: i32,
        /// 信封在死信 topic 的 offset
        offset: i64,
        status: Status,
    },
    /// 按时间查 offset 结果（v0.8，仅 JSON）：`offset` = 首条
    /// `timestamp >= 目标` 的消息 offset（null = 分区无满足消息，
    /// 客户端可从 latest 起等新数据）；`match_timestamp` 为该消息的实际
    /// 时间戳（null 时无意义）。
    OffsetForTimeOk {
        topic: String,
        partition: i32,
        /// 原样回显的目标时间戳
        timestamp_ms: i64,
        offset: Option<i64>,
        match_timestamp: Option<i64>,
    },
    /// 压实结果（v0.8，仅 JSON）：每分区统计。`stats` 为空 = topic 未启用
    /// 压实（no-op）或无分区。
    CompactTopicOk {
        topic: String,
        stats: Vec<PartitionCompactionStats>,
    },
    /// 提升结果（v0.9，仅 JSON）。`fenced` = 是否成功围栏了老主
    /// （老主不可达时 false——本节点仍是主，老主恢复后按 runbook 处置）。
    PromoteOk {
        /// 提升后的 term
        term: i64,
        /// 老主围栏是否送达
        fenced: bool,
        /// 过程说明（含 no-op/降级原因），CLI 直接展示
        message: String,
    },
    /// 仲裁降级结果（v0.9，仅 JSON）：`accepted=false` = 拒绝（cluster_id
    /// 不匹配 / term 不更高 / 本节点不是主）；`role` 回应接受后的角色。
    DemoteOk {
        accepted: bool,
        /// 本节点当前 term
        term: i64,
        /// 本节点当前角色（primary/standby/fenced）
        role: String,
    },
    /// 错误响应
    Error { code: i32, message: String },
}

/// 操作状态
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum Status {
    Ok,
    Error,
}

/// 消息内容
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Message {
    /// 消息偏移量
    pub offset: i64,
    /// 消息键
    pub key: Option<String>,
    /// 消息值（原始 JSON 字节，转发路径零转换）
    #[serde(deserialize_with = "de_raw_json")]
    pub value: RawJson,
    /// 时间戳
    pub timestamp: i64,
}

/// Span 应答块：.log v2 段内一段**连续的原始记录字节**。
///
/// `raw` 为存储格式原样直通：`[frame_len:4][crc32:4][body]*`，其中
/// body 布局与 0x06 FetchResponse 记录完全一致（offset/timestamp/
/// klen/key/vlen/value）——frame_len 与 CRC 是仅有的额外字节（每条
/// 8B），换来服务端零组帧与完整性随行。压实/retention 造成的 offset
/// 洞天然存在：字节连续但 offset 可跳，游标推进只看 `next_offset`。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SpanBlock {
    /// 块内首条记录 offset（洞后可能 > 请求 offset）
    pub start_offset: i64,
    /// 块内记录条数
    pub record_count: u32,
    /// 原始记录字节（见结构体注释；跨 segment 时一块一段）
    pub raw: Vec<u8>,
}

/// 批量消息（用于 ProduceBatch 请求，不包含 offset）
///
/// value 无 `deserialize_with`：普通 struct 字段走流式 deserializer，
/// RawValue 官方实现直接吃原始字节（零 DOM）——前提是不被枚举 Content
/// 缓冲包住，[`parse_client_message`] 的两阶段解析保证了这一点。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BatchMessage {
    /// 消息键
    pub key: Option<String>,
    /// 消息值（原始 JSON 字节，转发路径零转换）
    pub value: RawJson,
}

/// 批量消息的**借用**形态（v0.5，存储层热路径入参）
///
/// key/value 只借用不拥有：JSON 路径由 `&[BatchMessage]` 解引用构造，
/// 二进制路径由 [`super::binfmt::parse_batch_body`] 从原始字节块解出——
/// 两条线格式汇入同一存储编码，零逐条克隆/分配。
#[derive(Debug, Clone, Copy)]
pub struct BatchItem<'a> {
    /// 消息键
    pub key: Option<&'a str>,
    /// 消息值原始字节（JSON 路径 = RawJson 字节；二进制路径 = 线格式字节）
    pub value: &'a [u8],
}

/// Topic 信息
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TopicInfo {
    /// Topic 名称
    pub name: String,
    /// 分区数
    pub partitions: i32,
    /// 最新消息偏移量（每个分区的最新 offset）
    pub latest_offsets: Vec<i64>,
    /// 是否启用日志压实（v0.8）：老服务端响应缺此字段 → false（serde 缺省），
    /// 灾备复制据此把压实标记同步到 standby
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub compact: bool,
}

/// 单分区压实结果统计（`CompactTopicOk` 携带，v0.8）
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PartitionCompactionStats {
    pub partition: i32,
    /// 扫描记录数（含活跃段，用于 key 最新版判定）
    pub records_scanned: u64,
    /// 压实删除的记录数（发生在换入的段里）
    pub records_removed: u64,
    /// 换入段压实前总字节
    pub bytes_before: u64,
    /// 换入段压实后总字节
    pub bytes_after: u64,
    /// 整段压空删除的段数
    pub segments_removed: u32,
    /// 本分区耗时（毫秒）
    pub took_ms: u64,
}

/// 消费组信息
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GroupInfo {
    /// 消费组名称
    pub name: String,
    /// 消费的 topic
    pub topic: String,
    /// 已提交的 offsets
    pub offsets: Vec<PartitionOffset>,
}

/// 分区 offset
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PartitionOffset {
    /// 分区号
    pub partition: i32,
    /// 已提交的 offset
    pub offset: i64,
}

/// 分区分配信息（用于 ConnectOk 响应）
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PartitionAssignment {
    /// 分区号
    pub partition: i32,
    /// 该分区的 group offset
    pub last_offset: i64,
}

#[cfg(test)]
mod tests {
    use super::*;

    /// RawValue 线格式往返：字节原样直通，与 Value 时代线格式兼容
    /// （入站走两阶段 parse_client_message，等价于服务端实际路径）
    #[test]
    fn raw_value_wire_roundtrip() {
        let msg = ClientMessage::Produce {
            acks: 1,
            topic: "t".into(),
            partition: 0,
            key: Some("k".into()),
            value: raw_json(&serde_json::json!({"a": 1, "b": "x"})),
        };
        let bytes = serde_json::to_vec(&msg).unwrap();
        // 线上形态：value 是原样 JSON 对象（与 Value 时代一致）
        assert!(std::str::from_utf8(&bytes)
            .unwrap()
            .contains(r#""value":{"a":1,"b":"x"}"#));
        let back = parse_client_message(&bytes).unwrap();
        match back {
            ClientMessage::Produce { acks: 1, value, .. } => {
                assert_eq!(value.get(), r#"{"a":1,"b":"x"}"#)
            }
            other => panic!("expected Produce, got {:?}", other),
        }
    }

    /// ProduceBatch 两阶段解析：批内每条 value 均直通（零 DOM）
    #[test]
    fn parse_produce_batch_passthrough() {
        let msg = ClientMessage::ProduceBatch {
            acks: 1,
            topic: "t".into(),
            partition: 1,
            messages: vec![
                BatchMessage {
                    key: None,
                    value: raw_json(&serde_json::json!({"id": 1})),
                },
                BatchMessage {
                    key: Some("k".into()),
                    value: raw_json(&serde_json::json!([1, 2, 3])),
                },
            ],
        };
        let bytes = serde_json::to_vec(&msg).unwrap();
        match parse_client_message(&bytes).unwrap() {
            ClientMessage::ProduceBatch {
                acks: 1,
                topic,
                partition,
                messages,
            } => {
                assert_eq!((topic.as_str(), partition), ("t", 1));
                assert_eq!(messages.len(), 2);
                assert_eq!(messages[0].value.get(), r#"{"id":1}"#);
                assert_eq!(messages[1].key.as_deref(), Some("k"));
                assert_eq!(messages[1].value.get(), r#"[1,2,3]"#);
            }
            other => panic!("expected ProduceBatch, got {:?}", other),
        }
    }

    /// 未知 type 必须报错（与旧 tagged enum 的 unknown variant 语义一致）
    #[test]
    fn parse_unknown_type_rejected() {
        assert!(parse_client_message(br#"{"type":"no_such_thing"}"#).is_err());
    }

    /// v0.6.2 acks 分级：JSON 缺省 acks=1（旧客户端 wire 兼容），显式 2 可解析
    #[test]
    fn parse_produce_acks_default_and_durable() {
        // 缺省 → 1（旧客户端不带 acks 字段）
        let legacy = br#"{"type":"produce","topic":"t","partition":0,"key":null,"value":{"a":1}}"#;
        match parse_client_message(legacy).unwrap() {
            ClientMessage::Produce { acks, .. } => assert_eq!(acks, 1),
            other => panic!("expected Produce, got {:?}", other),
        }
        // 显式 acks=2
        let durable =
            br#"{"type":"produce","topic":"t","partition":0,"key":null,"value":{"a":1},"acks":2}"#;
        match parse_client_message(durable).unwrap() {
            ClientMessage::Produce { acks, .. } => assert_eq!(acks, 2),
            other => panic!("expected Produce, got {:?}", other),
        }
        // 批量同
        let batch = br#"{"type":"produce_batch","topic":"t","partition":0,"messages":[{"key":null,"value":1}],"acks":2}"#;
        match parse_client_message(batch).unwrap() {
            ClientMessage::ProduceBatch { acks, .. } => assert_eq!(acks, 2),
            other => panic!("expected ProduceBatch, got {:?}", other),
        }
    }

    /// 畸形 JSON 报错
    #[test]
    fn parse_malformed_json_rejected() {
        assert!(parse_client_message(b"{not json").is_err());
    }

    /// DLQ（v0.6.3）：可选字段缺省值 + 显式全字段
    #[test]
    fn parse_dlq_defaults_and_full() {
        // 最小请求：reason/retry_count/acks 全缺省
        let minimal =
            br#"{"type":"dlq","topic":"orders","partition":0,"offset":42,"group":"proc"}"#;
        match parse_client_message(minimal).unwrap() {
            ClientMessage::Dlq {
                topic,
                partition,
                offset,
                group,
                reason,
                retry_count,
                acks,
            } => {
                assert_eq!(
                    (topic.as_str(), partition, offset, group.as_str()),
                    ("orders", 0, 42, "proc")
                );
                assert_eq!((reason.as_str(), retry_count, acks), ("", 0, 1));
            }
            other => panic!("expected Dlq, got {:?}", other),
        }
        // 全字段显式
        let full = br#"{"type":"dlq","topic":"t","partition":1,"offset":7,"group":"g","reason":"schema mismatch","retry_count":3,"acks":2}"#;
        match parse_client_message(full).unwrap() {
            ClientMessage::Dlq {
                reason,
                retry_count,
                acks,
                ..
            } => {
                assert_eq!(
                    (reason.as_str(), retry_count, acks),
                    ("schema mismatch", 3, 2)
                );
            }
            other => panic!("expected Dlq, got {:?}", other),
        }
    }

    /// 慢路径兜底：字段乱序 / 带空白的第三方 payload 仍可解析
    /// （peek_type 不命中 → 全量信封扫描，行为与旧实现一致）
    #[test]
    fn parse_envelope_fallback_field_order() {
        // type 不在首位
        let payload = br#"{"topic":"t","type":"list_groups"}"#;
        match parse_client_message(payload).unwrap() {
            ClientMessage::ListGroups { topic } => assert_eq!(topic, "t"),
            other => panic!("expected ListGroups, got {:?}", other),
        }
        // 带空白
        let payload = br#"{ "type" : "heartbeat", "group" : "g", "client_id" : "c" }"#;
        match parse_client_message(payload).unwrap() {
            ClientMessage::Heartbeat { group, client_id } => {
                assert_eq!((group.as_str(), client_id.as_str()), ("g", "c"));
            }
            other => panic!("expected Heartbeat, got {:?}", other),
        }
    }

    /// peek 快路径被畸形 payload 欺骗时，第二遍解析必须兜住报错
    #[test]
    fn parse_peek_type_but_malformed_body_rejected() {
        // type 前缀匹配 produce，但消息体缺字段 → 二次解析报错
        assert!(parse_client_message(br#"{"type":"produce"}"#).is_err());
    }

    /// 全类型 round-trip：两阶段解析覆盖所有 10 种消息
    #[test]
    fn parse_all_variants_roundtrip() {
        let cases: Vec<ClientMessage> = vec![
            ClientMessage::Produce {
                acks: 1,
                topic: "t".into(),
                partition: 0,
                key: None,
                value: raw_json(&serde_json::json!("v")),
            },
            ClientMessage::ProduceBatch {
                acks: 1,
                topic: "t".into(),
                partition: 0,
                messages: vec![],
            },
            ClientMessage::Connect {
                topic: "t".into(),
                group: "g".into(),
                client_id: "c".into(),
            },
            ClientMessage::Fetch {
                topic: "t".into(),
                partition: 0,
                offset: 5,
                max_bytes: 1024,
                group: "g".into(),
                client_id: "c".into(),
                wait_ms: 0,
            },
            ClientMessage::Commit {
                topic: "t".into(),
                partition: 0,
                group: "g".into(),
                client_id: "c".into(),
                offset: 9,
            },
            ClientMessage::ListTopics,
            ClientMessage::Heartbeat {
                group: "g".into(),
                client_id: "c".into(),
            },
            ClientMessage::CreateTopic {
                topic: "t".into(),
                partitions: 3,
                compact: false,
            },
            ClientMessage::ListGroups { topic: "t".into() },
            ClientMessage::GetGroupOffsets {
                topic: "t".into(),
                group: "g".into(),
            },
        ];
        for msg in &cases {
            let bytes = serde_json::to_vec(msg).unwrap();
            let back = parse_client_message(&bytes).unwrap();
            // 类型名一致即结构分派正确（字段校验由上面专项测试覆盖）
            assert_eq!(back.get_type(), msg.get_type());
        }
    }

    /// v0.6 长轮询：旧客户端不带 wait_ms → 缺省 0（wire 兼容）
    #[test]
    fn parse_fetch_wait_ms_default() {
        let payload = br#"{"type":"fetch","topic":"t","partition":0,"offset":0,"max_bytes":100,"group":"g","client_id":"c"}"#;
        match parse_client_message(payload).unwrap() {
            ClientMessage::Fetch { wait_ms, .. } => assert_eq!(wait_ms, 0),
            other => panic!("expected Fetch, got {:?}", other),
        }
        let payload = br#"{"type":"fetch","topic":"t","partition":0,"offset":0,"max_bytes":100,"group":"g","client_id":"c","wait_ms":5000}"#;
        match parse_client_message(payload).unwrap() {
            ClientMessage::Fetch { wait_ms, .. } => assert_eq!(wait_ms, 5000),
            other => panic!("expected Fetch, got {:?}", other),
        }
    }

    /// v0.6 认证消息解析
    #[test]
    fn parse_auth_message() {
        match parse_client_message(br#"{"type":"auth","token":"secret"}"#).unwrap() {
            ClientMessage::Auth { token } => assert_eq!(token, "secret"),
            other => panic!("expected Auth, got {:?}", other),
        }
    }
}
