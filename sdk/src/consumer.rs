//! 消费者：消费组拉模式循环（连接 → 分区分配 → 轮询 FETCH → 处理 → 自动提交）
//!
//! 语义（与官方 CLI 同源）：
//! - **起点**：缺省 = 组已提交位点（服务端 ConnectOk 自带，新组 = 0 即
//!   从头）；可显式 Beginning / Offset / Latest / Timestamp（OffsetForTime）
//! - **长轮询**：其余分区追平后 FETCH 带 wait_ms 挂在服务端，新消息到达
//!   立即唤醒（v0.6）
//! - **心跳**：FETCH/COMMIT 不算心跳，循环内每 10s 补一次（超时会被
//!   服务端清出组触发重平衡）
//! - **重平衡**：1010 NOT_PARTITION_OWNER 自动重连合并新分配，位点不丢
//! - **分配同步（故障转移）**：每 30s 重注册一次合并最新分配——
//!   同伴离开后释放且无空手等待者的分区，由存活成员在重注册时接管
//!   （FETCH 不会报 1010，不重注册就永远不知道）。老服务端上等价心跳
//! - **断线自愈**：网络级错误不退出 run——指数退避（1s→30s）
//!   重建连接重新入组，内存位点/脏分区/投递计数跨会话保留，服务端
//!   重启对调用方透明；`stop()` 在自愈等待期仍即时生效
//! - **提交**：脏分区每秒自动提交（可调/可关），run 退出前最终提交
//! - **投递语义**：at-least-once——handler 失败即中断返回（未提交的
//!   进度下次从上次提交位重拉）；失败消息可走服务端 DLQ（见 docs/02 §3.13）
//!
//! ```no_run
//! use qrelay_sdk::{ConnectionOptions, ConsumerBuilder};
//! # async fn demo() -> qrelay_sdk::SdkResult<()> {
//! let mut consumer = ConsumerBuilder::new("orders", "etl")
//!     .from_timestamp_ms(chrono_now_ms())
//!     .connect(&ConnectionOptions::default())
//!     .await?;
//! let stop = consumer.stop_handle();
//! consumer.run(|rec| {
//!     println!("[p{} o{}] {}", rec.partition, rec.offset, rec.as_str());
//!     Ok(())
//! }).await?;
//! # Ok(()) }
//! # fn chrono_now_ms() -> i64 { 0 }
//! ```

use crate::connection::{ConnectionOptions, QRelayConnection};
use crate::error::{SdkError, SdkResult};
use qrelay::protocol::binfmt;
use qrelay::protocol::{ClientMessage, ServerMessage};
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// 心跳周期（服务端组心跳超时内必须-touch；FETCH/COMMIT 不计）
const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(10);
/// 自动提交周期（缺省）
const AUTO_COMMIT_INTERVAL: Duration = Duration::from_secs(1);
/// 分区全被占用时的重连周期
const REASSIGN_POLL: Duration = Duration::from_secs(1);
/// 分配同步周期（缺省）：服务端掉线检测 60s + 清理扫描 30s 之后，存活成员
/// 最迟再过本间隔接管离队成员的分区
const ASSIGNMENT_REFRESH_INTERVAL: Duration = Duration::from_secs(30);
/// 断线自愈退避：起值 1s 指数 ×2、封顶 30s，重连成功即复位
const RECONNECT_BACKOFF_START: Duration = Duration::from_secs(1);
const RECONNECT_BACKOFF_MAX: Duration = Duration::from_secs(30);
/// 自愈退避期间 stop 的轮询粒度
const STOP_POLL_SLICE: Duration = Duration::from_millis(200);

/// 一条消息（value 为原始字节——线格式契约是合法 JSON，`as_str` 便捷读取）
pub struct Record {
    pub topic: String,
    pub partition: i32,
    pub offset: i64,
    /// 服务端接收时间（epoch 毫秒，分片锁内单调）
    pub timestamp: i64,
    pub key: Option<String>,
    pub value: Vec<u8>,
}

impl Record {
    /// value 按 UTF-8 读取（非法字节替换为 U+FFFD；契约上是合法 JSON）
    pub fn as_str(&self) -> std::borrow::Cow<'_, str> {
        String::from_utf8_lossy(&self.value)
    }
}

/// 消费起点
#[derive(Debug, Clone, Default)]
pub enum StartFrom {
    /// 组已提交位点（新组 = 0，即从头）——缺省
    #[default]
    Committed,
    /// 最早（offset 0）
    Beginning,
    /// 各分区最新水位（只消费启动之后的新消息）
    Latest,
    /// 指定 offset（各分区同值）
    Offset(i64),
    /// 按时间定位（OffsetForTime：各分区首条 ts ≥ 目标；无命中分区从
    /// 最新水位起等新数据）
    Timestamp(i64),
}

/// 停止句柄：另一任务调用 `stop()` 让 `run` 在当前批次收尾后退出
/// （退出前提交脏位点）
#[derive(Clone)]
pub struct StopHandle(Arc<AtomicBool>);

impl StopHandle {
    pub fn stop(&self) {
        self.0.store(true, Ordering::SeqCst);
    }

    pub fn is_stopped(&self) -> bool {
        self.0.load(Ordering::SeqCst)
    }
}

/// 消费者构建器
#[derive(Clone)]
pub struct ConsumerBuilder {
    topic: String,
    group: String,
    client_id: Option<String>,
    start: StartFrom,
    wait_ms: u32,
    auto_commit: Option<Duration>,
    batch_bytes: i32,
    max_records: Option<u64>,
    refresh: Option<Duration>,
}

impl ConsumerBuilder {
    pub fn new(topic: &str, group: &str) -> Self {
        ConsumerBuilder {
            topic: topic.to_string(),
            group: group.to_string(),
            client_id: None,
            start: StartFrom::Committed,
            wait_ms: 500,
            auto_commit: Some(AUTO_COMMIT_INTERVAL),
            batch_bytes: 1024 * 1024,
            max_records: None,
            refresh: Some(ASSIGNMENT_REFRESH_INTERVAL),
        }
    }

    /// 自定义 client_id（缺省 `sdk-<纳秒时间戳>`；同组多实例必须唯一）
    pub fn client_id(mut self, id: &str) -> Self {
        self.client_id = Some(id.to_string());
        self
    }

    pub fn from_beginning(mut self) -> Self {
        self.start = StartFrom::Beginning;
        self
    }

    pub fn from_latest(mut self) -> Self {
        self.start = StartFrom::Latest;
        self
    }

    pub fn from_offset(mut self, offset: i64) -> Self {
        self.start = StartFrom::Offset(offset);
        self
    }

    pub fn from_timestamp_ms(mut self, ts_ms: i64) -> Self {
        self.start = StartFrom::Timestamp(ts_ms);
        self
    }

    /// 长轮询毫秒数（其余分区追平后 FETCH 挂在服务端等新消息；0 = 禁用）
    pub fn wait_ms(mut self, ms: u32) -> Self {
        self.wait_ms = ms;
        self
    }

    /// 自动提交周期（缺省 1s）；None = 仅 run 退出时一次性提交
    pub fn auto_commit_interval(mut self, d: Option<Duration>) -> Self {
        self.auto_commit = d;
        self
    }

    /// 单次 FETCH 窗口字节（缺省 1MB）
    pub fn batch_bytes(mut self, bytes: i32) -> Self {
        self.batch_bytes = bytes;
        self
    }

    /// 累计投递 N 条后 run 返回（有界作业；None = 无限跟随）
    pub fn max_records(mut self, n: u64) -> Self {
        self.max_records = Some(n);
        self
    }

    /// 分配同步周期（缺省 30s；None = 关闭）：每周期重注册一次合并最新分配，
    /// 接管离队成员释放且无人认领的分区（故障转移）。新增分区从该分区
    /// 已提交位点续读。老服务端上重注册等价心跳，无副作用。
    pub fn assignment_refresh_interval(mut self, d: Option<Duration>) -> Self {
        self.refresh = d;
        self
    }

    pub async fn connect(self, opts: &ConnectionOptions) -> SdkResult<Consumer> {
        let conn = QRelayConnection::connect(opts).await?;
        Ok(Consumer {
            conn,
            opts: opts.clone(),
            topic: self.topic,
            group: self.group,
            client_id: self.client_id.unwrap_or_else(|| {
                format!(
                    "sdk-{}",
                    std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .map(|d| d.as_nanos())
                        .unwrap_or(0)
                )
            }),
            start: self.start,
            wait_ms: self.wait_ms,
            auto_commit: self.auto_commit,
            batch_bytes: self.batch_bytes,
            max_records: self.max_records,
            refresh: self.refresh,
            stop: Arc::new(AtomicBool::new(false)),
        })
    }
}

/// 消费者（单连接；一个消费者实例 = 消费组里的一个成员）
pub struct Consumer {
    conn: QRelayConnection,
    /// 连接选项（断线自愈时重建连接用）
    opts: ConnectionOptions,
    topic: String,
    group: String,
    client_id: String,
    start: StartFrom,
    wait_ms: u32,
    auto_commit: Option<Duration>,
    batch_bytes: i32,
    max_records: Option<u64>,
    /// 分配同步周期（None = 关闭）
    refresh: Option<Duration>,
    stop: Arc<AtomicBool>,
}

impl Consumer {
    /// 停止句柄（跨任务克隆使用；stop 后 run 在当前批次收尾即返回）
    pub fn stop_handle(&self) -> StopHandle {
        StopHandle(Arc::clone(&self.stop))
    }

    /// 消费主循环：连接消费组 → 轮询 FETCH → 逐条回调 → 自动提交。
    ///
    /// 返回条件：`stop_handle().stop()`、`max_records` 投满、handler
    /// 返回 Err（错误上抛，退出前提交已处理进度）、或致命服务端/协议错误。
    /// 退出前统一提交脏位点（at-least-once：重启从上次提交位重拉）。
    ///
    /// **断线自愈**：网络级错误（连接断开 / I/O 失败）不再退出
    /// run——外层循环指数退避（1s 起 ×2 封顶 30s，成功即复位）重建连接
    /// 并重新加入消费组，内存位点/脏分区/投递计数跨会话保留，服务端
    /// 重启或网络抖动对调用方透明（长窗口断线期间 `stop()` 仍即时生效）。
    pub async fn run<F>(&mut self, mut on_record: F) -> SdkResult<()>
    where
        F: FnMut(Record) -> SdkResult<()> + Send,
    {
        let mut st = SessionState {
            partition_offsets: HashMap::new(),
            dirty: HashSet::new(),
            received: 0,
        };
        let mut backoff = RECONNECT_BACKOFF_START;

        loop {
            match self.run_session(&mut on_record, &mut st).await {
                SessionEnd::Finished(result) => {
                    // 退出路径：最终提交（at-least-once 的"已处理"边界）
                    if !st.dirty.is_empty() {
                        self.commit_dirty(&st.partition_offsets, &mut st.dirty).await;
                    }
                    return result;
                }
                SessionEnd::Disconnected => {
                    if self.stop.load(Ordering::SeqCst) {
                        return Ok(());
                    }
                    let mut waited = Duration::ZERO;
                    while waited < backoff {
                        tokio::time::sleep(STOP_POLL_SLICE).await;
                        waited += STOP_POLL_SLICE;
                        if self.stop.load(Ordering::SeqCst) {
                            return Ok(());
                        }
                    }
                    match QRelayConnection::connect(&self.opts).await {
                        Ok(conn) => {
                            self.conn = conn;
                            backoff = RECONNECT_BACKOFF_START;
                        }
                        Err(_) => {
                            backoff = std::cmp::min(backoff.saturating_mul(2), RECONNECT_BACKOFF_MAX);
                            continue;
                        }
                    }
                }
            }
        }
    }

    /// 单次消费会话：join → 起点解析 → 轮询循环。
    /// 网络级错误返回 [`SessionEnd::Disconnected`] 交外层自愈；其余错误
    /// （服务端业务错误/协议错误/handler 错误）作为终结返回。
    async fn run_session<F>(
        &mut self,
        on_record: &mut F,
        st: &mut SessionState,
    ) -> SessionEnd
    where
        F: FnMut(Record) -> SdkResult<()> + Send,
    {
        let assignments = match self.join_group().await {
            Ok(a) => a,
            Err(e) => return classify(e),
        };

        // 起点解析（Latest/Timestamp 需要元数据查询）：首次会话解析全部分区；
        // 断线重连的会话只解析新拿到的分区——已有分区的内存位点保留续读
        for a in &assignments {
            if !st.partition_offsets.contains_key(&a.partition) {
                match self.resolve_start(a.partition, a.last_offset).await {
                    Ok(start) => {
                        st.partition_offsets.insert(a.partition, start);
                    }
                    Err(e) => return classify(e),
                }
            }
        }
        let mut part_list: Vec<i32> = assignments.iter().map(|a| a.partition).collect();
        let mut cycle_idx: usize = 0;
        // follow 语义：暂时无数据的分区（长轮询窗口内）
        let mut waiting: HashSet<i32> = HashSet::new();

        let mut last_heartbeat = Instant::now();
        let mut last_commit = Instant::now();
        let mut last_refresh = Instant::now();

        loop {
            // 停止检查点：批次间 / 空转间
            if self.stop.load(Ordering::SeqCst) {
                return SessionEnd::Finished(Ok(()));
            }

            // 心跳：FETCH/COMMIT 不计，10s 窗口内必须显式 touch。
            // 会话丢失（被清组/分区易主）→ 重订阅；网络断 → 外层自愈
            if last_heartbeat.elapsed() >= HEARTBEAT_INTERVAL {
                match self.heartbeat().await {
                    Ok(()) => {}
                    Err(e) if matches!(e.code(), Some(1010 | 1004 | 1005)) => {
                        match self
                            .reconnect(
                                &mut part_list,
                                &mut st.partition_offsets,
                                &mut st.dirty,
                                &mut waiting,
                            )
                            .await
                        {
                            Ok(()) => {
                                last_heartbeat = Instant::now();
                                continue;
                            }
                            Err(e2) => return classify(e2),
                        }
                    }
                    Err(e) => return classify(e),
                }
                last_heartbeat = Instant::now();
            }

            // 分配同步（故障转移）：周期重注册合并最新分配——接管离队成员
            // 释放且无人认领的分区。空手成员也靠它拿到后续释放的分区。
            if let Some(interval) = self.refresh {
                if last_refresh.elapsed() >= interval {
                    match self
                        .reconnect(
                            &mut part_list,
                            &mut st.partition_offsets,
                            &mut st.dirty,
                            &mut waiting,
                        )
                        .await
                    {
                        Ok(()) => {}
                        Err(e) => return classify(e),
                    }
                    last_refresh = Instant::now();
                    last_heartbeat = Instant::now(); // Connect 刷新了服务端心跳计时
                    continue; // 分区列表可能已变，本轮重新选分区
                }
            }

            // 自动提交
            if !st.dirty.is_empty() {
                if let Some(interval) = self.auto_commit {
                    if last_commit.elapsed() >= interval {
                        self.commit_dirty(&st.partition_offsets, &mut st.dirty).await;
                        last_commit = Instant::now();
                    }
                }
            }

            if part_list.is_empty() {
                tokio::time::sleep(Duration::from_millis(50)).await;
                continue;
            }

            let partition = part_list[cycle_idx % part_list.len()];
            cycle_idx = (cycle_idx + 1) % part_list.len();
            if waiting.contains(&partition) {
                continue;
            }

            let current_offset = *st.partition_offsets.get(&partition).unwrap_or(&0);

            // 长轮询：其余分区都已追平 → FETCH 挂在服务端等新消息
            let others_caught_up = part_list
                .iter()
                .all(|p| *p == partition || waiting.contains(p));
            let fetch_wait = if self.wait_ms > 0 && others_caught_up {
                self.wait_ms
            } else {
                0
            };

            let payload = binfmt::build_fetch(
                &self.topic,
                partition,
                current_offset,
                self.batch_bytes,
                &self.group,
                &self.client_id,
                fetch_wait,
            );

            let resp = match self.conn.send_raw(payload).await {
                Ok(r) => r,
                Err(e) => return classify(e),
            };

            match resp {
                ServerMessage::FetchResponse { messages, .. } => {
                    if messages.is_empty() {
                        waiting.insert(partition);
                        if waiting.len() == part_list.len() {
                            // 全部分区追平：本轮结束，清空 waiting 让下一轮立即
                            // 重新长轮询。修复前只有"长轮询禁用"分支清空——长轮询
                            // 开启时最后一个分区的空应答让全部分区留在 waiting，
                            // 循环不再发 FETCH、也不经过任何 await 地空转（烧满
                            // 一个核）直到下一次心跳，空闲后到达的新消息收不到
                            if fetch_wait == 0 {
                                // 长轮询禁用：整轮空转一轮的节奏
                                tokio::time::sleep(Duration::from_millis(u64::from(
                                    self.wait_ms.max(50),
                                )))
                                .await;
                            }
                            waiting.clear();
                        }
                        continue;
                    }
                    waiting.remove(&partition);

                    let mut handler_err = None;
                    for msg in &messages {
                        if let Some(max) = self.max_records {
                            if st.received >= max {
                                break;
                            }
                        }
                        let record = Record {
                            topic: self.topic.clone(),
                            partition,
                            offset: msg.offset,
                            timestamp: msg.timestamp,
                            key: msg.key.clone(),
                            value: msg.value.get().as_bytes().to_vec(),
                        };
                        match on_record(record) {
                            Ok(()) => {
                                st.received += 1;
                                st.partition_offsets.insert(partition, msg.offset + 1);
                                st.dirty.insert(partition);
                            }
                            Err(e) => {
                                handler_err = Some(e);
                                break;
                            }
                        }
                    }

                    // 投满即退（提交在外层统一做）
                    if let Some(max) = self.max_records {
                        if st.received >= max {
                            return SessionEnd::Finished(Ok(()));
                        }
                    }
                    if let Some(e) = handler_err {
                        return SessionEnd::Finished(Err(e));
                    }
                }
                // 重平衡：分区易主 → 重连合并新分配（位点保留）
                ServerMessage::Error { code, message: _ } if code == 1010 => {
                    match self
                        .reconnect(
                            &mut part_list,
                            &mut st.partition_offsets,
                            &mut st.dirty,
                            &mut waiting,
                        )
                        .await
                    {
                        Ok(()) => {
                            last_heartbeat = Instant::now();
                            continue;
                        }
                        Err(e) => return classify(e),
                    }
                }
                ServerMessage::Error { code, message } => {
                    return SessionEnd::Finished(Err(SdkError::Server { code, message }))
                }
                other => {
                    return SessionEnd::Finished(Err(SdkError::Protocol(format!(
                        "unexpected fetch resp: {:?}",
                        other
                    ))))
                }
            }
        }
    }

    /// 提交语义说明（v1）：位点状态由 `run` 循环持有，提交发生在
    /// 自动提交周期与 `run` 退出路径（含 handler 出错/stop/max 投满）。
    /// `auto_commit_interval(None)` = 关闭周期提交、仅在 run 退出时一次
    /// 性提交（批处理式语义：崩溃恢复后从上次提交位整段重拉）。

    /// 加入消费组：Connect → 分配（全被占用时按 REASSIGN_POLL 周期重试，
    /// 重注册视作心跳——其他消费者退出后即可分到）
    async fn join_group(&mut self) -> SdkResult<Vec<qrelay::protocol::PartitionAssignment>> {
        loop {
            let resp = self
                .conn
                .request(&ClientMessage::Connect {
                    topic: self.topic.clone(),
                    group: self.group.clone(),
                    client_id: self.client_id.clone(),
                })
                .await?;
            match resp {
                ServerMessage::ConnectOk { assignments, .. } if !assignments.is_empty() => {
                    return Ok(assignments)
                }
                ServerMessage::ConnectOk { .. } => {
                    // 分区全被同组其他消费者占用：周期重试
                    if self.stop.load(Ordering::SeqCst) {
                        return Ok(vec![]);
                    }
                    tokio::time::sleep(REASSIGN_POLL).await;
                }
                ServerMessage::Error { code, message } => {
                    return Err(SdkError::Server { code, message })
                }
                other => {
                    return Err(SdkError::Protocol(format!(
                        "unexpected connect resp: {:?}",
                        other
                    )))
                }
            }
        }
    }

    /// 起点解析：StartFrom → 各分区起始 offset
    async fn resolve_start(&mut self, partition: i32, committed: i64) -> SdkResult<i64> {
        match self.start {
            StartFrom::Committed => Ok(committed),
            StartFrom::Beginning => Ok(0),
            StartFrom::Offset(o) => Ok(o),
            StartFrom::Latest => self.latest_offset(partition).await,
            StartFrom::Timestamp(ts) => {
                match self
                    .conn
                    .request(&ClientMessage::OffsetForTime {
                        topic: self.topic.clone(),
                        partition,
                        timestamp_ms: ts,
                    })
                    .await
                {
                    Ok(ServerMessage::OffsetForTimeOk {
                        offset: Some(o), ..
                    }) => Ok(o),
                    // 无命中（目标晚于全部数据）→ 最新水位等新数据
                    Ok(ServerMessage::OffsetForTimeOk { .. }) => {
                        self.latest_offset(partition).await
                    }
                    Ok(ServerMessage::Error { code, message }) => {
                        Err(SdkError::Server { code, message })
                    }
                    Ok(other) => Err(SdkError::Protocol(format!(
                        "unexpected offset_for_time resp: {:?}",
                        other
                    ))),
                    Err(e) => Err(e),
                }
            }
        }
    }

    /// 最新水位（ListTopics：latest+1；空分区 -1 → 0）
    async fn latest_offset(&mut self, partition: i32) -> SdkResult<i64> {
        match self.conn.request(&ClientMessage::ListTopics).await? {
            ServerMessage::TopicsList { topics, .. } => topics
                .iter()
                .find(|t| t.name == self.topic)
                .and_then(|t| t.latest_offsets.get(partition as usize).copied())
                .map(|latest| if latest >= 0 { latest + 1 } else { 0 })
                .ok_or_else(|| SdkError::Server {
                    code: 1001,
                    message: format!("topic '{}' not found", self.topic),
                }),
            other => Err(SdkError::Protocol(format!(
                "unexpected list_topics: {:?}",
                other
            ))),
        }
    }

    async fn heartbeat(&mut self) -> SdkResult<()> {
        self.conn
            .send(&ClientMessage::Heartbeat {
                group: self.group.clone(),
                client_id: self.client_id.clone(),
            })
            .await
            .map(|_| ())
    }

    /// 重注册合并分配（1010 重连与周期分配同步共用）：位点位图保留仍归属
    /// 的分区、新分区按已提交位点补齐。
    ///
    /// 被移除的分区（被抢走）：从位点表与脏集合移除，**不替它提交**——发现
    /// 分区易主时新主可能已经提交到更靠后的位点（服务端无 fencing、COMMIT 不
    /// 校验所有权），迟到的旧进度提交只会把组位点回拨；本方未提交的进度由
    /// 新主按已提交位点重放（at-least-once：重复而非回拨）。不移除的话，留着
    /// 的旧位点此后仍会被周期提交，重新拿回该分区时也会按过期的内存位点续读。
    async fn reconnect(
        &mut self,
        part_list: &mut Vec<i32>,
        offsets: &mut HashMap<i32, i64>,
        dirty: &mut HashSet<i32>,
        waiting: &mut HashSet<i32>,
    ) -> SdkResult<()> {
        let resp = self
            .conn
            .request(&ClientMessage::Connect {
                topic: self.topic.clone(),
                group: self.group.clone(),
                client_id: self.client_id.clone(),
            })
            .await?;
        match resp {
            ServerMessage::ConnectOk { assignments, .. } => {
                let new_parts: HashSet<i32> = assignments.iter().map(|a| a.partition).collect();
                let removed: Vec<i32> = offsets
                    .keys()
                    .copied()
                    .filter(|p| !new_parts.contains(p))
                    .collect();
                if !removed.is_empty() {
                    offsets.retain(|p, _| new_parts.contains(p));
                    dirty.retain(|p| new_parts.contains(p));
                }
                *part_list = assignments.iter().map(|a| a.partition).collect();
                for a in &assignments {
                    // 已提交位点领先于内存位点 → 以已提交为准：分区可能在两次观察
                    // 之间易主义回归（本轮没赶上 1010，内存里是落后的旧位点），或
                    // 位点被外部重置过。本方一直在消费的分区内存位点恒 ≥ 已提交，
                    // 不会误触发；内存领先的（未提交进度）保持不动
                    if offsets
                        .get(&a.partition)
                        .map_or(true, |cur| *cur < a.last_offset)
                    {
                        offsets.insert(a.partition, a.last_offset);
                    }
                }
                waiting.clear();
                Ok(())
            }
            ServerMessage::Error { code, message } => Err(SdkError::Server { code, message }),
            other => Err(SdkError::Protocol(format!(
                "unexpected connect resp: {:?}",
                other
            ))),
        }
    }

    /// 提交脏分区（best-effort：单分区失败不打断消费）
    async fn commit_dirty(&mut self, offsets: &HashMap<i32, i64>, dirty: &mut HashSet<i32>) {
        for p in dirty.drain() {
            if let Some(off) = offsets.get(&p) {
                let _ = self
                    .conn
                    .send(&ClientMessage::Commit {
                        topic: self.topic.clone(),
                        partition: p,
                        group: self.group.clone(),
                        client_id: self.client_id.clone(),
                        offset: *off,
                    })
                    .await;
            }
        }
    }
}

/// 会话状态：跨断线重连保留（内存位点 / 脏分区 / 投递计数）——
/// 重连后的新会话从内存位点续拉，不重复投递已处理批次
struct SessionState {
    partition_offsets: HashMap<i32, i64>,
    dirty: HashSet<i32>,
    received: u64,
}

/// 单次消费会话的终结方式
enum SessionEnd {
    /// 正常终结（stop / max_records / handler 错误 / 致命服务端或协议错误）
    Finished(SdkResult<()>),
    /// 网络级错误（连接断开 / I/O 失败）——外层退避重连后重开会话
    Disconnected,
}

/// 错误分派：网络级 → 自愈；服务端/协议级 → 终结上抛
fn classify(e: SdkError) -> SessionEnd {
    if matches!(e, SdkError::Io(_) | SdkError::Closed) {
        SessionEnd::Disconnected
    } else {
        SessionEnd::Finished(Err(e))
    }
}
