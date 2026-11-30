//! 灾备复制（v0.7.0）：standby 节点的异步日志拉取任务。
//!
//! 架构（pull 复制，primary 零改动零配置）：
//!
//! ```text
//! 上游生产者 ──PRODUCE──▶ primary (QRelay) ◀──FETCH/COMMIT── standby (QRelay + replication 配置)
//!                                                    │
//!                              消费者 ◀──FETCH──────┘（standby 同时对外提供只读/接管服务）
//! ```
//!
//! standby 内置复制任务以**普通消费者**身份工作，完全复用现有协议与热路径：
//! - `AUTH`（可选）→ `LIST_TOPICS` 发现 topic → 本地建题对齐分区数 →
//!   `CONNECT(group=__replicator)` 独占全部分区（组内单消费者）；
//! - 每轮对每个分区 `FETCH(local 水位)`（二进制线格式，wait_ms=0 短轮询），
//!   按**原始 offset/timestamp** 写入本地日志（幂等去重前缀 + 容洞前跳）；
//! - 定期 `LIST_GROUPS` + 组位点同步：primary 组位点 **clamp 到本地水位**后
//!   写本地 OffsetStore（重复消费可接受、跳过不可接受）；
//! - 定期 `COMMIT` 本地水位到 primary 的 `__replicator` 组——
//!   主侧 metrics 的 `consumer_lag{group="__replicator"}` 即复制滞后，免费可观测。
//!
//! 复制位点 = 本地日志水位（无需独立位点文件）：FETCH 从 `latest+1` 起，
//! 重放天然幂等（`append_replicated_batch` 去重前缀）。
//!
//! 容错语义：
//! - 断线重连：指数退避 1s→30s，会话健康存活 ≥30s 后归零；断开连接即从
//!   primary 消费组注销（服务端 on_disconnect 语义），重连 CONNECT 重新全量接管；
//! - 分区扩容：`CONNECT` 重注册只刷新心跳不重算分配（组管理器语义），故发现
//!   分区数变化时**重建会话**（断开注销 → 重连全量接管新分区数）；
//! - FETCH 1010（所有权丢失，如被后台清理回收）：同样走会话重建；
//! - 容洞：primary retention 删掉的区间，本地按前跳处理（有数据随首条记录
//!   前跳，无数据由 `advance_replication_watermark` 纯水位前跳）；
//! - 分叉检测：primary 水位落后于本地（老主未清数据回接）时告警。
//!
//! **提升（failover，v0.9 自动仲裁）**：
//! - 人工：CLI `failover`（Promote 消息）或删除 `replication:` 段重启；
//! - 自动（`failover: auto`）：primary 连续不可达超过 `failover_timeout_secs`
//!   且提升瞬间滞后 ≤ `failover_max_lag_msgs`（0=不限）→ 自动提升：
//!   `term = max(本地, 见过的 primary term) + 1` 持久化 cluster.meta →
//!   写闸开放（1016 解除）→ 尽力向老主投递 Demote 围栏（可达即秒级只读）。
//!   从未成功连过 primary 的 standby 永不自动提升（防空库接管）。
//! 老主恢复后**禁止**带旧数据直接回接（会分叉）——必须清空数据目录重新复制。

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::watch;
use tracing::{debug, info, warn};

use crate::cluster::{ClusterState, Role};
use crate::config::{FailoverMode, ReplicationConfig};
use crate::error::ErrorCode;
use crate::metrics::Metrics;
use crate::protocol::binfmt;
use crate::protocol::codec::{self, Decoder};
use crate::protocol::{ClientMessage, ServerMessage};
use crate::storage::{LogStore, OffsetStore, ReplicatedRecord};

/// 复制专用消费组名（primary 侧可见；`consumer_lag{group="__replicator"}` = 复制滞后）
pub const REPL_GROUP: &str = "__replicator";
/// 复制连接的 client_id（单连接，全局唯一）
pub const REPL_CLIENT_ID: &str = "__replicator-standby";

/// 单请求超时：primary 卡死不应冻结复制任务（超时按会话错误处理触发重连）
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
/// TCP 建连超时（v0.9）：不可达主机的 SYN 重试默认 ~20s+ 会拖慢自动提升
/// 判定节奏，显式收紧（拒绝/超时都按会话错误走退避重连）
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
/// 提升时向老主投递 Demote 的整体超时（可达的老主几秒内应答）
const FENCE_TIMEOUT: Duration = Duration::from_secs(10);
/// 会话健康存活该时长后断开，重连退避归零（说明链路本来健康，故障是新的）
const BACKOFF_RESET_AFTER: Duration = Duration::from_secs(30);
/// 重连退避上下限
const BACKOFF_MIN: Duration = Duration::from_secs(1);
const BACKOFF_MAX: Duration = Duration::from_secs(30);
/// 退避睡眠期间的角色哨兵周期（外部 Promote 消息提升后 ≤250ms 内退出任务）
const ROLE_WATCH_TICK: Duration = Duration::from_millis(250);

// ==================== 内部客户端 ====================

/// 面向 primary 的极简客户端：单连接一问一答，复用共享 codec 与双格式
/// 线格式（FETCH 热路径自动走二进制）。主备间为明文内网通道（需要加密
/// 时用 stunnel/ssh 隧道，见 docs/07-disaster-recovery.md）。
struct PrimaryClient {
    stream: TcpStream,
    decoder: Decoder,
}

impl PrimaryClient {
    async fn connect(cfg: &ReplicationConfig) -> Result<Self> {
        // 建连 + AUTH + 压缩协商。老 primary（不认识 Compression 消息）会
        // 直接断连——此时重建会话并跳过协商（降级为未压缩拉取，功能无损）。
        let mut client = Self::connect_tcp(cfg).await?;
        client.auth(cfg).await?;
        match client.negotiate_compression().await {
            Ok(()) => Ok(client),
            Err(_) => {
                info!("[Replication] primary 对压缩协商断连（老版本？），重建未压缩会话");
                let mut legacy = Self::connect_tcp(cfg).await?;
                legacy.auth(cfg).await?;
                Ok(legacy)
            }
        }
    }

    /// TCP 建连（不含任何协议交互）；v0.9 起 5s 超时（见 CONNECT_TIMEOUT）
    async fn connect_tcp(cfg: &ReplicationConfig) -> Result<Self> {
        let stream =
            tokio::time::timeout(CONNECT_TIMEOUT, TcpStream::connect(&cfg.primary_address))
                .await
                .map_err(|_| {
                    anyhow::anyhow!(
                        "连接 primary {} 超时（{}s）",
                        cfg.primary_address,
                        CONNECT_TIMEOUT.as_secs()
                    )
                })?
                .with_context(|| format!("连接 primary {} 失败", cfg.primary_address))?;
        stream.set_nodelay(true).ok();
        Ok(Self {
            stream,
            decoder: Decoder::new(),
        })
    }

    /// primary 启用认证时必须首消息 AUTH（1012/1013 会话错误 → 退避重连）
    async fn auth(&mut self, cfg: &ReplicationConfig) -> Result<()> {
        if let Some(token) = &cfg.token {
            match self
                .request(&ClientMessage::Auth {
                    token: token.clone(),
                })
                .await?
            {
                ServerMessage::AuthOk { .. } => {}
                ServerMessage::Error { code, message } => {
                    bail!("primary 拒绝认证 ({}): {}", code, message)
                }
                other => bail!("AUTH 应答异常: {:?}", other),
            }
        }
        Ok(())
    }

    /// v0.8 传输压缩协商：FETCH 应答记录块满阈值压 0x0F。
    /// - CompressionOk → 本连接压缩启用；
    /// - Error（不支持）→ 优雅降级，连接继续用（未压缩）；
    /// - 传输错误（老 primary 对未知消息断连）→ Err，由调用方重建未压缩会话。
    async fn negotiate_compression(&mut self) -> Result<()> {
        match self
            .request(&ClientMessage::Compression {
                codecs: vec!["lz4".to_string()],
            })
            .await
        {
            Ok(ServerMessage::CompressionOk { codec }) => {
                info!("[Replication] primary 传输压缩已启用: {}", codec);
                Ok(())
            }
            Ok(ServerMessage::Error { code, message }) => {
                info!(
                    "[Replication] primary 不支持传输压缩 ({}: {})，按未压缩拉取",
                    code, message
                );
                Ok(())
            }
            Ok(other) => {
                debug!(
                    "[Replication] 压缩协商应答异常（{:?}），按未压缩拉取",
                    other
                );
                Ok(())
            }
            Err(e) => Err(e),
        }
    }

    /// 发请求收应答（带超时，防 primary 卡死冻结复制任务）
    async fn request(&mut self, msg: &ClientMessage) -> Result<ServerMessage> {
        let payload = binfmt::encode_client(msg)
            .unwrap_or_else(|| serde_json::to_vec(msg).expect("ClientMessage 序列化不会失败"));
        self.stream
            .write_all(&codec::encode(&payload))
            .await
            .context("发送请求失败")?;

        match tokio::time::timeout(REQUEST_TIMEOUT, self.recv_response()).await {
            Ok(r) => r,
            Err(_) => bail!("primary 应答超时（{}s）", REQUEST_TIMEOUT.as_secs()),
        }
    }

    async fn recv_response(&mut self) -> Result<ServerMessage> {
        let mut buf = vec![0u8; 16 * 1024];
        loop {
            let n = self.stream.read(&mut buf).await.context("读取应答失败")?;
            if n == 0 {
                bail!("primary 关闭连接");
            }
            self.decoder.push(&buf[..n]);
            if let Some(frame) = self.decoder.decode()? {
                return binfmt::parse_server(&frame)
                    .map_err(|e| anyhow::anyhow!("应答解析失败: {}", e));
            }
        }
    }
}

// ==================== 复制任务 ====================

/// primary 侧发现的 topic 快照
#[derive(Debug, Clone)]
struct TopicState {
    name: String,
    partitions: i32,
}

/// 灾备复制任务（standby 进程内单实例，Runtime 拉起）
pub struct Replicator {
    cfg: ReplicationConfig,
    log_store: Arc<LogStore>,
    offset_store: Arc<tokio::sync::Mutex<OffsetStore>>,
    metrics: Arc<Metrics>,
    /// 集群状态（v0.9）：写闸/term 共享；外部 Promote 提升后本任务感知退出
    cluster: Arc<ClusterState>,
    /// 本节点对外地址（提升时作为 Demote.new_primary 信息字段）
    advertise_addr: String,
    /// 当前发现的 primary topics（每轮 discover 全量刷新）
    topics: Vec<TopicState>,
    /// 本会话已 CONNECT 的 topic → 连接时的分区数（检测扩容）
    connected: HashMap<String, i32>,
    /// 已告警"primary 落后本地"的分区（每会话一次，防刷屏）
    warned_behind: HashSet<(String, i32)>,
    /// 拉取节奏观测（每 10s 一条 info 摘要：轮数/消息/单请求耗时分布）
    round_stats: RoundStats,
    // ---- v0.9 自动仲裁判定状态 ----
    /// 最近一次**数据级**健康时刻（成功完整跑完一轮会话循环）。
    /// 建连成功不刷新——primary 假死（accept 后不应答）不能无限推迟提升
    last_progress: Instant,
    /// 是否至少成功建立过一次会话（从未连上的 standby 不允许自动提升）
    ever_connected: bool,
    /// 最近一次 discover 观测到的总滞后（条；提升护栏判据）
    last_lag: i64,
    /// 上次"滞后超护栏"告警时刻（1 分钟限频）
    last_lag_warn: Option<Instant>,
}

/// 拉取节奏统计（info 级周期摘要，排障用）
#[derive(Default)]
struct RoundStats {
    window_start: Option<Instant>,
    rounds: u64,
    messages: u64,
    fetch_n: u64,
    /// 单次 FETCH 端到端耗时累计（ms）
    fetch_ms_sum: u64,
    fetch_ms_max: u64,
    /// FETCH 返回消息数累计（观测单响应体量）
    fetch_msgs_sum: u64,
}

impl Replicator {
    pub fn new(
        cfg: ReplicationConfig,
        log_store: Arc<LogStore>,
        offset_store: Arc<tokio::sync::Mutex<OffsetStore>>,
        metrics: Arc<Metrics>,
        cluster: Arc<ClusterState>,
        advertise_addr: String,
    ) -> Self {
        Self {
            cfg,
            log_store,
            offset_store,
            metrics,
            cluster,
            advertise_addr,
            topics: Vec::new(),
            connected: HashMap::new(),
            warned_behind: HashSet::new(),
            round_stats: RoundStats::default(),
            last_progress: Instant::now(),
            ever_connected: false,
            last_lag: 0,
            last_lag_warn: None,
        }
    }

    /// 主循环：会话 → 断开退避 → 重连；shutdown / 已被提升 退出。
    /// 每次会话错误计一次 `replication_errors_total`。
    /// v0.9：`failover: auto` 时在退避节奏里评估自动提升。
    pub async fn run(mut self, mut shutdown: watch::Receiver<()>) {
        // 复制指标族随任务激活（standby 进程才导出 qrelay_replication_* 系列）
        self.metrics.enable_replication();
        info!(
            "[Replication] 灾备复制任务启动: primary={}, poll={}ms, discover={}ms, offsets={}ms, failover={:?}",
            self.cfg.primary_address,
            self.cfg.poll_interval_ms,
            self.cfg.discover_interval_ms,
            self.cfg.offsets_interval_ms,
            self.cfg.failover
        );
        let mut consecutive_failures = 0u32;
        loop {
            // 外部提升（Promote 消息 / 自动）后立即退出：本节点已是主，
            // 绝不能再以 __replicator 身份回拉（会与本地新写入抢水位）
            if self.cluster.role() != Role::Standby {
                info!(
                    "[Replication] 本节点角色已变为 {}（term {}），复制任务退出",
                    self.cluster.role().as_str(),
                    self.cluster.term()
                );
                self.metrics.repl_set_connected(false);
                return;
            }

            let session_start = Instant::now();
            // 会话内部持有 shutdown 的克隆（空闲睡眠时可感知关停）
            let mut session_shutdown = shutdown.clone();
            tokio::select! {
                _ = shutdown.changed() => {
                    info!("[Replication] 收到关停信号，复制任务退出");
                    self.metrics.repl_set_connected(false);
                    return;
                }
                result = self.session(&mut session_shutdown) => {
                    if let Err(e) = result {
                        self.metrics.repl_add_error();
                        warn!("[Replication] 复制会话中断: {:#}", e);
                    }
                }
            }
            self.metrics.repl_set_connected(false);

            // v0.9 自动仲裁：primary 不可达超时 + 滞后护栏 → 提升并退出
            if self.try_auto_promote().await {
                return;
            }

            // 健康存活过的会话（扩容重建/网络闪断）失败计数清零，
            // 持续失败才指数上升：1s → 2s → 4s → … → 30s 封顶
            if session_start.elapsed() >= BACKOFF_RESET_AFTER {
                consecutive_failures = 0;
            }
            consecutive_failures += 1;
            // 指数封顶 2^6：mul_f64 结果必须在 Duration 表示范围内（防 overflow panic）
            let exp = (consecutive_failures - 1).min(6) as i32;
            let backoff = (BACKOFF_MIN.mul_f64(2f64.powi(exp))).min(BACKOFF_MAX);
            info!(
                "[Replication] {:.1}s 后重连 primary {}（连续第 {} 次失败）",
                backoff.as_secs_f32(),
                self.cfg.primary_address,
                consecutive_failures
            );

            // 自动模式下把退避睡眠剪裁到提升判定时刻（deadline 已过则 100ms
            // 内醒来评估）；睡眠期间 250ms 哨兵检查外部提升（Promote 消息）
            let sleep_for = if self.auto_eligible() {
                let deadline =
                    self.last_progress + Duration::from_secs(self.cfg.failover_timeout_secs.max(1));
                let remain = deadline.saturating_duration_since(Instant::now());
                backoff.min(remain).max(Duration::from_millis(100))
            } else {
                backoff
            };
            let wake_at = Instant::now() + sleep_for;
            loop {
                let now = Instant::now();
                if now >= wake_at {
                    break;
                }
                let next_check = wake_at.min(now + ROLE_WATCH_TICK);
                tokio::select! {
                    _ = shutdown.changed() => {
                        info!("[Replication] 关停信号（等待重连期间），复制任务退出");
                        return;
                    }
                    _ = tokio::time::sleep_until(next_check.into()) => {
                        if self.cluster.role() != Role::Standby {
                            info!(
                                "[Replication] 等待重连期间检测到本节点已提升（term {}），复制任务退出",
                                self.cluster.term()
                            );
                            return;
                        }
                    }
                }
            }
        }
    }

    /// 自动提升前置条件（不含超时判定——那是 try_auto_promote 的事）
    fn auto_eligible(&self) -> bool {
        self.cfg.failover == FailoverMode::Auto
            && self.ever_connected
            && self.cluster.role() == Role::Standby
    }

    /// 评估并执行自动提升；true = 已提升（或已不可逆地进入提升流程），任务退出。
    /// 滞后超护栏时不提升但持续告警（primary 恢复后自愈，否则人工介入）。
    async fn try_auto_promote(&mut self) -> bool {
        if !self.auto_eligible() {
            return false;
        }
        let timeout = Duration::from_secs(self.cfg.failover_timeout_secs.max(1));
        if self.last_progress.elapsed() < timeout {
            return false;
        }
        // 数据丢失护栏：提升瞬间滞后超过阈值 → 拒绝（1 分钟限频告警）
        let max_lag = self.cfg.failover_max_lag_msgs as i64;
        if max_lag > 0 && self.last_lag > max_lag {
            let should_warn = self
                .last_lag_warn
                .map_or(true, |t| t.elapsed() >= Duration::from_secs(60));
            if should_warn {
                self.last_lag_warn = Some(Instant::now());
                warn!(
                    "[Replication] primary 不可达 {}s 且复制滞后 {} 条 > 护栏 {} 条，\
                     不自动提升（人工介入：CLI failover 或检查 primary）",
                    self.last_progress.elapsed().as_secs(),
                    self.last_lag,
                    max_lag
                );
            }
            return false;
        }
        warn!(
            "[Replication] primary {} 不可达 {}s（滞后 {} 条 ≤ 护栏 {} 条），执行自动提升",
            self.cfg.primary_address,
            self.last_progress.elapsed().as_secs(),
            self.last_lag,
            if max_lag > 0 {
                max_lag.to_string()
            } else {
                "不限".to_string()
            }
        );
        self.metrics.repl_set_connected(false);
        let outcome = execute_promotion(
            &self.cluster,
            &self.cfg,
            &self.metrics,
            &self.advertise_addr,
        )
        .await;
        if outcome.term > self.cluster.term() || self.cluster.role() == Role::Primary {
            info!("[Replication] 自动提升完成：{}", outcome.detail);
            return true;
        }
        // 落盘失败等异常：不退出，下一轮重试（detail 已含原因）
        warn!("[Replication] 自动提升未成功：{}", outcome.detail);
        false
    }

    /// 一次复制会话：连接 + AUTH → 发现对齐 → [发现 / 位点同步 / 拉取] 循环。
    /// 返回 Err 均为需要重连的会话级错误。
    async fn session(&mut self, shutdown: &mut watch::Receiver<()>) -> Result<()> {
        let mut client = PrimaryClient::connect(&self.cfg).await?;
        self.ever_connected = true;
        info!(
            "[Replication] 已连接 primary {}（token 认证: {}）",
            self.cfg.primary_address,
            self.cfg.token.is_some()
        );
        self.metrics.repl_set_connected(true);
        self.connected.clear();
        self.warned_behind.clear();

        let result = self.session_loop(&mut client, shutdown).await;

        self.metrics.repl_set_connected(false);
        self.connected.clear();
        result
    }

    async fn session_loop(
        &mut self,
        client: &mut PrimaryClient,
        shutdown: &mut watch::Receiver<()>,
    ) -> Result<()> {
        let discover_every = Duration::from_millis(self.cfg.discover_interval_ms.max(100));
        let offsets_every = Duration::from_millis(self.cfg.offsets_interval_ms.max(500));
        let poll_every = Duration::from_millis(self.cfg.poll_interval_ms.max(1));

        // 首轮立即发现 + 位点同步（含心跳）
        let mut next_discover = Instant::now();
        let mut next_offsets = Instant::now();

        loop {
            // 关停检查（无 await，drain 高峰也能及时退出）
            if shutdown.has_changed().unwrap_or(true) {
                info!("[Replication] 复制会话退出（关停信号）");
                return Ok(());
            }
            // v0.9：会话期间被外部提升（Promote 消息）→ 立即退出
            if self.cluster.role() != Role::Standby {
                info!(
                    "[Replication] 会话期间本节点已提升（term {}），复制会话退出",
                    self.cluster.term()
                );
                return Ok(());
            }

            let now = Instant::now();
            if now >= next_discover {
                self.discover(client).await?;
                next_discover = now + discover_every;
            }
            if now >= next_offsets {
                self.sync_offsets(client).await?;
                next_offsets = now + offsets_every;
            }

            let copied = self.poll_round(client).await?;
            if copied == 0 {
                // 追平：睡到下一个到期事件（发现/位点/轮询最早者）
                let wake = next_discover.min(next_offsets).min(now + poll_every);
                tokio::select! {
                    _ = shutdown.changed() => {
                        info!("[Replication] 复制会话退出（关停信号）");
                        return Ok(());
                    }
                    _ = tokio::time::sleep_until(wake.into()) => {}
                }
            }
            // copied > 0：立即下一轮（drain 追赶，RPO 亚秒级）

            // v0.9：一轮完整走完（发现/位点/拉取全部无错）= 数据级健康，
            // 刷新自动提升判定的计时基准
            self.last_progress = Instant::now();
        }
    }

    /// 发现 primary topics：本地建题对齐（只扩不缩）+ CONNECT 接管 + 刷新 lag。
    /// 分区数变化的已接管 topic 会触发会话重建（bail → 重连全量接管新分区数）。
    async fn discover(&mut self, client: &mut PrimaryClient) -> Result<()> {
        let (topics, primary_term) = match client.request(&ClientMessage::ListTopics).await? {
            ServerMessage::TopicsList {
                topics,
                cluster_term,
            } => (topics, cluster_term),
            ServerMessage::Error { code, message } => {
                bail!("LIST_TOPICS 被拒 ({}): {}", code, message)
            }
            other => bail!("LIST_TOPICS 应答异常: {:?}", other),
        };
        // v0.9：记录见过的 primary term——wipe 后重做 standby 再提升时
        // 保证新 term 仍高于老主（本地 meta 已删，靠见闻补）
        if primary_term > 0 {
            self.cluster.observe_primary_term(primary_term);
        }

        let mut lag: i64 = 0;
        let mut states: Vec<TopicState> = Vec::with_capacity(topics.len());
        for t in topics {
            // 本地对齐：不存在或分区更少 → 建题/扩分区（create_topic 幂等只扩不缩）。
            // compact 标记跟随 primary（v0.8：TopicInfo.compact，老 primary 缺字段 → false）
            let local_partitions = self.log_store.partition_count(&t.name);
            if local_partitions < t.partitions {
                self.log_store
                    .create_topic_with(&t.name, t.partitions, t.compact)
                    .with_context(|| format!("本地创建/扩容 topic '{}' 失败", t.name))?;
                info!(
                    "[Replication] 本地对齐 topic '{}': {} 分区（原 {}）",
                    t.name, t.partitions, local_partitions
                );
            }

            // lag 累计：primary latest − 本地 latest（本地超前不计负）
            for p in 0..t.partitions {
                let local_latest = self.log_store.latest_offset(&t.name, p)?;
                let primary_latest = t.latest_offsets.get(p as usize).copied().unwrap_or(-1);
                lag += (primary_latest - local_latest).max(0);
            }

            // CONNECT 接管（会话内每 topic 一次）；分区数变化 → 重建会话
            match self.connected.get(&t.name) {
                Some(&connected_partitions) if connected_partitions == t.partitions => {}
                Some(&connected_partitions) => {
                    // CONNECT 重注册只刷新心跳不重算分配（组管理器语义），
                    // 断开重连才能按新分区数全量接管
                    bail!(
                        "[Replication] topic '{}' 分区数变化 {} → {}，重建复制会话",
                        t.name,
                        connected_partitions,
                        t.partitions
                    );
                }
                None => {
                    match client
                        .request(&ClientMessage::Connect {
                            topic: t.name.clone(),
                            group: REPL_GROUP.to_string(),
                            client_id: REPL_CLIENT_ID.to_string(),
                        })
                        .await?
                    {
                        ServerMessage::ConnectOk { assignments, .. } => {
                            info!(
                                "[Replication] 接管 topic '{}'（{} 分区，分配 {} 个）",
                                t.name,
                                t.partitions,
                                assignments.len()
                            );
                        }
                        ServerMessage::Error { code, message } => {
                            bail!("CONNECT topic '{}' 被拒 ({}): {}", t.name, code, message)
                        }
                        other => bail!("CONNECT 应答异常: {:?}", other),
                    }
                    self.connected.insert(t.name.clone(), t.partitions);
                }
            }

            states.push(TopicState {
                name: t.name,
                partitions: t.partitions,
            });
        }
        self.topics = states;
        self.metrics.repl_set_lag(lag);
        self.last_lag = lag;
        debug!(
            "[Replication] 发现 {} 个 topic，总滞后 {} 条",
            self.topics.len(),
            lag
        );
        Ok(())
    }

    /// 一轮拉取：全 topic × 全分区各一次 FETCH（wait_ms=0），返回本轮落盘条数。
    /// 返回 Err = 会话级错误（断连/被拒/所有权丢失）→ 重建会话。
    async fn poll_round(&mut self, client: &mut PrimaryClient) -> Result<usize> {
        let mut total = 0usize;
        // 按 topic 快照遍历（discover 在本轮内不会并发改 self.topics）
        for t in self.topics.clone() {
            for p in 0..t.partitions {
                // 复制位点 = 本地日志水位
                let local_next = self.log_store.latest_offset(&t.name, p)? + 1;

                let t0 = Instant::now();
                let resp = client
                    .request(&ClientMessage::Fetch {
                        topic: t.name.clone(),
                        partition: p,
                        offset: local_next,
                        max_bytes: self.cfg.fetch_max_bytes,
                        group: REPL_GROUP.to_string(),
                        client_id: REPL_CLIENT_ID.to_string(),
                        wait_ms: 0,
                    })
                    .await?;
                let elapsed_ms = t0.elapsed().as_millis() as u64;
                let resp_msgs = match &resp {
                    ServerMessage::FetchResponse { messages, .. } => messages.len() as u64,
                    _ => 0,
                };
                {
                    let s = &mut self.round_stats;
                    s.fetch_n += 1;
                    s.fetch_ms_sum += elapsed_ms;
                    s.fetch_ms_max = s.fetch_ms_max.max(elapsed_ms);
                    s.fetch_msgs_sum += resp_msgs;
                }

                match resp {
                    ServerMessage::FetchResponse {
                        messages,
                        next_offset,
                        ..
                    } => {
                        if messages.is_empty() {
                            if next_offset > local_next {
                                // primary 该区间已被 retention 删除且当前无新消息：
                                // 纯水位前跳（不写数据），否则永远卡在已删区间
                                warn!(
                                    "[Replication] topic '{}#{}' 水位前跳 {} → {}（primary 已删 {} 条）",
                                    t.name, p, local_next, next_offset, next_offset - local_next
                                );
                                self.log_store.advance_replication_watermark(
                                    &t.name,
                                    p,
                                    next_offset,
                                )?;
                            } else if next_offset < local_next
                                && self.warned_behind.insert((t.name.clone(), p))
                            {
                                // primary 落后于本地（疑似老主未清数据回接 → 分叉）
                                warn!(
                                    "[Replication] topic '{}#{}' primary 水位 {} 落后本地 {}（疑似分叉，拒绝回退）",
                                    t.name, p, next_offset, local_next
                                );
                            }
                            continue;
                        }

                        // FETCH 返回自然连续；构造借用形态记录（value 零拷贝转 &[u8]）
                        let records: Vec<ReplicatedRecord> = messages
                            .iter()
                            .map(|m| ReplicatedRecord {
                                offset: m.offset,
                                timestamp: m.timestamp,
                                key: m.key.as_deref(),
                                value: m.value.get().as_bytes(),
                            })
                            .collect();
                        self.log_store
                            .append_replicated_batch(&t.name, p, &records)
                            .with_context(|| format!("复制写入 topic '{}#{}' 失败", t.name, p))?;
                        total += messages.len();
                        self.metrics.repl_add_messages(messages.len());
                    }
                    ServerMessage::Error { code, message } => {
                        if code == ErrorCode::NOT_PARTITION_OWNER.0 {
                            // 所有权丢失（后台清理/扩容重排）——重连即全量接管
                            bail!(
                                "FETCH '{}#{}' 所有权丢失 (1010)：{}（重建会话）",
                                t.name,
                                p,
                                message
                            );
                        }
                        bail!("FETCH '{}#{}' 被拒 ({}): {}", t.name, p, code, message);
                    }
                    other => bail!("FETCH 应答异常: {:?}", other),
                }
            }
        }

        // 周期摘要（10s 窗口）：轮数/消息速率/单 FETCH 平均与最大耗时/平均响应体量
        self.round_stats.rounds += 1;
        self.round_stats.messages += total as u64;
        let window = self
            .round_stats
            .window_start
            .get_or_insert_with(Instant::now);
        let elapsed = window.elapsed();
        if elapsed >= Duration::from_secs(10) {
            let s = &self.round_stats;
            let avg_fetch_ms = if s.fetch_n > 0 {
                s.fetch_ms_sum / s.fetch_n
            } else {
                0
            };
            let avg_fetch_msgs = if s.fetch_n > 0 {
                s.fetch_msgs_sum / s.fetch_n
            } else {
                0
            };
            info!(
                "[Replication] 拉取节奏: {} 轮 / {} 条（{} msg/s），FETCH {} 次平均 {}ms（最大 {}ms），平均响应 {} 条/次",
                s.rounds,
                s.messages,
                s.messages as f64 / elapsed.as_secs_f64(),
                s.fetch_n,
                avg_fetch_ms,
                s.fetch_ms_max,
                avg_fetch_msgs,
            );
            self.round_stats = RoundStats::default();
        }
        Ok(total)
    }

    /// 组位点同步 + 心跳 + 水位上报（一轮三件事，节奏 offsets_interval_ms）：
    /// 1. Heartbeat：保活 primary 消费组成员（FETCH 不刷新心跳）；
    /// 2. primary 各消费组位点 → clamp 到本地水位 → 写本地 OffsetStore
    ///    （提升后消费者从 min(primary 位点, 本地水位) 起消费：最多重复、绝不跳过）；
    /// 3. COMMIT 本地水位到 __replicator 组——主侧 lag 即复制滞后（免费观测）。
    async fn sync_offsets(&mut self, client: &mut PrimaryClient) -> Result<()> {
        // 心跳（best-effort：失败即会话错误，交给重连）
        client
            .request(&ClientMessage::Heartbeat {
                group: REPL_GROUP.to_string(),
                client_id: REPL_CLIENT_ID.to_string(),
            })
            .await?;

        for t in self.topics.clone() {
            let groups = match client
                .request(&ClientMessage::ListGroups {
                    topic: t.name.clone(),
                })
                .await?
            {
                ServerMessage::GroupsList { groups } => groups,
                ServerMessage::Error { code, message } => {
                    bail!("LIST_GROUPS '{}' 被拒 ({}): {}", t.name, code, message)
                }
                other => bail!("LIST_GROUPS 应答异常: {:?}", other),
            };

            // 组位点落本地（clamp 到本地水位；跳过复制组自身）
            {
                let mut offset_store = self.offset_store.lock().await;
                for g in &groups {
                    if g.name == REPL_GROUP {
                        continue;
                    }
                    for po in &g.offsets {
                        let local_latest = self.log_store.latest_offset(&t.name, po.partition)?;
                        let clamped = po.offset.min(local_latest + 1).max(0);
                        if clamped != po.offset {
                            debug!(
                                "[Replication] topic '{}#{}' 组 '{}' 位点 clamp: {} → {}（本地水位 {}）",
                                t.name, po.partition, g.name, po.offset, clamped, local_latest
                            );
                        }
                        offset_store.commit(&t.name, &g.name, po.partition, clamped)?;
                    }
                }
            }

            // 本地水位上报（主侧 consumer_lag{group="__replicator"} = 复制滞后）
            for p in 0..t.partitions {
                let local_next = self.log_store.latest_offset(&t.name, p)? + 1;
                if local_next <= 0 {
                    continue; // 空 topic 无需上报（latest=-1 → next=0）
                }
                match client
                    .request(&ClientMessage::Commit {
                        topic: t.name.clone(),
                        partition: p,
                        group: REPL_GROUP.to_string(),
                        client_id: REPL_CLIENT_ID.to_string(),
                        offset: local_next,
                    })
                    .await?
                {
                    ServerMessage::CommitAck { .. } => {}
                    ServerMessage::Error { code, message } => {
                        debug!(
                            "[Replication] 水位上报 '{}#{}' 被拒 ({}): {}（下一轮重试）",
                            t.name, p, code, message
                        );
                    }
                    other => bail!("COMMIT 应答异常: {:?}", other),
                }
            }
        }
        Ok(())
    }
}

// ==================== 提升/围栏执行体（v0.9） ====================

/// 一次提升的结果（自动/人工共用）
pub struct PromoteOutcome {
    /// 提升后的 term（未成功时 = 提升前的 term）
    pub term: i64,
    /// 老主围栏是否送达（false：不可达/被拒/未尝试）
    pub fenced: bool,
    /// 过程说明（日志与 PromoteOk.message 直接展示）
    pub detail: String,
}

/// 执行提升（自动仲裁与 Promote 消息共用）：
/// 1. `term = max(本地 term, 见过的 primary term) + 1`，落盘 cluster.meta
///    （落盘失败**不**翻转内存角色——重启会丢主身份，宁可保持 standby 重试；
///    与 fence 的"宁可误 fence"相反：fence 错向安全，promote 错向不越权）；
/// 2. 内存写闸开放（此后本节点接受写入，服务端口本就在听）；
/// 3. 尽力围栏老主：新建连接发 Demote（cluster_id + term），`FENCE_TIMEOUT`
///    限时。不可达 → 老主恢复后按 runbook 处置（有分叉告警兜底）。
pub async fn execute_promotion(
    cluster: &Arc<ClusterState>,
    cfg: &ReplicationConfig,
    metrics: &Arc<Metrics>,
    my_addr: &str,
) -> PromoteOutcome {
    let new_term = cluster.next_term();
    if let Err(e) = cluster.promote(new_term) {
        return PromoteOutcome {
            term: cluster.term(),
            fenced: false,
            detail: format!("cluster.meta 落盘失败，未提升: {}", e),
        };
    }
    metrics.failover_event();
    info!(
        "[Promote] 本节点已提升为主：term {}（cluster.meta 已落盘，写闸开放）",
        new_term
    );

    // 尽力围栏老主（限时；失败不回滚——本节点已是主，老主按 runbook 处置）
    let fence = tokio::time::timeout(FENCE_TIMEOUT, async {
        let mut client = PrimaryClient::connect(cfg).await?;
        client
            .request(&ClientMessage::Demote {
                cluster_id: cfg.cluster_id.clone(),
                term: new_term,
                new_primary: my_addr.to_string(),
            })
            .await
    })
    .await;

    let fenced;
    let fence_note = match fence {
        Ok(Ok(ServerMessage::DemoteOk {
            accepted: true,
            term,
            role,
        })) => {
            fenced = true;
            format!("老主已围栏（term {}, role={}）", term, role)
        }
        Ok(Ok(ServerMessage::DemoteOk {
            accepted: false,
            term,
            role,
        })) => {
            fenced = false;
            // 拒绝的常见原因：老主没把自己声明成主备成员（dr.standbys 为空或不含
            // 本节点地址）、两侧 cluster_id 不一致。此时本节点已是主而老主仍接受写入，
            // 必须人工处置——把提示写到调用方看得到的地方（CLI failover / PromoteOk）
            format!(
                "老主拒绝围栏（其 term {}, role={}）——核对老主 dr.standbys 是否含本节点地址、\
                 cluster_id 是否一致；老主仍在接受写入，须立即人工处置",
                term, role
            )
        }
        Ok(Ok(other)) => {
            fenced = false;
            format!("老主 Demote 应答异常: {:?}", other)
        }
        Ok(Err(e)) => {
            fenced = false;
            format!("围栏未送达（{}）——老主若恢复按 runbook 处置", e)
        }
        Err(_) => {
            fenced = false;
            format!(
                "围栏超时（{}s）——老主若恢复按 runbook 处置",
                FENCE_TIMEOUT.as_secs()
            )
        }
    };
    let detail = format!("term {} 提升完成；{}", new_term, fence_note);
    info!("[Promote] {}", detail);
    PromoteOutcome {
        term: new_term,
        fenced,
        detail,
    }
}
