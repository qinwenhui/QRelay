//! Prometheus 指标导出（v0.6.1）
//!
//! **零依赖手写**：不引入 prometheus/hyper 客户端库——指标本体是原子计数，
//! exposition 是文本拼接 + 一个只应答 `GET /metrics` 的极简 HTTP/1.1 服务
//! （解析首行、回包、关闭；Prometheus 抓取端完全兼容 `Connection: close`）。
//!
//! ## 指标一览
//!
//! | 指标 | 类型 | 标签 | 说明 |
//! |------|------|------|------|
//! | qrelay_build_info | gauge | version | 构建版本（恒为 1） |
//! | qrelay_uptime_seconds | gauge | - | 进程存活秒数 |
//! | qrelay_connections_accepted_total | counter | - | 累计接受的 TCP 连接 |
//! | qrelay_active_connections | gauge | - | 当前打开的连接数 |
//! | qrelay_requests_total | counter | type | 按消息类型累计的请求数 |
//! | qrelay_errors_total | counter | code,name | 按错误码累计的错误响应 |
//! | qrelay_messages_produced_total | counter | topic,partition | 追加的消息条数 |
//! | qrelay_bytes_produced_total | counter | topic,partition | 追加的 key+value 字节 |
//! | qrelay_messages_fetched_total | counter | topic,partition | FETCH 返回的消息条数 |
//! | qrelay_bytes_fetched_total | counter | topic,partition | FETCH 返回的 key+value 字节 |
//! | qrelay_partition_latest_offset | gauge | topic,partition | 分区末条 offset（无消息 -1） |
//! | qrelay_committed_offset | gauge | topic,group,partition | 组已提交位点 |
//! | qrelay_consumer_lag | gauge | topic,group,partition | 落后条数（末尾-已提交） |
//! | qrelay_group_consumers | gauge | group | 组内活跃消费者数 |
//! | qrelay_disk_used_percent / _free_bytes / _total_bytes | gauge | - | 数据盘（1s 采样缓存） |
//! | qrelay_disk_watermark_percent | gauge | - | 配置的水位线（0=禁用） |
//! | qrelay_metrics_scrapes_total | counter | - | exposition 自身被抓取次数 |
//! | qrelay_failover_events_total | counter | - | 提升事件（自动/人工，v0.9） |
//! | qrelay_quota_rejected_produce_total / _fetch_total | counter | - | 配额拒绝次数（1017，v0.9） |
//! | qrelay_cluster_role / qrelay_cluster_term | gauge | role / - | 集群角色与仲裁 term（v0.9） |
//!
//! 计数全部 `Relaxed`：仅观测，不参与任何正确性判断；热路径新增开销为
//! 每请求两次原子加、每批追加两次、每 fetch 两次——对照 74 万 msg/s
//! 逐条确认路径的预算可忽略。
//!
//! 未配置 `metrics.bind_address`（默认）时不启动监听、不注册任何计数，
//! 行为与 v0.6.0 完全一致。

use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, AtomicU8, Ordering};
use std::sync::Arc;
use std::time::Instant;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tracing::{info, warn};

use crate::consumer::ConsumerGroupManager;
use crate::disk_guard::DiskGuard;
use crate::protocol::{ClientMessage, ServerMessage};
use crate::storage::{LogStore, OffsetStore};

/// 请求类型桶（标签值固定，避免高基数）
const REQUEST_KINDS: [&str; 16] = [
    "produce",
    "produce_batch",
    "fetch",
    "commit",
    "connect",
    "heartbeat",
    "create_topic",
    "admin",
    "auth",
    "dlq",
    "compression",
    "offset_for_time",
    "compact_topic",
    "promote",
    "demote",
    "span_fetch",
];

/// 进程级指标（原子计数本体）
pub struct Metrics {
    started_at: Instant,
    /// 累计接受的连接
    pub connections_accepted: AtomicU64,
    /// 当前活跃连接（开-关差值）
    active_connections: AtomicI64,
    /// 按 REQUEST_KINDS 下标的请求数
    requests: [AtomicU64; 16],
    /// 按错误码 1001..=1017 下标的错误响应数
    errors: [AtomicU64; 17],
    /// exposition 被抓取次数
    pub scrapes: AtomicU64,
    // ---- 灾备复制（v0.7.0）：standby 节点的复制任务观测 ----
    /// 复制任务已启用（配置 replication 段后置位；控制指标是否导出）
    replication_enabled: AtomicBool,
    /// 与 primary 的连接状态（1=已连接且复制中）
    repl_connected: AtomicU8,
    /// 累计复制落盘的消息数
    repl_messages: AtomicU64,
    /// 复制会话错误次数（断连/请求被拒等，触发重连）
    repl_errors: AtomicU64,
    /// 全分区滞后消息总数（primary latest 之和 − 本地 latest 之和）
    repl_lag: AtomicI64,
    // ---- 自动仲裁 / 配额（v0.9） ----
    /// 提升事件次数（自动或人工，每次 promote +1）
    failover_events: AtomicU64,
    /// 生产方向配额拒绝次数（1017）
    quota_rejected_produce: AtomicU64,
    /// 消费方向配额拒绝次数（1017）
    quota_rejected_fetch: AtomicU64,
}

impl Default for Metrics {
    fn default() -> Self {
        Self::new()
    }
}

impl Metrics {
    pub fn new() -> Self {
        Self {
            started_at: Instant::now(),
            connections_accepted: AtomicU64::new(0),
            active_connections: AtomicI64::new(0),
            requests: std::array::from_fn(|_| AtomicU64::new(0)),
            errors: std::array::from_fn(|_| AtomicU64::new(0)),
            scrapes: AtomicU64::new(0),
            replication_enabled: AtomicBool::new(false),
            repl_connected: AtomicU8::new(0),
            repl_messages: AtomicU64::new(0),
            repl_errors: AtomicU64::new(0),
            repl_lag: AtomicI64::new(0),
            failover_events: AtomicU64::new(0),
            quota_rejected_produce: AtomicU64::new(0),
            quota_rejected_fetch: AtomicU64::new(0),
        }
    }

    /// 消息类型 → 请求桶下标
    fn kind_index(msg: &ClientMessage) -> usize {
        match msg {
            ClientMessage::Produce { .. } | ClientMessage::ProduceBin { .. } => 0,
            ClientMessage::ProduceBatch { .. } | ClientMessage::ProduceBatchBin { .. } => 1,
            ClientMessage::Fetch { .. } => 2,
            ClientMessage::Commit { .. } => 3,
            ClientMessage::Connect { .. } => 4,
            ClientMessage::Heartbeat { .. } => 5,
            ClientMessage::CreateTopic { .. } => 6,
            ClientMessage::ListTopics
            | ClientMessage::ListGroups { .. }
            | ClientMessage::GetGroupOffsets { .. } => 7,
            ClientMessage::Auth { .. } => 8,
            ClientMessage::Dlq { .. } => 9,
            ClientMessage::Compression { .. } => 10,
            ClientMessage::OffsetForTime { .. } => 11,
            ClientMessage::CompactTopic { .. } => 12,
            ClientMessage::Promote { .. } => 13,
            ClientMessage::Demote { .. } => 14,
            ClientMessage::SpanFetch { .. } => 15,
        }
    }

    /// 连接建立/断开（活跃 gauge 的增减）
    pub fn conn_opened(&self) {
        self.connections_accepted.fetch_add(1, Ordering::Relaxed);
        self.active_connections.fetch_add(1, Ordering::Relaxed);
    }

    pub fn conn_closed(&self) {
        self.active_connections.fetch_sub(1, Ordering::Relaxed);
    }

    /// 消息处理漏斗统一观测：请求计数 + 错误响应计数
    /// （auth 闸门的拒绝也经 handle_message 返回，同样计入）
    pub fn observe(
        &self,
        msg: &ClientMessage,
        result: &Result<Option<ServerMessage>, anyhow::Error>,
    ) {
        self.requests[Self::kind_index(msg)].fetch_add(1, Ordering::Relaxed);
        if let Ok(Some(ServerMessage::Error { code, .. })) = result {
            self.observe_error(*code);
        }
    }

    /// 记一次错误应答（按错误码；1001..=1017 之外的码忽略）。连接层生成的错误
    /// 应答（消息无法解析 / 帧超限 / 存储读写失败）经
    /// `ConnectionHandler::on_connection_error` 走到这里——否则这类错误在
    /// `qrelay_errors_total` 里不可见
    pub fn observe_error(&self, code: i32) {
        let idx = code - 1001;
        if (0..17).contains(&idx) {
            self.errors[idx as usize].fetch_add(1, Ordering::Relaxed);
        }
    }

    // ---- 灾备复制观测（v0.7.0，standby 进程内调用；全部 Relaxed） ----

    /// 启用复制指标导出（Runtime 检测到 replication 配置时调用一次）
    pub fn enable_replication(&self) {
        self.replication_enabled.store(true, Ordering::Relaxed);
    }

    pub fn replication_enabled(&self) -> bool {
        self.replication_enabled.load(Ordering::Relaxed)
    }

    /// 复制会话连接状态（连接成功置 1，断开置 0）
    pub fn repl_set_connected(&self, connected: bool) {
        self.repl_connected
            .store(u8::from(connected), Ordering::Relaxed);
    }

    /// 一轮 FETCH 落盘的消息数
    pub fn repl_add_messages(&self, n: usize) {
        self.repl_messages.fetch_add(n as u64, Ordering::Relaxed);
    }

    /// 复制会话错误（断连/被拒，一次重连周期计一次）
    pub fn repl_add_error(&self) {
        self.repl_errors.fetch_add(1, Ordering::Relaxed);
    }

    /// 全分区滞后消息总数（发现任务每次 LIST_TOPICS 后刷新）
    pub fn repl_set_lag(&self, lag: i64) {
        self.repl_lag.store(lag, Ordering::Relaxed);
    }

    // ---- 自动仲裁 / 配额观测（v0.9，全部 Relaxed） ----

    /// 一次提升事件（自动或人工）
    pub fn failover_event(&self) {
        self.failover_events.fetch_add(1, Ordering::Relaxed);
    }

    /// 生产方向配额拒绝
    pub fn quota_rejected_produce(&self) {
        self.quota_rejected_produce.fetch_add(1, Ordering::Relaxed);
    }

    /// 消费方向配额拒绝
    pub fn quota_rejected_fetch(&self) {
        self.quota_rejected_fetch.fetch_add(1, Ordering::Relaxed);
    }
}

/// 渲染上下文：把各组件的 Arc 汇到一处，Runtime 用它组装 exposition 服务
pub struct MetricsContext {
    pub metrics: Arc<Metrics>,
    pub log_store: Arc<LogStore>,
    pub offset_store: Arc<tokio::sync::Mutex<OffsetStore>>,
    pub consumer_group_manager: Arc<ConsumerGroupManager>,
    pub disk_guard: Arc<DiskGuard>,
    pub version: &'static str,
    /// 集群角色/term（v0.9；测试上下文可 None = 不导出该组）
    pub cluster: Option<Arc<crate::cluster::ClusterState>>,
}

// ==================== 文本格式渲染 ====================

/// 标签值转义（`\` `"` 换行）。名称经合法性校验只含 [A-Za-z0-9._-]，
/// 实际不会触发；保留转义防未来放开字符集时静默产出非法文本格式。
fn escape_label(v: &str) -> String {
    let mut out = String::with_capacity(v.len());
    for c in v.chars() {
        match c {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            _ => out.push(c),
        }
    }
    out
}

/// 渲染完整 exposition 文本（text format 0.0.4）
pub async fn render(ctx: &MetricsContext) -> String {
    let m = &ctx.metrics;
    let mut out = String::with_capacity(4096);

    macro_rules! family {
        ($name:expr, $type:expr, $help:expr) => {
            out.push_str(&format!(
                "# HELP {} {}\n# TYPE {} {}\n",
                $name, $help, $name, $type
            ));
        };
    }

    family!(
        "qrelay_build_info",
        "gauge",
        "QRelay build information (value is always 1)."
    );
    out.push_str(&format!(
        "qrelay_build_info{{version=\"{}\"}} 1\n",
        ctx.version
    ));

    family!(
        "qrelay_uptime_seconds",
        "gauge",
        "Seconds since process start."
    );
    out.push_str(&format!(
        "qrelay_uptime_seconds {:.0}\n",
        m.started_at.elapsed().as_secs_f64()
    ));

    family!(
        "qrelay_connections_accepted_total",
        "counter",
        "Total TCP connections accepted."
    );
    out.push_str(&format!(
        "qrelay_connections_accepted_total {}\n",
        m.connections_accepted.load(Ordering::Relaxed)
    ));

    family!(
        "qrelay_active_connections",
        "gauge",
        "Currently open connections."
    );
    out.push_str(&format!(
        "qrelay_active_connections {}\n",
        m.active_connections.load(Ordering::Relaxed).max(0)
    ));

    family!(
        "qrelay_requests_total",
        "counter",
        "Client messages processed by type."
    );
    for (i, kind) in REQUEST_KINDS.iter().enumerate() {
        out.push_str(&format!(
            "qrelay_requests_total{{type=\"{}\"}} {}\n",
            kind,
            m.requests[i].load(Ordering::Relaxed)
        ));
    }

    family!("qrelay_errors_total", "counter", "Error responses by code.");
    for (i, code) in (1001..=1017).enumerate() {
        let name = crate::error::ErrorCode(code).name();
        out.push_str(&format!(
            "qrelay_errors_total{{code=\"{}\",name=\"{}\"}} {}\n",
            code,
            name,
            m.errors[i].load(Ordering::Relaxed)
        ));
    }

    family!(
        "qrelay_failover_events_total",
        "counter",
        "Cluster promotions (manual or automatic)."
    );
    out.push_str(&format!(
        "qrelay_failover_events_total {}\n",
        m.failover_events.load(Ordering::Relaxed)
    ));
    family!(
        "qrelay_quota_rejected_produce_total",
        "counter",
        "Produce requests rejected by quota (1017)."
    );
    out.push_str(&format!(
        "qrelay_quota_rejected_produce_total {}\n",
        m.quota_rejected_produce.load(Ordering::Relaxed)
    ));
    family!(
        "qrelay_quota_rejected_fetch_total",
        "counter",
        "FETCH responses rejected by quota (1017)."
    );
    out.push_str(&format!(
        "qrelay_quota_rejected_fetch_total {}\n",
        m.quota_rejected_fetch.load(Ordering::Relaxed)
    ));

    // 集群角色/term（v0.9）：角色以 0/1 gauge 按角色标签导出
    if let Some(cluster) = &ctx.cluster {
        let role = cluster.role();
        family!(
            "qrelay_cluster_role",
            "gauge",
            "Cluster role of this node (1 for the active role)."
        );
        for r in [
            crate::cluster::Role::Primary,
            crate::cluster::Role::Standby,
            crate::cluster::Role::Fenced,
        ] {
            out.push_str(&format!(
                "qrelay_cluster_role{{role=\"{}\"}} {}\n",
                r.as_str(),
                u8::from(r == role)
            ));
        }
        family!(
            "qrelay_cluster_term",
            "gauge",
            "Arbitration term (higher wins on Demote)."
        );
        out.push_str(&format!("qrelay_cluster_term {}\n", cluster.term()));
    }

    family!(
        "qrelay_metrics_scrapes_total",
        "counter",
        "Times the metrics endpoint was scraped."
    );
    out.push_str(&format!(
        "qrelay_metrics_scrapes_total {}\n",
        m.scrapes.load(Ordering::Relaxed)
    ));

    // 灾备复制（v0.7.0）：standby 节点导出；普通节点完全不出现这组系列
    if m.replication_enabled() {
        family!(
            "qrelay_replication_connected",
            "gauge",
            "Whether the replication link to primary is established (1) or down (0)."
        );
        out.push_str(&format!(
            "qrelay_replication_connected {}\n",
            m.repl_connected.load(Ordering::Relaxed)
        ));
        family!(
            "qrelay_replication_messages_total",
            "counter",
            "Messages copied from primary and appended locally."
        );
        out.push_str(&format!(
            "qrelay_replication_messages_total {}\n",
            m.repl_messages.load(Ordering::Relaxed)
        ));
        family!(
            "qrelay_replication_errors_total",
            "counter",
            "Replication session errors (each triggers reconnect with backoff)."
        );
        out.push_str(&format!(
            "qrelay_replication_errors_total {}\n",
            m.repl_errors.load(Ordering::Relaxed)
        ));
        family!(
            "qrelay_replication_lag_messages",
            "gauge",
            "Total messages primary is ahead of local log (all topics/partitions)."
        );
        out.push_str(&format!(
            "qrelay_replication_lag_messages {}\n",
            m.repl_lag.load(Ordering::Relaxed).max(0)
        ));
    }

    // 分区级：吞吐计数 + 末条 offset
    let partitions = ctx.log_store.metrics_snapshot();
    family!(
        "qrelay_messages_produced_total",
        "counter",
        "Messages appended, by topic/partition."
    );
    for p in &partitions {
        out.push_str(&format!(
            "qrelay_messages_produced_total{{topic=\"{}\",partition=\"{}\"}} {}\n",
            escape_label(&p.topic),
            p.partition,
            p.msgs_in
        ));
    }
    family!(
        "qrelay_bytes_produced_total",
        "counter",
        "Key+value bytes appended, by topic/partition."
    );
    for p in &partitions {
        out.push_str(&format!(
            "qrelay_bytes_produced_total{{topic=\"{}\",partition=\"{}\"}} {}\n",
            escape_label(&p.topic),
            p.partition,
            p.bytes_in
        ));
    }
    family!(
        "qrelay_messages_fetched_total",
        "counter",
        "Messages returned by FETCH, by topic/partition."
    );
    for p in &partitions {
        out.push_str(&format!(
            "qrelay_messages_fetched_total{{topic=\"{}\",partition=\"{}\"}} {}\n",
            escape_label(&p.topic),
            p.partition,
            p.msgs_out
        ));
    }
    family!(
        "qrelay_bytes_fetched_total",
        "counter",
        "Key+value bytes returned by FETCH, by topic/partition."
    );
    for p in &partitions {
        out.push_str(&format!(
            "qrelay_bytes_fetched_total{{topic=\"{}\",partition=\"{}\"}} {}\n",
            escape_label(&p.topic),
            p.partition,
            p.bytes_out
        ));
    }
    family!(
        "qrelay_partition_latest_offset",
        "gauge",
        "Latest message offset, by topic/partition (-1 if empty)."
    );
    for p in &partitions {
        out.push_str(&format!(
            "qrelay_partition_latest_offset{{topic=\"{}\",partition=\"{}\"}} {}\n",
            escape_label(&p.topic),
            p.partition,
            p.latest_offset
        ));
    }

    // 消费组：活跃消费者数
    let groups = ctx.consumer_group_manager.active_group_counts().await;
    family!(
        "qrelay_group_consumers",
        "gauge",
        "Active consumers, by group."
    );
    for (group, count) in &groups {
        out.push_str(&format!(
            "qrelay_group_consumers{{group=\"{}\"}} {}\n",
            escape_label(group),
            count
        ));
    }

    // 组位点与 lag：committed = 下一条待读 offset（与 COMMIT 语义一致）
    let offsets = ctx.offset_store.lock().await.cached_offsets();
    family!(
        "qrelay_committed_offset",
        "gauge",
        "Committed offset (next to consume), by topic/group/partition."
    );
    // latest 按 (topic, partition) 建查表算 lag
    use std::collections::HashMap;
    let mut latest: HashMap<(String, i32), i64> = HashMap::new();
    for p in &partitions {
        latest.insert((p.topic.clone(), p.partition), p.latest_offset);
    }
    let mut lag_lines = Vec::with_capacity(offsets.len());
    for e in &offsets {
        out.push_str(&format!(
            "qrelay_committed_offset{{topic=\"{}\",group=\"{}\",partition=\"{}\"}} {}\n",
            escape_label(&e.topic),
            escape_label(&e.group),
            e.partition,
            e.offset
        ));
        let end = latest
            .get(&(e.topic.clone(), e.partition))
            .copied()
            .map_or(0, |l| l + 1); // 末条 offset + 1 = 总条数
        lag_lines.push(format!(
            "qrelay_consumer_lag{{topic=\"{}\",group=\"{}\",partition=\"{}\"}} {}\n",
            escape_label(&e.topic),
            escape_label(&e.group),
            e.partition,
            (end - e.offset).max(0)
        ));
    }
    family!(
        "qrelay_consumer_lag",
        "gauge",
        "Messages behind the partition end, by topic/group/partition."
    );
    for line in lag_lines {
        out.push_str(&line);
    }

    // 磁盘（复用 DiskGuard 1s 采样缓存）
    family!(
        "qrelay_disk_used_percent",
        "gauge",
        "Data disk usage percent (1s sampled)."
    );
    family!(
        "qrelay_disk_free_bytes",
        "gauge",
        "Data disk free bytes (1s sampled)."
    );
    family!("qrelay_disk_total_bytes", "gauge", "Data disk total bytes.");
    if let Some(s) = ctx.disk_guard.snapshot() {
        out.push_str(&format!("qrelay_disk_used_percent {}\n", s.used_percent));
        out.push_str(&format!("qrelay_disk_free_bytes {}\n", s.free_bytes));
        out.push_str(&format!("qrelay_disk_total_bytes {}\n", s.total_bytes));
    }
    family!(
        "qrelay_disk_watermark_percent",
        "gauge",
        "Configured disk watermark percent (0 = disabled)."
    );
    out.push_str(&format!(
        "qrelay_disk_watermark_percent {}\n",
        ctx.disk_guard.watermark()
    ));

    out
}

// ==================== 极简 HTTP exposition 服务 ====================

/// 请求头读取上限（Prometheus 抓取请求 < 1KB；超限按畸形拒绝）
const MAX_REQUEST_HEAD: usize = 8 * 1024;

/// 启动 exposition 服务（`metrics.bind_address` 配置后由 Runtime 拉起）
pub async fn serve(
    listener: TcpListener,
    ctx: Arc<MetricsContext>,
    mut shutdown: tokio::sync::watch::Receiver<()>,
) -> std::io::Result<()> {
    info!("[Metrics] exposition 服务就绪: {}", listener.local_addr()?);
    loop {
        tokio::select! {
            accepted = listener.accept() => {
                let (stream, _peer) = match accepted {
                    Ok(v) => v,
                    Err(e) => {
                        warn!("[Metrics] accept 失败: {}", e);
                        continue;
                    }
                };
                let ctx = ctx.clone();
                tokio::spawn(async move {
                    if let Err(e) = handle_scrape(stream, &ctx).await {
                        debug_scrape_err(e);
                    }
                });
            }
            _ = shutdown.changed() => {
                info!("[Metrics] 收到关停信号，退出 exposition 服务");
                return Ok(());
            }
        }
    }
}

fn debug_scrape_err(e: std::io::Error) {
    tracing::debug!("[Metrics] 连接处理结束: {}", e);
}

/// 处理一次抓取：读请求头 → 校验 `GET /metrics` → 渲染回包 → 关闭。
/// 5s 读超时防慢连接占位；非 /metrics 路径 404、非 GET 405。
async fn handle_scrape(mut stream: TcpStream, ctx: &MetricsContext) -> std::io::Result<()> {
    let head = match tokio::time::timeout(std::time::Duration::from_secs(5), read_head(&mut stream))
        .await
    {
        Ok(Ok(h)) => h,
        _ => {
            // 超时或读失败：能回 408 就回，回不了就算了
            let _ = write_simple(&mut stream, 408, "Request Timeout", b"").await;
            return Ok(());
        }
    };

    let mut parts = head.split_whitespace();
    let method = parts.next().unwrap_or("");
    let path = parts.next().unwrap_or("").split('?').next().unwrap_or("");

    if path != "/metrics" {
        return write_simple(&mut stream, 404, "Not Found", b"not found\n").await;
    }
    if method != "GET" {
        return write_simple(
            &mut stream,
            405,
            "Method Not Allowed",
            b"method not allowed\n",
        )
        .await;
    }

    ctx.metrics.scrapes.fetch_add(1, Ordering::Relaxed);
    let body = render(ctx).await;
    write_simple(&mut stream, 200, "OK", body.as_bytes()).await
}

/// 读到 `\r\n\r\n`（请求头结束）为止，返回首行
async fn read_head(stream: &mut TcpStream) -> std::io::Result<String> {
    let mut buf = Vec::with_capacity(1024);
    let mut chunk = [0u8; 1024];
    loop {
        let n = stream.read(&mut chunk).await?;
        if n == 0 {
            break;
        }
        if buf.len() + n > MAX_REQUEST_HEAD {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "request head too large",
            ));
        }
        buf.extend_from_slice(&chunk[..n]);
        if let Some(pos) = find_head_end(&buf) {
            let first_line_end = buf[..pos].iter().position(|&b| b == b'\n').unwrap_or(pos);
            return Ok(String::from_utf8_lossy(&buf[..first_line_end])
                .trim()
                .to_string());
        }
    }
    Err(std::io::Error::new(
        std::io::ErrorKind::UnexpectedEof,
        "connection closed before headers complete",
    ))
}

fn find_head_end(buf: &[u8]) -> Option<usize> {
    buf.windows(4).position(|w| w == b"\r\n\r\n")
}

async fn write_simple(
    stream: &mut TcpStream,
    code: u16,
    reason: &str,
    body: &[u8],
) -> std::io::Result<()> {
    let head = format!(
        "HTTP/1.1 {} {}\r\nContent-Type: text/plain; version=0.0.4; charset=utf-8\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        code,
        reason,
        body.len()
    );
    stream.write_all(head.as_bytes()).await?;
    stream.write_all(body).await?;
    stream.flush().await?;
    stream.shutdown().await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn label_escaping() {
        assert_eq!(escape_label("plain-name_1.2"), "plain-name_1.2");
        assert_eq!(escape_label("a\"b\\c\nd"), "a\\\"b\\\\c\\nd");
    }

    #[test]
    fn head_end_detection() {
        assert_eq!(
            find_head_end(b"GET /metrics HTTP/1.1\r\nHost: x\r\n\r\n"),
            Some(30)
        );
        assert_eq!(find_head_end(b"no headers yet"), None);
    }

    #[tokio::test]
    async fn render_contains_core_series() {
        // 端到端渲染：核心序列齐全、计数正确增长
        let dir = tempfile::tempdir().unwrap();
        let store =
            Arc::new(LogStore::new(dir.path().to_str().unwrap(), 1024 * 1024, false, 100).unwrap());
        store.create_topic("orders", 1).unwrap();
        store
            .append(
                "orders",
                0,
                &crate::protocol::Message {
                    offset: 0,
                    key: None,
                    value: crate::protocol::raw_json(&serde_json::json!({"x": 1})),
                    timestamp: 0,
                },
                false,
            )
            .unwrap();
        let _ = store.fetch("orders", 0, 0, 1_000_000).unwrap();

        let offset_store = Arc::new(tokio::sync::Mutex::new(
            OffsetStore::new(dir.path().join("offsets").to_str().unwrap()).unwrap(),
        ));
        offset_store
            .lock()
            .await
            .commit("orders", "flink", 0, 1)
            .unwrap();

        let ctx = MetricsContext {
            metrics: Arc::new(Metrics::new()),
            log_store: store.clone(),
            offset_store,
            consumer_group_manager: Arc::new(ConsumerGroupManager::new(60_000)),
            disk_guard: Arc::new(DiskGuard::new(dir.path().to_str().unwrap(), 90)),
            version: "test",
            cluster: Some(Arc::new(crate::cluster::ClusterState::load(
                dir.path().to_str().unwrap(),
                false,
                "default",
            ))),
        };
        ctx.metrics.conn_opened();

        let text = render(&ctx).await;
        assert!(text.contains("# TYPE qrelay_messages_produced_total counter"));
        assert!(text.contains("qrelay_messages_produced_total{topic=\"orders\",partition=\"0\"} 1"));
        assert!(text.contains("qrelay_messages_fetched_total{topic=\"orders\",partition=\"0\"} 1"));
        assert!(text.contains("qrelay_partition_latest_offset{topic=\"orders\",partition=\"0\"} 0"));
        assert!(text.contains(
            "qrelay_committed_offset{topic=\"orders\",group=\"flink\",partition=\"0\"} 1"
        ));
        // 末尾 offset 0 → 共 1 条，committed 1 → lag 0
        assert!(text
            .contains("qrelay_consumer_lag{topic=\"orders\",group=\"flink\",partition=\"0\"} 0"));
        assert!(text.contains("qrelay_active_connections 1"));
        assert!(text.contains("qrelay_errors_total{code=\"1015\",name=\"DISK_FULL\"} 0"));
        assert!(text.contains("qrelay_build_info{version=\"test\"} 1"));
        assert!(text.contains("qrelay_disk_used_percent "));
    }

    #[tokio::test]
    async fn observe_counts_errors() {
        let m = Metrics::new();
        let ok = Ok(None);
        m.observe(
            &ClientMessage::Heartbeat {
                group: "g".into(),
                client_id: "c".into(),
            },
            &ok,
        );
        let err = Ok(Some(ServerMessage::Error {
            code: 1015,
            message: "disk".into(),
        }));
        m.observe(
            &ClientMessage::Produce {
                acks: 1,
                topic: "t".into(),
                partition: 0,
                key: None,
                value: crate::protocol::raw_json(&serde_json::json!({})),
            },
            &err,
        );

        let ctx = MetricsContext {
            metrics: Arc::new(m),
            log_store: Arc::new(
                LogStore::new(
                    tempfile::tempdir().unwrap().path().to_str().unwrap(),
                    1024,
                    false,
                    1,
                )
                .unwrap(),
            ),
            offset_store: Arc::new(tokio::sync::Mutex::new(
                OffsetStore::new(tempfile::tempdir().unwrap().path().to_str().unwrap()).unwrap(),
            )),
            consumer_group_manager: Arc::new(ConsumerGroupManager::new(60_000)),
            disk_guard: Arc::new(DiskGuard::new(
                tempfile::tempdir().unwrap().path().to_str().unwrap(),
                0,
            )),
            version: "t",
            cluster: None,
        };
        let text = render(&ctx).await;
        assert!(text.contains("qrelay_requests_total{type=\"heartbeat\"} 1"));
        assert!(text.contains("qrelay_requests_total{type=\"produce\"} 1"));
        assert!(text.contains("qrelay_errors_total{code=\"1015\",name=\"DISK_FULL\"} 1"));
    }
}
