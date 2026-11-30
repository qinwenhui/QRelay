//! 运行时模块
//!
//! 负责整合所有组件，提供统一的运行时环境

pub mod graceful_shutdown;

use anyhow::Result;
use std::sync::Arc;
use tracing::{debug, error, info, warn};

use crate::config::Config;
use crate::connection_tracker::ConnectionTracker;
use crate::consumer::ConsumerGroupManager;
use crate::error::ErrorCode;
use crate::protocol::{ClientMessage, Message, PartitionAssignment, ServerMessage};
use crate::runtime::graceful_shutdown::{GracefulShutdown, ShutdownHandle};
use crate::server::{ConnectionHandler, TcpServer};
use crate::storage::{LogStore, OffsetStore};

/// 校验 Topic/Group 名称。
///
/// 名称会直接拼入文件系统路径（`topics/{topic}/`、`offsets/{topic}/{group}/`），
/// 必须限制为安全字符集，阻止路径穿越（`../`）、路径分隔符、Windows 保留名等。
/// 合法字符：ASCII 字母/数字、`.`、`_`、`-`；长度 1..=255。
/// 返回 `Err(response)` 表示非法，调用方直接返回该错误响应。
fn validate_name(kind: &str, name: &str) -> Result<(), ServerMessage> {
    let invalid = |reason: &str| {
        Err(ServerMessage::Error {
            code: ErrorCode::INVALID_NAME.0,
            message: format!("Invalid {} name '{}': {}", kind, name, reason),
        })
    };

    if name.is_empty() || name.len() > 255 {
        return invalid("length must be 1..=255");
    }
    if !name
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || c == '.' || c == '_' || c == '-')
    {
        return invalid("only [A-Za-z0-9._-] allowed");
    }
    Ok(())
}

/// 校验 acks 持久化等级（v0.6.2）：只接受 1（page cache 即应答，缺省）
/// 或 2（fsync 后应答）。不设 acks=0：write() 本身就是 page cache 拷贝
/// （µs 级），0 与 1 无性能差异，且"应答先于写入"的崩溃语义更差。
/// 返回 `Some(错误应答)` 表示非法（1007）。
fn validate_acks(acks: u8) -> Option<ServerMessage> {
    if acks == 1 || acks == 2 {
        None
    } else {
        Some(ServerMessage::Error {
            code: ErrorCode::PROTOCOL_ERROR.0,
            message: format!(
                "Invalid acks {}: must be 1 (page-cache ack) or 2 (fsync ack)",
                acks
            ),
        })
    }
}

/// 消息类型 → 所需权限列表（v0.6 ACL 映射；Connect/Fetch 同时要 topic 读
/// 与 group 读，其余消息单条）。名字取消息内的资源名，Cluster 级用 "*"；
/// DLQ 的资源名是派生名 `{topic}.dlq`（Cow::Owned），其余全部零拷贝借用。
fn required_perms(
    msg: &ClientMessage,
) -> Vec<(crate::auth::Op, crate::auth::Res, std::borrow::Cow<'_, str>)> {
    use crate::auth::{Op, Res};
    use std::borrow::Cow;
    match msg {
        ClientMessage::Produce { topic, .. }
        | ClientMessage::ProduceBatch { topic, .. }
        | ClientMessage::ProduceBin { topic, .. }
        | ClientMessage::ProduceBatchBin { topic, .. } => {
            vec![(Op::Write, Res::Topic, Cow::Borrowed(topic))]
        }
        ClientMessage::Connect { topic, group, .. } => {
            vec![
                (Op::Read, Res::Topic, Cow::Borrowed(topic)),
                (Op::Read, Res::Group, Cow::Borrowed(group)),
            ]
        }
        ClientMessage::Fetch { topic, group, .. } => {
            vec![
                (Op::Read, Res::Topic, Cow::Borrowed(topic)),
                (Op::Read, Res::Group, Cow::Borrowed(group)),
            ]
        }
        ClientMessage::Commit { group, .. } => vec![(Op::Write, Res::Group, Cow::Borrowed(group))],
        ClientMessage::Heartbeat { group, .. } => {
            vec![(Op::Read, Res::Group, Cow::Borrowed(group))]
        }
        ClientMessage::ListTopics => vec![(Op::Admin, Res::Cluster, Cow::Borrowed("*"))],
        ClientMessage::CreateTopic { topic, .. } => {
            vec![(Op::Admin, Res::Topic, Cow::Borrowed(topic))]
        }
        ClientMessage::ListGroups { topic } => vec![(Op::Admin, Res::Topic, Cow::Borrowed(topic))],
        ClientMessage::GetGroupOffsets { group, .. } => {
            vec![(Op::Read, Res::Group, Cow::Borrowed(group))]
        }
        // 死信投递 = 向 `{topic}.dlq` 写一条信封：要求该派生名的写权限
        // （前缀规则 `write:topic:orders*` 可同时覆盖原 topic 与死信 topic）
        ClientMessage::Dlq { topic, .. } => {
            vec![(Op::Write, Res::Topic, Cow::Owned(format!("{}.dlq", topic)))]
        }
        // 按时间查 offset = 只读定位，不注册消费组（无 group 维度权限）
        ClientMessage::OffsetForTime { topic, .. } => {
            vec![(Op::Read, Res::Topic, Cow::Borrowed(topic))]
        }
        // 手动触发压实 = 管理操作
        ClientMessage::CompactTopic { topic } => {
            vec![(Op::Admin, Res::Topic, Cow::Borrowed(topic))]
        }
        // v0.9 仲裁：提升/降级均为集群级管理操作（CLI failover、复制任务
        // 投递 Demote 走同一权限——replication.token 需 admin:cluster:*）
        ClientMessage::Promote { .. } | ClientMessage::Demote { .. } => {
            vec![(Op::Admin, Res::Cluster, Cow::Borrowed("*"))]
        }
        ClientMessage::Auth { .. } => Vec::new(), // 闸门已处理，不会到这
        // 压缩协商只改本连接应答编码，不触任何资源（应答本身已过各消息的 ACL）
        ClientMessage::Compression { .. } => Vec::new(),
        // Span 应答协商同上：只改本连接 FETCH 应答编码形态
        ClientMessage::SpanFetch { .. } => Vec::new(),
    }
}

/// 生产配额计费（v0.9）：四条 produce 消息路径的请求字节量（key+value；
/// 二进制批以 body 原始块计，含 8B/条长度前缀——与落盘字节同量级）。
/// 非生产消息返回 None（不计额）。
fn produce_cost(msg: &ClientMessage) -> Option<u64> {
    let cost = match msg {
        ClientMessage::Produce { key, value, .. } => {
            value.get().len() + key.as_ref().map_or(0, |k| k.len())
        }
        ClientMessage::ProduceBatch { messages, .. } => messages
            .iter()
            .map(|m| m.value.get().len() + m.key.as_ref().map_or(0, |k| k.len()))
            .sum::<usize>(),
        ClientMessage::ProduceBin { key, value, .. } => {
            value.len() + key.as_ref().map_or(0, |k| k.len())
        }
        ClientMessage::ProduceBatchBin { body, .. } => body.len(),
        _ => return None,
    };
    Some(cost as u64)
}

/// QRelay 运行时
pub struct Runtime {
    config: Config,
    shutdown: GracefulShutdown,
    /// 配置文件路径（v0.9.1）：SIGHUP 热重载时重读；非文件启动（缺省
    /// config.yaml 也不存在时启动直接失败，故实际上总是有值）可为 None
    config_path: Option<std::path::PathBuf>,
}

impl Runtime {
    /// 创建新的运行时
    pub fn new(config: Config) -> Result<Self> {
        info!("初始化 QRelay 运行时...");

        // 存储组件由 MessageHandler::new 统一创建（单一构造路径，
        // 供运行时与集成测试共用）
        Ok(Self {
            config,
            shutdown: GracefulShutdown::new(),
            config_path: None,
        })
    }

    /// 记录配置文件路径（v0.9.1）：启用 SIGHUP 热重载（log.level +
    /// auth.tokens）。不设置时 SIGHUP 只打提示不重读。
    pub fn with_config_path(mut self, path: impl Into<std::path::PathBuf>) -> Self {
        self.config_path = Some(path.into());
        self
    }

    /// 关停句柄（可克隆、跨任务）：`run` 运行期间从外部触发优雅关停，与
    /// SIGINT 同一条路径。嵌入场景 / 关停回归测试用。
    pub fn shutdown_handle(&self) -> ShutdownHandle {
        self.shutdown.handle()
    }

    /// 启动运行时
    pub async fn run(&mut self) -> Result<()> {
        info!("========================================");
        info!("  QRelay 运行时启动中...");
        info!("========================================");

        // 打印配置信息
        self.log_config();

        // 启动 Ctrl+C 信号监听
        self.shutdown.start_signal_handler();
        debug!("关闭信号处理器已启动");

        // 创建消息处理器（含存储初始化）
        let handler = MessageHandler::new(&self.config)?;
        let log_store = handler.log_store();
        let consumer_group_manager = handler.consumer_group_manager();

        // 启动后台任务：定期清理过期的消费者（心跳超时未响应的）。
        // 关停信号到达时退出（后台任务不再永生）。
        let cleanup_mgr = consumer_group_manager.clone();
        let mut cleanup_shutdown_rx = self.shutdown.receiver();
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(std::time::Duration::from_secs(30));
            loop {
                tokio::select! {
                    _ = interval.tick() => {
                        match cleanup_mgr.cleanup_stale_consumers().await {
                            Ok(stale) => {
                                if !stale.is_empty() {
                                    for (group, client_id) in &stale {
                                        tracing::warn!(
                                            "[后台清理] 移除过期消费者: group={}, client_id={}",
                                            group, client_id
                                        );
                                    }
                                    tracing::info!("[后台清理] 共清理 {} 个过期消费者", stale.len());
                                }
                            }
                            Err(e) => {
                                tracing::error!("[后台清理] 清理过期消费者失败: {}", e);
                            }
                        }
                    }
                    _ = cleanup_shutdown_rx.changed() => {
                        tracing::info!("[后台清理] 收到关停信号，退出清理任务");
                        break;
                    }
                }
            }
        });

        // 启动后台任务：周期 flush 活跃 segment。
        // sync_write=false 时写入仅进 OS page cache，周期 flush 把断电丢失窗口
        // 收敛到一个 flush 周期；flush_interval_ms=0 可禁用（关停时仍会最终 flush）。
        if self.config.storage.flush_interval_ms > 0 {
            let flush_store = log_store.clone();
            let flush_interval =
                std::time::Duration::from_millis(self.config.storage.flush_interval_ms);
            let mut flush_shutdown_rx = self.shutdown.receiver();
            tokio::spawn(async move {
                let mut interval = tokio::time::interval(flush_interval);
                loop {
                    tokio::select! {
                        _ = interval.tick() => {
                            // 锁内快照句柄（无 I/O），锁外 fsync——周期 fsync
                            // 不再阻塞读写：旧实现在此持全局锁 flush_all，
                            // 脏 topic 多时单轮停摆百 ms 级，所有请求一起停
                            // （v0.4 起锁已下沉到分片，这里取快照只锁各分区分片）
                            let handles = flush_store.flush_handles();
                            for (key, data, index, tidx) in &handles {
                                if let Err(e) = data.sync_all() {
                                    tracing::warn!("[Flush] fsync segment 失败 ({}): {}", key, e);
                                }
                                if let Some(idx) = index {
                                    if let Err(e) = idx.sync_all() {
                                        tracing::warn!("[Flush] fsync 索引失败 ({}): {}", key, e);
                                    }
                                }
                                if let Some(t) = tidx {
                                    if let Err(e) = t.sync_all() {
                                        tracing::warn!("[Flush] fsync 时间索引失败 ({}): {}", key, e);
                                    }
                                }
                            }
                        }
                        _ = flush_shutdown_rx.changed() => {
                            tracing::info!("[Flush] 收到关停信号，执行最终 flush");
                            flush_store.flush_all();
                            break;
                        }
                    }
                }
            });
        }

        // 启动后台任务：周期执行 retention 清理（retention 配置
        // 此前是纯摆设——配置/文档/启动日志均展示但代码零实现）。
        // 注意：tokio interval 的首次 tick 立即触发 = 启动即执行一轮清理，
        // 补上停机期间错过的过期段；0 = 禁用语义见 enforce_retention。
        {
            let retention_store = log_store.clone();
            let max_age_ms = self.config.retention.max_age_ms;
            let max_bytes = self.config.retention.max_bytes;
            let mut retention_shutdown_rx = self.shutdown.receiver();
            tokio::spawn(async move {
                let mut interval = tokio::time::interval(std::time::Duration::from_secs(60));
                loop {
                    tokio::select! {
                        _ = interval.tick() => {
                            let deleted = retention_store.enforce_retention(max_age_ms, max_bytes);
                            if deleted > 0 {
                                tracing::info!("[Retention] 本轮清理 {} 个 segment", deleted);
                            }
                        }
                        _ = retention_shutdown_rx.changed() => {
                            tracing::info!("[Retention] 收到关停信号，退出清理任务");
                            break;
                        }
                    }
                }
            });
        }

        // v0.8：后台自动压实（可选，storage.compact_interval_secs > 0 启用）。
        // 每轮对全部启用压实的 topic 各执行一次 compact_topic（spawn_blocking
        // 里跑——两遍扫描 + 重写是阻塞 IO，不占 runtime worker）。
        // 首个 interval 到期才跑（与 retention 不同：压实无"停机补偿"语义，
        // 启动立即压实大 topic 会拖慢冷启动）。
        if self.config.storage.compact_interval_secs > 0 {
            let compact_store = log_store.clone();
            let compact_secs = self.config.storage.compact_interval_secs;
            let delete_retention_ms = self.config.storage.compact_delete_retention_ms;
            let mut compact_shutdown_rx = self.shutdown.receiver();
            tokio::spawn(async move {
                let mut interval =
                    tokio::time::interval(std::time::Duration::from_secs(compact_secs));
                interval.tick().await; // 消化立即触发的首 tick
                loop {
                    tokio::select! {
                        _ = interval.tick() => {
                            let store = compact_store.clone();
                            let _ = tokio::task::spawn_blocking(move || {
                                for topic in store.list_topics() {
                                    if store.is_compacted(&topic) {
                                        if let Err(e) = store.compact_topic(&topic, delete_retention_ms) {
                                            tracing::warn!("[Compaction] 压实 {} 失败: {}", topic, e);
                                        }
                                    }
                                }
                            })
                            .await;
                        }
                        _ = compact_shutdown_rx.changed() => {
                            tracing::info!("[Compaction] 收到关停信号，退出自动压实任务");
                            break;
                        }
                    }
                }
            });
            info!(
                "[Compaction] 自动压实已启用: 间隔 {}s, 墓碑保留 {}ms",
                compact_secs, delete_retention_ms
            );
        }

        // v0.6.1：指标导出（可选）。端口冲突不致命——数据面可用性优先，
        // 显式 error 日志提示运维（静默丢失可观测性比拒服务更隐蔽）。
        if let Some(metrics_cfg) = &self.config.metrics {
            match tokio::net::TcpListener::bind(&metrics_cfg.bind_address).await {
                Ok(listener) => {
                    let ctx = handler.metrics_context();
                    let metrics_shutdown_rx = self.shutdown.receiver();
                    tokio::spawn(async move {
                        if let Err(e) =
                            crate::metrics::serve(listener, ctx, metrics_shutdown_rx).await
                        {
                            tracing::error!("[Metrics] exposition 服务异常退出: {}", e);
                        }
                    });
                    info!(
                        "Metrics exposition 监听: http://{}/metrics",
                        metrics_cfg.bind_address
                    );
                }
                Err(e) => {
                    tracing::error!(
                        "[Metrics] exposition 监听 {} 失败: {}（继续提供服务，但指标不可抓取）",
                        metrics_cfg.bind_address,
                        e
                    );
                }
            }
        }

        // v0.7.0：灾备复制（可选）。配置 replication 段后本节点作为 standby，
        // 旁路任务以消费者身份从 primary 拉取全量日志按原始 offset 落盘；
        // 断线退避重连自愈，关停信号退出（与 flush/retention 后台任务同模式）。
        // enable_replication() 由 Replicator::run 自带（指标族随任务激活）
        // v0.9：cluster.meta 显示已提升（role=primary）则不再拉复制——
        // "已提升节点重启但 replication 段没删"场景保持主身份（告警已打）。
        //        failover: auto 时复制任务自带自动仲裁提升。
        if let Some(repl_cfg) = self.config.replication.clone() {
            if handler.cluster().role() == crate::cluster::Role::Primary {
                info!(
                    "[Replication] 复制任务未启动：本节点已是主（cluster.meta term={}），请移除 replication 配置",
                    handler.cluster().term()
                );
            } else {
                let replicator = crate::replication::Replicator::new(
                    repl_cfg.clone(),
                    handler.log_store(),
                    handler.offset_store(),
                    handler.metrics(),
                    handler.cluster(),
                    handler.advertise_addr(),
                );
                let repl_shutdown_rx = self.shutdown.receiver();
                tokio::spawn(async move {
                    replicator.run(repl_shutdown_rx).await;
                });
                info!(
                    "[Replication] 灾备 standby 模式：从 primary {} 异步复制（RPO 亚秒级，提升={}）",
                    repl_cfg.primary_address,
                    match repl_cfg.failover {
                        crate::config::FailoverMode::Auto => format!(
                            "自动（{}s 超时 + 滞后护栏 {} 条）",
                            repl_cfg.failover_timeout_secs, repl_cfg.failover_max_lag_msgs
                        ),
                        crate::config::FailoverMode::Manual => "人工（Promote 消息 / 删配置重启）".to_string(),
                    }
                );
            }
        }

        // 创建并启动 TCP 服务器
        let server = TcpServer::new(self.config.server.clone())?;

        info!("TCP 服务器监听: {}", self.config.server.bind_address);
        info!("最大连接数: {}", self.config.server.max_connections);

        // 列出已存在的 Topic
        let topics = log_store.list_topics();
        if topics.is_empty() {
            info!("暂无 Topic");
        } else {
            info!("已存在的 Topic ({}):", topics.len());
            for topic in &topics {
                let partitions = log_store.partition_count(topic);
                info!("  - {} ({} 分区)", topic, partitions);
            }
        }

        info!("========================================");
        info!("  QRelay 已就绪，等待连接...");
        info!("========================================");

        // 等待关闭信号 / SIGHUP 热重载 / 服务器错误（v0.9.1 起为循环：
        // SIGHUP 可多次触发，处理完继续等）
        let mut shutdown_rx = self.shutdown.receiver();
        let mut hup_rx = self.shutdown.receiver_reload();

        // 热重载句柄：handler 按值交给 server，但 auth 服务在 Arc 里
        // （v0.9.1），先取出来供 SIGHUP 分支使用
        let auth_handle = handler.auth_service_handle();

        // server.start 内含连接任务回收，必须让它跑完而非被
        // select 丢弃：下面的循环靠第一个分支等它完成后才 break；关停 /
        // 热重载分支只触发 server.shutdown() / 重载，不 break。
        //
        // 结果必须在分支里取走，之后**不得再轮询这个 future**：async fn 的
        // future 完成后再被 poll 会 panic（"async fn resumed after
        // completion"）。修复——此前循环外补了一次 `server_start.await`，
        // 每次正常关停都在连接回收、最终 flush 之后以 101 退出：systemd 显示
        // failed，并按 Restart=on-failure 自动重启。
        let server_start = server.start(handler);
        tokio::pin!(server_start);

        let mut shutting_down = false;
        loop {
            tokio::select! {
                result = &mut server_start => {
                    if let Err(e) = result {
                        error!("TCP 服务器错误: {}", e);
                    }
                    break;
                }
                // 关停后关闭/热重载分支（changed() 会立即重复触发）
                _ = shutdown_rx.changed(), if !shutting_down => {
                    info!("接收到关闭信号");
                    shutting_down = true;
                    server.shutdown();
                }
                _ = hup_rx.changed(), if !shutting_down => {
                    self.reload_config(&auth_handle);
                }
            }
        }

        // 关停收尾：最终 flush 所有活跃 segment
        log_store.flush_all();
        info!("所有活跃 segment 已完成最终 flush");

        info!("QRelay 运行时关闭完成");
        Ok(())
    }

    /// SIGHUP 热重载（v0.9.1）：重读配置文件，**只热应用两段**——
    /// `log.level`（tracing reload）与 `auth.tokens`（整体换表 + 撤销踢会话）。
    /// 其余段（存储/监听/TLS/复制/配额/保留…）在运行期变更语义不安全，
    /// 统一提示需重启。新配置解析/校验失败保持原状不动。
    fn reload_config(&self, auth: &std::sync::Arc<crate::auth::AuthService>) {
        let Some(path) = &self.config_path else {
            info!("[Reload] 未记录配置文件路径，跳过热加载");
            return;
        };
        let (cfg, unknown) = match Config::load_and_scan(path) {
            Ok(v) => v,
            Err(e) => {
                warn!("[Reload] 配置重读失败（保持原配置）: {}", e);
                return;
            }
        };
        for u in &unknown {
            warn!("[Reload] 未知字段: {}", u);
        }
        if let Err(problems) = cfg.validate() {
            warn!(
                "[Reload] 新配置校验未通过（保持原配置）: {}",
                problems.join("; ")
            );
            return;
        }

        // ① log.level：一律换新（RUST_LOG 只在启动时优先）
        match crate::logging::set_level(&cfg.log.level) {
            Ok(()) => info!("[Reload] log.level → {}", cfg.log.level),
            Err(e) => warn!("[Reload] log.level 未应用: {}", e),
        }

        // ② auth.tokens：整体换表；enabled 开关/规则非法时内部拒绝并保持原表
        match auth.reload(&cfg.auth) {
            Ok(summary) => info!("[Reload] {}", summary),
            Err(e) => warn!("[Reload] auth 段未应用: {}", e),
        }

        info!("[Reload] 热加载完成（生效: log.level + auth.tokens；其余段需重启生效）");
    }

    /// 打印配置信息
    fn log_config(&self) {
        info!("----------------------------------------");
        info!("  [Server 配置]");
        info!("    监听地址: {}", self.config.server.bind_address);
        if let Some(tls) = &self.config.server.tls {
            info!(
                "    TLS 监听地址: {} (cert={}, key={})",
                tls.bind_address, tls.cert_file, tls.key_file
            );
        }
        info!("    最大连接数: {}", self.config.server.max_connections);
        if self.config.server.max_request_bytes < 64 * 1024 * 1024 {
            info!(
                "    单请求帧上限: {} KB（小内存护栏，超限帧回 1007）",
                self.config.server.max_request_bytes / 1024
            );
        }

        info!("  [Storage 配置]");
        info!("    数据目录: {}", self.config.storage.data_dir);
        info!(
            "    Segment 大小: {} MB",
            self.config.storage.segment_size / 1024 / 1024
        );
        info!("    索引间隔: {}", self.config.storage.index_interval);
        info!("    同步写入: {}", self.config.storage.sync_write);
        info!(
            "    周期 flush 间隔: {} ms",
            self.config.storage.flush_interval_ms
        );
        info!(
            "    磁盘水位: {}%",
            if self.config.storage.disk_watermark_percent == 0 {
                String::from("禁用 (0)")
            } else {
                self.config.storage.disk_watermark_percent.to_string()
            }
        );
        if self.config.storage.compact_interval_secs > 0 {
            info!(
                "    自动压实: 每 {}s（墓碑保留 {}ms）",
                self.config.storage.compact_interval_secs,
                self.config.storage.compact_delete_retention_ms
            );
        }

        info!("  [Auth 配置]");
        if self.config.auth.enabled {
            // token 明文永不回显；principal 名 + 规则数足够运维对照配置
            let principals: Vec<String> = self
                .config
                .auth
                .tokens
                .iter()
                .map(|t| format!("{}({} 规则)", t.principal, t.allow.len()))
                .collect();
            info!(
                "    认证: 已启用（{} 个 token：{}）",
                self.config.auth.tokens.len(),
                principals.join(", ")
            );
        } else {
            info!("    认证: 未启用");
        }

        info!("  [Metrics 配置]");
        match &self.config.metrics {
            Some(m) => info!(
                "    指标导出: http://{}/metrics (Prometheus, text format)",
                m.bind_address
            ),
            None => info!("    指标导出: 未启用（配置 metrics.bind_address 开启）"),
        }

        info!("  [Replication 配置]");
        match &self.config.replication {
            Some(r) => {
                info!("    角色: standby（灾备节点）");
                info!("    primary: {}", r.primary_address);
                info!(
                    "    轮询间隔: {} ms / 发现: {} ms / 位点同步: {} ms",
                    r.poll_interval_ms, r.discover_interval_ms, r.offsets_interval_ms
                );
                match r.failover {
                    crate::config::FailoverMode::Auto => info!(
                        "    提升（failover）: 自动仲裁（超时 {}s / 滞后护栏 {} 条 / 提升+围栏老主）",
                        r.failover_timeout_secs, r.failover_max_lag_msgs
                    ),
                    crate::config::FailoverMode::Manual => info!(
                        "    提升（failover）: 人工（Promote 消息 / 删 replication 段重启）"
                    ),
                }
            }
            None => info!("    角色: 独立节点（未配置灾备复制）"),
        }

        info!("  [Dr 灾备成员声明]");
        if !self.config.dr.standbys.is_empty() {
            info!(
                "    本节点是主备复制中的主：standby = {:?}（只接受列表内地址的围栏）",
                self.config.dr.standbys
            );
            if self.config.replication.is_none() {
                info!("    cluster_id: {}", self.config.dr.cluster_id);
            }
        } else if self.config.replication.is_some() {
            info!("    围栏来源未限制（dr.standbys 为空）——建议配置或启用认证");
        } else {
            info!(
                "    未参与主备复制：拒绝一切围栏请求（本节点若是灾备主节点，请配置 dr.standbys）"
            );
        }

        info!("  [Retention 配置]");
        info!(
            "    最大保留时间: {} 天",
            self.config.retention.max_age_ms / 86400000
        );
        info!(
            "    最大存储大小: {} GB",
            self.config.retention.max_bytes / 1024 / 1024 / 1024
        );

        info!("  [Quotas 配置]");
        match &self.config.quotas {
            Some(q) => {
                let fmt_q = |p: &crate::config::PrincipalQuota| {
                    let f = |v: &Option<u64>| {
                        v.map(|x| format!("{} MB/s", x / 1024 / 1024))
                            .unwrap_or("不限".into())
                    };
                    format!(
                        "生产 {} / 消费 {}",
                        f(&p.produce_bytes_per_sec),
                        f(&p.fetch_bytes_per_sec)
                    )
                };
                if let Some(d) = &q.default {
                    info!("    default: {}", fmt_q(d));
                }
                for (name, p) in &q.principals {
                    info!("    {}: {}", name, fmt_q(p));
                }
            }
            None => info!("    未启用（配置 quotas 段开启）"),
        }

        info!("  [Log 配置]");
        info!("    日志级别: {}", self.config.log.level);
        info!("----------------------------------------");
    }
}

/// 消息处理器
///
/// `new` 是唯一的构造路径：Runtime::run 与集成测试（tests/integration_test.rs）
/// 都通过它组装，避免两份初始化逻辑漂移。
/// handle_fetch 的两种读出形态：协商过 Span 的连接拿到
/// 原始字节块（0x10 应答），否则/回退时是逐条解码的消息列表（0x06）。
enum FetchOutcome {
    Messages(Vec<Message>),
    Span(crate::storage::SpanFetchResult),
}

pub struct MessageHandler {
    /// v0.4 起自锁（内部分片锁），跨分区并行、同分区串行；
    /// 旧版是 runtime 层全局 tokio::sync::Mutex——所有读写串行
    log_store: Arc<LogStore>,
    offset_store: Arc<tokio::sync::Mutex<OffsetStore>>,
    connection_tracker: Arc<ConnectionTracker>,
    consumer_group_manager: Arc<ConsumerGroupManager>,
    /// 认证与 ACL（v0.6）：enabled=false 时整层短路零开销；
    /// Arc 包裹（v0.9.1）——handler 按值进 server 后，SIGHUP 热重载
    /// 分支仍持有可换 token 表的句柄
    auth_service: std::sync::Arc<crate::auth::AuthService>,
    /// 磁盘水位防护（v0.6）：超水位拒绝新写入（1015），读不受影响
    disk_guard: Arc<crate::disk_guard::DiskGuard>,
    /// 进程级指标（v0.6.1）：请求/错误/连接计数（Relaxed 原子）
    metrics: Arc<crate::metrics::Metrics>,
    /// 墓碑保留期（v0.8 压实）：手动 CompactTopic 触发时使用
    /// （自动压实走 runtime 后台任务，直读 config）
    compact_delete_retention_ms: u64,
    /// 集群角色/term（v0.9 自动仲裁）：写闸（1016）+ Promote/Demote 处理
    cluster: Arc<crate::cluster::ClusterState>,
    /// 配额（v0.9）：未配置时 active()==false，调用点布尔短路零开销
    quota: Arc<crate::quota::QuotaManager>,
    /// 灾备配置（v0.9）：Promote 消息触发提升时需要（fence 老主的地址/token）
    repl_cfg: Option<crate::config::ReplicationConfig>,
    /// 灾备成员声明（`dr.standbys` 解析后的 IP）：非空 = 本节点是主备复制中的主，
    /// 只接受列表内地址发起的围栏（Demote）；与 repl_cfg 都为空 = 独立单机，拒绝围栏
    dr_standbys: Vec<std::net::IpAddr>,
    /// 本节点对外地址（server.bind_address，Demote.new_primary 信息字段）
    advertise_addr: String,
    /// Span 应答协商会话：协商过的连接地址集合——其二进制
    /// FETCH 走 0x10 原始字节直通。按 addr 记（与 auth 会话同键），
    /// 断开即移除；std Mutex 临界区为一次 contains/remove（纳秒级）。
    span_sessions: std::sync::Mutex<std::collections::HashSet<String>>,
}

impl MessageHandler {
    /// 从配置构建消息处理器（初始化全部存储组件）
    pub fn new(config: &Config) -> Result<Self> {
        let log_store = LogStore::new(
            &config.storage.data_dir,
            config.storage.segment_size,
            config.storage.sync_write,
            config.storage.index_interval,
        )?;
        debug!("LogStore 初始化完成: data_dir={}", config.storage.data_dir);

        let offset_store = OffsetStore::new(&format!("{}/offsets", config.storage.data_dir))?;
        debug!("OffsetStore 初始化完成");

        // 60s 心跳超时（客户端心跳间隔 10s，留 6 倍余量）
        let consumer_group_manager = Arc::new(ConsumerGroupManager::new(60_000));

        // v0.6：认证规则在启动期一次性解析（配置错误 fail-fast）
        let auth_service = std::sync::Arc::new(crate::auth::AuthService::new(&config.auth)?);
        if auth_service.enabled() {
            info!(
                "[Auth] 认证已启用：{} 个 token，连接须先发 AUTH",
                config.auth.tokens.len()
            );
        } else {
            info!("[Auth] 认证未启用（auth.enabled=false，行为与 v0.5 一致）");
        }

        // v0.6：磁盘水位防护（默认 90，0 = 禁用）
        let disk_guard = Arc::new(crate::disk_guard::DiskGuard::new(
            &config.storage.data_dir,
            config.storage.disk_watermark_percent,
        ));
        disk_guard.log_startup();

        // v0.9：集群角色裁决（cluster.meta + replication 配置，见 cluster.rs 表）
        // 灾备成员声明（dr.standbys）：主节点用它声明备节点；standby / 由 standby
        // 提升而来的节点凭 replication 段即为主备成员
        let dr_standbys = config.dr.standby_ips();

        // cluster_id：有 replication 段取其值，否则取 dr.cluster_id（缺省同为 "default"）
        let cluster = Arc::new(crate::cluster::ClusterState::load(
            &config.storage.data_dir,
            config.replication.is_some(),
            config
                .replication
                .as_ref()
                .map(|r| r.cluster_id.as_str())
                .unwrap_or(config.dr.cluster_id.as_str()),
        ));

        // v0.9：配额（未配置 quotas 段 = 完全不启用）
        let quota = Arc::new(crate::quota::QuotaManager::new(config.quotas.as_ref()));
        if quota.active() {
            info!(
                "[Quota] 配额已启用：{} 个命名身份 + default（令牌桶容量 = 速率 × 5s，超限 1017）",
                config.quotas.as_ref().map_or(0, |q| q.principals.len())
            );
        }

        Ok(Self {
            log_store: Arc::new(log_store),
            offset_store: Arc::new(tokio::sync::Mutex::new(offset_store)),
            connection_tracker: Arc::new(ConnectionTracker::new()),
            consumer_group_manager,
            auth_service,
            disk_guard,
            metrics: Arc::new(crate::metrics::Metrics::new()),
            compact_delete_retention_ms: config.storage.compact_delete_retention_ms,
            cluster,
            quota,
            repl_cfg: config.replication.clone(),
            dr_standbys,
            advertise_addr: config.server.bind_address.clone(),
            span_sessions: std::sync::Mutex::new(std::collections::HashSet::new()),
        })
    }

    /// 供 Runtime 后台任务（周期 flush / 关停最终 flush / Topic 列举）使用；
    /// v0.7.0 起集成测试起 standby 复制也复用（pub）
    pub fn log_store(&self) -> Arc<LogStore> {
        self.log_store.clone()
    }

    /// 认证服务句柄（v0.9.1）：handler 按值交给 TcpServer 后，Runtime 的
    /// SIGHUP 热重载分支仍持此句柄热换 token 表
    pub fn auth_service_handle(&self) -> Arc<crate::auth::AuthService> {
        self.auth_service.clone()
    }

    /// 供 Runtime 后台清理任务使用
    pub(crate) fn consumer_group_manager(&self) -> Arc<ConsumerGroupManager> {
        self.consumer_group_manager.clone()
    }

    /// 供 Runtime 拉起灾备复制任务使用（v0.7.0；集成测试起 standby 也用）
    pub fn offset_store(&self) -> Arc<tokio::sync::Mutex<OffsetStore>> {
        self.offset_store.clone()
    }

    /// 进程级指标句柄（v0.7.0：复制任务观测）
    pub fn metrics(&self) -> Arc<crate::metrics::Metrics> {
        self.metrics.clone()
    }

    /// 集群状态句柄（v0.9：Runtime 拉起复制任务时传入，共享写闸）
    pub fn cluster(&self) -> Arc<crate::cluster::ClusterState> {
        self.cluster.clone()
    }

    /// 本节点对外地址（v0.9：复制任务提升时作为 Demote.new_primary 信息）
    pub fn advertise_addr(&self) -> String {
        self.advertise_addr.clone()
    }

    /// 组装 exposition 渲染上下文（Runtime 拉起 metrics 服务时用；
    /// 集成测试亦可直接取来渲染断言）
    pub fn metrics_context(&self) -> Arc<crate::metrics::MetricsContext> {
        Arc::new(crate::metrics::MetricsContext {
            metrics: self.metrics.clone(),
            log_store: self.log_store.clone(),
            offset_store: self.offset_store.clone(),
            consumer_group_manager: self.consumer_group_manager.clone(),
            disk_guard: self.disk_guard.clone(),
            version: env!("CARGO_PKG_VERSION"),
            cluster: Some(self.cluster.clone()),
        })
    }
}

#[async_trait::async_trait]
impl ConnectionHandler for MessageHandler {
    async fn handle_message(
        &self,
        addr: &str,
        msg: &ClientMessage,
    ) -> Result<Option<ServerMessage>> {
        // v0.6.1：请求/错误观测漏斗（auth 闸门的拒绝也经此返回，一并计入）
        let result = self.handle_message_inner(addr, msg).await;
        self.metrics.observe(msg, &result);
        result
    }

    /// 连接层错误应答计入 errors_total：此前只统计处理器返回的 Error 应答，
    /// 消息无法解析 / 帧超限 / 存储读写失败这类在连接层生成的错误在指标里
    /// 不可见（磁盘故障时 errors_total 不动，只有日志）
    async fn on_connection_error(&self, code: i32) {
        self.metrics.observe_error(code);
    }

    /// 连接建立（v0.6.1 metrics）：活跃连接 gauge +1
    async fn on_connection_open(&self, _addr: &str) {
        self.metrics.conn_opened();
    }

    /// 连接断开回调
    async fn on_disconnect(&self, addr: &str) {
        self.metrics.conn_closed();
        self.handle_disconnect(addr).await;
    }

    /// 连接建立时调用（消费者 Connect 注册连接追踪）
    async fn on_connect(&self, addr: &str, msg: &ClientMessage) {
        if let ClientMessage::Connect {
            topic,
            group,
            client_id,
        } = msg
        {
            info!(
                "[连接追踪] 消费者连接: addr={}, topic={}, group={}, client_id={}",
                addr, topic, group, client_id
            );
            self.connection_tracker
                .register_consumer(addr, topic.clone(), group.clone(), client_id.clone())
                .await;
        }
    }
}

impl MessageHandler {
    async fn handle_message_inner(
        &self,
        addr: &str,
        msg: &ClientMessage,
    ) -> Result<Option<ServerMessage>> {
        // 认证/鉴权闸门（v0.6）：enabled=false 时一次布尔判断即通过
        if let Some(resp) = self.auth_gate(addr, msg) {
            return Ok(Some(resp));
        }

        // 角色写闸（v0.9）：primary 时一次原子读即通过；standby/fenced
        // 拒绝全部写类消息（1016，读/管理不受影响——Promote/Demote 除外）
        if let Some(resp) = self.role_gate(msg) {
            return Ok(Some(resp));
        }

        // 生产配额（v0.9）：按请求整体字节一次扣减（不足 1017）。
        // auth 未启用时按匿名桶（default 限额）合并计算
        if self.quota.active() {
            if let Some(cost) = produce_cost(msg) {
                let principal = self.principal_name(addr);
                if !self.quota.charge_produce(&principal, cost) {
                    self.metrics.quota_rejected_produce();
                    return Ok(Some(ServerMessage::Error {
                        code: ErrorCode::QUOTA_EXCEEDED.0,
                        message: format!(
                            "produce quota exceeded for '{}' ({} bytes this request)",
                            principal, cost
                        ),
                    }));
                }
            }
        }

        // 调试日志：记录收到的消息类型
        debug!("收到消息: {:?}", msg.get_type());

        match msg {
            ClientMessage::Auth { .. } => {
                // 只有 auth.enabled=false 才会走到这里（启用时闸门已处理）
                Ok(Some(ServerMessage::Error {
                    code: ErrorCode::PROTOCOL_ERROR.0,
                    message: "auth is disabled on this server (auth.enabled=false)".to_string(),
                }))
            }
            ClientMessage::Produce {
                topic,
                partition,
                key,
                value,
                acks,
            } => {
                debug!(
                    "[Produce] topic={}, partition={}, key={:?}, acks={}",
                    topic, partition, key, acks
                );
                self.handle_produce(topic, *partition, key, value.clone(), *acks)
                    .await
            }
            ClientMessage::ProduceBatch {
                topic,
                partition,
                messages,
                acks,
            } => {
                debug!(
                    "[ProduceBatch] topic={}, partition={}, count={}, acks={}",
                    topic,
                    partition,
                    messages.len(),
                    acks
                );
                self.handle_produce_batch(topic, *partition, messages, *acks)
                    .await
            }
            ClientMessage::ProduceBin {
                topic,
                partition,
                key,
                value,
                acks,
            } => {
                debug!(
                    "[ProduceBin] topic={}, partition={}, key={:?}, {}B, acks={}",
                    topic,
                    partition,
                    key,
                    value.len(),
                    acks
                );
                self.handle_produce_bin(topic, *partition, key, value, *acks)
                    .await
            }
            ClientMessage::ProduceBatchBin {
                topic,
                partition,
                count,
                body,
                acks,
            } => {
                debug!(
                    "[ProduceBatchBin] topic={}, partition={}, count={}, acks={}",
                    topic, partition, count, acks
                );
                self.handle_produce_batch_bin(topic, *partition, *count, body, *acks)
                    .await
            }
            ClientMessage::Connect {
                topic,
                group,
                client_id,
            } => {
                debug!(
                    "[Connect] topic={}, group={}, client_id={}",
                    topic, group, client_id
                );
                self.handle_connect(topic, group, client_id).await
            }
            ClientMessage::Fetch {
                topic,
                partition,
                offset,
                max_bytes,
                group,
                client_id,
                wait_ms,
            } => {
                debug!("[Fetch] topic={}, partition={}, offset={}, max_bytes={}, group={}, client_id={}, wait_ms={}",
                    topic, partition, offset, max_bytes, group, client_id, wait_ms);
                let resp = self
                    .handle_fetch(
                        addr, topic, *partition, *offset, *max_bytes, group, client_id, *wait_ms,
                    )
                    .await?;
                // 消费配额（v0.9）：响应建成后按实际返回字节扣减（读到多少
                // 扣多少，长轮询等待期不计时）。span 形态按块内 key+value
                // 字节恒等式计（raw.len() - 32×count，与逐条口径一致）
                if self.quota.active() {
                    let cost: Option<u64> = match &resp {
                        Some(ServerMessage::FetchResponse { messages, .. }) => Some(
                            messages
                                .iter()
                                .map(|m| {
                                    (m.value.get().len()
                                        + m.key.as_ref().map_or(0, |k| k.len()))
                                        as u64
                                })
                                .sum(),
                        ),
                        Some(ServerMessage::FetchResponseSpan { spans, .. }) => Some(
                            spans
                                .iter()
                                .map(|b| {
                                    b.raw.len().saturating_sub(32 * b.record_count as usize) as u64
                                })
                                .sum(),
                        ),
                        _ => None,
                    };
                    if let Some(cost) = cost {
                        if !self.quota.charge_fetch(&self.principal_name(addr), cost) {
                            self.metrics.quota_rejected_fetch();
                            return Ok(Some(ServerMessage::Error {
                                code: ErrorCode::QUOTA_EXCEEDED.0,
                                message: format!(
                                    "fetch quota exceeded ({} bytes this response)",
                                    cost
                                ),
                            }));
                        }
                    }
                }
                Ok(resp)
            }
            ClientMessage::Commit {
                topic,
                partition,
                group,
                client_id,
                offset,
            } => {
                debug!(
                    "[Commit] topic={}, group={}, partition={}, offset={}",
                    topic, group, partition, offset
                );
                self.handle_commit(topic, *partition, group, client_id, *offset)
                    .await
            }
            ClientMessage::ListTopics => {
                debug!("[ListTopics]");
                self.handle_list_topics().await
            }
            ClientMessage::CreateTopic {
                topic,
                partitions,
                compact,
            } => {
                info!(
                    "[CreateTopic] topic={}, partitions={}, compact={}",
                    topic, partitions, compact
                );
                self.handle_create_topic(topic, *partitions, *compact).await
            }
            ClientMessage::Heartbeat { group, client_id } => {
                debug!("[Heartbeat] group={}, client_id={}", group, client_id);
                self.handle_heartbeat(group, client_id).await
            }
            ClientMessage::ListGroups { topic } => {
                debug!("[ListGroups] topic={}", topic);
                self.handle_list_groups(topic).await
            }
            ClientMessage::GetGroupOffsets { topic, group } => {
                debug!("[GetGroupOffsets] topic={}, group={}", topic, group);
                self.handle_get_group_offsets(topic, group).await
            }
            ClientMessage::Dlq {
                topic,
                partition,
                offset,
                group,
                reason,
                retry_count,
                acks,
            } => {
                info!(
                    "[Dlq] topic={}, partition={}, offset={}, group={}, retry_count={}, acks={}",
                    topic, partition, offset, group, retry_count, acks
                );
                self.handle_dlq(
                    topic,
                    *partition,
                    *offset,
                    group,
                    reason,
                    *retry_count,
                    *acks,
                )
                .await
            }
            ClientMessage::OffsetForTime {
                topic,
                partition,
                timestamp_ms,
            } => {
                debug!(
                    "[OffsetForTime] topic={}, partition={}, timestamp_ms={}",
                    topic, partition, timestamp_ms
                );
                self.handle_offset_for_time(topic, *partition, *timestamp_ms)
                    .await
            }
            ClientMessage::Compression { codecs } => {
                // v0.8 传输压缩协商：服务端当前只支持 lz4。
                // 选中信息由 connection 层落定（见到 CompressionOk 即开启
                // 本连接 FetchResponse 压缩），这里只做能力匹配。
                debug!("[Compression] 客户端声明: {:?}", codecs);
                if codecs.iter().any(|c| c.eq_ignore_ascii_case("lz4")) {
                    Ok(Some(ServerMessage::CompressionOk {
                        codec: "lz4".to_string(),
                    }))
                } else {
                    Ok(Some(ServerMessage::Error {
                        code: ErrorCode::PROTOCOL_ERROR.0,
                        message: "不支持的压缩算法（服务端支持: lz4）".to_string(),
                    }))
                }
            }
            ClientMessage::SpanFetch { enable } => {
                // Span 应答协商：登记/注销本连接地址，后续二进制
                // FETCH 走 0x10 原始字节直通（见 handle_fetch）。只改本连接
                // 应答编码形态，不触任何资源——与 Compression 同级。
                debug!("[SpanFetch] addr={} enable={}", addr, enable);
                let mut s = self.span_sessions.lock().unwrap();
                if *enable {
                    s.insert(addr.to_string());
                } else {
                    s.remove(addr);
                }
                Ok(Some(ServerMessage::SpanFetchOk { enabled: *enable }))
            }
            ClientMessage::CompactTopic { topic } => {
                info!("[CompactTopic] topic={}", topic);
                self.handle_compact_topic(topic).await
            }
            ClientMessage::Promote { reason } => {
                info!("[Promote] 收到提升指令（reason={}）", reason);
                self.handle_promote(reason).await
            }
            ClientMessage::Demote {
                cluster_id,
                term,
                new_primary,
            } => {
                info!(
                    "[Demote] 收到仲裁降级指令: cluster_id={}, term={}, new_primary={}",
                    cluster_id, term, new_primary
                );
                self.handle_demote(addr, cluster_id, *term, new_primary).await
            }
        }
    }

    /// 断开清理（on_disconnect 的实际逻辑）
    async fn handle_disconnect(&self, addr: &str) {
        tracing::info!("[on_disconnect] 被调用: addr={}", addr);
        // v0.6：注销该连接的认证会话（未认证过也无害）
        self.auth_service.logout(addr);
        // 注销 Span 协商会话（未协商过也无害）
        self.span_sessions.lock().unwrap().remove(addr);
        if let Some(conn_info) = self.connection_tracker.remove_connection(addr).await {
            let group = conn_info.consumer_group.unwrap_or_default();
            let client_id = conn_info.client_id.unwrap_or_default();
            tracing::info!(
                "[连接追踪] 连接断开已清理: addr={}, group={}, client_id={}",
                addr,
                group,
                client_id
            );

            // 从 ConsumerGroupManager 注销并重新分配分区
            if !group.is_empty() && !client_id.is_empty() {
                // 重连竞态守卫：若同 client_id 已由新连接重新注册，
                // 跳过注销，避免老连接的清理把新注册的消费者踢掉。
                if self
                    .connection_tracker
                    .has_connection_for_client(&client_id, addr)
                    .await
                {
                    tracing::info!(
                        "[消费组] client {} 已由新连接重新注册，跳过旧连接({})的注销",
                        client_id,
                        addr
                    );
                } else {
                    match self
                        .consumer_group_manager
                        .unregister(&group, &client_id)
                        .await
                    {
                        Ok(()) => {
                            tracing::info!("[消费组] Consumer {} 已从组 {} 注销", client_id, group);
                        }
                        Err(e) => {
                            tracing::warn!("[消费组] 注销失败: {}", e);
                        }
                    }
                }
            }
        } else {
            // 没发过 CONNECT 的连接（生产者 / 管理面）不进连接追踪表——断开时
            // 查不到是正常情况
            tracing::debug!("[on_disconnect] 非消费者连接断开: addr={}", addr);
        }
    }
}

impl MessageHandler {
    /// 认证/鉴权闸门（v0.6）：
    /// - `auth.enabled=false` → 一次布尔判断短路返回 None（零开销）；
    /// - AUTH 消息 → 绑定会话返回 AuthOk / 1013；
    /// - 其余消息 → 按类型映射所需 (操作, 资源, 名字)，逐条过 ACL：
    ///   未认证 1012、无权限 1014。
    /// 返回 Some(应答) = 请求到此为止，Some(None) 语义不存在（闸门不吞消息）。
    fn auth_gate(&self, addr: &str, msg: &ClientMessage) -> Option<ServerMessage> {
        if !self.auth_service.enabled() {
            return None;
        }
        if let ClientMessage::Auth { token } = msg {
            return match self.auth_service.authenticate(addr, token) {
                Ok(principal) => {
                    info!(
                        "[Auth] 连接认证成功: addr={}, principal={}",
                        addr, principal.name
                    );
                    Some(ServerMessage::AuthOk {
                        principal: principal.name.clone(),
                    })
                }
                Err(e) => Some(e),
            };
        }
        // 逐条检查本消息需要的全部权限（Connect/Fetch 需要两条）
        for (op, res, name) in required_perms(msg) {
            if let Err(e) = self.auth_service.check(addr, op, res, &name) {
                return Some(e);
            }
        }
        None
    }

    /// 角色写闸（v0.9）：primary 一次原子读即放行；standby/fenced 拒绝
    /// 写类消息（1016）。读/管理/仲裁消息不受限——standby 可读（接管
    /// 服务）、Promote/Demote 必须可达（仲裁通道本身不能被闸掉）。
    fn role_gate(&self, msg: &ClientMessage) -> Option<ServerMessage> {
        if self.cluster.can_write() {
            return None;
        }
        let write_class = matches!(
            msg,
            ClientMessage::Produce { .. }
                | ClientMessage::ProduceBatch { .. }
                | ClientMessage::ProduceBin { .. }
                | ClientMessage::ProduceBatchBin { .. }
                | ClientMessage::Commit { .. }
                | ClientMessage::CreateTopic { .. }
                | ClientMessage::Dlq { .. }
                | ClientMessage::CompactTopic { .. }
        );
        if !write_class {
            return None;
        }
        let role = self.cluster.role();
        let detail = match role {
            crate::cluster::Role::Standby => {
                "this node is a standby (read-only while replicating); writes are rejected"
            }
            _ => {
                "this node has been fenced by cluster arbitration (read-only); recovery per runbook"
            }
        };
        Some(ServerMessage::Error {
            code: ErrorCode::NOT_PRIMARY.0,
            message: format!(
                "{} [role={}, term={}]",
                detail,
                role.as_str(),
                self.cluster.term()
            ),
        })
    }

    /// 该连接的身份名（配额桶键）：auth 会话优先，未认证/未启用 = 匿名桶
    fn principal_name(&self, addr: &str) -> String {
        self.auth_service
            .principal_of(addr)
            .map(|p| p.name.clone())
            .unwrap_or_else(|| crate::quota::ANONYMOUS_PRINCIPAL.to_string())
    }

    /// 手动/计划内提升（v0.9）：CLI failover → standby 收 Promote。
    /// 与自动模式共用提升执行体（term+1 落盘 + 尽力 fence 老主）。
    async fn handle_promote(&self, reason: &str) -> Result<Option<ServerMessage>> {
        use crate::cluster::Role;

        // 幂等与角色校验：已是主（或从未是 standby）→ no-op 应答
        let Some(repl_cfg) = &self.repl_cfg else {
            return Ok(Some(ServerMessage::PromoteOk {
                term: self.cluster.term(),
                fenced: false,
                message: "no-op: this node has no replication config (not a standby)".to_string(),
            }));
        };
        match self.cluster.role() {
            Role::Primary => {
                return Ok(Some(ServerMessage::PromoteOk {
                    term: self.cluster.term(),
                    fenced: false,
                    message: "no-op: this node is already primary".to_string(),
                }))
            }
            Role::Fenced => {
                return Ok(Some(ServerMessage::PromoteOk {
                    term: self.cluster.term(),
                    fenced: false,
                    message: "refused: this node is fenced (recovery per runbook)".to_string(),
                }))
            }
            Role::Standby => {}
        }

        info!(
            "[Promote] 执行提升（reason={}）：primary={}，提升后尽力 fence 老主",
            reason, repl_cfg.primary_address
        );
        let outcome = crate::replication::execute_promotion(
            &self.cluster,
            repl_cfg,
            &self.metrics,
            &self.advertise_addr,
        )
        .await;
        Ok(Some(ServerMessage::PromoteOk {
            term: outcome.term,
            fenced: outcome.fenced,
            message: outcome.detail,
        }))
    }

    /// 仲裁降级（v0.9）：校验成员身份、来源、cluster_id 与 term，过则本节点转 fenced
    /// （写闸关闭、读不受影响、状态落盘跨重启）。DemoteOk 恒回（拒绝
    /// 也是应答——调用方据此区分"过时/错集群"与"未送达"）。
    ///
    /// 围栏是跨重启的写闸，只对声明过的主备成员生效（`addr` = 发起连接的对端地址）：
    /// 1. 本节点既无 replication 段也没配 `dr.standbys` = 独立单机 → 拒绝。此前这里
    ///    只认 cluster_id 与 term，而独立单机的 cluster_id 就是缺省值 "default"——
    ///    任何客户端一条 Demote 就能让它停止写入；
    /// 2. 配了 `dr.standbys` 的节点只接受列表内地址发起的围栏。
    async fn handle_demote(
        &self,
        addr: &str,
        cluster_id: &str,
        term: i64,
        new_primary: &str,
    ) -> Result<Option<ServerMessage>> {
        use crate::cluster::FenceOutcome;

        let reject = |reason: &str| {
            tracing::warn!(
                "[Demote] 拒绝围栏（{}）：来源 {}，cluster_id='{}'，term={}，new_primary={}",
                reason, addr, cluster_id, term, new_primary
            );
            ServerMessage::DemoteOk {
                accepted: false,
                term: self.cluster.term(),
                role: self.cluster.role().as_str().to_string(),
            }
        };

        if self.repl_cfg.is_none() && self.dr_standbys.is_empty() {
            return Ok(Some(reject("本节点未参与主备复制（独立单机）")));
        }
        if !self.dr_standbys.is_empty() && !self.demote_source_allowed(addr) {
            return Ok(Some(reject("来源不在 dr.standbys 列表内")));
        }

        if cluster_id != self.cluster.cluster_id() {
            tracing::warn!(
                "[Demote] cluster_id 不匹配（收到 '{}'，本地 '{}'），拒绝",
                cluster_id,
                self.cluster.cluster_id()
            );
            return Ok(Some(ServerMessage::DemoteOk {
                accepted: false,
                term: self.cluster.term(),
                role: self.cluster.role().as_str().to_string(),
            }));
        }

        let outcome = self.cluster.fence(term);
        let accepted = matches!(outcome, FenceOutcome::Accepted);
        if accepted {
            info!(
                "[Demote] 已接受降级（term {}，新主 {}）：写入拒绝（1016），读取不变",
                term, new_primary
            );
            self.metrics.failover_event(); // 一次完整的仲裁切换（老主视角）
        }
        Ok(Some(ServerMessage::DemoteOk {
            accepted,
            term: self.cluster.term(),
            role: self.cluster.role().as_str().to_string(),
        }))
    }

    /// 围栏来源是否在 `dr.standbys` 内：比对 TCP 对端地址的 IP（端口不限）。
    /// 对端地址由内核给出，消息体里的 `new_primary` 只是信息字段、可以伪造，不参与判定
    fn demote_source_allowed(&self, addr: &str) -> bool {
        addr.parse::<std::net::SocketAddr>()
            .ok()
            .map(|s| crate::config::canonical_ip(s.ip()))
            .map_or(false, |ip| self.dr_standbys.contains(&ip))
    }

    /// 生产路径公共前置：topic 名校验（名字拼入存储路径）、
    /// topic 不存在时自动创建单分区、分区越界拒绝（负数/超上限——旧实现
    /// 不校验会为越界 partition 隐式建目录，悄悄扩充 topic 分区）。
    /// v0.6 起先过磁盘水位检查（超水位 1015，读路径不受影响）。
    /// 返回 Some(错误应答) = 拒绝该请求。
    fn ensure_topic_partition(&self, topic: &str, partition: i32) -> Result<Option<ServerMessage>> {
        if let Err(msg) = self.disk_guard.check_writable() {
            return Ok(Some(ServerMessage::Error {
                code: ErrorCode::DISK_FULL.0,
                message: msg,
            }));
        }

        if let Err(resp) = validate_name("topic", topic) {
            return Ok(Some(resp));
        }

        let log_store = &self.log_store;

        if log_store.partition_count(topic) == 0 {
            warn!("Topic '{}' 不存在，自动创建单分区 Topic", topic);
            log_store.create_topic(topic, 1)?;
            info!("Topic '{}' 自动创建完成", topic);
        }

        let partition_count = log_store.partition_count(topic);
        if partition < 0 || partition >= partition_count {
            return Ok(Some(ServerMessage::Error {
                code: ErrorCode::PARTITION_NOT_FOUND.0,
                message: format!(
                    "Partition {} out of range: topic '{}' has {} partitions",
                    partition, topic, partition_count
                ),
            }));
        }
        Ok(None)
    }

    async fn handle_produce(
        &self,
        topic: &str,
        partition: i32,
        key: &Option<String>,
        value: crate::protocol::RawJson,
        acks: u8,
    ) -> Result<Option<ServerMessage>> {
        if let Some(resp) = validate_acks(acks) {
            return Ok(Some(resp));
        }
        if let Some(resp) = self.ensure_topic_partition(topic, partition)? {
            return Ok(Some(resp));
        }

        let log_store = &self.log_store;

        let msg = Message {
            offset: 0, // 存储层会自动分配
            key: key.clone(),
            value,
            timestamp: chrono::Utc::now().timestamp_millis(),
        };

        // v0.6.2：acks=2 → durable（fsync 完成才应答）；acks=1 → 现行为
        let offset = log_store.append(topic, partition, &msg, acks == 2)?;

        debug!(
            "[Produce] 消息已写入: topic={}, partition={}, offset={}, acks={}",
            topic, partition, offset, acks
        );

        Ok(Some(ServerMessage::ProduceAck {
            topic: topic.to_string(),
            partition,
            offset,
            status: crate::protocol::Status::Ok,
        }))
    }

    /// 批量处理生产消息
    async fn handle_produce_batch(
        &self,
        topic: &str,
        partition: i32,
        messages: &[crate::protocol::BatchMessage],
        acks: u8,
    ) -> Result<Option<ServerMessage>> {
        if let Some(resp) = validate_acks(acks) {
            return Ok(Some(resp));
        }
        if let Some(resp) = self.ensure_topic_partition(topic, partition)? {
            return Ok(Some(resp));
        }

        let log_store = &self.log_store;

        let timestamp = chrono::Utc::now().timestamp_millis();

        // 批量追加（v0.4.1）：分片锁内整批一次写出（一个 write syscall），
        // key/value 借用直编——旧实现先逐条 clone 成 Message 再逐条写文件
        // v0.6.2：acks=2 → 整批 durable（fsync 完成才应答）
        let (offsets, err) =
            log_store.append_batch(topic, partition, messages, timestamp, acks == 2);
        if let Some(e) = err {
            error!("[ProduceBatch] 写入失败: {}", e);
            // 返回部分成功的 offsets 或错误
            return Ok(Some(crate::protocol::ServerMessage::ProduceBatchAck {
                topic: topic.to_string(),
                partition,
                offsets,
                status: crate::protocol::Status::Error,
            }));
        }

        debug!("[ProduceBatch] 批量写入完成: topic={}, partition={}, count={}, first_offset={}, last_offset={}",
            topic, partition, offsets.len(), offsets.first().unwrap_or(&0), offsets.last().unwrap_or(&0));

        Ok(Some(crate::protocol::ServerMessage::ProduceBatchAck {
            topic: topic.to_string(),
            partition,
            offsets,
            status: crate::protocol::Status::Ok,
        }))
    }

    /// 单条生产（二进制线格式，v0.5）：value 为原始字节，借用直编进存储
    /// （`append_value`），不构造 owned Message/RawJson——省掉 JSON 值
    /// 校验与一次克隆。校验前置与 JSON 路径同源（ensure_topic_partition）。
    async fn handle_produce_bin(
        &self,
        topic: &str,
        partition: i32,
        key: &Option<String>,
        value: &[u8],
        acks: u8,
    ) -> Result<Option<ServerMessage>> {
        if let Some(resp) = validate_acks(acks) {
            return Ok(Some(resp));
        }
        if let Some(resp) = self.ensure_topic_partition(topic, partition)? {
            return Ok(Some(resp));
        }

        let timestamp = chrono::Utc::now().timestamp_millis();
        // v0.6.2：0x07 durable 帧（acks=2）→ fsync 完成才应答
        let offset = self.log_store.append_value(
            topic,
            partition,
            key.as_deref(),
            value,
            timestamp,
            acks == 2,
        )?;

        debug!(
            "[ProduceBin] 消息已写入: topic={}, partition={}, offset={}",
            topic, partition, offset
        );

        Ok(Some(ServerMessage::ProduceAck {
            topic: topic.to_string(),
            partition,
            offset,
            status: crate::protocol::Status::Ok,
        }))
    }

    /// 批量生产（二进制线格式，v0.5）：body 保持原始字节块，这里才借出
    /// 逐条 key/value（`parse_batch_body`，零逐条分配），直接喂
    /// `append_items`。畸形体（截断/尾部多余/与 count 不符）整批
    /// PROTOCOL_ERROR——与 JSON 畸形在解析层整体拒绝语义一致。
    async fn handle_produce_batch_bin(
        &self,
        topic: &str,
        partition: i32,
        count: u32,
        body: &[u8],
        acks: u8,
    ) -> Result<Option<ServerMessage>> {
        if let Some(resp) = validate_acks(acks) {
            return Ok(Some(resp));
        }
        if let Some(resp) = self.ensure_topic_partition(topic, partition)? {
            return Ok(Some(resp));
        }

        // count=0：无意义但合法，直接空批确认（与 JSON 空批一致）
        if count == 0 {
            return Ok(Some(crate::protocol::ServerMessage::ProduceBatchAck {
                topic: topic.to_string(),
                partition,
                offsets: Vec::new(),
                status: crate::protocol::Status::Ok,
            }));
        }

        let items = match crate::protocol::binfmt::parse_batch_body(body, count) {
            Ok(items) => items,
            Err(e) => {
                return Ok(Some(ServerMessage::Error {
                    code: ErrorCode::PROTOCOL_ERROR.0,
                    message: format!("二进制批体畸形: {}", e),
                }));
            }
        };

        let timestamp = chrono::Utc::now().timestamp_millis();
        // v0.6.2：0x08 durable 帧（acks=2）→ 整批 fsync 完成才应答
        let (offsets, err) =
            self.log_store
                .append_items(topic, partition, &items, timestamp, acks == 2);
        if let Some(e) = err {
            error!("[ProduceBatchBin] 写入失败: {}", e);
            return Ok(Some(crate::protocol::ServerMessage::ProduceBatchAck {
                topic: topic.to_string(),
                partition,
                offsets,
                status: crate::protocol::Status::Error,
            }));
        }

        debug!(
            "[ProduceBatchBin] 批量写入完成: topic={}, partition={}, count={}, first_offset={}",
            topic,
            partition,
            offsets.len(),
            offsets.first().unwrap_or(&0)
        );

        Ok(Some(crate::protocol::ServerMessage::ProduceBatchAck {
            topic: topic.to_string(),
            partition,
            offsets,
            status: crate::protocol::Status::Ok,
        }))
    }

    async fn handle_connect(
        &self,
        topic: &str,
        group: &str,
        client_id: &str,
    ) -> Result<Option<ServerMessage>> {
        // 名字校验：topic/group 均会拼入存储路径
        if let Err(resp) = validate_name("topic", topic) {
            return Ok(Some(resp));
        }
        if let Err(resp) = validate_name("group", group) {
            return Ok(Some(resp));
        }

        // 1. 获取 Topic 分区数
        let partition_count = {
            let count = self.log_store.partition_count(topic);
            if count == 0 {
                return Ok(Some(ServerMessage::Error {
                    code: ErrorCode::TOPIC_NOT_FOUND.0,
                    message: format!("Topic '{}' not found", topic),
                }));
            }
            count
        };

        // 2. Round-robin 分配到消费组
        let consumer = self
            .consumer_group_manager
            .register(group, client_id, topic, partition_count)
            .await?;

        // 3. 获取每个分配分区的 offset
        let mut offset_store = self.offset_store.lock().await;
        let mut assignments = Vec::new();
        for &partition in &consumer.partitions {
            let last_offset = offset_store.get(topic, group, partition).unwrap_or(0);
            assignments.push(PartitionAssignment {
                partition,
                last_offset,
            });
        }

        info!(
            "[Connect] 客户端连接: topic={}, group={}, client_id={}, partitions={:?}",
            topic, group, client_id, consumer.partitions
        );
        info!("[Connect] 分配详情: {:?}", assignments);

        Ok(Some(ServerMessage::ConnectOk {
            topic: topic.to_string(),
            assignments,
        }))
    }

    async fn handle_fetch(
        &self,
        addr: &str,
        topic: &str,
        partition: i32,
        offset: i64,
        max_bytes: i32,
        group: &str,
        client_id: &str,
        wait_ms: u32,
    ) -> Result<Option<ServerMessage>> {
        // 名字校验
        if let Err(resp) = validate_name("topic", topic) {
            return Ok(Some(resp));
        }
        if let Err(resp) = validate_name("group", group) {
            return Ok(Some(resp));
        }

        // 验证分区所有权（按 (group, topic) 域）：不归当前消费者所有（已重平衡）
        // 时返回专用错误码，客户端据此重新 CONNECT 刷新分配。
        // 此前返回空响应，客户端无法区分"没数据"与"不归你管"，会造成分区停摆。
        let not_owner = || ServerMessage::Error {
            code: ErrorCode::NOT_PARTITION_OWNER.0,
            message: format!(
                "Partition {} of topic {} is not assigned to consumer {} in group {} (rebalanced, please re-CONNECT)",
                partition, topic, client_id, group
            ),
        };
        if !self
            .consumer_group_manager
            .is_partition_owned_by(group, topic, partition, client_id)
            .await
        {
            debug!(
                "[Fetch] 分区 {} 不属于消费者 {} (group={}, topic={})，返回 1010",
                partition, client_id, group, topic
            );
            return Ok(Some(not_owner()));
        }

        let log_store = &self.log_store;

        // 验证分区存在（含负数；旧实现负分区会静默返回空响应）
        let partition_count = log_store.partition_count(topic);
        if partition < 0 || partition >= partition_count {
            return Ok(Some(ServerMessage::Error {
                code: ErrorCode::PARTITION_NOT_FOUND.0,
                message: format!("Partition {} not found for topic '{}'", partition, topic),
            }));
        }

        // 注：此前的逐 segment 调试扫描（每次 FETCH 列目录 + 逐段打日志）
        // 属热路径纯开销，已删除；需要排查时调低日志级别看
        // LogStore 内部的 debug 输出即可。

        // 协商过 Span 的连接优先走原始字节直通（0x10，服务端
        // 零组帧）；legacy 段/未协商回退逐条路径。两种形态共用下面的
        // 长轮询与 next_offset 语义。
        let span_on = self.span_sessions.lock().unwrap().contains(addr);
        let read_once = || -> Result<FetchOutcome> {
            if span_on {
                if let Some(s) = log_store.fetch_span(topic, partition, offset, max_bytes)? {
                    return Ok(FetchOutcome::Span(s));
                }
            }
            Ok(FetchOutcome::Messages(log_store.fetch(
                topic, partition, offset, max_bytes,
            )?))
        };

        let mut outcome = read_once()?;
        let is_empty = match &outcome {
            FetchOutcome::Messages(v) => v.is_empty(),
            FetchOutcome::Span(s) => s.count == 0,
        };

        // 长轮询（v0.6）：无消息且 wait_ms>0 时挂起等待新写入，至多 wait_ms。
        // 注册先行：先创建 Notified future 并 poll 一次完成注册，**再**重读——
        // 杜绝"读后注册前"的写入漏唤醒（notify_waiters 只唤醒已注册者）。
        if is_empty && wait_ms > 0 {
            if let Some(notify) = log_store.partition_notify(topic, partition) {
                let notified = notify.notified();
                tokio::pin!(notified);
                // 立即 poll 一次：无论 Ready（已有存量信号，等价重读命中）
                // 还是 Pending（注册完成），都马上返回——目的只是注册
                let _ = std::future::poll_fn(|cx| {
                    let _ = std::future::Future::poll(notified.as_mut(), cx);
                    std::task::Poll::Ready(())
                })
                .await;

                // 注册后重读：补上注册窗口期的写入
                outcome = read_once()?;

                let still_empty = match &outcome {
                    FetchOutcome::Messages(v) => v.is_empty(),
                    FetchOutcome::Span(s) => s.count == 0,
                };
                if still_empty {
                    // 挂起：新写入唤醒 或 超时空返回（客户端按需再发）
                    let wait = std::time::Duration::from_millis(wait_ms.min(60_000) as u64);
                    tokio::select! {
                        _ = notified.as_mut() => {
                            outcome = read_once()?;
                        }
                        _ = tokio::time::sleep(wait) => {}
                    }
                    // 等待期间分区可能已易主（新成员 steal-half / 本消费者被清理
                    // 后分区转给他人）：在途长轮询被新写入唤醒后若不复核所有权，
                    // 数据会投给已不持有该分区的旧主——与新主重复消费，旧主还会
                    // 按这批数据推进位点（迟到的僵尸提交）。只在等到数据时复核：
                    // 空应答无害，立即返回的热路径零改动
                    let has_data = match &outcome {
                        FetchOutcome::Messages(v) => !v.is_empty(),
                        FetchOutcome::Span(s) => s.count > 0,
                    };
                    if has_data
                        && !self
                            .consumer_group_manager
                            .is_partition_owned_by(group, topic, partition, client_id)
                            .await
                    {
                        debug!(
                            "[Fetch] 等待期间分区 {} 已易主（consumer={}, group={}, topic={}），返回 1010",
                            partition, client_id, group, topic
                        );
                        return Ok(Some(not_owner()));
                    }
                }
            }
        }

        match outcome {
            FetchOutcome::Span(s) => {
                debug!(
                    "[Fetch] span 直通: topic={}, partition={}, count={}, next_offset={}, blocks={}",
                    topic,
                    partition,
                    s.count,
                    s.next_offset,
                    s.blocks.len()
                );
                Ok(Some(ServerMessage::FetchResponseSpan {
                    topic: topic.to_string(),
                    partition,
                    next_offset: s.next_offset,
                    count: s.count as u32,
                    spans: s.blocks,
                }))
            }
            FetchOutcome::Messages(messages) => {
                let next_offset = if messages.is_empty() {
                    debug!(
                        "[Fetch] 无消息: topic={}, partition={}, offset={}",
                        topic, partition, offset
                    );
                    // v0.7.0：请求 offset 已被 retention 删除时返回最早可用 offset——
                    // committed 到已删 offset 的消费者可据此跳转（此前恒回请求 offset，
                    // 该类消费者会永远拉空卡死）；正常追平场景 earliest <= offset，
                    // 取 max 后与旧行为完全一致（wire 兼容）
                    let earliest = log_store.earliest_offset(topic, partition);
                    earliest.max(offset)
                } else {
                    let count = messages.len();
                    let last_offset = messages.last().map(|m| m.offset).unwrap_or(0);
                    debug!(
                        "[Fetch] 获取消息: topic={}, partition={}, count={}, range=[{}..{}]",
                        topic, partition, count, offset, last_offset
                    );
                    messages.last().map(|m| m.offset + 1).unwrap_or(offset)
                };

                Ok(Some(ServerMessage::FetchResponse {
                    topic: topic.to_string(),
                    partition,
                    next_offset,
                    messages,
                }))
            }
        }
    }

    async fn handle_commit(
        &self,
        topic: &str,
        partition: i32,
        group: &str,
        client_id: &str,
        offset: i64,
    ) -> Result<Option<ServerMessage>> {
        // 名字校验
        if let Err(resp) = validate_name("topic", topic) {
            return Ok(Some(resp));
        }
        if let Err(resp) = validate_name("group", group) {
            return Ok(Some(resp));
        }
        // 分区非负：负数 partition 会拼出畸形 offset 文件路径
        if partition < 0 {
            return Ok(Some(ServerMessage::Error {
                code: ErrorCode::PARTITION_NOT_FOUND.0,
                message: format!("Invalid partition {}", partition),
            }));
        }

        // 成员校验：提交者必须是该消费组的注册成员，
        // 阻止任意客户端篡改任意组的消费进度。
        if !self
            .consumer_group_manager
            .is_registered(group, client_id)
            .await
        {
            return Ok(Some(ServerMessage::Error {
                code: ErrorCode::CLIENT_NOT_REGISTERED.0,
                message: format!(
                    "Consumer {} is not registered in group {}",
                    client_id, group
                ),
            }));
        }
        // offset 合法性：负数直接拒绝
        if offset < 0 {
            return Ok(Some(ServerMessage::Error {
                code: ErrorCode::INVALID_OFFSET.0,
                message: format!("Invalid offset {}", offset),
            }));
        }
        // 注意：不要求 partition 当前归该消费者所有——允许提交刚被重分配走的
        // 分区的最终进度，避免新 owner 从更早的 committed offset 起重复消费。

        let mut offset_store = self.offset_store.lock().await;
        offset_store.commit(topic, group, partition, offset)?;

        debug!(
            "[Commit] 提交 offset: topic={}, group={}, partition={}, offset={}, client_id={}",
            topic, group, partition, offset, client_id
        );

        Ok(Some(ServerMessage::CommitAck {
            status: crate::protocol::Status::Ok,
        }))
    }

    async fn handle_list_topics(&self) -> Result<Option<ServerMessage>> {
        let log_store = &self.log_store;
        let topic_names = log_store.list_topics();

        debug!("[ListTopics] 共 {} 个 Topic", topic_names.len());

        let topics = topic_names
            .into_iter()
            .map(|name| {
                let partitions = log_store.partition_count(&name);
                let mut latest_offsets = Vec::new();
                for p in 0..partitions {
                    if let Ok(offset) = log_store.latest_offset(&name, p) {
                        latest_offsets.push(offset);
                    }
                }
                let compact = log_store.is_compacted(&name);
                crate::protocol::TopicInfo {
                    name,
                    partitions,
                    latest_offsets,
                    compact,
                }
            })
            .collect();

        // v0.9：随列表广播仲裁 term（standby 据此保证重新提升的 term 单调；
        // 独立单机 term=0 不序列化，线格式与 v0.5~v0.8 一致）
        Ok(Some(ServerMessage::TopicsList {
            topics,
            cluster_term: self.cluster.term(),
        }))
    }

    async fn handle_create_topic(
        &self,
        topic: &str,
        partitions: i32,
        compact: bool,
    ) -> Result<Option<ServerMessage>> {
        // 名字校验：建题会立即创建目录树
        if let Err(resp) = validate_name("topic", topic) {
            return Ok(Some(resp));
        }
        // 分区数合理性：0 或负数创建出空壳目录；给个工程上限防滥用
        if !(1..=1024).contains(&partitions) {
            return Ok(Some(ServerMessage::Error {
                code: ErrorCode::PROTOCOL_ERROR.0,
                message: format!("Invalid partition count {} (must be 1..=1024)", partitions),
            }));
        }

        let log_store = &self.log_store;
        log_store.create_topic_with(topic, partitions, compact)?;

        info!(
            "[CreateTopic] Topic '{}' 创建成功: {} 分区{}",
            topic,
            partitions,
            if compact { "（启用压实）" } else { "" }
        );

        Ok(Some(ServerMessage::CreateTopicAck {
            topic: topic.to_string(),
            partitions,
            status: crate::protocol::Status::Ok,
        }))
    }

    async fn handle_heartbeat(
        &self,
        group: &str,
        client_id: &str,
    ) -> Result<Option<ServerMessage>> {
        debug!("[Heartbeat] group={}, client_id={}", group, client_id);

        // Best-effort heartbeat: silently log failure instead of returning
        // an error. Returning an error can cause the client to tight-loop
        // retrying heartbeats (heartbeat storm). The cleanup task will
        // eventually remove truly dead consumers.
        if let Err(e) = self
            .consumer_group_manager
            .heartbeat(group, client_id)
            .await
        {
            warn!(
                "[Heartbeat] heartbeat update failed for {}/{}: {}",
                group, client_id, e
            );
        }

        Ok(Some(ServerMessage::HeartbeatAck))
    }

    async fn handle_list_groups(&self, topic: &str) -> Result<Option<ServerMessage>> {
        use crate::protocol::{GroupInfo, PartitionOffset};

        // 名字校验：topic 会拼入 offset 存储路径
        if let Err(resp) = validate_name("topic", topic) {
            return Ok(Some(resp));
        }

        let mut offset_store = self.offset_store.lock().await;
        let groups = offset_store.list_groups(topic);

        debug!("[ListGroups] topic={}, 共 {} 个消费组", topic, groups.len());

        let group_infos: Vec<GroupInfo> = groups
            .into_iter()
            .map(|name| {
                let offsets = offset_store
                    .get_group_offsets(topic, &name)
                    .unwrap_or_default();
                GroupInfo {
                    name,
                    topic: topic.to_string(),
                    offsets: offsets
                        .into_iter()
                        .map(|(partition, offset)| PartitionOffset { partition, offset })
                        .collect(),
                }
            })
            .collect();

        Ok(Some(ServerMessage::GroupsList {
            groups: group_infos,
        }))
    }

    async fn handle_get_group_offsets(
        &self,
        topic: &str,
        group: &str,
    ) -> Result<Option<ServerMessage>> {
        use crate::protocol::PartitionOffset;

        // 名字校验
        if let Err(resp) = validate_name("topic", topic) {
            return Ok(Some(resp));
        }
        if let Err(resp) = validate_name("group", group) {
            return Ok(Some(resp));
        }

        let mut offset_store = self.offset_store.lock().await;
        let offsets = offset_store
            .get_group_offsets(topic, group)
            .unwrap_or_default();

        debug!(
            "[GetGroupOffsets] topic={}, group={}, {} 个分区",
            topic,
            group,
            offsets.len()
        );

        Ok(Some(ServerMessage::GroupOffsets {
            topic: topic.to_string(),
            group: group.to_string(),
            offsets: offsets
                .into_iter()
                .map(|(partition, offset)| PartitionOffset { partition, offset })
                .collect(),
        }))
    }

    /// 按时间查 offset（v0.8 时间戳索引）：定位分区首条
    /// `timestamp >= 目标` 的消息，返回 offset 与其实际时间戳。
    ///
    /// 校验：名字（1011）、topic 存在（1001）、分区存在含负数（1002）、
    /// 目标时间戳非负（1003——epoch 毫秒语义，负值非法）。
    /// 无命中返回 `offset: null`（客户端可从 latest 起等新数据）。
    /// 查询走 `.tidx` 二分 + ≤ index_interval 条顺序扫，不持分片锁。
    async fn handle_offset_for_time(
        &self,
        topic: &str,
        partition: i32,
        timestamp_ms: i64,
    ) -> Result<Option<ServerMessage>> {
        // 名字校验
        if let Err(resp) = validate_name("topic", topic) {
            return Ok(Some(resp));
        }

        let log_store = &self.log_store;

        let partition_count = log_store.partition_count(topic);
        if partition_count == 0 {
            return Ok(Some(ServerMessage::Error {
                code: ErrorCode::TOPIC_NOT_FOUND.0,
                message: format!("Topic '{}' not found", topic),
            }));
        }
        if partition < 0 || partition >= partition_count {
            return Ok(Some(ServerMessage::Error {
                code: ErrorCode::PARTITION_NOT_FOUND.0,
                message: format!("Partition {} not found for topic '{}'", partition, topic),
            }));
        }
        if timestamp_ms < 0 {
            return Ok(Some(ServerMessage::Error {
                code: ErrorCode::INVALID_OFFSET.0,
                message: format!(
                    "Invalid timestamp_ms {} (epoch millis, must be >= 0)",
                    timestamp_ms
                ),
            }));
        }

        let found = log_store.offset_for_time(topic, partition, timestamp_ms)?;
        let (offset, match_timestamp) = match found {
            Some((o, ts)) => (Some(o), Some(ts)),
            None => (None, None),
        };

        Ok(Some(ServerMessage::OffsetForTimeOk {
            topic: topic.to_string(),
            partition,
            timestamp_ms,
            offset,
            match_timestamp,
        }))
    }

    /// 手动触发日志压实（v0.8）：对 topic 全部分区立即执行一轮压实。
    ///
    /// 同步语义（连接阻塞等待结果，适合运维/测试验证）；大 topic 的
    /// 扫描+重写是阻塞 IO，放 spawn_blocking 不占 runtime worker。
    /// 常规运行建议走后台自动压实（storage.compact_interval_secs）。
    /// 未启用压实的 topic no-op（空统计）——压实只该发生在显式
    /// `compact: true` 创建的 topic 上，误压普通队列 topic 会破坏
    /// 队列语义（旧消息被动消失）。
    async fn handle_compact_topic(&self, topic: &str) -> Result<Option<ServerMessage>> {
        // 名字校验
        if let Err(resp) = validate_name("topic", topic) {
            return Ok(Some(resp));
        }
        if self.log_store.partition_count(topic) == 0 {
            return Ok(Some(ServerMessage::Error {
                code: ErrorCode::TOPIC_NOT_FOUND.0,
                message: format!("Topic '{}' not found", topic),
            }));
        }
        let log_store = self.log_store.clone();
        let topic = topic.to_string();
        let delete_retention_ms = self.compact_delete_retention_ms;

        let (stats, topic) = tokio::task::spawn_blocking(move || {
            let stats = log_store.compact_topic(&topic, delete_retention_ms)?;
            Ok::<_, anyhow::Error>((stats, topic))
        })
        .await
        .map_err(|e| anyhow::anyhow!("压实任务失败: {}", e))??;

        Ok(Some(ServerMessage::CompactTopicOk { topic, stats }))
    }

    /// 死信投递（v0.6.3）：把一条处理失败的消息转入 `{topic}.dlq`。
    ///
    /// 消息体由服务端从存储直读搬运（客户端只报位置 + 失败上下文，省一次
    /// FETCH→PRODUDE 往返）：
    /// 1. 校验：acks（1007）、名字（1011）、原 topic/分区存在（1001/1002）、
    ///    offset 命中现有消息（1003——含已被 retention 删除或未写入的情形）
    /// 2. `fetch(…, offset, 1)` 单条读回（read_from 先读后判预算，
    ///    budget=1 恰好返回一条）
    /// 3. 写入 `{topic}.dlq`：不存在则按原 topic 分区数自动创建（幂等，
    ///    create_topic 已存在时跳过/只扩不缩）；写入分区号与原消息一致
    ///    （回放工具可按分区映射回去），key 保留原值，value 是 JSON 信封
    ///    （original_* / group / retry_count / reason / dlq_timestamp +
    ///    原始 value 原样内嵌；原始 value 非法 JSON 时退化为转义字符串，
    ///    保证信封恒为合法 JSON）
    /// 4. acks 语义同 Produce（信封的持久化等级）；写路径照过磁盘水位（1015）
    async fn handle_dlq(
        &self,
        topic: &str,
        partition: i32,
        offset: i64,
        group: &str,
        reason: &str,
        retry_count: u32,
        acks: u8,
    ) -> Result<Option<ServerMessage>> {
        if let Some(resp) = validate_acks(acks) {
            return Ok(Some(resp));
        }
        if let Err(resp) = validate_name("topic", topic) {
            return Ok(Some(resp));
        }
        if let Err(resp) = validate_name("group", group) {
            return Ok(Some(resp));
        }
        // 写路径前置磁盘水位（信封要落盘；读原消息不受影响）
        if let Err(msg) = self.disk_guard.check_writable() {
            return Ok(Some(ServerMessage::Error {
                code: ErrorCode::DISK_FULL.0,
                message: msg,
            }));
        }

        let log_store = &self.log_store;

        let partition_count = log_store.partition_count(topic);
        if partition_count == 0 {
            return Ok(Some(ServerMessage::Error {
                code: ErrorCode::TOPIC_NOT_FOUND.0,
                message: format!("Topic '{}' not found", topic),
            }));
        }
        if partition < 0 || partition >= partition_count {
            return Ok(Some(ServerMessage::Error {
                code: ErrorCode::PARTITION_NOT_FOUND.0,
                message: format!(
                    "Partition {} out of range: topic '{}' has {} partitions",
                    partition, topic, partition_count
                ),
            }));
        }

        // 单条读回（budget=1：read_from 先读一条再判预算）
        let msgs = log_store.fetch(topic, partition, offset, 1)?;
        let original = match msgs.first() {
            Some(m) if m.offset == offset => m,
            _ => {
                return Ok(Some(ServerMessage::Error {
                    code: ErrorCode::INVALID_OFFSET.0,
                    message: format!(
                        "No message at offset {} in topic '{}[{}]' (not written yet or deleted by retention)",
                        offset, topic, partition
                    ),
                }))
            }
        };

        // 死信 topic：不存在则按原分区数创建（同分区号写入，回放可映射）
        let dlq_topic = format!("{}.dlq", topic);
        if log_store.partition_count(&dlq_topic) == 0 {
            log_store.create_topic(&dlq_topic, partition_count)?;
            info!(
                "[Dlq] 死信 topic 自动创建: {} ({} 分区)",
                dlq_topic, partition_count
            );
        }

        // 信封：零解析拼接（原始 value 是合法 JSON 时原样内嵌，否则转义为字符串）
        let json_str = |s: &str| serde_json::to_string(s).unwrap_or_else(|_| "\"\"".to_string());
        let value_raw = original.value.get();
        // RawValue 借用反序列化只扫值边界不建 DOM（冷路径也顺手省一次解析）
        let value_part =
            if serde_json::from_slice::<&serde_json::value::RawValue>(value_raw.as_bytes()).is_ok()
            {
                value_raw.to_string()
            } else {
                json_str(value_raw)
            };
        let now_ms = chrono::Utc::now().timestamp_millis();
        let envelope = format!(
            concat!(
                r#"{{"original_topic":{},"original_partition":{},"original_offset":{},"original_timestamp":{},"#,
                r#""group":{},"retry_count":{},"reason":{},"dlq_timestamp":{},"value":{}}}"#
            ),
            json_str(topic),
            partition,
            original.offset,
            original.timestamp,
            json_str(group),
            retry_count,
            json_str(reason),
            now_ms,
            value_part
        );

        let dlq_offset = log_store.append_value(
            &dlq_topic,
            partition,
            original.key.as_deref(),
            envelope.as_bytes(),
            now_ms,
            acks == 2,
        )?;

        info!(
            "[Dlq] 死信落库: {}[{}] <- {}[{}] offset {} (reason={:?}, retry_count={})",
            dlq_topic, partition, topic, partition, offset, reason, retry_count
        );

        Ok(Some(ServerMessage::DlqAck {
            dlq_topic,
            partition,
            offset: dlq_offset,
            status: crate::protocol::Status::Ok,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::connection_tracker::ConnectionTracker;
    use crate::consumer::ConsumerGroupManager;
    use crate::error::ErrorCode;
    use crate::protocol::ClientMessage;
    use crate::storage::{LogStore, OffsetStore};
    use tempfile::tempdir;

    async fn make_handler() -> (MessageHandler, tempfile::TempDir) {
        let dir = tempdir().unwrap();
        let log_store =
            LogStore::new(dir.path().to_str().unwrap(), 1024 * 1024, false, 1000).unwrap();
        log_store.create_topic("t", 2).unwrap();
        let offset_dir = dir.path().join("offsets");
        let offset_store = OffsetStore::new(offset_dir.to_str().unwrap()).unwrap();

        let handler = MessageHandler {
            log_store: Arc::new(log_store),
            offset_store: Arc::new(tokio::sync::Mutex::new(offset_store)),
            connection_tracker: Arc::new(ConnectionTracker::new()),
            consumer_group_manager: Arc::new(ConsumerGroupManager::new(60_000)),
            auth_service: std::sync::Arc::new(
                crate::auth::AuthService::new(&crate::config::AuthConfig::default()).unwrap(),
            ),
            disk_guard: Arc::new(crate::disk_guard::DiskGuard::new(
                dir.path().to_str().unwrap(),
                0,
            )),
            metrics: Arc::new(crate::metrics::Metrics::new()),
            compact_delete_retention_ms: 86_400_000,
            cluster: Arc::new(crate::cluster::ClusterState::load(
                dir.path().to_str().unwrap(),
                false,
                "default",
            )),
            quota: Arc::new(crate::quota::QuotaManager::new(None)),
            repl_cfg: None,
            dr_standbys: Vec::new(),
            advertise_addr: "127.0.0.1:0".to_string(),
            span_sessions: std::sync::Mutex::new(std::collections::HashSet::new()),
        };
        (handler, dir)
    }

    async fn connect(handler: &MessageHandler, client_id: &str) -> ServerMessage {
        handler
            .handle_message(
                "127.0.0.1:1",
                &ClientMessage::Connect {
                    topic: "t".to_string(),
                    group: "g".to_string(),
                    client_id: client_id.to_string(),
                },
            )
            .await
            .unwrap()
            .unwrap()
    }

    fn fetch_msg(client_id: &str, partition: i32) -> ClientMessage {
        ClientMessage::Fetch {
            topic: "t".to_string(),
            partition,
            offset: 0,
            max_bytes: 4096,
            group: "g".to_string(),
            client_id: client_id.to_string(),
            wait_ms: 0,
        }
    }

    #[tokio::test]
    async fn fetch_returns_1010_when_partition_not_owned() {
        // 回归：分区不归该消费者时必须返回 1010（可编程识别），
        // 而不是空 FetchResponse（客户端无法与"没数据"区分）。
        let (handler, _dir) = make_handler().await;
        connect(&handler, "c1").await; // c1 独占 [0,1]

        let resp = handler
            .handle_message("127.0.0.1:1", &fetch_msg("stranger", 0))
            .await
            .unwrap()
            .unwrap();
        match resp {
            ServerMessage::Error { code, message } => {
                assert_eq!(code, ErrorCode::NOT_PARTITION_OWNER.0);
                assert!(message.contains("rebalanced"));
            }
            other => panic!("expected error 1010, got {:?}", other),
        }
    }

    /// Span 协商切换 FETCH 应答形态——未协商=0x06 逐条；
    /// 协商=FetchResponseSpan（0x10 经 parse_server 解回普通 FetchResponse，
    /// 客户端零改动）；enable=false / 断开连接回退
    #[tokio::test]
    async fn span_negotiation_switches_fetch_response_form() {
        let (handler, _dir) = make_handler().await;
        for i in 0..5 {
            handler
                .handle_message(
                    "127.0.0.1:9",
                    &ClientMessage::Produce {
                        acks: 1,
                        topic: "t".to_string(),
                        partition: 0,
                        key: Some(format!("k{}", i)),
                        value: crate::protocol::raw_json(&serde_json::json!({"i": i})),
                    },
                )
                .await
                .unwrap();
        }
        connect(&handler, "c1").await;
        let addr = "127.0.0.1:1";

        // 未协商：普通 FetchResponse（0x06 语义，老客户端不变）
        match handler.handle_message(addr, &fetch_msg("c1", 0)).await.unwrap().unwrap() {
            ServerMessage::FetchResponse { messages, next_offset, .. } => {
                assert_eq!(messages.len(), 5);
                assert_eq!(next_offset, 5);
            }
            other => panic!("expected FetchResponse, got {:?}", other),
        }

        // 协商开启
        match handler
            .handle_message(addr, &ClientMessage::SpanFetch { enable: true })
            .await
            .unwrap()
            .unwrap()
        {
            ServerMessage::SpanFetchOk { enabled } => assert!(enabled),
            other => panic!("expected SpanFetchOk, got {:?}", other),
        }

        // FETCH → FetchResponseSpan；0x10 帧可被 parse_server 解回普通形态
        match handler.handle_message(addr, &fetch_msg("c1", 0)).await.unwrap().unwrap() {
            ServerMessage::FetchResponseSpan {
                topic,
                count,
                next_offset,
                spans,
                ..
            } => {
                assert_eq!((topic.as_str(), count as i64, next_offset), ("t", 5, 5));
                assert_eq!(spans.len(), 1);
                assert_eq!(spans[0].record_count, 5);
                // 客户端真实路径：编码-解析解回逐条
                let bin = crate::protocol::binfmt::encode_server(
                    &ServerMessage::FetchResponseSpan {
                        topic: topic.clone(),
                        partition: 0,
                        next_offset,
                        count,
                        spans: spans.clone(),
                    },
                    true,
                    false,
                )
                .unwrap();
                assert_eq!(bin[0], 0x10);
                match crate::protocol::binfmt::parse_server(&bin).unwrap() {
                    ServerMessage::FetchResponse { messages, .. } => {
                        assert_eq!(messages.len(), 5);
                        assert_eq!(messages[3].key.as_deref(), Some("k3"));
                    }
                    other => panic!("expected FetchResponse, got {:?}", other),
                }
            }
            other => panic!("expected FetchResponseSpan, got {:?}", other),
        }

        // 超水位空拉：count=0 + next_offset 语义保持
        let mut beyond = fetch_msg("c1", 0);
        if let ClientMessage::Fetch { offset, .. } = &mut beyond {
            *offset = 99;
        }
        match handler.handle_message(addr, &beyond).await.unwrap().unwrap() {
            ServerMessage::FetchResponseSpan { count, next_offset, .. } => {
                assert_eq!(count, 0);
                assert_eq!(next_offset, 99);
            }
            other => panic!("expected FetchResponseSpan, got {:?}", other),
        }

        // enable=false → 回退逐条
        match handler
            .handle_message(addr, &ClientMessage::SpanFetch { enable: false })
            .await
            .unwrap()
            .unwrap()
        {
            ServerMessage::SpanFetchOk { enabled } => assert!(!enabled),
            other => panic!("expected SpanFetchOk, got {:?}", other),
        }
        match handler.handle_message(addr, &fetch_msg("c1", 0)).await.unwrap().unwrap() {
            ServerMessage::FetchResponse { .. } => {}
            other => panic!("expected FetchResponse, got {:?}", other),
        }

        // 重新开启后断开连接 → 会话清理，回退逐条
        handler
            .handle_message(addr, &ClientMessage::SpanFetch { enable: true })
            .await
            .unwrap();
        handler.on_disconnect(addr).await;
        match handler.handle_message(addr, &fetch_msg("c1", 0)).await.unwrap().unwrap() {
            ServerMessage::FetchResponse { .. } => {}
            other => panic!("expected FetchResponse after disconnect, got {:?}", other),
        }
    }

    fn dlq_msg(topic: &str, partition: i32, offset: i64) -> ClientMessage {
        ClientMessage::Dlq {
            topic: topic.to_string(),
            partition,
            offset,
            group: "g".to_string(),
            reason: "poison".to_string(),
            retry_count: 3,
            acks: 1,
        }
    }

    /// DLQ（v0.6.3）：服务端搬运 + 信封字段 + 错误分支
    #[tokio::test]
    async fn dlq_moves_message_with_envelope() {
        let (handler, _dir) = make_handler().await;
        // 三条消息到 t[1]，取 offset 1 做死信
        for i in 0..3 {
            handler
                .handle_message(
                    "127.0.0.1:9",
                    &ClientMessage::Produce {
                        acks: 1,
                        topic: "t".to_string(),
                        partition: 1,
                        key: Some(format!("k{}", i)),
                        value: crate::protocol::raw_json(&serde_json::json!({"i": i})),
                    },
                )
                .await
                .unwrap();
        }

        let resp = handler
            .handle_message("127.0.0.1:1", &dlq_msg("t", 1, 1))
            .await
            .unwrap()
            .unwrap();
        match resp {
            ServerMessage::DlqAck {
                dlq_topic,
                partition,
                offset,
                status,
            } => {
                assert_eq!(dlq_topic, "t.dlq");
                assert_eq!(partition, 1); // 与原消息同分区号
                assert_eq!(offset, 0);
                assert_eq!(status, crate::protocol::Status::Ok);
            }
            other => panic!("expected DlqAck, got {:?}", other),
        }

        // 信封内容：从死信 topic 读回验证
        let msgs = handler.log_store.fetch("t.dlq", 1, 0, 4096).unwrap();
        assert_eq!(msgs.len(), 1);
        assert_eq!(msgs[0].key.as_deref(), Some("k1")); // key 保留
        let env: serde_json::Value = serde_json::from_str(msgs[0].value.get()).unwrap();
        assert_eq!(env["original_topic"], "t");
        assert_eq!(env["original_partition"], 1);
        assert_eq!(env["original_offset"], 1);
        assert_eq!(env["group"], "g");
        assert_eq!(env["retry_count"], 3);
        assert_eq!(env["reason"], "poison");
        assert_eq!(env["value"]["i"], 1); // 原始 value 原样内嵌
        assert!(env["dlq_timestamp"].is_i64());
    }

    #[tokio::test]
    async fn dlq_error_branches() {
        let (handler, _dir) = make_handler().await;
        handler
            .handle_message(
                "127.0.0.1:9",
                &ClientMessage::Produce {
                    acks: 1,
                    topic: "t".to_string(),
                    partition: 0,
                    key: None,
                    value: crate::protocol::raw_json(&serde_json::json!({})),
                },
            )
            .await
            .unwrap();

        // offset 未写入 → 1003
        match handler
            .handle_message("127.0.0.1:1", &dlq_msg("t", 0, 99))
            .await
            .unwrap()
            .unwrap()
        {
            ServerMessage::Error { code, .. } => assert_eq!(code, ErrorCode::INVALID_OFFSET.0),
            other => panic!("expected 1003, got {:?}", other),
        }
        // topic 不存在 → 1001
        match handler
            .handle_message("127.0.0.1:1", &dlq_msg("nope", 0, 0))
            .await
            .unwrap()
            .unwrap()
        {
            ServerMessage::Error { code, .. } => assert_eq!(code, ErrorCode::TOPIC_NOT_FOUND.0),
            other => panic!("expected 1001, got {:?}", other),
        }
        // 分区越界 → 1002
        match handler
            .handle_message("127.0.0.1:1", &dlq_msg("t", 5, 0))
            .await
            .unwrap()
            .unwrap()
        {
            ServerMessage::Error { code, .. } => assert_eq!(code, ErrorCode::PARTITION_NOT_FOUND.0),
            other => panic!("expected 1002, got {:?}", other),
        }
        // 非法 acks → 1007
        match handler
            .handle_message(
                "127.0.0.1:1",
                &ClientMessage::Dlq {
                    topic: "t".to_string(),
                    partition: 0,
                    offset: 0,
                    group: "g".to_string(),
                    reason: String::new(),
                    retry_count: 0,
                    acks: 7,
                },
            )
            .await
            .unwrap()
            .unwrap()
        {
            ServerMessage::Error { code, .. } => assert_eq!(code, ErrorCode::PROTOCOL_ERROR.0),
            other => panic!("expected 1007, got {:?}", other),
        }
    }

    #[tokio::test]
    async fn fetch_owner_gets_response_not_error() {
        let (handler, _dir) = make_handler().await;
        connect(&handler, "c1").await;

        let resp = handler
            .handle_message("127.0.0.1:1", &fetch_msg("c1", 0))
            .await
            .unwrap()
            .unwrap();
        match resp {
            ServerMessage::FetchResponse { messages, .. } => assert!(messages.is_empty()),
            other => panic!("expected FetchResponse, got {:?}", other),
        }
    }

    #[tokio::test]
    async fn fetch_long_poll_wakes_on_produce() {
        // v0.6 长轮询：wait_ms 内有新写入立即唤醒返回；超时则空返回
        let (handler, _dir) = make_handler().await;
        let handler = Arc::new(handler);
        connect(&handler, "c1").await;

        // 后台 200ms 后写入一条——挂起的 FETCH 应被唤醒并拿到这条消息
        let h = handler.clone();
        let producer = tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
            h.handle_message(
                "127.0.0.1:9",
                &ClientMessage::Produce {
                    acks: 1,
                    topic: "t".to_string(),
                    partition: 0,
                    key: None,
                    value: crate::protocol::raw_json(&serde_json::json!({"wake": 1})),
                },
            )
            .await
            .unwrap();
        });

        let started = std::time::Instant::now();
        let resp = handler
            .handle_message(
                "127.0.0.1:1",
                &ClientMessage::Fetch {
                    topic: "t".to_string(),
                    partition: 0,
                    offset: 0,
                    max_bytes: 4096,
                    group: "g".to_string(),
                    client_id: "c1".to_string(),
                    wait_ms: 5000,
                },
            )
            .await
            .unwrap()
            .unwrap();
        let elapsed = started.elapsed();
        producer.await.unwrap();

        match resp {
            ServerMessage::FetchResponse {
                messages,
                next_offset,
                ..
            } => {
                assert_eq!(messages.len(), 1, "长轮询应被写入唤醒并拿到消息");
                assert_eq!(next_offset, 1);
            }
            other => panic!("expected FetchResponse, got {:?}", other),
        }
        // 唤醒耗时 ~200ms（远小于 wait_ms 5s）：证明是被唤醒而非等超时
        assert!(
            elapsed >= std::time::Duration::from_millis(150),
            "不应在写入前返回"
        );
        assert!(
            elapsed < std::time::Duration::from_millis(2000),
            "应被唤醒而非等满 5s"
        );

        // 超时路径：无人写入，wait_ms 到点空返回
        let started = std::time::Instant::now();
        let resp = handler
            .handle_message(
                "127.0.0.1:1",
                &ClientMessage::Fetch {
                    topic: "t".to_string(),
                    partition: 0,
                    offset: 1, // 已消费完
                    max_bytes: 4096,
                    group: "g".to_string(),
                    client_id: "c1".to_string(),
                    wait_ms: 120,
                },
            )
            .await
            .unwrap()
            .unwrap();
        let elapsed = started.elapsed();
        match resp {
            ServerMessage::FetchResponse {
                messages,
                next_offset,
                ..
            } => {
                assert!(messages.is_empty());
                assert_eq!(next_offset, 1);
            }
            other => panic!("expected empty FetchResponse, got {:?}", other),
        }
        assert!(
            elapsed >= std::time::Duration::from_millis(100),
            "应等待至超时"
        );
        assert!(
            elapsed < std::time::Duration::from_millis(2000),
            "不应远超 wait_ms"
        );
    }

    #[tokio::test]
    async fn auth_gate_blocks_and_permits() {
        // v0.6 认证/鉴权：未认证 1012（连接保持）→ 认证成功放行 → 规则外 1014
        let dir = tempdir().unwrap();
        let log_store =
            LogStore::new(dir.path().to_str().unwrap(), 1024 * 1024, false, 1000).unwrap();
        log_store.create_topic("orders-1", 1).unwrap();
        log_store.create_topic("payments", 1).unwrap();
        let offset_store = OffsetStore::new(dir.path().join("offsets").to_str().unwrap()).unwrap();
        let handler = MessageHandler {
            log_store: Arc::new(log_store),
            offset_store: Arc::new(tokio::sync::Mutex::new(offset_store)),
            connection_tracker: Arc::new(ConnectionTracker::new()),
            consumer_group_manager: Arc::new(ConsumerGroupManager::new(60_000)),
            auth_service: std::sync::Arc::new(
                crate::auth::AuthService::new(&crate::config::AuthConfig {
                    enabled: true,
                    tokens: vec![crate::config::TokenConfig {
                        token: "secret".into(),
                        principal: "cdc-producer".into(),
                        allow: vec!["write:topic:orders-*".into(), "read:all:*".into()],
                    }],
                })
                .unwrap(),
            ),
            disk_guard: Arc::new(crate::disk_guard::DiskGuard::new(
                dir.path().to_str().unwrap(),
                0,
            )),
            metrics: Arc::new(crate::metrics::Metrics::new()),
            compact_delete_retention_ms: 86_400_000,
            cluster: Arc::new(crate::cluster::ClusterState::load(
                dir.path().to_str().unwrap(),
                false,
                "default",
            )),
            quota: Arc::new(crate::quota::QuotaManager::new(None)),
            repl_cfg: None,
            dr_standbys: Vec::new(),
            advertise_addr: "127.0.0.1:0".to_string(),
            span_sessions: std::sync::Mutex::new(std::collections::HashSet::new()),
        };

        // 未认证 produce → 1012
        let resp = handler
            .handle_message(
                "c1",
                &ClientMessage::Produce {
                    acks: 1,
                    topic: "orders-1".into(),
                    partition: 0,
                    key: None,
                    value: crate::protocol::raw_json(&serde_json::json!({})),
                },
            )
            .await
            .unwrap()
            .unwrap();
        match &resp {
            ServerMessage::Error { code, .. } => assert_eq!(*code, ErrorCode::AUTH_REQUIRED.0),
            other => panic!("expected 1012, got {:?}", other),
        }

        // 错 token AUTH → 1013
        let resp = handler
            .handle_message(
                "c1",
                &ClientMessage::Auth {
                    token: "wrong".into(),
                },
            )
            .await
            .unwrap()
            .unwrap();
        match &resp {
            ServerMessage::Error { code, .. } => assert_eq!(*code, ErrorCode::AUTH_FAILED.0),
            other => panic!("expected 1013, got {:?}", other),
        }

        // 正确 token → AuthOk；此后规则内 produce 放行
        let resp = handler
            .handle_message(
                "c1",
                &ClientMessage::Auth {
                    token: "secret".into(),
                },
            )
            .await
            .unwrap()
            .unwrap();
        assert!(
            matches!(resp, ServerMessage::AuthOk { .. }),
            "expected AuthOk, got {:?}",
            resp
        );

        let resp = handler
            .handle_message(
                "c1",
                &ClientMessage::Produce {
                    acks: 1,
                    topic: "orders-1".into(),
                    partition: 0,
                    key: None,
                    value: crate::protocol::raw_json(&serde_json::json!({"ok": 1})),
                },
            )
            .await
            .unwrap()
            .unwrap();
        assert!(
            matches!(resp, ServerMessage::ProduceAck { .. }),
            "expected ProduceAck, got {:?}",
            resp
        );

        // 规则外 topic → 1014（payments 已在建 handler 前创建）
        let resp = handler
            .handle_message(
                "c1",
                &ClientMessage::Produce {
                    acks: 1,
                    topic: "payments".into(),
                    partition: 0,
                    key: None,
                    value: crate::protocol::raw_json(&serde_json::json!({})),
                },
            )
            .await
            .unwrap()
            .unwrap();
        match &resp {
            ServerMessage::Error { code, .. } => assert_eq!(*code, ErrorCode::FORBIDDEN.0),
            other => panic!("expected 1014, got {:?}", other),
        }

        // on_disconnect 注销后回到未认证
        use crate::server::ConnectionHandler;
        handler.on_disconnect("c1").await;
        let resp = handler
            .handle_message(
                "c1",
                &ClientMessage::Produce {
                    acks: 1,
                    topic: "orders-1".into(),
                    partition: 0,
                    key: None,
                    value: crate::protocol::raw_json(&serde_json::json!({})),
                },
            )
            .await
            .unwrap()
            .unwrap();
        match &resp {
            ServerMessage::Error { code, .. } => assert_eq!(*code, ErrorCode::AUTH_REQUIRED.0),
            other => panic!("expected 1012 after logout, got {:?}", other),
        }
    }

    #[tokio::test]
    async fn commit_rejects_unregistered_client_and_negative_offset() {
        // 回归：非组内成员/负 offset 的提交必须被拒绝
        let (handler, _dir) = make_handler().await;
        connect(&handler, "c1").await;

        // 未注册客户端 → 1004
        let resp = handler
            .handle_message(
                "127.0.0.1:1",
                &ClientMessage::Commit {
                    topic: "t".to_string(),
                    partition: 0,
                    group: "g".to_string(),
                    client_id: "stranger".to_string(),
                    offset: 5,
                },
            )
            .await
            .unwrap()
            .unwrap();
        match resp {
            ServerMessage::Error { code, .. } => {
                assert_eq!(code, ErrorCode::CLIENT_NOT_REGISTERED.0)
            }
            other => panic!("expected error 1004, got {:?}", other),
        }

        // 注册成员但 offset 为负 → 1003
        let resp = handler
            .handle_message(
                "127.0.0.1:1",
                &ClientMessage::Commit {
                    topic: "t".to_string(),
                    partition: 0,
                    group: "g".to_string(),
                    client_id: "c1".to_string(),
                    offset: -1,
                },
            )
            .await
            .unwrap()
            .unwrap();
        match resp {
            ServerMessage::Error { code, .. } => assert_eq!(code, ErrorCode::INVALID_OFFSET.0),
            other => panic!("expected error 1003, got {:?}", other),
        }

        // 正常成员合法 offset → CommitAck，且 offset 落盘
        let resp = handler
            .handle_message(
                "127.0.0.1:1",
                &ClientMessage::Commit {
                    topic: "t".to_string(),
                    partition: 0,
                    group: "g".to_string(),
                    client_id: "c1".to_string(),
                    offset: 7,
                },
            )
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(resp, ServerMessage::CommitAck { .. }));

        let offsets = handler
            .offset_store
            .lock()
            .await
            .get_group_offsets("t", "g")
            .unwrap();
        assert!(offsets.contains(&(0, 7)));
    }

    #[tokio::test]
    async fn produce_rejects_invalid_names_and_out_of_range_partition() {
        // 回归：路径穿越/非法字符的 topic 名必须被拒绝
        for bad in ["../evil", "a/b", "a\\b", "", "a b", "组"] {
            let (handler, _dir) = make_handler().await;
            let resp = handler
                .handle_message(
                    "127.0.0.1:1",
                    &ClientMessage::Produce {
                        acks: 1,
                        topic: bad.to_string(),
                        partition: 0,
                        key: None,
                        value: crate::protocol::raw_json(&serde_json::json!({})),
                    },
                )
                .await
                .unwrap()
                .unwrap();
            match resp {
                ServerMessage::Error { code, .. } => {
                    assert_eq!(
                        code,
                        ErrorCode::INVALID_NAME.0,
                        "name {:?} must be rejected",
                        bad
                    )
                }
                other => panic!("expected error 1011 for {:?}, got {:?}", bad, other),
            }
        }

        // 回归：越界/负数 partition 不得隐式创建分区目录
        let (handler, dir) = make_handler().await; // topic "t" 有 2 个分区
        for bad_partition in [-1, 2, 99] {
            let resp = handler
                .handle_message(
                    "127.0.0.1:1",
                    &ClientMessage::Produce {
                        acks: 1,
                        topic: "t".to_string(),
                        partition: bad_partition,
                        key: None,
                        value: crate::protocol::raw_json(&serde_json::json!({})),
                    },
                )
                .await
                .unwrap()
                .unwrap();
            match resp {
                ServerMessage::Error { code, .. } => {
                    assert_eq!(code, ErrorCode::PARTITION_NOT_FOUND.0)
                }
                other => panic!(
                    "expected error 1002 for partition {}, got {:?}",
                    bad_partition, other
                ),
            }
        }

        // 磁盘上不得出现越界分区目录
        let topic_dir = dir.path().join("topics").join("t");
        let partitions: Vec<String> = std::fs::read_dir(&topic_dir)
            .unwrap()
            .filter_map(|e| e.ok())
            .map(|e| e.file_name().to_string_lossy().to_string())
            .collect();
        assert_eq!(partitions, vec!["0", "1"], "no implicit partition dirs");
    }

    #[tokio::test]
    async fn create_topic_validates_name_and_partition_count() {
        let (handler, _dir) = make_handler().await;

        // 非法名字 → 1011
        let resp = handler
            .handle_message(
                "127.0.0.1:1",
                &ClientMessage::CreateTopic {
                    topic: "../evil".to_string(),
                    partitions: 1,
                    compact: false,
                },
            )
            .await
            .unwrap()
            .unwrap();
        match resp {
            ServerMessage::Error { code, .. } => assert_eq!(code, ErrorCode::INVALID_NAME.0),
            other => panic!("expected error 1011, got {:?}", other),
        }

        // 非法分区数 → 1007
        for bad in [0, -1, 2000] {
            let resp = handler
                .handle_message(
                    "127.0.0.1:1",
                    &ClientMessage::CreateTopic {
                        topic: "ok-topic".to_string(),
                        partitions: bad,
                        compact: false,
                    },
                )
                .await
                .unwrap()
                .unwrap();
            match resp {
                ServerMessage::Error { code, .. } => assert_eq!(code, ErrorCode::PROTOCOL_ERROR.0),
                other => panic!(
                    "expected error 1007 for partitions={}, got {:?}",
                    bad, other
                ),
            }
        }
    }
}
