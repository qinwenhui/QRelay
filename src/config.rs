//! QRelay 配置管理
//!
//! 配置通过 YAML 文件加载，共 8 个顶层段（标 * 的字段必填，其余有缺省值）：
//! - `server`: 监听（bind_address*、max_connections*、max_request_bytes）+ 可选 TLS 双监听（tls.*）
//! - `storage`: 存储（data_dir*、segment_size*，其余 flush/水位/压实有缺省）
//! - `retention`: 保留策略（max_age_ms / max_bytes，缺省 7 天 / 10GB）
//! - `log`: 日志级别（level，缺省 "info"；启动时 RUST_LOG 环境变量优先）
//! - `auth`: 认证 + ACL（enabled 缺省 false；tokens[].token*/principal*/allow）
//! - `metrics`: 指标导出（**顶层段**，不是 server 子段；不配置 = 不启用）
//! - `replication`: 灾备复制（配置后本节点为 standby）
//! - `quotas`: 流量配额（principal×方向令牌桶；不配置 = 不启用）
//!
//! v0.9.1 起加载路径提供两层防护（`load_and_scan`）：
//! - **未知字段 warning**：双重解析（serde_yaml::Value 对照已知字段树）列出
//!   拼写错误，不拒绝加载（保持向前兼容——新版本字段在老二进制上只是告警）；
//! - **`validate()` 基础校验**：地址可解析、数值在合理范围、TLS 证书文件
//!   存在，全部问题一次性报出。
//!
//! 热生效（SIGHUP，Unix）：仅 `log.level` 与 `auth.tokens` 两处；其余段
//! 需重启（见 runtime 的 reload_config 与 docs/03 §2.4）。

use serde::Deserialize;
use std::fs;
use std::net::ToSocketAddrs;
use std::path::Path;

/// 服务器配置
#[derive(Debug, Clone, Deserialize)]
pub struct ServerConfig {
    pub bind_address: String,
    pub max_connections: usize,
    /// 单请求帧上限（字节，缺省 64MB = 协议绝对上限，行为与历史版本一致）。
    ///
    /// 小内存部署的内存护栏：服务端为每条连接最多缓冲"一帧"数据，
    /// 最坏在途内存 ≈ max_connections × max_request_bytes × 少数几份拷贝
    /// （解码缓冲 + 存储编码缓冲）。嵌入式建议按可用内存反推
    /// （如 34MB 板、16 连接 → 256KB）。超限帧回 1007 并关闭连接，
    /// 客户端应改小批量。0 与 >64MB 无效（validate() 拦截）。
    #[serde(default = "default_max_request_bytes")]
    pub max_request_bytes: u64,
    /// TLS 监听（可选，v0.6）：配置后额外监听一个 TLS 端口；
    /// `bind_address` 明文端口不受影响（可按需只留 TLS）
    #[serde(default)]
    pub tls: Option<TlsConfig>,
}

fn default_max_request_bytes() -> u64 {
    64 * 1024 * 1024
}

/// TLS 配置（PEM 格式证书/私钥）
#[derive(Debug, Clone, Deserialize)]
pub struct TlsConfig {
    pub bind_address: String,
    pub cert_file: String,
    pub key_file: String,
}

/// 存储配置
#[derive(Debug, Clone, Deserialize)]
pub struct StorageConfig {
    pub data_dir: String,
    pub segment_size: u64,
    #[serde(default)]
    pub sync_write: bool,
    /// 索引间隔：每多少条消息创建一个索引 slot
    #[serde(default = "default_index_interval")]
    pub index_interval: u64,
    /// 后台周期 flush 间隔（毫秒）；0 表示禁用周期 flush
    ///
    /// sync_write=false 时，写入仅进 OS page cache；周期 flush 保证断电丢失窗口
    /// 至多为一个 flush 周期的数据。关停时无论该值如何都会执行最终 flush。
    #[serde(default = "default_flush_interval_ms")]
    pub flush_interval_ms: u64,
    /// 磁盘水位（v0.6）：数据盘使用率超过该百分比后拒绝新写入（读取不受
    /// 影响），防止写满盘导致 segment/offset 文件损坏。0 = 不限制。
    #[serde(default = "default_disk_watermark_percent")]
    pub disk_watermark_percent: u64,
    /// 后台自动压实检查间隔（秒，v0.8）：每隔该时长对全部启用压实的
    /// topic（创建时 compact: true）执行一轮压实。0 = 关闭自动压实
    /// （只留手动 CompactTopic 消息触发），缺省 0。
    #[serde(default)]
    pub compact_interval_secs: u64,
    /// 墓碑（key 非空、value 空/JSON null 的删除标记）保留期（毫秒，v0.8）：
    /// 最新版墓碑超过该时长后，在压实时删除（此前保留——消费端有机会读到
    /// 删除事件；之后 key 缺席即等价删除态）。缺省 24 小时。
    #[serde(default = "default_compact_delete_retention_ms")]
    pub compact_delete_retention_ms: u64,
}

fn default_disk_watermark_percent() -> u64 {
    90
}

fn default_index_interval() -> u64 {
    1000
}

fn default_flush_interval_ms() -> u64 {
    1000
}

fn default_compact_delete_retention_ms() -> u64 {
    86_400_000
}

/// 保留策略配置
#[derive(Debug, Clone, Deserialize)]
pub struct RetentionConfig {
    #[serde(default = "default_max_age_ms")]
    pub max_age_ms: u64,
    #[serde(default = "default_max_bytes")]
    pub max_bytes: u64,
}

impl Default for RetentionConfig {
    fn default() -> Self {
        Self {
            max_age_ms: default_max_age_ms(),
            max_bytes: default_max_bytes(),
        }
    }
}

fn default_max_age_ms() -> u64 {
    604800000 // 7天
}

fn default_max_bytes() -> u64 {
    10737418240 // 10GB
}

/// 日志配置
#[derive(Debug, Clone, Deserialize)]
pub struct LogConfig {
    #[serde(default = "default_log_level")]
    pub level: String,
}

impl Default for LogConfig {
    fn default() -> Self {
        Self {
            level: default_log_level(),
        }
    }
}

fn default_log_level() -> String {
    "info".to_string()
}

/// 认证配置（v0.6）。`enabled: false`（默认）时零开销、全部放行——
/// 既有部署升级无感；`enabled: true` 后所有连接必须先发 AUTH。
#[derive(Debug, Clone, Default, Deserialize)]
pub struct AuthConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default)]
    pub tokens: Vec<TokenConfig>,
}

/// 一份 token 凭据：token → 身份 + 允许规则列表
#[derive(Debug, Clone, Deserialize)]
pub struct TokenConfig {
    pub token: String,
    /// 身份名（出现在日志与 AuthOk 应答中）
    pub principal: String,
    /// 允许规则，格式 "op:resource:pattern"，如：
    /// - "write:topic:orders-*"   写 orders- 前缀的 topic
    /// - "read:topic:*"           读任意 topic
    /// - "read:group:flink-cg"    使用消费组 flink-cg（FETCH/Connect/心跳）
    /// - "write:group:flink-cg"   提交 flink-cg 的消费进度（Commit）
    /// - "admin:cluster:*"        管理操作（ListTopics/ListGroups）
    /// op ∈ read|write|admin|all；resource ∈ topic|group|cluster|all；
    /// pattern 支持整串 `*` 或前缀通配 `prefix*`
    #[serde(default)]
    pub allow: Vec<String>,
}

/// 指标导出配置（v0.6.1，可选）：配置后启动 Prometheus exposition
/// （极简 HTTP，GET /metrics，text format 0.0.4）。不配置 = 完全不启用。
#[derive(Debug, Clone, Deserialize)]
pub struct MetricsConfig {
    pub bind_address: String,
}

/// 灾备复制配置（v0.7.0，可选）：配置后本节点作为 **standby** 运行，
/// 内置复制任务以普通消费者身份从 primary 拉取全量日志按原始 offset
/// 落盘。不配置 = 独立单机模式（行为与 v0.6 完全一致）。
///
/// **提升（failover）**：
/// - 人工（v0.7 语义）：删除本段并重启，节点即成为独立主；
/// - 自动（v0.9）：`failover: auto` 后 primary 不可达超过
///   `failover_timeout_secs` 且滞后不超阈值，standby 自动提升
///   （term+1 持久化到 cluster.meta，并尝试 fence 老主）。
/// 老主恢复后禁止直接回接——必须清空数据目录重新复制（防日志分叉）。
#[derive(Debug, Clone, Deserialize)]
pub struct ReplicationConfig {
    /// primary 地址（host:port，明文端口或 TLS 端口）
    pub primary_address: String,
    /// 认证 token（primary 启用认证时必填；需要 read:topic:* +
    /// read/write:group:__replicator + admin:cluster:* 权限）
    #[serde(default)]
    pub token: Option<String>,
    /// 集群标识（v0.9）：自动仲裁的 Demote/Promote 消息校验用，
    /// 主备两侧须一致；缺省 "default"
    #[serde(default = "default_cluster_id")]
    pub cluster_id: String,
    /// 拉空后的轮询间隔（毫秒）：追平后每轮 FETCH 空转的节奏
    #[serde(default = "default_poll_interval_ms")]
    pub poll_interval_ms: u64,
    /// topic 发现场间隔（毫秒）：LIST_TOPICS 发现新 topic / 分区扩容
    #[serde(default = "default_discover_interval_ms")]
    pub discover_interval_ms: u64,
    /// 消费组位点同步间隔（毫秒）：primary 组位点 → clamp 到本地水位 → 本地落盘
    #[serde(default = "default_offsets_interval_ms")]
    pub offsets_interval_ms: u64,
    /// 单次 FETCH 的 max_bytes（字节）
    #[serde(default = "default_fetch_max_bytes")]
    pub fetch_max_bytes: i32,
    /// 提升模式（v0.9）：manual（缺省，v0.7 语义不变）/ auto（自动仲裁）
    #[serde(default)]
    pub failover: FailoverMode,
    /// 自动提升判定时长（秒）：primary 连续不可达超过该值才允许提升
    /// （v0.9，failover: auto 时生效；须大于网络抖动容忍值）
    #[serde(default = "default_failover_timeout_secs")]
    pub failover_timeout_secs: u64,
    /// 自动提升允许的最大复制滞后（条）：提升瞬间若滞后超过该值则拒绝
    /// 自动提升（数据丢失护栏，人工介入）；0 = 不设限
    #[serde(default = "default_failover_max_lag_msgs")]
    pub failover_max_lag_msgs: u64,
}

/// 提升模式（v0.9 自动仲裁）
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum FailoverMode {
    /// 人工提升（缺省）：删 replication 段重启（v0.7 语义）
    #[default]
    Manual,
    /// 自动仲裁：primary 超时 + 滞后护栏通过 → 自动提升并尝试 fence 老主
    Auto,
}

fn default_cluster_id() -> String {
    "default".to_string()
}

fn default_failover_timeout_secs() -> u64 {
    30
}

fn default_failover_max_lag_msgs() -> u64 {
    1_000_000
}

fn default_poll_interval_ms() -> u64 {
    100
}

fn default_discover_interval_ms() -> u64 {
    2000
}

fn default_offsets_interval_ms() -> u64 {
    5000
}

fn default_fetch_max_bytes() -> i32 {
    4 * 1024 * 1024
}

/// 灾备成员声明（可选）：本节点是主备复制中的**主**（被 standby 拉取的一侧）时配置。
///
/// pull 复制里主节点不需要 `replication` 段，服务端此前无从区分"灾备主节点"与
/// "独立单机"——任何客户端发一条 Demote 都能把节点变成只读且跨重启保持（未启用
/// 认证时也不例外）。现在只有声明过的主备成员才接受围栏：
/// - 配置了 `replication`（本节点是 standby，或由 standby 提升而来）；或
/// - 配置了本段的 `standbys`（本节点是主）。
///
/// 两者都没有 = 独立单机，不属于任何主备关系，拒绝一切 Demote。
#[derive(Debug, Clone, Deserialize)]
pub struct DrConfig {
    /// 本节点的 standby 地址列表：IP 或 IP:端口（只比对 IP，不支持主机名）。
    /// 配置后只有列表内地址发起的围栏（Demote）会被接受；为空 = 不限来源
    /// （只建议在启用认证时留空——ACL `admin:cluster:*` 已经限制了谁能围栏）
    #[serde(default)]
    pub standbys: Vec<String>,
    /// 集群标识：须与 standby 的 `replication.cluster_id` 一致；缺省 "default"
    #[serde(default = "default_cluster_id")]
    pub cluster_id: String,
}

impl Default for DrConfig {
    fn default() -> Self {
        DrConfig {
            standbys: Vec::new(),
            cluster_id: default_cluster_id(),
        }
    }
}

impl DrConfig {
    /// `standbys` 解析出的 IP 列表（无法解析的条目由 `validate()` 在启动时报错，
    /// 这里跳过——直接构造 handler 的测试路径不经过校验，不能 panic）
    pub fn standby_ips(&self) -> Vec<std::net::IpAddr> {
        self.standbys.iter().filter_map(|s| parse_host_ip(s)).collect()
    }
}

/// IPv4 映射的 IPv6 地址归一成 IPv4（双栈监听上，回环对端可能显示为 ::ffff:127.0.0.1）
pub(crate) fn canonical_ip(ip: std::net::IpAddr) -> std::net::IpAddr {
    match ip {
        std::net::IpAddr::V6(v6) => v6
            .to_ipv4_mapped()
            .map_or(std::net::IpAddr::V6(v6), std::net::IpAddr::V4),
        v4 => v4,
    }
}

/// 解析 `dr.standbys` 的一条：接受 `10.0.0.13`、`10.0.0.13:15367`、`::1`、
/// `[::1]:15367`，只取 IP。不接受主机名——来源校验比对的是 TCP 对端地址，
/// 解析主机名会引入 DNS 依赖与被解析结果欺骗的可能
pub(crate) fn parse_host_ip(entry: &str) -> Option<std::net::IpAddr> {
    let e = entry.trim();
    if let Ok(ip) = e.parse::<std::net::IpAddr>() {
        return Some(canonical_ip(ip));
    }
    e.parse::<std::net::SocketAddr>().ok().map(|s| canonical_ip(s.ip()))
}

/// 配额配置（v0.9，可选）：按 principal 的生产/消费字节速率限制。
/// 不配置 = 完全不启用（热路径零开销）。
///
/// 令牌桶按 `速率 × 5 秒` 的容量允许突发，耗尽后新请求立即返回 1017
/// （客户端按需退避重试）。身份未认证（auth 未启用）时全部流量按
/// `default` 限额合并计算；`__replicator` 的复制拉取走服务端内部
/// 存储路径，不受配额影响（主侧复制吞吐请用独立 token + 高限额）。
#[derive(Debug, Clone, Default, Deserialize)]
pub struct QuotasConfig {
    /// 未命中 `principals` 的身份使用的限额（不配置 = 不限）
    #[serde(default)]
    pub default: Option<PrincipalQuota>,
    /// 按身份名（auth token 的 principal）覆盖限额
    #[serde(default)]
    pub principals: std::collections::HashMap<String, PrincipalQuota>,
}

/// 单身份限额（维度独立：只配生产不影响消费）
#[derive(Debug, Clone, Default, Deserialize)]
pub struct PrincipalQuota {
    /// 生产方向字节速率（字节/秒，按请求内 key+value 字节计）
    #[serde(default)]
    pub produce_bytes_per_sec: Option<u64>,
    /// 消费方向字节速率（字节/秒，按 FETCH 返回的 key+value 字节计）
    #[serde(default)]
    pub fetch_bytes_per_sec: Option<u64>,
}

/// QRelay 根配置
#[derive(Debug, Clone, Deserialize)]
pub struct Config {
    pub server: ServerConfig,
    pub storage: StorageConfig,
    #[serde(default)]
    pub retention: RetentionConfig,
    #[serde(default)]
    pub log: LogConfig,
    #[serde(default)]
    pub auth: AuthConfig,
    #[serde(default)]
    pub metrics: Option<MetricsConfig>,
    /// 灾备复制（v0.7.0）：配置后本节点作为 standby 从 primary 拉取复制
    #[serde(default)]
    pub replication: Option<ReplicationConfig>,
    /// 配额（v0.9）：按 principal 的生产/消费速率限制
    #[serde(default)]
    pub quotas: Option<QuotasConfig>,
    /// 灾备成员声明：本节点是主备复制中的主（被 standby 拉取的一侧）时，
    /// 用 `dr.standbys` 声明备节点——只有声明过的主备成员才接受围栏（Demote）
    #[serde(default)]
    pub dr: DrConfig,
}

impl Config {
    /// 从指定路径加载配置（不扫未知字段；测试与兼容路径用）
    pub fn load<P: AsRef<Path>>(path: P) -> anyhow::Result<Self> {
        Self::load_and_scan(path).map(|(config, _)| config)
    }

    /// 加载配置 + 扫描未知字段（v0.9.1）。
    ///
    /// 返回 (配置, 未知字段路径列表)——拼写错误的字段（如 `segment_szie`）
    /// 会被 serde 静默吞掉、以缺省值运行，这是最隐蔽的配置事故；这里双重
    /// 解析（先 serde_yaml::Value 对照已知字段树）把可疑字段列出来交给
    /// 调用方 warn。不拒绝加载：新版本的合法新字段在老二进制上也只应告警。
    pub fn load_and_scan<P: AsRef<Path>>(path: P) -> anyhow::Result<(Self, Vec<String>)> {
        let path = path.as_ref();
        if !path.exists() {
            anyhow::bail!("配置文件不存在: {:?}", path);
        }

        let content = fs::read_to_string(path)?;
        let unknown = unknown_field_paths(&content);
        let config: Config = serde_yaml::from_str(&content)?;
        Ok((config, unknown))
    }

    /// 基础校验（v0.9.1）：把启动必然失败的错误提前到配置期一次性报出。
    ///
    /// 返回 Err(问题列表)（聚合而非首个，一次改完）；地址校验用
    /// ToSocketAddrs（支持主机名/DNS，与 tokio bind 行为一致）。
    pub fn validate(&self) -> Result<(), Vec<String>> {
        let mut problems = Vec::new();

        let check_addr = |addr: &str, what: &str, out: &mut Vec<String>| {
            if addr.to_socket_addrs().is_err() {
                out.push(format!(
                    "{} '{}' 无法解析为地址（应为 host:port）",
                    what, addr
                ));
            }
        };

        check_addr(
            &self.server.bind_address,
            "server.bind_address",
            &mut problems,
        );
        // max_connections 为 0 = 不限制（bench 模板自 v0.3 起用 0）；
        // usize 类型无负值，故此处无非法取值，不检查
        let frame_abs_max = crate::protocol::codec::MAX_FRAME_LEN as u64;
        if self.server.max_request_bytes == 0 || self.server.max_request_bytes > frame_abs_max {
            problems.push(format!(
                "server.max_request_bytes = {} 无效（有效范围 1..={} 字节 = 64MB，\
                 缺省 64MB；小内存部署按 max_connections × max_request_bytes × ~3 估算最坏内存调小）",
                self.server.max_request_bytes, frame_abs_max
            ));
        }
        if let Some(tls) = &self.server.tls {
            check_addr(&tls.bind_address, "server.tls.bind_address", &mut problems);
            for (f, what) in [(&tls.cert_file, "cert_file"), (&tls.key_file, "key_file")] {
                if !Path::new(f).exists() {
                    problems.push(format!("server.tls.{} 文件不存在: {}", what, f));
                }
            }
        }

        if self.storage.segment_size < 1024 * 1024 {
            problems.push(format!(
                "storage.segment_size = {} 字节（小于 1MB；单位是字节，如 1073741824 = 1GB）",
                self.storage.segment_size
            ));
        }
        if self.storage.index_interval == 0 {
            problems.push("storage.index_interval 必须大于 0".to_string());
        }
        if self.storage.disk_watermark_percent > 100 {
            problems.push(format!(
                "storage.disk_watermark_percent = {} 超过 100（0 = 禁用）",
                self.storage.disk_watermark_percent
            ));
        }
        if self.log.level.trim().is_empty() {
            problems.push("log.level 不能为空".to_string());
        }

        if self.auth.enabled && self.auth.tokens.is_empty() {
            problems.push("auth.enabled=true 但 auth.tokens 为空（将拒绝所有连接）".to_string());
        }

        if let Some(m) = &self.metrics {
            check_addr(&m.bind_address, "metrics.bind_address", &mut problems);
        }

        if let Some(r) = &self.replication {
            check_addr(
                &r.primary_address,
                "replication.primary_address",
                &mut problems,
            );
            if r.poll_interval_ms == 0 || r.discover_interval_ms == 0 || r.offsets_interval_ms == 0
            {
                problems
                    .push("replication 的 poll/discover/offsets 间隔必须大于 0 毫秒".to_string());
            }
            if r.fetch_max_bytes <= 0 {
                problems.push("replication.fetch_max_bytes 必须大于 0".to_string());
            }
            if r.failover_timeout_secs == 0 {
                problems.push("replication.failover_timeout_secs 必须大于 0 秒".to_string());
            }
        }

        // 灾备成员声明：standbys 必须是字面 IP（或 IP:端口）——来源校验比对 TCP 对端
        // 地址，主机名解析不了就没有防护意义；拼错的条目在启动时一次报出
        for s in &self.dr.standbys {
            if parse_host_ip(s).is_none() {
                problems.push(format!(
                    "dr.standbys 中的 '{}' 不是合法 IP 地址（写 10.0.0.13 或 10.0.0.13:15367；不支持主机名）",
                    s
                ));
            }
        }
        if self.dr.cluster_id.trim().is_empty() {
            problems.push("dr.cluster_id 不能为空".to_string());
        }

        if let Some(q) = &self.quotas {
            let check_quota = |name: &str, p: &PrincipalQuota, out: &mut Vec<String>| {
                if p.produce_bytes_per_sec == Some(0) || p.fetch_bytes_per_sec == Some(0) {
                    out.push(format!(
                        "quotas 中 {} 的速率不能为 0（不限制请省略该维度）",
                        name
                    ));
                }
            };
            if let Some(d) = &q.default {
                check_quota("default", d, &mut problems);
            }
            for (name, p) in &q.principals {
                check_quota(&format!("principals.{}", name), p, &mut problems);
            }
        }

        if problems.is_empty() {
            Ok(())
        } else {
            Err(problems)
        }
    }
}

// -------------------------------------------------------------------------
// 未知字段扫描（v0.9.1）：已知字段树 + serde_yaml::Value 遍历
// -------------------------------------------------------------------------

/// 字段树节点（静态递归结构）
#[derive(Clone, Copy)]
enum Node {
    /// 标量字段（值不检查——类型错误由 serde 主解析路径报）
    Leaf,
    /// 固定 key 的子映射（如 server、server.tls）
    Map(&'static [(&'static str, Node)]),
    /// 任意 key 的映射，值结构固定（quotas.principals.<名字>）
    FreeMap(&'static [(&'static str, Node)]),
    /// 序列，元素是固定 key 的映射（auth.tokens）
    List(&'static [(&'static str, Node)]),
}

static TLS_FIELDS: &[(&str, Node)] = &[
    ("bind_address", Node::Leaf),
    ("cert_file", Node::Leaf),
    ("key_file", Node::Leaf),
];

static SERVER_FIELDS: &[(&str, Node)] = &[
    ("bind_address", Node::Leaf),
    ("max_connections", Node::Leaf),
    ("max_request_bytes", Node::Leaf),
    ("tls", Node::Map(TLS_FIELDS)),
];

static STORAGE_FIELDS: &[(&str, Node)] = &[
    ("data_dir", Node::Leaf),
    ("segment_size", Node::Leaf),
    ("sync_write", Node::Leaf),
    ("index_interval", Node::Leaf),
    ("flush_interval_ms", Node::Leaf),
    ("disk_watermark_percent", Node::Leaf),
    ("compact_interval_secs", Node::Leaf),
    ("compact_delete_retention_ms", Node::Leaf),
];

static RETENTION_FIELDS: &[(&str, Node)] = &[("max_age_ms", Node::Leaf), ("max_bytes", Node::Leaf)];

static LOG_FIELDS: &[(&str, Node)] = &[("level", Node::Leaf)];

static TOKEN_FIELDS: &[(&str, Node)] = &[
    ("token", Node::Leaf),
    ("principal", Node::Leaf),
    ("allow", Node::Leaf),
];

static AUTH_FIELDS: &[(&str, Node)] = &[
    ("enabled", Node::Leaf),
    ("tokens", Node::List(TOKEN_FIELDS)),
];

static METRICS_FIELDS: &[(&str, Node)] = &[("bind_address", Node::Leaf)];

static REPLICATION_FIELDS: &[(&str, Node)] = &[
    ("primary_address", Node::Leaf),
    ("token", Node::Leaf),
    ("cluster_id", Node::Leaf),
    ("poll_interval_ms", Node::Leaf),
    ("discover_interval_ms", Node::Leaf),
    ("offsets_interval_ms", Node::Leaf),
    ("fetch_max_bytes", Node::Leaf),
    ("failover", Node::Leaf),
    ("failover_timeout_secs", Node::Leaf),
    ("failover_max_lag_msgs", Node::Leaf),
];

static DR_FIELDS: &[(&str, Node)] = &[("standbys", Node::Leaf), ("cluster_id", Node::Leaf)];

static QUOTA_DIMENSIONS: &[(&str, Node)] = &[
    ("produce_bytes_per_sec", Node::Leaf),
    ("fetch_bytes_per_sec", Node::Leaf),
];

static QUOTAS_FIELDS: &[(&str, Node)] = &[
    ("default", Node::Map(QUOTA_DIMENSIONS)),
    ("principals", Node::FreeMap(QUOTA_DIMENSIONS)),
];

static TOP_FIELDS: &[(&str, Node)] = &[
    ("server", Node::Map(SERVER_FIELDS)),
    ("storage", Node::Map(STORAGE_FIELDS)),
    ("retention", Node::Map(RETENTION_FIELDS)),
    ("log", Node::Map(LOG_FIELDS)),
    ("auth", Node::Map(AUTH_FIELDS)),
    ("metrics", Node::Map(METRICS_FIELDS)),
    ("replication", Node::Map(REPLICATION_FIELDS)),
    ("quotas", Node::Map(QUOTAS_FIELDS)),
    ("dr", Node::Map(DR_FIELDS)),
];

/// 扫描 YAML 文本中的未知字段，返回路径列表（如 `storage.segment_szie`）。
/// YAML 本身解析失败时返回空（错误由主解析路径报，不重复）。
pub fn unknown_field_paths(content: &str) -> Vec<String> {
    let value: serde_yaml::Value = match serde_yaml::from_str(content) {
        Ok(v) => v,
        Err(_) => return Vec::new(),
    };
    let mut out = Vec::new();
    check_node(&value, "", Node::Map(TOP_FIELDS), &mut out);
    out
}

fn check_node(value: &serde_yaml::Value, path: &str, node: Node, out: &mut Vec<String>) {
    match node {
        Node::Leaf => {}
        Node::Map(known) => check_mapping(value, path, known, out),
        Node::FreeMap(known) => {
            // 任意 key 的映射：key 放行，值按固定结构检查
            let serde_yaml::Value::Mapping(m) = value else {
                return;
            };
            for (k, v) in m {
                let name = k.as_str().unwrap_or("<非字符串 key>");
                check_mapping(v, &child_path(path, name), known, out);
            }
        }
        Node::List(item) => {
            let serde_yaml::Value::Sequence(seq) = value else {
                return;
            };
            for (i, e) in seq.iter().enumerate() {
                let p = format!("{}[{}]", if path.is_empty() { "<root>" } else { path }, i);
                check_mapping(e, &p, item, out);
            }
        }
    }
}

fn check_mapping(
    value: &serde_yaml::Value,
    path: &str,
    known: &'static [(&'static str, Node)],
    out: &mut Vec<String>,
) {
    let serde_yaml::Value::Mapping(m) = value else {
        return;
    };
    for (k, v) in m {
        let Some(name) = k.as_str() else { continue };
        match known.iter().find(|(n, _)| *n == name) {
            Some((_, sub)) => check_node(v, &child_path(path, name), *sub, out),
            None => out.push(format!(
                "{}{}（不在已知配置字段中，检查拼写；详见 config-full-example.yaml）",
                if path.is_empty() {
                    String::new()
                } else {
                    format!("{}.", path)
                },
                name
            )),
        }
    }
}

fn child_path(path: &str, name: &str) -> String {
    if path.is_empty() {
        name.to_string()
    } else {
        format!("{}.{}", path, name)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_default_retention() {
        // 测试默认配置值
        let yaml = r#"
server:
  bind_address: "127.0.0.1:15367"
  max_connections: 100
storage:
  data_dir: "/tmp/qrelay"
  segment_size: 1024
"#;
        let config: Config = serde_yaml::from_str(yaml).unwrap();
        assert_eq!(config.retention.max_age_ms, 604800000);
        assert_eq!(config.retention.max_bytes, 10737418240);
        assert!(config.replication.is_none());
    }

    #[test]
    fn test_replication_config_defaults() {
        // v0.7.0：只写 primary_address，其余走缺省
        let yaml = r#"
server:
  bind_address: "127.0.0.1:15367"
  max_connections: 100
storage:
  data_dir: "/tmp/qrelay"
  segment_size: 1024
replication:
  primary_address: "10.0.0.14:15367"
"#;
        let config: Config = serde_yaml::from_str(yaml).unwrap();
        let repl = config.replication.expect("replication 段应被解析");
        assert_eq!(repl.primary_address, "10.0.0.14:15367");
        assert!(repl.token.is_none());
        assert_eq!(repl.poll_interval_ms, 100);
        assert_eq!(repl.discover_interval_ms, 2000);
        assert_eq!(repl.offsets_interval_ms, 5000);
        assert_eq!(repl.fetch_max_bytes, 4 * 1024 * 1024);
        // v0.9：failover 缺省 manual + 默认守卫值
        assert_eq!(repl.failover, FailoverMode::Manual);
        assert_eq!(repl.failover_timeout_secs, 30);
        assert_eq!(repl.failover_max_lag_msgs, 1_000_000);
        assert_eq!(repl.cluster_id, "default");
        assert!(config.quotas.is_none());
    }

    #[test]
    fn test_failover_auto_and_quotas_config() {
        // v0.9：自动仲裁 + 配额全字段解析
        let yaml = r#"
server:
  bind_address: "127.0.0.1:15367"
  max_connections: 100
storage:
  data_dir: "/tmp/qrelay"
  segment_size: 1024
replication:
  primary_address: "10.0.0.14:15367"
  cluster_id: "prod-a"
  failover: auto
  failover_timeout_secs: 15
  failover_max_lag_msgs: 5000
quotas:
  default:
    produce_bytes_per_sec: 10485760
  principals:
    cdc-producer:
      produce_bytes_per_sec: 104857600
      fetch_bytes_per_sec: 209715200
"#;
        let config: Config = serde_yaml::from_str(yaml).unwrap();
        let repl = config.replication.unwrap();
        assert_eq!(repl.failover, FailoverMode::Auto);
        assert_eq!(repl.failover_timeout_secs, 15);
        assert_eq!(repl.failover_max_lag_msgs, 5000);
        assert_eq!(repl.cluster_id, "prod-a");

        let quotas = config.quotas.expect("quotas 段应被解析");
        assert_eq!(
            quotas.default.unwrap().produce_bytes_per_sec,
            Some(10 * 1024 * 1024)
        );
        let p = quotas.principals.get("cdc-producer").unwrap();
        assert_eq!(p.produce_bytes_per_sec, Some(100 * 1024 * 1024));
        assert_eq!(p.fetch_bytes_per_sec, Some(200 * 1024 * 1024));
    }

    /// v0.9.1：全字段合法配置 → 零未知字段（字段树与真实 schema 同步的回归锁）
    #[test]
    fn test_unknown_fields_clean_on_full_config() {
        let yaml = r#"
server:
  bind_address: "127.0.0.1:15367"
  max_connections: 1024
  tls:
    bind_address: "0.0.0.0:15400"
    cert_file: "cert.pem"
    key_file: "key.pem"
storage:
  data_dir: "/tmp/qrelay"
  segment_size: 1073741824
  sync_write: false
  index_interval: 1000
  flush_interval_ms: 1000
  disk_watermark_percent: 90
  compact_interval_secs: 0
  compact_delete_retention_ms: 86400000
retention:
  max_age_ms: 604800000
  max_bytes: 10737418240
log:
  level: "info"
auth:
  enabled: true
  tokens:
    - token: "secret"
      principal: "cdc-producer"
      allow: ["write:topic:*"]
metrics:
  bind_address: "127.0.0.1:16369"
replication:
  primary_address: "10.0.0.14:15367"
  token: "repl-token"
  cluster_id: "prod-a"
  poll_interval_ms: 100
  discover_interval_ms: 2000
  offsets_interval_ms: 5000
  fetch_max_bytes: 4194304
  failover: auto
  failover_timeout_secs: 30
  failover_max_lag_msgs: 1000000
quotas:
  default:
    produce_bytes_per_sec: 10485760
  principals:
    cdc-producer:
      produce_bytes_per_sec: 104857600
      fetch_bytes_per_sec: 209715200
"#;
        assert_eq!(unknown_field_paths(yaml), Vec::<String>::new());
    }

    /// 灾备成员声明：缺省 = 不参与（独立单机）；standbys 接受 IP / IP:端口，主机名由
    /// validate() 报错；dr 段的字段在已知字段树里（不触发未知字段告警）
    #[test]
    fn test_dr_config_defaults_parsing_and_validation() {
        let base = r#"
server:
  bind_address: "127.0.0.1:15367"
  max_connections: 100
storage:
  data_dir: "/tmp/qrelay"
  segment_size: 1073741824
"#;
        // 缺省：未声明任何 standby，cluster_id 取缺省
        let config: Config = serde_yaml::from_str(base).unwrap();
        assert!(config.dr.standbys.is_empty());
        assert_eq!(config.dr.cluster_id, "default");
        assert!(config.validate().is_ok());

        // IP、IP:端口、IPv6、IPv4 映射地址都被接受并归一
        let yaml = format!(
            "{base}dr:\n  standbys: [\"10.0.0.13\", \"10.0.0.14:15367\", \"::1\", \
             \"[::1]:15367\", \"[::ffff:10.0.0.15]:1\"]\n  cluster_id: \"prod-a\"\n"
        );
        assert_eq!(
            unknown_field_paths(&yaml),
            Vec::<String>::new(),
            "dr 段字段应全部已知"
        );
        let config: Config = serde_yaml::from_str(&yaml).unwrap();
        assert_eq!(config.dr.cluster_id, "prod-a");
        assert!(config.validate().is_ok());
        let ips: Vec<String> = config
            .dr
            .standby_ips()
            .iter()
            .map(|i| i.to_string())
            .collect();
        assert_eq!(ips, ["10.0.0.13", "10.0.0.14", "::1", "::1", "10.0.0.15"]);

        // 主机名 / 乱写 → validate 报错并指出条目；空 cluster_id 报错
        let yaml = format!(
            "{base}dr:\n  standbys: [\"standby-1.example\", \"10.0.0.13/24\"]\n  cluster_id: \"\"\n"
        );
        let config: Config = serde_yaml::from_str(&yaml).unwrap();
        let problems = config.validate().unwrap_err();
        assert_eq!(problems.len(), 3, "{problems:?}");
        assert!(problems.iter().any(|p| p.contains("standby-1.example")));
        assert!(problems.iter().any(|p| p.contains("10.0.0.13/24")));
        assert!(problems.iter().any(|p| p.contains("dr.cluster_id")));
    }

    #[test]
    fn test_unknown_fields_detection() {
        // 顶层拼错 / 嵌套拼错 / tokens 列表项拼错 / quotas.principals 子键拼错
        let yaml = r#"
servre:
  bind_address: "127.0.0.1:15367"
  max_connections: 100
storage:
  data_dir: "/tmp/qrelay"
  segment_size: 1073741824
  segment_szie: 999
auth:
  enabled: true
  tokens:
    - token: "t"
      principal: "p"
      alow: ["read:topic:*"]
quotas:
  principals:
    p1:
      produce_bytes_per_sec: 100
      fetch_bytes_psr_sec: 200
"#;
        let unknown = unknown_field_paths(yaml);
        assert_eq!(unknown.len(), 4, "应恰好检出 4 处: {unknown:?}");
        assert!(unknown.iter().any(|u| u.contains("servre")));
        assert!(unknown.iter().any(|u| u.contains("storage.segment_szie")));
        assert!(unknown.iter().any(|u| u.contains("alow")));
        assert!(unknown.iter().any(|u| u.contains("fetch_bytes_psr_sec")));
    }

    #[test]
    fn test_validate_problems() {
        let base = |yaml: &str| -> Config { serde_yaml::from_str(yaml).unwrap() };

        // 合法最小配置 → 通过
        let ok = base(
            "server:\n  bind_address: '127.0.0.1:15367'\n  max_connections: 100\nstorage:\n  data_dir: /tmp/qrelay\n  segment_size: 1073741824\n",
        );
        assert!(ok.validate().is_ok());

        // 各类问题一次性聚合报出（max_connections: 0 = 不限制，是合法值，不报）
        let bad = base(
            r#"
server:
  bind_address: "not-an-address"
  max_connections: 0
storage:
  data_dir: "/tmp/qrelay"
  segment_size: 1024
  index_interval: 0
  disk_watermark_percent: 120
metrics:
  bind_address: ":bad"
"#,
        );
        let problems = bad.validate().unwrap_err();
        assert_eq!(problems.len(), 5, "应报 5 处: {problems:?}");
        assert!(problems.iter().any(|p| p.contains("server.bind_address")));
        assert!(
            !problems.iter().any(|p| p.contains("max_connections")),
            "0=不限制不应报错"
        );
        assert!(problems.iter().any(|p| p.contains("segment_size")));
        assert!(problems.iter().any(|p| p.contains("index_interval")));
        assert!(problems
            .iter()
            .any(|p| p.contains("disk_watermark_percent")));
        assert!(problems.iter().any(|p| p.contains("metrics.bind_address")));

        // auth.enabled 但无 token / quotas 零速率
        let bad2 = base(
            r#"
server: {bind_address: '127.0.0.1:15367', max_connections: 10}
storage: {data_dir: /tmp/qrelay, segment_size: 1073741824}
auth: {enabled: true, tokens: []}
quotas:
  default: {produce_bytes_per_sec: 0}
"#,
        );
        let problems = bad2.validate().unwrap_err();
        assert_eq!(problems.len(), 2, "应报 2 处: {problems:?}");
    }

    #[test]
    fn test_max_request_bytes() {
        // 缺省 = 64MB 绝对上限（省略字段行为与历史版本一致）
        let cfg: Config = serde_yaml::from_str(
            "server:\n  bind_address: '127.0.0.1:15367'\n  max_connections: 100\nstorage:\n  data_dir: /tmp/qrelay\n  segment_size: 1073741824\n",
        )
        .unwrap();
        assert_eq!(cfg.server.max_request_bytes, 64 * 1024 * 1024);
        assert!(cfg.validate().is_ok());

        // 显式小值（嵌入式护栏）→ 合法且不产生未知字段告警
        let yaml = "server:\n  bind_address: '127.0.0.1:15367'\n  max_connections: 16\n  max_request_bytes: 262144\nstorage:\n  data_dir: /tmp/qrelay\n  segment_size: 1073741824\n";
        let cfg: Config = serde_yaml::from_str(yaml).unwrap();
        assert_eq!(cfg.server.max_request_bytes, 262144);
        assert_eq!(unknown_field_paths(yaml), Vec::<String>::new());
        assert!(cfg.validate().is_ok());

        // 0 与 >64MB 都是配置错误，一次性聚合报出
        let bad: Config = serde_yaml::from_str(
            "server:\n  bind_address: '127.0.0.1:15367'\n  max_connections: 10\n  max_request_bytes: 99999999999\nstorage:\n  data_dir: /tmp/qrelay\n  segment_size: 1073741824\n",
        )
        .unwrap();
        assert!(bad
            .validate()
            .unwrap_err()
            .iter()
            .any(|p| p.contains("max_request_bytes")));
    }
}
