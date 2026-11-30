//! 日志存储：Topic/分区/segment 管理
//!
//! v0.4 并发架构（分区分片锁）：`LogStore` 自身线程安全（内部锁），
//! append/fetch/latest_offset 只持**所属分区**的分片锁——跨分区完全并行，
//! 同分区保持串行（offset 单调与读一致性由分片锁保证）。
//! 此前 runtime 持全局 `tokio::sync::Mutex<LogStore>`，所有读写串行，
//! produce-batch 4 连接在 ~79 万 msg/s 触顶（profile 坐实锁等待主导）。
//!
//! 结构分两层：
//! - 元数据层 `RwLock<Meta>`：分区数缓存 + 分片表（读多写少，
//!   仅 create_topic / 首次惰性加载写入）；
//! - 分片 `Mutex<Shard>`：writer、segment 元数据缓存、reader 缓存全部
//!   分区私有——旧实现的三个全局 HashMap 及其借用冲突随之消失。
//!
//! 锁序：元数据锁 → 分片锁（单向，分片锁内不碰元数据，无死锁）；
//! 所有临界区纯同步（无 await），故用 std 锁（tokio 锁的公平队列开销
//! 在短临界区是纯损耗）。shard 惰性加载：miss 时磁盘有目录才注册
//! （不隐式创建分区），重启后首次访问自动恢复。

use std::collections::HashMap;
use std::fs;
use std::path::Path;
use std::sync::{Arc, Mutex, RwLock};

use anyhow::{Context, Result};
use tracing::{info, warn};

use super::segment::{ReplicatedRecord, SegmentMeta, SegmentReader, SegmentWriter, SpanRead};
use crate::protocol::{Message, PartitionCompactionStats, SpanBlock};

pub struct LogStore {
    data_dir: String,
    segment_size: u64,
    sync_write: bool,
    index_interval: u64,
    /// 元数据层：分区数缓存 + 分片表
    meta: RwLock<Meta>,
}

#[derive(Default)]
struct Meta {
    /// topic → 分区数（缓存语义：只经 create_topic 变更）
    partition_counts: HashMap<String, i32>,
    /// topic → partition → 分片
    shards: HashMap<String, HashMap<i32, Arc<ShardEntry>>>,
}

/// 分区级统计原子（v0.6.1 metrics）：全部 Relaxed——只作观测，
/// 不参与任何正确性判断；追加/读取路径各加一次 fetch_add。
#[derive(Default)]
pub struct ShardStats {
    pub msgs_in: std::sync::atomic::AtomicU64,
    pub bytes_in: std::sync::atomic::AtomicU64,
    pub msgs_out: std::sync::atomic::AtomicU64,
    pub bytes_out: std::sync::atomic::AtomicU64,
}

/// Span 直通读取结果：`LogStore::fetch_span` 的返回。
pub struct SpanFetchResult {
    /// 原始字节块（跨 segment 时一块一段；单段窗口通常 1 块）
    pub blocks: Vec<SpanBlock>,
    /// 记录总条数
    pub count: usize,
    /// 游标语义与逐条路径一致：有记录 = 末条 offset+1；无记录 =
    /// earliest_offset().max(offset)
    pub next_offset: i64,
    /// key+value 字节合计（配额/指标口径与逐条 fetch 一致）
    pub payload_bytes: u64,
}

/// durable 路径只 fsync 数据文件的依据（NVMe 盘实测定案）：
///
/// - 索引（.idx/.tidx）是**可再生状态**：记录自描述（offset 编码在帧内），
///   读路径把索引仅作起点提示、越界/滞后均有防护，打开时校验不符即重建
///   （SegmentReader::open）。因此"应答前 fsync"的持久化承诺只需覆盖
///   数据文件——已应答消息掉电后必然在盘，索引滞后由恢复路径兜底。
/// - 每请求的数据+索引+时间索引**三连 fsync** 在并发下是串行放大器：
///   单流时后两个几乎免费（journal 已提交），16 流 1KiB×64 实测却吃掉
///   38% 吞吐（47.8k → 76.5k msg/s 只差这两个 fsync）。
/// - 不做显式组提交：同 inode 的并发 fsync 由内核/jbd2 自动合并，喂入
///   深度越高合并率越好；显式攒组把每分区在途 fsync 压到 1，实测反而
///   退化 2.2×（21.6k）。每请求独立 fsync 即本内核的最优形态。
/// - 后台 flusher（flush_interval_ms，缺省 1s）仍全量 fsync 三件套，
///   索引滞后窗口被周期性收敛。
///
/// （被否掉的方案：显式组提交协调器 FlushCoord——leader 攒组 + Condvar
/// 整组放行，实测 16 流 durable 反而 47.8k → 21.6k 退化 2.2×，已删；
/// 结论见 CHANGELOG。）

/// 分区分片：状态锁 + 写入通知器（v0.6 长轮询）同体，
/// 避免"锁一张表、通知器另一张表"的双 map 漂移。
struct ShardEntry {
    /// 分区私有状态（锁内访问）
    state: Mutex<Shard>,
    /// 写入通知：append 成功后 notify_waiters，长轮询 FETCH 挂起等待它
    notify: Arc<tokio::sync::Notify>,
    /// 观测统计（v0.6.1）：锁外原子累加，scrape 时快照
    stats: ShardStats,
}

impl ShardEntry {
    fn new() -> Self {
        Self {
            state: Mutex::new(Shard::default()),
            notify: Arc::new(tokio::sync::Notify::new()),
            stats: ShardStats::default(),
        }
    }
}

/// 一条分区指标快照（metrics 渲染用）
#[derive(Debug, Clone)]
pub struct PartitionMetrics {
    pub topic: String,
    pub partition: i32,
    pub msgs_in: u64,
    pub bytes_in: u64,
    pub msgs_out: u64,
    pub bytes_out: u64,
    /// 最后一条消息的 offset（无消息 = -1）
    pub latest_offset: i64,
}

/// 单分区私有状态（分片锁内访问）
#[derive(Default)]
struct Shard {
    /// 活跃 writer（None = 尚未从磁盘恢复）
    writer: Option<SegmentWriter>,
    /// segment 元数据缓存（None = 尚未扫盘，惰性加载；
    /// 滚动/清理时置 None 失效）
    segments: Option<Vec<SegmentMeta>>,
    /// path → reader（分区私有）。reader 独立加锁（v0.8.0 读快照化）：
    /// FETCH 的大窗口读取/解码与 latest_offset 冷扫描都发生在 reader 锁内，
    /// 分片锁只保护元数据——同分区的生产写不再被读取侧顶住（v0.7.0 实测
    /// 单连接追赶期 -25%~-70% 的根因即解码持分片锁）。锁序恒为 分片→reader
    readers: HashMap<String, Arc<std::sync::Mutex<SegmentReader>>>,
}

impl LogStore {
    pub fn new(
        data_dir: &str,
        segment_size: u64,
        sync_write: bool,
        index_interval: u64,
    ) -> Result<Self> {
        // 顶层目录创建（data_dir/topics、data_dir/offsets 由各 store 自理）
        fs::create_dir_all(format!("{}/topics", data_dir))
            .with_context(|| format!("创建存储目录失败: {}", data_dir))?;

        Ok(Self {
            data_dir: data_dir.to_string(),
            segment_size,
            sync_write,
            index_interval,
            meta: RwLock::new(Meta::default()),
        })
    }

    /// 获取分区的路径
    fn partition_path(&self, topic: &str, partition: i32) -> String {
        format!("{}/topics/{}/{}", self.data_dir, topic, partition)
    }

    // ==================== 分片定位 ====================

    /// 读锁快查分片（不扫盘）
    fn shard_fast(&self, topic: &str, partition: i32) -> Option<Arc<ShardEntry>> {
        let meta = self.meta.read().unwrap();
        meta.shards.get(topic)?.get(&partition).cloned()
    }

    /// 取分片（惰性加载）：读锁快查 → miss 时磁盘有目录才注册
    /// （不隐式创建分区；目录不存在 → None，调用方按需报错/返空）
    fn shard_for(&self, topic: &str, partition: i32) -> Option<Arc<ShardEntry>> {
        if let Some(shard) = self.shard_fast(topic, partition) {
            return Some(shard);
        }
        let partition_dir = self.partition_path(topic, partition);
        if !Path::new(&partition_dir).exists() {
            return None;
        }
        // 写锁 double-check 后插入空分片（writer/segments 惰性恢复）
        let mut meta = self.meta.write().unwrap();
        if let Some(shard) = meta.shards.get(topic).and_then(|m| m.get(&partition)) {
            return Some(shard.clone());
        }
        let shard = Arc::new(ShardEntry::new());
        meta.shards
            .entry(topic.to_string())
            .or_default()
            .insert(partition, shard.clone());
        Some(shard)
    }

    /// 取分区的写入通知器（v0.6 长轮询）：长轮询 FETCH 无新消息时挂起
    /// 等待它，append 成功路径 notify_waiters 唤醒。分区不存在 → None
    /// （调用方按普通 fetch 错误处理）。
    pub fn partition_notify(
        &self,
        topic: &str,
        partition: i32,
    ) -> Option<Arc<tokio::sync::Notify>> {
        self.shard_for(topic, partition)
            .map(|e| Arc::clone(&e.notify))
    }

    // ==================== 写路径 ====================

    /// 追加消息到分区（成功后唤醒挂起的长轮询 FETCH）
    ///
    /// `durable`（v0.6.2 acks=2）：追加成功后对该分区 segment fsync 完成才
    /// 返回——掉电不丢。全局 `sync_write` 开启时追加本身已带 fsync，
    /// durable 不再额外同步。
    pub fn append(&self, topic: &str, partition: i32, msg: &Message, durable: bool) -> Result<i64> {
        let shard = self
            .shard_for(topic, partition)
            .with_context(|| format!("分区 {} 不存在 (topic '{}')", partition, topic))?;
        let (result, sync) = {
            let mut g = shard.state.lock().unwrap();
            let r = self
                .ensure_writer_in(&mut g, topic, partition)
                .and_then(|_| self.append_locked(&mut g, msg));
            // durable：锁内快照 fsync 句柄（无 I/O），锁外 sync——锁内
            // fsync 会停住该分区读写百 ms 级（v0.3.1 实测，flush 任务同法）。
            // 句柄在本锁内取 = 与本次写入同一 segment（即便并发追加随后滚动）
            let sync = if durable && !self.sync_write && r.is_ok() {
                g.writer.as_ref().map(|w| w.sync_handles())
            } else {
                None
            };
            (r, sync)
        };
        if let Some((data, _index, _tidx)) = sync {
            // durable：只 fsync 数据文件（索引可再生 + 打开时校验重建，
            // 依据与实测见文件头"durable 路径只 fsync 数据文件"注释块）
            data.sync_all()?;
        }
        if result.is_ok() {
            self.record_in(
                &shard,
                1,
                msg.key.as_ref().map_or(0, |k| k.len()) + msg.value.get().len(),
            );
            shard.notify.notify_waiters();
        }
        result
    }

    /// 批量追加（JSON 线格式入口）：把 owned `BatchMessage` 解引用成
    /// 借用 [`BatchItem`]，走 [`LogStore::append_items`] 热路径。
    pub fn append_batch(
        &self,
        topic: &str,
        partition: i32,
        msgs: &[crate::protocol::BatchMessage],
        base_timestamp: i64,
        durable: bool,
    ) -> (Vec<i64>, Option<anyhow::Error>) {
        let items: Vec<crate::protocol::BatchItem<'_>> = msgs
            .iter()
            .map(|m| crate::protocol::BatchItem {
                key: m.key.as_deref(),
                value: m.value.get().as_bytes(),
            })
            .collect();
        self.append_items(topic, partition, &items, base_timestamp, durable)
    }

    /// 复制写入（v0.7.0 灾备）：standby 把从 primary FETCH 回的消息按
    /// **原始 offset** 写入本地（timestamp/key/value 原样保留）。
    ///
    /// 幂等与容洞：
    /// - 记录 offset < 本地 next → 已写过（重复拉取/重连重放），静默跳过；
    /// - 首条 offset > 本地 next → writer 前跳（primary retention 已删的洞）；
    /// - 批内不连续（正常 FETCH 不会出现，防御）→ 按连续 run 分段写入。
    ///
    /// 写入成功后照常唤醒本地长轮询 FETCH（standby 也对外服务读）。
    /// 返回写入后的本地 next offset（= 本地日志水位，复制位点位）。
    pub fn append_replicated_batch(
        &self,
        topic: &str,
        partition: i32,
        records: &[ReplicatedRecord<'_>],
    ) -> Result<i64> {
        let shard = self
            .shard_for(topic, partition)
            .with_context(|| format!("分区 {} 不存在 (topic '{}')", partition, topic))?;
        let mut written: usize = 0;
        let mut bytes: usize = 0;
        let next;
        {
            let mut g = shard.state.lock().unwrap();
            self.ensure_writer_in(&mut g, topic, partition)?;
            let writer = g
                .writer
                .as_mut()
                .expect("ensure_writer_in 保证 writer 存在");

            // 幂等去重：跳过已写入的前缀
            let cur = writer.current_offset();
            let start = records.partition_point(|r| r.offset < cur);
            let live = &records[start..];

            // 按连续 run 切分写入（run 内 offset 严格 +1）
            let mut i = 0;
            while i < live.len() {
                let run_start = i;
                while i + 1 < live.len() && live[i + 1].offset == live[i].offset + 1 {
                    i += 1;
                }
                let run = &live[run_start..=i];
                let (_, n, err) = writer.append_replicated_batch(run);
                if let Some(e) = err {
                    return Err(e.context("复制写入失败"));
                }
                written += n;
                bytes += run
                    .iter()
                    .take(n)
                    .map(|r| 8 + r.key.map_or(0, |k| k.len()) + r.value.len())
                    .sum::<usize>();
                i += 1;
            }
            next = writer.current_offset();
        }
        if written > 0 {
            self.record_in(&shard, written as u64, bytes);
            shard.notify.notify_waiters();
        }
        Ok(next)
    }

    /// 复制水位前跳（v0.7.0）：primary 空 FETCH 应答的 next_offset 大于
    /// 本地 next 时（那段已被 primary retention 删除且无新消息），把本地
    /// 水位直接推进过去——不写任何记录，后续复制从新水位继续。
    /// 只前进不后退；target 小于等于本地水位时是幂等 no-op。
    pub fn advance_replication_watermark(
        &self,
        topic: &str,
        partition: i32,
        target: i64,
    ) -> Result<()> {
        let shard = self
            .shard_for(topic, partition)
            .with_context(|| format!("分区 {} 不存在 (topic '{}')", partition, topic))?;
        let mut g = shard.state.lock().unwrap();
        self.ensure_writer_in(&mut g, topic, partition)?;
        let writer = g
            .writer
            .as_mut()
            .expect("ensure_writer_in 保证 writer 存在");
        writer.advance_offset_to(target);
        Ok(())
    }

    /// 分区最早可用 offset（v0.7.0）：最老 segment 的 base_offset；
    /// 无 segment（未写过/全新分区）返回 0。
    ///
    /// retention 只整段删除（已知限制），故首个 segment 的
    /// base 即"更早已不可读"的边界；供空 FETCH 应答的 next_offset 语义
    /// 使用（offset 已删 → 返回 earliest 让客户端跳转，不再永远拉空）。
    pub fn earliest_offset(&self, topic: &str, partition: i32) -> i64 {
        let Some(shard) = self.shard_for(topic, partition) else {
            return 0;
        };
        let mut g = shard.state.lock().unwrap();
        self.segments_of_in(&mut g, topic, partition)
            .first()
            .map(|s| s.base_offset)
            .unwrap_or(0)
    }

    /// 批量追加（**借用**主路径，v0.5）：单分区一次加锁、一次滚动检查、
    /// **整批一次写出**。items 由调用方构造——JSON 路径解引用 `BatchMessage`，
    /// 二进制线格式路径由 `binfmt::parse_batch_body` 从原始字节块借出
    /// （零逐条 RawJson 分配）。
    ///
    /// 返回 (成功 offsets, 首个错误)：出错时已写入的 offsets 照常带回
    /// （部分成功语义，与逐条 append 循环等价）。
    ///
    /// `durable`（v0.6.2 acks=2）：整批追加后 fsync 完成才返回。
    pub fn append_items(
        &self,
        topic: &str,
        partition: i32,
        items: &[crate::protocol::BatchItem<'_>],
        base_timestamp: i64,
        durable: bool,
    ) -> (Vec<i64>, Option<anyhow::Error>) {
        let shard = match self.shard_for(topic, partition) {
            Some(s) => s,
            None => {
                return (
                    Vec::new(),
                    Some(anyhow::anyhow!(
                        "分区 {} 不存在 (topic '{}')",
                        partition,
                        topic
                    )),
                )
            }
        };
        let (outcome, sync) = {
            let mut g = shard.state.lock().unwrap();
            if let Err(e) = self.ensure_writer_in(&mut g, topic, partition) {
                return (Vec::new(), Some(e));
            }
            let writer = g
                .writer
                .as_mut()
                .expect("ensure_writer_in 保证 writer 存在");
            let (first, n, err) = writer.append_batch(items, base_timestamp);
            if n == 0 {
                return (Vec::new(), err);
            }
            if self.sync_write {
                if let Err(e) = writer.flush() {
                    return (((first)..first + n as i64).collect(), Some(e.into()));
                }
            }
            // durable：锁内快照句柄（无 I/O），锁外 sync（见 append 注释）
            let sync = if durable && !self.sync_write {
                g.writer.as_ref().map(|w| w.sync_handles())
            } else {
                None
            };
            ((first, n, err), sync)
        };
        let (first, n, err) = outcome;
        if let Some((data, _index, _tidx)) = sync {
            if let Err(e) = data.sync_all() {
                // 消息已写入（offset 已分配），只是未能确认落盘——带回
                // offsets 供客户端判断（部分成功语义，同 sync_write 路径）
                return (((first)..first + n as i64).collect(), Some(e.into()));
            }
        }
        // 有消息落盘（锁外）唤醒挂起的长轮询 FETCH
        if n > 0 {
            let bytes: usize = items
                .iter()
                .map(|m| m.key.map_or(0, |k| k.len()) + m.value.len())
                .sum();
            self.record_in(&shard, n as u64, bytes);
            shard.notify.notify_waiters();
        }
        ((first..first + n as i64).collect(), err)
    }

    /// 追加单条（**借用**形态，v0.5，二进制线格式热路径）：key/value 借用
    /// 直编，不构造 owned `Message`/`RawJson`。timestamp 由调用方给
    /// （与 JSON 路径同为 handler 层取 `Utc::now`）。
    /// `durable`（v0.6.2 acks=2）：fsync 完成才返回（见 `append`）。
    pub fn append_value(
        &self,
        topic: &str,
        partition: i32,
        key: Option<&str>,
        value: &[u8],
        timestamp: i64,
        durable: bool,
    ) -> Result<i64> {
        let shard = self
            .shard_for(topic, partition)
            .with_context(|| format!("分区 {} 不存在 (topic '{}')", partition, topic))?;
        let (result, sync) = {
            let mut g = shard.state.lock().unwrap();
            let r = self
                .ensure_writer_in(&mut g, topic, partition)
                .and_then(|_| {
                    let writer = g
                        .writer
                        .as_mut()
                        .expect("ensure_writer_in 保证 writer 存在");
                    let offset = writer.append_item(timestamp, key, value)?;
                    // 根据配置决定是否同步刷盘（与 append_locked 同语义）
                    if self.sync_write {
                        writer.flush()?;
                    }
                    Ok(offset)
                });
            // durable：锁内快照句柄（无 I/O），锁外 sync（见 append 注释）
            let sync = if durable && !self.sync_write && r.is_ok() {
                g.writer.as_ref().map(|w| w.sync_handles())
            } else {
                None
            };
            (r, sync)
        };
        if let Some((data, _index, _tidx)) = sync {
            // durable：只 fsync 数据文件（索引可再生 + 打开时校验重建，
            // 依据与实测见文件头"durable 路径只 fsync 数据文件"注释块）
            data.sync_all()?;
        }
        if result.is_ok() {
            self.record_in(&shard, 1, key.map_or(0, |k| k.len()) + value.len());
            shard.notify.notify_waiters();
        }
        result
    }

    /// 记录写入统计（成功路径，锁外调用；bytes = key + value 字节数）
    fn record_in(&self, shard: &ShardEntry, msgs: u64, bytes: usize) {
        use std::sync::atomic::Ordering::Relaxed;
        shard.stats.msgs_in.fetch_add(msgs, Relaxed);
        shard.stats.bytes_in.fetch_add(bytes as u64, Relaxed);
    }

    /// 分片锁内追加单条（writer 必已就绪）
    fn append_locked(&self, g: &mut Shard, msg: &Message) -> Result<i64> {
        let writer = g
            .writer
            .as_mut()
            .expect("ensure_writer_in 保证 writer 存在");
        let offset = writer.append(msg)?;
        // 根据配置决定是否同步刷盘
        if self.sync_write {
            writer.flush()?;
        }
        Ok(offset)
    }

    /// 确保分区存在可用的活跃 writer（分片锁内）。
    ///
    /// 滚动条件：
    /// - 当前 segment 超过 segment_size；
    /// - 当前 segment 为 legacy (v1) 格式且有数据（不可追加 v2 记录）。
    ///
    /// 恢复行为：从磁盘扫描已有 segment 并打开最后一段；打开失败时尝试以
    /// create 恢复（内部会截断撕裂尾部）。分区目录只在（重）建 writer 时
    /// 创建（逐条 produce 不再每次 create_dir_all）。
    fn ensure_writer_in(&self, g: &mut Shard, topic: &str, partition: i32) -> Result<()> {
        let partition_dir = self.partition_path(topic, partition);

        // 已有活跃 writer：只检查是否需要滚动
        if let Some(w) = g.writer.as_ref() {
            if w.file_size() <= self.segment_size && !w.needs_rotation() {
                return Ok(());
            }
            let base = w.current_offset();
            return self.rotate_in(g, &partition_dir, base);
        }

        // 无活跃 writer：从磁盘恢复（目录只在此时确保存在）
        fs::create_dir_all(&partition_dir)?;
        let segments = self.scan_segments_internal(topic, partition);

        let writer = match segments.last() {
            Some(last_seg) => {
                match SegmentWriter::open_existing(
                    &last_seg.path,
                    last_seg.base_offset,
                    self.index_interval,
                ) {
                    Ok(w) => w,
                    Err(e) => {
                        // 打开失败（如文件损坏）：以 create 恢复（会扫描并截断撕裂尾部）
                        warn!(
                            "打开最后 segment 失败 ({}): {}，尝试恢复性打开",
                            last_seg.path, e
                        );
                        SegmentWriter::create(
                            &last_seg.path,
                            last_seg.base_offset,
                            self.index_interval,
                        )?
                    }
                }
            }
            None => SegmentWriter::create(
                &format!("{}/{:020}.log", partition_dir, 0),
                0,
                self.index_interval,
            )?,
        };

        if writer.file_size() > self.segment_size || writer.needs_rotation() {
            let base = writer.current_offset();
            return self.rotate_in(g, &partition_dir, base);
        }

        // writer 接管该段（含 create_topic 预创建的 0 字节空段首写场景）：
        // 段从"不可变"进入"增长中"，失效该段 reader 的 latest 缓存——
        // 空段期扫描会把 latest 缓存为 base_offset，此后文件增长而缓存
        // 不再失效，fetch 的段门限会整段跳过（v0.7.0 灾备现场根因）。
        // 按 base_offset 匹配（路径字符串跨平台分隔符不可靠，见 fetch）
        let wbase = writer.base_offset();
        for r in g.readers.values() {
            let mut rd = r.lock().unwrap();
            if rd.base_offset() == wbase {
                rd.invalidate_latest_cache();
            }
        }
        g.writer = Some(writer);
        Ok(())
    }

    /// 滚动创建新 segment 并替换活跃 writer（分片锁内）
    fn rotate_in(&self, g: &mut Shard, partition_dir: &str, base_offset: i64) -> Result<()> {
        let path = format!("{}/{:020}.log", partition_dir, base_offset);
        let writer = SegmentWriter::create(&path, base_offset, self.index_interval)?;
        // 旧活跃段自此不可变，但它的 reader 可能缓存了增长期/空段期的
        // latest（旧值 < 实际）——失效，让下次查询重扫全量（一次开销）。
        // 按 base_offset 匹配（路径字符串跨平台分隔符不可靠，见 fetch）
        if let Some(old) = g.writer.as_ref() {
            let obase = old.base_offset();
            if obase != base_offset {
                for r in g.readers.values() {
                    let mut rd = r.lock().unwrap();
                    if rd.base_offset() == obase {
                        rd.invalidate_latest_cache();
                    }
                }
            }
        }
        g.writer = Some(writer);
        // 新 segment 落盘：元数据缓存失效，下次访问重扫
        g.segments = None;
        info!("滚动新 Segment: {}", path);
        Ok(())
    }

    // ==================== 读路径 ====================

    /// 分区 segment 列表（分片锁内，带缓存）。
    ///
    /// segment 集合只在滚动/清理时变化，FETCH 热路径无需每次列目录。
    /// 返回克隆（条目数通常个位数，开销可忽略）以避开借用冲突。
    fn segments_of_in(&self, g: &mut Shard, topic: &str, partition: i32) -> Vec<SegmentMeta> {
        if let Some(cached) = g.segments.as_ref() {
            return cached.clone();
        }
        let scanned = self.scan_segments_internal(topic, partition);
        g.segments = Some(scanned.clone());
        scanned
    }

    /// segment 读取器（分片锁内查/建，读快照化后返回 Arc 克隆）。
    ///
    /// 首次访问执行 open + 格式探测 + 索引加载（必要时重建），
    /// 之后复用（read_from 内部自行 seek；段文件不可变保证缓存安全，
    /// 活跃段的增长感知依赖 reader 的 re-stat，见 segment.rs）。
    /// v0.8.0：返回 Arc 克隆让调用方在**分片锁外**加 reader 锁做 IO/解码
    /// （首次 open 的文件 IO 仍在分片锁内——一次性开销，与旧行为一致）。
    fn reader_for_in(
        &self,
        g: &mut Shard,
        path: &str,
    ) -> Option<Arc<std::sync::Mutex<SegmentReader>>> {
        if !g.readers.contains_key(path) {
            match SegmentReader::open(path, self.index_interval) {
                Ok(r) => {
                    g.readers
                        .insert(path.to_string(), Arc::new(std::sync::Mutex::new(r)));
                }
                Err(e) => {
                    warn!("打开 segment 失败: {}", e);
                    return None;
                }
            }
        }
        g.readers.get(path).cloned()
    }

    /// 从分区读取消息（v0.8.0 读快照化：两阶段）
    ///
    /// 按 base_offset 升序跨 segment 连续读取：从包含 offset 的 segment 开始，
    /// 依 max_bytes 预算向后续 segment 延续，保证跨 segment 的 offset 连续性。
    /// segment 列表与读取器均走分区私有缓存。
    ///
    /// **阶段一（分片锁内）**只做 O(1) 决策：段列表快照、活跃段边界
    /// （writer 内存值）、各段 reader 的 Arc 句柄。**阶段二（分片锁外）**
    /// 在各段自己的 reader 锁内做门限判定与 read_from 解码——大窗口
    /// FETCH（复制追赶 4-16MB）与 latest 冷扫描（全段扫描）不再持分片锁，
    /// 同分区的生产写全程无感（v0.7.0 实测追赶期单连接 -25%~-70% 的根因
    /// 即解码持分片锁）。段不可变保证快照安全；活跃段门限取快照值
    /// （快照后新增数据下一轮可见，与旧语义一致）。
    /// 分区不存在返回空（与旧实现 segments_of 空列表语义一致）。
    pub fn fetch(
        &self,
        topic: &str,
        partition: i32,
        offset: i64,
        max_bytes: i32,
    ) -> Result<Vec<Message>> {
        let Some(shard) = self.shard_for(topic, partition) else {
            return Ok(Vec::new());
        };
        // ===== 阶段一：读取计划（分片锁内，无 IO/解码） =====
        // 活跃段"最新 offset"用 writer 内存值，不走 reader（活跃文件持续
        // 增长，reader 的 latest 缓存会过期）。判定按 base_offset（= 段文件名，
        // 分区内唯一）而非路径字符串——writer 路径（format! 拼接 `/`）与扫描
        // 元数据路径（Windows read_dir 为 `\`）可能分隔符不一致，字符串比较
        // 会把真活跃段误判为不可变段，走 reader 缓存分支后增长期扫描值被
        // 永久缓存，尾部整段拉不到（v0.7.0 灾备现场第二根因，Windows 复现）。
        struct ReadStep {
            base_offset: i64,
            seg_name: String,
            reader: Option<Arc<std::sync::Mutex<SegmentReader>>>,
            /// Some = 活跃段，值为 writer 内存快照（cur-1）
            active_latest: Option<i64>,
        }
        let steps: Vec<ReadStep> = {
            let mut g = shard.state.lock().unwrap();
            let segments = self.segments_of_in(&mut g, topic, partition);
            let active = g
                .writer
                .as_ref()
                .map(|w| (w.base_offset(), w.current_offset()));
            segments
                .iter()
                .map(|seg_meta| {
                    let is_active = active.map(|(b, _)| b) == Some(seg_meta.base_offset);
                    ReadStep {
                        base_offset: seg_meta.base_offset,
                        seg_name: seg_meta.path.rsplit('/').next().unwrap_or("").to_string(),
                        reader: self.reader_for_in(&mut g, &seg_meta.path),
                        active_latest: if is_active {
                            active.map(|(_, c)| c - 1)
                        } else {
                            None
                        },
                    }
                })
                .collect()
        };

        // ===== 阶段二：门限 + 读取（分片锁外，段级 reader 锁） =====
        let mut messages = Vec::new();
        let mut remaining_offset = offset;
        let mut budget = max_bytes.max(0) as u64;
        let mut bytes_out: u64 = 0;

        for step in steps {
            if budget == 0 && !messages.is_empty() {
                break;
            }
            // 注意：不跳过 base_offset > 请求 offset 的段——retention 删段 /
            // 压实整段删除后，请求 offset 可能落在已不存在的段里；从后续段
            // 段基起读（read_from 的 offset 过滤天然跳过洞前记录）才能拿到
            // 第一条幸存记录。段整体早于请求的情形由下面的 actual_latest
            // 检查短路，不多读。
            let reader = match step.reader {
                Some(r) => r,
                None => continue, // open 失败（阶段一已告警）
            };
            if crate::trace_enabled() {
                eprintln!(
                    "[TRACE fetch] t={}/{} seg={} base={} req_off={} active={} writer_latest={:?}",
                    topic,
                    partition,
                    step.seg_name,
                    step.base_offset,
                    remaining_offset,
                    step.active_latest.is_some(),
                    step.active_latest,
                );
            }

            let part = {
                let mut r = reader.lock().unwrap();
                // 获取 segment 的实际最新 offset：
                // - 活跃段 → writer 内存快照（O(1)，reader 缓存对增长文件会过期）；
                // - 非活跃段 → 文件不可变，reader 内部缓存首次扫描结果（O(1)）
                let actual_latest = match step.active_latest {
                    Some(latest) => latest,
                    None => match r.latest_offset() {
                        Ok(latest) => latest,
                        Err(e) => {
                            warn!("读取最新 offset 失败: {}", e);
                            continue;
                        }
                    },
                };
                // 目标 offset 超过该 segment 的最新 offset，尝试下一个 segment
                if remaining_offset > actual_latest {
                    if crate::trace_enabled() {
                        eprintln!(
                            "[TRACE fetch] SKIP seg base={} req={} actual_latest={}",
                            step.base_offset, remaining_offset, actual_latest
                        );
                    }
                    continue;
                }
                let got = r.read_from(remaining_offset, budget as i32)?;
                if crate::trace_enabled() {
                    eprintln!(
                        "[TRACE fetch] READ seg base={} req={} -> {} msgs",
                        step.base_offset,
                        remaining_offset,
                        got.len()
                    );
                }
                got
            };
            if part.is_empty() {
                if crate::trace_enabled() {
                    eprintln!(
                        "[TRACE fetch] EMPTY after read_from seg base={}",
                        step.base_offset
                    );
                }
                continue;
            }

            // 按消息体大小扣减预算（与 read_from 的计量口径一致；
            // RawValue 直接量字节长度，零序列化）。顺手累加出站统计
            // （v0.6.1：一次遍历两用，不额外扫 messages）
            for m in &part {
                let key_len = m.key.as_ref().map(|k| k.len()).unwrap_or(0) as u64;
                let value_len = m.value.get().len() as u64;
                bytes_out += key_len + value_len;
                budget = budget.saturating_sub(8 + 8 + 4 + key_len + 4 + value_len);
            }

            remaining_offset = part
                .last()
                .map(|m| m.offset + 1)
                .unwrap_or(remaining_offset);
            messages.extend(part);

            if budget == 0 {
                break;
            }
        }

        // 出站统计（锁外，Relaxed；空结果不计）
        if !messages.is_empty() {
            use std::sync::atomic::Ordering::Relaxed;
            shard
                .stats
                .msgs_out
                .fetch_add(messages.len() as u64, Relaxed);
            shard.stats.bytes_out.fetch_add(bytes_out, Relaxed);
        }

        Ok(messages)
    }

    /// Span 直通读取：`fetch` 的原始字节形态。
    ///
    /// 两阶段结构与 `fetch` 一致（分片锁内快照段列表/reader 句柄/活跃段
    /// 边界，锁外逐段 `read_span_from` 整段拷贝）。区别只在阶段二：
    /// **不逐条解码-再编码**，记录以 .log v2 原始字节直通（服务端 FETCH
    /// 组帧成本从 ~1.8ms/MiB 降到一次 memcpy）。预算/首条必收/撕裂止步/
    /// 洞语义与 `fetch` 完全一致。
    ///
    /// 返回 `Ok(None)` = 读取范围内存在 legacy（v1）段——span 只对 v2
    /// 格式定义（frame_len+CRC 布局），调用方应回退 `fetch` 逐条路径。
    /// `next_offset` 语义与 runtime 逐条路径一致：有记录 = 末条 offset+1；
    /// 无记录 = `earliest_offset().max(offset)`（retention 删段跳转）。
    pub fn fetch_span(
        &self,
        topic: &str,
        partition: i32,
        offset: i64,
        max_bytes: i32,
    ) -> Result<Option<SpanFetchResult>> {
        let Some(shard) = self.shard_for(topic, partition) else {
            return Ok(Some(SpanFetchResult {
                blocks: Vec::new(),
                count: 0,
                next_offset: offset,
                payload_bytes: 0,
            }));
        };
        // ===== 阶段一：读取计划（分片锁内，与 fetch 同构） =====
        struct ReadStep {
            reader: Option<Arc<std::sync::Mutex<SegmentReader>>>,
            active_latest: Option<i64>,
        }
        let steps: Vec<ReadStep> = {
            let mut g = shard.state.lock().unwrap();
            let segments = self.segments_of_in(&mut g, topic, partition);
            let active = g
                .writer
                .as_ref()
                .map(|w| (w.base_offset(), w.current_offset()));
            segments
                .iter()
                .map(|seg_meta| {
                    let is_active = active.map(|(b, _)| b) == Some(seg_meta.base_offset);
                    ReadStep {
                        reader: self.reader_for_in(&mut g, &seg_meta.path),
                        active_latest: if is_active {
                            active.map(|(_, c)| c - 1)
                        } else {
                            None
                        },
                    }
                })
                .collect()
        };

        // ===== 阶段二：门限 + 整段拷贝（分片锁外，段级 reader 锁） =====
        let mut blocks: Vec<SpanBlock> = Vec::new();
        let mut remaining_offset = offset;
        let mut budget = max_bytes.max(0) as u64;
        let mut count: usize = 0;
        let mut payload_bytes: u64 = 0;
        let mut last_offset: Option<i64> = None;

        for step in steps {
            if budget == 0 && count > 0 {
                break;
            }
            let reader = match step.reader {
                Some(r) => r,
                None => continue,
            };
            let span: SpanRead = {
                let mut r = reader.lock().unwrap();
                let actual_latest = match step.active_latest {
                    Some(latest) => latest,
                    None => match r.latest_offset() {
                        Ok(latest) => latest,
                        Err(e) => {
                            warn!("读取最新 offset 失败: {}", e);
                            continue;
                        }
                    },
                };
                if remaining_offset > actual_latest {
                    continue;
                }
                match r.read_span_from(remaining_offset, budget)? {
                    Some(s) => s,
                    None => return Ok(None), // legacy 段：调用方回退逐条
                }
            };
            if span.record_count == 0 {
                continue;
            }
            // payload（key+value 字节）精确恒等式：body = 24 + klen + vlen
            // 且 frame_len = 4 + body ⇒ Σ(klen+vlen) = raw.len() - 32*count
            payload_bytes += span
                .raw
                .len()
                .saturating_sub(32 * span.record_count as usize) as u64;
            remaining_offset = span.last_offset + 1;
            last_offset = Some(span.last_offset);
            count += span.record_count as usize;
            budget = budget.saturating_sub(span.body_bytes);
            blocks.push(SpanBlock {
                start_offset: span.first_offset,
                record_count: span.record_count,
                raw: span.raw,
            });
            if budget == 0 {
                break;
            }
        }

        let next_offset = match last_offset {
            Some(lo) => lo + 1,
            None => self.earliest_offset(topic, partition).max(offset),
        };

        // 出站统计（与 fetch 同口径：msgs 条数 + key/value 字节）
        if count > 0 {
            use std::sync::atomic::Ordering::Relaxed;
            shard.stats.msgs_out.fetch_add(count as u64, Relaxed);
            shard.stats.bytes_out.fetch_add(payload_bytes, Relaxed);
        }

        Ok(Some(SpanFetchResult {
            blocks,
            count,
            next_offset,
            payload_bytes,
        }))
    }

    /// 按时间定位（v0.8 时间戳索引）：返回该分区内首条
    /// `timestamp >= target_ts` 的 `(offset, timestamp)`；全部分区数据都
    /// 早于 target_ts（或分区无数据）时返回 None。
    ///
    /// 语义：offset 序优先——即使时钟回拨造成局部乱序，也返回 offset
    /// 最小的命中记录（消费从该 offset 续读语义不变）。
    ///
    /// 实现同 fetch 两阶段：分片锁内只快照段列表与 reader 句柄，逐段
    /// `.tidx` 二分定位 + 顺序扫描在各 reader 锁内进行，不持分片锁。
    /// 段跳过不需要专门谓词：整段早于目标的段，tidx 二分直接定位到
    /// 末 slot 附近，扫描量 ≤ index_interval 条即返回 None 进入下一段。
    pub fn offset_for_time(
        &self,
        topic: &str,
        partition: i32,
        target_ts: i64,
    ) -> Result<Option<(i64, i64)>> {
        let Some(shard) = self.shard_for(topic, partition) else {
            return Ok(None);
        };
        // ===== 阶段一：reader 句柄快照（分片锁内，无 IO/解码） =====
        let readers: Vec<Arc<std::sync::Mutex<SegmentReader>>> = {
            let mut g = shard.state.lock().unwrap();
            let segments = self.segments_of_in(&mut g, topic, partition);
            segments
                .iter()
                .filter_map(|seg| self.reader_for_in(&mut g, &seg.path))
                .collect()
        };
        // ===== 阶段二：逐段定位（分片锁外，段级 reader 锁） =====
        for reader in readers {
            let hit = { reader.lock().unwrap().search_offset_by_time(target_ts)? };
            if let Some(found) = hit {
                return Ok(Some(found));
            }
        }
        Ok(None)
    }

    /// 获取分区的最新 offset（最后一条消息的 offset）
    ///
    /// 优先取活跃 writer 的内存值（O(1)）；活跃段为空时
    /// 从最后一个**非空** segment 读取（segment 列表带缓存）。
    /// 分区不存在返回 -1（无消息语义）。
    pub fn latest_offset(&self, topic: &str, partition: i32) -> Result<i64> {
        let Some(shard) = self.shard_for(topic, partition) else {
            return Ok(-1);
        };
        let mut g = shard.state.lock().unwrap();

        if let Some(w) = g.writer.as_ref() {
            if w.current_offset() > w.base_offset() {
                return Ok(w.current_offset() - 1); // 最后一条消息的 offset
            }
            // 活跃段还没有消息（刚滚动）→ 落到磁盘扫描分支
        }

        let segments = self.segments_of_in(&mut g, topic, partition);
        // 从最新往回找第一个非空 segment（刚滚动的空段不含消息）。
        // v0.8.0 读快照化：冷缓存的全段扫描（可达百 ms）在分片锁外做，
        // 只挡同段并发读，不再顶住同分区的生产写——分片锁内先查缓存
        // （O(1)），命中即返回；未命中才放锁扫描（幂等，并发扫描无害）
        for seg_meta in segments.iter().rev() {
            if seg_meta.size == 0 {
                continue;
            }
            if let Some(reader) = self.reader_for_in(&mut g, &seg_meta.path) {
                if let Some(cached) = reader.lock().unwrap().latest_offset_cached() {
                    return Ok(cached);
                }
                drop(g); // 冷扫描：分片锁外
                return reader.lock().unwrap().latest_offset();
            }
            return Ok(-1); // 打开失败：静默降级为无消息
        }
        // 空分区约定返回 -1（无消息），与"仅有一条 offset=0 的消息"区分——
        // lag 计算（latest + 1 - committed）依赖该区分，空分区 lag 应为 0
        Ok(-1)
    }

    // ==================== 刷盘 ====================

    /// 采集所有活跃 writer 的 fsync 共享句柄（分片锁内快照，无 I/O）
    ///
    /// flush 任务先取快照、再到锁外逐个 sync_all——锁内 fsync 会把该分区
    /// 的读写一起停住（脏分区多时单轮停摆可达百 ms 级，v0.3.1 实测）。
    /// fsync 与并发追加安全共存（见 SegmentWriter::sync_handles）。
    pub fn flush_handles(
        &self,
    ) -> Vec<(
        String,
        Arc<std::fs::File>,
        Option<Arc<std::fs::File>>,
        Option<Arc<std::fs::File>>,
    )> {
        let shards: Vec<(String, Arc<ShardEntry>)> = self.collect_shards();
        let mut out = Vec::with_capacity(shards.len());
        for (key, shard) in shards {
            let g = shard.state.lock().unwrap();
            if let Some(w) = g.writer.as_ref() {
                let (data, index, tidx) = w.sync_handles();
                out.push((key, data, index, tidx));
            }
        }
        out
    }

    /// 刷新所有活跃 writer 到磁盘（周期任务与关停时调用）
    ///
    /// sync_write=false 时写入只进 OS page cache；本方法保证至多
    /// flush_interval 毫秒的数据暴露在进程外丢失窗口（断电场景）。
    /// 周期路径已改走 flush_handles（锁外 fsync）；本方法保留给关停等
    /// 无并发写入的场景（语义等价，串行更简单）。
    pub fn flush_all(&self) {
        let shards: Vec<Arc<ShardEntry>> =
            self.collect_shards().into_iter().map(|(_, s)| s).collect();
        for shard in shards {
            let mut g = shard.state.lock().unwrap();
            if let Some(w) = g.writer.as_mut() {
                if let Err(e) = w.flush() {
                    warn!("[Flush] 刷新 segment 失败: {}", e);
                }
            }
        }
    }

    /// 读锁下克隆全部分片（key 形如 "topic-partition"）
    fn collect_shards(&self) -> Vec<(String, Arc<ShardEntry>)> {
        let meta = self.meta.read().unwrap();
        meta.shards
            .iter()
            .flat_map(|(topic, parts)| {
                parts
                    .iter()
                    .map(move |(p, shard)| (format!("{}-{}", topic, p), shard.clone()))
            })
            .collect()
    }

    /// 全分区指标快照（v0.6.1 metrics，scrape 频率调用）：
    /// 读锁下取 (topic, partition, 分片) 三元组（注意 collect_shards 的
    /// 拼串 key 不可逆，这里独立走一遍），统计原子锁外读，latest_offset
    /// 走既有方法（各分片锁内 O(1)）。
    pub fn metrics_snapshot(&self) -> Vec<PartitionMetrics> {
        use std::sync::atomic::Ordering::Relaxed;
        let triples: Vec<(String, i32, Arc<ShardEntry>)> = {
            let meta = self.meta.read().unwrap();
            meta.shards
                .iter()
                .flat_map(|(topic, parts)| {
                    parts
                        .iter()
                        .map(move |(p, shard)| (topic.clone(), *p, shard.clone()))
                })
                .collect()
        };
        triples
            .into_iter()
            .map(|(topic, partition, shard)| {
                let latest = self.latest_offset(&topic, partition).unwrap_or(-1);
                PartitionMetrics {
                    topic,
                    partition,
                    msgs_in: shard.stats.msgs_in.load(Relaxed),
                    bytes_in: shard.stats.bytes_in.load(Relaxed),
                    msgs_out: shard.stats.msgs_out.load(Relaxed),
                    bytes_out: shard.stats.bytes_out.load(Relaxed),
                    latest_offset: latest,
                }
            })
            .collect()
    }

    // ==================== 保留策略 ====================

    /// 按 retention 策略删除过期/超量的旧 segment（配置承诺兑现）
    ///
    /// - 每个 partition 独立执行；**活跃 segment（最后一段）永不删除**；
    /// - `max_age_ms`：segment 文件 mtime 距今 ≥ 该值 → 删除；**0 = 该策略禁用**；
    /// - `max_bytes`：partition 内 segment 总大小 > 该值 → 从最旧的非活跃段开始删；
    ///   **0 = 该策略禁用**；
    /// - 同时删除对应 `.idx` 索引文件；返回删除的 segment 数。
    ///
    /// 0 = 禁用是语义修正（crash 注入测试踩坑暴露）：旧语义"0 = 全删"配合
    /// retention 任务启动即跑的首轮清理，重启瞬间清光全部历史段——危险默认。
    /// 真想立刻清空，配 1ms 即可等价达成。
    ///
    /// 注意：请求 offset 落在已删除区间的 FETCH 不再返回空（v0.8 与日志
    /// 压实统一的洞语义）——从最早幸存段起读返回幸存数据；消费组应定期
    /// 提交位点避免长期落后于保留窗口。
    pub fn enforce_retention(&self, max_age_ms: u64, max_bytes: u64) -> usize {
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);

        let mut deleted = 0usize;
        let topics = self.list_topics();

        for topic in topics {
            for partition in 0..self.partition_count(&topic) {
                let Some(shard) = self.shard_for(&topic, partition) else {
                    continue;
                };
                let mut g = shard.state.lock().unwrap();
                let segs = self.segments_of_in(&mut g, &topic, partition);
                if segs.len() <= 1 {
                    continue; // 只有活跃段（或没有）：不清理
                }
                let active_path = segs.last().map(|s| s.path.clone()).unwrap_or_default();
                let mut total_size: u64 = segs.iter().map(|s| s.size).sum();

                // 候选 = 非活跃段，最旧在前（size 策略从最旧开始删）
                let mut candidates: Vec<SegmentMeta> = segs
                    .iter()
                    .filter(|s| s.path != active_path)
                    .cloned()
                    .collect();
                candidates.sort_by_key(|s| s.base_offset);

                for seg in candidates {
                    // 0 = 策略禁用，不做该维度判断（见函数注释）
                    let expired = max_age_ms > 0
                        && fs::metadata(&seg.path)
                            .and_then(|m| m.modified())
                            .ok()
                            .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
                            .map(|d| now_ms.saturating_sub(d.as_millis() as u64) >= max_age_ms)
                            .unwrap_or(false);
                    let over_size = max_bytes > 0 && total_size > max_bytes;
                    if !expired && !over_size {
                        continue;
                    }

                    let idx_path = format!("{}.idx", seg.path);
                    let _ = fs::remove_file(&idx_path); // 索引不存在时忽略
                    match fs::remove_file(&seg.path) {
                        Ok(()) => {
                            total_size = total_size.saturating_sub(seg.size);
                            deleted += 1;
                            info!(
                                "[Retention] 删除 segment: {} (size={}B, expired={}, over_size={})",
                                seg.path, seg.size, expired, over_size
                            );
                            g.readers.remove(&seg.path);
                            if let Some(list) = g.segments.as_mut() {
                                list.retain(|m| m.path != seg.path);
                            }
                        }
                        Err(e) => {
                            warn!("[Retention] 删除 segment 失败 {}: {}", seg.path, e);
                        }
                    }
                }
            }
        }

        deleted
    }

    // ==================== 日志压实（v0.8） ====================

    /// 压实 topic：对每个分区执行一轮压实——已关闭段内**每个 key 只保留
    /// 最新版本**（跨段判定，含活跃段；无 key 记录不动；墓碑 = value 空
    /// 或 JSON null，超 `delete_retention_ms` 保留期后删除）。
    ///
    /// 不变量：只删记录不改 offset——幸存记录保留原始 offset，日志出现
    /// 空洞（v0.7 复制路径已确立"留洞合法"，FETCH 按 offset 定位语义
    /// 不变，已提交位点的消费组无感知）；分区 log end offset 永不回退
    /// （最后一条记录必然幸存——它就是自己 key 的最新版）。
    ///
    /// 未启用压实的 topic（无标记）为 no-op（返回空 Vec）。阻塞型离线
    /// 操作（两遍扫描 + 重写全部已关闭段），调用方应放后台线程。
    pub fn compact_topic(
        &self,
        topic: &str,
        delete_retention_ms: u64,
    ) -> Result<Vec<PartitionCompactionStats>> {
        if !self.is_compacted(topic) {
            info!("[Compaction] Topic {} 未启用压实，跳过", topic);
            return Ok(Vec::new());
        }
        let partitions = self.partition_count(topic);
        let mut out = Vec::with_capacity(partitions.max(0) as usize);
        for p in 0..partitions {
            out.push(self.compact_partition(topic, p, delete_retention_ms)?);
        }
        info!(
            "[Compaction] Topic {} 压实完成: {} 分区, 共删 {} 条 / 释放 {} 字节",
            topic,
            out.len(),
            out.iter().map(|s| s.records_removed).sum::<u64>(),
            out.iter()
                .map(|s| s.bytes_before - s.bytes_after)
                .sum::<u64>(),
        );
        Ok(out)
    }

    /// 单分区压实（四阶段；阶段一/二/四在分片锁外，阶段三换入在分片锁内）
    fn compact_partition(
        &self,
        topic: &str,
        partition: i32,
        delete_retention_ms: u64,
    ) -> Result<PartitionCompactionStats> {
        let started = std::time::Instant::now();
        let mut stats = PartitionCompactionStats {
            partition,
            records_scanned: 0,
            records_removed: 0,
            bytes_before: 0,
            bytes_after: 0,
            segments_removed: 0,
            took_ms: 0,
        };
        let Some(shard) = self.shard_for(topic, partition) else {
            stats.took_ms = started.elapsed().as_millis() as u64;
            return Ok(stats);
        };

        struct SegSnap {
            base_offset: i64,
            path: String,
            size: u64,
            reader: Option<Arc<std::sync::Mutex<SegmentReader>>>,
            active: bool,
        }

        // ===== 阶段零：快照（分片锁内）——段列表 + reader 句柄 + 活跃段判定 =====
        let snaps: Vec<SegSnap> = {
            let mut g = shard.state.lock().unwrap();
            let segments = self.segments_of_in(&mut g, topic, partition);
            // 无 writer（重启后未首写）时最后一段视为活跃——保守不压
            let active_base = g
                .writer
                .as_ref()
                .map(|w| w.base_offset())
                .or_else(|| segments.last().map(|s| s.base_offset));
            segments
                .iter()
                .map(|seg| SegSnap {
                    base_offset: seg.base_offset,
                    path: seg.path.clone(),
                    size: seg.size,
                    reader: self.reader_for_in(&mut g, &seg.path),
                    active: active_base == Some(seg.base_offset),
                })
                .collect()
        };

        // 上一轮崩溃残留的 clean/trash 清理（best-effort；scan 不认这些
        // 后缀，残留只是脏不致错）。命名约定：clean 主文件 = `{path}.clean`
        // （其索引自然为 `{path}.clean.idx` / `{path}.clean.tidx`，与
        // SegmentWriter 的 `{path}.idx` 拼法一致）；trash = 换出文件加 `.trash`
        for s in &snaps {
            for suffix in [
                "clean",
                "clean.idx",
                "clean.tidx",
                "trash",
                "idx.trash",
                "tidx.trash",
            ] {
                let _ = fs::remove_file(format!("{}.{}", s.path, suffix));
            }
        }

        // ===== 阶段一：key → 最新 offset 映射（reader 锁内分窗读，锁外累计） =====
        // offset 分区内全局单调 → 无条件覆盖即得每 key 最大 offset（最新版），
        // 与扫描顺序无关。活跃段一并入图（旧段里被活跃段新版本超越的 key
        // 本轮即可压掉）。误留方向性安全：误删才是错。
        let mut latest_for_key: HashMap<Vec<u8>, i64> = HashMap::new();
        for snap in &snaps {
            let Some(reader) = &snap.reader else { continue };
            let mut off = snap.base_offset;
            loop {
                let chunk = {
                    let mut r = reader.lock().unwrap();
                    r.read_from(off, 4 << 20)?
                };
                if chunk.is_empty() {
                    break;
                }
                for m in &chunk {
                    stats.records_scanned += 1;
                    if let Some(k) = m.key.as_deref() {
                        if !k.is_empty() {
                            latest_for_key.insert(k.as_bytes().to_vec(), m.offset);
                        }
                    }
                }
                off = chunk.last().unwrap().offset + 1;
            }
        }
        if latest_for_key.is_empty() && snaps.iter().all(|s| s.active) {
            stats.took_ms = started.elapsed().as_millis() as u64;
            return Ok(stats); // 没有关闭段：无事可做
        }

        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);

        // ===== 阶段二：重写已关闭段（分片锁外，clean 三件套临时文件） =====
        // 统计增量全部携带在 Rewrite 里，阶段三换入**成功才记账**——
        // 失败/跳过的段对 stats 零影响（下轮重新计入）。
        enum Rewrite {
            /// 换入 clean 文件
            Replace {
                clean_log: String,
                old_size: u64,
                clean_size: u64,
                removed: u64,
            },
            /// 段内记录全部压掉 → 整段删除
            Empty { old_size: u64, removed: u64 },
        }
        let mut rewrites: Vec<(i64, Rewrite)> = Vec::new();

        /// 三件套逐个 live→trash；全部成功才视为完成（失败时已移走的就地
        /// 回滚）。idx/tidx 不存在视为成功（老数据）。
        fn trash_triple(live: &str, trash_files: &mut Vec<String>) -> bool {
            let mut done: Vec<String> = Vec::new();
            for p in [
                live.to_string(),
                format!("{}.idx", live),
                format!("{}.tidx", live),
            ] {
                if !Path::new(&p).exists() {
                    continue;
                }
                let t = format!("{}.trash", p);
                if fs::rename(&p, &t).is_ok() {
                    done.push(t);
                } else {
                    for t in done.drain(..) {
                        let back = t.strip_suffix(".trash").unwrap_or(&t).to_string();
                        let _ = fs::rename(&t, back);
                    }
                    return false;
                }
            }
            trash_files.extend(done);
            true
        }

        for snap in &snaps {
            if snap.active || snap.reader.is_none() {
                continue;
            }
            let reader = snap.reader.as_ref().unwrap();
            let clean_log = format!("{}.clean", snap.path);
            let mut writer =
                match SegmentWriter::create(&clean_log, snap.base_offset, self.index_interval) {
                    Ok(w) => w,
                    Err(e) => {
                        warn!(
                            "[Compaction] 创建 clean 文件失败 {} : {}，跳过该段",
                            clean_log, e
                        );
                        continue;
                    }
                };
            let mut kept: u64 = 0;
            let mut removed: u64 = 0;
            let mut failed = false;
            let mut off = snap.base_offset;
            'seg: loop {
                let chunk = {
                    let mut r = reader.lock().unwrap();
                    r.read_from(off, 4 << 20)?
                };
                if chunk.is_empty() {
                    break;
                }
                // 幸存判定：无 key → 留；有 key → 仅最新版留，
                // 但墓碑（value 空 / JSON null）最新版超过保留期 → 删
                let survivors: Vec<ReplicatedRecord<'_>> = chunk
                    .iter()
                    .filter_map(|m| {
                        let keep = match m.key.as_deref() {
                            Some(k) if !k.is_empty() => {
                                if latest_for_key.get(k.as_bytes()) != Some(&m.offset) {
                                    false
                                } else {
                                    let v = m.value.get().as_bytes();
                                    let tombstone = v.is_empty() || v == b"null";
                                    let age = now_ms.saturating_sub(m.timestamp.max(0) as u64);
                                    !(tombstone && age >= delete_retention_ms)
                                }
                            }
                            _ => true,
                        };
                        if keep {
                            kept += 1;
                            Some(ReplicatedRecord {
                                offset: m.offset,
                                timestamp: m.timestamp,
                                key: m.key.as_deref(),
                                value: m.value.get().as_bytes(),
                            })
                        } else {
                            removed += 1;
                            None
                        }
                    })
                    .collect();
                if !survivors.is_empty() {
                    if let Some(e) = writer.append_rewrite_batch(&survivors).1 {
                        warn!("[Compaction] 重写 {} 失败: {}，跳过该段", snap.path, e);
                        failed = true;
                        break 'seg;
                    }
                }
                off = chunk.last().unwrap().offset + 1;
            }
            // 半成品 clean 三件套清理（失败/不划算/空段共用）
            let discard_clean = |clean_log: &str| {
                let _ = fs::remove_file(clean_log);
                let _ = fs::remove_file(format!("{}.idx", clean_log));
                let _ = fs::remove_file(format!("{}.tidx", clean_log));
            };
            if failed {
                discard_clean(&clean_log);
                continue;
            }
            if kept == 0 {
                discard_clean(&clean_log);
                rewrites.push((
                    snap.base_offset,
                    Rewrite::Empty {
                        old_size: snap.size,
                        removed,
                    },
                ));
                continue;
            }
            // 换入前落盘（防掉电：换入但内容只在 page cache = 数据丢失窗口）
            if let Err(e) = writer.flush() {
                warn!(
                    "[Compaction] clean 文件 fsync 失败 {}: {}，跳过该段",
                    clean_log, e
                );
                discard_clean(&clean_log);
                continue;
            }
            let clean_size = writer.file_size();
            // 省不足 10% 不换（避免稳态下无谓的重写 churn；页缓存级浪费可接受）
            if snap.size > 0 && clean_size * 10 > snap.size * 9 {
                discard_clean(&clean_log);
                continue;
            }
            rewrites.push((
                snap.base_offset,
                Rewrite::Replace {
                    clean_log,
                    old_size: snap.size,
                    clean_size,
                    removed,
                },
            ));
        }

        // ===== 阶段三：原子换入（分片锁内；rename 三件套 + 缓存失效） =====
        // 整个换入在一个临界区内完成：并发 FETCH 快照到的要么全旧要么全新。
        // Windows 上 rename 打开中的文件会失败（in-flight reader 持旧 fd）
        // → 该段本轮跳过，残留 .clean 下轮清理；Linux rename 照常成功，
        // 旧 fd 继续读旧 inode（等价快照读，下次 FETCH 换新文件）。
        let mut trash_files: Vec<String> = Vec::new();
        {
            let mut g = shard.state.lock().unwrap();
            let mut segs = self.segments_of_in(&mut g, topic, partition);
            for (base, rw) in &rewrites {
                let Some(seg) = segs.iter_mut().find(|s| s.base_offset == *base) else {
                    continue; // 快照后段被删（retention 并发）：跳过
                };
                let live = seg.path.clone();
                g.readers.remove(&live); // 缓存不再发新引用

                match rw {
                    Rewrite::Empty { old_size, removed } => {
                        if trash_triple(&live, &mut trash_files) {
                            segs.retain(|s| s.base_offset != *base);
                            stats.bytes_before += old_size;
                            stats.records_removed += removed;
                            stats.segments_removed += 1;
                        } else {
                            warn!("[Compaction] 删空段 {} 失败（文件被占用），下轮重试", live);
                        }
                    }
                    Rewrite::Replace {
                        clean_log,
                        old_size,
                        clean_size,
                        removed,
                    } => {
                        let log_trash = format!("{}.trash", live);
                        let swapped = fs::rename(&live, &log_trash).is_ok()
                            && fs::rename(clean_log, &live).is_ok();
                        if swapped {
                            trash_files.push(log_trash);
                            // 双索引：live→trash、clean→live；clean 侧失败就回滚留旧
                            // （slot 粗化只损性能不损正确性）。
                            // clean idx/tidx = `{path}.clean.{idx,tidx}`（writer 拼法）
                            for suf in ["idx", "tidx"] {
                                let l = format!("{}.{}", live, suf);
                                let c = format!("{}.clean.{}", live, suf);
                                if !Path::new(&c).exists() {
                                    continue;
                                }
                                let t = format!("{}.trash", l);
                                if Path::new(&l).exists() {
                                    if fs::rename(&l, &t).is_ok() {
                                        if fs::rename(&c, &l).is_err() {
                                            let _ = fs::rename(&t, &l);
                                        } else {
                                            trash_files.push(t);
                                        }
                                    }
                                } else if fs::rename(&c, &l).is_ok() {
                                    // 原段无该索引文件（历史数据）：直接换上
                                }
                            }
                            seg.size = *clean_size;
                            stats.bytes_before += old_size;
                            stats.bytes_after += clean_size;
                            stats.records_removed += removed;
                        } else if fs::rename(&log_trash, &live).is_ok() {
                            // clean→live 失败的回滚已就位；残留 clean 下轮清
                            warn!(
                                "[Compaction] 换入 {} 失败（旧文件被占用），保留原段，下轮重试",
                                live
                            );
                        } else {
                            warn!("[Compaction] 换入 {} 失败且无法回滚，人工检查", live);
                        }
                    }
                }
            }
            g.segments = Some(segs);
        }

        // ===== 阶段四：清理 trash（锁外 best-effort；失败留待下轮） =====
        for t in &trash_files {
            if let Err(e) = fs::remove_file(t) {
                warn!("[Compaction] 清理 trash 失败 {}: {}（下轮重试）", t, e);
            }
        }

        stats.took_ms = started.elapsed().as_millis() as u64;
        Ok(stats)
    }

    // ==================== 元数据 ====================

    /// 扫描分区目录获取所有 Segment
    pub fn scan_segments_internal(&self, topic: &str, partition: i32) -> Vec<SegmentMeta> {
        let partition_dir = self.partition_path(topic, partition);
        let path = Path::new(&partition_dir);

        if !path.exists() {
            return Vec::new();
        }

        let mut segments: Vec<SegmentMeta> = Vec::new();

        if let Ok(entries) = fs::read_dir(path) {
            for entry in entries.flatten() {
                let file_path = entry.path();
                if file_path.extension().and_then(|s| s.to_str()) == Some("log") {
                    if let Some(base_offset) = SegmentMeta::offset_from_path(&file_path) {
                        let metadata = fs::metadata(&file_path).ok();
                        let size = metadata.as_ref().map(|m| m.len()).unwrap_or(0);
                        segments.push(SegmentMeta {
                            base_offset,
                            path: file_path.to_string_lossy().to_string(),
                            size,
                        });
                    }
                }
            }
        }

        segments.sort_by_key(|s| s.base_offset);
        segments
    }

    /// 列出所有 Topic
    pub fn list_topics(&self) -> Vec<String> {
        let topics_dir = format!("{}/topics", self.data_dir);
        let path = Path::new(&topics_dir);

        if !path.exists() {
            return Vec::new();
        }

        fs::read_dir(path)
            .map(|entries| {
                entries
                    .filter_map(|e| e.ok())
                    .filter(|e| e.path().is_dir())
                    .filter_map(|e| e.file_name().to_str().map(String::from))
                    .collect()
            })
            .unwrap_or_default()
    }

    /// 获取 Topic 的分区数（带缓存）。
    ///
    /// PRODUCE/FETCH/CONNECT 热路径调用；分区只经 `create_topic` 变更
    /// （append 不再隐式创建分区目录），缓存无失效问题，
    /// 首次访问扫一次磁盘，之后 O(1)。
    pub fn partition_count(&self, topic: &str) -> i32 {
        {
            let meta = self.meta.read().unwrap();
            if let Some(n) = meta.partition_counts.get(topic) {
                return *n;
            }
        }
        let scanned = self.scan_partition_count(topic);
        let mut meta = self.meta.write().unwrap();
        meta.partition_counts.insert(topic.to_string(), scanned);
        scanned
    }

    /// 磁盘扫描 Topic 的分区数（不经过缓存）
    fn scan_partition_count(&self, topic: &str) -> i32 {
        let partition_dir = format!("{}/topics/{}", self.data_dir, topic);
        let path = Path::new(&partition_dir);

        if !path.exists() {
            return 0;
        }

        fs::read_dir(path)
            .map(|entries| {
                entries
                    .filter_map(|e| e.ok())
                    .filter(|e| e.path().is_dir())
                    .count() as i32
            })
            .unwrap_or_default()
    }

    /// 创建 Topic（幂等 修复；普通语义，不启用压实）
    pub fn create_topic(&self, topic: &str, partitions: i32) -> Result<()> {
        self.create_topic_with(topic, partitions, false)
    }

    /// 创建 Topic（幂等 修复；可带压实标记，v0.8）
    ///
    /// - Topic 不存在：创建全部分区及初始 segment；
    /// - Topic 已存在：**不重建、不动已有数据**；请求分区数更大时只增补缺失的分区；
    /// - compact=true：落盘 `{topic_dir}/compacted` 空标记文件（已存在时
    ///   跳过）；compact=false **不移除**已有标记（关闭压实需人工删标记，
    ///   自动关闭是危险语义）。标记幂等、重启可见、is_compacted 直查。
    pub fn create_topic_with(&self, topic: &str, partitions: i32, compact: bool) -> Result<()> {
        let topic_dir = format!("{}/topics/{}", self.data_dir, topic);
        let existing = self.scan_partition_count(topic);

        if existing > 0 {
            if partitions > existing {
                for partition in existing..partitions {
                    let partition_dir = format!("{}/{}", topic_dir, partition);
                    fs::create_dir_all(&partition_dir)?;
                    let segment_path = format!("{}/{:020}.log", partition_dir, 0);
                    if !Path::new(&segment_path).exists() {
                        SegmentWriter::create(&segment_path, 0, self.index_interval)?;
                    }
                }
                info!(
                    "Topic {} 已存在，扩充分区: {} -> {}",
                    topic, existing, partitions
                );
            } else {
                info!("Topic {} 已存在（{} 分区），跳过创建", topic, existing);
            }
        } else {
            fs::create_dir_all(&topic_dir)?;

            for partition in 0..partitions {
                let partition_dir = format!("{}/{}", topic_dir, partition);
                fs::create_dir_all(&partition_dir)?;

                // 创建初始 segment
                let segment_path = format!("{}/{:020}.log", partition_dir, 0);
                if !Path::new(&segment_path).exists() {
                    SegmentWriter::create(&segment_path, 0, self.index_interval)?;
                }
            }
            info!("创建 Topic: {} with {} partitions", topic, partitions);
        }

        // 压实标记（v0.8）：空文件存在即启用；开启幂等，关闭不自动
        if compact {
            let marker = format!("{}/compacted", topic_dir);
            if !Path::new(&marker).exists() {
                fs::File::create(&marker)
                    .with_context(|| format!("创建压实标记失败: {}", marker))?;
                info!("[Compaction] Topic {} 启用日志压实", topic);
            }
        }

        // 元数据注册：分区数与磁盘对齐（扩充分区后为准）+ 预注册空分片
        // （writer/segments 惰性恢复——首次 append/fetch 时从磁盘加载）
        let total = partitions.max(existing);
        let mut meta = self.meta.write().unwrap();
        meta.partition_counts.insert(topic.to_string(), total);
        let entry = meta.shards.entry(topic.to_string()).or_default();
        for p in 0..total {
            entry
                .entry(p)
                .or_insert_with(|| Arc::new(ShardEntry::new()));
        }
        Ok(())
    }

    /// Topic 是否启用日志压实（v0.8）：`{topic_dir}/compacted` 标记存在即真。
    /// 直查文件不缓存——只被压实触发路径调用（低频），缓存反而要管失效。
    pub fn is_compacted(&self, topic: &str) -> bool {
        Path::new(&format!("{}/topics/{}/compacted", self.data_dir, topic)).exists()
    }

    /// 测试辅助：分区 segment 列表（走分片缓存路径）
    #[cfg(test)]
    fn segments_of(&self, topic: &str, partition: i32) -> Vec<SegmentMeta> {
        match self.shard_for(topic, partition) {
            Some(shard) => {
                let mut g = shard.state.lock().unwrap();
                self.segments_of_in(&mut g, topic, partition)
            }
            None => Vec::new(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::raw_json;
    use serde_json::json;
    use tempfile::tempdir;

    #[test]
    fn test_shard_stats_in_out() {
        // v0.6.1 统计原子回归锁：append/append_items 计入 in，fetch 计入 out，
        // bytes 口径 = key + value 字节数，空 fetch 不计
        let dir = tempdir().unwrap();
        let store = LogStore::new(dir.path().to_str().unwrap(), 1024 * 1024, false, 100).unwrap();
        store.create_topic("t", 1).unwrap();

        let v1 = raw_json(&json!({"a": 1})); // {"a":1} = 7 字节
        let v2 = raw_json(&json!({"b": 22})); // {"b":22} = 8 字节
        store
            .append(
                "t",
                0,
                &Message {
                    offset: 0,
                    key: Some("k".into()),
                    value: v1.clone(),
                    timestamp: 0,
                },
                false,
            )
            .unwrap();
        let items = vec![crate::protocol::BatchItem {
            key: Some("kk"),
            value: v2.get().as_bytes(),
        }];
        store.append_items("t", 0, &items, 0, false);

        let msgs = store.fetch("t", 0, 0, 1_000_000).unwrap();
        assert_eq!(msgs.len(), 2);
        store.fetch("t", 0, 5, 1_000_000).unwrap(); // 空，不计出站

        let snap = store.metrics_snapshot();
        assert_eq!(snap.len(), 1);
        let s = &snap[0];
        assert_eq!((s.topic.as_str(), s.partition), ("t", 0));
        assert_eq!(s.msgs_in, 2);
        assert_eq!(s.bytes_in, (1 + 7) + (2 + 8) as u64);
        assert_eq!(s.msgs_out, 2);
        assert_eq!(s.bytes_out, s.bytes_in);
        assert_eq!(s.latest_offset, 1);
    }

    #[test]
    fn test_partition_notify_stable_identity() {
        // v0.6 长轮询回归锁：同分区的通知器必须同一实例（挂起方与写入方
        // 各自取一次，漂移=永远不唤醒）；分区不存在 → None
        let dir = tempdir().unwrap();
        let store = LogStore::new(dir.path().to_str().unwrap(), 1024 * 1024, false, 100).unwrap();
        store.create_topic("t", 1).unwrap();

        let n1 = store.partition_notify("t", 0).unwrap();
        let n2 = store.partition_notify("t", 0).unwrap();
        assert!(Arc::ptr_eq(&n1, &n2), "同分区通知器必须同一实例");
        assert!(
            store.partition_notify("t", 9).is_none(),
            "不存在分区无通知器"
        );

        // 写入后通知器不换实例（append 路径不重建分片）
        store
            .append(
                "t",
                0,
                &Message {
                    offset: 0,
                    key: None,
                    value: raw_json(&json!({})),
                    timestamp: 1,
                },
                false,
            )
            .unwrap();
        let n3 = store.partition_notify("t", 0).unwrap();
        assert!(Arc::ptr_eq(&n1, &n3));
    }

    #[test]
    fn test_log_store_append_fetch() {
        let dir = tempdir().unwrap();
        let data_dir = dir.path().to_str().unwrap();

        let store = LogStore::new(data_dir, 1024 * 1024, false, 1000).unwrap();

        store.create_topic("test-topic", 3).unwrap();

        let msg = Message {
            offset: 0,
            key: Some("key1".to_string()),
            value: raw_json(&json!({"data": "test"})),
            timestamp: 1234567890,
        };

        let offset = store.append("test-topic", 0, &msg, false).unwrap();
        assert_eq!(offset, 0);

        let messages = store.fetch("test-topic", 0, 0, 1000).unwrap();
        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0].key, Some("key1".to_string()));
    }

    #[test]
    fn test_create_topic_idempotent_preserves_data() {
        // 回归：对已有数据的 topic 重复 create_topic 不得破坏数据/重置 offset
        let dir = tempdir().unwrap();
        let data_dir = dir.path().to_str().unwrap();

        let store = LogStore::new(data_dir, 1024 * 1024, false, 1000).unwrap();
        store.create_topic("t", 1).unwrap();

        for i in 0..5 {
            store
                .append(
                    "t",
                    0,
                    &Message {
                        offset: 0,
                        key: None,
                        value: raw_json(&json!({"seq": i})),
                        timestamp: 1700000000,
                    },
                    false,
                )
                .unwrap();
        }

        // 重复创建（相同分区数）
        store.create_topic("t", 1).unwrap();
        // 重复创建（更少分区数）
        store.create_topic("t", 1).unwrap();

        // offset 必须连续，数据必须完好
        let off = store
            .append(
                "t",
                0,
                &Message {
                    offset: 0,
                    key: None,
                    value: raw_json(&json!({"seq": 99})),
                    timestamp: 1700000001,
                },
                false,
            )
            .unwrap();
        assert_eq!(off, 5, "offset must continue after re-create");

        let msgs = store.fetch("t", 0, 0, 1_000_000).unwrap();
        assert_eq!(msgs.len(), 6);
        assert_eq!(msgs[5].offset, 5);
        assert_eq!(store.latest_offset("t", 0).unwrap(), 5);
    }

    #[test]
    fn test_create_topic_grows_partitions() {
        let dir = tempdir().unwrap();
        let data_dir = dir.path().to_str().unwrap();

        let store = LogStore::new(data_dir, 1024 * 1024, false, 1000).unwrap();
        store.create_topic("t", 1).unwrap();
        assert_eq!(store.partition_count("t"), 1);

        store.create_topic("t", 3).unwrap();
        assert_eq!(store.partition_count("t"), 3);

        // 原分区数据不受影响，新分区可写
        let off = store
            .append(
                "t",
                2,
                &Message {
                    offset: 0,
                    key: None,
                    value: raw_json(&json!({"p": 2})),
                    timestamp: 1700000000,
                },
                false,
            )
            .unwrap();
        assert_eq!(off, 0);
    }

    #[test]
    fn test_segment_rotation_by_size() {
        // 极小 segment_size 触发滚动，offset 跨 segment 连续
        let dir = tempdir().unwrap();
        let data_dir = dir.path().to_str().unwrap();

        let store = LogStore::new(data_dir, 64, false, 2).unwrap();
        store.create_topic("t", 1).unwrap();

        let mut last = -1;
        for i in 0..20 {
            let off = store
                .append(
                    "t",
                    0,
                    &Message {
                        offset: 0,
                        key: Some("k".to_string()),
                        value: raw_json(&json!({"seq": i})),
                        timestamp: 1700000000,
                    },
                    false,
                )
                .unwrap();
            assert_eq!(off, last + 1, "offset must stay contiguous across segments");
            last = off;
        }

        let msgs = store.fetch("t", 0, 0, 1_000_000).unwrap();
        assert_eq!(msgs.len(), 20);
        assert_eq!(msgs[19].offset, 19);
        // latest_offset 走 writer 内存路径，滚动场景下仍正确
        assert_eq!(store.latest_offset("t", 0).unwrap(), 19);
    }

    #[test]
    fn test_sharded_parallel_append_across_partitions() {
        // v0.4 分片锁回归：多分区并发写入互不阻塞、offset 各自连续
        let dir = tempdir().unwrap();
        let store =
            Arc::new(LogStore::new(dir.path().to_str().unwrap(), 1_048_576, false, 100).unwrap());
        store.create_topic("t", 4).unwrap();

        let mut handles = Vec::new();
        for p in 0..4i32 {
            let store = store.clone();
            handles.push(std::thread::spawn(move || {
                for i in 0..50 {
                    store
                        .append(
                            "t",
                            p,
                            &Message {
                                offset: 0,
                                key: None,
                                value: raw_json(&serde_json::json!({"p": p, "i": i})),
                                timestamp: 1,
                            },
                            false,
                        )
                        .unwrap();
                }
            }));
        }
        for h in handles {
            h.join().unwrap();
        }

        for p in 0..4i32 {
            let msgs = store.fetch("t", p, 0, 10_000_000).unwrap();
            assert_eq!(msgs.len(), 50, "partition {} must have all messages", p);
            assert_eq!(msgs.last().unwrap().offset, 49);
            assert_eq!(store.latest_offset("t", p).unwrap(), 49);
        }
    }

    #[test]
    fn test_append_batch_partial_failure_semantics() {
        // append_batch：全部成功路径返回 offsets + None
        let dir = tempdir().unwrap();
        let store = LogStore::new(dir.path().to_str().unwrap(), 1_048_576, false, 100).unwrap();
        store.create_topic("t", 1).unwrap();

        let msgs: Vec<crate::protocol::BatchMessage> = (0..10)
            .map(|i| crate::protocol::BatchMessage {
                key: None,
                value: raw_json(&json!({"i": i})),
            })
            .collect();
        let (offsets, err) = store.append_batch("t", 0, &msgs, 1_700_000_000, false);
        assert!(err.is_none());
        assert_eq!(offsets, (0..10).collect::<Vec<_>>());

        // 写入结果可读回且 timestamp 递增（base_timestamp + i）
        let msgs_back = store.fetch("t", 0, 0, 10_000).unwrap();
        assert_eq!(msgs_back.len(), 10);
        assert_eq!(msgs_back[0].timestamp, 1_700_000_000);
        assert_eq!(msgs_back[9].timestamp, 1_700_000_009);

        // 分区不存在：空 offsets + 错误
        let (offsets, err) = store.append_batch("t", 9, &msgs, 1, false);
        assert!(err.is_some());
        assert!(offsets.is_empty());
    }

    #[test]
    fn test_append_batch_matches_per_message_append_bytes() {
        // v0.4.1 回归：批量一次写出与逐条 append 的文件字节必须完全一致
        // （帧格式不变，读取端/旧 segment 零影响）
        let mk = |i: i64| {
            vec![
                crate::protocol::BatchMessage {
                    key: Some(format!("k-{}", i)),
                    value: raw_json(&json!({"seq": i, "pad": "x".repeat(37)})),
                },
                crate::protocol::BatchMessage {
                    key: None,
                    value: raw_json(&json!({"seq": i})),
                },
            ]
        };
        let batch: Vec<crate::protocol::BatchMessage> = (0..7).flat_map(mk).collect();

        let d1 = tempdir().unwrap();
        let s1 = LogStore::new(d1.path().to_str().unwrap(), 1_048_576, false, 3).unwrap();
        s1.create_topic("t", 1).unwrap();
        let (offsets, err) = s1.append_batch("t", 0, &batch, 1_700_000_000, false);
        assert!(err.is_none());
        assert_eq!(offsets.last(), Some(&13));

        let d2 = tempdir().unwrap();
        let s2 = LogStore::new(d2.path().to_str().unwrap(), 1_048_576, false, 3).unwrap();
        s2.create_topic("t", 1).unwrap();
        for (i, m) in batch.iter().enumerate() {
            s1_append(&s2, m, 1_700_000_000 + i as i64);
        }

        // 逐字节对比两份 log（同 index_interval 下 idx 布局也应一致）
        let f1 = std::fs::read(d1.path().join("topics/t/0/00000000000000000000.log")).unwrap();
        let f2 = std::fs::read(d2.path().join("topics/t/0/00000000000000000000.log")).unwrap();
        assert_eq!(
            f1, f2,
            "batched write must be byte-identical to per-message append"
        );
        let i1 = std::fs::read(d1.path().join("topics/t/0/00000000000000000000.log.idx")).unwrap();
        let i2 = std::fs::read(d2.path().join("topics/t/0/00000000000000000000.log.idx")).unwrap();
        assert_eq!(i1, i2, "index slots must match");
    }

    /// 测试辅助：经逐条 append 路径写入（与 append_batch 对照）
    fn s1_append(store: &LogStore, m: &crate::protocol::BatchMessage, ts: i64) {
        let msg = Message {
            offset: 0,
            key: m.key.clone(),
            value: m.value.clone(),
            timestamp: ts,
        };
        store.append("t", 0, &msg, false).unwrap();
    }

    #[test]
    fn offset_for_time_cross_segment_and_active_tail() {
        // v0.8 时间戳索引：跨段定位 + 活跃段尾部 + 无命中
        let dir = tempdir().unwrap();
        // segment_size 64B → 频繁滚段；interval 2
        let store = LogStore::new(dir.path().to_str().unwrap(), 64, false, 2).unwrap();
        store.create_topic("t", 1).unwrap();
        for i in 0..10i64 {
            store
                .append(
                    "t",
                    0,
                    &Message {
                        offset: 0,
                        key: None,
                        value: raw_json(&json!({"batch": 1, "i": i})),
                        timestamp: 1000 + i,
                    },
                    false,
                )
                .unwrap();
        }
        for i in 0..10i64 {
            store
                .append(
                    "t",
                    0,
                    &Message {
                        offset: 0,
                        key: None,
                        value: raw_json(&json!({"batch": 2, "i": i})),
                        timestamp: 2000 + i,
                    },
                    false,
                )
                .unwrap();
        }

        // 早于全部 → 首条
        assert_eq!(store.offset_for_time("t", 0, 0).unwrap(), Some((0, 1000)));
        // 段内命中
        assert_eq!(
            store.offset_for_time("t", 0, 1005).unwrap(),
            Some((5, 1005))
        );
        // 两批之间 → 第二批首条（跨段推进：前段全部 < 1500 后进入后段）
        assert_eq!(
            store.offset_for_time("t", 0, 1500).unwrap(),
            Some((10, 2000))
        );
        // 活跃段（最后一段）尾部命中
        assert_eq!(
            store.offset_for_time("t", 0, 2009).unwrap(),
            Some((19, 2009))
        );
        // 晚于全部 → None
        assert_eq!(store.offset_for_time("t", 0, 3000).unwrap(), None);
        // 不存在的分区 → None（错误码由 runtime 层区分）
        assert_eq!(store.offset_for_time("t", 5, 0).unwrap(), None);
    }

    #[test]
    fn test_retention_noop_when_within_limits() {
        // 回归：未超限不删任何东西
        let dir = tempdir().unwrap();
        let store = LogStore::new(dir.path().to_str().unwrap(), 64, false, 2).unwrap();
        store.create_topic("t", 1).unwrap();
        for i in 0..20 {
            store
                .append(
                    "t",
                    0,
                    &Message {
                        offset: 0,
                        key: Some("k".to_string()),
                        value: raw_json(&json!({"seq": i})),
                        timestamp: 1700000000,
                    },
                    false,
                )
                .unwrap();
        }

        let deleted = store.enforce_retention(u64::MAX, u64::MAX);
        assert_eq!(deleted, 0, "nothing should be deleted within limits");

        let msgs = store.fetch("t", 0, 0, 1_000_000).unwrap();
        assert_eq!(msgs.len(), 20, "all messages intact");
    }

    #[test]
    fn test_retention_by_age_deletes_old_segments_keeps_active() {
        // 回归：mtime 超龄的非活跃段删除；活跃段保留。
        // 0=禁用语义词修正后，超龄改用"回拨 mtime 1 小时 + 阈值 1s"制造
        let dir = tempdir().unwrap();
        let store = LogStore::new(dir.path().to_str().unwrap(), 64, false, 2).unwrap();
        store.create_topic("t", 1).unwrap();
        for i in 0..20 {
            store
                .append(
                    "t",
                    0,
                    &Message {
                        offset: 0,
                        key: Some("k".to_string()),
                        value: raw_json(&json!({"seq": i})),
                        timestamp: 1700000000,
                    },
                    false,
                )
                .unwrap();
        }

        // 把全部 segment 的 mtime 回拨 1 小时（等价"段已老化"）
        let partition_dir = dir.path().join("topics").join("t").join("0");
        let aged = std::time::SystemTime::now() - std::time::Duration::from_secs(3600);
        for entry in std::fs::read_dir(&partition_dir).unwrap().flatten() {
            let p = entry.path();
            if p.extension().and_then(|x| x.to_str()) == Some("log") {
                let f = std::fs::OpenOptions::new().write(true).open(&p).unwrap();
                f.set_modified(aged).unwrap();
            }
        }

        let all_msgs = store.fetch("t", 0, 0, 1_000_000).unwrap();
        assert!(all_msgs.len() == 20);

        let deleted = store.enforce_retention(1000, u64::MAX); // 龄超 1s 即删
        assert!(
            deleted > 0,
            "old segments should be deleted (deleted={})",
            deleted
        );

        // 被清理区间的 FETCH 不再返回空（v0.8 与压实统一的洞语义）：
        // 请求 offset 落在已删段 → 从最早幸存段段基起读，返回幸存数据
        // （runtime 的 next_offset 兜底依旧兼容，长轮询也不再先空等）
        let msgs = store.fetch("t", 0, 0, 1_000_000).unwrap();
        assert!(
            !msgs.is_empty(),
            "offsets below window return earliest survivors"
        );

        // .idx 文件随 .log 一并删除，磁盘只剩活跃段一对文件
        let partition_dir = dir.path().join("topics").join("t").join("0");
        let files = std::fs::read_dir(&partition_dir)
            .unwrap()
            .filter_map(|e| e.ok())
            .map(|e| e.path())
            .collect::<Vec<_>>();
        let log_count = files
            .iter()
            .filter(|p| p.extension().and_then(|x| x.to_str()) == Some("log"))
            .count();
        let idx_count = files
            .iter()
            .filter(|p| p.extension().and_then(|x| x.to_str()) == Some("idx"))
            .count();
        assert_eq!(log_count, 1, "only active segment file remains");
        assert_eq!(idx_count, log_count, "idx files cleaned with their logs");

        // 活跃段保留：继续追加 offset 连续；从活跃段起点仍可读
        let off = store
            .append(
                "t",
                0,
                &Message {
                    offset: 0,
                    key: None,
                    value: raw_json(&json!({"seq": 99})),
                    timestamp: 1700000001,
                },
                false,
            )
            .unwrap();
        assert_eq!(off, 20, "append continues on retained active segment");

        let active = store.fetch("t", 0, 19, 1_000_000).unwrap();
        assert!(!active.is_empty(), "active segment still readable");
        assert_eq!(active.last().unwrap().offset, 20);
    }

    #[test]
    fn test_retention_zero_disables_both_policies() {
        // 语义修正回归：0 = 禁用，而非"全删"。
        // 旧语义配合 retention 任务启动即跑的首轮清理（tokio interval 首 tick
        // 立即触发），配置 0 的服务重启瞬间即清光全部历史段——crash 注入
        // 测试实测踩中（12MB 数据重启后只剩活跃段 1MB）
        let dir = tempdir().unwrap();
        let store = LogStore::new(dir.path().to_str().unwrap(), 64, false, 2).unwrap();
        store.create_topic("t", 1).unwrap();
        for i in 0..20 {
            store
                .append(
                    "t",
                    0,
                    &Message {
                        offset: 0,
                        key: Some("k".to_string()),
                        value: raw_json(&json!({"seq": i})),
                        timestamp: 1700000000,
                    },
                    false,
                )
                .unwrap();
        }
        assert!(store.segments_of("t", 0).len() > 1, "多段才有清理对象");

        assert_eq!(store.enforce_retention(0, 0), 0, "双 0 = 全禁用");
        assert_eq!(
            store.enforce_retention(0, u64::MAX),
            0,
            "age=0 = 龄策略禁用"
        );
        assert_eq!(
            store.enforce_retention(u64::MAX, 0),
            0,
            "bytes=0 = 量策略禁用"
        );

        let msgs = store.fetch("t", 0, 0, 1_000_000).unwrap();
        assert_eq!(msgs.len(), 20, "一条不少");
    }

    #[test]
    fn test_active_segment_reader_sees_appends() {
        // 回归（crash 注入测试步骤 6 暴露）：SegmentReader.file_size 是 open()
        // 时快照，被 FETCH 缓存的 reader 会把活跃段后续追加的记录挡在旧边界外
        // ——重启后追加 5 条 ack 到 53700，FETCH 仍只见 53695。
        // 实时跟随消费（follow）同病：首次读取后生产者继续追加，消费者会
        // 卡死在旧边界直到段滚动。read_from 遇 Eof/撕裂时 re-stat 刷新快照。
        let dir = tempdir().unwrap();
        let store = LogStore::new(dir.path().to_str().unwrap(), 1024 * 1024, false, 100).unwrap();
        store.create_topic("t", 1).unwrap();
        for i in 0..3 {
            store
                .append(
                    "t",
                    0,
                    &Message {
                        offset: 0,
                        key: None,
                        value: raw_json(&json!({"i": i})),
                        timestamp: 1,
                    },
                    false,
                )
                .unwrap();
        }
        // 首次 FETCH：缓存活跃段 reader（file_size 快照 = 3 条）
        let msgs = store.fetch("t", 0, 0, 1_000_000).unwrap();
        assert_eq!(msgs.len(), 3);

        // 活跃段追加 3 条后，同一缓存 reader 必须能看到
        for i in 3..6 {
            store
                .append(
                    "t",
                    0,
                    &Message {
                        offset: 0,
                        key: None,
                        value: raw_json(&json!({"i": i})),
                        timestamp: 1,
                    },
                    false,
                )
                .unwrap();
        }
        let msgs = store.fetch("t", 0, 3, 1_000_000).unwrap();
        assert_eq!(msgs.len(), 3, "缓存 reader 必须感知活跃段增长");
        assert_eq!(msgs.last().unwrap().offset, 5);

        // 全量重读完整无缺
        let msgs = store.fetch("t", 0, 0, 1_000_000).unwrap();
        assert_eq!(msgs.len(), 6);
    }

    #[test]
    fn test_fetch_after_rollover_sees_full_inactive_segment() {
        // 回归：reader 在段仍活跃时被缓存（快照偏小），段滚动后该段成为
        // 非活跃段——latest_offset 首扫与 read_from 都不能被旧快照截短，
        // 否则跨段 FETCH 会跳过段尾记录与后续整段
        let dir = tempdir().unwrap();
        let store = LogStore::new(dir.path().to_str().unwrap(), 256, false, 100).unwrap();
        store.create_topic("t", 1).unwrap();
        // 第一段写 3 条（~200B），FETCH 缓存 reader（快照 = 3 条大小）
        for i in 0..3 {
            store
                .append(
                    "t",
                    0,
                    &Message {
                        offset: 0,
                        key: None,
                        value: raw_json(&json!({"i": i})),
                        timestamp: 1,
                    },
                    false,
                )
                .unwrap();
        }
        let _ = store.fetch("t", 0, 0, 10_000).unwrap();

        // 继续写：第一段在 256B 上限内再收 1 条后滚动，第二段接续
        for i in 3..10 {
            store
                .append(
                    "t",
                    0,
                    &Message {
                        offset: 0,
                        key: None,
                        value: raw_json(&json!({"i": i})),
                        timestamp: 1,
                    },
                    false,
                )
                .unwrap();
        }
        assert!(store.segments_of("t", 0).len() >= 2, "应已滚动出多段");

        // 全量拉取：旧快照会把 offset 3 及第二段全部挡掉
        let msgs = store.fetch("t", 0, 0, 1_000_000).unwrap();
        assert_eq!(msgs.len(), 10, "跨段全量必须完整");
        assert_eq!(msgs.last().unwrap().offset, 9);
    }

    #[test]
    fn test_precreated_empty_segment_reader_cache_invalidation() {
        // v0.7.0 灾备现场根因回归：create_topic 为每分区预创建 0 字节 seg0；
        // 若 FETCH/查询在空段期创建了 reader，latest_offset 会把 base_offset(=0)
        // 当作不可变段缓存；写入使段增长后缓存不再失效——fetch 的段门限
        // (req_off > actual_latest) 永久跳过整段，offset>0 全部拉空。
        // 修复：writer 接管段时失效该段 reader 的 latest 缓存。
        let dir = tempdir().unwrap();
        let store = LogStore::new(dir.path().to_str().unwrap(), 1024 * 1024, false, 1000).unwrap();
        store.create_topic("t", 4).unwrap();

        // 空段期 FETCH（现场：备用节点发现后首轮轮询打到空分区）
        for p in 0..4i32 {
            let msgs = store.fetch("t", p, 0, 1_000_000).unwrap();
            assert!(msgs.is_empty());
            // 旁路查询（现场：LIST_TOPICS/metrics 每 2s 打点）
            assert_eq!(store.latest_offset("t", p).unwrap(), -1);
        }

        // 写入：writer 接管预创建空段（此处触发缓存失效）
        for p in 0..4i32 {
            for i in 0..3_000 {
                store
                    .append(
                        "t",
                        p,
                        &Message {
                            offset: 0,
                            key: None,
                            value: raw_json(&json!({"i": i})),
                            timestamp: 1,
                        },
                        false,
                    )
                    .unwrap();
            }
        }

        // 各分区 offset>0 必须可读（现场：p1/p2/p3 从第一条之后永久拉空）
        for p in 0..4i32 {
            let msgs = store.fetch("t", p, 1, 1_000_000).unwrap();
            assert!(!msgs.is_empty(), "p{} offset=1 拉空——空段期缓存未失效", p);
            assert_eq!(msgs[0].offset, 1);
            assert_eq!(msgs.last().unwrap().offset, 2_999);
            assert_eq!(store.latest_offset("t", p).unwrap(), 2_999);
        }
    }

    #[test]
    fn test_concurrent_produce_fetch_budget_stuck_repro() {
        // 现场形态并发复刻：生产者线程全速 append_items（100/批）持续写，
        // 消费者线程轮询 FETCH（4MB 预算、从上次 next 续拉，即复制端形态），
        // 期间周期性 latest_offset（复刻 LIST_TOPICS/metrics 的旁路调用）。
        // 结束后从各分区停止点续拉必须能到最新——现场症状是复制永久卡死。
        use std::sync::Arc;
        use std::time::{Duration, Instant};

        let dir = tempdir().unwrap();
        let store = Arc::new(
            LogStore::new(dir.path().to_str().unwrap(), 256 * 1024 * 1024, false, 1000).unwrap(),
        );
        store.create_topic("t", 4).unwrap();

        let stop_at = Instant::now() + Duration::from_secs(4);
        let s1 = store.clone();
        let producer = std::thread::spawn(move || {
            let mut seq: i64 = 0;
            let pad = "x".repeat(190);
            let mut raws: Vec<Box<serde_json::value::RawValue>> = Vec::new();
            while Instant::now() < stop_at {
                raws.clear();
                for _ in 0..100 {
                    raws.push(raw_json(&serde_json::json!({"seq": seq, "pad": pad})));
                    seq += 1;
                }
                let items: Vec<crate::protocol::BatchItem<'_>> = raws
                    .iter()
                    .map(|r| crate::protocol::BatchItem {
                        key: None,
                        value: r.get().as_bytes(),
                    })
                    .collect();
                for p in 0..4i32 {
                    s1.append_items("t", p, &items, 1, false);
                }
            }
        });

        let s2 = store.clone();
        let consumer = std::thread::spawn(move || {
            let mut next = [0i64; 4];
            let mut last_report = Instant::now() - Duration::from_secs(2);
            while Instant::now() < stop_at {
                for p in 0..4usize {
                    let msgs = s2.fetch("t", p as i32, next[p], 4 * 1024 * 1024).unwrap();
                    if let Some(last) = msgs.last() {
                        next[p] = last.offset + 1;
                    }
                }
                // 复刻 LIST_TOPICS/metrics 旁路（每 ~2s 一次 latest_offset）
                if last_report.elapsed() >= Duration::from_secs(2) {
                    for p in 0..4usize {
                        let _ = s2.latest_offset("t", p as i32).unwrap();
                    }
                    last_report = Instant::now();
                }
            }
            next
        });

        producer.join().unwrap();
        let next = consumer.join().unwrap();

        // 生产停止后：各分区从停止点续拉必须能到最新。
        // 空应答按复制端语义重试（100ms 轮询）：瞬时空（游标快照滞后一轮
        // Eof 刷新）可恢复；缓存投毒类 bug 永不愈合，重试也会失败。
        for p in 0..4usize {
            let latest = store.latest_offset("t", p as i32).unwrap();
            let mut off = next[p];
            let start = off;
            let mut rounds = 0;
            while off <= latest {
                let msgs = store.fetch("t", p as i32, off, 4 * 1024 * 1024).unwrap();
                if msgs.is_empty() {
                    std::thread::sleep(Duration::from_millis(100));
                    let retry = store.fetch("t", p as i32, off, 4 * 1024 * 1024).unwrap();
                    if retry.is_empty() {
                        // 失败现场 dump：磁盘上的段文件实况（名字+长度），
                        // 二分 writer 没落盘 vs reader 读不到
                        let pdir = dir.path().join("topics").join("t").join(p.to_string());
                        eprintln!(
                            "=== p{} 卡死现场 dump（off={} start={} latest={} rounds={}）===",
                            p, off, start, latest, rounds
                        );
                        if let Ok(rd) = std::fs::read_dir(&pdir) {
                            for e in rd.flatten() {
                                let path = e.path();
                                if path.extension().map(|x| x == "log").unwrap_or(false) {
                                    let data = std::fs::read(&path).unwrap_or_default();
                                    let (mut cnt, mut first, mut last) = (0i64, None, None);
                                    let mut pos = 0usize;
                                    while pos + 8 <= data.len() {
                                        let flen = u32::from_be_bytes([
                                            data[pos],
                                            data[pos + 1],
                                            data[pos + 2],
                                            data[pos + 3],
                                        ])
                                            as usize;
                                        if flen < 12 || pos + 4 + flen > data.len() {
                                            break; // 撕裂尾
                                        }
                                        let b = pos + 8; // 跳过 len+crc，body 首字段即 i64 offset
                                        if b + 8 <= pos + 4 + flen {
                                            let off = i64::from_be_bytes([
                                                data[b],
                                                data[b + 1],
                                                data[b + 2],
                                                data[b + 3],
                                                data[b + 4],
                                                data[b + 5],
                                                data[b + 6],
                                                data[b + 7],
                                            ]);
                                            if first.is_none() {
                                                first = Some(off);
                                            }
                                            last = Some(off);
                                            cnt += 1;
                                        }
                                        pos += 4 + flen;
                                    }
                                    eprintln!(
                                        "  {} len={} records={} first={:?} last={:?}",
                                        path.display(),
                                        data.len(),
                                        cnt,
                                        first,
                                        last
                                    );
                                }
                            }
                        } else {
                            eprintln!("  读目录失败: {}", pdir.display());
                        }
                        std::thread::sleep(Duration::from_secs(1));
                        let late = store.fetch("t", p as i32, off, 4 * 1024 * 1024).unwrap();
                        eprintln!(
                            "  +1s 后复拉: {} 条（首={}）latest_now={}",
                            late.len(),
                            late.first().map(|m| m.offset).unwrap_or(-1),
                            store.latest_offset("t", p as i32).unwrap()
                        );
                        panic!(
                            "p{} 卡死：停在 {}（起点 {}，latest {}，rounds {}）",
                            p, off, start, latest, rounds
                        );
                    }
                    off = retry.last().unwrap().offset + 1;
                } else {
                    off = msgs.last().unwrap().offset + 1;
                }
                rounds += 1;
            }
            assert_eq!(off, latest + 1, "p{} 必须追到最新", p);
        }
    }

    #[test]
    fn test_fetch_budget_stop_then_append_then_resume() {
        // 现场复现（v0.7.0 远程灾备压测）：复制端第一次 FETCH 被 max_bytes
        // 预算截停在活跃段中部（seq_cursor 停在段中间、file_size 快照过期），
        // 之后写端继续追加——从游标位置续拉必须能读到新数据。
        // 现场症状：第一轮预算窗口（如 0..18,477）可读，其后整段永远拉空。
        let dir = tempdir().unwrap();
        let store = LogStore::new(dir.path().to_str().unwrap(), 1024 * 1024, false, 1000).unwrap();
        store.create_topic("t", 1).unwrap();
        for i in 0..5_000 {
            store
                .append(
                    "t",
                    0,
                    &Message {
                        offset: 0,
                        key: None,
                        value: raw_json(&json!({"i": i})),
                        timestamp: 1,
                    },
                    false,
                )
                .unwrap();
        }

        // 小预算首拉：截停在段中部（远小于已写数据量）
        let first = store.fetch("t", 0, 0, 20_000).unwrap();
        assert!(!first.is_empty());
        let stop = first.last().unwrap().offset + 1;
        assert!(stop < 5_000, "首拉应被预算截停，stop={}", stop);

        // 写端继续追加（同段）
        for i in 5_000..10_000 {
            store
                .append(
                    "t",
                    0,
                    &Message {
                        offset: 0,
                        key: None,
                        value: raw_json(&json!({"i": i})),
                        timestamp: 1,
                    },
                    false,
                )
                .unwrap();
        }

        // 从截停点续拉：必须读到数据（现场此步返回空 → 复制永久卡死）
        let second = store.fetch("t", 0, stop, 20_000).unwrap();
        assert!(!second.is_empty(), "预算截停后续拉不能为空");
        assert_eq!(second[0].offset, stop);
    }

    #[test]
    fn test_fetch_budget_stop_then_append_then_resume_after_roll() {
        // 同上，但续写把首段滚掉：截停点落在非活跃段中部，跨段续拉
        // 必须完整（最新 offset 一致、无洞、不空）
        let dir = tempdir().unwrap();
        // 段上限 64KB：~90 条/段（value ~700B）
        let store = LogStore::new(dir.path().to_str().unwrap(), 64 * 1024, false, 100).unwrap();
        store.create_topic("t", 1).unwrap();
        let mk = |i: i64| Message {
            offset: 0,
            key: None,
            value: raw_json(&json!({"i": i, "pad": "x".repeat(600)})),
            timestamp: 1,
        };
        for i in 0..300 {
            store.append("t", 0, &mk(i), false).unwrap();
        }
        // 首拉预算只够 ~30 条 → 截停段 0 中部
        let first = store.fetch("t", 0, 0, 20_000).unwrap();
        let stop = first.last().unwrap().offset + 1;
        assert!(stop > 0 && stop < 90, "应截停段 0 中部，stop={}", stop);

        // 续写把段 0 滚掉
        for i in 300..2_000 {
            store.append("t", 0, &mk(i), false).unwrap();
        }
        assert!(store.segments_of("t", 0).len() > 2, "应已滚动多段");

        // 从截停点续拉到最新：连续无洞
        let mut got = 0usize;
        let mut off = stop;
        loop {
            let batch = store.fetch("t", 0, off, 1_000_000).unwrap();
            if batch.is_empty() {
                break;
            }
            assert_eq!(batch[0].offset, off, "续拉起点必须精确");
            got += batch.len();
            off = batch.last().unwrap().offset + 1;
            assert!(off <= 2_000);
        }
        assert_eq!(off, 2_000, "必须拉到最新，实际停在 {}（got={}）", off, got);
    }

    #[test]
    fn test_flush_handles_snapshot_then_concurrent_append() {
        // flush 去全局锁的模式回归：锁内快照句柄 → 锁外 fsync 期间并发追加
        // ——fsync 与追加写安全共存，数据完整无缺，崩溃窗口语义不变
        let dir = tempdir().unwrap();
        let store = LogStore::new(dir.path().to_str().unwrap(), 1024 * 1024, false, 100).unwrap();
        store.create_topic("t", 1).unwrap();
        for i in 0..3 {
            store
                .append(
                    "t",
                    0,
                    &Message {
                        offset: 0,
                        key: None,
                        value: raw_json(&json!({"i": i})),
                        timestamp: 1,
                    },
                    false,
                )
                .unwrap();
        }

        // 锁内快照（无 I/O）
        let handles = store.flush_handles();
        assert_eq!(handles.len(), 1, "单分区单活跃 writer");
        assert!(handles[0].0.contains("t"), "key 应为 topic-partition");

        // "锁外"：快照之后、fsync 之前继续追加（模拟周期 flush 与生产并发）
        for i in 3..6 {
            store
                .append(
                    "t",
                    0,
                    &Message {
                        offset: 0,
                        key: None,
                        value: raw_json(&json!({"i": i})),
                        timestamp: 1,
                    },
                    false,
                )
                .unwrap();
        }
        for (_, data, index, tidx) in &handles {
            data.sync_all().unwrap();
            if let Some(idx) = index {
                idx.sync_all().unwrap();
            }
            if let Some(t) = tidx {
                t.sync_all().unwrap();
            }
        }

        // 数据完整：fsync 前的 3 条 + 快照后追加的 3 条
        let msgs = store.fetch("t", 0, 0, 1_000_000).unwrap();
        assert_eq!(msgs.len(), 6);
        assert_eq!(msgs.last().unwrap().offset, 5);
    }

    #[test]
    fn test_retention_by_size_deletes_oldest_first() {
        // 回归：总量超限 → 从最旧的非活跃段开始删
        let dir = tempdir().unwrap();
        let store = LogStore::new(dir.path().to_str().unwrap(), 64, false, 2).unwrap();
        store.create_topic("t", 1).unwrap();
        for i in 0..20 {
            store
                .append(
                    "t",
                    0,
                    &Message {
                        offset: 0,
                        key: Some("k".to_string()),
                        value: raw_json(&json!({"seq": i})),
                        timestamp: 1700000000,
                    },
                    false,
                )
                .unwrap();
        }

        // 限量 200B：每段 ~90B，应删到只剩活跃段（可能一两段）
        let deleted = store.enforce_retention(u64::MAX, 200);
        assert!(deleted > 0, "size policy should delete old segments");

        // 追加仍然连续（活跃段未被误删）
        let off = store
            .append(
                "t",
                0,
                &Message {
                    offset: 0,
                    key: None,
                    value: raw_json(&json!({"seq": 99})),
                    timestamp: 1700000002,
                },
                false,
            )
            .unwrap();
        assert_eq!(off, 20);
    }

    #[test]
    fn test_fetch_across_segments_with_cache_after_rotation() {
        // 回归：segment/reader 缓存在滚动后必须正确失效与重建
        let dir = tempdir().unwrap();
        let store = LogStore::new(dir.path().to_str().unwrap(), 64, false, 2).unwrap();
        store.create_topic("t", 1).unwrap();

        // 第一批：读一次（填充缓存）→ 继续写触发滚动 → 再读
        for i in 0..8 {
            store
                .append(
                    "t",
                    0,
                    &Message {
                        offset: 0,
                        key: Some("k".to_string()),
                        value: raw_json(&json!({"seq": i})),
                        timestamp: 1700000000,
                    },
                    false,
                )
                .unwrap();
        }
        let first = store.fetch("t", 0, 0, 1_000_000).unwrap();
        assert_eq!(first.len(), 8);

        for i in 8..20 {
            store
                .append(
                    "t",
                    0,
                    &Message {
                        offset: 0,
                        key: Some("k".to_string()),
                        value: raw_json(&json!({"seq": i})),
                        timestamp: 1700000000,
                    },
                    false,
                )
                .unwrap();
        }

        // 缓存命中路径上的跨段读取必须看到新 segment 的数据
        let second = store.fetch("t", 0, 0, 1_000_000).unwrap();
        assert_eq!(second.len(), 20, "cache must reflect rotation");
        assert_eq!(second[19].offset, 19);

        // 从中段 offset 读起也必须跨段连续
        let mid = store.fetch("t", 0, 9, 1_000_000).unwrap();
        assert_eq!(mid.first().unwrap().offset, 9);
        assert_eq!(mid.len(), 11);
    }

    #[test]
    fn test_seq_cursor_matches_index_path() {
        //  延伸回归：顺序游标缓存路径与索引定位路径结果一致。
        // 逐条小预算顺序读（每次都命中游标）拼起来的结果，必须等于
        // 一次性大预算读（索引路径）+ 重置 reader 后从任意点再读。
        let dir = tempdir().unwrap();
        let store = LogStore::new(dir.path().to_str().unwrap(), 1_048_576, false, 4).unwrap();
        store.create_topic("t", 1).unwrap();
        for i in 0..100 {
            store
                .append(
                    "t",
                    0,
                    &Message {
                        offset: 0,
                        key: Some("k".to_string()),
                        value: raw_json(&json!({"seq": i})),
                        timestamp: 1700000000,
                    },
                    false,
                )
                .unwrap();
        }

        // 顺序逐条读（游标路径）：预算恰好 1 条
        let mut seq_all = Vec::new();
        let mut off = 0i64;
        loop {
            let batch = store.fetch("t", 0, off, 240).unwrap();
            if batch.is_empty() {
                break;
            }
            seq_all.push(batch[0].offset);
            off = batch[0].offset + 1;
        }
        assert_eq!(
            seq_all,
            (0..100).collect::<Vec<_>>(),
            "sequential cursor reads must cover all"
        );

        // 索引路径对照：一次性读全部
        let whole = store.fetch("t", 0, 0, 10_000_000).unwrap();
        let whole_offsets: Vec<i64> = whole.iter().map(|m| m.offset).collect();
        assert_eq!(whole_offsets, seq_all);

        // 交错读：游标被别的 offset 打断后回退重读，仍然正确
        let jump = store.fetch("t", 0, 50, 10_000_000).unwrap();
        assert_eq!(jump.first().unwrap().offset, 50);
        assert_eq!(jump.len(), 50);
        let back = store.fetch("t", 0, 7, 240).unwrap(); // 与游标不连续 → 索引路径
        assert_eq!(back[0].offset, 7);
        let resume = store.fetch("t", 0, 8, 240).unwrap(); // 也不连续 → 仍正确
        assert_eq!(resume[0].offset, 8);
    }

    /// 复制写入（v0.7.0）：原始 offset/timestamp 保留、幂等去重、前跳容洞
    #[test]
    fn test_append_replicated_batch() {
        let dir = tempdir().unwrap();
        let store = LogStore::new(dir.path().to_str().unwrap(), 1024 * 1024, false, 100).unwrap();
        store.create_topic("t", 1).unwrap();

        // 1) 正常续写：offset 0..3，timestamp 各异（不本地分配）
        let recs: Vec<ReplicatedRecord<'_>> = (0..3)
            .map(|i| ReplicatedRecord {
                offset: i,
                timestamp: 1_700_000_000 + i * 777, // 非连续时间戳
                key: Some("rk"),
                value: br#"{"r":1}"#,
            })
            .collect();
        let next = store.append_replicated_batch("t", 0, &recs).unwrap();
        assert_eq!(next, 3);

        let msgs = store.fetch("t", 0, 0, 1_000_000).unwrap();
        assert_eq!(msgs.len(), 3);
        for (i, m) in msgs.iter().enumerate() {
            assert_eq!(m.offset, i as i64);
            assert_eq!(
                m.timestamp,
                1_700_000_000 + i as i64 * 777,
                "原始 timestamp 必须保留"
            );
            assert_eq!(m.key.as_deref(), Some("rk"));
        }

        // 2) 幂等去重：重放 0..3（已写过）+ 追加 3..5 → 只有 3、4 落盘
        let mut replay: Vec<ReplicatedRecord<'_>> = recs.clone();
        replay.extend((3..5).map(|i| ReplicatedRecord {
            offset: i,
            timestamp: 1_700_000_000 + i * 777,
            key: Some("rk"),
            value: br#"{"r":1}"#,
        }));
        let next = store.append_replicated_batch("t", 0, &replay).unwrap();
        assert_eq!(next, 5);
        assert_eq!(store.fetch("t", 0, 0, 1_000_000).unwrap().len(), 5);

        // 3) 前跳容洞：从 5 直跳 10（primary 删了 5..10）→ 日志有洞，
        //    fetch 按位定位语义不变，latest = 12
        let hole: Vec<ReplicatedRecord<'_>> = (10..13)
            .map(|i| ReplicatedRecord {
                offset: i,
                timestamp: i,
                key: None,
                value: br#"{"h":1}"#,
            })
            .collect();
        let next = store.append_replicated_batch("t", 0, &hole).unwrap();
        assert_eq!(next, 13);
        let after = store.fetch("t", 0, 6, 1_000_000).unwrap();
        assert_eq!(after.first().unwrap().offset, 10, "洞后首条从跳转点开始");
        assert_eq!(store.latest_offset("t", 0).unwrap(), 12);
        assert_eq!(store.earliest_offset("t", 0), 0);
    }

    /// earliest_offset（v0.7.0）：空分区 0；有数据后 = 最老 segment base
    #[test]
    fn test_earliest_offset() {
        let dir = tempdir().unwrap();
        let store = LogStore::new(dir.path().to_str().unwrap(), 1024 * 1024, false, 100).unwrap();
        store.create_topic("t", 1).unwrap();
        assert_eq!(store.earliest_offset("t", 0), 0, "全新分区 earliest = 0");
        assert_eq!(store.earliest_offset("t", 9), 0, "不存在分区 = 0");

        for i in 0..5 {
            store
                .append(
                    "t",
                    0,
                    &Message {
                        offset: 0,
                        key: None,
                        value: raw_json(&json!({"i": i})),
                        timestamp: 0,
                    },
                    false,
                )
                .unwrap();
        }
        assert_eq!(store.earliest_offset("t", 0), 0);
    }

    /// 复制水位前跳（v0.7.0）：primary 已删区间且无新消息时的纯水位推进——
    /// 不写任何记录，后续复制写入从新水位继续，不产生重复
    #[test]
    fn test_advance_replication_watermark() {
        let dir = tempdir().unwrap();
        let store = LogStore::new(dir.path().to_str().unwrap(), 1024 * 1024, false, 100).unwrap();
        store.create_topic("t", 1).unwrap();

        let recs: Vec<ReplicatedRecord<'_>> = (0..3)
            .map(|i| ReplicatedRecord {
                offset: i,
                timestamp: i,
                key: None,
                value: br#"{"a":1}"#,
            })
            .collect();
        store.append_replicated_batch("t", 0, &recs).unwrap();

        // 前跳到 10（primary 删了 3..10）：幂等（≤ 水位 no-op）、只前进
        store.advance_replication_watermark("t", 0, 10).unwrap();
        store.advance_replication_watermark("t", 0, 4).unwrap(); // 后退 no-op
        assert_eq!(
            store.latest_offset("t", 0).unwrap(),
            9,
            "水位前跳后 latest = 9"
        );

        // 后续写入从 10 续写，fetch 无重复（3..10 是洞，不产生记录）
        let tail: Vec<ReplicatedRecord<'_>> = (10..12)
            .map(|i| ReplicatedRecord {
                offset: i,
                timestamp: i,
                key: None,
                value: br#"{"b":1}"#,
            })
            .collect();
        let next = store.append_replicated_batch("t", 0, &tail).unwrap();
        assert_eq!(next, 12);

        let msgs = store.fetch("t", 0, 3, 1_000_000).unwrap();
        assert_eq!(msgs.len(), 2, "洞区间 3..10 无记录");
        assert_eq!(msgs[0].offset, 10);
        assert_eq!(msgs[1].offset, 11);
    }

    // ==================== 日志压实（v0.8） ====================

    /// 压实测试辅助：小 segment_size 逼出多段
    fn compact_store(dir: &tempfile::TempDir, segment_size: u64) -> LogStore {
        LogStore::new(dir.path().to_str().unwrap(), segment_size, false, 4).unwrap()
    }

    fn put(store: &LogStore, topic: &str, key: Option<&str>, value: &str, ts: i64) {
        store
            .append(
                topic,
                0,
                &Message {
                    offset: 0,
                    key: key.map(String::from),
                    value: raw_json(&serde_json::from_str::<serde_json::Value>(value).unwrap()),
                    timestamp: ts,
                },
                false,
            )
            .unwrap();
    }

    #[test]
    fn test_compaction_keeps_latest_per_key_with_gaps() {
        let dir = tempdir().unwrap();
        // 记录 ~41B + 100B 段 → 每段 3 条、10 条滚 4 段
        let store = compact_store(&dir, 100);
        store.create_topic_with("ct", 1, true).unwrap();
        assert!(store.is_compacted("ct"));
        assert!(!store.is_compacted("nope"));

        // k1 五版(0..=4) + k2 三版(5..=7) + 两条无 key(8,9)；时间戳递增
        for i in 0..5 {
            put(
                &store,
                "ct",
                Some("k1"),
                &format!(r#"{{"v":{}}}"#, i),
                1000 + i,
            );
        }
        for i in 0..3 {
            put(
                &store,
                "ct",
                Some("k2"),
                &format!(r#"{{"v":{}}}"#, i),
                2000 + i,
            );
        }
        put(&store, "ct", None, r#"{"n":1}"#, 3000);
        put(&store, "ct", None, r#"{"n":2}"#, 3001);

        let before = store.fetch("ct", 0, 0, 1 << 20).unwrap();
        assert_eq!(before.len(), 10);
        let segs_before = store.segments_of("ct", 0).len();
        assert!(
            segs_before >= 3,
            "小段必须滚出多段，实际 {} 段",
            segs_before
        );

        let stats = store.compact_topic("ct", 86_400_000).unwrap();
        assert_eq!(stats.len(), 1);
        let s = &stats[0];
        assert!(
            s.records_removed >= 6,
            "至少压掉 k1×4 + k2×2，实际 {}",
            s.records_removed
        );
        assert!(s.bytes_before > s.bytes_after);

        // 压实后：每 key 只剩最新版 + 无 key 全保留，offset 保持原值（有洞）
        let after = store.fetch("ct", 0, 0, 1 << 20).unwrap();
        assert_eq!(after.len(), 4, "k1最新 + k2最新 + 两条无 key");
        let mut by_key: Vec<(Option<String>, i64, i64)> = after
            .iter()
            .map(|m| (m.key.clone(), m.offset, m.timestamp))
            .collect();
        by_key.sort_by_key(|(_, _, ts)| *ts);
        assert_eq!(
            by_key[0],
            (Some("k1".into()), 4, 1004),
            "k1 最新版 offset=4"
        );
        assert_eq!(
            by_key[1],
            (Some("k2".into()), 7, 2002),
            "k2 最新版 offset=7"
        );
        assert_eq!(by_key[2].0, None);
        assert_eq!(by_key[3].0, None);

        // 水位不变（最后一条必然幸存）
        assert_eq!(store.latest_offset("ct", 0).unwrap(), 9);

        // 已提交位点在洞上 → fetch 返回下一条幸存（0..4 全是 k1 旧版 → k1@4）
        let from_hole = store.fetch("ct", 0, 2, 1 << 20).unwrap();
        assert_eq!(from_hole[0].offset, 4, "洞上的位点跳到下一条幸存");
        // 纯洞区间（k1@4 与 k2@7 之间 5..6 是洞）→ k2@7
        let from_gap = store.fetch("ct", 0, 6, 1 << 20).unwrap();
        assert_eq!(from_gap[0].offset, 7);

        // 幂等：再压一轮 → 0 删除（稳态 10% 规则/已最新）
        let stats2 = store.compact_topic("ct", 86_400_000).unwrap();
        assert_eq!(stats2[0].records_removed, 0, "第二轮幂等");
        let after2 = store.fetch("ct", 0, 0, 1 << 20).unwrap();
        assert_eq!(after2.len(), 4);
    }

    #[test]
    fn test_compaction_tombstone_delete_retention() {
        let dir = tempdir().unwrap();
        let store = compact_store(&dir, 100);
        store.create_topic_with("tb", 1, true).unwrap();
        // 时间戳用真实 epoch 量级（现在附近），墓碑龄才有意义
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as i64;

        put(&store, "tb", Some("gone"), r#"{"v":1}"#, now - 10_000);
        put(&store, "tb", Some("stay"), r#"{"v":1}"#, now - 10_000);
        // 墓碑 = JSON null
        put(&store, "tb", Some("gone"), "null", now - 5_000);
        put(&store, "tb", Some("stay"), "null", now - 1_000);

        // 长保留期（24h）：两个墓碑龄都 < 24h → 都保留，两个旧版被压掉
        let stats = store.compact_topic("tb", 86_400_000).unwrap();
        assert_eq!(stats[0].records_removed, 2, "两个旧版被压掉");
        let msgs = store.fetch("tb", 0, 0, 1 << 20).unwrap();
        assert_eq!(msgs.len(), 2, "两个墓碑都保留");
        assert_eq!(msgs[0].key.as_deref(), Some("gone"));
        assert_eq!(msgs[1].key.as_deref(), Some("stay"));

        // 短保留期（0）：龄 >= 0 恒真 → 关闭段里的墓碑被删（活跃段的
        // stay 墓碑不受影响——活跃段永不压）
        let stats = store.compact_topic("tb", 0).unwrap();
        assert!(stats[0].records_removed >= 1, "关闭段墓碑超保留期被删");
        let msgs = store.fetch("tb", 0, 0, 1 << 20).unwrap();
        assert_eq!(msgs.len(), 1, "只剩活跃段里的 stay 墓碑");
        // 水位仍不变（latest 不回退，消费位点安全）
        assert_eq!(store.latest_offset("tb", 0).unwrap(), 3);
    }

    #[test]
    fn test_compaction_noop_for_plain_topic() {
        let dir = tempdir().unwrap();
        let store = compact_store(&dir, 300);
        store.create_topic("plain", 1).unwrap(); // 未启用压实
        put(&store, "plain", Some("k"), r#"{"v":0}"#, 1);
        put(&store, "plain", Some("k"), r#"{"v":1}"#, 2);

        let stats = store.compact_topic("plain", 86_400_000).unwrap();
        assert!(stats.is_empty(), "未标记 topic no-op");
        let msgs = store.fetch("plain", 0, 0, 1 << 20).unwrap();
        assert_eq!(msgs.len(), 2, "普通 topic 数据不动");
    }

    #[test]
    fn test_compaction_removes_fully_superseded_segment() {
        let dir = tempdir().unwrap();
        // 记录 ~45B > 40B 段 → 每段恰好 1 条（滚动判定是 size<=limit 才续写，
        // 段大小必须小于单记录才能 1 条/段）
        let store = compact_store(&dir, 40);
        store.create_topic_with("one", 1, true).unwrap();
        // 段0: k=old；段1..: k=final 多版
        put(&store, "one", Some("k"), r#"{"who":"old"}"#, 1);
        for i in 0..3 {
            put(
                &store,
                "one",
                Some("k"),
                &format!(r#"{{"who":"final{}"}}"#, i),
                2 + i,
            );
        }
        let segs_before = store.segments_of("one", 0).len();
        assert!(segs_before >= 4);

        let stats = store.compact_topic("one", 86_400_000).unwrap();
        assert!(stats[0].segments_removed >= 1, "整段压空必须删段");

        let msgs = store.fetch("one", 0, 0, 1 << 20).unwrap();
        assert_eq!(msgs.len(), 1, "只剩 k 最新版");
        assert_eq!(msgs[0].key.as_deref(), Some("k"));
        assert_eq!(msgs[0].offset, 3);
    }

    #[test]
    fn test_compaction_survives_restart_and_keeps_semantics() {
        // 重开（新 LogStore 实例同目录）：压实标记可见、压实后的段可读、
        // 洞语义不破
        let dir = tempdir().unwrap();
        {
            let store = compact_store(&dir, 100);
            store.create_topic_with("rs", 1, true).unwrap();
            for i in 0..4 {
                put(
                    &store,
                    "rs",
                    Some("k"),
                    &format!(r#"{{"v":{}}}"#, i),
                    100 + i,
                );
            }
            let stats = store.compact_topic("rs", 86_400_000).unwrap();
            assert!(stats[0].records_removed >= 3);
        }
        let store2 = compact_store(&dir, 100);
        assert!(store2.is_compacted("rs"), "重启后压实标记仍可见");
        let msgs = store2.fetch("rs", 0, 0, 1 << 20).unwrap();
        assert_eq!(msgs.len(), 1);
        assert_eq!(msgs[0].offset, 3, "幸存记录 offset 原值");
        assert_eq!(store2.latest_offset("rs", 0).unwrap(), 3);
        // 重启后可继续生产
        put(&store2, "rs", Some("k"), r#"{"v":9}"#, 200);
        let msgs = store2.fetch("rs", 0, 0, 1 << 20).unwrap();
        assert_eq!(msgs.len(), 2);
        assert_eq!(msgs[1].offset, 4);
    }

    #[test]
    fn test_durable_concurrent_appends() {
        // durable 并发回归锁：多线程并发 durable 追加同一/跨分区——
        // 全部在有限时间完成，offset 连续不重不漏，数据完整
        // （内核对同 inode 并发 fsync 自动合并，即天然组提交）
        let dir = tempdir().unwrap();
        let store = Arc::new(LogStore::new(
            dir.path().to_str().unwrap(),
            1024 * 1024,
            false,
            100,
        )
        .unwrap());
        store.create_topic("t", 4).unwrap();

        const THREADS_PER_PARTITION: usize = 6; // > 每轮组大小，逼出多轮
        const PER_THREAD: usize = 50;
        let mut handles = Vec::new();
        for p in 0..4i32 {
            for t in 0..THREADS_PER_PARTITION {
                let s = Arc::clone(&store);
                handles.push(std::thread::spawn(move || {
                    for i in 0..PER_THREAD {
                        let v = raw_json(&json!({ "p": p, "t": t, "i": i }));
                        s.append(
                            "t",
                            p,
                            &Message {
                                offset: 0,
                                key: Some(format!("k{}", t)),
                                value: v,
                                timestamp: 0,
                            },
                            true, // durable → 数据文件 fsync 路径
                        )
                        .unwrap();
                    }
                }));
            }
        }
        for h in handles {
            h.join().unwrap(); // 死锁时测试超时挂死，即失败
        }

        for p in 0..4i32 {
            let msgs = store.fetch("t", p, 0, 10_000_000).unwrap();
            assert_eq!(msgs.len(), THREADS_PER_PARTITION * PER_THREAD);
            for (i, m) in msgs.iter().enumerate() {
                assert_eq!(m.offset, i as i64, "offset 连续不重不漏");
            }
        }
    }

    #[test]
    fn test_durable_mixed_with_acks1() {
        // durable 与 acks=1 混跑：durable fsync 在分片锁外执行，
        // acks=1 追加不得被 durable 流的 fsync 停住
        let dir = tempdir().unwrap();
        let store = Arc::new(LogStore::new(
            dir.path().to_str().unwrap(),
            1024 * 1024,
            false,
            100,
        )
        .unwrap());
        store.create_topic("t", 1).unwrap();

        let dur = Arc::clone(&store);
        let durable_thread = std::thread::spawn(move || {
            for i in 0..200 {
                let v = raw_json(&json!({ "d": i }));
                dur.append(
                    "t",
                    0,
                    &Message { offset: 0, key: None, value: v, timestamp: 0 },
                    true,
                )
                .unwrap();
            }
        });
        let fast = Arc::clone(&store);
        let fast_thread = std::thread::spawn(move || {
            for i in 0..2000 {
                let v = raw_json(&json!({ "f": i }));
                fast.append(
                    "t",
                    0,
                    &Message { offset: 0, key: None, value: v, timestamp: 0 },
                    false, // acks=1：不等 fsync
                )
                .unwrap();
            }
        });
        durable_thread.join().unwrap();
        fast_thread.join().unwrap();

        let msgs = store.fetch("t", 0, 0, 10_000_000).unwrap();
        assert_eq!(msgs.len(), 2200);
        for (i, m) in msgs.iter().enumerate() {
            assert_eq!(m.offset, i as i64);
        }
    }

    #[test]
    fn test_durable_batch_and_reopen() {
        // append_items 批量 durable + 重启（同目录重开）：数据与索引一致
        // ——durable 只 fsync 数据文件，索引滞后由打开时校验/重建兜底
        let dir = tempdir().unwrap();
        {
            let store = LogStore::new(dir.path().to_str().unwrap(), 1024 * 1024, false, 100)
                .unwrap();
            store.create_topic("t", 2).unwrap();
            for round in 0..30 {
                for p in 0..2i32 {
                    let values: Vec<String> = (0..10)
                        .map(|i| format!(r#"{{"r":{}}}"#, round * 10 + i))
                        .collect();
                    let items: Vec<crate::protocol::BatchItem> = values
                        .iter()
                        .map(|v| crate::protocol::BatchItem {
                            key: Some("bk"),
                            value: v.as_bytes(),
                        })
                        .collect();
                    let (offsets, err) = store.append_items("t", p, &items, 0, true);
                    assert!(err.is_none());
                    assert_eq!(offsets.len(), 10);
                }
            }
        } // drop：关闭所有文件句柄
        let store2 = LogStore::new(dir.path().to_str().unwrap(), 1024 * 1024, false, 100)
            .unwrap();
        for p in 0..2i32 {
            let msgs = store2.fetch("t", p, 0, 10_000_000).unwrap();
            assert_eq!(msgs.len(), 300);
            for (i, m) in msgs.iter().enumerate() {
                assert_eq!(m.offset, i as i64);
            }
        }
    }

    // ===== Span 直通读取 =====

    /// 把 fetch_span 结果经 0x10 编码-解析还原成逐条消息（客户端真实路径），
    /// 与 fetch() 直接比对
    fn span_messages(s: &SpanFetchResult, topic: &str, partition: i32) -> Vec<Message> {
        let resp = crate::protocol::ServerMessage::FetchResponseSpan {
            topic: topic.to_string(),
            partition,
            next_offset: s.next_offset,
            count: s.count as u32,
            spans: s.blocks.clone(),
        };
        let bin = crate::protocol::binfmt::encode_server(&resp, true, false).unwrap();
        match crate::protocol::binfmt::parse_server(&bin).unwrap() {
            crate::protocol::ServerMessage::FetchResponse { messages, .. } => messages,
            other => panic!("expected FetchResponse, got {:?}", other),
        }
    }

    fn assert_same_messages(a: &[Message], b: &[Message]) {
        assert_eq!(a.len(), b.len(), "条数不一致: {:?} vs {:?}", a.len(), b.len());
        for (ma, mb) in a.iter().zip(b.iter()) {
            assert_eq!(ma.offset, mb.offset);
            assert_eq!(ma.key, mb.key);
            assert_eq!(ma.value.get(), mb.value.get());
            assert_eq!(ma.timestamp, mb.timestamp);
        }
    }

    #[test]
    fn test_fetch_span_equivalence_basic() {
        // 混合 key/无 key、多轮 append（活跃段增长路径）、各种起点/预算：
        // span（经 0x10 roundtrip）与 fetch 逐条完全等价
        let dir = tempdir().unwrap();
        let store = LogStore::new(dir.path().to_str().unwrap(), 1024 * 1024, false, 100).unwrap();
        store.create_topic("sp", 1).unwrap();
        for i in 0..12 {
            let key = if i % 3 == 0 {
                None
            } else {
                Some(format!("k{}", i % 2))
            };
            put(
                &store,
                "sp",
                key.as_deref(),
                &format!(r#"{{"i":{}}}"#, i),
                1000 + i as i64,
            );
        }
        // 等价性矩阵
        for start in [0i64, 1, 5, 11, 12, 20] {
            for budget in [1_000_000i32, 100, 50] {
                let fetch_m = store.fetch("sp", 0, start, budget).unwrap();
                let span = store.fetch_span("sp", 0, start, budget).unwrap().unwrap();
                assert_same_messages(&fetch_m, &span_messages(&span, "sp", 0));
                // next_offset 语义一致
                let fetch_next = fetch_m.last().map(|m| m.offset + 1).unwrap_or(start);
                assert_eq!(span.next_offset, fetch_next, "start={} budget={}", start, budget);
            }
        }

        // 活跃段增长：reader file_size 快照滞后，新 append 的记录仍要能读到
        // （refresh_file_size_if_grown 路径）
        for i in 12..20 {
            put(&store, "sp", None, &format!(r#"{{"i":{}}}"#, i), 2000 + i as i64);
        }
        let span = store.fetch_span("sp", 0, 12, 1_000_000).unwrap().unwrap();
        assert_eq!(span.count, 8, "增长后的新记录全部可见");
        assert_eq!(span.next_offset, 20);

        // raw 是磁盘原样字节：offset 0 起的 span == 首段 .log 文件前缀
        let span0 = store.fetch_span("sp", 0, 0, 1_000_000).unwrap().unwrap();
        assert_eq!(span0.blocks.len(), 1, "1MB 段不跨段");
        let log_path = dir
            .path()
            .join("topics/sp/0/00000000000000000000.log");
        let disk = std::fs::read(log_path).unwrap();
        assert!(
            disk.starts_with(&span0.blocks[0].raw),
            "span 必须是 .log 原始字节直通"
        );

        // span 与 fetch 交错读（共享 seq_cursor 不能互相污染）
        let a = store.fetch("sp", 0, 0, 60).unwrap();
        let s = store.fetch_span("sp", 0, a.last().unwrap().offset + 1, 1_000_000)
            .unwrap()
            .unwrap();
        let b = store.fetch("sp", 0, 0, 1_000_000).unwrap();
        assert_eq!(
            a.len() + span_messages(&s, "sp", 0).len(),
            b.len(),
            "交错读拼起来必须是全量"
        );

        // 统计口径：msgs_out 计数与 fetch 路径一致（重开 store 清零统计）
        let store2 = LogStore::new(dir.path().to_str().unwrap(), 1024 * 1024, false, 100).unwrap();
        store2.fetch("sp", 0, 0, 1_000_000).unwrap();
        let snap_fetch = store2.metrics_snapshot();
        let store3 = LogStore::new(dir.path().to_str().unwrap(), 1024 * 1024, false, 100).unwrap();
        store3.fetch_span("sp", 0, 0, 1_000_000).unwrap().unwrap();
        let snap_span = store3.metrics_snapshot();
        assert_eq!(snap_fetch[0].msgs_out, snap_span[0].msgs_out);
        assert_eq!(snap_fetch[0].bytes_out, snap_span[0].bytes_out);
    }

    #[test]
    fn test_fetch_span_cross_segment_budget() {
        // 小段逼出多段：跨段 = 多块；预算截断与 fetch 同口径（同 max_bytes
        // 返回同消息集）
        let dir = tempdir().unwrap();
        let store = compact_store(&dir, 120);
        store.create_topic("x", 1).unwrap();
        for i in 0..15 {
            put(&store, "x", Some("kk"), &format!(r#"{{"i":{}}}"#, i), i);
        }
        assert!(
            store.segments_of("x", 0).len() >= 3,
            "小段必须滚出多段，实际 {}",
            store.segments_of("x", 0).len()
        );

        let span = store.fetch_span("x", 0, 0, 1_000_000).unwrap().unwrap();
        assert!(
            span.blocks.len() >= 3,
            "跨段应产生多块，实际 {}",
            span.blocks.len()
        );
        assert_eq!(span.count, 15);
        assert_eq!(span.next_offset, 15);
        // 块首 offset 单调
        let starts: Vec<i64> = span.blocks.iter().map(|b| b.start_offset).collect();
        assert!(starts.windows(2).all(|w| w[0] < w[1]));

        // 预算截断等价
        for budget in [200i32, 150, 100] {
            let fetch_m = store.fetch("x", 0, 0, budget).unwrap();
            // 注意：先 fetch 再 span 会共享 seq_cursor，重开起点避开启点缓存
            // 差异——两者都从 0 读时走索引定位，语义一致
            let span2 = store.fetch_span("x", 0, 0, budget).unwrap().unwrap();
            assert_same_messages(&fetch_m, &span_messages(&span2, "x", 0));
        }

        // 中段起点（跨过第一段）
        let fetch_m = store.fetch("x", 0, 6, 1_000_000).unwrap();
        let span3 = store.fetch_span("x", 0, 6, 1_000_000).unwrap().unwrap();
        assert_same_messages(&fetch_m, &span_messages(&span3, "x", 0));
        assert_eq!(span3.next_offset, 15);
    }

    #[test]
    fn test_fetch_span_after_compaction_holes() {
        // 压实留洞：字节连续但 offset 跳跃；洞上起点 → 下一条幸存记录
        let dir = tempdir().unwrap();
        let store = compact_store(&dir, 100);
        store.create_topic_with("ct", 1, true).unwrap();
        for i in 0..5 {
            put(&store, "ct", Some("k1"), &format!(r#"{{"v":{}}}"#, i), 1000 + i);
        }
        for i in 0..3 {
            put(&store, "ct", Some("k2"), &format!(r#"{{"v":{}}}"#, i), 2000 + i);
        }
        put(&store, "ct", None, r#"{"n":1}"#, 3000);
        put(&store, "ct", None, r#"{"n":2}"#, 3001);

        let stats = store.compact_topic("ct", 86_400_000).unwrap();
        assert!(stats[0].records_removed >= 6);

        for start in [0i64, 2, 4, 5, 6, 7, 8, 9, 10] {
            let fetch_m = store.fetch("ct", 0, start, 1 << 20).unwrap();
            let span = store.fetch_span("ct", 0, start, 1 << 20).unwrap().unwrap();
            assert_same_messages(&fetch_m, &span_messages(&span, "ct", 0));
            // next_offset 期望值与 runtime 逐条路径同式
            let fetch_next = fetch_m
                .last()
                .map(|m| m.offset + 1)
                .unwrap_or_else(|| store.earliest_offset("ct", 0).max(start));
            assert_eq!(span.next_offset, fetch_next, "start={}", start);
        }
        // 具体洞语义抽查：start=2 → k1@4；start=6 → k2@7
        let s2 = store.fetch_span("ct", 0, 2, 1 << 20).unwrap().unwrap();
        assert_eq!(span_messages(&s2, "ct", 0)[0].offset, 4);
        let s6 = store.fetch_span("ct", 0, 6, 1 << 20).unwrap().unwrap();
        assert_eq!(span_messages(&s6, "ct", 0)[0].offset, 7);
    }

    #[test]
    fn test_fetch_span_empty_and_missing() {
        // 空 topic / 超水位起点：count=0，next_offset = max(earliest, offset)
        let dir = tempdir().unwrap();
        let store = LogStore::new(dir.path().to_str().unwrap(), 1024 * 1024, false, 100).unwrap();
        store.create_topic("e", 1).unwrap();

        let s = store.fetch_span("e", 0, 0, 1_000_000).unwrap().unwrap();
        assert_eq!(s.count, 0);
        assert!(s.blocks.is_empty());
        assert_eq!(s.next_offset, 0);

        put(&store, "e", None, r#"{"a":1}"#, 1);
        let s2 = store.fetch_span("e", 0, 5, 1_000_000).unwrap().unwrap();
        assert_eq!(s2.count, 0, "起点超水位返回空");
        assert_eq!(s2.next_offset, 5, "追平场景 earliest<=offset 取 max");

        // 不存在的分区（shard 未注册）：空结果而非错误
        let s3 = store.fetch_span("e", 7, 0, 1_000_000).unwrap().unwrap();
        assert_eq!(s3.count, 0);
    }
}
