//! Segment 文件存储
//!
//! Segment 是存储消息的物理文件，按 offset 顺序追加写入。
//!
//! ## 记录格式
//!
//! v2（当前写入格式）：
//! ```text
//! [frame_len: 4B BE u32][crc32: 4B BE][body]
//! body = [offset: 8B][timestamp: 8B][key_len: 4B (-1=无key)][key][value_len: 4B][value]
//! frame_len = 4 (crc) + body.len()
//! ```
//! crc32 覆盖整个 body。读取时逐条校验；写入中途崩溃残留的撕裂记录在
//! writer 重新打开时被截断到最后一条完整记录。
//!
//! v1（legacy，只读兼容）：
//! body 字段直接拼接，无帧头、无校验。打开 segment 时自动探测格式：
//! 首条记录能按 v2 解析且 CRC 通过则视为 v2，否则视为 v1。
//! v1 segment 不再追加写入（调用方通过 `needs_rotation()` 检测并滚动新 v2 segment）。
//!
//! ## 索引机制
//! - 每个 Segment 配有一个 .idx 稀疏索引文件
//! - 写入端与重建端使用同一规则：段内第 N（1-based, N % index_interval == 0）
//!   条消息写入一个 slot，保证重建结果与在线写入一致
//! - Slot 结构：[offset: i64][physical_pos: u64]，mmap 读取，二分查找 O(log n)
//! - v0.8 时间戳索引：同规则维护 `.log.tidx`（slot = [timestamp: i64][offset: i64]，
//!   与 .idx slot 同触发点成对写入），支撑"按时间查 offset"（offset_for_time）；
//!   升级兼容：旧数据无 .tidx 时重建（缺 .idx 同 policy），升级前历史段缺失的
//!   slot 只降低定位粒度、不影响正确性（slot 自带 (ts, offset)，独立可用）

use anyhow::{bail, Context, Result};
use byteorder::{BigEndian, WriteBytesExt};
use std::fs::{File, OpenOptions};
use std::io::{BufReader, Read, Seek, SeekFrom, Write};
use std::path::Path;
use std::sync::Arc;
use tracing::{debug, info, warn};

use crate::protocol::{BatchItem, Message};

/// Slot 大小：offset(8) + physical_pos(8) = 16 bytes
pub const SLOT_SIZE: usize = 16;

/// 单条记录（含帧头）的最大尺寸，超过视为损坏
pub(crate) const MAX_RECORD_FRAME: u32 = 64 * 1024 * 1024;

/// v2 帧最小长度：crc(4) + offset(8) + timestamp(8) + key_len(4) + value_len(4)
const MIN_FRAME_LEN: u32 = 28;

// ---------------------------------------------------------------------------
// CRC32（IEEE 802.3，与 zip/ethernet 一致）
// ---------------------------------------------------------------------------

/// 计算 CRC32（IEEE）
///
/// 委托 crc32fast：x86 有 SSE4.2 时走 `_mm_crc32_u64`（8 字节/指令），
/// aarch64 走 CRC 扩展指令，均为运行时检测；无硬件时回退 slice-by-8
/// （仍比旧逐字节查表快 3–5 倍）。此前自研逐字节查表是读写路径的
/// 每条必经热点（写一条算一次、读一条验一次），火焰图实测占比显著。
pub fn crc32(data: &[u8]) -> u32 {
    crc32fast::hash(data)
}

// ---------------------------------------------------------------------------
// 记录序列化 / 解析
// ---------------------------------------------------------------------------

/// Segment 文件格式
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SegmentFormat {
    /// v2：带帧长 + CRC 校验（当前写入格式）
    V2,
    /// v1（legacy）：无帧头无校验，只读兼容
    Legacy,
}

/// 从文件读取的一条原始记录
#[derive(Debug)]
pub(crate) struct RawRecord {
    pub offset: i64,
    pub timestamp: i64,
    pub key: Option<String>,
    /// value 的原始字节（JSON 文本）
    pub value: Vec<u8>,
    /// 整条记录占用的字节数（含帧头）
    pub total_size: u64,
}

/// 单条记录的读取结果
pub(crate) enum ReadOutcome {
    /// 干净的 EOF（文件尾且记录边界对齐）
    Eof,
    /// 成功读到一条记录
    Record(RawRecord),
    /// 记录不完整或校验失败（撕裂尾/损坏）。pos 为该记录的起始物理位置。
    Torn { pos: u64 },
}

/// 编码 v2 记录 body（offset + timestamp + key + value，无帧头/CRC）进 buf。
/// `append_item`（逐条）与 `append_batch`（整批）共用；key/value 借用传入
/// （帧头 = u32(body+4) + u32 crc32(body)，由两个调用方各自拼装）。
fn encode_body_into(
    buf: &mut Vec<u8>,
    offset: i64,
    timestamp: i64,
    key: Option<&str>,
    value_bytes: &[u8],
) -> Result<()> {
    if let Some(k) = key {
        if k.len() > i32::MAX as usize {
            bail!("key too large: {} bytes", k.len());
        }
    }
    if value_bytes.len() > i32::MAX as usize {
        bail!("value too large: {} bytes", value_bytes.len());
    }

    let key_len = key.map(|k| k.len()).unwrap_or(0);
    let body_len = 8 + 8 + 4 + key_len + 4 + value_bytes.len();
    if body_len as u64 + 4 > MAX_RECORD_FRAME as u64 {
        bail!("record too large: {} bytes", body_len);
    }

    buf.write_i64::<BigEndian>(offset)
        .map_err(|e| anyhow::anyhow!("serialize error: {}", e))?;
    buf.write_i64::<BigEndian>(timestamp)
        .map_err(|e| anyhow::anyhow!("serialize error: {}", e))?;
    match key {
        Some(k) => {
            buf.write_i32::<BigEndian>(k.len() as i32)
                .map_err(|e| anyhow::anyhow!("serialize error: {}", e))?;
            buf.extend_from_slice(k.as_bytes());
        }
        None => {
            buf.write_i32::<BigEndian>(-1)
                .map_err(|e| anyhow::anyhow!("serialize error: {}", e))?;
        }
    }
    buf.write_i32::<BigEndian>(value_bytes.len() as i32)
        .map_err(|e| anyhow::anyhow!("serialize error: {}", e))?;
    buf.extend_from_slice(value_bytes);
    Ok(())
}

/// 字节 → RawJson：一次 UTF-8 + JSON 合法性校验扫描，不建语法树。
/// 正常数据在 ingest 时已校验过，这里仅为防线（legacy 脏数据）。
fn raw_from_bytes(bytes: Vec<u8>) -> Option<crate::protocol::RawJson> {
    let s = String::from_utf8(bytes).ok()?;
    serde_json::value::RawValue::from_string(s).ok()
}

/// 解析 v2 body。任何字段非法返回 None（调用方按损坏处理）。
fn parse_body(body: &[u8]) -> Option<(i64, i64, Option<String>, &[u8])> {
    if body.len() < 24 {
        return None;
    }
    let offset = i64::from_be_bytes(body[0..8].try_into().ok()?);
    let timestamp = i64::from_be_bytes(body[8..16].try_into().ok()?);
    let key_len = i32::from_be_bytes(body[16..20].try_into().ok()?);
    if key_len < -1 {
        return None;
    }
    let mut p = 20usize;
    let key = if key_len >= 0 {
        let kl = key_len as usize;
        if p + kl + 4 > body.len() {
            return None;
        }
        let s = std::str::from_utf8(&body[p..p + kl]).ok()?;
        p += kl;
        Some(s.to_string())
    } else {
        None
    };
    let value_len = i32::from_be_bytes(body[p..p + 4].try_into().ok()?);
    if value_len < 0 {
        return None;
    }
    p += 4;
    let vl = value_len as usize;
    if p + vl != body.len() {
        return None; // body 必须被恰好耗尽
    }
    Some((offset, timestamp, key, &body[p..]))
}

/// 从文件当前位置读取一条记录（根据 format 选择 v2 / legacy 解析）
pub(crate) fn read_record<R: Read + Seek>(
    file: &mut R,
    file_len: u64,
    format: SegmentFormat,
) -> std::io::Result<ReadOutcome> {
    let pos = file.stream_position()?;
    if pos >= file_len {
        return Ok(ReadOutcome::Eof);
    }

    match format {
        SegmentFormat::V2 => {
            let mut frame_buf = [0u8; 4];
            match file.read_exact(&mut frame_buf) {
                Ok(_) => {}
                Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => {
                    return Ok(ReadOutcome::Torn { pos })
                }
                Err(e) => return Err(e),
            }
            let frame_len = u32::from_be_bytes(frame_buf);
            if frame_len < MIN_FRAME_LEN
                || frame_len > MAX_RECORD_FRAME
                || pos + 4 + frame_len as u64 > file_len
            {
                return Ok(ReadOutcome::Torn { pos });
            }
            let mut crc_buf = [0u8; 4];
            if file.read_exact(&mut crc_buf).is_err() {
                return Ok(ReadOutcome::Torn { pos });
            }
            let mut body = vec![0u8; frame_len as usize - 4];
            if file.read_exact(&mut body).is_err() {
                return Ok(ReadOutcome::Torn { pos });
            }
            if crc32(&body) != u32::from_be_bytes(crc_buf) {
                return Ok(ReadOutcome::Torn { pos });
            }
            match parse_body(&body) {
                Some((offset, timestamp, key, value)) => Ok(ReadOutcome::Record(RawRecord {
                    offset,
                    timestamp,
                    key,
                    value: value.to_vec(),
                    total_size: 4 + frame_len as u64,
                })),
                None => Ok(ReadOutcome::Torn { pos }),
            }
        }
        SegmentFormat::Legacy => {
            // v1：字段直接拼接，靠长度合理性检查识别撕裂尾
            let mut offset_buf = [0u8; 8];
            match file.read_exact(&mut offset_buf) {
                Ok(_) => {}
                Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => {
                    return Ok(ReadOutcome::Torn { pos })
                }
                Err(e) => return Err(e),
            }
            let offset = i64::from_be_bytes(offset_buf);

            let mut ts_buf = [0u8; 8];
            match file.read_exact(&mut ts_buf) {
                Ok(_) => {}
                Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => {
                    return Ok(ReadOutcome::Torn { pos })
                }
                Err(e) => return Err(e),
            }
            let timestamp = i64::from_be_bytes(ts_buf);

            let mut key_len_buf = [0u8; 4];
            match file.read_exact(&mut key_len_buf) {
                Ok(_) => {}
                Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => {
                    return Ok(ReadOutcome::Torn { pos })
                }
                Err(e) => return Err(e),
            }
            let key_len = i32::from_be_bytes(key_len_buf);
            if key_len < -1 || key_len as i64 > (file_len - pos - 20) as i64 {
                return Ok(ReadOutcome::Torn { pos });
            }
            let key = if key_len >= 0 {
                let mut key_buf = vec![0u8; key_len as usize];
                match file.read_exact(&mut key_buf) {
                    Ok(_) => {}
                    Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => {
                        return Ok(ReadOutcome::Torn { pos })
                    }
                    Err(e) => return Err(e),
                }
                match String::from_utf8(key_buf) {
                    Ok(k) => Some(k),
                    Err(_) => return Ok(ReadOutcome::Torn { pos }),
                }
            } else {
                None
            };

            let mut value_len_buf = [0u8; 4];
            match file.read_exact(&mut value_len_buf) {
                Ok(_) => {}
                Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => {
                    return Ok(ReadOutcome::Torn { pos })
                }
                Err(e) => return Err(e),
            }
            let value_len = i32::from_be_bytes(value_len_buf);
            let consumed = 20 + key_len.max(0) as u64 + 4;
            if value_len < 0 || (pos + consumed + value_len as u64) > file_len {
                return Ok(ReadOutcome::Torn { pos });
            }
            let mut value_buf = vec![0u8; value_len as usize];
            match file.read_exact(&mut value_buf) {
                Ok(_) => {}
                Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => {
                    return Ok(ReadOutcome::Torn { pos })
                }
                Err(e) => return Err(e),
            }

            Ok(ReadOutcome::Record(RawRecord {
                offset,
                timestamp,
                key,
                value: value_buf,
                total_size: consumed + value_len as u64,
            }))
        }
    }
}

/// 从当前位置扫描到文件尾。
/// 返回 (最后一条完整记录的 offset, 最后一条完整记录的结束位置)；
/// 文件无完整记录时返回 (base_offset, 0)。遇到撕裂/损坏记录即停止。
pub(crate) fn scan_tail<R: Read + Seek>(
    file: &mut R,
    file_len: u64,
    base_offset: i64,
    format: SegmentFormat,
) -> std::io::Result<(i64, i64, u64)> {
    let mut last_offset = base_offset;
    let mut last_timestamp = 0i64;
    let mut last_end: u64 = 0;
    loop {
        let pos = file.stream_position()?;
        match read_record(file, file_len, format)? {
            ReadOutcome::Eof => break,
            ReadOutcome::Record(r) => {
                last_offset = r.offset;
                last_timestamp = r.timestamp;
                last_end = pos + r.total_size;
            }
            ReadOutcome::Torn { .. } => break,
        }
    }
    Ok((last_offset, last_timestamp, last_end))
}

/// 探测 segment 文件格式：首条记录能按 v2 解析且 CRC 通过则视为 v2，否则视为 v1。
/// 空文件视为 v2（新写入格式）。
pub(crate) fn detect_format(file: &mut File, file_len: u64) -> std::io::Result<SegmentFormat> {
    if file_len == 0 {
        return Ok(SegmentFormat::V2);
    }
    file.seek(SeekFrom::Start(0))?;
    let mut frame_buf = [0u8; 4];
    if file.read_exact(&mut frame_buf).is_err() {
        return Ok(SegmentFormat::Legacy);
    }
    let frame_len = u32::from_be_bytes(frame_buf);
    if frame_len < MIN_FRAME_LEN || frame_len > MAX_RECORD_FRAME || 4 + frame_len as u64 > file_len
    {
        return Ok(SegmentFormat::Legacy);
    }
    let mut crc_buf = [0u8; 4];
    if file.read_exact(&mut crc_buf).is_err() {
        return Ok(SegmentFormat::Legacy);
    }
    let mut body = vec![0u8; frame_len as usize - 4];
    if file.read_exact(&mut body).is_err() {
        return Ok(SegmentFormat::Legacy);
    }
    if crc32(&body) == u32::from_be_bytes(crc_buf) && parse_body(&body).is_some() {
        Ok(SegmentFormat::V2)
    } else {
        Ok(SegmentFormat::Legacy)
    }
}

// ---------------------------------------------------------------------------
// 索引
// ---------------------------------------------------------------------------

/// 索引 Slot 结构
#[derive(Debug, Clone, Copy)]
pub struct IndexSlot {
    /// 消息的逻辑 offset
    pub offset: i64,
    /// 消息在文件中的物理位置（字节偏移）
    pub physical_pos: u64,
}

impl IndexSlot {
    /// 从字节数组读取 slot
    pub fn from_bytes(bytes: &[u8; SLOT_SIZE]) -> Self {
        let offset = i64::from_be_bytes([
            bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
        ]);
        let physical_pos = u64::from_be_bytes([
            bytes[8], bytes[9], bytes[10], bytes[11], bytes[12], bytes[13], bytes[14], bytes[15],
        ]);
        Self {
            offset,
            physical_pos,
        }
    }

    /// 转换为字节数组
    pub fn to_bytes(&self) -> [u8; SLOT_SIZE] {
        let mut bytes = [0u8; SLOT_SIZE];
        bytes[..8].copy_from_slice(&self.offset.to_be_bytes());
        bytes[8..].copy_from_slice(&self.physical_pos.to_be_bytes());
        bytes
    }
}

/// Segment 文件元数据
#[derive(Debug, Clone)]
pub struct SegmentMeta {
    /// Segment ID（文件名使用的起始 offset）
    pub base_offset: i64,
    /// 文件路径
    pub path: String,
    /// 文件大小（字节）
    pub size: u64,
}

impl SegmentMeta {
    /// 从文件名获取 base_offset
    pub fn offset_from_path(path: &Path) -> Option<i64> {
        path.file_name()
            .and_then(|n| n.to_str())
            .and_then(|n| n.strip_suffix(".log"))
            .and_then(|n| n.parse::<i64>().ok())
    }
}

/// Segment 索引（内存映射）
pub struct SegmentIndex {
    /// 内存映射的索引数据
    data: memmap2::Mmap,
    /// slot 数量
    slot_count: usize,
}

impl SegmentIndex {
    /// 从索引文件加载索引
    pub fn load(path: &str) -> Result<Option<Self>> {
        let index_path = format!("{}.idx", path);
        let index_path = Path::new(&index_path);

        if !index_path.exists() {
            return Ok(None);
        }

        let file = OpenOptions::new()
            .read(true)
            .open(index_path)
            .with_context(|| format!("Failed to open index file: {}", index_path.display()))?;

        let metadata = file.metadata()?;
        if metadata.len() == 0 {
            return Ok(None);
        }

        let slot_count = (metadata.len() as usize) / SLOT_SIZE;
        if slot_count == 0 {
            return Ok(None);
        }

        // 内存映射索引文件
        let mmap = unsafe { memmap2::Mmap::map(&file).context("Failed to mmap index file")? };

        Ok(Some(Self {
            data: mmap,
            slot_count,
        }))
    }

    /// 打开时一致性校验（防撕裂/越界槽位，2026-11-24 durable 只 fsync
    /// 数据文件的配套——见 log_store.rs 头注释）
    ///
    /// 索引崩溃后可能**滞后**（安全：读路径把索引仅作起点提示，顺序
    /// 前扫自描述记录）或**撕裂**（危险：尾部槽位内容为垃圾）。本方法
    /// 全量校验：offset ≥ base、physical_pos 落在日志内、offset/pos
    /// 严格递增，且 v2 格式下槽位指向的位置必须解析出一条 offset 吻合
    /// 的真实记录（撕裂产生的"文件内但指向记录中间"的垃圾位置在此
    /// 现形）。任一不符返回 false，调用方走 rebuild。
    ///
    /// 成本：每槽一次 page-cache 随机读；256MB 段 1KB 消息约 260 槽，
    /// 毫秒级，每段打开仅一次。
    pub fn validate_against(
        &self,
        log: &mut File,
        log_size: u64,
        base_offset: i64,
        format: SegmentFormat,
    ) -> bool {
        let mut prev: Option<IndexSlot> = None;
        for i in 0..self.slot_count {
            let slot = self.get_slot(i);
            if slot.offset < base_offset || slot.physical_pos >= log_size {
                return false;
            }
            if let Some(p) = prev {
                if slot.offset <= p.offset || slot.physical_pos <= p.physical_pos {
                    return false;
                }
            }
            // 内容校验（v1 旧格式记录无自描述 offset，仅结构校验）
            if format == SegmentFormat::V2 {
                if log.seek(SeekFrom::Start(slot.physical_pos)).is_err() {
                    return false;
                }
                match read_record(log, log_size, format) {
                    Ok(ReadOutcome::Record(r)) if r.offset == slot.offset => {}
                    _ => return false,
                }
            }
            prev = Some(slot);
        }
        true
    }

    /// 重建索引：扫描日志文件并创建新的索引文件
    ///
    /// slot 规则与在线写入端一致：段内第 N（1-based, N % index_interval == 0）
    /// 条消息写一个 slot，保证重建结果与在线写入完全一致。
    pub fn rebuild(log_path: &str, index_interval: u64, format: SegmentFormat) -> Result<Self> {
        let index_path = format!("{}.idx", log_path);

        let mut log_file = OpenOptions::new()
            .read(true)
            .open(log_path)
            .with_context(|| format!("Failed to open log file for index rebuild: {}", log_path))?;
        let file_len = log_file.metadata()?.len();

        let mut index_file = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(&index_path)
            .with_context(|| format!("Failed to create index file: {}", index_path))?;

        let mut slot_count = 0u64;
        let mut seq = 0u64; // 段内 1-based 消息序号

        loop {
            let pos = log_file.stream_position()?;
            match read_record(&mut log_file, file_len, format)? {
                ReadOutcome::Eof => break,
                ReadOutcome::Torn { pos } => {
                    warn!(
                        "[Index] {} @{} 检测到损坏或不完整的记录，索引重建止于该处",
                        log_path, pos
                    );
                    break;
                }
                ReadOutcome::Record(r) => {
                    seq += 1;
                    if seq % index_interval == 0 {
                        let slot = IndexSlot {
                            offset: r.offset,
                            physical_pos: pos,
                        };
                        index_file.write_all(&slot.to_bytes())?;
                        slot_count += 1;
                    }
                }
            }
        }

        index_file.flush()?;
        index_file.sync_all()?;

        info!(
            "[Index] 索引重建完成: {} 条消息, {} 个 slot ({})",
            seq, slot_count, log_path
        );

        // 内存映射新创建的索引文件
        let file = OpenOptions::new()
            .read(true)
            .open(&index_path)
            .with_context(|| format!("Failed to open rebuilt index file: {}", index_path))?;

        let mmap =
            unsafe { memmap2::Mmap::map(&file).context("Failed to mmap rebuilt index file")? };

        Ok(Self {
            data: mmap,
            slot_count: slot_count as usize,
        })
    }

    /// 二分查找：找到 largest slot.offset <= target_offset
    /// 返回 slot 的物理位置；如果 target < 第一个 slot，则返回 None
    pub fn find_position(&self, target_offset: i64) -> Option<(u64, usize)> {
        if self.slot_count == 0 {
            return None;
        }

        let slots = self.slot_count;
        let mut left = 0;
        let mut right = slots;

        while left < right {
            let mid = (left + right) / 2;
            let slot = self.get_slot(mid);

            if slot.offset <= target_offset {
                left = mid + 1;
            } else {
                right = mid;
            }
        }

        if left == 0 {
            return None;
        }

        let slot = self.get_slot(left - 1);
        Some((slot.physical_pos, left - 1))
    }

    /// 获取指定索引的 slot
    fn get_slot(&self, index: usize) -> IndexSlot {
        let offset = index * SLOT_SIZE;
        let mut bytes = [0u8; SLOT_SIZE];
        bytes.copy_from_slice(&self.data[offset..offset + SLOT_SIZE]);
        IndexSlot::from_bytes(&bytes)
    }

    /// 获取 slot 数量
    pub fn len(&self) -> usize {
        self.slot_count
    }

    /// 获取最后一个 slot 的位置信息
    pub fn get_last_slot(&self) -> Option<(u64, usize)> {
        if self.slot_count == 0 {
            return None;
        }
        let slot = self.get_slot(self.slot_count - 1);
        Some((slot.physical_pos, self.slot_count - 1))
    }
}

// ---------------------------------------------------------------------------
// 时间戳索引（v0.8）
// ---------------------------------------------------------------------------

/// 时间戳索引 Slot：[timestamp: i64][offset: i64]，与 .idx slot 同触发点
/// （段内第 N 条，N % index_interval == 0）成对写入。
#[derive(Debug, Clone, Copy)]
pub struct TimeSlot {
    pub timestamp: i64,
    pub offset: i64,
}

impl TimeSlot {
    fn from_bytes(bytes: &[u8; SLOT_SIZE]) -> Self {
        let timestamp = i64::from_be_bytes([
            bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
        ]);
        let offset = i64::from_be_bytes([
            bytes[8], bytes[9], bytes[10], bytes[11], bytes[12], bytes[13], bytes[14], bytes[15],
        ]);
        Self { timestamp, offset }
    }

    fn to_bytes(&self) -> [u8; SLOT_SIZE] {
        let mut bytes = [0u8; SLOT_SIZE];
        bytes[..8].copy_from_slice(&self.timestamp.to_be_bytes());
        bytes[8..].copy_from_slice(&self.offset.to_be_bytes());
        bytes
    }
}

/// 时间戳索引（内存映射，mmap 只读 + 二分查找）。
///
/// 与 .idx 同为稀疏索引；查找语义：给定 target_ts，二分找 **最后一个
/// slot.timestamp <= target_ts** 的 slot，从其 offset 起顺序扫描到首条
/// timestamp >= target_ts 的记录（扫描量 < index_interval 条）。target 早于
/// 首 slot 时返回 None（调用方从段首 base_offset 扫起）。
pub struct TimeIndex {
    data: memmap2::Mmap,
    slot_count: usize,
}

impl TimeIndex {
    /// 从 `{log_path}.tidx` 加载；文件不存在/为空返回 None
    pub fn load(path: &str) -> Result<Option<Self>> {
        let idx_path = format!("{}.tidx", path);
        let idx_path = Path::new(&idx_path);
        if !idx_path.exists() {
            return Ok(None);
        }
        let file = OpenOptions::new()
            .read(true)
            .open(idx_path)
            .with_context(|| format!("Failed to open time index file: {}", idx_path.display()))?;
        let metadata = file.metadata()?;
        let slot_count = (metadata.len() as usize) / SLOT_SIZE;
        if slot_count == 0 {
            return Ok(None);
        }
        let mmap = unsafe { memmap2::Mmap::map(&file).context("Failed to mmap time index file")? };
        Ok(Some(Self {
            data: mmap,
            slot_count,
        }))
    }

    /// 打开时一致性校验（同 .idx 策略）：offset ≥ base 且严格递增。
    /// 时间槽无物理位置可校验；"指向越界 offset"的撕裂垃圾由
    /// search_offset_by_time 的空读回退兜底。
    pub fn validate_against(&self, base_offset: i64) -> bool {
        let mut prev_off: Option<i64> = None;
        for i in 0..self.slot_count {
            let slot = self.get_slot(i);
            if slot.offset < base_offset {
                return false;
            }
            if let Some(p) = prev_off {
                if slot.offset <= p {
                    return false;
                }
            }
            prev_off = Some(slot.offset);
        }
        true
    }

    /// 重建：扫描日志文件，规则与在线写入端一致（与 .idx rebuild 同
    /// N % index_interval == 0 触发点）。仅在 .tidx 缺失时执行
    /// （升级首启或异常恢复），与 .idx 重建同策略。
    pub fn rebuild(log_path: &str, index_interval: u64, format: SegmentFormat) -> Result<Self> {
        let idx_path = format!("{}.tidx", log_path);
        let mut log_file = OpenOptions::new()
            .read(true)
            .open(log_path)
            .with_context(|| {
                format!(
                    "Failed to open log file for time index rebuild: {}",
                    log_path
                )
            })?;
        let file_len = log_file.metadata()?.len();

        let mut idx_file = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(&idx_path)
            .with_context(|| format!("Failed to create time index file: {}", idx_path))?;

        let mut slot_count = 0u64;
        let mut seq = 0u64;
        loop {
            match read_record(&mut log_file, file_len, format)? {
                ReadOutcome::Eof => break,
                ReadOutcome::Torn { pos } => {
                    warn!(
                        "[TimeIndex] {} @{} 检测到损坏或不完整的记录，时间索引重建止于该处",
                        log_path, pos
                    );
                    break;
                }
                ReadOutcome::Record(r) => {
                    seq += 1;
                    if seq % index_interval == 0 {
                        let slot = TimeSlot {
                            timestamp: r.timestamp,
                            offset: r.offset,
                        };
                        idx_file.write_all(&slot.to_bytes())?;
                        slot_count += 1;
                    }
                }
            }
        }
        idx_file.flush()?;
        idx_file.sync_all()?;
        info!(
            "[TimeIndex] 时间索引重建完成: {} 条消息, {} 个 slot ({})",
            seq, slot_count, log_path
        );

        let file = OpenOptions::new()
            .read(true)
            .open(&idx_path)
            .with_context(|| format!("Failed to open rebuilt time index file: {}", idx_path))?;
        let mmap =
            unsafe { memmap2::Mmap::map(&file).context("Failed to mmap rebuilt time index file")? };
        Ok(Self {
            data: mmap,
            slot_count: slot_count as usize,
        })
    }

    fn get_slot(&self, index: usize) -> TimeSlot {
        let off = index * SLOT_SIZE;
        let mut bytes = [0u8; SLOT_SIZE];
        bytes.copy_from_slice(&self.data[off..off + SLOT_SIZE]);
        TimeSlot::from_bytes(&bytes)
    }

    /// 二分：最后一个 slot.timestamp <= target_ts 的 offset；
    /// target_ts 早于首 slot → None（从段首扫）
    pub fn find_offset_for_time(&self, target_ts: i64) -> Option<i64> {
        if self.slot_count == 0 {
            return None;
        }
        let mut left = 0;
        let mut right = self.slot_count;
        while left < right {
            let mid = (left + right) / 2;
            if self.get_slot(mid).timestamp <= target_ts {
                left = mid + 1;
            } else {
                right = mid;
            }
        }
        if left == 0 {
            return None;
        }
        Some(self.get_slot(left - 1).offset)
    }

    /// 末 slot 时间戳（段"最新时间"的下界估计，供段选择跳过用）
    pub fn last_timestamp(&self) -> Option<i64> {
        if self.slot_count == 0 {
            return None;
        }
        Some(self.get_slot(self.slot_count - 1).timestamp)
    }
}

// ---------------------------------------------------------------------------
// 写入器
// ---------------------------------------------------------------------------

/// 复制写入记录（v0.7.0 灾备）：携带**原始 offset/timestamp**（不本地分配），
/// 供 standby 日志与 primary 保持同 offset 语义。序列须连续递增。
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ReplicatedRecord<'a> {
    pub offset: i64,
    pub timestamp: i64,
    pub key: Option<&'a str>,
    pub value: &'a [u8],
}

/// Segment 写入器
pub struct SegmentWriter {
    /// 文件（append 模式；Arc 共享给 flush 任务在 LogStore 锁外 fsync）
    file: Arc<File>,
    /// 索引文件
    index_file: Option<Arc<File>>,
    /// 时间戳索引文件（v0.8，与 .idx slot 成对写入）
    time_index_file: Option<Arc<File>>,
    /// 基础 offset（文件名的 offset）
    base_offset: i64,
    /// 当前写入位置对应的 offset
    current_offset: i64,
    /// 最近一条记录的 timestamp（scan_tail 恢复 / 追加更新）；
    /// 活跃段按时间定位的段尾时间快照
    last_timestamp: i64,
    /// 文件路径
    path: String,
    /// 当前物理位置（字节偏移）
    current_physical_pos: u64,
    /// 自上一 slot 以来的消息计数
    msgs_since_last_slot: u64,
    /// 索引间隔：每多少条消息创建一个 slot
    index_interval: u64,
    /// 文件格式（写入恒为 v2；Legacy 表示恢复出的旧文件，不可追加）
    format: SegmentFormat,
    /// 批量编码缓冲（append_batch 复用，稳态零分配）
    encode_buf: Vec<u8>,
    /// 单条 body 暂存（CRC 需要连续 body 字节；append_batch 复用）
    body_buf: Vec<u8>,
}

impl SegmentWriter {
    /// 创建新的 Segment 写入器
    ///
    /// 若路径上已存在数据（如恢复场景），扫描恢复真实 offset；
    /// 检测到撕裂/损坏的尾部记录时截断到最后一条完整记录。
    pub fn create(path: &str, base_offset: i64, index_interval: u64) -> Result<Self> {
        Self::open_with(path, base_offset, index_interval, true)
    }

    /// 打开已存在的 Segment 写入器（用于追加写入）
    pub fn open_existing(path: &str, base_offset: i64, index_interval: u64) -> Result<Self> {
        Self::open_with(path, base_offset, index_interval, false)
    }

    fn open_with(
        path: &str,
        base_offset: i64,
        index_interval: u64,
        create_index: bool,
    ) -> Result<Self> {
        let file = Arc::new(
            OpenOptions::new()
                .create(true)
                .append(true)
                .open(path)
                .with_context(|| format!("Failed to create segment file: {}", path))?,
        );

        let file_len = file.metadata()?.len();

        let (format, current_offset, current_timestamp, current_physical_pos) = if file_len == 0 {
            (SegmentFormat::V2, base_offset, 0i64, 0u64)
        } else {
            // 非空文件一律探测格式 + 扫描恢复真实 offset，
            // 并截断崩溃残留的撕裂尾部（不再有 base_offset==0 特例）
            let mut probe = File::open(path)
                .with_context(|| format!("Failed to open segment for recovery: {}", path))?;
            let format = detect_format(&mut probe, file_len)?;
            probe.seek(SeekFrom::Start(0))?;
            let (last_offset, last_ts, last_end) =
                scan_tail(&mut probe, file_len, base_offset, format)?;
            drop(probe);

            if last_end < file_len {
                // 撕裂/损坏尾部：通过独立写句柄截断到最后一条完整记录
                let trunc = OpenOptions::new()
                    .write(true)
                    .open(path)
                    .with_context(|| format!("Failed to open segment for truncation: {}", path))?;
                trunc.set_len(last_end)?;
                trunc.sync_all()?;
                drop(trunc);
                warn!(
                    "[Segment] {} 检测到不完整尾部记录，已截断 {} -> {} 字节",
                    path, file_len, last_end
                );
            }

            if last_end == 0 {
                // 无任何完整记录：文件视为空，按 v2 重新开始
                (SegmentFormat::V2, base_offset, 0i64, 0u64)
            } else {
                if format == SegmentFormat::Legacy {
                    info!(
                        "[Segment] {} 为旧格式(v1, 无CRC)且有数据，标记为不可追加（滚动新 segment）",
                        path
                    );
                }
                (format, last_offset + 1, last_ts, last_end)
            }
        };

        // 索引文件：create_index=true 时强制创建；否则存在才打开
        let index_path = format!("{}.idx", path);
        let index_file = if create_index {
            Some(Arc::new(
                OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(&index_path)
                    .with_context(|| format!("Failed to create index file: {}", index_path))?,
            ))
        } else if Path::new(&index_path).exists() {
            Some(Arc::new(
                OpenOptions::new()
                    .append(true)
                    .open(&index_path)
                    .with_context(|| format!("Failed to open index file: {}", index_path))?,
            ))
        } else {
            None
        };

        // 时间索引文件（v0.8）：同 .idx 策略。升级场景（旧数据无 .tidx）
        // append 新建——历史 slot 缺失只降低定位粒度，不影响正确性
        // （slot 自带 (ts, offset) 独立可用；重建路径由 SegmentReader 补齐）
        let time_index_path = format!("{}.tidx", path);
        let time_index_file = if create_index {
            Some(Arc::new(
                OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(&time_index_path)
                    .with_context(|| {
                        format!("Failed to create time index file: {}", time_index_path)
                    })?,
            ))
        } else if Path::new(&time_index_path).exists() {
            Some(Arc::new(
                OpenOptions::new()
                    .append(true)
                    .open(&time_index_path)
                    .with_context(|| {
                        format!("Failed to open time index file: {}", time_index_path)
                    })?,
            ))
        } else {
            None
        };

        // 撕裂对齐：崩溃残留的半槽（len 非 16 倍数）会让后续 append 的
        // 槽位永久错位——该隐患在 acks=1 + 掉电场景本就存在，一并修复。
        // 用独立写句柄截断（append 句柄在 Windows 上无 FILE_WRITE_DATA，
        // set_len 不可靠；与上方日志撕裂截断同法）
        for (label, ipath) in [(".idx", &index_path), (".tidx", &time_index_path)] {
            let Ok(meta) = std::fs::metadata(ipath) else {
                continue;
            };
            let len = meta.len();
            if len % SLOT_SIZE as u64 != 0 {
                let aligned = len - len % SLOT_SIZE as u64;
                let tf = OpenOptions::new()
                    .write(true)
                    .open(ipath)
                    .with_context(|| format!("Failed to open {} for alignment: {}", label, ipath))?;
                tf.set_len(aligned)?;
                tf.sync_all()?;
                drop(tf);
                warn!(
                    "[Segment] {} 撕裂尾槽截断对齐: {} -> {} 字节",
                    ipath, len, aligned
                );
            }
        }

        let msgs_since_last_slot = if current_offset > base_offset {
            (current_offset - base_offset) as u64 % index_interval
        } else {
            0
        };

        Ok(Self {
            file,
            index_file,
            time_index_file,
            base_offset,
            current_offset,
            last_timestamp: current_timestamp,
            path: path.to_string(),
            current_physical_pos,
            msgs_since_last_slot,
            index_interval,
            format,
            encode_buf: Vec::new(),
            body_buf: Vec::new(),
        })
    }

    /// 是否需要滚动到新 segment（legacy 格式且有数据，不可继续追加）
    pub fn needs_rotation(&self) -> bool {
        self.format == SegmentFormat::Legacy && self.current_physical_pos > 0
    }

    /// 当前文件物理大小（字节）
    pub fn file_size(&self) -> u64 {
        self.current_physical_pos
    }

    /// 追加消息到 Segment（owned 形态；编码委托借用形态的 `append_item`）
    pub fn append(&mut self, msg: &Message) -> Result<i64> {
        self.append_item(
            msg.timestamp,
            msg.key.as_deref(),
            msg.value.get().as_bytes(),
        )
    }

    /// 追加单条（**借用**形态，v0.5）：key/value 直接借用编码，
    /// 复用 writer 私有缓冲稳态零分配。value 为原始字节——JSON 路径
    /// 即 RawJson 字节，二进制线格式路径为线格式字节（均无再校验）。
    pub fn append_item(
        &mut self,
        timestamp: i64,
        key: Option<&str>,
        value_bytes: &[u8],
    ) -> Result<i64> {
        let offset = self.current_offset;

        // 与 serialize_record 字节级一致（帧 = len + crc + body），回归测试锁定
        self.body_buf.clear();
        encode_body_into(&mut self.body_buf, offset, timestamp, key, value_bytes)?;
        let frame_len = (self.body_buf.len() + 4) as u32;
        let crc = crc32(&self.body_buf);
        self.encode_buf.clear();
        let _ = self.encode_buf.write_u32::<BigEndian>(frame_len);
        let _ = self.encode_buf.write_u32::<BigEndian>(crc);
        self.encode_buf.extend_from_slice(&self.body_buf);

        let msg_physical_pos = self.current_physical_pos;

        // Arc<File> 经 &File 的 Write 实现写入（append 模式，无共享位置问题）
        (&*self.file)
            .write_all(&self.encode_buf)
            .context("Failed to write to segment file")?;

        self.current_physical_pos += frame_len as u64 + 4; // 长度字段(4) + crc(4) + body
        self.current_offset += 1;
        self.msgs_since_last_slot += 1;

        // 段内第 N (N % index_interval == 0, 1-based) 条消息写入索引 slot
        if self.msgs_since_last_slot >= self.index_interval {
            self.write_index_slot(offset, timestamp, msg_physical_pos)?;
            self.msgs_since_last_slot = 0;
        }
        self.last_timestamp = timestamp;

        Ok(offset)
    }

    /// 批量追加（ProduceBatch 热路径）：整批编码进单个复用缓冲，
    /// **一次 `write_all`**（逐条 append 每条一次 syscall，100 条批的
    /// syscall 开销曾是单连接批量路径的第一大头）。
    ///
    /// 帧格式与逐条 `append` 字节级一致（每条独立 len+CRC，读取端零改动，
    /// 旧 segment 完全兼容）；timestamp 取 `base_timestamp + i` 保持递增。
    ///
    /// 返回 `(首条 offset, 成功条数, 首个错误)`：第 i 条编码失败时，
    /// 前缀 i-1 条已写入并提交内存状态（部分成功语义与逐条循环等价）；
    /// 整批一次写出失败（如磁盘满）则本批全部不确认——文件若留下撕裂
    /// 尾部，重开时由 scan_tail 截断（崩溃恢复既有设计）。
    pub fn append_batch(
        &mut self,
        items: &[BatchItem<'_>],
        base_timestamp: i64,
    ) -> (i64, usize, Option<anyhow::Error>) {
        let first_offset = self.current_offset;

        // 容量预估：body 固定 24B + key/value + 帧头 8B，一次 reserve 免增长拷贝
        let est: usize = items
            .iter()
            .map(|m| 32 + m.key.map_or(0, |k| k.len()) + m.value.len())
            .sum();
        self.encode_buf.clear();
        self.encode_buf.reserve(est);

        let mut slots: Vec<(i64, i64, u64)> = Vec::new(); // 本批触发的索引 slot（每 index_interval 条一次，通常 0-1 个）
        let mut pending_since_slot = self.msgs_since_last_slot;
        let mut pos = self.current_physical_pos;
        let mut n: usize = 0;
        let mut err = None;

        for (i, m) in items.iter().enumerate() {
            let offset = first_offset + i as i64;
            let ts = base_timestamp + i as i64;
            self.body_buf.clear();
            if let Err(e) = encode_body_into(&mut self.body_buf, offset, ts, m.key, m.value) {
                err = Some(e);
                break;
            }
            // 长度字段 = crc(4) + body（不含长度字段自身），与逐条 append 一致
            let frame_len = (self.body_buf.len() + 4) as u32;
            // Vec 的 Write 实现不会失败（非溢出场景），错误映射仅保持类型一致
            let _ = self.encode_buf.write_u32::<BigEndian>(frame_len);
            let crc = crc32(&self.body_buf);
            let _ = self.encode_buf.write_u32::<BigEndian>(crc);
            self.encode_buf.extend_from_slice(&self.body_buf);

            pending_since_slot += 1;
            if pending_since_slot >= self.index_interval {
                slots.push((offset, ts, pos));
                pending_since_slot = 0;
            }
            pos += frame_len as u64 + 4; // 长度字段(4) + crc(4) + body
            n += 1;
        }

        if n > 0 {
            let write_result = (&*self.file)
                .write_all(&self.encode_buf)
                .context("Failed to write to segment file");
            match write_result {
                Ok(()) => {
                    self.current_physical_pos = pos;
                    self.current_offset += n as i64;
                    self.msgs_since_last_slot = pending_since_slot;
                    self.last_timestamp = base_timestamp + (n - 1) as i64;
                    let mut slot_err = None;
                    for &(off, ts, p) in &slots {
                        if let Err(e) = self.write_index_slot(off, ts, p) {
                            slot_err = Some(e);
                            break;
                        }
                    }
                    if err.is_none() {
                        err = slot_err;
                    }
                }
                Err(e) => {
                    // 写出失败：内存状态回退到批前（文件可能残留部分字节，
                    // 重开时截断）；编码错误（err 已设）被写错误覆盖——
                    // 写错误更致命，优先上报
                    if err.is_none() {
                        err = Some(e);
                    }
                    n = 0;
                }
            }
        }

        (first_offset, n, err)
    }

    /// 复制写入（v0.7.0 灾备）：按**原始 offset/timestamp** 逐条编码，
    /// 整批一次写出（与 [`SegmentWriter::append_batch`] 同法）。
    ///
    /// 与生产路径的差别：offset/timestamp 不由本地分配，而是携带在记录里
    /// （standby 日志必须与 primary 同 offset 语义，消费位点/信封追溯才成立）。
    ///
    /// - 首条 offset == current_offset → 正常续写；
    /// - 首条 offset > current_offset → **前跳**（primary retention 已删的洞；
    ///   日志留洞合法——记录自带 offset、索引按真实 offset 建，fetch 按
    ///   offset 定位语义不变）；
    /// - 首条 offset < current_offset → 已写入过（重复拉取/断线重连重放），
    ///   调用方已过滤，防御性由调用方保证。
    /// 记录序列须连续递增（FETCH 返回的自然形态）。
    pub fn append_replicated_batch(
        &mut self,
        records: &[ReplicatedRecord<'_>],
    ) -> (i64, usize, Option<anyhow::Error>) {
        if records.is_empty() {
            return (self.current_offset - 1, 0, None);
        }
        let first_offset = records[0].offset;
        if first_offset > self.current_offset {
            warn!(
                "[Replicate] offset 前跳: {} -> {}（跳过 {} 个被 primary retention 删除的洞）",
                self.current_offset,
                first_offset,
                first_offset - self.current_offset
            );
            self.current_offset = first_offset;
        }

        let est: usize = records
            .iter()
            .map(|m| 32 + m.key.map_or(0, |k| k.len()) + m.value.len())
            .sum();
        self.encode_buf.clear();
        self.encode_buf.reserve(est);

        let mut slots: Vec<(i64, i64, u64)> = Vec::new();
        let mut pending_since_slot = self.msgs_since_last_slot;
        let mut pos = self.current_physical_pos;
        let mut n: usize = 0;
        let mut err = None;

        for (i, m) in records.iter().enumerate() {
            let offset = first_offset + i as i64;
            debug_assert_eq!(m.offset, offset, "复制记录序列必须连续递增");
            self.body_buf.clear();
            if let Err(e) =
                encode_body_into(&mut self.body_buf, offset, m.timestamp, m.key, m.value)
            {
                err = Some(e);
                break;
            }
            let frame_len = (self.body_buf.len() + 4) as u32;
            let _ = self.encode_buf.write_u32::<BigEndian>(frame_len);
            let crc = crc32(&self.body_buf);
            let _ = self.encode_buf.write_u32::<BigEndian>(crc);
            self.encode_buf.extend_from_slice(&self.body_buf);

            pending_since_slot += 1;
            if pending_since_slot >= self.index_interval {
                slots.push((offset, m.timestamp, pos));
                pending_since_slot = 0;
            }
            pos += frame_len as u64 + 4;
            n += 1;
        }

        if n > 0 {
            let write_result = (&*self.file)
                .write_all(&self.encode_buf)
                .context("Failed to write to segment file");
            match write_result {
                Ok(()) => {
                    self.current_physical_pos = pos;
                    self.current_offset = first_offset + n as i64;
                    self.msgs_since_last_slot = pending_since_slot;
                    self.last_timestamp = records[n - 1].timestamp;
                    let mut slot_err = None;
                    for &(off, ts, p) in &slots {
                        if let Err(e) = self.write_index_slot(off, ts, p) {
                            slot_err = Some(e);
                            break;
                        }
                    }
                    if err.is_none() {
                        err = slot_err;
                    }
                }
                Err(e) => {
                    if err.is_none() {
                        err = Some(e);
                    }
                    n = 0;
                }
            }
        }

        (first_offset, n, err)
    }

    /// 复制水位前跳（v0.7.0）：不写任何记录，仅把 next offset 推进到
    /// target（只前进不后退）。用于空 FETCH 应答 next_offset > 本地水位的
    /// 情形——primary 该区间已被 retention 删除且当前无新消息可拉，
    /// 本地水位无法通过数据写入前进，不前跳会永远卡在已删区间。
    pub fn advance_offset_to(&mut self, target: i64) {
        if target > self.current_offset {
            warn!(
                "[Replicate] 水位前跳（无数据，primary 已删区间）: {} -> {}",
                self.current_offset, target
            );
            self.current_offset = target;
        }
    }

    /// 压实重写写入（v0.8 日志压实）：把**幸存记录按原始 offset/timestamp**
    /// 写入新段文件，整批一次写出。
    ///
    /// 与 [`SegmentWriter::append_replicated_batch`] 的差别：不要求记录序列
    /// 连续递增——幸存记录之间天然有洞（被压掉的旧版本），offset/timestamp
    /// 完全取自记录自身；slot 触发仍按**段内记录计数**（N % interval），
    /// 与在线写入/索引重建的计数规则一致（洞不影响 slot 布局的确定性）。
    ///
    /// 防御：offset < current_offset 的记录跳过（重放保护，正常调用不出现）。
    pub fn append_rewrite_batch(
        &mut self,
        records: &[ReplicatedRecord<'_>],
    ) -> (usize, Option<anyhow::Error>) {
        if records.is_empty() {
            return (0, None);
        }

        let est: usize = records
            .iter()
            .map(|m| 32 + m.key.map_or(0, |k| k.len()) + m.value.len())
            .sum();
        self.encode_buf.clear();
        self.encode_buf.reserve(est);

        let mut slots: Vec<(i64, i64, u64)> = Vec::new();
        let mut pending_since_slot = self.msgs_since_last_slot;
        let mut pos = self.current_physical_pos;
        let mut n: usize = 0;
        let mut last_kept: Option<&ReplicatedRecord<'_>> = None;
        let mut err = None;

        for m in records.iter() {
            if m.offset < self.current_offset {
                continue; // 重放保护：正常压实路径不会出现
            }
            self.body_buf.clear();
            if let Err(e) =
                encode_body_into(&mut self.body_buf, m.offset, m.timestamp, m.key, m.value)
            {
                err = Some(e);
                break;
            }
            let frame_len = (self.body_buf.len() + 4) as u32;
            let _ = self.encode_buf.write_u32::<BigEndian>(frame_len);
            let crc = crc32(&self.body_buf);
            let _ = self.encode_buf.write_u32::<BigEndian>(crc);
            self.encode_buf.extend_from_slice(&self.body_buf);

            pending_since_slot += 1;
            if pending_since_slot >= self.index_interval {
                slots.push((m.offset, m.timestamp, pos));
                pending_since_slot = 0;
            }
            pos += frame_len as u64 + 4;
            n += 1;
            last_kept = Some(m);
        }

        if n > 0 {
            let write_result = (&*self.file)
                .write_all(&self.encode_buf)
                .context("Failed to write to segment file");
            match write_result {
                Ok(()) => {
                    let last = last_kept.unwrap();
                    self.current_physical_pos = pos;
                    self.current_offset = last.offset + 1;
                    self.msgs_since_last_slot = pending_since_slot;
                    self.last_timestamp = last.timestamp;
                    let mut slot_err = None;
                    for &(off, ts, p) in &slots {
                        if let Err(e) = self.write_index_slot(off, ts, p) {
                            slot_err = Some(e);
                            break;
                        }
                    }
                    if err.is_none() {
                        err = slot_err;
                    }
                }
                Err(e) => {
                    if err.is_none() {
                        err = Some(e);
                    }
                    n = 0;
                }
            }
        }

        (n, err)
    }

    /// 写入索引 slot（.idx 与 .tidx 成对；同一触发点，见模块注释）
    fn write_index_slot(&mut self, offset: i64, timestamp: i64, physical_pos: u64) -> Result<()> {
        if let Some(ref index_file) = self.index_file {
            let slot = IndexSlot {
                offset,
                physical_pos,
            };
            let bytes = slot.to_bytes();
            (&**index_file)
                .write_all(&bytes)
                .context("Failed to write index slot")?;
        }
        if let Some(ref tidx) = self.time_index_file {
            let slot = TimeSlot { timestamp, offset };
            let bytes = slot.to_bytes();
            (&**tidx)
                .write_all(&bytes)
                .context("Failed to write time index slot")?;
        }
        Ok(())
    }

    /// 获取当前最新 offset（下一条消息将分配到的 offset）
    pub fn current_offset(&self) -> i64 {
        self.current_offset
    }

    /// 最近一条记录的 timestamp（活跃段按时间定位的段尾快照）
    pub fn last_timestamp(&self) -> i64 {
        self.last_timestamp
    }

    /// 获取基础 offset
    pub fn base_offset(&self) -> i64 {
        self.base_offset
    }

    /// 刷新数据到磁盘
    pub fn flush(&mut self) -> Result<()> {
        (&*self.file).flush()?;
        self.file.sync_all()?;
        if let Some(ref index_file) = self.index_file {
            (&**index_file).flush()?;
            index_file.sync_all()?;
        }
        if let Some(ref tidx) = self.time_index_file {
            (&**tidx).flush()?;
            tidx.sync_all()?;
        }
        Ok(())
    }

    /// fsync 用共享句柄（数据文件 + 索引文件 + 时间索引文件）。
    /// flush 任务在 LogStore 锁外对句柄执行 sync_all——追加写与 fsync 并发安全
    /// （fsync 落盘已写入页缓存的前缀，竞态写入由下一轮覆盖），崩溃窗口不变。
    pub fn sync_handles(&self) -> (Arc<File>, Option<Arc<File>>, Option<Arc<File>>) {
        (
            Arc::clone(&self.file),
            self.index_file.as_ref().map(Arc::clone),
            self.time_index_file.as_ref().map(Arc::clone),
        )
    }

    /// 获取文件路径
    pub fn path(&self) -> &str {
        &self.path
    }
}

// ---------------------------------------------------------------------------
// 读取器
// ---------------------------------------------------------------------------

/// Span 直通读取结果：段内一段连续的原始记录字节 + 边界元数据
pub(crate) struct SpanRead {
    /// 原始记录字节：`[frame_len:4][crc32:4][body]*` 原样（.log v2 格式）
    pub raw: Vec<u8>,
    /// 首条记录 offset（压实/retention 留洞后可能 > 请求 offset）
    pub first_offset: i64,
    /// 末条记录 offset（count=0 时为 offset-1，无意义）
    pub last_offset: i64,
    /// 记录条数
    pub record_count: u32,
    /// 入块记录的 body 字节合计（= Σ(frame_len-4)，预算扣减口径与
    /// fetch 的 24+klen+vlen 一致）
    pub body_bytes: u64,
}

/// Segment 读取器
pub struct SegmentReader {
    /// 文件（带读缓冲：顺序消费时每条记录的多次 read/tell 调用命中缓冲，
    /// 避免逐条 syscall——1MB 窗口约 5000 条曾产生 ~2 万次 read 系统调用）
    file: BufReader<File>,
    /// 文件路径
    path: String,
    /// 基础 offset
    base_offset: i64,
    /// 文件大小（open() 时快照；活跃段增长后在 Eof/撕裂边界处按需刷新，
    /// 见 refresh_file_size_if_grown）
    file_size: u64,
    /// 文件格式（v2 / legacy）
    format: SegmentFormat,
    /// 索引（可选）
    index: Option<SegmentIndex>,
    /// 时间戳索引（v0.8，可选：段消息数 < index_interval 时无 slot 为空）
    time_index: Option<TimeIndex>,
    /// 顺序读游标缓存：上次 read_from 结束时的 (下一条 offset, 结束物理位置)。
    /// 顺序消费（请求 offset == 上次 next_offset）时直接定位，免索引回扫
    /// 与逐条跳过（单条/小窗口 FETCH 的主要固定开销）。
    seq_cursor: Option<(i64, u64)>,
    /// latest_offset 缓存。**仅对不可变段可靠**：段文件在 writer 接管前
    /// （create_topic 预创建 0 字节空段）或增长期被扫描过的话，缓存的
    /// latest 会小于实际值且不再更新——LogStore 在 writer 接管/滚动时
    /// 主动失效（invalidate_latest_cache），之后首查重扫全量。
    latest_cache: Option<i64>,
}

impl SegmentReader {
    /// 段基础 offset（= 文件名编码值，分区内唯一）。
    /// LogStore 用它做"活跃段判定 / 缓存失效匹配"——路径字符串在
    /// Windows（read_dir 为 `\`、format! 拼为 `/`）与归一化差异下
    /// 不可靠（v0.7.0 现场第二根因），base_offset 天然无歧义。
    pub(crate) fn base_offset(&self) -> i64 {
        self.base_offset
    }

    /// latest_offset 缓存只读快查（v0.8.0 读快照化）：LogStore 在分片锁内
    /// 用它区分热缓存（O(1) 返回）与冷扫描（需放锁到 reader 锁内全段扫）。
    pub(crate) fn latest_offset_cached(&self) -> Option<i64> {
        self.latest_cache
    }

    /// 打开 Segment 文件进行读取
    ///
    /// 自动探测格式；索引文件不存在时自动重建（空段跳过）。
    pub fn open(path: &str, index_interval: u64) -> Result<Self> {
        let mut file = OpenOptions::new()
            .read(true)
            .open(path)
            .with_context(|| format!("Failed to open segment file: {}", path))?;

        let metadata = file.metadata()?;
        let file_size = metadata.len();

        // 从文件名获取 base_offset
        let base_offset = Path::new(path)
            .file_name()
            .and_then(|n| n.to_str())
            .and_then(|n| n.strip_suffix(".log"))
            .and_then(|n| n.parse::<i64>().ok())
            .unwrap_or(0);

        let format = detect_format(&mut file, file_size)?;
        if format == SegmentFormat::Legacy {
            info!("[Segment] {} 为旧格式(v1, 无CRC) segment，只读兼容", path);
        }

        // 加载索引：不存在或校验不符（撕裂/越界槽位）则自动重建
        // （空段跳过索引重建）
        let index = match SegmentIndex::load(path).ok().flatten() {
            Some(idx) => {
                if idx.validate_against(&mut file, file_size, base_offset, format) {
                    Some(idx)
                } else {
                    warn!("[Index] {} 索引与日志不一致（撕裂/越界槽位），重建", path);
                    // 先释放 mmap：Windows 不允许重写已映射区域打开的文件
                    drop(idx);
                    Some(SegmentIndex::rebuild(path, index_interval, format)?)
                }
            }
            None => {
                if file_size == 0 {
                    None
                } else {
                    info!("[Index] 索引文件不存在，开始重建: {}", path);
                    Some(SegmentIndex::rebuild(path, index_interval, format)?)
                }
            }
        };

        // 时间索引（v0.8）：缺失或校验不符时重建（与 .idx 同策略；一次
        // 扫描，此后增量追加）
        let time_index = match TimeIndex::load(path).ok().flatten() {
            Some(t) => {
                if t.validate_against(base_offset) {
                    Some(t)
                } else {
                    warn!("[TimeIndex] {} 时间索引不一致（撕裂槽位），重建", path);
                    drop(t); // 同上：先释放 mmap 再重写
                    Some(TimeIndex::rebuild(path, index_interval, format)?)
                }
            }
            None => {
                if file_size == 0 {
                    None
                } else {
                    info!("[TimeIndex] 时间索引文件不存在，开始重建: {}", path);
                    Some(TimeIndex::rebuild(path, index_interval, format)?)
                }
            }
        };

        Ok(Self {
            file: BufReader::with_capacity(256 * 1024, file),
            path: path.to_string(),
            base_offset,
            file_size,
            format,
            index,
            time_index,
            seq_cursor: None,
            latest_cache: None,
        })
    }

    /// 从指定 offset 开始读取消息
    ///
    /// 顺序消费时命中游标缓存直接定位（O(1)）；否则用稀疏索引定位起始位置。
    /// 遇到撕裂/损坏记录立即停止（其后数据不可信）。
    pub fn read_from(&mut self, offset: i64, max_bytes: i32) -> Result<Vec<Message>> {
        if crate::trace_enabled() {
            eprintln!(
                "[TRACE read_from] {} req_off={} budget={} file_size={} cursor={:?}",
                self.path.rsplit('/').next().unwrap_or(""),
                offset,
                max_bytes,
                self.file_size,
                self.seq_cursor
            );
        }
        // 顺序游标：上次读取的下一条 offset 正是本次请求 → 直接从上次结束位置继续
        let mut start_pos = match self.seq_cursor {
            Some((next_offset, pos)) if next_offset == offset && pos <= self.file_size => {
                debug!(
                    "[SeqCursor] {} 顺序命中: offset={}, pos={}",
                    self.path, offset, pos
                );
                pos
            }
            _ => {
                // 索引定位（含越界保护：索引可能领先于被截断的日志）
                let mut p = 0u64;
                if let Some(ref index) = self.index {
                    if let Some((pos, slot_idx)) = index.find_position(offset) {
                        debug!(
                            "[Index] 找到起始位置: physical_pos={}, slot_idx={}, 目标 offset={}",
                            pos, slot_idx, offset
                        );
                        if pos < self.file_size {
                            p = pos;
                        }
                    }
                }
                p
            }
        };
        // 游标回退保护：顺序游标只在文件尾部截断（撕裂修复）时可能越过 file_size
        if start_pos > self.file_size {
            start_pos = 0;
        }

        self.file.seek(SeekFrom::Start(start_pos))?;

        let mut messages = Vec::new();
        let mut bytes_read = 0i32;
        // 最后一条**已完整读出**记录的结束位置（游标推进依据）
        let mut last_end_pos = start_pos;

        loop {
            if bytes_read >= max_bytes {
                break;
            }

            let pos = self.file.stream_position()?;
            let mut outcome = read_record(&mut self.file, self.file_size, self.format)?;
            // 活跃段增长感知：file_size 是 open() 时快照，被缓存的 reader 会把
            // 旧边界外的完整记录误判为 Eof/撕裂——实时跟随消费会因此卡死在
            // 首次读取的边界，直到段滚动（默认 256MB）才恢复。仅在遇到
            // Eof/撕裂时 re-stat 一次（冷路径，一次 fstat）：文件变长 → 刷新
            // 快照并从本条记录起点重读；否则维持原判定（真 EOF / 真撕裂）
            if !matches!(outcome, ReadOutcome::Record(_)) && self.refresh_file_size_if_grown()? {
                self.file.seek(SeekFrom::Start(pos))?;
                outcome = read_record(&mut self.file, self.file_size, self.format)?;
            }
            let record = match outcome {
                ReadOutcome::Eof => break,
                ReadOutcome::Torn { pos } => {
                    warn!(
                        "[Segment] {} @{} 检测到损坏或不完整的记录，停止读取（其后数据不可用）",
                        self.path, pos
                    );
                    break;
                }
                ReadOutcome::Record(r) => r,
            };

            // 索引定位后向前扫描时，跳过目标 offset 之前的记录（不计入 bytes_read）
            if record.offset < offset {
                last_end_pos = pos + record.total_size;
                continue;
            }

            let key_len = record.key.as_ref().map(|k| k.len()).unwrap_or(0) as u32;
            let msg_size = 8 + 8 + 4 + key_len + 4 + record.value.len() as u32;

            // 超限检查：保证至少返回一条消息（进度保证）
            let over_limit = bytes_read + msg_size as i32 > max_bytes && !messages.is_empty();
            bytes_read += msg_size as i32;

            // 原始 JSON 字节直通（ingest 已校验；失败仅可能来自 legacy 脏数据，
            // 明确告警并以 null 兜底）
            let value = raw_from_bytes(record.value).unwrap_or_else(|| {
                warn!(
                    "[Segment] {} @{} value 非法 JSON，以 null 兜底",
                    self.path, pos
                );
                serde_json::value::RawValue::from_string("null".to_string()).unwrap()
            });

            messages.push(Message {
                offset: record.offset,
                key: record.key,
                value,
                timestamp: record.timestamp,
            });

            last_end_pos = pos + record.total_size;
            if over_limit {
                break;
            }
        }

        // 记录顺序游标：下次从 (最后一条 offset + 1, 其结束位置) 续读
        if let Some(last) = messages.last() {
            self.seq_cursor = Some((last.offset + 1, last_end_pos));
        }

        Ok(messages)
    }

    /// Span 直通读取结果：`raw` 为段内一段**连续的原始记录
    /// 字节**（`[frame_len:4][crc32:4][body]*` 原样），零解码零重编码。
    ///
    /// 从指定 offset 起读原始记录 span（仅 v2 格式段）。
    ///
    /// 与 `read_from` 同一套定位（顺序游标 → 稀疏索引二分 + 前扫跳过），
    /// 但走帧阶段**每条只读 16B 头**（frame_len + crc + offset）：
    /// body 不解码、key/value 不抽取——预算按 body 长度（frame_len-4，
    /// 与 fetch 的 24+klen+vlen 口径一致）扣减，首条必收（进度保证）。
    /// 定界完成后 seek 回 span 起点做**一次** `read_exact` 整段拷贝。
    ///
    /// - 撕裂/损坏记录：止步于该记录（与 read_from 一致，其后不可信）；
    /// - 活跃段增长：边界不足时 re-stat 一次后重读本条；
    /// - legacy（v1 无 CRC）段返回 `Ok(None)`——调用方回退 `read_from`；
    /// - `raw_start=None`（count=0）：本段无目标记录，`raw` 为空。
    ///
    /// 顺序游标与 `read_from` 共用同一语义（(末条 offset+1, 结束位置)），
    /// span 与逐条两种读法在同一连接/复制任务上交错也正确。
    pub(crate) fn read_span_from(
        &mut self,
        offset: i64,
        max_bytes: u64,
    ) -> Result<Option<SpanRead>> {
        if self.format != SegmentFormat::V2 {
            return Ok(None);
        }
        // 定位：与 read_from 相同（游标命中 → 直接续读；否则索引二分）
        let mut start_pos = match self.seq_cursor {
            Some((next_offset, pos)) if next_offset == offset && pos <= self.file_size => pos,
            _ => {
                let mut p = 0u64;
                if let Some(ref index) = self.index {
                    if let Some((pos, _slot)) = index.find_position(offset) {
                        if pos < self.file_size {
                            p = pos;
                        }
                    }
                }
                p
            }
        };
        if start_pos > self.file_size {
            start_pos = 0;
        }
        self.file.seek(SeekFrom::Start(start_pos))?;

        let mut raw_start: Option<u64> = None;
        let mut end_pos = start_pos;
        let mut count: u32 = 0;
        let mut first_offset = offset;
        let mut last_offset = offset;
        let mut budget = max_bytes;
        let mut body_bytes: u64 = 0;

        loop {
            // 预算闸门与 read_from 完全同口径：预算耗尽即止（首条也收
            // 不到——read_from 对 max_bytes=0 同样返回空）；跨预算的边界
            // 记录**收下再止步**（read_from 的 over_limit 语义：push 后 break）
            if budget == 0 {
                break;
            }
            let p = self.file.stream_position()?;
            // 每条只读 16B：frame_len(4) + crc(4) + offset(8)
            let mut hdr = [0u8; 16];
            if self.file.read_exact(&mut hdr).is_err() {
                if self.refresh_file_size_if_grown()? {
                    self.file.seek(SeekFrom::Start(p))?;
                    continue;
                }
                break; // EOF
            }
            let frame_len = u32::from_be_bytes(hdr[0..4].try_into().unwrap());
            let rec_off = i64::from_be_bytes(hdr[8..16].try_into().unwrap());
            if frame_len < MIN_FRAME_LEN || frame_len > MAX_RECORD_FRAME {
                break; // 撕裂/损坏：其后不可信（与 read_from 口径一致）
            }
            if p + 4 + frame_len as u64 > self.file_size {
                if self.refresh_file_size_if_grown()? {
                    self.file.seek(SeekFrom::Start(p))?;
                    continue;
                }
                break;
            }
            if rec_off < offset {
                // 索引定位的前扫跳过（index_interval 粒度内的少量记录）
                self.file.seek_relative(frame_len as i64 - 12);
                continue;
            }
            let body_len = (frame_len - 4) as u64; // = 24 + klen + vlen
            if raw_start.is_none() {
                raw_start = Some(p);
                first_offset = rec_off;
            }
            budget = budget.saturating_sub(body_len);
            count += 1;
            body_bytes += body_len;
            last_offset = rec_off;
            // 帧内推进：已读 16B，记录全长 4+frame_len。必须用 seek_relative
            // 而非 Seek::seek——BufReader::seek 恒丢弃缓冲并打 lseek syscall
            // （每条 2 个 syscall + 缓冲重建），seek_relative 在缓冲内是纯
            // 指针移动（实测曾致 span 路径 CPU/MiB 10× 于逐条路径）
            self.file.seek_relative(frame_len as i64 - 12);
            end_pos = p + 4 + frame_len as u64;
        }

        if count == 0 {
            return Ok(Some(SpanRead {
                raw: Vec::new(),
                first_offset: offset,
                last_offset: offset - 1,
                record_count: 0,
                body_bytes: 0,
            }));
        }

        // 整段一次拷贝（页缓存命中时即一次 memcpy；take 限长防读到
        // 定界之后的并发追加字节）
        let len = (end_pos - raw_start.unwrap()) as usize;
        let mut raw = Vec::with_capacity(len);
        self.file.seek(SeekFrom::Start(raw_start.unwrap()))?;
        self.file
            .by_ref()
            .take(len as u64)
            .read_to_end(&mut raw)
            .context("span 整段读取失败")?;
        if raw.len() != len {
            // 定界后文件被截断（撕裂修复竞态）：退回已读前缀，游标按完整
            // 记录计——本防御分支实际不可达（截断只发生在重启修复期）
            warn!(
                "[Segment] {} span 读取短读：{} / {} 字节",
                self.path,
                raw.len(),
                len
            );
        }

        // 游标推进到末条完整记录结束处
        self.seq_cursor = Some((last_offset + 1, end_pos));

        Ok(Some(SpanRead {
            raw,
            first_offset,
            last_offset,
            record_count: count,
            body_bytes,
        }))
    }

    /// 若底层文件比 open() 快照变长（活跃段被追加），刷新 file_size 并返回 true。
    /// 仅在读取遇到 Eof/撕裂（read_from 冷路径）或 latest_offset 首扫前调用，
    /// 一次 fstat；非活跃段不可变，恒返回 false。stat 失败按未变长处理（保守）。
    fn refresh_file_size_if_grown(&mut self) -> Result<bool> {
        let new_size = self
            .file
            .get_ref()
            .metadata()
            .map(|m| m.len())
            .unwrap_or(self.file_size);
        if new_size > self.file_size {
            debug!(
                "[Segment] {} 文件增长（活跃段追加）: {} -> {}，刷新读取边界",
                self.path, self.file_size, new_size
            );
            self.file_size = new_size;
            Ok(true)
        } else {
            Ok(false)
        }
    }

    /// 按时间定位（v0.8 时间戳索引）：返回段内首条 `timestamp >= target_ts`
    /// 的 `(offset, timestamp)`；段内全部记录都早于 target_ts 时返回 None。
    ///
    /// 路径：时间索引二分出起始 offset（早于首 slot / 无 slot 时从段首），
    /// 顺序扫描至命中——扫描量通常 < index_interval 条（slot 粒度）。
    /// 时钟回拨等局部乱序退化为小窗顺序扫，语义不变（offset 序优先）。
    /// 活跃段：先刷新文件边界（stat），并发追加由撕裂尾处理天然兼容。
    pub fn search_offset_by_time(&mut self, target_ts: i64) -> Result<Option<(i64, i64)>> {
        let start_offset = self
            .time_index
            .as_ref()
            .and_then(|t| t.find_offset_for_time(target_ts))
            .unwrap_or(self.base_offset)
            .max(self.base_offset);
        self.refresh_file_size_if_grown()?;
        let mut off = start_offset;
        // 索引提示越过有效数据（撕裂/滞后残留）时回退段首重扫一次
        let mut hinted = off > self.base_offset;
        loop {
            // 1MB 窗口（顺序游标命中，跨窗续扫）；到达段尾返回空
            let msgs = self.read_from(off, 1 << 20)?;
            if msgs.is_empty() {
                if hinted {
                    hinted = false;
                    off = self.base_offset;
                    continue;
                }
                return Ok(None);
            }
            if let Some(m) = msgs.iter().find(|m| m.timestamp >= target_ts) {
                return Ok(Some((m.offset, m.timestamp)));
            }
            let next = msgs.last().unwrap().offset + 1;
            if next <= off {
                // 防御：游标未推进（理论上不发生），终止避免死循环
                return Ok(None);
            }
            off = next;
        }
    }

    /// 获取最新消息的 offset（最后一条完整记录）
    ///
    /// 结果缓存：段文件不可变（活跃段的最新值由 LogStore 走 writer 内存值，
    /// 不调用本方法），首次从末索引点扫描后永久复用，O(1)。
    pub fn latest_offset(&mut self) -> Result<i64> {
        if let Some(cached) = self.latest_cache {
            if crate::trace_enabled() {
                eprintln!(
                    "[TRACE latest_offset] {} CACHE HIT {} (file_size={})",
                    self.path.rsplit('/').next().unwrap_or(""),
                    cached,
                    self.file_size
                );
            }
            return Ok(cached);
        }
        // reader 可能在段仍活跃时被缓存（快照偏小）；滚动后本段成为非活跃段、
        // 首扫 latest 在此进行——先刷新快照，避免把段尾记录挡在旧边界外
        let before = self.file_size;
        self.refresh_file_size_if_grown()?;
        let offset = self.latest_offset_scan()?;
        self.latest_cache = Some(offset);
        if crate::trace_enabled() {
            eprintln!(
                "[TRACE latest_offset] {} SCAN -> {} (file_size {} -> {})",
                self.path.rsplit('/').next().unwrap_or(""),
                offset,
                before,
                self.file_size
            );
        }
        Ok(offset)
    }

    fn latest_offset_scan(&mut self) -> Result<i64> {
        if self.file_size == 0 {
            return Ok(self.base_offset);
        }

        // 有索引则从最后一个 slot 附近开始扫描（含越界保护）
        let mut start = 0u64;
        if let Some(ref index) = self.index {
            if let Some((pos, _)) = index.get_last_slot() {
                if pos < self.file_size {
                    start = pos;
                }
            }
        }

        self.file.seek(SeekFrom::Start(start))?;
        let (offset, _, _) = scan_tail(
            &mut self.file,
            self.file_size,
            self.base_offset,
            self.format,
        )?;
        Ok(offset)
    }

    /// 获取文件大小
    pub fn file_size(&self) -> u64 {
        self.file_size
    }

    /// 失效 latest_offset 缓存（LogStore 在段生命周期切换点调用：
    /// writer 接管空段/增长段、滚动旧段）。之后首次查询重扫全量。
    pub(crate) fn invalidate_latest_cache(&mut self) {
        self.latest_cache = None;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::raw_json;
    use serde_json::json;
    use std::fs;
    use tempfile::tempdir;

    /// RawJson → Value 便于断言比较（线字节经 parse 后语义等价）
    fn value_of(m: &Message) -> serde_json::Value {
        serde_json::from_str(m.value.get()).unwrap()
    }

    #[test]
    fn test_crc32_check_value() {
        // CRC-32/ISO-HDLC 标准校验向量
        assert_eq!(crc32(b"123456789"), 0xCBF4_3926);
    }

    #[test]
    fn test_segment_write_read() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("00000000000000000000.log");
        let path_str = path.to_str().unwrap();

        let mut writer = SegmentWriter::create(path_str, 0, 1000).unwrap();

        let msg = Message {
            offset: 0,
            key: Some("test_key".to_string()),
            value: raw_json(&json!({"name": "test"})),
            timestamp: 1234567890,
        };

        let offset = writer.append(&msg).unwrap();
        assert_eq!(offset, 0);
        assert_eq!(writer.current_offset(), 1);

        writer.flush().unwrap();
        drop(writer);

        let mut reader = SegmentReader::open(path_str, 1000).unwrap();
        let messages = reader.read_from(0, 10000).unwrap();
        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0].offset, 0);
        assert_eq!(messages[0].key, Some("test_key".to_string()));
        assert_eq!(value_of(&messages[0]), json!({"name": "test"}));
    }

    #[test]
    fn test_segment_index() {
        let dir = tempdir().unwrap();
        let log_path = dir.path().join("00000000000000000000.log");
        let log_path_str = log_path.to_str().unwrap();

        // 写入 1500 条消息（第 1000 条，即 offset 999，产生 1 个 slot）
        let mut writer = SegmentWriter::create(log_path_str, 0, 1000).unwrap();
        for i in 0..1500 {
            let msg = Message {
                offset: i as i64,
                key: Some(format!("key-{}", i)),
                value: raw_json(&json!({"seq": i})),
                timestamp: 1234567890 + i,
            };
            writer.append(&msg).unwrap();
        }
        writer.flush().unwrap();
        drop(writer);

        let idx_path = dir.path().join("00000000000000000000.log.idx");
        assert!(idx_path.exists(), "Index file should exist");
        let idx_size = fs::metadata(&idx_path).unwrap().len();
        assert_eq!(idx_size, 16, "Should have 1 slot (16 bytes)"); // slot at offset 999

        let mut reader = SegmentReader::open(log_path_str, 1000).unwrap();
        assert!(reader.index.is_some(), "Reader should have index");

        let msgs = reader.read_from(0, 100000).unwrap();
        assert_eq!(msgs.first().map(|m| m.offset), Some(0));

        let msgs = reader.read_from(1000, 100000).unwrap();
        assert_eq!(msgs.first().map(|m| m.offset), Some(1000));

        let msgs = reader.read_from(1200, 100000).unwrap();
        assert_eq!(msgs.first().map(|m| m.offset), Some(1200));
    }

    #[test]
    fn test_index_rebuild_matches_writer_layout() {
        // 索引重建与在线写入的 slot 布局必须一致（曾存在的历史不一致问题）
        let dir = tempdir().unwrap();
        let log_path = dir.path().join("00000000000000000000.log");
        let log_path_str = log_path.to_str().unwrap();

        let mut writer = SegmentWriter::create(log_path_str, 0, 1000).unwrap();
        for i in 0..1500 {
            writer
                .append(&Message {
                    offset: i as i64,
                    key: Some(format!("key-{}", i)),
                    value: raw_json(&json!({"seq": i})),
                    timestamp: 1234567890 + i,
                })
                .unwrap();
        }
        writer.flush().unwrap();
        drop(writer);

        let idx_path = dir.path().join("00000000000000000000.log.idx");
        let original_idx = fs::read(&idx_path).unwrap();
        fs::remove_file(&idx_path).unwrap();

        // 重新打开触发重建
        let mut reader = SegmentReader::open(log_path_str, 1000).unwrap();
        let rebuilt_idx = fs::read(&idx_path).unwrap();
        assert_eq!(
            original_idx, rebuilt_idx,
            "rebuilt index must be byte-identical with writer-produced index"
        );

        let msgs = reader.read_from(1000, 100000).unwrap();
        assert_eq!(msgs.first().map(|m| m.offset), Some(1000));
    }

    #[test]
    fn test_torn_tail_truncated_on_reopen() {
        // 回归：崩溃残留半条记录 → 重开时截断，offset 正常续写
        let dir = tempdir().unwrap();
        let path = dir.path().join("00000000000000000000.log");
        let path_str = path.to_str().unwrap();

        let mut writer = SegmentWriter::create(path_str, 0, 1000).unwrap();
        for i in 0..3 {
            writer
                .append(&Message {
                    offset: i,
                    key: Some(format!("k-{}", i)),
                    value: raw_json(&json!({"seq": i})),
                    timestamp: 1700000000 + i,
                })
                .unwrap();
        }
        writer.flush().unwrap();
        drop(writer);
        let clean_len = fs::metadata(&path).unwrap().len();

        // 模拟崩溃：文件尾追加撕裂的半条记录
        let mut f = OpenOptions::new().append(true).open(&path).unwrap();
        f.write_all(&[0x00, 0x00, 0x00, 0x2C, 0xAA, 0xBB]).unwrap(); // 假帧头 + 2 字节
        drop(f);
        assert!(fs::metadata(&path).unwrap().len() > clean_len);

        // 重新打开：截断撕裂尾，offset 从 3 继续
        let mut writer = SegmentWriter::open_existing(path_str, 0, 1000).unwrap();
        assert_eq!(
            writer.current_offset(),
            3,
            "offset must continue after torn tail"
        );
        let off = writer
            .append(&Message {
                offset: 0,
                key: None,
                value: raw_json(&json!({"after": "crash"})),
                timestamp: 1700000009,
            })
            .unwrap();
        assert_eq!(off, 3);
        writer.flush().unwrap();
        drop(writer);
        assert_eq!(fs::metadata(&path).unwrap().len() > clean_len, true);

        // 全部 4 条消息可读，无错位
        let mut reader = SegmentReader::open(path_str, 1000).unwrap();
        let msgs = reader.read_from(0, 1_000_000).unwrap();
        assert_eq!(msgs.len(), 4);
        assert_eq!(msgs[3].offset, 3);
        assert_eq!(value_of(&msgs[3]), json!({"after": "crash"}));
    }

    #[test]
    fn test_crc_corruption_stops_read_cleanly() {
        // 回归：记录中字节损坏 → CRC 拦截，读到损坏点为止，不错位
        let dir = tempdir().unwrap();
        let path = dir.path().join("00000000000000000000.log");
        let path_str = path.to_str().unwrap();

        let mut writer = SegmentWriter::create(path_str, 0, 1000).unwrap();
        for i in 0..3 {
            writer
                .append(&Message {
                    offset: i,
                    key: Some("k".to_string()),
                    value: raw_json(&json!({"seq": i})),
                    timestamp: 1700000000 + i,
                })
                .unwrap();
        }
        writer.flush().unwrap();
        drop(writer);

        // 翻转第 2 条记录 body 中的一个字节（破坏 CRC）
        // 记录 0 帧长 = 4 + 4 + (8+8+4+1+4+9) = 42；记录 1 起始于 42，body 起始于 42+8
        let mut data = fs::read(&path).unwrap();
        let corrupt_at = 42 + 8; // 记录 1 的 offset 字段区域
        assert!(corrupt_at < data.len());
        data[corrupt_at] ^= 0xFF;
        fs::write(&path, &data).unwrap();

        let mut reader = SegmentReader::open(path_str, 1000).unwrap();
        let msgs = reader.read_from(0, 1_000_000).unwrap();
        assert_eq!(
            msgs.len(),
            1,
            "only record 0 should be readable before corruption"
        );
        assert_eq!(msgs[0].offset, 0);
    }

    #[test]
    fn test_legacy_segment_readable_and_needs_rotation() {
        // v1（无 CRC）旧数据：可读、latest_offset 正确、但标记为不可追加
        let dir = tempdir().unwrap();
        let path = dir.path().join("00000000000000000000.log");
        let path_str = path.to_str().unwrap();

        let mut legacy = Vec::new();
        for i in 0..3i64 {
            let key = format!("k-{}", i);
            let value = format!("{{\"seq\":{}}}", i);
            legacy.write_i64::<BigEndian>(i).unwrap();
            legacy.write_i64::<BigEndian>(1700000000 + i).unwrap();
            legacy.write_i32::<BigEndian>(key.len() as i32).unwrap();
            legacy.extend_from_slice(key.as_bytes());
            legacy.write_i32::<BigEndian>(value.len() as i32).unwrap();
            legacy.extend_from_slice(value.as_bytes());
        }
        fs::write(&path, &legacy).unwrap();

        // 读端兼容
        let mut reader = SegmentReader::open(path_str, 1000).unwrap();
        assert_eq!(reader.format, SegmentFormat::Legacy);
        let msgs = reader.read_from(0, 1_000_000).unwrap();
        assert_eq!(msgs.len(), 3);
        assert_eq!(msgs[2].offset, 2);
        assert_eq!(value_of(&msgs[2]), json!({"seq": 2}));
        assert_eq!(reader.latest_offset().unwrap(), 2);

        // 写端：needs_rotation = true（不允许往 v1 文件追加 v2 记录）
        let writer = SegmentWriter::open_existing(path_str, 0, 1000).unwrap();
        assert!(
            writer.needs_rotation(),
            "legacy segment with data must rotate"
        );
    }

    #[test]
    fn test_create_on_nonempty_file_recovers_offset() {
        // 回归：create() 打开已有数据的文件必须扫描恢复 offset，
        // 不允许从 0 重置（历史上 base_offset==0 分支导致重复 offset）
        let dir = tempdir().unwrap();
        let path = dir.path().join("00000000000000000000.log");
        let path_str = path.to_str().unwrap();

        let mut writer = SegmentWriter::create(path_str, 0, 1000).unwrap();
        for i in 0..5 {
            writer
                .append(&Message {
                    offset: 0,
                    key: None,
                    value: raw_json(&json!({"seq": i})),
                    timestamp: 1700000000,
                })
                .unwrap();
        }
        writer.flush().unwrap();
        drop(writer);

        // 再次 create 同一路径：必须从 5 继续，而不是重置为 0
        let mut writer2 = SegmentWriter::create(path_str, 0, 1000).unwrap();
        assert_eq!(writer2.current_offset(), 5);
        let off = writer2
            .append(&Message {
                offset: 0,
                key: None,
                value: raw_json(&json!({"seq": 99})),
                timestamp: 1700000001,
            })
            .unwrap();
        assert_eq!(off, 5);

        let mut reader = SegmentReader::open(path_str, 1000).unwrap();
        let msgs = reader.read_from(0, 1_000_000).unwrap();
        assert_eq!(msgs.len(), 6);
        let offsets: Vec<i64> = msgs.iter().map(|m| m.offset).collect();
        assert_eq!(offsets, vec![0, 1, 2, 3, 4, 5]);
    }

    // ==================== 时间戳索引（v0.8） ====================

    /// 写 10 条 ts=1000..1009（间隔 3 → slot 在段内第 3/6/9 条，offset 2/5/8）
    fn write_time_series(path: &str) {
        let mut w = SegmentWriter::create(path, 0, 3).unwrap();
        for i in 0..10i64 {
            w.append_item(1000 + i, None, br#"{"i":0}"#).unwrap();
        }
        assert_eq!(w.last_timestamp(), 1009, "last_timestamp 随追加更新");
        w.flush().unwrap();
    }

    fn assert_time_searches(r: &mut SegmentReader) {
        assert_eq!(
            r.search_offset_by_time(0).unwrap(),
            Some((0, 1000)),
            "早于全部 → 首条"
        );
        assert_eq!(r.search_offset_by_time(1000).unwrap(), Some((0, 1000)));
        assert_eq!(r.search_offset_by_time(1002).unwrap(), Some((2, 1002)));
        assert_eq!(
            r.search_offset_by_time(1005).unwrap(),
            Some((5, 1005)),
            "槽点命中"
        );
        assert_eq!(
            r.search_offset_by_time(1007).unwrap(),
            Some((7, 1007)),
            "槽间命中（末槽 8 之后顺序扫）"
        );
        assert_eq!(
            r.search_offset_by_time(1009).unwrap(),
            Some((9, 1009)),
            "末条"
        );
        assert_eq!(
            r.search_offset_by_time(2000).unwrap(),
            None,
            "晚于全部 → None"
        );
    }

    #[test]
    fn time_index_search_boundaries() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("00000000000000000000.log");
        let path_str = path.to_str().unwrap();
        write_time_series(path_str);
        // 在线写入的 .tidx 直接加载
        let mut r = SegmentReader::open(path_str, 3).unwrap();
        assert_time_searches(&mut r);
    }

    #[test]
    fn time_index_rebuild_equivalence() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("00000000000000000000.log");
        let path_str = path.to_str().unwrap();
        write_time_series(path_str);
        // 删掉 .tidx 强制重建（升级场景）
        std::fs::remove_file(format!("{}.tidx", path_str)).unwrap();
        let mut r = SegmentReader::open(path_str, 3).unwrap();
        assert_time_searches(&mut r);
    }

    #[test]
    fn time_index_last_timestamp_recovery() {
        // 重开 writer（open_existing）：scan_tail 恢复 last_timestamp
        let dir = tempdir().unwrap();
        let path = dir.path().join("00000000000000000000.log");
        let path_str = path.to_str().unwrap();
        write_time_series(path_str);
        let w = SegmentWriter::open_existing(path_str, 0, 3).unwrap();
        assert_eq!(w.last_timestamp(), 1009, "scan_tail 恢复段尾时间戳");
        assert_eq!(w.current_offset(), 10);
    }

    #[test]
    fn time_index_empty_segment_no_slots() {
        // 消息数 < interval：.tidx 无 slot，退化为段首顺序扫（语义不变）
        let dir = tempdir().unwrap();
        let path = dir.path().join("00000000000000000000.log");
        let path_str = path.to_str().unwrap();
        let mut w = SegmentWriter::create(path_str, 0, 1000).unwrap();
        for i in 0..3i64 {
            w.append_item(500 + i, None, br#"{"i":0}"#).unwrap();
        }
        w.flush().unwrap();
        drop(w);
        let mut r = SegmentReader::open(path_str, 1000).unwrap();
        assert_eq!(r.search_offset_by_time(501).unwrap(), Some((1, 501)));
        assert_eq!(r.search_offset_by_time(600).unwrap(), None);
    }

    // ==================== 索引撕裂/滞后防护（2026-11-24）====================
    // durable 应答只 fsync 数据文件（log_store.rs 头注释），索引崩溃后
    // 可能滞后或撕裂。以下测试锁定三道防线：
    //   ① reader 打开校验：撕裂/越界槽位 → rebuild
    //   ② 滞后索引：读路径顺序前扫自描述记录，无需重建
    //   ③ writer 打开对齐：半槽尾巴截断对齐，后续 append 不错位

    /// 写 N 条记录（每 interval 一槽）并返回 log 路径
    fn write_segment(dir: &tempfile::TempDir, n: i64, interval: u64) -> String {
        let path = dir.path().join("00000000000000000000.log");
        let path_str = path.to_str().unwrap().to_string();
        let mut w = SegmentWriter::create(&path_str, 0, interval).unwrap();
        for i in 0..n {
            let v = raw_json(&json!({ "i": i }));
            w.append_item(1000 + i, None, v.get().as_bytes()).unwrap();
        }
        w.flush().unwrap();
        path_str
    }

    #[test]
    fn test_idx_torn_tail_triggers_rebuild() {
        // 撕裂尾槽（追加 5 字节垃圾）→ 打开时校验现形 → 重建 → 读取完整
        let dir = tempdir().unwrap();
        let path_str = write_segment(&dir, 300, 100); // 3 个槽
        let idx = format!("{}.idx", path_str);
        let base_len = fs::metadata(&idx).unwrap().len();
        {
            use std::io::Write;
            let mut f = fs::OpenOptions::new().append(true).open(&idx).unwrap();
            f.write_all(&[0xAA, 0xBB, 0xCC, 0xDD, 0xEE]).unwrap();
        }
        assert_eq!(fs::metadata(&idx).unwrap().len(), base_len + 5);

        let mut r = SegmentReader::open(&path_str, 100).unwrap();
        let msgs = r.read_from(0, 1 << 20).unwrap();
        assert_eq!(msgs.len(), 300, "重建后全量可读");
        assert_eq!(msgs[0].offset, 0);
        assert_eq!(msgs[299].offset, 299);
    }

    #[test]
    fn test_idx_garbage_slot_content_triggers_rebuild() {
        // 槽内容撕裂（文件内、指向记录中间的垃圾位置）：结构校验放过、
        // 内容校验（槽位处记录 offset 必须吻合）现形 → 重建
        let dir = tempdir().unwrap();
        let path_str = write_segment(&dir, 300, 100);
        let idx = format!("{}.idx", path_str);
        let mut bytes = fs::read(&idx).unwrap();
        // 第二槽 position 篡改为 +3（落在记录中间）：16B 槽 = [off:8][pos:8]
        let pos_off = 16 + 8;
        let mut pos = [0u8; 8];
        pos.copy_from_slice(&bytes[pos_off..pos_off + 8]);
        let mut v = u64::from_be_bytes(pos);
        v += 3;
        bytes[pos_off..pos_off + 8].copy_from_slice(&v.to_be_bytes());
        fs::write(&idx, bytes).unwrap();

        let mut r = SegmentReader::open(&path_str, 100).unwrap();
        let msgs = r.read_from(0, 1 << 20).unwrap();
        assert_eq!(msgs.len(), 300, "内容校验触发重建，全量可读");
    }

    #[test]
    fn test_idx_stale_is_safe_without_rebuild() {
        // 滞后索引（截掉最后一槽，模拟 durable 后索引未刷盘）：校验通过
        // （剩余槽全部合法），读路径顺序前扫补齐——无需重建即正确
        let dir = tempdir().unwrap();
        let path_str = write_segment(&dir, 300, 100);
        let idx = format!("{}.idx", path_str);
        let len = fs::metadata(&idx).unwrap().len();
        let f = fs::OpenOptions::new().write(true).open(&idx).unwrap();
        f.set_len(len - 16).unwrap();
        drop(f);

        let mut r = SegmentReader::open(&path_str, 100).unwrap();
        let msgs = r.read_from(0, 1 << 20).unwrap();
        assert_eq!(msgs.len(), 300, "滞后索引顺序前扫自描述记录");
        // 中后段 offset 定位也正确（从更早的槽起扫）
        let msgs = r.read_from(250, 1 << 20).unwrap();
        assert_eq!(msgs[0].offset, 250);
    }

    #[test]
    fn test_writer_aligns_torn_index_tail() {
        // writer 接管撕裂索引：半槽尾巴被截断对齐，此后追加的槽不错位
        let dir = tempdir().unwrap();
        let path_str = write_segment(&dir, 250, 100); // 2 槽 + 50 条
        let idx = format!("{}.idx", path_str);
        {
            use std::io::Write;
            let mut f = fs::OpenOptions::new().append(true).open(&idx).unwrap();
            f.write_all(&[0x11, 0x22, 0x33]).unwrap();
        }
        // writer 接管（open_existing 路径）+ 继续写到第 3 槽触发点
        let mut w = SegmentWriter::open_existing(&path_str, 0, 100).unwrap();
        for i in 250..350i64 {
            let v = raw_json(&json!({ "i": i }));
            w.append_item(1000 + i, None, v.get().as_bytes()).unwrap();
        }
        w.flush().unwrap();
        drop(w);
        // 长度恢复 16 对齐且含第 3 槽（350 条 / 100 间隔 = 3 槽）
        assert_eq!(fs::metadata(&idx).unwrap().len() % 16, 0, "槽位对齐");
        assert_eq!(fs::metadata(&idx).unwrap().len(), 48, "3 槽齐全");

        let mut r = SegmentReader::open(&path_str, 100).unwrap();
        let msgs = r.read_from(0, 1 << 20).unwrap();
        assert_eq!(msgs.len(), 350, "接管追加后全量可读");
        let msgs = r.read_from(200, 1 << 20).unwrap();
        assert_eq!(msgs[0].offset, 200, "索引定位（含新槽）正确");
    }

    #[test]
    fn test_tidx_torn_triggers_rebuild_or_fallback() {
        // .tidx 撕裂尾：校验触发重建（offset 单调性破坏）或查找回退兜底，
        // 时间定位结果始终正确
        let dir = tempdir().unwrap();
        let path_str = write_segment(&dir, 300, 100);
        let tidx = format!("{}.tidx", path_str);
        let mut bytes = fs::read(&tidx).unwrap();
        // 第三槽 offset 篡改为乱序小值（< 第二槽）→ 单调性校验现形
        let off_pos = 32 + 8;
        bytes[off_pos..off_pos + 8].copy_from_slice(&0i64.to_be_bytes());
        fs::write(&tidx, bytes).unwrap();

        let mut r = SegmentReader::open(&path_str, 100).unwrap();
        // 300 条 ts=1000..1299：定位 ts=1250 应落在第 250 条
        let got = r.search_offset_by_time(1250).unwrap();
        assert_eq!(got, Some((250, 1250)), "撕裂 tidx 重建/回退后定位正确");
    }
}
