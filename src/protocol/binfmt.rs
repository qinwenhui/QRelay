//! 二进制线格式（v0.5，L5 记录批）
//!
//! JSON 线格式在 v0.4.1 profile 占 produce 路径 ~39% CPU（值边界扫描 /
//! 转义扫描 / UTF-8 校验 / 数字格式化）。本模块为热路径消息提供二进制
//! 编码：定宽字段 + 长度前缀字节串，解析是 memcpy 级游标推进。
//!
//! ## 格式切换（无握手，逐帧自动识别）
//!
//! 帧内 payload 首字节决定格式：
//! - `0x7B`（`{`）→ JSON（既有格式，所有消息）；
//! - 已知二进制类型码（客户端 0x01/0x02/0x05，服务端 0x03/0x04/0x06）→ 二进制；
//! - 其余 → 不认识就交给 JSON 解析器（报错行为与旧版一致）。
//!
//! 类型码刻意避开 0x09–0x0D（JSON 合法前导空白），也不落在可打印区。
//! v0.8 压缩帧用 0x0E/0x0F（SO/SI 控制字符，同样不在 JSON 合法前导区）。
//!
//! 服务端同时接受两种格式；**应答跟随请求**——二进制请求的应答用二进制
//! （仅 ProduceAck / ProduceBatchAck / FetchResponse（含 Span 形态
//! 0x10）三类，其余与错误应答一律 JSON），JSON 请求永远收到 JSON。
//! 老客户端零改动。
//!
//! ## 字段编码
//!
//! - 整数：大端定宽（u8/i32/u32/i64）；
//! - 名字串（topic/group/client_id，服务端校验保证 ≤255）：`u8 长度 + UTF-8 字节`；
//! - key：`i32 长度（-1 = 无）+ 字节`（与磁盘记录格式一致）；
//! - value：`u32 长度 + 原始字节`——生产侧**不校验 JSON/UTF-8**（省掉
//!   逐字节扫描，契约：发送方保证合法 JSON 字节；消费端构造 RawJson
//!   时兜底校验，非法 value 在 fetch 应答解析处报错）。
//!
//! ## 消息布局
//!
//! ```text
//! Produce(0x01)        : u8 tlen, topic, i32 partition, i32 klen(-1=无), key, u32 vlen, value
//! ProduceBatch(0x02)   : u8 tlen, topic, i32 partition, u32 count,
//!                        { i32 klen, key, u32 vlen, value } × count
//! ProduceAck(0x03)     : u8 status(0=ok/1=err), i64 offset
//! ProduceBatchAck(0x04): u8 status, i64 first_offset, u32 count   // offsets ≡ first..first+count
//! Fetch(0x05)          : u8 tlen, topic, i32 partition, i64 offset, i32 max_bytes,
//!                        u8 glen, group, u8 clen, client_id
//!                        [, i32 wait_ms]（v0.6 长轮询：wait_ms>0 时追加，v0.5 帧=无尾）
//! FetchResponse(0x06)  : u8 tlen, topic, i32 partition, i64 next_offset, u32 count,
//!                        { i64 offset, i64 timestamp, i32 klen(-1=无), key, u32 vlen, value } × count
//! ProduceDurable(0x07) : 布局同 0x01（v0.6.2：服务端 fsync 后才应答）
//! ProduceBatchDurable(0x08): 布局同 0x02（v0.6.2：整批 fsync 后才应答）
//! ProduceBatchLZ4(0x0E) : u8 tlen, topic, i32 partition, u32 count, u32 raw_len,
//!                        LZ4-block({ i32 klen, key, u32 vlen, value } × count)
//!                        （v0.8：0x02 记录块整体压缩，前缀字段同构不压；
//!                         raw_len = 解压后记录块字节数，上限 128MB）
//! FetchResponseLZ4(0x0F): u8 tlen, topic, i32 partition, i64 next_offset, u32 count,
//!                        u32 raw_len, LZ4-block(0x06 记录块)
//!                        （v0.8：仅协商过压缩的连接、记录块 ≥1KB 且压得动才用；
//!                         其余帧仍回 0x06——逐帧自适应，客户端两种都要认）
//! FetchResponseSpan(0x10): u8 tlen, topic, i32 partition, i64 next_offset, u32 count,
//!                        u16 span_count,
//!                        { i64 start_offset, u32 record_count, u32 span_len, raw[span_len] } × span_count
//!                        （仅协商过 SpanFetch 的连接收到；raw = .log v2 段内
//!                         连续原始记录字节 [frame_len:4][crc32:4][body]*，body 布局
//!                         同 0x06 记录——服务端整段 memcpy 直通零组帧，CRC 随行；
//!                         压实/retention 的 offset 洞天然内嵌，游标只看 next_offset）
//! ```
//!
//! ProduceBatch 的 offsets 恒连续（同分区顺序分配），应答只传 first+count，
//! 客户端按需展开——省掉 JSON 数组的逐数字序列化/解析。应答不回带
//! topic/partition（请求-应答严格配对，客户端自己知道问了什么）。
//!
//! 畸形帧（截断/尾部多余字节/非法长度）一律整帧拒绝，与 JSON 路径
//! 在解析层整体拒绝的语义一致。

use byteorder::{BigEndian, WriteBytesExt};

use super::messages::{BatchItem, ClientMessage, Message, ServerMessage, Status};

/// 二进制消息类型码（payload 首字节）
pub mod code {
    pub const PRODUCE: u8 = 0x01;
    pub const PRODUCE_BATCH: u8 = 0x02;
    pub const PRODUCE_ACK: u8 = 0x03;
    pub const PRODUCE_BATCH_ACK: u8 = 0x04;
    pub const FETCH: u8 = 0x05;
    pub const FETCH_RESPONSE: u8 = 0x06;
    /// v0.6.2 acks 分级：durable 版 Produce/ProduceBatch（布局与 0x01/0x02
    /// 完全一致，仅类型码不同——服务端见码即知要 fsync 再应答）。
    /// 老服务端收到 → "未知二进制消息类型" 优雅拒绝（不会误解帧体）。
    /// 0x07/0x08 是控制字符（BEL/BS），不在 JSON 合法前导区，可安全判别。
    pub const PRODUCE_DURABLE: u8 = 0x07;
    pub const PRODUCE_BATCH_DURABLE: u8 = 0x08;
    /// v0.8 传输压缩：0x02 的记录块整体 LZ4 压缩（前缀同构）。
    /// 0x0E/0x0F 是 SO/SI 控制字符，不在 JSON 合法前导区（0x09–0x0D 已被
    /// 刻意避开——那是 JSON 空白 TAB/LF/CR），可安全判别。
    /// 老服务端收到 0x0E → "未知二进制消息类型" 优雅拒绝；压缩只动记录
    /// 块，帧前缀（类型码/名字/定宽字段）永远明文，路由不需解压。
    pub const PRODUCE_BATCH_LZ4: u8 = 0x0E;
    /// v0.8 传输压缩：0x06 FetchResponse 的记录块整体 LZ4 压缩。
    /// 仅对协商过压缩的连接发送（未协商连接永远收不到 0x0F）。
    pub const FETCH_RESPONSE_LZ4: u8 = 0x0F;
    /// 1.0.0 Span 应答：FetchResponse 的原始记录字节直通形态（头布局
    /// 同 0x06，记录块换成带长度前缀的 span 块）。仅对协商过 SpanFetch
    /// 的连接发送（未协商连接永远收 0x06）。0x10（DLE）不在 JSON 合法
    /// 前导区，帧首字节判别安全；0x10 恒不压缩（与 0x0F 的组合 0x11
    /// 预留未用）。
    pub const FETCH_RESPONSE_SPAN: u8 = 0x10;
}

/// 记录块压缩阈值（字节）：小于此值压缩收益盖不过 4 字节 raw_len 前缀
/// 与解压开销，直接走未压缩帧。实测 ~200B×N 的 CDC JSON 批 1KB 起压
/// 稳定有 3× 以上压缩比。
pub const LZ4_MIN_BLOCK: usize = 1024;

/// 解压上限（字节）：raw_len 声明超过此值直接拒绝（防解压炸弹——
/// 声明 4GB 会先按容量分配）。合法业务远低于此（fetch 窗口 ≤16MB、
/// 生产批通常 ≤1MB）。
pub const LZ4_MAX_BLOCK: usize = 128 * 1024 * 1024;

/// 压缩是否值得：省不足 1/8 不压（真实数据里记录框架字节本身重复，
/// 随机值也能"压小"几十字节——那点收益换不来两端 CPU；链路场景里
/// 有意义的压缩至少省 12.5%）。usize 乘 8 无溢出（上限 128MB）。
fn lz4_wins(zlen: usize, raw_len: usize) -> bool {
    zlen * 8 <= raw_len * 7
}

/// payload 是否是客户端可发的二进制帧（服务端入站分派 + 应答格式跟随）
pub fn is_client_binary(payload: &[u8]) -> bool {
    matches!(
        payload.first(),
        Some(&code::PRODUCE)
            | Some(&code::PRODUCE_BATCH)
            | Some(&code::FETCH)
            | Some(&code::PRODUCE_DURABLE)
            | Some(&code::PRODUCE_BATCH_DURABLE)
            | Some(&code::PRODUCE_BATCH_LZ4)
    )
}

// ---------------------------------------------------------------------------
// 游标（带边界检查的读取；错误统一 &'static str，调用方包装）
// ---------------------------------------------------------------------------

struct Cursor<'a> {
    data: &'a [u8],
    pos: usize,
}

impl<'a> Cursor<'a> {
    fn new(data: &'a [u8]) -> Self {
        Self { data, pos: 0 }
    }

    fn u8(&mut self) -> Result<u8, &'static str> {
        let b = *self.data.get(self.pos).ok_or("帧截断（缺 u8）")?;
        self.pos += 1;
        Ok(b)
    }

    fn i32(&mut self) -> Result<i32, &'static str> {
        let s = self
            .data
            .get(self.pos..self.pos + 4)
            .ok_or("帧截断（缺 i32）")?;
        self.pos += 4;
        Ok(i32::from_be_bytes(s.try_into().unwrap()))
    }

    fn u32(&mut self) -> Result<u32, &'static str> {
        let s = self
            .data
            .get(self.pos..self.pos + 4)
            .ok_or("帧截断（缺 u32）")?;
        self.pos += 4;
        Ok(u32::from_be_bytes(s.try_into().unwrap()))
    }

    fn u16(&mut self) -> Result<u16, &'static str> {
        let s = self
            .data
            .get(self.pos..self.pos + 2)
            .ok_or("帧截断（缺 u16）")?;
        self.pos += 2;
        Ok(u16::from_be_bytes(s.try_into().unwrap()))
    }

    /// 尾部可选 i32（v0.6 Fetch.wait_ms）：剩余 0 字节 → 0（v0.5 帧），
    /// 剩余 4 字节 → 读出；其他长度 → 畸形
    fn opt_i32(&mut self) -> Result<i32, &'static str> {
        match self.data.len() - self.pos {
            0 => Ok(0),
            4 => self.i32(),
            _ => Err("帧尾长度非法（可选 i32 尾应为 0 或 4 字节）"),
        }
    }

    fn i64(&mut self) -> Result<i64, &'static str> {
        let s = self
            .data
            .get(self.pos..self.pos + 8)
            .ok_or("帧截断（缺 i64）")?;
        self.pos += 8;
        Ok(i64::from_be_bytes(s.try_into().unwrap()))
    }

    /// u8 长度前缀的名字串（topic/group/client_id）
    fn name(&mut self) -> Result<String, &'static str> {
        let len = self.u8()? as usize;
        let s = self.bytes(len)?;
        std::str::from_utf8(s)
            .map_err(|_| "名字串非 UTF-8")
            .map(|s| s.to_string())
    }

    /// i32 长度前缀的 key（-1 = 无；与磁盘记录格式一致）
    fn key(&mut self) -> Result<Option<String>, &'static str> {
        match self.i32()? {
            len if len < 0 => Ok(None),
            len => {
                let s = self.bytes(len as usize)?;
                std::str::from_utf8(s)
                    .map_err(|_| "key 非 UTF-8")
                    .map(|s| Some(s.to_string()))
            }
        }
    }

    fn bytes(&mut self, len: usize) -> Result<&'a [u8], &'static str> {
        // usize 溢出防御：len 来自 u32/i32 转换，先与剩余长度比较再相加
        let s = self
            .data
            .get(self.pos..)
            .and_then(|rest| rest.get(..len))
            .ok_or("帧截断（字节段越界）")?;
        self.pos += len;
        Ok(s)
    }

    /// 剩余全部字节（ProduceBatchBin 的 body 一次取走）
    fn rest(&mut self) -> &'a [u8] {
        let s = &self.data[self.pos..];
        self.pos = self.data.len();
        s
    }

    /// 剩余字节数（不消费——rest() 会把游标推到帧尾，只用于取走全部
    /// 剩余的场景；防御性长度检查用本方法）
    fn remaining(&self) -> usize {
        self.data.len() - self.pos
    }

    fn done(&self) -> Result<(), &'static str> {
        if self.pos == self.data.len() {
            Ok(())
        } else {
            Err("帧尾有多余字节")
        }
    }
}

// ---------------------------------------------------------------------------
// 客户端消息：二进制解析（服务端入站）
// ---------------------------------------------------------------------------

/// 解析二进制客户端消息（`payload` 以类型码开头；调用前先过
/// [`is_client_binary`]）。返回 owned 形态：
/// - Produce → `ProduceBin`（value 原始字节，不构造 RawJson）
/// - ProduceBatch → `ProduceBatchBin`（消息体保持原始字节块，handler 层
///   再借出 [`parse_batch_body`]，零逐条分配）
/// - Fetch → 复用既有 `Fetch` variant（字段与 JSON 完全同构）
pub fn parse_client(payload: &[u8]) -> Result<ClientMessage, &'static str> {
    let kind = *payload.first().ok_or("空 payload")?;
    let mut c = Cursor::new(&payload[1..]);
    let msg = match kind {
        code::PRODUCE | code::PRODUCE_DURABLE => {
            let topic = c.name()?;
            let partition = c.i32()?;
            let key = c.key()?;
            let vlen = c.u32()? as usize;
            let value = c.bytes(vlen)?.to_vec();
            ClientMessage::ProduceBin {
                topic,
                partition,
                key,
                value,
                acks: if kind == code::PRODUCE_DURABLE { 2 } else { 1 },
            }
        }
        code::PRODUCE_BATCH | code::PRODUCE_BATCH_DURABLE => {
            let topic = c.name()?;
            let partition = c.i32()?;
            let count = c.u32()?;
            let body = c.rest().to_vec();
            ClientMessage::ProduceBatchBin {
                topic,
                partition,
                count,
                body,
                acks: if kind == code::PRODUCE_BATCH_DURABLE {
                    2
                } else {
                    1
                },
            }
        }
        // v0.8：前缀与 0x02 同构；记录块整体解压后按普通 ProduceBatchBin
        // 走（acks 恒 1——durable + 压缩组合暂未出现，出现时加 0x10 同构码）
        code::PRODUCE_BATCH_LZ4 => {
            let topic = c.name()?;
            let partition = c.i32()?;
            let count = c.u32()?;
            let raw_len = c.u32()? as usize;
            if raw_len > LZ4_MAX_BLOCK {
                return Err("压缩块 raw_len 超上限（疑似解压炸弹）");
            }
            let compressed = c.rest();
            let body = lz4_flex::decompress(compressed, raw_len)
                .map_err(|_| "LZ4 解压失败（数据损坏或 raw_len 不实）")?;
            ClientMessage::ProduceBatchBin {
                topic,
                partition,
                count,
                body,
                acks: 1,
            }
        }
        code::FETCH => {
            let topic = c.name()?;
            let partition = c.i32()?;
            let offset = c.i64()?;
            let max_bytes = c.i32()?;
            let group = c.name()?;
            let client_id = c.name()?;
            // v0.6 长轮询：尾部可选 i32（v0.5 帧无尾 → 0）
            let wait_ms = c.opt_i32()?.max(0) as u32;
            ClientMessage::Fetch {
                topic,
                partition,
                offset,
                max_bytes,
                group,
                client_id,
                wait_ms,
            }
        }
        _ => return Err("未知二进制消息类型"),
    };
    c.done()?;
    Ok(msg)
}

/// 解析 ProduceBatchBin 的 body 为借用条目列表（handler 层调用，
/// 供存储层逐条编码）。body 布局：`{ i32 klen, key, u32 vlen, value } × count`。
/// 畸形 → Err（整批 PROTOCOL_ERROR）。
pub fn parse_batch_body(body: &[u8], count: u32) -> Result<Vec<BatchItem<'_>>, &'static str> {
    let mut c = Cursor::new(body);
    let mut items = Vec::with_capacity(count as usize);
    for _ in 0..count {
        // key 借用（不 owned）：与 value 一样零拷贝进存储编码
        let klen = c.i32()?;
        let key = if klen < 0 {
            None
        } else {
            let k = c.bytes(klen as usize)?;
            Some(std::str::from_utf8(k).map_err(|_| "key 非 UTF-8")?)
        };
        let vlen = c.u32()? as usize;
        let value = c.bytes(vlen)?;
        items.push(BatchItem { key, value });
    }
    c.done()?;
    Ok(items)
}

// ---------------------------------------------------------------------------
// 客户端消息：二进制编码（客户端出站）
// ---------------------------------------------------------------------------

/// 把客户端消息编码为二进制 payload；非热路径类型或名字超长返回 None
/// （调用方回退 JSON）。
pub fn encode_client(msg: &ClientMessage) -> Option<Vec<u8>> {
    let mut buf = Vec::new();
    match msg {
        ClientMessage::Produce {
            topic,
            partition,
            key,
            value,
            acks,
        } => {
            // v0.6.2：acks=2 走 durable 类型码；acks=1 帧与 v0.5 字节级一致
            buf.push(if *acks == 2 {
                code::PRODUCE_DURABLE
            } else {
                code::PRODUCE
            });
            put_name(&mut buf, topic)?;
            buf.write_i32::<BigEndian>(*partition).ok()?;
            put_key(&mut buf, key.as_deref());
            put_value(&mut buf, value.get().as_bytes());
        }
        ClientMessage::ProduceBatch {
            topic,
            partition,
            messages,
            acks,
        } => {
            buf.push(if *acks == 2 {
                code::PRODUCE_BATCH_DURABLE
            } else {
                code::PRODUCE_BATCH
            });
            put_name(&mut buf, topic)?;
            buf.write_i32::<BigEndian>(*partition).ok()?;
            buf.write_u32::<BigEndian>(messages.len() as u32).ok()?;
            for m in messages {
                put_key(&mut buf, m.key.as_deref());
                put_value(&mut buf, m.value.get().as_bytes());
            }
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
            buf.push(code::FETCH);
            put_name(&mut buf, topic)?;
            buf.write_i32::<BigEndian>(*partition).ok()?;
            buf.write_i64::<BigEndian>(*offset).ok()?;
            buf.write_i32::<BigEndian>(*max_bytes).ok()?;
            put_name(&mut buf, group)?;
            put_name(&mut buf, client_id)?;
            // v0.6 长轮询：wait_ms>0 才追加（wait_ms=0 与 v0.5 帧字节级一致）
            if *wait_ms > 0 {
                buf.write_i32::<BigEndian>((*wait_ms).min(i32::MAX as u32) as i32)
                    .ok()?;
            }
        }
        _ => return None, // 冷路径类型走 JSON
    }
    Some(buf)
}

// ---------------------------------------------------------------------------
// 客户端消息：直接构建器（bench 热循环用，绕过 ClientMessage 构造）
// ---------------------------------------------------------------------------

/// 构建 Produce(0x01) payload
pub fn build_produce(topic: &str, partition: i32, key: Option<&str>, value: &[u8]) -> Vec<u8> {
    build_produce_with_acks(topic, partition, key, value, 1)
}

/// 构建 Produce payload（v0.6.2：acks=2 → 0x07 durable 帧，否则 0x01）
pub fn build_produce_with_acks(
    topic: &str,
    partition: i32,
    key: Option<&str>,
    value: &[u8],
    acks: u8,
) -> Vec<u8> {
    let mut buf = Vec::with_capacity(16 + topic.len() + value.len());
    buf.push(if acks == 2 {
        code::PRODUCE_DURABLE
    } else {
        code::PRODUCE
    });
    put_name(&mut buf, topic).expect("topic ≤255 由调用方保证（bench 常量）");
    let _ = buf.write_i32::<BigEndian>(partition);
    put_key(&mut buf, key);
    put_value(&mut buf, value);
    buf
}

/// 构建 ProduceBatch(0x02) payload
pub fn build_produce_batch(
    topic: &str,
    partition: i32,
    key: Option<&str>,
    values: &[Vec<u8>],
) -> Vec<u8> {
    build_produce_batch_with_acks(topic, partition, key, values, 1)
}

/// 构建 ProduceBatch payload（v0.6.2：acks=2 → 0x08 durable 帧，否则 0x02）
pub fn build_produce_batch_with_acks(
    topic: &str,
    partition: i32,
    key: Option<&str>,
    values: &[Vec<u8>],
    acks: u8,
) -> Vec<u8> {
    let mut buf = Vec::with_capacity(24 + topic.len());
    buf.push(if acks == 2 {
        code::PRODUCE_BATCH_DURABLE
    } else {
        code::PRODUCE_BATCH
    });
    put_name(&mut buf, topic).expect("topic ≤255 由调用方保证（bench 常量）");
    let _ = buf.write_i32::<BigEndian>(partition);
    let _ = buf.write_u32::<BigEndian>(values.len() as u32);
    for v in values {
        put_key(&mut buf, key);
        put_value(&mut buf, v);
    }
    buf
}

/// 构建 Fetch(0x05) payload（v0.6：wait_ms>0 时尾部追加 i32，0 与 v0.5 帧一致）
pub fn build_fetch(
    topic: &str,
    partition: i32,
    offset: i64,
    max_bytes: i32,
    group: &str,
    client_id: &str,
    wait_ms: u32,
) -> Vec<u8> {
    let mut buf = Vec::with_capacity(32 + topic.len() + group.len() + client_id.len());
    buf.push(code::FETCH);
    put_name(&mut buf, topic).expect("topic ≤255 由调用方保证");
    let _ = buf.write_i32::<BigEndian>(partition);
    let _ = buf.write_i64::<BigEndian>(offset);
    let _ = buf.write_i32::<BigEndian>(max_bytes);
    put_name(&mut buf, group).expect("group ≤255 由调用方保证");
    put_name(&mut buf, client_id).expect("client_id ≤255 由调用方保证");
    if wait_ms > 0 {
        let _ = buf.write_i32::<BigEndian>(wait_ms.min(i32::MAX as u32) as i32);
    }
    buf
}

/// 构建 ProduceBatch payload（v0.8：记录块 ≥ 阈值且压得动 → 0x0E 压缩帧，
/// 否则退回 0x02——与服务端 FetchResponse 的逐帧自适应同一策略）。
/// 服务端无需协商总是接受解压；acks 恒 1。
pub fn build_produce_batch_lz4(
    topic: &str,
    partition: i32,
    key: Option<&str>,
    values: &[Vec<u8>],
) -> Vec<u8> {
    let mut buf = Vec::with_capacity(24 + topic.len());
    buf.push(code::PRODUCE_BATCH);
    put_name(&mut buf, topic).expect("topic ≤255 由调用方保证");
    let _ = buf.write_i32::<BigEndian>(partition);
    let _ = buf.write_u32::<BigEndian>(values.len() as u32);
    let body_start = buf.len();
    for v in values {
        put_key(&mut buf, key);
        put_value(&mut buf, v);
    }
    let raw_len = buf.len() - body_start;
    if raw_len < LZ4_MIN_BLOCK {
        return buf; // 记录块不足阈值：0x02 原样
    }
    let z = lz4_flex::compress(&buf[body_start..]);
    if !lz4_wins(z.len(), raw_len) {
        return buf; // 压不动（高熵数据）：0x02 原样
    }
    buf.truncate(body_start);
    buf[0] = code::PRODUCE_BATCH_LZ4;
    let _ = buf.write_u32::<BigEndian>(raw_len as u32);
    buf.extend_from_slice(&z);
    buf
}

// ---------------------------------------------------------------------------
// 服务端消息：二进制编码（服务端出站，应答跟随请求格式）
// ---------------------------------------------------------------------------

/// 把服务端消息编码为二进制 payload；`binary=false` 或非热路径类型返回
/// None（调用方回退 JSON——错误应答与管理类应答永远 JSON）。
///
/// v0.8：`fetch_lz4` = 本连接协商过压缩——FetchResponse 记录块 ≥
/// [`LZ4_MIN_BLOCK`] 且压得动时输出 0x0F 压缩帧，否则（含未协商连接）
/// 输出 0x06，逐帧自适应。策略：先按 0x06 布局直接编进 buf（单缓冲零
/// 额外拷贝），压缩赢了就地截断换码——未压缩路径与 v0.5 字节级一致。
pub fn encode_server(msg: &ServerMessage, binary: bool, fetch_lz4: bool) -> Option<Vec<u8>> {
    if !binary {
        return None;
    }
    let mut buf = Vec::new();
    match msg {
        ServerMessage::ProduceAck { offset, status, .. } => {
            buf.push(code::PRODUCE_ACK);
            buf.push(status_byte(status));
            buf.write_i64::<BigEndian>(*offset).ok()?;
        }
        ServerMessage::ProduceBatchAck {
            offsets, status, ..
        } => {
            buf.push(code::PRODUCE_BATCH_ACK);
            buf.push(status_byte(status));
            let first = offsets.first().copied().unwrap_or(0);
            buf.write_i64::<BigEndian>(first).ok()?;
            buf.write_u32::<BigEndian>(offsets.len() as u32).ok()?;
        }
        ServerMessage::FetchResponse {
            topic,
            partition,
            next_offset,
            messages,
        } => {
            buf.push(code::FETCH_RESPONSE);
            put_name(&mut buf, topic)?;
            buf.write_i32::<BigEndian>(*partition).ok()?;
            buf.write_i64::<BigEndian>(*next_offset).ok()?;
            buf.write_u32::<BigEndian>(messages.len() as u32).ok()?;
            let body_start = buf.len();
            for m in messages {
                buf.write_i64::<BigEndian>(m.offset).ok()?;
                buf.write_i64::<BigEndian>(m.timestamp).ok()?;
                put_key(&mut buf, m.key.as_deref());
                put_value(&mut buf, m.value.get().as_bytes());
            }
            let raw_len = buf.len() - body_start;
            if fetch_lz4 && raw_len >= LZ4_MIN_BLOCK {
                let z = lz4_flex::compress(&buf[body_start..]);
                if lz4_wins(z.len(), raw_len) {
                    buf.truncate(body_start);
                    buf[0] = code::FETCH_RESPONSE_LZ4;
                    buf.write_u32::<BigEndian>(raw_len as u32).ok()?;
                    buf.extend_from_slice(&z);
                }
            }
        }
        // 1.0.0 Span 应答：.log 原始记录字节直通（恒不压缩——协商语义
        // 上 span 优先于 0x0F，见 messages.rs SpanFetchOk 注释）
        ServerMessage::FetchResponseSpan {
            topic,
            partition,
            next_offset,
            count,
            spans,
        } => {
            // 一次预留（fetch 窗口可达 16MB，逐段 push 的重复扩容是纯损耗）
            buf.reserve(
                24 + topic.len() + spans.iter().map(|s| s.raw.len() + 16).sum::<usize>(),
            );
            buf.push(code::FETCH_RESPONSE_SPAN);
            put_name(&mut buf, topic)?;
            buf.write_i32::<BigEndian>(*partition).ok()?;
            buf.write_i64::<BigEndian>(*next_offset).ok()?;
            buf.write_u32::<BigEndian>(*count).ok()?;
            buf.write_u16::<BigEndian>(spans.len() as u16).ok()?;
            for s in spans {
                buf.write_i64::<BigEndian>(s.start_offset).ok()?;
                buf.write_u32::<BigEndian>(s.record_count).ok()?;
                buf.write_u32::<BigEndian>(s.raw.len() as u32).ok()?;
                buf.extend_from_slice(&s.raw);
            }
        }
        _ => return None, // Error / ConnectOk / 管理类应答走 JSON（客户端自动识别）
    }
    Some(buf)
}

// ---------------------------------------------------------------------------
// 服务端消息：解析（客户端入站，自动识别 JSON / 二进制）
// ---------------------------------------------------------------------------

/// 解析服务端应答 payload：二进制类型码 → 二进制解析；否则按 JSON 解析。
/// 二进制 ProduceAck / ProduceBatchAck 不回带 topic/partition（请求-应答
/// 严格配对），此处填空串/0——只关心 offset/status 的调用方无感。
pub fn parse_server(payload: &[u8]) -> Result<ServerMessage, String> {
    let kind = match payload.first() {
        Some(&k)
            if matches!(
                k,
                code::PRODUCE_ACK
                    | code::PRODUCE_BATCH_ACK
                    | code::FETCH_RESPONSE
                    | code::FETCH_RESPONSE_LZ4
                    | code::FETCH_RESPONSE_SPAN
            ) =>
        {
            k
        }
        _ => return serde_json::from_slice(payload).map_err(|e| e.to_string()),
    };
    let mut c = Cursor::new(&payload[1..]);
    let msg = (|| -> Result<ServerMessage, &'static str> {
        Ok(match kind {
            code::PRODUCE_ACK => {
                let status = status_from(c.u8()?)?;
                let offset = c.i64()?;
                ServerMessage::ProduceAck {
                    topic: String::new(),
                    partition: 0,
                    offset,
                    status,
                }
            }
            code::PRODUCE_BATCH_ACK => {
                let status = status_from(c.u8()?)?;
                let first = c.i64()?;
                let count = c.u32()? as usize;
                ServerMessage::ProduceBatchAck {
                    topic: String::new(),
                    partition: 0,
                    offsets: (first..first + count as i64).collect(),
                    status,
                }
            }
            code::FETCH_RESPONSE | code::FETCH_RESPONSE_LZ4 => {
                let topic = c.name()?;
                let partition = c.i32()?;
                let next_offset = c.i64()?;
                let count = c.u32()? as usize;
                // 0x0F：记录块整体解压后按 0x06 布局解析；0x06：剩余字节即记录块
                let owned: Option<Vec<u8>>;
                let records: &[u8] = if kind == code::FETCH_RESPONSE_LZ4 {
                    let raw_len = c.u32()? as usize;
                    if raw_len > LZ4_MAX_BLOCK {
                        Err("压缩块 raw_len 超上限（疑似解压炸弹）")?;
                    }
                    let compressed = c.rest();
                    owned = Some(
                        lz4_flex::decompress(compressed, raw_len)
                            .map_err(|_| "LZ4 解压失败（数据损坏或 raw_len 不实）")?,
                    );
                    owned.as_deref().unwrap_or(&[])
                } else {
                    c.rest()
                };
                let mut rc = Cursor::new(records);
                let mut messages = Vec::with_capacity(count);
                for _ in 0..count {
                    let offset = rc.i64()?;
                    let timestamp = rc.i64()?;
                    let key = rc.key()?;
                    let vlen = rc.u32()? as usize;
                    let vbytes = rc.bytes(vlen)?;
                    // value 语义 = JSON 字节：这里构造 RawJson 校验一次
                    // （契约兜底：二进制生产端承诺合法 JSON）
                    let s = String::from_utf8(vbytes.to_vec()).map_err(|_| "value 非 UTF-8")?;
                    let value =
                        serde_json::value::RawValue::from_string(s).map_err(|_| "value 非 JSON")?;
                    messages.push(Message {
                        offset,
                        key,
                        value,
                        timestamp,
                    });
                }
                rc.done()?;
                ServerMessage::FetchResponse {
                    topic,
                    partition,
                    next_offset,
                    messages,
                }
            }
            // 1.0.0 Span 应答：头同 0x06，记录块换成带长度前缀的 span 块。
            // 客户端侧解回逐条 Message（普通 FetchResponse）——SDK/CLI/
            // replication 消费代码零改动。span 内记录 = .log v2 原样字节
            // [frame_len:4][crc32:4][body]*，body 布局与 0x06 记录一致；
            // frame_len 用于步进（CRC 随行不校验，与 0x06 路径口径一致）。
            code::FETCH_RESPONSE_SPAN => {
                let topic = c.name()?;
                let partition = c.i32()?;
                let next_offset = c.i64()?;
                let count = c.u32()? as usize;
                let span_count = c.u16()? as usize;
                // 块数防御：每块最小头 16B，超帧长的声明直接拒绝
                if span_count > c.remaining() / 16 {
                    Err("span_count 与帧长不符（疑似损坏）")?;
                }
                let mut messages = Vec::with_capacity(count.min(1 << 20));
                let mut total = 0usize;
                for _ in 0..span_count {
                    let _start_offset = c.i64()?;
                    let record_count = c.u32()? as usize;
                    let span_len = c.u32()? as usize;
                    let mut rc = Cursor::new(c.bytes(span_len)?);
                    for _ in 0..record_count {
                        let frame_len = rc.u32()? as usize;
                        // frame_len = crc(4) + body；长度字段已读出，本条还需
                        // 恰好 frame_len 字节（remaining 不消费游标）
                        if frame_len < 28 || frame_len > rc.remaining() {
                            Err("span 记录 frame_len 越界（疑似损坏）")?;
                        }
                        let _crc = rc.bytes(4)?;
                        let offset = rc.i64()?;
                        let timestamp = rc.i64()?;
                        let key = rc.key()?;
                        let vlen = rc.u32()? as usize;
                        let vbytes = rc.bytes(vlen)?;
                        let s = String::from_utf8(vbytes.to_vec())
                            .map_err(|_| "value 非 UTF-8")?;
                        let value = serde_json::value::RawValue::from_string(s)
                            .map_err(|_| "value 非 JSON")?;
                        messages.push(Message {
                            offset,
                            key,
                            value,
                            timestamp,
                        });
                    }
                    rc.done()?;
                    total += record_count;
                }
                if total != count {
                    Err("span 记录总数与头部 count 不符")?;
                }
                ServerMessage::FetchResponse {
                    topic,
                    partition,
                    next_offset,
                    messages,
                }
            }
            _ => unreachable!("kind 已由上方 match 限定"),
        })
    })()
    .map_err(|e: &str| e.to_string())?;
    c.done().map_err(|e| e.to_string())?;
    Ok(msg)
}

// ---------------------------------------------------------------------------
// 共享小工具
// ---------------------------------------------------------------------------

fn status_byte(s: &Status) -> u8 {
    match s {
        Status::Ok => 0,
        Status::Error => 1,
    }
}

fn status_from(b: u8) -> Result<Status, &'static str> {
    match b {
        0 => Ok(Status::Ok),
        1 => Ok(Status::Error),
        _ => Err("非法 status 字节"),
    }
}

/// 写名字串；超 255 字节返回 None（编码方回退 JSON）
fn put_name(buf: &mut Vec<u8>, s: &str) -> Option<()> {
    if s.len() > 255 {
        return None;
    }
    let _ = buf.write_u8(s.len() as u8);
    buf.extend_from_slice(s.as_bytes());
    Some(())
}

fn put_key(buf: &mut Vec<u8>, key: Option<&str>) {
    match key {
        Some(k) => {
            let _ = buf.write_i32::<BigEndian>(k.len() as i32);
            buf.extend_from_slice(k.as_bytes());
        }
        None => {
            let _ = buf.write_i32::<BigEndian>(-1);
        }
    }
}

fn put_value(buf: &mut Vec<u8>, value: &[u8]) {
    let _ = buf.write_u32::<BigEndian>(value.len() as u32);
    buf.extend_from_slice(value);
}

// ---------------------------------------------------------------------------
// 测试
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::messages::raw_json;

    /// 全类型 round-trip：build → parse → 字段一致
    #[test]
    fn client_roundtrip() {
        // Produce（带 key）
        let p = build_produce("orders", 3, Some("k1"), br#"{"a":1}"#);
        assert!(is_client_binary(&p));
        match parse_client(&p).unwrap() {
            ClientMessage::ProduceBin {
                topic,
                partition,
                key,
                value,
                acks,
            } => {
                assert_eq!(
                    (topic.as_str(), partition, key.as_deref()),
                    ("orders", 3, Some("k1"))
                );
                assert_eq!(acks, 1);
                assert_eq!(value, br#"{"a":1}"#);
            }
            other => panic!("expected ProduceBin, got {:?}", other.get_type()),
        }

        // ProduceBatch（key=None / Some 混合）
        let vals = vec![br#"{"id":1}"#.to_vec(), br#"[1,2]"#.to_vec()];
        let p = build_produce_batch("orders", 0, None, &vals);
        match parse_client(&p).unwrap() {
            ClientMessage::ProduceBatchBin {
                topic,
                partition,
                count,
                body,
                acks,
            } => {
                assert_eq!((topic.as_str(), partition, count), ("orders", 0, 2));
                assert_eq!(acks, 1);
                let items = parse_batch_body(&body, count).unwrap();
                assert_eq!(items.len(), 2);
                assert_eq!(items[0].key, None);
                assert_eq!(items[0].value, br#"{"id":1}"#);
                assert_eq!(items[1].value, br#"[1,2]"#);
            }
            other => panic!("expected ProduceBatchBin, got {:?}", other.get_type()),
        }

        // Fetch（v0.6 长轮询：带 wait_ms）
        let p = build_fetch("orders", 2, 100, 1024, "g1", "c1", 5000);
        match parse_client(&p).unwrap() {
            ClientMessage::Fetch {
                topic,
                partition,
                offset,
                max_bytes,
                group,
                client_id,
                wait_ms,
            } => {
                assert_eq!(
                    (topic.as_str(), partition, offset, max_bytes),
                    ("orders", 2, 100, 1024)
                );
                assert_eq!((group.as_str(), client_id.as_str()), ("g1", "c1"));
                assert_eq!(wait_ms, 5000);
            }
            other => panic!("expected Fetch, got {:?}", other.get_type()),
        }
    }

    /// v0.6.2 acks 分级：durable 帧类型码（0x07/0x08）
    /// - 布局与 0x01/0x02 完全一致（仅类型码不同），解析出 acks=2；
    /// - acks=1 帧（0x01/0x02）字节级不变，解析出 acks=1；
    /// - is_client_binary 认识新码；encode_client 按acks 选码。
    #[test]
    fn acks_durable_wire_compat() {
        // durable 单条：0x07，布局同 0x01
        let d = build_produce_with_acks("orders", 3, Some("k1"), br#"{"a":1}"#, 2);
        assert_eq!(d[0], code::PRODUCE_DURABLE);
        // 剥掉首字节换 0x01 → acks=1 帧（布局等价验证）
        let mut plain = d.clone();
        plain[0] = code::PRODUCE;
        assert_eq!(plain, build_produce("orders", 3, Some("k1"), br#"{"a":1}"#));
        match parse_client(&d).unwrap() {
            ClientMessage::ProduceBin {
                topic,
                partition,
                key,
                value,
                acks,
            } => {
                assert_eq!(
                    (topic.as_str(), partition, key.as_deref()),
                    ("orders", 3, Some("k1"))
                );
                assert_eq!(value, br#"{"a":1}"#);
                assert_eq!(acks, 2);
            }
            other => panic!("expected ProduceBin, got {:?}", other.get_type()),
        }

        // durable 批量：0x08，布局同 0x02
        let vals = vec![br#"{"id":1}"#.to_vec(), br#"[1,2]"#.to_vec()];
        let d = build_produce_batch_with_acks("orders", 0, None, &vals, 2);
        assert_eq!(d[0], code::PRODUCE_BATCH_DURABLE);
        let mut plain = d.clone();
        plain[0] = code::PRODUCE_BATCH;
        assert_eq!(plain, build_produce_batch("orders", 0, None, &vals));
        match parse_client(&d).unwrap() {
            ClientMessage::ProduceBatchBin {
                topic,
                partition,
                count,
                body,
                acks,
            } => {
                assert_eq!((topic.as_str(), partition, count), ("orders", 0, 2));
                assert_eq!(parse_batch_body(&body, count).unwrap().len(), 2);
                assert_eq!(acks, 2);
            }
            other => panic!("expected ProduceBatchBin, got {:?}", other.get_type()),
        }

        // 新码可被服务端识别为客户端二进制帧
        assert!(is_client_binary(&[code::PRODUCE_DURABLE]));
        assert!(is_client_binary(&[code::PRODUCE_BATCH_DURABLE]));
        // 0x07/0x08 是控制字符，不在 JSON 合法前导区
        assert_eq!(code::PRODUCE_DURABLE, 0x07);
        assert_eq!(code::PRODUCE_BATCH_DURABLE, 0x08);

        // encode_client：JSON 形态 Produce 按acks 选码
        let mk = |acks: u8| ClientMessage::Produce {
            topic: "t".into(),
            partition: 0,
            key: None,
            value: crate::protocol::messages::raw_json(&serde_json::json!({})),
            acks,
        };
        assert_eq!(encode_client(&mk(1)).unwrap()[0], code::PRODUCE);
        assert_eq!(encode_client(&mk(2)).unwrap()[0], code::PRODUCE_DURABLE);
    }

    /// v0.5 旧 Fetch 帧（无 wait_ms 尾）解析为 wait_ms=0；非法尾长拒绝
    #[test]
    fn fetch_wait_ms_wire_compat() {
        // wait_ms=0：不追加尾，与 v0.5 帧字节级一致
        let p = build_fetch("t", 0, 0, 100, "g", "c", 0);
        let legacy = {
            let mut v = build_fetch("t", 0, 0, 100, "g", "c", 1234);
            // 手工剥掉尾 4 字节 = 模拟 v0.5 客户端帧
            v.truncate(v.len() - 4);
            v
        };
        assert_eq!(p, legacy, "wait_ms=0 时帧应与 v0.5 字节级一致");
        match parse_client(&legacy).unwrap() {
            ClientMessage::Fetch { wait_ms, .. } => assert_eq!(wait_ms, 0),
            other => panic!("expected Fetch, got {:?}", other.get_type()),
        }
        // 尾部长度非 0/4 字节 → 畸形拒绝
        let mut bad = legacy.clone();
        bad.push(0x00);
        assert!(parse_client(&bad).is_err());
    }

    /// 畸形帧拒绝：截断 / 尾部多余 / body 与 count 不符
    #[test]
    fn malformed_rejected() {
        let p = build_produce("t", 0, None, b"v");
        assert!(parse_client(&p).is_ok());
        // 截断
        assert!(parse_client(&p[..p.len() - 1]).is_err());
        // 尾部多余
        let mut extra = p.clone();
        extra.push(0xFF);
        assert!(parse_client(&extra).is_err());
        // 未知类型码（不过 is_client_binary，parse_client 兜底报错）
        assert!(parse_client(&[0x07, 0x00]).is_err());

        // batch body：count=2 但 body 只有一条 → 整批拒绝
        let vals = vec![b"v1".to_vec()];
        let p = build_produce_batch("t", 0, None, &vals);
        match parse_client(&p).unwrap() {
            ClientMessage::ProduceBatchBin { count, body, .. } => {
                assert!(parse_batch_body(&body, 2).is_err());
                let _ = count;
            }
            other => panic!("expected ProduceBatchBin, got {:?}", other.get_type()),
        }
        // body 尾部多余字节
        assert!(parse_batch_body(&[0xFF, 0xFF, 0xFF, 0xFF], 0).is_err()); // klen=-1 后无 vlen
        assert!(parse_batch_body(&[], 0).is_ok()); // 空批合法
    }

    /// 服务端应答：二进制 round-trip + JSON 回退 + offset 连续展开
    #[test]
    fn server_roundtrip_and_fallback() {
        // ProduceAck
        let ack = ServerMessage::ProduceAck {
            topic: "t".into(),
            partition: 1,
            offset: 42,
            status: Status::Ok,
        };
        let bin = encode_server(&ack, true, false).unwrap();
        match parse_server(&bin).unwrap() {
            ServerMessage::ProduceAck { offset, status, .. } => {
                assert_eq!((offset, status), (42, Status::Ok));
            }
            other => panic!("expected ProduceAck, got {:?}", other),
        }

        // ProduceBatchAck：offsets 连续展开
        let ack = ServerMessage::ProduceBatchAck {
            topic: "t".into(),
            partition: 1,
            offsets: vec![100, 101, 102],
            status: Status::Ok,
        };
        let bin = encode_server(&ack, true, false).unwrap();
        match parse_server(&bin).unwrap() {
            ServerMessage::ProduceBatchAck {
                offsets, status, ..
            } => {
                assert_eq!(offsets, vec![100, 101, 102]);
                assert_eq!(status, Status::Ok);
            }
            other => panic!("expected ProduceBatchAck, got {:?}", other),
        }

        // FetchResponse（含 key=None 与 Some、value 原样字节）
        let resp = ServerMessage::FetchResponse {
            topic: "t".into(),
            partition: 0,
            next_offset: 7,
            messages: vec![
                Message {
                    offset: 5,
                    key: None,
                    value: raw_json(&serde_json::json!({"x":1})),
                    timestamp: 123,
                },
                Message {
                    offset: 6,
                    key: Some("k".into()),
                    value: raw_json(&serde_json::json!([1, 2])),
                    timestamp: 124,
                },
            ],
        };
        let bin = encode_server(&resp, true, false).unwrap();
        match parse_server(&bin).unwrap() {
            ServerMessage::FetchResponse {
                topic,
                partition,
                next_offset,
                messages,
            } => {
                assert_eq!((topic.as_str(), partition, next_offset), ("t", 0, 7));
                assert_eq!(messages.len(), 2);
                assert_eq!(messages[0].key, None);
                assert_eq!(messages[0].value.get(), r#"{"x":1}"#);
                assert_eq!(messages[1].key.as_deref(), Some("k"));
                assert_eq!(messages[1].value.get(), r#"[1,2]"#);
                assert_eq!(messages[1].timestamp, 124);
            }
            other => panic!("expected FetchResponse, got {:?}", other),
        }

        // binary=false → None（回退 JSON）；Error 应答 → None（永远 JSON）
        assert!(encode_server(&ack, false, false).is_none());
        let err = ServerMessage::Error {
            code: 1001,
            message: "no topic".into(),
        };
        assert!(encode_server(&err, true, false).is_none());

        // JSON payload → parse_server 走 serde（非二进制首字节）
        let json = serde_json::to_vec(&ack).unwrap();
        assert!(matches!(
            parse_server(&json).unwrap(),
            ServerMessage::ProduceBatchAck { .. }
        ));
    }

    /// encode_client：热路径类型可编码，冷路径回退 None；名字超长回退 None
    #[test]
    fn encode_client_coverage() {
        let fetch = ClientMessage::Fetch {
            topic: "t".into(),
            partition: 0,
            offset: 1,
            max_bytes: 10,
            group: "g".into(),
            client_id: "c".into(),
            wait_ms: 0,
        };
        assert!(encode_client(&fetch).is_some());
        assert!(encode_client(&ClientMessage::ListTopics).is_none());
        let long = ClientMessage::Fetch {
            topic: "x".repeat(256),
            partition: 0,
            offset: 1,
            max_bytes: 10,
            group: "g".into(),
            client_id: "c".into(),
            wait_ms: 0,
        };
        assert!(encode_client(&long).is_none());
    }

    /// JSON 前导空白不被误判为二进制（0x09-0x0D 在 JSON 合法空白区）
    #[test]
    fn json_whitespace_not_binary() {
        assert!(!is_client_binary(b" \t\r\n{\"type\":\"heartbeat\"}"));
        assert!(!is_client_binary(b"{\"type\":\"heartbeat\"}"));
        assert!(is_client_binary(&[code::PRODUCE]));
        assert!(is_client_binary(&[code::PRODUCE_BATCH]));
        assert!(is_client_binary(&[code::FETCH]));
        // 服务端应答码不属于客户端可发集合
        assert!(!is_client_binary(&[code::PRODUCE_ACK]));
    }

    // ------------------------- v0.8 传输压缩 -------------------------

    /// 压缩批 round-trip：可压数据 → 0x0E 帧 → 解析等价普通批
    #[test]
    fn produce_batch_lz4_roundtrip() {
        // 32 条 ~44B JSON：记录块 ~1.5KB（超阈值），高度可压
        let values: Vec<Vec<u8>> = (0..32)
            .map(|i| {
                format!(r#"{{"order_id":{},"item":"widget-{}","qty":3}}"#, i, i % 7).into_bytes()
            })
            .collect();
        let frame = build_produce_batch_lz4("cp-t", 2, Some("k"), &values);
        assert_eq!(frame[0], code::PRODUCE_BATCH_LZ4, "超阈值可压数据应为 0x0E");
        // 压缩确实赢了（帧 = 前缀 + 4B raw_len + 压缩块 < 前缀 + 原始块）
        let body_start = 1 + 1 + "cp-t".len() + 4 + 4;
        let raw_len =
            u32::from_be_bytes(frame[body_start..body_start + 4].try_into().unwrap()) as usize;
        assert!(frame.len() - body_start - 4 < raw_len, "压缩块应小于原始块");
        match parse_client(&frame).unwrap() {
            ClientMessage::ProduceBatchBin {
                topic,
                partition,
                count,
                body,
                acks,
            } => {
                assert_eq!(
                    (topic.as_str(), partition, count as usize, acks),
                    ("cp-t", 2, 32, 1)
                );
                let items = parse_batch_body(&body, count as u32).unwrap();
                assert_eq!(items.len(), 32);
                assert_eq!(items[0].value, values[0].as_slice());
                assert_eq!(items[31].value, values[31].as_slice());
                assert_eq!(items[5].key, Some("k"));
            }
            other => panic!("expected ProduceBatchBin, got {:?}", other.get_type()),
        }
    }

    /// 小批与不可压批：退回未压缩 0x02（逐帧自适应）
    #[test]
    fn produce_batch_lz4_fallback() {
        // 记录块不足 1KB → 0x02
        let small: Vec<Vec<u8>> = vec![br#"{"id":1}"#.to_vec()];
        let frame = build_produce_batch_lz4("cp-t", 0, None, &small);
        assert_eq!(frame[0], code::PRODUCE_BATCH);

        // 全字节熵源 ≥1KB：生产路径不校验 JSON（契约由发送方保证），
        // 256 值字母表下 4 字节匹配概率 256^-4 ≈ 0——LZ4 纯字面量
        // 开销 ~7%，压不动退 0x02
        let rand_values: Vec<Vec<u8>> = (0..8)
            .map(|i| {
                (0..200_u64)
                    .map(|j| {
                        // splitmix64 终结器：真雪崩（线性同余取位是等差锯齿，
                        // LZ4 一压一个准）
                        let mut z = (i as u64)
                            .wrapping_mul(0x9E37_79B9_7F4A_7C15)
                            .wrapping_add(j.wrapping_mul(0xBF58_476D_1CE4_E5B9));
                        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
                        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
                        (z ^ (z >> 31)) as u8
                    })
                    .collect()
            })
            .collect();
        let frame = build_produce_batch_lz4("cp-t", 0, None, &rand_values);
        assert_eq!(frame[0], code::PRODUCE_BATCH, "不可压数据应退回 0x02");
        assert!(matches!(
            parse_client(&frame).unwrap(),
            ClientMessage::ProduceBatchBin { .. }
        ));
    }

    /// FetchResponse 压缩：协商连接 + 满阈值 → 0x0F；未协商/小响应 → 0x06
    #[test]
    fn fetch_response_lz4_encode_decode() {
        use crate::protocol::messages::raw_json;
        let messages: Vec<Message> = (0..24)
            .map(|i| Message {
                offset: i,
                timestamp: 1700000000 + i,
                key: if i % 2 == 0 {
                    Some(format!("k{}", i % 3))
                } else {
                    None
                },
                value: raw_json(&serde_json::json!({"order_id": i, "item": "widget", "qty": 3})),
            })
            .collect();
        let resp = ServerMessage::FetchResponse {
            topic: "cp-t".into(),
            partition: 1,
            next_offset: 24,
            messages,
        };
        // 协商连接：0x0F
        let bin = encode_server(&resp, true, true).unwrap();
        assert_eq!(bin[0], code::FETCH_RESPONSE_LZ4);
        match parse_server(&bin).unwrap() {
            ServerMessage::FetchResponse {
                topic,
                partition,
                next_offset,
                messages,
            } => {
                assert_eq!(
                    (topic.as_str(), partition, next_offset as i64),
                    ("cp-t", 1, 24)
                );
                assert_eq!(messages.len(), 24);
                assert_eq!(messages[0].offset, 0);
                assert_eq!(messages[23].offset, 23);
                assert_eq!(messages[4].key.as_deref(), Some("k1"));
                // json! 宏经 BTreeMap 键排序——期望值走同一构造路径比对字节
                assert_eq!(
                    messages[10].value.get(),
                    serde_json::json!({"order_id": 10, "item": "widget", "qty": 3}).to_string()
                );
            }
            other => panic!("expected FetchResponse, got {:?}", other),
        }
        // 未协商：0x06（v0.5 帧语义不变）
        let bin = encode_server(&resp, true, false).unwrap();
        assert_eq!(bin[0], code::FETCH_RESPONSE);
        assert!(matches!(
            parse_server(&bin).unwrap(),
            ServerMessage::FetchResponse { .. }
        ));

        // 小响应（记录块不足阈值）即便协商了也回 0x06
        let small = ServerMessage::FetchResponse {
            topic: "cp-t".into(),
            partition: 1,
            next_offset: 1,
            messages: vec![Message {
                offset: 0,
                timestamp: 1,
                key: None,
                value: raw_json(&serde_json::json!({"a": 1})),
            }],
        };
        let bin = encode_server(&small, true, true).unwrap();
        assert_eq!(bin[0], code::FETCH_RESPONSE);
    }

    /// 解压炸弹防御：raw_len 声明超上限 → 拒帧
    #[test]
    fn lz4_bomb_rejected() {
        let body = br#"{"id":1}"#;
        let mut inner = Vec::new();
        put_value(&mut inner, body);
        let z = lz4_flex::compress(&inner);
        let mut frame = vec![code::PRODUCE_BATCH_LZ4];
        frame.push(1); // tlen=1
        frame.push(b't');
        frame.extend_from_slice(&0i32.to_be_bytes());
        frame.extend_from_slice(&1u32.to_be_bytes());
        frame.extend_from_slice(&(LZ4_MAX_BLOCK as u32 + 1).to_be_bytes());
        frame.extend_from_slice(&z);
        let err = parse_client(&frame).unwrap_err();
        assert!(err.contains("上限"), "got: {}", err);
    }

    /// JSON 前导空白不被误判（0x0E/0x0F 在控制字符区，不在 JSON 空白区）
    #[test]
    fn lz4_codes_not_json_whitespace() {
        assert!(!is_client_binary(b"\t{\"type\":\"heartbeat\"}"));
        assert!(!is_client_binary(b"\n{\"type\":\"heartbeat\"}"));
        assert!(is_client_binary(&[code::PRODUCE_BATCH_LZ4]));
        // 服务端应答侧同理：JSON 前导空白不进二进制分支
        assert!(matches!(
            parse_server(b"\t {\"type\":\"heartbeat_ack\"}").unwrap(),
            ServerMessage::HeartbeatAck
        ));
    }

    /// 构造一条 .log v2 原样记录（frame_len + crc32 + body），body 布局
    /// 同 0x06 记录——span 块的最小单元
    fn build_span_record(offset: i64, timestamp: i64, key: Option<&str>, value: &[u8]) -> Vec<u8> {
        let mut body = Vec::new();
        body.write_i64::<BigEndian>(offset).unwrap();
        body.write_i64::<BigEndian>(timestamp).unwrap();
        put_key(&mut body, key);
        put_value(&mut body, value);
        let frame_len = (body.len() + 4) as u32;
        let mut rec = Vec::with_capacity(4 + frame_len as usize);
        rec.write_u32::<BigEndian>(frame_len).unwrap();
        // CRC 内容任意：客户端解析路径不校验（与 0x06 口径一致）
        rec.write_u32::<BigEndian>(0xDEAD_BEEF).unwrap();
        rec.extend_from_slice(&body);
        rec
    }

    /// 1.0.0 Span 应答：0x10 编码 → parse_server 解回普通 FetchResponse
    /// （客户端零改动契约）；未协商压缩时 encode 恒 0x10
    #[test]
    fn fetch_response_span_roundtrip() {
        use crate::protocol::messages::SpanBlock;
        let r1 = build_span_record(7, 1700000000, Some("k1"), br#"{"id":1}"#);
        let r2 = build_span_record(9, 1700000001, None, br#"{"id":2}"#); // offset 洞：8 缺失
        let raw = [r1, r2].concat();
        let resp = ServerMessage::FetchResponseSpan {
            topic: "sp-t".into(),
            partition: 3,
            next_offset: 10,
            count: 2,
            spans: vec![SpanBlock {
                start_offset: 7,
                record_count: 2,
                raw,
            }],
        };
        let bin = encode_server(&resp, true, true).unwrap();
        assert_eq!(bin[0], code::FETCH_RESPONSE_SPAN, "span 恒不压缩（0x0F 让位）");
        assert_eq!(bin[0], 0x10);
        match parse_server(&bin).unwrap() {
            ServerMessage::FetchResponse {
                topic,
                partition,
                next_offset,
                messages,
            } => {
                assert_eq!((topic.as_str(), partition, next_offset), ("sp-t", 3, 10));
                assert_eq!(messages.len(), 2);
                assert_eq!(messages[0].offset, 7);
                assert_eq!(messages[0].key.as_deref(), Some("k1"));
                assert_eq!(messages[0].value.get(), r#"{"id":1}"#);
                assert_eq!(messages[0].timestamp, 1700000000);
                assert_eq!(messages[1].offset, 9); // 洞后 offset 保留原值
                assert_eq!(messages[1].key, None);
                assert_eq!(messages[1].value.get(), r#"{"id":2}"#);
            }
            other => panic!("expected FetchResponse, got {:?}", other),
        }

        // 多块（跨 segment）形态：块头串联
        let b1 = build_span_record(0, 1, None, br#"{"a":1}"#);
        let b2 = build_span_record(1, 2, Some("x"), br#"{"b":2}"#);
        let resp2 = ServerMessage::FetchResponseSpan {
            topic: "sp-t".into(),
            partition: 0,
            next_offset: 2,
            count: 2,
            spans: vec![
                SpanBlock {
                    start_offset: 0,
                    record_count: 1,
                    raw: b1.clone(),
                },
                SpanBlock {
                    start_offset: 1,
                    record_count: 1,
                    raw: b2,
                },
            ],
        };
        let bin2 = encode_server(&resp2, true, false).unwrap();
        match parse_server(&bin2).unwrap() {
            ServerMessage::FetchResponse { messages, .. } => {
                assert_eq!(messages.len(), 2);
                assert_eq!(messages[1].key.as_deref(), Some("x"));
            }
            other => panic!("expected FetchResponse, got {:?}", other),
        }

        // 空响应（count=0, spans 空）：合法帧
        let empty = ServerMessage::FetchResponseSpan {
            topic: "sp-t".into(),
            partition: 0,
            next_offset: 42,
            count: 0,
            spans: vec![],
        };
        let bin3 = encode_server(&empty, true, false).unwrap();
        match parse_server(&bin3).unwrap() {
            ServerMessage::FetchResponse {
                next_offset, messages, ..
            } => {
                assert_eq!(next_offset, 42);
                assert!(messages.is_empty());
            }
            other => panic!("expected FetchResponse, got {:?}", other),
        }

        // JSON 请求回退：encode_server 返回 None（管理类/JSON 应答路径）
        assert!(encode_server(&resp, false, false).is_none());
    }

    /// Span 帧防御：头部 count 与块内记录数不符 / frame_len 越界 → 拒帧
    #[test]
    fn fetch_response_span_malformed_rejected() {
        use crate::protocol::messages::SpanBlock;
        let rec = build_span_record(0, 1, None, br#"{"a":1}"#);
        // count 声明 2，块内只有 1 条
        let bad = ServerMessage::FetchResponseSpan {
            topic: "t".into(),
            partition: 0,
            next_offset: 2,
            count: 2,
            spans: vec![SpanBlock {
                start_offset: 0,
                record_count: 1,
                raw: rec,
            }],
        };
        let bin = encode_server(&bad, true, false).unwrap();
        assert!(parse_server(&bin).is_err());

        // frame_len 声明越过 span 边界
        let mut forged = vec![0u8; 40];
        forged[0] = code::FETCH_RESPONSE_SPAN;
        let mut p = 1;
        forged[p] = 1;
        p += 1;
        forged[p] = b't';
        p += 1;
        forged[p..p + 4].copy_from_slice(&0i32.to_be_bytes());
        p += 4;
        forged[p..p + 8].copy_from_slice(&1i64.to_be_bytes());
        p += 8;
        forged[p..p + 4].copy_from_slice(&1u32.to_be_bytes());
        p += 4;
        forged[p..p + 2].copy_from_slice(&1u16.to_be_bytes());
        p += 2;
        forged[p..p + 8].copy_from_slice(&0i64.to_be_bytes());
        p += 8;
        forged[p..p + 4].copy_from_slice(&1u32.to_be_bytes());
        p += 4;
        forged[p..p + 4].copy_from_slice(&9999u32.to_be_bytes()); // span_len 远超帧长
        p += 4;
        forged.truncate(p);
        assert!(parse_server(&forged).is_err(), "span_len 越过帧边界应拒绝");
    }
}
