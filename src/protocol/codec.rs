//! 协议编解码器
//!
//! 实现 Length-Prefixed 格式的TCP帧编解码
//!
//! 帧格式: [4 bytes: payload length (big-endian)][payload: JSON]

use anyhow::{bail, Context, Result};
use byteorder::{BigEndian, ReadBytesExt, WriteBytesExt};
use bytes::{Buf, BytesMut};

/// 单帧最大长度（64MB）
///
/// 4 字节长度前缀理论上限 4GB；不加限制时，恶意/失控客户端只需 4 字节
/// 即可让解码端预分配 GB 级缓冲（DoS）。上限与存储层单条记录上限
/// （MAX_RECORD_FRAME = 64MB）对齐——合法的单帧 Produce 不应超过它。
pub const MAX_FRAME_LEN: usize = 64 * 1024 * 1024;

/// 校验帧长度声明（`limit` 为本解码器实例的上限，调用前应已 clamp 到
/// `MAX_FRAME_LEN` 以内——绝对上限不变，见下方 `Decoder::with_limit`）
fn check_frame_len(len: usize, limit: usize) -> Result<()> {
    if len > limit {
        bail!("帧长度 {} 超过上限 {} 字节（连接将被关闭）", len, limit);
    }
    Ok(())
}

/// 编码消息为字节流（Length-Prefixed 格式）
///
/// 格式: [4 bytes: length (big-endian)][payload]
pub fn encode(payload: &[u8]) -> Vec<u8> {
    let len = payload.len() as u32;
    let mut result = Vec::with_capacity(4 + payload.len());
    result.write_u32::<BigEndian>(len).unwrap();
    result.extend_from_slice(payload);
    result
}

/// 解码消息（Length-Prefixed 格式）
///
/// 返回 `Ok(Some(payload))` 表示成功解码出一条消息
/// 返回 `Ok(None)` 表示数据不完整，需要继续接收
/// 返回 `Err` 表示帧长度超过上限（调用方应关闭连接）
pub fn decode(data: &[u8]) -> Result<Option<&[u8]>> {
    if data.len() < 4 {
        return Ok(None);
    }

    // 读取长度字段
    let len = {
        let mut reader = &data[..4];
        reader
            .read_u32::<BigEndian>()
            .context("Failed to read length")? as usize
    };

    check_frame_len(len, MAX_FRAME_LEN)?;

    if data.len() < 4 + len {
        return Ok(None);
    }

    Ok(Some(&data[4..4 + len]))
}

/// 解码器状态机，用于处理流式数据
pub struct Decoder {
    /// 内部缓冲区
    buffer: BytesMut,
    /// 单帧上限（字节）。缺省 `MAX_FRAME_LEN`（64MB 绝对上限）；
    /// 服务端按 `server.max_request_bytes` 注入更小值（小内存部署的
    /// 内存护栏——最坏在途内存 ≈ 连接数 × 该值 × 少数几份拷贝）。
    max_frame_len: usize,
}

impl Decoder {
    /// 创建新的解码器（上限 = 协议绝对上限 64MB）
    pub fn new() -> Self {
        Self {
            buffer: BytesMut::new(),
            max_frame_len: MAX_FRAME_LEN,
        }
    }

    /// 创建带单帧上限的解码器（服务端用）。
    ///
    /// 值会被 clamp 到 `[1, MAX_FRAME_LEN]`：配置过大不放大绝对上限
    /// （绝对上限不变），配置 0/负值等价于 1（任何帧都过不了，
    /// 配置层 validate() 会拦 0）。
    pub fn with_limit(max_frame_len: usize) -> Self {
        Self {
            buffer: BytesMut::new(),
            max_frame_len: max_frame_len.clamp(1, MAX_FRAME_LEN),
        }
    }

    /// 放入数据
    pub fn push(&mut self, data: &[u8]) {
        self.buffer.extend_from_slice(data);
    }

    /// 尝试解码一条消息
    ///
    /// 返回 `Ok(Some(msg))` 表示成功
    /// 返回 `Ok(None)` 表示数据不完整
    /// 返回 `Err` 表示帧长度超过上限（实例上限 ≤ 绝对上限 64MB，
    /// 调用方应关闭连接）
    pub fn decode(&mut self) -> Result<Option<BytesMut>> {
        if self.buffer.len() < 4 {
            return Ok(None);
        }

        // 读取长度字段（不移动缓冲区）
        let len = {
            let mut reader = &self.buffer[..4];
            reader.read_u32::<BigEndian>().unwrap() as usize
        };

        check_frame_len(len, self.max_frame_len)?;

        if self.buffer.len() < 4 + len {
            return Ok(None);
        }

        // 移动读取位置，获取消息
        self.buffer.advance(4);
        let msg = self.buffer.split_to(len);

        Ok(Some(msg))
    }

    /// 获取缓冲区当前长度
    pub fn len(&self) -> usize {
        self.buffer.len()
    }

    /// 检查缓冲区是否为空
    pub fn is_empty(&self) -> bool {
        self.buffer.is_empty()
    }

    /// 清空缓冲区
    pub fn clear(&mut self) {
        self.buffer.clear();
    }
}

impl Default for Decoder {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_encode_decode() {
        let payload = b"hello world";
        let encoded = encode(payload);
        assert_eq!(encoded.len(), 4 + payload.len());

        let result = decode(&encoded).unwrap();
        assert_eq!(result, Some(&payload[..]));
    }

    #[test]
    fn test_decode_incomplete() {
        let payload = b"hello";
        let encoded = encode(payload);
        let result = decode(&encoded[..3]).unwrap(); // 只给前3字节
        assert_eq!(result, None);
    }

    #[test]
    fn test_decoder() {
        let mut decoder = Decoder::new();
        let payload = b"test message";
        let encoded = encode(payload);

        decoder.push(&encoded[..5]); // 先推入部分数据
        assert!(decoder.decode().unwrap().is_none());
        assert_eq!(decoder.len(), 5);

        decoder.push(&encoded[5..]); // 推入剩余数据
        let result = decoder.decode().unwrap();
        assert_eq!(result.as_deref(), Some(&payload[..]));
    }

    #[test]
    fn test_oversized_frame_rejected() {
        // 回归：4 字节长度声明超过 MAX_FRAME_LEN 必须立即报错，
        // 不能等待/预分配对应缓冲
        use byteorder::WriteBytesExt;

        let mut len_bytes = [0u8; 4];
        (&mut len_bytes[..])
            .write_u32::<BigEndian>((MAX_FRAME_LEN + 1) as u32)
            .unwrap();

        // 函数式 decode
        let mut data = len_bytes.to_vec();
        data.extend_from_slice(&[0u8; 8]);
        assert!(decode(&data).is_err());

        // 流式 Decoder
        let mut decoder = Decoder::new();
        decoder.push(&len_bytes);
        assert!(decoder.decode().is_err());

        // 恰好等于上限的声明是合法的（等待更多数据而非报错）
        let mut ok_bytes = [0u8; 4];
        (&mut ok_bytes[..])
            .write_u32::<BigEndian>(MAX_FRAME_LEN as u32)
            .unwrap();
        let mut decoder = Decoder::new();
        decoder.push(&ok_bytes);
        assert!(decoder.decode().unwrap().is_none());
    }

    #[test]
    fn test_with_limit_rejects_oversize() {
        // 1.0.0 修复（Luckfox 34MB 板 OOM）：实例上限小于绝对上限时，
        // 超过实例上限的帧必须在前缀阶段立即报错，不能等/不能预分配
        use byteorder::WriteBytesExt;

        let mut len_bytes = [0u8; 4];
        (&mut len_bytes[..]).write_u32::<BigEndian>(1025).unwrap();

        let mut decoder = Decoder::with_limit(1024);
        decoder.push(&len_bytes);
        assert!(decoder.decode().is_err());

        // 恰好等于实例上限：合法（等待数据）
        let mut ok_bytes = [0u8; 4];
        (&mut ok_bytes[..]).write_u32::<BigEndian>(1024).unwrap();
        let mut decoder = Decoder::with_limit(1024);
        decoder.push(&ok_bytes);
        assert!(decoder.decode().unwrap().is_none());

        // 上限值本身被 clamp 到绝对上限以内：声明 64MB+1 恒拒绝
        let mut huge = [0u8; 4];
        (&mut huge[..])
            .write_u32::<BigEndian>((MAX_FRAME_LEN + 1) as u32)
            .unwrap();
        let mut decoder = Decoder::with_limit(usize::MAX);
        decoder.push(&huge);
        assert!(decoder.decode().is_err());

        // 正常小帧不受实例上限影响（小于 1024 的帧照常解码）
        let mut decoder = Decoder::with_limit(1024);
        decoder.push(&encode(b"tiny"));
        let frame = decoder.decode().unwrap().unwrap();
        assert_eq!(frame.as_ref(), b"tiny");
    }
}
