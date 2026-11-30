//! 不依赖 SDK 的最小客户端：只用 JSON 线格式完成生产与消费。
//!
//! 覆盖自研客户端必须处理的全部分支——帧编解码（半包 / 粘包）、认证、
//! CONNECT 拿分配、FETCH 长轮询、处理成功后 COMMIT、与数据流解耦的心跳、
//! 周期重注册（分配同步）、重平衡与会话失效后的位点合并。热路径的二进制
//! 线格式、LZ4 传输压缩、Span 应答是可选加速项，见 docs/04-sdk-guide.md。
//!
//! ```bash
//! # 终端 1（仓库根目录）：起服务端
//! ./target/release/qrelay config.yaml
//! # 终端 2（[token] 仅服务端启用认证时需要）：
//! cargo run --example raw_protocol --manifest-path sdk/Cargo.toml -- [addr] [token]
//! ```

use serde_json::{json, Value};
use std::collections::HashMap;
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

const TOPIC: &str = "orders";
const GROUP: &str = "etl";
const CLIENT_ID: &str = "raw-protocol-demo"; // 组内唯一：一个 client_id = 组里一个成员

/// 一条连接。协议是请求-应答严格配对的：同一时刻只有一个在途请求，
/// 应答按请求顺序返回；需要并行就多开连接。
struct Client {
    stream: TcpStream,
    buf: Vec<u8>,
    /// 每次 read 的落点。放堆上而不做局部数组：局部大缓冲会进 async fn 的
    /// 状态机，嵌套 await 时层层入栈（debug 构建下足以撑爆主线程栈）
    chunk: Box<[u8; 64 * 1024]>,
}

impl Client {
    async fn connect(addr: &str, token: Option<&str>) -> Result<Self> {
        let stream = TcpStream::connect(addr).await?;
        stream.set_nodelay(true)?;
        let mut c = Client {
            stream,
            buf: Vec::new(),
            chunk: Box::new([0; 64 * 1024]),
        };
        // 服务端启用认证时，连接的第一条消息必须是 AUTH
        if let Some(token) = token {
            let resp = c.call(json!({ "type": "auth", "token": token })).await?;
            check(&resp)?;
        }
        Ok(c)
    }

    /// 发一帧请求，等一帧应答
    async fn call(&mut self, req: Value) -> Result<Value> {
        let payload = serde_json::to_vec(&req)?;
        self.stream.write_u32(payload.len() as u32).await?; // 4 字节大端长度前缀
        self.stream.write_all(&payload).await?;
        self.read_frame().await
    }

    /// 读一帧。TCP 是字节流：一次 read 可能只拿到半帧，也可能带上后续的帧
    async fn read_frame(&mut self) -> Result<Value> {
        loop {
            if self.buf.len() >= 4 {
                let len = u32::from_be_bytes(self.buf[..4].try_into()?) as usize;
                if self.buf.len() >= 4 + len {
                    let payload: Vec<u8> = self.buf.drain(..4 + len).skip(4).collect();
                    return Ok(serde_json::from_slice(&payload)?);
                }
            }
            let n = self.stream.read(&mut self.chunk[..]).await?;
            if n == 0 {
                return Err("connection closed by server".into());
            }
            self.buf.extend_from_slice(&self.chunk[..n]);
        }
    }
}

/// 错误应答可能出现在任何请求的应答位置，统一转成 Err
fn check(resp: &Value) -> Result<()> {
    if resp["type"] == "error" {
        return Err(format!(
            "server error {}: {}",
            resp["code"], resp["message"]
        )
        .into());
    }
    Ok(())
}

/// 需要重新 CONNECT 的情况：1010 = 分区已不归本成员（重平衡，或本成员
/// 已被清出消费组）；1004 = 提交者不是该组成员
fn need_rejoin(resp: &Value) -> bool {
    resp["type"] == "error" && matches!(resp["code"].as_i64(), Some(1004 | 1010))
}

/// 业务处理。返回 Err = 本条处理失败：不提交，下次从同一 offset 重拉
fn process(partition: i64, msg: &Value) -> Result<()> {
    println!(
        "[p{} o{}] key={} value={}",
        partition, msg["offset"], msg["key"], msg["value"]
    );
    Ok(())
}

/// 生产者：攒批写入一个分区
async fn produce(addr: &str, token: Option<&str>) -> Result<()> {
    let mut c = Client::connect(addr, token).await?;

    // 建题是幂等的：不存在则创建，已存在则跳过（给出更大的分区数则扩充）。
    // 不建题直接生产也可以，但服务端只会自动建出单分区 topic
    let ack = c.call(json!({ "type": "create_topic", "topic": TOPIC, "partitions": 2 })).await?;
    check(&ack)?;

    // 一批发到同一分区：分区是并行与保序的单位，需要保序的键要落到同一分区
    let ack = c.call(json!({
        "type": "produce_batch",
        "topic": TOPIC,
        "partition": 0,
        "messages": [
            { "key": "order-1", "value": { "amount": 99 } },
            { "key": "order-2", "value": { "amount": 42 } },
        ],
        // "acks": 2 → 落盘（fsync）后才应答，掉电不丢；缺省 1 = 写入即应答
    }))
    .await?;
    check(&ack)?;
    println!("produced at offsets {}", ack["offsets"]);
    Ok(())
}

/// CONNECT / 重新 CONNECT。同一 client_id 重复 CONNECT 不会触发重平衡，
/// 等价于一次心跳并返回当前分配——所以它同时是"分配同步点"
async fn join(c: &mut Client, next: &mut HashMap<i64, i64>) -> Result<()> {
    // next：分区 → 下一条要读的 offset
    let ok = c.call(json!({
        "type": "connect", "topic": TOPIC, "group": GROUP, "client_id": CLIENT_ID,
    }))
    .await?;
    check(&ok)?;

    // last_offset = 该分区上本组已提交的位点；没提交过则为 0（从头读）
    let assigned: Vec<(i64, i64)> = ok["assignments"]
        .as_array()
        .map(|v| {
            v.iter()
                .map(|a| {
                    (
                        a["partition"].as_i64().unwrap(),
                        a["last_offset"].as_i64().unwrap(),
                    )
                })
                .collect()
        })
        .unwrap_or_default();

    // 合并分配：
    // - 新接管的分区从已提交位点起读；
    // - 仍在手里的分区保留内存位点（未提交的进度不丢，也不会倒退）；
    // - 不再归自己的分区从位点表移除——之后不要再替它提交，迟到的旧进度
    //   会把新属主已推进的组位点回拨
    next.retain(|p, _| assigned.iter().any(|(q, _)| q == p));
    for (p, committed) in assigned {
        next.entry(p)
            .and_modify(|cur| *cur = (*cur).max(committed))
            .or_insert(committed);
    }
    Ok(())
}

/// 消费者：CONNECT → FETCH → 处理 → COMMIT，追平后挂在长轮询上等新消息
async fn consume(addr: &str, token: Option<&str>, want: usize) -> Result<()> {
    let mut c = Client::connect(addr, token).await?;
    let mut next = HashMap::new();
    loop {
        join(&mut c, &mut next).await?;
        if !next.is_empty() {
            break;
        }
        // 分区都被同组其他成员占着：稍后再试，有成员离开时分区会分给等待者
        tokio::time::sleep(Duration::from_secs(1)).await;
    }

    let (mut turn, mut got) = (0usize, 0usize);
    let mut last_beat = Instant::now();
    let mut last_join = Instant::now();

    while got < want {
        // FETCH / COMMIT 不算心跳：必须按时间显式保活，否则持续有数据的
        // 消费者也会被判超时清出消费组
        if last_beat.elapsed() >= Duration::from_secs(10) {
            if last_join.elapsed() >= Duration::from_secs(30) {
                // 周期重注册：同伴离开后释放且无人认领的分区在这里接管
                // （这类变化不会报 1010，不重注册就一直无人消费）
                join(&mut c, &mut next).await?;
                last_join = Instant::now();
            } else {
                // 心跳应答恒为 heartbeat_ack；成员若已被清出消费组，会在下一次
                // FETCH 时以 1010 暴露出来
                let hb = c.call(json!({ "type": "heartbeat", "group": GROUP, "client_id": CLIENT_ID })).await?;
                check(&hb)?;
            }
            last_beat = Instant::now();
        }

        // 分配会随重平衡变化，每轮从位点表取当前手里的分区
        let mut parts: Vec<i64> = next.keys().copied().collect();
        parts.sort_unstable();
        if parts.is_empty() {
            // 分区都分给了别的成员：稍后重新 CONNECT 等待再分配
            tokio::time::sleep(Duration::from_secs(1)).await;
            join(&mut c, &mut next).await?;
            last_join = Instant::now();
            continue;
        }
        let part = parts[turn % parts.len()];
        turn += 1;
        let from = next[&part];
        let resp = c.call(json!({
            "type": "fetch", "topic": TOPIC, "partition": part, "offset": from,
            "max_bytes": 1 << 20, "group": GROUP, "client_id": CLIENT_ID,
            "wait_ms": 200, // 没有新消息时在服务端挂起至多 200ms，有写入立即返回
        }))
        .await?;
        if need_rejoin(&resp) {
            join(&mut c, &mut next).await?;
            last_join = Instant::now();
            turn = 0;
            continue;
        }
        check(&resp)?;

        let messages = resp["messages"].as_array().cloned().unwrap_or_default();
        for msg in &messages {
            process(part, msg)?;
            got += 1;
        }
        // 整批处理成功才提交；提交的是"下一条要读的 offset"（at-least-once）
        let to = resp["next_offset"].as_i64().unwrap();
        if !messages.is_empty() {
            let ack = c.call(json!({
                "type": "commit", "topic": TOPIC, "partition": part,
                "group": GROUP, "client_id": CLIENT_ID, "offset": to,
            }))
            .await?;
            if need_rejoin(&ack) {
                // 提交被拒：位点不推进，重新入组后这批消息重拉
                join(&mut c, &mut next).await?;
                last_join = Instant::now();
                continue;
            }
            check(&ack)?;
        }
        // 空应答的 next_offset 可能大于请求位点（请求的位点已被清理）——照单全收
        next.insert(part, to);
    }
    Ok(())
}

#[tokio::main]
async fn main() {
    let mut args = std::env::args().skip(1);
    let addr = args.next().unwrap_or_else(|| "127.0.0.1:15367".to_string());
    let token = args.next();
    let run = async {
        produce(&addr, token.as_deref()).await?;
        consume(&addr, token.as_deref(), 2).await
    };
    if let Err(e) = run.await {
        eprintln!("error: {e}");
        std::process::exit(1);
    }
}
