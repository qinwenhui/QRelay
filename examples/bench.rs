//! QRelay 性能压测 harness（可复现、多场景、分位数延迟）
//!
//! 纯客户端工具：连接**已启动**的 QRelay 服务器执行场景矩阵。
//! 服务器生命周期（起停、数据目录、RSS 采样、结果汇总）由
//! `bench/run_bench.sh` 编排——两个文件配套使用。
//!
//! 用法：
//! ```bash
//! cargo run --release --example bench -- --server 127.0.0.1:18930 [选项]
//! ```
//!
//! 场景：
//! - `produce`       逐条 Produce→Ack（1/2/4/8/16 连接扩展性）
//! - `produce-batch` ProduceBatch 批量生产（1/4 连接）
//! - `fetch`         消费者组拉取（1/2/4 连接，1MB 窗口，追尾回卷）
//! - `e2e`           单连接往返延迟分位数（produce ack + fetch RTT）
//! - `all`           以上全部
//!
//! 每个配置跑 `--rounds` 轮（默认 3），报告中位数与 min/max；明细追加 CSV。
//!
//! 线格式：默认热路径场景（produce / produce-batch / fetch / e2e）走
//! **二进制线格式**（v0.5）；`--json` 回退旧 JSON 线格式（A/B 对照用，
//! 与 v0.4.x 行为一致）。
//!
//! `--acks 2`（v0.6.2）：produce / produce-batch 走 durable 帧
//! （0x07/0x08，服务端 fsync 后才应答）——测 fsync 吞吐上限；
//! 缺省 1 = page cache 即应答（既有所有基线的口径）。
//!
//! `--connections N`：各场景只跑该连接数，不再扫内置阶梯——多机
//! 分布式压测时各机精确对齐路数（如 A/B 两机各 `--connections 8`
//! 合计 16 路生产）。

// 全局分配器与 qrelay 主程序一致（src/main.rs 同款声明）：examples 不继承
// bin 的声明，musl 构建下会退到 mallocng——负载生成端逐条分配（帧缓冲/
// 解码中间结构）实测被拖慢 2~3×（fetch 4c 1.49M vs 3.02M msg/s），压测
// 数字失真。gnu 构建下两者等价（glibc ptmalloc 足够）。
#[global_allocator]
static GLOBAL_ALLOC: mimalloc::MiMalloc = mimalloc::MiMalloc;

use anyhow::{bail, Context, Result};
use qrelay::error::ErrorCode;
use qrelay::protocol::binfmt;
use qrelay::protocol::codec::{encode, Decoder};
use qrelay::protocol::{BatchMessage, ClientMessage, ServerMessage, Status};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

// ---------------------------------------------------------------------------
// 参数
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct Args {
    server: String,
    scenario: String,
    duration: Duration,
    rounds: u32,
    msg_size: usize,
    batch_size: usize,
    topic: String,
    partitions: i32,
    seed_messages: u64,
    csv: Option<String>,
    /// 强制 JSON 线格式（A/B 对照；默认二进制）
    wire_json: bool,
    /// 认证 token（v0.6，服务器启用 auth 时必填）
    token: Option<String>,
    /// 持久化等级（v0.6.2）：1 = page cache 即应答（缺省）；2 = fsync 后应答
    acks: u8,
    /// 固定连接数（多机分布式压测用）：指定后各场景只跑该连接数，
    /// 不再扫内置阶梯（1/2/4/8/16）——多机分布式压测时各机精确对齐路数
    connections: Option<usize>,
    /// 协商 Span 应答：fetch 场景的消费者连接发 SpanFetch，
    /// 服务端 FETCH 应答改 0x10 原始字节直通（客户端透明解码）
    span: bool,
}

fn parse_args() -> Result<Args> {
    let mut args: std::vec::IntoIter<String> =
        std::env::args().skip(1).collect::<Vec<_>>().into_iter();
    let mut server = String::new();
    let mut scenario = "all".to_string();
    let mut duration = 10u64;
    let mut rounds = 3u32;
    let mut msg_size = 200usize;
    let mut batch_size = 100usize;
    let mut topic = format!("bench-{}", std::process::id());
    let mut partitions = 4i32;
    let mut seed_messages = 500_000u64;
    let mut csv: Option<String> = None;
    let mut wire_json = false;
    let mut token: Option<String> = None;
    let mut acks = 1u8;
    let mut connections: Option<usize> = None;
    let mut span = false;

    let need = |flag: &str, args: &mut std::vec::IntoIter<String>| -> Result<String> {
        args.next().with_context(|| format!("{} 需要一个值", flag))
    };

    while let Some(a) = args.next() {
        match a.as_str() {
            "--server" => server = need("--server", &mut args)?,
            "--scenario" => scenario = need("--scenario", &mut args)?,
            "--duration" => duration = need("--duration", &mut args)?.parse()?,
            "--rounds" => rounds = need("--rounds", &mut args)?.parse()?,
            "--msg-size" => msg_size = need("--msg-size", &mut args)?.parse()?,
            "--batch-size" => batch_size = need("--batch-size", &mut args)?.parse()?,
            "--topic" => topic = need("--topic", &mut args)?,
            "--partitions" => partitions = need("--partitions", &mut args)?.parse()?,
            "--seed-messages" => seed_messages = need("--seed-messages", &mut args)?.parse()?,
            "--csv" => csv = Some(need("--csv", &mut args)?),
            "--json" => wire_json = true,
            "--token" => token = Some(need("--token", &mut args)?),
            "--acks" => acks = need("--acks", &mut args)?.parse()?,
            "--connections" => connections = Some(need("--connections", &mut args)?.parse()?),
            "--span" => span = true,
            other => bail!("未知参数: {}（--help 查看用法）", other),
        }
    }
    if server.is_empty() {
        bail!("必须指定 --server ADDR");
    }
    if !["produce", "produce-batch", "fetch", "e2e", "all"].contains(&scenario.as_str()) {
        bail!(
            "未知场景: {}（produce | produce-batch | fetch | e2e | all）",
            scenario
        );
    }
    if acks != 1 && acks != 2 {
        bail!("--acks 只支持 1（page cache）或 2（fsync）");
    }
    Ok(Args {
        server,
        scenario,
        duration: Duration::from_secs(duration),
        rounds,
        msg_size,
        batch_size,
        topic,
        partitions,
        seed_messages,
        csv,
        wire_json,
        token,
        acks,
        connections,
        span,
    })
}

// ---------------------------------------------------------------------------
// 客户端
// ---------------------------------------------------------------------------

struct Client {
    stream: TcpStream,
    decoder: Decoder,
}

impl Client {
    async fn connect(addr: &str) -> Result<Self> {
        let stream = TcpStream::connect(addr).await?;
        let _ = stream.set_nodelay(true);
        Ok(Self {
            stream,
            decoder: Decoder::new(),
        })
    }

    /// 连接并认证（v0.6：服务器启用 auth 时每个压测连接都要先 AUTH）
    async fn connect_auth(addr: &str, token: &Option<String>) -> Result<Self> {
        let mut c = Self::connect(addr).await?;
        if let Some(t) = token {
            match c.req(&ClientMessage::Auth { token: t.clone() }).await? {
                ServerMessage::AuthOk { .. } => {}
                other => bail!("auth failed: {:?}", other),
            }
        }
        Ok(c)
    }

    /// 发送 ClientMessage（JSON 线格式；管理/注册类消息）
    async fn req(&mut self, msg: &ClientMessage) -> Result<ServerMessage> {
        let json = serde_json::to_vec(msg)?;
        self.send_payload(&json).await
    }

    /// 直接发送预制 payload（二进制线格式热路径；payload 循环外构建一次）
    async fn req_raw(&mut self, payload: &[u8]) -> Result<ServerMessage> {
        self.send_payload(payload).await
    }

    async fn send_payload(&mut self, payload: &[u8]) -> Result<ServerMessage> {
        self.stream.write_all(&encode(payload)).await?;
        let mut buf = vec![0u8; 262144];
        loop {
            let n = self.stream.read(&mut buf).await?;
            if n == 0 {
                bail!("server closed connection");
            }
            self.decoder.push(&buf[..n]);
            if let Some(data) = self.decoder.decode()? {
                // 双格式自动识别：二进制应答走 binfmt，其余 JSON
                return binfmt::parse_server(&data).map_err(|e| anyhow::anyhow!(e));
            }
        }
    }
}

/// CDC 风格样例消息体，padding 到约 `target_bytes`
fn sample_value(seq: i64, target_bytes: usize) -> serde_json::Value {
    let mut v = serde_json::json!({
        "op": "insert",
        "table": "orders",
        "seq": seq,
        "after": {
            "id": seq,
            "order_no": format!("NO{:010}", seq),
            "user_id": 424242,
            "amount": "99.90",
            "status": "PAID"
        }
    });
    let base_len = serde_json::to_string(&v).unwrap().len();
    if target_bytes > base_len + 16 {
        v["after"]["pad"] = serde_json::Value::String("x".repeat(target_bytes - base_len - 14));
    }
    v
}

fn percentile(sorted: &[u128], p: f64) -> u128 {
    if sorted.is_empty() {
        return 0;
    }
    let idx = ((sorted.len() - 1) as f64 * p).round() as usize;
    sorted[idx.min(sorted.len() - 1)]
}

/// 分位数摘要（微秒）
struct Latency {
    samples: Vec<u128>,
}

impl Latency {
    fn new() -> Self {
        Self {
            samples: Vec::new(),
        }
    }
    fn push(&mut self, d: Duration) {
        self.samples.push(d.as_micros());
    }
    fn summary(&self) -> (u128, u128, u128, u128, u128) {
        let mut s = self.samples.clone();
        s.sort_unstable();
        (
            percentile(&s, 0.50),
            percentile(&s, 0.90),
            percentile(&s, 0.99),
            percentile(&s, 0.999),
            *s.last().unwrap_or(&0),
        )
    }
}

// ---------------------------------------------------------------------------
// 场景
// ---------------------------------------------------------------------------

/// 逐条 Produce→Ack，返回 (总消息数, 实际耗时)
async fn run_produce(args: &Args, conns: usize, _round: u32) -> Result<(u64, Duration)> {
    let deadline = Instant::now() + args.duration;
    let start = Instant::now();
    let mut handles = Vec::new();
    for c in 0..conns {
        let mut client = Client::connect_auth(&args.server, &args.token).await?;
        let partition = (c as i32) % args.partitions;
        let topic = args.topic.clone();
        let msg_size = args.msg_size;
        let wire_json = args.wire_json;
        let acks = args.acks;
        handles.push(tokio::spawn(async move {
            let mut count = 0u64;
            if wire_json {
                let produce = ClientMessage::Produce {
                    acks,
                    topic,
                    partition,
                    key: Some("orders-1".into()),
                    value: qrelay::protocol::raw_json(&sample_value(0, msg_size)),
                };
                while Instant::now() < deadline {
                    match client.req(&produce).await {
                        Ok(ServerMessage::ProduceAck {
                            status: Status::Ok, ..
                        }) => count += 1,
                        Ok(ServerMessage::ProduceAck { .. }) => {
                            bail!("produce 被服务端拒绝（status=error，常见：磁盘满）")
                        }
                        Ok(other) => bail!("unexpected produce ack: {:?}", other),
                        Err(e) => return Err(e),
                    }
                }
            } else {
                // 二进制：payload 循环外构建一次，热循环只发字节
                let value_bytes = serde_json::to_vec(&sample_value(0, msg_size))?;
                let payload = binfmt::build_produce_with_acks(
                    &topic,
                    partition,
                    Some("orders-1"),
                    &value_bytes,
                    acks,
                );
                while Instant::now() < deadline {
                    match client.req_raw(&payload).await {
                        Ok(ServerMessage::ProduceAck {
                            status: Status::Ok, ..
                        }) => count += 1,
                        Ok(ServerMessage::ProduceAck { .. }) => {
                            bail!("produce 被服务端拒绝（status=error，常见：磁盘满）")
                        }
                        Ok(other) => bail!("unexpected produce ack: {:?}", other),
                        Err(e) => return Err(e),
                    }
                }
            }
            Ok(count)
        }));
    }
    let mut total = 0u64;
    for h in handles {
        total += h.await??;
    }
    Ok((total, start.elapsed()))
}

/// 批量生产 ProduceBatch
async fn run_produce_batch(args: &Args, conns: usize, _round: u32) -> Result<(u64, Duration)> {
    let deadline = Instant::now() + args.duration;
    let start = Instant::now();
    let mut handles = Vec::new();
    for c in 0..conns {
        let mut client = Client::connect_auth(&args.server, &args.token).await?;
        let partition = (c as i32) % args.partitions;
        let topic = args.topic.clone();
        let msg_size = args.msg_size;
        let batch_size = args.batch_size;
        let wire_json = args.wire_json;
        let acks = args.acks;
        handles.push(tokio::spawn(async move {
            let mut count = 0u64;
            if wire_json {
                let batch = ClientMessage::ProduceBatch {
                    acks,
                    topic,
                    partition,
                    messages: (0..batch_size)
                        .map(|i| BatchMessage {
                            key: Some("orders-1".into()),
                            value: qrelay::protocol::raw_json(&sample_value(i as i64, msg_size)),
                        })
                        .collect(),
                };
                while Instant::now() < deadline {
                    match client.req(&batch).await {
                        Ok(ServerMessage::ProduceBatchAck {
                            offsets,
                            status: Status::Ok,
                            ..
                        }) => count += offsets.len() as u64,
                        // 写失败（如磁盘满）曾被静默计 0——2026-11-21 远端压测实锤此盲区
                        Ok(ServerMessage::ProduceBatchAck { .. }) => {
                            bail!("batch 写入被服务端拒绝（status=error，常见：磁盘满）")
                        }
                        Ok(other) => bail!("unexpected batch ack: {:?}", other),
                        Err(e) => return Err(e),
                    }
                }
            } else {
                // 二进制：整批 payload 构建一次（批内容固定），热循环只发字节
                let values: Vec<Vec<u8>> = (0..batch_size)
                    .map(|i| serde_json::to_vec(&sample_value(i as i64, msg_size)))
                    .collect::<std::result::Result<_, _>>()?;
                let payload = binfmt::build_produce_batch_with_acks(
                    &topic,
                    partition,
                    Some("orders-1"),
                    &values,
                    acks,
                );
                while Instant::now() < deadline {
                    match client.req_raw(&payload).await {
                        Ok(ServerMessage::ProduceBatchAck {
                            offsets,
                            status: Status::Ok,
                            ..
                        }) => count += offsets.len() as u64,
                        Ok(ServerMessage::ProduceBatchAck { .. }) => {
                            bail!("batch 写入被服务端拒绝（status=error，常见：磁盘满）")
                        }
                        Ok(other) => bail!("unexpected batch ack: {:?}", other),
                        Err(e) => return Err(e),
                    }
                }
            }
            Ok(count)
        }));
    }
    let mut total = 0u64;
    for h in handles {
        total += h.await??;
    }
    Ok((total, start.elapsed()))
}

/// 消费者组拉取：每连接一个消费者（同 group，分区被 steal-half 分摊），
/// 各自 owned 分区循环 FETCH（1MB 窗口）；追尾（空响应）回卷到 0 保持压力。
async fn run_fetch(args: &Args, conns: usize, round: u32) -> Result<(u64, Duration)> {
    let group = format!("{}-fetch-r{}", args.topic, round);
    let deadline = Instant::now() + args.duration;
    let start = Instant::now();
    let mut handles = Vec::new();
    for c in 0..conns {
        let mut client = Client::connect_auth(&args.server, &args.token).await?;
        // --span 时协商 0x10 原始字节直通（仅二进制模式有意义；
        // 应答在 parse_server 透明解回普通 FetchResponse，下面的循环无感）
        if args.span && !args.wire_json {
            match client.req(&ClientMessage::SpanFetch { enable: true }).await? {
                ServerMessage::SpanFetchOk { .. } => {}
                other => bail!("span negotiation failed: {:?}", other),
            }
        }
        let client_id = format!("bench-r{}-c{}", round, c);
        let group = group.clone();
        let topic = args.topic.clone();
        let wire_json = args.wire_json;
        handles.push(tokio::spawn(async move {
            // 注册并取分区分配
            let assignments = match client
                .req(&ClientMessage::Connect {
                    topic: topic.clone(),
                    group: group.clone(),
                    client_id: client_id.clone(),
                })
                .await?
            {
                ServerMessage::ConnectOk { assignments, .. } => assignments,
                other => bail!("connect failed: {:?}", other),
            };
            let mut owned: Vec<(i32, i64)> = assignments.iter().map(|a| (a.partition, 0)).collect();
            if owned.is_empty() {
                bail!("no partitions assigned");
            }
            let mut count = 0u64;
            'outer: loop {
                for slot in owned.iter_mut() {
                    if Instant::now() >= deadline {
                        break 'outer;
                    }
                    let resp = if wire_json {
                        client
                            .req(&ClientMessage::Fetch {
                                topic: topic.clone(),
                                partition: slot.0,
                                offset: slot.1,
                                max_bytes: 1024 * 1024,
                                group: group.clone(),
                                client_id: client_id.clone(),
                                wait_ms: 0,
                            })
                            .await?
                    } else {
                        // 二进制：offset 每次不同需现建（~100B 小分配，无 String 克隆）
                        let payload = binfmt::build_fetch(
                            &topic,
                            slot.0,
                            slot.1,
                            1024 * 1024,
                            &group,
                            &client_id,
                            0,
                        );
                        client.req_raw(&payload).await?
                    };
                    match resp {
                        ServerMessage::FetchResponse {
                            messages,
                            next_offset,
                            ..
                        } => {
                            count += messages.len() as u64;
                            // 空响应 = 已追尾（next_offset 原样返回）→ 回卷到 0 循环消费
                            slot.1 = if messages.is_empty() { 0 } else { next_offset };
                        }
                        ServerMessage::Error { code, message }
                            if code == ErrorCode::NOT_PARTITION_OWNER.0 =>
                        {
                            let _ = message;
                            // 重平衡（同组新消费者加入触发偷取-半）：重新 CONNECT
                            // 获取新分配，仍持有的分区保留消费位点，新分区从 0 开始
                            if Instant::now() >= deadline {
                                break 'outer;
                            }
                            let assignments = match client
                                .req(&ClientMessage::Connect {
                                    topic: topic.clone(),
                                    group: group.clone(),
                                    client_id: client_id.clone(),
                                })
                                .await?
                            {
                                ServerMessage::ConnectOk { assignments, .. } => assignments,
                                other => bail!("reconnect failed: {:?}", other),
                            };
                            let old: std::collections::HashMap<i32, i64> =
                                owned.iter().copied().collect();
                            owned = assignments
                                .iter()
                                .map(|a| (a.partition, old.get(&a.partition).copied().unwrap_or(0)))
                                .collect();
                            if owned.is_empty() {
                                tokio::time::sleep(Duration::from_millis(200)).await;
                            }
                            continue 'outer;
                        }
                        ServerMessage::Error { code, message } => {
                            bail!("fetch error {}: {}", code, message);
                        }
                        other => bail!("unexpected fetch response: {:?}", other),
                    }
                }
                if Instant::now() >= deadline {
                    break 'outer;
                }
            }
            Ok(count)
        }));
    }
    let mut total = 0u64;
    for h in handles {
        total += h.await??;
    }
    Ok((total, start.elapsed()))
}

/// 单连接往返延迟：produce ack RTT + 单条 fetch RTT
async fn run_e2e(args: &Args, _round: u32) -> Result<(Latency, Latency)> {
    let mut client = Client::connect_auth(&args.server, &args.token).await?;
    let deadline = Instant::now() + args.duration;
    let mut produce_lat = Latency::new();
    let mut fetch_lat = Latency::new();

    let produce = ClientMessage::Produce {
        acks: 1,
        topic: args.topic.clone(),
        partition: 0,
        key: Some("orders-1".into()),
        value: qrelay::protocol::raw_json(&sample_value(0, args.msg_size)),
    };
    let bin_produce = (!args.wire_json).then(|| {
        let value_bytes = serde_json::to_vec(&sample_value(0, args.msg_size)).unwrap();
        binfmt::build_produce(&args.topic, 0, Some("orders-1"), &value_bytes)
    });
    while Instant::now() < deadline {
        let t0 = Instant::now();
        let ack = match &bin_produce {
            Some(p) => client.req_raw(p).await?,
            None => client.req(&produce).await?,
        };
        match ack {
            ServerMessage::ProduceAck { .. } => produce_lat.push(t0.elapsed()),
            other => bail!("unexpected produce ack: {:?}", other),
        }
    }

    // 消费侧：注册 + 单条拉取 RTT（小窗口保证每次 1 条）
    let client_id = format!("e2e-r{}-{}", _round, std::process::id());
    let group = format!("{}-e2e", args.topic);
    match client
        .req(&ClientMessage::Connect {
            topic: args.topic.clone(),
            group: group.clone(),
            client_id: client_id.clone(),
        })
        .await?
    {
        ServerMessage::ConnectOk { .. } => {}
        other => bail!("connect failed: {:?}", other),
    }
    let mut offset = 0i64;
    let deadline = Instant::now() + args.duration; // fetch 阶段独立的时长预算
    while Instant::now() < deadline {
        let t0 = Instant::now();
        let resp = if args.wire_json {
            client
                .req(&ClientMessage::Fetch {
                    topic: args.topic.clone(),
                    partition: 0,
                    offset,
                    max_bytes: 512, // ~1 条消息的预算
                    group: group.clone(),
                    client_id: client_id.clone(),
                    wait_ms: 0,
                })
                .await?
        } else {
            let payload = binfmt::build_fetch(&args.topic, 0, offset, 512, &group, &client_id, 0);
            client.req_raw(&payload).await?
        };
        match resp {
            ServerMessage::FetchResponse {
                messages,
                next_offset,
                ..
            } => {
                fetch_lat.push(t0.elapsed());
                offset = if messages.is_empty() { 0 } else { next_offset };
            }
            ServerMessage::Error { code, message } => bail!("fetch error {}: {}", code, message),
            other => bail!("unexpected fetch response: {:?}", other),
        }
    }
    Ok((produce_lat, fetch_lat))
}

// ---------------------------------------------------------------------------
// 执行矩阵 + 输出
// ---------------------------------------------------------------------------

fn median(v: &mut [f64]) -> f64 {
    v.sort_unstable_by(|a, b| a.partial_cmp(b).unwrap());
    v[v.len() / 2]
}

async fn bench_config(
    args: &Args,
    name: &str,
    conns: usize,
    csv: &mut String,
    run: &dyn for<'a> Fn(
        &'a Args,
        usize,
        u32,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<(u64, Duration)>> + Send + 'a>,
    >,
) -> Result<f64> {
    let mut rates = Vec::new();
    for round in 1..=args.rounds {
        let (msgs, elapsed) = run(args, conns, round).await?;
        let rate = msgs as f64 / elapsed.as_secs_f64();
        rates.push(rate);
        println!(
            "  {:<14} conns={:<2} round {}/{}: {:>9} msgs / {:>5.2}s = {:>10.0} msg/s",
            name,
            conns,
            round,
            args.rounds,
            msgs,
            elapsed.as_secs_f64(),
            rate
        );
        csv.push_str(&format!(
            "{},{},{},{},{},{:.3},{:.0},,,,,\n",
            chrono::Local::now().format("%Y-%m-%d %H:%M:%S"),
            name,
            conns,
            round,
            msgs,
            elapsed.as_secs_f64(),
            rate
        ));
    }
    let med = median(&mut rates);
    let best = rates.iter().cloned().fold(f64::MIN, f64::max);
    println!(
        "  {:<14} conns={:<2} ⇒ 中位 {:>10.0} msg/s（最好 {:>10.0}）",
        name, conns, med, best
    );
    Ok(med)
}

#[tokio::main(flavor = "multi_thread")]
async fn main() -> Result<()> {
    let args = Arc::new(parse_args()?);
    println!("==================== QRelay 压测 harness ====================");
    println!(
        "服务器: {}  场景: {}  时长/轮: {:?}  轮数: {}",
        args.server, args.scenario, args.duration, args.rounds
    );
    println!(
        "消息体: ~{}B  批大小: {}  topic: {} ({}) 分区  线格式: {}",
        args.msg_size,
        args.batch_size,
        args.topic,
        args.partitions,
        if args.wire_json {
            "JSON（--json）"
        } else {
            "二进制"
        }
    );

    // 管理连接：建题
    let mut admin = Client::connect_auth(&args.server, &args.token).await?;
    match admin
        .req(&ClientMessage::CreateTopic {
            topic: args.topic.clone(),
            partitions: args.partitions,
            compact: false,
        })
        .await?
    {
        ServerMessage::CreateTopicAck {
            status, partitions, ..
        } => {
            println!(
                "Topic 就绪: {} 分区={} status={:?}",
                args.topic, partitions, status
            )
        }
        other => bail!("create topic failed: {:?}", other),
    }

    // fetch / e2e 需要存量数据：先批量预灌
    let need_seed = ["all", "fetch", "e2e"].contains(&args.scenario.as_str());
    if need_seed {
        print!("预灌 {} 条 ... ", args.seed_messages);
        use std::io::Write;
        std::io::stdout().flush().ok();
        let t0 = Instant::now();
        let batch: Vec<BatchMessage> = (0..500)
            .map(|i| BatchMessage {
                key: Some("orders-1".into()),
                value: qrelay::protocol::raw_json(&sample_value(i, args.msg_size)),
            })
            .collect();
        let mut seeded = 0u64;
        let mut batch_no = 0u64;
        while seeded < args.seed_messages {
            // 分区按**批序号**轮转。旧实现用累计条数取模：批大小 500 是分区数
            // 的倍数时（4/8 分区）取模恒为 0，预灌数据全进分区 0——多分区的
            // 消费场景实际只有一个分区有数据，其余分区的消费者拿到空应答就
            // 回卷重发（wait_ms=0），变成每秒数万次的空请求风暴（2026-11-27
            // 服务端上限测量踩中：4 连接"不扩展"、每次应答仅 5 条）
            let partition = (batch_no % args.partitions as u64) as i32;
            batch_no += 1;
            match admin
                .req(&ClientMessage::ProduceBatch {
                    acks: 1,
                    topic: args.topic.clone(),
                    partition,
                    messages: batch.clone(),
                })
                .await?
            {
                ServerMessage::ProduceBatchAck { offsets, .. } => seeded += offsets.len() as u64,
                other => bail!("seed produce failed: {:?}", other),
            }
        }
        println!(
            "完成（{} msg/s，不计入结果）",
            seeded as f64 / t0.elapsed().as_secs_f64()
        );
    }

    let mut csv = String::from("time,scenario,conns,round,msgs,seconds,rate_msgs_per_s,lat_p50_us,lat_p90_us,lat_p99_us,lat_p999_us,lat_max_us\n");
    let run = args.scenario.clone();

    // --connections N（多机分布式压测用）：指定后各场景只跑该连接数，不再扫内置阶梯
    // ——多机分布式压测时各机精确对齐路数
    let ladder = |defaults: Vec<usize>| -> Vec<usize> {
        match args.connections {
            Some(n) => vec![n],
            None => defaults,
        }
    };

    if run == "all" || run == "produce" {
        println!("\n--- PRODUCE（逐条确认） ---");
        for conns in ladder(vec![1usize, 2, 4, 8, 16]) {
            bench_config(&args, "produce", conns, &mut csv, &|args, conns, round| {
                Box::pin(run_produce(args, conns, round))
            })
            .await?;
        }
    }

    if run == "all" || run == "produce-batch" {
        println!("\n--- PRODUCE-BATCH（{} 条/批） ---", args.batch_size);
        for conns in ladder(vec![1usize, 4]) {
            bench_config(
                &args,
                "produce-batch",
                conns,
                &mut csv,
                &|args, conns, round| Box::pin(run_produce_batch(args, conns, round)),
            )
            .await?;
        }
    }

    if run == "all" || run == "fetch" {
        println!("\n--- FETCH（消费者组，1MB 窗口，追尾回卷） ---");
        for conns in ladder(vec![1usize, 2, 4]) {
            bench_config(&args, "fetch", conns, &mut csv, &|args, conns, round| {
                Box::pin(run_fetch(args, conns, round))
            })
            .await?;
        }
    }

    if run == "all" || run == "e2e" {
        println!("\n--- E2E 延迟（单连接，往返） ---");
        for round in 1..=args.rounds {
            let (pl, fl) = run_e2e(&args, round).await?;
            let (p50, p90, p99, p999, max) = pl.summary();
            println!(
                "  produce-rtt  round {}/{}: P50={:>5}µs P90={:>5}µs P99={:>5}µs P99.9={:>6}µs max={:>7}µs (n={})",
                round, args.rounds, p50, p90, p99, p999, max, pl.samples.len()
            );
            let (f50, f90, f99, f999, fmax) = fl.summary();
            println!(
                "  fetch-rtt    round {}/{}: P50={:>5}µs P90={:>5}µs P99={:>5}µs P99.9={:>6}µs max={:>7}µs (n={})",
                round, args.rounds, f50, f90, f99, f999, fmax, fl.samples.len()
            );
            let ts = chrono::Local::now().format("%Y-%m-%d %H:%M:%S");
            csv.push_str(&format!(
                "{},e2e-produce,1,{},{},{:.3},0,{},{},{},{},{}\n",
                ts,
                round,
                pl.samples.len(),
                args.duration.as_secs_f64(),
                p50,
                p90,
                p99,
                p999,
                max
            ));
            csv.push_str(&format!(
                "{},e2e-fetch,1,{},{},{:.3},0,{},{},{},{},{}\n",
                ts,
                round,
                fl.samples.len(),
                args.duration.as_secs_f64(),
                f50,
                f90,
                f99,
                f999,
                fmax
            ));
        }
    }

    if let Some(path) = &args.csv {
        use std::io::Write;
        let mut f = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)?;
        f.write_all(csv.as_bytes())?;
        println!("\n明细已追加: {}", path);
    }
    println!("============================================================");
    Ok(())
}
