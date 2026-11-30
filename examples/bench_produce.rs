//! 生产/消费吞吐基准（性能目标校准）
//!
//! 进程内启动真实 TcpServer，经真实 TCP 连接（127.0.0.1）压测：
//! - PRODUCE：逐条请求-响应（单条推送模式）
//! - FETCH：消费回读（单分区顺序拉取）
//!
//! 运行（务必 release）：
//! ```bash
//! cargo run --release --example bench_produce -- [消息条数，默认 100_000]
//! ```

use qrelay::config::{Config, LogConfig, RetentionConfig, ServerConfig, StorageConfig};
use qrelay::protocol::codec::{encode, Decoder};
use qrelay::protocol::{ClientMessage, ServerMessage};
use qrelay::runtime::MessageHandler;
use qrelay::server::TcpServer;
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

/// CDC 风格样例消息体（binlog 单行 insert，~200B）
fn sample_value(seq: i64) -> serde_json::Value {
    serde_json::json!({
        "op": "insert",
        "table": "orders",
        "ts": 1764000000000i64,
        "after": {
            "id": seq,
            "order_no": format!("NO{:08}", seq),
            "user_id": 424242,
            "amount": "99.90",
            "status": "PAID",
            "created_at": "2026-11-21 10:00:00"
        }
    })
}

async fn send_request(
    stream: &mut TcpStream,
    decoder: &mut Decoder,
    msg: &ClientMessage,
) -> anyhow::Result<ServerMessage> {
    let json = serde_json::to_vec(msg).unwrap();
    stream.write_all(&encode(&json)).await?;
    let mut buf = vec![0u8; 16384];
    loop {
        let n = stream.read(&mut buf).await?;
        if n == 0 {
            anyhow::bail!("server closed connection");
        }
        decoder.push(&buf[..n]);
        if let Some(data) = decoder.decode()? {
            return Ok(serde_json::from_slice(&data).unwrap());
        }
    }
}

#[tokio::main]
async fn main() {
    let n: usize = std::env::args()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .unwrap_or(100_000);

    let port = {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        l.local_addr().unwrap().port()
    };
    let dir = tempfile::tempdir().unwrap();
    let config = Config {
        server: ServerConfig {
            bind_address: format!("127.0.0.1:{}", port),
            max_connections: 0,
            max_request_bytes: 64 * 1024 * 1024,
            tls: None,
        },
        storage: StorageConfig {
            data_dir: dir.path().to_str().unwrap().to_string(),
            segment_size: 64 * 1024 * 1024, // 64MB：压测期间不触发滚动，量存储路径而非滚动物理
            sync_write: false,
            index_interval: 100,
            flush_interval_ms: 0,
            disk_watermark_percent: 0,
            compact_interval_secs: 0,
            compact_delete_retention_ms: 86_400_000,
        },
        retention: RetentionConfig::default(),
        log: LogConfig::default(),
        auth: qrelay::config::AuthConfig::default(),
        metrics: None,
        replication: None,
        dr: Default::default(),
        quotas: None,
    };

    let handler = MessageHandler::new(&config).unwrap();
    let server = TcpServer::new(config.server.clone()).unwrap();
    tokio::spawn(async move {
        if let Err(e) = server.start(handler).await {
            eprintln!("[bench] server error: {}", e);
        }
    });

    // 对照组：直写 LogStore（无 TCP / 无 handler），隔离存储层开销
    {
        use qrelay::protocol::Message;
        use qrelay::storage::LogStore;
        let sdir = tempfile::tempdir().unwrap();
        let store =
            LogStore::new(sdir.path().to_str().unwrap(), 64 * 1024 * 1024, false, 100).unwrap();
        store.create_topic("bench", 1).unwrap();
        let t = Instant::now();
        for i in 0..n as i64 {
            store
                .append(
                    "bench",
                    0,
                    &Message {
                        offset: 0,
                        key: Some("orders-1".into()),
                        value: qrelay::protocol::raw_json(&sample_value(i)),
                        timestamp: 1764000000000,
                    },
                    false,
                )
                .unwrap();
        }
        let e = t.elapsed();
        println!(
            "[对照] LogStore 直写: {:>8.0} msg/s ({:.0}µs/条, 无网络)",
            n as f64 / e.as_secs_f64(),
            e.as_micros() as f64 / n as f64
        );
    }

    let addr = format!("127.0.0.1:{}", port);
    let mut stream = loop {
        if let Ok(s) = TcpStream::connect(&addr).await {
            let _ = s.set_nodelay(true);
            break s;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    let mut decoder = Decoder::new();

    // 建题 + 预热
    send_request(
        &mut stream,
        &mut decoder,
        &ClientMessage::CreateTopic {
            topic: "bench".into(),
            partitions: 1,
            compact: false,
        },
    )
    .await
    .unwrap();
    for i in 0..1_000 {
        send_request(
            &mut stream,
            &mut decoder,
            &ClientMessage::Produce {
                acks: 1,
                topic: "bench".into(),
                partition: 0,
                key: Some("orders-1".into()),
                value: qrelay::protocol::raw_json(&sample_value(i)),
            },
        )
        .await
        .unwrap();
    }

    // PRODUCE 压测：逐条请求-响应
    let t0 = Instant::now();
    let mut ack_bytes = 0u64;
    for i in 0..n as i64 {
        let resp = send_request(
            &mut stream,
            &mut decoder,
            &ClientMessage::Produce {
                acks: 1,
                topic: "bench".into(),
                partition: 0,
                key: Some("orders-1".into()),
                value: qrelay::protocol::raw_json(&sample_value(i)),
            },
        )
        .await
        .unwrap();
        ack_bytes += serde_json::to_vec(&resp).map(|v| v.len()).unwrap_or(0) as u64;
    }
    let produce_elapsed = t0.elapsed();
    let produce_rate = n as f64 / produce_elapsed.as_secs_f64();
    let avg_us = produce_elapsed.as_micros() as f64 / n as f64;

    // PRODUCE 压测（并行）：4 连接 × n/4 条，观察连接级扩展性
    let t2 = Instant::now();
    let mut handles = Vec::new();
    for c in 0..4 {
        let addr = addr.clone();
        handles.push(tokio::spawn(async move {
            let mut s = TcpStream::connect(&addr).await.unwrap();
            let _ = s.set_nodelay(true);
            let mut dec = Decoder::new();
            for i in 0..(n / 4) as i64 {
                send_request(
                    &mut s,
                    &mut dec,
                    &ClientMessage::Produce {
                        acks: 1,
                        topic: "bench".into(),
                        partition: 0,
                        key: Some("orders-1".into()),
                        value: qrelay::protocol::raw_json(&sample_value(i + c as i64)),
                    },
                )
                .await
                .unwrap();
            }
        }));
    }
    for h in handles {
        h.await.unwrap();
    }
    let par_elapsed = t2.elapsed();
    let par_rate = n as f64 / par_elapsed.as_secs_f64();

    // FETCH 压测：先注册消费组，再单分区顺序拉取（1MB 窗口）
    send_request(
        &mut stream,
        &mut decoder,
        &ClientMessage::Connect {
            topic: "bench".into(),
            group: "bench-group".into(),
            client_id: "bench-1".into(),
        },
    )
    .await
    .unwrap();
    let t1 = Instant::now();
    let mut fetched = 0usize;
    let mut offset = 0i64;
    while fetched < n {
        let resp = send_request(
            &mut stream,
            &mut decoder,
            &ClientMessage::Fetch {
                topic: "bench".into(),
                partition: 0,
                offset,
                max_bytes: 1024 * 1024,
                group: "bench-group".into(),
                client_id: "bench-1".into(),
                wait_ms: 0,
            },
        )
        .await
        .unwrap();
        match resp {
            ServerMessage::FetchResponse {
                messages,
                next_offset,
                ..
            } => {
                if messages.is_empty() {
                    break;
                }
                fetched += messages.len();
                offset = next_offset;
            }
            other => panic!("unexpected fetch response: {:?}", other),
        }
    }
    let fetch_elapsed = t1.elapsed();
    let fetch_rate = fetched as f64 / fetch_elapsed.as_secs_f64();

    println!("==================== QRelay 基准结果 ====================");
    println!(
        "消息数: {} 条 (~{:.0}B/条 body)",
        n,
        serde_json::to_string(&sample_value(0)).unwrap().len()
    );
    println!("模式: 逐条请求-响应（release, 127.0.0.1 loopback）");
    println!();
    println!(
        "PRODUCE  吞吐: {:>10.0} msg/s   (单连接, 总耗时 {:.2}s, 平均往返 {:.0}µs)",
        produce_rate,
        produce_elapsed.as_secs_f64(),
        avg_us
    );
    println!(
        "PRODUCE  吞吐: {:>10.0} msg/s   (4 连接并行, 耗时 {:.2}s)",
        par_rate,
        par_elapsed.as_secs_f64()
    );
    println!(
        "FETCH    吞吐: {:>10.0} msg/s   (拉取 {} 条, 耗时 {:.2}s)",
        fetch_rate,
        fetched,
        fetch_elapsed.as_secs_f64()
    );
    println!("========================================================");
    let _ = ack_bytes;
}
