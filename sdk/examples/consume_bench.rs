//! SDK 消费者吞吐基准：N 个 SDK Consumer 并发消费存量数据，统计 msg/s 与本进程
//! CPU——度量 qrelay-sdk 消费路径自身的成本（与服务端上限测量用的
//! `examples/bench.rs` 是两套客户端代码）。
//!
//! ```no_run
//! cargo run --release --example consume_bench -- 127.0.0.1:18945 topic group 4 4 1
//! ```
//! 参数：`<broker> <topic> <group> <conns> <secs> [span=0|1]`。存量数据需预先灌好
//! （用 `examples/bench` 的 fetch 预灌），每个消费者从分区起点顺序读。

use qrelay_sdk::{ConnectionOptions, ConsumerBuilder, SdkResult};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// 本进程累计 CPU 秒（utime+stime，全部线程；Linux /proc）
fn process_cpu_seconds() -> f64 {
    let stat = match std::fs::read_to_string("/proc/self/stat") {
        Ok(s) => s,
        Err(_) => return f64::NAN,
    };
    let tail = stat.rsplit(')').next().unwrap_or("");
    let f: Vec<&str> = tail.split_whitespace().collect();
    // ')' 之后：state ppid pgrp session tty_nr tpgid flags minflt cminflt majflt cmajflt utime stime
    match (f.get(11), f.get(12)) {
        (Some(u), Some(s)) => (u.parse::<f64>().unwrap_or(0.0) + s.parse::<f64>().unwrap_or(0.0)) / 100.0,
        _ => f64::NAN,
    }
}

#[tokio::main(flavor = "multi_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().collect();
    if args.len() < 6 {
        eprintln!("用法: consume_bench <broker> <topic> <group> <conns> <secs> [span=0|1]");
        std::process::exit(2);
    }
    let broker = &args[1];
    let topic = &args[2];
    let group = format!("{}-{}", args[3], std::process::id());
    let conns: usize = args[4].parse()?;
    let secs: u64 = args[5].parse()?;
    let span = args.get(6).map(|s| s == "1").unwrap_or(false);

    let total = Arc::new(AtomicU64::new(0));
    let mut stops = Vec::new();
    let mut handles = Vec::new();
    let t0 = Instant::now();
    for i in 0..conns {
        let opts = ConnectionOptions::new(broker);
        let opts = if span { opts.with_span() } else { opts };
        let mut consumer = ConsumerBuilder::new(topic, &group)
            .client_id(&format!("sdkb-{}-{}", std::process::id(), i))
            .from_beginning()
            .wait_ms(200)
            .auto_commit_interval(None)
            .connect(&opts)
            .await?;
        stops.push(consumer.stop_handle());
        let total = Arc::clone(&total);
        handles.push(tokio::spawn(async move {
            consumer
                .run(|_rec| {
                    total.fetch_add(1, Ordering::Relaxed);
                    Ok(())
                })
                .await
        }));
    }
    tokio::time::sleep(Duration::from_secs(secs)).await;
    let n = total.load(Ordering::Relaxed);
    let elapsed = t0.elapsed().as_secs_f64();
    let cpu = process_cpu_seconds();
    for s in &stops {
        s.stop();
    }
    for h in handles {
        let _: SdkResult<()> = h.await?;
    }
    println!(
        "conns={} secs={:.2} msgs={} rate={:.0} msg/s cpu={:.2}s ({:.2} cores, {:.3} us/msg)",
        conns,
        elapsed,
        n,
        n as f64 / elapsed,
        cpu,
        cpu / elapsed,
        cpu * 1e6 / n.max(1) as f64
    );
    Ok(())
}
