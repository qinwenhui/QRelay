//! 快速上手：建题 → 生产 → 消费（含 durable / 攒批压缩 / 时间点回放演示）
//!
//! ```bash
//! # 先起服务端：./qrelay config.yaml（默认 127.0.0.1:15367）
//! cargo run --example quickstart --manifest-path sdk/Cargo.toml -- [addr]
//! ```

use qrelay_sdk::{Admin, ConnectionOptions, ConsumerBuilder, Producer, SdkResult};

#[tokio::main]
async fn main() -> SdkResult<()> {
    let addr = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "127.0.0.1:15367".to_string());
    let opts = ConnectionOptions::new(&addr);

    // 1. 管理面：建一个 2 分区 topic（幂等，已存在则忽略状态错误）
    let mut admin = Admin::connect(&opts).await?;
    match admin.create_topic("sdk-demo", 2).await {
        Ok(()) => println!("topic 'sdk-demo' created"),
        Err(e) if e.is(1011) || e.is(1006) => {} // 已存在等场景继续
        Err(e) => return Err(e),
    }

    // 2. 生产：单条（自动轮询分区）
    let mut producer = Producer::connect(&opts).await?;
    let off = producer
        .send(
            "sdk-demo",
            Some("order-1"),
            br#"{"amount": 99, "op": "create"}"#,
        )
        .await?;
    println!("produced at offset {}", off);

    // durable：fsync 后应答（掉电不丢）
    let off = producer
        .with_acks(2)
        .send(
            "sdk-demo",
            Some("order-1"),
            br#"{"amount": 100, "op": "update"}"#,
        )
        .await?;
    println!("durable produced at offset {}", off);

    // 同 key 批量（LZ4 压缩帧，服务端无需协商恒可收）
    let values: Vec<Vec<u8>> = (0..100)
        .map(|i| format!(r#"{{"seq": {}, "op": "bulk"}}"#, i).into_bytes())
        .collect();
    let (first, count) = producer
        .send_values_lz4("sdk-demo", 0, Some("bulk"), &values)
        .await?;
    println!("bulk produced {} records, first offset {}", count, first);

    // 3. 消费：从最早开始，收满 102 条退出（run 退出前自动提交）
    let mut consumer = ConsumerBuilder::new("sdk-demo", "demo-group")
        .from_beginning()
        .max_records(102)
        .connect(&opts)
        .await?;

    let mut n = 0u64;
    consumer
        .run(|rec| {
            n += 1;
            if n <= 3 || n == 102 {
                println!(
                    "[p{} o{}] key={:?} {}",
                    rec.partition,
                    rec.offset,
                    rec.key,
                    rec.as_str()
                );
            }
            Ok(())
        })
        .await?;
    println!("consumed {} records, committed", n);

    // 4. 组位点（重启续读的边界）
    let mut admin = Admin::connect(&opts).await?;
    for po in admin.group_offsets("sdk-demo", "demo-group").await? {
        println!(
            "committed: partition {} -> offset {}",
            po.partition, po.offset
        );
    }

    Ok(())
}
