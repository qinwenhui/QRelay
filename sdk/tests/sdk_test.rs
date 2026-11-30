//! SDK 集成测试：进程内起真实 TCP 服务器，走完整线格式往返
//! （二进制热路径 + JSON 管理面），断言端到端语义。

use qrelay::config::{AuthConfig, Config, LogConfig, RetentionConfig, ServerConfig, StorageConfig};
use qrelay::runtime::MessageHandler;
use qrelay::server::TcpServer;
use qrelay_sdk::{Admin, ConnectionOptions, ConsumerBuilder, Producer, SdkError};

struct TestServer {
    addr: String,
}

async fn start_server() -> TestServer {
    start_server_full(None, 1024 * 1024).await
}

/// 以可选认证配置启动服务器（随机端口）
async fn start_server_with_auth(auth: Option<AuthConfig>) -> TestServer {
    start_server_full(auth, 1024 * 1024).await
}

/// 完整参数：认证 + 段大小（压实测试需要小段触发滚动）
async fn start_server_full(auth: Option<AuthConfig>, segment_size: u64) -> TestServer {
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
            segment_size,
            sync_write: false,
            index_interval: 100,
            flush_interval_ms: 0,
            disk_watermark_percent: 0,
            compact_interval_secs: 0,
            compact_delete_retention_ms: 86_400_000,
        },
        retention: RetentionConfig::default(),
        log: LogConfig::default(),
        auth: auth.unwrap_or_default(),
        metrics: None,
        replication: None,
        dr: Default::default(),
        quotas: None,
    };

    let addr = config.server.bind_address.clone();
    let handler = MessageHandler::new(&config).unwrap();
    let server = std::sync::Arc::new(TcpServer::new(config.server.clone()).unwrap());
    tokio::spawn({
        let server = std::sync::Arc::clone(&server);
        async move {
            let _ = server.start(handler).await;
        }
    });
    for _ in 0..50 {
        if tokio::net::TcpStream::connect(&addr).await.is_ok() {
            // TempDir 泄漏给进程生命周期（测试进程退出即清理）——与主仓库
            // 集成测试同做法
            std::mem::forget(dir);
            return TestServer { addr };
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    panic!("测试服务器未能就绪: {}", addr);
}

fn opts(addr: &str) -> ConnectionOptions {
    ConnectionOptions::new(addr)
}

/// 全链路：建题 → 生产（单条/durable/批/压缩批）→ 消费 → 组位点续读
#[tokio::test]
async fn produce_consume_roundtrip_and_resume() {
    let srv = start_server().await;
    let mut admin = Admin::connect(&opts(&srv.addr)).await.unwrap();
    admin.create_topic("rt", 2).await.unwrap();

    // 单条 ×4（RR → 每分区 2 条）
    let mut producer = Producer::connect(&opts(&srv.addr)).await.unwrap();
    for i in 0..4 {
        let v = format!(r#"{{"i": {}}}"#, i);
        let off = producer.send("rt", Some("k"), v.as_bytes()).await.unwrap();
        assert!(off >= 0);
    }

    // durable 单条
    let off = producer
        .with_acks(2)
        .send("rt", Some("kd"), br#"{"d": 1}"#)
        .await
        .unwrap();
    assert!(off >= 0);

    // 每记录独立 key 的批（value 须合法 JSON）
    let records: Vec<qrelay_sdk::ProduceRecord<'_>> = (0..5)
        .map(|_| qrelay_sdk::ProduceRecord::new(Some("kb"), br#"{"b": 1}"#))
        .collect();
    let (first, count) = producer.send_batch("rt", 0, &records).await.unwrap();
    assert_eq!(count, 5);
    assert!(first >= 0);

    // 同 key 压缩批（数据小 → 内部回退 0x02，路径仍覆盖）
    let values: Vec<Vec<u8>> = (0..10)
        .map(|i| format!(r#"{{"lz4": {}}}"#, i).into_bytes())
        .collect();
    let (_, lz4_count) = producer
        .send_values_lz4("rt", 1, Some("kz"), &values)
        .await
        .unwrap();
    assert_eq!(lz4_count, 10);

    // 消费：from_beginning 收满 20 条（4+1+5+10）退出并提交
    let mut consumer = ConsumerBuilder::new("rt", "g1")
        .from_beginning()
        .max_records(20)
        .connect(&opts(&srv.addr))
        .await
        .unwrap();
    let mut seen: Vec<(i32, i64, String)> = Vec::new();
    consumer
        .run(|rec| {
            seen.push((rec.partition, rec.offset, rec.as_str().to_string()));
            Ok(())
        })
        .await
        .unwrap();
    assert_eq!(seen.len(), 20);
    // 每分区 offset 连续（RR/批内连续分配）
    for p in [0i32, 1] {
        let offs: Vec<i64> = seen
            .iter()
            .filter(|(pp, _, _)| *pp == p)
            .map(|(_, o, _)| *o)
            .collect();
        assert_eq!(
            offs,
            (0..offs.len() as i64).collect::<Vec<_>>(),
            "partition {} offsets",
            p
        );
    }
    // value 字节原样往返
    assert!(seen.iter().any(|(_, _, v)| v == r#"{"i": 3}"#));
    assert!(seen.iter().any(|(_, _, v)| v == r#"{"lz4": 9}"#));

    // 组位点已提交到各分区水位
    let mut admin = Admin::connect(&opts(&srv.addr)).await.unwrap();
    let pos = admin.group_offsets("rt", "g1").await.unwrap();
    let sum: i64 = pos.iter().map(|po| po.offset).sum();
    assert_eq!(sum, 20);

    // 续读：缺省起点 = 已提交位点 → 新消费只拿新数据。
    // 先断开 consumer1（组语义：连接在则分区仍归它，新成员只能偷一半）
    drop(consumer);
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;

    let _ = producer
        .send_to("rt", 0, Some("late"), br#"{"late": 1}"#)
        .await
        .unwrap();
    let mut consumer2 = ConsumerBuilder::new("rt", "g1")
        .max_records(1)
        .connect(&opts(&srv.addr))
        .await
        .unwrap();
    let mut late_seen: Vec<i64> = Vec::new();
    consumer2
        .run(|rec| {
            late_seen.push(rec.offset);
            assert_eq!(rec.key.as_deref(), Some("late"));
            Ok(())
        })
        .await
        .unwrap();
    // p0 前 8 条（RR 2 + durable 1 + 批 5）已提交 → 新数据 offset 8
    assert_eq!(late_seen, vec![8]);
}

/// durable 批 + 时间点起点
#[tokio::test]
async fn timestamp_start_and_durable_batch() {
    let srv = start_server().await;
    let mut admin = Admin::connect(&opts(&srv.addr)).await.unwrap();
    admin.create_topic("ts", 1).await.unwrap();

    let mut producer = Producer::connect(&opts(&srv.addr)).await.unwrap();
    producer
        .send("ts", None, br#"{"w": "early"}"#)
        .await
        .unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(60)).await;
    let ts = chrono_like_now_ms();
    producer
        .send("ts", None, br#"{"w": "late"}"#)
        .await
        .unwrap();

    // durable 批
    let records: Vec<qrelay_sdk::ProduceRecord<'_>> = (0..3)
        .map(|_| qrelay_sdk::ProduceRecord::new(Some("d"), br#"{"durable": true}"#))
        .collect();
    let (first, count) = producer
        .with_acks(2)
        .send_batch("ts", 0, &records)
        .await
        .unwrap();
    assert_eq!(count, 3);
    assert_eq!(first, 2);

    // from_timestamp(ts)：跳过 early，从 late（offset 1）开始
    let mut consumer = ConsumerBuilder::new("ts", "gts")
        .from_timestamp_ms(ts)
        .max_records(1)
        .connect(&opts(&srv.addr))
        .await
        .unwrap();
    let mut got: Vec<i64> = Vec::new();
    consumer
        .run(|rec| {
            got.push(rec.offset);
            assert!(rec.as_str().contains("late"));
            Ok(())
        })
        .await
        .unwrap();
    assert_eq!(got, vec![1]);
}

/// 连接级压缩协商（含老服务端降级路径由协议层测试覆盖，这里测协商成功）
#[tokio::test]
async fn compression_negotiated_roundtrip() {
    let srv = start_server().await;
    let mut admin = Admin::connect(&opts(&srv.addr).with_compression())
        .await
        .unwrap();
    admin.create_topic("cp", 1).await.unwrap();

    let mut producer = Producer::connect(&opts(&srv.addr).with_compression())
        .await
        .unwrap();
    // 攒一批可压缩数据（高重复 → ≥ 阈值且压得动 → 线上 0x0E）
    let values: Vec<Vec<u8>> = (0..2000)
        .map(|i| format!(r#"{{"pad": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", "i": {}}}"#, i).into_bytes())
        .collect();
    let (first, count) = producer
        .send_values_lz4("cp", 0, Some("bulk"), &values)
        .await
        .unwrap();
    assert_eq!(count as usize, values.len());
    assert_eq!(first, 0);

    // 压缩连接上的消费（应答可能 0x0F，parse 侧透明解压）
    let mut consumer = ConsumerBuilder::new("cp", "gcp")
        .from_beginning()
        .max_records(2000)
        .connect(&opts(&srv.addr).with_compression())
        .await
        .unwrap();
    let mut n = 0u64;
    consumer
        .run(|_| {
            n += 1;
            Ok(())
        })
        .await
        .unwrap();
    assert_eq!(n, 2000);
}

/// 管理面：压实 topic 建题/标记/统计（小段 120B 滚出多段，压实才有
/// 可重写的关闭段——单活跃段只判不写，removed 恒 0）
#[tokio::test]
async fn admin_compact_flow() {
    let srv = start_server_full(None, 120).await;
    let mut admin = Admin::connect(&opts(&srv.addr)).await.unwrap();
    admin.create_compact_topic("cc", 1).await.unwrap();
    admin.create_topic("pp", 1).await.unwrap();

    // list_topics 标记
    let topics = admin.list_topics().await.unwrap();
    assert!(topics.iter().find(|t| t.name == "cc").unwrap().compact);
    assert!(!topics.iter().find(|t| t.name == "pp").unwrap().compact);

    // 多版本生产 → 压实 → 统计（6 条小记录 ~40B/条，120B 段 → 每段 3 条，
    // 关闭段全是 k1 旧版 → 整段压空删除；k1 最新版/k2 在活跃段只判不删）
    let mut producer = Producer::connect(&opts(&srv.addr)).await.unwrap();
    for i in 0..5 {
        let v = format!(r#"{{"v": {}}}"#, i);
        producer.send("cc", Some("k1"), v.as_bytes()).await.unwrap();
    }
    producer
        .send("cc", Some("k2"), br#"{"v": 1}"#)
        .await
        .unwrap();
    let stats = admin.compact_topic("cc").await.unwrap();
    assert_eq!(stats.len(), 1);
    assert!(stats[0].records_removed >= 1, "k1 旧版必删：{:?}", stats);
    assert!(
        stats[0].segments_removed >= 1,
        "全超前关闭段必删：{:?}",
        stats
    );
    assert_eq!(stats[0].bytes_after, 0, "关闭段全为 k1 旧版，压后应空");
    // 未标记 topic no-op
    let noop = admin.compact_topic("pp").await.unwrap();
    assert!(noop.is_empty());

    // offset_for_time
    let got = admin.offset_for_time("cc", 0, 0).await.unwrap();
    assert!(got.is_some());
    // 不存在 topic → 1001
    let err = admin.offset_for_time("nope", 0, 0).await.unwrap_err();
    assert!(err.is(1001));
}

/// 认证：token 通过 / 错 token 拒绝
#[tokio::test]
async fn auth_roundtrip() {
    let auth = AuthConfig {
        enabled: true,
        tokens: vec![qrelay::config::TokenConfig {
            token: "secret-token".to_string(),
            principal: "sdk-test".to_string(),
            allow: vec![
                "read:topic:*".to_string(),
                "write:topic:*".to_string(),
                "read:group:*".to_string(),
                "write:group:*".to_string(),
                "admin:topic:*".to_string(),
                "admin:cluster:*".to_string(),
            ],
        }],
    };
    let srv = start_server_with_auth(Some(auth)).await;

    // 无 token：ListTopics → 1012
    let mut admin = Admin::connect(&opts(&srv.addr)).await.unwrap();
    let err = admin.list_topics().await.unwrap_err();
    assert!(err.is(1012));

    // 对的 token：全通
    let mut admin = Admin::connect(&opts(&srv.addr).with_token("secret-token"))
        .await
        .unwrap();
    admin.create_topic("au", 1).await.unwrap();
    let mut producer = Producer::connect(&opts(&srv.addr).with_token("secret-token"))
        .await
        .unwrap();
    producer.send("au", None, br#"{"x":1}"#).await.unwrap();

    // 错的 token：连接即拒（AUTH → 1013）
    let err = Producer::connect(&opts(&srv.addr).with_token("wrong"))
        .await
        .unwrap_err();
    assert!(matches!(err, SdkError::Auth(_)));
}

/// epoch 毫秒（避免给 SDK 引 chrono：直接取系统时间）
fn chrono_like_now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

// ---------------------------------------------------------------------
// 断线自愈：服务端重启（shutdown → 同端口同数据目录重启），
// Consumer::run 必须退避重连并从内存位点续读，不重复不丢失
// ---------------------------------------------------------------------

/// 可控服务端实例：固定端口 + 指定数据目录，持有 shutdown 把手
struct RestartableServer {
    server: std::sync::Arc<qrelay::server::TcpServer>,
    handle: tokio::task::JoinHandle<()>,
    addr: String,
}

async fn spawn_server_at(port: u16, data_dir: &str) -> RestartableServer {
    let config = Config {
        server: ServerConfig {
            bind_address: format!("127.0.0.1:{}", port),
            max_connections: 0,
            max_request_bytes: 64 * 1024 * 1024,
            tls: None,
        },
        storage: StorageConfig {
            data_dir: data_dir.to_string(),
            segment_size: 1024 * 1024,
            sync_write: false,
            index_interval: 100,
            flush_interval_ms: 0,
            disk_watermark_percent: 0,
            compact_interval_secs: 0,
            compact_delete_retention_ms: 86_400_000,
        },
        retention: RetentionConfig::default(),
        log: LogConfig::default(),
        auth: AuthConfig::default(),
        metrics: None,
        replication: None,
        dr: Default::default(),
        quotas: None,
    };
    let addr = config.server.bind_address.clone();
    let handler = MessageHandler::new(&config).unwrap();
    let server = std::sync::Arc::new(TcpServer::new(config.server.clone()).unwrap());
    let handle = tokio::spawn({
        let server = std::sync::Arc::clone(&server);
        async move {
            let _ = server.start(handler).await;
        }
    });
    for _ in 0..100 {
        if tokio::net::TcpStream::connect(&addr).await.is_ok() {
            return RestartableServer { server, handle, addr };
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    panic!("测试服务器未能就绪: {}", addr);
}

#[tokio::test]
async fn consumer_self_heals_after_server_restart() {
    // 固定端口 + 共享数据目录：模拟生产端 systemd 重启（数据与组位点保留）
    let port = {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        l.local_addr().unwrap().port()
    };
    let dir = tempfile::tempdir().unwrap();
    let data_dir = dir.path().to_str().unwrap().to_string();
    // TempDir 泄漏给进程生命周期（与既有测试同做法）
    std::mem::forget(dir);

    let srv1 = spawn_server_at(port, &data_dir).await;
    let o = opts(&srv1.addr);
    let mut admin = Admin::connect(&o).await.unwrap();
    admin.create_topic("heal", 1).await.unwrap();
    let mut producer = Producer::connect(&o).await.unwrap();
    for i in 0..3 {
        producer
            .send("heal", None, format!(r#"{{"i": {}}}"#, i).as_bytes())
            .await
            .unwrap();
    }

    // 消费者后台跑：把投递的 offset 推给测试主线程
    let (tx, mut rx) = tokio::sync::mpsc::channel::<i64>(64);
    let mut consumer = ConsumerBuilder::new("heal", "heal-g")
        .wait_ms(200)
        .connect(&o)
        .await
        .unwrap();
    let stop = consumer.stop_handle();
    let runner = tokio::spawn(async move {
        consumer
            .run(move |rec| {
                let _ = tx.try_send(rec.offset);
                Ok(())
            })
            .await
    });

    // 断线前：收满 3 条（offset 0..3）
    for expected in 0..3 {
        let got = tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv())
            .await
            .expect("initial consumption timed out");
        assert_eq!(got, Some(expected), "initial batch");
    }

    // 服务端重启：优雅停（连接 FIN）→ 同端口同数据目录重新拉起
    srv1.server.shutdown();
    srv1.handle.await.unwrap();
    let srv2 = spawn_server_at(port, &data_dir).await;

    // 重启后生产 2 条（offset 3..5）
    let o2 = opts(&srv2.addr);
    let mut producer2 = Producer::connect(&o2).await.unwrap();
    for i in 3..5 {
        producer2
            .send("heal", None, format!(r#"{{"i": {}}}"#, i).as_bytes())
            .await
            .unwrap();
    }

    // 自愈断言：run 不退出，退避重连后从内存位点续读 2 条（不重复 0..3）
    for expected in 3..5 {
        let got = tokio::time::timeout(std::time::Duration::from_secs(15), rx.recv())
            .await
            .expect("consumer did not self-heal after server restart");
        assert_eq!(got, Some(expected), "post-restart continuation");
    }

    // 干净收尾：stop 即退（不因断线自愈循环滞留）
    stop.stop();
    let result = tokio::time::timeout(std::time::Duration::from_secs(10), runner)
        .await
        .expect("run should return promptly after stop")
        .unwrap();
    assert!(result.is_ok());

    srv2.server.shutdown();
    let _ = srv2.handle.await;
}

// ---------------------------------------------------------------------
// 故障转移：同伴离开后释放且无空手等待者的分区，由存活成员在
// 分配同步（周期重注册）时接管，并从已提交位点续读
// ---------------------------------------------------------------------

// 多线程 runtime：消费者任务空转/阻塞时不能饿死测试体，超时断言才有效
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn survivor_consumer_takes_over_departed_member_partitions() {
    let srv = start_server().await;
    let o = opts(&srv.addr);
    let mut admin = Admin::connect(&o).await.unwrap();
    admin.create_topic("fo", 2).await.unwrap();
    let mut producer = Producer::connect(&o).await.unwrap();
    for p in 0..2 {
        producer
            .send_to("fo", p, None, format!(r#"{{"p": {}}}"#, p).as_bytes())
            .await
            .unwrap();
    }

    // A：分配同步周期压到 200ms（缺省 30s）
    let (tx, mut rx) = tokio::sync::mpsc::channel::<(i32, i64)>(64);
    let mut a = ConsumerBuilder::new("fo", "fo-g")
        .client_id("fo-a")
        .from_beginning()
        .wait_ms(200)
        .assignment_refresh_interval(Some(std::time::Duration::from_millis(200)))
        .connect(&o)
        .await
        .unwrap();
    let stop_a = a.stop_handle();
    let runner_a = tokio::spawn(async move {
        a.run(move |rec| {
            let _ = tx.try_send((rec.partition, rec.offset));
            Ok(())
        })
        .await
    });

    // A 拿满 [0,1]，先收完首条 ×2
    let mut first = Vec::new();
    for _ in 0..2 {
        let got = tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv())
            .await
            .expect("initial consumption timed out")
            .unwrap();
        first.push(got);
    }
    first.sort();
    assert_eq!(first, vec![(0, 0), (1, 0)]);

    // B 加入 steal-half → B=[1]（A=[0]），收到 p1 首条
    let (tx_b, mut rx_b) = tokio::sync::mpsc::channel::<i32>(16);
    let mut b = ConsumerBuilder::new("fo", "fo-g")
        .client_id("fo-b")
        .from_beginning()
        .wait_ms(200)
        .assignment_refresh_interval(Some(std::time::Duration::from_millis(200)))
        .connect(&o)
        .await
        .unwrap();
    let stop_b = b.stop_handle();
    let runner_b = tokio::spawn(async move {
        b.run(move |rec| {
            let _ = tx_b.try_send(rec.partition);
            Ok(())
        })
        .await
    });
    let got = tokio::time::timeout(std::time::Duration::from_secs(5), rx_b.recv())
        .await
        .expect("B should consume its partition")
        .unwrap();
    assert_eq!(got, 1, "B steals partition 1");

    // B 在位期间 p1 又来一条（offset 1），B 消费到并（退出时）提交到位点 2
    producer
        .send_to("fo", 1, None, br#"{"p": 1, "by": "b"}"#)
        .await
        .unwrap();
    let got = tokio::time::timeout(std::time::Duration::from_secs(5), rx_b.recv())
        .await
        .expect("B should consume the new p1 message")
        .unwrap();
    assert_eq!(got, 1);

    // B 离开：stop → run 返回（最终提交 p1→2）→ 连接关闭 → 服务端注销，
    // p1 释放且无空手等待者（修复前从此悬空，直到 A 自己重启）
    stop_b.stop();
    tokio::time::timeout(std::time::Duration::from_secs(5), runner_b)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;

    // B 走后 p1 再来一条（offset 2）
    producer
        .send_to("fo", 1, None, br#"{"p": 1, "late": true}"#)
        .await
        .unwrap();

    // A 在同步周期内接管 p1，从已提交位点（2）续读——只拿到这一条。A 被抢走
    // p1 时内存位点停在 1：若不修剪会按过期位点把 B 已消费的 offset 1 重读一遍
    let got = tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv())
        .await
        .expect("survivor did not take over the departed member's partition")
        .unwrap();
    assert_eq!(got, (1, 2));
    if let Ok(Some(dup)) = tokio::time::timeout(std::time::Duration::from_millis(400), rx.recv()).await {
        assert_ne!(dup.0, 1, "partition 1 must resume from the committed offset, not a stale in-memory one");
    }

    stop_a.stop();
    let result = tokio::time::timeout(std::time::Duration::from_secs(10), runner_a)
        .await
        .expect("run should return promptly after stop")
        .unwrap();
    assert!(result.is_ok());
}

// ---------------------------------------------------------------------
// 空闲消费者：追平后必须保持长轮询节奏——此前 waiting 集合
// 在全部分区追平后从不清空，循环不再发 FETCH、无 await 地空转（烧满一个核）
// 直到下一次心跳，空闲后到达的新消息收不到
// ---------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn idle_consumer_receives_messages_arriving_later() {
    let srv = start_server().await;
    let o = opts(&srv.addr);
    let mut admin = Admin::connect(&o).await.unwrap();
    admin.create_topic("late", 2).await.unwrap();
    let mut producer = Producer::connect(&o).await.unwrap();
    producer
        .send_to("late", 0, None, br#"{"i": 0}"#)
        .await
        .unwrap();

    // 缺省参数（wait_ms=500、分配同步 30s）：空闲 1.5s（若干长轮询轮次）后
    // 再来新消息，必须在一个长轮询周期内到——不能等心跳（10s）或分配同步
    let (tx, mut rx) = tokio::sync::mpsc::channel::<(i32, i64)>(64);
    let mut c = ConsumerBuilder::new("late", "late-g")
        .from_beginning()
        .connect(&o)
        .await
        .unwrap();
    let stop = c.stop_handle();
    let runner = tokio::spawn(async move {
        c.run(move |rec| {
            let _ = tx.try_send((rec.partition, rec.offset));
            Ok(())
        })
        .await
    });

    let got = tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv())
        .await
        .expect("first message timed out")
        .unwrap();
    assert_eq!(got, (0, 0));

    tokio::time::sleep(std::time::Duration::from_millis(1500)).await;
    producer
        .send_to("late", 1, None, br#"{"i": 1}"#)
        .await
        .unwrap();
    producer
        .send_to("late", 0, None, br#"{"i": 2}"#)
        .await
        .unwrap();

    let mut late = Vec::new();
    for _ in 0..2 {
        let got = tokio::time::timeout(std::time::Duration::from_secs(2), rx.recv())
            .await
            .expect("idle consumer must receive late messages via long-poll")
            .unwrap();
        late.push(got);
    }
    late.sort();
    assert_eq!(late, vec![(0, 1), (1, 0)]);

    stop.stop();
    let result = tokio::time::timeout(std::time::Duration::from_secs(10), runner)
        .await
        .expect("run should return promptly after stop")
        .unwrap();
    assert!(result.is_ok());
}
