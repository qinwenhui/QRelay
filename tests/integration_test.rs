//! 集成测试
//!
//! **真实 TCP 集成测试**：在进程内启动真实的
//! TcpServer + MessageHandler，用 tokio TcpStream 走完整协议
//! （编解码 → 连接 → 请求 → 响应），覆盖：
//! - produce → fetch → commit → get_group_offsets 核心链路
//! - 错误码路径（1001/1002/1007/1010/1011）
//!
//! 另保留两个存储层直测（无网络）。

use qrelay::config::{Config, LogConfig, RetentionConfig, ServerConfig, StorageConfig};
use qrelay::protocol::codec::{encode, Decoder};
use qrelay::protocol::{ClientMessage, ServerMessage, Status};
use qrelay::runtime::MessageHandler;
use qrelay::server::TcpServer;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

/// 保留目录句柄：TempDir 被 drop 时数据目录会被删除
struct TestServer {
    addr: String,
    /// 服务器句柄（start 为 &self，可在测试中触发 shutdown）
    handle: std::sync::Arc<TcpServer>,
    _dir: tempfile::TempDir,
}

/// 在进程内启动真实 TCP 服务器（随机端口）
///
/// accept 任务在测试进程生命周期内常驻（测试进程退出即回收），
/// 这是集成测试的常规做法，不影响断言。
async fn start_test_server() -> TestServer {
    // 随机端口：先绑定 std listener 预留，取端口号后释放
    let port = {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        l.local_addr().unwrap().port()
    };

    let dir = tempfile::tempdir().unwrap();
    let config = Config {
        server: ServerConfig {
            bind_address: format!("127.0.0.1:{}", port),
            max_connections: 0, // 不限制
            max_request_bytes: 64 * 1024 * 1024,
            tls: None,
        },
        storage: StorageConfig {
            data_dir: dir.path().to_str().unwrap().to_string(),
            segment_size: 1024 * 1024,
            sync_write: false,
            index_interval: 100,
            flush_interval_ms: 0,
            disk_watermark_percent: 0, // 测试禁用（CI/开发盘可能本来就超水位）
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

    start_test_server_with(config, dir).await
}

/// 以自定义配置启动服务器（auth/TLS 等场景测试用）
async fn start_test_server_with(config: Config, dir: tempfile::TempDir) -> TestServer {
    let addr = config.server.bind_address.clone();
    let handler = MessageHandler::new(&config).unwrap();
    let server = std::sync::Arc::new(TcpServer::new(config.server.clone()).unwrap());

    tokio::spawn({
        let server = std::sync::Arc::clone(&server);
        async move {
            if let Err(e) = server.start(handler).await {
                eprintln!("[集成测试] 服务器错误: {}", e);
            }
        }
    });

    // 等待服务器就绪（accept 循环启动有微小延迟）
    for _ in 0..50 {
        if tokio::net::TcpStream::connect(&addr).await.is_ok() {
            return TestServer {
                addr,
                handle: server,
                _dir: dir,
            };
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("测试服务器未能就绪: {}", addr);
}

/// 发送请求并等待响应
async fn send_request<S: AsyncReadExt + AsyncWriteExt + Unpin>(
    stream: &mut S,
    msg: ClientMessage,
) -> ServerMessage {
    let json = serde_json::to_vec(&msg).unwrap();
    let encoded = encode(&json);
    stream.write_all(&encoded).await.unwrap();

    let mut decoder = Decoder::new();
    let mut buf = vec![0u8; 8192];

    loop {
        let n = stream.read(&mut buf).await.unwrap();
        assert!(n > 0, "连接已断开");
        decoder.push(&buf[..n]);

        if let Some(msg_data) = decoder.decode().unwrap() {
            return serde_json::from_slice(&msg_data).unwrap();
        }
    }
}

fn expect_error(resp: ServerMessage, expected_code: i32) {
    match resp {
        ServerMessage::Error { code, .. } => assert_eq!(code, expected_code),
        other => panic!("expected error {}, got {:?}", expected_code, other),
    }
}

#[tokio::test]
async fn tcp_produce_fetch_commit_roundtrip() {
    // 核心链路的真实 TCP 回归——建题 → 生产 → 消费 → 提交 → 查询位点
    let server = start_test_server().await;
    let mut stream = TcpStream::connect(&server.addr).await.unwrap();

    // 1. 建题（2 分区）
    let resp = send_request(
        &mut stream,
        ClientMessage::CreateTopic {
            topic: "it-topic".into(),
            partitions: 2,
            compact: false,
        },
    )
    .await;
    assert!(
        matches!(resp, ServerMessage::CreateTopicAck { ref status, .. } if *status == Status::Ok)
    );

    // 2. 生产 3 条到分区 0，offset 连续
    for i in 0..3 {
        let resp = send_request(
            &mut stream,
            ClientMessage::Produce {
                acks: 1,
                topic: "it-topic".into(),
                partition: 0,
                key: Some(format!("key-{}", i)),
                value: qrelay::protocol::raw_json(&serde_json::json!({"index": i})),
            },
        )
        .await;
        match resp {
            ServerMessage::ProduceAck { offset, status, .. } => {
                assert_eq!(status, Status::Ok);
                assert_eq!(offset, i);
            }
            other => panic!("expected ProduceAck, got {:?}", other),
        }
    }

    // 3. 消费者连接 → 独占分区（单消费者拿到全部分区）
    let resp = send_request(
        &mut stream,
        ClientMessage::Connect {
            topic: "it-topic".into(),
            group: "it-group".into(),
            client_id: "it-consumer".into(),
        },
    )
    .await;
    let assignments = match resp {
        ServerMessage::ConnectOk { assignments, .. } => assignments,
        other => panic!("expected ConnectOk, got {:?}", other),
    };
    let mut assigned: Vec<i32> = assignments.iter().map(|a| a.partition).collect();
    assigned.sort();
    assert_eq!(assigned, vec![0, 1]);

    // 4. FETCH 拉到全部 3 条
    let resp = send_request(
        &mut stream,
        ClientMessage::Fetch {
            topic: "it-topic".into(),
            partition: 0,
            offset: 0,
            max_bytes: 65536,
            group: "it-group".into(),
            client_id: "it-consumer".into(),
            wait_ms: 0,
        },
    )
    .await;
    match resp {
        ServerMessage::FetchResponse {
            messages,
            next_offset,
            ..
        } => {
            assert_eq!(messages.len(), 3);
            assert_eq!(messages[0].offset, 0);
            assert_eq!(messages[2].offset, 2);
            assert_eq!(messages[2].key.as_deref(), Some("key-2"));
            assert_eq!(next_offset, 3);
        }
        other => panic!("expected FetchResponse, got {:?}", other),
    }

    // 5. 提交位点 3
    let resp = send_request(
        &mut stream,
        ClientMessage::Commit {
            topic: "it-topic".into(),
            partition: 0,
            group: "it-group".into(),
            client_id: "it-consumer".into(),
            offset: 3,
        },
    )
    .await;
    assert!(matches!(resp, ServerMessage::CommitAck { status } if status == Status::Ok));

    // 6. 查询组位点 → 已提交 3
    let resp = send_request(
        &mut stream,
        ClientMessage::GetGroupOffsets {
            topic: "it-topic".into(),
            group: "it-group".into(),
        },
    )
    .await;
    match resp {
        ServerMessage::GroupOffsets { offsets, .. } => {
            assert!(offsets.iter().any(|po| po.partition == 0 && po.offset == 3));
        }
        other => panic!("expected GroupOffsets, got {:?}", other),
    }
}

#[tokio::test]
async fn tcp_error_codes() {
    // 错误码路径的真实 TCP 回归
    let server = start_test_server().await;
    let mut stream = TcpStream::connect(&server.addr).await.unwrap();

    send_request(
        &mut stream,
        ClientMessage::CreateTopic {
            topic: "err-topic".into(),
            partitions: 1,
            compact: false,
        },
    )
    .await;

    // 1011：非法 topic 名（路径穿越）
    let resp = send_request(
        &mut stream,
        ClientMessage::Produce {
            acks: 1,
            topic: "../evil".into(),
            partition: 0,
            key: None,
            value: qrelay::protocol::raw_json(&serde_json::json!({})),
        },
    )
    .await;
    expect_error(resp, 1011);

    // 1002：分区越界（1 分区 topic 请求 partition 1）
    let resp = send_request(
        &mut stream,
        ClientMessage::Produce {
            acks: 1,
            topic: "err-topic".into(),
            partition: 1,
            key: None,
            value: qrelay::protocol::raw_json(&serde_json::json!({})),
        },
    )
    .await;
    expect_error(resp, 1002);

    // 1007：建题分区数非法
    let resp = send_request(
        &mut stream,
        ClientMessage::CreateTopic {
            topic: "bad-count".into(),
            partitions: 0,
            compact: false,
        },
    )
    .await;
    expect_error(resp, 1007);

    // 1001：连接不存在的 topic
    let resp = send_request(
        &mut stream,
        ClientMessage::Connect {
            topic: "no-such-topic".into(),
            group: "g".into(),
            client_id: "c".into(),
        },
    )
    .await;
    expect_error(resp, 1001);

    // 1010：FETCH 未注册消费者的分区
    let resp = send_request(
        &mut stream,
        ClientMessage::Fetch {
            topic: "err-topic".into(),
            partition: 0,
            offset: 0,
            max_bytes: 1024,
            group: "g".into(),
            client_id: "stranger".into(),
            wait_ms: 0,
        },
    )
    .await;
    expect_error(resp, 1010);

    // 1004：未注册消费者提交位点
    let resp = send_request(
        &mut stream,
        ClientMessage::Commit {
            topic: "err-topic".into(),
            partition: 0,
            group: "g".into(),
            client_id: "stranger".into(),
            offset: 5,
        },
    )
    .await;
    expect_error(resp, 1004);
}

#[tokio::test]
async fn test_storage_produce_fetch() {
    // 存储层直测（无网络）
    use qrelay::protocol::Message;
    use qrelay::storage::LogStore;
    use serde_json::json;
    use tempfile::tempdir;

    let dir = tempdir().unwrap();
    let data_dir = dir.path().to_str().unwrap();

    let store = LogStore::new(data_dir, 1024 * 1024, false, 1000).unwrap();

    // 创建 Topic
    store.create_topic("test-events", 1).unwrap();

    // Produce 3 条消息
    for i in 0..3 {
        let msg = Message {
            offset: 0,
            key: Some(format!("key-{}", i)),
            value: qrelay::protocol::raw_json(&json!({"index": i})),
            timestamp: 1234567890 + i as i64,
        };
        let offset = store.append("test-events", 0, &msg, false).unwrap();
        assert_eq!(offset, i as i64);
    }

    // Fetch 从 offset 0 开始
    let messages = store.fetch("test-events", 0, 0, 10000).unwrap();
    assert_eq!(messages.len(), 3);
    assert_eq!(messages[0].offset, 0);
    assert_eq!(messages[1].offset, 1);
    assert_eq!(messages[2].offset, 2);

    // Fetch 从 offset 1 开始
    let messages = store.fetch("test-events", 0, 1, 10000).unwrap();
    assert_eq!(messages.len(), 2);
    assert_eq!(messages[0].offset, 1);
    assert_eq!(messages[1].offset, 2);
}

#[tokio::test]
async fn test_offset_commit_and_read() {
    use qrelay::storage::OffsetStore;
    use tempfile::tempdir;

    let dir = tempdir().unwrap();
    let offset_dir = dir.path().join("offsets");
    let offset_dir_str = offset_dir.to_str().unwrap();

    let mut store = OffsetStore::new(offset_dir_str).unwrap();

    // 默认 offset 为 0
    assert_eq!(store.get("events", "group-a", 0).unwrap(), 0);

    // 提交 offset
    store.commit("events", "group-a", 0, 42).unwrap();
    assert_eq!(store.get("events", "group-a", 0).unwrap(), 42);

    // 不同 consumer group 独立
    assert_eq!(store.get("events", "group-b", 0).unwrap(), 0);

    // 不同 partition 独立
    store.commit("events", "group-a", 1, 100).unwrap();
    assert_eq!(store.get("events", "group-a", 1).unwrap(), 100);
    assert_eq!(store.get("events", "group-a", 0).unwrap(), 42);
}

#[tokio::test]
async fn tcp_shutdown_closes_live_connections() {
    // 回归：关停时在线连接的读循环应感知信号主动退出，
    // 对端在时限内收到 FIN（干净 EOF），而非依赖进程退出兜底回收
    let server = start_test_server().await;
    let mut stream = TcpStream::connect(&server.addr).await.unwrap();

    // 连接上有过真实请求（建题），确保连接处于活跃已注册状态
    let resp = send_request(
        &mut stream,
        ClientMessage::CreateTopic {
            topic: "c7".into(),
            partitions: 1,
            compact: false,
        },
    )
    .await;
    assert!(
        matches!(resp, ServerMessage::CreateTopicAck { ref status, .. } if *status == Status::Ok)
    );

    // 触发关停
    server.handle.shutdown();

    // 客户端应在 5s 内观察到连接关闭（读返回 0 = 对端 FIN）
    let mut buf = vec![0u8; 64];
    let n = tokio::time::timeout(Duration::from_secs(5), stream.read(&mut buf))
        .await
        .expect("关停后连接应在 5s 内被关闭")
        .unwrap();
    assert_eq!(n, 0, "期望干净 EOF（FIN），读到 {} 字节", n);
}

// ==================== v0.5 二进制线格式（真 socket） ====================

/// 发送原始 payload（二进制线格式）并解析响应（双格式自动识别：
/// 二进制应答走 binfmt，JSON 应答回退 serde——与真实客户端一致）
async fn send_raw<S: AsyncReadExt + AsyncWriteExt + Unpin>(
    stream: &mut S,
    payload: &[u8],
) -> ServerMessage {
    let encoded = encode(payload);
    stream.write_all(&encoded).await.unwrap();

    let mut decoder = Decoder::new();
    let mut buf = vec![0u8; 8192];
    loop {
        let n = stream.read(&mut buf).await.unwrap();
        assert!(n > 0, "连接已断开");
        decoder.push(&buf[..n]);
        if let Some(msg_data) = decoder.decode().unwrap() {
            return qrelay::protocol::binfmt::parse_server(&msg_data).unwrap();
        }
    }
}

/// 二进制线格式端到端：同一条连接混用两种格式——管理消息 JSON、
/// 热路径二进制；二进制写入的数据由 JSON 客户端读回
#[tokio::test]
async fn tcp_binary_wire_format_roundtrip() {
    let server = start_test_server().await;
    let mut stream = TcpStream::connect(&server.addr).await.unwrap();

    // 建题（JSON 管理消息）
    let resp = send_request(
        &mut stream,
        ClientMessage::CreateTopic {
            topic: "bin-t".into(),
            partitions: 2,
            compact: false,
        },
    )
    .await;
    assert!(
        matches!(resp, ServerMessage::CreateTopicAck { ref status, .. } if *status == Status::Ok)
    );

    // 二进制单条 produce → 二进制 ProduceAck（不回带 topic/partition）
    let payload = qrelay::protocol::binfmt::build_produce("bin-t", 0, Some("k"), br#"{"id":1}"#);
    match send_raw(&mut stream, &payload).await {
        ServerMessage::ProduceAck {
            topic,
            partition,
            offset,
            status,
        } => {
            assert_eq!(offset, 0);
            assert_eq!((topic.as_str(), partition), ("", 0)); // 请求-应答配对，二进制应答省略
            assert!(matches!(status, Status::Ok));
        }
        other => panic!("expected ProduceAck, got {:?}", other),
    }

    // 二进制 batch（分区 1，3 条，无 key）→ offsets 0..3
    let values: Vec<Vec<u8>> = vec![
        br#"{"id":2}"#.to_vec(),
        br#"{"id":3}"#.to_vec(),
        br#"{"id":4}"#.to_vec(),
    ];
    let payload = qrelay::protocol::binfmt::build_produce_batch("bin-t", 1, None, &values);
    match send_raw(&mut stream, &payload).await {
        ServerMessage::ProduceBatchAck {
            offsets, status, ..
        } => {
            assert_eq!(offsets, vec![0, 1, 2]);
            assert!(matches!(status, Status::Ok));
        }
        other => panic!("expected ProduceBatchAck, got {:?}", other),
    }

    // 消费注册（JSON）→ 二进制 fetch 读回（分区 1）
    let resp = send_request(
        &mut stream,
        ClientMessage::Connect {
            topic: "bin-t".into(),
            group: "bg".into(),
            client_id: "bc".into(),
        },
    )
    .await;
    assert!(matches!(resp, ServerMessage::ConnectOk { .. }));

    let payload = qrelay::protocol::binfmt::build_fetch("bin-t", 1, 0, 65536, "bg", "bc", 0);
    match send_raw(&mut stream, &payload).await {
        ServerMessage::FetchResponse {
            messages,
            next_offset,
            ..
        } => {
            assert_eq!((messages.len(), next_offset), (3, 3));
            assert_eq!(messages[0].key, None);
            assert_eq!(messages[0].value.get(), r#"{"id":2}"#);
            assert_eq!(messages[2].value.get(), r#"{"id":4}"#);
        }
        other => panic!("expected FetchResponse, got {:?}", other),
    }

    // 跨格式数据互通：JSON fetch（老客户端）读回二进制写入的数据
    let resp = send_request(
        &mut stream,
        ClientMessage::Fetch {
            topic: "bin-t".into(),
            partition: 1,
            offset: 1,
            max_bytes: 65536,
            group: "bg".into(),
            client_id: "bc".into(),
            wait_ms: 0,
        },
    )
    .await;
    match resp {
        ServerMessage::FetchResponse {
            messages,
            next_offset,
            ..
        } => {
            assert_eq!((messages.len(), next_offset), (2, 3));
            assert_eq!(messages[0].value.get(), r#"{"id":3}"#);
        }
        other => panic!("expected FetchResponse, got {:?}", other),
    }
}

/// 畸形二进制批（count 与 body 不符）整批拒绝：错误应答恒 JSON（1007）
#[tokio::test]
async fn tcp_binary_malformed_batch_rejected() {
    let server = start_test_server().await;
    let mut stream = TcpStream::connect(&server.addr).await.unwrap();

    let resp = send_request(
        &mut stream,
        ClientMessage::CreateTopic {
            topic: "binbad".into(),
            partitions: 1,
            compact: false,
        },
    )
    .await;
    assert!(matches!(resp, ServerMessage::CreateTopicAck { .. }));

    // 手拼帧：count=2 但 body 只有一条
    let mut p = vec![0x02u8, 6]; // PRODUCE_BATCH, tlen=6
    p.extend_from_slice(b"binbad");
    p.extend_from_slice(&0i32.to_be_bytes()); // partition
    p.extend_from_slice(&2u32.to_be_bytes()); // count=2
    p.extend_from_slice(&(-1i32).to_be_bytes()); // klen=-1（无 key）
    p.extend_from_slice(&2u32.to_be_bytes()); // vlen=2
    p.extend_from_slice(b"v1"); // 只有一条 body

    let resp = send_raw(&mut stream, &p).await;
    expect_error(resp, qrelay::error::ErrorCode::PROTOCOL_ERROR.0);

    // 整批拒绝 = 一条都没写：注册后 fetch 应为空（next_offset 仍 0）
    let resp = send_request(
        &mut stream,
        ClientMessage::Connect {
            topic: "binbad".into(),
            group: "g".into(),
            client_id: "c".into(),
        },
    )
    .await;
    assert!(matches!(resp, ServerMessage::ConnectOk { .. }));

    let payload = qrelay::protocol::binfmt::build_fetch("binbad", 0, 0, 65536, "g", "c", 0);
    match send_raw(&mut stream, &payload).await {
        ServerMessage::FetchResponse {
            messages,
            next_offset,
            ..
        } => {
            assert_eq!((messages.len(), next_offset), (0, 0));
        }
        other => panic!("expected FetchResponse, got {:?}", other),
    }
}

/// 解析失败的帧一律回 1007 且连接保持——JSON 不合法 / 缺必填字段 / 未知消息
/// 类型 / 空帧 / 非对象 JSON / 二进制帧截断。此前读循环直接以 Err 结束（静默
/// 断连，对端拿不到任何应答）；新客户端对老服务端发新消息类型时正是靠这个
/// 应答优雅降级。回显的未知类型名要截断、去控制字符（不放大、不伪造日志）
#[tokio::test]
async fn tcp_unparseable_frames_get_1007_and_connection_survives() {
    let server = start_test_server().await;
    let mut stream = TcpStream::connect(&server.addr).await.unwrap();

    // 截断的二进制 ProduceBatch：头部齐全、记录块为空
    let mut truncated = vec![0x02u8, 4];
    truncated.extend_from_slice(b"truc");
    truncated.extend_from_slice(&0i32.to_be_bytes());
    truncated.extend_from_slice(&2u32.to_be_bytes());

    // 超长 + 带控制字符的未知类型名（JSON 转义：解析后类型名里是真换行 / 回车）
    let mut evil_name = "x".repeat(5000);
    evil_name.insert_str(2500, "\\n");
    let evil = format!(r#"{{"type":"{}{}"}}"#, evil_name, "\\r forged log line");

    let bad_frames: Vec<(&str, Vec<u8>)> = vec![
        ("非法 JSON", b"{\"type\":\"produce\",".to_vec()),
        ("缺必填字段", br#"{"type":"produce","topic":"t","value":{"a":1}}"#.to_vec()),
        ("未知消息类型", br#"{"type":"msg_from_the_future","x":1}"#.to_vec()),
        ("空帧", Vec::new()),
        ("非对象 JSON", b"[1,2,3]".to_vec()),
        ("二进制帧截断", truncated),
        ("超长未知类型名", evil.into_bytes()),
    ];
    for (what, payload) in &bad_frames {
        let message = match send_raw(&mut stream, payload).await {
            ServerMessage::Error { code, message } => {
                assert_eq!(code, qrelay::error::ErrorCode::PROTOCOL_ERROR.0, "{}", what);
                message
            }
            other => panic!("{}: 应回 Error 1007，实际 {:?}", what, other),
        };
        if *what == "未知消息类型" {
            assert!(message.contains("msg_from_the_future"), "应说明原因: {}", message);
        }
        if *what == "超长未知类型名" {
            assert!(message.len() < 300, "应答 message 应被截断: {} 字节", message.len());
            assert!(!message.contains('\n') && !message.contains('\r'), "不应回显控制字符");
        }
        // 每个坏帧之后，同一连接上的合法请求照常工作
        let resp = send_request(&mut stream, ClientMessage::ListTopics).await;
        assert!(
            matches!(resp, ServerMessage::TopicsList { .. }),
            "{}: 坏帧之后连接应保持可用，实际 {:?}",
            what,
            resp
        );
    }
}

/// 存储读写失败（处理器内部错误，根因 io::Error）回 1006 STORAGE_WRITE_FAIL 而非
/// 1007——客户端据此退避重试，而不是当成不可重试的协议错误；连接保持。
/// 注入方式：topic 目录被同名普通文件占住，建题时 create_dir_all 失败
#[tokio::test]
async fn tcp_storage_failure_reports_1006_and_connection_survives() {
    let server = start_test_server().await;
    let topics_dir = server._dir.path().join("topics");
    std::fs::create_dir_all(&topics_dir).unwrap();
    std::fs::write(topics_dir.join("blocked"), b"not a directory").unwrap();

    let mut stream = TcpStream::connect(&server.addr).await.unwrap();
    let resp = send_request(
        &mut stream,
        ClientMessage::CreateTopic {
            topic: "blocked".into(),
            partitions: 1,
            compact: false,
        },
    )
    .await;
    match resp {
        ServerMessage::Error { code, .. } => assert_eq!(code, 1006),
        other => panic!("expected Error 1006, got {:?}", other),
    }

    // 连接保持：后续合法请求照常（list_topics 跳过非目录项）
    let resp = send_request(&mut stream, ClientMessage::ListTopics).await;
    assert!(matches!(resp, ServerMessage::TopicsList { .. }));
}

/// 连接层生成的错误应答计入 qrelay_errors_total：消息无法解析（1007）、
/// 存储读写失败（1006）——此前只统计处理器返回的 Error 应答，这类错误在
/// 指标里不可见
#[tokio::test]
async fn tcp_connection_layer_errors_counted_in_metrics() {
    let (server, metrics_addr, _shutdown_tx) = start_server_with_metrics().await;
    let get = "GET /metrics HTTP/1.1\r\nHost: scrape\r\nConnection: close\r\n\r\n";

    let topics_dir = server._dir.path().join("topics");
    std::fs::create_dir_all(&topics_dir).unwrap();
    std::fs::write(topics_dir.join("blocked"), b"not a directory").unwrap();

    let mut stream = TcpStream::connect(&server.addr).await.unwrap();
    expect_error(
        send_raw(&mut stream, br#"{"type":"no_such_type"}"#).await,
        qrelay::error::ErrorCode::PROTOCOL_ERROR.0,
    );
    expect_error(
        send_raw(&mut stream, b"{not json").await,
        qrelay::error::ErrorCode::PROTOCOL_ERROR.0,
    );
    expect_error(
        send_request(
            &mut stream,
            ClientMessage::CreateTopic {
                topic: "blocked".into(),
                partitions: 1,
                compact: false,
            },
        )
        .await,
        qrelay::error::ErrorCode::STORAGE_WRITE_FAIL.0,
    );

    let text = http_raw(&metrics_addr, get).await;
    assert!(text.contains("qrelay_errors_total{code=\"1007\",name=\"PROTOCOL_ERROR\"} 2"));
    assert!(text.contains(
        "qrelay_errors_total{code=\"1006\",name=\"STORAGE_WRITE_FAIL\"} 1"
    ));
}

/// v0.8 传输压缩端到端：协商 → 压缩批写入（0x0E）→ 压缩 FETCH 应答（0x0F）
/// 与未压缩读互通；未协商连接永远收 0x06；不认识的算法 1007
#[tokio::test]
async fn tcp_compression_flow() {
    let server = start_test_server().await;

    // ---- 连接 A：协商 lz4 ----
    let mut stream = TcpStream::connect(&server.addr).await.unwrap();
    let resp = send_request(
        &mut stream,
        ClientMessage::CreateTopic {
            topic: "cp-t".into(),
            partitions: 1,
            compact: false,
        },
    )
    .await;
    assert!(matches!(resp, ServerMessage::CreateTopicAck { .. }));

    let resp = send_request(
        &mut stream,
        ClientMessage::Compression {
            codecs: vec!["lz4".into(), "zstd".into()],
        },
    )
    .await;
    match resp {
        ServerMessage::CompressionOk { codec } => assert_eq!(codec, "lz4"),
        other => panic!("expected CompressionOk, got {:?}", other),
    }

    // 压缩批写入（0x0E，24 条 ~44B JSON → 记录块超阈值）
    let values: Vec<Vec<u8>> = (0..24)
        .map(|i| format!(r#"{{"order_id":{},"item":"widget-{}","qty":3}}"#, i, i % 5).into_bytes())
        .collect();
    let payload = qrelay::protocol::binfmt::build_produce_batch_lz4("cp-t", 0, None, &values);
    assert_eq!(payload[0], 0x0E, "测试数据应触发压缩帧");
    match send_raw(&mut stream, &payload).await {
        ServerMessage::ProduceBatchAck {
            offsets, status, ..
        } => {
            assert_eq!(offsets, (0..24).collect::<Vec<_>>());
            assert!(matches!(status, Status::Ok));
        }
        other => panic!("expected ProduceBatchAck, got {:?}", other),
    }

    // 消费注册 → 二进制 FETCH：协商过的连接应收到 0x0F 压缩应答
    let resp = send_request(
        &mut stream,
        ClientMessage::Connect {
            topic: "cp-t".into(),
            group: "cg".into(),
            client_id: "cc".into(),
        },
    )
    .await;
    assert!(matches!(resp, ServerMessage::ConnectOk { .. }));

    // 原始帧级断言：直接看应答首字节
    let fetch = qrelay::protocol::binfmt::build_fetch("cp-t", 0, 0, 65536, "cg", "cc", 0);
    let raw = send_raw_bytes(&mut stream, &fetch).await;
    assert_eq!(raw[0], 0x0F, "协商连接的满窗口 FETCH 应答应为 0x0F 压缩帧");
    match qrelay::protocol::binfmt::parse_server(&raw).unwrap() {
        ServerMessage::FetchResponse {
            messages,
            next_offset,
            ..
        } => {
            assert_eq!((messages.len(), next_offset as i64), (24, 24));
            assert_eq!(messages[0].value.get().as_bytes(), values[0].as_slice());
            assert_eq!(messages[23].value.get().as_bytes(), values[23].as_slice());
        }
        other => panic!("expected FetchResponse, got {:?}", other),
    }

    // ---- 连接 B：未协商（老客户端）读同一批数据 → 0x06 未压缩 ----
    // 独立消费组：同组第二个 CONNECT 会 steal-half 重分配，把分区所有权
    // 抢走（1010 走 JSON 错误应答）
    let mut legacy = TcpStream::connect(&server.addr).await.unwrap();
    let resp = send_request(
        &mut legacy,
        ClientMessage::Connect {
            topic: "cp-t".into(),
            group: "cg-legacy".into(),
            client_id: "lc".into(),
        },
    )
    .await;
    assert!(matches!(resp, ServerMessage::ConnectOk { .. }));
    let fetch = qrelay::protocol::binfmt::build_fetch("cp-t", 0, 0, 65536, "cg-legacy", "lc", 0);
    let raw = send_raw_bytes(&mut legacy, &fetch).await;
    assert_eq!(raw[0], 0x06, "未协商连接应收 0x06 未压缩帧");
    match qrelay::protocol::binfmt::parse_server(&raw).unwrap() {
        ServerMessage::FetchResponse { messages, .. } => assert_eq!(messages.len(), 24),
        other => panic!("expected FetchResponse, got {:?}", other),
    }

    // 小窗口 FETCH（max_bytes 压到记录块不足阈值）→ 即便协商了也回 0x06
    let fetch = qrelay::protocol::binfmt::build_fetch("cp-t", 0, 0, 64, "cg", "cc", 0);
    let raw = send_raw_bytes(&mut stream, &fetch).await;
    assert_eq!(raw[0], 0x06, "不足阈值的应答应回退 0x06");

    // 不认识的算法 → 1007（连接保持，可再发合法协商）
    let resp = send_request(
        &mut stream,
        ClientMessage::Compression {
            codecs: vec!["brotli".into()],
        },
    )
    .await;
    expect_error(resp, qrelay::error::ErrorCode::PROTOCOL_ERROR.0);
    // 重复协商成功幂等
    let resp = send_request(
        &mut stream,
        ClientMessage::Compression {
            codecs: vec!["lz4".into()],
        },
    )
    .await;
    assert!(matches!(resp, ServerMessage::CompressionOk { .. }));
}

/// send_raw 的帧级变体：返回原始应答字节（不解析），供首字节断言
async fn send_raw_bytes<S: AsyncReadExt + AsyncWriteExt + Unpin>(
    stream: &mut S,
    payload: &[u8],
) -> Vec<u8> {
    let encoded = encode(payload);
    stream.write_all(&encoded).await.unwrap();
    let mut decoder = Decoder::new();
    let mut buf = vec![0u8; 65536];
    loop {
        let n = stream.read(&mut buf).await.unwrap();
        assert!(n > 0, "连接已断开");
        decoder.push(&buf[..n]);
        if let Some(msg_data) = decoder.decode().unwrap() {
            return msg_data.to_vec();
        }
    }
}

// ==================== v0.6：认证 / 长轮询 / TLS（真 socket） ====================

/// 认证全链路：未认证 1012（连接保持可补发 AUTH）→ 错 token 1013 →
/// 认证成功 → 规则内放行 → 规则外 1014 → auth 禁用的服务器发 AUTH 得明确报错
#[tokio::test]
async fn tcp_auth_flow() {
    // 随机端口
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
        auth: qrelay::config::AuthConfig {
            enabled: true,
            tokens: vec![
                qrelay::config::TokenConfig {
                    token: "producer-token".into(),
                    principal: "cdc-producer".into(),
                    allow: vec!["write:topic:*".into()],
                },
                qrelay::config::TokenConfig {
                    token: "consumer-token".into(),
                    principal: "flink".into(),
                    allow: vec![
                        "read:topic:*".into(),
                        "read:group:*".into(),
                        "write:group:*".into(),
                    ],
                },
            ],
        },
        metrics: None,
        replication: None,
        dr: Default::default(),
        quotas: None,
    };
    let server = start_test_server_with(config, dir).await;

    // 未认证 produce → 1012
    let mut stream = TcpStream::connect(&server.addr).await.unwrap();
    let resp = send_request(
        &mut stream,
        ClientMessage::Produce {
            acks: 1,
            topic: "auth-t".into(),
            partition: 0,
            key: None,
            value: qrelay::protocol::raw_json(&serde_json::json!({})),
        },
    )
    .await;
    expect_error(resp, 1012);

    // 错 token → 1013
    let resp = send_request(
        &mut stream,
        ClientMessage::Auth {
            token: "nope".into(),
        },
    )
    .await;
    expect_error(resp, 1013);

    // 正确 token → AuthOk（同一连接补发 AUTH 即可，连接保持语义）
    let resp = send_request(
        &mut stream,
        ClientMessage::Auth {
            token: "producer-token".into(),
        },
    )
    .await;
    assert!(matches!(resp, ServerMessage::AuthOk { ref principal } if principal == "cdc-producer"));

    // 规则内：producer-token 可写任意 topic
    let resp = send_request(
        &mut stream,
        ClientMessage::Produce {
            acks: 1,
            topic: "auth-t".into(),
            partition: 0,
            key: None,
            value: qrelay::protocol::raw_json(&serde_json::json!({"i": 1})),
        },
    )
    .await;
    assert!(matches!(resp, ServerMessage::ProduceAck { ref status, .. } if *status == Status::Ok));

    // 规则外：producer-token 无 read:group → FETCH 1014
    let resp = send_request(
        &mut stream,
        ClientMessage::Connect {
            topic: "auth-t".into(),
            group: "g".into(),
            client_id: "c".into(),
        },
    )
    .await;
    expect_error(resp, 1014);

    // 消费 token：读链路全通
    let mut consumer = TcpStream::connect(&server.addr).await.unwrap();
    let resp = send_request(
        &mut consumer,
        ClientMessage::Auth {
            token: "consumer-token".into(),
        },
    )
    .await;
    assert!(matches!(resp, ServerMessage::AuthOk { .. }));
    let resp = send_request(
        &mut consumer,
        ClientMessage::Connect {
            topic: "auth-t".into(),
            group: "g".into(),
            client_id: "c".into(),
        },
    )
    .await;
    assert!(matches!(resp, ServerMessage::ConnectOk { .. }));
    let resp = send_request(
        &mut consumer,
        ClientMessage::Fetch {
            topic: "auth-t".into(),
            partition: 0,
            offset: 0,
            max_bytes: 65536,
            group: "g".into(),
            client_id: "c".into(),
            wait_ms: 0,
        },
    )
    .await;
    match resp {
        ServerMessage::FetchResponse { messages, .. } => assert_eq!(messages.len(), 1),
        other => panic!("expected FetchResponse, got {:?}", other),
    }
    // consumer-token 无 write:topic → produce 1014
    let resp = send_request(
        &mut consumer,
        ClientMessage::Produce {
            acks: 1,
            topic: "auth-t".into(),
            partition: 0,
            key: None,
            value: qrelay::protocol::raw_json(&serde_json::json!({})),
        },
    )
    .await;
    expect_error(resp, 1014);

    // auth 禁用的默认服务器：发 AUTH 得到明确报错（1007），其余行为不变
    let plain = start_test_server().await;
    let mut s2 = TcpStream::connect(&plain.addr).await.unwrap();
    let resp = send_request(
        &mut s2,
        ClientMessage::Auth {
            token: "any".into(),
        },
    )
    .await;
    expect_error(resp, 1007);
}

/// 长轮询 FETCH：无数据时挂起至 wait_ms 超时空返回；挂起期间写入立即唤醒
#[tokio::test]
async fn tcp_fetch_long_poll() {
    let server = start_test_server().await;
    let mut stream = TcpStream::connect(&server.addr).await.unwrap();

    send_request(
        &mut stream,
        ClientMessage::CreateTopic {
            topic: "lp-t".into(),
            partitions: 1,
            compact: false,
        },
    )
    .await;
    let resp = send_request(
        &mut stream,
        ClientMessage::Connect {
            topic: "lp-t".into(),
            group: "lpg".into(),
            client_id: "lpc".into(),
        },
    )
    .await;
    assert!(matches!(resp, ServerMessage::ConnectOk { .. }));

    // 后台 250ms 后经另一条连接写入
    let addr = server.addr.clone();
    let producer = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(250)).await;
        let mut p = TcpStream::connect(&addr).await.unwrap();
        send_request(
            &mut p,
            ClientMessage::Produce {
                acks: 1,
                topic: "lp-t".into(),
                partition: 0,
                key: None,
                value: qrelay::protocol::raw_json(&serde_json::json!({"wake": true})),
            },
        )
        .await;
    });

    // 挂起的 FETCH：应在写入后立即唤醒（~250ms），远小于 wait_ms=5s
    let t0 = std::time::Instant::now();
    let resp = send_request(
        &mut stream,
        ClientMessage::Fetch {
            topic: "lp-t".into(),
            partition: 0,
            offset: 0,
            max_bytes: 65536,
            group: "lpg".into(),
            client_id: "lpc".into(),
            wait_ms: 5000,
        },
    )
    .await;
    let elapsed = t0.elapsed();
    producer.await.unwrap();
    match resp {
        ServerMessage::FetchResponse {
            messages,
            next_offset,
            ..
        } => {
            assert_eq!(messages.len(), 1);
            assert_eq!(next_offset, 1);
        }
        other => panic!("expected FetchResponse, got {:?}", other),
    }
    assert!(elapsed >= Duration::from_millis(200), "不应在写入前返回");
    assert!(
        elapsed < Duration::from_millis(2000),
        "应被唤醒而非等满超时"
    );

    // 超时路径：offset 已到尾部，wait_ms=150 → 空返回且耗时不小于 ~140ms
    let t0 = std::time::Instant::now();
    let resp = send_request(
        &mut stream,
        ClientMessage::Fetch {
            topic: "lp-t".into(),
            partition: 0,
            offset: 1,
            max_bytes: 65536,
            group: "lpg".into(),
            client_id: "lpc".into(),
            wait_ms: 150,
        },
    )
    .await;
    let elapsed = t0.elapsed();
    match resp {
        ServerMessage::FetchResponse {
            messages,
            next_offset,
            ..
        } => {
            assert!(messages.is_empty());
            assert_eq!(next_offset, 1);
        }
        other => panic!("expected empty FetchResponse, got {:?}", other),
    }
    assert!(elapsed >= Duration::from_millis(130), "应等待至超时");
}

/// TLS 双监听：明文端口行为不变，TLS 端口完整 produce→fetch（自签证书 + 客户端校验）
#[tokio::test]
async fn tcp_tls_roundtrip() {
    // 自签证书（SAN 含 127.0.0.1，客户端以根证书方式信任它）
    let cert = rcgen::generate_simple_self_signed(vec!["127.0.0.1".to_string()]).unwrap();
    let cert_pem = cert.cert.pem();
    let key_pem = cert.key_pair.serialize_pem();
    let dir = tempfile::tempdir().unwrap();
    let cert_path = dir.path().join("test-cert.pem");
    let key_path = dir.path().join("test-key.pem");
    std::fs::write(&cert_path, &cert_pem).unwrap();
    std::fs::write(&key_path, &key_pem).unwrap();

    let port = {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        l.local_addr().unwrap().port()
    };
    let tls_port = {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        l.local_addr().unwrap().port()
    };

    let config = Config {
        server: ServerConfig {
            bind_address: format!("127.0.0.1:{}", port),
            max_connections: 0,
            max_request_bytes: 64 * 1024 * 1024,
            tls: Some(qrelay::config::TlsConfig {
                bind_address: format!("127.0.0.1:{}", tls_port),
                cert_file: cert_path.to_string_lossy().to_string(),
                key_file: key_path.to_string_lossy().to_string(),
            }),
        },
        storage: StorageConfig {
            data_dir: dir.path().to_str().unwrap().to_string(),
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
        auth: qrelay::config::AuthConfig::default(),
        metrics: None,
        replication: None,
        dr: Default::default(),
        quotas: None,
    };
    let server = start_test_server_with(config, dir).await;

    // 客户端 TLS 配置：信任自签证书（作为根证书），ServerName 用 IP
    let mut roots = rustls::RootCertStore::empty();
    let cert_der = rustls_pemfile::certs(&mut cert_pem.as_bytes())
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    for c in cert_der {
        roots.add(c).unwrap();
    }
    let tls_client_config = rustls::ClientConfig::builder()
        .with_root_certificates(roots)
        .with_no_client_auth();
    let connector = tokio_rustls::TlsConnector::from(std::sync::Arc::new(tls_client_config));

    // TLS 端口：握手 + 完整链路
    let tcp = TcpStream::connect(format!("127.0.0.1:{}", tls_port))
        .await
        .unwrap();
    let server_name =
        rustls::pki_types::ServerName::try_from(std::net::IpAddr::from([127, 0, 0, 1]))
            .unwrap()
            .to_owned();
    let mut tls_stream = connector.connect(server_name, tcp).await.unwrap();

    let resp = send_request(
        &mut tls_stream,
        ClientMessage::CreateTopic {
            topic: "tls-t".into(),
            partitions: 1,
            compact: false,
        },
    )
    .await;
    assert!(
        matches!(resp, ServerMessage::CreateTopicAck { ref status, .. } if *status == Status::Ok)
    );

    let resp = send_request(
        &mut tls_stream,
        ClientMessage::Produce {
            acks: 1,
            topic: "tls-t".into(),
            partition: 0,
            key: Some("k".into()),
            value: qrelay::protocol::raw_json(&serde_json::json!({"tls": true})),
        },
    )
    .await;
    assert!(matches!(resp, ServerMessage::ProduceAck { ref status, .. } if *status == Status::Ok));

    let resp = send_request(
        &mut tls_stream,
        ClientMessage::Connect {
            topic: "tls-t".into(),
            group: "tg".into(),
            client_id: "tc".into(),
        },
    )
    .await;
    assert!(matches!(resp, ServerMessage::ConnectOk { .. }));

    let resp = send_request(
        &mut tls_stream,
        ClientMessage::Fetch {
            topic: "tls-t".into(),
            partition: 0,
            offset: 0,
            max_bytes: 65536,
            group: "tg".into(),
            client_id: "tc".into(),
            wait_ms: 0,
        },
    )
    .await;
    match resp {
        ServerMessage::FetchResponse {
            messages,
            next_offset,
            ..
        } => {
            assert_eq!(messages.len(), 1);
            assert_eq!(messages[0].value.get(), r#"{"tls":true}"#);
            assert_eq!(next_offset, 1);
        }
        other => panic!("expected FetchResponse, got {:?}", other),
    }

    // 明文端口行为不变：仍可明文访问同一实例
    let mut plain = TcpStream::connect(&server.addr).await.unwrap();
    let resp = send_request(
        &mut plain,
        ClientMessage::Connect {
            topic: "tls-t".into(),
            group: "tg2".into(),
            client_id: "tc2".into(),
        },
    )
    .await;
    assert!(matches!(resp, ServerMessage::ConnectOk { .. }));
}

// ==================== v0.6.1 metrics exposition ====================

/// 起一个带 metrics exposition 的完整服务器：数据面照常 spawn，
/// 指标面照 Runtime::run 的方式 bind + serve（与生产同一条代码路径）。
async fn start_server_with_metrics() -> (TestServer, String, tokio::sync::watch::Sender<()>) {
    let port = {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        l.local_addr().unwrap().port()
    };
    // metrics 端口：先 bind 再取地址（不是 bind:0 → drop → 拿端口后重 bind）：
    // 临时端口在 drop 后可能被系统分给别人，重 bind 偶发 AddrInUse（Windows 实测 flaky）
    let metrics_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let metrics_addr = metrics_listener.local_addr().unwrap().to_string();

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
        auth: qrelay::config::AuthConfig::default(),
        metrics: Some(qrelay::config::MetricsConfig {
            bind_address: metrics_addr.clone(),
        }),
        replication: None,
        dr: Default::default(),
        quotas: None,
    };

    let addr = config.server.bind_address.clone();
    let handler = MessageHandler::new(&config).unwrap();
    let ctx = handler.metrics_context();
    let (_shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(());
    tokio::spawn(async move {
        let _ = qrelay::metrics::serve(metrics_listener, ctx, shutdown_rx).await;
    });

    let server = std::sync::Arc::new(TcpServer::new(config.server.clone()).unwrap());
    tokio::spawn({
        let server = std::sync::Arc::clone(&server);
        async move {
            if let Err(e) = server.start(handler).await {
                eprintln!("[集成测试] 服务器错误: {}", e);
            }
        }
    });
    for _ in 0..50 {
        if tokio::net::TcpStream::connect(&addr).await.is_ok() {
            return (
                TestServer {
                    addr,
                    handle: server,
                    _dir: dir,
                },
                metrics_addr,
                _shutdown_tx,
            );
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("带 metrics 的测试服务器未能就绪");
}

/// 发一条原始 HTTP 请求并读到对端关闭，返回完整响应文本
async fn http_raw(metrics_addr: &str, request: &str) -> String {
    let mut stream = tokio::net::TcpStream::connect(metrics_addr).await.unwrap();
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut out = Vec::new();
    let mut buf = vec![0u8; 16384];
    loop {
        match stream.read(&mut buf).await {
            Ok(0) => break,
            Ok(n) => out.extend_from_slice(&buf[..n]),
            // Windows：服务端 shutdown+drop 常以 RST 收尾（响应体已完整送达）
            Err(e)
                if e.kind() == std::io::ErrorKind::ConnectionReset
                    || e.kind() == std::io::ErrorKind::ConnectionAborted =>
            {
                break;
            }
            Err(e) => panic!("读取 HTTP 响应失败: {}", e),
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

#[tokio::test]
async fn tcp_metrics_exposition() {
    let (server, metrics_addr, _shutdown_tx) = start_server_with_metrics().await;
    let get = "GET /metrics HTTP/1.1\r\nHost: scrape\r\nConnection: close\r\n\r\n";

    // 1) 空库抓取：状态行 + Content-Type + 核心序列齐全
    let body = http_raw(&metrics_addr, get).await;
    assert!(
        body.starts_with("HTTP/1.1 200 OK\r\n"),
        "状态行异常: {}",
        &body[..60.min(body.len())]
    );
    assert!(body.contains("Content-Type: text/plain; version=0.0.4"));
    for series in [
        "qrelay_build_info{version=\"",
        "qrelay_uptime_seconds ",
        "qrelay_connections_accepted_total ",
        "qrelay_active_connections ",
        "qrelay_requests_total{type=\"fetch\"} ",
        "qrelay_errors_total{code=\"1001\",name=\"TOPIC_NOT_FOUND\"} ",
        "qrelay_metrics_scrapes_total ",
        "qrelay_disk_watermark_percent ",
    ] {
        assert!(body.contains(series), "缺少序列: {}", series);
    }

    // 2) 走数据面：建题 → 生产 3 条 → 消费 → 提交（计数在响应返回前已同步更新）
    let mut stream = TcpStream::connect(&server.addr).await.unwrap();
    let _ = stream.set_nodelay(true);
    let resp = send_request(
        &mut stream,
        ClientMessage::CreateTopic {
            topic: "metrics-t".into(),
            partitions: 1,
            compact: false,
        },
    )
    .await;
    assert!(matches!(resp, ServerMessage::CreateTopicAck { .. }));
    for i in 0..3 {
        let resp = send_request(
            &mut stream,
            ClientMessage::Produce {
                acks: 1,
                topic: "metrics-t".into(),
                partition: 0,
                key: Some("k".into()),
                value: qrelay::protocol::raw_json(&serde_json::json!({ "i": i })),
            },
        )
        .await;
        assert!(matches!(resp, ServerMessage::ProduceAck { .. }));
    }
    let resp = send_request(
        &mut stream,
        ClientMessage::Connect {
            topic: "metrics-t".into(),
            group: "metrics-cg".into(),
            client_id: "mc".into(),
        },
    )
    .await;
    assert!(matches!(resp, ServerMessage::ConnectOk { .. }));
    let resp = send_request(
        &mut stream,
        ClientMessage::Fetch {
            topic: "metrics-t".into(),
            partition: 0,
            offset: 0,
            max_bytes: 65536,
            group: "metrics-cg".into(),
            client_id: "mc".into(),
            wait_ms: 0,
        },
    )
    .await;
    match resp {
        ServerMessage::FetchResponse {
            messages,
            next_offset,
            ..
        } => {
            assert_eq!(messages.len(), 3);
            assert_eq!(next_offset, 3);
        }
        other => panic!("expected FetchResponse, got {:?}", other),
    }
    let resp = send_request(
        &mut stream,
        ClientMessage::Commit {
            topic: "metrics-t".into(),
            partition: 0,
            group: "metrics-cg".into(),
            client_id: "mc".into(),
            offset: 3,
        },
    )
    .await;
    assert!(matches!(resp, ServerMessage::CommitAck { .. }));

    let body = http_raw(&metrics_addr, get).await;
    assert!(
        body.contains("qrelay_messages_produced_total{topic=\"metrics-t\",partition=\"0\"} 3\n"),
        "produced 计数错误:\n{}",
        body
    );
    assert!(
        body.contains("qrelay_messages_fetched_total{topic=\"metrics-t\",partition=\"0\"} 3\n"),
        "fetched 计数错误:\n{}",
        body
    );
    assert!(
        body.contains("qrelay_partition_latest_offset{topic=\"metrics-t\",partition=\"0\"} 2\n"),
        "latest offset 错误:\n{}",
        body
    );
    assert!(
        body.contains(
            "qrelay_committed_offset{topic=\"metrics-t\",group=\"metrics-cg\",partition=\"0\"} 3\n"
        ),
        "committed offset 错误:\n{}",
        body
    );
    assert!(
        body.contains(
            "qrelay_consumer_lag{topic=\"metrics-t\",group=\"metrics-cg\",partition=\"0\"} 0\n"
        ),
        "lag 应为 0:\n{}",
        body
    );
    assert!(
        body.contains("qrelay_requests_total{type=\"produce\"} 3\n"),
        "produce 请求计数错误:\n{}",
        body
    );
    assert!(
        body.contains("qrelay_bytes_produced_total{topic=\"metrics-t\",partition=\"0\"} "),
        "bytes_produced 序列缺失"
    );
    drop(stream);

    // 3) 抓取计数自增
    let body3 = http_raw(&metrics_addr, get).await;
    let n = body3
        .lines()
        .find(|l| l.starts_with("qrelay_metrics_scrapes_total "))
        .unwrap();
    assert_eq!(n, "qrelay_metrics_scrapes_total 3", "抓取计数未自增: {}", n);

    // 4) 非 /metrics → 404；非 GET → 405（Connection: close 单次短连接语义）
    let resp404 = http_raw(&metrics_addr, "GET /other HTTP/1.1\r\nHost: x\r\n\r\n").await;
    assert!(
        resp404.starts_with("HTTP/1.1 404 "),
        "404 行为异常: {}",
        &resp404[..40.min(resp404.len())]
    );
    let resp405 = http_raw(&metrics_addr, "POST /metrics HTTP/1.1\r\nHost: x\r\n\r\n").await;
    assert!(
        resp405.starts_with("HTTP/1.1 405 "),
        "405 行为异常: {}",
        &resp405[..40.min(resp405.len())]
    );
}

// ==================== v0.6.2 acks 分级 ====================

/// acks=2（durable，fsync 后应答）全链路：JSON 单条/批量 + 二进制 0x07/0x08 帧；
/// 非法 acks 值 → 1007；acks=1 行为不变（回归）
#[tokio::test]
async fn tcp_acks_durable_and_validation() {
    let server = start_test_server().await;
    let mut stream = TcpStream::connect(&server.addr).await.unwrap();
    let _ = stream.set_nodelay(true);

    let resp = send_request(
        &mut stream,
        ClientMessage::CreateTopic {
            topic: "acks-t".into(),
            partitions: 2,
            compact: false,
        },
    )
    .await;
    assert!(matches!(resp, ServerMessage::CreateTopicAck { .. }));

    // 1) JSON 单条 acks=2 → 正常 ack（fsync 完成后）
    let resp = send_request(
        &mut stream,
        ClientMessage::Produce {
            topic: "acks-t".into(),
            partition: 0,
            key: Some("k".into()),
            value: qrelay::protocol::raw_json(&serde_json::json!({"d": 1})),
            acks: 2,
        },
    )
    .await;
    assert!(
        matches!(resp, ServerMessage::ProduceAck { ref status, offset: 0, .. } if *status == Status::Ok)
    );

    // 2) JSON 批量 acks=2 → offsets 连续
    let resp = send_request(
        &mut stream,
        ClientMessage::ProduceBatch {
            topic: "acks-t".into(),
            partition: 0,
            messages: vec![
                qrelay::protocol::BatchMessage {
                    key: None,
                    value: qrelay::protocol::raw_json(&serde_json::json!({"d": 2})),
                },
                qrelay::protocol::BatchMessage {
                    key: None,
                    value: qrelay::protocol::raw_json(&serde_json::json!({"d": 3})),
                },
            ],
            acks: 2,
        },
    )
    .await;
    assert!(
        matches!(resp, ServerMessage::ProduceBatchAck { ref offsets, ref status, .. }
        if *offsets == vec![1, 2] && *status == Status::Ok)
    );

    // 3) 二进制 durable 单条（0x07 帧，布局同 0x01）
    let payload =
        qrelay::protocol::binfmt::build_produce_with_acks("acks-t", 1, None, br#"{"bin":1}"#, 2);
    assert_eq!(payload[0], 0x07);
    match send_raw(&mut stream, &payload).await {
        ServerMessage::ProduceAck { offset, status, .. } => {
            assert_eq!(offset, 0);
            assert!(matches!(status, Status::Ok));
        }
        other => panic!("expected ProduceAck, got {:?}", other),
    }

    // 4) 二进制 durable 批量（0x08 帧）
    let values: Vec<Vec<u8>> = vec![br#"{"bin":2}"#.to_vec(), br#"{"bin":3}"#.to_vec()];
    let payload =
        qrelay::protocol::binfmt::build_produce_batch_with_acks("acks-t", 1, None, &values, 2);
    assert_eq!(payload[0], 0x08);
    match send_raw(&mut stream, &payload).await {
        ServerMessage::ProduceBatchAck {
            offsets, status, ..
        } => {
            assert_eq!(offsets, vec![1, 2]);
            assert!(matches!(status, Status::Ok));
        }
        other => panic!("expected ProduceBatchAck, got {:?}", other),
    }

    // 5) 非法 acks（0 / 3）→ 1007
    for bad in [0u8, 3u8] {
        let resp = send_request(
            &mut stream,
            ClientMessage::Produce {
                topic: "acks-t".into(),
                partition: 0,
                key: None,
                value: qrelay::protocol::raw_json(&serde_json::json!({"x": 1})),
                acks: bad,
            },
        )
        .await;
        expect_error(resp, 1007);
    }

    // 6) durable 写入的数据正常读回（fsync 不改变可见性语义）
    let resp = send_request(
        &mut stream,
        ClientMessage::Connect {
            topic: "acks-t".into(),
            group: "acks-cg".into(),
            client_id: "ac".into(),
        },
    )
    .await;
    assert!(matches!(resp, ServerMessage::ConnectOk { .. }));
    for (partition, expect_len) in [(0i32, 3usize), (1, 3)] {
        let resp = send_request(
            &mut stream,
            ClientMessage::Fetch {
                topic: "acks-t".into(),
                partition,
                offset: 0,
                max_bytes: 65536,
                group: "acks-cg".into(),
                client_id: "ac".into(),
                wait_ms: 0,
            },
        )
        .await;
        match resp {
            ServerMessage::FetchResponse { messages, .. } => assert_eq!(messages.len(), expect_len),
            other => panic!("expected FetchResponse, got {:?}", other),
        }
    }
}

/// DLQ（v0.6.3）真 socket 全链路：服务端搬运、信封内容、错误分支
#[tokio::test]
async fn tcp_dlq_flow() {
    let server = start_test_server().await;
    let mut stream = TcpStream::connect(&server.addr).await.unwrap();
    let _ = stream.set_nodelay(true);

    let resp = send_request(
        &mut stream,
        ClientMessage::CreateTopic {
            topic: "dlq-t".into(),
            partitions: 2,
            compact: false,
        },
    )
    .await;
    assert!(matches!(resp, ServerMessage::CreateTopicAck { .. }));

    // 三条消息到 p1
    for i in 0..3 {
        let resp = send_request(
            &mut stream,
            ClientMessage::Produce {
                acks: 1,
                topic: "dlq-t".into(),
                partition: 1,
                key: Some(format!("k{}", i)),
                value: qrelay::protocol::raw_json(&serde_json::json!({ "i": i })),
            },
        )
        .await;
        assert!(matches!(resp, ServerMessage::ProduceAck { .. }));
    }

    // DLQ offset 1 → 死信 topic 自动创建，同分区号，offset 0
    let resp = send_request(
        &mut stream,
        ClientMessage::Dlq {
            topic: "dlq-t".into(),
            partition: 1,
            offset: 1,
            group: "dlq-cg".into(),
            reason: "poison pill".into(),
            retry_count: 3,
            acks: 1,
        },
    )
    .await;
    match resp {
        ServerMessage::DlqAck {
            dlq_topic,
            partition,
            offset,
            status,
        } => {
            assert_eq!(dlq_topic, "dlq-t.dlq");
            assert_eq!(partition, 1);
            assert_eq!(offset, 0);
            assert_eq!(status, Status::Ok);
        }
        other => panic!("expected DlqAck, got {:?}", other),
    }

    // 从死信 topic 读回信封验证
    let resp = send_request(
        &mut stream,
        ClientMessage::Connect {
            topic: "dlq-t.dlq".into(),
            group: "dlq-cg".into(),
            client_id: "dc".into(),
        },
    )
    .await;
    assert!(matches!(resp, ServerMessage::ConnectOk { .. }));
    let resp = send_request(
        &mut stream,
        ClientMessage::Fetch {
            topic: "dlq-t.dlq".into(),
            partition: 1,
            offset: 0,
            max_bytes: 65536,
            group: "dlq-cg".into(),
            client_id: "dc".into(),
            wait_ms: 0,
        },
    )
    .await;
    match resp {
        ServerMessage::FetchResponse { messages, .. } => {
            assert_eq!(messages.len(), 1);
            assert_eq!(messages[0].key.as_deref(), Some("k1"));
            let env: serde_json::Value = serde_json::from_str(messages[0].value.get()).unwrap();
            assert_eq!(env["original_topic"], "dlq-t");
            assert_eq!(env["original_partition"], 1);
            assert_eq!(env["original_offset"], 1);
            assert_eq!(env["group"], "dlq-cg");
            assert_eq!(env["retry_count"], 3);
            assert_eq!(env["reason"], "poison pill");
            assert_eq!(env["value"]["i"], 1);
        }
        other => panic!("expected FetchResponse, got {:?}", other),
    }

    // 错误分支：offset 未写入 → 1003；topic 不存在 → 1001；非法 acks → 1007
    let resp = send_request(
        &mut stream,
        ClientMessage::Dlq {
            topic: "dlq-t".into(),
            partition: 1,
            offset: 99,
            group: "g".into(),
            reason: String::new(),
            retry_count: 0,
            acks: 1,
        },
    )
    .await;
    expect_error(resp, 1003);
    let resp = send_request(
        &mut stream,
        ClientMessage::Dlq {
            topic: "no-such".into(),
            partition: 0,
            offset: 0,
            group: "g".into(),
            reason: String::new(),
            retry_count: 0,
            acks: 1,
        },
    )
    .await;
    expect_error(resp, 1001);
    let resp = send_request(
        &mut stream,
        ClientMessage::Dlq {
            topic: "dlq-t".into(),
            partition: 1,
            offset: 0,
            group: "g".into(),
            reason: String::new(),
            retry_count: 0,
            acks: 5,
        },
    )
    .await;
    expect_error(resp, 1007);
}

/// DLQ 的 ACL 资源名是派生名 `{topic}.dlq`（v0.6.3）：
/// 精确规则 `write:topic:orders` 不覆盖 `orders.dlq` → 1014；
/// 前缀规则 `write:topic:billing*` 同时覆盖原 topic 与死信 topic → 通过。
/// （produce 与死信 topic 自动创建都不需要 admin——与生产路径自动建 topic
/// 的既有行为一致，权限锚点在写入目标名。）
#[tokio::test]
async fn tcp_dlq_acl_derived_name() {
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
        auth: qrelay::config::AuthConfig {
            enabled: true,
            tokens: vec![
                qrelay::config::TokenConfig {
                    token: "exact".into(),
                    principal: "exact-writer".into(),
                    allow: vec!["write:topic:orders".into()],
                },
                qrelay::config::TokenConfig {
                    token: "prefix".into(),
                    principal: "prefix-writer".into(),
                    allow: vec!["write:topic:billing*".into()],
                },
            ],
        },
        metrics: None,
        replication: None,
        dr: Default::default(),
        quotas: None,
    };
    let server = start_test_server_with(config, dir).await;

    // 前缀 token：写 billing 通、DLQ billing → billing.dlq 命中前缀 → 通过
    let mut s = TcpStream::connect(&server.addr).await.unwrap();
    let resp = send_request(
        &mut s,
        ClientMessage::Auth {
            token: "prefix".into(),
        },
    )
    .await;
    assert!(matches!(resp, ServerMessage::AuthOk { .. }));
    for i in 0..2 {
        let resp = send_request(
            &mut s,
            ClientMessage::Produce {
                acks: 1,
                topic: "billing".into(),
                partition: 0,
                key: None,
                value: qrelay::protocol::raw_json(&serde_json::json!({ "i": i })),
            },
        )
        .await;
        assert!(matches!(resp, ServerMessage::ProduceAck { .. }));
    }
    let resp = send_request(
        &mut s,
        ClientMessage::Dlq {
            topic: "billing".into(),
            partition: 0,
            offset: 0,
            group: "g".into(),
            reason: "bad".into(),
            retry_count: 1,
            acks: 1,
        },
    )
    .await;
    assert!(
        matches!(resp, ServerMessage::DlqAck { ref dlq_topic, ref status, .. }
        if dlq_topic == "billing.dlq" && *status == Status::Ok)
    );

    // 精确 token：写 orders 通；DLQ orders → 对 orders.dlq 无权限 → 1014
    let mut e = TcpStream::connect(&server.addr).await.unwrap();
    let resp = send_request(
        &mut e,
        ClientMessage::Auth {
            token: "exact".into(),
        },
    )
    .await;
    assert!(matches!(resp, ServerMessage::AuthOk { .. }));
    let resp = send_request(
        &mut e,
        ClientMessage::Produce {
            acks: 1,
            topic: "orders".into(),
            partition: 0,
            key: None,
            value: qrelay::protocol::raw_json(&serde_json::json!({ "i": 1 })),
        },
    )
    .await;
    assert!(matches!(resp, ServerMessage::ProduceAck { .. }));
    let resp = send_request(
        &mut e,
        ClientMessage::Dlq {
            topic: "orders".into(),
            partition: 0,
            offset: 0,
            group: "g".into(),
            reason: String::new(),
            retry_count: 0,
            acks: 1,
        },
    )
    .await;
    expect_error(resp, 1014);
}

// ==================== v0.7.0 灾备复制 ====================

use qrelay::config::ReplicationConfig;
use qrelay::metrics::Metrics;
use qrelay::replication::{Replicator, REPL_GROUP};
use qrelay::storage::{LogStore, OffsetStore};

/// standby 测试节点：完整 TcpServer（可被消费者 FETCH，写路径 1016 只读）+
/// 内置复制任务。保留 Arc 组件以支持"停复制 → 重启复制"的重连续传场景。
struct StandbyNode {
    addr: String,
    _server: std::sync::Arc<TcpServer>,
    log_store: std::sync::Arc<LogStore>,
    offset_store: std::sync::Arc<tokio::sync::Mutex<OffsetStore>>,
    metrics: std::sync::Arc<Metrics>,
    /// v0.9：集群状态（测试可手动 promote 模拟提升）
    cluster: std::sync::Arc<qrelay::cluster::ClusterState>,
    primary_addr: String,
    token: Option<String>,
    /// v0.9：failover 参数（start_replication 重建任务时保持一致）
    failover: qrelay::config::FailoverMode,
    failover_timeout_secs: u64,
    failover_max_lag_msgs: u64,
    shutdown_txs: Vec<tokio::sync::watch::Sender<()>>,
    _dir: tempfile::TempDir,
}

impl StandbyNode {
    /// 起 standby（server + 首个复制任务）；primary_addr/token 为复制配置。
    /// config 带 replication 段 → handler 角色 = standby（写路径 1016），
    /// 复制任务由本测试直接拉起（不经 Runtime::run，节奏更快）
    async fn start(primary_addr: &str, token: Option<String>) -> StandbyNode {
        Self::start_with_failover(
            primary_addr,
            token,
            qrelay::config::FailoverMode::Manual,
            30,
            0,
        )
        .await
    }

    /// v0.9：带 failover 参数起 standby（自动仲裁测试用）
    async fn start_with_failover(
        primary_addr: &str,
        token: Option<String>,
        failover: qrelay::config::FailoverMode,
        failover_timeout_secs: u64,
        failover_max_lag_msgs: u64,
    ) -> StandbyNode {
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
            auth: qrelay::config::AuthConfig::default(),
            metrics: None,
            // replication 段决定 handler 角色 = standby（写闸关闭）；任务本身
            // 由 start_replication 拉起（不经 Runtime::run）
            replication: Some(ReplicationConfig {
                primary_address: primary_addr.to_string(),
                token: token.clone(),
                cluster_id: "default".to_string(),
                poll_interval_ms: 20,
                discover_interval_ms: 100,
                offsets_interval_ms: 200,
                fetch_max_bytes: 1024 * 1024,
                failover,
                failover_timeout_secs,
                failover_max_lag_msgs,
            }),
            dr: Default::default(),
            quotas: None,
        };

        let addr = config.server.bind_address.clone();
        let handler = MessageHandler::new(&config).unwrap();
        let log_store = handler.log_store();
        let offset_store = handler.offset_store();
        let metrics = handler.metrics();
        let cluster = handler.cluster();
        let server = std::sync::Arc::new(TcpServer::new(config.server.clone()).unwrap());
        tokio::spawn({
            let server = std::sync::Arc::clone(&server);
            async move {
                if let Err(e) = server.start(handler).await {
                    eprintln!("[集成测试] standby 服务器错误: {}", e);
                }
            }
        });
        for _ in 0..50 {
            if tokio::net::TcpStream::connect(&addr).await.is_ok() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }

        let mut node = StandbyNode {
            addr,
            _server: server,
            log_store,
            offset_store,
            metrics,
            cluster,
            primary_addr: primary_addr.to_string(),
            token,
            failover,
            failover_timeout_secs,
            failover_max_lag_msgs,
            shutdown_txs: Vec::new(),
            _dir: dir,
        };
        node.start_replication().await;
        node
    }

    /// 拉起复制任务（快节奏：poll 20ms / discover 100ms / offsets 200ms；
    /// failover 参数沿用节点创建时的配置，重连续传场景语义不变）
    async fn start_replication(&mut self) {
        let (tx, rx) = tokio::sync::watch::channel(());
        let repl = Replicator::new(
            ReplicationConfig {
                primary_address: self.primary_addr.clone(),
                token: self.token.clone(),
                cluster_id: "default".to_string(),
                poll_interval_ms: 20,
                discover_interval_ms: 100,
                offsets_interval_ms: 200,
                fetch_max_bytes: 1024 * 1024,
                failover: self.failover,
                failover_timeout_secs: self.failover_timeout_secs,
                failover_max_lag_msgs: self.failover_max_lag_msgs,
            },
            self.log_store.clone(),
            self.offset_store.clone(),
            self.metrics.clone(),
            self.cluster.clone(),
            self.addr.clone(),
        );
        tokio::spawn(repl.run(rx));
        self.shutdown_txs.push(tx);
    }

    /// 停全部复制任务（模拟 standby 复制断链；server 继续服务）
    async fn stop_replication(&mut self) {
        for tx in self.shutdown_txs.drain(..) {
            let _ = tx.send(());
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// 轮询等待条件成立（默认 8s 超时），测试异步复制的最终一致性
async fn wait_until<F, Fut>(cond: F, what: &str)
where
    F: Fn() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    let deadline = std::time::Instant::now() + Duration::from_secs(8);
    loop {
        if cond().await {
            return;
        }
        if std::time::Instant::now() > deadline {
            panic!("等待超时: {}", what);
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// 从指定节点全量 FETCH 一个分区（自动 CONNECT 拿所有权）
async fn fetch_all(
    addr: &str,
    topic: &str,
    partition: i32,
    group: &str,
) -> Vec<qrelay::protocol::Message> {
    let mut s = TcpStream::connect(addr).await.unwrap();
    let resp = send_request(
        &mut s,
        ClientMessage::Connect {
            topic: topic.into(),
            group: group.into(),
            client_id: format!("{}-fetcher", group),
        },
    )
    .await;
    // 轮询等待场景（standby 尚未建题/扩分区）：暂不可连，返回空让 wait_until 重试
    if !matches!(resp, ServerMessage::ConnectOk { .. }) {
        return Vec::new();
    }

    let mut messages = Vec::new();
    let mut offset = 0i64;
    loop {
        let resp = send_request(
            &mut s,
            ClientMessage::Fetch {
                topic: topic.into(),
                partition,
                offset,
                max_bytes: 1024 * 1024,
                group: group.into(),
                client_id: format!("{}-fetcher", group),
                wait_ms: 0,
            },
        )
        .await;
        match resp {
            ServerMessage::FetchResponse {
                messages: batch,
                next_offset,
                ..
            } => {
                if batch.is_empty() {
                    break;
                }
                offset = next_offset;
                messages.extend(batch);
            }
            // 轮询等待场景（如分区扩容未扩散到 standby）：视为暂不可读，
            // 由 wait_until 反复重试；真正故障最终会以等待超时暴露
            ServerMessage::Error { .. } => break,
            other => panic!("FETCH 应答异常: {:?}", other),
        }
    }
    messages
}

#[tokio::test]
async fn tcp_replication_end_to_end() {
    // v0.7.0 核心：发现 → 复制 → 增量 → 位点 clamp → 水位上报 → 断线重连续传
    let primary = start_test_server().await;
    let mut standby = StandbyNode::start(&primary.addr, None).await;

    // 1. 复制已启动后建题（测发现）+ 生产 2 分区各 3 条
    let mut p = TcpStream::connect(&primary.addr).await.unwrap();
    let resp = send_request(
        &mut p,
        ClientMessage::CreateTopic {
            topic: "repl".into(),
            partitions: 2,
            compact: false,
        },
    )
    .await;
    assert!(matches!(resp, ServerMessage::CreateTopicAck { .. }));
    for i in 0..3i64 {
        for part in 0..2i32 {
            let resp = send_request(
                &mut p,
                ClientMessage::Produce {
                    acks: 1,
                    topic: "repl".into(),
                    partition: part,
                    key: Some(format!("k{}", i)),
                    value: qrelay::protocol::raw_json(&serde_json::json!({ "i": i, "p": part })),
                },
            )
            .await;
            assert!(matches!(resp, ServerMessage::ProduceAck { .. }));
        }
    }

    // 2. standby 追平：offset/key/value/timestamp 与 primary 逐条一致（原始 offset 保留）
    wait_until(
        || async { fetch_all(&standby.addr, "repl", 0, "verify").await.len() == 3 },
        "standby 追平分区 0",
    )
    .await;
    let primary_msgs = fetch_all(&primary.addr, "repl", 0, "verify-p").await;
    let standby_msgs = fetch_all(&standby.addr, "repl", 0, "verify").await;
    assert_eq!(primary_msgs.len(), 3);
    assert_eq!(standby_msgs.len(), 3);
    for (pm, sm) in primary_msgs.iter().zip(standby_msgs.iter()) {
        assert_eq!(pm.offset, sm.offset, "原始 offset 必须保留");
        assert_eq!(pm.key, sm.key);
        assert_eq!(pm.value.get(), sm.value.get(), "value 逐字节一致");
        assert_eq!(pm.timestamp, sm.timestamp, "原始 timestamp 必须保留");
    }
    wait_until(
        || async { fetch_all(&standby.addr, "repl", 1, "verify1").await.len() == 3 },
        "standby 追平分区 1",
    )
    .await;

    // 3. 增量：primary 再产 2 条到 p0 → standby 从 3 续传到 5
    for i in 3..5i64 {
        let resp = send_request(
            &mut p,
            ClientMessage::Produce {
                acks: 1,
                topic: "repl".into(),
                partition: 0,
                key: Some(format!("k{}", i)),
                value: qrelay::protocol::raw_json(&serde_json::json!({ "i": i, "p": 0 })),
            },
        )
        .await;
        assert!(matches!(resp, ServerMessage::ProduceAck { .. }));
    }
    wait_until(
        || async { fetch_all(&standby.addr, "repl", 0, "verify").await.len() == 5 },
        "standby 增量续传",
    )
    .await;

    // 4. 组位点 clamp：primary 提交越界位点 100 → standby 只有 5 条 → 本地落 5（绝不跳过）
    let mut c = TcpStream::connect(&primary.addr).await.unwrap();
    let resp = send_request(
        &mut c,
        ClientMessage::Connect {
            topic: "repl".into(),
            group: "app-g".into(),
            client_id: "app-c".into(),
        },
    )
    .await;
    assert!(matches!(resp, ServerMessage::ConnectOk { .. }));
    let resp = send_request(
        &mut c,
        ClientMessage::Commit {
            topic: "repl".into(),
            partition: 0,
            group: "app-g".into(),
            client_id: "app-c".into(),
            offset: 100, // 越界：standby 只有 5 条
        },
    )
    .await;
    assert!(matches!(resp, ServerMessage::CommitAck { .. }));
    wait_until(
        || async {
            let mut s = TcpStream::connect(&standby.addr).await.unwrap();
            matches!(
                send_request(
                    &mut s,
                    ClientMessage::GetGroupOffsets { topic: "repl".into(), group: "app-g".into() },
                )
                .await,
                ServerMessage::GroupOffsets { ref offsets, .. }
                    if offsets.iter().any(|po| po.partition == 0 && po.offset == 5)
            )
        },
        "standby 组位点 clamp 到本地水位",
    )
    .await;

    // 5. 水位上报：primary 侧 __replicator 组 committed = 本地水位 5（主侧免费观测复制 lag）
    wait_until(
        || async {
            let mut s = TcpStream::connect(&primary.addr).await.unwrap();
            matches!(
                send_request(
                    &mut s,
                    ClientMessage::GetGroupOffsets { topic: "repl".into(), group: REPL_GROUP.into() },
                )
                .await,
                ServerMessage::GroupOffsets { ref offsets, .. }
                    if offsets.iter().any(|po| po.partition == 0 && po.offset == 5)
            )
        },
        "primary 侧 __replicator 水位 = 5",
    )
    .await;

    // 6. 断线重连续传：停复制 → primary 产 2 条 → 重启复制 → 追到 7 条，offset 连续无洞无重
    standby.stop_replication().await;
    for i in 5..7i64 {
        let resp = send_request(
            &mut p,
            ClientMessage::Produce {
                acks: 1,
                topic: "repl".into(),
                partition: 0,
                key: Some(format!("k{}", i)),
                value: qrelay::protocol::raw_json(&serde_json::json!({ "i": i, "p": 0 })),
            },
        )
        .await;
        assert!(matches!(resp, ServerMessage::ProduceAck { .. }));
    }
    standby.start_replication().await;
    wait_until(
        || async { fetch_all(&standby.addr, "repl", 0, "verify").await.len() == 7 },
        "重连续传到 7 条",
    )
    .await;
    let msgs = fetch_all(&standby.addr, "repl", 0, "verify").await;
    let offsets: Vec<i64> = msgs.iter().map(|m| m.offset).collect();
    assert_eq!(
        offsets,
        vec![0, 1, 2, 3, 4, 5, 6],
        "断线重连后 offset 连续无洞无重"
    );

    // 复制指标已启用（standby 进程视角）
    assert!(standby.metrics.replication_enabled());
}

#[tokio::test]
async fn tcp_replication_with_auth() {
    // primary 启用认证：复制连接首消息 AUTH → 全链路（LIST/CONNECT/FETCH/COMMIT）过 ACL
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
        auth: qrelay::config::AuthConfig {
            enabled: true,
            tokens: vec![qrelay::config::TokenConfig {
                token: "dr-token".into(),
                principal: "replicator".into(),
                allow: vec!["all:all:*".into()],
            }],
        },
        metrics: None,
        replication: None,
        dr: Default::default(),
        quotas: None,
    };
    let primary = start_test_server_with(config, dir).await;
    let standby = StandbyNode::start(&primary.addr, Some("dr-token".into())).await;

    // 生产侧也要先 AUTH
    let mut p = TcpStream::connect(&primary.addr).await.unwrap();
    let resp = send_request(
        &mut p,
        ClientMessage::Auth {
            token: "dr-token".into(),
        },
    )
    .await;
    assert!(matches!(resp, ServerMessage::AuthOk { .. }));
    let resp = send_request(
        &mut p,
        ClientMessage::CreateTopic {
            topic: "sec".into(),
            partitions: 1,
            compact: false,
        },
    )
    .await;
    assert!(matches!(resp, ServerMessage::CreateTopicAck { .. }));
    let resp = send_request(
        &mut p,
        ClientMessage::Produce {
            acks: 1,
            topic: "sec".into(),
            partition: 0,
            key: None,
            value: qrelay::protocol::raw_json(&serde_json::json!({ "i": 0 })),
        },
    )
    .await;
    assert!(matches!(resp, ServerMessage::ProduceAck { .. }));

    wait_until(
        || async { fetch_all(&standby.addr, "sec", 0, "verify").await.len() == 1 },
        "认证链路下的复制追平",
    )
    .await;
}

#[tokio::test]
async fn tcp_replication_partition_expansion() {
    // 分区扩容：1 分区追平后 primary 扩到 2 分区并写入 p1 →
    // 复制会话重建（断开注销 → 重连全量接管）→ p1 追平
    let primary = start_test_server().await;
    let standby = StandbyNode::start(&primary.addr, None).await;

    let mut p = TcpStream::connect(&primary.addr).await.unwrap();
    let resp = send_request(
        &mut p,
        ClientMessage::CreateTopic {
            topic: "grow".into(),
            partitions: 1,
            compact: false,
        },
    )
    .await;
    assert!(matches!(resp, ServerMessage::CreateTopicAck { .. }));
    let resp = send_request(
        &mut p,
        ClientMessage::Produce {
            acks: 1,
            topic: "grow".into(),
            partition: 0,
            key: None,
            value: qrelay::protocol::raw_json(&serde_json::json!({ "i": 0 })),
        },
    )
    .await;
    assert!(matches!(resp, ServerMessage::ProduceAck { .. }));
    wait_until(
        || async { fetch_all(&standby.addr, "grow", 0, "verify").await.len() == 1 },
        "扩容前分区 0 追平",
    )
    .await;

    // 扩到 2 分区（create_topic 幂等只扩不缩）+ 向 p1 写 2 条
    let resp = send_request(
        &mut p,
        ClientMessage::CreateTopic {
            topic: "grow".into(),
            partitions: 2,
            compact: false,
        },
    )
    .await;
    assert!(matches!(resp, ServerMessage::CreateTopicAck { .. }));
    for i in 0..2i64 {
        let resp = send_request(
            &mut p,
            ClientMessage::Produce {
                acks: 1,
                topic: "grow".into(),
                partition: 1,
                key: None,
                value: qrelay::protocol::raw_json(&serde_json::json!({ "i": i })),
            },
        )
        .await;
        assert!(matches!(resp, ServerMessage::ProduceAck { .. }));
    }

    // 会话重建 = 发现扩容 bail → 1s 退避重连 → CONNECT 全量接管 2 分区 → p1 追平
    wait_until(
        || async { fetch_all(&standby.addr, "grow", 1, "verify").await.len() == 2 },
        "扩容后分区 1 追平（会话重建）",
    )
    .await;
    // p0 不受扩容影响
    assert_eq!(fetch_all(&standby.addr, "grow", 0, "verify").await.len(), 1);
}

#[tokio::test]
async fn tcp_offset_for_time_flow() {
    // v0.8 时间戳索引端到端：定位 / 无命中 / 错误码
    let server = start_test_server().await;
    let mut stream = TcpStream::connect(&server.addr).await.unwrap();
    let _ = stream.set_nodelay(true);

    let resp = send_request(
        &mut stream,
        ClientMessage::CreateTopic {
            topic: "oft".into(),
            partitions: 2,
            compact: false,
        },
    )
    .await;
    assert!(matches!(resp, ServerMessage::CreateTopicAck { .. }));

    let t0 = chrono::Utc::now().timestamp_millis();
    for i in 0..5 {
        let resp = send_request(
            &mut stream,
            ClientMessage::Produce {
                acks: 1,
                topic: "oft".into(),
                partition: 0,
                key: None,
                value: qrelay::protocol::raw_json(&serde_json::json!({ "i": i })),
            },
        )
        .await;
        assert!(matches!(resp, ServerMessage::ProduceAck { .. }));
    }

    // 目标早于全部消息 → 首条 offset 0
    let resp = send_request(
        &mut stream,
        ClientMessage::OffsetForTime {
            topic: "oft".into(),
            partition: 0,
            timestamp_ms: 1,
        },
    )
    .await;
    match resp {
        ServerMessage::OffsetForTimeOk {
            offset,
            match_timestamp,
            ..
        } => {
            assert_eq!(offset, Some(0));
            assert!(
                match_timestamp.unwrap() >= t0,
                "命中消息时间戳即服务端接收时间"
            );
        }
        other => panic!("expected OffsetForTimeOk, got {:?}", other),
    }

    // 目标在消息时间附近 → 命中首条（毫秒粒度下至多差几条）
    let resp = send_request(
        &mut stream,
        ClientMessage::OffsetForTime {
            topic: "oft".into(),
            partition: 0,
            timestamp_ms: t0,
        },
    )
    .await;
    match resp {
        ServerMessage::OffsetForTimeOk { offset, .. } => {
            assert!(offset.unwrap() <= 4, "t0 附近的命中不应越过消息尾部");
        }
        other => panic!("expected OffsetForTimeOk, got {:?}", other),
    }

    // 未来时间 → offset null
    let resp = send_request(
        &mut stream,
        ClientMessage::OffsetForTime {
            topic: "oft".into(),
            partition: 0,
            timestamp_ms: chrono::Utc::now().timestamp_millis() + 60_000,
        },
    )
    .await;
    match resp {
        ServerMessage::OffsetForTimeOk {
            offset: None,
            match_timestamp: None,
            ..
        } => {}
        other => panic!("expected null offset, got {:?}", other),
    }

    // 空分区（p1 建了没写）→ null
    let resp = send_request(
        &mut stream,
        ClientMessage::OffsetForTime {
            topic: "oft".into(),
            partition: 1,
            timestamp_ms: 1,
        },
    )
    .await;
    assert!(matches!(
        resp,
        ServerMessage::OffsetForTimeOk { offset: None, .. }
    ));

    // 错误码：topic 不存在 1001 / 分区越界 1002 / 负时间戳 1003
    let resp = send_request(
        &mut stream,
        ClientMessage::OffsetForTime {
            topic: "nope".into(),
            partition: 0,
            timestamp_ms: 1,
        },
    )
    .await;
    assert!(matches!(resp, ServerMessage::Error { code: 1001, .. }));

    let resp = send_request(
        &mut stream,
        ClientMessage::OffsetForTime {
            topic: "oft".into(),
            partition: 9,
            timestamp_ms: 1,
        },
    )
    .await;
    assert!(matches!(resp, ServerMessage::Error { code: 1002, .. }));

    let resp = send_request(
        &mut stream,
        ClientMessage::OffsetForTime {
            topic: "oft".into(),
            partition: 0,
            timestamp_ms: -1,
        },
    )
    .await;
    assert!(matches!(resp, ServerMessage::Error { code: 1003, .. }));
}

#[tokio::test]
async fn tcp_compaction_flow() {
    // v0.8 日志压实端到端：compact 建题（小段滚出多段）→ 多版本生产 →
    // CompactTopic → 每 key 只剩最新版、offset 出现空洞、水位不回退、
    // 普通话题 no-op
    let port = {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let p = l.local_addr().unwrap().port();
        drop(l);
        p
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
            segment_size: 120, // ~41B/条 → 每段 2 条，10 条滚 5 段
            sync_write: false,
            index_interval: 4,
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
    let server = start_test_server_with(config, dir).await;
    let mut stream = TcpStream::connect(&server.addr).await.unwrap();
    let _ = stream.set_nodelay(true);

    // 压实 topic + 普通 topic（对照）
    let resp = send_request(
        &mut stream,
        ClientMessage::CreateTopic {
            topic: "cp-state".into(),
            partitions: 1,
            compact: true,
        },
    )
    .await;
    assert!(matches!(resp, ServerMessage::CreateTopicAck { .. }));
    let resp = send_request(
        &mut stream,
        ClientMessage::CreateTopic {
            topic: "cp-plain".into(),
            partitions: 1,
            compact: false,
        },
    )
    .await;
    assert!(matches!(resp, ServerMessage::CreateTopicAck { .. }));

    // k1 ×5 + k2 ×3 + 无 key ×2（offsets 0..=9）
    for (k, n) in [("k1", 5), ("k2", 3)] {
        for i in 0..n {
            let resp = send_request(
                &mut stream,
                ClientMessage::Produce {
                    acks: 1,
                    topic: "cp-state".into(),
                    partition: 0,
                    key: Some(k.into()),
                    value: qrelay::protocol::raw_json(&serde_json::json!({ "key": k, "v": i })),
                },
            )
            .await;
            assert!(matches!(resp, ServerMessage::ProduceAck { .. }));
        }
    }
    for i in 0..2 {
        let resp = send_request(
            &mut stream,
            ClientMessage::Produce {
                acks: 1,
                topic: "cp-state".into(),
                partition: 0,
                key: None,
                value: qrelay::protocol::raw_json(&serde_json::json!({ "nokey": i })),
            },
        )
        .await;
        assert!(matches!(resp, ServerMessage::ProduceAck { .. }));
    }
    // 普通 topic 两条同 key（对照：压实 no-op，数据不动）
    for i in 0..2 {
        let resp = send_request(
            &mut stream,
            ClientMessage::Produce {
                acks: 1,
                topic: "cp-plain".into(),
                partition: 0,
                key: Some("k".into()),
                value: qrelay::protocol::raw_json(&serde_json::json!({ "v": i })),
            },
        )
        .await;
        assert!(matches!(resp, ServerMessage::ProduceAck { .. }));
    }

    // 压实前 CONNECT+FETCH：全量 10 条
    let resp = send_request(
        &mut stream,
        ClientMessage::Connect {
            topic: "cp-state".into(),
            group: "cp-g".into(),
            client_id: "cp".into(),
        },
    )
    .await;
    assert!(matches!(resp, ServerMessage::ConnectOk { .. }));
    let resp = send_request(
        &mut stream,
        ClientMessage::Fetch {
            topic: "cp-state".into(),
            partition: 0,
            group: "cp-g".into(),
            client_id: "cp".into(),
            offset: 0,
            max_bytes: 1 << 20,
            wait_ms: 0,
        },
    )
    .await;
    match resp {
        ServerMessage::FetchResponse { messages, .. } => assert_eq!(messages.len(), 10),
        other => panic!("expected FetchResponse, got {:?}", other),
    }

    // 压实 cp-state
    let resp = send_request(
        &mut stream,
        ClientMessage::CompactTopic {
            topic: "cp-state".into(),
        },
    )
    .await;
    match resp {
        ServerMessage::CompactTopicOk { stats, .. } => {
            assert_eq!(stats.len(), 1);
            assert!(stats[0].records_removed >= 6, "k1×4 + k2×2 至少压掉 6 条");
            assert!(stats[0].bytes_before > stats[0].bytes_after);
        }
        other => panic!("expected CompactTopicOk, got {:?}", other),
    }

    // 压实后：每 key 最新版 + 无 key 全保留；offset 保留原值（空洞）
    let resp = send_request(
        &mut stream,
        ClientMessage::Fetch {
            topic: "cp-state".into(),
            partition: 0,
            group: "cp-g".into(),
            client_id: "cp".into(),
            offset: 0,
            max_bytes: 1 << 20,
            wait_ms: 0,
        },
    )
    .await;
    match resp {
        ServerMessage::FetchResponse {
            messages,
            next_offset,
            ..
        } => {
            assert_eq!(messages.len(), 4, "k1@4 + k2@7 + 无key@8,9");
            let offsets: Vec<i64> = messages.iter().map(|m| m.offset).collect();
            assert_eq!(
                offsets,
                vec![4, 7, 8, 9],
                "幸存记录 offset 原值（空洞可见）"
            );
            assert_eq!(next_offset, 10, "水位不回退");
        }
        other => panic!("expected FetchResponse, got {:?}", other),
    }

    // 位点在洞上（offset 2 在被压掉的 k1 旧版区间）→ 返回下一条幸存 k1@4
    let resp = send_request(
        &mut stream,
        ClientMessage::Fetch {
            topic: "cp-state".into(),
            partition: 0,
            group: "cp-g".into(),
            client_id: "cp".into(),
            offset: 2,
            max_bytes: 1 << 20,
            wait_ms: 0,
        },
    )
    .await;
    match resp {
        ServerMessage::FetchResponse { messages, .. } => {
            assert!(!messages.is_empty());
            assert_eq!(messages[0].offset, 4, "洞上位点拿到下一条幸存");
        }
        other => panic!("expected FetchResponse, got {:?}", other),
    }

    // 普通 topic 压实 no-op：空统计 + 数据原样
    let resp = send_request(
        &mut stream,
        ClientMessage::CompactTopic {
            topic: "cp-plain".into(),
        },
    )
    .await;
    match resp {
        ServerMessage::CompactTopicOk { stats, .. } => assert!(stats.is_empty()),
        other => panic!("expected CompactTopicOk, got {:?}", other),
    }
    // 分配域按 (group, topic) 隔离：FETCH cp-plain 前需在其域内 CONNECT
    let resp = send_request(
        &mut stream,
        ClientMessage::Connect {
            topic: "cp-plain".into(),
            group: "cp-g".into(),
            client_id: "cp".into(),
        },
    )
    .await;
    assert!(matches!(resp, ServerMessage::ConnectOk { .. }));
    let resp = send_request(
        &mut stream,
        ClientMessage::Fetch {
            topic: "cp-plain".into(),
            partition: 0,
            group: "cp-g".into(),
            client_id: "cp".into(),
            offset: 0,
            max_bytes: 1 << 20,
            wait_ms: 0,
        },
    )
    .await;
    match resp {
        ServerMessage::FetchResponse { messages, .. } => {
            assert_eq!(messages.len(), 2, "普通 topic 不受压实影响")
        }
        other => panic!("expected FetchResponse, got {:?}", other),
    }

    // 不存在的 topic → 1001
    let resp = send_request(
        &mut stream,
        ClientMessage::CompactTopic {
            topic: "nope".into(),
        },
    )
    .await;
    assert!(matches!(resp, ServerMessage::Error { code: 1001, .. }));
}

// ============================================================================
// v0.9 自动仲裁（failover / 围栏 / 写闸）+ 配额
// ============================================================================

/// 极简 TCP 转发（standby → proxy → primary）：**单连接串行**处理
/// （复制任务恰好单连接）——abort 返回的任务 = 监听与既有连接同时断开，
/// 对 standby 等价于 primary 死亡（连接断 + 重连拒绝），不改服务端一行代码。
async fn start_proxy(target: &str) -> (String, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let target = target.to_string();
    let task = tokio::spawn(async move {
        use tokio::io::copy;
        loop {
            let Ok((mut client, _)) = listener.accept().await else {
                return;
            };
            // 单连接串行：转发任务与 accept 任务同生命周期，abort 一并断链
            let Ok(mut upstream) = tokio::net::TcpStream::connect(&target).await else {
                continue;
            };
            let (mut cr, mut cw) = client.split();
            let (mut ur, mut uw) = upstream.split();
            let a = copy(&mut cr, &mut uw);
            let b = copy(&mut ur, &mut cw);
            let _ = tokio::join!(a, b);
        }
    });
    (addr, task)
}

/// 向节点发一条 Produce（自动建连；failover 等待循环用，连接失败返回 None）
async fn try_produce(
    addr: &str,
    topic: &str,
    key: &str,
    value_len: usize,
) -> Option<ServerMessage> {
    let mut s = TcpStream::connect(addr).await.ok()?;
    let value = serde_json::Value::String("x".repeat(value_len));
    Some(
        send_request(
            &mut s,
            ClientMessage::Produce {
                acks: 1,
                topic: topic.into(),
                partition: 0,
                key: Some(key.into()),
                value: qrelay::protocol::raw_json(&value),
            },
        )
        .await,
    )
}

#[tokio::test]
async fn tcp_auto_failover_on_primary_death() {
    // v0.9 核心：failover=auto + 老主死亡（经 proxy 断链模拟）→ 超时后
    // standby 自行提升（term+1 落盘、写闸开放）→ 可写、数据从复制水位续
    use qrelay::config::FailoverMode;

    let primary = start_test_server().await;
    let (proxy_addr, proxy) = start_proxy(&primary.addr).await;
    let mut standby = StandbyNode::start_with_failover(
        &proxy_addr,
        None,
        FailoverMode::Auto,
        1, // failover_timeout_secs：last_progress 1s 无进展即提升
        0, // max_lag 不限（本测试只关心死亡判定，护栏另测）
    )
    .await;

    // 复制建立 + 追平 3 条（ever_connected=true，否则永不提升）
    let mut p = TcpStream::connect(&primary.addr).await.unwrap();
    let resp = send_request(
        &mut p,
        ClientMessage::CreateTopic {
            topic: "fo".into(),
            partitions: 1,
            compact: false,
        },
    )
    .await;
    assert!(matches!(resp, ServerMessage::CreateTopicAck { .. }));
    for i in 0..3i64 {
        let resp = send_request(
            &mut p,
            ClientMessage::Produce {
                acks: 1,
                topic: "fo".into(),
                partition: 0,
                key: Some(format!("k{}", i)),
                value: qrelay::protocol::raw_json(&serde_json::json!({ "i": i })),
            },
        )
        .await;
        assert!(matches!(resp, ServerMessage::ProduceAck { .. }));
    }
    wait_until(
        || async { fetch_all(&standby.addr, "fo", 0, "fo-verify").await.len() == 3 },
        "提升前 standby 追平 3 条",
    )
    .await;

    // 杀链路（= 老主死亡）：连接断 + 重连拒绝
    proxy.abort();

    // 自动提升：提升前写闸 1016，提升后 ProduceAck（新写 offset 从复制水位 3 续）
    let mut promoted = false;
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while std::time::Instant::now() < deadline {
        if let Some(resp) = try_produce(&standby.addr, "fo", "post-failover", 32).await {
            match resp {
                ServerMessage::ProduceAck { offset, .. } => {
                    assert_eq!(offset, 3, "提升后新写必须从复制水位续（无洞无重）");
                    promoted = true;
                    break;
                }
                ServerMessage::Error { code, .. } => assert_eq!(code, 1016, "提升前只允许 1016"),
                other => panic!("unexpected: {:?}", other),
            }
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(promoted, "老主死亡 10s 后 standby 未自动提升");

    // 提升状态已落盘：cluster.meta role=primary（重启仍按主）
    let meta = std::fs::read_to_string(standby._dir.path().join("cluster.meta")).unwrap();
    assert!(
        meta.contains("\"role\":\"primary\""),
        "cluster.meta: {}",
        meta
    );

    // 数据完整：3 条复制 + 1 条新写，fetch 顺序无洞
    let msgs = fetch_all(&standby.addr, "fo", 0, "fo-after").await;
    assert_eq!(msgs.len(), 4);
    assert_eq!(msgs[3].offset, 3);
    assert_eq!(msgs[3].key.as_deref(), Some("post-failover"));

    let _ = standby.stop_replication().await;
}

/// 起一个声明了自己是灾备主节点的服务端：`dr.standbys` = 给定地址（只接受这些
/// 地址发起的围栏），`dr.cluster_id` = 给定集群标识
async fn start_test_server_as_dr_primary(standbys: &[&str], cluster_id: &str) -> TestServer {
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
        auth: qrelay::config::AuthConfig::default(),
        metrics: None,
        replication: None,
        dr: qrelay::config::DrConfig {
            standbys: standbys.iter().map(|s| s.to_string()).collect(),
            cluster_id: cluster_id.to_string(),
        },
        quotas: None,
    };
    start_test_server_with(config, dir).await
}

/// 一条 Demote 消息（new_primary 只是信息字段）
fn demote_msg(cluster_id: &str, term: i64) -> ClientMessage {
    ClientMessage::Demote {
        cluster_id: cluster_id.into(),
        term,
        new_primary: "10.0.0.13:15367".into(),
    }
}

/// 围栏只对声明过的主备成员生效：独立单机（既无 replication 也无 dr.standbys）
/// 拒绝一切 Demote。此前这里只认 cluster_id 与 term，而独立单机的 cluster_id 就是
/// 缺省值 "default"——任何客户端一条 Demote 都能让它停止写入且跨重启保持
#[tokio::test]
async fn tcp_standalone_node_rejects_demote() {
    let server = start_test_server().await;
    let mut stream = TcpStream::connect(&server.addr).await.unwrap();

    let produce = || ClientMessage::Produce {
        acks: 1,
        topic: "sa".into(),
        partition: 0,
        key: None,
        value: qrelay::protocol::raw_json(&serde_json::json!({ "a": 1 })),
    };
    let resp = send_request(&mut stream, produce()).await;
    assert!(matches!(resp, ServerMessage::ProduceAck { .. }));

    // 缺省 cluster_id / 任意 term 都被拒绝，角色不变
    for (cluster_id, term) in [("default", 1), ("default", 99), ("", 1)] {
        let resp = send_request(&mut stream, demote_msg(cluster_id, term)).await;
        assert!(
            matches!(
                &resp,
                ServerMessage::DemoteOk {
                    accepted: false,
                    term: 0,
                    ref role,
                } if role == "primary"
            ),
            "cluster_id='{}' term={} -> {:?}",
            cluster_id,
            term,
            resp
        );
    }

    // 仍然可写；没有落 cluster.meta（从未变成 fenced）
    let resp = send_request(&mut stream, produce()).await;
    assert!(matches!(resp, ServerMessage::ProduceAck { offset: 1, .. }));
    assert!(!server._dir.path().join("cluster.meta").exists());
}

/// 声明了 standby 的主节点只接受列表内地址的围栏：判定看 TCP 对端地址（消息体里的
/// new_primary 可以随便写，不参与判定）
#[tokio::test]
async fn tcp_demote_only_from_declared_standbys() {
    // 列表里是别的地址 → 回环来源被拒绝，节点照常可写、不落 cluster.meta
    let other = start_test_server_as_dr_primary(&["10.0.0.13"], "default").await;
    let mut s = TcpStream::connect(&other.addr).await.unwrap();
    let resp = send_request(&mut s, demote_msg("default", 1)).await;
    assert!(
        matches!(
            &resp,
            ServerMessage::DemoteOk {
                accepted: false,
                ref role,
                ..
            } if role == "primary"
        ),
        "{:?}",
        resp
    );
    let resp = try_produce(&other.addr, "fx", "w", 16).await.unwrap();
    assert!(matches!(resp, ServerMessage::ProduceAck { .. }));
    assert!(!other._dir.path().join("cluster.meta").exists());

    // 列表里是本机 → 回环来源的围栏被接受：写 1016、读不变、cluster.meta 落盘
    let primary = start_test_server_as_dr_primary(&["127.0.0.1"], "default").await;
    let resp = try_produce(&primary.addr, "fx", "before", 16)
        .await
        .unwrap();
    assert!(matches!(resp, ServerMessage::ProduceAck { .. }));
    let mut s = TcpStream::connect(&primary.addr).await.unwrap();
    let resp = send_request(&mut s, demote_msg("default", 1)).await;
    assert!(
        matches!(
            &resp,
            ServerMessage::DemoteOk {
                accepted: true,
                term: 1,
                ref role,
            } if role == "fenced"
        ),
        "{:?}",
        resp
    );
    expect_error(
        try_produce(&primary.addr, "fx", "after", 16).await.unwrap(),
        1016,
    );
    let msgs = fetch_all(&primary.addr, "fx", 0, "fx-read").await;
    assert_eq!(msgs.len(), 1, "fenced 读不受影响");
    assert!(primary._dir.path().join("cluster.meta").exists());
}

/// 主节点的 cluster_id 取 `dr.cluster_id`（缺省 "default"）：此前主节点没有配置
/// cluster_id 的地方，standby 一旦自定义了 cluster_id，围栏就永远对不上
#[tokio::test]
async fn tcp_dr_primary_cluster_id_from_config() {
    let primary = start_test_server_as_dr_primary(&["127.0.0.1"], "prod-a").await;
    let mut s = TcpStream::connect(&primary.addr).await.unwrap();
    let resp = send_request(&mut s, demote_msg("default", 1)).await;
    assert!(
        matches!(&resp, ServerMessage::DemoteOk { accepted: false, ref role, .. } if role == "primary"),
        "{:?}",
        resp
    );
    let resp = send_request(&mut s, demote_msg("prod-a", 1)).await;
    assert!(
        matches!(&resp, ServerMessage::DemoteOk { accepted: true, ref role, .. } if role == "fenced"),
        "{:?}",
        resp
    );
}

/// 计划内切换时老主没声明备节点：提升照常，但围栏被老主拒绝——应答里明确提示原因，
/// 老主仍在接受写入，需要人工处置
#[tokio::test]
async fn tcp_promote_without_declared_standby_leaves_old_primary_writable() {
    let primary = start_test_server().await; // 独立单机：没配 dr.standbys
    let mut standby = StandbyNode::start(&primary.addr, None).await;

    let mut s = TcpStream::connect(&standby.addr).await.unwrap();
    let resp = send_request(
        &mut s,
        ClientMessage::Promote {
            reason: "planned switchover (test)".into(),
        },
    )
    .await;
    match resp {
        ServerMessage::PromoteOk {
            term,
            fenced,
            message,
        } => {
            assert_eq!(term, 1);
            assert!(!fenced);
            assert!(message.contains("dr.standbys"), "应提示处置方向: {}", message);
        }
        other => panic!("expected PromoteOk, got {:?}", other),
    }

    // 老主仍可写（未被围栏）
    let resp = try_produce(&primary.addr, "sw", "still-primary", 16)
        .await
        .unwrap();
    assert!(matches!(resp, ServerMessage::ProduceAck { .. }));
    assert!(!primary._dir.path().join("cluster.meta").exists());

    let _ = standby.stop_replication().await;
}

#[tokio::test]
async fn tcp_promote_planned_switchover_and_fence() {
    // v0.9 计划内切换：Promote 消息 → 提升执行体（term=1）→ 老主可达 →
    // Demote 送达 → 老主转 fenced 只读；幂等/过时/错集群 Demote 全拒。
    // 老主必须先声明备节点（dr.standbys）才接受围栏
    let primary = start_test_server_as_dr_primary(&["127.0.0.1"], "default").await;
    let mut standby = StandbyNode::start(&primary.addr, None).await; // Manual

    // 复制 2 条
    let mut p = TcpStream::connect(&primary.addr).await.unwrap();
    let resp = send_request(
        &mut p,
        ClientMessage::CreateTopic {
            topic: "sw".into(),
            partitions: 1,
            compact: false,
        },
    )
    .await;
    assert!(matches!(resp, ServerMessage::CreateTopicAck { .. }));
    for i in 0..2i64 {
        let resp = send_request(
            &mut p,
            ClientMessage::Produce {
                acks: 1,
                topic: "sw".into(),
                partition: 0,
                key: Some(format!("k{}", i)),
                value: qrelay::protocol::raw_json(&serde_json::json!({ "i": i })),
            },
        )
        .await;
        assert!(matches!(resp, ServerMessage::ProduceAck { .. }));
    }
    wait_until(
        || async { fetch_all(&standby.addr, "sw", 0, "sw-verify").await.len() == 2 },
        "standby 追平 2 条",
    )
    .await;

    // 提升前写闸：standby 拒写 1016（读不受限——fetch_all 刚成功过）
    let resp = try_produce(&standby.addr, "sw", "denied", 32)
        .await
        .unwrap();
    expect_error(resp, 1016);

    // 计划内提升（老主活着 → fence 必须送达）
    let mut s = TcpStream::connect(&standby.addr).await.unwrap();
    let resp = send_request(
        &mut s,
        ClientMessage::Promote {
            reason: "planned switchover (test)".into(),
        },
    )
    .await;
    match resp {
        ServerMessage::PromoteOk { term, fenced, .. } => {
            assert_eq!(term, 1);
            assert!(fenced, "老主可达，围栏必须送达");
        }
        other => panic!("expected PromoteOk, got {:?}", other),
    }

    // 新主可写：offset 从复制水位 2 续
    let resp = try_produce(&standby.addr, "sw", "promoted", 32)
        .await
        .unwrap();
    assert!(
        matches!(&resp, ServerMessage::ProduceAck { offset, .. } if *offset == 2),
        "{:?}",
        resp
    );

    // 老主被围栏：写 1016、读不变
    let resp = try_produce(&primary.addr, "sw", "fenced-write", 32)
        .await
        .unwrap();
    expect_error(resp, 1016);
    let msgs = fetch_all(&primary.addr, "sw", 0, "fenced-read").await;
    assert_eq!(msgs.len(), 2, "fenced 读不受影响");

    // 过时 Demote（term 不更高）拒绝；错 cluster_id 拒绝
    let mut pf = TcpStream::connect(&primary.addr).await.unwrap();
    let resp = send_request(
        &mut pf,
        ClientMessage::Demote {
            cluster_id: "default".into(),
            term: 1,
            new_primary: "nobody".into(),
        },
    )
    .await;
    assert!(
        matches!(&resp, ServerMessage::DemoteOk { accepted: false, role, .. } if role == "fenced"),
        "{:?}",
        resp
    );
    let resp = send_request(
        &mut pf,
        ClientMessage::Demote {
            cluster_id: "wrong-cluster".into(),
            term: 99,
            new_primary: "nobody".into(),
        },
    )
    .await;
    assert!(
        matches!(&resp, ServerMessage::DemoteOk { accepted: false, role, .. } if role == "fenced"),
        "{:?}",
        resp
    );

    // 已是主再 Promote → no-op（term 不变、不重复提升）
    let mut s2 = TcpStream::connect(&standby.addr).await.unwrap();
    let resp = send_request(
        &mut s2,
        ClientMessage::Promote {
            reason: "again".into(),
        },
    )
    .await;
    assert!(
        matches!(
            &resp,
            ServerMessage::PromoteOk {
                term: 1,
                fenced: false,
                ..
            }
        ),
        "{:?}",
        resp
    );

    let _ = standby.stop_replication().await;
}

#[tokio::test]
async fn tcp_auto_failover_never_connected_never_promotes() {
    // 防空库接管：从未连上过老主（ever_connected=false）→ 即使超时也绝不提升
    use qrelay::config::FailoverMode;

    let mut standby = StandbyNode::start_with_failover(
        "127.0.0.1:1", // 不可达端口（connect 立即拒绝）
        None,
        FailoverMode::Auto,
        1,
        0,
    )
    .await;

    // 等 2 个超时周期（> failover_timeout_secs=1），写闸必须仍关闭
    tokio::time::sleep(Duration::from_secs(3)).await;
    let resp = try_produce(&standby.addr, "nc", "denied", 32).await;
    // topic 尚未复制过来 → 1001；提升则自动建题写入成功——两者都不是才错
    assert!(
        matches!(resp, Some(ServerMessage::Error { code, .. }) if code == 1016 || code == 1001),
        "从未连接的 standby 不得提升: {:?}",
        resp
    );
    assert_eq!(
        standby.cluster.role(),
        qrelay::cluster::Role::Standby,
        "角色必须仍是 standby"
    );

    let _ = standby.stop_replication().await;
}

#[tokio::test]
async fn tcp_quota_rate_limiting() {
    // v0.9 配额：匿名桶（auth 未启用）——生产按 key+value 字节整批扣、
    // 不足立即 1017；消费按 FETCH 实际返回字节计
    use qrelay::config::{PrincipalQuota, QuotasConfig};
    use std::collections::HashMap;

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
        auth: qrelay::config::AuthConfig::default(),
        metrics: None,
        replication: None,
        // 生产 1000 B/s（突发容量 5000）、消费 500 B/s（容量 2500）
        dr: Default::default(),
        quotas: Some(QuotasConfig {
            default: Some(PrincipalQuota {
                produce_bytes_per_sec: Some(1000),
                fetch_bytes_per_sec: Some(500),
            }),
            principals: HashMap::new(),
        }),
    };
    let server = start_test_server_with(config, dir).await;

    let mut s = TcpStream::connect(&server.addr).await.unwrap();
    let resp = send_request(
        &mut s,
        ClientMessage::CreateTopic {
            topic: "qt".into(),
            partitions: 1,
            compact: false,
        },
    )
    .await;
    assert!(matches!(resp, ServerMessage::CreateTopicAck { .. }));

    // 大消息 ~4200B：桶容量 5000 → 第 1 条通过（剩 ~800），第 2/3 条 1017
    //（毫秒级连发，回填 ~0；1s 只回填 1000B，不够一条）
    let resp = try_produce(&server.addr, "qt", "k", 4200).await.unwrap();
    assert!(
        matches!(resp, ServerMessage::ProduceAck { .. }),
        "{:?}",
        resp
    );
    let resp = try_produce(&server.addr, "qt", "k", 4200).await.unwrap();
    expect_error(resp, 1017);
    let resp = try_produce(&server.addr, "qt", "k", 4200).await.unwrap();
    expect_error(resp, 1017);

    // 消费方向独立限速：单条 ~4200B > 容量 2500 → FETCH 直接 1017
    let mut c = TcpStream::connect(&server.addr).await.unwrap();
    let resp = send_request(
        &mut c,
        ClientMessage::Connect {
            topic: "qt".into(),
            group: "qt-g".into(),
            client_id: "qt-c".into(),
        },
    )
    .await;
    assert!(matches!(resp, ServerMessage::ConnectOk { .. }));
    let resp = send_request(
        &mut c,
        ClientMessage::Fetch {
            topic: "qt".into(),
            partition: 0,
            offset: 0,
            max_bytes: 1 << 20,
            group: "qt-g".into(),
            client_id: "qt-c".into(),
            wait_ms: 0,
        },
    )
    .await;
    expect_error(resp, 1017);
}

#[tokio::test]
async fn tcp_quota_per_principal_isolation() {
    // v0.9 配额：命名身份桶独立于 default——big 畅通、small（未命中
    // principals）落 default 限额被拒；身份来自 AUTH 会话
    use qrelay::config::{PrincipalQuota, QuotasConfig};
    use std::collections::HashMap;

    let port = {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        l.local_addr().unwrap().port()
    };
    let dir = tempfile::tempdir().unwrap();
    let mut principals = HashMap::new();
    principals.insert(
        "big".to_string(),
        PrincipalQuota {
            produce_bytes_per_sec: Some(100_000), // 容量 500_000
            fetch_bytes_per_sec: None,
        },
    );
    let config = Config {
        server: ServerConfig {
            bind_address: format!("127.0.0.1:{}", port),
            max_connections: 0,
            max_request_bytes: 64 * 1024 * 1024,
            tls: None,
        },
        storage: StorageConfig {
            data_dir: dir.path().to_str().unwrap().to_string(),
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
        auth: qrelay::config::AuthConfig {
            enabled: true,
            tokens: vec![
                qrelay::config::TokenConfig {
                    token: "big-token".into(),
                    principal: "big".into(),
                    allow: vec!["all:all:*".into()],
                },
                qrelay::config::TokenConfig {
                    token: "small-token".into(),
                    principal: "small".into(),
                    allow: vec!["write:topic:*".into()],
                },
            ],
        },
        metrics: None,
        replication: None,
        dr: Default::default(),
        quotas: Some(QuotasConfig {
            default: Some(PrincipalQuota {
                produce_bytes_per_sec: Some(1000), // 容量 5000
                fetch_bytes_per_sec: None,
            }),
            principals,
        }),
    };
    let server = start_test_server_with(config, dir).await;

    // big：AUTH → 建题 → 10 × 4200B = 42000B（< 容量 500_000）全部通过
    let mut big = TcpStream::connect(&server.addr).await.unwrap();
    let resp = send_request(
        &mut big,
        ClientMessage::Auth {
            token: "big-token".into(),
        },
    )
    .await;
    assert!(matches!(resp, ServerMessage::AuthOk { .. }));
    let resp = send_request(
        &mut big,
        ClientMessage::CreateTopic {
            topic: "iso".into(),
            partitions: 1,
            compact: false,
        },
    )
    .await;
    assert!(matches!(resp, ServerMessage::CreateTopicAck { .. }));
    for _ in 0..10 {
        let resp = send_request(
            &mut big,
            ClientMessage::Produce {
                acks: 1,
                topic: "iso".into(),
                partition: 0,
                key: None,
                value: qrelay::protocol::raw_json(&serde_json::Value::String("y".repeat(4200))),
            },
        )
        .await;
        assert!(
            matches!(resp, ServerMessage::ProduceAck { .. }),
            "big 身份不应被限: {:?}",
            resp
        );
    }

    // small：独立连接独立身份 → default 桶（容量 5000）→ 第 2 条 1017
    let mut small = TcpStream::connect(&server.addr).await.unwrap();
    let resp = send_request(
        &mut small,
        ClientMessage::Auth {
            token: "small-token".into(),
        },
    )
    .await;
    assert!(matches!(resp, ServerMessage::AuthOk { .. }));
    let produce_small = |len: usize| ClientMessage::Produce {
        acks: 1,
        topic: "iso".into(),
        partition: 0,
        key: None,
        value: qrelay::protocol::raw_json(&serde_json::Value::String("y".repeat(len))),
    };
    let resp = send_request(&mut small, produce_small(4200)).await;
    assert!(
        matches!(resp, ServerMessage::ProduceAck { .. }),
        "第一条在容量内: {:?}",
        resp
    );
    let resp = send_request(&mut small, produce_small(4200)).await;
    expect_error(resp, 1017);

    // big 的桶不受 small 消耗影响：继续可写
    let resp = send_request(
        &mut big,
        ClientMessage::Produce {
            acks: 1,
            topic: "iso".into(),
            partition: 0,
            key: None,
            value: qrelay::protocol::raw_json(&serde_json::Value::String("y".repeat(4200))),
        },
    )
    .await;
    assert!(matches!(resp, ServerMessage::ProduceAck { .. }));
}

// ==================== v1.0 在线备份 ====================

/// 在线备份 → 备份目录直接起新服务 → 消息与位点全部可用的端到端闭环。
/// 一致性设计（offsets 先拷、idx 先于 log、撕裂尾截断）见 src/storage/backup.rs 头注释。
#[tokio::test]
async fn backup_online_then_restore_serves_data_and_offsets() {
    let server = start_test_server().await;
    let mut stream = TcpStream::connect(&server.addr).await.unwrap();

    // 建题 → 生产 5 条 → 消费组提交位点 3
    let resp = send_request(
        &mut stream,
        ClientMessage::CreateTopic {
            topic: "backup-t".into(),
            partitions: 1,
            compact: false,
        },
    )
    .await;
    assert!(matches!(resp, ServerMessage::CreateTopicAck { .. }));
    for i in 0..5 {
        let resp = send_request(
            &mut stream,
            ClientMessage::Produce {
                acks: 1,
                topic: "backup-t".into(),
                partition: 0,
                key: Some("k".into()),
                value: qrelay::protocol::raw_json(&serde_json::json!({ "i": i })),
            },
        )
        .await;
        assert!(matches!(resp, ServerMessage::ProduceAck { .. }));
    }
    let resp = send_request(
        &mut stream,
        ClientMessage::Connect {
            topic: "backup-t".into(),
            group: "bt-cg".into(),
            client_id: "bt-c".into(),
        },
    )
    .await;
    assert!(matches!(resp, ServerMessage::ConnectOk { .. }));
    let resp = send_request(
        &mut stream,
        ClientMessage::Commit {
            topic: "backup-t".into(),
            partition: 0,
            group: "bt-cg".into(),
            client_id: "bt-c".into(),
            offset: 3,
        },
    )
    .await;
    assert!(matches!(resp, ServerMessage::CommitAck { .. }));

    // 在线备份（服务仍在运行）+ manifest 校验
    let out = tempfile::tempdir().unwrap();
    let report = qrelay::storage::backup_data_dir(server._dir.path(), out.path()).unwrap();
    assert_eq!(report.topics, 1, "应恰好备份 1 个 topic");
    assert_eq!(report.partitions, 1);
    assert_eq!(report.segments, 1, "5 条消息 1MB 段应只有 1 个 segment");
    assert!(report.files >= 3, "至少 .offset/.idx/.log 三件");
    assert!(
        qrelay::storage::verify_backup(out.path())
            .unwrap()
            .is_empty()
    );

    // 备份目录原样起新服务（随机新端口）——存储加载路径的完整实证
    let port = {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        l.local_addr().unwrap().port()
    };
    let config2 = Config {
        server: ServerConfig {
            bind_address: format!("127.0.0.1:{}", port),
            max_connections: 0,
            max_request_bytes: 64 * 1024 * 1024,
            tls: None,
        },
        storage: StorageConfig {
            data_dir: out.path().to_str().unwrap().to_string(),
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
        auth: qrelay::config::AuthConfig::default(),
        metrics: None,
        replication: None,
        dr: Default::default(),
        quotas: None,
    };
    let server2 = start_test_server_with(config2, out).await;
    let mut s2 = TcpStream::connect(&server2.addr).await.unwrap();

    // 位点原样恢复
    let resp = send_request(
        &mut s2,
        ClientMessage::GetGroupOffsets {
            topic: "backup-t".into(),
            group: "bt-cg".into(),
        },
    )
    .await;
    let ok = matches!(
        &resp,
        ServerMessage::GroupOffsets { offsets, .. }
            if offsets.iter().any(|e| e.partition == 0 && e.offset == 3)
    );
    assert!(ok, "恢复后组位点应为 3，实际: {:?}", resp);

    // 从位点续读：剩余 2 条（offset 3、4）
    let resp = send_request(
        &mut s2,
        ClientMessage::Connect {
            topic: "backup-t".into(),
            group: "bt-cg".into(),
            client_id: "bt-c2".into(),
        },
    )
    .await;
    assert!(matches!(resp, ServerMessage::ConnectOk { .. }));
    let resp = send_request(
        &mut s2,
        ClientMessage::Fetch {
            topic: "backup-t".into(),
            partition: 0,
            offset: 3,
            max_bytes: 65536,
            group: "bt-cg".into(),
            client_id: "bt-c2".into(),
            wait_ms: 0,
        },
    )
    .await;
    let count = match &resp {
        ServerMessage::FetchResponse { messages, .. } => messages.len(),
        other => panic!("恢复服务应可 fetch，实际: {:?}", other),
    };
    assert_eq!(count, 2, "从位点 3 续读应得 2 条（备份内 5 条完整恢复）");
}

// -------------------------------------------------------------------------
// max_request_bytes 帧上限（修复：Luckfox 34MB 板 OOM）
//
// 服务端为每条连接最多缓冲一帧；上限配置前任何客户端可用合法大帧
// 打穿小内存节点（10KB×100/批 = 1MB 帧 × 4 连接曾把匿名内存推到
// 16.4MB 触发 OOM kill）。修复后小上限部署：超限帧回 1007（含上限值，
// 客户端能看到原因）并断连；正常小帧不受影响。
// -------------------------------------------------------------------------
#[tokio::test]
async fn test_max_request_bytes_guards_oversized_frame() {
    let port = {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        l.local_addr().unwrap().port()
    };
    let dir = tempfile::tempdir().unwrap();
    let config = Config {
        server: ServerConfig {
            bind_address: format!("127.0.0.1:{}", port),
            max_connections: 0,
            max_request_bytes: 8 * 1024, // 8KB：模拟小内存部署护栏
            tls: None,
        },
        storage: StorageConfig {
            data_dir: dir.path().to_str().unwrap().to_string(),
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
        auth: qrelay::config::AuthConfig::default(),
        metrics: None,
        replication: None,
        dr: Default::default(),
        quotas: None,
    };
    let server = start_test_server_with(config, dir).await;

    // 1) 超限帧：长度前缀声明 64KB+（> 8KB 上限），只发前缀 + 少量字节。
    //    前缀阶段即拒绝——服务端不得等待/缓冲整帧（这正是 OOM 的路径）
    let mut s = TcpStream::connect(&server.addr).await.unwrap();
    let mut evil = Vec::new();
    evil.extend_from_slice(&(70_000u32).to_be_bytes()); // 声明 70KB 帧
    evil.extend_from_slice(&[0x7Bu8, 0, 0, 0]); // 只给 4 字节正文
    s.write_all(&evil).await.unwrap();

    // 应收到 JSON Error 1007，错误信息含上限值，随后连接被关闭
    let mut buf = vec![0u8; 4096];
    let mut received = Vec::new();
    loop {
        match tokio::time::timeout(Duration::from_secs(5), s.read(&mut buf)).await {
            Ok(Ok(0)) | Ok(Err(_)) => break, // 服务端断连
            Ok(Ok(n)) => received.extend_from_slice(&buf[..n]),
            Err(_) => panic!("等待超限帧响应超时"),
        }
    }
    assert!(received.len() >= 4, "应至少收到一个完整帧");
    let frame_len =
        u32::from_be_bytes([received[0], received[1], received[2], received[3]]) as usize;
    let payload: ServerMessage =
        serde_json::from_slice(&received[4..4 + frame_len]).unwrap();
    match payload {
        ServerMessage::Error { code, message } => {
            assert_eq!(code, 1007, "应为 PROTOCOL_ERROR: {message}");
            assert!(
                message.contains("8192") && message.contains("70"),
                "错误信息应含实际声明长度与上限值: {message}"
            );
        }
        other => panic!("超限帧应回 Error 1007，实际: {other:?}"),
    }

    // 2) 上限内正常帧不受影响（同服务器新连接 produce 小消息成功）
    let mut s2 = TcpStream::connect(&server.addr).await.unwrap();
    let resp = send_request(
        &mut s2,
        ClientMessage::Produce {
            topic: "frame-guard-t".into(),
            partition: 0,
            key: None,
            value: qrelay::protocol::raw_json(&serde_json::json!({"guard": true})),
            acks: 1,
        },
    )
    .await;
    assert!(
        matches!(resp, ServerMessage::ProduceAck { .. }),
        "上限内 produce 应成功: {resp:?}"
    );
}

#[tokio::test]
async fn consumer_group_cross_topic_same_group_isolated() {
    // 回归：同一 group 订阅多个 topic 时，分区分配按
    // (group, topic) 域隔离。修复前 steal-half 跨 topic 抢分区——同号分区
    // 互相覆盖，第二个成员 CONNECT 把第一个成员的分区抢走一半，原成员
    // FETCH 名下分区报 1010、客户端收缩订阅，该 topic 大部分分区事件永久丢失。
    let server = start_test_server().await;

    // 两个 topic 各 4 分区
    let mut admin = TcpStream::connect(&server.addr).await.unwrap();
    for topic in ["cg-task", "cg-flow"] {
        let resp = send_request(
            &mut admin,
            ClientMessage::CreateTopic {
                topic: topic.into(),
                partitions: 4,
                compact: false,
            },
        )
        .await;
        assert!(
            matches!(resp, ServerMessage::CreateTopicAck { ref status, .. } if *status == Status::Ok)
        );
    }

    // 各 topic 生产 1 条（落在修复前会被抢走/失聪的分区上）
    for (topic, p) in [("cg-task", 2), ("cg-flow", 0)] {
        let resp = send_request(
            &mut admin,
            ClientMessage::Produce {
                acks: 1,
                topic: topic.into(),
                partition: p,
                key: None,
                value: qrelay::protocol::raw_json(&serde_json::json!({"t": topic, "p": p})),
            },
        )
        .await;
        assert!(
            matches!(resp, ServerMessage::ProduceAck { ref status, .. } if *status == Status::Ok)
        );
    }

    // 同组两个消费者（各自连接、不同 client_id），各订一个 topic → 都拿满
    // 自己 topic 的 [0,1,2,3]。修复前：flow 的 CONNECT 从 task 抢走 [2,3]。
    let mut c_task = TcpStream::connect(&server.addr).await.unwrap();
    let resp = send_request(
        &mut c_task,
        ClientMessage::Connect {
            topic: "cg-task".into(),
            group: "cg-group".into(),
            client_id: "consumer-task".into(),
        },
    )
    .await;
    let mut assigned: Vec<i32> = match resp {
        ServerMessage::ConnectOk { assignments, .. } => {
            assignments.iter().map(|a| a.partition).collect()
        }
        other => panic!("expected ConnectOk, got {:?}", other),
    };
    assigned.sort();
    assert_eq!(
        assigned, vec![0, 1, 2, 3],
        "consumer-task 必须拿满 cg-task 全部分区"
    );

    let mut c_flow = TcpStream::connect(&server.addr).await.unwrap();
    let resp = send_request(
        &mut c_flow,
        ClientMessage::Connect {
            topic: "cg-flow".into(),
            group: "cg-group".into(),
            client_id: "consumer-flow".into(),
        },
    )
    .await;
    let mut assigned: Vec<i32> = match resp {
        ServerMessage::ConnectOk { assignments, .. } => {
            assignments.iter().map(|a| a.partition).collect()
        }
        other => panic!("expected ConnectOk, got {:?}", other),
    };
    assigned.sort();
    assert_eq!(
        assigned, vec![0, 1, 2, 3],
        "consumer-flow 必须拿满 cg-flow 全部分区"
    );

    // a) 名下分区不再 1010（修复前：task 的 p2 被 flow 抢走 → task FETCH p2 得 1010）
    let resp = send_request(
        &mut c_task,
        ClientMessage::Fetch {
            topic: "cg-task".into(),
            partition: 2,
            offset: 0,
            max_bytes: 65536,
            group: "cg-group".into(),
            client_id: "consumer-task".into(),
            wait_ms: 0,
        },
    )
    .await;
    match resp {
        ServerMessage::FetchResponse { messages, .. } => assert_eq!(messages.len(), 1),
        other => panic!("task FETCH 自己名下分区应成功: {:?}", other),
    }

    // b) flow FETCH 自己 topic 的 p0 同样成功
    let resp = send_request(
        &mut c_flow,
        ClientMessage::Fetch {
            topic: "cg-flow".into(),
            partition: 0,
            offset: 0,
            max_bytes: 65536,
            group: "cg-group".into(),
            client_id: "consumer-flow".into(),
            wait_ms: 0,
        },
    )
    .await;
    match resp {
        ServerMessage::FetchResponse { messages, .. } => assert_eq!(messages.len(), 1),
        other => panic!("flow FETCH 自己名下分区应成功: {:?}", other),
    }

    // c) 跨域所有权仍受校验：flow 冒订 cg-task 的分区 → 1010
    let resp = send_request(
        &mut c_flow,
        ClientMessage::Fetch {
            topic: "cg-task".into(),
            partition: 0,
            offset: 0,
            max_bytes: 65536,
            group: "cg-group".into(),
            client_id: "consumer-flow".into(),
            wait_ms: 0,
        },
    )
    .await;
    expect_error(resp, 1010);
}

#[tokio::test]
async fn consumer_group_survivor_takes_over_departed_member_partitions() {
    // 故障转移：双成员同组，B 离开后其分区在无空手等待者时
    // 悬空。修复前存活成员 A 重注册只是心跳语义、永远拿不回——p1 无人
    // 消费直到 A 自己重启。修复后 A 重注册即认领，FETCH 直接可用。
    let server = start_test_server().await;

    // 2 分区 topic，各分区先各放 1 条
    let mut admin = TcpStream::connect(&server.addr).await.unwrap();
    let resp = send_request(
        &mut admin,
        ClientMessage::CreateTopic {
            topic: "fo".into(),
            partitions: 2,
            compact: false,
        },
    )
    .await;
    assert!(
        matches!(resp, ServerMessage::CreateTopicAck { ref status, .. } if *status == Status::Ok)
    );
    for p in 0..2 {
        let resp = send_request(
            &mut admin,
            ClientMessage::Produce {
                acks: 1,
                topic: "fo".into(),
                partition: p,
                key: None,
                value: qrelay::protocol::raw_json(&serde_json::json!({"p": p})),
            },
        )
        .await;
        assert!(
            matches!(resp, ServerMessage::ProduceAck { ref status, .. } if *status == Status::Ok)
        );
    }

    let connect = |client_id: &str| ClientMessage::Connect {
        topic: "fo".into(),
        group: "fo-g".into(),
        client_id: client_id.into(),
    };
    let partitions_of = |resp: ServerMessage| -> Vec<i32> {
        match resp {
            ServerMessage::ConnectOk { assignments, .. } => {
                let mut v: Vec<i32> = assignments.iter().map(|a| a.partition).collect();
                v.sort();
                v
            }
            other => panic!("expected ConnectOk, got {:?}", other),
        }
    };
    let fetch = |client_id: &str, partition: i32| ClientMessage::Fetch {
        topic: "fo".into(),
        partition,
        offset: 0,
        max_bytes: 65536,
        group: "fo-g".into(),
        client_id: client_id.into(),
        wait_ms: 0,
    };

    // A 先入组拿满 [0,1]；B 加入 steal-half → B=[1]
    let mut a = TcpStream::connect(&server.addr).await.unwrap();
    assert_eq!(partitions_of(send_request(&mut a, connect("fo-a")).await), vec![0, 1]);
    let mut b = TcpStream::connect(&server.addr).await.unwrap();
    assert_eq!(partitions_of(send_request(&mut b, connect("fo-b")).await), vec![1]);

    // 接管前：p1 归 B，A 无权（1010）
    expect_error(send_request(&mut a, fetch("fo-a", 1)).await, 1010);

    // B 离开（连接关闭 → 服务端 on_disconnect 注销，[1] 释放且无等待者）
    drop(b);
    tokio::time::sleep(Duration::from_millis(300)).await;

    // A 重注册（周期分配同步）：拿回 [0,1]
    assert_eq!(
        partitions_of(send_request(&mut a, connect("fo-a")).await),
        vec![0, 1],
        "survivor must claim the departed member's partition on re-registration"
    );

    // 原连接直接 FETCH p1：成功且消息完整（不丢不重）
    let resp = send_request(&mut a, fetch("fo-a", 1)).await;
    match resp {
        ServerMessage::FetchResponse { messages, .. } => {
            assert_eq!(messages.len(), 1);
            assert_eq!(messages[0].offset, 0);
        }
        other => panic!("surivor FETCH taken-over partition should succeed: {:?}", other),
    }
}

#[tokio::test]
async fn in_flight_long_poll_rechecks_ownership_after_steal() {
    // 故障转移回归配套：长轮询在途期间分区易主（新成员 steal-half）
    // 后被新写入唤醒——修复前直接把数据投给已不持有该分区的旧主（与新主重复
    // 消费，旧主还会按这批数据推进位点）；修复后复核所有权、回 1010 让其重连。
    let server = start_test_server().await;

    let mut admin = TcpStream::connect(&server.addr).await.unwrap();
    let resp = send_request(
        &mut admin,
        ClientMessage::CreateTopic {
            topic: "lp".into(),
            partitions: 2,
            compact: false,
        },
    )
    .await;
    assert!(
        matches!(resp, ServerMessage::CreateTopicAck { ref status, .. } if *status == Status::Ok)
    );

    let connect = |client_id: &str| ClientMessage::Connect {
        topic: "lp".into(),
        group: "lp-g".into(),
        client_id: client_id.into(),
    };
    let partitions_of = |resp: ServerMessage| -> Vec<i32> {
        match resp {
            ServerMessage::ConnectOk { assignments, .. } => {
                let mut v: Vec<i32> = assignments.iter().map(|a| a.partition).collect();
                v.sort();
                v
            }
            other => panic!("expected ConnectOk, got {:?}", other),
        }
    };

    // A 拿满 [0,1]
    let mut a = TcpStream::connect(&server.addr).await.unwrap();
    assert_eq!(partitions_of(send_request(&mut a, connect("lp-a")).await), vec![0, 1]);

    // A 对 p1 发长轮询（5s），保持在途
    let poller = tokio::spawn(async move {
        send_request(
            &mut a,
            ClientMessage::Fetch {
                topic: "lp".into(),
                partition: 1,
                offset: 0,
                max_bytes: 65536,
                group: "lp-g".into(),
                client_id: "lp-a".into(),
                wait_ms: 5000,
            },
        )
        .await
    });
    tokio::time::sleep(Duration::from_millis(150)).await; // 等长轮询挂到服务端

    // B 加入 steal-half → 抢走 p1
    let mut b = TcpStream::connect(&server.addr).await.unwrap();
    assert_eq!(partitions_of(send_request(&mut b, connect("lp-b")).await), vec![1]);

    // p1 来新消息：唤醒 A 的在途长轮询
    let resp = send_request(
        &mut admin,
        ClientMessage::Produce {
            acks: 1,
            topic: "lp".into(),
            partition: 1,
            key: None,
            value: qrelay::protocol::raw_json(&serde_json::json!({"late": true})),
        },
    )
    .await;
    assert!(
        matches!(resp, ServerMessage::ProduceAck { ref status, .. } if *status == Status::Ok)
    );

    // A 的长轮询被唤醒后必须得到 1010（而不是那批数据）
    let resp = tokio::time::timeout(Duration::from_secs(3), poller)
        .await
        .expect("A 的长轮询应被写入唤醒")
        .unwrap();
    expect_error(resp, 1010);

    // 新主 B 照常读到这条
    let resp = send_request(
        &mut b,
        ClientMessage::Fetch {
            topic: "lp".into(),
            partition: 1,
            offset: 0,
            max_bytes: 65536,
            group: "lp-g".into(),
            client_id: "lp-b".into(),
            wait_ms: 0,
        },
    )
    .await;
    match resp {
        ServerMessage::FetchResponse { messages, .. } => assert_eq!(messages.len(), 1),
        other => panic!("new owner FETCH should succeed: {:?}", other),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn runtime_run_returns_cleanly_after_shutdown() {
    // 回归：Runtime::run 的关停流程曾对已完成的 server.start future 再
    // await 一次，每次正常关停都以 "async fn resumed after completion" panic
    // （退出码 101）收场——数据已 flush、连接已回收，但 systemd 显示 failed
    // 并按 Restart=on-failure 自动重启。本测试从外部句柄触发关停（与 SIGINT
    // 同路径），断言 run 正常返回 Ok 且在线连接被服务端关闭。
    use qrelay::runtime::Runtime;

    let dir = tempfile::tempdir().unwrap();
    let port = {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        l.local_addr().unwrap().port()
    };
    let config = Config {
        server: ServerConfig {
            bind_address: format!("127.0.0.1:{}", port),
            max_connections: 0,
            max_request_bytes: 64 * 1024 * 1024,
            tls: None,
        },
        storage: StorageConfig {
            data_dir: dir.path().to_str().unwrap().to_string(),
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
        auth: qrelay::config::AuthConfig::default(),
        metrics: None,
        replication: None,
        dr: Default::default(),
        quotas: None,
    };
    let mut runtime = Runtime::new(config).unwrap();
    let handle = runtime.shutdown_handle();
    let runner = tokio::spawn(async move { runtime.run().await });

    // 等就绪并建立一条在线连接（关停时走"回收在线连接"路径），顺带落一条数据
    let addr = format!("127.0.0.1:{}", port);
    let mut client = loop {
        match TcpStream::connect(&addr).await {
            Ok(c) => break c,
            Err(_) => tokio::time::sleep(Duration::from_millis(20)).await,
        }
    };
    let resp = send_request(
        &mut client,
        ClientMessage::CreateTopic {
            topic: "sd".into(),
            partitions: 1,
            compact: false,
        },
    )
    .await;
    assert!(
        matches!(resp, ServerMessage::CreateTopicAck { ref status, .. } if *status == Status::Ok)
    );

    handle.shutdown();

    // run 必须正常返回 Ok：panic 会以 JoinError 浮出
    let joined = match tokio::time::timeout(Duration::from_secs(20), runner).await {
        Ok(j) => j,
        Err(_) => panic!("run 未在 20s 内返回"),
    };
    match joined {
        Ok(Ok(())) => {}
        Ok(Err(e)) => panic!("run 返回错误: {}", e),
        Err(join_err) => panic!("run 内 panic（关停流程不应 panic）: {}", join_err),
    }
    // 服务端退出后，在线连接应被关闭（读到 EOF）
    let mut byte = [0u8; 1];
    let n = tokio::time::timeout(Duration::from_secs(5), client.read(&mut byte)).await;
    assert!(matches!(n, Ok(Ok(0))), "连接应被服务端关闭，实际 {:?}", n.map(|r| r.map(|_| ())));
}
