# QRelay 客户端接入手册

面向应用开发工程师：怎么把生产与消费接到 QRelay——选接入路径、理解消息语义、
按错误码写重试。协议全文见[传输协议](./02-protocol.md)；自己实现客户端的分步指引见
[客户端实现指南](./04-sdk-guide.md)；服务端部署见[部署指南](./08-deployment-guide.md)。

## 1. 接入路径选择

| 路径 | 适用 | 说明 |
|------|------|------|
| **Rust SDK**（`qrelay-sdk`，本仓库 [`sdk/`](../sdk/)） | Rust 服务、Flink 作业、工具 | 生产者 / 消费者 / 管理面齐全；长轮询、心跳、重平衡、断线自愈都已处理 |
| **Java 客户端**（[qrelay4j](https://github.com/qinwenhui/qrelay4j)） | Java、Spring Boot、Flink / Spark 作业 | Kafka 风格的 Producer / Consumer API，附 Spring Boot Starter |
| **自研客户端**（任意语言） | 没有官方 SDK 的技术栈 | 协议只有"4 字节长度 + JSON"，最小实现一两百行；详见客户端实现指南 |
| **命令行**（`qrelay-cli`） | 验证、排障、一次性灌数 | 建题、收发、查位点、死信、主备切换、备份；见[用户指南](./03-user-guide.md) §3 |

能用的地方优先用官方客户端：长轮询、心跳、自动提交、重连、批量、压缩这些容易出错
的细节都已经处理好了。

## 2. 消息模型（所有客户端共通）

- **拉模式**：消费者主动 FETCH，服务端不推送。追平后用长轮询（`wait_ms`）挂在服务端
  等新消息，有写入立即返回。
- **分区**：分区是并行与保序的单位。分区内严格有序，分区间不保证；`key` 不参与服务端
  路由，需要保序的键由生产者落到同一分区。
- **消费组**：同组成员分摊分区，一个分区在同一时刻只归一个成员。成员离开后它的分区由
  存活成员接管（最迟约两分钟）；新加入的成员会从最早注册且持有不止一个分区的成员那里拿走一半。
- **位点**：消费进度按"组 × 分区"保存在服务端。提交的是**下一条要读的位置**；处理成功
  才提交。
- **at-least-once**：没提交就中断，重启后会重新拉到。消息不丢，但**下游必须幂等**
  （按 offset 或业务键去重）——重平衡、断线重连都会带来少量重复。
- **位点不连续**：日志压实和过期清理会删掉中间的记录，一批消息里 offset 可能跳跃；
  游标用应答里的 `next_offset` 推进。
- **持久化等级**：`acks=1`（缺省）写入 page cache 即应答，进程崩溃不丢、掉电最多丢最后
  一个刷盘周期；`acks=2` 落盘后才应答，掉电不丢，务必攒批（吞吐 ≈ 每秒 fsync 次数 ×
  批大小）。
- **topic 与分区数**：向不存在的 topic 生产会自动建出**单分区** topic；需要多分区先建题。
  对已有 topic 再次建题并给出更大的分区数即为扩充（只增不减）。
- **压实 topic**：建题时开启（`compact: true`），每个 key 只保留最新版本，适合状态表。
  消费侧的感知就是"位点有洞"。
- **死信队列**：处理失败的消息可以转进 `{topic}.dlq`，原分区继续推进——不要让一条坏
  消息卡住整条管道。

## 3. Rust SDK（qrelay-sdk）

```toml
[dependencies]
qrelay-sdk = { git = "https://github.com/qinwenhui/QRelay", tag = "v1.0.1" }
```

```rust
use qrelay_sdk::{Admin, ConnectionOptions, ConsumerBuilder, Producer, SdkResult};

#[tokio::main]
async fn main() -> SdkResult<()> {
    let opts = ConnectionOptions::new("10.0.0.5:15367"); // 可链式设置 token / TLS / 压缩

    let mut admin = Admin::connect(&opts).await?;
    admin.create_topic("orders", 2).await?; // 幂等：已存在则跳过
    for po in admin.group_offsets("orders", "billing").await? {
        println!("p{} -> {}", po.partition, po.offset);
    }

    let mut producer = Producer::connect(&opts).await?;
    producer.send("orders", Some("order-1"), br#"{"op":"create"}"#).await?; // 返回 offset
    producer.with_acks(2).send("orders", None, br#"{"op":"confirm"}"#).await?; // 落盘后确认

    let mut consumer = ConsumerBuilder::new("orders", "billing")
        .from_beginning() // 或 from_latest / from_offset / from_timestamp_ms
        .max_records(1024) // 有界作业：收满即停（run 返回前提交进度）
        .connect(&opts)
        .await?;
    consumer
        .run(|rec| {
            // rec.partition / rec.offset / rec.key / rec.value / rec.as_str()
            handle(rec)?; // 返回 Err 即中断循环；成功路径由 SDK 自动提交
            Ok(())
        })
        .await?;
    Ok(())
}
```

SDK 内置：心跳（每 10 秒）、长轮询、自动提交（每 1 秒）、1010 自动重新入组、分配同步
（每 30 秒重新 CONNECT）、断线自愈（网络错误不会让 `run` 返回，指数退避重建连接后重新
入组，内存里的位点不丢）、认证与 TLS、LZ4 传输压缩与 Span 直通应答（可选项）。

两个提醒：`run` 返回后连接仍持有分区，换消费者实例之前先 drop 旧的并等它断开；
`Producer` 不指定分区时在分区间轮询，topic 扩充分区后重建 `Producer` 即可让新分区
参与轮询。完整 API 与运行语义见[客户端实现指南 §10](./04-sdk-guide.md#10-rust-sdk)，
可运行示例见 [`sdk/examples/quickstart.rs`](../sdk/examples/quickstart.rs)。

## 4. Java（qrelay4j）

坐标、配置项与 Spring Boot Starter 的用法以 [qrelay4j 仓库](https://github.com/qinwenhui/qrelay4j)
的 README 为准。API 轮廓：

```java
ClientConfig config = ClientConfig.builder()
        .brokerAddress("10.0.0.5:15367")
        // .token(System.getenv("QRELAY_TOKEN"))
        .build();

try (Producer producer = new Producer(config)) {
    producer.send("orders", 0, "order-1", "{\"op\":\"create\"}"); // 同步，返回位点
    producer.flush();
}

try (Consumer consumer = new Consumer(config)) {
    consumer.subscribe("orders", "billing", "worker-1", Consumer.StartFrom.COMMITTED);
    while (running) {
        List<ConsumedMessage> batch = consumer.poll(1000);
        for (ConsumedMessage m : batch) {
            handle(m);
        }
        consumer.commitAll(); // 缺省不自动提交：处理成功后再提交
    }
}
```

与 Rust SDK 语义一致的部分：五种消费起点（`COMMITTED` 缺省 / `BEGINNING` / `LATEST` /
`OFFSET` / `TIMESTAMP`）、1010 自动重新订阅、心跳、长轮询、`acks`、LZ4、死信、按时间查
位点、分配同步（`assignmentRefreshMs`，缺省 30 秒）。

需要留意的一点：**断线由调用方管理**。`poll()` 在断线且自动重连失败时抛出
`IOException`，调用方捕获后退避、调用 `reconnect()`；重连成功后会自动重新订阅。
Spring Boot Starter 的监听容器已经包好了这层循环（含重连与退避）。

## 5. 自研客户端要点（任意语言）

实现顺序与参考代码见[客户端实现指南](./04-sdk-guide.md)，这里只列最容易出错的七条：

1. **帧格式**：`[4 字节大端 payload 长度][payload]`，双向一致。payload 是 JSON 对象，
   `type` 字段区分消息；热路径消息另有可选的二进制线格式。
2. **一条连接同一时刻只有一个在途请求**，应答按请求顺序返回。要吞吐就多开连接，
   不要在一条连接上做流水线。错误应答可能出现在任何位置，解析时要始终容忍。
3. **认证**：服务端启用认证时，连接的第一条消息必须是 `{"type":"auth","token":…}`。
   未认证发其他消息得到 1012（连接不断开，可补发）；token 错是 1013；没有权限是 1014。
4. **消费组生命周期**：CONNECT 拿分区 → 循环 FETCH（带 `wait_ms`）→ 处理成功后
   COMMIT → 按时间发心跳。FETCH 与 COMMIT 不算心跳，超过 60 秒没有心跳会被清出组。
5. **重平衡与分配同步**：FETCH 收到 1010 就重新 CONNECT；另外每 30 秒重新 CONNECT
   一次——同伴离开后释放的分区、topic 新扩充的分区都只能在这里发现。合并分配时：
   新分区从已提交位点起读；不在新分配里的分区不再提交。
6. **重试是免费的**：处理失败不提交，下次 FETCH 同一个位点就是重试。重试耗尽再走死信
   （发 `dlq`，客户端只报位置与原因，消息体由服务端搬运）。
7. **连接断开后**：退避重连，重新 AUTH、重新 CONNECT。没提交的消息会重拉，这是预期行为。

## 6. 错误码与重试策略

| 错误码 | 名称 | 客户端动作 |
|--------|------|-----------|
| 1001 | TOPIC_NOT_FOUND | topic 不存在（消费、按时间查位点等场景）：建题或改名，不重试 |
| 1002 | PARTITION_NOT_FOUND | 分区号越界：修代码，不重试 |
| 1003 | INVALID_OFFSET | 位点或时间戳非法：修代码，不重试 |
| 1004 | CLIENT_NOT_REGISTERED | 提交者已不在组内（会话失效）：重新 CONNECT |
| 1006 | STORAGE_WRITE_FAIL | 服务端存储读写失败：指数退避重试并告警，需要运维介入 |
| 1007 | PROTOCOL_ERROR | 消息无法解析 / 参数非法 / 请求无法执行：看 `message`，多为客户端问题，不重试 |
| 1010 | NOT_PARTITION_OWNER | 分区已被分给别的成员：静默重新 CONNECT（官方客户端已自动处理） |
| 1011 | INVALID_NAME | topic / 组名非法：修代码，不重试 |
| 1012 | AUTH_REQUIRED | 未认证，或 token 刚被轮换：补发 AUTH，或用新 token 重连 |
| 1013 | AUTH_FAILED | token 无效：停止重试并告警——重试不会变好 |
| 1014 | FORBIDDEN | ACL 无权限：停止重试并告警——配置问题 |
| 1015 | DISK_FULL | 服务端数据盘超过水位线：退避（如 30 秒）重试，同时通知运维；读不受影响 |
| 1016 | NOT_PRIMARY | 连到了备用节点或已被围栏的节点：把写入指向主节点地址 |
| 1017 | QUOTA_EXCEEDED | 该身份的流量配额耗尽：指数退避重试（令牌桶会回填）；持续出现请找运维调额 |
| 网络断开 | — | 重连 + 重新 AUTH + 重新 CONNECT；未提交的消息会重拉（预期行为） |

1005、1008、1009 为保留错误码，当前版本不返回。

**通用原则**：连接级问题（断线、1012、1016）→ 重连退避（1 秒起指数增长，上限
30 秒）；服务端暂时不可用（1006、1015、1017）→ 退避重试；需要重新入组（1004、
1010）→ 重新 CONNECT；其余是客户端 bug 或配置问题，重试没有意义，应让错误冒泡到
日志和告警里。官方客户端都已按此实现，自研客户端照做即可。
