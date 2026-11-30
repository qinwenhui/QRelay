# QRelay 客户端实现指南

本文帮助你在自己的服务里接入 QRelay：Rust 项目直接用官方 SDK；其他语言可以只用
JSON 在一两百行内写出可用的生产者和消费者——协议是刻意设计得足够小的。

| 你想…… | 看这里 |
|--------|--------|
| 在 Rust 项目里收发消息 | [§10 Rust SDK](#10-rust-sdk) |
| 用 Java / Spring | [qrelay4j](https://github.com/qinwenhui/qrelay4j)（官方 Java 客户端，Kafka 风格 API，附 Spring Boot Starter） |
| 用没有官方 SDK 的语言接入，或想弄清协议细节 | [§2 – §9](#2-协议要点五分钟读懂) |
| 只想先跑通看效果 | 仓库里的完整参考实现 [`sdk/examples/raw_protocol.rs`](../sdk/examples/raw_protocol.rs)（不依赖 SDK，约 200 行） |

逐字段的协议规格在[传输协议](./02-protocol.md)，本文不重复它，只讲**怎么用**和
**容易踩的坑**。下文所有行为都对着 1.0 服务端验证过。

## 1. 接入方式一览

| 方式 | 适合 | 说明 |
|------|------|------|
| **Rust SDK**（`qrelay-sdk`，本仓库 `sdk/`） | Rust 服务、Flink 作业、工具 | 生产者 / 消费者 / 管理面齐全，长轮询、心跳、重平衡、断线自愈都已处理 |
| **Java 客户端**（`qrelay4j`） | Java、Spring Boot、Flink / Spark 作业 | Kafka 风格的 Producer / Consumer API |
| **命令行**（`qrelay-cli`） | 验证、排障、一次性灌数 | 建题、收发、查位点、死信、主备切换、备份 |
| **自研客户端** | 其他语言，或需要嵌进既有框架 | 最小实现只需 JSON 格式；热路径可选二进制线格式 |

## 2. 协议要点（五分钟读懂）

### 2.1 帧格式

QRelay 是 TCP 长连接，每条消息是一帧：

```
┌──────────────────────────────┬──────────────────────────────────┐
│ Length  4 字节，大端 u32      │ Payload  Length 字节             │
└──────────────────────────────┴──────────────────────────────────┘
```

Payload 是一个 UTF-8 的 JSON 对象，用 `type` 字段区分消息类型：

```json
{"type":"produce","topic":"orders","partition":0,"key":"o-1","value":{"amount":99}}
```

- 两个方向都是这个帧格式；单帧缺省上限 64MB（服务端可用 `server.max_request_bytes` 调小）。
- TCP 是字节流：一次 `read` 可能只拿到半帧，也可能一次带上好几帧，收包循环必须
  自己攒缓冲、按长度切帧。
- JSON 对象里多出的字段会被忽略；消息前面带空白也没问题。

### 2.2 请求与应答

- **一条连接同一时刻只有一个在途请求**：发一条、等一条应答，再发下一条。应答按请求
  顺序返回，协议里没有请求 ID。需要并行就多开连接。
- **错误应答随时可能出现**：任何请求的应答位置都可能是
  `{"type":"error","code":1007,"message":"…"}`，解析时应始终容忍。错误应答恒为 JSON，
  即使请求用的是二进制格式。
- **无法解析的消息不会断开连接**：JSON 不合法、缺必填字段、类型不认识，服务端都回
  1007 并说明原因，连接继续可用。新版本客户端向旧版本服务端发它不认识的消息类型时
  得到的也是 1007——据此降级即可，不需要重连。
- 服务端不会主动推送消息，所有应答都由请求触发。

### 2.3 最小消息集

实现一个能用的生产者和消费者，下面 8 种消息就够了：

| 方向 | `type` | 作用 | 关键字段 |
|------|--------|------|----------|
| → | `create_topic` | 建题（幂等，可扩充分区） | `topic` `partitions` |
| → | `produce` / `produce_batch` | 生产一条 / 一批 | `topic` `partition` `value`（批用 `messages`） |
| ← | `produce_ack` / `produce_batch_ack` | 确认，带分配到的 offset | `offset`（批为 `offsets`）`status` |
| → | `connect` | 加入消费组，拿到分区分配 | `topic` `group` `client_id` |
| ← | `connect_ok` | 分配结果 | `assignments: [{partition, last_offset}]` |
| → | `fetch` | 拉取一批消息 | `topic` `partition` `offset` `max_bytes` `group` `client_id` `wait_ms` |
| ← | `fetch_response` | 一批消息（可能为空） | `messages` `next_offset` |
| → | `commit` | 提交消费位点 | `topic` `partition` `group` `client_id` `offset` |
| → | `heartbeat` | 保活 | `group` `client_id` |

认证（`auth`）、按时间回放（`offset_for_time`）、死信（`dlq`）、管理类消息按需再加，
规格见[传输协议](./02-protocol.md)。

### 2.4 帧编解码参考实现

下面这段（Rust，只依赖 tokio 与 serde_json）是 [`sdk/examples/raw_protocol.rs`](../sdk/examples/raw_protocol.rs)
里的连接层，换成任何语言思路相同：

```rust
struct Client {
    stream: TcpStream,
    buf: Vec<u8>,
    /// 每次 read 的落点。放堆上而不做局部数组：局部大缓冲会进 async fn 的
    /// 状态机，嵌套 await 时层层入栈（debug 构建下足以撑爆主线程栈）
    chunk: Box<[u8; 64 * 1024]>,
}

impl Client {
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
```

## 3. 实现生产者

1. 建好 topic 并规划分区数：`{"type":"create_topic","topic":"orders","partitions":4}`。
   这个操作是幂等的——topic 已存在则跳过，给出的分区数比现有的大则扩充（只增不减）。
2. 选定分区，攒批发送：

```json
{
  "type": "produce_batch",
  "topic": "orders",
  "partition": 0,
  "messages": [
    {"key": "order-1", "value": {"amount": 99}},
    {"key": "order-2", "value": {"amount": 42}}
  ]
}
```

3. 等 `produce_batch_ack`，`offsets` 是这批消息分配到的位点（同一分区内连续）。

需要知道的规则：

- **分区由客户端指定，`key` 不参与路由。** 需要保序的键要由你的代码落到同一分区；
  同一分区内严格按写入顺序消费。
- **不建题也能生产**，但服务端只会自动建出**单分区**的 topic。分区决定了并行度上限，
  多分区请显式创建。
- `partition` 必填且要在范围内，否则 1002；`value` 可以是任意 JSON（对象、数组、字符串、
  数字都行），服务端原样存储和透传。
- 时间戳由服务端在接收时赋值；位点从 0 起由服务端顺序分配。
- 空批合法（返回空的 `offsets`）。
- 默认写入 page cache 即应答；需要"落盘后才确认"时在请求里加 `"acks": 2`（见 [§7.1](#71-落盘确认acks2)）。

生产者的参考实现：

```rust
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
```

## 4. 实现消费者

消费者是消费组里的一个成员，生命周期是：
**CONNECT 拿分配 → 循环 FETCH → 处理 → COMMIT**，外加独立的心跳和周期性的重新 CONNECT。

### 4.1 加入消费组

```json
→ {"type":"connect","topic":"orders","group":"etl","client_id":"worker-1"}
← {"type":"connect_ok","topic":"orders",
   "assignments":[{"partition":0,"last_offset":120},{"partition":3,"last_offset":0}]}
```

- `client_id` 标识组内的一个成员，**在组内必须唯一**（通常用主机名 + 进程 ID + 随机后缀）。
  同一个 `client_id` 不能同时出现在两个消费组里（服务端回 1007 并说明原因）；同一组内
  订阅多个 topic 则是允许的，各 topic 的分配互相独立。
- 分区在组成员间**独占**：新成员加入时，从最早注册且持有不止一个分区的成员那里拿走
  它一半的分区；成员离开时，它的分区被其他成员接管。`assignments` 就是此刻归你的分区。
- `last_offset` 是该分区上本组**已提交的位点**，也就是你该从这里开始读的位置；从没提交
  过就是 0（从头读）。
- 全部分区都被别的成员占着时 `assignments` 为空——稍后重新 CONNECT 等待，有成员离开时
  分区会分给等待者。

### 4.2 位点与提交

```json
→ {"type":"fetch","topic":"orders","partition":0,"offset":120,"max_bytes":1048576,
   "group":"etl","client_id":"worker-1","wait_ms":500}
← {"type":"fetch_response","topic":"orders","partition":0,"next_offset":135,"messages":[…]}
```

- 位点是分区内消息的序号。**提交的 `offset` 是"下一条要读的位置"**：一批消息全部处理
  成功后，提交应答里的 `next_offset`。
- **at-least-once**：处理成功才提交。没提交就崩溃或断线，重启后从上次提交的位置重拉，
  所以消息不丢，但下游要能容忍重复（按 offset 或业务键去重）。
- 处理失败就不提交，下次 FETCH 同一个位点即是重试；重试耗尽可以把它转进死信队列
  （见 [§7.3](#73-死信队列dlq)），不要让一条坏消息卡住整个分区。
- 位点**不保证连续**：日志压实和过期清理会删掉中间的记录，一批消息里 offset 可能跳跃。
  推进游标请用 `next_offset`（或最后一条的 offset + 1），不要用"第一条 + 条数"。
- 追平之后应答是空列表；如果请求的位点已被清理，`next_offset` 会大于你请求的值——
  照单推进即可。位点大于当前水位时返回空列表，`next_offset` 等于请求值。
- `max_bytes` 是这一批记录的字节预算。跨过预算边界的那一条仍然会返回，保证单条消息
  比预算大时也能前进。
- COMMIT 只校验提交者是该组成员（否则 1004），**不校验分区所有权**。因此分区一旦不再
  归你，就不要再替它提交——迟到的旧进度会把新属主已经推进的位点拨回去。

### 4.3 心跳

**FETCH 和 COMMIT 不算心跳。** 成员超过 60 秒没有心跳会被清出消费组、分区被释放，
所以必须按时间独立发心跳，建议间隔 10 秒：

```json
→ {"type":"heartbeat","group":"etl","client_id":"worker-1"}
← {"type":"heartbeat_ack"}
```

应答恒为 `heartbeat_ack`。一个只在"拉不到数据时"才发心跳的实现是有问题的：持续有数据
的消费者反而在 60 秒后被清出组，引发一次没有必要的重平衡。

### 4.4 重平衡与分配同步

分配会在三种情况下变化，处理方式各不相同：

| 变化 | 你如何得知 | 处理 |
|------|-----------|------|
| 你手里的分区被新成员拿走 | 下一次 FETCH 该分区时收到 **1010** | 重新 CONNECT，按新分配合并位点 |
| 同伴离开，它的分区被分给你 | **没有任何通知** | 每 30 秒重新 CONNECT 一次，从返回的分配里发现 |
| topic 扩充了分区 | **没有任何通知** | 同上 |

所以消费者的固定动作是：**每 30 秒重新 CONNECT 一次。** 同一个 `client_id` 重复
CONNECT 不会触发重平衡，它等价于一次心跳，并返回此刻的分配——存活成员正是在这个
时刻接管离开同伴留下的分区。不重注册，这些分区就永远没人消费。

合并分配时遵守三条约定：

1. **新拿到的分区**从它的已提交位点（`last_offset`）开始读。
2. **仍在手里的分区**保留内存里的位点，未提交的进度不丢。
3. **不在新分配里的分区**从位点表里移除，之后不要再替它提交。

同伴正常断开时，它的分区最迟一个同步周期（30 秒）后被接管；同伴宕机时要先等心跳
超时（60 秒）与清理扫描（最多 30 秒），再加上一个同步周期，上限约两分钟。新接管的
分区从已提交位点续读，离队成员没提交的那部分会被重放——这也是下游必须幂等的原因之一。

### 4.5 长轮询

拉模式如果追平后立刻再拉，就是空转。给 FETCH 带上 `wait_ms`（上限 60000）：没有新
消息时，服务端把这次请求挂起，最长 `wait_ms` 毫秒，期间一有写入立即返回。拉模式由此
拿到接近推模式的延迟，又不占 CPU。

注意你的**读超时必须大于 `wait_ms`**，否则会误判为断线。

### 4.6 消费者的参考实现

下面是 [`sdk/examples/raw_protocol.rs`](../sdk/examples/raw_protocol.rs) 里的主循环
（略有删节；常量与 `process` 等辅助函数见源文件）：

```rust
async fn consume(addr: &str, token: Option<&str>, want: usize) -> Result<()> {
    let mut c = Client::connect(addr, token).await?;
    let mut next = HashMap::new(); // 分区 → 下一条要读的 offset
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
                let hb = c.call(json!({ "type": "heartbeat", "group": GROUP, "client_id": CLIENT_ID })).await?;
                check(&hb)?;
            }
            last_beat = Instant::now();
        }

        // 分配会随重平衡变化，每轮从位点表取当前手里的分区
        let mut parts: Vec<i64> = next.keys().copied().collect();
        parts.sort_unstable();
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
            // 1010：分区已分给别的成员；1004：已不在组内。重新 CONNECT 并合并位点
            join(&mut c, &mut next).await?;
            last_join = Instant::now();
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
            check(&ack)?;
        }
        // 空应答的 next_offset 可能大于请求位点（请求的位点已被清理）——照单全收
        next.insert(part, to);
    }
    Ok(())
}
```

`join` 负责合并分配，是上面三条约定的直接翻译：

```rust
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
```

## 5. 错误处理

错误应答形如 `{"type":"error","code":1002,"message":"…"}`，`message` 是人可读的原因。

| 错误码 | 含义 | 客户端动作 |
|--------|------|-----------|
| 1001 | topic 不存在（Connect / Fetch 等；生产会自动建题） | 修代码或配置，不重试 |
| 1002 | 分区不存在或越界 | 修分区号，不重试 |
| 1003 | 位点或时间戳非法（负数等） | 不重试 |
| 1004 | 提交者不是该组成员（会话已失效） | 重新 CONNECT |
| **1006** | 服务端存储读写失败（磁盘 I/O 错误） | 指数退避重试并告警；通常需要运维介入 |
| **1007** | 消息无法解析、参数非法，或请求无法执行 | 看 `message`：缺字段、类型不认识（客户端与服务端版本不匹配）等多为客户端问题，不重试 |
| **1010** | FETCH 的分区已不归本成员 | 重新 CONNECT 并合并分配，静默处理 |
| 1011 | topic / 组名非法（只允许 `[A-Za-z0-9._-]`，最长 255） | 不重试 |
| 1012 | 未认证（连接保持） | 补发 AUTH，或 token 刚被轮换，用新 token 重连 |
| 1013 | token 无效 | 停止重试并告警——重试不会变好 |
| 1014 | 没有权限 | 停止重试并告警——ACL 配置问题 |
| 1015 | 数据盘超过水位线，拒绝写入 | 退避重试（如 30 秒），同时通知运维；读不受影响 |
| 1016 | 本节点不接受写入（standby 或已被围栏） | 把生产指向主节点地址 |
| 1017 | 该身份的流量配额耗尽 | 指数退避重试，令牌桶会回填；持续出现请找运维调额 |

通用原则：

- **连接级问题**（断线、1012、1016）→ 重连并退避（1 秒起指数增长，上限 30 秒），重连后
  重新 AUTH、重新 CONNECT；没提交的消息会被重拉，这是预期行为。
- **可重试的服务端状态**（1006、1015、1017）→ 退避重试。
- **需要重新入组**（1004、1010）→ 重新 CONNECT。
- **其余**是客户端 bug 或配置问题，重试没有意义，应让错误冒泡到日志和告警里。

1005、1008、1009 三个码保留未用，当前版本不会返回。

## 6. 认证与 TLS

服务端启用认证（`auth.enabled: true`）后，**连接的第一条消息必须是 `auth`**：

```json
→ {"type":"auth","token":"<你的 token>"}
← {"type":"auth_ok","principal":"cdc-producer"}
```

- 未认证就发别的消息 → 1012（连接不断开，可以补发 AUTH）；token 错 → 1013；认证通过
  但没有权限 → 1014。
- 服务端没启用认证时不要发 AUTH（会得到 1007）。token 建议从环境变量或密钥管理读取，
  不要写进代码。
- 各类操作需要的权限（`op:resource:pattern`，在服务端的 `auth.rules` 里配置）：

| 操作 | 所需权限 |
|------|----------|
| Produce / ProduceBatch（含自动建题） | `write:topic:{topic}` |
| Connect、Fetch | `read:topic:{topic}` + `read:group:{group}` |
| Commit | `write:group:{group}` |
| Heartbeat、GetGroupOffsets | `read:group:{group}` |
| Dlq | `write:topic:{topic}.dlq` |
| OffsetForTime | `read:topic:{topic}` |
| CreateTopic、CompactTopic | `admin:topic:{topic}` |
| ListTopics | `admin:cluster` |

- 服务端可以另开一个 TLS 监听端口（`server.tls.bind_address`），协议完全相同，只是传输
  层换成 TLS。用系统信任链校验证书；自签证书的跳过校验选项只应用于测试。

> **不启用认证意味着完全信任网络**：能连上端口的任何客户端都可以执行全部操作，包括
> 建题、压实、主备提升这类管理操作（围栏只对声明了备节点的灾备主节点生效，见
> [灾备与仲裁](./07-disaster-recovery.md)）。请只在受信网络内不启用认证。

## 7. 可选能力

### 7.1 落盘确认（acks=2）

缺省情况下消息写入操作系统的 page cache 后就应答：进程崩溃不丢数据，掉电最多丢失最后一个
刷盘周期（缺省 1 秒）内的消息。对掉电也不能丢的数据，在 Produce / ProduceBatch 请求里加
`"acks": 2`，服务端对数据文件执行 fsync 之后才应答。

fsync 是毫秒级的操作，务必攒批摊薄——吞吐约等于"每秒 fsync 次数 × 批大小"。100 条一批
单连接约 2.3 万条/秒，批越大越接近线性提升。两种等级可以在同一连接、同一分区里混用。

### 7.2 按时间点回放

想知道"某个时刻之后的消息从哪条开始"，用 `offset_for_time`：

```json
→ {"type":"offset_for_time","topic":"orders","partition":0,"timestamp_ms":1737936000000}
← {"type":"offset_for_time_ok","topic":"orders","partition":0,"timestamp_ms":1737936000000,
   "offset":123456,"match_timestamp":1737936000421}
```

拿到 `offset` 后走正常的 FETCH。没有满足条件的数据时 `offset` 为 `null`，此时可以从最新
水位起等待新数据。最新水位用 `list_topics` 应答里的 `latest_offsets[partition] + 1`
（分区为空时是 `-1`，从 0 开始）。

### 7.3 死信队列（DLQ）

一条消息重试耗尽后，把它转进死信 topic，分区得以继续推进：

```json
→ {"type":"dlq","topic":"orders","partition":0,"offset":42,"group":"etl",
   "reason":"schema mismatch","retry_count":3}
← {"type":"dlq_ack","dlq_topic":"orders.dlq","partition":0,"offset":7,"status":"ok"}
```

客户端只需要报告位置和原因，消息体由服务端从存储里直接搬运到 `orders.dlq`（分区号保持
一致）。死信 topic 是普通 topic，用普通消费者查看或回放。之后正常提交位点、继续推进。

### 7.4 二进制线格式（热路径可选）

JSON 足以工作，也能达到每秒几十万条。追求极限吞吐时，生产与拉取两类热路径消息可以换成
二进制线格式——**无需握手**，帧内 payload 的首字节就是格式开关（`{` 即 JSON），两种格式
可以在同一条连接里混用。

| 类型码 | 方向 | 消息 |
|--------|------|------|
| `0x01` / `0x07` | → | Produce（`0x07` = 落盘确认） |
| `0x02` / `0x08` | → | ProduceBatch（`0x08` = 落盘确认） |
| `0x03` / `0x04` | ← | ProduceAck / ProduceBatchAck |
| `0x05` | → | Fetch |
| `0x06` | ← | FetchResponse |
| `0x0E` / `0x0F` | → / ← | LZ4 压缩的 ProduceBatch / FetchResponse |
| `0x10` | ← | Span 直通的 FetchResponse |

字段约定：整数是大端定宽；名字串（topic / group / client_id）是 `u8 长度 + UTF-8 字节`；
key 是 `i32 长度（-1 = 无）+ 字节`；value 是 `u32 长度 + 原始字节`。逐字节布局见
[传输协议 §1.4](./02-protocol.md) 与 [`src/protocol/binfmt.rs`](../src/protocol/binfmt.rs)。

实现时注意：

- **应答跟随请求的格式**：二进制请求收到二进制应答；错误与管理类应答恒为 JSON。客户端
  解析应答同样按首字节区分。
- 二进制应答不带 topic / partition，客户端自己记得刚才问了什么。
- 落盘确认不靠字段而靠类型码：`0x07` / `0x08` 的布局与 `0x01` / `0x02` 逐字节相同。
- 服务端不校验二进制 value 是否为合法 JSON——这是发送方的契约，请保证写入的是合法
  JSON 字节，否则读回时才会报错。
- 畸形的二进制帧整帧拒绝并回 1007，不会写入任何一条。

### 7.5 LZ4 传输压缩

跨机房、慢速网络下可以压缩记录块。生产方向随时可用：记录块整体用 LZ4 压缩后以 `0x0E`
发送（前缀字段保持明文），服务端总是接受。拉取方向需要先在连接上协商：

```json
→ {"type":"compression","codecs":["lz4"]}
← {"type":"compression_ok","codec":"lz4"}
```

协商后 FETCH 应答**逐帧自适应**：记录块满 1KB 且压缩后能省下 12.5% 以上才用 `0x0F`，
否则仍是 `0x06`——客户端两种帧都要能解析。服务端不认识的算法返回 1007，连接保持。

### 7.6 Span 直通应答

拉取路径还能再省一步：协商后，服务端把日志段里的原始记录字节整段直接放进应答（`0x10`），
不再逐条重新组帧，消费侧的服务端 CPU 成本显著下降。

```json
→ {"type":"span_fetch","enable":true}
← {"type":"span_fetch_ok","enabled":true}
```

记录布局与 `0x06` 相同，只是每条前面多了 8 个字节（4 字节帧长 + 4 字节 CRC32，可顺手
校验完整性），并按日志段分成若干连续块。`0x10` 恒不压缩，与压缩同时协商时以 Span 为先。
官方 Rust SDK 与 Java 客户端都已内置这一能力，自研客户端在需要压榨拉取吞吐时再实现它。

## 8. 性能要点

- **攒批**：一批 100 条左右是性价比最高的档位。单连接逐条生产约 7 万条/秒；100 条一批，
  JSON 格式约 110 万条/秒，二进制线格式 200 万条/秒以上。
- **多连接并行**：一条连接只有一个在途请求。生产端按分区开多条连接；消费端靠消费组的
  多个成员天然并行。
- **长轮询**：追平后用 `wait_ms` 等待，而不是短间隔空转。
- **拉取窗口**：`max_bytes` 取 1MB 左右；跨机房高延迟链路调大。
- **落盘确认要攒批**：见 [§7.1](#71-落盘确认acks2)。
- **热路径用二进制格式**，拉取侧再叠加 Span 直通：服务端每条消息的处理成本可以降到
  1 微秒以内。参考数据见 [README 的性能一节](../README.md#性能)。

## 9. 自检清单

实现完之后逐项核对——每一条都对应一个真实会出问题的地方：

**连接与组**

- [ ] 收包按长度切帧，正确处理半包与一次多帧
- [ ] 一条连接同一时刻只有一个在途请求；应答位置可能出现 `error`
- [ ] `client_id` 组内唯一，且不会用同一个 `client_id` 加入两个组
- [ ] 心跳与数据流解耦，间隔不超过 10 秒
- [ ] 每 30 秒重新 CONNECT 一次（分配同步）
- [ ] 收到 1010 / 1004 后重新 CONNECT，并按三条约定合并分配
- [ ] 断线后指数退避重连，重新 AUTH、重新 CONNECT

**位点**

- [ ] 提交的是"下一条要读的位点"（`next_offset`）
- [ ] 处理失败不提交；下游能容忍重复（at-least-once）
- [ ] 不假设 offset 连续，不用"第一条 + 条数"推进游标
- [ ] 分区易主后不再替它提交

**参数**

- [ ] 生产前 topic 已按需要的分区数建好（否则只有单分区）
- [ ] 读超时大于 `wait_ms`
- [ ] 单帧大小不超过服务端的 `max_request_bytes`
- [ ] topic / 组名只含 `[A-Za-z0-9._-]`，最长 255

**互通验证**：用官方命令行工具交叉验证最省事——你的消费者去读 `qrelay-cli produce`
写入的消息，你的生产者写入后用 `qrelay-cli consume <topic> -g verify --from-beginning`
读回。两边结果一致，说明帧格式与位点语义都是对的。

## 10. Rust SDK

### 10.1 依赖与快速开始

```toml
[dependencies]
qrelay-sdk = { git = "https://github.com/qinwenhui/QRelay", tag = "v1.0.1" }
tokio = { version = "1", features = ["full"] }
```

```rust
use qrelay_sdk::{Admin, ConnectionOptions, ConsumerBuilder, Producer, SdkResult};

#[tokio::main]
async fn main() -> SdkResult<()> {
    let opts = ConnectionOptions::new("127.0.0.1:15367"); // 可链式设置 token / TLS / 压缩

    let mut admin = Admin::connect(&opts).await?;
    admin.create_topic("orders", 4).await?; // 幂等；已有数据不受影响

    let mut producer = Producer::connect(&opts).await?;
    producer.send("orders", Some("order-1"), br#"{"amount": 99}"#).await?; // 返回 offset
    producer.with_acks(2).send("orders", None, br#"{"amount": 42}"#).await?; // 落盘后确认

    let mut consumer = ConsumerBuilder::new("orders", "etl")
        .from_beginning() // 缺省从组已提交位点续读
        .connect(&opts)
        .await?;
    consumer
        .run(|rec| {
            println!("[p{} o{}] {}", rec.partition, rec.offset, rec.as_str());
            Ok(()) // Err = 中断循环（退出前提交已处理的进度）
        })
        .await?;
    Ok(())
}
```

完整示例：[`sdk/examples/quickstart.rs`](../sdk/examples/quickstart.rs)
（`cargo run --example quickstart --manifest-path sdk/Cargo.toml`）。

### 10.2 API 一览

| 类型 | 常用方法 | 说明 |
|------|----------|------|
| `ConnectionOptions::new(addr)` | `.with_token(t)` `.with_tls(insecure)` `.with_compression()` `.with_span()` | 连接选项；后两项分别协商 LZ4 传输压缩与 Span 直通应答，旧版本服务端不支持时自动降级 |
| `Producer::connect(&opts)` | `.send(topic, key, value)` `.send_to(topic, partition, key, value)` | 发送单条，返回 offset；`send` 在分区间轮询 |
| | `.send_batch(topic, partition, &records)` | 每条记录独立 key 的批量 |
| | `.send_values_lz4(topic, partition, key, &values)` | 同 key 大批量，LZ4 压缩帧 |
| | `.with_acks(2)` | 之后所有发送改为落盘后确认 |
| `ConsumerBuilder::new(topic, group)` | `.from_beginning()` `.from_latest()` `.from_offset(o)` `.from_timestamp_ms(ts)` | 起始位置；缺省从组已提交位点续读 |
| | `.client_id(id)` `.wait_ms(ms)` `.batch_bytes(n)` `.max_records(n)` | 身份、长轮询时长、拉取窗口、有界作业 |
| | `.auto_commit_interval(Some(dur))` `.assignment_refresh_interval(Some(dur))` | 自动提交周期、分配同步周期；传 `None` 关闭 |
| `Consumer` | `.run(\|rec\| …).await` `.stop_handle()` | 消费主循环；从另一个任务调用 `stop_handle().stop()` 让循环在当前批次收尾后退出 |
| `Admin::connect(&opts)` | `.create_topic(t, n)` `.create_compact_topic(t, n)` `.list_topics()` `.list_groups(t)` `.group_offsets(t, g)` | 建题、压实题、查询 |
| | `.compact_topic(t)` `.offset_for_time(t, p, ts)` `.promote(reason)` | 手动压实、按时间查位点、计划内主备切换 |

### 10.3 运行语义

SDK 替你处理了本文第 4 节的全部细节，缺省值如下：

| 行为 | 缺省 |
|------|------|
| 心跳 | 每 10 秒，与数据流解耦 |
| 分配同步 | 每 30 秒重新 CONNECT 一次（`assignment_refresh_interval(None)` 关闭） |
| 自动提交 | 每 1 秒提交"已处理"的位点；`auto_commit_interval(None)` 则只在 `run` 退出时提交一次 |
| 长轮询 | 其余分区都追平后，FETCH 挂在服务端等新消息，`wait_ms` 缺省 500 |
| 拉取窗口 | 每次 FETCH 最多 1MB |
| 断线自愈 | 网络错误不会让 `run` 返回：指数退避（1 秒起、上限 30 秒）重建连接并重新入组，内存里的位点与投递计数跨会话保留 |
| 重平衡 | 收到 1010 自动重新 CONNECT 并合并分配 |
| 投递语义 | at-least-once；处理回调返回 `Err` 会中断 `run`，退出前提交已处理的进度 |

两个使用上的提醒：

- `run` 返回后连接仍然持有分区。换新的消费者实例之前，先 drop 旧的并等它断开——否则
  新实例只能从旧实例那里抢到一半分区。
- `Producer` 不指定分区时在分区间轮询，分区数在首次发送时发现并缓存。topic 之后扩充了
  分区，重建 `Producer` 即可让新分区参与轮询。

### 10.4 错误处理

库 API 返回可编程匹配的 [`SdkError`](../sdk/src/error.rs)：

| 变体 | 含义 |
|------|------|
| `Server { code, message }` | 服务端返回的错误，`code` 即本文第 5 节的错误码 |
| `Auth(String)` | 认证失败（1013） |
| `Io(std::io::Error)` | 网络 / TLS I/O 错误 |
| `Closed` | 连接被服务端关闭 |
| `Protocol(String)` | 线格式解析失败，或传入的值不合法 |

```rust
match producer.send("orders", None, payload).await {
    Ok(offset) => { /* ... */ }
    Err(e) if e.is(1015) || e.is(1006) => { /* 服务端暂时不可写：退避后重试 */ }
    Err(e) if e.is(1013) || e.is(1014) => { /* 认证 / 权限问题：重试无意义，告警 */ }
    Err(e) => return Err(e),
}
```

## 11. 常见问题

**消费者启动后一直拉不到消息？**
按顺序检查：组是否已经提交过靠后的位点（缺省从已提交位点续读，想从头读要显式指定起点）；
分区是否被同组的其他成员持有（成员数超过分区数时会有成员分不到分区）；是否因为漏发心跳
被清出了组（日志里会有 1010）。

**为什么会收到重复的消息？**
at-least-once 是有意的设计：处理成功后才提交，没提交就中断的那部分会被重拉。重平衡、断线
重连、服务端重启都会带来少量重复，下游按 offset 或业务键去重即可。

**消息是有序的吗？**
分区内严格有序，分区间不保证。需要保序的键由生产者落到同一分区。

**一条连接能订阅多个 topic 吗？**
一条连接在同一时刻是一个消费组的一个成员。要消费多个 topic，最简单的做法是每个
(topic, group) 一个连接；同组多 topic 也允许在同一连接上依次 CONNECT，但要把各 topic 的
分配和位点分开管理。

**topic 的分区数能改吗？**
只能增加：对已有 topic 再次 `create_topic` 并给出更大的分区数。消费者在下一次重新
CONNECT 时接管新分区。

**一条消息最大能有多大？**
受单帧上限约束，缺省 64MB（`server.max_request_bytes` 可调小），一批消息的总大小也算在内。
实际使用建议单条控制在百 KB 级以内。

**服务端重启期间会发生什么？**
连接会断开。客户端退避重连、重新 AUTH、重新 CONNECT，从已提交位点续读。已确认写入的
消息不会丢（`acks: 2` 的消息连掉电都不丢）。

**没有官方 SDK 的语言，JSON 够快吗？**
大多数场景够用。JSON 格式下单机也能达到每秒几十万条；到需要更高的吞吐时再把生产和
拉取两类热路径消息换成二进制线格式（[§7.4](#74-二进制线格式热路径可选)）。

## 12. 参考

- [传输协议](./02-protocol.md)：逐字段的规格、全量消息类型、二进制线格式布局
- [客户端接入手册](./10-client-integration.md)：接入路径选择、消息语义、错误码与重试策略速查
- [用户指南](./03-user-guide.md)：服务端安装、配置、认证与 ACL
- [`sdk/examples/raw_protocol.rs`](../sdk/examples/raw_protocol.rs)：不依赖 SDK 的完整参考实现
- [`sdk/examples/quickstart.rs`](../sdk/examples/quickstart.rs)：Rust SDK 示例
- [`src/protocol/binfmt.rs`](../src/protocol/binfmt.rs)：二进制线格式的权威定义
