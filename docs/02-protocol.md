# QRelay 传输协议文档

## 1. 协议概述

### 1.1 通信模式

- **传输层**: TCP
- **协议格式**: Length-Prefixed，payload 双格式（JSON / 二进制，v0.5 起按帧内首字节自动识别）
- **连接模式**: 长连接（保持连接复用）

### 1.2 帧格式

```
┌────────────────────────────────────────────────────────┐
│  Frame = [Length (4 bytes)] + [Payload]               │
└────────────────────────────────────────────────────────┘
```

| 字段 | 类型 | 说明 |
|------|------|------|
| Length | u32 (Big Endian) | Payload 字节数（不含 Length 本身），缺省上限 64MB（可经 `server.max_request_bytes` 调小；超限先回 1007 再关闭连接） |
| Payload | bytes | JSON 编码的消息体（首字节 `{` = 0x7B），或二进制线格式（首字节 0x01-0x08 / 压缩码 0x0E-0x0F，见 §1.4） |

> 其他连接级限制：并发连接数受 `server.max_connections` 限制（0 = 不限制），满员时新连接直接关闭。
>
> **无法解析的消息**（JSON 不合法、缺必填字段、未知消息类型、二进制帧截断）：服务端回
> `error` 1007 并说明原因，**连接保持**，可以继续发送后续请求。新客户端向老服务端发送
> 它尚不认识的消息类型时，得到的同样是 1007——客户端应据此降级，而不是断线重连。

### 1.3 消息结构（JSON 格式）

所有 JSON 消息通过 `type` 字段区分消息类型。

```json
// 示例：生产消息
{
  "type": "produce",
  "topic": "order-events",
  "partition": 0,
  "key": "order-12345",
  "value": {"order_id": "12345", "amount": 99.99}
}
```

### 1.4 二进制线格式（热路径高性能格式）

JSON 为兼容格式（全量消息）；二进制仅覆盖热路径消息，解析是定宽
字段 + 长度前缀的游标推进（无 JSON 语法扫描/UTF-8 校验/数字格式化，
实测 produce-batch 单连接 +109%、fetch +232~378%）。**无握手**：帧内
payload 首字节即格式开关——`{`（0x7B）走 JSON，`0x01-0x08` 与压缩码
`0x0E/0x0F` 走二进制（该字节同时是消息类型码；类型码避开 0x09-0x0D
JSON 合法空白，未知首字节交给 JSON 解析器报错，语义与旧版一致）。**应答跟随请求格式**：
二进制请求收到二进制应答（错误与管理类应答除外，恒 JSON）；客户端解
析响应同样按首字节识别。

字段编码约定：整数大端定宽（u8/i32/u32/i64）；名字串（topic/group/
client_id，服务端校验 ≤255）= `u8 长度 + UTF-8 字节`；key = `i32 长度
（-1 = 无）+ 字节`（与磁盘记录一致）；value = `u32 长度 + 原始字节`
（**生产侧不校验 JSON/UTF-8**，契约：发送方保证合法 JSON 字节，读回时
兜底校验）。

```text
Produce(0x01)        : u8 tlen, topic, i32 partition, i32 klen(-1=无), key, u32 vlen, value
ProduceBatch(0x02)   : u8 tlen, topic, i32 partition, u32 count,
                       { i32 klen, key, u32 vlen, value } × count
ProduceAck(0x03)     : u8 status(0=ok/1=err), i64 offset
ProduceBatchAck(0x04): u8 status, i64 first_offset, u32 count   // offsets ≡ first..first+count
Fetch(0x05)          : u8 tlen, topic, i32 partition, i64 offset, i32 max_bytes,
                       u8 glen, group, u8 clen, client_id
                       [, i32 wait_ms]   // v0.6 长轮询：wait_ms>0 才追加；v0.5 帧（无尾）= wait_ms 0
FetchResponse(0x06)  : u8 tlen, topic, i32 partition, i64 next_offset, u32 count,
                       { i64 offset, i64 timestamp, i32 klen(-1=无), key, u32 vlen, value } × count
ProduceDurable(0x07)      : 布局同 Produce(0x01)——acks=2（fsync 后应答，v0.6.2）
ProduceBatchDurable(0x08) : 布局同 ProduceBatch(0x02)——acks=2（fsync 后应答，v0.6.2）
ProduceBatchLZ4(0x0E)     : 前缀同 0x02，记录块整体 LZ4 压缩（v0.8 传输压缩，见 §3.14）
FetchResponseLZ4(0x0F)    : 前缀同 0x06，记录块整体 LZ4 压缩（v0.8 传输压缩，见 §3.14）
```

要点：
- 二进制应答不回带 topic/partition（请求-应答严格配对，客户端自己知道
  问了什么）；ProduceBatchAck 的 offsets 恒连续（同分区顺序分配），
  只传 first+count 由客户端展开
- **持久化等级（v0.6.2）**：生产类消息的持久化等级由**类型码**表达——
  0x01/0x02 即 acks=1（write 落 page cache 即应答），0x07/0x08 即 acks=2
  （追加后 fsync 完成才应答）；两者布局逐字节同构，仅首字节类型码不同，
  v0.5 老帧字节级不变。0x07/0x08 是控制字符（BEL/BS），不在 JSON 合法
  前导区，与格式开关无冲突。durable 的应答仍复用 0x03/0x04
- 畸形帧（截断/尾部多余/长度与 count 不符）整帧 PROTOCOL_ERROR（1007），
  与 JSON 畸形同语义
- 权威实现与布局注释：`src/protocol/binfmt.rs`（含构建器
  `build_produce` / `build_produce_batch` / `build_fetch` 与解析
  `parse_server`，客户端可直接复用）

## 2. 消息类型一览

### 2.1 客户端 → Broker 消息

| 消息类型 | 用途 | 必填字段 |
|----------|------|----------|
| `produce` | 生产消息 | topic, partition, value（可选 acks，缺省 1） |
| `produce_batch` | 批量生产消息 | topic, partition, messages[]（可选 acks，缺省 1） |
| `connect` | 消费者连接 | topic, group, client_id |
| `fetch` | 拉取消息 | topic, partition, offset, max_bytes, group, client_id |
| `commit` | 提交消费进度 | topic, partition, group, client_id, offset |
| `list_topics` | 列出所有 Topic | - |
| `create_topic` | 创建 Topic | topic, partitions |
| `list_groups` | 列出消费组 | topic |
| `get_group_offsets` | 获取消费组 offset | topic, group |
| `heartbeat` | 心跳保活 | group, client_id |
| `auth` | 认证（v0.6，auth 启用时为连接首消息） | token |
| `dlq` | 死信投递（v0.6.3，仅 JSON） | topic, partition, offset, group |
| `compression` | 传输压缩协商（v0.8，仅 JSON，连接级） | codecs[] |
| `offset_for_time` | 按时间查 offset（v0.8，仅 JSON） | topic, partition, timestamp_ms |
| `compact_topic` | 手动触发日志压实（v0.8，仅 JSON） | topic |
| `promote` | 提升本节点为主（v0.9，仅 JSON） | reason（可选） |
| `demote` | 仲裁围栏指令（v0.9，仅 JSON） | cluster_id, term, new_primary |

> 上表为 JSON 格式的 `type` 字段。其中 `produce` / `produce_batch` / `fetch`
> 三类热路径另有二进制线格式（同语义、字段布局见 §1.4），服务端逐帧自动识别，
> 高性能客户端建议优先使用。

### 2.2 Broker → 客户端消息

| 消息类型 | 用途 | 主要字段 |
|----------|------|----------|
| `produce_ack` | 生产确认 | topic, partition, offset, status |
| `produce_batch_ack` | 批量生产确认 | topic, partition, offsets[], status |
| `connect_ok` | 连接成功 | topic, assignments[] |
| `fetch_response` | 拉取响应 | topic, partition, next_offset, messages |
| `commit_ack` | 提交确认 | status |
| `topics_list` | Topic 列表 | topics[], cluster_term（v0.9） |
| `create_topic_ack` | 创建结果 | topic, partitions, status |
| `groups_list` | 消费组列表 | groups[] |
| `group_offsets` | 消费组 offset | topic, group, offsets[] |
| `heartbeat_ack` | 心跳响应 | - |
| `auth_ok` | 认证成功（v0.6） | principal |
| `dlq_ack` | 死信投递确认（v0.6.3） | dlq_topic, partition, offset, status |
| `compression_ok` | 压缩协商确认（v0.8） | codec |
| `offset_for_time_ok` | 按时间查 offset 结果（v0.8） | topic, partition, timestamp_ms, offset, match_timestamp |
| `compact_topic_ok` | 压实结果（v0.8） | topic, stats[] |
| `promote_ok` | 提升结果（v0.9） | term, fenced, message |
| `demote_ok` | 围栏结果（v0.9） | accepted, term, role |
| `error` | 错误响应 | code, message |

## 3. 消息详解

### 3.1 Produce (生产消息)

**客户端请求**:

```json
{
  "type": "produce",
  "topic": "order-events",
  "partition": 0,
  "key": "order-12345",
  "value": {"order_id": "12345", "amount": 99.99}
}
```

| 字段 | 类型 | 必填 | 说明 |
|------|------|------|------|
| topic | string | ✅ | Topic 名称。不存在时自动创建**单分区** topic（需要多分区请先 `create_topic`） |
| partition | integer | ✅ | 分区号（0-based，必填）。越界或为负 → 1002 |
| key | string | ❌ | 消息键。服务端不用它选分区（分区由请求指定）；压实 topic 按 key 保留最新版本 |
| value | 任意 JSON | ✅ | 消息内容，按原始字节存储、原样透传给消费者（对象、数组、字符串、数字均可；压实 topic 里 `null` 表示删除标记） |
| acks | integer | ❌ | 持久化等级（v0.6.2）：`1` = write 落 page cache 即应答（缺省）；`2` = 追加后 fsync 完成才应答（掉电不丢）。非法值 → 1007 |

> 消息时间戳由服务端在接收时赋值（epoch 毫秒），请求里携带的 `timestamp` 会被忽略；
> 分区内的 offset 由服务端顺序分配，从 0 起。

> **持久化等级语义（v0.6.2，Produce/ProduceBatch 通用）**：
> - `acks=1`（缺省）：与 v0.5 及之前完全一致——write() 落 page cache 即应答，
>   掉电最多丢一个 flush 周期的数据（默认 1s），进程崩溃不丢（OS 持有数据）
> - `acks=2`（durable）：应答前对**数据文件** fsync，掉电不丢（索引可再生，
>   打开时校验兜底）；代价是
>   每次 fsync 的延迟（实测参考盒 ~4ms），**必须攒批摊薄**（吞吐 = fsync 频率 × 批大小）
> - 二进制线格式中 acks=2 用独立类型码表达：`0x07`（单条）/`0x08`（批量），
>   布局与 0x01/0x02 逐字节同构；JSON 格式则显式带 `"acks": 2` 字段
> - 服务端配置 `storage.sync_write: true`（全局逐条 fsync）时，acks=1 行为
>   与 acks=2 一致（durable 不再额外同步）

**Broker 响应**:

```json
{
  "type": "produce_ack",
  "topic": "order-events",
  "partition": 0,
  "offset": 42,
  "status": "ok"
}
```

| 字段 | 类型 | 说明 |
|------|------|------|
| topic | string | Topic 名称 |
| partition | integer | 分区号 |
| offset | integer | 消息分配的 offset |
| status | string | `ok` 或 `error` |

---

### 3.2 ProduceBatch (批量生产消息)

**客户端请求**:

```json
{
  "type": "produce_batch",
  "topic": "order-events",
  "partition": 0,
  "messages": [
    {"key": "order-1", "value": {"order_id": "1"}},
    {"key": "order-2", "value": {"order_id": "2"}},
    {"key": "order-3", "value": {"order_id": "3"}}
  ]
}
```

| 字段 | 类型 | 必填 | 说明 |
|------|------|------|------|
| topic | string | ✅ | Topic 名称 |
| partition | integer | ✅ | 分区号 |
| messages | array | ✅ | 消息批次，每条消息包含 key 和 value |
| acks | integer | ❌ | 持久化等级（v0.6.2），作用于整批；语义同 §3.1 |

**Broker 响应**:

```json
{
  "type": "produce_batch_ack",
  "topic": "order-events",
  "partition": 0,
  "offsets": [42, 43, 44],
  "status": "ok"
}
```

| 字段 | 类型 | 说明 |
|------|------|------|
| topic | string | Topic 名称 |
| partition | integer | 分区号 |
| offsets | array | 每条消息分配的 offset 列表 |
| status | string | `ok` 或 `error` |

---

### 3.3 Connect (消费者连接)

> **重要**: Broker 通过 **Steal-Half 算法** 将 Topic 的分区分配给消费组内的消费者：
> - 新消费者从**最早注册且有多余分区（>1）**的消费者抢 `floor(其分区数/2)` 个分区
> - 如果没有消费者有多余分区，新消费者获得空分配
> - 消费者注销时，释放的分区按 FIFO 顺序分配给等待中的消费者

**客户端请求**:

```json
{
  "type": "connect",
  "topic": "order-events",
  "group": "order-processor",
  "client_id": "consumer-001"
}
```

| 字段 | 类型 | 必填 | 说明 |
|------|------|------|------|
| topic | string | ✅ | 订阅的 Topic（不存在 → 1001） |
| group | string | ✅ | 消费组名称 |
| client_id | string | ✅ | 成员标识，在消费组内必须唯一 |

> - 同一 `client_id` 重复 CONNECT 等价于心跳，返回当前分配（§6.4）
> - 同一 `client_id` 不能同时属于两个消费组：已在其他组注册时返回 1007，`message` 说明原因。
>   同一组内订阅多个 topic 则是允许的，各 topic 的分配互相独立

**Broker 响应**:

```json
{
  "type": "connect_ok",
  "topic": "order-events",
  "assignments": [
    {"partition": 0, "last_offset": 100},
    {"partition": 2, "last_offset": 200}
  ]
}
```

| 字段 | 类型 | 说明 |
|------|------|------|
| topic | string | 分配的 Topic |
| assignments | array | 分区分配列表 |

**PartitionAssignment 结构**:

| 字段 | 类型 | 说明 |
|------|------|------|
| partition | integer | 分配的分区号 |
| last_offset | integer | 该分区上消费组已提交的 offset（若无提交则为 0） |

**分配示例（4分区）**:

| 消费者 | 分配结果 | 说明 |
|--------|----------|------|
| A 注册 | [0,1,2,3] | 第一个获得全部分区 |
| B 注册 | B: [2,3], A: [0,1] | B 从 A 抢后半部分 |
| C 注册 | C: [1], A: [0], B: [2,3] | C 从 A 抢 1 个 |
| D 注册 | D: [3], B: [2], C: [1], A: [0] | D 从 B 抢 1 个 |
| E 注册 | E: [] | 无分区可抢，获得空分配 |

---

### 3.4 Fetch (拉取消息)

> **分区所有权验证**: Fetch 请求必须包含 `group` 和 `client_id`。
> 如果请求的分区不归当前消费者所有（如重平衡后被窃取），Broker 返回**错误 1010 NOT_PARTITION_OWNER**，
> 客户端应重新 CONNECT 刷新分区分配。

**客户端请求**:

```json
{
  "type": "fetch",
  "topic": "order-events",
  "partition": 0,
  "offset": 100,
  "max_bytes": 8192,
  "group": "order-processor",
  "client_id": "consumer-001",
  "wait_ms": 500
}
```

| 字段 | 类型 | 必填 | 说明 |
|------|------|------|------|
| topic | string | ✅ | Topic 名称 |
| partition | integer | ✅ | 分区号 |
| offset | integer | ✅ | 起始 offset（非负）。大于当前水位时返回空列表，`next_offset` 等于请求值 |
| max_bytes | integer | ✅ | 本次返回记录的字节预算；跨过预算边界的那一条仍然返回（保证单条消息比预算大时也能前进）。`0` 返回空列表 |
| group | string | ✅ | 消费组名称（用于分区所有权验证） |
| client_id | string | ✅ | 客户端标识（用于分区所有权验证） |
| wait_ms | integer | ❌ | 长轮询等待毫秒数（v0.6，缺省 0）：无新消息时服务端挂起本次请求至多 wait_ms，期间有新写入立即唤醒返回——拉模式拿到推模式的低延迟，客户端不再空转轮询。上限 60000 |

**Broker 响应**:

```json
{
  "type": "fetch_response",
  "topic": "order-events",
  "partition": 0,
  "next_offset": 105,
  "messages": [
    {
      "offset": 100,
      "key": "order-12345",
      "value": {"order_id": "12345"},
      "timestamp": 1704067200000
    },
    {
      "offset": 101,
      "key": "order-12346",
      "value": {"order_id": "12346"},
      "timestamp": 1704067200001
    }
  ]
}
```

| 字段 | 类型 | 说明 |
|------|------|------|
| topic | string | Topic 名称 |
| partition | integer | 分区号 |
| next_offset | integer | 下一条消息的起始 offset。有数据时 = 最后一条的 offset + 1；无数据时 = 请求值与最早可用位点中的较大者（请求的位点已被清理时，据此跳到现存数据） |
| messages | array | 消息列表（可能为空） |

**特殊情况 - 分区不属于该消费者**:

当 `group` + `client_id` 验证该分区不归当前消费者所有时（如重平衡后分区被窃取），Broker 返回错误 **1010 NOT_PARTITION_OWNER**（非空响应——返回空消息列表会让客户端无法区分"没数据"与"不归你管"，造成分区停摆）：

```json
{
  "type": "error",
  "code": 1010,
  "message": "Partition 0 not owned by this consumer, please re-CONNECT"
}
```

客户端收到 1010 后应重新 CONNECT 刷新分区分配。空消息列表（`messages: []`）只表示"该分区当前无新消息"，配合 `wait_ms` 长轮询使用可同时消除空转轮询。

---

### 3.5 Commit (提交消费进度)

**客户端请求**:

```json
{
  "type": "commit",
  "topic": "order-events",
  "partition": 0,
  "group": "order-processor",
  "client_id": "consumer-001",
  "offset": 105
}
```

| 字段 | 类型 | 必填 | 说明 |
|------|------|------|------|
| topic | string | ✅ | Topic 名称 |
| partition | integer | ✅ | 分区号 |
| group | string | ✅ | 消费组名称 |
| client_id | string | ✅ | 客户端标识 |
| offset | integer | ✅ | 已消费到的最新 offset + 1 |

> `offset` 是"下一条要消费的位点"。提交者必须是该消费组的注册成员（否则 1004），位点不能为负
> （1003）。服务端**不校验分区所有权**——所以分区易主后不要再替它提交，迟到的旧进度会把
> 新属主的位点回拨（§6.4）。

**Broker 响应**:

```json
{
  "type": "commit_ack",
  "status": "ok"
}
```

---

### 3.6 ListTopics (列出 Topic)

**客户端请求**:

```json
{
  "type": "list_topics"
}
```

**Broker 响应**:

```json
{
  "type": "topics_list",
  "topics": [
    {
      "name": "order-events",
      "partitions": 3,
      "latest_offsets": [100, 200, 150]
    },
    {
      "name": "user-logs",
      "partitions": 2,
      "latest_offsets": [500, 480]
    }
  ]
}
```

---

### 3.7 CreateTopic (创建 Topic)

**客户端请求**:

```json
{
  "type": "create_topic",
  "topic": "new-topic",
  "partitions": 3,
  "compact": true
}
```

| 字段 | 类型 | 必填 | 说明 |
|------|------|------|------|
| topic | string | ✅ | Topic 名称 |
| partitions | integer | ✅ | 分区数（1..=1024，否则 1007） |
| compact | boolean | ❌ | 启用日志压实（v0.8，缺省 false）：topic 变为"每 key 只留最新版"的压实 topic，语义详见 §3.16。老服务端缺省忽略未知字段，行为不变 |

> **幂等与扩容**：topic 已存在时不影响已有数据——`partitions` 不大于现有分区数则跳过；
> 大于现有分区数则**扩充**（只增不减）。应答里的 `partitions` 是请求值，实际分区数以
> `list_topics` 为准。压实只能在创建时或之后开启，不能关闭。

**Broker 响应**:

```json
{
  "type": "create_topic_ack",
  "topic": "new-topic",
  "partitions": 3,
  "status": "ok"
}
```

---

### 3.8 ListGroups (列出消费组)

**客户端请求**:

```json
{
  "type": "list_groups",
  "topic": "order-events"
}
```

**Broker 响应**:

```json
{
  "type": "groups_list",
  "groups": [
    {
      "name": "order-processor",
      "topic": "order-events",
      "offsets": [
        {"partition": 0, "offset": 100},
        {"partition": 1, "offset": 200},
        {"partition": 2, "offset": 150}
      ]
    }
  ]
}
```

---

### 3.9 GetGroupOffsets (获取消费组 Offset)

**客户端请求**:

```json
{
  "type": "get_group_offsets",
  "topic": "order-events",
  "group": "order-processor"
}
```

**Broker 响应**:

```json
{
  "type": "group_offsets",
  "topic": "order-events",
  "group": "order-processor",
  "offsets": [
    {"partition": 0, "offset": 100},
    {"partition": 1, "offset": 200},
    {"partition": 2, "offset": 150}
  ]
}
```

---

### 3.10 Heartbeat (心跳)

**客户端请求**:

```json
{
  "type": "heartbeat",
  "group": "order-processor",
  "client_id": "consumer-001"
}
```

**Broker 响应**:

```json
{
  "type": "heartbeat_ack"
}
```

> FETCH / COMMIT 不刷新成员的存活时间，消费者必须独立按周期发心跳（超过 60s 未心跳会被
> 清出消费组并释放分区）。应答恒为 `heartbeat_ack`——成员已被清理时也一样，会话失效会在
> 后续 FETCH 时以 1010 暴露出来。

---

### 3.11 Error (错误响应)

当发生错误时，Broker 返回：

```json
{
  "type": "error",
  "code": 1001,
  "message": "Topic not found"
}
```

错误应答恒为 JSON（即使请求是二进制格式），并且可能出现在任何请求的应答位置，客户端解析时应始终容忍。

---

### 3.12 Auth (认证)

服务端启用 `auth.enabled: true` 时，连接的**第一个消息**必须是 AUTH：

```json
{
  "type": "auth",
  "token": "your-token"
}
```

**Broker 响应**（认证成功）:

```json
{
  "type": "auth_ok",
  "principal": "cdc-producer"
}
```

- 仅 JSON 线格式（管理类消息，非热路径）；
- token 命中 → 绑定身份（按连接记会话，断开自动注销），后续消息按身份的 ACL 规则鉴权；
- 未认证连接发其他消息 → **1012**（连接保持，可补发 AUTH）；
- 错 token → **1013**；
- 认证通过但消息所需权限无规则匹配 → **1014**。

**消息类型 → 所需权限**（规则格式 `op:resource:pattern`，详见 `config-auth-example.yaml`）：

| 消息 | 所需权限 |
|------|----------|
| Produce / ProduceBatch / ProduceBin / ProduceBatchBin | write:topic:{topic} |
| Connect | read:topic:{topic} + read:group:{group} |
| Fetch | read:topic:{topic} + read:group:{group} |
| Commit | write:group:{group} |
| Heartbeat | read:group:{group} |
| Dlq（v0.6.3） | write:topic:**{topic}.dlq**（派生名——精确规则不覆盖，前缀规则 `x*` 可同时覆盖） |
| OffsetForTime（v0.8） | read:topic:{topic} |
| CompactTopic（v0.8） | admin:topic:{topic} |
| ListTopics | admin:cluster |
| CreateTopic | admin:topic:{topic} |
| ListGroups | admin:topic:{topic} |
| GetGroupOffsets | read:group:{group} |

`auth.enabled: false`（默认）时整层短路零开销，行为与 v0.5 一致；
此时发 AUTH 会得到 1007（"auth is disabled"）。

**未启用认证 = 完全信任网络**：能连上端口的任何客户端都可以执行全部操作，包括管理类操作
（建题、压实、主备提升与围栏）。面向不可信网络时必须启用认证并配置 ACL。

---

### 3.13 Dlq (死信投递)

消费者对一条消息重试耗尽后，把它转入死信 topic。**消息体由服务端从存储
直读搬运**——客户端只报位置与失败上下文，不必把已拿到的消息体再发回来
（省一次上行；客户端甚至可以在丢弃消息体之后补发 DLQ）。

**客户端请求**（仅 JSON）:

```json
{
  "type": "dlq",
  "topic": "orders",
  "partition": 0,
  "offset": 42,
  "group": "order-processor",
  "reason": "schema mismatch",
  "retry_count": 3,
  "acks": 1
}
```

| 字段 | 类型 | 必填 | 说明 |
|------|------|------|------|
| topic | string | ✅ | 原 Topic 名称（消息所在） |
| partition | integer | ✅ | 原 partition |
| offset | integer | ✅ | 失败消息的 offset（必须命中现有消息） |
| group | string | ✅ | 报告失败的消费组（信封追溯字段，不做组注册校验） |
| reason | string | ❌ | 失败原因（缺省 ""，信封追溯字段） |
| retry_count | integer | ❌ | 已重试次数（缺省 0，客户端累计） |
| acks | integer | ❌ | 信封写入的持久化等级（v0.6.2 语义，缺省 1） |

**Broker 响应**:

```json
{
  "type": "dlq_ack",
  "dlq_topic": "orders.dlq",
  "partition": 0,
  "offset": 7,
  "status": "ok"
}
```

**服务端行为**：

- 死信 topic 恒为 `{topic}.dlq`；不存在则按**原 topic 分区数**自动创建
  （幂等），写入**与原消息相同的分区号**（回放工具可按分区映射回去）
- 写入的 value 是 JSON 信封（key 保留原消息 key）：
  `{original_topic, original_partition, original_offset, original_timestamp, group, retry_count, reason, dlq_timestamp, value}`——
  `value` 字段原样内嵌原始消息体（原始体非法 JSON 时退化为转义字符串，
  保证信封恒为合法 JSON）
- 读原消息用单条精确读取；offset 未写入或已被 retention 删除 → **1003**
- 写路径照过磁盘水位（超限 1015）；ACL 要求 `write:topic:{topic}.dlq`

**错误**：1001（原 topic 不存在）/ 1002（分区越界）/ 1003（offset 不命中）/
1007（非法 acks）/ 1011（名字非法）/ 1014（无 `{topic}.dlq` 写权限）/ 1015（水位）

**典型消费失败处理模式**（拉模式的天然重试）：

```
fetch(offset=N) → 处理失败 → 本地退避后重试（不 COMMIT，重新 fetch 同一 offset 即重试）
→ 重试耗尽 → 发 DLQ(topic, partition, N, group, reason, retry_count)
→ COMMIT(N+1) 继续推进（消息已安全落死信，不阻塞分区）
```

### 3.14 Compression (传输压缩协商)

字节受限链路（跨机房灾备复制、慢速消费者）下，压缩二进制线格式的**记录块**
换取 3–5 倍有效带宽。算法 LZ4 block（纯 Rust `lz4_flex`，解压 2–4 GB/s，
CPU 代价可忽略）。**只压缩记录块，帧前缀（类型码/名字/定宽字段）永远
明文**——路由与校验不需解压。

**协商**（连接级、仅 JSON、一次有效到断开）：

```json
→ {"type": "compression", "codecs": ["lz4"]}
← {"type": "compression_ok", "codec": "lz4"}
```

- 客户端按优先级声明算法列表，服务端选定回 `compression_ok`；列表中无
  服务端认识的算法 → **1007**（连接保持，可重发）
- 未协商的连接**永远收不到压缩帧**（v0.5 语义不变）；重复协商幂等
- 协商对**所有应答**生效于二进制 FETCH 应答；JSON 路径（管理/错误应答）
  永不压缩

**两个压缩帧**（与 0x02/0x06 前缀同构，类型码 0x0E/0x0F——控制字符区，
不在 JSON 合法前导区，双格式自动识别不受影响）：

```text
ProduceBatchLZ4(0x0E) : u8 tlen, topic, i32 partition, u32 count,
                        u32 raw_len, LZ4-block(0x02 的记录块)
FetchResponseLZ4(0x0F): u8 tlen, topic, i32 partition, i64 next_offset,
                        u32 count, u32 raw_len, LZ4-block(0x06 的记录块)
```

**逐帧自适应**（客户端两种帧都要认）：

- 记录块 < 1KB → 不压缩直接发 0x02/0x06（小帧压缩收益盖不过开销）
- 压缩后省不足 1/8 → 不压缩（高熵数据记录框架字节本身可压出零头，
  不值得两端 CPU）
- 生产方向（客户端 → 服务端 0x0E）**无需协商**：服务端总是接受并解压
  （老服务端收到 → "未知二进制消息类型" 拒绝或断连，客户端应回退）

**防解压炸弹**：`raw_len` 声明超过 128MB 直接拒帧（LZ4 解压按声明容量
分配，不设上限的恶意声明会先耗尽内存）。

**版本兼容**：

| 组合 | 行为 |
|------|------|
| 新客户端 → 老服务端 | Compression 得 1007 或断连 → 客户端回退不压缩 |
| 老客户端 → 新服务端 | 不发 Compression → 收到的全是未压缩帧，无感 |
| 新 standby → 老 primary | 复制任务协商失败自动重建未压缩会话（日志提示，功能无损） |

### 3.15 OffsetForTime (按时间查 offset)

给定目标时间戳（epoch 毫秒），服务端经 **`.tidx` 时间戳索引**定位该分区首条
`timestamp >= 目标` 的消息并返回其 offset——消费端拿 offset 走正常 FETCH，
实现"从某时刻开始消费"的时间点回放（对齐 Kafka `offsetsForTimes`）。

**请求**（仅 JSON）：
```json
{"type": "offset_for_time", "topic": "orders", "partition": 0, "timestamp_ms": 1737936000000}
```

**应答**：
```json
{"type": "offset_for_time_ok", "topic": "orders", "partition": 0,
 "timestamp_ms": 1737936000000, "offset": 123456, "match_timestamp": 1737936000421}
```

- `offset` = 首条命中消息的 offset；`match_timestamp` = 该消息的实际时间戳
  （服务端接收时间）；`timestamp_ms` 原样回显
- 分区无满足消息（目标晚于全部数据 / 空分区）→ `offset: null`，
  `match_timestamp: null`——客户端可从 latest 起等新数据

**实现与语义**：
- 记录本就带 timestamp（v2 记录格式 `offset:8B + timestamp:8B + …`），
  `.tidx` 是与 `.idx` 同规则的稀疏索引（每 index_interval 条一个 slot，
  `[timestamp: i64][offset: i64]`，与 `.idx` slot 同触发点成对写入）；
  查找 = 段间顺序推进 + 段内二分定位 + ≤ index_interval 条顺序扫，不持分片锁
- **offset 序优先**：时钟回拨造成局部乱序时仍返回 offset 最小的命中记录
- 语义保证：`FETCH(返回的 offset)` 拿到的第一条消息时间戳 ≥ 目标时间戳
- 升级兼容：旧数据无 `.tidx` 时打开自动重建（与 `.idx` 同策略，一次性扫描）
- CLI：`qrelay offset <topic> -p 0 -t <epoch-ms | RFC3339 | -1h 相对偏移>`

**错误**：1001（topic 不存在）/ 1002（分区越界含负数）/ 1003（timestamp_ms 为负）。
老服务端收到 → 1007（未知消息类型），连接保持。

### 3.16 CompactTopic (日志压实)

对**压实 topic**（创建时 `compact: true`）立即执行一轮压实：每个分区
扫描全部日志，**每个 key 只保留最新版本**，旧版本与到龄墓碑被物理删除
（对齐 Kafka log compaction 语义）。同步执行——应答返回时压实已落盘。

**请求**（仅 JSON）：
```json
{"type": "compact_topic", "topic": "cdc-orders"}
```

**应答**：
```json
{"type": "compact_topic_ok", "topic": "cdc-orders", "stats": [
  {"partition": 0, "records_scanned": 10000, "records_removed": 6210,
   "bytes_before": 4200000, "bytes_after": 1590000,
   "segments_removed": 3, "took_ms": 127}
]}
```

| stats 字段 | 说明 |
|------------|------|
| records_scanned | 本轮扫描的记录总数（含活跃段） |
| records_removed | 删除条数（旧版本 + 到龄墓碑） |
| bytes_before / bytes_after | 关闭段压实前后字节（净效果需多轮观察——活跃段只参与判定不重写） |
| segments_removed | 压实后整段为空被删除的段数 |
| took_ms | 本分区耗时 |

**压实语义**：
- **每 key 只留最新版**：offset 全局单调，key map 单遍扫描取 max；
  **无 key 记录永远保留**（不参与去重）
- **墓碑**（删除标记）= value 为空字节 ∨ JSON `null`：作为该 key 的
    最新版写入；压实时**龄 ≥ `compact_delete_retention_ms`（缺省 24h）的
    墓碑连同 key 一起物理删除**，未到龄墓碑保留（等待异步消费者看到删除）
- **offset 不变性**：只删记录留洞，分区水位永不回退——消费位点/复制
  位点无感知，继续有效；**最后一条记录必然幸存**（活跃段只参与最新版
  判定、永不重写，天然保证）
- **fetch 洞语义**：请求 offset 落在被删除的洞里时，从下一个幸存记录
  起返回（等价 retention 删段行为）；段整体早于请求时由 latest 检查短路
- **节省阈值**：重写候选段预期节省不足 10% 时跳过（避免无效 IO 放大）
- **幂等**：连续两轮第二轮 0 删除；重启语义不变（标记持久化在
  `{data_dir}/topics/{topic}/compacted` 标记文件）

**触发方式**：本消息（手动，ACL `admin:topic:{topic}`）或后台自动
（`storage.compact_interval_secs`，缺省 0 = 关闭）。

**错误**：1001（topic 不存在）；对未启用压实的 topic 发送 → 正常应答但
stats 为空数组（no-op，不是错误）。老服务端收到 → 1007，连接保持。

### 3.17 Promote (提升为主)

**客户端请求**（仅 JSON；ACL `admin:cluster:*`——`replication.token` 已含该权限）：

```json
{
  "type": "promote",
  "reason": "planned switchover"
}
```

| 字段 | 类型 | 必填 | 说明 |
|------|------|------|------|
| reason | string | ❌ | 人工触发的原因说明，记入服务端日志与应答（审计追溯） |

要求本节点配置了 `replication:` 段（是 standby）。执行：`term = max(本地, 见过的 primary term) + 1` 落盘 `cluster.meta` → 写闸开放 → 尽力向老主投递 `Demote`（限时 10s）。与 `failover: auto` 共用同一提升执行体；本消息是**计划内切换**的标准入口（CLI `qrelay-cli failover`）。

**Broker 响应**：

```json
{
  "type": "promote_ok",
  "term": 1,
  "fenced": true,
  "message": "term 1 提升完成；老主已围栏（term 1, role=fenced）"
}
```

| 字段 | 类型 | 说明 |
|------|------|------|
| term | integer | 提升后的 term（no-op 时为当前 term） |
| fenced | boolean | 老主围栏是否送达（老主不可达 = false，本节点仍是主，老主恢复按 runbook 处置） |
| message | string | 过程说明（no-op：已是主 / 无 replication 配置；拒绝：fenced） |

**错误**：无专用错误码——不是 standby 时返回 no-op `promote_ok`（message 说明原因）；ACL 拒绝 → 1014；老服务端收到 → 1007，连接保持。

### 3.18 Demote (仲裁围栏)

新主提升后向老主投递的围栏指令（仅 JSON；ACL `admin:cluster:*`）。老主校验
`cluster_id` 一致且 `term > 本地 term` 后转 **fenced**：写类消息全部 1016、
读取不变、状态落盘跨重启保持（恢复走 runbook：清数据重新复制）。

**客户端请求**：

```json
{
  "type": "demote",
  "cluster_id": "default",
  "term": 1,
  "new_primary": "10.0.0.13:16377"
}
```

| 字段 | 类型 | 必填 | 说明 |
|------|------|------|------|
| cluster_id | string | ✅ | 集群标识（`replication.cluster_id`，主备两侧必须一致）；不匹配直接拒绝 |
| term | integer | ✅ | 新主的仲裁 term；不高于本地 term 即拒绝（过时/回放，幂等安全） |
| new_primary | string | ✅ | 新主地址（信息字段，记日志便于运维定位） |

> **老主只在声明过自己是主备成员时才接受围栏**：配置了 `replication`（standby，或由 standby
> 提升而来），或配置了 `dr.standbys`；后者还要求 `Demote` 所在连接的对端 IP 在列表内
> （`new_primary` 只是信息字段，不参与判定）。不满足时返回 `demote_ok{accepted:false}`，
> 本节点角色与可写性都不变——独立单机因此不会被任意客户端围栏。

**Broker 响应**（恒有应答——拒绝也是应答，调用方据此区分"过时/错集群"与"未送达"）：

```json
{
  "type": "demote_ok",
  "accepted": true,
  "term": 1,
  "role": "fenced"
}
```

| 字段 | 类型 | 说明 |
|------|------|------|
| accepted | boolean | 是否接受（false = cluster_id 不匹配 / term 不更高 / 本节点是 standby） |
| term | integer | 本节点当前 term |
| role | string | 本节点当前角色（primary/standby/fenced） |

**TopicsList 变更（v0.9）**：`topics_list` 应答新增可选字段 `cluster_term`
（serde 缺省 0，老 primary 不发送——线格式向后兼容）。standby 复制任务
记录见过的最大值，保证"老主 wipe 重做 standby → 新主再提升"的 term 单调。

## 4. 错误码

> 唯一权威表在 `src/error.rs`（`ErrorCode` 常量），本表必须与其保持一致
> （以 error.rs 的映射为准）。

| 错误码 | 名称 | 说明 |
|--------|------|------|
| 1001 | TOPIC_NOT_FOUND | Topic 不存在（Connect / Fetch / OffsetForTime / CompactTopic / DLQ 等；Produce 会自动建题，不返回此码） |
| 1002 | PARTITION_NOT_FOUND | 分区不存在或越界（含负数） |
| 1003 | INVALID_OFFSET | 位点或时间戳非法（负数等） |
| 1004 | CLIENT_NOT_REGISTERED | 客户端未注册或不在该消费组 |
| 1005 | GROUP_NOT_FOUND | 保留。当前版本不返回 |
| 1006 | STORAGE_WRITE_FAIL | 存储读写失败（磁盘 I/O 错误等）：客户端退避重试并告警 |
| 1007 | PROTOCOL_ERROR | 消息无法解析（含未知消息类型）、参数非法（acks、分区数等）或请求无法执行（如同一 client_id 加入第二个消费组）；连接保持 |
| 1008 | CONSUMER_IN_GROUP | 保留。当前版本不返回（该情形以 1007 应答，`message` 说明原因） |
| 1009 | NO_MESSAGE | 保留。当前版本不返回（拉取无数据时应答空 `messages` 列表） |
| 1010 | NOT_PARTITION_OWNER | FETCH 的分区已被重平衡、不再属于该消费者；客户端应重新 CONNECT 获取新分配 |
| 1011 | INVALID_NAME | Topic/Group 名非法（仅允许 `[A-Za-z0-9._-]`，长度 1..=255；阻止路径穿越） |
| 1012 | AUTH_REQUIRED | 未认证（连接保持，可补发 AUTH；v0.6） |
| 1013 | AUTH_FAILED | token 无效（v0.6） |
| 1014 | FORBIDDEN | 认证通过但 ACL 规则不匹配（v0.6） |
| 1015 | DISK_FULL | 数据盘使用率超过 `disk_watermark_percent`，拒绝新写入（读取不受影响；v0.6） |
| 1016 | NOT_PRIMARY | 本节点非主（standby 复制中 / 被 term 围栏）：写类消息被写闸拒绝，读取/管理/仲裁消息不受影响（v0.9） |
| 1017 | QUOTA_EXCEEDED | 该身份的生产/消费字节配额耗尽（令牌桶不足，立即拒绝不延迟），客户端自行退避重试（v0.9） |

## 5. 交互流程

### 5.1 生产消息流程

```
Producer                      Broker
   │                           │
   │────── TCP Connect ───────►│
   │                           │
   │────── Produce ───────────►│
   │◄───── ProduceAck ─────────│
   │                           │
   │      ... more messages ...│
   │                           │
   │────── TCP Close ─────────►│
```

### 5.2 单消费者消费流程

```
Consumer                     Broker
   │                           │
   │────── TCP Connect ───────►│
   │                           │
   │────── Connect ───────────►│
   │◄───── ConnectOk ──────────│  (获得所有分区)
   │                           │
   │────── Fetch ─────────────►│
   │◄───── FetchResponse ──────│
   │                           │
   │      (process messages)   │
   │                           │
   │────── Commit ─────────────►│  (每个分区)
   │◄───── CommitAck ──────────│
   │                           │
   │────── Fetch ─────────────►│
   │◄───── FetchResponse ──────│
   │                           │
   │      ... repeat ...       │
   │                           │
   │────── TCP Close ─────────►│
```

### 5.3 多消费者消费流程（分区再分配）

```
Consumer A                   Broker                    Consumer B
   │                           │                           │
   │────── Connect ───────────►│                           │
   │◄───── ConnectOk ──────────│  (A 获得 [0,1,2,3])        │
   │                           │                           │
   │                           │◄────── Connect ────────────│
   │                           │─────── ConnectOk ─────────►│  (B 抢 [2,3], A 剩 [0,1])
   │                           │                           │
   │────── Fetch(p0,p1) ──────►│                           │
   │◄───── FetchResponse ──────│                           │
   │                           │─────── Fetch(p2,p3) ──────►│
   │                           │◄───── FetchResponse ───────│
   │                           │                           │
```

### 5.4 心跳保活流程

```
Consumer                     Broker
   │                           │
   │────── Connect ───────────►│
   │◄───── ConnectOk ──────────│
   │                           │
   │────── Fetch ─────────────►│
   │◄───── (no messages) ──────│
   │                           │
   │────── Heartbeat ─────────►│
   │◄───── HeartbeatAck ───────│
   │                           │
   │      (wait interval)       │
   │                           │
   │────── Heartbeat ─────────►│
   │◄───── HeartbeatAck ───────│
   │                           │
```

## 6. 分区分配算法

### 6.1 Steal-Half 算法

当新消费者加入消费组时：

1. **第一个消费者**：获得该 Topic 的所有分区
2. **后续消费者**：
   - 找到**最早注册且有多余分区（>1）**的消费者
   - 从该消费者抢 `floor(其分区数/2)` 个分区（后半部分）
   - 如果没有消费者有多余分区，新消费者获得**空分配**

### 6.2 分配示例

假设 Topic 有 4 个分区（0,1,2,3）：

| 步骤 | 消费者 | 分配结果 |
|------|--------|----------|
| 1 | A 注册 | A: [0,1,2,3] |
| 2 | B 注册 | A: [0,1], B: [2,3] |
| 3 | C 注册 | A: [0], B: [2,3], C: [1] |
| 4 | D 注册 | A: [0], B: [2], C: [1], D: [3] |
| 5 | E 注册 | A: [0], B: [2], C: [1], D: [3], E: [] (无分区可抢) |

### 6.3 消费者注销再分配

当消费者注销（连接断开 / 心跳超时被清理）时：

1. 释放该消费者的所有分区
2. 在等待中的消费者（**当前没有分区**的成员）间按 **FIFO 顺序**（注册
   时间）**轮转分完**
3. 没有等待者时分区成为**无主分区**，由下一次注册/重注册认领（§6.4）

示例：
- 当前状态：A:[0,1], B:[2], C:[3], D:[], E:[]
- A 注销 → D 获得 [0]、E 获得 [1]（等待者轮转分完）
- 当前状态：A:[0,1], B:[2,3]（无空手成员），B 掉线 → [2,3] 无主，
  A 在下一次重注册时认领（§6.4）

### 6.4 无主分区认领与故障转移

域内**无主分区**（释放时无等待者、分区扩容新增的分区等）在下列时刻被
认领，规则相同：按「空手成员（注册序）→ 触发者」轮转分完，覆盖优先于
均衡（之后加入者的 steal-half 会再平衡）：

- **新成员注册**：先认领无主分区，再走 steal-half
- **重注册**：同一 `client_id` 在同域重复 CONNECT 仍视为心跳
  （刷新存活时间、返回当前分配、**不触发 steal-half**），但同时是
  **分配同步点**——域内有**无主分区**即分出。存活的部分持有者由此
  接管离队成员的分区

**为什么需要重注册认领**：被抢走分区的一方会在下一次 FETCH 收到 1010 而
重连；但**新增**分区没有任何信号——不重注册就永远不知道。因此官方客户端
（CLI follow 模式 / Rust SDK / QRelay4j）都按固定周期重注册（缺省 30s，
可关），老服务端上等价心跳、无副作用；自研客户端应照做（docs/10 §5）。

**故障转移时延**：同伴正常离开（连接关闭）→ 释放即时生效，存活成员最迟
一个同步周期（30s）后接管；同伴宕机 → 心跳超时 60s + 清理扫描 ≤30s 后
释放，再加一个同步周期，上界约 2 分钟。新接管的分区从其**已提交位点**
续读（at-least-once：离队成员未提交的进度会被重放）。

**客户端合并分配时的三条约定**（官方三端一致，自研客户端照做）：

1. **不替易主分区提交**：发现分区已不归自己（1010 / 重注册后不在分配里）
   时，把它从位点表与脏集合移除，**不要**再为它提交。服务端 COMMIT 不校验
   所有权（§3.5），迟到的旧进度提交会把新主已推进的组位点回拨
2. **已提交位点领先则以已提交为准**：合并时若分区的已提交位点大于内存
   位点（分区在两次观察之间易主义回归，没赶上 1010），采用已提交位点；
   内存位点领先的（未提交进度）保持不动
3. **在途长轮询**：挂起期间分区易主，被唤醒后服务端复核所有权、回 1010
   （有数据时才复核）——客户端对 1010 的处理与普通重平衡相同

## 7. 协议版本

当前版本: **v2**

| 版本 | 日期 | 说明 |
|------|------|------|
| v2 | 2025-06 | 多分区消费者组支持，Fetch 增加 group/client_id |
| v1 | 2024-01 | 初始版本 |

## 8. 实现参考

### 8.1 Rust (官方客户端)

```rust
use qrelay::protocol::{ClientMessage, ServerMessage, codec::encode};

// 编码消息
let msg = ClientMessage::Produce {
    topic: "test".to_string(),
    partition: 0,
    key: Some("key1".to_string()),
    value: serde_json::json!({"data": "hello"}),
};

let json = serde_json::to_vec(&msg).unwrap();
let encoded = encode(&json);

// 发送到 TCP Socket
// socket.write_all(&encoded).await.unwrap();
```

二进制线格式（热路径推荐，v0.5 起）——`binfmt` 提供构建器与响应解析，
无需手工拼字节；解析响应按首字节自动区分 JSON/二进制：

```rust
use qrelay::protocol::{binfmt, codec::encode};

// 直接构建二进制帧（绕过 ClientMessage 构造，bench 同款热路径）
let values: Vec<Vec<u8>> = /* 批内各消息的 JSON 字节 */;
let payload = binfmt::build_produce_batch("test", 0, None, &values);
let encoded = encode(&payload);
// socket.write_all(&encoded).await.unwrap();

// 读取响应：len 前缀解码得到 payload 后，按首字节自动区分 JSON/二进制
// let resp = binfmt::parse_server(&payload).unwrap();
```

### 8.2 其他语言

不需要 SDK：按 §1 的帧格式（4 字节大端长度前缀 + UTF-8 JSON）收发 JSON 对象，
即可使用全部功能；二进制线格式只是可选的性能优化。分步实现要点与常见陷阱见
[客户端实现指南](./04-sdk-guide.md)。

## 9. 扩展阅读

- [用户手册](./03-user-guide.md) - 安装部署和运维
- [客户端实现指南](./04-sdk-guide.md) - 官方 Rust SDK 与自研客户端实现要点
