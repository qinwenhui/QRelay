# QRelay 用户手册

## 1. 快速开始

### 1.1 环境要求

| 项目 | 要求 |
|------|------|
| 操作系统 | Linux / macOS / Windows |
| Rust | 稳定版工具链（越新越好）；另需 C 编译器，用于编译内置的分配器 |
| 内存 | >= 256MB |
| 磁盘 | >= 1GB |

### 1.2 下载与编译

```bash
# 克隆项目
git clone https://github.com/qinwenhui/QRelay.git
cd QRelay

# 编译服务端
cargo build --release

# 二进制文件位于 target/release/qrelay

# 编译命令行工具（独立 crate）
cargo build --release --manifest-path cli/Cargo.toml

# 二进制文件位于 cli/target/release/qrelay-cli（Windows 下为 qrelay-cli.exe）
```

### 1.3 启动服务

```bash
# 使用默认配置启动（读当前目录 config.yaml）
./target/release/qrelay

# 使用自定义配置（位置参数与 --config/-c 等价）
./target/release/qrelay /path/to/config.yaml
./target/release/qrelay -c /path/to/config.yaml

# 环境变量指定配置路径（优先级低于命令行参数）
QRELAY_CONFIG=/etc/qrelay/config.yaml ./target/release/qrelay

# 版本与帮助
./target/release/qrelay --version
./target/release/qrelay -h
```

启动时配置先过基础校验（地址可解析、数值合理、TLS 证书文件存在），
所有问题一次性报出后才启动；拼写错误的未知字段打 warning（不拒载）。
Unix 下 `kill -HUP <pid>` 热重载 `log.level` 与 `auth.tokens`（见 §2.3）。

### 1.4 使用 CLI

下文用 `qrelay-cli` 代表命令行工具：源码构建的产物在 `cli/target/release/`，用离线安装包
部署时它已经在 PATH 里。

```bash
# 创建 Topic (4 分区)
qrelay-cli topic create my-topic -p 4

# 列出 Topic
qrelay-cli topic list

# 生产消息到不同分区
qrelay-cli produce my-topic -k "key1" -v '{"data":"hello"}' -p 0
qrelay-cli produce my-topic -k "key2" -v '{"data":"world"}' -p 1

# 启动消费者 A（获得全部分区）
qrelay-cli consume my-topic -g my-group --follow

# 启动第二个消费者 B（B 会从 A 抢走一半分区）
qrelay-cli consume my-topic -g my-group --follow
```

## 2. 配置参考

### 2.1 配置文件格式

QRelay 使用 YAML 格式配置文件：

```yaml
# config.yaml
server:
  bind_address: "0.0.0.0:15367"
  max_connections: 1000
  # tls:                        # 可选：TLS 双监听，见第 5 章
  #   bind_address: "0.0.0.0:15368"
  #   cert_file: "server-cert.pem"
  #   key_file: "server-key.pem"

storage:
  data_dir: "/var/lib/qrelay"
  segment_size: 1073741824   # 1GB per segment
  sync_write: false           # 异步刷盘
  index_interval: 1000        # 每 1000 条消息创建一个索引 slot
  disk_watermark_percent: 90  # 磁盘水位线（v0.6），见第 5 章

# auth:                        # 可选：认证与 ACL（v0.6），见第 5 章
#   enabled: true
#   tokens: [...]

# metrics:                     # 可选：Prometheus 指标导出（v0.6.1），见 7.1
#   bind_address: "0.0.0.0:15401"

retention:
  max_age_ms: 604800000       # 7天 (毫秒)
  max_bytes: 10737418240       # 10GB per 分区（分区内 segment 总大小）

log:
  level: "info"               # trace, debug, info, warn, error
```

> 完整的安全配置示例（认证 + ACL + TLS + 磁盘水位）见仓库根目录的
> **config-auth-example.yaml**；**全部 8 段所有字段**（含缺省值与单位注释）
> 见 **config-full-example.yaml**，复制删减即可作为部署模板。

### 2.2 配置项说明

> "必填" = 该段内必须显式写出（serde 无缺省值）；其余字段可省略走默认。

#### Server 配置

| 配置项 | 类型 | 默认值 | 说明 |
|--------|------|--------|------|
| bind_address | string | **必填** | 监听地址（明文端口，始终存在） |
| max_connections | integer | **必填** | 最大并发连接数；0 = 不限制 |
| max_request_bytes | integer | 67108864 | 单请求帧上限（字节）。服务端每条连接最多缓冲一帧，最坏在途内存 ≈ max_connections × 本值 × ~3——小内存/嵌入式部署按可用内存反推调小（如 256KB）。超限帧回 1007 并断连；有效范围 1..=67108864 |
| tls.bind_address | string | - | TLS 监听地址（可选；配置后双监听，明文端口行为不变） |
| tls.cert_file | string | - | TLS 证书 PEM 路径（配置 tls 时必填，启动时校验存在） |
| tls.key_file | string | - | TLS 私钥 PEM 路径（配置 tls 时必填，启动时校验存在） |

#### Storage 配置

| 配置项 | 类型 | 默认值 | 说明 |
|--------|------|--------|------|
| data_dir | string | **必填** | 数据存储目录（不存在自动创建） |
| segment_size | integer | **必填** | 单 Segment 大小（**单位：字节**，如 1073741824 = 1GB；<1MB 启动校验拒绝） |
| sync_write | boolean | false | 是否同步刷盘 |
| index_interval | integer | 1000 | 每多少条消息创建一个索引 slot |
| flush_interval_ms | integer | 1000 | 后台周期 flush 间隔毫秒（sync_write=false 时把断电丢失窗口收敛到一个周期；0 = 禁用周期 flush，关停时仍执行最终 flush） |
| disk_watermark_percent | integer | 90 | 数据盘使用率水位线，≥ 此值拒绝新写入（错误 1015，读不受影响）；0 = 禁用。采样 1 秒缓存，检查失败不阻断写入 |
| compact_interval_secs | integer | 0 | 后台自动压实周期秒数（v0.8）：每隔该时长对全部压实 topic 跑一轮压实；0 = 关闭（缺省，仅手动触发） |
| compact_delete_retention_ms | integer | 86400000 (24h) | 压实墓碑保留时长（v0.8）：value 为空/`null` 的墓碑记录龄超过该值才在压实时物理删除 |

#### Auth 配置（可选）

| 配置项 | 类型 | 默认值 | 说明 |
|--------|------|--------|------|
| auth.enabled | boolean | false | 是否启用 token 认证 + ACL（false 时整层短路，零开销） |
| auth.tokens[].token | string | - | 认证 token（建议长随机串） |
| auth.tokens[].principal | string | - | 该 token 的身份名（日志/审计显示用） |
| auth.tokens[].allow | string[] | - | ACL 规则列表，格式见第 5 章 |

#### Metrics 配置（可选）

| 配置项 | 类型 | 默认值 | 说明 |
|--------|------|--------|------|
| metrics.bind_address | string | - | Prometheus exposition 监听地址（`GET /metrics`，text format 0.0.4）。不配置 = 完全不启用 |

配置后启动一个极简 HTTP 端点（仅应答 `GET /metrics`，短连接）；端口被占用不致命——数据面照常服务，指标不可抓取并输出 error 日志。完整指标清单见 7.1。

#### Retention 配置

| 配置项 | 类型 | 默认值 | 说明 |
|--------|------|--------|------|
| max_age_ms | integer | 604800000 (7天) | 消息最大保留时间（0 = 禁用按时间清理） |
| max_bytes | integer | 10737418240 (10GB) | 单**分区**最大存储（分区内 segment 总大小，超限从最旧非活跃段删；0 = 禁用按大小清理）。磁盘容量按 分区数 × max_bytes 估算 |

#### Log 配置

| 配置项 | 类型 | 默认值 | 说明 |
|--------|------|--------|------|
| level | string | "info" | 日志级别（trace/debug/info/warn/error，也支持 tracing 指令如 `qrelay=debug,info`）。启动时 `RUST_LOG` 环境变量优先于本值；SIGHUP 热重载一律换成本值（见 §2.3） |

#### Replication 配置（可选——配置后本节点为 standby）

| 配置项 | 类型 | 默认值 | 说明 |
|--------|------|--------|------|
| primary_address | string | 必填 | 主库 host:port |
| token | string | - | 主库启用 auth 时必填 |
| cluster_id | string | "default" | 集群标识（主备一致，Demote 校验） |
| poll_interval_ms | integer | 100 | 追平后轮询间隔 |
| discover_interval_ms | integer | 2000 | 新 topic/扩容发现周期 |
| offsets_interval_ms | integer | 5000 | 消费组位点同步周期 |
| fetch_max_bytes | integer | 4194304 (4MB) | 单次 FETCH 窗口 |
| failover | string | "manual" | `manual` = 人工提升；`auto` = 失联超时自动提升（v0.9） |
| failover_timeout_secs | integer | 30 | auto：无进展超时即提升 |
| failover_max_lag_msgs | integer | 1000000 | auto：滞后护栏，超过不提升只告警；0 = 不限 |

standby 只读（写类消息 1016），完整灾备手册见 [docs/07](./07-disaster-recovery.md)。

#### Dr 配置（可选——本节点是主备复制中的主时配置）

| 配置项 | 类型 | 默认值 | 说明 |
|--------|------|--------|------|
| dr.standbys | list | - | 本节点的备节点地址（IP 或 IP:端口，只比对 IP，不支持主机名）。配置后只有列表内地址可以围栏本节点；留空 = 不限来源 |
| dr.cluster_id | string | "default" | 须与 standby 的 `replication.cluster_id` 一致 |

没配 `replication` 也没配 `dr.standbys` 的节点是独立单机，拒绝一切围栏（`demote`）请求。


#### Quotas 配置（可选——不配置则完全不启用、零开销）

| 配置项 | 类型 | 默认值 | 说明 |
|--------|------|--------|------|
| quotas.default.produce_bytes_per_sec | integer | - | 匿名/未命中身份的生产字节速率（B/s） |
| quotas.default.fetch_bytes_per_sec | integer | - | 匿名/未命中身份的消费字节速率（B/s） |
| quotas.principals.{name}.produce_bytes_per_sec | integer | - | 指定身份的生产速率（auth principal 名） |
| quotas.principals.{name}.fetch_bytes_per_sec | integer | - | 指定身份的消费速率 |

令牌桶语义：速率持续回填、容量 = 速率 × 5s（允许短时突发）、按请求整批扣减、不足**立即** 1017（不做服务端延迟应答，客户端自行退避重试）。身份维度独立（只配生产不影响消费）；身份缺该维度回退 `default`，两边都没配 = 不限。详见 §6.6。

### 2.3 配置加载、校验与热重载

**配置文件定位**（优先级从高到低）：

1. `--config <路径>` / `-c <路径>`（含 `--config=<路径>` 形式）
2. 位置参数（`qrelay /path/to/config.yaml`）
3. `QRELAY_CONFIG` 环境变量
4. 缺省 `./config.yaml`

其余选项：`--version` / `-V` 打印版本；`--help` / `-h` 打印用法。未知选项
直接报错退出（不静默吞掉打错的参数）。

**启动期校验**：配置加载后先过 `validate()`——地址可解析（host:port，
支持主机名）、数值在合理范围（segment_size ≥ 1MB、水位 ≤ 100、配额速率
非 0…）、TLS 证书/私钥文件存在。所有问题**一次性**报出（不用改一处重启
一次），有问题拒绝启动。

**未知字段 warning**：拼写错误的字段（如 `segment_szie`）此前会被静默
吞掉、以缺省值运行——最隐蔽的配置事故。v0.9.1 起启动时对照已知字段树
打 warning（不拒载，保持向前兼容：新版本的合法新字段在老二进制上只应
告警）。热重载时同样扫描。

**热重载（SIGHUP，仅 Unix；Windows 无此信号，改配置需重启）**：

```bash
kill -HUP <qrelay_pid>
```

重读配置文件，**只热应用两处**：

| 配置段 | 热生效语义 |
|--------|-----------|
| `log.level` | 立即换新级别（tracing reload，无需重启；RUST_LOG 只在启动时优先） |
| `auth.tokens` | token 表整体换新：新增 token 立即可 AUTH；**被撤销 token 的在线会话立即失效**（连接保持，下一条消息回 1012，客户端可用新 token 重新 AUTH）——轮换泄漏 token 的核心诉求；保留 token 的会话不动 |

其余段（server/storage/retention/metrics/replication/quotas/dr）变更**需重启**
——运行期换监听端口/存储路径/复制拓扑的语义不安全，日志会提示。新配置
解析或校验失败时保持原配置原样不动。`auth.enabled` 开关本身也不支持热更
（开关变更必然伴随重启计划）。

## 3. CLI 命令参考

### 3.1 topic 命令

#### 创建 Topic

```bash
qrelay-cli topic create <TOPIC> -p <PARTITIONS>
```

**参数**:

| 参数 | 说明 |
|------|------|
| TOPIC | Topic 名称 |

| 选项 | 缩写 | 默认值 | 说明 |
|------|------|--------|------|
| --partitions | -p | 1 | 分区数 |
| --compact | - | 关 | 启用日志压实（v0.8）：每 key 只保留最新版本，见 §6.5 |

**示例**:

```bash
# 创建单分区 Topic
qrelay-cli topic create my-topic

# 创建 4 分区 Topic
qrelay-cli topic create my-topic -p 4

# 创建压实 Topic（每 key 只留最新版，v0.8）
qrelay-cli topic create cdc-orders -p 4 --compact
```

#### 列出 Topic

```bash
qrelay-cli topic list
```

**示例输出**:

```
TOPIC                            PARTITIONS    COMPACT
--------------------------------------------------------
order-events                              4         -
cdc-orders                                4       yes
user-logs                                 2         -
```

#### 手动触发压实

```bash
qrelay-cli topic compact <TOPIC>
```

对压实 topic 立即执行一轮日志压实（同步，完成即返回统计）。未启用压实的
topic 是 no-op（提示、非错误）。语义见 §6.5。

**示例输出**:

```
Topic 'cdc-orders' 压实完成:
  PARTITION      REMOVED      SCANNED  BYTES(before)  BYTES(after)   TOOK
         0          6210        10000        4200000       1590000   127ms
         1          5890         9800        4116000       1500400   119ms
合计: 删除 12100 条, 8316000 -> 3090400 字节（释放 5225600）
```

#### 查看 Topic 详情

```bash
qrelay-cli topic info <TOPIC>
```

**示例**:

```bash
qrelay-cli topic info order-events
```

**示例输出**:

```
Topic: order-events
Partitions: 4
Compacted: no
Latest Offsets:
  Partition 0: offset 1000
  Partition 1: offset 2000
  Partition 2: offset 1500
  Partition 3: offset 1800
```

---

### 3.2 produce 命令

#### 生产消息

```bash
qrelay-cli produce <TOPIC> -v <VALUE> [-k <KEY>] [-p <PARTITION>] [--acks <1|2>]
```

**参数**:

| 参数 | 说明 |
|------|------|
| TOPIC | Topic 名称 |
| VALUE | 消息值 (JSON 格式) |

| 选项 | 缩写 | 默认值 | 说明 |
|------|------|--------|------|
| --key | -k | - | 消息 key |
| --partition | -p | 0 | 分区号 |
| --acks | -a | 1 | 持久化等级（v0.6.2）：1 = page cache 即应答；2 = fsync 后应答（见 §6.3） |

> topic 不存在时会自动创建**单分区** topic；需要多分区请先 `qrelay-cli topic create <topic> -p N`。
> 对已有 topic 重复执行并给出更大的分区数即为扩充分区（只增不减）。

**示例**:

```bash
# 简单消息
qrelay-cli produce my-topic -v '{"msg":"hello"}'

# 带 key 的消息
qrelay-cli produce my-topic -k "order-123" -v '{"order_id":"123","amount":99.99}'

# 指定分区
qrelay-cli produce my-topic -p 1 -v '{"data":"test"}'

# 掉电不丢的 durable 消息（v0.6.2）
qrelay-cli produce my-topic -v '{"order_id":"123"}' --acks 2
```

**成功输出**:

```
Message produced to my-topic [0] at offset 42
```

---

### 3.3 consume 命令

#### 消费消息

```bash
qrelay-cli consume <TOPIC> -g <GROUP> [OPTIONS]
```

**参数**:

| 参数 | 说明 |
|------|------|
| TOPIC | Topic 名称 |
| GROUP | 消费组名称 |

| 选项 | 缩写 | 默认值 | 说明 |
|------|------|--------|------|
| --from-beginning | - | false | 从最早消息开始（与 --offset 互斥） |
| --offset | - | - | 从指定 offset 开始消费 |
| --max | - | 0 | 最大消费消息数 (0=无限制) |
| --follow | - | false | 持续消费新消息 (类似 tail -f) |
| --batch-size | - | 8192 | 每次 FETCH 拉取的最大字节数 |
| --wait-ms | - | 1000 | 长轮询等待毫秒数（v0.6）：follow 模式追平后 FETCH 挂起在服务端，有新消息立即返回；0 = 立即返回由客户端自轮询 |

**分区分配说明**:

消费者加入消费组时，Broker 使用 **Steal-Half 算法**分配分区：

| 消费者 | 分区分配 | 说明 |
|--------|----------|------|
| 第一个 | 获得全部 N 个分区 | - |
| 第二个 | 获得 N/2 个分区（从第一个抢） | 若 N<2，则获得空分配 |
| 第三个+ | 视情况分配 | 无多余分区则获得空分配 |

**示例**:

```bash
# 从 group 已提交 offset 开始消费
qrelay-cli consume my-topic -g my-group

# 从头消费全部消息
qrelay-cli consume my-topic -g my-group --from-beginning

# 从指定 offset 开始
qrelay-cli consume my-topic -g my-group --offset 200

# 限制消费数量
qrelay-cli consume my-topic -g my-group --max 100

# 加大拉取批次
qrelay-cli consume my-topic -g my-group --batch-size 65536

# 持续消费新消息 (类似 tail -f)
qrelay-cli consume my-topic -g my-group --follow

# 从头持续消费
qrelay-cli consume my-topic -g my-group --from-beginning --follow
```

**输出示例**:

```
Connected to group 'my-group', partitions=[0, 2]
[partition=0 offset=100] key=order-001 value={"order_id":"001"}
[partition=2 offset=50] key=order-002 value={"order_id":"002"}
All messages consumed
Offset committed: partition=0, offset=101
Offset committed: partition=2, offset=51
Total messages received: 2
```

**多消费者示例**:

```bash
# 终端 1：消费者 A 启动
$ qrelay-cli consume test-topic -g test-g --follow
Connected to group 'test-g', partitions=[0, 1, 2, 3]

# 终端 2：消费者 B 启动（会从 A 抢走 2 个分区）
$ qrelay-cli consume test-topic -g test-g --follow
Connected to group 'test-g', partitions=[2, 3]
# 终端 1 的 A 现在只有 [0, 1]
```

---

### 3.4 group 命令

#### 列出消费组

```bash
qrelay-cli group list <TOPIC>
```

**示例**:

```bash
qrelay-cli group list my-topic
```

**示例输出**:

```
GROUP                            PARTITIONS/OFFSETS
------------------------------------------------------------
order-processor                  p0=>100, p1=>200, p2=>150, p3=>180
analytics                        p0=>50, p1=>80, p2=>60, p3=>70
```

#### 查看消费组 Offset

```bash
qrelay-cli group offset <TOPIC> <GROUP>
```

**示例**:

```bash
qrelay-cli group offset my-topic order-processor
```

**示例输出**:

```
Consumer Group: order-processor
Topic: my-topic
Committed Offsets:
  Partition 0: committed offset 100
  Partition 1: committed offset 200
  Partition 2: committed offset 150
  Partition 3: committed offset 180
```

---

### 3.5 dlq 命令

#### 死信投递

把一条处理失败的消息转入死信 topic `{topic}.dlq`——消息体由服务端从存储
直读搬运，本命令只发送位置 + 失败上下文：

```bash
qrelay-cli dlq <TOPIC> -p <PARTITION> --offset <OFFSET> -g <GROUP> [-r <REASON>] [--retry-count <N>] [--acks <1|2>]
```

| 选项 | 缩写 | 默认值 | 说明 |
|------|------|--------|------|
| --partition | -p | 0 | 失败消息所在分区 |
| --offset | - | 必填 | 失败消息的 offset |
| --group | -g | 必填 | 报告失败的消费组（写入信封追溯字段） |
| --reason | -r | "" | 失败原因（写入信封） |
| --retry-count | - | 0 | 已重试次数（写入信封） |
| --acks | -a | 1 | 信封写入的持久化等级（v0.6.2 语义） |

**示例**:

```bash
# 把 orders[0] 的 offset 42 转入死信（durable 落盘）
qrelay-cli dlq orders -p 0 --offset 42 -g order-processor -r "schema mismatch" --retry-count 3 --acks 2

# 查看死信（就是普通 topic，正常消费）
qrelay-cli consume orders.dlq -g dlq-inspector --from-beginning
```

**成功输出**:

```
Message moved to DLQ orders.dlq [0] at offset 7
```

落库的信封见 [协议文档 §3.13](./02-protocol.md#313-dlq-死信投递v063)；
消费失败处理的完整模式（重试 → 死信 → 继续推进）见 §6.4。

---

### 3.6 offset 命令

#### 按时间查 offset

定位分区首条 `timestamp >= 目标` 的消息（时间戳为服务端接收时间），返回
其 offset——拿这个 offset 走 `consume --offset` 即"从某时刻开始消费"的
时间点回放（跨系统按时间对齐消费起点 / 故障后从故障时刻重放）：

```bash
qrelay-cli offset <TOPIC> -p <PARTITION> -t <TIME>
```

| 选项 | 缩写 | 默认值 | 说明 |
|------|------|--------|------|
| --partition | -p | 0 | 分区号 |
| --at | -t | 必填 | 目标时间，三种形态见下 |

`-t` 支持的时间形态：

| 形态 | 示例 | 说明 |
|------|------|------|
| epoch 毫秒 | `1737936000000` | 纯数字 |
| RFC3339 / 日期时间 | `2026-11-22T10:00:00+08:00`、`2026-11-22 10:00:00` | 无时区后缀按本地时区 |
| 相对偏移 | `-1h`、`-30m`、`-10s`、`-2d` | 当前时间之前（正数=之后） |

**示例**:

```bash
# 一小时前的消息从哪条开始
qrelay-cli offset orders -p 0 -t -1h

# 具体时刻
qrelay-cli offset orders -p 0 -t "2026-11-22 10:00:00"

# 拿到 offset 后回放
qrelay-cli consume orders -g replay-1122 --offset 123456
```

**成功输出**:

```
topic='orders' partition=0 目标时间=2026-11-22T02:00:00+00:00 (1769529600000 ms)
  -> offset=123456 (首条消息时间 2026-11-22 10:00:00.421 +08:00 = 1769529600421 ms)
  回放: qrelay consume orders -g <group> --offset 123456
```

目标时间之后暂无消息时输出 `offset=null`（可从 latest 起等新数据）。
实现：服务端 `.tidx` 稀疏时间索引（与 `.idx` 同规则），二分定位 + ≤1000 条
顺序扫，不持分片锁；详见 [协议文档 §3.15](./02-protocol.md#315-offsetfortime-按时间查-offset-v08)。

---

### 3.7 failover 命令（v0.9 计划内主备切换）

**用法**：

```bash
qrelay-cli -a <standby 地址> failover [-r "切换原因"]
```

| 选项 | 缩写 | 说明 |
|------|------|------|
| --reason | -r | 提升原因（审计追溯，记入服务端日志；缺省 "planned switchover"） |

**成功输出**：

```
提升结果: term 1 提升完成；老主已围栏（term 1, role=fenced）
  新 term : 1
  老主围栏: 已送达（老主转只读）

下一步：把生产/消费端切到本 standby 地址（DNS/VIP/改配置）
```

向 standby 发 `Promote`：term+1 落盘 → 写闸开放（此节点可写）→ 尽力向老主
投递 `Demote`（可达即秒级只读围栏）。老主不可达时 `fenced=false`（本节点仍
是主，老主恢复后按 runbook 处置）。要求连接 token 具备 `admin:cluster:*`
（`replication.token` 已含）。故障**自动**切换由 standby 的
`failover: auto` 自行完成，无需本命令。详见
[灾备手册](./07-disaster-recovery.md)。

---

### 3.8 全局选项

| 选项 | 缩写 | 说明 |
|------|------|------|
| --address | -a | Broker 地址 (默认 127.0.0.1:15367) |
| --token | - | 认证 token（服务端启用 auth 时必填；也可用环境变量 `QRELAY_TOKEN`，连接后自动发送 AUTH） |
| --tls | - | 使用 TLS 连接（连接服务端的 server.tls 监听端口） |
| --tls-insecure | - | TLS 跳过证书校验（自签证书场景；仅限内网/测试，需与 --tls 同用） |
| --help | -h | 显示帮助 |
| --version | -V | 显示版本 |

**示例**:

```bash
# 连接远程 Broker
qrelay-cli -a 10.0.0.100:15367 topic list

# 认证 + TLS 连接（token 优先从环境变量取）
export QRELAY_TOKEN="my-secret-token"
qrelay-cli -a 10.0.0.100:15368 --tls topic list

# 自签证书跳过校验（内网）
qrelay-cli -a 10.0.0.100:15368 --tls --tls-insecure consume orders -g flink-cg

# 显示帮助
qrelay-cli --help
```

## 4. 多分区消费组

### 4.1 分区分配算法

QRelay 使用 **Steal-Half 算法**进行分区分配，分配域为 **(group, topic)**——
同一消费组订阅多个 topic 时，各 topic 独立分配、互不干扰（每个 topic 域内
各自跑 Steal-Half，跨 topic 永不互抢；此前同组跨 topic
订阅会互抢同号分区导致事件丢失）：

1. **第一个消费者**：获得该 Topic 的所有分区
2. **后续消费者**：
   - 从**最早注册且有多余分区（>1）**的消费者抢 `floor(其分区数/2)` 个
   - 如果没有消费者有多余分区，新消费者获得**空分配**
3. **消费者退出时**：释放的分区按 FIFO 顺序在**同 topic 域内**等待中的
   消费者间轮转分完；没有等待者时由存活成员在周期重注册时认领（§4.5）

> 同一 group 订阅多个 topic 是合法用法：每个成员在自己订阅的 topic 域内
> 拿满该 topic 的全部分区（域内唯一成员时）。FETCH 所有权校验同样按
> (group, topic) 域进行。

### 4.2 分配示例

假设 Topic 有 4 个分区（0,1,2,3）：

| 步骤 | 操作 | 分配结果 |
|------|------|----------|
| 1 | A 连接 | A: [0,1,2,3] |
| 2 | B 连接 | A: [0,1], B: [2,3] |
| 3 | C 连接 | A: [0], B: [2,3], C: [1] |
| 4 | D 连接 | A: [0], B: [2], C: [1], D: [3] |
| 5 | E 连接 | E: [] (无分区可抢) |

### 4.3 多消费者消费示例

```bash
# 创建 4 分区 Topic
qrelay-cli topic create my-topic -p 4

# 生产测试消息
for p in 0 1 2 3; do
  for i in 1 2 3; do
    qrelay-cli produce my-topic -p $p -v "{\"msg\":\"$i\"}" -k "key-$i"
  done
done

# 终端 1：启动消费者 A
qrelay-cli consume my-topic -g test-group --from-beginning --follow

# 终端 2：启动消费者 B（会从 A 抢分区）
qrelay-cli consume my-topic -g test-group --from-beginning --follow

# 观察：每个消费者处理不同分区的消息
```

### 4.4 分区所有权验证

Fetch 请求携带 `group` 和 `client_id`，Broker 验证分区所有权：

- 如果请求的分区不归该消费者所有（被重平衡抢走），Broker 返回
  **1010 NOT_PARTITION_OWNER**
- 客户端应重新 CONNECT 获取当前分配（官方客户端自动处理）；仍归属的
  分区照常 FETCH

### 4.5 消费者退出与再分配（故障转移）

当消费者退出（连接关闭）或宕机（心跳超时 60s，后台每 30s 清理）时：

1. Broker 释放该消费者的所有分区
2. 域内有**空手等待**的成员（手里一个分区都没有）→ 立即按注册序轮转分完
3. 没有 → 分区成为无主分区，由存活成员在**下一次重注册**时认领。官方
   客户端（CLI `--follow` / Rust SDK / QRelay4j）每 30s 自动重注册一次
   （SDK `assignment_refresh_interval(None)` / QRelay4j
   `assignmentRefreshMs(0)` 可关）。**自研客户端必须照做**——新增分区
   不会触发 1010，不重注册就一直无人消费

示例：
- 当前状态：A:[0,1], B:[2], C:[3], D:[], E:[]
- A 退出 → D 获得 [0]、E 获得 [1]
- 当前状态：A:[0,1], B:[2,3]；B 宕机 → 约 60–90s 后 [2,3] 释放 →
  A 最迟再过 30s 认领，拿满 [0,1,2,3]

> 接管时延上界约 2 分钟（宕机）/ 30s（正常离开）。新接管的分区从该分区
> **已提交位点**续读——离队成员没来得及提交的进度会被重放，下游仍需幂等。
> 早期版本：没有空手等待者时分区一直悬空，要等存活成员自己重启才恢复。

## 5. 安全（认证 / ACL / TLS / 磁盘水位）

安全层**默认全部关闭**：不启用认证时，能连上端口的任何客户端都可以执行全部操作，包括管理类
操作（建题、压实、主备提升与围栏）。请只在受信网络内这样部署；跨网段或对外暴露时，按下文
启用认证与 ACL。完整配置示例见仓库根目录 `config-auth-example.yaml`。

### 5.1 Token 认证与 ACL

`auth.enabled: true` 后，每条连接的**第一个消息必须是 AUTH**：

```json
{"type": "auth", "token": "my-secret-token"}
```

服务端验证通过返回 `auth_ok`（携带 principal 身份名），之后该连接的所有操作按此 token 的 ACL 规则鉴权：

- 未认证就发其他消息 → 错误 **1012**（连接保持，可补发 AUTH）
- token 错误 → 错误 **1013**（连接保持，可重试）
- 认证通过但无权限 → 错误 **1014**

ACL 规则串格式 `op:resource:pattern`：

| 组成 | 取值 | 说明 |
|------|------|------|
| op | `read` / `write` / `admin` / `all` | 操作类别；`all` 匹配任意操作 |
| resource | `topic` / `group` / `cluster` / `all` | 资源类别；`all` 匹配任意资源 |
| pattern | `*` / `前缀*` / 精确名 | `*` 匹配全部；`orders-*` 匹配前缀；不支持中缀星号 |

各消息所需权限：Produce→`write:topic`；Connect/Fetch→`read:topic` + `read:group`；Commit→`write:group`；Heartbeat→`read:group`；建题/列举 Topic→`admin:topic`；列全部 Topic→`admin:cluster`；查组 offset→`read:group`。

```yaml
auth:
  enabled: true
  tokens:
    - token: "change-me-producer-token"
      principal: "cdc-producer"        # CDC 生产者：只许写 orders- 前缀
      allow: ["write:topic:orders-*"]
    - token: "change-me-consumer-token"
      principal: "flink"             # 消费组：读任意 topic + 读写本组进度
      allow: ["read:topic:*", "read:group:flink-cg", "write:group:flink-cg"]
    - token: "change-me-admin-token"
      principal: "ops"
      allow: ["all:all:*"]           # 运维：全权限
```

> token 是长期凭据，请用长随机串（如 `openssl rand -hex 32`），并放入配置管理而非代码库。

### 5.2 TLS 双监听

配置 `server.tls` 后，QRelay 在保留明文端口的同时**额外监听一个 TLS 端口**（迁移友好：客户端可逐个切换，全量切完再关明文端口）。TLS 握手在各自连接任务内进行，不阻塞 accept 循环。

自签证书生成（内网/测试）：

```bash
openssl req -x509 -newkey rsa:2048 -nodes -days 3650 \
  -keyout server-key.pem -out server-cert.pem \
  -subj "/CN=qrelay.local" -addext "subjectAltName=DNS:qrelay.local,IP:10.0.0.5"
```

```yaml
server:
  bind_address: "0.0.0.0:15367"     # 明文（不变）
  tls:
    bind_address: "0.0.0.0:15368"   # TLS
    cert_file: "server-cert.pem"
    key_file: "server-key.pem"
```

客户端：`qrelay-cli --tls`（系统根证书校验，适合正规 CA 证书）或 `--tls --tls-insecure`（自签跳过校验）。生产建议把 server-cert.pem 签发进内部 CA 或加入客户端信任链，避免 `--tls-insecure`。

### 5.3 磁盘水位防护

`storage.disk_watermark_percent`（默认 90）：数据盘使用率 ≥ 水位线时，**写路径**返回错误 **1015 DISK_FULL** 拒绝新写入，读路径不受影响——避免磁盘写满把整台机器拖垮。采样带 1 秒缓存（不每次写都 statvfs），采样失败不阻断服务。`0` = 禁用。

运维处置：收到 1015 后清理数据盘或下调 retention，水位回落后自动恢复写入，无需重启。

---

## 6. 部署指南

### 6.0 灾备部署（v0.7.0 / v0.9.0 自动仲裁）

需要整机故障接管能力时，另备一台节点运行同版本 qrelay，配置增加 `replication:` 段即成 standby（以普通消费者身份从主库异步拉取全量日志，主库复制路径零改动、只需用 `dr.standbys` 声明备节点；**standby 只读**——写类消息 1016）：

```yaml
replication:
  primary_address: "10.0.0.14:16377"
  poll_interval_ms: 100
  fetch_max_bytes: 4194304
  failover: auto            # v0.9：老主失联超时自动提升（缺省 manual = 人工）
  failover_timeout_secs: 30
  failover_max_lag_msgs: 1000000
```

- **主节点先声明备节点**：primary 配置 `dr.standbys: ["10.0.0.13"]`（备节点地址），否则切换后老主不会被围栏；
- 主侧 `qrelay_consumer_lag{group="__replicator"}` 即复制滞后，稳态亚秒级；
- **计划内切换（v0.9 推荐）**：`qrelay-cli --address <standby> failover -r "原因"` → 提升 + 自动围栏老主（老主转只读）→ 客户端改指向；
- **自动失败切换**：`failover: auto` 时老主失联超过 `failover_timeout_secs`（数据级健康判定 + 滞后护栏）standby 自行提升并尽力 fence 老主；
- 老主恢复后按 runbook 清空数据目录重新复制（禁止带旧数据回接，会分叉；fenced 状态跨重启保持）。

完整协议流程、仲裁机制、Runbook、实测数据见 **[docs/07-disaster-recovery.md](./07-disaster-recovery.md)**；配置示例 `config-dr-standby-example.yaml`。

### 6.1 单节点部署

```bash
# 1. 创建数据目录
sudo mkdir -p /var/lib/qrelay
sudo chown -R $USER /var/lib/qrelay

# 2. 创建配置
cat > /etc/qrelay/config.yaml << EOF
server:
  bind_address: "0.0.0.0:15367"
  max_connections: 1000

storage:
  data_dir: "/var/lib/qrelay"
  segment_size: 1073741824
  sync_write: false
  index_interval: 1000

retention:
  max_age_ms: 604800000
  max_bytes: 10737418240

log:
  level: "info"
EOF

# 3. 启动服务
./qrelay /etc/qrelay/config.yaml

# 4. 配置开机启动 (systemd)
sudo tee /etc/systemd/system/qrelay.service << EOF
[Unit]
Description=QRelay Message Broker
After=network.target

[Service]
Type=simple
User=$USER
ExecStart=/usr/local/bin/qrelay /etc/qrelay/config.yaml
Restart=always

[Install]
WantedBy=multi-user.target
EOF

sudo systemctl daemon-reload
sudo systemctl enable qrelay
sudo systemctl start qrelay
```

### 6.2 验证部署

```bash
# 数据面：CLI 连接验证
./qrelay-cli topic list

# 指标面（配置了 metrics.bind_address 时）
curl http://localhost:15401/metrics | head
```

### 6.3 持久化等级选择（按请求 acks）

生产类消息（Produce / ProduceBatch）支持两级持久化，**按请求指定**，无需
重启或全局配置：

| acks | 语义 | 掉电丢失窗口 | 进程崩溃 | 适用 |
|------|------|------------|---------|------|
| `1`（缺省） | write() 落 page cache 即应答 | 至多一个 flush 周期（默认 1s） | 不丢 | 日志采集、CDC 中继、可容忍秒级重放的场景 |
| `2`（durable） | 追加后对数据文件 fsync，完成才应答（索引可再生，恢复时校验重建） | 不丢 | 不丢 | 订单、计费等掉电必须落盘的关键消息 |

要点：

- **durable 的吞吐 = fsync 频率 × 批大小**。fsync 延迟是物理成本（参考
  压测盒 NVMe/ext4 单次 ~4ms），单条 durable 吞吐只有百级 msg/s；
  **用 ProduceBatch 攒批摊薄**（100 条/批实测 2.3 万 msg/s）
- durable 与非 durable 消息可混发（同连接、同分区均可），每条独立生效
- 二进制线格式用独立类型码表达（单条 `0x07` / 批量 `0x08`），JSON 格式
  显式带 `"acks": 2` 字段；旧客户端 / 旧帧行为字节级不变
- 非法值（0、3…）返回 1007 PROTOCOL_ERROR
- 服务端 `storage.sync_write: true`（全局逐条 fsync，旧行为）时所有消息
  本来就 fsync，acks=2 不产生额外开销——新部署建议改用 `sync_write: false`
  + 按请求 acks，性能与可靠性兼得

### 6.4 消费失败处理：重试与死信

拉模式的**重试是免费的**：不 COMMIT 就重新 FETCH 同一 offset，消息会再
拿一次（退避节奏由客户端控制，服务端无感知）。重试耗尽后用 **DLQ 消息**
把毒消息转入死信 topic，再 COMMIT 跳过它，分区不阻塞：

```
loop:
  msgs = FETCH(topic, p, offset)          # 拉一批
  for m in msgs:
    ok = process(m)                        # 业务处理
    if !ok:
      m.retries += 1
      if m.retries <= MAX_RETRY:
        sleep(backoff(m.retries)); retry   # 重试（重新处理，不必重新 fetch）
      else:
        DLQ(topic, p, m.offset, group, reason, retries)   # 服务端搬运到 {topic}.dlq
    COMMIT(topic, p, m.offset + 1)         # 无论成功还是已入死信，推进
```

要点：

- **DLQ 请求只带位置与上下文**（topic/partition/offset/group/reason/
  retry_count），消息体由服务端从存储直读搬运——客户端实现极简，
  且丢了消息体也能补发
- 死信 topic 恒为 `{topic}.dlq`，首次 DLQ 自动创建（分区数同原 topic），
  死信写入**与原消息相同的分区号**，回放工具按分区映射即可回原位
- 信封带全量追溯字段（original_topic/partition/offset/timestamp、group、
  retry_count、reason、dlq_timestamp），原始 value 原样内嵌在 `value` 字段
- 修复程序处理后想回放：从 `{topic}.dlq` 读出信封，取 `value` 字段重新
  produce 到原 topic 即可（新 offset 追加在尾部）
- 服务端不代管重试计数与退避——那是客户端语义（Flink/Spark 各有自己的
  重试框架），服务端只提供"安全抛弃毒消息"的落点
- 认证启用时 DLQ 要求 `write:topic:{topic}.dlq`（派生名）——前缀规则
  `write:topic:orders*` 可同时覆盖原 topic 与死信 topic

### 6.5 压实 Topic：每 key 只留最新版

普通 topic 的日志语义是"只增不改的流"；压实 topic 的语义是"按 key 的
最新状态表"——**同一 key 反复 produce 后，压实把旧版本物理删除，只留
最新一条**，但保留 offset 语义（消费位点不变、洞可跳过）。典型场景：

- **CDC 行状态镜像**（CDC 工具推送的 binlog 行变更多版本）——压实后每行
  只剩最新状态，新消费者从 offset 0 拉一遍即得全表快照，无需回放全部历史
- **配置/字典表分发**——key=配置项，value=最新值，历史版本自动回收
- **去重的回溯消费**——同 key 重复上报只保留最后一次

#### 启用

创建 topic 时声明，**事后不可关闭**（标记落盘
`{data_dir}/topics/{topic}/compacted`）：

```bash
qrelay-cli topic create cdc-orders -p 4 --compact
# 或 JSON：{"type": "create_topic", "topic": "cdc-orders", "partitions": 4, "compact": true}
```

对已存在的普通 topic 补发 `compact: true` 创建请求 = 补标记（数据不立即
变化，下一轮压实时按新语义处理）。灾备复制（v0.7）会把 compact 标记
同步到 standby。

#### 语义细则

| 规则 | 行为 |
|------|------|
| key 去重 | 每 key 只保留**最新 offset** 的版本；**无 key 记录永远保留** |
| 墓碑 | value 为空字节或 JSON `null` = 删除标记；压实时**龄 ≥ `compact_delete_retention_ms`（缺省 24h）**才物理删除，未到龄保留（给慢消费者看到删除的时间窗） |
| offset 不变性 | 只删记录留洞，**水位永不回退**；消费/复制位点无需任何调整 |
| 最后一条 | 必然幸存（活跃段只参与判定不重写） |
| fetch 洞 | 请求 offset 落在洞里 → 从下一幸存记录起返回（与 retention 删段行为一致） |
| 幂等 | 连跑两轮，第二轮 0 删除 |
| 节省阈值 | 单段预期节省 < 10% 跳过重写（免无效 IO 放大） |

**消费位点提示**：压实后已提交的位点依然有效——若位点落在洞里，FETCH
从下一个幸存 offset 返回，不会错乱、不会重复；但已消费过的旧版本记录
从此拉不到了（这正是压实的意义）。对"错过就是错过"的普通消费，压实
topic 与普通 topic 无行为差异。

#### 触发

```bash
# 手动（同步，返回各分区统计；ACL：admin:topic:{topic}）
qrelay-cli topic compact cdc-orders

# 后台自动（config.yaml，缺省 0 = 关闭）
storage:
  compact_interval_secs: 600        # 每 10 分钟一轮
  compact_delete_retention_ms: 86400000
```

手动触发对未启用压实的 topic 是 no-op（空统计）；topic 不存在 → 1001。
压实一轮的耗时与数据量成正比（扫描全分区日志 + 关闭段重写）；单 GB 级
分区为秒级，期间读写不受影响（活跃段永不被重写；重写段原子换入，换入
失败自动回滚）。

### 6.6 流量配额（quotas）

按 **principal（auth 身份）× 方向（生产/消费）** 的字节速率限制，令牌桶实现：

```yaml
quotas:
  default:                        # 匿名（auth 未启用时的全部流量）与未命中身份的回退限额
    produce_bytes_per_sec: 1048576    # 1 MB/s
    # fetch_bytes_per_sec: 2097152    # 维度独立，可不配 = 消费不限
  principals:
    cdc-producer:                   # auth tokens 里的 principal 名
      produce_bytes_per_sec: 10485760 # 10 MB/s
    flink:
      fetch_bytes_per_sec: 4194304    # 4 MB/s（生产不限）
```

语义要点：

- **不配置 `quotas:` 段 = 完全不启用**，热路径一次布尔判断短路，零开销（与 auth 关闭同模式）；
- 桶容量 = 速率 × 5s：允许短时突发，长期均值收敛到限速值；
- 按请求**整批**扣减：100 条的 ProduceBatch 一次计总字节（key+value），不逐条进令牌逻辑；
- 令牌不足**立即**回 **1017 QUOTA_EXCEEDED**（不做服务端延迟应答——热路径不挂请求），客户端自行退避重试（SDK/CLI 场景建议指数退避或降速）；
- 消费方向按 FETCH **实际返回**字节计（响应建成后计费，读到多少扣多少）；
- auth 未启用时全部流量合并为一个匿名桶（`default` 限额）；
- `__replicator`（灾备复制）走服务端内部存储路径，天然不受配额限制；DLQ 信封写入低频，不计额。

监控：`qrelay_quota_rejected_produce_total` / `qrelay_quota_rejected_fetch_total`（按身份累计拒绝次数，见 §7.1）。

## 7. 运维操作

### 7.1 监控（Prometheus 指标导出）

v0.6.1 起内置 Prometheus exposition：在配置中加 `metrics.bind_address` 即启用，
不配置则完全不监听（零开销）。

```yaml
metrics:
  bind_address: "0.0.0.0:15401"
```

```bash
# 手动抓取验证
curl http://localhost:15401/metrics

# Prometheus scrape_config 示例
scrape_configs:
  - job_name: qrelay
    static_configs:
      - targets: ["qrelay-host:15401"]
```

实现为极简 HTTP（只应答 `GET /metrics`，短连接，无中间件依赖），指标全部来自
热路径原子计数（Relaxed），对数据面无锁竞争。

#### 指标清单

| 指标 | 类型 | 标签 | 说明 |
|------|------|------|------|
| `qrelay_build_info` | gauge | version | 构建信息（值恒为 1，用标签做版本对齐） |
| `qrelay_uptime_seconds` | gauge | - | 进程运行秒数 |
| `qrelay_connections_accepted_total` | counter | - | 累计接受的 TCP 连接 |
| `qrelay_active_connections` | gauge | - | 当前打开的连接数 |
| `qrelay_requests_total` | counter | type | 处理的客户端消息数（produce / produce_batch / fetch / commit / connect / heartbeat / create_topic / admin / auth / promote / demote） |
| `qrelay_errors_total` | counter | code, name | 错误应答数（1001-1017，name 为错误码名） |
| `qrelay_messages_produced_total` | counter | topic, partition | 追加的消息数 |
| `qrelay_bytes_produced_total` | counter | topic, partition | 追加的消息字节数（key + value） |
| `qrelay_messages_fetched_total` | counter | topic, partition | FETCH 返回的消息数 |
| `qrelay_bytes_fetched_total` | counter | topic, partition | FETCH 返回的字节数（key + value） |
| `qrelay_partition_latest_offset` | gauge | topic, partition | 分区最新消息 offset（空分区为 -1） |
| `qrelay_group_consumers` | gauge | group | 消费组当前活跃消费者数 |
| `qrelay_committed_offset` | gauge | topic, group, partition | 组已提交位点（下一条待读 offset） |
| `qrelay_consumer_lag` | gauge | topic, group, partition | 消费滞后 = 分区末尾 − 已提交位点 |
| `qrelay_disk_used_percent` | gauge | - | 数据盘使用率（1s 采样） |
| `qrelay_disk_free_bytes` | gauge | - | 数据盘剩余字节 |
| `qrelay_disk_total_bytes` | gauge | - | 数据盘总字节 |
| `qrelay_disk_watermark_percent` | gauge | - | 配置的磁盘水位线（0 = 禁用） |
| `qrelay_failover_events_total` | counter | - | 仲裁事件数（每次成功 promote / 被接受的 Demote +1，v0.9） |
| `qrelay_cluster_role` | gauge | role | 当前角色 0/1 × 3 行（primary/standby/fenced，v0.9） |
| `qrelay_cluster_term` | gauge | - | 当前仲裁 term（v0.9） |
| `qrelay_quota_rejected_produce_total` | counter | - | 生产配额拒绝（1017）累计次数（v0.9） |
| `qrelay_quota_rejected_fetch_total` | counter | - | 消费配额拒绝（1017）累计次数（v0.9） |
| `qrelay_metrics_scrapes_total` | counter | - | 指标端点被抓取次数 |

#### 告警建议

| 规则 | 表达式示例 | 说明 |
|------|-----------|------|
| 消费停滞 | `qrelay_consumer_lag > 100000` 持续 5m | 消费者掉队或退出 |
| 磁盘逼近水位 | `qrelay_disk_used_percent > qrelay_disk_watermark_percent - 5` | 提前扩容/清理，否则写入将被 1015 拒绝 |
| 错误激增 | `rate(qrelay_errors_total[5m]) > 0` | 关注 name 标签定位错误码 |
| 仲裁发生 | `increase(qrelay_failover_events_total[5m]) > 0` | 主备切换了——立即按 runbook 跟进（v0.9） |
| 身份被限速 | `rate(qrelay_quota_rejected_produce_total[5m]) > 0` | 该身份超配额持续被拒——调限额或降速（v0.9） |

### 7.2 日志

日志默认输出到 stdout，可通过重定向保存：

```bash
# 输出到文件
./qrelay > /var/log/qrelay.log 2>&1

# 使用 logrotate
/usr/bin/limit_logsize qrelay /var/log/qrelay.log 104857600 5
```

### 7.3 数据清理

#### 自动清理

根据 `retention` 配置自动清理（**启动时立即执行一轮**，此后每 60 秒一轮，segment 级删除）：

```yaml
retention:
  max_age_ms: 604800000    # 7天
  max_bytes: 10737418240    # 10GB
```

清理规则：

- **按时间**：segment 文件最后修改时间距今超过 `max_age_ms` → 删除；
- **按大小**：分区内 segment 总大小超过 `max_bytes` → 从最旧的非活跃 segment 开始删，直到回到限额内；
- **活跃 segment（正在写入的最后一段）永不删除**，保证写入不受影响；
- 删除时对应的 `.idx` 稀疏索引文件一并移除；
- 两个条件任一满足即触发删除；**`max_age_ms: 0` / `max_bytes: 0` 表示该策略禁用**（永不按该维度清理）。
  > 语义注记：旧版本曾把 0 解释为"清理所有非活跃段"，配合启动即跑的首轮清理，
  > 配置 0 的服务重启瞬间会清光历史段（crash 注入测试实测踩中）。现 0 统一为
  > "禁用"；真想立刻清空，配 1ms 即可等价达成。

> 注意：被清理区间的 FETCH 返回空（标准日志保留语义）。消费组应保持位点提交
> 频率高于保留窗口，否则位点落后于保留窗口后需重置消费位点。

#### 手动清理

```bash
# 停止服务
sudo systemctl stop qrelay

# 删除旧数据
rm -rf /var/lib/qrelay/topics/*

# 重启服务
sudo systemctl start qrelay
```

### 7.4 备份与恢复

```bash
# 备份
sudo systemctl stop qrelay
sudo tar -czf qrelay-backup-$(date +%Y%m%d).tar.gz /var/lib/qrelay
sudo systemctl start qrelay

# 恢复
sudo systemctl stop qrelay
sudo rm -rf /var/lib/qrelay
sudo tar -xzf qrelay-backup-20240115.tar.gz -C /
sudo systemctl start qrelay
```

## 8. 故障排除

### 8.1 服务启动失败

**检查端口是否被占用**:

```bash
# Linux
netstat -tlnp | grep 15367

# macOS
lsof -i :15367
```

**检查数据目录权限**:

```bash
ls -la /var/lib/qrelay
```

### 8.2 客户端连接失败

**检查防火墙**:

```bash
# Linux
sudo firewall-cmd --list-ports
```

**检查服务是否监听**:

```bash
telnet <server-ip> 15367
```

### 8.3 消息消费异常

**检查 offset 是否正确**:

```bash
./qrelay-cli group offset <topic> <group>
```

**从头重新消费**:

```bash
./qrelay-cli consume <topic> -g <group> --from-beginning
```

**检查分区分配**:

消费者连接时会显示分配的分区：
```
Connected to group 'my-group', partitions=[0, 2]
```

如果没有分配到分区，可能是因为：
1. Topic 没有数据
2. 其他消费者占用了所有分区

## 9. 扩展阅读

- [协议文档](./02-protocol.md) - 消息类型和交互流程
- [客户端实现指南](./04-sdk-guide.md) - 官方 Rust SDK 与自研客户端实现要点