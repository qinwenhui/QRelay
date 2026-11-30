# 07 · 灾备复制与自动仲裁

> 异步 pull 复制 + term 围栏仲裁。QRelay 是单机中继，灾备目标是**整机不可用时的接管能力**（RPO 亚秒级）——不是多副本高可用，无 quorum、不承诺故障瞬断无感。
> - v0.7.0：复制链路 + 人工提升（删配置段重启）；
> - v0.9.0：**自动仲裁**——`failover: auto` 老主失联超时自动提升（RTO = 超时秒级）、`Promote`/`Demote` 消息 + CLI `failover` 计划内切换、term 围栏老主（1016 只读）、standby 写闸（详见 §6）。

## 1. 架构

```
上游生产者 ──PRODUCE──▶ primary (QRelay) ◀──FETCH/COMMIT── standby (QRelay + replication 配置)
        消费者 ◀──FETCH────── primary                        │
                                                     消费者 ◀──FETCH──── standby（接管后）
```

- **primary 复制路径零改动**：只多一段 `dr.standbys` 声明自己的备节点（用于接受围栏，见 §3），
  不知道自己被复制，性能与单机无异。
- **standby 是普通消费者**：内置复制任务以 `__replicator` 消费组独占全部分区，完全复用现有协议与热路径（二进制 FETCH），无复制专用代码侵入服务端。
- **复制位点 = 本地日志水位**：FETCH 永远从本地 `latest+1` 起，无需独立位点文件；重放天然幂等（按原始 offset 去重前缀）。

## 2. 复制协议流程

单连接一问一答（`__replicator-standby`），断线指数退避 1s→30s 重连重建会话：

1. `AUTH`（primary 启用认证时；需 `read:topic:*` + `read/write:group:__replicator` + `admin:cluster:*`）
2. `COMPRESSION{["lz4"]}` 协商（v0.8）：FETCH 应答记录块满阈值压 0x0F——
   字节受限链路追赶吞吐 ×压缩比；老 primary（不认识该消息）会断连 →
   自动重建未压缩会话，功能无损
3. `LIST_TOPICS`（每 `discover_interval_ms`，默认 2s）：发现新 topic / 分区扩容 → 本地建题对齐分区数；分区数变化触发**会话重建**（重连全量接管）；应答携带 `cluster_term`（v0.9）——standby 记录见过的最大 primary term，保证 wipe 后重新提升 term 仍单调
4. `CONNECT(topic, group=__replicator)`：逐 topic 独占全部分区（组内单消费者）
5. 每轮对每个分区 `FETCH(local 水位, max_bytes=fetch_max_bytes)`（二进制线格式，wait_ms=0，协商成功后应答 0x0F 压缩帧）：
   - 按**原始 offset/timestamp** 写入本地日志（`append_replicated_batch`：幂等去重前缀 + 容洞前跳）
   - primary retention 删掉的区间按前跳处理（有数据随首条记录前跳，无数据纯水位前跳）
6. 每 `offsets_interval_ms`（默认 5s）`LIST_GROUPS`：primary 各消费组位点 **clamp 到本地水位**后写本地 OffsetStore（重复消费可接受、跳过不可接受）
7. 定期 `COMMIT` 本地水位到 primary 的 `__replicator` 组——**主侧 `consumer_lag{group="__replicator"}` 即复制滞后，免费可观测**
8. 分叉检测：primary 水位落后于本地（老主未清数据回接）时告警并拒绝

## 3. 配置

两侧都要配置：**primary 侧**用 `dr` 段声明自己的备节点，**standby 侧**配置 `replication` 段。

**primary 侧**（声明备节点；完整示例见 `config-dr-standby-example.yaml` 顶部注释）：

```yaml
dr:
  standbys: ["10.0.0.13"]        # 备节点地址（IP 或 IP:端口，只比对 IP；不支持主机名）
  # cluster_id: "default"   # 须与 standby 的 replication.cluster_id 一致
```

| 字段 | 默认 | 说明 |
|------|------|------|
| `standbys` | 无 | 本节点的备节点地址列表。配置后只有列表内地址发起的围栏（`Demote`）会被接受；留空 = 不限来源（仅建议在启用认证时留空） |
| `cluster_id` | default | 与 standby 的 `replication.cluster_id` 对照 |

> **围栏只对声明过的主备成员生效**：配置了 `replication`（standby，或由 standby 提升而来），
> 或配置了 `dr.standbys` 的节点才可能被围栏；两者都没有的节点是独立单机，拒绝一切 `Demote`。
> **参与灾备的主节点必须配置 `dr.standbys`**——否则切换或提升后老主不会被围栏，仍在接受
> 写入（应答里 `fenced=false` 并给出提示）。

standby 侧 `config.yaml` 增加一段（完整示例见 `config-dr-standby-example.yaml`）：

```yaml
replication:
  primary_address: "10.0.0.14:16377"   # 主库地址（明文或 TLS 端口）
  # token: "..."                          # 主库启用认证时必填
  cluster_id: "default"                   # 集群标识（主备两侧必须一致，Demote 校验）
  poll_interval_ms: 100                   # 追平后空转轮询节奏
  discover_interval_ms: 2000              # 新 topic / 分区扩容发现
  offsets_interval_ms: 5000               # 消费组位点同步
  fetch_max_bytes: 4194304                # 单次 FETCH 窗口（字节）
  failover: manual                        # manual（缺省）= 人工提升；auto = 失联超时自动提升
  failover_timeout_secs: 30               # auto：无进展超时（秒），超过即提升
  failover_max_lag_msgs: 1000000          # auto：滞后护栏（条），超过不提升只告警；0 = 不限
```

| 字段 | 默认 | 说明 |
|------|------|------|
| `primary_address` | 必填 | primary 的 host:port |
| `token` | 无 | 主库启用 auth 时必填（权限见 §2） |
| `cluster_id` | default | 集群标识；`Demote` 的 cluster_id 不匹配直接拒绝（防错集群误围栏） |
| `poll_interval_ms` | 100 | 追平后的轮询间隔；追赶期 FETCH 连续满窗口返回，不受此限制 |
| `discover_interval_ms` | 2000 | LIST_TOPICS 周期 |
| `offsets_interval_ms` | 5000 | 消费组位点同步周期 |
| `fetch_max_bytes` | 4MB | 单次 FETCH 预算；追赶吞吐 = 窗口 ÷ 单次往返耗时 |
| `failover` | manual | `auto` 时复制任务自身守护提升判定（§6.3），无需人工介入 |
| `failover_timeout_secs` | 30 | auto 模式的"数据级健康"超时（§6.3 判定 ②） |
| `failover_max_lag_msgs` | 1000000 | auto 模式提升前的滞后上限护栏（§6.3 判定 ③）；0 = 不限 |

## 4. 运维 Runbook

### 4.1 部署

前提：primary 侧已配置 `dr.standbys` 指向 standby（§3）——否则提升后老主不会被围栏。

1. standby 机器部署同一版本 qrelay 二进制，配置 `server.bind_address`、`storage.data_dir`、`metrics` + `replication:` 段；
2. 启动 → 日志出现 `[Replication] 拉取节奏: ...` 即正常；
3. 巡检指标（primary 侧）：`qrelay_consumer_lag{group="__replicator"}` 应稳定在小值（尾随态 = 1 个轮询周期内的量）。

### 4.2 提升（failover）

v0.9 起三种路径，全部走同一提升执行体（term+1 落盘 `cluster.meta` → 写闸开放 → 尽力围栏老主，详见 §6）：

**A. 计划内切换（推荐入口：CLI）**

```
1. qrelay-cli --address <standby:port> failover -r "planned switchover"
   → PromoteOk{term, fenced}：fenced=true 表示老主已收 Demote 转只读
     fenced=false = 老主拒绝或未收到围栏（多半是老主的 dr.standbys 没列出备节点地址）：
     老主仍在接受写入，必须立即处置——先停老主，再按 C 流程重做 standby
2. 把生产者/消费者切到 standby 地址（DNS/VIP/改配置）
3. 老主此后写入全拒（1016 只读）；择机按 C 流程重做 standby
```

手动等效：向 standby 发 `Promote{reason}` 消息（ACL `admin:cluster:*`；`replication.token` 已含该权限）。

**B. 自动失败切换（`failover: auto`）**

老主失联且满足判定（§6.3：曾连上 + 超时无进展 + 滞后护栏内）→ standby 自行提升并尽力 fence 老主。
RTO ≈ `failover_timeout_secs` + 一个重连周期。若老主其实活着（网络分区误判），Demote 送达后老主即转只读——**双主窗口 = 提升到老主收妥 Demote 之间**（同机房通常亚秒；老主不可达时窗口持续到它恢复，§7 诚实声明）。

**C. 老主恢复 / 新 standby 就位（双向都一样）**

```
1. 老主若已被 fence（1016 只读）或带旧数据：清空数据目录
   （fenced 状态持久化在 cluster.meta，跨重启保持，重启不会"变回主"）
2. 加回/保留 replication: 段指向新主 → 启动即自动全量重新复制
3. 新主的 cluster_term 会经 LIST_TOPICS 传给新备——term 链条不断
```

v0.7 的"删 replication 段重启"路径仍可用（启动裁决表 §6.1 的 `meta=standby + 无 replication` 行），但已非首选。

RPO = 故障瞬间未复制的尾部（稳态下 < 1s，见 §5）；RTO：计划内 = 一条命令秒级，auto = 超时秒级。

### 4.3 日常巡检

- `consumer_lag{group="__replicator"}`（primary metrics）：稳态应 ≈ 0–1 个 `poll_interval_ms` 窗口的量；持续增长 = 链路/磁盘问题；
- standby 日志 `[Replication] 拉取节奏`：FETCH 平均耗时应远小于窗口传输时间；`平均响应 N 条/次` 持续等于满窗口 = 追赶中；
- standby 磁盘水位与 primary 同样配置（本演练 primary 侧为压测临时禁用了水位，生产必须开）。

## 5. 验证情况

灾备复制在发布前做过完整的端到端验证，要点如下，供评估可靠性参考：

- **全量追赶一致性**：数千万条、十余 GB 的存量日志从 primary 追平到
  standby，追平后主备各分区 latest offset 逐位一致；追赶全程穿过数十次
  段滚动，无卡死
- **追赶吞吐 = 复制链路带宽**：standby 侧持续拉取、CPU 与磁盘远未饱和时，
  吞吐即链路上限（实测 100Mb/s 链路稳定跑满）。开启传输压缩后同一条链路
  追赶提速约 4 倍、线上传输量缩减一个数量级（压缩比取决于数据冗余度，
  高度模板化的 JSON 可达两位数，普通事件数据为个位数）
- **尾随 RPO**：primary 写入到 standby 落地的间隔为毫秒级，取决于
  `poll_interval_ms`（缺省 100ms）
- **提升演练**：按 §6 提升 standby 后数据完好、消费者 FETCH 正常，
  primary 各分区水位逐位保留
- **对 primary 的影响**：多连接并发生产时有无 standby 挂载基本无差。
  单连接生产在 standby 满窗口追赶期间曾与复制拉取竞争同一分区（早期版本
  实测明显），现已通过读路径快照化消除

> 追赶吞吐的架构上限 = `fetch_max_bytes ÷ (RTT + 传输时间)` × 并发连接数
> （当前单连接）。跨机房高延迟链路建议调大 `fetch_max_bytes`；开启传输
> 压缩（standby 自动协商）可把瓶颈从链路带宽转移到磁盘与 FETCH 往返。

## 6. 自动仲裁

两节点无第三方仲裁者的前提下，用 **epoch（term）围栏**把"双主"从隐式风险变成受控窗口。

### 6.1 角色与状态

每节点持有 `role ∈ {primary, standby, fenced}` 与单调 `term`，提升/围栏时持久化 `{data_dir}/cluster.meta`（tmp+rename 原子写，JSON `{version, term, role}`；独立单机正常情况下不产生该文件）。启动裁决（`ClusterState::load`，唯一入口）：

| cluster.meta | replication 配置 | 角色 | 场景 |
|--------------|------------------|------|------|
| 无 | 无 | primary | 独立单机（term 0），拒绝围栏 |
| 无 | 有 | standby | 复制中，只读 |
| primary | 任意 | primary | **已提升节点重启**：忽略 replication 段（告警提示清理），不会"重启变回 standby 死等死主" |
| fenced | 任意 | fenced | 只读，跨重启保持；恢复走 runbook §4.2C |
| standby | 无 | primary | v0.7 人工提升路径（删段重启），保留兼容 |
| standby | 有 | standby | 正常复制 |

**写闸（role gate）**：standby/fenced 拒绝全部写类消息（Produce×4 / Commit / CreateTopic / Dlq / CompactTopic）→ **1016 NOT_PRIMARY**；读、管理、Promote/Demote 不受限——standby 可继续供读、仲裁通道本身不能被闸掉。这是 v0.7→v0.9 的实质安全修复：v0.7 的 standby 虽约定"接管前不对外写"，但无防护，任何客户端直接 PRODUCE 即造成静默分叉。

### 6.2 提升与围栏

- **提升（promote）**：`term = max(本地 term, 见过的 primary term) + 1`，**先落盘后翻转内存**（落盘失败不提升——宁可保守不越权）；然后尽力围栏老主：新建连接发 `Demote{cluster_id, term, new_primary}`（限时 10s，不阻塞应答太久）。
- **围栏（fence）**：先验成员身份与来源——本节点配置了 `replication`，或 `dr.standbys` 非空且
  Demote 所在连接的对端 IP 在列表内（消息体里的 `new_primary` 只是信息字段，不参与判定）；
  再看 cluster_id 匹配、term **更高** → 转 fenced（写 1016、读不变）。独立单机一律拒绝。term 不更高 → 拒（过时/回放，幂等安全）；发给 standby → 拒（NotApplicable）。fence 落盘失败时**仍翻转内存**——与 promote 相反的不对称是有意的：fence 错向安全，promote 错向不越权。
- **term 传递**：primary 经 `TopicsList.cluster_term` 广播（serde 缺省 0，老 primary 不发该字段——线格式向后兼容）；standby 记录最大值。解决"老主 wipe 后重做 standby、新主再提升"链条中的 term 单调性（本地 meta 已删，但见过老主的 term）。
- **Promote 消息**（计划内切换入口）：要求本节点是 standby（配置了 replication 段）；已 primary → no-op、fenced → 拒。与自动模式共用提升执行体。ACL `admin:cluster:*`。

> **安全说明**：围栏只对声明过的主备成员生效——独立单机（没配 `replication` 也没配
> `dr.standbys`）拒绝一切 `Demote`；配了 `dr.standbys` 的主节点只接受列表内地址发起的围栏。
> 未启用认证时，能连上备节点端口的客户端仍然可以发出 `Promote` 触发一次切换（备节点随后
> 以自己的地址去围栏老主）——对外暴露的部署请启用认证与 ACL（`Promote` / `Demote` 需要
> `admin:cluster:*`）。节点如果被围栏（写入报 1016，`{data_dir}/cluster.meta` 里
> role=fenced）：独立单机确认自己确实是唯一数据副本后，停服务 → 删除 `cluster.meta` →
> 启动即可恢复为写，数据不受影响；主备关系里的节点按 §4.2C 处置。

### 6.3 自动提升判定（`failover: auto`）

复制任务每次会话失败后及退避睡眠中检查，全部满足才提升：

1. **模式**：`failover: auto`（缺省 manual——行为与 v0.7 完全一致）；
2. **超时**：`last_progress` 超过 `failover_timeout_secs`（缺省 30s）。last_progress 是**数据级健康**：只有完整跑完一轮会话循环（发现+位点+拉取全部成功）才刷新，建连成功不刷新——防"primary 假死：accept 正常但请求挂死"无限推迟提升；
3. **曾连上**（ever_connected）：从未连上过老主永不提升——防"配置错地址的空 standby 抢占空库"；
4. **滞后护栏**：`failover_max_lag_msgs`（缺省 100 万，0=不限）——落后超限**不提升**（避免提升一个过时副本丢更多数据），1 分钟限频告警；等追平或人工确认后干预（人工路径 Promote 不受护栏限制）。

提升成功后复制任务立即退出（三处角色哨兵），绝不以 `__replicator` 身份回拉与新本地写入抢水位。

### 6.4 可观测

- `qrelay_failover_events_total`：每次成功的 promote / 被接受的 Demote 各 +1；
- `qrelay_cluster_role{role=...}` 0/1 × 3 行 + `qrelay_cluster_term`：当前角色与 term；
- 日志：`[Promote]` / `[Demote]` / `[Cluster]` 前缀，含 term 与原因；
- 既有 `consumer_lag{group="__replicator"}`（老主侧）在提升前仍是滞后首选观测。

## 7. 已知限制

- **单向异步**：primary 故障瞬间的尾部写入丢失（RPO ≠ 0）；
- **双主窗口存在**：提升与老主收妥 Demote 之间，老主仍接受写入（网络分区 + 老主活着的最坏情形，窗口持续到老主可达或人工干预）。两节点无第三方仲裁者，这是架构边界不是实现疏漏；缓解：提升即投递 Demote（同机房亚秒）、fenced 跨重启持久、滞后护栏限提升时的丢失量。要求强一致免脑裂需外部仲裁（VIP/网关开关），不在本项目范围；
- **老主禁止带旧数据回接**：有分叉检测告警（§2 第 8 条），恢复必须走 §4.2C 清数据重做；
- 复制经消费组路径：primary 的消费者可见性/ACL 对 `__replicator` 生效（需按 §2 授权）；
- standby 对外可读（FETCH 不冲突）；v0.9 起写路径有 1016 写闸硬防护，不再靠流程约束。

## 8. 修复记录：复制永久卡死的两个存储 BUG（v0.7.0 开发中发现）

远端双机演练曾复现"p1/p2/p3 复制永久卡死"（首轮 FETCH 窗口后整段拉空）。插桩（`QRELAY_TRACE_FETCH=1`）+ 并发复现测试定位出**两个独立根因**，均已修复并有确定性回归测试：

1. **空段 latest 缓存投毒**：`create_topic` 预创建 0 字段空段 → 空段期任何扫描把 `latest_offset` 缓存为 `base_offset`（0）且视为不可变 → writer 接管增长后缓存永不失效 → fetch 段门限 `req > actual_latest(0)` 整段永久 SKIP。
   **修复**：writer 接管段（`ensure_writer_in`）与滚动旧段（`rotate_in`）时主动失效对应 reader 的 latest 缓存（源头失效，热路径零开销）。
2. **活跃段判定按路径字符串比较**：writer 路径（`format!` 拼接 `/`）与目录扫描元数据路径（Windows `read_dir` 为 `\`）分隔符可能不一致 → 真活跃段被误判为不可变段 → 走 reader 缓存分支 → 增长期扫描值被永久缓存 → 尾部整段拉不到（Linux 路径恰好一致故远端未现，Windows 复现并锁定）。
   **修复**：活跃段判定与缓存失效匹配改按 `base_offset`（= 段文件名，分区内唯一），路径无关，顺带消除热路径每 fetch 一次的 String 分配。

**教训**：不可变缓存（latest_offset）的生命周期必须与"谁会让文件变化"精确对齐——任何"接管/滚动"生命周期切换点都要让缓存失效；而"活跃段"这类身份判定永远不要用可变格式的字符串，用稳定的数值键。
