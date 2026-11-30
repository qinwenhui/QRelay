# QRelay 部署手册 —— 麒麟 V10 ARM64 部署包

> 交付对象：运维。目标：一个压缩包、三条命令，装完即通过冒烟测试。
> 需要人工决定的只有两件事：**监听地址**和**数据目录**（默认值可直接用）。

---

## 1. 包内容

```
qrelay-1.0.1-kylin-v10-arm64/
├── README-DEPLOY.md        本手册
├── install.sh              一键安装（建用户/装程序/装配置/装服务/启动/冒烟）
├── checks/smoke-test.sh    冒烟测试（可随时单独执行）
├── config/qrelay.yaml      生产配置（性能预设，逐项带注释——每个配置项的作用、
│                           适用场景、何时调整都写在注释里）
├── systemd/qrelay.service  systemd 服务单元
├── bin/                    aarch64 全静态产物（musl），零运行时依赖
│   ├── qrelay              服务端
│   ├── qrelay-cli          命令行工具（建题/查题/收发/位点/备份）
│   └── qrelay-tui          终端监控面板（可选）
├── docs/                   参考文档：02 协议、03 用户指南、07 灾备、08 部署指南、
│                           09 运维手册、10 客户端接入
└── MD5SUMS                 校验
```

**版本**：QRelay 1.0.1。配套客户端：Java 客户端 [qrelay4j](https://github.com/qinwenhui/qrelay4j)，Rust
`qrelay-sdk`（本仓库 `sdk/`）。

**关于 aarch64 全静态产物**：不依赖系统 glibc，与内核页大小无关（4K / 64K 页
均可），在麒麟 V10、统信 UOS、openEuler 等任意 Linux ARM64 上行为一致。

> ⚠ **首次在 ARM 实机部署前请知悉**：包内的 ARM64 二进制已在 qemu-user
> 模拟下完成过功能冒烟（服务端启动、收发、落盘确认、位点、指标）与安装脚本
> 全流程演练（含 systemd 启停），但**没有在麒麟/鲲鹏真机上跑过**（x86_64
> 版本已在生产运行）。`install.sh` 第 0 步会先在本机执行 `qrelay --version`
> 自检，第 6 步自动跑冒烟测试；两步都过才算部署成功。如遇问题请把
> `journalctl -u qrelay -n 200` 的输出发回。

---

## 2. 环境要求

| 项目 | 要求 |
|---|---|
| 操作系统 | 银河麒麟 V10（SP1/SP2/SP3）ARM64；统信 UOS ARM、openEuler、Ubuntu ARM 亦可 |
| CPU | ARMv8-A 64 位（鲲鹏 920 / 飞腾 FT-2000+/S2500 等），建议 ≥ 4 核 |
| 内存 | 建议 ≥ 8GB；服务端自身常驻约 10–70MB，其余留给系统页缓存（直接决定写入吞吐） |
| 磁盘 | **独立数据盘**，NVMe 最优、SSD 次之；容量见 §6；文件系统 ext4 或 xfs，挂载加 `noatime` |
| 网络 | 服务端口 **15367/TCP**（可改）；指标端口 16369 仅本机回环 |
| 软件 | bash、systemd、coreutils；`curl` 可选（指标自检用）。**无其他依赖** |
| 权限 | root 执行安装；服务以专用用户 `qrelay` 运行（脚本自动创建，非 root） |
| SELinux | 可保持 Enforcing（脚本会恢复安全上下文），无需关闭 |

---

## 3. 快速部署

```bash
# ① 校验下载的压缩包（同目录下的 .md5 文件）并解包
md5sum -c qrelay-1.0.1-kylin-v10-arm64.tar.gz.md5
tar xzf qrelay-1.0.1-kylin-v10-arm64.tar.gz
cd qrelay-1.0.1-kylin-v10-arm64
md5sum -c MD5SUMS                    # 校验包内文件

# ② 安装 + 开机自启 + 启动 + 自动冒烟
bash install.sh
```

想先改配置再启动：

```bash
bash install.sh --no-start      # 只安装
vi /etc/qrelay/config.yaml      # 按需修改（每个配置项都有注释）
# 若把 storage.data_dir 改到了别的路径（如独立数据盘 /data/qrelay/data），
# 先让服务用户拥有它，否则启动会报权限错误：
mkdir -p /data/qrelay && chown -R qrelay:qrelay /data/qrelay
systemctl start qrelay
bash checks/smoke-test.sh
```

> 数据目录在**独立数据盘**上时，请确认盘已挂载且写了开机自动挂载
> （`/etc/fstab`）；盘没挂上时服务会在系统盘上重建空目录，表现为"数据不见"。

安装脚本做的事（每一步都有回显）：

| 步骤 | 动作 | 位置 |
|---|---|---|
| 0 | 环境检查：架构、root、二进制能否在本机运行 | — |
| 1 | 创建系统用户 `qrelay` 与目录 | — |
| 2 | 安装程序（已有版本自动留 `.bak.<时间戳>` 备份） | `/opt/qrelay/bin/`，并在 `/usr/local/bin/` 建便捷链接 |
| 3 | 安装配置（**已存在则不覆盖**，升级安全） | `/etc/qrelay/config.yaml` |
| 4 | 安装 systemd 服务并设开机自启 | `/etc/systemd/system/qrelay.service` |
| 5 | 启动 | `systemctl restart qrelay` |
| 6 | 冒烟测试 | 见 §4 |

> 远程访问且主机启用了 firewalld 时放行端口：
> `firewall-cmd --permanent --add-port=15367/tcp && firewall-cmd --reload`

---

## 4. 部署后检查

**冒烟测试**（`bash checks/smoke-test.sh`，任意时候可重跑）：建一个 4 分区测试题 →
生产 40 条（前 8 条用落盘确认）→ 核对各分区水位 → 新消费组从头回读 40 条 →
核对消费组位点。全部一致输出 `PASS`。会留下一个约 40 条的小测试题
`smoke-<时间戳>`，随保留策略自动清理，无需处理。

**看启动日志**（应出现下面几行）：

```bash
journalctl -u qrelay -n 50 --no-pager | grep -aE "监听|认证|水位|保留"
#   TCP 服务器监听中: 0.0.0.0:15367
#   认证: 未启用                    （或"已启用，N 个身份"）
#   磁盘水位: 90%
#   最大保留时间: 7 天
```

启动日志里若出现 `未知配置字段`，说明配置里有拼写错误的键（不影响启动，但该键
不生效，请改正）；出现 `配置校验失败` 则服务拒绝启动，日志会一次列全问题。

**端口与指标**：

```bash
ss -tlnp | grep 15367                              # 监听
curl -s http://127.0.0.1:16369/metrics | head -20   # 指标（配置了 metrics 段时）
```

---

## 5. 日常运维

### 5.1 启停与状态

```bash
systemctl status qrelay
systemctl start | stop | restart qrelay
journalctl -u qrelay -f                 # 跟随日志
journalctl -u qrelay --since "10 min ago" -p err
```

`systemctl stop` 发送的是 **SIGINT = 优雅关停**：服务端停止接收、回收连接
（最长 5 秒）、把内存中的写入落盘后退出。请始终用 `systemctl stop/restart`，
不要 `kill -9`（卡死时例外：数据文件有 CRC 校验，被强杀后重启会自动截断撕裂的
尾部，不会损坏已确认的数据）。

### 5.2 日志级别热调整（不重启）

```bash
vi /etc/qrelay/config.yaml             # 改 log.level
kill -HUP $(systemctl show -p MainPID --value qrelay)
```

热重载只对 `log.level` 和 `auth.tokens` 生效；改其他配置项需
`systemctl restart qrelay`。启动时若设了环境变量 `RUST_LOG`，以它为准。

### 5.3 监控指标（Prometheus）

端点 `http://127.0.0.1:16369/metrics`（默认只绑回环；远程采集请改成内网 IP 并
用防火墙限制来源——**端点无认证**）。采集配置示例：

```yaml
scrape_configs:
  - job_name: qrelay
    static_configs: [{ targets: ["10.x.x.x:16369"] }]
```

| 指标 | 含义 | 用途 |
|---|---|---|
| `qrelay_messages_produced_total` / `qrelay_messages_fetched_total` | 累计生产 / 消费条数（按 topic、分区） | 吞吐速率（rate） |
| `qrelay_partition_latest_offset` | 各分区最新 offset | 数据是否在进 |
| `qrelay_committed_offset` | 各消费组已提交位点 | 与上项相减 = 积压 |
| `qrelay_consumer_lag` | 消费滞后条数 | **消费端是否跟得上** |
| `qrelay_group_consumers` | 各消费组在线消费者数 | 实例是否都在 |
| `qrelay_active_connections` | 当前连接数 | 容量 |
| `qrelay_requests_total{type}` / `qrelay_errors_total{code,name}` | 请求 / 错误计数 | 错误码突增告警 |
| `qrelay_disk_used_percent` / `qrelay_disk_free_bytes` | 数据盘使用率 / 剩余 | 接近水位线（90%）前扩容 |
| `qrelay_uptime_seconds` | 运行时长 | 重启检测 |

### 5.4 备份与恢复

```bash
# 在线备份（不停服；须在数据目录所在机器执行）
qrelay-cli backup --data-dir /var/lib/qrelay/data --out /backup/qrelay-$(date +%F) --verify
```

备份是一致性快照拷贝，`--verify` 会逐文件重算 CRC。恢复：`systemctl stop qrelay`
→ 用备份目录替换 `/var/lib/qrelay/data` → `chown -R qrelay:qrelay` → `systemctl
start qrelay`。建议每日一次 + 保留 7 份（cron）。

### 5.5 升级

新包解压后同样执行 `bash install.sh`：旧二进制自动备份为 `.bak.<时间戳>`，
配置文件不覆盖，服务重启后自动冒烟。

### 5.6 回滚

```bash
systemctl stop qrelay
cp -f /opt/qrelay/bin/qrelay.bak.<时间戳> /opt/qrelay/bin/qrelay        # cli、tui 同理
systemctl start qrelay
```

1.x 各版本数据格式兼容，回滚不需要动数据目录。

---

## 6. 配置项说明（全部）

完整注释见 `config/qrelay.yaml`，这里给出总表。标 **必填** 的两项之外皆可省略
（省略 = 使用缺省值）。

### server —— 监听与连接

| 配置项 | 本包取值 | 缺省 | 作用 | 何时调整 |
|---|---|---|---|---|
| `bind_address` **必填** | `0.0.0.0:15367` | — | 明文 TCP 监听地址 | 只对内网开放时改成内网网卡 IP |
| `max_connections` **必填** | `8192` | — | 并发连接上限，超出拒绝；`0` = 不限 | 按"实例数 × 每实例连接数 × 2"估算，一般不改 |
| `max_request_bytes` | `16777216`（16MB） | 64MB | 单帧上限；最坏在途内存 ≈ 连接数 × 本值 × 3 | 设为业务单批最大字节的 2 倍以上；小内存机器调小 |
| `tls.bind_address` / `cert_file` / `key_file` | 未启用 | 无 | 额外监听 TLS 端口（明文端口不变） | 跨机房 / 不可信网络必须启用 |

### storage —— 存储引擎

| 配置项 | 本包取值 | 缺省 | 作用 | 何时调整 |
|---|---|---|---|---|
| `data_dir` **必填** | `/var/lib/qrelay/data` | — | 数据目录 | 放独立数据盘 |
| `segment_size` **必填** | `1073741824`（1GB） | — | 日志段大小，写满滚动 | 小数据量可用 256MB 让清理更及时 |
| `sync_write` | `false` | `false` | 每条写入都 fsync | **保持 false**；掉电不丢由客户端 `acks=2` 按请求实现 |
| `index_interval` | `1000` | `1000` | 稀疏索引间隔（条） | 大量按位点随机回放时调小到 100 |
| `flush_interval_ms` | `1000` | `1000` | acks=1 写入的周期落盘间隔 = 掉电丢失窗口上界；`0` = 关闭 | 数据可重建或压测时设 0 |
| `disk_watermark_percent` | `90` | `90` | 数据盘使用率上限，达到后拒绝写入（1015），读不受影响；`0` = 禁用 | 一般不改；被 1015 拒绝 = 该扩容或缩短保留 |
| `compact_interval_secs` | `0` | `0` | 压实 topic 的后台自动压实周期（秒） | 有"最新状态表"类 topic 时设 600 |
| `compact_delete_retention_ms` | `86400000`（24h） | 24h | 压实时墓碑的保留期 | 消费端可能离线超过 24h 时调大 |

### retention —— 保留策略

| 配置项 | 本包取值 | 缺省 | 作用 | 何时调整 |
|---|---|---|---|---|
| `max_age_ms` | `604800000`（7 天） | 7 天 | 段文件最后写入距今超过该值即整段删除；`0` = 不按时间清理 | 按业务最长回放时长；磁盘紧张时缩短 |
| `max_bytes` | `53687091200`（50GB） | 10GB | **单个分区**日志段总大小上限，超出从最旧的非活跃段删；`0` = 不按大小清理 | **磁盘容量 ≈ Σ(各 topic 分区数 × 本值) × 1.2**，据此规划 |

两项同时生效、互为兜底；活跃段（正在写的最后一段）永不删除。

### log / auth / metrics

| 配置项 | 本包取值 | 缺省 | 作用 | 何时调整 |
|---|---|---|---|---|
| `log.level` | `info` | `info` | 日志级别；**可热重载** | 排障时临时 `debug` |
| `auth.enabled` | `false` | `false` | 认证 + 访问控制开关 | **生产建议开启**（见 §8） |
| `auth.tokens[]`（`token` / `principal` / `allow`） | 未配置 | 空 | token → 身份 → 规则（`op:resource:pattern`）；**可热重载** | 开启认证时配置 |
| `metrics.bind_address` | `127.0.0.1:16369` | 不启用 | Prometheus 指标端点（无认证） | 远程采集时改内网 IP |

### replication / dr / quotas（本包均未启用）

| 配置项 | 缺省 | 作用 | 何时启用 |
|---|---|---|---|
| `replication.primary_address` / `token` / `cluster_id` | 无 | 配置后本节点作为**灾备 standby** 从 primary 拉取复制 | 需要主备时；见 docs/07 |
| `replication.failover` / `failover_timeout_secs` / `failover_max_lag_msgs` | `manual` / 30 / 100 万 | 自动提升开关与判定阈值 | 需要无人值守切换时设 `auto` |
| `replication.poll_interval_ms` / `discover_interval_ms` / `offsets_interval_ms` / `fetch_max_bytes` | 100 / 2000 / 5000 / 4MB | 复制轮询、发现、位点同步间隔与窗口 | 窄带宽链路调小 `fetch_max_bytes` |
| `dr.standbys` / `dr.cluster_id` | 无 / `default` | 声明本节点是灾备**主**：只有列表内地址可以围栏本节点 | 主备部署时在主节点配置备节点地址；见 docs/07 |
| `quotas.default` / `quotas.principals` | 不启用 | 按身份 × 方向的令牌桶（速率 B/s，容量 = 速率 × 5s），不足回 1017 | 多业务共用、需防止一方打满时 |

**容量规划速查**

- 磁盘占用上限 ≈ Σ(各 topic 的分区数 × `retention.max_bytes`) × 1.2（索引与滚动余量）。
  例：4 分区 topic × 50GB → 约 240GB。
- 内存：服务端常驻 10–70MB；其余内存作为页缓存直接提升写入吞吐，无需为 QRelay 预留。
- 连接：每个客户端对象占 1 条长连接。

---

## 7. 性能

### 7.1 服务端能力参考

下表为 **x86_64 16 核服务器的实测**（每条消息的**服务端** CPU 成本，原生
客户端逐级加压），ARM64 尚未实测，仅作量级参考：

| 场景 | 吞吐 | 服务端每条 CPU |
|---|---|---|
| 攒批生产（1KiB × 64 条/批，页缓存确认） | 1 连接 99 万 → 8 连接 441 万 msg/s | 0.86–0.88 µs |
| 攒批生产（200B × 100 条/批） | 16 连接 845 万 msg/s | 0.60 µs |
| 消费（1KiB，Span 直通） | 1 连接 106 万 → 8 连接 264 万 msg/s | 0.47–1.43 µs |
| 落盘确认生产（acks=2，16 流） | 约 9 万 msg/s | 受磁盘 fsync 能力约束 |

### 7.2 配置层面的性能要点

1. **持久化按请求选档，不要全局 `sync_write`**：客户端 `acks=1`（缺省）页缓存
   即确认，吞吐高一个数量级；只对真正不能丢的批次用 `acks=2`。
2. **`flush_interval_ms` 保留 1000**：丢失窗口有界且吞吐几乎不受影响。
3. **数据盘决定落盘确认的上限**：`acks=2` 吞吐 ≈ fsync 频率 × 批大小——NVMe
   上 1KiB×64 的批约 9 万 msg/s；攒更大的批线性提升。
4. **保留策略给足磁盘余量**：数据盘接近 90% 水位会拒绝写入。

### 7.3 系统层建议（未在麒麟上逐项验证，按需采用）

```bash
# 文件描述符：systemd 单元已设 LimitNOFILE=100000
# 网络吞吐 ≥ 10GbE 时放宽 socket 缓冲（/etc/sysctl.d/99-qrelay.conf）
net.core.somaxconn = 65535
net.ipv4.tcp_max_syn_backlog = 65535
net.core.rmem_max = 67108864
net.core.wmem_max = 67108864
# 数据盘挂载加 noatime；CPU 调频设为 performance
```

### 7.4 客户端侧（对吞吐影响最大）

| 做法 | 效果 |
|---|---|
| **攒批**：一次 ProduceBatch 带 100–1000 条 | 未攒批的逐条请求每个约 15µs 服务端 CPU，攒批后每条 < 1µs |
| **Span 直通**：Java `ClientConfig.builder().spanFetch(true)`；Rust SDK `ConnectionOptions::new(..).with_span()`；CLI `--span` | 消费路径服务端不再逐条组帧；SDK 实测消费 +25% |
| **长轮询**：`pollWaitMs` 500（Java）/ `wait_ms`（Rust） | 追平后挂在服务端，新消息毫秒级到达，不空转 |
| **压缩只在广域网开**：内网不压缩；Span 与压缩同开时 Span 优先 | 省两端 CPU |
| **消费实例数 ≤ 分区数** | 多出的实例分不到分区，空等 |
| **FIFO 磁盘不要用于 acks=2 的高频小批** | fsync 串行会崩档 |

---

## 8. 安全建议

1. **开启认证**（内网也建议）：编辑 `/etc/qrelay/config.yaml`

   ```yaml
   auth:
     enabled: true
     tokens:
       - token: "<随机长串：openssl rand -hex 24>"
         principal: "producer-app"
         allow: ["write:topic:*"]
       - token: "<另一随机长串>"
         principal: "consumer-app"
         allow: ["read:topic:*", "read:group:my-group", "write:group:my-group"]
       - token: "<运维 token>"
         principal: "ops"
         allow: ["all:all:*"]
   ```

   `systemctl restart qrelay` 生效；之后**轮换 token 不用重启**——改文件后
   `kill -HUP`，持有旧 token 的在线连接立即被踢下线，其余连接不受影响。
   客户端相应配置 token（Java `ClientConfig.builder().token(..)`，Rust SDK
   `ConnectionOptions::new(..).with_token(..)`，CLI `--token` 或环境变量
   `QRELAY_TOKEN`）。
2. **TLS**：跨机房或不可信网络时启用 `server.tls`，证书用绝对路径；客户端
   `tls(true)`。
3. **防火墙**：只对业务网段开放 15367；指标端口 16369 不对外的。
4. **运行用户**：服务以非 root 的 `qrelay` 用户运行，配置文件权限 600。
5. **主备部署**：在主节点配置 `dr.standbys` 声明备节点地址——只有声明过的主备成员才
   接受围栏（`demote`），独立单机一律拒绝；未启用认证时能连上备节点的客户端仍然可以
   触发一次切换，所以主备部署建议开启认证。

---

## 9. 客户端接入

| 客户端 | 坐标 / 位置 | 说明 |
|---|---|---|
| Java | [qrelay4j](https://github.com/qinwenhui/qrelay4j)（含 Spring Boot Starter） | Java 8+ |
| Rust | `qrelay-sdk`（QRelay 仓库 `sdk/`） | Producer / Consumer / Admin |
| 命令行 | 本包 `bin/qrelay-cli` | 调试、查位点、备份 |
| 自研 | 协议文档 `docs/02-protocol.md` | 长度前缀帧 + JSON / 二进制双格式 |

客户端关键配置建议：`brokerAddress` 指向本机 15367；消费组名按业务独立；
`assignmentRefreshMs` / `assignment_refresh_interval` 保持缺省 30 秒（故障转移
需要）；处理成功后再提交位点（at-least-once）。接入细节见 `docs/10-client-integration.md`。

---

## 10. 常见问题

### 错误码

| 码 | 名称 | 含义与处理 |
|---|---|---|
| 1001 | TOPIC_NOT_FOUND | topic 不存在：先 `qrelay-cli topic create` |
| 1002 | PARTITION_NOT_FOUND | 分区不存在或越界 |
| 1003 | INVALID_OFFSET | 位点非法（负数等） |
| 1004 | CLIENT_NOT_REGISTERED | 未注册或不在该消费组：客户端重新 CONNECT |
| 1005 | GROUP_NOT_FOUND | 消费组不存在 |
| 1006 | STORAGE_WRITE_FAIL | 存储写入失败：查数据盘与日志 |
| 1007 | PROTOCOL_ERROR | 请求格式错误（含超过 `max_request_bytes`） |
| 1008 | CONSUMER_IN_GROUP | 消费者已在另一个组 |
| 1009 | NO_MESSAGE | 没有消息（正常状态，非错误） |
| 1010 | NOT_PARTITION_OWNER | 分区被重平衡：客户端重新 CONNECT（官方客户端自动处理） |
| 1011 | INVALID_NAME | topic/组名非法（仅 `[A-Za-z0-9._-]`，1–255 字符） |
| 1012 | AUTH_REQUIRED | 未认证：连接首条消息发 AUTH |
| 1013 | AUTH_FAILED | token 错误 |
| 1014 | FORBIDDEN | 已认证但无权限：检查 `allow` 规则 |
| 1015 | DISK_FULL | 数据盘使用率超过水位线：扩容或缩短保留策略 |
| 1016 | NOT_PRIMARY | 本节点是灾备备用节点，只读 |
| 1017 | QUOTA_EXCEEDED | 身份的流量配额耗尽 |

### 排查

| 现象 | 看哪里 |
|---|---|
| 服务起不来 | `journalctl -u qrelay -n 50`：配置校验问题会一次列全；端口被占看 `ss -tlnp` |
| 客户端连不上 | `ss -tlnp \| grep 15367` 是否监听；防火墙；地址端口 |
| 写入被拒（1015） | `qrelay_disk_used_percent`；清理或扩容数据盘 |
| 消费不前进 | `qrelay_consumer_lag`、`qrelay_group_consumers`（实例是否在线、是否超过分区数） |
| 生产慢 | 是否逐条发送（改攒批）；是否全部 `acks=2`（只对必要的批次用）；数据盘 fsync 能力 |
| 日志里大量 `[on_disconnect] connection_tracker 中未找到 addr` 的 WARN | 已知无害：生产者、命令行工具等非消费者连接断开时都会打这一行，每次连接断开一条，不影响功能 |
| 消费慢 | 客户端是否开 Span；是否开了压缩（内网关掉）；FETCH 窗口 `fetchMaxBytes`（建议 1MB） |

---

## 11. 已知限制

- **单机服务**：一个 QRelay 实例即全部数据；高可用需另部署灾备 standby
  （`replication` 段，见 docs/07）。
- **保留策略按段删除**：清理粒度是一个日志段（本包 1GB），磁盘占用有相应浮动。
- **消费组分区独占**：一个分区同一时刻只归一个消费者实例；实例数超过分区数时多出
  的实例空等。
- **ARM 实机验证**：见文首声明。
