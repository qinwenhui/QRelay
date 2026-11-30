# QRelay 运维手册（Runbook）

面向对象：值班/运维工程师。日常巡检、监控告警、容量、故障处置矩阵、
热操作 SOP、灾备演练、备份恢复。部署安装见[部署手册](./08-deployment-guide.md)；
协议与功能细节见[用户手册](./03-user-guide.md)。

约定：下文 `QCLI` = `qrelay-cli` 路径（如 /opt/qrelay/bin/qrelay-cli），
`PORT` = 明文端口（缺省 15367），`MPORT` = metrics 端口（如 16369）。

---

## 1. 日常巡检

### 1.1 每日巡检项（5 分钟）

| 检查 | 命令/方法 | 健康标准 |
|------|----------|---------|
| 进程存活 | `systemctl is-active qrelay` | active |
| 连接数 | `curl -s 127.0.0.1:MPORT/metrics \| grep qrelay_active_connections` | 与业务预期一致（非 0、不贴 max_connections） |
| 错误计数 | `curl -s .../metrics \| grep qrelay_errors_total` | 无持续增长（1006 持续增长 = 存储故障，立即处置） |
| 消费滞后 | `qrelay_consumer_lag` 各行 | 业务可容忍范围内（持续不降才异常） |
| 磁盘水位 | `qrelay_disk_used_percent` vs `qrelay_disk_watermark_percent` | used < watermark - 10 |
| 主备复制（如有） | `qrelay_replication_lag_messages` + `qrelay_replication_connected` | connected=1 且 lag 收敛有界 |
| 集群角色 | `qrelay_cluster_role`（0=primary,1=standby,2=fenced） | 与规划一致，夜间无翻转 |
| 日志扫错 | `journalctl -u qrelay --since "1 day ago" \| grep -iE "error|warn" \| tail` | 无新增异常模式 |

### 1.2 每周巡检项

- 磁盘增长速率 vs 容量估算（部署手册 §1.3），预测剩余天数；
- TLS 证书有效期（`openssl x509 -enddate -noout -in server.crt`）；
- token/ACL 审计：比对 /etc/qrelay/config.yaml 的 tokens 与台账，离职/下线应用是否已撤销；
- compact topic 空间收益复查（`qrelay-cli topic info <t>` 看 bytes，必要时手动 `topic compact`）；
- 主备演练（每月至少一次，见 §6）。

---

## 2. 监控与告警接入

### 2.1 抓取配置（Prometheus）

```yaml
scrape_configs:
  - job_name: qrelay
    scrape_interval: 15s
    static_configs:
      - targets: ['10.0.0.5:16369']   # metrics.bind_address，内网
```

### 2.2 建议告警规则

```yaml
groups:
  - name: qrelay
    rules:
      - alert: QRelayDown
        expr: up{job="qrelay"} == 0
        for: 1m
      - alert: QRelayConnectionsAnomaly
        expr: qrelay_active_connections == 0      # 按业务调整（有流量就该有连接）
        for: 5m
      - alert: QRelayErrorRate
        expr: rate(qrelay_errors_total[5m]) > 1
        for: 5m                                   # 1017 配额/1015 磁盘会在此暴露
      - alert: QRelayDiskNearWatermark
        expr: qrelay_disk_used_percent > on() qrelay_disk_watermark_percent - 10
        for: 10m
      - alert: QRelayConsumerLagHigh
        expr: qrelay_consumer_lag > 1000000       # 按业务 SLA 调
        for: 15m
      - alert: QRelayReplicationDisconnected
        expr: qrelay_replication_connected == 0
        for: 2m
      - alert: QRelayReplicationLagHigh
        expr: qrelay_replication_lag_messages > 1000000   # 与 failover_max_lag_msgs 对齐
        for: 10m
      - alert: QRelayFailoverOccurred
        expr: increase(qrelay_failover_events_total[10m]) > 0   # 任何角色翻转都该有人知道
      - alert: QRelayQuotaRejected
        expr: increase(qrelay_quota_rejected_produce_total[5m]) > 0
```

### 2.3 指标字典

| 指标 | 类型 | 含义 |
|------|------|------|
| qrelay_build_info | gauge | 版本/构建信息（labels: version） |
| qrelay_uptime_seconds | gauge | 进程存活时长（频繁归零=反复重启） |
| qrelay_connections_accepted_total | counter | 累计接受连接 |
| qrelay_active_connections | gauge | 当前连接数 |
| qrelay_requests_total{type} | counter | 各消息类型请求计数 |
| qrelay_errors_total{code,name} | counter | 各错误码计数（1001-1017） |
| qrelay_messages_produced_total{topic,partition} | counter | 生产条数 |
| qrelay_bytes_produced_total{topic,partition} | counter | 生产字节 |
| qrelay_messages_fetched_total{topic,partition} | counter | 消费条数 |
| qrelay_bytes_fetched_total{topic,partition} | counter | 消费字节 |
| qrelay_partition_latest_offset{topic,partition} | gauge | 分区水位 |
| qrelay_group_consumers{group} | gauge | 组内活跃消费者数 |
| qrelay_committed_offset{group,topic,partition} | gauge | 组已提交位点 |
| qrelay_consumer_lag{group,topic,partition} | gauge | 消费滞后（水位-提交位） |
| qrelay_replication_connected | gauge | standby 复制连接状态（1/0） |
| qrelay_replication_lag_messages | gauge | 复制滞后条数 |
| qrelay_replication_messages_total | counter | 已复制条数 |
| qrelay_replication_errors_total | counter | 复制错误计数 |
| qrelay_cluster_role | gauge | 0=primary 1=standby 2=fenced |
| qrelay_cluster_term | gauge | 仲裁 term（单调递增） |
| qrelay_failover_events_total | counter | 提升事件计数 |
| qrelay_quota_rejected_produce_total / _fetch_total{principal} | counter | 配额拒绝计数 |
| qrelay_disk_free_bytes / total_bytes / used_percent / watermark_percent | gauge | 数据盘系列 |

> 拉取排障：`curl -s http://<host>:MPORT/metrics | head`——端点只应答
> GET /metrics（无认证，务必内网 + 防火墙）。

---

## 3. 故障处置矩阵

按症状查表；错误码权威表见用户手册。

### 3.1 服务端类

| 症状 | 诊断 | 处置 |
|------|------|------|
| systemctl 反复重启 | `journalctl -u qrelay` 看配置校验失败项 | 修配置（v0.9.1 起问题一次全列） |
| 起不来：端口占用 | `ss -lntp \| grep PORT` | 改 bind_address 或清占用途径 |
| 磁盘写满报 1015 | `qrelay_disk_used_percent` 触线 | 扩容/下调 retention（需重启）/清理同盘其他目录；**水位防护在读不受影响** |
| OOM/被杀 | `journalctl -k \| grep -i kill`；`qrelay_uptime_seconds` 归零 | 核对 max_connections 与内存；单机消息中继满载 RSS <100MB，异常增长先查连接数 |
| 崩溃后自动恢复 | systemd 拉起日志 | 无需人工（撕裂段自动截断）；确认水位/位点连续 |

### 3.2 客户端类（应用侧报错定位）

| 错误 | 含义 | 客户端处置 / 服务端排查 |
|------|------|----------------------|
| 日志「无法解析客户端消息」 | 对端发了服务端不认识的消息（版本不匹配或客户端 bug），已回 1007、连接不断 | 按 message 定位并修客户端；持续出现要查是哪个应用 |
| 1012 AUTH_REQUIRED | 未认证或**token 刚被热撤销** | 客户端补发 AUTH（新 token）；运维侧：是否刚做过 token 轮换 SOP |
| 1013 AUTH_FAILED | token 错误 | 核对 config.yaml tokens 段；轮换后老 token 立即失效是设计行为 |
| 1014 FORBIDDEN | ACL 无权限 | 核对该 principal 的 allow 规则（op:resource:pattern） |
| 1015 DISK_FULL | 服务端数据盘超水位 | 见 §3.1 磁盘行 |
| 1016 NOT_PRIMARY | 连到 standby/fenced 了 | 客户端切主地址；若为非计划切换按 §6.3 处置 |
| 1017 QUOTA_EXCEEDED | 身份配额耗尽 | 客户端退避重试；运维评估上调 quotas（需重启）或拆分身份 |
| 1010 NOT_PARTITION_OWNER | 消费组重平衡 | 客户端按协议重 CONNECT（SDK 已自动处理） |
| 1006 STORAGE_WRITE_FAIL | 服务端存储读写失败（磁盘 I/O 错误） | 客户端退避重试并告警；运维侧立即查数据盘与日志里的「处理消息失败」 |
| 1007 PROTOCOL_ERROR | 消息无法解析 / 参数非法 / 请求无法执行 | 看 `message`：缺字段、未知消息类型（客户端与服务端版本不匹配）、同一 client_id 加入第二个组等；修客户端 |
| 1001/1002/1003 | topic/分区/offset 参数错 | 应用侧修参数 |

### 3.3 复制/仲裁类

| 症状 | 诊断 | 处置 |
|------|------|------|
| qrelay_replication_connected=0 | standby 连不上 primary | 查 primary 存活/网络/token；退避重连自动恢复，无需重启 |
| 复制 lag 持续不降 | `qrelay_replication_lag_messages` 走势 | 查带宽（fetch_max_bytes/压缩是否协商成功——日志有 COMPRESSION 降级提示）；错峰追赶 |
| 出现双主（两台都在写） | 提升窗口内老主未收到围栏 | 立即停一台写入侧；强一致场景上 VIP/网关外部仲裁（docs/07 §7） |
| 节点被 fenced 只读（写入 1016） | `qrelay_cluster_role{role="fenced"}`=1；`{data_dir}/cluster.meta` 里 role=fenced | **在主备关系里**：按灾备手册 §4.2C 处置（确认新主后清数据重做 standby）。**独立单机被误围栏**（通常是旧版本被误发 demote 留下的；现行版本的独立单机不接受围栏）：停服务 → 删除 `cluster.meta` → 启动，数据不受影响；**切勿**对唯一数据副本执行清数据流程 |
| 自动提升没触发 | failover: manual？lag 超护栏？ | 日志 grep "提升"；护栏触发会有 1 分钟限频告警 |
| 切换/提升后老主仍在接受写入（`fenced=false`） | 老主拒绝了围栏：`dr.standbys` 没列出备节点地址，或两侧 `cluster_id` 不一致 | **立即停掉老主进程**（避免双写）；修正老主 `dr` 配置后按灾备手册 §4.2C 重做 standby |
| 日志出现「拒绝围栏」 | 有客户端向本节点发了 `demote` 但被拒：本节点是独立单机，或来源不在 `dr.standbys` 内 | 非预期即为可疑请求，按来源地址排查；灾备切换失败见上一行 |

---

## 4. 热操作 SOP

### 4.1 token 轮换 / 撤销（SIGHUP，v0.9.1，不断服）

```
1. 编辑 /etc/qrelay/config.yaml 的 auth.tokens：
   - 新增新 token（principal/allow 与旧一致或按新台账）
   - 删除待撤销 token
2. systemctl kill -s HUP qrelay
3. journalctl -u qrelay | grep Reload   → 应见
   "[Reload] token 表已热更新：N → M 个（+a -r），注销被撤销会话 K 个"
4. 验证：QCLI --token 新token topic list  → 成功
        QCLI --token 旧token topic list  → 1013（预期）
5. 通知使用旧 token 的应用换新 token：已连的会话已收 1012，
   重连 + 新 AUTH 即恢复
```

注意：撤销会立即踢掉存量会话（安全优先）——轮换窗口选业务低峰；
enabled 开关不支持热更。其余段（端口/存储/复制/配额）改动 HUP 后不生效，
日志会提示"需重启生效"。

### 4.2 临时调日志级别（SIGHUP，不断服）

```
改 config.yaml 的 log.level: "debug" → systemctl kill -s HUP qrelay
调完记得改回 info 再 HUP 一次（debug 量很大）
```

### 4.3 手动压实 compact topic

```
QCLI topic compact <topic>     # 同步执行，返回删 N 条/整段删 S/字节前后
触发条件：topic 建时 compact: true；幂等可重复执行
```

### 4.4 死信（DLQ）处理

消费端报 Dlq 后消息进 `{topic}.dlq`（同分区号，信封含 original_* 追溯字段）：

```
QCLI consume orders.dlq -g dlq-handler    # 人工/修复程序读死信
修复后可选重放：读到信封里原始 value 再 produce 回原 topic
```

---

## 5. 容量与性能调整

| 目标 | 调整项 | 生效方式 |
|------|--------|---------|
| 提高单连接生产吞吐 | 应用攒批（ProduceBatch 100+ 条/批） | 应用侧 |
| 掉电不丢 | 应用发 acks=2（durable） | 应用侧（吞吐≈fsync频率×批大小） |
| 消费拉空降负载 | FETCH wait_ms 长轮询（500-5000ms） | 应用侧 |
| 扩分区并行度 | 对已有 topic 重新 `qrelay-cli topic create <topic> -p <更大的分区数>` 即可扩充（只增不减）；消费者在下一次重注册（缺省 30s）时接管新分区 | 即时 |
| 磁盘占用 | retention.max_age_ms / max_bytes | **重启生效** |
| 压实空间回收 | compact_interval_secs（后台）或手动 | 手动即时/重启 |
| 复制追赶提速 | fetch_max_bytes 调大 + 确认压缩协商成功 | 重启 |
| 限流 | quotas 段 | 重启 |

性能基线参考（何时该考虑拆分/扩容）：见[部署手册 §1.4](./08-deployment-guide.md)。

---

## 6. 灾备演练 SOP

> 完整原理与风险说明读[灾备文档](./07-disaster-recovery.md)；本节是执行卡片。

### 6.1 计划内主备切换（推荐入口）

```
1. 确认 standby 复制健康：qrelay_replication_connected=1，
   qrelay_replication_lag_messages 接近 0
2. QCLI failover <standby地址:端口> "例行演练"
   → 输出 term 与老主围栏是否送达
3. 验证：新主可写（produce 试一条）；老主读正常、写回 1016（预期）
4. 应用生产/消费地址切到新主
5. 老主恢复为 standby：清空其数据目录 → 配 replication 段指向新主 → 重启
   （重做 standby 后自动全量追赶）
```

### 6.2 紧急切换（primary 宕，failover: auto）

自动行为：primary 不可达超 failover_timeout_secs（缺省 30s）且滞后
< failover_max_lag_msgs（缺省 100 万）→ standby 自动提升（term+1 落盘，
尽力围栏老主）。值班动作：确认 `qrelay_failover_events_total` 增加、新主
可写、应用连接恢复；老主恢复后**禁止直接回接**，按 6.1 第 5 步重做。

### 6.3 双主风险与外部仲裁

提升到老主收妥围栏之间存在**双主窗口**（异步复制架构固有）。强一致
要求场景：前置 VIP/网关做单写入口（docs/07 §7）。演练时若两台同时可写：
以 term 高者为准（`qrelay_cluster_term`），立即停另一台。

---

## 7. 备份与恢复

- **在线备份**（不停服，v1.0）：在数据盘所在机器执行
  ```bash
  qrelay-cli backup --data-dir /var/lib/qrelay --out /backup/qrelay-$(date +%F) --verify
  ```
  输出目录含完整数据目录快照 + `manifest.tsv`（逐文件字节数/CRC32/mtime，
  `--verify` 拷贝完成后重算校验）。在线一致性依据（为什么不停服可用）：
  segment 文件 append-only（已写字节不可变，拷到 EOF 即合法前缀）；拷贝顺序
  偏置（offsets 先于 topics → 恢复后位点只会落后于消息，at-least-once 重放
  不丢；分区内 .idx/.tidx 先于 .log → 索引永不指向日志外）；.offset 与
  cluster.meta 均为原子写。恢复启动若出现一条"检测到不完整尾部记录，已
  截断"属预期（拷贝瞬间的在写记录被 scan_tail 清理）。
- **冷备**（最简单可靠）：停服 `systemctl stop qrelay` →
  `tar czf qrelay-data-$(date +%F).tgz /var/lib/qrelay` → 起服。
  大目录改用 rsync 到备份盘。
- **恢复**：新机装好二进制 + 配置 → 清空 data_dir → 解包/拷入备份数据 →
  `chown -R qrelay:qrelay` → 起服。位点/集群状态随数据目录一并恢复
  （cluster.meta 含角色与 term——被 fenced 的备份恢复后仍是 fenced，属预期）。
- **只备份位点**：`/var/lib/qrelay/offsets/` 整目录（文本小文件）。
- **备份节奏建议**：在线备份每日一次（cron）+ 备份目录保留 N 天轮转；
  大目录在线备份耗时 ≈ 顺序读全量数据（NVMe 上 ~1GB/s 量级），避开
  业务高峰。灾备双节点场景：主备各自备份，或只备主（备机数据是主的
  异步子集）。

---

## 8. 安全巡检清单（季度）

- [ ] auth.enabled=true 且 token 全部为随机长串（无弱口令/默认值）
- [ ] tokens 台账与在职应用一一对应，无遗留撤销项
- [ ] ACL 最小化：逐 token 过一遍 allow 规则（无 all:all:* 给普通应用）
- [ ] TLS 证书有效期 > 30 天
- [ ] metrics 端口仅内网可达（从外部机器 curl 应不通）
- [ ] config.yaml 权限 600、属主 qrelay
- [ ] quotas 配置与业务流量画像匹配（无长期 1017）
