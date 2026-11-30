//! Consumer Group 管理
//!
//! 负责 Consumer Group 的注册、心跳、负载均衡等

use anyhow::Result;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use tokio::sync::RwLock;
use tracing::{debug, info, warn};

/// 消费者信息
#[derive(Debug, Clone)]
pub struct Consumer {
    /// 消费者 ID
    pub client_id: String,
    /// 订阅的 Topic
    pub topic: String,
    /// 分配的分区列表
    pub partitions: Vec<i32>,
    /// 最近心跳时间（Unix timestamp ms）
    pub last_heartbeat: i64,
    /// 连接状态
    pub connected: bool,
    /// 注册时间（Unix timestamp ms，仅展示用）
    pub registered_at: i64,
    /// 注册顺序号（全局单调递增，用于确定性的 FIFO/受害者排序）
    ///
    /// 注意：不能用 registered_at 排序——毫秒精度下同毫秒注册是常态，
    /// 会退化为 HashMap 遍历顺序（随机），导致分配行为不可预测。
    pub registration_seq: u64,
}

/// 分配域键：(group, topic)
///
/// 同一 group 订阅多个 topic 时，各 topic 的成员与分配互不干扰——
/// steal-half 只在同一 (group, topic) 域内进行（修复：
/// 此前按 {group} 单键索引，跨 topic 的同号分区互相覆盖抢占，导致
/// 同组跨 topic 订阅时 FETCH 报 1010、事件永久丢失）。
type DomainKey = (String, String);

/// Consumer Group 管理器
pub struct ConsumerGroupManager {
    /// 消费组：{(group, topic)} -> {client_id} -> Consumer
    groups: Arc<RwLock<HashMap<DomainKey, HashMap<String, Consumer>>>>,
    /// 分区分配：{(group, topic)} -> {partition} -> client_id
    assignments: Arc<RwLock<HashMap<DomainKey, HashMap<i32, String>>>>,
    /// 心跳超时时间（毫秒）
    heartbeat_timeout_ms: i64,
    /// 注册顺序号发生器
    registration_seq: AtomicU64,
}

impl ConsumerGroupManager {
    /// 创建 Consumer Group 管理器
    pub fn new(heartbeat_timeout_ms: i64) -> Self {
        Self {
            groups: Arc::new(RwLock::new(HashMap::new())),
            assignments: Arc::new(RwLock::new(HashMap::new())),
            heartbeat_timeout_ms,
            registration_seq: AtomicU64::new(0),
        }
    }

    /// 注册消费者到消费组
    ///
    /// 分配域为 (group, topic)：同组不同 topic 的订阅各自独立分配——
    /// 每个 topic 域内第一个消费者获得该 topic 的全部分区，跨 topic 永不互抢。
    ///
    /// 域内分配策略（无主认领 + 增量式 steal-half）：
    /// - 域内第一个消费者获得全部分区；
    /// - 后续消费者注册时**先把域内无主分区**（历史释放无人认领的悬空分区）
    ///   **按注册序轮转分给空手成员**（新成员殿后）；
    /// - 然后按注册顺序（registration_seq，确定性）从第一个拥有多于 1 个分区的
    ///   消费者抢走其后半段 floor(n/2) 个分区，**其他成员分配不动**；
    /// - 无人可抢时新消费者获得空分配，等待后续释放/回收的分区（FIFO 轮转分完）。
    ///
    /// 重注册语义：同一 consumer 在同一 (group, topic) 域内重复 CONNECT 视为
    /// 心跳——刷新存活时间并返回其当前分配（服务端可能已通过 unregister/后台
    /// 清理重新分配过分区）。同一 group 订阅不同 topic 是新域的独立注册。
    ///
    /// 重注册同时是**分配同步点**：域内存在
    /// 无主分区时（同伴离开、释放时无空手等待者），重注册按同一认领规则
    /// 把它们分出——存活的部分持有者由此自动接管离队成员的分区，不必等
    /// 新成员加入。不触发 steal-half（重注册不会打乱任何成员的现有分区）。
    pub async fn register(
        &self,
        group: &str,
        client_id: &str,
        topic: &str,
        total_partitions: i32,
    ) -> Result<Consumer> {
        let mut groups = self.groups.write().await;
        let mut assignments = self.assignments.write().await;
        let domain: DomainKey = (group.to_string(), topic.to_string());

        // 检查消费者是否已在其他组（同组跨 topic 是合法的独立域注册）
        for ((g, _), consumers) in groups.iter() {
            if g.as_str() != group && consumers.contains_key(client_id) {
                anyhow::bail!("Consumer {} is already in group {}", client_id, g);
            }
        }

        // 同域重注册：视为心跳，返回当前（可能已被服务端更新过的）分配
        if let Some(existing) = groups.get(&domain).and_then(|gc| gc.get(client_id)) {
            let mut consumer = existing.clone();
            consumer.last_heartbeat = chrono::Utc::now().timestamp_millis();
            consumer.connected = true;
            if let Some(gc) = groups.get_mut(&domain) {
                gc.insert(client_id.to_string(), consumer.clone());
            }

            // 分配同步点：认领域内无主分区（见方法注释）
            if let Some(consumers) = groups.get_mut(&domain) {
                let mut members_in_order: Vec<String> = consumers.keys().cloned().collect();
                members_in_order
                    .sort_by_key(|id| consumers.get(id).map_or(u64::MAX, |c| c.registration_seq));
                let mut partition_map: HashMap<String, Vec<i32>> = consumers
                    .iter()
                    .map(|(cid, c)| (cid.clone(), c.partitions.clone()))
                    .collect();
                let orphaned = Self::claim_orphans(
                    total_partitions,
                    &members_in_order,
                    &mut partition_map,
                    client_id,
                );
                if !orphaned.is_empty() {
                    for (cid, parts) in &partition_map {
                        if let Some(c) = consumers.get_mut(cid) {
                            c.partitions = parts.clone();
                        }
                        if let Some(ga) = assignments.get_mut(&domain) {
                            for &p in parts {
                                ga.insert(p, cid.clone());
                            }
                        }
                    }
                    info!(
                        "Orphaned partitions {:?} claimed on re-registration in domain {:?} (trigger={})",
                        orphaned, domain, client_id
                    );
                    if let Some(c) = consumers.get(client_id) {
                        consumer = c.clone();
                    }
                }
            }

            debug!(
                "Consumer {} re-registered to group {} topic {} (heartbeat update, partitions={:?})",
                client_id, group, topic, consumer.partitions
            );
            return Ok(consumer);
        }

        let group_consumers = groups.entry(domain.clone()).or_insert_with(HashMap::new);

        // 收集现有消费者的 client_id（按注册顺序号排序，确定性）
        let mut existing_ids: Vec<String> = group_consumers.keys().cloned().collect();
        existing_ids.sort_by_key(|id| {
            group_consumers
                .get(id)
                .map(|c| c.registration_seq)
                .unwrap_or(u64::MAX)
        });

        // 构建当前分配状态
        let mut partition_map: HashMap<String, Vec<i32>> = HashMap::new();
        for cid in existing_ids.iter() {
            if let Some(c) = group_consumers.get(cid) {
                partition_map.insert(cid.clone(), c.partitions.clone());
            }
        }

        // 计算分配
        // 策略：新消费者总是从最早注册且有多余分区（>1）的消费者抢 floor(其分区数 / 2) 个
        // 如果没有消费者有多余分区，新消费者获得空分配

        if existing_ids.is_empty() {
            // 第一个消费者，获得所有分区
            partition_map.insert(client_id.to_string(), (0..total_partitions).collect());
        } else {
            // 无主分区认领：分区释放时若域内无
            // 等待者，redistribute_freed 覆盖不到，分区从此悬空；此后新成员
            // 进组"宁可空手等待也不拿走无主的 [0,1,3]"——域内分区无人消费。
            // 修复：注册时先把域内无主分区按注册序轮转分给空手成员（含本次
            // 新成员，殿后），再走 steal-half。覆盖优先于均衡，后续加入者的
            // steal-half 自然再平衡。
            let orphaned =
                Self::claim_orphans(total_partitions, &existing_ids, &mut partition_map, client_id);
            if !orphaned.is_empty() {
                info!(
                    "Orphaned partitions {:?} claimed in domain {:?} (registrant={})",
                    orphaned, domain, client_id
                );
            }

            // 增量式 steal-half：从第一个（按注册顺序）拥有多于 1 个
            // 分区的消费者抢走后半段；其他成员的分配保持不动。
            // （此前实现会把剩余分区对全组重新切块，打乱与本次加入无关的成员，
            //   而被重排的成员不会被通知，造成分区消费停摆。）
            let mut stolen: Vec<i32> = Vec::new();
            let mut victim: Option<String> = None;
            for cid in existing_ids.iter() {
                if let Some(c) = group_consumers.get(cid) {
                    if c.partitions.len() > 1 {
                        let n = c.partitions.len() / 2;
                        stolen = c.partitions.iter().skip(n).take(n).copied().collect();
                        victim = Some(cid.clone());
                        break;
                    }
                }
            }

            if let Some(v) = &victim {
                if let Some(parts) = partition_map.get_mut(v) {
                    parts.retain(|p| !stolen.contains(p));
                }
            }
            // append 而非 insert：新成员可能刚在无主认领中拿到分区，
            // steal 的分区叠加在其后（无 victim 时保留认领结果不覆盖）
            partition_map
                .entry(client_id.to_string())
                .or_default()
                .extend(stolen);
        }

        // 更新 assignments map
        let group_assignments = assignments
            .entry(domain.clone())
            .or_insert_with(HashMap::new);
        group_assignments.clear();
        for (cid, parts) in &partition_map {
            for &p in parts {
                group_assignments.insert(p, cid.clone());
            }
        }

        // 更新所有消费者的 partitions 字段
        for (cid, parts) in &partition_map {
            if let Some(consumer) = group_consumers.get_mut(cid) {
                consumer.partitions = parts.clone();
            }
        }

        // 创建新 Consumer
        let registered_at = chrono::Utc::now().timestamp_millis();
        let registration_seq = self.registration_seq.fetch_add(1, Ordering::SeqCst);
        let consumer = Consumer {
            client_id: client_id.to_string(),
            topic: topic.to_string(),
            partitions: partition_map.get(client_id).cloned().unwrap_or_default(),
            last_heartbeat: registered_at,
            connected: true,
            registered_at,
            registration_seq,
        };

        group_consumers.insert(client_id.to_string(), consumer.clone());

        info!(
            "Consumer {} registered to group {} for {} (partitions={:?})",
            client_id, group, topic, consumer.partitions
        );

        Ok(consumer)
    }

    /// 取消注册消费者（释放的分区立即重新分配给**同域**等待中的消费者）
    ///
    /// 从该 group 的所有 topic 域移除该 client：调用方（连接断开路径）已通过
    /// 重连竞态守卫确认该 client_id 无其他存活连接，全域清除是安全的；
    /// 这也覆盖了单连接对多个 topic 依次 CONNECT 的形态（如 __replicator）。
    pub async fn unregister(&self, group: &str, client_id: &str) -> Result<()> {
        let mut groups = self.groups.write().await;
        let mut assignments = self.assignments.write().await;

        let domains: Vec<DomainKey> = groups
            .keys()
            .filter(|(g, _)| g.as_str() == group)
            .cloned()
            .collect();

        let mut removed_any = false;
        for domain in &domains {
            let freed_partitions = {
                let Some(consumers) = groups.get_mut(domain) else {
                    continue;
                };
                let Some(consumer) = consumers.remove(client_id) else {
                    continue;
                };
                // 释放分区分配
                if let Some(group_assignments) = assignments.get_mut(domain) {
                    group_assignments.retain(|_, v| v != client_id);
                }
                consumer.partitions
            };
            removed_any = true;
            Self::redistribute_freed(domain, freed_partitions, &mut groups, &mut assignments);
        }

        if removed_any {
            info!(
                "Consumer {} unregistered from group {} (all topic domains)",
                client_id, group
            );
        }

        Ok(())
    }

    /// 域内无主分区认领（规则自"新成员注册"泛化到"重注册"）：无主分区按「空手成员（注册序）→ 触发者」轮转分完。
    ///
    /// `partition_map` 是域内成员→分区的当前视图，**就地修改**（新成员尚未
    /// 入 map：调用方在其后以 `entry(trigger).or_default()` 取回所认领的分区；
    /// 重注册者已在 map 中）；`members_in_order` 为域内成员按注册序排列。
    /// 返回无主分区列表——为空表示无事可做（`partition_map` 未被改动）。
    fn claim_orphans(
        total_partitions: i32,
        members_in_order: &[String],
        partition_map: &mut HashMap<String, Vec<i32>>,
        trigger: &str,
    ) -> Vec<i32> {
        let owned: HashSet<i32> = partition_map.values().flatten().copied().collect();
        let orphaned: Vec<i32> = (0..total_partitions)
            .filter(|p| !owned.contains(p))
            .collect();
        if orphaned.is_empty() {
            return orphaned;
        }

        // 空手成员按注册序优先，触发者殿后（触发者自身空手时也只占殿后一席）
        let mut claimants: Vec<String> = members_in_order
            .iter()
            .filter(|cid| cid.as_str() != trigger)
            .filter(|cid| partition_map.get(cid.as_str()).is_some_and(|v| v.is_empty()))
            .cloned()
            .collect();
        claimants.push(trigger.to_string());
        let mut claim_it = claimants.iter().cycle();
        for &p in &orphaned {
            if let Some(claimant) = claim_it.next() {
                partition_map.entry(claimant.clone()).or_default().push(p);
            }
        }
        orphaned
    }

    /// 将释放的分区按 FIFO 分配给域内等待中的消费者（分区数为空者），
    /// 等待者按注册序号确定性排序（registration_seq 单调无并列）。
    /// 只在单个 (group, topic) 域内流转，绝不跨域。
    ///
    /// 释放分区在等待者间**轮转分完**：每个等待者可以领到不止 1 个，释放数
    /// 大于等待者数时剩余分区不能悬空。单等待者
    /// 独得多个释放分区优于悬空——覆盖优先于均衡，后续加入者的 steal-half
    /// 会再平衡。无等待者时分区悬空，由 register（新成员注册 / 存活成员
    /// 周期重注册）的无主认领兜底——存活的部分持有者靠重注册接管离队
    /// 成员的分区。
    fn redistribute_freed(
        domain: &DomainKey,
        freed_partitions: Vec<i32>,
        groups: &mut HashMap<DomainKey, HashMap<String, Consumer>>,
        assignments: &mut HashMap<DomainKey, HashMap<i32, String>>,
    ) {
        if freed_partitions.is_empty() {
            return;
        }

        let Some(consumers) = groups.get_mut(domain) else {
            return;
        };
        let mut waiting: Vec<(u64, String)> = consumers
            .iter()
            .filter(|(_, c)| c.partitions.is_empty())
            .map(|(cid, c)| (c.registration_seq, cid.clone()))
            .collect();
        waiting.sort_by_key(|w| w.0); // FIFO
        if waiting.is_empty() {
            return; // 无等待者：悬空，等 register 无主认领兜底
        }

        let mut idx = 0usize;
        for partition in freed_partitions {
            let (registered_at, waiting_id) = waiting[idx % waiting.len()].clone();
            idx += 1;
            if let Some(consumer) = consumers.get_mut(&waiting_id) {
                consumer.partitions.push(partition);
                if let Some(group_assignments) = assignments.get_mut(domain) {
                    group_assignments.insert(partition, waiting_id.clone());
                }
                info!(
                    "Reassigned partition {} to waiting consumer {} in domain {:?} (registered_at={})",
                    partition, waiting_id, domain, registered_at
                );
            }
        }
    }

    /// 更新心跳
    ///
    /// Heartbeat 线协议消息只携带 (group, client_id)，不带 topic——
    /// 心跳语义是"该进程活着"，因此刷新该 client 在此组**所有 topic 域**
    /// 中的存活时间（免改线协议，与既有客户端完全兼容）。
    pub async fn heartbeat(&self, group: &str, client_id: &str) -> Result<()> {
        let mut groups = self.groups.write().await;
        let mut refreshed = false;

        for ((g, _), consumers) in groups.iter_mut() {
            if g.as_str() != group {
                continue;
            }
            if let Some(consumer) = consumers.get_mut(client_id) {
                consumer.last_heartbeat = chrono::Utc::now().timestamp_millis();
                consumer.connected = true;
                refreshed = true;
            }
        }

        if refreshed {
            debug!("Heartbeat from {} in group {}", client_id, group);
            return Ok(());
        }

        anyhow::bail!("Consumer {} not found in group {}", client_id, group);
    }

    /// 获取消费者在 (group, topic) 域内的分区分配
    pub async fn get_assignment(
        &self,
        group: &str,
        topic: &str,
        client_id: &str,
    ) -> Option<Vec<i32>> {
        let groups = self.groups.read().await;

        groups
            .get(&(group.to_string(), topic.to_string()))
            .and_then(|gc| gc.get(client_id))
            .map(|c| c.partitions.clone())
    }

    /// 消费者是否为组内注册成员（Commit 等操作的成员校验用）。
    /// 组成员身份按组判定：该组任一 topic 域内注册即算成员。
    pub async fn is_registered(&self, group: &str, client_id: &str) -> bool {
        let groups = self.groups.read().await;
        groups.iter().any(|((g, _), consumers)| {
            g.as_str() == group && consumers.contains_key(client_id)
        })
    }

    /// 获取 (group, topic) 域内分区的当前消费者
    pub async fn get_consumer_for_partition(
        &self,
        group: &str,
        topic: &str,
        partition: i32,
    ) -> Option<String> {
        let assignments = self.assignments.read().await;

        assignments
            .get(&(group.to_string(), topic.to_string()))
            .and_then(|a| a.get(&partition).cloned())
    }

    /// 检查 (group, topic) 域内分区是否属于指定消费者
    pub async fn is_partition_owned_by(
        &self,
        group: &str,
        topic: &str,
        partition: i32,
        client_id: &str,
    ) -> bool {
        if let Some(owned_by) = self
            .get_consumer_for_partition(group, topic, partition)
            .await
        {
            return owned_by == client_id;
        }
        false
    }

    /// 获取组内所有消费者（跨 topic 域聚合；同一 client_id 订阅多个 topic 时
    /// 合并为一条，partitions 为各域分配之和，topic 取首个注册域）
    pub async fn get_consumers(&self, group: &str) -> Vec<Consumer> {
        let groups = self.groups.read().await;
        let mut merged: HashMap<String, Consumer> = HashMap::new();

        for ((g, _), consumers) in groups.iter() {
            if g.as_str() != group {
                continue;
            }
            for (cid, c) in consumers {
                match merged.get_mut(cid) {
                    Some(existing) => existing.partitions.extend(c.partitions.iter().copied()),
                    None => {
                        merged.insert(cid.clone(), c.clone());
                    }
                }
            }
        }

        let mut out: Vec<Consumer> = merged.into_values().collect();
        out.sort_by(|a, b| a.registration_seq.cmp(&b.registration_seq));
        out
    }

    /// 检查消费者是否存活（该组任一 topic 域内存活即存活）
    pub async fn is_alive(&self, group: &str, client_id: &str) -> bool {
        let groups = self.groups.read().await;
        let now = chrono::Utc::now().timestamp_millis();

        for ((g, _), consumers) in groups.iter() {
            if g.as_str() != group {
                continue;
            }
            if let Some(consumer) = consumers.get(client_id) {
                if consumer.connected && (now - consumer.last_heartbeat) < self.heartbeat_timeout_ms
                {
                    return true;
                }
            }
        }

        false
    }

    /// 清理超时的消费者并重新分配释放的分区（每个 (group, topic) 域内独立进行）
    pub async fn cleanup_stale_consumers(&self) -> Result<Vec<(String, String)>> {
        let mut groups = self.groups.write().await;
        let mut assignments = self.assignments.write().await;
        let now = chrono::Utc::now().timestamp_millis();

        // 第一步：移除过期消费者，按域收集释放的分区
        let mut freed_by_domain: HashMap<DomainKey, Vec<i32>> = HashMap::new();
        let mut stale_seen: std::collections::HashSet<(String, String)> =
            std::collections::HashSet::new();
        for (domain, consumers) in groups.iter_mut() {
            let stale_clients: Vec<String> = consumers
                .iter()
                .filter(|(_, c)| {
                    !c.connected || (now - c.last_heartbeat) >= self.heartbeat_timeout_ms
                })
                .map(|(id, _)| id.clone())
                .collect();

            for client_id in &stale_clients {
                if let Some(consumer) = consumers.remove(client_id) {
                    stale_seen.insert((domain.0.clone(), client_id.clone()));
                    freed_by_domain
                        .entry(domain.clone())
                        .or_default()
                        .extend(consumer.partitions.clone());
                    warn!(
                        "Removed stale consumer {} from group {} (topic={}, partitions={:?})",
                        client_id, domain.0, consumer.topic, consumer.partitions
                    );

                    // 释放分区分配
                    if let Some(group_assignments) = assignments.get_mut(domain) {
                        group_assignments.retain(|_, v| v != client_id);
                    }
                }
            }
        }

        // 第二步：将释放的分区在各自域内重新分配给等待中的消费者（FIFO）
        for (domain, freed_parts) in freed_by_domain {
            Self::redistribute_freed(&domain, freed_parts, &mut groups, &mut assignments);
        }

        let mut stale: Vec<(String, String)> = stale_seen.into_iter().collect();
        stale.sort();
        Ok(stale)
    }

    /// 列出所有消费组（按组名跨 topic 域聚合去重；空域是注销残留不报）
    pub async fn list_groups(&self) -> Vec<String> {
        let groups = self.groups.read().await;
        let mut names: Vec<String> = groups
            .iter()
            .filter(|(_, consumers)| !consumers.is_empty())
            .map(|((g, _), _)| g.clone())
            .collect();
        names.sort();
        names.dedup();
        names
    }

    /// 活跃消费组快照（v0.6.1 metrics）：(组名, 组内消费者数)。
    /// 跨 topic 域按组名聚合，消费者数取去重 client_id 数（同一 client 订阅
    /// 多个 topic 只算一个消费者）；只报非空组——空 map 是注销过程的残留。
    pub async fn active_group_counts(&self) -> Vec<(String, usize)> {
        let groups = self.groups.read().await;
        let mut by_group: HashMap<&str, std::collections::HashSet<&String>> = HashMap::new();
        for ((g, _), consumers) in groups.iter() {
            if consumers.is_empty() {
                continue;
            }
            by_group.entry(g.as_str()).or_default().extend(consumers.keys());
        }
        let mut out: Vec<(String, usize)> = by_group
            .into_iter()
            .map(|(g, ids)| (g.to_string(), ids.len()))
            .collect();
        out.sort();
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_consumer_group_manager_single() {
        let manager = ConsumerGroupManager::new(30000);

        // 注册消费者 (4 分区)
        let consumer = manager
            .register("group-1", "client-1", "test-topic", 4)
            .await
            .unwrap();

        assert_eq!(consumer.client_id, "client-1");
        assert_eq!(consumer.partitions, vec![0, 1, 2, 3]);

        // 心跳
        manager.heartbeat("group-1", "client-1").await.unwrap();

        // 检查存活
        assert!(manager.is_alive("group-1", "client-1").await);
        assert!(!manager.is_alive("group-1", "nonexistent").await);

        // 获取分配
        let assignment = manager
            .get_assignment("group-1", "test-topic", "client-1")
            .await;
        assert_eq!(assignment, Some(vec![0, 1, 2, 3]));

        // 列出组
        let groups = manager.list_groups().await;
        assert_eq!(groups, vec!["group-1"]);

        // 取消注册
        manager.unregister("group-1", "client-1").await.unwrap();
        assert!(!manager.is_alive("group-1", "client-1").await);
    }

    #[tokio::test]
    async fn test_steal_half_two_consumers() {
        let manager = ConsumerGroupManager::new(30000);

        // 注册消费者 A (4 分区) → A 获得 [0,1,2,3]
        let a = manager.register("g1", "A", "t1", 4).await.unwrap();
        assert_eq!(a.partitions, vec![0, 1, 2, 3]);

        // 注册消费者 B → B 从 A 抢后半部分 [2,3]，A 剩 [0,1]
        let b = manager.register("g1", "B", "t1", 4).await.unwrap();
        assert_eq!(b.partitions, vec![2, 3]);

        // A 的分配应该被更新
        let a_updated = manager.get_assignment("g1", "t1", "A").await.unwrap();
        assert_eq!(a_updated, vec![0, 1]);
    }

    #[tokio::test]
    async fn test_steal_half_multiple_consumers() {
        let manager = ConsumerGroupManager::new(30000);

        // A: [0,1,2,3]
        manager.register("g1", "A", "t1", 4).await.unwrap();

        // B: [2,3], A: [0,1]
        manager.register("g1", "B", "t1", 4).await.unwrap();

        // C: 从 A 抢后半部分 [1]，A: [0], B: [2,3], C: [1]
        let c = manager.register("g1", "C", "t1", 4).await.unwrap();
        assert_eq!(c.partitions, vec![1]);

        let a_updated = manager.get_assignment("g1", "t1", "A").await.unwrap();
        let b_updated = manager.get_assignment("g1", "t1", "B").await.unwrap();
        assert_eq!(a_updated, vec![0]);
        assert_eq!(b_updated, vec![2, 3]);
    }

    #[tokio::test]
    async fn test_steal_half_no_spare_partitions() {
        let manager = ConsumerGroupManager::new(30000);

        // A: [0,1,2,3]
        manager.register("g1", "A", "t1", 4).await.unwrap();

        // B: [2,3], A: [0,1]
        manager.register("g1", "B", "t1", 4).await.unwrap();

        // C: [1], A: [0], B: [2,3]
        manager.register("g1", "C", "t1", 4).await.unwrap();

        // D: steals from B → B: [2], D: [3]
        manager.register("g1", "D", "t1", 4).await.unwrap();

        // E: 无人可抢，获得空分配
        let e = manager.register("g1", "E", "t1", 4).await.unwrap();
        assert!(e.partitions.is_empty());

        // 验证分配：A,B,C,D 各1个，E 0个
        let a_parts = manager.get_assignment("g1", "t1", "A").await.unwrap();
        let b_parts = manager.get_assignment("g1", "t1", "B").await.unwrap();
        let c_parts = manager.get_assignment("g1", "t1", "C").await.unwrap();
        let d_parts = manager.get_assignment("g1", "t1", "D").await.unwrap();

        assert_eq!(a_parts.len(), 1);
        assert_eq!(b_parts.len(), 1);
        assert_eq!(c_parts.len(), 1);
        assert_eq!(d_parts.len(), 1);
        assert_eq!(e.partitions.len(), 0);

        // 验证没有重复分区
        let mut all_parts: Vec<i32> = Vec::new();
        all_parts.extend_from_slice(&a_parts);
        all_parts.extend_from_slice(&b_parts);
        all_parts.extend_from_slice(&c_parts);
        all_parts.extend_from_slice(&d_parts);
        all_parts.extend_from_slice(&e.partitions);
        all_parts.sort();
        all_parts.dedup();
        assert_eq!(all_parts, vec![0, 1, 2, 3]);
    }

    #[tokio::test]
    async fn test_unregister_reassign_to_waiting() {
        let manager = ConsumerGroupManager::new(30000);

        // A: [0,1,2,3]
        manager.register("g1", "A", "t1", 4).await.unwrap();

        // B: [2,3], A: [0,1]
        manager.register("g1", "B", "t1", 4).await.unwrap();

        // C: [1], A: [0], B: [2,3]
        manager.register("g1", "C", "t1", 4).await.unwrap();

        // D: [3], B: [2], C: [1], A: [0]
        manager.register("g1", "D", "t1", 4).await.unwrap();

        // E: 空分配
        manager.register("g1", "E", "t1", 4).await.unwrap();

        // 记录 E 注销前的分区数
        let e_before = manager.get_assignment("g1", "t1", "E").await.unwrap();
        assert!(e_before.is_empty());

        // A 注销 → 应该分配给等待中的消费者
        manager.unregister("g1", "A").await.unwrap();

        // E 现在应该有分区了
        let e_after = manager.get_assignment("g1", "t1", "E").await.unwrap();
        assert_eq!(
            e_after.len(),
            1,
            "E should get 1 partition after A unregisters"
        );

        // C 应该还有1个分区
        let c_parts = manager.get_assignment("g1", "t1", "C").await.unwrap();
        assert_eq!(c_parts.len(), 1, "C should still have 1 partition");
    }

    #[tokio::test]
    async fn test_cross_group_isolation() {
        let manager = ConsumerGroupManager::new(30000);

        // 组 1
        let a1 = manager.register("g1", "A", "t1", 2).await.unwrap();
        assert_eq!(a1.partitions, vec![0, 1]);

        // 同一个 client_id 不能在两个不同的组
        let res = manager.register("g2", "A", "t1", 3).await;
        assert!(res.is_err());
    }

    #[tokio::test]
    async fn test_registration_order_deterministic() {
        // 回归测试：同毫秒内快速注册时，受害者选择必须确定
        // （从最早注册且有多余分区的消费者抢），不允许依赖 HashMap 遍历顺序。
        for _ in 0..20 {
            let manager = ConsumerGroupManager::new(30000);

            manager.register("g1", "A", "t1", 4).await.unwrap();
            manager.register("g1", "B", "t1", 4).await.unwrap();
            let c = manager.register("g1", "C", "t1", 4).await.unwrap();

            assert_eq!(
                c.partitions,
                vec![1],
                "C must steal [1] from A (earliest registered)"
            );
            assert_eq!(manager.get_assignment("g1", "t1", "A").await.unwrap(), vec![0]);
            assert_eq!(manager.get_assignment("g1", "t1", "B").await.unwrap(), vec![2, 3]);
        }
    }

    #[tokio::test]
    async fn test_reregistration_returns_current_assignment() {
        // 重注册视为心跳：返回服务端当前记录的分配（可能已被 steal 更新），
        // 不重新触发分配，也不重置其他成员的分配。
        let manager = ConsumerGroupManager::new(30000);

        manager.register("g1", "A", "t1", 4).await.unwrap();
        manager.register("g1", "B", "t1", 4).await.unwrap(); // B 从 A 抢 [2,3]

        let a_re = manager.register("g1", "A", "t1", 4).await.unwrap();
        assert_eq!(
            a_re.partitions,
            vec![0, 1],
            "A re-registration must reflect stolen allocation"
        );
        assert_eq!(manager.get_assignment("g1", "t1", "B").await.unwrap(), vec![2, 3]);
    }

    #[tokio::test]
    async fn test_join_does_not_reshuffle_unrelated_consumers() {
        // 回归：新成员加入只允许动"被抢者"，无关成员的分配必须原封不动。
        // 旧实现会把剩余分区对全组重新切块（例中 B 会被重排丢失分区 3）。
        let manager = ConsumerGroupManager::new(30000);

        manager.register("g1", "A", "t1", 6).await.unwrap(); // A=[0..5]
        manager.register("g1", "B", "t1", 6).await.unwrap(); // B 抢 [3,4,5], A=[0,1,2]
        assert_eq!(
            manager.get_assignment("g1", "t1", "A").await.unwrap(),
            vec![0, 1, 2]
        );
        assert_eq!(
            manager.get_assignment("g1", "t1", "B").await.unwrap(),
            vec![3, 4, 5]
        );

        manager.register("g1", "C", "t1", 6).await.unwrap(); // C 抢 A 的 [1]
        assert_eq!(manager.get_assignment("g1", "t1", "C").await.unwrap(), vec![1]);
        assert_eq!(manager.get_assignment("g1", "t1", "A").await.unwrap(), vec![0, 2]);
        // B 与 C 的加入无关，分配必须保持不变
        assert_eq!(
            manager.get_assignment("g1", "t1", "B").await.unwrap(),
            vec![3, 4, 5]
        );

        // 覆盖检查：全组分区不重不漏
        let mut all: Vec<i32> = vec![];
        for cid in ["A", "B", "C"] {
            all.extend(manager.get_assignment("g1", "t1", cid).await.unwrap());
        }
        all.sort();
        assert_eq!(all, vec![0, 1, 2, 3, 4, 5]);
    }

    #[tokio::test]
    async fn test_register_claims_orphaned_partitions() {
        // 回归：域内只剩 [2] 有主、[0,1,3] 悬空
        // （历史释放时无等待者的落空状态）时，新成员注册应先认领无主分区，
        // 而不是空手等待——修复前 B 会拿到空分配，[0,1,3] 无人消费。
        let manager = ConsumerGroupManager::new(30000);
        let a = manager.register("g1", "A", "t1", 4).await.unwrap();
        assert_eq!(a.partitions, vec![0, 1, 2, 3]);

        // 人为制造悬空：A 只留 [2]，assignments 只记 2->A
        {
            let domain = ("g1".to_string(), "t1".to_string());
            let mut groups = manager.groups.write().await;
            if let Some(c) = groups.get_mut(&domain).and_then(|m| m.get_mut("A")) {
                c.partitions = vec![2];
            }
            drop(groups);
            let mut assignments = manager.assignments.write().await;
            if let Some(ga) = assignments.get_mut(&domain) {
                ga.clear();
                ga.insert(2, "A".to_string());
            }
        }

        let b = manager.register("g1", "B", "t1", 4).await.unwrap();
        assert_eq!(
            b.partitions, vec![0, 1, 3],
            "B must claim orphaned partitions instead of waiting empty"
        );
        assert_eq!(manager.get_assignment("g1", "t1", "A").await.unwrap(), vec![2]);
        for p in [0, 1, 3] {
            assert!(
                manager.is_partition_owned_by("g1", "t1", p, "B").await,
                "B must own claimed partition {}",
                p
            );
        }
        assert!(manager.is_partition_owned_by("g1", "t1", 2, "A").await);
    }

    #[tokio::test]
    async fn test_register_claims_orphan_after_unregister_no_waiter() {
        // 端到端：B 释放 [2,3] 时无人等待 → 悬空；C 注册时无主认领拿回
        // [2,3]（A 仍有 [0,1] 可被 steal-half，C 最终 [1,2,3]）。
        let manager = ConsumerGroupManager::new(30000);
        manager.register("g1", "A", "t1", 4).await.unwrap(); // [0,1,2,3]
        let b = manager.register("g1", "B", "t1", 4).await.unwrap(); // steal [2,3]
        assert_eq!(b.partitions, vec![2, 3]);

        manager.unregister("g1", "B").await.unwrap(); // 释放 [2,3]，无等待者 → 悬空
        assert_eq!(manager.get_assignment("g1", "t1", "A").await.unwrap(), vec![0, 1]);

        let c = manager.register("g1", "C", "t1", 4).await.unwrap();
        assert_eq!(
            c.partitions, vec![2, 3, 1],
            "C claims orphans [2,3] first, then steals [1] from A"
        );
        assert_eq!(manager.get_assignment("g1", "t1", "A").await.unwrap(), vec![0]);
        // 全域覆盖：4 个分区各有其主
        for p in 0..4 {
            assert!(
                manager
                    .get_consumer_for_partition("g1", "t1", p)
                    .await
                    .is_some(),
                "partition {} must be owned",
                p
            );
        }
    }

    #[tokio::test]
    async fn test_freed_partitions_round_robin_exhausted() {
        // redistribute_freed 轮转分完：4 个释放分区、2 个
        // 等待者 → B=[0,2]、C=[1,3]；旧实现每人只领 1 个，[2,3] 永久悬空。
        let manager = ConsumerGroupManager::new(30000);
        manager.register("g1", "A", "t1", 4).await.unwrap(); // A=[0,1,2,3]
        manager.register("g1", "B", "t1", 4).await.unwrap(); // steal → B=[2,3]
        manager.register("g1", "C", "t1", 4).await.unwrap(); // steal → C=[3]

        // 构造等待者：A 独占全部 4 个分区，B/C 清空
        {
            let domain = ("g1".to_string(), "t1".to_string());
            let mut groups = manager.groups.write().await;
            if let Some(c) = groups.get_mut(&domain).and_then(|m| m.get_mut("A")) {
                c.partitions = vec![0, 1, 2, 3];
            }
            for cid in ["B", "C"] {
                if let Some(c) = groups.get_mut(&domain).and_then(|m| m.get_mut(cid)) {
                    c.partitions.clear();
                }
            }
            drop(groups);
            let mut assignments = manager.assignments.write().await;
            if let Some(ga) = assignments.get_mut(&domain) {
                ga.clear();
                for p in 0..4 {
                    ga.insert(p, "A".to_string());
                }
            }
        }

        manager.unregister("g1", "A").await.unwrap(); // 释放 [0,1,2,3]

        assert_eq!(
            manager.get_assignment("g1", "t1", "B").await.unwrap(),
            vec![0, 2],
            "B (earlier seq) round-robins 0 then 2"
        );
        assert_eq!(
            manager.get_assignment("g1", "t1", "C").await.unwrap(),
            vec![1, 3],
            "C round-robins 1 then 3"
        );
    }

    #[tokio::test]
    async fn test_single_partition_retry_scenario() {
        // 模拟用户的场景：单分区，A 先注册，B 后注册，B 重试
        let manager = ConsumerGroupManager::new(30000);

        // 步骤1：A 注册，获得 [0]
        let a = manager.register("g1", "A", "t1", 1).await.unwrap();
        assert_eq!(a.partitions, vec![0], "A should get [0]");

        // 步骤2：B 注册，应该获得 []（因为 A 只有1个分区）
        let b = manager.register("g1", "B", "t1", 1).await.unwrap();
        assert!(b.partitions.is_empty(), "B should get empty assignment");

        // 验证 A 的分配没有变
        let a_updated = manager.get_assignment("g1", "t1", "A").await.unwrap();
        assert_eq!(a_updated, vec![0], "A should still have [0]");

        // 步骤3：B 重试注册（模拟客户端重试），应该还是获得 []
        let b_retry = manager.register("g1", "B", "t1", 1).await.unwrap();
        assert!(
            b_retry.partitions.is_empty(),
            "B retry should still get empty assignment"
        );

        // 验证 A 的分配仍然没有变
        let a_final = manager.get_assignment("g1", "t1", "A").await.unwrap();
        assert_eq!(a_final, vec![0], "A should still have [0] after B retry");
    }

    #[tokio::test]
    async fn test_same_group_cross_topic_isolation() {
        // 业务场景回归：同一 group 四个消费者各订一个
        // topic（各 4 分区）。修复前 steal-half 跨 topic 抢分区——成员被分到
        // [0,1,2,3] 各一个分区、FETCH 名下分区报 1010、该 topic 大部分分区
        // 的事件永久丢失。修复后每个 (group, topic) 域独立分配：每人拿满
        // 自己 topic 的 [0,1,2,3]。
        let manager = ConsumerGroupManager::new(30000);
        let g = "biz-group";
        let members: &[(&str, &str)] = &[
            ("svc-task", "events-task"),
            ("svc-flow", "events-flow"),
            ("svc-log", "events-log"),
            ("svc-metrics", "events-metrics"),
        ];

        for &(client, topic) in members {
            let c = manager.register(g, client, topic, 4).await.unwrap();
            assert_eq!(
                c.partitions,
                vec![0, 1, 2, 3],
                "{} must own ALL partitions of its own topic {}",
                client,
                topic
            );
        }

        // FETCH 所有权：各 topic 域内名下分区全归各人（含修复前被抢走的分区）
        for &(client, topic) in members {
            for p in 0..4 {
                assert!(
                    manager.is_partition_owned_by(g, topic, p, client).await,
                    "{} must own partition {} of {}",
                    client,
                    p,
                    topic
                );
            }
        }

        // 跨域校验：svc-flow 无权消费 events-task 的分区（同号分区、不同域）
        assert!(!manager.is_partition_owned_by(g, "events-task", 3, "svc-flow").await);

        // 组视图：一个组、4 个去重消费者
        assert_eq!(manager.list_groups().await, vec![g.to_string()]);
        assert_eq!(
            manager.active_group_counts().await,
            vec![(g.to_string(), 4)]
        );
    }

    #[tokio::test]
    async fn test_replicator_pattern_single_client_multiple_topics() {
        // 灾备复制形态回归：__replicator 单连接、同组同 client_id 对多个
        // topic 依次 CONNECT。修复前第二个 topic 走"同组重注册=心跳"分支，
        // 返回第一个 topic 的分配残留（碰巧能跑是分区数对齐的运气）；
        // 修复后每个 topic 独立注册、各拿自己的全量分区。
        let manager = ConsumerGroupManager::new(30000);

        let t1 = manager
            .register("__replicator", "__replicator-standby", "orders", 4)
            .await
            .unwrap();
        assert_eq!(t1.partitions, vec![0, 1, 2, 3]);

        let t2 = manager
            .register("__replicator", "__replicator-standby", "payments", 2)
            .await
            .unwrap();
        assert_eq!(
            t2.partitions,
            vec![0, 1],
            "second topic must get ITS own full partition set"
        );

        // 心跳不带 topic：该组所有 topic 域一起刷新
        manager
            .heartbeat("__replicator", "__replicator-standby")
            .await
            .unwrap();
        assert!(manager.is_alive("__replicator", "__replicator-standby").await);

        // 注销：该组所有 topic 域一起清除
        manager
            .unregister("__replicator", "__replicator-standby")
            .await
            .unwrap();
        assert!(
            manager
                .get_assignment("__replicator", "orders", "__replicator-standby")
                .await
                .is_none()
        );
        assert!(
            manager
                .get_assignment("__replicator", "payments", "__replicator-standby")
                .await
                .is_none()
        );
    }

    #[tokio::test]
    async fn test_unregister_and_cleanup_scoped_to_topic_domain() {
        // 释放/回收的分区只在同 (group, topic) 域内流转：
        // t1 域内注销释放的分区给 t1 域等待者，绝不流向 t2 域成员。
        let manager = ConsumerGroupManager::new(30000);

        // t1 域：A=[0,1,2,3] → B 抢 [2,3] → C 抢 [1] → D 抢 [3] → E 空分配等待
        manager.register("g1", "A", "t1", 4).await.unwrap();
        manager.register("g1", "B", "t1", 4).await.unwrap();
        manager.register("g1", "C", "t1", 4).await.unwrap();
        manager.register("g1", "D", "t1", 4).await.unwrap();
        let e = manager.register("g1", "E", "t1", 4).await.unwrap();
        assert!(e.partitions.is_empty(), "E waits in t1 domain");

        // t2 域：X 独占 [0,1]
        let x = manager.register("g1", "X", "t2", 2).await.unwrap();
        assert_eq!(x.partitions, vec![0, 1]);

        // A 注销 → 释放 [0] 只给 t1 域的等待者 E
        manager.unregister("g1", "A").await.unwrap();
        let e_after = manager.get_assignment("g1", "t1", "E").await.unwrap();
        assert_eq!(e_after.len(), 1, "E (t1) should receive the freed t1 partition");
        assert_eq!(
            manager.get_assignment("g1", "t2", "X").await.unwrap(),
            vec![0, 1],
            "X (t2) must not receive partitions freed in the t1 domain"
        );

        // 清理在心跳期内不动任何成员；域隔离不变量再确认
        let stale = manager.cleanup_stale_consumers().await.unwrap();
        assert!(stale.is_empty());
        assert_eq!(
            manager.get_assignment("g1", "t2", "X").await.unwrap(),
            vec![0, 1]
        );
    }

    // ------------------------------------------------ 故障转移：重注册认领无主分区

    /// 构造双成员域：A=[0,1]、B=[2,3]（B 加入时 steal-half）
    async fn two_members(manager: &ConsumerGroupManager) {
        manager.register("g1", "A", "t1", 4).await.unwrap();
        let b = manager.register("g1", "B", "t1", 4).await.unwrap();
        assert_eq!(b.partitions, vec![2, 3]);
    }

    #[tokio::test]
    async fn test_reregister_claims_orphans_for_partial_owner() {
        // 故障转移回归：B 退出、无空手等待者 → [2,3] 悬空。
        // 修复前 A 重注册只当心跳、永远拿不回（要到 A 自己重启）；
        // 修复后 A 重注册即认领 [2,3]，FETCH 所有权随之生效。
        let manager = ConsumerGroupManager::new(30_000);
        two_members(&manager).await;
        manager.unregister("g1", "B").await.unwrap();
        assert_eq!(
            manager.get_assignment("g1", "t1", "A").await.unwrap(),
            vec![0, 1],
            "freed partitions stay orphaned until a member re-registers"
        );

        let a = manager.register("g1", "A", "t1", 4).await.unwrap();
        assert_eq!(
            a.partitions,
            vec![0, 1, 2, 3],
            "survivor claims orphans on re-registration"
        );
        assert_eq!(
            manager.get_assignment("g1", "t1", "A").await.unwrap(),
            vec![0, 1, 2, 3]
        );
        for p in 0..4 {
            assert!(
                manager.is_partition_owned_by("g1", "t1", p, "A").await,
                "A must own partition {}",
                p
            );
        }

        // 无主分区后再重注册：纯心跳，不 steal、不改动
        let a2 = manager.register("g1", "A", "t1", 4).await.unwrap();
        assert_eq!(a2.partitions, vec![0, 1, 2, 3]);

        // 新成员随后加入：照常 steal-half 再平衡（A=[0,1]，C=[2,3]）
        let c = manager.register("g1", "C", "t1", 4).await.unwrap();
        assert_eq!(c.partitions, vec![2, 3]);
        assert_eq!(
            manager.get_assignment("g1", "t1", "A").await.unwrap(),
            vec![0, 1]
        );
    }

    #[tokio::test]
    async fn test_stale_cleanup_then_reregister_takes_over() {
        // 心跳超时路径：B 掉线 → 后台清理移除、[2,3] 释放无人接 →
        // 存活的 A 重注册认领。掉线用 connected=false 确定性构造（不靠睡眠）。
        let manager = ConsumerGroupManager::new(30_000);
        two_members(&manager).await;
        {
            let mut groups = manager.groups.write().await;
            groups
                .get_mut(&("g1".to_string(), "t1".to_string()))
                .and_then(|m| m.get_mut("B"))
                .unwrap()
                .connected = false;
        }

        let stale = manager.cleanup_stale_consumers().await.unwrap();
        assert_eq!(stale, vec![("g1".to_string(), "B".to_string())]);
        assert_eq!(
            manager.get_assignment("g1", "t1", "A").await.unwrap(),
            vec![0, 1],
            "cleanup has no empty-handed waiter: partitions stay orphaned"
        );

        let a = manager.register("g1", "A", "t1", 4).await.unwrap();
        assert_eq!(
            a.partitions,
            vec![0, 1, 2, 3],
            "survivor takes over after stale cleanup"
        );
    }

    #[tokio::test]
    async fn test_reregister_gives_orphans_to_empty_handed_members_first() {
        // 空手成员优先、触发者殿后：单分区题 A=[0]、B 空手等待；分区扩容到 2
        // 后 A 先重注册——新分区 [1] 应分给空手的 B，而不是已持有分区的 A。
        let manager = ConsumerGroupManager::new(30_000);
        manager.register("g1", "A", "t1", 1).await.unwrap();
        let b = manager.register("g1", "B", "t1", 1).await.unwrap();
        assert!(b.partitions.is_empty(), "B waits empty (nothing to steal)");

        let a = manager.register("g1", "A", "t1", 2).await.unwrap();
        assert_eq!(
            a.partitions,
            vec![0],
            "trigger yields orphans to empty-handed members first"
        );
        assert_eq!(manager.get_assignment("g1", "t1", "B").await.unwrap(), vec![1]);
        assert!(manager.is_partition_owned_by("g1", "t1", 1, "B").await);

        // B 重注册拿到 [1]；再无无主分区
        let b = manager.register("g1", "B", "t1", 2).await.unwrap();
        assert_eq!(b.partitions, vec![1]);
    }

    #[tokio::test]
    async fn test_reregister_claim_scoped_to_topic_domain() {
        // 认领只在 (group, topic) 域内：t2 域的悬空分区绝不会分给 t1 域的重注册者
        let manager = ConsumerGroupManager::new(30_000);
        manager.register("g1", "A", "t1", 2).await.unwrap();
        manager.register("g1", "B", "t2", 2).await.unwrap();
        manager.unregister("g1", "B").await.unwrap();

        let a = manager.register("g1", "A", "t1", 2).await.unwrap();
        assert_eq!(a.partitions, vec![0, 1]);
        assert!(
            manager.get_consumer_for_partition("g1", "t2", 0).await.is_none(),
            "t2 orphans must not leak into t1 domain"
        );
    }
}
