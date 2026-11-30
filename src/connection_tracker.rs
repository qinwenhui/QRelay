//! 连接追踪模块
//!
//! 负责追踪活跃连接和消费者组信息

use std::collections::HashMap;
use tokio::sync::RwLock;
use tracing::info;

/// 连接信息
#[derive(Debug, Clone)]
pub struct ConnectionInfo {
    /// 连接地址
    pub addr: String,
    /// 连接时间戳
    pub connected_at: i64,
    /// 订阅的 Topic
    pub topic: Option<String>,
    /// 所属消费组
    pub consumer_group: Option<String>,
    /// 客户端 ID
    pub client_id: Option<String>,
    /// 最后活跃时间
    pub last_activity: i64,
}

impl ConnectionInfo {
    pub fn new(addr: String) -> Self {
        let now = chrono::Utc::now().timestamp_millis();
        Self {
            addr,
            connected_at: now,
            topic: None,
            consumer_group: None,
            client_id: None,
            last_activity: now,
        }
    }

    /// 更新为消费者
    pub fn as_consumer(&mut self, topic: String, group: String, client_id: String) {
        self.topic = Some(topic);
        self.consumer_group = Some(group);
        self.client_id = Some(client_id);
        self.last_activity = chrono::Utc::now().timestamp_millis();
    }

    /// 更新最后活跃时间
    pub fn update_activity(&mut self) {
        self.last_activity = chrono::Utc::now().timestamp_millis();
    }
}

/// 连接追踪器
pub struct ConnectionTracker {
    /// 活跃连接: addr -> ConnectionInfo
    connections: RwLock<HashMap<String, ConnectionInfo>>,
    /// 连接计数器
    total_connections: RwLock<u64>,
}

impl ConnectionTracker {
    /// 创建新的追踪器
    pub fn new() -> Self {
        Self {
            connections: RwLock::new(HashMap::new()),
            total_connections: RwLock::new(0),
        }
    }

    /// 添加新连接
    pub async fn add_connection(&self, addr: String) -> ConnectionInfo {
        let conn_info = ConnectionInfo::new(addr.clone());

        let mut connections = self.connections.write().await;
        connections.insert(addr.clone(), conn_info.clone());

        let mut total = self.total_connections.write().await;
        *total += 1;
        let conn_num = *total;

        info!("[连接追踪] 新连接 #{}: {}", conn_num, addr);

        conn_info
    }

    /// 移除连接
    pub async fn remove_connection(&self, addr: &str) -> Option<ConnectionInfo> {
        let mut connections = self.connections.write().await;
        let removed = connections.remove(addr);

        if let Some(ref conn_info) = removed {
            tracing::info!(
                "[连接追踪] 连接断开: {} (消费组: {:?}, 客户端: {:?})",
                addr,
                conn_info.consumer_group,
                conn_info.client_id
            );
        }

        removed
    }

    /// 更新连接为消费者（如果不存在则自动创建）
    pub async fn register_consumer(
        &self,
        addr: &str,
        topic: String,
        group: String,
        client_id: String,
    ) {
        let mut connections = self.connections.write().await;
        let conn_info = connections
            .entry(addr.to_string())
            .or_insert_with(|| ConnectionInfo::new(addr.to_string()));
        tracing::info!(
            "[连接追踪] 消费者注册: addr={}, topic={}, group={}, client_id={}",
            addr,
            topic,
            group,
            client_id
        );
        conn_info.as_consumer(topic, group, client_id);
    }

    /// 更新连接活跃时间
    pub async fn update_activity(&self, addr: &str) {
        let mut connections = self.connections.write().await;
        if let Some(conn_info) = connections.get_mut(addr) {
            conn_info.update_activity();
        }
    }

    /// 获取活跃连接数
    pub async fn active_count(&self) -> usize {
        let connections = self.connections.read().await;
        connections.len()
    }

    /// 获取所有活跃连接信息
    pub async fn get_all_connections(&self) -> Vec<ConnectionInfo> {
        let connections = self.connections.read().await;
        connections.values().cloned().collect()
    }

    /// 按消费组统计连接
    pub async fn get_connections_by_group(&self, group: &str) -> Vec<ConnectionInfo> {
        let connections = self.connections.read().await;
        connections
            .values()
            .filter(|c| c.consumer_group.as_deref() == Some(group))
            .cloned()
            .collect()
    }

    /// 按 Topic 统计连接
    pub async fn get_connections_by_topic(&self, topic: &str) -> Vec<ConnectionInfo> {
        let connections = self.connections.read().await;
        connections
            .values()
            .filter(|c| c.topic.as_deref() == Some(topic))
            .cloned()
            .collect()
    }

    /// 是否存在指定 client_id 的**其他**连接（重连竞态判定）
    ///
    /// 闪断重连场景：新连接已用同一 client_id 重新注册，此时老连接的
    /// on_disconnect 不应再从消费组注销该 client_id，否则会踢掉新注册的消费者。
    pub async fn has_connection_for_client(&self, client_id: &str, exclude_addr: &str) -> bool {
        let connections = self.connections.read().await;
        connections
            .values()
            .any(|c| c.client_id.as_deref() == Some(client_id) && c.addr != exclude_addr)
    }

    /// 打印连接状态摘要
    pub async fn log_status(&self) {
        let connections = self.connections.read().await;
        let total = connections.len();

        // 按消费组统计
        let mut group_counts: HashMap<String, usize> = HashMap::new();
        for info in connections.values() {
            if let Some(ref group) = info.consumer_group {
                *group_counts.entry(group.clone()).or_insert(0) += 1;
            }
        }

        info!("----------------------------------------");
        info!("  [连接状态]");
        info!("    活跃连接数: {}", total);
        if !group_counts.is_empty() {
            info!("    消费组分布:");
            for (group, count) in &group_counts {
                info!("      - {}: {} 连接", group, count);
            }
        }
        info!("----------------------------------------");
    }
}

impl Default for ConnectionTracker {
    fn default() -> Self {
        Self::new()
    }
}
