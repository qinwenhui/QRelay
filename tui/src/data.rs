//! 数据层：双通道轮询（TCP 管理面 + metrics HTTP）→ Snapshot 送 UI
//!
//! - 管理面：`qrelay-sdk`（AUTH/TLS 白拿）——list_topics（含 cluster_term）、
//!   逐 topic list_groups（应答自带各组已提交位点，lag 可直接算）
//! - metrics：手写 GET /metrics（text format 0.0.4），未配置则优雅降级
//! - 轮询节奏由共享 AtomicU64 控制（UI 侧 +/- 可调）

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use qrelay_sdk::{Admin, ConnectionOptions, GroupInfo, TopicInfo};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::mpsc;

/// 一次轮询的完整快照
#[derive(Debug, Default)]
pub struct Snapshot {
    pub at: Option<Instant>,
    /// topic 列表（含各分区水位/压实标记）
    pub topics: Vec<TopicInfo>,
    /// 按 topic 名索引的消费组
    pub groups: HashMap<String, Vec<GroupInfo>>,
    /// 集群仲裁 term（TopicsList 广播）
    pub cluster_term: i64,
    /// metrics 通道解析结果（未配置/拉取失败为 None）
    pub metrics: Option<MetricsSnapshot>,
    /// 通道错误（顶部横幅展示；None = 两通道都健康）
    pub admin_err: Option<String>,
    pub metrics_err: Option<String>,
}

/// /metrics 解析结果（只留 TUI 用的字段；label 关注 code/name/role/type）
#[derive(Debug, Default, Clone)]
pub struct MetricsSnapshot {
    pub uptime_seconds: f64,
    pub accepted_total: f64,
    pub active_connections: f64,
    pub msgs_in_total: f64,
    pub msgs_out_total: f64,
    pub bytes_in_total: f64,
    pub bytes_out_total: f64,
    /// errors_total 按 `code,name` 标签聚合
    pub errors: HashMap<String, f64>,
    /// qrelay_cluster_role{role=...} 中值为 1 的那个
    pub cluster_role: Option<String>,
    pub cluster_term: f64,
    pub failover_events_total: f64,
    pub quota_rejected_produce_total: f64,
    pub quota_rejected_fetch_total: f64,
    /// standby 节点才有（replication 启用）
    pub replication_connected: Option<f64>,
    pub replication_lag_messages: Option<f64>,
    pub disk_used_percent: f64,
    pub disk_free_bytes: f64,
    pub disk_total_bytes: f64,
    pub disk_watermark_percent: f64,
}

/// 后台轮询主循环（独立 tokio 任务）
pub async fn poll_loop(
    opts: ConnectionOptions,
    metrics_addr: Option<String>,
    tx: mpsc::Sender<Snapshot>,
    interval_ms: Arc<AtomicU64>,
) {
    let mut admin: Option<Admin> = None;
    loop {
        let mut snap = Snapshot::default();
        let now = Instant::now();

        // --- 管理面（断线自动重连）---
        if admin.is_none() {
            match Admin::connect(&opts).await {
                Ok(a) => {
                    admin = Some(a);
                    // 重连事件让 UI 侧感知（由 err→ok 翻转推导，这里不额外发）
                }
                Err(e) => snap.admin_err = Some(e.to_string()),
            }
        }
        if let Some(a) = admin.as_mut() {
            let mut dead = false;
            match a.list_topics_and_term().await {
                Ok((topics, term)) => {
                    snap.topics = topics;
                    snap.cluster_term = term;
                }
                Err(e) => {
                    snap.admin_err = Some(e.to_string());
                    dead = true;
                }
            }
            if !dead {
                // 组列表逐 topic 拉取（应答自带 offsets，lag 本地可算）。
                // 单连接严格配对 → 顺序请求；ops 规模（几十 topic）毫秒级
                for t in snap.topics.clone() {
                    match a.list_groups(&t.name).await {
                        Ok(groups) => {
                            snap.groups.insert(t.name.clone(), groups);
                        }
                        Err(e) => {
                            snap.admin_err = Some(e.to_string());
                            dead = true;
                            break;
                        }
                    }
                }
            }
            if dead {
                admin = None; // 下轮重连
            }
        }

        // --- metrics HTTP（未配置则跳过；失败不致命）---
        if let Some(maddr) = metrics_addr.as_deref() {
            match fetch_metrics(maddr).await {
                Ok(text) => snap.metrics = Some(parse_metrics(&text)),
                Err(e) => snap.metrics_err = Some(e.to_string()),
            }
        }

        snap.at = Some(now);
        if tx.send(snap).await.is_err() {
            break; // UI 已退出
        }
        tokio::time::sleep(Duration::from_millis(interval_ms.load(Ordering::Relaxed))).await;
    }
}

/// 极简 HTTP GET /metrics（exposition 端点是明文 HTTP，通常绑 127.0.0.1）
async fn fetch_metrics(addr: &str) -> Result<String> {
    let mut stream = TcpStream::connect(addr)
        .await
        .with_context(|| format!("metrics 连接失败: {addr}"))?;
    let req = format!(
        "GET /metrics HTTP/1.1\r\nHost: {addr}\r\nUser-Agent: qrelay-tui\r\nAccept: text/plain\r\nConnection: close\r\n\r\n"
    );
    stream.write_all(req.as_bytes()).await?;
    let mut buf = Vec::with_capacity(64 * 1024);
    stream.read_to_end(&mut buf).await?;
    let text = String::from_utf8_lossy(&buf).into_owned();
    // 剥 HTTP 头（状态行 + 头部以空行结束）
    match text.find("\r\n\r\n") {
        Some(pos) => Ok(text[pos + 4..].to_string()),
        None => Ok(text),
    }
}

/// text format 0.0.4 解析：`name{label=v,...} value`，忽略 # 注释/HELP/TYPE
fn parse_metrics(text: &str) -> MetricsSnapshot {
    let mut m = MetricsSnapshot::default();
    for line in text.lines() {
        if line.starts_with('#') || line.is_empty() {
            continue;
        }
        let (name_labels, value_str) = match line.rsplit_once(' ') {
            Some(kv) => kv,
            None => continue,
        };
        let value: f64 = match value_str.parse() {
            Ok(v) => v,
            Err(_) => continue,
        };
        let (name, labels) = match name_labels.split_once('{') {
            Some((n, rest)) => (n, Some(rest.trim_end_matches('}'))),
            None => (name_labels, None),
        };
        let label = |key: &str| -> Option<String> {
            labels.and_then(|ls| {
                ls.split(',').find_map(|kv| {
                    let (k, v) = kv.split_once('=')?;
                    (k == key).then(|| v.trim_matches('"').to_string())
                })
            })
        };
        match name {
            "qrelay_uptime_seconds" => m.uptime_seconds = value,
            "qrelay_connections_accepted_total" => m.accepted_total = value,
            "qrelay_active_connections" => m.active_connections = value,
            // 吞吐四兄弟是带 topic/partition 标签的按分区计数器族——累加
            "qrelay_messages_produced_total" => m.msgs_in_total += value,
            "qrelay_messages_fetched_total" => m.msgs_out_total += value,
            "qrelay_bytes_produced_total" => m.bytes_in_total += value,
            "qrelay_bytes_fetched_total" => m.bytes_out_total += value,
            "qrelay_errors_total" => {
                let code = label("code").unwrap_or_default();
                let ename = label("name").unwrap_or_default();
                m.errors.insert(format!("{code} {ename}"), value);
            }
            "qrelay_cluster_role" => {
                if value >= 1.0 {
                    m.cluster_role = label("role");
                }
            }
            "qrelay_cluster_term" => m.cluster_term = value,
            "qrelay_failover_events_total" => m.failover_events_total = value,
            "qrelay_quota_rejected_produce_total" => m.quota_rejected_produce_total = value,
            "qrelay_quota_rejected_fetch_total" => m.quota_rejected_fetch_total = value,
            "qrelay_replication_connected" => m.replication_connected = Some(value),
            "qrelay_replication_lag_messages" => m.replication_lag_messages = Some(value),
            "qrelay_disk_used_percent" => m.disk_used_percent = value,
            "qrelay_disk_free_bytes" => m.disk_free_bytes = value,
            "qrelay_disk_total_bytes" => m.disk_total_bytes = value,
            "qrelay_disk_watermark_percent" => m.disk_watermark_percent = value,
            _ => {}
        }
    }
    m
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_exposition_sample() {
        let text = "# HELP qrelay_uptime_seconds Seconds\n\
                    # TYPE qrelay_uptime_seconds gauge\n\
                    qrelay_uptime_seconds 123\n\
                    qrelay_active_connections 7\n\
                    qrelay_errors_total{code=\"1014\",name=\"FORBIDDEN\"} 3\n\
                    qrelay_errors_total{code=\"1010\",name=\"NOT_PARTITION_OWNER\"} 9\n\
                    qrelay_cluster_role{role=\"primary\"} 1\n\
                    qrelay_cluster_role{role=\"standby\"} 0\n\
                    qrelay_cluster_term 2\n\
                    qrelay_replication_lag_messages 555\n";
        let m = parse_metrics(text);
        assert_eq!(m.uptime_seconds, 123.0);
        assert_eq!(m.active_connections, 7.0);
        assert_eq!(m.errors.get("1014 FORBIDDEN"), Some(&3.0));
        assert_eq!(m.cluster_role.as_deref(), Some("primary"));
        assert_eq!(m.cluster_term, 2.0);
        assert_eq!(m.replication_lag_messages, Some(555.0));
    }

    #[test]
    fn per_partition_counter_families_sum() {
        // 分区计数器族：带标签样本必须累加（曾被"最后一行覆盖"坑过：
        // 空分区恒 0 排最后 → 总吞吐恒 0）
        let text = "\
qrelay_messages_produced_total{topic=\"a\",partition=\"0\"} 100\n\
qrelay_messages_produced_total{topic=\"a\",partition=\"1\"} 23\n\
qrelay_messages_produced_total{topic=\"empty\",partition=\"0\"} 0\n\
qrelay_bytes_fetched_total{topic=\"a\",partition=\"0\"} 4096\n\
qrelay_bytes_fetched_total{topic=\"a\",partition=\"1\"} 512\n";
        let m = parse_metrics(text);
        assert_eq!(m.msgs_in_total, 123.0);
        assert_eq!(m.bytes_out_total, 4608.0);
    }

    #[test]
    fn parse_http_response_body() {
        // rsplit_once(' ') 对 "name value" 正常；无标签行
        let m = parse_metrics("qrelay_build_info{version=\"0.9.0\"} 1\nqrelay_disk_used_percent 61.5\n");
        assert_eq!(m.disk_used_percent, 61.5);
    }
}
