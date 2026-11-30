//! 集群角色与仲裁状态（v0.9 自动仲裁）
//!
//! 单主 + 单备（异步 pull 复制）架构下的**epoch（term）围栏**：
//!
//! - 每个节点持有 `role ∈ {primary, standby, fenced}` 与单调 `term`，
//!   状态持久化在 `{data_dir}/cluster.meta`（tmp+rename 原子写）；
//! - **提升（promote）**：standby 断定 primary 失联且滞后护栏通过 →
//!   `term = max(本地 term, 见过的 primary term) + 1`，落盘后本节点转
//!   primary，写闸开放，并尽力向老主投递 `Demote`；
//! - **围栏（fence）**：收到 `term` 更高的 `Demote` 即转 fenced——写路径
//!   全部拒绝（1016 NOT_PRIMARY），读路径不受影响；fenced 状态跨重启
//!   保持（启动读 cluster.meta），恢复走 runbook（清数据重新复制）；
//! - **term 传递**：primary 经 `TopicsList.cluster_term` 广播自己的 term，
//!   standby 记录见过的最大值——保证"wipe 后重做 standby 再提升"的
//!   term 仍然单调（本地 meta 已删，但见过老主的 term）。
//!
//! 启动角色裁决（`load`，唯一入口）：
//!
//! | cluster.meta | replication 配置 | 角色 |
//! |--------------|------------------|------|
//! | 无           | 无               | primary（独立单机，term 0） |
//! | 无           | 有               | standby（复制中，只读） |
//! | primary      | 任意             | primary（**已提升节点重启**：忽略 replication 段，告警提示清理配置） |
//! | fenced       | 任意             | fenced（只读，等 runbook） |
//! | standby      | 无               | primary（= v0.7 人工提升：删 replication 段重启） |
//! | standby      | 有               | standby |
//!
//! 诚实的边界（文档同步声明）：两节点无第三方仲裁，网络分区时提升与
//! 围栏之间存在**双主窗口**（老主仍接受写入直到收到 Demote 或重启）。
//! 缓解：提升即投递 Demote（可达即秒级围栏）、fenced 持久化跨重启、
//! 滞后护栏限制提升时的数据丢失量。要求强一致免脑裂的场景需要外部
//! 仲裁（VIP/网关开关），不在本项目范围。

use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicI64, AtomicU8, Ordering};

use serde::{Deserialize, Serialize};
use tracing::{info, warn};

/// 节点角色
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Role {
    /// 独立主 / 提升后的主：写闸开放
    Primary,
    /// 灾备复制中：只读（写路径 1016）
    Standby,
    /// 被更高 term 仲裁降级：只读（写路径 1016），恢复走 runbook
    Fenced,
}

impl Role {
    fn as_u8(self) -> u8 {
        match self {
            Role::Primary => 0,
            Role::Standby => 1,
            Role::Fenced => 2,
        }
    }
    fn from_u8(v: u8) -> Role {
        match v {
            0 => Role::Primary,
            1 => Role::Standby,
            _ => Role::Fenced,
        }
    }
    pub fn as_str(self) -> &'static str {
        match self {
            Role::Primary => "primary",
            Role::Standby => "standby",
            Role::Fenced => "fenced",
        }
    }
}

/// cluster.meta 落盘形态
#[derive(Serialize, Deserialize)]
struct ClusterMeta {
    /// 格式版本（预留）
    version: u32,
    term: i64,
    /// primary / fenced（standby 不落盘——由 replication 配置表达）
    role: String,
}

/// fence 结果
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FenceOutcome {
    /// 接受：本节点转 fenced（或已 fenced 时更新 term）
    Accepted,
    /// 拒绝：Demote 的 term 不高于本地（过时/回放消息）
    Stale,
    /// 拒绝：本节点是 standby，不是 Demote 的目标角色
    NotApplicable,
}

/// 进程级集群状态（MessageHandler 构建一次，`Arc` 共享给复制任务）
pub struct ClusterState {
    role: AtomicU8,
    term: AtomicI64,
    /// standby 会话中见过的最大 primary term（TopicsList.cluster_term），
    /// 提升时取 max 参与计算，保证 wipe 后重新提升 term 仍单调
    observed_primary_term: AtomicI64,
    cluster_id: String,
    meta_path: PathBuf,
}

impl ClusterState {
    /// 启动裁决（规则见模块注释表）。不写盘——只有 promote/fence 才落
    /// cluster.meta，独立单机永远不产生该文件。
    pub fn load(data_dir: &str, replication_configured: bool, cluster_id: &str) -> Self {
        let meta_path = Path::new(data_dir).join("cluster.meta");
        let (meta_term, meta_role) = read_meta(&meta_path);

        let role = match (meta_role.as_deref(), replication_configured) {
            (None, false) => Role::Primary,
            (None, true) => Role::Standby,
            (Some("primary"), _) => {
                if replication_configured {
                    warn!(
                        "[Cluster] cluster.meta 显示本节点已提升为主（term {}），\
                         但配置仍含 replication 段——忽略复制任务，按主运行；\
                         请尽快移除 replication 配置",
                        meta_term.unwrap_or(0)
                    );
                }
                Role::Primary
            }
            (Some("fenced"), _) => Role::Fenced,
            // 手写的/历史遗留的 standby meta：按 replication 配置裁决
            (_, true) => Role::Standby,
            (_, false) => Role::Primary, // v0.7 人工提升路径：删段重启
        };

        let term = meta_term.unwrap_or(0);
        match role {
            Role::Primary if meta_role.is_some() => {
                info!("[Cluster] 角色: primary（term {}）", term)
            }
            Role::Primary => info!("[Cluster] 角色: primary（独立单机）"),
            Role::Standby => info!("[Cluster] 角色: standby（只读复制中，写路径 1016）"),
            Role::Fenced => warn!(
                "[Cluster] 角色: fenced（term {}）——已被更高 term 仲裁降级，\
                 写入拒绝；恢复请按 runbook 清数据重新复制",
                term
            ),
        }

        Self {
            role: AtomicU8::new(role.as_u8()),
            term: AtomicI64::new(term),
            observed_primary_term: AtomicI64::new(0),
            cluster_id: cluster_id.to_string(),
            meta_path,
        }
    }

    pub fn role(&self) -> Role {
        Role::from_u8(self.role.load(Ordering::Acquire))
    }

    pub fn term(&self) -> i64 {
        self.term.load(Ordering::Acquire)
    }

    pub fn cluster_id(&self) -> &str {
        &self.cluster_id
    }

    /// 写闸（热路径每请求一次 Acquire load；primary 时即通过）
    pub fn can_write(&self) -> bool {
        self.role() == Role::Primary
    }

    /// standby 记录见过的 primary term（discover 每轮刷新）
    pub fn observe_primary_term(&self, term: i64) {
        let mut cur = self.observed_primary_term.load(Ordering::Relaxed);
        while term > cur {
            match self.observed_primary_term.compare_exchange(
                cur,
                term,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => break,
                Err(actual) => cur = actual,
            }
        }
    }

    /// 提升用的新 term：本地与见过的 primary term 取最大再 +1
    pub fn next_term(&self) -> i64 {
        self.term
            .load(Ordering::Acquire)
            .max(self.observed_primary_term.load(Ordering::Relaxed))
            + 1
    }

    /// 提升：转 primary + 落盘（调用方保证当前是 standby）
    pub fn promote(&self, new_term: i64) -> io::Result<()> {
        write_meta(&self.meta_path, new_term, Role::Primary)?;
        self.term.store(new_term, Ordering::Release);
        self.role.store(Role::Primary.as_u8(), Ordering::Release);
        Ok(())
    }

    /// fence 结果
    pub fn fence(&self, term: i64) -> FenceOutcome {
        let cur_term = self.term.load(Ordering::Acquire);
        if term <= cur_term {
            warn!(
                "[Cluster] 拒绝过时 Demote: 收到 term {} <= 本地 {}",
                term, cur_term
            );
            return FenceOutcome::Stale;
        }
        match self.role() {
            Role::Standby => {
                warn!(
                    "[Cluster] 收到 Demote（term {}）但本节点是 standby，忽略",
                    term
                );
                FenceOutcome::NotApplicable
            }
            role => {
                if let Err(e) = write_meta(&self.meta_path, term, Role::Fenced) {
                    // 落盘失败不拦内存状态：宁可误 fence 不可漏 fence
                    warn!("[Cluster] cluster.meta 落盘失败（内存已转 fenced）: {}", e);
                }
                self.term.store(term, Ordering::Release);
                self.role.store(Role::Fenced.as_u8(), Ordering::Release);
                if role == Role::Primary {
                    warn!(
                        "[Cluster] 本节点已被仲裁降级（term {} → {}）：写入拒绝（1016），\
                         读取不受影响；恢复请按 runbook 清数据重新复制",
                        cur_term, term
                    );
                }
                FenceOutcome::Accepted
            }
        }
    }
}

fn read_meta(path: &Path) -> (Option<i64>, Option<String>) {
    match std::fs::read(path) {
        Ok(bytes) => match serde_json::from_slice::<ClusterMeta>(&bytes) {
            Ok(m) => (Some(m.term), Some(m.role)),
            Err(e) => {
                warn!(
                    "[Cluster] cluster.meta 损坏（{}），忽略（按无 meta 裁决角色）",
                    e
                );
                (None, None)
            }
        },
        Err(_) => (None, None),
    }
}

/// 原子落盘（tmp + rename，与 offset_store 同模式）
fn write_meta(path: &Path, term: i64, role: Role) -> io::Result<()> {
    let meta = ClusterMeta {
        version: 1,
        term,
        role: role.as_str().to_string(),
    };
    let bytes = serde_json::to_vec(&meta).expect("ClusterMeta 序列化不会失败");
    let tmp = path.with_extension("meta.tmp");
    std::fs::write(&tmp, &bytes)?;
    std::fs::rename(&tmp, path)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn startup_role_matrix() {
        let dir = tempfile::tempdir().unwrap();
        let base = dir.path().to_str().unwrap();

        // 无 meta：独立主 / standby
        assert_eq!(ClusterState::load(base, false, "c").role(), Role::Primary);
        assert_eq!(ClusterState::load(base, true, "c").role(), Role::Standby);

        // 落一个 primary meta：任意配置都按主
        let st = ClusterState::load(base, false, "c");
        st.promote(7).unwrap();
        assert_eq!(ClusterState::load(base, false, "c").role(), Role::Primary);
        assert_eq!(ClusterState::load(base, false, "c").term(), 7);
        // 已提升节点重启但 replication 段没删 → 仍按主（告警提示清理）
        assert_eq!(ClusterState::load(base, true, "c").role(), Role::Primary);

        // fenced meta：跨重启保持
        let st = ClusterState::load(base, false, "c");
        assert_eq!(st.fence(9), FenceOutcome::Accepted);
        assert_eq!(st.role(), Role::Fenced);
        assert_eq!(ClusterState::load(base, true, "c").role(), Role::Fenced);
    }

    #[test]
    fn fence_rules() {
        let dir = tempfile::tempdir().unwrap();
        let st = ClusterState::load(dir.path().to_str().unwrap(), false, "c");
        assert!(st.can_write());

        // term 不更高 → 过时拒绝
        assert_eq!(st.fence(0), FenceOutcome::Stale);
        assert!(st.can_write());

        // 更高 term → 接受并持久化
        assert_eq!(st.fence(1), FenceOutcome::Accepted);
        assert!(!st.can_write());
        assert_eq!(st.term(), 1);
        // 幂等：同/更低 term 再来 → 过时
        assert_eq!(st.fence(1), FenceOutcome::Stale);
        assert_eq!(st.role(), Role::Fenced);

        // standby 收 Demote → 不适用
        let dir2 = tempfile::tempdir().unwrap();
        let sb = ClusterState::load(dir2.path().to_str().unwrap(), true, "c");
        assert_eq!(sb.fence(5), FenceOutcome::NotApplicable);
        assert_eq!(sb.role(), Role::Standby);
    }

    #[test]
    fn promote_term_takes_observed_primary_term() {
        let dir = tempfile::tempdir().unwrap();
        let st = ClusterState::load(dir.path().to_str().unwrap(), true, "c");
        // 模拟见过老主 term=3（本地 meta term=0）
        st.observe_primary_term(3);
        assert_eq!(st.next_term(), 4);
        st.promote(st.next_term()).unwrap();
        assert_eq!(st.term(), 4);
        assert!(st.can_write());
    }

    #[test]
    fn promote_then_restart_stays_primary() {
        let dir = tempfile::tempdir().unwrap();
        let st = ClusterState::load(dir.path().to_str().unwrap(), true, "c");
        st.promote(1).unwrap();
        // 重启（replication 段还在）：仍按主
        let st2 = ClusterState::load(dir.path().to_str().unwrap(), true, "c");
        assert_eq!(st2.role(), Role::Primary);
        assert_eq!(st2.term(), 1);
    }
}
