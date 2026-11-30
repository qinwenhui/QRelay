//! failover 命令（v0.9 自动仲裁）：向 standby 发 Promote，计划内切换主备。
//!
//! 流程：standby 收 Promote → term+1 落盘 cluster.meta → 写闸开放 →
//! 尽力向老主投递 Demote（可达即秒级只读围栏）→ 回 PromoteOk。
//! 本命令是**计划内切换**的标准入口；故障自动切换由 standby 的
//! `replication.failover: auto` 自行完成（无需人工触发）。
//!
//! 权限：Promote 映射 `admin:cluster:*`（连接 token 需具备该规则；
//! 复制用的 replication.token 已含 admin:cluster:*，可直接复用）。

use anyhow::Result;

use qrelay::protocol::{ClientMessage, ServerMessage};

use crate::client::{ConnectOptions, QRelayClient};

/// failover 命令参数
pub struct FailoverOpts {
    /// 提升原因（审计追溯，记入服务端日志与应答）
    pub reason: String,
}

/// 执行 failover 命令
pub async fn execute(conn: &ConnectOptions, opts: FailoverOpts) -> Result<()> {
    let mut client = QRelayClient::connect(conn).await?;
    let resp = client
        .send(&ClientMessage::Promote {
            reason: opts.reason.clone(),
        })
        .await?;

    match resp {
        ServerMessage::PromoteOk { term, fenced, message } => {
            println!("提升结果: {}", message);
            println!("  新 term : {}", term);
            println!(
                "  老主围栏: {}",
                if fenced {
                    "已送达（老主转只读）".to_string()
                } else {
                    "未送达（老主不可达/拒绝；恢复后按 runbook 处置）".to_string()
                }
            );
            if fenced {
                println!();
                println!("下一步：把生产/消费端切到本 standby 地址（DNS/VIP/改配置）");
            }
            Ok(())
        }
        ServerMessage::Error { code, message } => {
            anyhow::bail!("failover 被拒 ({}): {}", code, message)
        }
        other => anyhow::bail!("Promote 应答异常: {:?}", other),
    }
}
