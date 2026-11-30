//! 命令面板（M3）：`:` 唤出的运维操作
//!
//! ```text
//! topic create <名字> [分区数] [compact]   建题（安全，免确认）
//! topic compact <名字>                     手动压实（危险，需确认）
//! failover <standby地址> [原因]             计划内提升（危险，需确认）
//! ```
//!
//! 解析在 UI 线程（同步纯函数）；执行走**独立 admin 连接**（与轮询连接
//! 分离——单连接请求严格配对，共享会互相插队）。危险命令先过确认弹窗。

use qrelay_sdk::{Admin, ConnectionOptions};

/// 面板命令
#[derive(Debug, Clone, PartialEq)]
pub enum AdminCommand {
    /// 建题（名字、分区数、是否压实）
    TopicCreate { name: String, partitions: i32, compact: bool },
    /// 手动压实（物理删除旧版本）
    TopicCompact { name: String },
    /// 计划内提升（连 standby 地址发 Promote）
    Failover { address: String, reason: String },
}

impl AdminCommand {
    /// 单行描述（确认弹窗 / 事件流 / toast 用）
    pub fn describe(&self) -> String {
        match self {
            AdminCommand::TopicCreate { name, partitions, compact } => format!(
                "topic create {name} {partitions}{}",
                if *compact { " compact" } else { "" }
            ),
            AdminCommand::TopicCompact { name } => format!("topic compact {name}"),
            AdminCommand::Failover { address, reason } => format!(
                "failover {address}{}",
                if reason.is_empty() { String::new() } else { format!(" “{reason}”") }
            ),
        }
    }

    /// 是否需要确认弹窗
    pub fn needs_confirm(&self) -> bool {
        !matches!(self, AdminCommand::TopicCreate { .. })
    }

    /// 确认弹窗的危险说明
    pub fn danger_lines(&self) -> Vec<String> {
        match self {
            AdminCommand::TopicCreate { .. } => vec![],
            AdminCommand::TopicCompact { .. } => vec![
                "压实将物理删除每个 key 的旧版本记录（不可恢复）；".into(),
                "无 key 记录永留、墓碑按保留期清理；offset 与消费位点不变。".into(),
            ],
            AdminCommand::Failover { .. } => vec![
                "目标 standby 将提升为主（term+1 落盘），并尽力围栏当前主；".into(),
                "老主不可达时存在双主窗口（强一致需外部仲裁）；".into(),
                "生产/消费端须切换到新主地址。".into(),
            ],
        }
    }
}

/// 校验 topic 名（服务端 1011 同款规则，提前拦下省一轮往返）
fn valid_topic_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 255
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'))
}

/// 解析命令行（不含前导 `:`；输入已 trim）
pub fn parse_command(input: &str) -> Result<AdminCommand, String> {
    let parts: Vec<&str> = input.split_whitespace().collect();
    match parts.as_slice() {
        ["topic", "create", name, rest @ ..] => {
            if !valid_topic_name(name) {
                return Err(format!("topic 名 “{name}” 非法（[A-Za-z0-9._-]，1..=255）"));
            }
            let mut partitions = 1i32;
            let mut compact = false;
            for p in rest {
                match *p {
                    "compact" | "--compact" => compact = true,
                    n => {
                        partitions = n.parse().map_err(|_| {
                            format!("分区数 “{n}” 不是整数（示例：topic create {name} 4 compact）")
                        })?;
                        if !(1..=1024).contains(&partitions) {
                            return Err(format!("分区数 {partitions} 越界（1..=1024）"));
                        }
                    }
                }
            }
            Ok(AdminCommand::TopicCreate { name: name.to_string(), partitions, compact })
        }
        ["topic", "compact", name] => {
            if !valid_topic_name(name) {
                return Err(format!("topic 名 “{name}” 非法"));
            }
            Ok(AdminCommand::TopicCompact { name: name.to_string() })
        }
        ["failover", address, rest @ ..] => Ok(AdminCommand::Failover {
            address: address.to_string(),
            reason: rest.join(" "),
        }),
        [] => Err("输入命令（如 topic create orders 4）".into()),
        _ => Err(format!(
            "未知命令 “{}”（可用：topic create / topic compact / failover）",
            parts[0]
        )),
    }
}

/// 执行命令（独立连接；返回人话结果，Err 为已格式化的失败原因）
pub async fn execute(opts: &ConnectionOptions, cmd: &AdminCommand) -> Result<String, String> {
    match cmd {
        AdminCommand::TopicCreate { name, partitions, compact } => {
            let mut a = Admin::connect(opts).await.map_err(|e| e.to_string())?;
            if *compact {
                a.create_compact_topic(name, *partitions).await.map_err(|e| e.to_string())?;
            } else {
                a.create_topic(name, *partitions).await.map_err(|e| e.to_string())?;
            }
            Ok(format!(
                "topic {name} 已创建（{partitions} 分区{}）",
                if *compact { " · compact" } else { "" }
            ))
        }
        AdminCommand::TopicCompact { name } => {
            let mut a = Admin::connect(opts).await.map_err(|e| e.to_string())?;
            let stats = a.compact_topic(name).await.map_err(|e| e.to_string())?;
            if stats.is_empty() {
                return Err(format!("{name} 未启用压实（建题时需 compact: true）"));
            }
            let removed: u64 = stats.iter().map(|s| s.records_removed).sum();
            let scanned: u64 = stats.iter().map(|s| s.records_scanned).sum();
            let segs: u32 = stats.iter().map(|s| s.segments_removed).sum();
            let before: u64 = stats.iter().map(|s| s.bytes_before).sum();
            let after: u64 = stats.iter().map(|s| s.bytes_after).sum();
            Ok(format!(
                "压实 {name}：删 {removed}/{} 条 · 整段删 {segs} · {} → {}",
                scanned,
                crate::ui::human_bytes(before as f64),
                crate::ui::human_bytes(after as f64)
            ))
        }
        AdminCommand::Failover { address, reason } => {
            // 复用当前凭据（token/TLS），只换目标地址——replication.token
            // 通常已含 admin:cluster:*
            let mut o = opts.clone();
            o.address = address.clone();
            let mut a = Admin::connect(&o).await.map_err(|e| format!("连接 {address} 失败: {e}"))?;
            let (term, fenced, message) = a.promote(reason).await.map_err(|e| e.to_string())?;
            Ok(format!(
                "{message}（term {term}，老主围栏{}）",
                if fenced { "已送达" } else { "未送达" }
            ))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_topic_create() {
        let c = parse_command("topic create orders 4").unwrap();
        assert_eq!(
            c,
            AdminCommand::TopicCreate { name: "orders".into(), partitions: 4, compact: false }
        );
        let c = parse_command("topic create cfg 2 --compact").unwrap();
        assert!(matches!(c, AdminCommand::TopicCreate { compact: true, .. }));
        // 缺省分区数 1 / compact 词两种拼法
        assert!(matches!(
            parse_command("topic create a").unwrap(),
            AdminCommand::TopicCreate { partitions: 1, compact: false, .. }
        ));
        assert!(matches!(
            parse_command("topic create a compact").unwrap(),
            AdminCommand::TopicCreate { partitions: 1, compact: true, .. }
        ));
    }

    #[test]
    fn parse_failover_and_compact() {
        let c = parse_command("failover 10.0.0.13:15367 计划内切换").unwrap();
        assert_eq!(
            c,
            AdminCommand::Failover {
                address: "10.0.0.13:15367".into(),
                reason: "计划内切换".into()
            }
        );
        assert_eq!(
            parse_command("topic compact orders").unwrap(),
            AdminCommand::TopicCompact { name: "orders".into() }
        );
    }

    #[test]
    fn parse_errors() {
        assert!(parse_command("").is_err());
        assert!(parse_command("bogus x").is_err());
        // 名字非法 / 分区数非整数 / 越界
        assert!(parse_command("topic create a/b").is_err());
        assert!(parse_command("topic create a x").is_err());
        assert!(parse_command("topic create a 0").is_err());
        assert!(parse_command("topic create a 99999").is_err());
        // compact 多余参数
        assert!(parse_command("topic compact a b").is_err());
    }

    #[test]
    fn confirm_flags() {
        assert!(!parse_command("topic create a").unwrap().needs_confirm());
        assert!(parse_command("topic compact a").unwrap().needs_confirm());
        assert!(parse_command("failover x:1").unwrap().needs_confirm());
    }
}
