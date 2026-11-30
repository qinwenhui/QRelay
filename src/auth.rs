//! 认证与 ACL（v0.6）
//!
//! 模型：**token → 身份（principal） → 规则列表**。
//!
//! - 连接的第一个协议消息发 `AUTH { token }`，token 命中即绑定身份
//!   （按连接地址记会话，断开即注销），失败返回 1013；
//! - 未认证连接的任何其他消息返回 1012（连接保持，客户端可补发 AUTH）；
//! - 每个协议消息按类型映射到所需的 (操作, 资源, 名字)，身份规则表
//!   逐条匹配，全部不匹配返回 1014；
//! - `auth.enabled: false`（默认）时整层短路为零开销，行为与 v0.5 一致。
//!
//! 规则串格式见 [`crate::config::TokenConfig`] 文档；规则在启动时一次性
//! 解析（配置错误 fail-fast），匹配是纯内存前缀/等值比较，不在热路径上
//! （每个消息一次 O(规则数) 匹配，典型配置 <10 条）。

use std::collections::HashMap;
use std::sync::{Arc, RwLock};

use tracing::warn;

use crate::config::AuthConfig;
use crate::error::ErrorCode;
use crate::protocol::ServerMessage;

/// 操作类别
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Op {
    Read,
    Write,
    Admin,
}

/// 资源类别
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Res {
    Topic,
    Group,
    /// 集群级管理（ListTopics / ListGroups 等）
    Cluster,
}

/// 一条解析后的 ACL 规则
#[derive(Debug, Clone)]
struct AclRule {
    /// all = 匹配任意操作
    op: RuleOp,
    /// all = 匹配任意资源
    resource: RuleRes,
    pattern: Pattern,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RuleOp {
    Read,
    Write,
    Admin,
    All,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RuleRes {
    Topic,
    Group,
    Cluster,
    All,
}

#[derive(Debug, Clone)]
enum Pattern {
    /// `*`
    Any,
    /// `prefix*`
    Prefix(String),
    /// 精确名
    Exact(String),
}

impl AclRule {
    fn parse(s: &str) -> Option<Self> {
        let mut parts = s.splitn(3, ':');
        let op = match parts.next()?.trim() {
            "read" => RuleOp::Read,
            "write" => RuleOp::Write,
            "admin" => RuleOp::Admin,
            "all" => RuleOp::All,
            _ => return None,
        };
        let resource = match parts.next()?.trim() {
            "topic" => RuleRes::Topic,
            "group" => RuleRes::Group,
            "cluster" => RuleRes::Cluster,
            "all" => RuleRes::All,
            _ => return None,
        };
        let pat = parts.next()?.trim();
        let pattern = if pat == "*" {
            Pattern::Any
        } else if let Some(prefix) = pat.strip_suffix('*') {
            // 前缀通配：前缀非空且不得再含 '*'（中缀/前缀星号是畸形规则）
            if prefix.is_empty() || prefix.contains('*') {
                return None;
            }
            Pattern::Prefix(prefix.to_string())
        } else {
            // 精确名：不得含 '*'（名字字符集本就不含星号，写了必是笔误）
            if pat.is_empty() || pat.contains('*') {
                return None;
            }
            Pattern::Exact(pat.to_string())
        };
        Some(Self {
            op,
            resource,
            pattern,
        })
    }

    /// 该规则是否放行 (op, resource, name)
    fn permits(&self, op: Op, res: Res, name: &str) -> bool {
        let op_ok = self.op == RuleOp::All
            || matches!(
                (self.op, op),
                (RuleOp::Read, Op::Read) | (RuleOp::Write, Op::Write) | (RuleOp::Admin, Op::Admin)
            );
        if !op_ok {
            return false;
        }
        let res_ok = self.resource == RuleRes::All
            || matches!(
                (self.resource, res),
                (RuleRes::Topic, Res::Topic)
                    | (RuleRes::Group, Res::Group)
                    | (RuleRes::Cluster, Res::Cluster)
            );
        if !res_ok {
            return false;
        }
        match &self.pattern {
            Pattern::Any => true,
            Pattern::Prefix(p) => name.starts_with(p.as_str()),
            Pattern::Exact(e) => name == e,
        }
    }
}

/// token 明文（仅内存持有；Debug 打码，不随日志/panic 泄漏）
#[derive(Clone)]
pub struct TokenRef(String);

impl std::fmt::Debug for TokenRef {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // 只露首尾各 2 字符（长度 ≤ 4 全打码），足够对照配置定位、不够复原
        let t = &self.0;
        if t.len() <= 4 {
            write!(f, "****")
        } else {
            write!(f, "{}…{}", &t[..2], &t[t.len() - 2..])
        }
    }
}

/// 已认证身份（连接会话中持有）
#[derive(Debug, Clone)]
pub struct Principal {
    pub name: String,
    rules: Vec<AclRule>,
    /// 认证所用 token（v0.9.1 热更新时判定会话是否被撤销；Debug 打码）
    token: TokenRef,
}

impl Principal {
    pub fn permitted(&self, op: Op, res: Res, name: &str) -> bool {
        self.rules.iter().any(|r| r.permits(op, res, name))
    }
}

/// 认证服务：token 表（SIGHUP 可整体换新，v0.9.1）+ 按连接的会话表
pub struct AuthService {
    enabled: bool,
    /// token → 身份（克隆给会话，规则随之）； RwLock 仅为热更新换表，
    /// 认证路径走读锁（与热路径无锁时代价相同）
    principals: RwLock<HashMap<String, Principal>>,
    /// 连接地址 → 已认证身份（addr 作为连接唯一键，与 ConnectionTracker 一致）
    sessions: RwLock<HashMap<String, Arc<Principal>>>,
}

/// 从配置构建 token 表（new 与 reload 共用的校验路径，fail-fast）
fn build_principals(config: &AuthConfig) -> anyhow::Result<HashMap<String, Principal>> {
    let mut principals = HashMap::new();
    for t in &config.tokens {
        if t.token.is_empty() || t.principal.is_empty() {
            anyhow::bail!("auth.tokens 存在空 token 或空 principal（配置错误）");
        }
        let mut rules = Vec::with_capacity(t.allow.len());
        for r in &t.allow {
            match AclRule::parse(r) {
                Some(rule) => rules.push(rule),
                None => anyhow::bail!(
                    "auth 规则非法: '{}'（格式 op:resource:pattern，见 config 文档）",
                    r
                ),
            }
        }
        if principals
            .insert(
                t.token.clone(),
                Principal {
                    name: t.principal.clone(),
                    rules,
                    token: TokenRef(t.token.clone()),
                },
            )
            .is_some()
        {
            anyhow::bail!("auth.tokens 存在重复 token");
        }
    }
    if config.enabled && principals.is_empty() {
        anyhow::bail!("auth.enabled=true 但 auth.tokens 为空（将拒绝所有连接）");
    }
    Ok(principals)
}

impl AuthService {
    /// 从配置构建；规则串非法直接报错（fail-fast，配置期暴露拼写错误）
    pub fn new(config: &AuthConfig) -> anyhow::Result<Self> {
        Ok(Self {
            enabled: config.enabled,
            principals: RwLock::new(build_principals(config)?),
            sessions: RwLock::new(HashMap::new()),
        })
    }

    pub fn enabled(&self) -> bool {
        self.enabled
    }

    /// 处理 AUTH 消息：token 命中 → 记会话并返回身份；未命中 → 1013
    pub fn authenticate(&self, addr: &str, token: &str) -> Result<Arc<Principal>, ServerMessage> {
        // 读锁作用域内取克隆（Principal 不大：名字 + 规则串通常 <10 条），
        // 之后才拿会话写锁——两锁从不嵌套，无死锁面
        let principal = self.principals.read().unwrap().get(token).cloned();
        let Some(principal) = principal else {
            warn!("[Auth] 认证失败: addr={}", addr);
            return Err(auth_error(ErrorCode::AUTH_FAILED, "invalid token"));
        };
        let p = Arc::new(principal);
        self.sessions
            .write()
            .unwrap()
            .insert(addr.to_string(), Arc::clone(&p));
        Ok(p)
    }

    /// 热更新 token 表（SIGHUP，v0.9.1）：整体换新 + 撤销清理。
    ///
    /// 语义：
    /// - `auth.enabled` 开关**不支持热更**（新老配置不一致时拒绝并保持原表）；
    /// - **被撤销 token 的存量会话立即注销**——该连接保持打开，但下一条
    ///   消息回 1012，客户端可用新 token 重新 AUTH。这是轮换泄漏 token
    ///   的核心诉求：光拒绝新认证不够，已建立的会话也必须失效；
    /// - 保留 token 的会话不动（不强制重连）；新配置解析失败保持原表。
    ///
    /// 返回人话摘要（日志用）。
    pub fn reload(&self, config: &AuthConfig) -> anyhow::Result<String> {
        // 三种不开工的情况：当前未启用（无表可换）/ 热开 / 热关——
        // enabled 开关一旦定，变更必然伴随重启计划
        if !self.enabled {
            anyhow::bail!("auth.enabled 未启用，无 token 表可热加载（开启认证需重启）");
        }
        if !config.enabled {
            anyhow::bail!("auth.enabled 不支持热更（当前=启用，新配置=停用），需重启生效");
        }
        let new_table = build_principals(config)?;

        // 锁序恒为 principals → sessions（authenticate 两锁不嵌套，无死锁面）
        let mut principals = self.principals.write().unwrap();
        let mut sessions = self.sessions.write().unwrap();

        // 计数先落成 owned 值（后面 move 换表）
        let old_keys: std::collections::HashSet<String> = principals.keys().cloned().collect();
        let new_keys: std::collections::HashSet<String> = new_table.keys().cloned().collect();
        let old_len = old_keys.len();
        let new_len = new_keys.len();
        let added = new_keys.difference(&old_keys).count();
        let removed = old_keys.difference(&new_keys).count();

        // 撤销清理：会话认证用的 token 不在新表中 → 注销（连接保持，回 1012）
        let revoked: Vec<String> = sessions
            .iter()
            .filter(|(_, p)| !new_table.contains_key(&p.token.0))
            .map(|(addr, _)| addr.clone())
            .collect();
        for addr in &revoked {
            sessions.remove(addr);
        }

        *principals = new_table;
        Ok(format!(
            "token 表已热更新：{} → {} 个（+{} -{}），注销被撤销会话 {} 个",
            old_len,
            new_len,
            added,
            removed,
            revoked.len()
        ))
    }

    /// 取连接的已认证身份（未认证 → None）
    pub fn principal_of(&self, addr: &str) -> Option<Arc<Principal>> {
        self.sessions.read().unwrap().get(addr).cloned()
    }

    /// 连接断开时注销会话
    pub fn logout(&self, addr: &str) {
        self.sessions.write().unwrap().remove(addr);
    }

    /// 鉴权：未认证 → 1012；身份无权限 → 1014；放行 → Ok
    pub fn check(&self, addr: &str, op: Op, res: Res, name: &str) -> Result<(), ServerMessage> {
        let Some(p) = self.principal_of(addr) else {
            return Err(auth_error(
                ErrorCode::AUTH_REQUIRED,
                "authentication required: send AUTH {\"type\":\"auth\",\"token\":...} first",
            ));
        };
        if p.permitted(op, res, name) {
            Ok(())
        } else {
            Err(auth_error(
                ErrorCode::FORBIDDEN,
                &format!(
                    "principal '{}' is not allowed to {} on {} '{}'",
                    p.name,
                    op_name(op),
                    res_name(res),
                    name
                ),
            ))
        }
    }
}

fn auth_error(code: ErrorCode, msg: &str) -> ServerMessage {
    ServerMessage::Error {
        code: code.0,
        message: msg.to_string(),
    }
}

fn op_name(op: Op) -> &'static str {
    match op {
        Op::Read => "read",
        Op::Write => "write",
        Op::Admin => "admin",
    }
}

fn res_name(res: Res) -> &'static str {
    match res {
        Res::Topic => "topic",
        Res::Group => "group",
        Res::Cluster => "cluster",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn service(rules: &[&str]) -> AuthService {
        AuthService::new(&crate::config::AuthConfig {
            enabled: true,
            tokens: vec![crate::config::TokenConfig {
                token: "t1".into(),
                principal: "p1".into(),
                allow: rules.iter().map(|s| s.to_string()).collect(),
            }],
        })
        .unwrap()
    }

    #[test]
    fn rule_parse_and_match() {
        let r = AclRule::parse("write:topic:orders-*").unwrap();
        assert!(r.permits(Op::Write, Res::Topic, "orders-1"));
        assert!(r.permits(Op::Write, Res::Topic, "orders-x"));
        assert!(!r.permits(Op::Write, Res::Topic, "payments"));
        assert!(!r.permits(Op::Read, Res::Topic, "orders-1"));

        let r = AclRule::parse("read:topic:*").unwrap();
        assert!(r.permits(Op::Read, Res::Topic, "anything"));
        assert!(!r.permits(Op::Write, Res::Topic, "anything"));

        let r = AclRule::parse("all:all:*").unwrap();
        assert!(r.permits(Op::Admin, Res::Cluster, "*"));

        // 非法规则
        for bad in [
            "write:topic",
            "fly:topic:x",
            "write:disk:x",
            "write:topic:",
            "write:topic:*x*",
            "",
        ] {
            assert!(AclRule::parse(bad).is_none(), "'{}' 应被拒绝", bad);
        }
    }

    #[test]
    fn auth_flow_and_gate() {
        let svc = service(&[
            "write:topic:orders-*",
            "read:topic:*",
            "read:group:cg",
            "write:group:cg",
        ]);

        // 未认证 → 1012
        let err = svc
            .check("a", Op::Write, Res::Topic, "orders-1")
            .unwrap_err();
        match err {
            ServerMessage::Error { code, .. } => assert_eq!(code, ErrorCode::AUTH_REQUIRED.0),
            other => panic!("{:?}", other),
        }

        // 错误 token → 1013
        let err = svc.authenticate("a", "bad").unwrap_err();
        match err {
            ServerMessage::Error { code, .. } => assert_eq!(code, ErrorCode::AUTH_FAILED.0),
            other => panic!("{:?}", other),
        }

        // 正确 token → 会话生效，规则内放行 / 规则外 1014
        let p = svc.authenticate("a", "t1").unwrap();
        assert_eq!(p.name, "p1");
        svc.check("a", Op::Write, Res::Topic, "orders-2").unwrap();
        svc.check("a", Op::Read, Res::Group, "cg").unwrap();
        let err = svc
            .check("a", Op::Write, Res::Topic, "payments")
            .unwrap_err();
        match err {
            ServerMessage::Error { code, .. } => assert_eq!(code, ErrorCode::FORBIDDEN.0),
            other => panic!("{:?}", other),
        }

        // 注销后回到未认证
        svc.logout("a");
        assert!(svc.check("a", Op::Write, Res::Topic, "orders-1").is_err());
    }

    #[test]
    fn config_errors_fail_fast() {
        // 非法规则串
        let e = AuthService::new(&crate::config::AuthConfig {
            enabled: true,
            tokens: vec![crate::config::TokenConfig {
                token: "t".into(),
                principal: "p".into(),
                allow: vec!["write:topic".into()],
            }],
        });
        assert!(e.is_err());

        // enabled 但无 token
        let e = AuthService::new(&crate::config::AuthConfig {
            enabled: true,
            tokens: vec![],
        });
        assert!(e.is_err());

        // 重复 token
        let t = crate::config::TokenConfig {
            token: "t".into(),
            principal: "p".into(),
            allow: vec![],
        };
        let e = AuthService::new(&crate::config::AuthConfig {
            enabled: true,
            tokens: vec![t.clone(), t],
        });
        assert!(e.is_err());
    }

    fn two_token_config() -> crate::config::AuthConfig {
        crate::config::AuthConfig {
            enabled: true,
            tokens: vec![
                crate::config::TokenConfig {
                    token: "t1".into(),
                    principal: "p1".into(),
                    allow: vec!["write:topic:*".into()],
                },
                crate::config::TokenConfig {
                    token: "t2".into(),
                    principal: "p2".into(),
                    allow: vec!["read:topic:*".into()],
                },
            ],
        }
    }

    /// v0.9.1 热更新：换表 + 撤销踢会话 + 保留会话不动 + 失败保持原表
    #[test]
    fn reload_swaps_and_revokes_sessions() {
        let svc = AuthService::new(&two_token_config()).unwrap();
        svc.authenticate("a", "t1").unwrap();
        svc.authenticate("b", "t2").unwrap();
        assert!(svc.principal_of("a").is_some());
        assert!(svc.principal_of("b").is_some());

        // 新表：t1 保留（换权限）、t2 撤销、t3 新增
        let new_cfg = crate::config::AuthConfig {
            enabled: true,
            tokens: vec![
                crate::config::TokenConfig {
                    token: "t1".into(),
                    principal: "p1".into(),
                    allow: vec!["all:all:*".into()],
                },
                crate::config::TokenConfig {
                    token: "t3".into(),
                    principal: "p3".into(),
                    allow: vec!["read:topic:*".into()],
                },
            ],
        };
        let summary = svc.reload(&new_cfg).unwrap();
        assert!(summary.contains("+1 -1"), "摘要应含增减计数: {summary}");
        assert!(
            summary.contains("注销被撤销会话 1 个"),
            "摘要应含会话清理: {summary}"
        );

        // t2 的存量会话被踢（连接保持，回 1012 语义）；t1 的会话保留
        assert!(
            svc.principal_of("b").is_none(),
            "被撤销 token 的会话应被注销"
        );
        assert!(svc.principal_of("a").is_some(), "保留 token 的会话不应被动");

        // 老 token t2 认证失败；新 token t3 认证成功
        assert!(svc.authenticate("b", "t2").is_err());
        let p = svc.authenticate("b", "t3").unwrap();
        assert_eq!(p.name, "p3");

        // t1 的会话是旧 Principal 克隆（旧权限），重连后拿新权限
        let old = svc.principal_of("a").unwrap();
        assert!(
            !old.permitted(Op::Admin, Res::Cluster, "*"),
            "旧会话持有旧规则"
        );
        svc.logout("a");
        let new = svc.authenticate("a", "t1").unwrap();
        assert!(
            new.permitted(Op::Admin, Res::Cluster, "*"),
            "重连后生效新规则"
        );
    }

    #[test]
    fn reload_failure_keeps_old_table() {
        let svc = AuthService::new(&two_token_config()).unwrap();
        svc.authenticate("a", "t1").unwrap();

        // 非法规则的新配置 → 报错且原表原会话不受影响
        let bad = crate::config::AuthConfig {
            enabled: true,
            tokens: vec![crate::config::TokenConfig {
                token: "tx".into(),
                principal: "px".into(),
                allow: vec!["bogus:rule".into()],
            }],
        };
        assert!(svc.reload(&bad).is_err());
        assert!(svc.authenticate("a2", "t1").is_ok());
        assert!(svc.principal_of("a").is_some());

        // enabled 开关变更 → 拒绝热更
        let mut off = two_token_config();
        off.enabled = false;
        assert!(svc.reload(&off).is_err());
        assert!(svc.authenticate("a3", "t2").is_ok(), "拒绝后原表仍可用");
    }

    #[test]
    fn reload_rejected_when_disabled() {
        let svc = AuthService::new(&crate::config::AuthConfig::default()).unwrap();
        assert!(
            svc.reload(&two_token_config()).is_err(),
            "未启用认证的进程拒绝热加载"
        );
    }

    /// token 不随 Debug 输出泄漏（panic 信息/日志安全）
    #[test]
    fn principal_debug_masks_token() {
        let cfg = crate::config::AuthConfig {
            enabled: true,
            tokens: vec![crate::config::TokenConfig {
                token: "super-secret-token-42".into(),
                principal: "p1".into(),
                allow: vec![],
            }],
        };
        let svc = AuthService::new(&cfg).unwrap();
        let p = svc.authenticate("a", "super-secret-token-42").unwrap();
        let dbg = format!("{:?}", p);
        assert!(
            !dbg.contains("super-secret"),
            "Debug 输出不得含 token 明文: {dbg}"
        );
        assert!(dbg.contains("su…42"), "应显示打码形态: {dbg}");

        // 短 token 全打码
        let svc = AuthService::new(&two_token_config()).unwrap();
        let p = svc.authenticate("a", "t1").unwrap();
        assert!(!format!("{:?}", p).contains("t1…"), "≤4 字符应全打码");
    }
}
