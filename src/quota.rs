//! 配额（v0.9）：按 principal 的生产/消费字节速率限制。
//!
//! 模型：**每身份 × 每方向一个令牌桶**——速率 `rate`（字节/秒）持续回填，
//! 容量 `rate × BURST_SECS` 允许短时突发；请求到达时按其字节量一次性扣减，
//! 不足则**立即拒绝**（1017 QUOTA_EXCEEDED，客户端自行退避重试——不做
//! 服务端延迟应答，热路径不挂请求）。
//!
//! 关键设计：
//! - **关闭零开销**：未配置 `quotas:` 段时 `active()==false`，调用方一次
//!  布尔判断短路（与 auth_gate 同模式），热路径无任何额外原子操作；
//! - **按请求整批扣减**：100 条的 ProduceBatch 只查一次桶、扣总字节，
//!  不逐条进入令牌逻辑；
//! - **身份解析一次**：principal 来自 auth 会话（按连接绑定）；auth 未启用
//!  时全部流量合并为一个匿名桶（`default` 限额）；
//! - **维度独立**：只配 `produce_bytes_per_sec` 不影响消费方向；身份未
//!  命中 `principals` 或对应维度未配置时回退 `default`，`default` 也未
//!  配置 = 该维度不限；
//! - 桶内是 `std::sync::Mutex`（无竞争 ~20ns）：扣减临界区只有几次算术，
//!  生产者瓶颈在存储写不在锁。
//!
//! 计费口径：生产 = 请求内 key+value 字节（4 条 produce 消息路径统一在
//! runtime 分派点计）；消费 = FETCH 返回的 key+value 字节（响应建成后计，
//! 实际读到多少扣多少）。DLQ 信封写入低频，不计额；`__replicator` 复制
//! 走服务端内部存储路径（不经消息处理器），天然不受配额限制。

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::Instant;

use crate::config::QuotasConfig;

/// 突发容量系数：桶容量 = 速率 × 5 秒
const BURST_SECS: f64 = 5.0;

/// auth 未启用（无身份会话）时的合并桶名
pub const ANONYMOUS_PRINCIPAL: &str = "__anonymous__";

/// 单方向令牌桶
struct TokenBucket {
    /// 每秒回填的令牌数（字节）
    rate: u64,
    /// 容量上限（字节）
    capacity: u64,
    state: Mutex<BucketState>,
}

struct BucketState {
    /// 当前令牌（字节，浮点累积防整型回填取整亏空）
    tokens: f64,
    last_refill: Instant,
}

impl TokenBucket {
    fn new(rate: u64) -> Self {
        // 新桶满容量：允许冷启动突发（与持续稳态后攒满等价）
        Self {
            rate,
            capacity: ((rate as f64) * BURST_SECS) as u64,
            state: Mutex::new(BucketState {
                tokens: (rate as f64) * BURST_SECS,
                last_refill: Instant::now(),
            }),
        }
    }

    /// 尝试扣减 `cost` 字节；不足则**不扣**并返回 false
    /// （部分令牌保留继续攒，请求按 1017 整体拒绝）
    fn try_take(&self, cost: u64) -> bool {
        let mut st = self.state.lock().unwrap();
        let now = Instant::now();
        let elapsed = now.saturating_duration_since(st.last_refill).as_secs_f64();
        if elapsed > 0.0 {
            st.tokens = (st.tokens + elapsed * self.rate as f64).min(self.capacity as f64);
            st.last_refill = now;
        }
        if st.tokens >= cost as f64 {
            st.tokens -= cost as f64;
            true
        } else {
            false
        }
    }
}

/// 一个身份的双向桶（维度可缺省 = 不限）
struct PrincipalBuckets {
    produce: Option<TokenBucket>,
    fetch: Option<TokenBucket>,
}

/// 配额管理器（MessageHandler 持有，`Arc` 共享）
pub struct QuotaManager {
    /// 是否启用（未配置 quotas 段 = false，调用方短路）
    active: bool,
    /// 命名身份 → 双向桶（缺维度回退 default）
    principals: HashMap<String, PrincipalBuckets>,
    /// default 桶（未配置则两维均不限）
    default_buckets: PrincipalBuckets,
}

impl QuotaManager {
    /// 从配置构建；`None` = 不启用
    pub fn new(cfg: Option<&QuotasConfig>) -> Self {
        let Some(cfg) = cfg else {
            return Self {
                active: false,
                principals: HashMap::new(),
                default_buckets: PrincipalBuckets {
                    produce: None,
                    fetch: None,
                },
            };
        };
        // 配置了段但两处全空：视为未启用（避免空转查表）
        let default_empty = cfg.default.as_ref().map_or(true, |d| {
            d.produce_bytes_per_sec.is_none() && d.fetch_bytes_per_sec.is_none()
        });
        if default_empty
            && cfg
                .principals
                .values()
                .all(|p| p.produce_bytes_per_sec.is_none() && p.fetch_bytes_per_sec.is_none())
        {
            return Self {
                active: false,
                principals: HashMap::new(),
                default_buckets: PrincipalBuckets {
                    produce: None,
                    fetch: None,
                },
            };
        }

        let def = cfg.default.as_ref();
        let default_buckets = PrincipalBuckets {
            produce: def
                .and_then(|d| d.produce_bytes_per_sec)
                .map(TokenBucket::new),
            fetch: def
                .and_then(|d| d.fetch_bytes_per_sec)
                .map(TokenBucket::new),
        };
        let principals = cfg
            .principals
            .iter()
            .map(|(name, p)| {
                (
                    name.clone(),
                    PrincipalBuckets {
                        produce: p.produce_bytes_per_sec.map(TokenBucket::new),
                        fetch: p.fetch_bytes_per_sec.map(TokenBucket::new),
                    },
                )
            })
            .collect();
        Self {
            active: true,
            principals,
            default_buckets,
        }
    }

    pub fn active(&self) -> bool {
        self.active
    }

    /// 生产方向扣减；false = 超限（调用方回 1017）
    pub fn charge_produce(&self, principal: &str, bytes: u64) -> bool {
        self.take(principal, bytes, |b| &b.produce)
    }

    /// 消费方向扣减；false = 超限（调用方回 1017）
    pub fn charge_fetch(&self, principal: &str, bytes: u64) -> bool {
        self.take(principal, bytes, |b| &b.fetch)
    }

    /// 命中身份的桶（缺维度回退 default；两边都没配 = 不限，恒 true）
    fn take(
        &self,
        principal: &str,
        bytes: u64,
        dim: fn(&PrincipalBuckets) -> &Option<TokenBucket>,
    ) -> bool {
        if !self.active || bytes == 0 {
            return true;
        }
        // 匿名（auth 未启用）必然不在 principals 表 → default
        let bucket = match self.principals.get(principal) {
            Some(b) => dim(b)
                .as_ref()
                .or_else(|| dim(&self.default_buckets).as_ref()),
            None => dim(&self.default_buckets).as_ref(),
        };
        match bucket {
            Some(b) => b.try_take(bytes),
            None => true, // 该维度不限
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{PrincipalQuota, QuotasConfig};

    fn quotas_cfg() -> QuotasConfig {
        let mut principals = HashMap::new();
        principals.insert(
            "writer".to_string(),
            PrincipalQuota {
                produce_bytes_per_sec: Some(1000),
                fetch_bytes_per_sec: None,
            },
        );
        principals.insert(
            "reader".to_string(),
            PrincipalQuota {
                produce_bytes_per_sec: None,
                fetch_bytes_per_sec: Some(500),
            },
        );
        QuotasConfig {
            default: Some(PrincipalQuota {
                produce_bytes_per_sec: Some(100),
                fetch_bytes_per_sec: Some(100),
            }),
            principals,
        }
    }

    #[test]
    fn inactive_when_not_configured() {
        let q = QuotaManager::new(None);
        assert!(!q.active());
        assert!(q.charge_produce(ANONYMOUS_PRINCIPAL, u64::MAX));
        assert!(q.charge_fetch(ANONYMOUS_PRINCIPAL, u64::MAX));
    }

    #[test]
    fn inactive_when_all_limits_empty() {
        let cfg = QuotasConfig::default();
        let q = QuotaManager::new(Some(&cfg));
        assert!(!q.active());
    }

    #[test]
    fn per_principal_dimensions_independent() {
        let q = QuotaManager::new(Some(&quotas_cfg()));
        assert!(q.active());

        // writer：生产 5000 容量（1000/s × 5s），一次 6000 直接超
        assert!(!q.charge_produce("writer", 6000));
        // 4000 可过（容量内），再来 2000 不够
        assert!(q.charge_produce("writer", 4000));
        assert!(!q.charge_produce("writer", 2000));
        // writer 未配消费限额 → 回退 default(100/s) → 容量 500
        assert!(q.charge_fetch("writer", 400));
        assert!(!q.charge_fetch("writer", 400));

        // reader：未配生产 → default 500 容量
        assert!(q.charge_produce("reader", 300));
        assert!(!q.charge_produce("reader", 300));

        // 未知名 → default 全维
        let q2 = QuotaManager::new(Some(&quotas_cfg()));
        assert!(q2.charge_produce("nobody", 400));
        assert!(!q2.charge_produce("nobody", 400));
    }

    #[test]
    fn bucket_refills_over_time() {
        // 速率 1000/s：耗尽后 10ms 应回填 ~10 字节
        let mut principals = HashMap::new();
        principals.insert(
            "w".to_string(),
            PrincipalQuota {
                produce_bytes_per_sec: Some(1000),
                fetch_bytes_per_sec: None,
            },
        );
        let cfg = QuotasConfig {
            default: None,
            principals,
        };
        let q = QuotaManager::new(Some(&cfg));
        assert!(q.charge_produce("w", 5000)); // 桶容量 5000 全部扣光
        assert!(!q.charge_produce("w", 1));
        std::thread::sleep(std::time::Duration::from_millis(25));
        assert!(q.charge_produce("w", 20)); // 回填 ~25
    }
}
