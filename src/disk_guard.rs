//! 磁盘水位防护（v0.6）
//!
//! 数据盘使用率超过 `storage.disk_watermark_percent`（默认 90，0 = 禁用）后
//! 拒绝所有新写入（错误 1015），读取不受影响——把"写满盘导致 segment 损坏/
//! offset 写失败"变成可编程识别的软失败，客户端可暂停上游或扩容。
//!
//! 检查节流：statvfs/GetDiskFreeSpaceEx 结果缓存 1s（写热路径 2 万+ batch/s，
//! 每批一次系统调用不可接受；1s 缓存的代价是水位越过阈值后至多 1s 内、
//! ~500MB/s 写速下至多多写 500MB 才开始拒绝——远好于写满）。
//!
//! 注意：不做自动删数据自救（静默删掉未消费数据比拒绝写入更危险）；
//! 水位告警与清理留给运维按 retention 处理。

use std::path::PathBuf;
use std::sync::Mutex;
use std::time::Instant;

use tracing::{error, info, warn};

use crate::error::ErrorCode;

/// 判定函数（纯函数，测试用）
fn is_over(used_percent: u64, watermark: u64) -> bool {
    watermark > 0 && used_percent >= watermark
}

pub struct DiskGuard {
    data_dir: PathBuf,
    watermark: u64,
    /// (上次采样时刻, 使用率, 空闲字节, 总字节)；采样失败时保持上次值
    cache: Mutex<Option<(Instant, u64, u64, u64)>>,
}

/// 一份磁盘快照（metrics 导出用）
#[derive(Debug, Clone, Copy)]
pub struct DiskSnapshot {
    pub used_percent: u64,
    pub free_bytes: u64,
    pub total_bytes: u64,
}

impl DiskGuard {
    pub fn new(data_dir: &str, watermark: u64) -> Self {
        Self {
            data_dir: PathBuf::from(data_dir),
            watermark,
            cache: Mutex::new(None),
        }
    }

    pub fn watermark(&self) -> u64 {
        self.watermark
    }

    /// 当前使用率（带 1s 缓存；磁盘查询失败 → None）
    pub fn used_percent(&self) -> Option<u64> {
        self.snapshot().map(|s| s.used_percent)
    }

    /// 完整磁盘快照（带 1s 缓存；查询失败 → None）
    pub fn snapshot(&self) -> Option<DiskSnapshot> {
        // 快路径：缓存新鲜直接用
        {
            let cached = self.cache.lock().unwrap();
            if let Some((at, pct, free, total)) = *cached {
                if at.elapsed().as_secs() < 1 {
                    return Some(DiskSnapshot {
                        used_percent: pct,
                        free_bytes: free,
                        total_bytes: total,
                    });
                }
            }
        }
        // 慢路径：采样并更新缓存（并发下重复采样无害）
        let snap = Self::sample(&self.data_dir)?;
        *self.cache.lock().unwrap() = Some((
            Instant::now(),
            snap.used_percent,
            snap.free_bytes,
            snap.total_bytes,
        ));
        Some(snap)
    }

    fn sample(data_dir: &PathBuf) -> Option<DiskSnapshot> {
        let free = fs2::available_space(data_dir).ok()?;
        let total = fs2::total_space(data_dir).ok()?;
        if total == 0 {
            return None;
        }
        Some(DiskSnapshot {
            used_percent: ((total - free) * 100) / total,
            free_bytes: free,
            total_bytes: total,
        })
    }

    /// 写入前检查：超水位 → Err(1015 错误信息)
    pub fn check_writable(&self) -> Result<(), String> {
        if self.watermark == 0 {
            return Ok(());
        }
        match self.used_percent() {
            Some(pct) if is_over(pct, self.watermark) => {
                static LAST_ERR: std::sync::atomic::AtomicU64 =
                    std::sync::atomic::AtomicU64::new(0);
                let now = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map(|d| d.as_secs())
                    .unwrap_or(0);
                // 每 10s 打一条，避免拒绝风暴刷日志
                if now.saturating_sub(LAST_ERR.swap(now, std::sync::atomic::Ordering::Relaxed))
                    >= 10
                {
                    error!(
                        "[DiskGuard] 磁盘使用率 {}% 超过水位 {}%，拒绝新写入（读取不受影响）",
                        pct, self.watermark
                    );
                }
                Err(format!(
                    "disk usage {}% exceeds watermark {}%; writes rejected (reads unaffected) [code {}]",
                    pct, self.watermark, ErrorCode::DISK_FULL.0
                ))
            }
            Some(_) => Ok(()),
            None => {
                // 查询失败不阻断写入（防止临时性 statvfs 失败造成全站写停）
                warn!("[DiskGuard] 磁盘空间查询失败，跳过本次水位检查");
                Ok(())
            }
        }
    }

    /// 启动时打印水位状态（超限则显式告警）
    pub fn log_startup(&self) {
        if self.watermark == 0 {
            info!("[DiskGuard] 磁盘水位检查: 禁用 (0)");
            return;
        }
        match self.used_percent() {
            Some(pct) => {
                if is_over(pct, self.watermark) {
                    error!(
                        "[DiskGuard] 启动时磁盘使用率 {}% 已超过水位 {}%：写入将被拒绝，请清理数据目录或扩容",
                        pct, self.watermark
                    );
                } else {
                    info!(
                        "[DiskGuard] 磁盘水位检查: 当前 {}%，阈值 {}%",
                        pct, self.watermark
                    );
                }
            }
            None => warn!("[DiskGuard] 启动时磁盘空间查询失败"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn watermark_decision() {
        assert!(is_over(95, 90));
        assert!(is_over(90, 90)); // 达到阈值即拒绝（含边界）
        assert!(!is_over(89, 90));
        assert!(!is_over(100, 0)); // 0 = 禁用
        assert!(!is_over(0, 0));
    }

    #[test]
    fn sample_on_tempdir_works() {
        let dir = tempfile::tempdir().unwrap();
        let g = DiskGuard::new(dir.path().to_str().unwrap(), 0);
        assert!(g.used_percent().is_some(), "临时目录应能采样磁盘使用率");
        assert!(g.check_writable().is_ok(), "禁用水位时永远放行");
    }
}
