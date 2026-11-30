//! 在线备份命令（本地文件操作，不连接服务器）
//!
//! 核心逻辑在 `qrelay::storage::backup`（lib 侧可测）；这里只做输出汇总。

use std::path::Path;
use std::time::Instant;

use anyhow::{bail, Result};

pub fn execute(data_dir: &Path, out: &Path, verify: bool) -> Result<()> {
    let t0 = Instant::now();
    println!("==> 在线备份: {} -> {}", data_dir.display(), out.display());
    let report = qrelay::storage::backup_data_dir(data_dir, out)?;
    println!(
        "    topics {} / 分区 {} / 段 {} / 文件 {} / {:.2} MB / 用时 {:.1}s",
        report.topics,
        report.partitions,
        report.segments,
        report.files,
        report.bytes as f64 / 1e6,
        t0.elapsed().as_secs_f64()
    );
    println!("    manifest: {}", report.manifest_path.display());

    if verify {
        let bad = qrelay::storage::verify_backup(out)?;
        if bad.is_empty() {
            println!("    校验通过：全部文件 CRC 一致");
        } else {
            bail!(
                "校验失败，{} 个文件不一致：\n  {}",
                bad.len(),
                bad.join("\n  ")
            );
        }
    }

    println!("恢复：停服 → 用备份目录整体替换数据目录 → 起服");
    println!("    （恢复日志出现\"检测到不完整尾部记录，已截断\"属预期；详见 docs/09 备份恢复）");
    Ok(())
}
