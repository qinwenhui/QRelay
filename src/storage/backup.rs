//! 在线备份：数据目录一致性快照拷贝（不停服）
//!
//! ## 在线一致性依据（为什么不停服也能拷出可用快照）
//!
//! 1. **segment 文件 append-only**：已写入字节永不变更，拷贝读到 EOF
//!    即为某一时刻的合法前缀；拷贝瞬间正在写的记录（撕裂尾）由恢复
//!    启动时的 `scan_tail` 自动截断（segment.rs writer 重开逻辑）
//! 2. **拷贝顺序偏置**：`offsets/` 先于 `topics/` → 恢复后消费位点只会
//!    "落后"于消息（at-least-once 重放一段，不丢不跳）；分区目录内
//!    `.idx`/`.tidx` 先于 `.log` → 索引指向的物理位置必然存在于日志内
//!    （索引只会落后于日志，永不越界）
//! 3. **`.offset` 与 `cluster.meta` 均为 tmp+rename 原子写**：任意时刻
//!    读到的是完整的旧版或新版
//! 4. **`.idx`/`.tidx` 缺失或损坏时恢复自动重建**（与在线写入同规则），
//!    极端情况下删索引文件再起服即自愈
//!
//! 备份内容为"逐文件拷贝时刻"的数据：备份期间的新写入不在备份里，
//! 活跃段水位以备份内最后一条完整记录为准（恢复日志可能出现一条
//! "检测到不完整尾部记录，已截断"，属预期行为）。
//!
//! ## 恢复
//!
//! 停服 → 用备份目录整体替换数据目录 → 起服。`verify_backup` 可在
//! 拷贝完成后校验输出目录与 manifest 逐文件 CRC 一致。

use std::fs;
use std::io::{BufReader, Read, Write};
use std::path::{Path, PathBuf};

use anyhow::{bail, Context, Result};

/// 备份结果汇总
#[derive(Debug, Clone)]
pub struct BackupReport {
    /// 拷贝文件总数（不含 manifest）
    pub files: usize,
    /// 拷贝总字节数
    pub bytes: u64,
    /// topic 数（topics/ 下的一级目录，含 *.dlq 死信题）
    pub topics: usize,
    /// 分区数
    pub partitions: usize,
    /// segment 数（*.log 文件数）
    pub segments: usize,
    /// manifest 文件路径
    pub manifest_path: PathBuf,
}

/// 在线备份数据目录到 out（out 必须不存在或为空目录）
pub fn backup_data_dir(data_dir: &Path, out: &Path) -> Result<BackupReport> {
    if !data_dir.is_dir() {
        bail!("数据目录不存在: {}", data_dir.display());
    }
    if out.exists() {
        let empty = fs::read_dir(out)
            .map(|mut it| it.next().is_none())
            .unwrap_or(false);
        if !empty {
            bail!(
                "输出目录已存在且非空: {}（防覆盖既有备份，请换目录）",
                out.display()
            );
        }
    }
    fs::create_dir_all(out).with_context(|| format!("创建输出目录失败: {}", out.display()))?;

    let mut report = BackupReport {
        files: 0,
        bytes: 0,
        topics: 0,
        partitions: 0,
        segments: 0,
        manifest_path: out.join("manifest.tsv"),
    };
    // manifest 行：相对 data_dir 路径（'/' 分隔） \t 字节数 \t CRC32 \t mtime 毫秒
    let mut manifest: Vec<String> = Vec::new();

    // 阶段 1：offsets/（位点先拷 → 恢复后位点只会落后于消息）
    let offsets_dir = data_dir.join("offsets");
    if offsets_dir.is_dir() {
        copy_offsets_tree(&offsets_dir, out, &mut report, &mut manifest)?;
    }

    // 阶段 2：topics/（topic 级文件先于分区目录；分区内索引先于日志）
    let topics_dir = data_dir.join("topics");
    if topics_dir.is_dir() {
        let mut entries: Vec<_> = fs::read_dir(&topics_dir)
            .with_context(|| format!("读取目录失败: {}", topics_dir.display()))?
            .filter_map(|e| e.ok())
            .map(|e| e.path())
            .collect();
        entries.sort();
        for topic_path in entries {
            if !topic_path.is_dir() {
                continue; // topics/ 下只应有 topic 目录；未知文件跳过
            }
            report.topics += 1;
            copy_topic_dir(&topic_path, out, &mut report, &mut manifest)?;
        }
    }

    // 阶段 3：cluster.meta（tmp+rename 原子写，整份拷贝）
    let meta = data_dir.join("cluster.meta");
    if meta.is_file() {
        copy_one(&meta, out, "cluster.meta", &mut report, &mut manifest)?;
    }

    let mut m = fs::File::create(&report.manifest_path)
        .with_context(|| format!("写 manifest 失败: {}", report.manifest_path.display()))?;
    writeln!(m, "path\tbytes\tcrc32\tmtime_ms")?;
    for line in &manifest {
        writeln!(m, "{}", line)?;
    }
    Ok(report)
}

/// 拷贝一个 topic 目录：topic 级文件（compacted 标记等）先于分区目录；
/// 分区目录内非 .log（.idx/.tidx/标记）先于 .log（索引落后于日志，永不越界）。
fn copy_topic_dir(
    topic_path: &Path,
    out_root: &Path,
    report: &mut BackupReport,
    manifest: &mut Vec<String>,
) -> Result<()> {
    let topic = topic_path.file_name().unwrap().to_string_lossy().to_string();
    let mut entries: Vec<_> = fs::read_dir(topic_path)
        .with_context(|| format!("读取目录失败: {}", topic_path.display()))?
        .filter_map(|e| e.ok())
        .map(|e| e.path())
        .collect();
    entries.sort();

    // 先拷 topic 级普通文件（如 compacted 标记），再进分区目录
    for p in entries.iter().filter(|p| p.is_file()) {
        let name = p.file_name().unwrap().to_string_lossy().to_string();
        copy_one(p, out_root, &format!("topics/{}/{}", topic, name), report, manifest)?;
    }
    for part_path in entries.iter().filter(|p| p.is_dir()) {
        report.partitions += 1;
        let part = part_path.file_name().unwrap().to_string_lossy().to_string();
        // 分区内：索引/标记文件先，.log 后
        let mut files: Vec<_> = fs::read_dir(part_path)
            .with_context(|| format!("读取目录失败: {}", part_path.display()))?
            .filter_map(|e| e.ok())
            .map(|e| e.path())
            .collect();
        files.sort();
        for f in files.iter().filter(|p| !is_log(p)) {
            let rel = file_rel_under(f, part_path, &format!("topics/{}/{}", topic, part));
            copy_one(f, out_root, &rel, report, manifest)?;
        }
        for f in files.iter().filter(|p| is_log(p)) {
            let rel = file_rel_under(f, part_path, &format!("topics/{}/{}", topic, part));
            copy_one(f, out_root, &rel, report, manifest)?;
            report.segments += 1;
        }
    }
    Ok(())
}

/// 递归拷贝 offsets/ 子树（全部为 tmp+rename 原子写小文件，顺序无关）
fn copy_offsets_tree(
    src_root: &Path,
    out_root: &Path,
    report: &mut BackupReport,
    manifest: &mut Vec<String>,
) -> Result<()> {
    fn walk(dir: &Path, rel_dir: &str, out_root: &Path, report: &mut BackupReport, manifest: &mut Vec<String>) -> Result<()> {
        let mut entries: Vec<_> = fs::read_dir(dir)
            .with_context(|| format!("读取目录失败: {}", dir.display()))?
            .filter_map(|e| e.ok())
            .map(|e| e.path())
            .collect();
        entries.sort();
        for p in entries {
            if p.is_dir() {
                let sub = p.file_name().unwrap().to_string_lossy().to_string();
                walk(&p, &format!("{}/{}", rel_dir, sub), out_root, report, manifest)?;
            } else if p.is_file() {
                let name = p.file_name().unwrap().to_string_lossy().to_string();
                copy_one(&p, out_root, &format!("{}/{}", rel_dir, name), report, manifest)?;
            }
        }
        Ok(())
    }
    walk(src_root, "offsets", out_root, report, manifest)
}

fn is_log(p: &Path) -> bool {
    p.extension().map_or(false, |e| e == "log")
}

/// f 相对 base 的路径，前挂 prefix（如 "topics/t/0"），'/' 分隔
fn file_rel_under(f: &Path, base: &Path, prefix: &str) -> String {
    let rel = f.strip_prefix(base).unwrap_or(f);
    format!("{}/{}", prefix, rel.to_string_lossy().replace('\\', "/"))
}

/// 拷贝单文件并计算 CRC32，登记 manifest 行
fn copy_one(
    src: &Path,
    out_root: &Path,
    rel: &str,
    report: &mut BackupReport,
    manifest: &mut Vec<String>,
) -> Result<()> {
    let dst = out_root.join(rel);
    if let Some(parent) = dst.parent() {
        fs::create_dir_all(parent)
            .with_context(|| format!("创建目录失败: {}", parent.display()))?;
    }

    let f = fs::File::open(src).with_context(|| format!("打开失败: {}", src.display()))?;
    let mtime_ms = f
        .metadata()
        .ok()
        .and_then(|m| m.modified().ok())
        .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
        .map(|d| d.as_millis())
        .unwrap_or(0);
    let mut reader = BufReader::new(f);
    let mut hasher = crc32fast::Hasher::new();
    let mut buf = [0u8; 256 * 1024];
    let mut total: u64 = 0;
    let mut w = fs::File::create(&dst).with_context(|| format!("创建失败: {}", dst.display()))?;
    loop {
        let n = reader
            .read(&mut buf)
            .with_context(|| format!("读取失败: {}", src.display()))?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
        w.write_all(&buf[..n])
            .with_context(|| format!("写入失败: {}", dst.display()))?;
        total += n as u64;
    }
    w.flush().with_context(|| format!("刷盘失败: {}", dst.display()))?;

    report.files += 1;
    report.bytes += total;
    manifest.push(format!("{}\t{}\t{:08x}\t{}", rel, total, hasher.finalize(), mtime_ms));
    Ok(())
}

/// 校验备份目录：按 manifest 逐文件重算 CRC/大小，返回不一致项（空 = 全部通过）
pub fn verify_backup(out: &Path) -> Result<Vec<String>> {
    let manifest_path = out.join("manifest.tsv");
    let text = fs::read_to_string(&manifest_path).with_context(|| {
        format!(
            "读 manifest 失败: {}（目录不是备份产物？）",
            manifest_path.display()
        )
    })?;
    let mut bad = Vec::new();
    for (i, line) in text.lines().enumerate() {
        if i == 0 || line.is_empty() {
            continue; // 表头
        }
        let mut parts = line.split('\t');
        let (rel, bytes_s, crc_s) = match (parts.next(), parts.next(), parts.next()) {
            (Some(a), Some(b), Some(c)) => (a, b, c),
            _ => {
                bad.push(format!("manifest 第 {} 行格式异常: {}", i + 1, line));
                continue;
            }
        };
        let path = out.join(rel);
        let Ok(f) = fs::File::open(&path) else {
            bad.push(format!("文件缺失: {}", rel));
            continue;
        };
        let mut reader = BufReader::new(f);
        let mut hasher = crc32fast::Hasher::new();
        let mut buf = [0u8; 256 * 1024];
        let mut total: u64 = 0;
        loop {
            let n = reader.read(&mut buf)?;
            if n == 0 {
                break;
            }
            hasher.update(&buf[..n]);
            total += n as u64;
        }
        let crc = format!("{:08x}", hasher.finalize());
        if total.to_string() != bytes_s || crc != crc_s {
            bad.push(format!(
                "内容不一致: {}（manifest {}B/{}, 实际 {}B/{}）",
                rel, bytes_s, crc_s, total, crc
            ));
        }
    }
    Ok(bad)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn backup_rejects_missing_dir_and_nonempty_out() {
        let tmp = tempfile::tempdir().unwrap();
        assert!(backup_data_dir(Path::new("/nonexistent-xyz"), &tmp.path().join("o")).is_err());
        // 非空 out 拒绝（防覆盖既有备份）
        let src = tmp.path().join("src");
        fs::create_dir_all(src.join("topics/t/0")).unwrap();
        fs::write(src.join("topics/t/0/00000000000000000000.log"), b"data").unwrap();
        let out = tmp.path().join("out");
        fs::create_dir_all(&out).unwrap();
        fs::write(out.join("occupy"), b"x").unwrap();
        assert!(backup_data_dir(&src, &out).is_err());
    }

    #[test]
    fn backup_manifest_order_offsets_idx_log_meta() {
        // 构造最小数据目录：offsets + 单 topic 单分区（idx/log）+ cluster.meta
        let tmp = tempfile::tempdir().unwrap();
        let src = tmp.path().join("data");
        fs::create_dir_all(src.join("offsets/t/g")).unwrap();
        fs::create_dir_all(src.join("topics/t/0")).unwrap();
        fs::write(src.join("offsets/t/g/0.offset"), b"42").unwrap();
        fs::write(src.join("topics/t/0/00000000000000000000.log"), b"ABCDEF").unwrap();
        fs::write(src.join("topics/t/0/00000000000000000000.log.idx"), b"idx").unwrap();
        fs::write(src.join("cluster.meta"), b"{\"version\":1}").unwrap();

        let out = tmp.path().join("bk");
        let report = backup_data_dir(&src, &out).unwrap();
        assert_eq!(report.files, 4);
        assert_eq!(report.topics, 1);
        assert_eq!(report.partitions, 1);
        assert_eq!(report.segments, 1);
        // manifest 顺序：offsets → idx → log → cluster.meta（一致性偏置的落点）
        let text = fs::read_to_string(&report.manifest_path).unwrap();
        let paths: Vec<&str> = text.lines().skip(1).map(|l| l.split('\t').next().unwrap()).collect();
        assert_eq!(
            paths,
            vec![
                "offsets/t/g/0.offset",
                "topics/t/0/00000000000000000000.log.idx",
                "topics/t/0/00000000000000000000.log",
                "cluster.meta",
            ]
        );
        assert!(verify_backup(&out).unwrap().is_empty());
        // 篡改一个字节后校验必须抓到
        fs::write(out.join("topics/t/0/00000000000000000000.log"), b"ABXDEF").unwrap();
        assert!(!verify_backup(&out).unwrap().is_empty());
    }
}
