//! Offset 存储管理
//!
//! 负责 Consumer Group 的消费进度（Offset）持久化
//!
//! 存储结构：
//! {offset_dir}/{topic}/{consumer_group}/{partition}.offset

use anyhow::{Context, Result};
use std::collections::HashMap;
use std::fs;
use std::io::Write;
use std::path::Path;
use tracing::{debug, info, warn};

/// 一条组位点（metrics 快照用）
#[derive(Debug, Clone)]
pub struct OffsetEntry {
    pub topic: String,
    pub group: String,
    pub partition: i32,
    pub offset: i64,
}

/// Offset 存储管理器
pub struct OffsetStore {
    /// Offset 存储目录
    offset_dir: String,
    /// 内存缓存：(topic, consumer_group, partition) -> offset。
    /// 元组 key（v0.6.1 前是 "t-g-p" 拼串）：metrics 快照需要无损还原
    /// 各字段，名字本身可含 `-`，拼串不可逆。
    cache: HashMap<(String, String, i32), i64>,
}

impl OffsetStore {
    /// 创建 Offset 存储管理器
    pub fn new(offset_dir: &str) -> Result<Self> {
        // 确保目录存在
        fs::create_dir_all(offset_dir).context("Failed to create offset directory")?;

        Ok(Self {
            offset_dir: offset_dir.to_string(),
            cache: HashMap::new(),
        })
    }

    /// 获取 offset 文件路径
    fn offset_path(&self, topic: &str, group: &str, partition: i32) -> String {
        format!(
            "{}/{}/{}/{}.offset",
            self.offset_dir, topic, group, partition
        )
    }

    /// 读取指定分区的 offset
    pub fn get(&mut self, topic: &str, group: &str, partition: i32) -> Result<i64> {
        let key = (topic.to_string(), group.to_string(), partition);

        // 先从缓存读取
        if let Some(&offset) = self.cache.get(&key) {
            return Ok(offset);
        }

        // 从文件读取
        let path = self.offset_path(topic, group, partition);
        let path_obj = Path::new(&path);

        if path_obj.exists() {
            let content = fs::read_to_string(&path)?;
            let offset: i64 = match content.trim().parse() {
                Ok(v) => v,
                Err(e) => {
                    // 损坏的 offset 文件必须留下可见的痕迹，不允许完全静默归零
                    warn!("offset 文件损坏，按 0 处理: {} (parse error: {})", path, e);
                    0
                }
            };
            self.cache.insert(key, offset);
            Ok(offset)
        } else {
            // 默认从 0 开始消费
            self.cache.insert(key, 0);
            Ok(0)
        }
    }

    /// 提交 offset（原子写）
    ///
    /// 写入流程：tmp 文件 → fsync → rename 原子替换。
    /// rename 在同一卷上是原子操作（POSIX 与 Windows/NTFS 均覆盖已存在的目标），
    /// 保证崩溃后 offset 文件要么是旧值、要么是新值，不存在半截状态。
    pub fn commit(&mut self, topic: &str, group: &str, partition: i32, offset: i64) -> Result<()> {
        let key = (topic.to_string(), group.to_string(), partition);
        let path = self.offset_path(topic, group, partition);

        // 确保目录存在
        if let Some(parent) = Path::new(&path).parent() {
            fs::create_dir_all(parent)?;
        }

        // 原子写：tmp + fsync + rename
        let tmp_path = format!("{}.tmp", path);
        {
            let mut f = fs::File::create(&tmp_path)
                .with_context(|| format!("Failed to create tmp offset file: {}", tmp_path))?;
            f.write_all(offset.to_string().as_bytes())
                .with_context(|| format!("Failed to write tmp offset file: {}", tmp_path))?;
            f.sync_all()
                .with_context(|| format!("Failed to fsync tmp offset file: {}", tmp_path))?;
        }
        fs::rename(&tmp_path, &path)
            .with_context(|| format!("Failed to rename {} -> {}", tmp_path, path))?;

        // 更新缓存
        self.cache.insert(key, offset);

        debug!(
            "提交 Offset: topic={} group={} partition={} offset={}",
            topic, group, partition, offset
        );
        Ok(())
    }

    /// 内存缓存快照（v0.6.1 metrics）：全部已加载的组位点。
    /// 只含被 get/commit 触碰过的 key——未活跃的组不会出现（拉取式
    /// metrics 的口径：活跃组才有消费进度可观测）。
    pub fn cached_offsets(&self) -> Vec<OffsetEntry> {
        self.cache
            .iter()
            .map(|((topic, group, partition), offset)| OffsetEntry {
                topic: topic.clone(),
                group: group.clone(),
                partition: *partition,
                offset: *offset,
            })
            .collect()
    }

    /// 列出所有 Consumer Group
    pub fn list_groups(&self, topic: &str) -> Vec<String> {
        let topic_dir = format!("{}/{}", self.offset_dir, topic);
        let path = Path::new(&topic_dir);

        if !path.exists() {
            return Vec::new();
        }

        fs::read_dir(path)
            .map(|entries| {
                entries
                    .filter_map(|e| e.ok())
                    .filter(|e| e.path().is_dir())
                    .filter_map(|e| e.file_name().to_str().map(String::from))
                    .collect()
            })
            .unwrap_or_default()
    }

    /// 获取 Consumer Group 的所有分区 offset
    pub fn get_group_offsets(&mut self, topic: &str, group: &str) -> Result<Vec<(i32, i64)>> {
        let group_dir = format!("{}/{}/{}", self.offset_dir, topic, group);
        let path = Path::new(&group_dir);

        if !path.exists() {
            return Ok(Vec::new());
        }

        let mut offsets = Vec::new();

        if let Ok(entries) = fs::read_dir(path) {
            for entry in entries.flatten() {
                let file_path = entry.path();
                if file_path.extension().and_then(|s| s.to_str()) == Some("offset") {
                    if let Some(partition) = file_path
                        .file_stem()
                        .and_then(|s| s.to_str())
                        .and_then(|s| s.parse::<i32>().ok())
                    {
                        let content = fs::read_to_string(&file_path).unwrap_or_default();
                        let offset: i64 = match content.trim().parse() {
                            Ok(v) => v,
                            Err(e) => {
                                warn!(
                                    "offset 文件损坏，按 0 处理: {} (parse error: {})",
                                    file_path.display(),
                                    e
                                );
                                0
                            }
                        };
                        offsets.push((partition, offset));
                    }
                }
            }
        }

        Ok(offsets)
    }

    /// 删除 Consumer Group 的所有 offset
    pub fn delete_group(&self, topic: &str, group: &str) -> Result<()> {
        let group_dir = format!("{}/{}/{}", self.offset_dir, topic, group);
        let path = Path::new(&group_dir);

        if path.exists() {
            fs::remove_dir_all(path)?;
            info!("删除 Consumer Group: topic={} group={}", topic, group);
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn test_offset_store() {
        let dir = tempdir().unwrap();
        let offset_dir_path = dir.path().join("offsets");
        let offset_dir = offset_dir_path.to_str().unwrap();

        let mut store = OffsetStore::new(offset_dir).unwrap();

        // 提交 offset
        store.commit("test-topic", "group-1", 0, 100).unwrap();
        store.commit("test-topic", "group-1", 1, 200).unwrap();

        // 读取 offset
        assert_eq!(store.get("test-topic", "group-1", 0).unwrap(), 100);
        assert_eq!(store.get("test-topic", "group-1", 1).unwrap(), 200);
        assert_eq!(store.get("test-topic", "group-1", 2).unwrap(), 0); // 默认值

        // metrics 快照（v0.6.1）：名字含 '-' 的 topic/group 也要无损还原
        let mut snap = store.cached_offsets();
        snap.sort_by(|a, b| a.partition.cmp(&b.partition));
        assert_eq!(snap.len(), 3);
        assert_eq!(
            (
                snap[0].topic.as_str(),
                snap[0].group.as_str(),
                snap[0].partition,
                snap[0].offset
            ),
            ("test-topic", "group-1", 0, 100)
        );
        assert_eq!(snap[2].offset, 0); // 未见过的分区默认 0 也会入缓存
    }

    #[test]
    fn test_offset_persistence_across_restart() {
        // 回归：提交后的 offset 在进程重启（新实例）后必须可恢复
        let dir = tempdir().unwrap();
        let offset_dir_path = dir.path().join("offsets");
        let offset_dir = offset_dir_path.to_str().unwrap();

        {
            let mut store = OffsetStore::new(offset_dir).unwrap();
            store.commit("t", "g", 0, 42).unwrap();
            store.commit("t", "g", 1, 777).unwrap();
        }

        // 模拟重启：全新实例，无内存缓存
        let mut store2 = OffsetStore::new(offset_dir).unwrap();
        assert_eq!(store2.get("t", "g", 0).unwrap(), 42);
        assert_eq!(store2.get("t", "g", 1).unwrap(), 777);

        // 且不留 tmp 残留
        let group_dir = dir.path().join("offsets").join("t").join("g");
        let entries: Vec<_> = std::fs::read_dir(&group_dir)
            .unwrap()
            .filter_map(|e| e.ok())
            .map(|e| e.file_name().to_string_lossy().to_string())
            .collect();
        assert_eq!(
            entries,
            vec!["0.offset".to_string(), "1.offset".to_string()]
        );
    }
}
