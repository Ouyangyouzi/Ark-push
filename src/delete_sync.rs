//! 删除媒体联动：监听 STRM_ROOT 下 `.strm` 文件的删除事件，
//! 解析被删除 STRM 里的播放地址，找到对应网盘账号与文件并同步删除网盘源视频。
//!
//! 触发开关保存在匹配服务配置里：`match.svcs.{emby,jellyfin,fn}.delete_sync`。
//! 任意一个媒体服务开启该开关后，监听器启用；全部关闭时清空快照，不产生额外磁盘扫描。
//!
//! 安全保护：
//! - 首次启用只建立基线快照，不会删除任何历史文件对应的网盘文件；
//! - Ark-push 自己清理旧 STRM 时会在 `StrmService` 里登记内部删除标记，监听器跳过；
//! - STRM 只是改名/移动（同一网盘 file_id 仍有其它现存 STRM 引用）时不会删除网盘文件；
//! - 同一个网盘文件在一次检测中只删除一次；
//! - 本地存储（account_id = -2）的 STRM 不执行网盘删除。

use crate::playback::decode_file_key;
use crate::server::{delete_cloud_target, AppState};
use crate::strm_tasks::parse_play_target;
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};

const LOCAL_ACCOUNT_ID: i64 = -2;
const SKIP_DIRS: &[&str] = &[".git", "@eaDir", "#recycle", "$RECYCLE.BIN", "node_modules"];

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct CloudTarget {
    pub(crate) account_id: i64,
    pub(crate) file_id: String,
    pub(crate) name: String,
}

/// 扫描 STRM_ROOT 下所有 `.strm` 实际引用的网盘目标，供存储页「关联 STRM」反查使用。
/// 返回 file_id -> 引用它的 STRM 相对路径列表。
pub(crate) fn scan_strm_targets(st: &AppState) -> HashMap<String, Vec<String>> {
    let root = PathBuf::from(st.cfg.strm_root.trim());
    if root.as_os_str().is_empty() || !root.is_dir() {
        return HashMap::new();
    }
    let mut out: HashMap<String, Vec<String>> = HashMap::new();
    let mut stack = vec![root.clone()];
    while let Some(dir) = stack.pop() {
        let Ok(entries) = std::fs::read_dir(&dir) else { continue };
        for entry in entries.flatten() {
            let path = entry.path();
            let name = entry.file_name().to_string_lossy().to_string();
            if name.starts_with('.') {
                continue;
            }
            let Ok(ft) = entry.file_type() else { continue };
            if ft.is_dir() {
                if !SKIP_DIRS.iter().any(|s| s.eq_ignore_ascii_case(&name)) {
                    stack.push(path);
                }
            } else if ft.is_file() && name.to_ascii_lowercase().ends_with(".strm") {
                if let Ok(text) = std::fs::read_to_string(&path) {
                    if let Some(target) = parse_strm_target(&text) {
                        if target.account_id != LOCAL_ACCOUNT_ID {
                            let rel = path
                                .strip_prefix(&root)
                                .unwrap_or(&path)
                                .to_string_lossy()
                                .replace('\\', "/");
                            let list = out.entry(target.file_id).or_default();
                            if !list.contains(&rel) {
                                list.push(rel);
                            }
                        }
                    }
                }
            }
        }
    }
    out
}

#[derive(Clone, Default)]
struct FileCache {
    mtime: Option<SystemTime>,
    len: u64,
    target: Option<CloudTarget>,
}

#[derive(Clone, Default)]
struct DirCache {
    mtime: Option<SystemTime>,
    subdirs: Vec<PathBuf>,
    files: Vec<(PathBuf, FileCache)>,
}

#[derive(Default)]
struct SyncState {
    dirs: HashMap<PathBuf, DirCache>,
    prev: HashMap<PathBuf, Option<CloudTarget>>,
}

/// 解析 Ark-push 生成的 STRM 内容，返回对应网盘账号与文件。
fn parse_strm_target(text: &str) -> Option<CloudTarget> {
    const MARKER: &str = "/api/strm/play/";
    let line = text.lines().map(str::trim).find(|line| !line.is_empty())?;
    let pos = line.find(MARKER)?;
    let suffix = line[pos + MARKER.len()..].trim();
    let (account, file_key, name) = parse_play_target(suffix)?;
    let account_id = account.trim().parse::<i64>().ok()?;
    let file_id = decode_file_key(&file_key);
    if file_id.is_empty() {
        return None;
    }
    Some(CloudTarget {
        account_id,
        file_id,
        name,
    })
}

/// 扫描 STRM_ROOT 下的所有 `.strm` 文件。未变化的目录直接复用上次结果，
/// 只对目录 mtime 发生变化的目录重新读取目录项并解析新增/变化的 STRM。
fn scan_dirs(
    root: &Path,
    prev_dirs: &HashMap<PathBuf, DirCache>,
    force: bool,
) -> HashMap<PathBuf, DirCache> {
    let mut out: HashMap<PathBuf, DirCache> = HashMap::new();
    let mut stack: Vec<PathBuf> = vec![root.to_path_buf()];
    let mut visited: HashSet<PathBuf> = HashSet::new();
    while let Some(dir) = stack.pop() {
        if !visited.insert(dir.clone()) {
            continue;
        }
        let Ok(meta) = std::fs::metadata(&dir) else {
            continue;
        };
        if !meta.is_dir() {
            continue;
        }
        let mtime = meta.modified().ok();
        if !force {
            if let Some(cached) = prev_dirs.get(&dir) {
                if cached.mtime.is_some() && cached.mtime == mtime {
                    for sub in &cached.subdirs {
                        stack.push(sub.clone());
                    }
                    out.insert(dir, cached.clone());
                    continue;
                }
            }
        }
        let Ok(entries) = std::fs::read_dir(&dir) else {
            continue;
        };
        let prev_files: Vec<(PathBuf, FileCache)> = prev_dirs
            .get(&dir)
            .map(|cache| cache.files.clone())
            .unwrap_or_default();
        let mut subdirs = Vec::new();
        let mut files = Vec::new();
        for entry in entries.flatten() {
            let name = entry.file_name().to_string_lossy().to_string();
            if name.starts_with('.') {
                continue;
            }
            let Ok(ft) = entry.file_type() else {
                continue;
            };
            if ft.is_dir() {
                if SKIP_DIRS.iter().any(|s| s.eq_ignore_ascii_case(&name)) {
                    continue;
                }
                let path = entry.path();
                subdirs.push(path.clone());
                stack.push(path);
            } else if ft.is_file() && name.to_ascii_lowercase().ends_with(".strm") {
                let path = entry.path();
                let meta = entry.metadata().ok();
                let mtime = meta.as_ref().and_then(|m| m.modified().ok());
                let len = meta.as_ref().map(|m| m.len()).unwrap_or(0);
                let cached = prev_files
                    .iter()
                    .find(|(old, _)| old == &path)
                    .map(|(_, cache)| cache);
                let target = match cached {
                    Some(cache) if mtime.is_some() && cache.mtime == mtime && cache.len == len => {
                        cache.target.clone()
                    }
                    _ => std::fs::read_to_string(&path)
                        .ok()
                        .and_then(|text| parse_strm_target(&text)),
                };
                files.push((
                    path,
                    FileCache {
                        mtime,
                        len,
                        target,
                    },
                ));
            }
        }
        out.insert(
            dir,
            DirCache {
                mtime,
                subdirs,
                files,
            },
        );
    }
    out
}

fn flatten(dirs: &HashMap<PathBuf, DirCache>) -> HashMap<PathBuf, Option<CloudTarget>> {
    let mut out = HashMap::new();
    for cache in dirs.values() {
        for (path, file) in &cache.files {
            out.insert(path.clone(), file.target.clone());
        }
    }
    out
}

/// 对比前后两次扫描结果，返回被删除的 STRM 路径及其网盘目标。
fn diff_removed_entries(
    prev: &HashMap<PathBuf, Option<CloudTarget>>,
    current: &HashMap<PathBuf, Option<CloudTarget>>,
    mut take_self_deleted: impl FnMut(&Path) -> bool,
) -> Vec<(PathBuf, CloudTarget)> {
    // 当前仍存在的所有 STRM 引用的网盘/本地文件：用于跳过改名/移动/多份副本。
    let current_targets: HashSet<(i64, String)> = current
        .values()
        .filter_map(|target| {
            target
                .as_ref()
                .map(|t| (t.account_id, t.file_id.clone()))
        })
        .collect();
    let mut removed = Vec::new();
    let mut seen: HashSet<(i64, String)> = HashSet::new();
    for (path, target) in prev {
        if current.contains_key(path) {
            continue;
        }
        if take_self_deleted(path) {
            continue;
        }
        let Some(target) = target.as_ref() else {
            continue;
        };
        if target.file_id.is_empty() {
            continue;
        }
        let key = (target.account_id, target.file_id.clone());
        if current_targets.contains(&key) {
            continue;
        }
        if seen.insert(key) {
            removed.push((path.clone(), target.clone()));
        }
    }
    removed
}

/// 对比前后两次扫描结果，返回需要同步删除的网盘目标。
fn diff_removed(
    prev: &HashMap<PathBuf, Option<CloudTarget>>,
    current: &HashMap<PathBuf, Option<CloudTarget>>,
    take_self_deleted: impl FnMut(&Path) -> bool,
) -> Vec<CloudTarget> {
    diff_removed_entries(prev, current, take_self_deleted)
        .into_iter()
        .map(|(_, target)| target)
        .collect()
}

fn delete_sync_enabled(st: &AppState) -> bool {
    // 未保存过匹配服务配置时不要反复调用 match_config()，否则状态层会每次都记录
    // “match.json 不存在”的错误日志。
    if !st.state.creds_path_for("match.json").is_file() {
        return false;
    }
    let cfg = st.state.match_config();
    let Some(svcs) = cfg.get("svcs").and_then(serde_json::Value::as_object) else {
        return false;
    };
    ["emby", "jellyfin", "fn"].iter().any(|key| {
        svcs.get(*key)
            .and_then(|svc| svc.get("delete_sync"))
            .and_then(serde_json::Value::as_bool)
            == Some(true)
    })
}

fn env_u64(key: &str, default: u64, min: u64, max: u64) -> u64 {
    std::env::var(key)
        .ok()
        .and_then(|s| s.trim().parse::<u64>().ok())
        .unwrap_or(default)
        .clamp(min, max)
}

pub fn spawn(st: Arc<AppState>) {
    let root = PathBuf::from(st.cfg.strm_root.trim());
    if root.as_os_str().is_empty() {
        return;
    }
    // 网络文件系统（SMB/NFS/FUSE）上的目录 mtime 缓存不可靠，递归轮询代价极高；
    // 默认关闭监听，避免空闲时持续产生大量 NAS 请求。
    if let Some((mp, fs)) = crate::util::network_mount_for_path(&root) {
        if !crate::util::env_truthy("STRM_WATCH_NETWORK") {
            tracing::warn!(
                "STRM 目录监听已停用：STRM_ROOT={} 位于网络文件系统 {}（{}）。为避免频繁扫描 NAS，默认不再后台递归轮询；如确需启用请设置 STRM_WATCH_NETWORK=1",
                root.display(),
                fs,
                mp.display()
            );
            return;
        }
        tracing::warn!(
            "STRM 目录监听运行在网络文件系统上：{}（{}），已按 STRM_WATCH_INTERVAL_SEC 限速",
            mp.display(),
            fs
        );
    }
    let interval_secs = env_u64("STRM_WATCH_INTERVAL_SEC", 60, 10, 3600);
    let full_secs = env_u64("STRM_WATCH_FULL_INTERVAL_SEC", 3600, 60, 86400);
    tracing::info!("STRM 目录监听间隔：普通 {interval_secs}s / 完整 {full_secs}s");
    tokio::spawn(async move {
        let state = Arc::new(parking_lot::Mutex::new(SyncState::default()));
        let mut last_full: Option<Instant> = None;
        let mut tick = tokio::time::interval(Duration::from_secs(interval_secs));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        tick.tick().await;
        loop {
            tick.tick().await;
            if !root.is_dir() {
                continue;
            }
            // 没有任何匹配缓存且未开启删除联动时，目录监听没有实际工作，直接跳过。
            if !st.match_cache.has_records() && !delete_sync_enabled(&st) {
                continue;
            }
            let force = last_full.map_or(true, |at| at.elapsed() >= Duration::from_secs(full_secs));
            let root_scan = root.clone();
            let st_scan = st.clone();
            let state_scan = state.clone();
            let removed = match tokio::task::spawn_blocking(move || {
                let mut guard = state_scan.lock();
                let new_dirs = scan_dirs(&root_scan, &guard.dirs, force);
                let current = flatten(&new_dirs);
                let removed = diff_removed_entries(&guard.prev, &current, |path| {
                    st_scan.strm.take_self_deleted(path)
                });
                guard.dirs = new_dirs;
                guard.prev = current;
                removed
            })
            .await
            {
                Ok(list) => list,
                Err(e) => {
                    tracing::warn!("删除联动: 扫描 STRM 目录失败: {e}");
                    continue;
                }
            };
            if force {
                last_full = Some(Instant::now());
            }
            let can_delete_cloud = delete_sync_enabled(&st);
            for (strm_path, target) in removed {
                let file_aid = if target.account_id <= 0 {
                    0
                } else {
                    target.account_id
                };
                let cloud_paths = if target.account_id == LOCAL_ACCOUNT_ID {
                    Vec::new()
                } else {
                    st.fileindex
                        .paths_by_file_ids(file_aid, &[target.file_id.clone()])
                };
                let deleted_path = cloud_paths
                    .first()
                    .cloned()
                    .unwrap_or_default();
                let cleared = crate::server::cache_watch_deleted(
                    &st,
                    "emby_strm",
                    target.account_id,
                    &target.file_id,
                    &deleted_path,
                    &target.name,
                    "STRM 文件被删除（Emby/媒体库删除或外部删除），已清理匹配缓存",
                );
                tracing::info!(
                    "删除联动: STRM 已删除 {} -> account={} file_id={} name={} cleared={}",
                    strm_path.to_string_lossy().to_string(),
                    target.account_id,
                    target.file_id,
                    target.name,
                    cleared
                );
                if !can_delete_cloud || target.account_id == LOCAL_ACCOUNT_ID {
                    continue;
                }
                tracing::info!(
                    "删除联动: STRM 已删除，准备同步删除网盘文件 account={} file_id={} name={}",
                    target.account_id,
                    target.file_id,
                    target.name
                );
                match delete_cloud_target(&st, target.account_id, &target.file_id).await {
                    Ok(_) => tracing::info!(
                        "删除联动: 网盘文件删除成功 account={} file_id={} name={}",
                        target.account_id,
                        target.file_id,
                        target.name
                    ),
                    Err(e) => tracing::warn!(
                        "删除联动: 网盘文件删除失败 account={} file_id={} name={}: {e}",
                        target.account_id,
                        target.file_id,
                        target.name
                    ),
                }
            }
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_root(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "ark-push-delete-sync-{tag}-{}-{}",
            std::process::id(),
            crate::config::now_secs()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn parses_modern_and_legacy_strm_targets() {
        let modern = "https://ark.example/api/strm/play/1/MTIz?t=lpk_strm_x&n=ABC-001.mp4\n";
        let target = parse_strm_target(modern).unwrap();
        assert_eq!(target.account_id, 1);
        assert_eq!(target.file_id, "123");
        assert_eq!(target.name, "ABC-001.mp4");

        let legacy =
            "http://old.example/api/strm/play/2/NDU2/t/lpk_strm_old/n/OLD-001.mp4/s/sig\n";
        let target = parse_strm_target(legacy).unwrap();
        assert_eq!(target.account_id, 2);
        assert_eq!(target.file_id, "456");
        assert_eq!(target.name, "OLD-001.mp4");

        assert!(parse_strm_target("not a strm").is_none());
    }

    #[test]
    fn detects_deleted_strm_and_skips_renamed_or_internal() {
        let root = temp_root("diff");
        let a = root.join("a.strm");
        let b = root.join("b.strm");
        let a_url = "https://ark/api/strm/play/1/MTIz?t=t&n=a.mp4\n";
        std::fs::write(&a, a_url).unwrap();
        std::fs::write(&b, "https://ark/api/strm/play/1/NjU0?t=t&n=b.mp4\n").unwrap();
        let prev_scan = scan_dirs(&root, &HashMap::new(), true);
        let prev = flatten(&prev_scan);

        // 删除 a.strm 后应触发 account=1/file_id=123 的网盘删除。
        std::fs::remove_file(&a).unwrap();
        let cur_scan = scan_dirs(&root, &HashMap::new(), true);
        let current = flatten(&cur_scan);
        let removed = diff_removed(&prev, &current, |_| false);
        assert_eq!(removed.len(), 1);
        assert_eq!(removed[0].account_id, 1);
        assert_eq!(removed[0].file_id, "123");

        // 内部删除标记生效时不触发。
        let removed = diff_removed(&prev, &current, |path| path == a.as_path());
        assert!(removed.is_empty());

        // 同一目标被重命名/仍有其它 STRM 引用时不触发。
        std::fs::write(&a, a_url).unwrap();
        let renamed = root.join("renamed.strm");
        std::fs::rename(&a, &renamed).unwrap();
        let cur2 = flatten(&scan_dirs(&root, &HashMap::new(), true));
        let removed = diff_removed(&prev, &cur2, |_| false);
        assert!(removed.is_empty());

        let _ = std::fs::remove_dir_all(&root);
    }
}
