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
    let interval_secs = env_u64("STRM_WATCH_INTERVAL_SEC", 60, 10, 3600);
    let full_secs = env_u64("STRM_WATCH_FULL_INTERVAL_SEC", 3600, 60, 86400);
    // 网络文件系统（SMB/NFS/FUSE）上递归扫描 STRM_ROOT 代价高，默认关掉磁盘差集；
    // 但 Emby WebSocket 实时删除联动不依赖本地目录扫描，必须继续运行，
    // 确保「在 Emby 删除媒体 → 同步删除网盘文件」始终有效。
    let disk_watch_network = crate::util::env_truthy("STRM_WATCH_NETWORK");
    let on_network = crate::util::network_mount_for_path(&root);
    let disk_watch_allowed = match &on_network {
        Some((mp, fs)) => {
            if disk_watch_network {
                tracing::warn!(
                    "STRM 目录监听运行在网络文件系统上：{}（{}），已按 STRM_WATCH_INTERVAL_SEC 限速",
                    mp.display(),
                    fs
                );
                true
            } else {
                tracing::warn!(
                    "STRM 目录磁盘差集已停用：STRM_ROOT={} 位于网络文件系统 {}（{}）；Emby 实时删除联动仍启用。如确需启用磁盘扫描请设置 STRM_WATCH_NETWORK=1",
                    root.display(),
                    fs,
                    mp.display()
                );
                false
            }
        }
        None => true,
    };
    tracing::info!("STRM 目录监听间隔：普通 {interval_secs}s / 完整 {full_secs}s；磁盘差集={}", disk_watch_allowed);
    tokio::spawn(async move {
        let state = Arc::new(parking_lot::Mutex::new(SyncState::default()));
        let mut last_full: Option<Instant> = None;
        // Emby 媒体库快照：以「上次在库、这次不在库」判断 Emby 删除。
        // Emby 删除条目时通常不删共享目录的 .strm，所以必须直接对照媒体库。
        let mut emby_prev: HashMap<String, String> = HashMap::new();
        let mut emby_ready = false;
        let mut emby_has_emby = false;
        // Emby WebSocket 实时监听：删除事件立即触发，不等 60s 全库轮询。
        let mut ws_handle: Option<tokio::task::JoinHandle<()>> = None;
        let mut ws_at: Option<Instant> = None;
        // Emby 删除后 /Items/{id} 会 404，必须靠全库扫描记录过的
        // item_id -> STRM 播放地址立即反查网盘源文件。
        let emby_seen = Arc::new(parking_lot::Mutex::new(EmbySeenIndex::default()));
        let mut tick = tokio::time::interval(Duration::from_secs(interval_secs));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        tick.tick().await;
        loop {
            tick.tick().await;
            let can_delete_cloud = delete_sync_enabled(&st);
            // 没有任何匹配缓存且未开启删除联动时没有实际工作，直接跳过。
            if !st.match_cache.has_records() && !can_delete_cloud {
                continue;
            }
            let force = last_full.map_or(true, |at| at.elapsed() >= Duration::from_secs(full_secs));
            let removed = if disk_watch_allowed {
                if !root.is_dir() {
                    Vec::new()
                } else {
                    let root_scan = root.clone();
                    let st_scan = st.clone();
                    let state_scan = state.clone();
                    match tokio::task::spawn_blocking(move || {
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
                    }
                }
            } else {
                Vec::new()
            };
            if force {
                last_full = Some(Instant::now());
            }
            // Emby 媒体库差集：发现 Emby 里被删掉的影片，解析其 .strm 目标并加入删除队列。
            // 首次成功拉取只建立基线，不删除任何历史文件。
            let mut emby_removed: Vec<(String, CloudTarget)> = Vec::new();
            if can_delete_cloud {
                emby_has_emby = st
                    .state
                    .match_config()
                    .get("svcs")
                    .and_then(serde_json::Value::as_object)
                    .and_then(|svcs| svcs.get("emby"))
                    .and_then(|svc| svc.get("delete_sync"))
                    .and_then(serde_json::Value::as_bool)
                    == Some(true);
            }
            if can_delete_cloud && emby_has_emby {
                // 实时 WebSocket 只在开启 Emby 删除联动时运行，断线自动重连。
                let ws_dead = ws_handle
                    .as_ref()
                    .map(|h| h.is_finished())
                    .unwrap_or(true);
                let ws_expired = ws_at
                    .map(|at| at.elapsed() >= Duration::from_secs(180))
                    .unwrap_or(true);
                if ws_dead || ws_expired {
                    if let Some(h) = ws_handle.take() {
                        h.abort();
                    }
                    let st_ws = st.clone();
                    let seen_ws = emby_seen.clone();
                    ws_handle = Some(tokio::spawn(async move {
                        if let Err(e) = emby_ws_watch(st_ws, seen_ws).await {
                            tracing::warn!("删除联动: Emby WebSocket 断开: {e}");
                        }
                    }));
                    ws_at = Some(Instant::now());
                }
                match emby_library_strm_items(&st).await {
                    Ok(cur) => {
                        emby_seen.lock().update(&cur);
                        let strm_count = cur
                            .iter()
                            .filter(|(_, raw, _)| parse_emby_play_url(raw).is_some())
                            .count();
                        tracing::info!(
                            "删除联动: 拉取 Emby 媒体库完成 total={} strm={} ready={}",
                            cur.len(),
                            strm_count,
                            emby_ready
                        );
                        let cur_map: HashMap<String, String> = cur
                            .into_iter()
                            .map(|(key, raw, _)| (key, raw))
                            .collect();
                        // 库里突然一条都没有，多半是接口异常/服务重启/用户切换；
                        // 这种情况下直接做差集会误删整个网盘库，跳过本次比较。
                        if cur_map.is_empty() && !emby_prev.is_empty() {
                            tracing::warn!(
                                "删除联动: Emby 媒体库返回空列表（之前 {} 条），跳过本次 Emby 差集",
                                emby_prev.len()
                            );
                            continue;
                        }
                        if emby_ready {
                            let still_referenced: HashSet<(i64, String)> = cur_map
                                .values()
                                .filter_map(|raw| resolve_emby_strm_target(&st, raw))
                                .map(|t| (t.account_id, t.file_id.clone()))
                                .collect();
                            let mut seen: HashSet<(i64, String)> = HashSet::new();
                            for (key, raw) in &emby_prev {
                                if cur_map.contains_key(key) {
                                    continue;
                                }
                                let Some(target) = resolve_emby_strm_target(&st, raw) else {
                                    continue;
                                };
                                if target.file_id.is_empty()
                                    || still_referenced.contains(&(target.account_id, target.file_id.clone()))
                                    || !seen.insert((target.account_id, target.file_id.clone()))
                                {
                                    continue;
                                }
                                emby_removed.push((key.clone(), target));
                            }
                        }
                        emby_prev = cur_map;
                        emby_ready = true;
                    }
                    Err(e) => tracing::warn!("删除联动: 拉取 Emby 媒体库失败: {e}"),
                }
            }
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
            // Emby 删除的条目：先清匹配缓存，再按开关同步删除网盘源视频。
            for (key, target) in emby_removed {
                let cloud_paths = if target.account_id == LOCAL_ACCOUNT_ID {
                    Vec::new()
                } else {
                    st.fileindex
                        .paths_by_file_ids(target.account_id.max(0), &[target.file_id.clone()])
                };
                let deleted_path = cloud_paths.first().cloned().unwrap_or_default();
                let cleared = crate::server::cache_watch_deleted(
                    &st,
                    "emby_delete",
                    target.account_id,
                    &target.file_id,
                    &deleted_path,
                    &target.name,
                    "Emby 媒体库删除影片，已清理匹配缓存",
                );
                tracing::info!(
                    "删除联动: Emby 条目已删除 {} -> account={} file_id={} name={} cleared={}",
                    key,
                    target.account_id,
                    target.file_id,
                    target.name,
                    cleared
                );
                if !can_delete_cloud || target.account_id == LOCAL_ACCOUNT_ID {
                    continue;
                }
                match delete_cloud_target(&st, target.account_id, &target.file_id).await {
                    Ok(_) => tracing::info!(
                        "删除联动: Emby 删除联动网盘文件成功 account={} file_id={} name={}",
                        target.account_id,
                        target.file_id,
                        target.name
                    ),
                    Err(e) => tracing::warn!(
                        "删除联动: Emby 删除联动网盘文件失败 account={} file_id={} name={}: {e}",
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

    #[test]
    fn resolves_emby_media_source_play_url() {
        // Emby MediaSources[].Path 实际格式：完整播放地址
        let full = "https://ark.example:16665/api/strm/play/1/MTIz?t=lpk_strm_x&n=ABC-001.mp4";
        let target = parse_emby_play_url(full).unwrap();
        assert_eq!(target.account_id, 1);
        assert_eq!(target.file_id, "123");
        assert_eq!(target.name, "ABC-001.mp4");

        // 仅路径形式
        let rel = "/api/strm/play/1/MTIz?t=lpk_strm_x&n=ABC-001.mp4";
        let target = parse_emby_play_url(rel).unwrap();
        assert_eq!(target.account_id, 1);
        assert_eq!(target.file_id, "123");
        assert_eq!(target.name, "ABC-001.mp4");

        // 普通 .strm 路径不算播放地址，走文件读取分支
        assert!(parse_emby_play_url("/STRM/mov/ABC-001.strm").is_none());
    }
}

// ---------------------------------------------------------------- Emby 库删除检测
//
// 原来的删除联动只监听 STRM_ROOT 下 `.strm` 文件是否从磁盘上消失。
// 但用户在 Emby 里删除影片时，Emby 只会把它从媒体库里摘掉，
// 通常不会去删共享目录里的 .strm 文件，于是监听器永远看不到变化，网盘视频不会被清理。
//
// 这里改成直接对照 Emby 媒体库：每次轮询都拉一遍库里的条目，
// 和上一次的结果做差集，凡是「上次在、这次不在」的条目，
// 就认为它在 Emby 里被删了，再按 .strm 文件里的播放地址找到网盘源文件删除。

/// Emby 媒体库条目的稳定标识（优先用 Path，其次用 Id）。
fn emby_item_key(item: &serde_json::Value) -> String {
    let path = item
        .get("Path")
        .and_then(serde_json::Value::as_str)
        .unwrap_or("")
        .trim()
        .to_string();
    if !path.is_empty() {
        return format!("p:{}", path.replace('\\', "/"));
    }
    let id = item
        .get("Id")
        .or_else(|| item.get("id"))
        .and_then(serde_json::Value::as_str)
        .unwrap_or("")
        .trim()
        .to_string();
    if !id.is_empty() {
        return format!("i:{id}");
    }
    String::new()
}

/// 从 Emby 条目里取到 .strm 的播放地址（Emby 侧的 Path 可能就是 .strm 路径，
/// 也可能是 Ark-push 生成的播放 URL）。
fn emby_item_strm_text(item: &serde_json::Value) -> String {
    // MediaSources 里优先找 .strm 路径；若 Emby 直接把 /api/strm/play/ 播放地址
    // 写进 Path（本环境实际如此），就返回这条播放地址，能直接解析出网盘目标。
    if let Some(sources) = item.get("MediaSources").and_then(serde_json::Value::as_array) {
        for src in sources {
            if let Some(p) = src.get("Path").and_then(serde_json::Value::as_str) {
                if p.to_ascii_lowercase().ends_with(".strm") || p.contains("/api/strm/play/") {
                    return p.to_string();
                }
            }
        }
    }
    let path = item
        .get("Path")
        .and_then(serde_json::Value::as_str)
        .unwrap_or("")
        .to_string();
    if path.is_empty() {
        if let Some(sources) = item.get("MediaSources").and_then(serde_json::Value::as_array) {
            for src in sources {
                if let Some(p) = src.get("Path").and_then(serde_json::Value::as_str) {
                    if !p.is_empty() {
                        return p.to_string();
                    }
                }
            }
        }
    }
    path
}

/// 拉取 Emby 媒体库全部条目，返回 (key, STRM 路径/播放地址, 原始条目 JSON)。
async fn emby_library_strm_items(
    st: &Arc<AppState>,
) -> Result<Vec<(String, String, serde_json::Value)>, String> {
    let (auth, _service) = crate::server::emby_auth_stored_cached(st).await?;
    let uid = crate::server::emby_user_id_cached(&auth, "")
        .await
        .unwrap_or_default();
    let client = crate::server::emby_client();
    let mut out: Vec<(String, String, serde_json::Value)> = Vec::new();
    let mut start = 0usize;
    let page = 500usize;
    // Emby 全库 28k+ 条必须分页扫完；只看前 20000 条会漏掉后面的 STRM，
    // 导致新删的影片不在基线里，实时删除与差集都找不到对应网盘文件。
    const MAX_ITEMS: usize = 200_000;
    loop {
        let url = if uid.is_empty() {
            format!(
                "{}{}/Items?Recursive=true&IncludeItemTypes=Movie,Episode,Video&Fields=Path,MediaSources&StartIndex={}&Limit={}&api_key={}",
                auth.base,
                auth.prefix,
                start,
                page,
                urlencoding::encode(&auth.token)
            )
        } else {
            format!(
                "{}{}/Users/{}/Items?Recursive=true&IncludeItemTypes=Movie,Episode,Video&Fields=Path,MediaSources&StartIndex={}&Limit={}&api_key={}",
                auth.base,
                auth.prefix,
                urlencoding::encode(&uid),
                start,
                page,
                urlencoding::encode(&auth.token)
            )
        };
        let resp = client
            .get(&url)
            .header("X-MediaBrowser-Token", &auth.token)
            .send()
            .await
            .map_err(|e| format!("读取 Emby 媒体库失败:{e}"))?;
        if !resp.status().is_success() {
            return Err(format!(
                "读取 Emby 媒体库失败:HTTP {}",
                resp.status().as_u16()
            ));
        }
        let val: serde_json::Value = resp.json().await.unwrap_or_else(|_| serde_json::json!({}));
        let items = val
            .get("Items")
            .and_then(serde_json::Value::as_array)
            .cloned()
            .unwrap_or_default();
        if items.is_empty() {
            break;
        }
        for it in &items {
            let key = emby_item_key(it);
            if key.is_empty() {
                continue;
            }
            let strm = emby_item_strm_text(it);
            if strm.is_empty() {
                continue;
            }
            out.push((key, strm, it.clone()));
        }
        start += items.len();
        if items.len() < page || start >= MAX_ITEMS {
            break;
        }
    }
    Ok(out)
}

/// 复用 Emby 删除联动的凭据与查询方式，按条目 Id 取回媒体库里登记的 .strm 路径。
/// 只有用户点击「打开网盘目录」时才会调用，不缓存、不扫描整个库。
pub(crate) async fn emby_item_strm_by_id(
    st: &Arc<AppState>,
    item_id: &str,
) -> Result<Option<String>, String> {
    let (auth, _) = crate::server::emby_auth_stored_cached(st).await?;
    let uid = crate::server::emby_user_id_cached(&auth, "")
        .await
        .unwrap_or_default();
    let url = if uid.is_empty() {
        format!(
            "{}{}/Items/{}?Fields=Path,MediaSources&api_key={}",
            auth.base,
            auth.prefix,
            urlencoding::encode(item_id),
            urlencoding::encode(&auth.token)
        )
    } else {
        format!(
            "{}{}/Users/{}/Items/{}?Fields=Path,MediaSources&api_key={}",
            auth.base,
            auth.prefix,
            urlencoding::encode(&uid),
            urlencoding::encode(item_id),
            urlencoding::encode(&auth.token)
        )
    };
    let resp = crate::server::emby_client()
        .get(&url)
        .header("X-MediaBrowser-Token", &auth.token)
        .send()
        .await
        .map_err(|e| format!("读取 Emby 条目失败:{e}"))?;
    if !resp.status().is_success() {
        return Err(format!("读取 Emby 条目失败:HTTP {}", resp.status().as_u16()));
    }
    let item: serde_json::Value = resp
        .json()
        .await
        .unwrap_or_else(|_| serde_json::json!({}));
    let text = emby_item_strm_text(&item);
    Ok(if text.is_empty() { None } else { Some(text) })
}

fn emby_item_id(item: &serde_json::Value) -> String {
    item.get("Id")
        .or_else(|| item.get("id"))
        .and_then(serde_json::Value::as_str)
        .unwrap_or("")
        .trim()
        .to_string()
}

/// Emby 已见条目的内存索引：删除事件到达时 /Items/{id} 已 404，
/// 必须靠之前全库扫描记下的 item_id -> STRM 播放地址来反查网盘文件。
#[derive(Default)]
struct EmbySeenIndex {
    by_id: HashMap<String, String>,
    active_targets: HashSet<(i64, String)>,
}

impl EmbySeenIndex {
    fn update(&mut self, items: &[(String, String, serde_json::Value)]) {
        let mut active = HashSet::new();
        for (_, raw, _) in items {
            if let Some(t) = parse_emby_play_url(raw) {
                active.insert((t.account_id, t.file_id));
            }
        }
        if !active.is_empty() {
            self.active_targets = active;
        }
        for (_, raw, item) in items {
            let id = emby_item_id(item);
            if !id.is_empty() && !raw.is_empty() {
                self.by_id.insert(id, raw.clone());
            }
        }
    }

    fn target_for_deleted(&self, item_id: &str) -> Option<CloudTarget> {
        let raw = self.by_id.get(item_id)?;
        let target = parse_emby_play_url(raw)?;
        // 当前媒体库里仍有其它条目引用同一网盘文件时，不删源文件（多版本/同名副本）。
        if self
            .active_targets
            .contains(&(target.account_id, target.file_id.clone()))
        {
            return None;
        }
        Some(target)
    }
}

/// 已经是 Ark-push 播放地址（完整 URL 或 `/api/strm/play/...` 相对路径）时，
/// 直接按播放地址解析出网盘目标。
fn parse_emby_play_url(raw: &str) -> Option<CloudTarget> {
    let raw = raw.trim();
    if raw.is_empty() || !raw.contains("/api/strm/play/") {
        return None;
    }
    parse_strm_target(raw)
}

/// 把 Emby 条目的 .strm 路径解析成网盘目标（account_id / file_id / name）。
fn resolve_emby_strm_target(st: &Arc<AppState>, raw: &str) -> Option<CloudTarget> {
    let raw = raw.trim();
    if raw.is_empty() {
        return None;
    }
    // 已经是 Ark-push 播放地址（MediaSources[].Path 实际就是这个格式），直接解析
    if let Some(t) = parse_emby_play_url(raw) {
        return Some(t);
    }
    // 否则当成 .strm 文件路径，读出里面的播放地址再解析
    let file = crate::server::find_strm_file_for_emby_path(st, raw)?;
    let text = std::fs::read_to_string(&file).ok()?;
    parse_strm_target(&text)
}

// ---------------------------------------------------------------- Emby WebSocket 实时删除监听
// 定时全库差集在大媒体库下可能超时/基线丢失；Emby 的 /embywebsocket 会在
// 条目被删除时推送 item.deleted / library.deleted，收到后立刻按 item_id
// 从 STRM 播放地址定位网盘源文件并删除，无需等下一轮轮询。

#[derive(Debug)]
struct NoCertVerify;

impl rustls::client::danger::ServerCertVerifier for NoCertVerify {
    fn verify_server_cert(
        &self,
        _end_entity: &rustls::pki_types::CertificateDer<'_>,
        _intermediates: &[rustls::pki_types::CertificateDer<'_>],
        _server_name: &rustls::pki_types::ServerName<'_>,
        _ocsp_response: &[u8],
        _now: rustls::pki_types::UnixTime,
    ) -> Result<rustls::client::danger::ServerCertVerified, rustls::Error> {
        Ok(rustls::client::danger::ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &rustls::pki_types::CertificateDer<'_>,
        _dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
    }

    fn verify_tls13_signature(
        &self,
        _message: &[u8],
        _cert: &rustls::pki_types::CertificateDer<'_>,
        _dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
    }

    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        rustls::crypto::ring::default_provider()
            .signature_verification_algorithms
            .supported_schemes()
    }
}

fn ws_is_delete_message(msg: &str) -> Option<String> {
    let v: serde_json::Value = serde_json::from_str(msg).ok()?;
    let kind = v
        .get("MessageType")
        .or_else(|| v.get("messageType"))
        .and_then(serde_json::Value::as_str)
        .unwrap_or("")
        .to_ascii_lowercase();
    if kind != "item.deleted" && kind != "library.deleted" {
        return None;
    }
    let data = v
        .get("Data")
        .or_else(|| v.get("data"))
        .unwrap_or(&serde_json::Value::Null);
    let id = data
        .get("Id")
        .or_else(|| data.get("id"))
        .and_then(serde_json::Value::as_str)
        .unwrap_or("")
        .trim()
        .to_string();
    if !id.is_empty() {
        return Some(id);
    }
    let mut ids = Vec::new();
    if let Some(arr) = data.get("Items").and_then(serde_json::Value::as_array) {
        for it in arr {
            if let Some(x) = it
                .get("Id")
                .or_else(|| it.get("id"))
                .and_then(serde_json::Value::as_str)
            {
                if !x.is_empty() {
                    ids.push(x.to_string());
                }
            }
        }
    }
    if ids.is_empty() {
        None
    } else {
        Some(ids.join(","))
    }
}

async fn emby_ws_watch(
    st: Arc<AppState>,
    seen: Arc<parking_lot::Mutex<EmbySeenIndex>>,
) -> Result<(), String> {
    use futures::{SinkExt, StreamExt};
    use tokio_tungstenite::tungstenite::Message as WsMessage;

    let (auth, service) = crate::server::emby_stored_auth(&st).await?;
    let base = auth.base.trim_end_matches('/');
    let host = base
        .strip_prefix("https://")
        .or_else(|| base.strip_prefix("http://"))
        .unwrap_or(base);
    // tokio-tungstenite 默认用 rustls 原生根证书；自签证书的 Emby 要显式禁用校验。
    let scheme = if base.starts_with("https://") { "wss" } else { "ws" };
    let connector = if scheme == "wss" {
        let cfg = rustls::ClientConfig::builder()
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(NoCertVerify))
            .with_no_client_auth();
        Some(tokio_tungstenite::Connector::Rustls(Arc::new(cfg)))
    } else {
        None
    };
    let ws_path = if service == "jellyfin" {
        "/Socket"
    } else {
        "/embywebsocket"
    };
    let url = format!(
        "{}://{}{}{}?api_key={}&deviceId=ark-push-delete-sync",
        scheme,
        host,
        auth.prefix,
        ws_path,
        urlencoding::encode(&auth.token)
    );
    let mut req = tokio_tungstenite::tungstenite::client::IntoClientRequest::into_client_request(url)
        .map_err(|e| format!("构造 Emby WebSocket 请求失败:{e}"))?;
    if let Ok(v) = axum::http::HeaderValue::from_str(&auth.token) {
        req.headers_mut().insert("X-MediaBrowser-Token", v);
    }
    let (socket, _) = tokio_tungstenite::connect_async_tls_with_config(
        req,
        None,
        false,
        connector,
    )
    .await
    .map_err(|e| format!("连接 Emby WebSocket 失败({service}, {scheme}://{host}{}{}): {e}", auth.prefix, ws_path))?;
    tracing::info!("删除联动: {service} WebSocket 已连接，实时监听删除事件");
    let (mut writer, mut reader) = socket.split();
    // Emby 要求先发 IdentityMessage 同步，否则不会推送后续事件
    let hello = serde_json::json!({
        "MessageType": "IdentityMessage",
        "Data": {
            "Client": "Ark-push",
            "Device": "Ark-push",
            "DeviceId": "ark-push-delete-sync",
            "Version": "1.0"
        }
    })
    .to_string();
    let _ = writer.send(WsMessage::Text(hello.into())).await;

    while let Some(msg) = reader.next().await {
        let Ok(msg) = msg else { break };
        let text = match msg {
            WsMessage::Text(t) => t.to_string(),
            WsMessage::Ping(p) => {
                let _ = writer.send(WsMessage::Pong(p)).await;
                continue;
            }
            WsMessage::Close(_) => break,
            _ => continue,
        };
        if let Some(ids_csv) = ws_is_delete_message(&text) {
            tracing::info!("删除联动: 收到 Emby 删除事件 {ids_csv}");
            for item_id in ids_csv.split(',').filter(|s| !s.is_empty()) {
                handle_emby_deleted_item(&st, &seen, item_id).await;
            }
        }
    }
    Ok(())
}

async fn handle_emby_deleted_item(
    st: &Arc<AppState>,
    seen: &Arc<parking_lot::Mutex<EmbySeenIndex>>,
    item_id: &str,
) {
    if !delete_sync_enabled(st) {
        return;
    }
    // 删除事件到达时 Emby 通常已经删除该条目，/Items/{id} 返回 404；
    // 优先用全库扫描记录下的 item_id -> STRM 播放地址反查网盘目标。
    let cached_target = seen.lock().target_for_deleted(item_id);
    let raw = if cached_target.is_some() {
        String::new()
    } else {
        match emby_item_strm_by_id(st, item_id).await {
            Ok(Some(r)) => r,
            _ => {
                tracing::warn!("删除联动: Emby 删除事件 item={item_id} 无 STRM 缓存且条目已不可读");
                return;
            }
        }
    };
    let target = match cached_target {
        Some(t) => t,
        None => {
            let Some(t) = resolve_emby_strm_target(st, &raw) else {
                tracing::warn!("删除联动: WebSocket 删除事件无法解析 STRM 目标 item={item_id} raw={raw}");
                return;
            };
            let active = seen.lock().active_targets.clone();
            if active.contains(&(t.account_id, t.file_id.clone())) {
                return;
            }
            t
        }
    };
    seen.lock().by_id.remove(item_id);
    if target.account_id == LOCAL_ACCOUNT_ID || target.file_id.is_empty() {
        return;
    }
    let cloud_paths = st
        .fileindex
        .paths_by_file_ids(target.account_id.max(0), &[target.file_id.clone()]);
    let deleted_path = cloud_paths.first().cloned().unwrap_or_default();
    crate::server::cache_watch_deleted(
        st,
        "emby_ws_delete",
        target.account_id,
        &target.file_id,
        &deleted_path,
        &target.name,
        "Emby 实时删除事件，已清理匹配缓存",
    );
    tracing::info!(
        "删除联动: Emby WebSocket 删除 item={item_id} -> account={} file_id={} name={}",
        target.account_id,
        target.file_id,
        target.name
    );
    match delete_cloud_target(st, target.account_id, &target.file_id).await {
        Ok(_) => tracing::info!(
            "删除联动: Emby 实时删除联动网盘文件成功 account={} file_id={} name={}",
            target.account_id,
            target.file_id,
            target.name
        ),
        Err(e) => tracing::warn!(
            "删除联动: Emby 实时删除联动网盘文件失败 account={} file_id={} name={}: {e}",
            target.account_id,
            target.file_id,
            target.name
        ),
    }
}
