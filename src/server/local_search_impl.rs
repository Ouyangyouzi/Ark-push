//! 本地硬盘搜索的目录快照缓存与内存过滤。
//!
//! 本地存储可能位于 NFS / SMB 等网络文件系统（容器里常见：`/mnt` 挂载 NAS）。
//! 旧实现每个关键词、每个固定目录都重新 BFS，逐条 `metadata()` 并逐目录
//! `canonicalize()`，单个大目录还会在条目循环里超出时间预算；前端卡片匹配在空闲时
//! 也会周期性重放大量关键词，导致多个 blocking 线程长时间跑满、CPU 周期性暴涨。
//!
//! 这里把某个搜索范围的目录结构按预算做一次 BFS 快照（只读目录项类型，不逐条 stat），
//! 在 TTL 内供所有关键词共享；关键词过滤、目录展开全部在内存快照上完成，只有真正
//! 命中的文件才按需 stat 取大小。所有循环都在条目级检查时间预算与条目上限。

use super::*;
use std::collections::VecDeque;
use std::sync::LazyLock;

/// 本地磁盘快照 TTL：短一些，新增文件能较快被搜到。
const SNAPSHOT_TTL_LOCAL_SECS: u64 = 45;
/// 网络文件系统（NFS/SMB）快照 TTL：一次完整快照可能耗时数百毫秒到数秒，多关键词语音共享。
const SNAPSHOT_TTL_NETWORK_SECS: u64 = 180;
/// 因预算/上限被截断的快照只缓存很短时间，方便稍后补全。
const SNAPSHOT_TTL_TRUNCATED_SECS: u64 = 15;
/// 单个快照最多缓存的目录项数量（覆盖中等规模的本地媒体库，同时防止内存失控）。
const SNAPSHOT_MAX_ENTRIES: usize = 150_000;
const SNAPSHOT_CACHE_MAX_SCOPES: usize = 32;

#[derive(Clone, Debug)]
struct SnapshotEntry {
    /// 相对本地存储根目录的路径（已包含起始目录前缀）。
    rel: String,
    name: String,
    is_dir: bool,
    /// 相对起始目录的深度：起始目录的直接子项为 1。
    depth: usize,
}

#[derive(Clone, Debug)]
pub(super) struct LocalSearchSnapshot {
    entries: Vec<SnapshotEntry>,
    truncated: bool,
    network: bool,
    built_at: Instant,
}

static SNAPSHOT_CACHE: LazyLock<parking_lot::Mutex<HashMap<String, Arc<LocalSearchSnapshot>>>> =
    LazyLock::new(|| parking_lot::Mutex::new(HashMap::new()));
static SNAPSHOT_BUILD_LOCKS: LazyLock<
    parking_lot::Mutex<HashMap<String, Arc<parking_lot::Mutex<()>>>>,
> = LazyLock::new(|| parking_lot::Mutex::new(HashMap::new()));

/// 设置变更（固定搜索范围、本地根目录等）时清空快照与单飞锁。
pub(super) fn clear_snapshots() {
    SNAPSHOT_CACHE.lock().clear();
    SNAPSHOT_BUILD_LOCKS.lock().clear();
}

fn snapshot_ttl(snapshot: &LocalSearchSnapshot) -> Duration {
    if snapshot.truncated {
        Duration::from_secs(SNAPSHOT_TTL_TRUNCATED_SECS)
    } else if snapshot.network {
        Duration::from_secs(SNAPSHOT_TTL_NETWORK_SECS)
    } else {
        Duration::from_secs(SNAPSHOT_TTL_LOCAL_SECS)
    }
}

fn snapshot_is_fresh(snapshot: &LocalSearchSnapshot) -> bool {
    snapshot.built_at.elapsed() < snapshot_ttl(snapshot)
}

/// 获取某个搜索范围的目录快照；过期时在单飞锁内只重建一次。
/// 调用方位于 `spawn_blocking` 线程（`local_search_cached`），这里允许阻塞等待。
pub(super) fn snapshot_get_or_build(
    root_real: &FsPath,
    start: &FsPath,
    walk_rel: &str,
    fresh: bool,
) -> Arc<LocalSearchSnapshot> {
    let requested_at = Instant::now();
    let key = format!(
        "{}\x1f{}",
        root_real.to_string_lossy(),
        walk_rel.trim_matches('/')
    );
    if !fresh {
        let cached = SNAPSHOT_CACHE.lock().get(&key).cloned();
        if let Some(snap) = cached {
            if snapshot_is_fresh(&snap) {
                return snap;
            }
        }
    }
    let build_lock = {
        let mut locks = SNAPSHOT_BUILD_LOCKS.lock();
        locks
            .entry(key.clone())
            .or_insert_with(|| Arc::new(parking_lot::Mutex::new(())))
            .clone()
    };
    let _guard = build_lock.lock();
    {
        let cached = SNAPSHOT_CACHE.lock().get(&key).cloned();
        if let Some(snap) = cached {
            if snapshot_is_fresh(&snap) && (!fresh || snap.built_at >= requested_at) {
                return snap;
            }
        }
    }
    let deadline = Instant::now() + Duration::from_millis(LOCAL_SEARCH_TIME_BUDGET_MS);
    let snapshot = Arc::new(build_snapshot_limited(
        start,
        walk_rel,
        root_real,
        deadline,
        SNAPSHOT_MAX_ENTRIES,
        LOCAL_SEARCH_MAX_DIRS,
    ));
    {
        let mut cache = SNAPSHOT_CACHE.lock();
        if cache.len() >= SNAPSHOT_CACHE_MAX_SCOPES {
            cache.retain(|_, s| snapshot_is_fresh(s));
            if cache.len() >= SNAPSHOT_CACHE_MAX_SCOPES {
                cache.clear();
            }
        }
        cache.insert(key, snapshot.clone());
    }
    snapshot
}

#[cfg(test)]
fn build_snapshot(
    start: &FsPath,
    walk_rel: &str,
    root_real: &FsPath,
    deadline: Instant,
) -> LocalSearchSnapshot {
    build_snapshot_limited(
        start,
        walk_rel,
        root_real,
        deadline,
        SNAPSHOT_MAX_ENTRIES,
        LOCAL_SEARCH_MAX_DIRS,
    )
}

/// BFS 收集目录结构。只调用 `read_dir` + `entry.file_type()`，不逐条 `metadata()`；
/// 仅符号链接或真正命中需要返回的文件才按需 stat。时间预算/目录数/条目数在循环内检查。
fn build_snapshot_limited(
    start: &FsPath,
    walk_rel: &str,
    root_real: &FsPath,
    deadline: Instant,
    max_entries: usize,
    max_dirs: usize,
) -> LocalSearchSnapshot {
    let mounts = crate::util::read_self_mounts();
    let mount_type = |p: &FsPath| -> String {
        crate::util::enclosing_mount(p, &mounts)
            .map(|(_, f)| f.clone())
            .unwrap_or_default()
    };
    let start_abs = std::fs::canonicalize(start).unwrap_or_else(|_| start.to_path_buf());
    let network = crate::util::fstype_is_network(&mount_type(&start_abs));
    let mut entries: Vec<SnapshotEntry> = Vec::new();
    let mut truncated = false;
    let mut visited_dirs = 0usize;
    let mut seen_dirs: HashSet<PathBuf> = HashSet::new();
    seen_dirs.insert(start_abs.clone());
    let mut queue: VecDeque<(PathBuf, String, usize)> = VecDeque::new();
    queue.push_back((start_abs, walk_rel.trim_matches('/').to_string(), 0));
    'bfs: while let Some((dir, rel, depth)) = queue.pop_front() {
        if visited_dirs >= max_dirs
            || entries.len() >= max_entries
            || Instant::now() >= deadline
        {
            truncated = true;
            break;
        }
        if crate::util::fstype_is_pseudo(&mount_type(&dir)) {
            continue;
        }
        visited_dirs += 1;
        let Ok(rd) = std::fs::read_dir(&dir) else {
            continue;
        };
        for entry in rd.flatten() {
            if entries.len() >= max_entries || Instant::now() >= deadline {
                truncated = true;
                break 'bfs;
            }
            let name = entry.file_name().to_string_lossy().to_string();
            if name.starts_with('.') {
                continue;
            }
            let child_path = entry.path();
            let Ok(ft) = entry.file_type() else {
                continue;
            };
            let (is_dir, is_symlink, is_file) = if ft.is_dir() {
                (true, false, false)
            } else if ft.is_symlink() {
                // 符号链接需要跟随确认类型；仅目录链接才需要后续 canonicalize 校验根目录范围。
                match std::fs::metadata(&child_path) {
                    Ok(meta) if meta.is_dir() => (true, true, false),
                    Ok(meta) if meta.is_file() => (false, true, true),
                    _ => continue,
                }
            } else if ft.is_file() {
                (false, false, true)
            } else {
                (false, false, false)
            };
            if !is_dir && !is_file {
                continue;
            }
            if is_dir && crate::util::fstype_is_pseudo(&mount_type(&child_path)) {
                continue;
            }
            let child_rel = if rel.is_empty() {
                name.clone()
            } else {
                format!("{rel}/{name}")
            };
            let child_depth = depth + 1;
            entries.push(SnapshotEntry {
                rel: child_rel.clone(),
                name,
                is_dir,
                depth: child_depth,
            });
            if is_dir && depth < LOCAL_SEARCH_MAX_DEPTH {
                let real = if is_symlink {
                    std::fs::canonicalize(&child_path).unwrap_or_else(|_| child_path.clone())
                } else {
                    child_path
                };
                if real.starts_with(root_real) && seen_dirs.insert(real.clone()) {
                    queue.push_back((real, child_rel, child_depth));
                }
            }
        }
    }
    LocalSearchSnapshot {
        entries,
        truncated,
        network,
        built_at: Instant::now(),
    }
}

/// 在快照上按关键词过滤：目录按名称或完整路径命中，文件按名称命中（.strm 交给全局索引），
/// 只有真正命中的文件才 stat 取大小。
pub(super) fn snapshot_search(
    snapshot: &LocalSearchSnapshot,
    root_real: &FsPath,
    keyword: &str,
) -> LocalSearchWalkResult {
    let mut out: Vec<Value> = Vec::new();
    let mut dir_hits: Vec<String> = Vec::new();
    let mut truncated = snapshot.truncated;
    for entry in &snapshot.entries {
        if out.len() >= LOCAL_SEARCH_MAX_ITEMS {
            truncated = true;
            break;
        }
        if entry.is_dir {
            let within_depth = entry.depth <= LOCAL_SEARCH_MAX_DEPTH;
            let hit = match_keyword(keyword, &entry.name)
                || (within_depth && match_keyword(keyword, &entry.rel));
            if hit {
                if dir_hits.len() < 64 {
                    dir_hits.push(entry.rel.clone());
                }
                out.push(local_search_dir_item(&entry.rel, &entry.name));
            }
        } else {
            // .strm 文件统一走全局 STRM 索引，避免路径前缀不同导致重复结果。
            if entry.name.to_ascii_lowercase().ends_with(".strm") {
                continue;
            }
            if !match_keyword(keyword, &entry.name) {
                continue;
            }
            let Some(abs) = safe_join(root_real, &entry.rel) else {
                continue;
            };
            let Ok(meta) = std::fs::metadata(&abs) else {
                continue;
            };
            if !meta.is_file() {
                continue;
            }
            out.push(local_search_video_item(&entry.rel, &entry.name, meta.len()));
        }
        if out.len() >= LOCAL_SEARCH_MAX_ITEMS {
            truncated = true;
            break;
        }
    }
    LocalSearchWalkResult {
        items: out,
        dir_hits,
        truncated,
    }
}

/// 在快照上展开命中的目录：返回目录内（含子目录，限深限量）的视频文件或名称命中项。
pub(super) fn snapshot_expand_dirs(
    keyword: &str,
    dir_hits: &[String],
    snapshot: &LocalSearchSnapshot,
    root_real: &FsPath,
    seen: &mut HashSet<String>,
    out: &mut Vec<Value>,
    truncated: &mut bool,
) {
    if dir_hits.is_empty() {
        return;
    }
    let mut expanded_items = 0usize;
    for dir_rel in dir_hits.iter().take(24) {
        if expanded_items >= LOCAL_SEARCH_EXPAND_MAX_ITEMS {
            *truncated = true;
            break;
        }
        let dir_norm = dir_rel.trim_matches('/');
        if dir_norm.is_empty() {
            continue;
        }
        let prefix = format!("{dir_norm}/");
        let base_depth = snapshot
            .entries
            .iter()
            .find(|e| e.is_dir && e.rel == dir_norm)
            .map(|e| e.depth)
            .unwrap_or_else(|| dir_norm.split('/').filter(|s| !s.is_empty()).count());
        let mut added_for_dir = 0usize;
        for entry in &snapshot.entries {
            if added_for_dir >= LOCAL_SEARCH_EXPAND_MAX_PER_DIR
                || expanded_items >= LOCAL_SEARCH_EXPAND_MAX_ITEMS
            {
                *truncated = true;
                break;
            }
            if entry.is_dir || !entry.rel.starts_with(&prefix) {
                continue;
            }
            let rel_depth = entry.depth.saturating_sub(base_depth);
            if rel_depth > LOCAL_SEARCH_EXPAND_MAX_DEPTH + 1 {
                continue;
            }
            if entry.name.to_ascii_lowercase().ends_with(".strm") {
                continue;
            }
            if !crate::indexer::is_video(&entry.name) && !match_keyword(keyword, &entry.name) {
                continue;
            }
            if !seen.insert(entry.rel.clone()) {
                continue;
            }
            let Some(abs) = safe_join(root_real, &entry.rel) else {
                continue;
            };
            let Ok(meta) = std::fs::metadata(&abs) else {
                continue;
            };
            if !meta.is_file() {
                continue;
            }
            out.push(local_search_video_item(&entry.rel, &entry.name, meta.len()));
            added_for_dir += 1;
            expanded_items += 1;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};

    static SEQ: AtomicU64 = AtomicU64::new(0);

    fn temp_dir(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "ark-local-search-{tag}-{}-{}",
            std::process::id(),
            SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn paths_of(items: &[Value], want_dir: bool) -> Vec<String> {
        items
            .iter()
            .filter(|it| json_bool(it, "is_dir", false) == want_dir)
            .map(|it| json_str(it, "path"))
            .collect()
    }

    #[test]
    fn snapshot_search_finds_dirs_and_files_without_strm() {
        let base = temp_dir("dup");
        std::fs::create_dir_all(base.join("mswu/mov-91/L-L/妈妈的点点滴滴")).unwrap();
        std::fs::create_dir_all(base.join("movies/91/L-L/妈妈的点点滴滴")).unwrap();
        std::fs::create_dir_all(base.join("other/恋母小王")).unwrap();
        std::fs::write(
            base.join("mswu/mov-91/L-L/妈妈的点点滴滴/妈妈的点点滴滴 01.mp4"),
            b"x",
        )
        .unwrap();
        std::fs::write(
            base.join("movies/91/L-L/妈妈的点点滴滴/妈妈的点点滴滴 01.strm"),
            b"x",
        )
        .unwrap();
        let root_real = std::fs::canonicalize(&base).unwrap();
        let (start, _, walk_rel) =
            local_search_resolve_dir(&root_real, "").expect("resolve root");
        let deadline = Instant::now() + Duration::from_secs(10);
        let snapshot = build_snapshot(&start, &walk_rel, &root_real, deadline);
        assert!(!snapshot.truncated);
        let walk = snapshot_search(&snapshot, &root_real, "妈妈的点点滴滴");
        assert!(!walk.truncated);
        let dirs = paths_of(&walk.items, true);
        assert!(
            dirs.contains(&"mswu/mov-91/L-L/妈妈的点点滴滴".to_string()),
            "{dirs:?}"
        );
        assert!(
            dirs.contains(&"movies/91/L-L/妈妈的点点滴滴".to_string()),
            "{dirs:?}"
        );
        let files = paths_of(&walk.items, false);
        assert!(
            files.contains(
                &"mswu/mov-91/L-L/妈妈的点点滴滴/妈妈的点点滴滴 01.mp4".to_string()
            ),
            "{files:?}"
        );
        assert!(!files.iter().any(|p| p.ends_with(".strm")), "{files:?}");
        let _ = std::fs::remove_dir_all(&base);
    }

    #[test]
    fn snapshot_scoped_to_subdirectory_only_returns_descendants() {
        let base = temp_dir("scope");
        std::fs::create_dir_all(base.join("mswu/恋母小王")).unwrap();
        std::fs::create_dir_all(base.join("movies/恋母小王")).unwrap();
        let root_real = std::fs::canonicalize(&base).unwrap();
        let (start, _, walk_rel) =
            local_search_resolve_dir(&root_real, "mswu").expect("resolve mswu");
        let deadline = Instant::now() + Duration::from_secs(10);
        let snapshot = build_snapshot(&start, &walk_rel, &root_real, deadline);
        let walk = snapshot_search(&snapshot, &root_real, "恋母小王");
        assert!(!walk.truncated);
        let dirs = paths_of(&walk.items, true);
        assert_eq!(dirs, vec!["mswu/恋母小王".to_string()]);
        let _ = std::fs::remove_dir_all(&base);
    }

    #[test]
    fn snapshot_expands_hit_dir_to_video_files() {
        let base = temp_dir("expand");
        std::fs::create_dir_all(base.join("mswu/订阅下载/爱意随风/作品A")).unwrap();
        std::fs::create_dir_all(base.join("mswu/订阅下载/其他作者")).unwrap();
        std::fs::write(base.join("mswu/订阅下载/爱意随风/作品A/IPX-001.mp4"), b"v").unwrap();
        std::fs::write(base.join("mswu/订阅下载/爱意随风/cover.jpg"), b"j").unwrap();
        std::fs::write(base.join("mswu/订阅下载/爱意随风/作品A/IPX-001.strm"), b"s").unwrap();
        let root_real = std::fs::canonicalize(&base).unwrap();
        let (start, _, walk_rel) =
            local_search_resolve_dir(&root_real, "mswu/订阅下载").expect("resolve dir");
        let deadline = Instant::now() + Duration::from_secs(10);
        let snapshot = build_snapshot(&start, &walk_rel, &root_real, deadline);
        let walk = snapshot_search(&snapshot, &root_real, "爱意随风");
        assert!(
            walk.dir_hits
                .contains(&"mswu/订阅下载/爱意随风".to_string()),
            "{:?}",
            walk.dir_hits
        );
        let mut seen: HashSet<String> = HashSet::new();
        let mut out: Vec<Value> = Vec::new();
        let mut truncated = false;
        snapshot_expand_dirs(
            "爱意随风",
            &walk.dir_hits,
            &snapshot,
            &root_real,
            &mut seen,
            &mut out,
            &mut truncated,
        );
        let files = paths_of(&out, false);
        assert!(
            files.contains(&"mswu/订阅下载/爱意随风/作品A/IPX-001.mp4".to_string()),
            "{files:?}"
        );
        assert!(!files.iter().any(|f| f.ends_with(".strm")), "{files:?}");
        assert!(!files.iter().any(|f| f.ends_with(".jpg")), "{files:?}");
        let _ = std::fs::remove_dir_all(&base);
    }

    #[test]
    fn snapshot_build_stops_at_entry_cap_and_deadline_inside_loop() {
        let base = temp_dir("limits");
        std::fs::create_dir_all(base.join("big")).unwrap();
        for i in 0..8 {
            std::fs::write(base.join(format!("big/v-{i}.mp4")), b"x").unwrap();
        }
        let root_real = std::fs::canonicalize(&base).unwrap();
        let deadline = Instant::now() + Duration::from_secs(10);
        let capped = build_snapshot_limited(&root_real, "", &root_real, deadline, 3, 100);
        assert_eq!(capped.entries.len(), 3);
        assert!(capped.truncated);

        let past = Instant::now() - Duration::from_millis(1);
        let expired = build_snapshot_limited(&root_real, "", &root_real, past, 100, 100);
        assert!(expired.entries.is_empty());
        assert!(expired.truncated);
        let _ = std::fs::remove_dir_all(&base);
    }

    #[test]
    fn snapshot_cache_reuses_and_rebuilds_on_fresh() {
        let base = temp_dir("cache");
        std::fs::create_dir_all(base.join("a/b")).unwrap();
        std::fs::write(base.join("a/b/test.mp4"), b"x").unwrap();
        let root_real = std::fs::canonicalize(&base).unwrap();
        let (start, _, walk_rel) = local_search_resolve_dir(&root_real, "a").expect("resolve a");
        let first = snapshot_get_or_build(&root_real, &start, &walk_rel, false);
        let second = snapshot_get_or_build(&root_real, &start, &walk_rel, false);
        assert!(Arc::ptr_eq(&first, &second));
        let rebuilt = snapshot_get_or_build(&root_real, &start, &walk_rel, true);
        assert!(!Arc::ptr_eq(&first, &rebuilt));
        let _ = std::fs::remove_dir_all(&base);
    }
}
