use crate::search::pinyin_key;
use crate::util::nfkc;
use parking_lot::{Mutex, RwLock};
use rusqlite::{params, Connection};
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};

const SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS items (
    account_id INTEGER NOT NULL,
    path TEXT NOT NULL,
    name TEXT NOT NULL,
    name_low TEXT NOT NULL,
    name_norm TEXT NOT NULL,
    is_dir INTEGER NOT NULL DEFAULT 0,
    size INTEGER NOT NULL DEFAULT 0,
    file_id TEXT NOT NULL DEFAULT '',
    parent_path TEXT NOT NULL DEFAULT '',
    updated_at INTEGER NOT NULL DEFAULT 0,
    modified TEXT NOT NULL DEFAULT '',
    PRIMARY KEY (account_id, path)
);
CREATE INDEX IF NOT EXISTS idx_items_parent ON items(account_id, parent_path);
CREATE INDEX IF NOT EXISTS idx_items_dir ON items(account_id, is_dir);
CREATE INDEX IF NOT EXISTS idx_items_file_id ON items(account_id, file_id);
CREATE TABLE IF NOT EXISTS dir_sync (
    account_id INTEGER NOT NULL,
    path TEXT NOT NULL,
    dir_id TEXT NOT NULL DEFAULT '',
    last_scan INTEGER NOT NULL DEFAULT 0,
    error TEXT NOT NULL DEFAULT '',
    PRIMARY KEY (account_id, path)
);
"#;

#[derive(Clone, Default)]
pub struct SyncInfo {
    pub building: bool,
    pub scanned: usize,
    pub total: usize,
    pub started_at: i64,
    pub finished_at: i64,
    pub error: String,
}

pub struct NetCache {
    path: PathBuf,
    conn: Mutex<Connection>,
    sync: RwLock<HashMap<i64, SyncInfo>>,
}

fn clean_path(value: &str) -> String {
    value.trim().replace('\\', "/").trim_matches('/').to_string()
}

fn norm_name(value: &str) -> String {
    nfkc(value)
        .to_lowercase()
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || (*c as u32) >= 0x4e00)
        .collect()
}

fn has_cjk(value: &str) -> bool {
    value.chars().any(|c| {
        let u = c as u32;
        (0x3040..=0x30ff).contains(&u) || (0x4e00..=0x9fff).contains(&u)
    })
}

fn escape_like(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('%', "\\%")
        .replace('_', "\\_")
}

fn subtree_bounds(path: &str) -> (String, String) {
    (format!("{path}/"), format!("{path}0"))
}

fn compact_subtree_paths(paths: &HashSet<String>) -> Vec<String> {
    let mut cleaned: Vec<String> = paths
        .iter()
        .map(|path| clean_path(path))
        .filter(|path| !path.is_empty())
        .collect();
    cleaned.sort_by(|a, b| {
        let depth_a = a.bytes().filter(|byte| *byte == b'/').count();
        let depth_b = b.bytes().filter(|byte| *byte == b'/').count();
        depth_a.cmp(&depth_b).then_with(|| a.cmp(b))
    });
    cleaned.dedup();
    let mut roots: Vec<String> = Vec::new();
    for path in cleaned {
        let covered = roots.iter().any(|root| {
            if path == *root {
                return true;
            }
            path.len() > root.len()
                && path.starts_with(root.as_str())
                && path.as_bytes().get(root.len()) == Some(&b'/')
        });
        if !covered {
            roots.push(path);
        }
    }
    roots
}

fn now_ts() -> i64 {
    chrono::Utc::now().timestamp()
}

fn json_i64(v: &Value, key: &str) -> i64 {
    v.get(key).and_then(Value::as_i64).unwrap_or(0)
}

fn json_str(v: &Value, key: &str) -> String {
    v.get(key)
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string()
}

impl NetCache {
    pub fn new(state_dir: &str) -> Self {
        let _ = std::fs::create_dir_all(state_dir);
        let path = Path::new(state_dir).join("netcache.db");
        let conn = Connection::open(&path).expect("open netcache db");
        let _ = conn.execute_batch(
            "PRAGMA journal_mode=WAL;
             PRAGMA synchronous=NORMAL;
             PRAGMA busy_timeout=8000;",
        );
        conn.execute_batch(SCHEMA).expect("create netcache schema");
        // 兼容旧库：补上缓存目录列表需要的修改时间列。
        let _ = conn.execute("ALTER TABLE items ADD COLUMN modified TEXT NOT NULL DEFAULT ''", []);
        let cache = Self {
            path,
            conn: Mutex::new(conn),
            sync: RwLock::new(HashMap::new()),
        };
        cache.migrate_legacy(state_dir);
        cache
    }

    pub fn db_path(&self) -> &Path {
        &self.path
    }

    fn migrate_legacy(&self, state_dir: &str) {
        if self.count_all() > 0 {
            return;
        }
        let dir = Path::new(state_dir).join("fileindex");
        let Ok(entries) = std::fs::read_dir(&dir) else {
            return;
        };
        let now = now_ts();
        let mut conn = self.conn.lock();
        let Ok(tx) = conn.transaction() else {
            return;
        };
        let mut migrated = 0usize;
        for entry in entries.flatten() {
            let name = entry.file_name().to_string_lossy().to_string();
            let Some(account_id) = name.strip_suffix(".json").and_then(|s| s.parse::<i64>().ok())
            else {
                continue;
            };
            let Some(raw) = crate::util::read_json(&entry.path()) else {
                continue;
            };
            let Some(items) = raw.get("items").and_then(Value::as_array) else {
                continue;
            };
            for it in items {
                let path = clean_path(&json_str(it, "path"));
                let item_name = json_str(it, "name");
                if path.is_empty() || item_name.is_empty() {
                    continue;
                }
                let parent_path = path
                    .rsplit_once('/')
                    .map(|(p, _)| p.to_string())
                    .unwrap_or_default();
                let is_dir = it.get("is_dir").and_then(Value::as_bool).unwrap_or(false);
                let _ = tx.execute(
                    "INSERT INTO items(account_id,path,name,name_low,name_norm,is_dir,size,file_id,parent_path,updated_at)
                     VALUES(?,?,?,?,?,?,?,?,?,?)
                     ON CONFLICT(account_id,path) DO UPDATE SET
                        name=excluded.name, name_low=excluded.name_low, name_norm=excluded.name_norm,
                        is_dir=excluded.is_dir, size=excluded.size, file_id=excluded.file_id,
                        parent_path=excluded.parent_path, updated_at=excluded.updated_at",
                    params![
                        account_id,
                        path,
                        item_name,
                        item_name.to_lowercase(),
                        norm_name(&item_name),
                        if is_dir { 1i64 } else { 0i64 },
                        json_i64(it, "size"),
                        json_str(it, "id"),
                        parent_path,
                        now,
                    ],
                );
                migrated += 1;
            }
        }
        if tx.commit().is_ok() && migrated > 0 {
            tracing::info!("netcache migrated {migrated} entries from legacy fileindex");
            let _ = std::fs::remove_dir_all(&dir);
        }
    }

    pub fn count_all(&self) -> usize {
        let conn = self.conn.lock();
        conn.query_row("SELECT count(*) FROM items", [], |r| r.get::<_, i64>(0))
            .unwrap_or(0) as usize
    }

    pub fn count_account(&self, account_id: i64) -> usize {
        let conn = self.conn.lock();
        conn.query_row(
            "SELECT count(*) FROM items WHERE account_id=?",
            params![account_id],
            |r| r.get::<_, i64>(0),
        )
        .unwrap_or(0) as usize
    }

    pub fn dir_count_account(&self, account_id: i64) -> usize {
        let conn = self.conn.lock();
        conn.query_row(
            "SELECT count(*) FROM items WHERE account_id=? AND is_dir=1",
            params![account_id],
            |r| r.get::<_, i64>(0),
        )
        .unwrap_or(0) as usize
    }

    pub fn summary(&self) -> Vec<Value> {
        let conn = self.conn.lock();
        let mut out = Vec::new();
        let Ok(mut stmt) = conn.prepare(
            "SELECT account_id, count(*), sum(CASE WHEN is_dir=1 THEN 1 ELSE 0 END) FROM items GROUP BY account_id",
        ) else {
            return out;
        };
        if let Ok(rows) = stmt.query_map([], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, i64>(1)?,
                r.get::<_, i64>(2)?,
            ))
        }) {
            for (account_id, items, dirs) in rows.flatten() {
                let info = self.sync_info(account_id);
                out.push(json!({
                    "account_id": account_id,
                    "items": items,
                    "dirs": dirs,
                    "building": info.building,
                    "scanned": info.scanned,
                    "total": info.total,
                    "started_at": info.started_at,
                    "finished_at": info.finished_at,
                    "error": info.error,
                }));
            }
        }
        out
    }

    pub fn sync_info(&self, account_id: i64) -> SyncInfo {
        self.sync.read().get(&account_id).cloned().unwrap_or_default()
    }

    pub fn set_sync_info(&self, account_id: i64, info: SyncInfo) {
        self.sync.write().insert(account_id, info);
    }

    pub fn update_sync_progress(&self, account_id: i64, scanned: usize, total: usize) {
        let mut map = self.sync.write();
        let entry = map.entry(account_id).or_default();
        entry.scanned = scanned;
        entry.total = total;
    }

    fn upsert_row(
        tx: &rusqlite::Transaction<'_>,
        account_id: i64,
        path: &str,
        name: &str,
        is_dir: bool,
        size: i64,
        file_id: &str,
        parent_path: &str,
        now: i64,
        modified: &str,
    ) -> rusqlite::Result<()> {
        tx.execute(
            "INSERT INTO items(account_id,path,name,name_low,name_norm,is_dir,size,file_id,parent_path,updated_at,modified)
             VALUES(?,?,?,?,?,?,?,?,?,?,?)
             ON CONFLICT(account_id,path) DO UPDATE SET
                name=excluded.name, name_low=excluded.name_low, name_norm=excluded.name_norm,
                is_dir=excluded.is_dir, size=excluded.size,
                file_id=CASE WHEN excluded.file_id<>'' THEN excluded.file_id ELSE items.file_id END,
                parent_path=excluded.parent_path, updated_at=excluded.updated_at,
                modified=CASE WHEN excluded.modified<>'' THEN excluded.modified ELSE items.modified END",
            params![
                account_id,
                path,
                name,
                name.to_lowercase(),
                norm_name(name),
                if is_dir { 1i64 } else { 0i64 },
                size,
                file_id,
                parent_path,
                now,
                modified,
            ],
        )?;
        Ok(())
    }

    /// 用一个目录的完整列表替换该目录下的缓存；列表里消失的子项（含其子树）一并清理。
    pub fn replace_dir(
        &self,
        account_id: i64,
        parent_path: &str,
        parent_id: &str,
        items: &[Value],
    ) -> usize {
        self.replace_dir_with_removed(account_id, parent_path, parent_id, items)
            .0
    }

    /// Same as [`replace_dir`] but also returns paths that disappeared from the
    /// listing so callers can invalidate match-cache records in real time.
    pub fn replace_dir_with_removed(
        &self,
        account_id: i64,
        parent_path: &str,
        parent_id: &str,
        items: &[Value],
    ) -> (usize, Vec<String>) {
        let parent_path = clean_path(parent_path);
        // 非根目录但不知道父目录 id 时绝不写缓存：历史上网盘列表接口按 path 查询失效时
        // 会返回根目录列表，直接写入会把根目录项错写进深层目录并删除原有子树。
        if !parent_path.is_empty() && parent_id.trim().is_empty() {
            return (0, Vec::new());
        }
        let now = now_ts();
        let mut conn = self.conn.lock();
        let Ok(tx) = conn.transaction() else {
            return (0, Vec::new());
        };
        if !parent_path.is_empty() {
            let name = parent_path
                .rsplit('/')
                .next()
                .unwrap_or("")
                .to_string();
            let grand_parent = parent_path
                .rsplit_once('/')
                .map(|(p, _)| p.to_string())
                .unwrap_or_default();
            let _ = Self::upsert_row(
                &tx,
                account_id,
                &parent_path,
                &name,
                true,
                0,
                parent_id,
                &grand_parent,
                now,
                "",
            );
        }
        let old_paths: Vec<String> = {
            let mut stmt = match tx.prepare(
                "SELECT path FROM items WHERE account_id=? AND parent_path=?",
            ) {
                Ok(s) => s,
                Err(_) => return (0, Vec::new()),
            };
            let rows = stmt
                .query_map(params![account_id, parent_path], |r| r.get::<_, String>(0))
                .map(|iter| iter.flatten().collect::<Vec<_>>())
                .unwrap_or_default();
            rows
        };
        let mut keep: HashSet<String> = HashSet::new();
        let mut added = 0usize;
        for it in items {
            let name = json_str(it, "name");
            if name.is_empty() {
                continue;
            }
            let path = if parent_path.is_empty() {
                name.clone()
            } else {
                format!("{parent_path}/{name}")
            };
            let is_dir = it.get("is_dir").and_then(Value::as_bool).unwrap_or(false);
            let id = json_str(it, "id");
            if keep.insert(path.clone()) {
                added += 1;
            }
            let _ = Self::upsert_row(
                &tx,
                account_id,
                &path,
                &name,
                is_dir,
                json_i64(it, "size"),
                &id,
                &parent_path,
                now,
                &json_str(it, "modified"),
            );
        }
        let mut removed_paths = Vec::new();
        for old in old_paths {
            if keep.contains(&old) {
                continue;
            }
            removed_paths.push(old.clone());
            let _ = Self::delete_exact_and_subtree_tx(&tx, account_id, &old);
        }
        let _ = tx.execute(
            "INSERT INTO dir_sync(account_id,path,dir_id,last_scan,error) VALUES(?,?,?,?, '')
             ON CONFLICT(account_id,path) DO UPDATE SET
                dir_id=CASE WHEN excluded.dir_id<>'' THEN excluded.dir_id ELSE dir_sync.dir_id END,
                last_scan=excluded.last_scan, error=''",
            params![account_id, parent_path, parent_id, now],
        );
        let _ = tx.commit();
        (added, removed_paths)
    }

    pub fn upsert_items(&self, account_id: i64, items: &[Value]) -> usize {
        if items.is_empty() {
            return 0;
        }
        let now = now_ts();
        let mut conn = self.conn.lock();
        let Ok(tx) = conn.transaction() else {
            return 0;
        };
        let mut added = 0usize;
        for it in items {
            let path = clean_path(&json_str(it, "path"));
            let name = json_str(it, "name");
            if path.is_empty() || name.is_empty() {
                continue;
            }
            let parent_path = path
                .rsplit_once('/')
                .map(|(p, _)| p.to_string())
                .unwrap_or_default();
            let is_dir = it.get("is_dir").and_then(Value::as_bool).unwrap_or(false);
            if Self::upsert_row(
                &tx,
                account_id,
                &path,
                &name,
                is_dir,
                json_i64(it, "size"),
                &json_str(it, "id"),
                &parent_path,
                now,
                &json_str(it, "modified"),
            )
            .is_ok()
            {
                added += 1;
            }
        }
        let _ = tx.commit();
        added
    }

    fn delete_exact_and_subtree_tx(
        tx: &rusqlite::Transaction<'_>,
        account_id: i64,
        path: &str,
    ) -> usize {
        let (subtree_start, subtree_end) = subtree_bounds(path);
        let mut removed = 0usize;
        if let Ok(n) = tx.execute(
            "DELETE FROM items WHERE account_id=? AND path=?",
            params![account_id, path],
        ) {
            removed += n;
        }
        if let Ok(n) = tx.execute(
            "DELETE FROM items WHERE account_id=? AND path>=? AND path<?",
            params![account_id, subtree_start, subtree_end],
        ) {
            removed += n;
        }
        let _ = tx.execute(
            "DELETE FROM dir_sync WHERE account_id=? AND path=?",
            params![account_id, path],
        );
        let _ = tx.execute(
            "DELETE FROM dir_sync WHERE account_id=? AND path>=? AND path<?",
            params![account_id, subtree_start, subtree_end],
        );
        removed
    }

    pub fn remove_paths(&self, account_id: i64, paths: &HashSet<String>) -> usize {
        if paths.is_empty() {
            return 0;
        }
        let mut conn = self.conn.lock();
        let Ok(tx) = conn.transaction() else {
            return 0;
        };
        let mut removed = 0usize;
        for path in compact_subtree_paths(paths) {
            removed += Self::delete_exact_and_subtree_tx(&tx, account_id, &path);
        }
        let _ = tx.commit();
        removed
    }

    pub fn remove_file_ids(&self, account_id: i64, file_ids: &[String]) -> usize {
        if file_ids.is_empty() {
            return 0;
        }
        let paths: Vec<String> = {
            let conn = self.conn.lock();
            let mut out = Vec::new();
            let Ok(mut stmt) =
                conn.prepare("SELECT path FROM items WHERE account_id=? AND file_id=?")
            else {
                return 0;
            };
            for id in file_ids {
                if id.trim().is_empty() {
                    continue;
                }
                if let Ok(rows) = stmt.query_map(params![account_id, id], |r| r.get::<_, String>(0))
                {
                    out.extend(rows.flatten());
                }
            }
            out
        };
        let set: HashSet<String> = paths.into_iter().collect();
        self.remove_paths(account_id, &set)
    }

    pub fn paths_by_file_ids(&self, account_id: i64, file_ids: &[String]) -> Vec<String> {
        if file_ids.is_empty() {
            return Vec::new();
        }
        let conn = self.conn.lock();
        let mut out = Vec::new();
        let Ok(mut stmt) = conn.prepare("SELECT path FROM items WHERE account_id=? AND file_id=?")
        else {
            return out;
        };
        for id in file_ids {
            if id.trim().is_empty() {
                continue;
            }
            if let Ok(rows) = stmt.query_map(params![account_id, id], |r| r.get::<_, String>(0)) {
                out.extend(rows.flatten());
            }
        }
        out
    }

    pub fn rename_file_id(&self, account_id: i64, file_id: &str, new_name: &str) -> bool {
        let new_name = new_name.trim();
        if file_id.is_empty() || new_name.is_empty() {
            return false;
        }
        let Some(old_path) = self.paths_by_file_ids(account_id, &[file_id.to_string()]).into_iter().next()
        else {
            return false;
        };
        let parent = old_path
            .rsplit_once('/')
            .map(|(p, _)| p.to_string())
            .unwrap_or_default();
        let new_path = if parent.is_empty() {
            new_name.to_string()
        } else {
            format!("{parent}/{new_name}")
        };
        let now = now_ts();
        let mut conn = self.conn.lock();
        let Ok(tx) = conn.transaction() else {
            return false;
        };
        let is_dir: bool = tx
            .query_row(
                "SELECT is_dir FROM items WHERE account_id=? AND path=?",
                params![account_id, old_path],
                |r| r.get::<_, i64>(0),
            )
            .map(|v| v != 0)
            .unwrap_or(false);
        let size: i64 = tx
            .query_row(
                "SELECT size FROM items WHERE account_id=? AND path=?",
                params![account_id, old_path],
                |r| r.get::<_, i64>(0),
            )
            .unwrap_or(0);
        let _ = Self::upsert_row(
            &tx,
            account_id,
            &new_path,
            new_name,
            is_dir,
            size,
            file_id,
            &parent,
            now,
            "",
        );
        if is_dir {
            let old_prefix = format!("{old_path}/");
            let new_prefix = format!("{new_path}/");
            let subtree_end = format!("{old_path}0");
            let rows: Vec<(String, String, i64, String, bool)> = {
                let mut stmt = match tx.prepare(
                    "SELECT path,name,size,file_id,is_dir FROM items
                     WHERE account_id=? AND path>=? AND path<?",
                ) {
                    Ok(s) => s,
                    Err(_) => return false,
                };
                stmt.query_map(params![account_id, old_prefix, subtree_end], |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, i64>(2)?,
                        r.get::<_, String>(3)?,
                        r.get::<_, i64>(4)? != 0,
                    ))
                })
                .map(|it| it.flatten().collect())
                .unwrap_or_default()
            };
            for (p, n, sz, fid, child_is_dir) in rows {
                let np = p.replacen(&old_prefix, &new_prefix, 1);
                let np_parent = np
                    .rsplit_once('/')
                    .map(|(x, _)| x.to_string())
                    .unwrap_or_default();
                let _ = Self::upsert_row(
                    &tx,
                    account_id,
                    &np,
                    &n,
                    child_is_dir,
                    sz,
                    &fid,
                    &np_parent,
                    now,
                    "",
                );
            }
            let _ = tx.execute(
                "UPDATE dir_sync SET path = ? || substr(path, length(?) + 1)
                 WHERE account_id=? AND path>=? AND path<?",
                params![
                    new_path,
                    old_path,
                    account_id,
                    old_prefix,
                    subtree_end
                ],
            );
            let _ = tx.execute(
                "DELETE FROM items WHERE account_id=? AND path>=? AND path<?",
                params![account_id, old_prefix, subtree_end],
            );
        }
        let _ = tx.execute(
            "DELETE FROM items WHERE account_id=? AND path=?",
            params![account_id, old_path],
        );
        let _ = tx.commit();
        true
    }

    pub fn invalidate_dir(&self, account_id: i64, path: &str) {
        let path = clean_path(path);
        let conn = self.conn.lock();
        let _ = conn.execute(
            "UPDATE dir_sync SET last_scan=0 WHERE account_id=? AND path=?",
            params![account_id, path],
        );
    }

    pub fn invalidate_dir_by_file_id(&self, account_id: i64, file_id: &str) {
        if file_id.is_empty() || file_id == "0" {
            self.invalidate_dir(account_id, "");
            return;
        }
        if let Some(path) = self
            .paths_by_file_ids(account_id, &[file_id.to_string()])
            .into_iter()
            .next()
        {
            self.invalidate_dir(account_id, &path);
        }
    }

    pub fn note_dir_error(&self, account_id: i64, path: &str, error: &str) {
        let path = clean_path(path);
        let conn = self.conn.lock();
        let _ = conn.execute(
            "INSERT INTO dir_sync(account_id,path,last_scan,error) VALUES(?,?,?,?)
             ON CONFLICT(account_id,path) DO UPDATE SET last_scan=excluded.last_scan, error=excluded.error",
            params![account_id, path, now_ts(), error.chars().take(300).collect::<String>()],
        );
    }

    /// 需要刷新/首次扫描的目录，按层级从浅到深返回 (path, dir_id)。
    pub fn pending_dirs(
        &self,
        account_id: i64,
        stale_before: i64,
        limit: usize,
    ) -> Vec<(String, String)> {
        let conn = self.conn.lock();
        let Ok(mut stmt) = conn.prepare(
            "SELECT i.path, COALESCE(NULLIF(d.dir_id,''), i.file_id)
             FROM items i
             LEFT JOIN dir_sync d ON d.account_id=i.account_id AND d.path=i.path
             WHERE i.account_id=? AND i.is_dir=1 AND i.path<>''
               AND COALESCE(d.last_scan,0) < ?
               AND COALESCE(NULLIF(d.dir_id,''), i.file_id) <> ''
             ORDER BY (length(i.path) - length(replace(i.path,'/',''))) ASC, COALESCE(d.last_scan,0) ASC
             LIMIT ?",
        ) else {
            return Vec::new();
        };
        stmt.query_map(params![account_id, stale_before, limit as i64], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
        })
        .map(|it| it.flatten().collect())
        .unwrap_or_default()
    }

    pub fn root_last_scan(&self, account_id: i64) -> i64 {
        let conn = self.conn.lock();
        conn.query_row(
            "SELECT last_scan FROM dir_sync WHERE account_id=? AND path=''",
            params![account_id],
            |r| r.get::<_, i64>(0),
        )
        .unwrap_or(0)
    }

    /// 返回目录缓存（首次打开/后台同步写入的 items），用于让再次进入目录立即返回。
    pub fn children(&self, account_id: i64, parent_path: &str) -> Option<(Vec<Value>, i64)> {
        let parent_path = clean_path(parent_path);
        let conn = self.conn.lock();
        let last_scan: i64 = conn
            .query_row(
                "SELECT last_scan FROM dir_sync WHERE account_id=? AND path=?",
                params![account_id, parent_path],
                |r| r.get(0),
            )
            .unwrap_or(0);
        if last_scan <= 0 {
            return None;
        }
        let mut stmt = conn
            .prepare(
                "SELECT name, is_dir, size, file_id, modified FROM items
                 WHERE account_id=? AND parent_path=?
                 ORDER BY is_dir DESC, name_low ASC",
            )
            .ok()?;
        let rows = stmt
            .query_map(params![account_id, parent_path], |r| {
                let name: String = r.get(0)?;
                let is_dir: i64 = r.get(1)?;
                let size: i64 = r.get(2)?;
                let id: String = r.get(3)?;
                let modified: String = r.get(4)?;
                Ok(json!({
                    "id": id,
                    "name": name,
                    "is_dir": is_dir != 0,
                    "size": size,
                    "modified": modified,
                }))
            })
            .ok()?;
        Some((rows.flatten().collect(), last_scan))
    }

    /// 读取目录下已缓存的子项（不要求该目录有 dir_sync 记录）。
    /// 仅用于非根目录的“降级返回”，空路径（根目录）返回空，避免把根目录项错配到深层路径。
    pub fn children_any(&self, account_id: i64, parent_path: &str) -> Vec<Value> {
        let parent_path = clean_path(parent_path);
        if parent_path.is_empty() {
            return Vec::new();
        }
        let conn = self.conn.lock();
        let Ok(mut stmt) = conn.prepare(
            "SELECT name, is_dir, size, file_id, modified FROM items
             WHERE account_id=? AND parent_path=?
             ORDER BY is_dir DESC, name_low ASC",
        ) else {
            return Vec::new();
        };
        let rows = stmt.query_map(params![account_id, parent_path], |r| {
            let name: String = r.get(0)?;
            let is_dir: i64 = r.get(1)?;
            let size: i64 = r.get(2)?;
            let id: String = r.get(3)?;
            let modified: String = r.get(4)?;
            Ok(json!({
                "id": id,
                "name": name,
                "is_dir": is_dir != 0,
                "size": size,
                "modified": modified,
            }))
        });
        match rows {
            Ok(it) => it.flatten().collect(),
            Err(_) => Vec::new(),
        }
    }

    /// 已知路径 → 目录/文件 id（只返回非空 id）。
    pub fn id_for_path(&self, account_id: i64, path: &str) -> Option<String> {
        let path = clean_path(path);
        if path.is_empty() {
            return None;
        }
        let conn = self.conn.lock();
        conn.query_row(
            "SELECT file_id FROM items WHERE account_id=? AND path=? AND COALESCE(file_id,'')<>'' LIMIT 1",
            params![account_id, path],
            |r| r.get::<_, String>(0),
        )
        .ok()
    }

    /// 修复被“根目录列表错写到深层路径”污染的缓存：
    /// 1) 非根目录但 id 为空的目录项；2) 与根目录子项同 id 的深层项（根目录列表的副本）；
    /// 3) dir_sync 中非根目录但 dir_id 为空的记录。
    /// 命中路径整棵子树删除，并把其父目录标记为待重新扫描。返回清理的污染路径数。
    pub fn repair_corrupt_dirs(&self) -> usize {
        let mut conn = self.conn.lock();
        let Ok(tx) = conn.transaction() else {
            return 0;
        };
        let mut corrupt: Vec<(i64, String)> = Vec::new();
        let mut seen: HashSet<(i64, String)> = HashSet::new();
        let mut add = |a: i64, p: String| {
            let p = clean_path(&p);
            if !p.is_empty() && seen.insert((a, p.clone())) {
                corrupt.push((a, p));
            }
        };
        if let Ok(mut stmt) = tx.prepare(
            "SELECT account_id, path FROM items
             WHERE is_dir=1 AND path<>'' AND COALESCE(file_id,'')=''",
        ) {
            if let Ok(rows) = stmt.query_map([], |r| {
                Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?))
            }) {
                for (a, p) in rows.flatten() {
                    add(a, p);
                }
            }
        }
        if let Ok(mut stmt) = tx.prepare(
            "SELECT c.account_id, c.path FROM items c
             JOIN items r ON r.account_id=c.account_id AND r.parent_path=''
              AND r.file_id<>'' AND r.file_id=c.file_id
             WHERE c.parent_path<>''",
        ) {
            if let Ok(rows) = stmt.query_map([], |r| {
                Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?))
            }) {
                for (a, p) in rows.flatten() {
                    add(a, p);
                }
            }
        }
        if let Ok(mut stmt) = tx.prepare(
            "SELECT account_id, path FROM dir_sync WHERE path<>'' AND COALESCE(dir_id,'')=''",
        ) {
            if let Ok(rows) = stmt.query_map([], |r| {
                Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?))
            }) {
                for (a, p) in rows.flatten() {
                    add(a, p);
                }
            }
        }
        if corrupt.is_empty() {
            return 0;
        }
        // 先删最深层，避免同一子树重复删除；父目录最后重置 last_scan。
        corrupt.sort_by_key(|(_, p)| std::cmp::Reverse(p.matches('/').count()));
        let mut reset_parents: HashSet<(i64, String)> = HashSet::new();
        for (a, p) in &corrupt {
            let _ = tx.execute(
                "DELETE FROM items WHERE account_id=? AND (path=? OR substr(path,1,length(?)+1)=?||'/')",
                params![a, p, p, p],
            );
            let _ = tx.execute(
                "DELETE FROM dir_sync WHERE account_id=? AND (path=? OR substr(path,1,length(?)+1)=?||'/')",
                params![a, p, p, p],
            );
            let parent = p.rsplit_once('/').map(|(x, _)| x.to_string()).unwrap_or_default();
            reset_parents.insert((*a, parent));
        }
        for (a, parent) in reset_parents {
            let _ = tx.execute(
                "UPDATE dir_sync SET last_scan=0 WHERE account_id=? AND path=?",
                params![a, parent],
            );
        }
        let n = corrupt.len();
        let _ = tx.commit();
        n
    }

    pub fn path_for_file_id(&self, account_id: i64, file_id: &str) -> Option<String> {
        self.paths_by_file_ids(account_id, &[file_id.to_string()])
            .into_iter()
            .next()
    }

    /// account_id: >0 = 指定多平台账号；-1 = 115 原生缓存（内部键 0）；0 = 所有账号。
    pub fn search(&self, keyword: &str, limit: usize, account_id: i64) -> Vec<Value> {
        let account_id = match account_id {
            id if id > 0 => Some(id),
            -1 => Some(0),
            _ => None,
        };
        let kw_low = keyword.trim().to_lowercase();
        let kw_norm = norm_name(keyword);
        if kw_low.is_empty() && kw_norm.is_empty() {
            return Vec::new();
        }
        let low_pat = if kw_low.is_empty() {
            "\u{0}".to_string()
        } else {
            format!("%{}%", escape_like(&kw_low))
        };
        let norm_pat = if kw_norm.is_empty() {
            "\u{0}".to_string()
        } else {
            format!("%{}%", escape_like(&kw_norm))
        };
        let exact = kw_low.clone();
        let prefix = format!("{}%", escape_like(&kw_low));
        let limit = limit.clamp(1, 2000) as i64;
        let conn = self.conn.lock();
        let mut out = Vec::new();
        let sql = if account_id.is_some() {
            "SELECT account_id,path,name,is_dir,size,file_id FROM items
             WHERE account_id=? AND (name_low LIKE ? ESCAPE '\\' OR name_norm LIKE ? ESCAPE '\\')
             ORDER BY CASE WHEN name_low=? THEN 0 WHEN name_low LIKE ? ESCAPE '\\' THEN 1 ELSE 2 END,
                      length(path) ASC
             LIMIT ?"
        } else {
            "SELECT account_id,path,name,is_dir,size,file_id FROM items
             WHERE name_low LIKE ? ESCAPE '\\' OR name_norm LIKE ? ESCAPE '\\'
             ORDER BY CASE WHEN name_low=? THEN 0 WHEN name_low LIKE ? ESCAPE '\\' THEN 1 ELSE 2 END,
                      length(path) ASC
             LIMIT ?"
        };
        let map_row = |row: &rusqlite::Row<'_>| -> rusqlite::Result<Value> {
            Ok(json!({
                "account_id": row.get::<_, i64>(0)?,
                "path": row.get::<_, String>(1)?,
                "name": row.get::<_, String>(2)?,
                "is_dir": row.get::<_, i64>(3)? != 0,
                "size": row.get::<_, i64>(4)?,
                "id": row.get::<_, String>(5)?,
            }))
        };
        if let Some(aid) = account_id {
            if let Ok(mut stmt) = conn.prepare(sql) {
                if let Ok(rows) = stmt.query_map(
                    params![aid, low_pat, norm_pat, exact, prefix, limit],
                    map_row,
                ) {
                    out.extend(rows.flatten());
                }
            }
        } else if let Ok(mut stmt) = conn.prepare(sql) {
            if let Ok(rows) =
                stmt.query_map(params![low_pat, norm_pat, exact, prefix, limit], map_row)
            {
                out.extend(rows.flatten());
            }
        }
        if out.is_empty() && has_cjk(keyword) {
            let qp = pinyin_key(keyword);
            if !qp.is_empty() {
                drop(conn);
                for d in self.all_dirs() {
                    let name = json_str(&d, "name");
                    if name.is_empty() {
                        continue;
                    }
                    let hp = pinyin_key(&name);
                    if hp.is_empty() || !hp.contains(&qp) {
                        continue;
                    }
                    if let Some(aid) = account_id {
                        if json_i64(&d, "account_id") != aid {
                            continue;
                        }
                    }
                    out.push(d);
                    if out.len() >= limit as usize {
                        break;
                    }
                }
            }
        }
        out
    }

    /// 只搜文件夹（is_dir=1），保证文件夹结果不会被同名文件挤出 limit。
    pub fn search_dirs(&self, keyword: &str, limit: usize, account_id: i64) -> Vec<Value> {
        let account_id = match account_id {
            id if id > 0 => Some(id),
            -1 => Some(0),
            _ => None,
        };
        let kw_low = keyword.trim().to_lowercase();
        let kw_norm = norm_name(keyword);
        if kw_low.is_empty() && kw_norm.is_empty() {
            return Vec::new();
        }
        let low_pat = format!("%{}%", escape_like(&kw_low));
        let norm_pat = if kw_norm.is_empty() {
            format!("%{}%", escape_like(&kw_low))
        } else {
            format!("%{}%", escape_like(&kw_norm))
        };
        let exact = kw_low.clone();
        let prefix = format!("{}%", escape_like(&kw_low));
        let limit = limit.clamp(1, 2000) as i64;
        let conn = self.conn.lock();
        let mut out = Vec::new();
        let map_row = |row: &rusqlite::Row<'_>| -> rusqlite::Result<Value> {
            Ok(json!({
                "account_id": row.get::<_, i64>(0)?,
                "path": row.get::<_, String>(1)?,
                "name": row.get::<_, String>(2)?,
                "is_dir": true,
                "size": row.get::<_, i64>(4)?,
                "id": row.get::<_, String>(5)?,
            }))
        };
        if let Some(aid) = account_id {
            let sql = "SELECT account_id,path,name,is_dir,size,file_id FROM items
             WHERE account_id=? AND is_dir=1 AND (name_low LIKE ? ESCAPE '\\' OR name_norm LIKE ? ESCAPE '\\')
             ORDER BY CASE WHEN name_low=? THEN 0 WHEN name_low LIKE ? ESCAPE '\\' THEN 1 ELSE 2 END,
                      length(path) ASC
             LIMIT ?";
            if let Ok(mut stmt) = conn.prepare(sql) {
                if let Ok(rows) = stmt.query_map(
                    params![aid, low_pat, norm_pat, exact, prefix, limit],
                    map_row,
                ) {
                    out.extend(rows.flatten());
                }
            }
        } else {
            let sql = "SELECT account_id,path,name,is_dir,size,file_id FROM items
             WHERE is_dir=1 AND (name_low LIKE ? ESCAPE '\\' OR name_norm LIKE ? ESCAPE '\\')
             ORDER BY CASE WHEN name_low=? THEN 0 WHEN name_low LIKE ? ESCAPE '\\' THEN 1 ELSE 2 END,
                      length(path) ASC
             LIMIT ?";
            if let Ok(mut stmt) = conn.prepare(sql) {
                if let Ok(rows) = stmt.query_map(
                    params![low_pat, norm_pat, exact, prefix, limit],
                    map_row,
                ) {
                    out.extend(rows.flatten());
                }
            }
        }
        if out.len() < limit as usize && has_cjk(keyword) {
            let qp = pinyin_key(keyword);
            if !qp.is_empty() {
                drop(conn);
                for d in self.all_dirs() {
                    let name = json_str(&d, "name");
                    if name.is_empty() {
                        continue;
                    }
                    let hp = pinyin_key(&name);
                    if hp.is_empty() || !hp.contains(&qp) {
                        continue;
                    }
                    if let Some(aid) = account_id {
                        if json_i64(&d, "account_id") != aid {
                            continue;
                        }
                    }
                    let dup = out.iter().any(|x| {
                        json_i64(x, "account_id") == json_i64(&d, "account_id")
                            && json_str(x, "path") == json_str(&d, "path")
                    });
                    if dup {
                        continue;
                    }
                    let mut row = d;
                    row["is_dir"] = json!(true);
                    row["size"] = json!(0);
                    out.push(row);
                    if out.len() >= limit as usize {
                        break;
                    }
                }
            }
        }
        out
    }

    /// 取已缓存目录的 file_id（115 的 cid / LitePan 的 id），让搜索结果里的文件夹可以直接进入。
    pub fn file_id_for_path(&self, account_id: i64, path: &str) -> Option<String> {
        let account_id = match account_id {
            id if id > 0 => id,
            _ => 0,
        };
        let path = clean_path(path);
        if path.is_empty() {
            return None;
        }
        let conn = self.conn.lock();
        conn.query_row(
            "SELECT file_id FROM items WHERE account_id=? AND path=? AND is_dir=1 LIMIT 1",
            params![account_id, path],
            |r| r.get::<_, String>(0),
        )
        .ok()
        .filter(|s| !s.trim().is_empty())
    }

    pub fn all_dirs(&self) -> Vec<Value> {
        let conn = self.conn.lock();
        let mut out = Vec::new();
        let Ok(mut stmt) = conn.prepare(
            "SELECT account_id,path,name,file_id FROM items WHERE is_dir=1 AND path<>'' ORDER BY account_id, path",
        ) else {
            return out;
        };
        if let Ok(rows) = stmt.query_map([], |r| {
            Ok(json!({
                "account_id": r.get::<_, i64>(0)?,
                "id": r.get::<_, String>(3)?,
                "name": r.get::<_, String>(2)?,
                "path": r.get::<_, String>(1)?,
            }))
        }) {
            out.extend(rows.flatten());
        }
        out
    }

    pub fn dirs(
        &self,
        account_id: i64,
        roots: &[String],
        depth: usize,
        limit: usize,
    ) -> Vec<Value> {
        let norm_roots: Vec<String> = roots
            .iter()
            .map(|r| clean_path(r))
            .filter(|r| !r.is_empty())
            .collect();
        let dirs = self.all_dirs();
        let mut seen = HashSet::new();
        let mut out = Vec::new();
        for it in dirs {
            if json_i64(&it, "account_id") != account_id {
                continue;
            }
            let p = json_str(&it, "path");
            if p.is_empty() || !seen.insert(p.clone()) {
                continue;
            }
            let mut rel = p.as_str();
            if !norm_roots.is_empty() {
                let mut matched = false;
                for r in &norm_roots {
                    if p == *r || p.starts_with(&format!("{r}/")) {
                        rel = p[r.len()..].trim_matches('/');
                        matched = true;
                        break;
                    }
                }
                if !matched {
                    continue;
                }
            }
            let level = rel.split('/').filter(|s| !s.is_empty()).count();
            if level > depth.max(1) {
                continue;
            }
            out.push(json!({"path": p, "name": json_str(&it, "name"), "id": json_str(&it, "id")}));
            if out.len() >= limit.max(1) {
                break;
            }
        }
        out
    }

    /// 返回指定文件夹下的若干文件路径/文件名，用于缓存长期校验时提取番号。
    pub fn sample_file_under(
        &self,
        account_id: i64,
        folder_path: &str,
        limit: usize,
    ) -> Vec<(String, String)> {
        let folder = clean_path(folder_path);
        let mut out = Vec::new();
        if folder.is_empty() {
            return out;
        }
        let pat = format!("{}/%", escape_like(&folder));
        let conn = self.conn.lock();
        let Ok(mut stmt) = conn.prepare(
            "SELECT path,name FROM items
             WHERE account_id=? AND is_dir=0 AND path LIKE ? ESCAPE '\\'
             ORDER BY length(path) ASC LIMIT ?",
        ) else {
            return out;
        };
        let limit = limit.clamp(1, 200) as i64;
        if let Ok(rows) = stmt.query_map(params![account_id, pat, limit], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
        }) {
            out.extend(rows.flatten());
        }
        out
    }

    pub fn exists_dir(&self, account_id: i64, path: &str) -> bool {
        let path = clean_path(path);
        if path.is_empty() {
            return true;
        }
        let conn = self.conn.lock();
        conn.query_row(
            "SELECT 1 FROM items WHERE account_id=? AND path=? AND is_dir=1 LIMIT 1",
            params![account_id, path],
            |_| Ok(()),
        )
        .is_ok()
    }

    // ---- compatibility helpers used by existing call sites ----

    pub fn ensure_known(&self) {}

    pub fn ensure(&self, account_id: i64, _roots: &[String]) -> Value {
        let info = self.sync_info(account_id);
        json!({
            "items": self.count_account(account_id),
            "building": info.building,
            "scanned": info.scanned,
            "age": if info.finished_at > 0 {
                chrono::Utc::now().timestamp() - info.finished_at
            } else {
                -1
            },
            "error": info.error,
        })
    }

    pub fn force(&self, account_id: i64, _roots: &[String]) {
        let conn = self.conn.lock();
        let _ = conn.execute(
            "UPDATE dir_sync SET last_scan=0 WHERE account_id=?",
            params![account_id],
        );
    }

    pub fn upsert(&self, account_id: i64, items: &[Value]) -> usize {
        self.upsert_items(account_id, items)
    }

    pub fn all_dirs_cached(&self) -> Vec<Value> {
        self.all_dirs()
    }

    pub fn status(&self) -> Vec<Value> {
        self.summary()
    }

    pub fn signature(&self) -> String {
        format!("{}", self.count_all())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_cache(tag: &str) -> NetCache {
        let dir = std::env::temp_dir().join(format!(
            "ark-netcache-{}-{}-{}",
            tag,
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0)
        ));
        NetCache::new(dir.to_string_lossy().as_ref())
    }

    #[test]
    fn search_dirs_keeps_folders_even_when_files_match_limit() {
        let cache = temp_cache("dirs");
        let rows = vec![
            json!({"id": "f1", "name": "AI-001.mp4", "is_dir": false, "size": 10}),
            json!({"id": "f2", "name": "AI-002.mp4", "is_dir": false, "size": 20}),
            json!({"id": "d1", "name": "AI", "is_dir": true, "size": 0}),
            json!({"id": "d2", "name": "Zpool", "is_dir": true, "size": 0}),
        ];
        cache.replace_dir_with_removed(0, "", "0", &rows);
        let dirs = cache.search_dirs("ai", 1, -1);
        assert_eq!(dirs.len(), 1);
        assert_eq!(json_str(&dirs[0], "name"), "AI");
        assert_eq!(dirs[0].get("is_dir").and_then(Value::as_bool), Some(true));
        assert_eq!(cache.file_id_for_path(-1, "AI").as_deref(), Some("d1"));
        assert_eq!(cache.file_id_for_path(-1, "AI-001.mp4"), None);
        assert_eq!(cache.children(0, "").map(|(items, _)| items.len()), Some(4));
    }
}
