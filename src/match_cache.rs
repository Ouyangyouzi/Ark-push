//! Match cache policy, cache records and the M3U8 per-pool folder snapshot cache.
//!
//! This module is intentionally independent from the cloud-push actor caches
//! (`actor_paths.json` / `bucket_cache.json` / `dir_cache`).  M3U8 snapshots live
//! here, and cache records are namespaced by owner so the two features never read
//! or clear each other's cache.

use crate::state::StateStore;
use crate::util::{atomic_write, read_json};
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};

pub const M3U8_POLICY_SETTING: &str = "m3u8_cache_policy";
pub const CLOUD_POLICY_SETTING: &str = "cloud_push_cache_policy";

pub const OWNER_M3U8: &str = "m3u8";
pub const OWNER_CLOUD: &str = "cloud_push";

pub const KIND_M3U8_FOLDER: &str = "m3u8_folder";
pub const KIND_CLOUD_ACTOR: &str = "actor_folder";
pub const KIND_CLOUD_CODE: &str = "code_folder";

pub fn now_ts() -> i64 {
    chrono::Utc::now().timestamp()
}

pub fn format_ts(ts: i64) -> String {
    if ts <= 0 {
        return String::new();
    }
    chrono::DateTime::from_timestamp(ts, 0)
        .map(|t| t.with_timezone(&chrono::Local).format("%Y-%m-%d %H:%M:%S").to_string())
        .unwrap_or_default()
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CachePolicy {
    #[serde(default = "default_true")]
    pub enabled: bool,
    /// 单一固定缓存周期（小时）。到期后先走后台普通检索/匹配，匹配不到再用 Emby 校验是否保留。
    #[serde(default = "default_ttl_hours")]
    pub ttl_hours: i64,
    #[serde(default = "default_true")]
    pub emby_verify: bool,
}

fn default_true() -> bool {
    true
}
fn default_ttl_hours() -> i64 {
    24
}

impl Default for CachePolicy {
    fn default() -> Self {
        Self {
            enabled: true,
            ttl_hours: default_ttl_hours(),
            emby_verify: true,
        }
    }
}

impl CachePolicy {
    pub fn from_value(raw: &Value) -> Self {
        let mut p = Self::default();
        if let Some(v) = raw.get("enabled").and_then(Value::as_bool) {
            p.enabled = v;
        }
        if let Some(v) = raw
            .get("ttl_hours")
            .and_then(|v| v.as_i64().or_else(|| v.as_str().and_then(|s| s.trim().parse().ok())))
        {
            p.ttl_hours = v;
        }
        // v0.1.141 的短期/中期/长期字段已废弃：没有 ttl_hours 时统一使用默认 24 小时。
        if let Some(v) = raw.get("emby_verify").and_then(Value::as_bool) {
            p.emby_verify = v;
        }
        p.normalize();
        p
    }

    pub fn to_value(&self) -> Value {
        json!({
            "enabled": self.enabled,
            "ttl_hours": self.ttl_hours,
            "emby_verify": self.emby_verify,
        })
    }

    pub fn normalize(&mut self) {
        self.ttl_hours = self.ttl_hours.clamp(1, 8760);
    }
}

pub fn load_policy(state: &StateStore, setting_key: &str) -> CachePolicy {
    let raw = state.get_setting(setting_key, Value::Null);
    if raw.is_object() {
        CachePolicy::from_value(&raw)
    } else {
        CachePolicy::default()
    }
}

pub fn save_policy(state: &StateStore, setting_key: &str, policy: &CachePolicy) -> Value {
    let mut p = policy.clone();
    p.normalize();
    let value = p.to_value();
    state.set_setting(setting_key, value.clone());
    value
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct CacheTarget {
    pub account_id: i64,
    #[serde(default)]
    pub path: String,
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub parent_id: String,
    #[serde(default)]
    pub account_name: String,
}

impl CacheTarget {
    pub fn norm_path(&self) -> String {
        self.path
            .replace('\\', "/")
            .trim_matches('/')
            .to_string()
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CacheRecord {
    pub owner: String,
    pub kind: String,
    pub key: String,
    pub display: String,
    pub scope_account: i64,
    pub scope_root: String,
    pub lookup: String,
    #[serde(default)]
    pub targets: Vec<CacheTarget>,
    #[serde(default)]
    pub sample_code: String,
    #[serde(default)]
    pub sample_path: String,
    #[serde(default)]
    pub emby_item_id: String,
    #[serde(default)]
    pub emby_path: String,
    #[serde(default)]
    pub created_at: i64,
    #[serde(default)]
    pub updated_at: i64,
    #[serde(default)]
    pub last_checked_at: i64,
    #[serde(default)]
    pub next_check_at: i64,
    #[serde(default)]
    pub checks_ok: u32,
    #[serde(default)]
    pub last_note: String,
}

impl CacheRecord {
    pub fn new(
        owner: &str,
        kind: &str,
        key: String,
        display: String,
        scope_account: i64,
        scope_root: String,
        lookup: String,
        targets: Vec<CacheTarget>,
        sample_code: String,
        sample_path: String,
        policy: &CachePolicy,
    ) -> Self {
        let now = now_ts();
        let ttl = policy.ttl_hours.max(1) * 3600;
        Self {
            owner: owner.to_string(),
            kind: kind.to_string(),
            key,
            display,
            scope_account,
            scope_root,
            lookup,
            targets,
            sample_code,
            sample_path,
            emby_item_id: String::new(),
            emby_path: String::new(),
            created_at: now,
            updated_at: now,
            last_checked_at: 0,
            next_check_at: now + ttl,
            checks_ok: 0,
            last_note: String::new(),
        }
    }

    pub fn is_due(&self, now: i64) -> bool {
        self.next_check_at > 0 && now >= self.next_check_at
    }


    pub fn targets_equal(&self, targets: &[CacheTarget]) -> bool {
        if self.targets.len() != targets.len() {
            return false;
        }
        let mut a: Vec<(i64, String)> = self
            .targets
            .iter()
            .map(|t| (t.account_id, t.norm_path().to_lowercase()))
            .collect();
        let mut b: Vec<(i64, String)> = targets
            .iter()
            .map(|t| (t.account_id, t.norm_path().to_lowercase()))
            .collect();
        a.sort();
        b.sort();
        a == b
    }

    pub fn summary_json(&self) -> Value {
        json!({
            "key": self.key,
            "owner": self.owner,
            "kind": self.kind,
            "display": self.display,
            "targets": self.targets.iter().map(|t| json!({
                "account_id": t.account_id,
                "path": t.path,
                "name": t.name,
            })).collect::<Vec<_>>(),
            "sample_code": self.sample_code,
            "created_at": self.created_at,
            "created_at_text": format_ts(self.created_at),
            "updated_at": self.updated_at,
            "updated_at_text": format_ts(self.updated_at),
            "last_checked_at": self.last_checked_at,
            "last_checked_at_text": format_ts(self.last_checked_at),
            "next_check_at": self.next_check_at,
            "next_check_at_text": format_ts(self.next_check_at),
            "checks_ok": self.checks_ok,
            "emby_item_id": self.emby_item_id,
            "last_note": self.last_note,
        })
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, Default)]
pub struct CacheStats {
    #[serde(default)]
    pub hits: u64,
    #[serde(default)]
    pub misses: u64,
    #[serde(default)]
    pub writes: u64,
    #[serde(default)]
    pub since: i64,
    #[serde(default)]
    pub last_hit_at: i64,
    #[serde(default)]
    pub last_miss_at: i64,
    #[serde(default)]
    pub last_write_at: i64,
}

pub struct MatchCacheStore {
    path: PathBuf,
    stats_path: PathBuf,
    map: RwLock<HashMap<String, CacheRecord>>,
    stats: RwLock<HashMap<String, CacheStats>>,
}

impl MatchCacheStore {
    pub fn new(state_dir: &str) -> Self {
        let path = Path::new(state_dir).join("match_cache_records.json");
        let raw = read_json(&path).unwrap_or(Value::Null);
        let obj = raw
            .get("records")
            .and_then(Value::as_object)
            .cloned()
            .or_else(|| raw.as_object().cloned())
            .unwrap_or_default();
        let mut map = HashMap::new();
        for (k, v) in obj {
            if let Ok(mut rec) = serde_json::from_value::<CacheRecord>(v) {
                if rec.key.is_empty() {
                    rec.key = k;
                }
                map.insert(rec.key.clone(), rec);
            }
        }
        let stats_path = Path::new(state_dir).join("match_cache_stats.json");
        let stats_raw = read_json(&stats_path).unwrap_or(Value::Null);
        let stats_obj = stats_raw
            .get("owners")
            .and_then(Value::as_object)
            .cloned()
            .or_else(|| stats_raw.as_object().cloned())
            .unwrap_or_default();
        let mut stats = HashMap::new();
        for (k, v) in stats_obj {
            if let Ok(st) = serde_json::from_value::<CacheStats>(v) {
                stats.insert(k, st);
            }
        }
        Self {
            path,
            stats_path,
            map: RwLock::new(map),
            stats: RwLock::new(stats),
        }
    }

    pub fn get(&self, key: &str) -> Option<CacheRecord> {
        self.map.read().get(key).cloned()
    }

    pub fn put(&self, mut rec: CacheRecord) -> CacheRecord {
        rec.updated_at = now_ts();
        self.map.write().insert(rec.key.clone(), rec.clone());
        self.save();
        rec
    }

    pub fn remove(&self, key: &str) -> Option<CacheRecord> {
        let removed = self.map.write().remove(key);
        if removed.is_some() {
            self.save();
        }
        removed
    }

    pub fn remove_prefix(&self, prefix: &str) -> usize {
        let mut map = self.map.write();
        let before = map.len();
        map.retain(|k, _| !k.starts_with(prefix));
        let removed = before - map.len();
        if removed > 0 {
            drop(map);
            self.save();
        }
        removed
    }

    pub fn remove_where<F>(&self, pred: F) -> usize
    where
        F: Fn(&CacheRecord) -> bool,
    {
        let mut map = self.map.write();
        let before = map.len();
        map.retain(|_, rec| !pred(rec));
        let removed = before - map.len();
        if removed > 0 {
            drop(map);
            self.save();
        }
        removed
    }

    /// Remove matching records and return them so callers can invalidate
    /// dependent actor/snapshot caches and count what was actually cleared.
    pub fn remove_where_records<F>(&self, pred: F) -> Vec<CacheRecord>
    where
        F: Fn(&CacheRecord) -> bool,
    {
        let mut removed: Vec<CacheRecord> = Vec::new();
        {
            let mut map = self.map.write();
            let keys: Vec<String> = map
                .iter()
                .filter(|(_, rec)| pred(rec))
                .map(|(k, _)| k.clone())
                .collect();
            for key in keys {
                if let Some(rec) = map.remove(&key) {
                    removed.push(rec);
                }
            }
        }
        if !removed.is_empty() {
            self.save();
        }
        removed
    }

    pub fn snapshot(&self) -> Vec<CacheRecord> {
        self.map.read().values().cloned().collect()
    }

    pub fn has_records(&self) -> bool {
        !self.map.read().is_empty()
    }

    pub fn clear_owner(&self, owner: &str) -> usize {
        self.remove_where(|rec| rec.owner == owner)
    }

    pub fn due(&self, owner: &str, now: i64, limit: usize) -> Vec<CacheRecord> {
        let mut rows: Vec<CacheRecord> = self
            .map
            .read()
            .values()
            .filter(|rec| rec.owner == owner && rec.is_due(now))
            .cloned()
            .collect();
        rows.sort_by_key(|rec| rec.next_check_at);
        rows.truncate(limit.max(1));
        rows
    }


    fn bump_stats<F>(&self, owner: &str, f: F)
    where
        F: FnOnce(&mut CacheStats, i64),
    {
        let now = now_ts();
        {
            let mut stats = self.stats.write();
            let entry = stats.entry(owner.to_string()).or_insert_with(|| CacheStats {
                since: now,
                ..Default::default()
            });
            if entry.since <= 0 {
                entry.since = now;
            }
            f(entry, now);
        }
        self.save_stats();
    }

    pub fn record_lookup(&self, owner: &str, hits: u64, misses: u64) {
        if hits == 0 && misses == 0 {
            return;
        }
        self.bump_stats(owner, |st, now| {
            st.hits = st.hits.saturating_add(hits);
            st.misses = st.misses.saturating_add(misses);
            if hits > 0 {
                st.last_hit_at = now;
            }
            if misses > 0 {
                st.last_miss_at = now;
            }
        });
    }

    pub fn record_hit(&self, owner: &str) {
        self.record_lookup(owner, 1, 0);
    }

    pub fn record_miss(&self, owner: &str) {
        self.record_lookup(owner, 0, 1);
    }

    pub fn record_write(&self, owner: &str) {
        self.bump_stats(owner, |st, now| {
            st.writes = st.writes.saturating_add(1);
            st.last_write_at = now;
        });
    }

    pub fn reset_stats(&self, owner: &str) {
        let now = now_ts();
        {
            let mut stats = self.stats.write();
            stats.insert(
                owner.to_string(),
                CacheStats {
                    since: now,
                    ..Default::default()
                },
            );
        }
        self.save_stats();
    }

    pub fn stats_for(&self, owner: &str) -> CacheStats {
        self.stats.read().get(owner).cloned().unwrap_or_default()
    }

    fn save_stats(&self) {
        let snapshot = self.stats.read().clone();
        let payload = json!({"version": 1, "owners": snapshot});
        if let Ok(raw) = serde_json::to_vec(&payload) {
            let _ = atomic_write(&self.stats_path, &raw, None);
        }
    }

    pub fn summary(&self, owner: &str, ttl_hours: i64) -> Value {
        let now = now_ts();
        let ttl_secs = ttl_hours.max(1) * 3600;
        let half = (ttl_secs / 2).max(1);
        let rows: Vec<CacheRecord> = self
            .map
            .read()
            .values()
            .filter(|rec| rec.owner == owner)
            .cloned()
            .collect();
        let mut due = 0usize;
        let mut fresh = 0usize;
        let mut stable = 0usize;
        let mut expiring = 0usize;
        let mut next_check = 0i64;
        let mut last_checked = 0i64;
        let mut last_record = 0i64;
        for rec in &rows {
            if rec.is_due(now) {
                due += 1;
            } else {
                fresh += 1;
                let remaining = rec.next_check_at.saturating_sub(now);
                if remaining > half {
                    stable += 1;
                } else {
                    expiring += 1;
                }
            }
            if rec.next_check_at > 0 && (next_check == 0 || rec.next_check_at < next_check) {
                next_check = rec.next_check_at;
            }
            if rec.last_checked_at > last_checked {
                last_checked = rec.last_checked_at;
            }
            if rec.created_at > last_record {
                last_record = rec.created_at;
            }
        }
        let stats = self.stats_for(owner);
        let lookups = stats.hits.saturating_add(stats.misses);
        let hit_rate = if lookups > 0 {
            ((stats.hits as f64 * 1000.0) / lookups as f64).round() / 10.0
        } else {
            0.0
        };
        let since = if stats.since > 0 { stats.since } else { now };
        let recent: Vec<Value> = rows.iter().take(20).map(|r| r.summary_json()).collect();
        json!({
            "total": rows.len(),
            "fresh": fresh,
            "stable": stable,
            "expiring": expiring,
            "due": due,
            "next_check_at": next_check,
            "next_check_at_text": format_ts(next_check),
            "last_checked_at": last_checked,
            "last_checked_at_text": format_ts(last_checked),
            "last_record_at": last_record,
            "last_record_at_text": format_ts(last_record),
            "metrics": {
                "hits": stats.hits,
                "misses": stats.misses,
                "lookups": lookups,
                "hit_rate": hit_rate,
                "writes": stats.writes,
                "entries": rows.len(),
                "fresh": fresh,
                "stable": stable,
                "expiring": expiring,
                "due": due,
                "ttl_hours": ttl_hours.max(1),
                "since": since,
                "since_text": format_ts(since),
                "last_hit_at": stats.last_hit_at,
                "last_hit_at_text": format_ts(stats.last_hit_at),
                "last_miss_at": stats.last_miss_at,
                "last_miss_at_text": format_ts(stats.last_miss_at),
                "last_write_at": stats.last_write_at,
                "last_write_at_text": format_ts(stats.last_write_at),
            },
            "entries": recent,
        })
    }

    pub fn save(&self) {
        let snapshot: HashMap<String, CacheRecord> = self.map.read().clone();
        let payload = json!({"version": 1, "records": snapshot});
        if let Ok(raw) = serde_json::to_vec(&payload) {
            let _ = atomic_write(&self.path, &raw, None);
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct PoolFolder {
    #[serde(default)]
    pub id: String,
    pub name: String,
    pub path: String,
}

#[derive(Clone, Debug)]
pub struct PoolSnapshot {
    pub folders: Vec<PoolFolder>,
    pub built_at: i64,
    pub expires_at: i64,
    pub negative: HashMap<String, i64>,
    /// 是否因扫描预算（网络文件系统/耗时上限）提前停止，结果可能不完整。
    pub partial: bool,
}

pub type PoolKey = (i64, String);

pub fn norm_pool_root(root: &str) -> String {
    root.replace('\\', "/").trim_matches('/').to_string()
}

pub fn pool_key(account_id: i64, root: &str) -> PoolKey {
    (account_id, norm_pool_root(root))
}

#[derive(Default)]
pub struct M3u8PoolCache {
    map: RwLock<HashMap<PoolKey, PoolSnapshot>>,
}

impl M3u8PoolCache {
    pub fn get_fresh(&self, key: &PoolKey, now: i64) -> Option<PoolSnapshot> {
        let map = self.map.read();
        let snap = map.get(key)?;
        if snap.expires_at > now {
            Some(snap.clone())
        } else {
            None
        }
    }


    pub fn put(&self, key: PoolKey, snap: PoolSnapshot) {
        self.map.write().insert(key, snap);
    }


    pub fn contains_folder(&self, account_id: i64, path: &str) -> bool {
        let want = path.replace('\\', "/").trim_matches('/').to_lowercase();
        if want.is_empty() {
            return false;
        }
        self.map.read().iter().any(|((aid, _), snap)| {
            *aid == account_id
                && snap
                    .folders
                    .iter()
                    .any(|f| f.path.replace('\\', "/").trim_matches('/').to_lowercase() == want)
        })
    }

    pub fn invalidate_account(&self, account_id: i64) -> usize {
        let mut map = self.map.write();
        let before = map.len();
        map.retain(|(aid, _), _| *aid != account_id);
        before - map.len()
    }

    pub fn retain_keys(&self, keep: &HashSet<PoolKey>) -> usize {
        let mut map = self.map.write();
        let before = map.len();
        map.retain(|key, _| keep.contains(key));
        before - map.len()
    }

    pub fn clear(&self) -> usize {
        let mut map = self.map.write();
        let n = map.len();
        map.clear();
        n
    }

    pub fn summary(&self) -> Value {
        let map = self.map.read();
        let now = now_ts();
        let pools = map
            .iter()
            .map(|((aid, root), snap)| {
                json!({
                    "account_id": aid,
                    "root": root,
                    "folders": snap.folders.len(),
                    "built_at": snap.built_at,
                    "expires_at": snap.expires_at,
                    "expired": snap.expires_at <= now,
                })
            })
            .collect::<Vec<_>>();
        json!({
            "total_pools": map.len(),
            "total_folders": map.values().map(|s| s.folders.len()).sum::<usize>(),
            "pools": pools,
        })
    }
}

#[cfg(test)]
mod cache_stats_tests {
    use super::*;

    fn temp_dir(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "ark_match_cache_{}_{}_{}",
            tag,
            std::process::id(),
            now_ts()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn target(path: &str) -> CacheTarget {
        CacheTarget {
            account_id: 1,
            path: path.to_string(),
            name: path.rsplit('/').next().unwrap_or("").to_string(),
            parent_id: String::new(),
            account_name: "test".to_string(),
        }
    }

    #[test]
    fn summary_classifies_long_short_due_and_hit_rate() {
        let dir = temp_dir("summary");
        let store = MatchCacheStore::new(dir.to_str().unwrap());
        let policy = CachePolicy::default();
        let now = now_ts();

        let mut stable = CacheRecord::new(
            OWNER_M3U8,
            KIND_M3U8_FOLDER,
            "stable".into(),
            "a".into(),
            1,
            String::new(),
            "a".into(),
            vec![target("root/a")],
            String::new(),
            String::new(),
            &policy,
        );
        stable.next_check_at = now + 20 * 3600;
        store.put(stable);

        let mut expiring = CacheRecord::new(
            OWNER_M3U8,
            KIND_M3U8_FOLDER,
            "expiring".into(),
            "b".into(),
            1,
            String::new(),
            "b".into(),
            vec![target("root/b")],
            String::new(),
            String::new(),
            &policy,
        );
        expiring.next_check_at = now + 2 * 3600;
        store.put(expiring);

        let mut due = CacheRecord::new(
            OWNER_M3U8,
            KIND_M3U8_FOLDER,
            "due".into(),
            "c".into(),
            1,
            String::new(),
            "c".into(),
            vec![target("root/c")],
            String::new(),
            String::new(),
            &policy,
        );
        due.next_check_at = now - 10;
        store.put(due);

        store.record_lookup(OWNER_M3U8, 7, 3);
        store.record_write(OWNER_M3U8);

        let summary = store.summary(OWNER_M3U8, 24);
        assert_eq!(summary["total"], 3);
        assert_eq!(summary["stable"], 1);
        assert_eq!(summary["expiring"], 1);
        assert_eq!(summary["due"], 1);
        let m = &summary["metrics"];
        assert_eq!(m["hits"], 7);
        assert_eq!(m["misses"], 3);
        assert_eq!(m["lookups"], 10);
        assert_eq!(m["hit_rate"], 70.0);
        assert_eq!(m["writes"], 1);
        assert_eq!(m["entries"], 3);

        store.reset_stats(OWNER_M3U8);
        let after = store.summary(OWNER_M3U8, 24);
        assert_eq!(after["metrics"]["hits"], 0);
        assert_eq!(after["metrics"]["hit_rate"], 0.0);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
