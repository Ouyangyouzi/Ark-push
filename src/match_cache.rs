//! Match cache policy, tiered cache records and the M3U8 per-pool folder snapshot cache.
//!
//! This module is intentionally independent from the cloud-push actor caches
//! (`actor_paths.json` / `bucket_cache.json` / `dir_cache`).  M3U8 snapshots live
//! here, and tier records are namespaced by owner so the two features never read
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

pub const TIER_SHORT: &str = "short";
pub const TIER_MEDIUM: &str = "medium";
pub const TIER_LONG: &str = "long_term";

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
    #[serde(default = "default_base_ttl_minutes")]
    pub base_ttl_minutes: i64,
    #[serde(default = "default_medium_days")]
    pub medium_days: i64,
    #[serde(default = "default_true")]
    pub long_term_enabled: bool,
    #[serde(default = "default_true")]
    pub emby_verify: bool,
    #[serde(default = "default_long_term_recheck_days")]
    pub long_term_recheck_days: i64,
}

fn default_true() -> bool {
    true
}
fn default_base_ttl_minutes() -> i64 {
    60
}
fn default_medium_days() -> i64 {
    5
}
fn default_long_term_recheck_days() -> i64 {
    5
}

impl Default for CachePolicy {
    fn default() -> Self {
        Self {
            enabled: true,
            base_ttl_minutes: default_base_ttl_minutes(),
            medium_days: default_medium_days(),
            long_term_enabled: true,
            emby_verify: true,
            long_term_recheck_days: default_long_term_recheck_days(),
        }
    }
}

impl CachePolicy {
    pub fn from_value(raw: &Value) -> Self {
        let mut p: Self = serde_json::from_value(raw.clone()).unwrap_or_default();
        p.enabled = raw
            .get("enabled")
            .and_then(Value::as_bool)
            .unwrap_or(true);
        p.long_term_enabled = raw
            .get("long_term_enabled")
            .and_then(Value::as_bool)
            .unwrap_or(true);
        p.emby_verify = raw
            .get("emby_verify")
            .and_then(Value::as_bool)
            .unwrap_or(true);
        p.base_ttl_minutes = p.base_ttl_minutes.clamp(1, 43_200);
        p.medium_days = p.medium_days.clamp(1, 365);
        p.long_term_recheck_days = p.long_term_recheck_days.clamp(1, 365);
        p
    }

    pub fn to_value(&self) -> Value {
        json!({
            "enabled": self.enabled,
            "base_ttl_minutes": self.base_ttl_minutes,
            "medium_days": self.medium_days,
            "long_term_enabled": self.long_term_enabled,
            "emby_verify": self.emby_verify,
            "long_term_recheck_days": self.long_term_recheck_days,
        })
    }

    pub fn normalize(&mut self) {
        self.base_ttl_minutes = self.base_ttl_minutes.clamp(1, 43_200);
        self.medium_days = self.medium_days.clamp(1, 365);
        self.long_term_recheck_days = self.long_term_recheck_days.clamp(1, 365);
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
    #[serde(default = "default_tier")]
    pub tier: String,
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

fn default_tier() -> String {
    TIER_SHORT.to_string()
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
        let ttl = policy.base_ttl_minutes.max(1) * 60;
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
            tier: TIER_SHORT.to_string(),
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
            "tier": self.tier,
            "tier_label": tier_label(&self.tier),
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

pub fn tier_label(tier: &str) -> &'static str {
    match tier {
        TIER_MEDIUM => "中期缓存",
        TIER_LONG => "长期缓存",
        _ => "短期缓存",
    }
}

pub struct MatchCacheStore {
    path: PathBuf,
    map: RwLock<HashMap<String, CacheRecord>>,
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
                if rec.tier.is_empty() {
                    rec.tier = TIER_SHORT.to_string();
                }
                map.insert(rec.key.clone(), rec);
            }
        }
        Self {
            path,
            map: RwLock::new(map),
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


    pub fn summary(&self, owner: &str) -> Value {
        let now = now_ts();
        let rows: Vec<CacheRecord> = self
            .map
            .read()
            .values()
            .filter(|rec| rec.owner == owner)
            .cloned()
            .collect();
        let mut short = 0usize;
        let mut medium = 0usize;
        let mut long_term = 0usize;
        let mut due = 0usize;
        let mut next_check = 0i64;
        let mut last_checked = 0i64;
        let mut last_record = 0i64;
        for rec in &rows {
            match rec.tier.as_str() {
                TIER_LONG => long_term += 1,
                TIER_MEDIUM => medium += 1,
                _ => short += 1,
            }
            if rec.is_due(now) {
                due += 1;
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
        let recent: Vec<Value> = rows.iter().take(20).map(|r| r.summary_json()).collect();
        json!({
            "total": rows.len(),
            "short": short,
            "medium": medium,
            "long_term": long_term,
            "due": due,
            "next_check_at": next_check,
            "next_check_at_text": format_ts(next_check),
            "last_checked_at": last_checked,
            "last_checked_at_text": format_ts(last_checked),
            "last_record_at": last_record,
            "last_record_at_text": format_ts(last_record),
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
