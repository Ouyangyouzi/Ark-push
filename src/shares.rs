//! Share links for files and folders in storage.
//!
//! Records are persistent (`state/shares.json`).  A share link is invalidated
//! immediately when its record is deleted, when `expires_at` is reached, or
//! when `max_downloads` is used up.

use crate::util::{atomic_write, read_json};
use base64::Engine;
use parking_lot::RwLock;
use rand::RngCore;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::path::{Path, PathBuf};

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
pub struct ShareRecord {
    pub id: String,
    pub token: String,
    /// Provider family: `local`, `native115` or `litepan`.
    #[serde(default)]
    pub provider: String,
    #[serde(default)]
    pub account_id: i64,
    #[serde(default)]
    pub account_name: String,
    /// Provider item id. For local storage this is the relative path.
    pub item_id: String,
    /// Display path from storage root.
    #[serde(default)]
    pub path: String,
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub is_dir: bool,
    #[serde(default)]
    pub size: i64,
    #[serde(default)]
    pub created_at: i64,
    /// Unix timestamp; 0 means never expires (长期生效).
    #[serde(default)]
    pub expires_at: i64,
    #[serde(default)]
    pub access_code: String,
    /// 0 means unlimited downloads.
    #[serde(default)]
    pub max_downloads: i64,
    #[serde(default)]
    pub download_count: i64,
    #[serde(default)]
    pub last_download_at: i64,
}

impl ShareRecord {
    pub fn status_at(&self, now: i64) -> &'static str {
        if self.expires_at > 0 && now >= self.expires_at {
            return "expired";
        }
        if self.max_downloads > 0 && self.download_count >= self.max_downloads {
            return "exhausted";
        }
        "active"
    }

    pub fn status_text(&self, now: i64) -> &'static str {
        match self.status_at(now) {
            "expired" => "已过期",
            "exhausted" => "下载次数已用完",
            _ => "有效",
        }
    }

    pub fn needs_code(&self) -> bool {
        !self.access_code.trim().is_empty()
    }

    pub fn code_matches(&self, code: &str) -> bool {
        if !self.needs_code() {
            return true;
        }
        self.access_code.trim().eq_ignore_ascii_case(code.trim())
    }

    pub fn to_json(&self, now: i64, include_secret: bool) -> Value {
        let status = self.status_at(now);
        let remaining_seconds = if self.expires_at > 0 {
            (self.expires_at - now).max(0)
        } else {
            0
        };
        let remaining_downloads = if self.max_downloads > 0 {
            (self.max_downloads - self.download_count).max(0)
        } else {
            -1
        };
        let mut out = json!({
            "id": self.id,
            "provider": self.provider,
            "account_id": self.account_id,
            "account_name": self.account_name,
            "path": self.path,
            "name": self.name,
            "is_dir": self.is_dir,
            "size": self.size,
            "created_at": self.created_at,
            "created_at_text": format_ts(self.created_at),
            "expires_at": self.expires_at,
            "expires_at_text": format_ts(self.expires_at),
            "forever": self.expires_at <= 0,
            "status": status,
            "status_text": self.status_text(now),
            "remaining_seconds": remaining_seconds,
            "max_downloads": self.max_downloads,
            "download_count": self.download_count,
            "remaining_downloads": remaining_downloads,
            "last_download_at": self.last_download_at,
            "last_download_at_text": format_ts(self.last_download_at),
            "need_code": self.needs_code(),
        });
        if include_secret {
            out["token"] = json!(self.token);
            out["access_code"] = json!(self.access_code);
            out["url_path"] = json!(format!("/share/{}", self.token));
        }
        out
    }
}

pub enum ReserveError {
    Missing,
    Expired,
    Exhausted,
}

fn random_token(bytes: usize) -> String {
    let mut buf = vec![0u8; bytes];
    rand::rngs::OsRng.fill_bytes(&mut buf);
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(buf)
}

pub struct ShareStore {
    path: PathBuf,
    map: RwLock<HashMap<String, ShareRecord>>,
}

impl ShareStore {
    pub fn new(state_dir: &str) -> Self {
        let path = Path::new(state_dir).join("shares.json");
        let raw = read_json(&path).unwrap_or(Value::Null);
        let mut map = HashMap::new();
        if let Some(obj) = raw.get("shares").and_then(Value::as_object) {
            for (k, v) in obj {
                if let Ok(mut rec) = serde_json::from_value::<ShareRecord>(v.clone()) {
                    if rec.id.is_empty() {
                        rec.id = k.clone();
                    }
                    map.insert(rec.id.clone(), rec);
                }
            }
        } else if let Some(arr) = raw.get("shares").and_then(Value::as_array) {
            for v in arr {
                if let Ok(rec) = serde_json::from_value::<ShareRecord>(v.clone()) {
                    map.insert(rec.id.clone(), rec);
                }
            }
        } else if let Some(arr) = raw.as_array() {
            for v in arr {
                if let Ok(rec) = serde_json::from_value::<ShareRecord>(v.clone()) {
                    map.insert(rec.id.clone(), rec);
                }
            }
        }
        Self {
            path,
            map: RwLock::new(map),
        }
    }

    pub fn list(&self) -> Vec<ShareRecord> {
        let mut rows: Vec<ShareRecord> = self.map.read().values().cloned().collect();
        rows.sort_by(|a, b| b.created_at.cmp(&a.created_at).then_with(|| b.id.cmp(&a.id)));
        rows
    }

    pub fn get(&self, id: &str) -> Option<ShareRecord> {
        self.map.read().get(id).cloned()
    }

    pub fn get_by_token(&self, token: &str) -> Option<ShareRecord> {
        self.map.read().values().find(|r| r.token == token).cloned()
    }

    pub fn insert(&self, mut rec: ShareRecord) -> ShareRecord {
        if rec.id.trim().is_empty() {
            rec.id = format!("s_{}", random_token(8));
        }
        if rec.token.trim().is_empty() {
            rec.token = random_token(18);
        }
        if rec.created_at <= 0 {
            rec.created_at = now_ts();
        }
        self.map.write().insert(rec.id.clone(), rec.clone());
        self.save();
        rec
    }

    pub fn delete(&self, id: &str) -> Option<ShareRecord> {
        let removed = self.map.write().remove(id);
        if removed.is_some() {
            self.save();
        }
        removed
    }

    /// 导出全部分享记录（含 token、提取码、有效期、下载次数），供配置备份使用。
    pub fn export_all(&self) -> Vec<Value> {
        self.list()
            .into_iter()
            .filter_map(|rec| serde_json::to_value(rec).ok())
            .collect()
    }

    /// 用备份中的分享记录整体替换当前记录。
    pub fn import_all(&self, rows: &[Value]) -> usize {
        let mut next: HashMap<String, ShareRecord> = HashMap::new();
        for row in rows {
            let Ok(mut rec) = serde_json::from_value::<ShareRecord>(row.clone()) else {
                continue;
            };
            if rec.id.trim().is_empty() {
                rec.id = format!("s_{}", random_token(8));
            }
            if rec.token.trim().is_empty() {
                rec.token = random_token(18);
            }
            if rec.created_at <= 0 {
                rec.created_at = now_ts();
            }
            next.insert(rec.id.clone(), rec);
        }
        let count = next.len();
        *self.map.write() = next;
        self.save();
        count
    }

    /// Reserve one download atomically. On success the record's download_count is
    /// already incremented; if serving the file fails callers can roll it back via
    /// `release_download`.
    pub fn reserve_download(&self, id: &str) -> Result<ShareRecord, ReserveError> {
        let now = now_ts();
        let updated = {
            let mut map = self.map.write();
            let Some(rec) = map.get_mut(id) else {
                return Err(ReserveError::Missing);
            };
            if rec.expires_at > 0 && now >= rec.expires_at {
                return Err(ReserveError::Expired);
            }
            if rec.max_downloads > 0 && rec.download_count >= rec.max_downloads {
                return Err(ReserveError::Exhausted);
            }
            rec.download_count = rec.download_count.saturating_add(1);
            rec.last_download_at = now;
            rec.clone()
        };
        self.save();
        Ok(updated)
    }

    pub fn release_download(&self, id: &str) {
        {
            let mut map = self.map.write();
            if let Some(rec) = map.get_mut(id) {
                if rec.download_count > 0 {
                    rec.download_count -= 1;
                }
            } else {
                return;
            }
        }
        self.save();
    }

    pub fn save(&self) {
        let snapshot = self.map.read().clone();
        let payload = json!({"version": 1, "shares": snapshot});
        if let Ok(raw) = serde_json::to_vec(&payload) {
            let _ = atomic_write(&self.path, &raw, None);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_dir(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "ark_shares_{}_{}_{}",
            tag,
            std::process::id(),
            now_ts()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn share_lifecycle_expiry_limit_code_and_delete() {
        let dir = temp_dir("lifecycle");
        let store = ShareStore::new(dir.to_str().unwrap());
        let rec = store.insert(ShareRecord {
            id: String::new(),
            token: String::new(),
            provider: "local".into(),
            account_id: -2,
            account_name: "本地".into(),
            item_id: "movies/demo.mp4".into(),
            path: "movies/demo.mp4".into(),
            name: "demo.mp4".into(),
            is_dir: false,
            size: 123,
            created_at: 0,
            expires_at: now_ts() + 3600,
            access_code: "Ab12".into(),
            max_downloads: 1,
            download_count: 0,
            last_download_at: 0,
        });
        assert!(!rec.id.is_empty() && !rec.token.is_empty());
        assert!(rec.code_matches("ab12"));
        assert!(!rec.code_matches("wrong"));
        assert_eq!(rec.status_at(now_ts()), "active");

        let reserved = store.reserve_download(&rec.id).ok().unwrap();
        assert_eq!(reserved.download_count, 1);
        assert_eq!(reserved.status_at(now_ts()), "exhausted");
        assert!(matches!(
            store.reserve_download(&rec.id),
            Err(ReserveError::Exhausted)
        ));

        store.release_download(&rec.id);
        assert_eq!(store.get(&rec.id).unwrap().download_count, 0);

        let mut expired = rec.clone();
        expired.id = "expired".into();
        expired.token = "tok-expired".into();
        expired.max_downloads = 0;
        expired.expires_at = now_ts() - 10;
        store.insert(expired);
        assert_eq!(store.get("expired").unwrap().status_at(now_ts()), "expired");
        assert!(matches!(
            store.reserve_download("expired"),
            Err(ReserveError::Expired)
        ));

        assert!(store.delete(&rec.id).is_some());
        assert!(store.get_by_token(&rec.token).is_none());
        let reloaded = ShareStore::new(dir.to_str().unwrap());
        assert!(reloaded.get_by_token("tok-expired").is_some());
        let _ = std::fs::remove_dir_all(&dir);
    }
}
