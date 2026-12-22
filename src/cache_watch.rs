//! Persistent deletion event log and watch state for match-cache invalidation.
//!
//! The container records every detected deletion here (backend delete, Emby/STRM
//! removal, cloud listing diff, local filesystem check, 115 native recycle bin)
//! so operators can see what was deleted and how many cache records were cleared.

use crate::util::{atomic_write, read_json};
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::path::{Path, PathBuf};

const MAX_EVENTS: usize = 200;
const MAX_RB_KNOWN: usize = 500;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct DeletionEvent {
    #[serde(default)]
    pub at: i64,
    #[serde(default)]
    pub source: String,
    #[serde(default)]
    pub account_id: i64,
    #[serde(default)]
    pub file_id: String,
    #[serde(default)]
    pub path: String,
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub cleared: usize,
    #[serde(default)]
    pub note: String,
}

impl DeletionEvent {
    pub fn to_json(&self) -> Value {
        json!({
            "at": self.at,
            "at_text": crate::match_cache::format_ts(self.at),
            "source": self.source,
            "account_id": self.account_id,
            "file_id": self.file_id,
            "path": self.path,
            "name": self.name,
            "cleared": self.cleared,
            "note": self.note,
        })
    }
}

pub struct CacheWatchLog {
    log_path: PathBuf,
    state_path: PathBuf,
    events: RwLock<Vec<DeletionEvent>>,
    watch_state: RwLock<WatchState>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct WatchState {
    #[serde(default)]
    rb_initialized: bool,
    #[serde(default)]
    rb_known: HashMap<String, i64>,
    #[serde(default)]
    rb_last_poll_at: i64,
    #[serde(default)]
    rb_last_deleted_at: i64,
}

impl CacheWatchLog {
    pub fn new(state_dir: &str) -> Self {
        let dir = Path::new(state_dir);
        let log_path = dir.join("cache_deletions.json");
        let state_path = dir.join("cache_watch_state.json");
        let events = read_json(&log_path)
            .and_then(|v| v.get("events").cloned())
            .and_then(|v| serde_json::from_value::<Vec<DeletionEvent>>(v).ok())
            .unwrap_or_default();
        let watch_state = read_json(&state_path)
            .and_then(|v| serde_json::from_value::<WatchState>(v).ok())
            .unwrap_or_default();
        Self {
            log_path,
            state_path,
            events: RwLock::new(events),
            watch_state: RwLock::new(watch_state),
        }
    }

    fn save_events(&self) {
        let snapshot: Vec<DeletionEvent> = self.events.read().clone();
        let payload = json!({"version": 1, "events": snapshot});
        if let Ok(raw) = serde_json::to_vec(&payload) {
            let _ = atomic_write(&self.log_path, &raw, None);
        }
    }

    fn save_watch_state(&self) {
        let snapshot = self.watch_state.read().clone();
        if let Ok(raw) = serde_json::to_vec(&snapshot) {
            let _ = atomic_write(&self.state_path, &raw, None);
        }
    }

    pub fn push(&self, mut event: DeletionEvent) -> usize {
        if event.at <= 0 {
            event.at = crate::match_cache::now_ts();
        }
        let cleared = event.cleared;
        {
            let mut events = self.events.write();
            // Deduplicate events emitted by both a backend delete and the
            // recycle-bin watcher for the same item in a short time window.
            let dup = events.iter().take(12).any(|old| {
                event.at - old.at <= 120
                    && old.account_id == event.account_id
                    && old.file_id == event.file_id
                    && old.path == event.path
                    && old.name == event.name
                    && old.source != event.source
                    && (old.cleared > 0 || event.cleared > 0)
            });
            if dup {
                return cleared;
            }
            events.insert(0, event);
            events.truncate(MAX_EVENTS);
        }
        self.save_events();
        cleared
    }

    pub fn recent(&self, limit: usize) -> Vec<Value> {
        self.events
            .read()
            .iter()
            .take(limit.clamp(1, MAX_EVENTS))
            .map(DeletionEvent::to_json)
            .collect()
    }

    pub fn summary(&self) -> Value {
        let events = self.events.read().clone();
        let last = events.first().cloned();
        json!({
            "total": events.len(),
            "last_at": last.as_ref().map(|e| e.at).unwrap_or(0),
            "last_at_text": last.as_ref().map(|e| crate::match_cache::format_ts(e.at)).unwrap_or_default(),
            "last_source": last.as_ref().map(|e| e.source.clone()).unwrap_or_default(),
            "last_name": last.as_ref().map(|e| e.name.clone()).unwrap_or_default(),
            "recent": events.iter().take(20).map(DeletionEvent::to_json).collect::<Vec<_>>(),
        })
    }

    /// Returns (initialized, new items, snapshot to persist).  The caller saves
    /// the updated set after cache invalidation finishes.
    pub fn rb_diff(&self, items: &[(String, String, i64)]) -> (bool, Vec<(String, String, i64)>) {
        let state = self.watch_state.read();
        if !state.rb_initialized {
            return (false, Vec::new());
        }
        let new_items = items
            .iter()
            .filter(|(tid, _, _)| !state.rb_known.contains_key(tid))
            .cloned()
            .collect();
        (true, new_items)
    }

    pub fn rb_mark_seen(&self, items: &[(String, String, i64)], now: i64) {
        let mut state = self.watch_state.write();
        state.rb_initialized = true;
        state.rb_last_poll_at = now;
        let mut max_deleted = state.rb_last_deleted_at;
        for (tid, _, deleted_at) in items {
            state.rb_known.insert(tid.clone(), *deleted_at);
            if *deleted_at > max_deleted {
                max_deleted = *deleted_at;
            }
        }
        if state.rb_known.len() > MAX_RB_KNOWN {
            let mut rows: Vec<(String, i64)> = state
                .rb_known
                .iter()
                .map(|(k, v)| (k.clone(), *v))
                .collect();
            rows.sort_by_key(|(_, at)| std::cmp::Reverse(*at));
            rows.truncate(MAX_RB_KNOWN);
            state.rb_known = rows.into_iter().collect();
        }
        state.rb_last_deleted_at = max_deleted;
        drop(state);
        self.save_watch_state();
    }

    pub fn rb_last_poll_at(&self) -> i64 {
        self.watch_state.read().rb_last_poll_at
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rb_diff_ignores_baseline_then_reports_new_items() {
        let dir = std::env::temp_dir().join(format!(
            "ark-push-watch-{}-{}",
            std::process::id(),
            crate::config::now_secs()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let log = CacheWatchLog::new(dir.to_string_lossy().as_ref());
        let first = vec![("t1".to_string(), "a.mp4".to_string(), 100)];
        let (init, diff) = log.rb_diff(&first);
        assert!(!init);
        assert!(diff.is_empty());
        log.rb_mark_seen(&first, 101);
        let second = vec![
            ("t1".to_string(), "a.mp4".to_string(), 100),
            ("t2".to_string(), "b.mp4".to_string(), 102),
        ];
        let (init, diff) = log.rb_diff(&second);
        assert!(init);
        assert_eq!(diff.len(), 1);
        assert_eq!(diff[0].1, "b.mp4");
        let _ = std::fs::remove_dir_all(&dir);
    }
}
