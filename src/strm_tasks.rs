use crate::config::{now_secs, Config};
use crate::litepan::{LitePanError, LitePanPool};
use crate::pan115::{Pan115Error, Pan115Store};
use crate::state::StateStore;
use crate::util::{atomic_write, read_json};
use base64::Engine;
use chrono::{Datelike, Timelike};
use hmac::{Hmac, Mac};
use parking_lot::{Mutex, RwLock};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::Sha256;
use subtle::ConstantTimeEq;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

const DEFAULT_EXTENSIONS: &str = "mp4;mkv;avi;mov;wmv;flv;ts;m2ts;mpg;mpeg;webm;m4v;iso;rmvb;mp3;flac;aac;wav;m4a";
const NATIVE_ACCOUNT_ID: i64 = -1;
const LOCAL_ACCOUNT_ID: i64 = -2;
/// 单个路径段的最大字节数：Linux NAME_MAX 为 255，给 `.strm` / `.iso.strm`
/// 和 `atomic_write` 的 `.tmp<pid>` 临时后缀留出余量。
const MAX_SEGMENT_BYTES: usize = 200;
/// 任务报告里最多保留的错误样本条数，避免大库全量失败时报告膨胀到数 MB。
const MAX_REPORT_ERRORS: usize = 20;

#[derive(Default)]
struct ErrorLog {
    total: usize,
    samples: Vec<String>,
}

impl ErrorLog {
    fn push(&mut self, message: impl Into<String>) {
        self.total += 1;
        if self.samples.len() < MAX_REPORT_ERRORS {
            self.samples.push(message.into());
        }
    }

    fn extend(&mut self, messages: Vec<String>) {
        for message in messages {
            self.push(message);
        }
    }

    fn is_empty(&self) -> bool {
        self.total == 0
    }

    fn first(&self) -> Option<&String> {
        self.samples.first()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StrmTask {
    #[serde(default)]
    pub id: i64,
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub path: String,
    #[serde(default)]
    pub output_folder: String,
    #[serde(default)]
    pub group_dir: String,
    #[serde(default = "default_scan_mode")]
    pub scan_mode: String,
    #[serde(default = "default_api_interval")]
    pub api_interval_ms: u64,
    #[serde(default = "default_schedule_mode")]
    pub schedule_mode: String,
    #[serde(default = "default_schedule_start")]
    pub schedule_start: String,
    #[serde(default = "default_schedule_end")]
    pub schedule_end: String,
    #[serde(default)]
    pub exclude_dir_keywords: String,
    #[serde(default)]
    pub exclude_file_keywords: String,
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default = "default_interval")]
    pub interval_min: u64,
    #[serde(default = "default_true")]
    pub recursive: bool,
    #[serde(default)]
    pub account_id: i64,
    #[serde(default)]
    pub last_run: i64,
    #[serde(default)]
    pub last_status: String,
    #[serde(default)]
    pub last_error: String,
    #[serde(default)]
    pub last_report: Value,
}

fn default_true() -> bool {
    true
}

fn default_interval() -> u64 {
    360
}

fn default_scan_mode() -> String {
    "update".into()
}

fn default_api_interval() -> u64 {
    200
}

fn default_schedule_mode() -> String {
    "manual".into()
}

fn default_schedule_start() -> String {
    "03:00".into()
}

fn default_schedule_end() -> String {
    "03:30".into()
}

fn task_identity(task: &StrmTask) -> (String, String, String, i64) {
    (
        task.name.trim().to_string(),
        task.path.trim_matches('/').to_string(),
        task.output_folder.trim_matches('/').to_string(),
        task.account_id,
    )
}

fn same_task_identity(a: &StrmTask, b: &StrmTask) -> bool {
    task_identity(a) == task_identity(b)
}

fn dedupe_tasks(tasks: &mut Vec<StrmTask>) -> bool {
    let mut seen: HashMap<(String, String, String, i64), usize> = HashMap::new();
    let mut unique: Vec<StrmTask> = Vec::with_capacity(tasks.len());
    let mut changed = false;
    for task in tasks.drain(..) {
        let key = task_identity(&task);
        if let Some(&index) = seen.get(&key) {
            let old = &mut unique[index];
            if task.last_run >= old.last_run {
                old.last_run = task.last_run;
                old.last_status = task.last_status;
                old.last_error = task.last_error;
                old.last_report = task.last_report;
            }
            old.enabled |= task.enabled;
            changed = true;
            continue;
        }
        seen.insert(key, unique.len());
        unique.push(task);
    }
    *tasks = unique;
    changed
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StrmKey {
    #[serde(default)]
    pub id: i64,
    #[serde(default)]
    pub name: String,
    #[serde(default = "default_key_type")]
    pub key_type: String,
    #[serde(default)]
    pub key: String,
    #[serde(default = "default_active_status")]
    pub status: String,
    #[serde(default)]
    pub expires_at: i64,
    #[serde(default)]
    pub created_at: i64,
}

fn default_key_type() -> String {
    "readonly".into()
}

fn default_active_status() -> String {
    "active".into()
}

pub struct StrmService {
    cfg: Config,
    state: Arc<StateStore>,
    pool: Arc<LitePanPool>,
    pan115: Arc<Pan115Store>,
    path: PathBuf,
    keys_path: PathBuf,
    tasks: RwLock<Vec<StrmTask>>,
    keys: RwLock<Vec<StrmKey>>,
    run_lock: Arc<tokio::sync::Mutex<()>>,
    active_tasks: Arc<AtomicUsize>,
    /// Ark-push 自己清理/重写 STRM 时记录的绝对路径（短时有效），
    /// 供删除联动监听器跳过，避免把内部清理误判为媒体服务器删除。
    self_deleted: Mutex<HashMap<String, i64>>,
}

impl StrmService {
    pub fn new(
        cfg: Config,
        state: Arc<StateStore>,
        pool: Arc<LitePanPool>,
        pan115: Arc<Pan115Store>,
    ) -> Self {
        let path = Path::new(&cfg.state_dir).join("strm_tasks.json");
        let keys_path = Path::new(&cfg.state_dir).join("strm_keys.json");
        let mut tasks = read_json(&path)
            .and_then(|v| serde_json::from_value::<Vec<StrmTask>>(v).ok())
            .unwrap_or_default();
        let mut tasks_changed = dedupe_tasks(&mut tasks);
        for task in &mut tasks {
            if matches!(task.last_status.as_str(), "queued" | "running") {
                task.last_status = "error".to_string();
                task.last_error = "上次任务执行被中断".to_string();
                if let Some(report) = task.last_report.as_object_mut() {
                    report.insert("phase".into(), json!("error"));
                    report.insert("pending".into(), json!(0));
                }
                tasks_changed = true;
            }
        }
        let keys = read_json(&keys_path)
            .and_then(|v| serde_json::from_value::<Vec<StrmKey>>(v).ok())
            .unwrap_or_default();
        let service = Self {
            cfg,
            state,
            pool,
            pan115,
            path,
            keys_path,
            tasks: RwLock::new(tasks),
            keys: RwLock::new(keys),
            run_lock: Arc::new(tokio::sync::Mutex::new(())),
            active_tasks: Arc::new(AtomicUsize::new(0)),
            self_deleted: Mutex::new(HashMap::new()),
        };
        if tasks_changed {
            service.save();
        }
        service
    }

    fn save(&self) {
        if let Ok(raw) = serde_json::to_vec(&*self.tasks.read()) {
            let _ = atomic_write(&self.path, &raw, Some(0o600));
        }
    }

    fn save_keys(&self) {
        if let Ok(raw) = serde_json::to_vec(&*self.keys.read()) {
            let _ = atomic_write(&self.keys_path, &raw, Some(0o600));
        }
    }

    /// 记录由 Ark-push 自己删除的 STRM 路径，删除联动监听器会跳过这些路径。
    pub(crate) fn mark_self_deleted(&self, path: &Path) {
        let key = deleted_path_key(path);
        let now = now_secs();
        let mut map = self.self_deleted.lock();
        map.retain(|_, ts| now.saturating_sub(*ts) <= 180);
        map.insert(key, now);
    }

    /// 检查并消费一条“内部删除”标记。返回 true 表示本次删除不应触发网盘同步删除。
    pub(crate) fn take_self_deleted(&self, path: &Path) -> bool {
        let key = deleted_path_key(path);
        let now = now_secs();
        let mut map = self.self_deleted.lock();
        map.retain(|_, ts| now.saturating_sub(*ts) <= 180);
        map.remove(&key).is_some()
    }

    pub fn list(&self) -> Vec<StrmTask> {
        self.tasks.read().clone()
    }

    pub fn get(&self, id: i64) -> Option<StrmTask> {
        self.tasks.read().iter().find(|t| t.id == id).cloned()
    }

    /// 导出 STRM 任务与普通秘钥，供配置备份使用。
    pub fn export_backup(&self) -> Value {
        json!({
            "tasks": *self.tasks.read(),
            "keys": *self.keys.read(),
        })
    }

    /// 从备份恢复 STRM 任务与普通秘钥；系统秘钥仍由设置中的 strm_token 恢复。
    pub fn import_backup(&self, data: &Value) -> (usize, usize) {
        let mut tasks: Vec<StrmTask> = data
            .get("tasks")
            .cloned()
            .and_then(|v| serde_json::from_value::<Vec<StrmTask>>(v).ok())
            .unwrap_or_default();
        dedupe_tasks(&mut tasks);
        for task in &mut tasks {
            if matches!(task.last_status.as_str(), "queued" | "running") {
                task.last_status = "error".into();
                task.last_error = "备份恢复的任务已中断".into();
            }
        }
        let keys: Vec<StrmKey> = data
            .get("keys")
            .cloned()
            .and_then(|v| serde_json::from_value::<Vec<StrmKey>>(v).ok())
            .unwrap_or_default();
        let task_count = tasks.len();
        let key_count = keys.len();
        *self.tasks.write() = tasks;
        *self.keys.write() = keys;
        self.save();
        self.save_keys();
        (task_count, key_count)
    }

    fn set_task_report(&self, id: i64, status: &str, report: Value, save: bool) -> bool {
        let changed = {
            let mut list = self.tasks.write();
            let Some(task) = list.iter_mut().find(|t| t.id == id) else {
                return false;
            };
            task.last_status = status.to_string();
            task.last_error.clear();
            task.last_report = report;
            true
        };
        if changed && save {
            self.save();
        }
        changed
    }

    pub fn mark_queued(&self, id: i64) -> Result<bool, String> {
        let mut list = self.tasks.write();
        let Some(task) = list.iter_mut().find(|t| t.id == id) else {
            return Err("STRM 任务不存在".to_string());
        };
        if matches!(task.last_status.as_str(), "queued" | "running") {
            return Ok(false);
        }
        task.last_status = "queued".to_string();
        task.last_error.clear();
        task.last_report = json!({
            "phase": "queued",
            "processed": 0,
            "pending": 0,
            "total": 0,
            "progress": 0,
            "created": 0,
            "updated": 0,
            "skipped": 0,
            "removed": 0,
            "files": 0,
            "written": 0,
            "error_count": 0,
        });
        drop(list);
        self.save();
        Ok(true)
    }

    fn mark_running(&self, id: i64) {
        let report = json!({
            "phase": "running",
            "processed": 0,
            "pending": 0,
            "total": 0,
            "progress": 0,
            "created": 0,
            "updated": 0,
            "skipped": 0,
            "removed": 0,
            "files": 0,
            "written": 0,
            "error_count": 0,
        });
        self.set_task_report(id, "running", report, true);
    }

    fn update_progress(
        &self,
        id: i64,
        processed: u64,
        pending: u64,
        created: i64,
        updated: i64,
        skipped: i64,
        error_count: usize,
        files: usize,
    ) {
        let total = processed.saturating_add(pending);
        let progress = if total > 0 {
            ((processed.saturating_mul(100) / total).min(99)) as u64
        } else {
            0
        };
        let report = json!({
            "phase": "running",
            "processed": processed,
            "pending": pending,
            "total": total,
            "progress": progress,
            "created": created,
            "updated": updated,
            "skipped": skipped,
            "removed": 0,
            "files": files,
            "written": created.saturating_add(updated).max(0),
            "error_count": error_count,
        });
        self.set_task_report(id, "running", report, false);
    }

    pub fn upsert(&self, mut input: Value) -> Result<StrmTask, String> {
        if let Some(obj) = input.as_object_mut() {
            if !obj.contains_key("account_id") {
                obj.insert("account_id".into(), json!(0));
            }
        }
        let mut task: StrmTask = serde_json::from_value(input)
            .map_err(|e| format!("STRM 任务参数无效: {e}"))?;
        if task.name.trim().is_empty() {
            task.name = task.path.trim_matches('/').rsplit('/').next().unwrap_or("STRM").to_string();
        }
        if task.output_folder.trim().is_empty() {
            task.output_folder = task.name.clone();
        }
        task.path = task.path.trim().trim_matches('/').to_string();
        if task.path.is_empty() {
            return Err("缺少 STRM 任务远程路径".into());
        }
        task.group_dir = safe_segments(&task.group_dir).join("/");
        task.scan_mode = match task.scan_mode.as_str() {
            "full" => "full",
            "missing" => "missing",
            _ => "update",
        }
        .to_string();
        task.api_interval_ms = task.api_interval_ms.min(5000);
        task.schedule_mode = match task.schedule_mode.as_str() {
            "daily" | "interval" | "cron" => task.schedule_mode.clone(),
            "custom" => "daily".to_string(),
            _ => "manual".to_string(),
        };
        if task.schedule_mode == "cron" {
            let parts: Vec<&str> = task.schedule_start.split_whitespace().collect();
            if parts.len() != 5 {
                task.schedule_start = "0 3 * * *".to_string();
            }
        } else if task.schedule_mode == "interval" {
            task.interval_min = task.interval_min.max(1);
            task.schedule_start = default_schedule_start();
            task.schedule_end = default_schedule_end();
        } else if task.schedule_mode == "daily" {
            if !valid_hhmm(&task.schedule_start) {
                task.schedule_start = default_schedule_start();
            }
            if !valid_hhmm(&task.schedule_end) {
                task.schedule_end = default_schedule_end();
            }
        } else {
            task.schedule_start = default_schedule_start();
            task.schedule_end = default_schedule_end();
        }
        let mut folder = safe_segments(&task.output_folder);
        if !task.group_dir.is_empty() {
            let group = safe_segments(&task.group_dir);
            if !folder.starts_with(&group) {
                let mut merged = group;
                merged.extend(folder);
                folder = merged;
            }
            task.output_folder = folder.join("/");
        } else {
            task.output_folder = folder.join("/");
        }
        if task.output_folder.is_empty() {
            return Err("STRM 任务输出目录不能为空".into());
        }
        task.interval_min = task.interval_min.max(1);
        {
            let mut list = self.tasks.write();
            if task.id <= 0 {
                if let Some(old) = list.iter_mut().find(|old| same_task_identity(old, &task)) {
                    task.id = old.id;
                    task.last_run = old.last_run;
                    task.last_status = old.last_status.clone();
                    task.last_error = old.last_error.clone();
                    task.last_report = old.last_report.clone();
                    *old = task.clone();
                } else {
                    task.id = list.iter().map(|t| t.id).max().unwrap_or(0) + 1;
                    list.push(task.clone());
                }
            } else if let Some(old) = list.iter_mut().find(|t| t.id == task.id) {
                task.last_run = old.last_run;
                task.last_status = old.last_status.clone();
                task.last_error = old.last_error.clone();
                task.last_report = old.last_report.clone();
                *old = task.clone();
            } else {
                list.push(task.clone());
            }
        }
        self.save();
        Ok(task)
    }

    pub fn delete(&self, id: i64) -> bool {
        let before = self.tasks.read().len();
        self.tasks.write().retain(|t| t.id != id);
        let changed = self.tasks.read().len() != before;
        if changed {
            self.save();
        }
        changed
    }

    pub fn toggle(&self, id: i64) -> Option<StrmTask> {
        let mut list = self.tasks.write();
        let task = list.iter_mut().find(|task| task.id == id)?;
        task.enabled = !task.enabled;
        let updated = task.clone();
        drop(list);
        self.save();
        Some(updated)
    }

    pub fn token(&self) -> String {
        let existing = self.state.get_str("strm_token", "");
        let existing = existing.trim();
        if !existing.is_empty() {
            return existing.to_string();
        }
        let token = generate_key();
        self.state.set_setting("strm_token", Value::String(token.clone()));
        token
    }

    pub fn validate_key(&self, raw: &str) -> bool {
        let raw = raw.trim();
        if raw.is_empty() {
            return false;
        }
        if raw == self.token() {
            return true;
        }
        let now = now_secs();
        self.keys.read().iter().any(|key| {
            key.key == raw
                && key.status == "active"
                && (key.expires_at == 0 || key.expires_at > now)
        })
    }

    pub fn keys_snapshot(&self) -> Value {
        let system = json!({
            "id": 0,
            "name": "STRM 媒体访问",
            "key": self.token(),
            "key_type": "strm",
            "status": "active",
            "expires_at": 0,
            "created_at": 0,
            "system": true,
            "deletable": false,
            "disableable": false,
        });
        let keys: Vec<Value> = self
            .keys
            .read()
            .iter()
            .map(|key| {
                json!({
                    "id": key.id,
                    "name": key.name,
                    "key": key.key,
                    "key_type": key.key_type,
                    "status": key.status,
                    "expires_at": key.expires_at,
                    "created_at": key.created_at,
                    "system": false,
                    "deletable": true,
                    "disableable": true,
                })
            })
            .collect();
        json!({
            "ok": true,
            "max_keys": 10,
            "strm_key": system,
            "keys": keys,
        })
    }

    pub fn create_key(&self, input: Value) -> Result<Value, String> {
        let name = input
            .get("name")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_string();
        if name.is_empty() {
            return Err("请填写秘钥名称".into());
        }
        let key_type = match input.get("key_type").and_then(Value::as_str) {
            Some("task") => "task",
            _ => "readonly",
        };
        let status = if input.get("status").and_then(Value::as_str) == Some("disabled") {
            "disabled"
        } else {
            "active"
        };
        let days = input
            .get("expires_days")
            .and_then(Value::as_i64)
            .unwrap_or(90);
        let mut list = self.keys.write();
        if list.len() >= 10 {
            return Err("普通秘钥最多 10 个".into());
        }
        let id = list.iter().map(|key| key.id).max().unwrap_or(0) + 1;
        let now = now_secs();
        let record = StrmKey {
            id,
            name,
            key_type: key_type.to_string(),
            key: generate_key(),
            status: status.to_string(),
            expires_at: if days <= 0 { 0 } else { now + days * 86400 },
            created_at: now,
        };
        list.push(record.clone());
        drop(list);
        self.save_keys();
        Ok(json!({
            "ok": true,
            "id": record.id,
            "name": record.name,
            "key": record.key,
            "key_type": record.key_type,
            "status": record.status,
            "expires_at": record.expires_at,
            "created_at": record.created_at,
        }))
    }

    pub fn toggle_key(&self, id: i64) -> Result<Value, String> {
        let mut list = self.keys.write();
        let Some(record) = list.iter_mut().find(|key| key.id == id) else {
            return Err("秘钥不存在".into());
        };
        record.status = if record.status == "active" {
            "disabled".into()
        } else {
            "active".into()
        };
        let status = record.status.clone();
        drop(list);
        self.save_keys();
        Ok(json!({"ok": true, "id": id, "status": status}))
    }

    pub fn rotate_key(&self, id: i64) -> Result<Value, String> {
        let mut list = self.keys.write();
        let Some(record) = list.iter_mut().find(|key| key.id == id) else {
            return Err("秘钥不存在".into());
        };
        record.key = generate_key();
        record.created_at = now_secs();
        let key = record.key.clone();
        drop(list);
        self.save_keys();
        Ok(json!({"ok": true, "id": id, "key": key}))
    }

    pub fn delete_key(&self, id: i64) -> Result<Value, String> {
        let mut list = self.keys.write();
        let before = list.len();
        list.retain(|key| key.id != id);
        let removed = before != list.len();
        drop(list);
        if removed {
            self.save_keys();
        }
        Ok(json!({"ok": true, "deleted": removed, "id": id}))
    }

    pub fn rotate_system_key(&self) -> Value {
        let token = generate_key();
        self.state.set_setting("strm_token", Value::String(token.clone()));
        json!({"ok": true, "key": token})
    }

    pub fn base_url(&self) -> String {
        let saved = self.state.get_str("strm_base_url", "");
        if !saved.trim().is_empty() {
            return saved.trim_end_matches('/').to_string();
        }
        format!("http://127.0.0.1:{}", self.cfg.http_port)
    }

    fn setting_bool(&self, key: &str, default: bool) -> bool {
        self.state.get_bool(key, Some(default)).unwrap_or(default)
    }

    fn setting_i64(&self, key: &str, default: i64, min: i64, max: i64) -> i64 {
        let raw = self.state.get_setting(key, json!(default));
        let value = raw
            .as_i64()
            .or_else(|| raw.as_str().and_then(|s| s.trim().parse::<i64>().ok()))
            .unwrap_or(default);
        value.clamp(min, max)
    }

    fn setting_str(&self, key: &str, default: &str) -> String {
        let raw = self.state.get_setting(key, json!(default));
        let value = raw.as_str().unwrap_or(default).trim().to_string();
        if value.is_empty() { default.to_string() } else { value }
    }

    pub fn signature_enabled(&self) -> bool {
        self.setting_bool("strm_signature_enabled", false)
    }

    pub fn iso_filename_enabled(&self) -> bool {
        self.setting_bool("strm_iso_filename_enabled", false)
    }

    pub fn default_scan_interval_minutes(&self) -> i64 {
        self.setting_i64("strm_default_scan_interval", 360, 1, 1440)
    }

    pub fn task_concurrency(&self) -> usize {
        // 安全默认值：云盘 STRM 任务强制串行，避免多个递归扫描同时触发网盘风控。
        let _ = self.setting_i64("strm_task_concurrency", 1, 1, 1);
        1
    }

    pub fn allowed_extensions(&self) -> HashSet<String> {
        let raw = self.setting_str("strm_default_extensions", DEFAULT_EXTENSIONS);
        let mut out: HashSet<String> = raw
            .split([';', ',', '\n', ' '])
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|s| s.trim_start_matches('.').to_ascii_lowercase())
            .collect();
        if out.is_empty() {
            for ext in DEFAULT_EXTENSIONS.split(';') {
                out.insert(ext.to_string());
            }
        }
        out
    }

    fn min_file_size_bytes(&self) -> i64 {
        self.setting_i64("strm_min_file_size_mb", 0, 0, 10240) * 1024 * 1024
    }

    fn conflict_policy(&self) -> String {
        let raw = self.setting_str("strm_conflict_policy", "size_desc");
        match raw.as_str() {
            "size_asc" | "name_asc" => raw,
            _ => "size_desc".to_string(),
        }
    }

    fn signature_for_path(path: &str, secret: &str) -> String {
        let mut mac = Hmac::<Sha256>::new_from_slice(secret.as_bytes())
            .expect("hmac key accepts any length");
        mac.update(path.as_bytes());
        let mut out = String::new();
        for byte in mac.finalize().into_bytes() {
            out.push_str(&format!("{byte:02x}"));
        }
        out
    }

    fn unsigned_play_path(&self, account_id: i64, encoded_key: &str, file_name: &str, token: &str) -> String {
        let mut qs = url::form_urlencoded::Serializer::new(String::new());
        qs.append_pair("t", token);
        qs.append_pair("n", file_name);
        format!("/api/strm/play/{}/{}?{}", account_id, encoded_key, qs.finish())
    }

    pub fn validate_play_signature_from_encoded(
        &self,
        account_id: i64,
        encoded_file_key: &str,
        file_name: &str,
        token: &str,
        signature: Option<&str>,
    ) -> bool {
        if !self.signature_enabled() {
            return true;
        }
        let Some(signature) = signature else {
            return false;
        };
        let unsigned = self.unsigned_play_path(account_id, encoded_file_key, file_name, token);
        let expected = Self::signature_for_path(&unsigned, token);
        expected.as_bytes().ct_eq(signature.as_bytes()).into()
    }

    pub fn rewrite_play_url(&self, text: &str, new_key: &str, base_url: &str) -> Option<String> {
        rewrite_play_target(text, new_key, base_url, self.signature_enabled())
    }

    async fn acquire_slot(&self) {
        loop {
            let active = self.active_tasks.load(Ordering::Acquire);
            if active < self.task_concurrency()
                && self
                    .active_tasks
                    .compare_exchange(active, active + 1, Ordering::AcqRel, Ordering::Acquire)
                    .is_ok()
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    fn release_slot(&self) {
        self.active_tasks.fetch_sub(1, Ordering::AcqRel);
    }

    pub fn local_root(&self) -> &str {
        &self.cfg.strm_root
    }

    pub fn play_url(&self, account_id: i64, file_id: &str, file_name: &str) -> String {
        let encoded_key = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(file_id.as_bytes());
        self.play_url_with_encoded_key(account_id, &encoded_key, file_name)
    }

    fn play_url_with_encoded_key(&self, account_id: i64, encoded_key: &str, file_name: &str) -> String {
        let token = self.token();
        let unsigned = self.unsigned_play_path(account_id, encoded_key, file_name, &token);
        let signed = if self.signature_enabled() {
            format!("{}&sig={}", unsigned, Self::signature_for_path(&unsigned, &self.token()))
        } else {
            unsigned
        };
        format!("{}{}", self.base_url(), signed)
    }

    pub async fn run_task(&self, task_id: i64) -> Result<Value, String> {
        let task = self.get(task_id).ok_or_else(|| "STRM 任务不存在".to_string())?;
        self.run_task_value(task).await
    }

    pub async fn run_task_value(&self, task: StrmTask) -> Result<Value, String> {
        let already_queued = self
            .get(task.id)
            .map(|current| current.last_status == "queued")
            .unwrap_or(false);
        if !already_queued && !self.mark_queued(task.id)? {
            return Err("STRM 任务正在运行".to_string());
        }
        self.acquire_slot().await;
        let result = self.run_task_inner(&task).await;
        self.release_slot();
        if let Err(e) = &result {
            self.record_task_failure(task.id, e);
        }
        result
    }

    fn record_task_failure(&self, task_id: i64, error: &str) {
        let mut list = self.tasks.write();
        if let Some(task) = list.iter_mut().find(|task| task.id == task_id) {
            task.last_run = now_secs();
            task.last_status = "error".into();
            task.last_error = error.chars().take(600).collect();
            if let Some(report) = task.last_report.as_object_mut() {
                report.insert("phase".into(), json!("error"));
                report.insert("pending".into(), json!(0));
                report.insert("error_count".into(), json!(1));
            }
        }
        drop(list);
        self.save();
    }

    async fn run_task_inner(&self, task: &StrmTask) -> Result<Value, String> {
        let _guard = self.run_lock.lock().await;
        self.mark_running(task.id);
        let (parent_id, items) = self.resolve_task_root(task).await?;
        let base = Path::new(&self.cfg.strm_root).join(&task.output_folder);
        let mut expected = HashSet::new();
        let mut report = json!({
            "task_id": task.id,
            "name": task.name,
            "root": task.path,
            "output": base.to_string_lossy(),
            "phase": "running",
            "processed": 0,
            "pending": items.len(),
            "total": items.len(),
            "progress": 0,
            "created": 0,
            "updated": 0,
            "skipped": 0,
            "removed": 0,
            "files": 0,
            "written": 0,
            "error_count": 0,
            "errors": [],
        });
        let mut created = 0i64;
        let mut updated = 0i64;
        let mut skipped = 0i64;
        let mut errors = ErrorLog::default();
        let mut processed = 0u64;
        let mut pending = items.len() as u64;
        let exclude_dirs = split_keywords(&task.exclude_dir_keywords);
        let exclude_files = split_keywords(&task.exclude_file_keywords);
        walk_and_write(
            self,
            &task,
            &parent_id,
            &items,
            &[],
            &base,
            &exclude_dirs,
            &exclude_files,
            &mut processed,
            &mut pending,
            &mut expected,
            &mut created,
            &mut updated,
            &mut skipped,
            &mut errors,
        )
        .await;
        let _ = self.set_task_report(
            task.id,
            "running",
            json!({
                "phase": "cleanup",
                "processed": processed,
                "pending": 0,
                "total": processed,
                "progress": 99,
                "created": created,
                "updated": updated,
                "skipped": skipped,
                "removed": 0,
                "files": expected.len(),
                "written": created.saturating_add(updated).max(0),
                "error_count": errors.total,
            }),
            false,
        );
        let removed = if task.scan_mode == "missing" || !errors.is_empty() {
            0
        } else {
            let mut on_removed = |path: &Path| self.mark_self_deleted(path);
            let (removed, cleanup_errors) = cleanup_stale_strm(
                &base,
                &expected,
                &self.token(),
                task.scan_mode == "full",
                &mut on_removed,
            );
            errors.extend(cleanup_errors);
            removed
        };
        report["created"] = json!(created);
        report["updated"] = json!(updated);
        report["skipped"] = json!(skipped);
        report["removed"] = json!(removed);
        report["errors"] = json!(errors.samples);
        report["files"] = json!(expected.len());
        report["phase"] = json!("done");
        report["processed"] = json!(processed);
        report["pending"] = json!(0);
        report["total"] = json!(processed);
        report["progress"] = json!(100);
        report["written"] = json!(created.saturating_add(updated).max(0));
        report["error_count"] = json!(errors.total);
        {
            let mut list = self.tasks.write();
            if let Some(t) = list.iter_mut().find(|t| t.id == task.id) {
                t.last_run = now_secs();
                t.last_status = if errors.is_empty() { "ok".into() } else { "partial".into() };
                t.last_error = errors.first().cloned().unwrap_or_default();
                t.last_report = report.clone();
            }
        }
        self.save();
        Ok(report)
    }

    async fn resolve_task_root(&self, task: &StrmTask) -> Result<(String, Vec<Value>), String> {
        let account_id = if task.account_id > 0 {
            task.account_id
        } else if self.pan115.is_connected() {
            NATIVE_ACCOUNT_ID
        } else {
            self.pool
                .pick_account_id(0)
                .await
                .map_err(lp_err)?
        };
        if account_id > 0 {
            let client = self
                .pool
                .client_for_account(account_id)
                .await
                .map_err(lp_err)?;
            let root = client
                .resolve_dir(account_id, &task.path, false)
                .await
                .map_err(lp_err)?;
            let parent_id = root
                .get("parent_id")
                .and_then(Value::as_str)
                .unwrap_or("0")
                .to_string();
            let items = root
                .get("items")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();
            return Ok((parent_id, items));
        }
        let root = self
            .pan115
            .resolve_dir(&task.path, false)
            .await
            .map_err(err)?;
        let parent_id = root
            .get("parent_id")
            .and_then(Value::as_str)
            .unwrap_or("0")
            .to_string();
        let items = root
            .get("items")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        Ok((parent_id, items))
    }

    pub fn spawn_scheduler(self: Arc<Self>) {
        // 只支持手动或明确计划的 STRM 任务，不再提供全天自动扫描；
        // 未配置有效计划的旧任务不会在后台自动触发，避免无人值守周期扫描触发网盘风控。
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(std::time::Duration::from_secs(60));
            loop {
                tick.tick().await;
                let due = {
                    let now = now_secs();
                    self.tasks
                        .read()
                        .iter()
                        .filter(|t| {
                            t.enabled
                                && !t.path.trim().is_empty()
                                && has_explicit_plan(t)
                                && schedule_allows(t)
                                && (t.last_run <= 0
                                    || now - t.last_run >= t.interval_min.max(1) as i64 * 60)
                        })
                        .cloned()
                        .collect::<Vec<_>>()
                };
                for task in due {
                    let svc = self.clone();
                    tokio::spawn(async move {
                        if let Err(e) = svc.run_task_value(task).await {
                            tracing::warn!("STRM 任务执行失败: {e}");
                        }
                    });
                }
            }
        });
    }

    pub async fn generate_items(
        &self,
        account_id: i64,
        path: &str,
        output_folder: &str,
        items: &[Value],
        recursive: bool,
    ) -> Result<Value, String> {
        self.generate_items_at(account_id, path, "", output_folder, items, recursive)
            .await
    }

    pub async fn generate_items_at(
        &self,
        account_id: i64,
        path: &str,
        rel_dir: &str,
        output_folder: &str,
        items: &[Value],
        recursive: bool,
    ) -> Result<Value, String> {
        let initial_dirs: Vec<String> = rel_dir
            .trim_matches('/')
            .split('/')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .collect();
        let task = StrmTask {
            id: 0,
            name: path.trim_matches('/').rsplit('/').next().unwrap_or("STRM").to_string(),
            path: path.trim_matches('/').to_string(),
            output_folder: safe_segments(output_folder).join("/"),
            group_dir: String::new(),
            scan_mode: default_scan_mode(),
            api_interval_ms: 0,
            schedule_mode: default_schedule_mode(),
            schedule_start: default_schedule_start(),
            schedule_end: default_schedule_end(),
            exclude_dir_keywords: String::new(),
            exclude_file_keywords: String::new(),
            enabled: false,
            interval_min: self.default_scan_interval_minutes().max(1) as u64,
            recursive,
            account_id,
            last_run: 0,
            last_status: String::new(),
            last_error: String::new(),
            last_report: Value::Null,
        };
        if task.output_folder.is_empty() {
            return Err("STRM 输出目录不能为空".into());
        }
        let (parent_id, items) = if task.account_id == LOCAL_ACCOUNT_ID {
            ("".to_string(), items.to_vec())
        } else if task.account_id > 0 {
            let client = self
                .pool
                .client_for_account(task.account_id)
                .await
                .map_err(lp_err)?;
            let resolved = client
                .resolve_dir(task.account_id, &task.path, false)
                .await
                .map_err(lp_err)?;
            (
                resolved
                    .get("parent_id")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string(),
                items.to_vec(),
            )
        } else {
            ("".to_string(), items.to_vec())
        };
        let base = Path::new(&self.cfg.strm_root).join(&task.output_folder);
        let mut expected = HashSet::new();
        let mut created = 0i64;
        let mut updated = 0i64;
        let mut skipped = 0i64;
        let mut errors = ErrorLog::default();
        let mut processed = 0u64;
        let mut pending = items.len() as u64;
        let exclude_dirs: Vec<String> = Vec::new();
        let exclude_files: Vec<String> = Vec::new();
        walk_and_write(
            self,
            &task,
            &parent_id,
            &items,
            &initial_dirs,
            &base,
            &exclude_dirs,
            &exclude_files,
            &mut processed,
            &mut pending,
            &mut expected,
            &mut created,
            &mut updated,
            &mut skipped,
            &mut errors,
        )
        .await;
        Ok(json!({
            "ok": errors.is_empty(),
            "path": task.path,
            "output": base.to_string_lossy(),
            "created": created,
            "updated": updated,
            "skipped": skipped,
            "files": expected.len(),
            "processed": processed,
            "progress": 100,
            "written": created.saturating_add(updated).max(0),
            "error_count": errors.total,
            "errors": errors.samples,
        }))
    }
}

#[allow(clippy::too_many_arguments)]
async fn walk_and_write(
    svc: &StrmService,
    task: &StrmTask,
    parent_id: &str,
    items: &[Value],
    rel_dirs: &[String],
    output_root: &Path,
    exclude_dirs: &[String],
    exclude_files: &[String],
    processed: &mut u64,
    pending: &mut u64,
    expected: &mut HashSet<String>,
    created: &mut i64,
    updated: &mut i64,
    skipped: &mut i64,
    errors: &mut ErrorLog,
) {
    let allowed = svc.allowed_extensions();
    let min_size = svc.min_file_size_bytes();
    let mut candidates: Vec<(String, Value)> = Vec::new();
    for item in items {
        let name = item.get("name").and_then(Value::as_str).unwrap_or("");
        let id = item.get("id").and_then(Value::as_str).unwrap_or("");
        if name.is_empty() || id.is_empty() {
            tick_strm_progress(
                svc, task.id, processed, pending, *created, *updated, *skipped,
                errors.total, expected.len(),
            );
            continue;
        }
        let is_dir = item.get("is_dir").and_then(Value::as_bool).unwrap_or(false);
        if is_dir {
            if !task.recursive {
                tick_strm_progress(
                    svc, task.id, processed, pending, *created, *updated, *skipped,
                    errors.total, expected.len(),
                );
                continue;
            }
            if excluded(name, exclude_dirs) {
                *skipped += 1;
                tick_strm_progress(
                    svc, task.id, processed, pending, *created, *updated, *skipped,
                    errors.total, expected.len(),
                );
                continue;
            }
            if task.api_interval_ms > 0 {
                tokio::time::sleep(Duration::from_millis(task.api_interval_ms)).await;
            }
            let children = match svc.list_children(task.account_id, id, name).await {
                Ok(v) => v,
                Err(e) => {
                    errors.push(e);
                    tick_strm_progress(
                        svc, task.id, processed, pending, *created, *updated, *skipped,
                        errors.total, expected.len(),
                    );
                    continue;
                }
            };
            let mut next = rel_dirs.to_vec();
            next.push(name.to_string());
            *pending = pending.saturating_sub(1);
            *processed += 1;
            *pending = pending.saturating_add(children.len() as u64);
            svc.update_progress(
                task.id,
                *processed,
                *pending,
                *created,
                *updated,
                *skipped,
                errors.total,
                expected.len(),
            );
            Box::pin(walk_and_write(
                svc, task, id, &children, &next, output_root, exclude_dirs, exclude_files,
                processed, pending, expected, created, updated, skipped, errors,
            ))
            .await;
            continue;
        }
        if excluded(name, exclude_files) {
            *skipped += 1;
            tick_strm_progress(
                svc, task.id, processed, pending, *created, *updated, *skipped,
                errors.total, expected.len(),
            );
            continue;
        }
        let extension = Path::new(name)
            .extension()
            .and_then(|s| s.to_str())
            .unwrap_or("")
            .to_ascii_lowercase();
        if !allowed.contains(&extension) {
            tick_strm_progress(
                svc, task.id, processed, pending, *created, *updated, *skipped,
                errors.total, expected.len(),
            );
            continue;
        }
        let size = item.get("size").and_then(Value::as_i64).unwrap_or(0);
        if min_size > 0 && size < min_size {
            *skipped += 1;
            tick_strm_progress(
                svc, task.id, processed, pending, *created, *updated, *skipped,
                errors.total, expected.len(),
            );
            continue;
        }
        candidates.push((extension, item.clone()));
    }
    let policy = svc.conflict_policy();
    candidates.sort_by(|left, right| {
        let left_name = left.1.get("name").and_then(Value::as_str).unwrap_or("");
        let right_name = right.1.get("name").and_then(Value::as_str).unwrap_or("");
        let left_stem = Path::new(left_name).file_stem().and_then(|s| s.to_str()).unwrap_or(left_name);
        let right_stem = Path::new(right_name).file_stem().and_then(|s| s.to_str()).unwrap_or(right_name);
        match policy.as_str() {
            "size_asc" => left.1.get("size").and_then(Value::as_i64).unwrap_or(0)
                .cmp(&right.1.get("size").and_then(Value::as_i64).unwrap_or(0))
                .then_with(|| left_stem.cmp(right_stem)),
            "name_asc" => left_stem.cmp(right_stem),
            _ => right.1.get("size").and_then(Value::as_i64).unwrap_or(0)
                .cmp(&left.1.get("size").and_then(Value::as_i64).unwrap_or(0))
                .then_with(|| left_stem.cmp(right_stem)),
        }
    });
    let mut kept_stems: HashSet<String> = HashSet::new();
    for (_, item) in candidates {
        let name = item.get("name").and_then(Value::as_str).unwrap_or("");
        let id = item.get("id").and_then(Value::as_str).unwrap_or("");
        let stem_name = Path::new(name)
            .file_stem()
            .and_then(|s| s.to_str())
            .unwrap_or(name)
            .to_string();
        if !kept_stems.insert(stem_name.clone()) {
            *skipped += 1;
            tick_strm_progress(
                svc, task.id, processed, pending, *created, *updated, *skipped,
                errors.total, expected.len(),
            );
            continue;
        }
        // 与 LitePan 的 LocalRelPath 一致：STRM 与源视频同目录镜像（不额外套一层视频名文件夹）。
        // 统一走 strm_relative_output，保证与 strm-status 的缺失检测使用同一套安全文件名规则。
        let rel = strm_relative_output(rel_dirs, name, svc.iso_filename_enabled());
        let path = output_root.join(&rel);
        let content = svc.play_url(task.account_id, id, name) + "\n";
        if let Some(parent) = path.parent() {
            if let Err(e) = std::fs::create_dir_all(parent) {
                errors.push(format!("创建目录失败: {e}（{rel}）"));
                tick_strm_progress(
                    svc, task.id, processed, pending, *created, *updated, *skipped,
                    errors.total, expected.len(),
                );
                continue;
            }
        }
        if task.scan_mode == "missing" && path.exists() {
            *skipped += 1;
            expected.insert(rel);
            tick_strm_progress(
                svc, task.id, processed, pending, *created, *updated, *skipped,
                errors.total, expected.len(),
            );
            continue;
        }
        let old = std::fs::read_to_string(&path).ok();
        match old {
            Some(old) if old.trim() == content.trim() => {
                // 全量模式下内容已一致的 STRM 不重复落盘，避免刷新 mtime 导致整库重新索引。
                *skipped += 1;
            }
            Some(_) => match atomic_write(&path, content.as_bytes(), None) {
                Ok(_) => *updated += 1,
                Err(e) => errors.push(format!("写入失败: {e}（{rel}）")),
            },
            None => match atomic_write(&path, content.as_bytes(), None) {
                Ok(_) => *created += 1,
                Err(e) => errors.push(format!("写入失败: {e}（{rel}）")),
            },
        }
        expected.insert(rel);
        tick_strm_progress(
            svc, task.id, processed, pending, *created, *updated, *skipped,
            errors.total, expected.len(),
        );
    }
    let _ = parent_id;
}

fn tick_strm_progress(
    svc: &StrmService,
    task_id: i64,
    processed: &mut u64,
    pending: &mut u64,
    created: i64,
    updated: i64,
    skipped: i64,
    error_count: usize,
    files: usize,
) {
    *processed += 1;
    *pending = pending.saturating_sub(1);
    svc.update_progress(
        task_id,
        *processed,
        *pending,
        created,
        updated,
        skipped,
        error_count,
        files,
    );
}

impl StrmService {
    async fn list_children(
        &self,
        account_id: i64,
        parent_id: &str,
        name: &str,
    ) -> Result<Vec<Value>, String> {
        if account_id > 0 {
            let client = self.pool.client_for_account(account_id).await.map_err(lp_err)?;
            let data = client
                .list_dir(account_id, parent_id, "", Some(90))
                .await
                .map_err(lp_err)?;
            return Ok(data
                .get("items")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default());
        }
        self.pan115
            .list_files(parent_id)
            .await
            .map_err(|e| format!("读取目录失败: {}（{name}）", err(e)))
    }
}

fn generate_key() -> String {
    let mut bytes = [0u8; 32];
    rand::RngCore::fill_bytes(&mut rand::thread_rng(), &mut bytes);
    format!(
        "lpk_strm_{}",
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes)
    )
}

fn valid_hhmm(value: &str) -> bool {
    let value = value.trim();
    let Some((hour, minute)) = value.split_once(':') else {
        return false;
    };
    let Ok(hour) = hour.parse::<u32>() else {
        return false;
    };
    let Ok(minute) = minute.parse::<u32>() else {
        return false;
    };
    hour < 24 && minute < 60
}

fn split_keywords(raw: &str) -> Vec<String> {
    raw.split([';', ',', '，', '\n'])
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| s.to_lowercase())
        .collect()
}

fn excluded(name: &str, keywords: &[String]) -> bool {
    if keywords.is_empty() {
        return false;
    }
    let lower = name.to_lowercase();
    keywords.iter().any(|keyword| lower.contains(keyword))
}

fn has_explicit_plan(task: &StrmTask) -> bool {
    matches!(task.schedule_mode.as_str(), "daily" | "interval" | "weekly" | "cron")
}

fn hhmm_minutes(value: &str) -> Option<u32> {
    if !valid_hhmm(value) {
        return None;
    }
    let mut parts = value.split(':');
    let hour = parts.next()?.parse::<u32>().ok()?;
    let minute = parts.next()?.parse::<u32>().ok()?;
    Some(hour * 60 + minute)
}

fn schedule_allows(task: &StrmTask) -> bool {
    if !has_explicit_plan(task) {
        return false;
    }
    match task.schedule_mode.as_str() {
        "daily" => {
            let now = chrono::Local::now();
            let current = format!("{:02}:{:02}", now.hour(), now.minute());
            let run_at = task.schedule_start.as_str();
            let start = hhmm_minutes(run_at).unwrap_or(0);
            let end = hhmm_minutes(&task.schedule_end).unwrap_or(start);
            let current_min = hhmm_minutes(&current).unwrap_or(0);
            if start <= end {
                current_min >= start && current_min <= end
            } else {
                current_min >= start || current_min <= end
            }
        }
        "interval" => {
            let now = now_secs();
            let interval = task.interval_min.max(1) as i64;
            task.last_run <= 0 || now - task.last_run >= interval * 60
        }
        "cron" => {
            let expr = task.schedule_start.trim();
            let parts: Vec<&str> = expr.split_whitespace().collect();
            if parts.len() != 5 {
                return false;
            }
            let now = chrono::Local::now();
            cron_field_matches(parts[0], now.minute() as u32, 0, 59)
                && cron_field_matches(parts[1], now.hour() as u32, 0, 23)
                && cron_field_matches(parts[2], now.day(), 1, 31)
                && cron_field_matches(parts[3], now.month(), 1, 12)
                && cron_field_matches(parts[4], now.weekday().num_days_from_sunday(), 0, 6)
        }
        _ => false,
    }
}

fn cron_field_matches(field: &str, value: u32, min: u32, max: u32) -> bool {
    field.split(',').any(|part| {
        let part = part.trim();
        if part == "*" {
            return true;
        }
        if let Some((a, b)) = part.split_once('-') {
            let Ok(a) = a.parse::<u32>() else { return false };
            let Ok(b) = b.parse::<u32>() else { return false };
            return (min..=max).contains(&value) && a <= value && value <= b;
        }
        if let Some((a, b)) = part.split_once('/') {
            let Ok(a) = a.parse::<u32>() else { return false };
            let Ok(b) = b.parse::<u32>() else { return false };
            let Ok(v) = value.to_string().parse::<u32>() else { return false };
            return b > 0 && (v >= a) && ((v - a) % b == 0);
        }
        part.parse::<u32>().map(|v| v == value).unwrap_or(false)
    })
}

fn deleted_path_key(path: &Path) -> String {
    path.to_string_lossy()
        .replace('\\', "/")
        .trim_end_matches('/')
        .to_string()
}

fn cleanup_stale_strm(
    base: &Path,
    expected: &HashSet<String>,
    token: &str,
    full_sync: bool,
    on_removed: &mut dyn FnMut(&Path),
) -> (usize, Vec<String>) {
    let mut removed = 0usize;
    let mut errors = Vec::new();
    if !base.is_dir() {
        return (removed, errors);
    }
    let mut dirs = Vec::new();
    let mut stack = vec![base.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let entries = match std::fs::read_dir(&dir) {
            Ok(entries) => entries,
            Err(e) => {
                errors.push(format!("清理目录失败: {e}（{}）", dir.display()));
                continue;
            }
        };
        dirs.push(dir.clone());
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                stack.push(path);
                continue;
            }
            if !path
                .extension()
                .and_then(|s| s.to_str())
                .map(|s| s.eq_ignore_ascii_case("strm"))
                .unwrap_or(false)
            {
                continue;
            }
            let Ok(rel) = path.strip_prefix(base) else {
                continue;
            };
            let rel = rel.to_string_lossy().replace('\\', "/");
            if expected.contains(&rel) {
                continue;
            }
            let owned = std::fs::read_to_string(&path)
                .map(|text| {
                    let current_token = !token.is_empty() && text.contains(token);
                    let legacy_owned =
                        (full_sync || token.is_empty()) && is_owned_strm_content(&text);
                    current_token || legacy_owned
                })
                .unwrap_or(false);
            if !owned {
                continue;
            }
            on_removed(&path);
            match std::fs::remove_file(&path) {
                Ok(_) => removed += 1,
                Err(e) => errors.push(format!("删除旧 STRM 失败: {e}（{rel}）")),
            }
        }
    }
    dirs.sort_by_key(|p| std::cmp::Reverse(p.components().count()));
    for dir in dirs {
        if dir == base {
            continue;
        }
        let empty = std::fs::read_dir(&dir)
            .map(|mut entries| entries.next().is_none())
            .unwrap_or(false);
        if empty {
            let _ = std::fs::remove_dir(&dir);
        }
    }
    (removed, errors)
}

fn is_owned_strm_content(text: &str) -> bool {
    let text = text.trim();
    text.contains("/api/strm/play/")
        || text.contains("/api/strm/path/")
        || text.contains("/api/play/stream")
}

fn rewrite_play_target(
    text: &str,
    new_key: &str,
    base_url: &str,
    signature_enabled: bool,
) -> Option<String> {
    let marker = "/api/strm/play/";
    let pos = text.find(marker)?;
    let suffix = text[pos + marker.len()..].trim();
    let suffix = suffix.lines().next().unwrap_or("").trim();
    let (account, file_key, name) = parse_play_target(suffix)?;
    let path = format!("/api/strm/play/{account}/{file_key}");
    let mut qs = url::form_urlencoded::Serializer::new(String::new());
    qs.append_pair("t", new_key);
    qs.append_pair("n", &name);
    let unsigned = format!("{path}?{}", qs.finish());
    let signed = if signature_enabled {
        format!(
            "{}&sig={}",
            unsigned,
            StrmService::signature_for_path(&unsigned, new_key)
        )
    } else {
        unsigned
    };
    Some(format!("{}{}\n", base_url.trim_end_matches('/'), signed))
}

pub(crate) fn parse_play_target(suffix: &str) -> Option<(String, String, String)> {
    let suffix = suffix.trim();
    let path_end = suffix.find(['?', '&']).unwrap_or(suffix.len());
    let path_part = suffix[..path_end].trim_end_matches('/');
    let segments: Vec<&str> = path_part
        .split('/')
        .filter(|segment| !segment.is_empty())
        .collect();
    if segments.len() < 2 {
        return None;
    }
    let account = segments[0].trim();
    let file_key = segments[1].trim();
    if account.parse::<i64>().is_err() || file_key.is_empty() {
        return None;
    }
    let mut name = String::new();
    if segments.len() >= 6
        && segments[2].eq_ignore_ascii_case("t")
        && segments[4].eq_ignore_ascii_case("n")
    {
        name = decode_path_component(segments[5]);
    }
    if path_end < suffix.len() {
        let raw_query = &suffix[path_end + 1..];
        let raw_query = raw_query.split('#').next().unwrap_or(raw_query);
        for (key, value) in url::form_urlencoded::parse(raw_query.as_bytes()) {
            if (key.eq_ignore_ascii_case("n") || key.eq_ignore_ascii_case("name"))
                && !value.is_empty()
            {
                name = value.into_owned();
                break;
            }
        }
    }
    Some((account.to_string(), file_key.to_string(), name))
}

fn decode_path_component(raw: &str) -> String {
    let raw = raw.trim();
    if raw.is_empty() {
        return String::new();
    }
    if raw.as_bytes().windows(2).any(|bytes| bytes == b"%E") {
        if let Some(decoded) = percent_decode_path(raw) {
            return decoded;
        }
    }
    url::Url::parse(&format!("http://local/{raw}"))
        .ok()
        .and_then(|url| {
            url.path_segments()
                .and_then(|mut segments| segments.next().map(str::to_string))
        })
        .unwrap_or_else(|| raw.to_string())
}

fn percent_decode_path(raw: &str) -> Option<String> {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut index = 0usize;
    while index < bytes.len() {
        if bytes[index] == b'%'
            && index + 2 < bytes.len()
            && bytes[index + 1].is_ascii_hexdigit()
            && bytes[index + 2].is_ascii_hexdigit()
        {
            let hex = std::str::from_utf8(&bytes[index + 1..index + 3]).ok()?;
            out.push(u8::from_str_radix(hex, 16).ok()?);
            index += 3;
        } else {
            out.push(bytes[index]);
            index += 1;
        }
    }
    String::from_utf8(out).ok().filter(|value| !value.is_empty())
}

pub(crate) fn safe_segments(raw: &str) -> Vec<String> {
    raw.replace('\\', "/")
        .split('/')
        .map(str::trim)
        .filter(|s| !s.is_empty() && *s != "." && *s != "..")
        .map(safe_segment)
        .collect()
}

pub(crate) fn safe_segment(raw: &str) -> String {
    let s = raw
        .trim()
        .replace(['/', '\\', ':', '*', '?', '"', '<', '>', '|'], "_");
    let s = if s.is_empty() || s == "." || s == ".." {
        "_".to_string()
    } else {
        s
    };
    truncate_segment(&s, MAX_SEGMENT_BYTES)
}

/// 文件名超过文件系统单段上限（Linux 255 字节）会导致整批写入报 ENAMETOOLONG。
/// 这里按字符边界截断并追加稳定短哈希，既保留可读前缀，也避免不同长标题撞名。
fn truncate_segment(s: &str, max_bytes: usize) -> String {
    if s.len() <= max_bytes {
        return s.to_string();
    }
    let hash = crate::util::short_hash(s, 8);
    let budget = max_bytes.saturating_sub(hash.len() + 1);
    let mut cut = budget.min(s.len());
    while cut > 0 && !s.is_char_boundary(cut) {
        cut -= 1;
    }
    format!("{}~{}", &s[..cut], hash)
}

/// 生成 STRM 文件名（含扩展名）。生成与缺失检测必须共用这一套规则：
/// 替换文件系统非法字符、裁剪首尾空白、超长文件名按字节截断并追加稳定短哈希。
pub(crate) fn strm_output_file_name(stem: &str, iso_filename: bool) -> String {
    let safe = safe_segment(stem);
    if iso_filename {
        format!("{safe}.iso.strm")
    } else {
        format!("{safe}.strm")
    }
}

/// 相对输出目录的 STRM 路径（目录段与文件名都按安全规则处理），供实际生成使用。
fn strm_relative_output(rel_dirs: &[String], name: &str, iso_filename: bool) -> String {
    let stem = Path::new(name)
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or(name);
    let ext = Path::new(name)
        .extension()
        .and_then(|s| s.to_str())
        .unwrap_or("")
        .to_ascii_lowercase();
    let file_seg = strm_output_file_name(stem, iso_filename && ext == "iso");
    let mut parts: Vec<String> = rel_dirs.iter().map(|s| safe_segment(s)).collect();
    parts.push(file_seg);
    parts.join("/")
}

fn err(e: Pan115Error) -> String {
    e.to_string()
}

fn lp_err(e: LitePanError) -> String {
    e.to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pan115::Pan115Store;
    use crate::state::StateStore;
    use serde_json::json;

    fn task(
        id: i64,
        name: &str,
        path: &str,
        output: &str,
        last_run: i64,
        enabled: bool,
    ) -> StrmTask {
        let mut task: StrmTask = serde_json::from_value(json!({
            "id": id,
            "name": name,
            "path": path,
            "output_folder": output,
        }))
        .unwrap();
        task.last_run = last_run;
        task.last_status = "ok".into();
        task.enabled = enabled;
        task
    }

    #[test]
    fn dedupe_keeps_all_unique_tasks() {
        let mut tasks = vec![
            task(1, "one", "media/one", "one", 10, true),
            task(2, "two", "media/two", "two", 20, false),
        ];
        assert!(!dedupe_tasks(&mut tasks));
        assert_eq!(tasks.len(), 2);
        assert_eq!(tasks[0].id, 1);
        assert_eq!(tasks[1].id, 2);
    }

    #[test]
    fn dedupe_merges_same_task_identity() {
        let mut tasks = vec![
            task(1, "same", "media/same", "same", 10, false),
            task(2, "same", "media/same", "same", 20, true),
        ];
        assert!(dedupe_tasks(&mut tasks));
        assert_eq!(tasks.len(), 1);
        assert_eq!(tasks[0].id, 1);
        assert_eq!(tasks[0].last_run, 20);
        assert!(tasks[0].enabled);
    }

    #[test]
    fn safe_segment_truncates_long_names_on_char_boundary() {
        let long = "FC2-PPV-4807414 在线观看,【無馬賽克-限時】".repeat(6);
        let seg = safe_segment(&long);
        assert!(seg.len() <= MAX_SEGMENT_BYTES);
        assert!(seg.contains('~'));
        assert!(std::str::from_utf8(seg.as_bytes()).is_ok());
        let other = format!("{long}2");
        assert_ne!(seg, safe_segment(&other));
        assert_eq!(safe_segment("普通目录"), "普通目录");
    }

    #[test]
    fn strm_output_file_name_matches_generation_rules() {
        assert_eq!(strm_output_file_name("普通标题", false), "普通标题.strm");
        assert_eq!(strm_output_file_name("a?b: c ", false), "a_b_ c.strm");
        assert_eq!(strm_output_file_name("电影", true), "电影.iso.strm");
        let long = "超长标题".repeat(30);
        let name = strm_output_file_name(&long, false);
        assert!(name.ends_with(".strm"));
        assert!(name.contains('~'));
        assert_eq!(name, format!("{}.strm", safe_segment(&long)));
        assert_eq!(
            strm_relative_output(
                &["91".to_string(), "L-L".to_string(), "恋母小王".to_string()],
                "标题?.mp4",
                false,
            ),
            "91/L-L/恋母小王/标题_.strm"
        );
        assert_eq!(
            strm_relative_output(&[], "电影.ISO", true),
            "电影.iso.strm"
        );
    }

    #[tokio::test]
    async fn generates_strm_url_for_file_item() {
        let base = std::env::temp_dir().join(format!(
            "ark-push-strm-test-{}",
            std::process::id()
        ));
        let state_dir = base.join("state");
        let strm_root = base.join("strm");
        let _ = std::fs::remove_dir_all(&base);
        std::fs::create_dir_all(&state_dir).unwrap();
        std::fs::create_dir_all(&strm_root).unwrap();
        std::env::set_var("STATE_DIR", state_dir.to_string_lossy().to_string());
        std::env::set_var("STRM_ROOT", strm_root.to_string_lossy().to_string());
        let cfg = Config::from_env().unwrap();
        let state = Arc::new(StateStore::new(&cfg.state_dir));
        let pan115 = Arc::new(Pan115Store::new(state.clone()));
        let pool = Arc::new(LitePanPool::new(cfg.clone(), state.clone()));
        let svc = StrmService::new(cfg, state, pool, pan115);
        let report = svc
            .generate_items(
                0,
                "Zpool/movies/mov/mov-A3/彩月七緒",
                "彩月七緒",
                &[json!({"id": "123", "name": "ABC-001.mp4", "is_dir": false})],
                false,
            )
            .await
            .unwrap();
        assert_eq!(report["created"], 1);
        let path = strm_root.join("彩月七緒").join("ABC-001.strm");
        let text = std::fs::read_to_string(&path).unwrap();
        assert!(text.contains("/api/strm/play/0/"));
        assert!(text.contains("t="));
        let _ = std::fs::remove_dir_all(&base);
    }

    #[test]
    fn rewrites_legacy_litepan_style_play_url() {
        let new_key = "lpk_strm_newkey";
        let legacy = "https://old.example/api/strm/play/1/MTIz/t/lpk_strm_old/n/%E6%BC%94%E5%91%98.mp4/s/abcdef\n";
        let rewritten = rewrite_play_target(legacy, new_key, "https://ark.example", false).unwrap();
        assert_eq!(
            rewritten,
            "https://ark.example/api/strm/play/1/MTIz?t=lpk_strm_newkey&n=%E6%BC%94%E5%91%98.mp4\n"
        );
        let parsed = url::Url::parse(rewritten.trim()).unwrap();
        assert_eq!(
            parsed
                .query_pairs()
                .find(|(key, _)| key == "n")
                .unwrap()
                .1,
            "演员.mp4"
        );
    }

    #[test]
    fn rewrites_broken_query_style_play_url() {
        let rewritten = rewrite_play_target(
            "http://127.0.0.1:5866/api/strm/play/-1/MTIz&t=lpk_strm_old&n=n\n",
            "lpk_strm_new",
            "http://127.0.0.1:5866",
            false,
        )
        .unwrap();
        assert_eq!(
            rewritten,
            "http://127.0.0.1:5866/api/strm/play/-1/MTIz?t=lpk_strm_new&n=n\n"
        );
    }

    #[test]
    fn full_sync_removes_legacy_owned_strm() {
        let base = std::env::temp_dir().join(format!(
            "ark-push-strm-cleanup-test-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&base);
        std::fs::create_dir_all(&base).unwrap();
        let stale = base.join("old/OLD-001.strm");
        std::fs::create_dir_all(stale.parent().unwrap()).unwrap();
        std::fs::write(
            &stale,
            "http://old/api/strm/play/1/MTIz/t/lpk_strm_old/n/OLD-001.mp4\n",
        )
        .unwrap();
        let mut on_removed = |_path: &Path| {};
        let (removed, errors) =
            cleanup_stale_strm(&base, &HashSet::new(), "lpk_strm_current", true, &mut on_removed);
        assert_eq!(removed, 1);
        assert!(errors.is_empty());
        assert!(!stale.exists());
        let _ = std::fs::remove_dir_all(&base);
    }
}
