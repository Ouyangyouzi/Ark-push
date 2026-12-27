use parking_lot::RwLock;
use serde_json::{json, Map, Value};
use std::collections::HashMap;

pub const STEPS: &[&str] = &[
    "login", "account", "capabilities", "resolve", "submit", "register", "auto", "index",
];

pub struct JobStore {
    jobs: RwLock<HashMap<String, Value>>,
}

impl JobStore {
    pub fn new() -> Self {
        Self {
            jobs: RwLock::new(HashMap::new()),
        }
    }

    pub fn create(&self, payload: &Value) -> Value {
        let id = uuid::Uuid::new_v4().simple().to_string()[..12].to_string();
        let now = chrono::Utc::now().timestamp();
        let mut steps = Map::new();
        for step in STEPS {
            steps.insert((*step).to_string(), Value::String("pending".into()));
        }
        let mut req = payload.clone();
        if let Some(obj) = req.as_object_mut() {
            obj.remove("password");
            obj.remove("username");
        }
        let job = json!({
            "id": id,
            "state": "pending",
            "created": now,
            "updated": now,
            "steps": steps,
            "detail": {},
            "result": {},
            "error": "",
            "request": req,
        });
        self.jobs.write().insert(id.to_string(), job.clone());
        job
    }

    pub fn update(&self, id: &str, patch: Value) {
        let mut jobs = self.jobs.write();
        if let Some(job) = jobs.get_mut(id).and_then(Value::as_object_mut) {
            if let Some(obj) = patch.as_object() {
                for (k, v) in obj {
                    job.insert(k.clone(), v.clone());
                }
            }
            job.insert("updated".into(), json!(chrono::Utc::now().timestamp()));
        }
    }

    pub fn step(&self, id: &str, name: &str, status: &str, detail: &str) {
        let mut jobs = self.jobs.write();
        if let Some(job) = jobs.get_mut(id).and_then(Value::as_object_mut) {
            if let Some(steps) = job.get_mut("steps").and_then(Value::as_object_mut) {
                steps.insert(name.to_string(), Value::String(status.to_string()));
            }
            if !detail.is_empty() {
                if let Some(d) = job.get_mut("detail").and_then(Value::as_object_mut) {
                    d.insert(name.to_string(), Value::String(detail.to_string()));
                }
            }
            job.insert("updated".into(), json!(chrono::Utc::now().timestamp()));
        }
        tracing::info!("[job {id}] {name} -> {status} {detail}");
    }

    pub fn get(&self, id: &str) -> Option<Value> {
        self.jobs.read().get(id).cloned()
    }

    /// 任务是否已被取消或已删除：已取消/已删除/不存在的任务都应立即停止后续推送步骤。
    pub fn is_cancelled(&self, id: &str) -> bool {
        match self.jobs.read().get(id) {
            None => true,
            Some(job) => job.get("state").and_then(Value::as_str) == Some("cancelled"),
        }
    }

    /// 取消排队中/运行中的离线推送任务，返回是否发生了取消。
    pub fn cancel(&self, id: &str) -> Option<bool> {
        let mut jobs = self.jobs.write();
        let job = jobs.get_mut(id)?;
        let state = job.get("state").and_then(Value::as_str).unwrap_or("");
        if state == "pending" || state == "running" {
            if let Some(obj) = job.as_object_mut() {
                obj.insert("state".into(), json!("cancelled"));
                obj.insert("error".into(), json!("已取消"));
                obj.insert("updated".into(), json!(chrono::Utc::now().timestamp()));
            }
            Some(true)
        } else {
            Some(false)
        }
    }

    /// 写入终态（done/error）；已取消的任务保持 cancelled，不被迟到的结果覆盖。
    pub fn finish(&self, id: &str, patch: Value) {
        let mut jobs = self.jobs.write();
        if let Some(job) = jobs.get_mut(id).and_then(Value::as_object_mut) {
            if job.get("state").and_then(Value::as_str) == Some("cancelled") {
                return;
            }
            if let Some(obj) = patch.as_object() {
                for (k, v) in obj {
                    job.insert(k.clone(), v.clone());
                }
            }
            job.insert("updated".into(), json!(chrono::Utc::now().timestamp()));
        }
    }

    pub fn delete(&self, id: &str) -> bool {
        self.jobs.write().remove(id).is_some()
    }

    /// 清理所有已结束（done/error/cancelled）的历史记录，保留排队中与运行中的任务。
    pub fn clear_finished(&self) -> usize {
        let mut jobs = self.jobs.write();
        let before = jobs.len();
        jobs.retain(|_, job| {
            matches!(
                job.get("state").and_then(Value::as_str),
                Some("pending") | Some("running")
            )
        });
        before - jobs.len()
    }

    pub fn recent(&self, limit: usize) -> Vec<Value> {
        let mut items: Vec<Value> = self.jobs.read().values().cloned().collect();
        items.sort_by_key(|j| {
            std::cmp::Reverse(j.get("created").and_then(Value::as_i64).unwrap_or(0))
        });
        items.truncate(limit);
        items
    }
}


#[cfg(test)]
mod unified_task_tests {
    use super::*;

    fn store() -> (JobStore, String) {
        let st = JobStore::new();
        let job = st.create(&json!({"magnet": "magnet:?xt=urn:btih:abc", "password": "x"}));
        let id = job["id"].as_str().unwrap().to_string();
        (st, id)
    }

    #[test]
    fn cancel_marks_pending_job_and_reports_once() {
        let (st, id) = store();
        assert!(!st.is_cancelled(&id));
        assert_eq!(st.cancel(&id), Some(true));
        assert!(st.is_cancelled(&id));
        assert_eq!(st.get(&id).unwrap()["state"], "cancelled");
        // 已取消的任务再次取消不再发生变化
        assert_eq!(st.cancel(&id), Some(false));
        // 未知任务返回 None，且 is_cancelled 视为已取消（已删除的任务必须停止后续步骤）
        assert_eq!(st.cancel("missing"), None);
        assert!(st.is_cancelled("missing"));
    }

    #[test]
    fn finish_never_overwrites_cancelled() {
        let (st, id) = store();
        st.cancel(&id);
        st.finish(&id, json!({"state": "done", "result": {"ok": true}}));
        let job = st.get(&id).unwrap();
        assert_eq!(job["state"], "cancelled");
        assert_eq!(job["error"], "已取消");
        assert!(job["result"].as_object().map(|o| o.is_empty()).unwrap_or(true));
    }

    #[test]
    fn delete_removes_and_stops_running_push() {
        let (st, id) = store();
        st.update(&id, json!({"state": "running"}));
        assert!(!st.is_cancelled(&id));
        assert!(st.delete(&id));
        assert!(st.get(&id).is_none());
        // 删除运行中的任务等同于取消：is_cancelled 对缺失任务返回 true
        assert!(st.is_cancelled(&id));
        assert!(!st.delete(&id));
    }

    #[test]
    fn clear_finished_keeps_active_jobs() {
        let st = JobStore::new();
        let done = st.create(&json!({}));
        let running = st.create(&json!({}));
        let done_id = done["id"].as_str().unwrap().to_string();
        let running_id = running["id"].as_str().unwrap().to_string();
        st.update(&done_id, json!({"state": "done"}));
        st.update(&running_id, json!({"state": "running"}));
        assert_eq!(st.clear_finished(), 1);
        assert!(st.get(&done_id).is_none());
        assert_eq!(st.get(&running_id).unwrap()["state"], "running");
        assert_eq!(st.clear_finished(), 0);
    }

    #[test]
    fn create_strips_credentials_from_request() {
        let (_st, _id) = store();
        let job = _st.get(&_id).unwrap();
        assert!(job["request"].get("password").is_none());
        assert_eq!(job["request"]["magnet"], "magnet:?xt=urn:btih:abc");
    }
}
