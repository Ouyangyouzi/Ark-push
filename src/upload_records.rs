use parking_lot::Mutex;
use rusqlite::{params, Connection, Row};
use serde_json::{json, Value};
use std::path::Path;

/// Ark 侧保存的上传记录：本地存储（account_id = -2）的成功上传，以及所有账号提交失败的记录。
/// 云盘账号的成功/进行中任务由 LitePan 的 upload_tasks 提供，这里不重复保存。
pub struct UploadRecordStore {
    conn: Mutex<Connection>,
}

#[derive(Debug, Clone, Default)]
pub struct NewUploadRecord {
    pub task_id: String,
    pub account_id: i64,
    pub account_name: String,
    pub driver_type: String,
    pub file_name: String,
    pub target_path: String,
    pub target_display_path: String,
    pub rel_path: String,
    pub rel_dir: String,
    pub batch_id: String,
    pub batch_name: String,
    pub size: i64,
    pub uploaded_bytes: i64,
    pub status: String,
    pub message: String,
    pub error: String,
    pub created_at: i64,
    pub updated_at: i64,
}

fn row_to_json(row: &Row<'_>) -> rusqlite::Result<Value> {
    Ok(json!({
        "id": row.get::<_, i64>("id")?,
        "task_id": row.get::<_, String>("task_id")?,
        "account_id": row.get::<_, i64>("account_id")?,
        "account_name": row.get::<_, String>("account_name")?,
        "driver_type": row.get::<_, String>("driver_type")?,
        "file_name": row.get::<_, String>("file_name")?,
        "target_path": row.get::<_, String>("target_path")?,
        "target_display_path": row.get::<_, String>("target_display_path")?,
        "rel_path": row.get::<_, String>("rel_path")?,
        "rel_dir": row.get::<_, String>("rel_dir")?,
        "batch_id": row.get::<_, String>("batch_id")?,
        "batch_name": row.get::<_, String>("batch_name")?,
        "size": row.get::<_, i64>("size")?,
        "uploaded_bytes": row.get::<_, i64>("uploaded_bytes")?,
        "status": row.get::<_, String>("status")?,
        "message": row.get::<_, String>("message")?,
        "error": row.get::<_, String>("error")?,
        "created_at": row.get::<_, i64>("created_at")?,
        "updated_at": row.get::<_, i64>("updated_at")?,
    }))
}

impl UploadRecordStore {
    pub fn new(state_dir: &str) -> rusqlite::Result<Self> {
        std::fs::create_dir_all(state_dir).ok();
        let path = Path::new(state_dir).join("upload_records.db");
        let conn = Connection::open(&path)?;
        conn.execute_batch(
            "PRAGMA journal_mode=WAL;
             CREATE TABLE IF NOT EXISTS upload_records (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                task_id TEXT NOT NULL DEFAULT '',
                account_id INTEGER NOT NULL DEFAULT 0,
                account_name TEXT NOT NULL DEFAULT '',
                driver_type TEXT NOT NULL DEFAULT '',
                file_name TEXT NOT NULL DEFAULT '',
                target_path TEXT NOT NULL DEFAULT '',
                target_display_path TEXT NOT NULL DEFAULT '',
                rel_path TEXT NOT NULL DEFAULT '',
                rel_dir TEXT NOT NULL DEFAULT '',
                batch_id TEXT NOT NULL DEFAULT '',
                batch_name TEXT NOT NULL DEFAULT '',
                size INTEGER NOT NULL DEFAULT 0,
                uploaded_bytes INTEGER NOT NULL DEFAULT 0,
                status TEXT NOT NULL DEFAULT 'success',
                message TEXT NOT NULL DEFAULT '',
                error TEXT NOT NULL DEFAULT '',
                created_at INTEGER NOT NULL DEFAULT 0,
                updated_at INTEGER NOT NULL DEFAULT 0
             );
             CREATE INDEX IF NOT EXISTS idx_upload_records_task ON upload_records(task_id);
             CREATE INDEX IF NOT EXISTS idx_upload_records_created ON upload_records(created_at);",
        )?;
        tracing::info!("upload records store ready: {}", path.display());
        Ok(Self { conn: Mutex::new(conn) })
    }

    pub fn add(&self, r: &NewUploadRecord) -> rusqlite::Result<i64> {
        let now = chrono::Utc::now().timestamp();
        let created = if r.created_at > 0 { r.created_at } else { now };
        let updated = if r.updated_at > 0 { r.updated_at } else { created };
        let conn = self.conn.lock();
        conn.execute(
            "INSERT INTO upload_records(
                task_id, account_id, account_name, driver_type, file_name,
                target_path, target_display_path, rel_path, rel_dir,
                batch_id, batch_name, size, uploaded_bytes, status, message, error,
                created_at, updated_at
             ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            params![
                r.task_id,
                r.account_id,
                r.account_name,
                r.driver_type,
                r.file_name,
                r.target_path,
                r.target_display_path,
                r.rel_path,
                r.rel_dir,
                r.batch_id,
                r.batch_name,
                r.size,
                r.uploaded_bytes,
                r.status,
                r.message.chars().take(500).collect::<String>(),
                r.error.chars().take(1000).collect::<String>(),
                created,
                updated,
            ],
        )?;
        let id = conn.last_insert_rowid();
        // 控制数据库体积：只保留最近 2000 条记录。
        let _ = conn.execute(
            "DELETE FROM upload_records WHERE id NOT IN (SELECT id FROM upload_records ORDER BY id DESC LIMIT 2000)",
            [],
        );
        Ok(id)
    }

    pub fn list(&self, limit: usize) -> Vec<Value> {
        let limit = limit.clamp(1, 2000);
        let conn = self.conn.lock();
        let mut out = Vec::new();
        if let Ok(mut stmt) = conn.prepare(
            "SELECT * FROM upload_records ORDER BY created_at DESC, id DESC LIMIT ?",
        ) {
            if let Ok(rows) = stmt.query_map(params![limit as i64], row_to_json) {
                out.extend(rows.filter_map(Result::ok));
            }
        }
        out
    }

    pub fn delete_by_task_id(&self, task_id: &str) -> rusqlite::Result<bool> {
        let conn = self.conn.lock();
        Ok(conn.execute(
            "DELETE FROM upload_records WHERE task_id=?",
            params![task_id],
        )? > 0)
    }

    /// scope: done / success / failed / all
    pub fn clear(&self, scope: &str) -> rusqlite::Result<usize> {
        let conn = self.conn.lock();
        let sql = match scope {
            "success" => "DELETE FROM upload_records WHERE status IN ('success','skipped')",
            "failed" => "DELETE FROM upload_records WHERE status IN ('failed','canceled','cancelled')",
            "all" => "DELETE FROM upload_records",
            _ => "DELETE FROM upload_records WHERE status IN ('success','skipped','failed','canceled','cancelled')",
        };
        Ok(conn.execute(sql, [])?)
    }
}
