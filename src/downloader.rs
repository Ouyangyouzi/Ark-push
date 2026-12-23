use crate::config::Config;
use crate::litepan::LitePanPool;
use crate::record_retention::RecordRetention;
use parking_lot::Mutex;
use rusqlite::{params, Connection, OptionalExtension, Row};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, BufReader};
use tokio::sync::Notify;

pub const DEFAULT_MAX_RETRIES: usize = 2;
pub const MAX_RETRIES_CAP: usize = 10;

/// 后端 HLS(m3u8) 下载器：任务持久化在 downloader.db，
/// 由容器内 FFmpeg 负责实际拉流、AES-128 解密与封装成 mp4。
pub struct DownloadStore {
    conn: Mutex<Connection>,
    cfg: Config,
    http: reqwest::Client,
    pool: Arc<LitePanPool>,
    gate: Arc<Gate>,
    cancels: Mutex<HashMap<String, Arc<Notify>>>,
    reserved_paths: Mutex<std::collections::HashSet<PathBuf>>,
    max_retries: AtomicUsize,
    record_retention: Mutex<RecordRetention>,
}

struct PathReservation {
    store: Arc<DownloadStore>,
    path: PathBuf,
}

impl Drop for PathReservation {
    fn drop(&mut self) {
        self.store.reserved_paths.lock().remove(&self.path);
    }
}

struct GateState {
    active: usize,
    limit: usize,
}

struct Gate {
    state: Mutex<GateState>,
    notify: Notify,
}

struct GateGuard {
    gate: Arc<Gate>,
}

impl Gate {
    fn new(limit: usize) -> Self {
        Self {
            state: Mutex::new(GateState { active: 0, limit: limit.clamp(1, 8) }),
            notify: Notify::new(),
        }
    }

    fn limit(&self) -> usize {
        self.state.lock().limit
    }

    fn set_limit(&self, limit: usize) {
        {
            let mut st = self.state.lock();
            st.limit = limit.clamp(1, 8);
        }
        self.notify.notify_waiters();
    }

    async fn acquire(self: &Arc<Self>) -> GateGuard {
        loop {
            let notified = self.notify.notified();
            tokio::pin!(notified);
            let _ = notified.as_mut().enable();
            {
                let mut st = self.state.lock();
                if st.active < st.limit {
                    st.active += 1;
                    return GateGuard { gate: self.clone() };
                }
            }
            notified.await;
        }
    }
}

impl Drop for GateGuard {
    fn drop(&mut self) {
        {
            let mut st = self.gate.state.lock();
            st.active = st.active.saturating_sub(1);
        }
        self.gate.notify.notify_waiters();
    }
}

struct TaskInputs {
    url: String,
    title: String,
    referer: String,
    origin: String,
    ck_header: String,
    user_agent: String,
    audio_url: String,
    save_dir: String,
    target: Value,
}

enum UploadOutcome {
    Ok(String),
    Cancelled,
    Err(String),
}

enum AttemptOutcome {
    Done,
    Retry,
}

fn value_id_str(v: Option<&Value>) -> Option<String> {
    match v? {
        Value::String(s) if !s.is_empty() => Some(s.clone()),
        Value::Number(n) => Some(n.to_string()),
        _ => None,
    }
}

/// M3U8 记录按保存文件夹折叠：返回稳定的文件夹分组 key 和展示名称。
fn task_folder_meta(
    kind: &str,
    account_id: i64,
    account_name: &str,
    target_path: &str,
    save_dir: &str,
) -> (String, String) {
    let norm_path = target_path
        .replace('\\', "/")
        .trim_matches('/')
        .to_string();
    let path_base = norm_path
        .split('/')
        .filter(|s| !s.is_empty())
        .last()
        .unwrap_or("")
        .to_string();
    let dir_clean = save_dir.replace('\\', "/").trim_matches('/').to_string();
    let dir_base = dir_clean
        .split('/')
        .filter(|s| !s.is_empty())
        .last()
        .unwrap_or("")
        .to_string();
    let name = if !path_base.is_empty() {
        path_base
    } else if kind == "engine" && !account_name.trim().is_empty() {
        format!("{} / 根目录", account_name.trim())
    } else if !dir_base.is_empty() {
        dir_base
    } else {
        "根目录".to_string()
    };
    let key = if kind == "engine" && account_id > 0 {
        format!("engine:{account_id}:{norm_path}")
    } else if kind == "local" && account_id == -2 {
        format!("local:{account_id}:{norm_path}")
    } else if !dir_clean.is_empty() {
        format!("dir:{dir_clean}")
    } else {
        format!("dir:{norm_path}")
    };
    (key, name)
}

fn row_to_json(row: &Row<'_>) -> rusqlite::Result<Value> {
    let id: String = row.get("id")?;
    let target_raw: String = row.get("target_json").unwrap_or_default();
    let target: Value = serde_json::from_str(&target_raw).unwrap_or_else(|_| json!({}));
    let remote_path: String = row.get("remote_path").unwrap_or_default();
    let save_dir: String = row.get("save_dir")?;
    let target_kind = target.get("kind").and_then(Value::as_str).unwrap_or("");
    let target_account_id = target.get("account_id").and_then(Value::as_i64).unwrap_or(0);
    let target_account_name = target.get("account_name").and_then(Value::as_str).unwrap_or("");
    let target_path = target.get("path").and_then(Value::as_str).unwrap_or("");
    let (folder_key, folder_name) = task_folder_meta(
        target_kind,
        target_account_id,
        target_account_name,
        target_path,
        &save_dir,
    );
    let author_name: String = row.get::<_, String>("author_name").unwrap_or_default();
    let task_max_retries: i64 = row.get::<_, i64>("max_retries").unwrap_or(-1);
    Ok(json!({
        "id": id,
        "url": row.get::<_, String>("url")?,
        "referer": row.get::<_, String>("referer").unwrap_or_default(),
        "title": row.get::<_, String>("title")?,
        "file_name": row.get::<_, String>("file_name")?,
        "output_path": row.get::<_, String>("output_path")?,
        "status": row.get::<_, String>("status")?,
        "progress": row.get::<_, f64>("progress")?,
        "size": row.get::<_, i64>("size")?,
        "speed": row.get::<_, i64>("speed")?,
        "total_duration": row.get::<_, f64>("total_duration")?,
        "error": row.get::<_, String>("error")?,
        "created_at": row.get::<_, i64>("created_at")?,
        "updated_at": row.get::<_, i64>("updated_at")?,
        "started_at": row.get::<_, i64>("started_at")?,
        "finished_at": row.get::<_, i64>("finished_at")?,
        "file_url": if remote_path.is_empty() { format!("/api/downloader/tasks/{id}/file") } else { String::new() },
        "save_dir": save_dir,
        "target_kind": target_kind,
        "target_account_id": target_account_id,
        "target_account_name": target_account_name,
        "target_path": target_path,
        "folder_key": folder_key,
        "folder_name": folder_name,
        "author_name": author_name,
        "remote_path": remote_path,
        "uploaded": !remote_path.is_empty(),
        "retries": row.get::<_, i64>("retries").unwrap_or(0),
        "max_retries": task_max_retries,
    }))
}

/// 重试成功后，用成功记录替换同一作品之前留下的失败/取消记录：
/// 同 URL、标题、作者与目标目录的旧失败/取消行会被清理（只删记录行，不删除视频文件）。
fn purge_failed_duplicates_locked(conn: &Connection) -> usize {
    conn.execute(
        "DELETE FROM download_tasks
         WHERE status IN ('error','cancelled')
           AND EXISTS (
             SELECT 1 FROM download_tasks c
             WHERE c.status = 'completed'
               AND c.id <> download_tasks.id
               AND c.url = download_tasks.url
               AND c.title = download_tasks.title
               AND COALESCE(c.author_name, '') = COALESCE(download_tasks.author_name, '')
               AND COALESCE(c.target_json, '') = COALESCE(download_tasks.target_json, '')
           )",
        [],
    )
    .unwrap_or(0)
}

/// 删除失败/取消任务残留的未完成输出文件（避免无效视频留在目标目录）。
fn remove_failed_output_file(path: &str) -> bool {
    let p = path.trim();
    if p.is_empty() {
        return false;
    }
    std::fs::remove_file(p).is_ok()
}

/// 启动时清理历史失败/取消任务留下的输出文件，并清空这些任务的 output_path。
fn cleanup_failed_output_files_locked(conn: &Connection) -> usize {
    let rows: Vec<(String, String)> = {
        let Ok(mut stmt) = conn.prepare(
            "SELECT id, output_path FROM download_tasks
             WHERE status IN ('error','cancelled') AND COALESCE(output_path,'') <> ''",
        ) else {
            return 0;
        };
        stmt.query_map([], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, String>(1).unwrap_or_default()))
        })
        .map(|it| it.filter_map(Result::ok).collect())
        .unwrap_or_default()
    };
    let mut removed = 0usize;
    for (id, path) in rows {
        if remove_failed_output_file(&path) {
            removed += 1;
        }
        let _ = conn.execute(
            "UPDATE download_tasks SET output_path='' WHERE id=?1",
            params![id],
        );
    }
    removed
}

/// 自动清理超出保留条数的已完成/失败/取消记录，只删除记录行，不删除已下载的视频文件。
fn prune_records_locked(conn: &Connection, retention: &RecordRetention) -> usize {
    if retention.is_off() {
        return 0;
    }
    let limit = retention.limit.clamp(1, 1000) as i64;
    if retention.mode == "per_user" {
        let authors: Vec<String> = conn
            .prepare("SELECT DISTINCT COALESCE(TRIM(author_name), '') FROM download_tasks")
            .and_then(|mut stmt| {
                stmt.query_map([], |r| r.get::<_, String>(0))
                    .map(|it| it.filter_map(Result::ok).collect())
            })
            .unwrap_or_default();
        let mut deleted = 0usize;
        for author in authors {
            let active: i64 = conn
                .query_row(
                    "SELECT COUNT(*) FROM download_tasks WHERE COALESCE(TRIM(author_name), '')=?1 AND status NOT IN ('completed','error','cancelled')",
                    params![author],
                    |r| r.get(0),
                )
                .unwrap_or(0);
            let allowed = (limit - active.max(0)).max(0);
            let n = conn
                .execute(
                    "DELETE FROM download_tasks
                     WHERE COALESCE(TRIM(author_name), '')=?1
                       AND status IN ('completed','error','cancelled')
                       AND id NOT IN (
                         SELECT id FROM download_tasks
                         WHERE COALESCE(TRIM(author_name), '')=?1
                           AND status IN ('completed','error','cancelled')
                         ORDER BY created_at DESC, id DESC LIMIT ?2
                       )",
                    params![author, allowed],
                )
                .unwrap_or(0);
            deleted += n;
        }
        return deleted;
    }
    let active: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM download_tasks WHERE status NOT IN ('completed','error','cancelled')",
            [],
            |r| r.get(0),
        )
        .unwrap_or(0);
    let allowed = (limit - active.max(0)).max(0);
    conn.execute(
        "DELETE FROM download_tasks
         WHERE status IN ('completed','error','cancelled')
           AND id NOT IN (
             SELECT id FROM download_tasks
             WHERE status IN ('completed','error','cancelled')
             ORDER BY created_at DESC, id DESC LIMIT ?1
           )",
        params![allowed],
    )
    .unwrap_or(0)
}

fn sanitize_file_name(title: &str) -> String {
    let mut cleaned = String::new();
    for ch in title.chars() {
        if ch.is_control() {
            cleaned.push(' ');
        } else if matches!(ch, '\\' | '/' | ':' | '*' | '?' | '"' | '<' | '>' | '|') {
            cleaned.push('_');
        } else {
            cleaned.push(ch);
        }
    }
    let trimmed = cleaned
        .trim()
        .trim_end_matches(|c| c == '.' || c == ' ')
        .trim()
        .to_string();
    let mut out = String::new();
    let mut bytes = 0usize;
    for ch in trimmed.chars() {
        let b = ch.len_utf8();
        if bytes + b > 150 {
            break;
        }
        out.push(ch);
        bytes += b;
    }
    let out = out
        .trim()
        .trim_end_matches(|c| c == '.' || c == ' ')
        .trim()
        .to_string();
    if out.is_empty() || out == "." || out == ".." {
        format!("video_{}", chrono::Utc::now().timestamp())
    } else {
        out
    }
}

impl DownloadStore {
    fn reserve_output_path(&self, dir: &Path, stem: &str, ext: &str) -> PathBuf {
        let mut reserved = self.reserved_paths.lock();
        let first = dir.join(format!("{stem}.{ext}"));
        if !first.exists() && !reserved.contains(&first) {
            reserved.insert(first.clone());
            return first;
        }
        for n in 1..1000 {
            let p = dir.join(format!("{stem} ({n}).{ext}"));
            if !p.exists() && !reserved.contains(&p) {
                reserved.insert(p.clone());
                return p;
            }
        }
        let p = dir.join(format!("{stem}_{}.{ext}", chrono::Utc::now().timestamp_millis()));
        reserved.insert(p.clone());
        p
    }
}

fn clean_header_value(raw: &str) -> String {
    raw.replace(['\r', '\n'], " ").trim().to_string()
}

fn ffmpeg_headers(inputs: &TaskInputs) -> String {
    let mut headers = String::new();
    if !inputs.referer.is_empty() {
        headers.push_str(&format!("Referer: {}\r\n", clean_header_value(&inputs.referer)));
    }
    if !inputs.origin.is_empty() {
        headers.push_str(&format!("Origin: {}\r\n", clean_header_value(&inputs.origin)));
    }
    if !inputs.ck_header.is_empty() {
        headers.push_str(&format!("Cookie: {}\r\n", clean_header_value(&inputs.ck_header)));
    }
    headers
}

async fn looks_like_mp4(path: &Path) -> bool {
    let Ok(mut f) = tokio::fs::File::open(path).await else {
        return false;
    };
    let mut head = [0u8; 12];
    if f.read_exact(&mut head).await.is_err() {
        return false;
    }
    &head[4..8] == b"ftyp"
}

fn stderr_tail(text: &str) -> String {
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return String::new();
    }
    let tail: String = trimmed
        .chars()
        .rev()
        .take(300)
        .collect::<Vec<char>>()
        .into_iter()
        .rev()
        .collect();
    tail.replace(['\r', '\n'], " ").trim().to_string()
}

async fn fetch_text(
    client: &reqwest::Client,
    url: &str,
    inputs: &TaskInputs,
) -> Result<(String, String), String> {
    let mut req = client.get(url);
    if !inputs.user_agent.is_empty() {
        req = req.header(reqwest::header::USER_AGENT, clean_header_value(&inputs.user_agent));
    }
    if !inputs.referer.is_empty() {
        req = req.header(reqwest::header::REFERER, clean_header_value(&inputs.referer));
    }
    if !inputs.origin.is_empty() {
        req = req.header("Origin", clean_header_value(&inputs.origin));
    }
    if !inputs.ck_header.is_empty() {
        req = req.header(reqwest::header::COOKIE, clean_header_value(&inputs.ck_header));
    }
    let resp = req.send().await.map_err(|e| e.to_string())?;
    let final_url = resp.url().to_string();
    let text = resp.text().await.map_err(|e| e.to_string())?;
    Ok((final_url, text))
}

/// 仅用于估算进度：从 m3u8 中累加 EXTINF 时长，失败不影响下载。
async fn probe_duration(client: &reqwest::Client, inputs: &TaskInputs) -> f64 {
    let Ok((base_url, text)) = fetch_text(client, &inputs.url, inputs).await else {
        return 0.0;
    };
    let mut playlist = text;
    if playlist.contains("#EXT-X-STREAM-INF") {
        let mut variant: Option<String> = None;
        let mut lines = playlist.lines();
        while let Some(line) = lines.next() {
            if line.trim().starts_with("#EXT-X-STREAM-INF") {
                if let Some(next) = lines.next() {
                    let next = next.trim();
                    if !next.is_empty() && !next.starts_with('#') {
                        variant = Some(next.to_string());
                        break;
                    }
                }
            }
        }
        let Some(v) = variant else { return 0.0 };
        let resolved = url::Url::parse(&base_url)
            .ok()
            .and_then(|b| b.join(&v).ok())
            .map(|u| u.to_string())
            .unwrap_or(v);
        let Ok((_, text2)) = fetch_text(client, &resolved, inputs).await else {
            return 0.0;
        };
        playlist = text2;
    }
    let mut total = 0.0_f64;
    for line in playlist.lines() {
        if let Some(rest) = line.trim().strip_prefix("#EXTINF:") {
            let num = rest.split(',').next().unwrap_or("").trim();
            if let Ok(v) = num.parse::<f64>() {
                total += v;
            }
        }
    }
    total
}

impl DownloadStore {
    pub fn new(
        cfg: Config,
        pool: Arc<LitePanPool>,
        initial_limit: usize,
        initial_max_retries: usize,
    ) -> rusqlite::Result<Self> {
        std::fs::create_dir_all(&cfg.state_dir).ok();
        let db_path = Path::new(&cfg.state_dir).join("downloader.db");
        let conn = Connection::open(&db_path)?;
        conn.execute_batch(
            "PRAGMA journal_mode=WAL;
             CREATE TABLE IF NOT EXISTS download_tasks (
                id TEXT PRIMARY KEY,
                url TEXT NOT NULL,
                title TEXT NOT NULL DEFAULT '',
                file_name TEXT NOT NULL DEFAULT '',
                output_path TEXT NOT NULL DEFAULT '',
                status TEXT NOT NULL DEFAULT 'queued',
                progress REAL NOT NULL DEFAULT 0,
                size INTEGER NOT NULL DEFAULT 0,
                speed INTEGER NOT NULL DEFAULT 0,
                total_duration REAL NOT NULL DEFAULT 0,
                error TEXT NOT NULL DEFAULT '',
                referer TEXT NOT NULL DEFAULT '',
                origin TEXT NOT NULL DEFAULT '',
                cookie TEXT NOT NULL DEFAULT '',
                user_agent TEXT NOT NULL DEFAULT '',
                audio_url TEXT NOT NULL DEFAULT '',
                save_dir TEXT NOT NULL DEFAULT '',
                target_json TEXT NOT NULL DEFAULT '',
                remote_path TEXT NOT NULL DEFAULT '',
                retries INTEGER NOT NULL DEFAULT 0,
                author_name TEXT NOT NULL DEFAULT '',
                max_retries INTEGER NOT NULL DEFAULT -1,
                created_at INTEGER NOT NULL DEFAULT 0,
                updated_at INTEGER NOT NULL DEFAULT 0,
                started_at INTEGER NOT NULL DEFAULT 0,
                finished_at INTEGER NOT NULL DEFAULT 0
             );
             CREATE INDEX IF NOT EXISTS idx_download_tasks_status ON download_tasks(status);
             CREATE INDEX IF NOT EXISTS idx_download_tasks_created ON download_tasks(created_at);",
        )?;
        let cols: Vec<String> = conn
            .prepare("PRAGMA table_info(download_tasks)")?
            .query_map([], |r| r.get::<_, String>(1))?
            .filter_map(Result::ok)
            .collect();
        if !cols.iter().any(|c| c == "save_dir") {
            let _ = conn.execute(
                "ALTER TABLE download_tasks ADD COLUMN save_dir TEXT NOT NULL DEFAULT ''",
                [],
            );
        }
        if !cols.iter().any(|c| c == "target_json") {
            let _ = conn.execute(
                "ALTER TABLE download_tasks ADD COLUMN target_json TEXT NOT NULL DEFAULT ''",
                [],
            );
        }
        if !cols.iter().any(|c| c == "remote_path") {
            let _ = conn.execute(
                "ALTER TABLE download_tasks ADD COLUMN remote_path TEXT NOT NULL DEFAULT ''",
                [],
            );
        }
        if !cols.iter().any(|c| c == "retries") {
            let _ = conn.execute(
                "ALTER TABLE download_tasks ADD COLUMN retries INTEGER NOT NULL DEFAULT 0",
                [],
            );
        }
        if !cols.iter().any(|c| c == "author_name") {
            let _ = conn.execute(
                "ALTER TABLE download_tasks ADD COLUMN author_name TEXT NOT NULL DEFAULT ''",
                [],
            );
        }
        if !cols.iter().any(|c| c == "max_retries") {
            let _ = conn.execute(
                "ALTER TABLE download_tasks ADD COLUMN max_retries INTEGER NOT NULL DEFAULT -1",
                [],
            );
        }
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(20))
            .build()
            .unwrap_or_else(|_| reqwest::Client::new());
        let limit = initial_limit.clamp(1, 8);
        let max_retries = initial_max_retries.min(MAX_RETRIES_CAP);
        let cleaned_outputs = cleanup_failed_output_files_locked(&conn);
        if cleaned_outputs > 0 {
            tracing::info!(
                "downloader removed {} leftover failed output file(s)",
                cleaned_outputs
            );
        }
        let purged_duplicates = purge_failed_duplicates_locked(&conn);
        if purged_duplicates > 0 {
            tracing::info!(
                "downloader removed {} old failed record(s) replaced by completed retry",
                purged_duplicates
            );
        }
        tracing::info!(
            "downloader store ready: {} (download dir {}, concurrency {}, max retries {})",
            db_path.display(),
            cfg.download_dir_resolved(),
            limit,
            max_retries
        );
        Ok(Self {
            conn: Mutex::new(conn),
            cfg,
            http,
            pool,
            gate: Arc::new(Gate::new(limit)),
            cancels: Mutex::new(HashMap::new()),
            reserved_paths: Mutex::new(std::collections::HashSet::new()),
            max_retries: AtomicUsize::new(max_retries),
            record_retention: Mutex::new(RecordRetention::default()),
        })
    }

    pub fn submit(self: &Arc<Self>, payload: &Value, target: &Value) -> Result<String, String> {
        let url = payload
            .get("url")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_string();
        if url.is_empty() {
            return Err("缺少 url".into());
        }
        if !(url.starts_with("http://") || url.starts_with("https://")) {
            return Err("url 必须以 http:// 或 https:// 开头".into());
        }
        let title_raw = payload
            .get("title")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_string();
        let now = chrono::Utc::now().timestamp();
        let title = if title_raw.is_empty() {
            format!("video_{now}")
        } else {
            title_raw
        };
        let field = |key: &str| -> String {
            payload
                .get(key)
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim()
                .to_string()
        };
        let referer = field("referer");
        let origin = field("origin");
        let cookie = payload
            .get("cookie")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let user_agent = field("user_agent");
        let audio_url = field("audio_url");
        let mut author_name = field("author_name");
        if author_name.is_empty() {
            author_name = field("author");
        }
        let task_max_retries: i64 = payload
            .get("max_retries")
            .and_then(|v| {
                v.as_i64()
                    .or_else(|| v.as_str().and_then(|s| s.trim().parse::<i64>().ok()))
            })
            .filter(|n| (0..=10).contains(n))
            .unwrap_or(-1);
        let target_json = serde_json::to_string(target).unwrap_or_else(|_| "{}".to_string());
        let target_kind = target.get("kind").and_then(Value::as_str).unwrap_or("local_dir");
        let save_dir = if target_kind == "engine" {
            self.cfg.download_dir_resolved()
        } else {
            let resolved = target.get("resolved_dir").and_then(Value::as_str).unwrap_or("").trim();
            if resolved.is_empty() { self.cfg.download_dir_resolved() } else { resolved.to_string() }
        };
        let file_name = sanitize_file_name(&title);
        let id = uuid::Uuid::new_v4().simple().to_string()[..12].to_string();
        {
            let conn = self.conn.lock();
            conn.execute(
                "INSERT INTO download_tasks(id,url,title,file_name,status,referer,origin,cookie,user_agent,audio_url,save_dir,target_json,author_name,max_retries,created_at,updated_at)
                 VALUES (?1,?2,?3,?4,'queued',?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?14)",
                params![
                    id,
                    url,
                    title,
                    file_name,
                    referer,
                    origin,
                    cookie,
                    user_agent,
                    audio_url,
                    save_dir,
                    target_json,
                    author_name,
                    task_max_retries,
                    now
                ],
            )
            .map_err(|e| e.to_string())?;
            self.prune_conn(&conn);
        }
        self.spawn_run(id.clone());
        Ok(id)
    }

    fn spawn_run(self: &Arc<Self>, id: String) {
        let notify = Arc::new(Notify::new());
        self.cancels.lock().insert(id.clone(), notify.clone());
        let me = self.clone();
        tokio::spawn(async move {
            me.run(id, notify).await;
        });
    }

    /// 查询指定作者当前仍在进行中的下载任务（同一作者/订阅严格串行，避免并发下载打乱文章顺序）。
    pub fn active_task_id_for_author(&self, author_name: &str) -> Option<String> {
        let author = author_name.trim();
        if author.is_empty() {
            return None;
        }
        let conn = self.conn.lock();
        conn.query_row(
            "SELECT id FROM download_tasks WHERE TRIM(author_name)=?1 AND status IN ('queued','downloading','merging','uploading') ORDER BY created_at DESC, id DESC LIMIT 1",
            params![author],
            |r| r.get::<_, String>(0),
        )
        .optional()
        .ok()
        .flatten()
    }

    pub fn concurrency(&self) -> usize {
        self.gate.limit()
    }

    pub fn set_concurrency(&self, limit: usize) {
        self.gate.set_limit(limit);
        tracing::info!("downloader concurrency set to {}", self.gate.limit());
    }

    pub fn max_retries(&self) -> usize {
        self.max_retries.load(Ordering::Relaxed)
    }

    pub fn set_max_retries(&self, retries: usize) {
        let retries = retries.min(MAX_RETRIES_CAP);
        self.max_retries.store(retries, Ordering::Relaxed);
        tracing::info!("downloader max retries set to {}", retries);
    }

    pub fn record_retention(&self) -> RecordRetention {
        self.record_retention.lock().clone()
    }

    pub fn set_record_retention(&self, retention: RecordRetention) -> usize {
        let retention = retention.normalized();
        {
            *self.record_retention.lock() = retention.clone();
        }
        let deleted = {
            let conn = self.conn.lock();
            prune_records_locked(&conn, &retention)
        };
        tracing::info!(
            "downloader record retention set to {} (mode={}, limit={}), pruned {} old records",
            retention.summary(),
            retention.mode,
            retention.limit,
            deleted
        );
        deleted
    }

    fn prune_conn(&self, conn: &Connection) -> usize {
        let retention = self.record_retention.lock().clone();
        prune_records_locked(conn, &retention)
    }

    fn prune_now(&self) -> usize {
        let retention = self.record_retention.lock().clone();
        if retention.is_off() {
            return 0;
        }
        let conn = self.conn.lock();
        prune_records_locked(&conn, &retention)
    }

    /// 容器异常重启后：未完成任务自动恢复；中断过的下载任务消耗一次重试额度后自动重新开始。
    pub fn resume_after_restart(self: &Arc<Self>) {
        let now = chrono::Utc::now().timestamp();
        let global_max_retries = self.max_retries() as i64;
        let rows: Vec<(String, String, i64, String, i64)> = {
            let conn = self.conn.lock();
            let Ok(mut stmt) = conn.prepare(
                "SELECT id, status, retries, output_path, max_retries FROM download_tasks WHERE status IN ('queued','downloading','merging','uploading') ORDER BY created_at ASC, id ASC",
            ) else {
                return;
            };
            stmt.query_map([], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get::<_, i64>(2).unwrap_or(0), r.get(3).unwrap_or_default(), r.get::<_, i64>(4).unwrap_or(-1)))
            })
            .map(|it| it.filter_map(Result::ok).collect())
            .unwrap_or_default()
        };
        for (id, status, retries, output_path, task_max_retries) in rows {
            let max_retries = if task_max_retries >= 0 { task_max_retries } else { global_max_retries };
            let interrupted = status != "queued";
            if interrupted {
                if retries >= max_retries {
                    let msg = format!("服务重启，任务已中断，已自动重试 {} 次仍失败", retries);
                    {
                        let conn = self.conn.lock();
                        let _ = conn.execute(
                            "UPDATE download_tasks SET status='error', error=?1, output_path='', speed=0, updated_at=?2, finished_at=?2 WHERE id=?3 AND status IN ('queued','downloading','merging','uploading')",
                            params![msg, now, id],
                        );
                    }
                    if !output_path.is_empty() {
                        remove_failed_output_file(&output_path);
                    }
                    tracing::warn!("[downloader {id}] restart recovery failed after {retries} retries");
                    continue;
                }
                let next = retries + 1;
                {
                    let conn = self.conn.lock();
                    let _ = conn.execute(
                        "UPDATE download_tasks SET retries=?1, status='queued', progress=0, size=0, speed=0, error='', output_path='', started_at=0, finished_at=0, updated_at=?2 WHERE id=?3 AND status IN ('queued','downloading','merging','uploading')",
                        params![next, now, id],
                    );
                }
                if !output_path.is_empty() {
                    remove_failed_output_file(&output_path);
                }
                tracing::warn!(
                    "[downloader {id}] interrupted by restart ({}), auto retry {}/{}",
                    status,
                    next,
                    max_retries
                );
            } else {
                let conn = self.conn.lock();
                let _ = conn.execute(
                    "UPDATE download_tasks SET progress=0, size=0, speed=0, error='', started_at=0, finished_at=0, updated_at=?1 WHERE id=?2 AND status='queued'",
                    params![now, id],
                );
                tracing::info!("[downloader {id}] resuming queued task after restart");
            }
            self.spawn_run(id);
        }
        self.prune_now();
    }

    pub fn get(&self, id: &str) -> Option<Value> {
        let conn = self.conn.lock();
        conn.query_row(
            "SELECT * FROM download_tasks WHERE id=?1",
            params![id],
            row_to_json,
        )
        .optional()
        .ok()
        .flatten()
    }

    pub fn list(&self) -> Vec<Value> {
        let conn = self.conn.lock();
        let Ok(mut stmt) =
            conn.prepare("SELECT * FROM download_tasks ORDER BY created_at DESC, id DESC LIMIT 5000")
        else {
            return Vec::new();
        };
        let rows = stmt.query_map([], row_to_json);
        match rows {
            Ok(it) => it.filter_map(Result::ok).collect(),
            Err(_) => Vec::new(),
        }
    }

    /// 导出下载器任务与设置，供配置备份使用。
    pub fn export_backup(&self) -> Value {
        let conn = self.conn.lock();
        let Ok(mut stmt) = conn.prepare(
            "SELECT id,url,title,file_name,output_path,status,progress,size,speed,total_duration,error,referer,origin,cookie,user_agent,audio_url,save_dir,target_json,remote_path,retries,author_name,max_retries,created_at,updated_at,started_at,finished_at FROM download_tasks ORDER BY created_at DESC, id DESC LIMIT 5000",
        ) else {
            return json!({"tasks": [], "settings": {}});
        };
        let rows = stmt
            .query_map([], |r| {
                Ok(json!({
                    "id": r.get::<_, String>(0)?,
                    "url": r.get::<_, String>(1)?,
                    "title": r.get::<_, String>(2)?,
                    "file_name": r.get::<_, String>(3)?,
                    "output_path": r.get::<_, String>(4)?,
                    "status": r.get::<_, String>(5)?,
                    "progress": r.get::<_, f64>(6)?,
                    "size": r.get::<_, i64>(7)?,
                    "speed": r.get::<_, i64>(8)?,
                    "total_duration": r.get::<_, f64>(9)?,
                    "error": r.get::<_, String>(10)?,
                    "referer": r.get::<_, String>(11)?,
                    "origin": r.get::<_, String>(12)?,
                    "cookie": r.get::<_, String>(13)?,
                    "user_agent": r.get::<_, String>(14)?,
                    "audio_url": r.get::<_, String>(15)?,
                    "save_dir": r.get::<_, String>(16)?,
                    "target_json": r.get::<_, String>(17)?,
                    "remote_path": r.get::<_, String>(18)?,
                    "retries": r.get::<_, i64>(19)?,
                    "author_name": r.get::<_, String>(20)?,
                    "max_retries": r.get::<_, i64>(21)?,
                    "created_at": r.get::<_, i64>(22)?,
                    "updated_at": r.get::<_, i64>(23)?,
                    "started_at": r.get::<_, i64>(24)?,
                    "finished_at": r.get::<_, i64>(25)?,
                }))
            })
            .map(|it| it.flatten().collect::<Vec<Value>>())
            .unwrap_or_default();
        json!({
            "tasks": rows,
            "settings": {
                "concurrency": self.concurrency(),
                "max_retries": self.max_retries(),
                "record_retention": self.record_retention().to_value(),
            }
        })
    }

    /// 从备份恢复下载器任务与设置；备份里未完成的任务标记为中断，避免恢复后卡在处理中。
    pub fn import_backup(&self, data: &Value) -> usize {
        let tasks = data
            .get("tasks")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        let now = chrono::Utc::now().timestamp();
        let mut inserted = 0usize;
        {
            let conn = self.conn.lock();
            for row in tasks {
                let id = row.get("id").and_then(Value::as_str).unwrap_or("").trim();
                if id.is_empty() {
                    continue;
                }
                let mut status = row
                    .get("status")
                    .and_then(Value::as_str)
                    .unwrap_or("error")
                    .to_string();
                let mut error = row
                    .get("error")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                if matches!(
                    status.as_str(),
                    "queued" | "downloading" | "merging" | "uploading"
                ) {
                    status = "error".into();
                    error = "备份恢复的任务已中断，可手动重试".into();
                }
                let res = conn.execute(
                    "INSERT OR REPLACE INTO download_tasks (id,url,title,file_name,output_path,status,progress,size,speed,total_duration,error,referer,origin,cookie,user_agent,audio_url,save_dir,target_json,remote_path,retries,author_name,max_retries,created_at,updated_at,started_at,finished_at) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18,?19,?20,?21,?22,?23,?24,?25,?26)",
                    params![
                        id,
                        row.get("url").and_then(Value::as_str).unwrap_or(""),
                        row.get("title").and_then(Value::as_str).unwrap_or(""),
                        row.get("file_name").and_then(Value::as_str).unwrap_or(""),
                        row.get("output_path").and_then(Value::as_str).unwrap_or(""),
                        status,
                        row.get("progress").and_then(Value::as_f64).unwrap_or(0.0),
                        row.get("size").and_then(Value::as_i64).unwrap_or(0),
                        row.get("speed").and_then(Value::as_i64).unwrap_or(0),
                        row.get("total_duration").and_then(Value::as_f64).unwrap_or(0.0),
                        error,
                        row.get("referer").and_then(Value::as_str).unwrap_or(""),
                        row.get("origin").and_then(Value::as_str).unwrap_or(""),
                        row.get("cookie").and_then(Value::as_str).unwrap_or(""),
                        row.get("user_agent").and_then(Value::as_str).unwrap_or(""),
                        row.get("audio_url").and_then(Value::as_str).unwrap_or(""),
                        row.get("save_dir").and_then(Value::as_str).unwrap_or(""),
                        row.get("target_json").and_then(Value::as_str).unwrap_or(""),
                        row.get("remote_path").and_then(Value::as_str).unwrap_or(""),
                        row.get("retries").and_then(Value::as_i64).unwrap_or(0),
                        row.get("author_name").and_then(Value::as_str).unwrap_or(""),
                        row.get("max_retries").and_then(Value::as_i64).unwrap_or(-1),
                        row.get("created_at").and_then(Value::as_i64).unwrap_or(now),
                        row.get("updated_at").and_then(Value::as_i64).unwrap_or(now),
                        row.get("started_at").and_then(Value::as_i64).unwrap_or(0),
                        row.get("finished_at").and_then(Value::as_i64).unwrap_or(0),
                    ],
                );
                if res.is_ok() {
                    inserted += 1;
                }
            }
        }
        if let Some(s) = data.get("settings") {
            if let Some(n) = s.get("concurrency").and_then(Value::as_u64) {
                self.set_concurrency(n as usize);
            }
            if let Some(n) = s.get("max_retries").and_then(Value::as_u64) {
                self.set_max_retries(n as usize);
            }
            if let Some(raw) = s.get("record_retention") {
                if let Ok(retention) = RecordRetention::from_value(raw) {
                    self.set_record_retention(retention);
                }
            }
        }
        inserted
    }

    pub fn stats(&self) -> Value {
        let mut out = serde_json::Map::new();
        let mut total = 0i64;
        for status in [
            "queued",
            "downloading",
            "merging",
            "uploading",
            "completed",
            "error",
            "cancelled",
        ] {
            let count: i64 = {
                let conn = self.conn.lock();
                conn.query_row(
                    "SELECT COUNT(*) FROM download_tasks WHERE status=?1",
                    params![status],
                    |r| r.get(0),
                )
                .unwrap_or(0)
            };
            total += count;
            out.insert(status.to_string(), json!(count));
        }
        out.insert("total".into(), json!(total));
        Value::Object(out)
    }

    pub fn cancel(&self, id: &str) -> bool {
        let now = chrono::Utc::now().timestamp();
        let changed = {
            let conn = self.conn.lock();
            conn.execute(
                "UPDATE download_tasks SET status='cancelled', error='已取消', updated_at=?1, finished_at=?1
                 WHERE id=?2 AND status IN ('queued','downloading','merging','uploading')",
                params![now, id],
            )
            .unwrap_or(0)
                > 0
        };
        if let Some(n) = self.cancels.lock().get(id) {
            n.notify_one();
        }
        if changed {
            self.prune_now();
        }
        changed
    }

    pub fn delete(&self, id: &str) -> bool {
        self.cancel(id);
        let output_path: Option<String> = {
            let conn = self.conn.lock();
            let path = conn
                .query_row(
                    "SELECT output_path FROM download_tasks WHERE id=?1",
                    params![id],
                    |r| r.get::<_, String>(0),
                )
                .optional()
                .ok()
                .flatten();
            let removed = conn
                .execute("DELETE FROM download_tasks WHERE id=?1", params![id])
                .unwrap_or(0)
                > 0;
            if removed {
                path
            } else {
                None
            }
        };
        self.cancels.lock().remove(id);
        if let Some(path) = output_path {
            if !path.is_empty() {
                let _ = std::fs::remove_file(&path);
            }
        }
        true
    }

    fn load_inputs(&self, id: &str) -> Option<TaskInputs> {
        let conn = self.conn.lock();
        conn.query_row(
            "SELECT url,title,referer,origin,cookie,user_agent,audio_url,save_dir,target_json FROM download_tasks WHERE id=?1",
            params![id],
            |r| {
                let ck_header: String = r.get(4)?;
                Ok(TaskInputs {
                    url: r.get(0)?,
                    title: r.get(1)?,
                    referer: r.get(2)?,
                    origin: r.get(3)?,
                    ck_header,
                    user_agent: r.get(5)?,
                    audio_url: r.get(6)?,
                    save_dir: r.get(7)?,
                    target: {
                        let raw: String = r.get(8).unwrap_or_default();
                        serde_json::from_str(&raw).unwrap_or_else(|_| json!({}))
                    },
                })
            },
        )
        .optional()
        .ok()
        .flatten()
    }

    fn mark_started(&self, id: &str, file_name: &str, output_path: &str) {
        let now = chrono::Utc::now().timestamp();
        let conn = self.conn.lock();
        let _ = conn.execute(
            "UPDATE download_tasks SET status='downloading', file_name=?1, output_path=?2, progress=0, size=0, speed=0, error='', started_at=?3, updated_at=?3 WHERE id=?4 AND status='queued'",
            params![file_name, output_path, now, id],
        );
    }

    fn set_duration(&self, id: &str, duration: f64) {
        let conn = self.conn.lock();
        let _ = conn.execute(
            "UPDATE download_tasks SET total_duration=?1 WHERE id=?2",
            params![duration, id],
        );
    }

    fn save_progress(&self, id: &str, progress: f64, size: i64, speed: i64) {
        let now = chrono::Utc::now().timestamp();
        let conn = self.conn.lock();
        let _ = conn.execute(
            "UPDATE download_tasks SET progress=?1, size=?2, speed=?3, updated_at=?4 WHERE id=?5 AND status='downloading'",
            params![progress.clamp(0.0, 99.5), size.max(0), speed.max(0), now, id],
        );
    }

    fn finish_completed(&self, id: &str, size: i64) {
        let now = chrono::Utc::now().timestamp();
        let conn = self.conn.lock();
        let _ = conn.execute(
            "UPDATE download_tasks SET status='completed', progress=100, size=?1, speed=0, error='', updated_at=?2, finished_at=?2 WHERE id=?3 AND status IN ('downloading','uploading')",
            params![size.max(0), now, id],
        );
        purge_failed_duplicates_locked(&conn);
        self.prune_conn(&conn);
    }

    /// 任务失败时按设置自动重试：返回 true 表示已重新排队，运行循环会再次尝试。
    fn fail_or_retry(&self, id: &str, message: &str) -> bool {
        let now = chrono::Utc::now().timestamp();
        let global_max_retries = self.max_retries() as i64;
        let conn = self.conn.lock();
        let row: Option<(String, i64, i64, String)> = conn
            .query_row(
                "SELECT status, retries, max_retries, output_path FROM download_tasks WHERE id=?1",
                params![id],
                |r| {
                    Ok((
                        r.get(0)?,
                        r.get::<_, i64>(1).unwrap_or(0),
                        r.get::<_, i64>(2).unwrap_or(-1),
                        r.get::<_, String>(3).unwrap_or_default(),
                    ))
                },
            )
            .optional()
            .ok()
            .flatten();
        let Some((status, retries, task_max_retries, output_path)) = row else {
            return false;
        };
        if !matches!(status.as_str(), "queued" | "downloading" | "uploading") {
            return false;
        }
        let max_retries = if task_max_retries >= 0 { task_max_retries } else { global_max_retries };
        if retries < max_retries {
            let next = retries + 1;
            let _ = conn.execute(
                "UPDATE download_tasks SET retries=?1, status='queued', progress=0, size=0, speed=0, error='', output_path='', started_at=0, finished_at=0, updated_at=?2 WHERE id=?3 AND status=?4",
                params![next, now, id, status],
            );
            drop(conn);
            remove_failed_output_file(&output_path);
            tracing::warn!(
                "[downloader {id}] attempt failed ({message}); auto retry {next}/{max_retries}"
            );
            true
        } else {
            let final_msg = if retries > 0 {
                format!("{message}（已自动重试 {retries} 次）")
            } else {
                message.to_string()
            };
            let _ = conn.execute(
                "UPDATE download_tasks SET status='error', error=?1, output_path='', speed=0, updated_at=?2, finished_at=?2 WHERE id=?3 AND status=?4",
                params![final_msg, now, id, status],
            );
            drop(conn);
            remove_failed_output_file(&output_path);
            self.prune_now();
            false
        }
    }

    fn mark_uploading(&self, id: &str, size: i64) {
        let now = chrono::Utc::now().timestamp();
        let conn = self.conn.lock();
        let _ = conn.execute(
            "UPDATE download_tasks SET status='uploading', progress=99.5, size=?1, speed=0, updated_at=?2 WHERE id=?3 AND status='downloading'",
            params![size.max(0), now, id],
        );
    }

    fn finish_uploaded(&self, id: &str, size: i64, remote_path: &str) {
        let now = chrono::Utc::now().timestamp();
        let conn = self.conn.lock();
        let _ = conn.execute(
            "UPDATE download_tasks SET status='completed', progress=100, size=?1, speed=0, error='', output_path='', remote_path=?2, updated_at=?3, finished_at=?3 WHERE id=?4 AND status IN ('downloading','uploading')",
            params![size.max(0), remote_path, now, id],
        );
        purge_failed_duplicates_locked(&conn);
        self.prune_conn(&conn);
    }

    fn mark_cancelled(&self, id: &str) {
        let now = chrono::Utc::now().timestamp();
        let conn = self.conn.lock();
        let _ = conn.execute(
            "UPDATE download_tasks SET status='cancelled', error='已取消', speed=0, updated_at=?1, finished_at=?1 WHERE id=?2 AND status IN ('queued','downloading','uploading')",
            params![now, id],
        );
        self.prune_conn(&conn);
    }

    async fn upload_to_engine(
        &self,
        target: &Value,
        out_path: &Path,
        file_name: &str,
        cancel: &Arc<Notify>,
    ) -> UploadOutcome {
        let account_id = target.get("account_id").and_then(Value::as_i64).unwrap_or(0);
        if account_id <= 0 {
            return UploadOutcome::Err("无效的网盘账号".into());
        }
        let parent_id = target.get("parent_id").and_then(Value::as_str).unwrap_or("").to_string();
        let target_path = target
            .get("path")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim_matches('/')
            .to_string();
        let display_path = if target_path.is_empty() { "根目录".to_string() } else { target_path.clone() };
        let client = match self.pool.client_for(&Value::Null).await {
            Ok(c) => c,
            Err(e) => return UploadOutcome::Err(format!("存储引擎不可用: {e}")),
        };
        let res = match client
            .upload_file_path(
                account_id,
                &parent_id,
                file_name,
                out_path,
                Some(file_name),
                Some(&display_path),
                Some(file_name),
                None,
                None,
                None,
                None,
                None,
                None,
            )
            .await
        {
            Ok(v) => v,
            Err(e) => return UploadOutcome::Err(e.to_string()),
        };
        let task_id = value_id_str(res.get("task_id"))
            .or_else(|| res.get("result").and_then(|r| r.get("task_id")).and_then(|v| value_id_str(Some(v))))
            .or_else(|| res.get("data").and_then(|r| r.get("task_id")).and_then(|v| value_id_str(Some(v))))
            .unwrap_or_default();
        let remote = if target_path.is_empty() {
            file_name.to_string()
        } else {
            format!("{target_path}/{file_name}")
        };
        if task_id.is_empty() {
            return UploadOutcome::Ok(remote);
        }
        let deadline = Instant::now() + Duration::from_secs(30 * 60);
        loop {
            tokio::select! {
                _ = cancel.notified() => return UploadOutcome::Cancelled,
                _ = tokio::time::sleep(Duration::from_secs(2)) => {}
            }
            if Instant::now() >= deadline {
                return UploadOutcome::Err("云端上传超时(30 分钟)".into());
            }
            let Ok(tasks_val) = client.upload_tasks(account_id).await else {
                continue;
            };
            let list = tasks_val
                .as_array()
                .cloned()
                .or_else(|| tasks_val.get("tasks").and_then(Value::as_array).cloned())
                .or_else(|| tasks_val.get("data").and_then(Value::as_array).cloned())
                .unwrap_or_default();
            for t in list {
                let tid = value_id_str(t.get("task_id"))
                    .or_else(|| value_id_str(t.get("id")))
                    .unwrap_or_default();
                if tid != task_id {
                    continue;
                }
                let status = t.get("status").and_then(Value::as_str).unwrap_or("").to_lowercase();
                match status.as_str() {
                    "success" | "completed" | "done" | "skipped" => return UploadOutcome::Ok(remote),
                    "failed" | "error" | "canceled" | "cancelled" => {
                        let msg = t
                            .get("error")
                            .and_then(Value::as_str)
                            .or_else(|| t.get("message").and_then(Value::as_str))
                            .unwrap_or("云端上传失败");
                        return UploadOutcome::Err(msg.to_string());
                    }
                    _ => {}
                }
            }
        }
    }

    async fn run(self: Arc<Self>, id: String, cancel: Arc<Notify>) {
        loop {
            let permit = self.gate.acquire().await;
            let outcome = self.run_once(&id, &cancel).await;
            drop(permit);
            match outcome {
                AttemptOutcome::Retry => {
                    tokio::select! {
                        _ = cancel.notified() => {
                            self.mark_cancelled(&id);
                            break;
                        }
                        _ = tokio::time::sleep(Duration::from_secs(2)) => {}
                    }
                }
                AttemptOutcome::Done => break,
            }
        }
        self.cancels.lock().remove(&id);
    }

    async fn run_once(self: &Arc<Self>, id: &str, cancel: &Arc<Notify>) -> AttemptOutcome {
        // 排队期间可能已被取消。
        match self.get(id) {
            Some(t) if t.get("status").and_then(Value::as_str) == Some("queued") => {}
            _ => return AttemptOutcome::Done,
        }
        let Some(inputs) = self.load_inputs(id) else {
            return AttemptOutcome::Done;
        };
        let Some(ffmpeg_bin) = crate::ffmpeg::which(&self.cfg.state_dir) else {
            if self.fail_or_retry(id, "尚未安装 FFmpeg，请在「插件 → FFmpeg 运行时」点击安装后再试") {
                return AttemptOutcome::Retry;
            }
            return AttemptOutcome::Done;
        };
        let target = inputs.target.clone();
        let target_kind = target.get("kind").and_then(Value::as_str).unwrap_or("local_dir").to_string();
        let is_engine_target = target_kind == "engine";
        let dir = if is_engine_target {
            PathBuf::from(self.cfg.download_dir_resolved())
        } else {
            let from_target = target.get("resolved_dir").and_then(Value::as_str).unwrap_or("").trim().to_string();
            let configured = if from_target.is_empty() { inputs.save_dir.trim().to_string() } else { from_target };
            if configured.is_empty() {
                PathBuf::from(self.cfg.download_dir_resolved())
            } else {
                PathBuf::from(configured)
            }
        };
        if let Err(e) = tokio::fs::create_dir_all(&dir).await {
            if self.fail_or_retry(id, &format!("创建下载目录失败: {e}")) {
                return AttemptOutcome::Retry;
            }
            return AttemptOutcome::Done;
        }
        let stem = sanitize_file_name(&inputs.title);
        let out_path = self.reserve_output_path(&dir, &stem, "mp4");
        let _out_guard = PathReservation { store: self.clone(), path: out_path.clone() };
        let file_name = out_path
            .file_name()
            .map(|s| s.to_string_lossy().to_string())
            .unwrap_or_else(|| format!("{stem}.mp4"));
        let out_path_str = out_path.to_string_lossy().to_string();
        self.mark_started(id, &file_name, &out_path_str);
        if self
            .get(id)
            .and_then(|t| t.get("status").and_then(Value::as_str).map(|s| s != "downloading"))
            .unwrap_or(true)
        {
            return AttemptOutcome::Done;
        }

        let total_duration = probe_duration(&self.http, &inputs).await;
        if total_duration > 0.0 {
            self.set_duration(id, total_duration);
        }
        tracing::info!(
            "[downloader {id}] start: {} -> {} (duration {:.1}s)",
            inputs.url,
            out_path.display(),
            total_duration
        );

        let mut cmd = tokio::process::Command::new(&ffmpeg_bin);
        cmd.arg("-hide_banner")
            .arg("-nostdin")
            .arg("-y")
            .arg("-loglevel")
            .arg("error")
            .arg("-progress")
            .arg("pipe:1")
            .arg("-nostats");
        if !inputs.user_agent.is_empty() {
            cmd.arg("-user_agent").arg(clean_header_value(&inputs.user_agent));
        }
        let headers = ffmpeg_headers(&inputs);
        if !headers.is_empty() {
            cmd.arg("-headers").arg(&headers);
        }
        cmd.arg("-i").arg(&inputs.url);
        if !inputs.audio_url.is_empty() {
            if !inputs.user_agent.is_empty() {
                cmd.arg("-user_agent").arg(clean_header_value(&inputs.user_agent));
            }
            if !headers.is_empty() {
                cmd.arg("-headers").arg(&headers);
            }
            cmd.arg("-i").arg(&inputs.audio_url);
            cmd.arg("-map").arg("0:v:0?")
                .arg("-map").arg("0:a:0?")
                .arg("-map").arg("1:a:0?");
        }
        cmd.arg("-c").arg("copy")
            .arg("-movflags").arg("+faststart")
            .arg("-f").arg("mp4")
            .arg(&out_path);
        cmd.stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .kill_on_drop(true);

        let mut child = match cmd.spawn() {
            Ok(c) => c,
            Err(e) => {
                let _ = tokio::fs::remove_file(&out_path).await;
                if self.fail_or_retry(id, &format!("启动 FFmpeg 失败: {e}")) {
                    return AttemptOutcome::Retry;
                }
                return AttemptOutcome::Done;
            }
        };
        let stdout = child.stdout.take();
        let stderr = child.stderr.take();
        let stderr_task = tokio::spawn(async move {
            let mut text = String::new();
            if let Some(mut se) = stderr {
                let mut buf = [0u8; 4096];
                loop {
                    match se.read(&mut buf).await {
                        Ok(0) | Err(_) => break,
                        Ok(n) => {
                            text.push_str(&String::from_utf8_lossy(&buf[..n]));
                            if text.len() > 8000 {
                                let keep_from = text.len() - 4000;
                                let mut boundary = keep_from;
                                while boundary < text.len() && !text.is_char_boundary(boundary) {
                                    boundary += 1;
                                }
                                text = text[boundary..].to_string();
                            }
                        }
                    }
                }
            }
            text
        });

        let mut cancelled = false;
        let mut progress = 0.0_f64;
        let mut size: u64 = 0;
        let mut speed: i64 = 0;
        let mut last_save = Instant::now();
        let mut last_size: u64 = 0;
        let mut last_sample = Instant::now();
        if let Some(stdout) = stdout {
            let mut lines = BufReader::new(stdout).lines();
            loop {
                tokio::select! {
                    _ = cancel.notified() => {
                        cancelled = true;
                        let _ = child.start_kill();
                        break;
                    }
                    line = lines.next_line() => {
                        match line {
                            Ok(Some(line)) => {
                                if let Some((key, value)) = line.split_once('=') {
                                    let value = value.trim();
                                    match key.trim() {
                                        "out_time_us" | "out_time_ms" => {
                                            if let Ok(us) = value.parse::<i64>() {
                                                if total_duration > 0.0 {
                                                    progress = (us as f64 / 1_000_000.0 / total_duration * 100.0)
                                                        .clamp(0.0, 99.5);
                                                }
                                            }
                                        }
                                        "total_size" => {
                                            if let Ok(n) = value.parse::<u64>() {
                                                size = n;
                                            }
                                        }
                                        _ => {}
                                    }
                                }
                                if last_save.elapsed() >= Duration::from_millis(800) {
                                    let now = Instant::now();
                                    let dt = now.duration_since(last_sample).as_secs_f64();
                                    if dt > 0.2 {
                                        let delta = size.saturating_sub(last_size);
                                        if delta > 0 {
                                            speed = (delta as f64 / dt) as i64;
                                            last_size = size;
                                            last_sample = now;
                                        } else if dt > 3.0 {
                                            speed = 0;
                                            last_sample = now;
                                        }
                                    }
                                    self.save_progress(id, progress, size as i64, speed);
                                    last_save = now;
                                }
                            }
                            _ => break,
                        }
                    }
                }
            }
        }
        let status = child.wait().await;
        let stderr_text = stderr_task.await.unwrap_or_default();
        if cancelled {
            let _ = tokio::fs::remove_file(&out_path).await;
            self.mark_cancelled(id);
            return AttemptOutcome::Done;
        }
        let exit_success = matches!(&status, Ok(s) if s.success());
        let len = tokio::fs::metadata(&out_path)
            .await
            .map(|m| m.len())
            .unwrap_or(0);
        // FFmpeg +faststart 会在封装完成后重新打开输出文件做 moov 前移；
        // 某些挂载盘/网络盘偶发打不开自己刚写完的文件（退出码 254），
        // 此时文件本身仍是完整的 moov 在尾部 mp4，保留它而不是删掉判失败。
        let faststart_reopen_failed = !exit_success
            && stderr_text.contains("re-open")
            && (stderr_text.contains("Unable to re-open")
                || stderr_text.contains("for shifting data"));
        let salvage = faststart_reopen_failed && len > 0 && looks_like_mp4(&out_path).await;
        if salvage {
            tracing::warn!(
                "[downloader {id}] FFmpeg faststart re-open failed on {}; keeping completed mp4 without faststart ({} bytes)",
                out_path.display(),
                len
            );
        }
        if exit_success || salvage {
            if len == 0 {
                let _ = tokio::fs::remove_file(&out_path).await;
                let tail = stderr_tail(&stderr_text);
                let msg = format!(
                    "FFmpeg 未生成有效文件{}",
                    if tail.is_empty() { String::new() } else { format!("：{tail}") }
                );
                if self.fail_or_retry(id, &msg) {
                    return AttemptOutcome::Retry;
                }
            } else if is_engine_target {
                self.mark_uploading(id, len as i64);
                let outcome = self.upload_to_engine(&target, &out_path, &file_name, cancel).await;
                match outcome {
                    UploadOutcome::Ok(remote) => {
                        let _ = tokio::fs::remove_file(&out_path).await;
                        self.finish_uploaded(id, len as i64, &remote);
                        tracing::info!("[downloader {id}] uploaded: {remote} ({} bytes)", len);
                    }
                    UploadOutcome::Cancelled => {
                        let _ = tokio::fs::remove_file(&out_path).await;
                        self.mark_cancelled(id);
                    }
                    UploadOutcome::Err(msg) => {
                        let retry = self.fail_or_retry(id, &format!("上传失败: {msg}"));
                        let _ = tokio::fs::remove_file(&out_path).await;
                        if retry {
                            return AttemptOutcome::Retry;
                        }
                    }
                }
            } else {
                self.finish_completed(id, len as i64);
                tracing::info!("[downloader {id}] completed: {} ({} bytes)", out_path.display(), len);
            }
        } else {
            match status {
                Ok(s) => {
                    let _ = tokio::fs::remove_file(&out_path).await;
                    let tail = stderr_tail(&stderr_text);
                    let code = s.code().map(|c| c.to_string()).unwrap_or_else(|| "未知".into());
                    let msg = format!(
                        "FFmpeg 退出码 {code}{}",
                        if tail.is_empty() { String::new() } else { format!("：{tail}") }
                    );
                    if self.fail_or_retry(id, &msg) {
                        return AttemptOutcome::Retry;
                    }
                }
                Err(e) => {
                    let _ = tokio::fs::remove_file(&out_path).await;
                    if self.fail_or_retry(id, &format!("等待 FFmpeg 失败: {e}")) {
                        return AttemptOutcome::Retry;
                    }
                }
            }
        }
        AttemptOutcome::Done
    }
}

fn push_drive(drives: &mut Vec<(String, String)>, seen: &mut std::collections::HashSet<String>, name: String, path: String) {
    if seen.insert(path.clone()) {
        drives.push((name, path));
    }
}

pub fn list_drives() -> Vec<Value> {
    #[cfg(windows)]
    {
        let mut out = Vec::new();
        for letter in b'A'..=b'Z' {
            let root = format!("{}:\\", letter as char);
            if Path::new(&root).is_dir() {
                out.push(json!({"name": format!("{}:", letter as char), "path": root}));
            }
        }
        if out.is_empty() {
            out.push(json!({"name": "根目录", "path": "/"}));
        }
        return out;
    }
    #[cfg(not(windows))]
    {
        const SKIP: &[&str] = &[
            "proc", "sys", "dev", "run", "bin", "sbin", "lib", "lib32", "lib64", "libx32",
            "usr", "etc", "boot", "tmp", "var", "opt", "root", "home", "srv", "lost+found",
        ];
        let mut drives: Vec<(String, String)> = Vec::new();
        let mut seen = std::collections::HashSet::new();
        let mut top: Vec<String> = Vec::new();
        if let Ok(entries) = std::fs::read_dir("/") {
            for e in entries.flatten() {
                let name = e.file_name().to_string_lossy().to_string();
                if name.starts_with('.') || SKIP.contains(&name.as_str()) {
                    continue;
                }
                if e.path().is_dir() {
                    top.push(name);
                }
            }
        }
        top.sort();
        for name in &top {
            let p = format!("/{name}");
            push_drive(&mut drives, &mut seen, format!("容器 /{name}"), p.clone());
            if matches!(name.as_str(), "mnt" | "media" | "volume1" | "volume2" | "mounts") {
                let mut subs: Vec<String> = Vec::new();
                if let Ok(entries) = std::fs::read_dir(&p) {
                    for e in entries.flatten() {
                        let n = e.file_name().to_string_lossy().to_string();
                        if !n.starts_with('.') && e.path().is_dir() {
                            subs.push(n);
                        }
                    }
                }
                subs.sort();
                for sub in subs {
                    push_drive(&mut drives, &mut seen, format!("{name}/{sub}"), format!("{p}/{sub}"));
                }
            }
        }
        if drives.is_empty() {
            push_drive(&mut drives, &mut seen, "容器根目录".into(), "/".into());
        }
        drives
            .into_iter()
            .map(|(name, path)| json!({"name": name, "path": path}))
            .collect()
    }
}

pub fn browse_dirs(raw: Option<&str>) -> Result<Value, String> {
    let raw = raw.unwrap_or("").trim();
    if raw.is_empty() || raw == "__drives__" {
        return Ok(json!({"ok": true, "drives": list_drives(), "path": ""}));
    }
    let candidate = PathBuf::from(raw);
    if !candidate.is_absolute() {
        return Err("路径必须是绝对路径".into());
    }
    let real = std::fs::canonicalize(&candidate).map_err(|e| format!("目录不可访问: {e}"))?;
    if !real.is_dir() {
        return Err("目标不是文件夹".into());
    }
    let mut dirs: Vec<(String, String)> = Vec::new();
    if let Ok(entries) = std::fs::read_dir(&real) {
        for e in entries.flatten() {
            if dirs.len() >= 1000 {
                break;
            }
            let name = e.file_name().to_string_lossy().to_string();
            if name.starts_with('.') {
                continue;
            }
            let p = e.path();
            let Ok(meta) = std::fs::symlink_metadata(&p) else {
                continue;
            };
            if meta.is_dir() {
                dirs.push((name, p.to_string_lossy().to_string()));
            }
        }
    }
    dirs.sort_by(|a, b| a.0.cmp(&b.0));
    let items: Vec<Value> = dirs
        .into_iter()
        .map(|(name, path)| json!({"name": name, "path": path, "is_dir": true}))
        .collect();
    let parent = real
        .parent()
        .map(|p| p.to_string_lossy().to_string())
        .unwrap_or_default();
    Ok(json!({
        "ok": true,
        "path": real.to_string_lossy().to_string(),
        "parent": parent,
        "items": items,
    }))
}

pub fn validate_save_dir(raw: &str) -> Result<String, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err("保存目录不能为空".into());
    }
    if trimmed.contains('\0') {
        return Err("路径包含非法字符".into());
    }
    let candidate = PathBuf::from(trimmed);
    if !candidate.is_absolute() {
        return Err("保存目录必须是绝对路径，例如 /state/downloads".into());
    }
    if candidate
        .components()
        .any(|c| matches!(c, std::path::Component::ParentDir))
    {
        return Err("保存目录不能包含 ..".into());
    }
    std::fs::create_dir_all(&candidate).map_err(|e| format!("创建目录失败: {e}"))?;
    let real = std::fs::canonicalize(&candidate).map_err(|e| format!("目录不可访问: {e}"))?;
    if !real.is_dir() {
        return Err("目标不是文件夹".into());
    }
    let probe = real.join(format!(".ark_write_test_{}", std::process::id()));
    match std::fs::write(&probe, b"ok") {
        Ok(_) => {
            let _ = std::fs::remove_file(&probe);
        }
        Err(e) => return Err(format!("目录不可写: {e}")),
    }
    Ok(real.to_string_lossy().to_string())
}

#[cfg(test)]
mod record_retention_tests {
    use super::*;
    use crate::record_retention::RecordRetention;

    fn setup() -> Connection {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "CREATE TABLE download_tasks (
                id TEXT PRIMARY KEY,
                status TEXT NOT NULL DEFAULT 'queued',
                author_name TEXT NOT NULL DEFAULT '',
                created_at INTEGER NOT NULL DEFAULT 0
            );",
        )
        .unwrap();
        conn
    }

    fn add(conn: &Connection, id: &str, status: &str, author: &str, created: i64) {
        conn.execute(
            "INSERT INTO download_tasks(id,status,author_name,created_at) VALUES (?1,?2,?3,?4)",
            params![id, status, author, created],
        )
        .unwrap();
    }

    fn ids(conn: &Connection) -> Vec<String> {
        let mut stmt = conn
            .prepare("SELECT id FROM download_tasks ORDER BY created_at DESC, id DESC")
            .unwrap();
        stmt.query_map([], |r| r.get::<_, String>(0))
            .unwrap()
            .filter_map(Result::ok)
            .collect()
    }

    #[test]
    fn global_keeps_recent_finished_and_preserves_active() {
        let conn = setup();
        for i in 0..5 {
            add(&conn, &format!("old{i}"), "completed", "A", i);
        }
        add(&conn, "active", "downloading", "B", 99);
        let r = RecordRetention { mode: "global".into(), limit: 3 };
        let deleted = prune_records_locked(&conn, &r);
        assert_eq!(deleted, 3);
        let left = ids(&conn);
        assert!(left.contains(&"active".to_string()));
        assert_eq!(left.len(), 3);
        assert!(left.contains(&"old4".to_string()));
        assert!(left.contains(&"old3".to_string()));
    }

    #[test]
    fn per_user_keeps_limit_for_each_author() {
        let conn = setup();
        for i in 0..4 {
            add(&conn, &format!("a{i}"), "completed", "作者A", i);
        }
        for i in 0..4 {
            add(&conn, &format!("b{i}"), "error", "作者B", 10 + i);
        }
        add(&conn, "c0", "completed", "", 30);
        let r = RecordRetention { mode: "per_user".into(), limit: 2 };
        let deleted = prune_records_locked(&conn, &r);
        assert_eq!(deleted, 4);
        let left = ids(&conn);
        assert_eq!(left.len(), 5);
        assert!(left.contains(&"a3".to_string()) && left.contains(&"a2".to_string()) && !left.contains(&"a0".to_string()));
        assert!(left.contains(&"b3".to_string()) && left.contains(&"b2".to_string()) && !left.contains(&"b1".to_string()));
        assert!(left.contains(&"c0".to_string()));
    }

    #[test]
    fn off_never_deletes() {
        let conn = setup();
        for i in 0..5 {
            add(&conn, &format!("t{i}"), "completed", "A", i);
        }
        let r = RecordRetention { mode: "off".into(), limit: 2 };
        assert_eq!(prune_records_locked(&conn, &r), 0);
        assert_eq!(ids(&conn).len(), 5);
    }
}

#[cfg(test)]
mod failed_output_cleanup_tests {
    use super::*;

    #[test]
    fn cleanup_removes_only_failed_and_cancelled_outputs() {
        let dir = std::env::temp_dir().join(format!("ark-dl-cleanup-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let failed = dir.join("failed.mp4");
        let cancelled = dir.join("cancelled.mp4");
        let completed = dir.join("completed.mp4");
        std::fs::write(&failed, b"partial").unwrap();
        std::fs::write(&cancelled, b"cancelled").unwrap();
        std::fs::write(&completed, b"valid").unwrap();

        let conn = rusqlite::Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "CREATE TABLE download_tasks (
                id TEXT PRIMARY KEY,
                status TEXT NOT NULL,
                output_path TEXT NOT NULL DEFAULT ''
            );",
        )
        .unwrap();
        for (id, status, path) in [
            ("f", "error", failed.to_string_lossy().to_string()),
            ("c", "cancelled", cancelled.to_string_lossy().to_string()),
            ("ok", "completed", completed.to_string_lossy().to_string()),
        ] {
            conn.execute(
                "INSERT INTO download_tasks(id,status,output_path) VALUES (?1,?2,?3)",
                params![id, status, path],
            )
            .unwrap();
        }
        assert_eq!(cleanup_failed_output_files_locked(&conn), 2);
        assert!(!failed.exists());
        assert!(!cancelled.exists());
        assert!(completed.exists(), "completed output must not be deleted");
        let left: Vec<(String, String)> = conn
            .prepare("SELECT id, output_path FROM download_tasks ORDER BY id")
            .unwrap()
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
            .unwrap()
            .filter_map(Result::ok)
            .collect();
        assert_eq!(
            left,
            vec![
                ("c".to_string(), String::new()),
                ("f".to_string(), String::new()),
                ("ok".to_string(), completed.to_string_lossy().to_string()),
            ]
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}

#[cfg(test)]
mod retry_replacement_tests {
    use super::*;

    #[test]
    fn purge_failed_duplicates_replaces_failed_record_with_completed() {
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "CREATE TABLE download_tasks (
                id TEXT PRIMARY KEY,
                status TEXT NOT NULL,
                url TEXT NOT NULL,
                title TEXT NOT NULL,
                author_name TEXT NOT NULL DEFAULT '',
                target_json TEXT NOT NULL DEFAULT ''
            );",
        )
        .unwrap();
        conn.execute(
            "INSERT INTO download_tasks(id,status,url,title,author_name,target_json) VALUES
             ('failed','error','http://x/a.m3u8','作品一','作者甲','{\"path\":\"作者甲\"}'),
             ('ok','completed','http://x/a.m3u8','作品一','作者甲','{\"path\":\"作者甲\"}'),
             ('other','error','http://x/b.m3u8','作品二','作者甲','{\"path\":\"作者甲\"}')",
            [],
        )
        .unwrap();
        assert_eq!(purge_failed_duplicates_locked(&conn), 1);
        let ids: Vec<String> = conn
            .prepare("SELECT id FROM download_tasks ORDER BY id")
            .unwrap()
            .query_map([], |r| r.get(0))
            .unwrap()
            .filter_map(Result::ok)
            .collect();
        assert_eq!(ids, vec!["ok".to_string(), "other".to_string()]);
    }
}
