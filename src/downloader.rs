use crate::config::Config;
use parking_lot::Mutex;
use rusqlite::{params, Connection, OptionalExtension, Row};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, BufReader};
use tokio::sync::{Notify, Semaphore};

/// 后端 HLS(m3u8) 下载器：任务持久化在 downloader.db，
/// 由容器内 FFmpeg 负责实际拉流、AES-128 解密与封装成 mp4。
pub struct DownloadStore {
    conn: Mutex<Connection>,
    cfg: Config,
    http: reqwest::Client,
    sem: Arc<Semaphore>,
    cancels: Mutex<HashMap<String, Arc<Notify>>>,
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
}

fn row_to_json(row: &Row<'_>) -> rusqlite::Result<Value> {
    let id: String = row.get("id")?;
    Ok(json!({
        "id": id,
        "url": row.get::<_, String>("url")?,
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
        "file_url": format!("/api/downloader/tasks/{id}/file"),
    }))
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

fn unique_output_path(dir: &Path, stem: &str, ext: &str) -> PathBuf {
    let first = dir.join(format!("{stem}.{ext}"));
    if !first.exists() {
        return first;
    }
    for n in 1..1000 {
        let p = dir.join(format!("{stem} ({n}).{ext}"));
        if !p.exists() {
            return p;
        }
    }
    dir.join(format!("{stem}_{}.{ext}", chrono::Utc::now().timestamp()))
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
    pub fn new(cfg: Config) -> rusqlite::Result<Self> {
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
        let now = chrono::Utc::now().timestamp();
        let _ = conn.execute(
            "UPDATE download_tasks SET status='error', error='服务重启，任务已中断，请重新推送', updated_at=?1 WHERE status IN ('queued','downloading','merging')",
            params![now],
        );
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(20))
            .build()
            .unwrap_or_else(|_| reqwest::Client::new());
        let limit = cfg.download_concurrency.max(1);
        tracing::info!(
            "downloader store ready: {} (download dir {}, concurrency {})",
            db_path.display(),
            cfg.download_dir_resolved(),
            limit
        );
        Ok(Self {
            conn: Mutex::new(conn),
            cfg,
            http,
            sem: Arc::new(Semaphore::new(limit)),
            cancels: Mutex::new(HashMap::new()),
        })
    }

    pub fn submit(self: &Arc<Self>, payload: &Value, save_dir: &str) -> Result<String, String> {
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
        let save_dir = save_dir.trim().to_string();
        let file_name = sanitize_file_name(&title);
        let id = uuid::Uuid::new_v4().simple().to_string()[..12].to_string();
        let notify = Arc::new(Notify::new());
        self.cancels.lock().insert(id.clone(), notify.clone());
        {
            let conn = self.conn.lock();
            conn.execute(
                "INSERT INTO download_tasks(id,url,title,file_name,status,referer,origin,cookie,user_agent,audio_url,save_dir,created_at,updated_at)
                 VALUES (?1,?2,?3,?4,'queued',?5,?6,?7,?8,?9,?10,?11,?11)",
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
                    now
                ],
            )
            .map_err(|e| e.to_string())?;
        }
        let me = self.clone();
        let task_id = id.clone();
        tokio::spawn(async move {
            me.run(task_id, notify).await;
        });
        Ok(id)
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
            conn.prepare("SELECT * FROM download_tasks ORDER BY created_at DESC, id DESC LIMIT 200")
        else {
            return Vec::new();
        };
        let rows = stmt.query_map([], row_to_json);
        match rows {
            Ok(it) => it.filter_map(Result::ok).collect(),
            Err(_) => Vec::new(),
        }
    }

    pub fn stats(&self) -> Value {
        let mut out = serde_json::Map::new();
        let mut total = 0i64;
        for status in [
            "queued",
            "downloading",
            "merging",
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
                 WHERE id=?2 AND status IN ('queued','downloading','merging')",
                params![now, id],
            )
            .unwrap_or(0)
                > 0
        };
        if let Some(n) = self.cancels.lock().get(id) {
            n.notify_one();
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
            "SELECT url,title,referer,origin,cookie,user_agent,audio_url,save_dir FROM download_tasks WHERE id=?1",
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
            "UPDATE download_tasks SET status='completed', progress=100, size=?1, speed=0, error='', updated_at=?2, finished_at=?2 WHERE id=?3 AND status='downloading'",
            params![size.max(0), now, id],
        );
    }

    fn finish_error(&self, id: &str, message: &str) {
        let now = chrono::Utc::now().timestamp();
        let conn = self.conn.lock();
        let _ = conn.execute(
            "UPDATE download_tasks SET status='error', error=?1, speed=0, updated_at=?2, finished_at=?2 WHERE id=?3 AND status IN ('queued','downloading')",
            params![message, now, id],
        );
    }

    fn mark_cancelled(&self, id: &str) {
        let now = chrono::Utc::now().timestamp();
        let conn = self.conn.lock();
        let _ = conn.execute(
            "UPDATE download_tasks SET status='cancelled', error='已取消', speed=0, updated_at=?1, finished_at=?1 WHERE id=?2 AND status IN ('queued','downloading')",
            params![now, id],
        );
    }

    async fn run(self: Arc<Self>, id: String, cancel: Arc<Notify>) {
        let Ok(permit) = self.sem.clone().acquire_owned().await else {
            self.finish_error(&id, "下载队列已关闭");
            self.cancels.lock().remove(&id);
            return;
        };
        // 排队期间可能已被取消。
        match self.get(&id) {
            Some(t) if t.get("status").and_then(Value::as_str) == Some("queued") => {}
            _ => {
                self.cancels.lock().remove(&id);
                return;
            }
        }
        let Some(inputs) = self.load_inputs(&id) else {
            self.cancels.lock().remove(&id);
            return;
        };
        let Some(ffmpeg_bin) = crate::ffmpeg::which(&self.cfg.state_dir) else {
            self.finish_error(&id, "尚未安装 FFmpeg，请在「插件 → FFmpeg 运行时」点击安装后再试");
            self.cancels.lock().remove(&id);
            return;
        };
        let dir = {
            let configured = inputs.save_dir.trim();
            if configured.is_empty() {
                PathBuf::from(self.cfg.download_dir_resolved())
            } else {
                PathBuf::from(configured)
            }
        };
        if let Err(e) = tokio::fs::create_dir_all(&dir).await {
            self.finish_error(&id, &format!("创建下载目录失败: {e}"));
            self.cancels.lock().remove(&id);
            return;
        }
        let stem = sanitize_file_name(&inputs.title);
        let out_path = unique_output_path(&dir, &stem, "mp4");
        let file_name = out_path
            .file_name()
            .map(|s| s.to_string_lossy().to_string())
            .unwrap_or_else(|| format!("{stem}.mp4"));
        let out_path_str = out_path.to_string_lossy().to_string();
        self.mark_started(&id, &file_name, &out_path_str);
        if self.get(&id).and_then(|t| t.get("status").and_then(Value::as_str).map(|s| s != "downloading")).unwrap_or(true) {
            self.cancels.lock().remove(&id);
            return;
        }

        let total_duration = probe_duration(&self.http, &inputs).await;
        if total_duration > 0.0 {
            self.set_duration(&id, total_duration);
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
                self.finish_error(&id, &format!("启动 FFmpeg 失败: {e}"));
                self.cancels.lock().remove(&id);
                return;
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
                                    self.save_progress(&id, progress, size as i64, speed);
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
            self.mark_cancelled(&id);
        } else {
            match status {
                Ok(s) if s.success() => {
                    let len = tokio::fs::metadata(&out_path)
                        .await
                        .map(|m| m.len())
                        .unwrap_or(0);
                    if len == 0 {
                        let _ = tokio::fs::remove_file(&out_path).await;
                        let tail = stderr_tail(&stderr_text);
                        self.finish_error(
                            &id,
                            &format!(
                                "FFmpeg 未生成有效文件{}",
                                if tail.is_empty() { String::new() } else { format!("：{tail}") }
                            ),
                        );
                    } else {
                        self.finish_completed(&id, len as i64);
                        tracing::info!("[downloader {id}] completed: {} ({} bytes)", out_path.display(), len);
                    }
                }
                Ok(s) => {
                    let _ = tokio::fs::remove_file(&out_path).await;
                    let tail = stderr_tail(&stderr_text);
                    let code = s.code().map(|c| c.to_string()).unwrap_or_else(|| "未知".into());
                    self.finish_error(
                        &id,
                        &format!(
                            "FFmpeg 退出码 {code}{}",
                            if tail.is_empty() { String::new() } else { format!("：{tail}") }
                        ),
                    );
                }
                Err(e) => {
                    let _ = tokio::fs::remove_file(&out_path).await;
                    self.finish_error(&id, &format!("等待 FFmpeg 失败: {e}"));
                }
            }
        }
        self.cancels.lock().remove(&id);
        drop(permit);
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
