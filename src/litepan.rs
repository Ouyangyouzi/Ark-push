use crate::config::Config;
use crate::state::StateStore;
use crate::util::{atomic_write, posix_basename, read_json};
use futures::StreamExt;
use parking_lot::RwLock;
use reqwest::cookie::{CookieStore, Jar};
use reqwest::{Client as HttpClient, Method, Response, StatusCode};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use url::Url;

#[derive(Debug, thiserror::Error)]
pub enum LitePanError {
    #[error("{0}")]
    Message(String),
    #[error("鉴权失败:{0}")]
    Auth(String),
    #[error("目录不存在:{0}")]
    NotFound(String),
}

pub type LpResult<T> = Result<T, LitePanError>;

/// 115 CDN 直链签名与 UA 绑定，LitePan 解析与后续 CDN 请求必须使用同一个 UA。
const USER_AGENT: &str =
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36";

fn dig<'a>(v: &'a Value, keys: &[&str]) -> Option<&'a Value> {
    let obj = v.as_object()?;
    for k in keys {
        if let Some(val) = obj.get(*k) {
            if !val.is_null() && val.as_str() != Some("") {
                if let Some(arr) = val.as_array() {
                    if arr.is_empty() {
                        continue;
                    }
                }
                if let Some(o) = val.as_object() {
                    if o.is_empty() {
                        continue;
                    }
                }
                return Some(val);
            }
        }
    }
    None
}

fn ark_self_hint(body: &str) -> Option<&'static str> {
    if body.contains("请求体不是合法 JSON")
        || body.contains("未登录或会话已过期")
        || body.contains("\"index_alias\"")
    {
        Some(
            "这个地址指向的是 Ark-push 自己,不是 LitePan。请填写 LitePan 地址(默认 http://host.docker.internal:5211 或 http://宿主机IP:5211);如果用反向代理,反代必须指向 LitePan 的 5211 端口,而不是 Ark-push 的 5866。",
        )
    } else {
        None
    }
}

pub struct LitePanClient {
    pub base: String,
    pub username: String,
    pub password: String,
    pub state_dir: PathBuf,
    pub session_path: PathBuf,
    http: HttpClient,
    /// 播放流请求不跟随重定向：保留 LitePan 返回的 302，只有 LitePan 决定代理时才由 Ark 转发字节。
    stream_http: HttpClient,
    jar: Arc<Jar>,
    logged_in: AtomicBool,
    /// net-search 插件 404 后短时间内不再请求，避免每次搜索白等超时
    net_search_off: AtomicI64,
    /// 账号列表短缓存：每次文件夹匹配都走一次 /api/public/accounts 网络往返
    /// 会拖慢命中后端缓存的请求，这里缓存 60 秒。
    accounts_cache: RwLock<Option<(i64, Vec<Value>)>>,
    login_lock: tokio::sync::Mutex<()>,
    timeout: Duration,
}

impl LitePanClient {
    pub fn new(
        base: &str,
        username: &str,
        password: &str,
        state_dir: &str,
        verify: bool,
    ) -> LpResult<Self> {
        let base = base.trim_end_matches('/').to_string();
        let jar = Arc::new(Jar::default());
        let http = HttpClient::builder()
            .danger_accept_invalid_certs(!verify)
            .cookie_provider(jar.clone())
            // 115 的 CDN 直链签名绑定 User-Agent。LitePan 解析直链时会把这里的 UA
            // 带进签名，后续跟随 302 到 CDN 必须用同一个 UA，否则会 403 invalid signature。
            .user_agent(USER_AGENT)
            .redirect(reqwest::redirect::Policy::limited(10))
            .connect_timeout(Duration::from_secs(15))
            .timeout(Duration::from_secs(30))
            .build()
            .map_err(|e| LitePanError::Message(format!("HTTP ?{e}")))?;
        let stream_http = HttpClient::builder()
            .danger_accept_invalid_certs(!verify)
            .cookie_provider(jar.clone())
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_secs(15))
            .timeout(Duration::from_secs(600))
            .build()
            .map_err(|e| LitePanError::Message(format!("HTTP ?{e}")))?;
        let session_path = PathBuf::from(state_dir).join("litepan_session.json");
        let client = Self {
            base,
            username: username.to_string(),
            password: password.to_string(),
            state_dir: PathBuf::from(state_dir),
            session_path,
            http,
            stream_http,
            jar,
            logged_in: AtomicBool::new(false),
            net_search_off: AtomicI64::new(0),
            accounts_cache: RwLock::new(None),
            login_lock: tokio::sync::Mutex::new(()),
            timeout: Duration::from_secs(30),
        };
        client.load_session();
        Ok(client)
    }

    fn base_url(&self) -> Option<Url> {
        Url::parse(&format!("{}/", self.base)).ok()
    }

    fn load_session(&self) {
        let Some(data) = read_json(&self.session_path) else {
            return;
        };
        if data.get("base").and_then(Value::as_str) != Some(self.base.as_str()) {
            return;
        }
        if data.get("username").and_then(Value::as_str) != Some(self.username.as_str()) {
            return;
        }
        let Some(cookies) = data.get("cookies").and_then(Value::as_object) else {
            return;
        };
        let Some(url) = self.base_url() else { return };
        for (name, value) in cookies {
            if let Some(v) = value.as_str() {
                self.jar
                    .add_cookie_str(&format!("{name}={v}; Path=/"), &url);
            }
        }
        self.logged_in.store(true, Ordering::SeqCst);
    }

    fn save_session(&self) {
        let Some(url) = self.base_url() else { return };
        let mut cookies = serde_json::Map::new();
        if let Some(header) = self.jar.cookies(&url) {
            if let Ok(s) = header.to_str() {
                for part in s.split(';') {
                    if let Some((k, v)) = part.trim().split_once('=') {
                        cookies.insert(k.to_string(), Value::String(v.to_string()));
                    }
                }
            }
        }
        let payload = json!({
            "base": self.base,
            "username": self.username,
            "saved_at": chrono::Utc::now().timestamp(),
            "cookies": cookies,
        });
        let raw = serde_json::to_vec(&payload).unwrap_or_default();
        let _ = atomic_write(&self.session_path, &raw, Some(0o600));
    }

    pub async fn login(&self, force: bool) -> LpResult<Value> {
        let _guard = self.login_lock.lock().await;
        if self.logged_in.load(Ordering::SeqCst) && !force {
            return Ok(json!({"cached": true}));
        }
        if force {
            if let Some(url) = self.base_url() {
                let _ = self.jar.cookies(&url);
            }
        }
        tracing::info!(" LitePan:{}", self.base);
        let resp = self
            .http
            .post(format!("{}/api/auth/login", self.base))
            .form(&[
                ("username", self.username.as_str()),
                ("password", self.password.as_str()),
                ("remember", "1"),
            ])
            .send()
            .await
            .map_err(|e| LitePanError::Message(format!(":{e}")))?;
        let status = resp.status();
        let text = resp.text().await.unwrap_or_default();
        if status == StatusCode::UNAUTHORIZED {
            if let Some(hint) = ark_self_hint(&text) {
                return Err(LitePanError::Message(hint.into()));
            }
            return Err(LitePanError::Auth("(401)".into()));
        }
        if !status.is_success() {
            let body = text.chars().take(300).collect::<String>();
            if let Some(hint) = ark_self_hint(&body) {
                return Err(LitePanError::Message(hint.into()));
            }
            return Err(LitePanError::Message(format!(
                " HTTP {}:{}",
                status.as_u16(),
                body
            )));
        }
        let payload: Value = serde_json::from_str(&text).unwrap_or(Value::Null);
        if let Some(data) = payload.get("data") {
            if data
                .get("two_factor_required")
                .or_else(|| data.get("twoFactorRequired"))
                .and_then(Value::as_bool)
                .unwrap_or(false)
            {
                return Err(LitePanError::Auth(
                    "LitePan account has 2FA enabled; disable 2FA or use another account".into(),
                ));
            }
        }
        if payload.get("success").and_then(Value::as_bool) == Some(false) {
            let msg = dig(&payload, &["message"]).and_then(Value::as_str).unwrap_or("");
            return Err(LitePanError::Auth(format!("?{msg}")));
        }
        self.logged_in.store(true, Ordering::SeqCst);
        self.save_session();
        Ok(json!({"logged_in": true}))
    }

    pub async fn request(
        &self,
        method: Method,
        path: &str,
        query: Option<&[(String, String)]>,
        body: Option<Value>,
    ) -> LpResult<Value> {
        let mut attempt = 0;
        loop {
            let mut url = format!("{}{}", self.base, path);
            if let Some(q) = query {
                if !q.is_empty() {
                    let mut u = Url::parse(&url)
                        .map_err(|e| LitePanError::Message(format!("URL :{e}")))?;
                    {
                        let mut pairs = u.query_pairs_mut();
                        for (k, v) in q {
                            pairs.append_pair(k, v);
                        }
                    }
                    url = u.to_string();
                }
            }
            let mut req = self.http.request(method.clone(), &url);
            if let Some(b) = &body {
                req = req.json(b);
            }
            if let Some(rem) = crate::cloud_guard::deadline_remaining() {
                if rem.is_zero() {
                    return Err(LitePanError::Message(
                        "LitePan 请求超时（交互预算已用尽）".into(),
                    ));
                }
                req = req.timeout(rem);
            }
            let resp = req
                .send()
                .await
                .map_err(|e| LitePanError::Message(format!("{method} {path} :{e}")))?;
            let status = resp.status();
            if status == StatusCode::UNAUTHORIZED || status == StatusCode::FORBIDDEN {
                if attempt == 0 {
                    tracing::info!("session expired (HTTP {}), retrying login", status.as_u16());
                    self.login(true).await?;
                    attempt += 1;
                    continue;
                }
                return Err(LitePanError::Auth(format!(
                    "{method} {path}  HTTP {}",
                    status.as_u16()
                )));
            }
            let text = resp.text().await.unwrap_or_default();
            if !status.is_success() {
                let body = text.chars().take(300).collect::<String>();
                if crate::cloud_guard::risk_signal(status.as_u16(), &body) {
                    crate::cloud_guard::report_risk(&format!(
                        "litepan {method} {path} HTTP {}",
                        status.as_u16()
                    ))
                    .await;
                }
                if let Some(hint) = ark_self_hint(&body) {
                    return Err(LitePanError::Message(hint.into()));
                }
                let low = body.to_lowercase();
                // 115/合盘常用 502 + “文件不存在或已删除” 表示对象已删除，
                // 必须当成 NotFound，否则搜索会把已删除文件一直留在索引里。
                if status == StatusCode::NOT_FOUND
                    || low.contains("not found")
                    || low.contains("not exist")
                    || low.contains("no such")
                    || body.contains("不存在")
                    || body.contains("已删除")
                {
                    return Err(LitePanError::NotFound(format!(
                        "{method} {path}  HTTP {}:{body}",
                        status.as_u16()
                    )));
                }
                return Err(LitePanError::Message(format!(
                    "{method} {path}  HTTP {}:{body}",
                    status.as_u16()
                )));
            }
            let payload: Value = serde_json::from_str(&text).unwrap_or(Value::Null);
            if payload.is_null() {
                return Ok(Value::Null);
            }
            if payload.get("success").and_then(Value::as_bool) == Some(false) {
                let msg = dig(&payload, &["message", "error"])
                    .and_then(Value::as_str)
                    .unwrap_or("");
                let code = dig(&payload, &["code", "error_code"])
                    .map(|v| v.to_string())
                    .unwrap_or_default();
                if !msg.is_empty() && crate::cloud_guard::risk_signal(status.as_u16(), msg) {
                    crate::cloud_guard::report_risk(&format!("litepan {method} {path}"))
                        .await;
                }
                if msg.contains("不存在") || msg.contains("已删除") || msg.to_lowercase().contains("not found") {
                    return Err(LitePanError::NotFound(format!(
                        "{method} {path} :{msg} ({code})"
                    )));
                }
                return Err(LitePanError::Message(format!(
                    "{method} {path} :{msg} ({code})"
                )));
            }
            if let Some(obj) = payload.as_object() {
                if obj.contains_key("data") {
                    return Ok(obj.get("data").cloned().unwrap_or(Value::Null));
                }
            }
            return Ok(payload);
        }
    }

    pub async fn accounts(&self) -> LpResult<Vec<Value>> {
        let now = chrono::Utc::now().timestamp();
        if let Some((at, cached)) = self.accounts_cache.read().as_ref() {
            if now - *at <= 60 {
                return Ok(cached.clone());
            }
        }
        let data = self.request(Method::GET, "/api/public/accounts", None, None).await?;
        let value = if let Some(obj) = data.as_object() {
            dig(&data, &["accounts", "list", "items"]).cloned().unwrap_or_else(|| Value::Array(vec![]))
        } else {
            data
        };
        let accounts = match value {
            Value::Array(a) => a,
            _ => Vec::new(),
        };
        if !accounts.is_empty() {
            *self.accounts_cache.write() = Some((now, accounts.clone()));
        }
        Ok(accounts)
    }

    pub async fn pick_account(&self, account_id: Option<i64>) -> LpResult<Value> {
        let accounts = self.accounts().await?;
        if accounts.is_empty() {
            return Err(LitePanError::Message(
                "LitePan ? 115 ".into(),
            ));
        }
        let norm = |item: &Value| {
            json!({
                "id": dig(item, &["id", "account_id", "accountId"]).and_then(Value::as_i64).unwrap_or(0),
                "name": dig(item, &["name", "account_name", "nickname", "remark"]).and_then(Value::as_str).unwrap_or(""),
                "driver": dig(item, &["driver_type", "driver", "kind", "type", "provider"]).and_then(Value::as_str).unwrap_or(""),
                "driver_card_name": dig(item, &["driver_card_name", "card_name"]).and_then(Value::as_str).unwrap_or(""),
                "profile_nickname": dig(item, &["profile_nickname", "nickname"]).and_then(Value::as_str).unwrap_or(""),
            })
        };
        let normalized: Vec<Value> = accounts.iter().map(norm).collect();
        if let Some(want) = account_id {
            if let Some(acc) = normalized
                .iter()
                .find(|a| a.get("id").and_then(Value::as_i64) == Some(want))
            {
                return Ok(acc.clone());
            }
            return Err(LitePanError::Message(format!("account_id={want} not found")));
        }
        if let Some(acc) = normalized.iter().find(|a| {
            a.get("driver")
                .and_then(Value::as_str)
                .unwrap_or("")
                .contains("115")
        }) {
            return Ok(acc.clone());
        }
        Ok(normalized[0].clone())
    }

    pub async fn net_search(
        &self,
        keyword: &str,
        account_id: i64,
        limit: usize,
        dirs_only: bool,
        timeout: Option<u64>,
    ) -> LpResult<Vec<Value>> {
        let now = chrono::Utc::now().timestamp();
        if self.net_search_off.load(Ordering::Relaxed) > now {
            return Err(LitePanError::Message(
                "net-search plugin unavailable (cached)".into(),
            ));
        }
        let body = json!({
            "method": "search",
            "params": {"keyword": keyword.trim(), "account_id": account_id, "limit": limit}
        });
        crate::cloud_guard::wait_slot()
            .await
            .map_err(|e| LitePanError::Message(e.to_string()))?;
        // 排队后再按剩余预算计算请求超时，避免「排队耗时 + 请求超时」叠加超过交互截止点。
        let mut req_timeout = Duration::from_secs(timeout.unwrap_or(30));
        if let Some(rem) = crate::cloud_guard::deadline_remaining() {
            if rem.is_zero() {
                return Err(LitePanError::Message(
                    "net-search 请求超时（交互预算已用尽）".into(),
                ));
            }
            req_timeout = req_timeout.min(rem);
        }
        let req = self
            .http
            .post(format!("{}/api/admin/plugins/net-search/rpc", self.base))
            .json(&body)
            .timeout(req_timeout);
        let resp = req
            .send()
            .await
            .map_err(|e| LitePanError::Message(format!(":{e}")))?;
        let status = resp.status();
        let text = resp.text().await.unwrap_or_default();
        if !status.is_success() {
            if status == StatusCode::NOT_FOUND {
                self.net_search_off
                    .store(now + 600, Ordering::Relaxed);
            } else if crate::cloud_guard::risk_signal(status.as_u16(), &text) {
                crate::cloud_guard::report_risk(&format!(
                    "litepan net-search HTTP {}",
                    status.as_u16()
                ))
                .await;
            }
            return Err(LitePanError::Message(format!(
                " HTTP {}:{}",
                status.as_u16(),
                text.chars().take(200).collect::<String>()
            )));
        }
        let payload: Value = serde_json::from_str(&text).unwrap_or(Value::Null);
        let mut node = payload.get("data").cloned().unwrap_or(payload);
        for _ in 0..4 {
            if !node.is_object() || node.get("items").is_some() {
                break;
            }
            let next = node.get("result").cloned().or_else(|| node.get("data").cloned());
            match next {
                Some(n) => node = n,
                None => break,
            }
        }
        let mut out = Vec::new();
        if let Some(items) = node.get("items").and_then(Value::as_array) {
            for it in items {
                let Some(path) = it.get("path").and_then(Value::as_str) else {
                    continue;
                };
                if path.is_empty() {
                    continue;
                }
                let is_dir = it.get("is_dir").and_then(Value::as_bool).unwrap_or(false);
                if dirs_only && !is_dir {
                    continue;
                }
                out.push(json!({
                    "name": it.get("name").and_then(Value::as_str).unwrap_or(""),
                    "path": path.trim_matches('/'),
                    "id": it.get("id").map(|v| v.to_string().trim_matches('"').to_string()).unwrap_or_default(),
                    "is_dir": is_dir,
                    "size": it.get("size").and_then(Value::as_i64).unwrap_or(0),
                }));
            }
        }
        Ok(out)
    }

    pub async fn offline_capabilities(&self, account_id: i64) -> LpResult<Value> {
        self.request(
            Method::GET,
            &format!("/api/files/offline-download/capabilities?account_id={account_id}"),
            None,
            None,
        )
        .await
    }

    pub async fn prepare_offline_torrent(
        &self,
        account_id: i64,
        file_name: &str,
        data: &[u8],
    ) -> LpResult<Value> {
        let file_name = file_name.to_string();
        let mut attempt = 0;
        loop {
            let part = reqwest::multipart::Part::bytes(data.to_vec())
                .file_name(file_name.clone())
                .mime_str("application/x-bittorrent")
                .map_err(|e| LitePanError::Message(format!("multipart: {e}")))?;
            let form = reqwest::multipart::Form::new()
                .text("account_id", account_id.to_string())
                .part("file", part);
            let resp = self
                .http
                .post(format!(
                    "{}/api/files/offline-download/torrent/prepare",
                    self.base
                ))
                .multipart(form)
                .timeout(Duration::from_secs(60))
                .send()
                .await
                .map_err(|e| LitePanError::Message(format!("{file_name}: {e}")))?;
            let status = resp.status();
            if (status == StatusCode::UNAUTHORIZED || status == StatusCode::FORBIDDEN)
                && attempt == 0
            {
                attempt += 1;
                self.login(true).await?;
                continue;
            }
            let text = resp.text().await.unwrap_or_default();
            if !status.is_success() {
                return Err(LitePanError::Message(format!(
                    "HTTP {}:{}",
                    status.as_u16(),
                    text.chars().take(300).collect::<String>()
                )));
            }
            let payload: Value = serde_json::from_str(&text).unwrap_or(Value::Null);
            if payload.get("success").and_then(Value::as_bool) == Some(false) {
                let msg = dig(&payload, &["message", "error"])
                    .and_then(Value::as_str)
                    .unwrap_or("BT 种子解析失败");
                return Err(LitePanError::Message(msg.to_string()));
            }
            let data = payload.get("data").cloned().unwrap_or(payload);
            return Ok(data);
        }
    }

    pub async fn add_offline_torrent(&self, body: &Value) -> LpResult<Value> {
        self.request(
            Method::POST,
            "/api/files/offline-download/torrent",
            None,
            Some(body.clone()),
        )
        .await
    }

    pub async fn add_offline_urls(
        &self,
        urls: &[String],
        account_id: i64,
        provider_kind: Option<&str>,
        target_display_path: Option<&str>,
        target_parent_id: Option<&str>,
        file_name: Option<&str>,
    ) -> LpResult<Value> {
        let mut body = json!({"account_id": account_id, "urls": urls});
        if let Some(v) = provider_kind {
            body["provider_kind"] = Value::String(v.to_string());
        }
        if let Some(v) = target_display_path {
            body["target_display_path"] = Value::String(v.to_string());
        }
        if let Some(v) = target_parent_id {
            body["target_parent_id"] = Value::String(v.to_string());
        }
        if let Some(v) = file_name {
            body["file_name"] = Value::String(v.to_string());
        }
        self.request(Method::POST, "/api/files/offline-download/urls", None, Some(body))
            .await
    }

    pub async fn offline_tasks(&self) -> LpResult<Vec<Value>> {
        self.offline_tasks_for(0, true).await
    }

    pub async fn offline_tasks_for(
        &self,
        account_id: i64,
        refresh: bool,
    ) -> LpResult<Vec<Value>> {
        let mut query: Vec<(String, String)> = Vec::new();
        if account_id > 0 {
            query.push(("account_id".to_string(), account_id.to_string()));
        }
        query.push((
            "refresh".to_string(),
            if refresh { "true" } else { "false" }.to_string(),
        ));
        let data = self
            .request(
                Method::GET,
                "/api/files/offline-download/tasks",
                Some(&query),
                None,
            )
            .await?;
        let value = if data.is_object() {
            dig(&data, &["tasks", "list", "items"]).cloned().unwrap_or_else(|| Value::Array(vec![]))
        } else {
            data
        };
        Ok(value.as_array().cloned().unwrap_or_default())
    }

    pub async fn refresh_offline_tasks(&self) -> LpResult<Value> {
        self.request(
            Method::POST,
            "/api/files/offline-download/tasks/refresh",
            None,
            Some(json!({})),
        )
        .await
    }

    pub async fn strm_tasks(&self) -> LpResult<Vec<Value>> {
        let data = self.request(Method::GET, "/api/admin/strm/tasks", None, None).await?;
        let value = if data.is_object() {
            dig(&data, &["tasks", "list", "items"]).cloned().unwrap_or_else(|| Value::Array(vec![]))
        } else {
            data
        };
        Ok(value.as_array().cloned().unwrap_or_default())
    }

    pub async fn run_strm_task(&self, task_id: i64) -> LpResult<Value> {
        self.request(
            Method::POST,
            &format!("/api/admin/strm/tasks/{task_id}/run?mode=auto"),
            None,
            Some(json!({"mode": "auto"})),
        )
        .await
    }

    pub async fn list_dir(
        &self,
        account_id: i64,
        parent_id: &str,
        path: &str,
        timeout: Option<u64>,
    ) -> LpResult<Value> {
        self.list_dir_with(account_id, parent_id, path, timeout, false)
            .await
    }

    /// 绕过 LitePan 目录缓存强制刷新，用于搜索/校验“刚下载的文件看不到”的情况。
    pub async fn list_dir_fresh(
        &self,
        account_id: i64,
        parent_id: &str,
        path: &str,
        timeout: Option<u64>,
    ) -> LpResult<Value> {
        self.list_dir_with(account_id, parent_id, path, timeout, true)
            .await
    }

    async fn list_dir_with(
        &self,
        account_id: i64,
        parent_id: &str,
        path: &str,
        timeout: Option<u64>,
        force_refresh: bool,
    ) -> LpResult<Value> {
        let mut query = vec![
            ("account_id".to_string(), account_id.to_string()),
            ("parent_id".to_string(), parent_id.to_string()),
        ];
        if force_refresh {
            query.push(("force_refresh".to_string(), "true".to_string()));
        }
        if !path.is_empty() {
            query.push(("path".to_string(), path.to_string()));
        }
        let mut url = Url::parse(&format!("{}/api/files/list", self.base))
            .map_err(|e| LitePanError::Message(format!("URL :{e}")))?;
        {
            let mut pairs = url.query_pairs_mut();
            for (k, v) in &query {
                pairs.append_pair(k, v);
            }
        }
        let base_timeout = Duration::from_secs(timeout.unwrap_or(30));
        let busy_msg = || "云盘接口繁忙（防风控排队中），请稍后重试".to_string();
        let mut last_error = String::new();
        for attempt in 0..3u32 {
            if let Err(e) = crate::cloud_guard::wait_slot().await {
                return Err(LitePanError::Message(e.to_string()));
            }
            // 排队后再按剩余预算计算本次请求超时，避免排队时间与请求超时叠加。
            let attempt_timeout = match crate::cloud_guard::deadline_remaining() {
                Some(rem) if rem.is_zero() => return Err(LitePanError::Message(busy_msg())),
                Some(rem) => base_timeout.min(rem.max(Duration::from_millis(500))),
                None => base_timeout,
            };
            let req = self.http.get(url.clone()).timeout(attempt_timeout);
            let resp = match req.send().await {
                Ok(resp) => resp,
                Err(e) => {
                    last_error = format!("{e}");
                    if crate::cloud_guard::deadline_remaining().map(|r| r.is_zero()).unwrap_or(false) {
                        return Err(LitePanError::Message(busy_msg()));
                    }
                    if attempt < 2 {
                        tokio::time::sleep(Duration::from_millis(400 * (attempt as u64 + 1))).await;
                        continue;
                    }
                    return Err(LitePanError::Message(format!(
                        "GET /api/files/list 网络错误（已重试 3 次）: {last_error}"
                    )));
                }
            };
            let status = resp.status();
            if status == StatusCode::TOO_MANY_REQUESTS && attempt < 2 {
                crate::cloud_guard::report_risk(&format!(
                    "litepan list HTTP {}",
                    status.as_u16()
                ))
                .await;
            }
            if (status.is_server_error() || status == StatusCode::TOO_MANY_REQUESTS) && attempt < 2 {
                last_error = format!("HTTP {}", status.as_u16());
                if crate::cloud_guard::deadline_remaining().map(|r| r.is_zero()).unwrap_or(false) {
                    return Err(LitePanError::Message(busy_msg()));
                }
                tokio::time::sleep(Duration::from_millis(400 * (attempt as u64 + 1))).await;
                continue;
            }
            let text = resp.text().await.unwrap_or_default();
            if !status.is_success() {
                if crate::cloud_guard::risk_signal(status.as_u16(), &text) {
                    crate::cloud_guard::report_risk(&format!(
                        "litepan list HTTP {}",
                        status.as_u16()
                    ))
                    .await;
                }
                return Err(LitePanError::Message(format!(
                    "HTTP {}:{}",
                    status.as_u16(),
                    text.chars().take(200).collect::<String>()
                )));
            }
            let payload: Value = serde_json::from_str(&text).unwrap_or(Value::Null);
            let data = payload.get("data").cloned().unwrap_or(payload);
            let items = data
                .get("items")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();
            let normalized: Vec<Value> = items
                .into_iter()
                .map(|it| {
                    json!({
                        "id": it.get("id").map(|v| v.to_string().trim_matches('"').to_string()).unwrap_or_default(),
                        "name": it.get("name").and_then(Value::as_str).unwrap_or(""),
                        "size": it.get("size").and_then(Value::as_i64).unwrap_or(0),
                        "is_dir": it.get("is_dir").and_then(Value::as_bool).unwrap_or(false),
                        "modified": it.get("mod_time").or_else(|| it.get("modified")).or_else(|| it.get("mtime")).cloned().unwrap_or(Value::String(String::new())),
                    })
                })
                .collect();
            return Ok(json!({
                "parent_id": data.get("parent_id").cloned().unwrap_or(Value::String(parent_id.to_string())),
                "items": normalized,
            }));
        }
        Err(LitePanError::Message(format!(
            "GET /api/files/list 请求失败（已重试 3 次）: {last_error}"
        )))
    }

    pub async fn directory_strm_status(
        &self,
        account_id: i64,
        parent_id: &str,
        path: &str,
        dirs: &[String],
        items: &[Value],
    ) -> LpResult<Value> {
        let body = json!({
            "account_id": account_id, "parent_id": parent_id, "path": path,
            "dirs": dirs, "items": wire_items(items)
        });
        self.request(Method::POST, "/api/admin/strm/directory-status", None, Some(body))
            .await
    }

    pub async fn generate_directory_strm(
        &self,
        account_id: i64,
        parent_id: &str,
        path: &str,
        dirs: &[String],
        items: &[Value],
    ) -> LpResult<Value> {
        let body = json!({
            "account_id": account_id, "parent_id": parent_id, "path": path,
            "dirs": dirs, "items": wire_items(items)
        });
        self.request(
            Method::POST,
            "/api/admin/strm/generate-current-directory",
            None,
            Some(body),
        )
        .await
    }

    pub async fn localfs_account_id(&self) -> LpResult<i64> {
        for acc in self.accounts().await? {
            let driver = dig(&acc, &["driver_type", "driver"])
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_lowercase();
            if driver.contains("local") {
                return Ok(dig(&acc, &["id"]).and_then(Value::as_i64).unwrap_or(0));
            }
        }
        Ok(0)
    }

    pub async fn list_abs(&self, account_id: i64, abs_path: &str) -> Vec<Value> {
        if !abs_path.starts_with('/') {
            return Vec::new();
        }
        match self
            .list_dir(account_id, abs_path.trim_end_matches('/'), "", None)
            .await
        {
            Ok(v) => v
                .get("items")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default(),
            Err(_) => Vec::new(),
        }
    }

    pub async fn strm_output_roots(&self, account_id: i64) -> Vec<String> {
        let mut out = Vec::new();
        for base in ["/mnt/strm/litepan", "/strm/litepan"] {
            for it in self.list_abs(account_id, base).await {
                if it.get("is_dir").and_then(Value::as_bool).unwrap_or(false) {
                    if let Some(name) = it.get("name").and_then(Value::as_str) {
                        out.push(format!("{base}/{name}"));
                    }
                }
            }
            if !out.is_empty() {
                return out;
            }
        }
        out
    }

    pub async fn resolve_dir(&self, account_id: i64, path: &str, create: bool) -> LpResult<Value> {
        let normalized = path.replace('\\', "/");
        let parts: Vec<&str> = normalized
            .split('/')
            .filter(|p| !p.trim().is_empty())
            .collect();
        let mut parent_id = String::new();
        let mut walked: Vec<&str> = Vec::new();
        for seg in parts {
            // 逐级按 parent_id 列目录（LitePan 的 path 参数在 parent_id 为空时不可靠，会返回根目录列表）。
            let listed = self
                .list_dir(account_id, &parent_id, "", None)
                .await?;
            let items = listed.get("items").and_then(Value::as_array).cloned().unwrap_or_default();
            let hit = items.iter().find(|i| {
                i.get("is_dir").and_then(Value::as_bool).unwrap_or(false)
                    && i.get("name").and_then(Value::as_str) == Some(seg)
            });
            if let Some(hit) = hit {
                parent_id = hit
                    .get("id")
                    .map(|v| v.to_string().trim_matches('"').to_string())
                    .unwrap_or_default();
            } else if create {
                let data = self
                    .request(
                        Method::POST,
                        "/api/files/create-folder",
                        None,
                        Some(json!({"account_id": account_id, "parent_id": parent_id, "name": seg})),
                    )
                    .await?;
                parent_id = data
                    .get("folder_id")
                    .or_else(|| data.get("id"))
                    .map(|v| v.to_string().trim_matches('"').to_string())
                    .unwrap_or_default();
                if parent_id.is_empty() {
                    return Err(LitePanError::Message(format!(
                        ":{}",
                        walked.iter().chain([&seg]).cloned().collect::<Vec<_>>().join("/")
                    )));
                }
            } else {
                return Err(LitePanError::NotFound(
                    walked.iter().chain([&seg]).cloned().collect::<Vec<_>>().join("/"),
                ));
            }
            walked.push(seg);
        }
        let items = self
            .list_dir(account_id, &parent_id, "", None)
            .await?
            .get("items")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        Ok(json!({
            "parent_id": parent_id,
            "path": if walked.is_empty() { String::new() } else { format!("/{}", walked.join("/")) },
            "items": items,
        }))
    }

    pub async fn resolve_dir_root_fallback(
        &self,
        account_id: i64,
        path: &str,
    ) -> LpResult<Value> {
        let normalized = path.replace('\\', "/");
        let clean = normalized.trim_matches('/');
        if clean.is_empty() {
            return self.resolve_dir(account_id, "", false).await;
        }
        if let Ok(found) = self.resolve_dir(account_id, clean, false).await {
            return Ok(found);
        }
        let root = self.list_dir(account_id, "", "", None).await?;
        let mut tops: Vec<(u8, String, String)> = root
            .get("items")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter(|item| item.get("is_dir").and_then(Value::as_bool).unwrap_or(false))
            .filter_map(|item| {
                let name = item.get("name").and_then(Value::as_str)?.trim().to_string();
                let id = item
                    .get("id")
                    .map(|v| v.to_string().trim_matches('"').to_string())
                    .unwrap_or_default();
                (!name.is_empty() && !id.is_empty())
                    .then(|| (root_candidate_rank(&name), name, id))
            })
            .collect();
        tops.sort_by(|left, right| left.0.cmp(&right.0).then_with(|| left.1.cmp(&right.1)));
        let segments: Vec<&str> = clean.split('/').filter(|seg| !seg.trim().is_empty()).collect();
        if segments.is_empty() {
            return Err(LitePanError::NotFound(clean.to_string()));
        }
        for (_, top_name, top_id) in tops {
            if segments.first().is_some_and(|seg| *seg == top_name) {
                continue;
            }
            let mut parent_id = top_id;
            let mut walked = vec![top_name];
            let mut ok = true;
            for seg in &segments {
                let listed = match self.list_dir(account_id, &parent_id, "", None).await {
                    Ok(value) => value,
                    Err(_) => {
                        ok = false;
                        break;
                    }
                };
                let Some(hit) = listed
                    .get("items")
                    .and_then(Value::as_array)
                    .and_then(|items| {
                        items.iter().find(|item| {
                            item.get("is_dir").and_then(Value::as_bool).unwrap_or(false)
                                && item.get("name").and_then(Value::as_str) == Some(*seg)
                        })
                    })
                else {
                    ok = false;
                    break;
                };
                parent_id = hit
                    .get("id")
                    .map(|v| v.to_string().trim_matches('"').to_string())
                    .unwrap_or_default();
                if parent_id.is_empty() {
                    ok = false;
                    break;
                }
                walked.push((*seg).to_string());
            }
            if !ok {
                continue;
            }
            let items = self
                .list_dir(account_id, &parent_id, "", None)
                .await?
                .get("items")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();
            return Ok(json!({
                "parent_id": parent_id,
                "path": format!("/{}", walked.join("/")),
                "items": items,
            }));
        }
        Err(LitePanError::NotFound(clean.to_string()))
    }

    pub async fn rename_file(&self, account_id: i64, file_id: &str, new_name: &str, parent_id: &str) -> LpResult<Value> {
        self.request(
            Method::PUT,
            "/api/files/rename",
            None,
            Some(json!({"account_id": account_id, "file_id": file_id, "new_name": new_name, "parent_id": parent_id})),
        )
        .await
    }

    pub async fn move_files(&self, account_id: i64, file_ids: &[String], target_parent_id: &str, source_parent_id: &str) -> LpResult<Value> {
        let mut body = json!({"account_id": account_id, "file_ids": file_ids, "target_parent_id": target_parent_id});
        if !source_parent_id.is_empty() {
            body["source_parent_id"] = Value::String(source_parent_id.to_string());
        }
        self.request(Method::POST, "/api/files/move", None, Some(body)).await
    }

    pub async fn copy_files(&self, account_id: i64, file_ids: &[String], target_parent_id: &str, source_parent_id: &str) -> LpResult<Value> {
        let mut body = json!({"account_id": account_id, "file_ids": file_ids, "target_parent_id": target_parent_id});
        if !source_parent_id.is_empty() {
            body["source_parent_id"] = Value::String(source_parent_id.to_string());
        }
        self.request(Method::POST, "/api/files/copy", None, Some(body)).await
    }

    pub async fn delete_files(&self, account_id: i64, file_ids: &[String], parent_id: &str) -> LpResult<Value> {
        let mut body = json!({"account_id": account_id, "file_ids": file_ids});
        if !parent_id.is_empty() {
            body["parent_id"] = Value::String(parent_id.to_string());
        }
        self.request(Method::DELETE, "/api/files/delete", None, Some(body)).await
    }

    pub async fn create_folder(&self, account_id: i64, parent_id: &str, name: &str) -> LpResult<Value> {
        self.request(
            Method::POST,
            "/api/files/create-folder",
            None,
            Some(json!({"account_id": account_id, "parent_id": parent_id, "name": name})),
        )
        .await
    }

    pub async fn upload_file(
        &self,
        account_id: i64,
        path: &str,
        filename: &str,
        data: Vec<u8>,
    ) -> LpResult<Value> {
        self.upload_file_with_meta(account_id, path, filename, data, None, None, None, None, None, None, None)
            .await
    }

    pub async fn upload_tasks(&self, account_id: i64) -> LpResult<Value> {
        let query = if account_id > 0 {
            vec![("account_id".to_string(), account_id.to_string())]
        } else {
            Vec::new()
        };
        self.request(
            Method::GET,
            "/api/files/upload/tasks",
            if query.is_empty() { None } else { Some(query.as_slice()) },
            None,
        )
        .await
    }

    pub async fn delete_upload_task(&self, task_id: &str) -> LpResult<Value> {
        let task_id = task_id.trim();
        if task_id.is_empty()
            || !task_id
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
        {
            return Err(LitePanError::Message("非法的上传任务 ID".into()));
        }
        self.request(
            Method::DELETE,
            &format!("/api/files/upload/tasks/{task_id}?delete_uploaded_file=false"),
            None,
            None,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn upload_file_with_meta(
        &self,
        account_id: i64,
        path: &str,
        filename: &str,
        data: Vec<u8>,
        target_display_path: Option<&str>,
        rel_path: Option<&str>,
        rel_dir: Option<&str>,
        batch_id: Option<&str>,
        batch_name: Option<&str>,
        batch_root_id: Option<&str>,
        batch_root_parent_id: Option<&str>,
    ) -> LpResult<Value> {
        let part = reqwest::multipart::Part::bytes(data)
            .file_name(filename.to_string())
            .mime_str("application/octet-stream")
            .map_err(|e| LitePanError::Message(format!(":{e}")))?;
        let mut form = reqwest::multipart::Form::new()
            .text("account_id", account_id.to_string())
            .text("path", path.to_string())
            .text("conflict_policy", "overwrite")
            .text("client_task_id", format!("ark-push-{}", uuid::Uuid::new_v4().simple()))
            .text("display_name", filename.to_string())
            .part("file", part);
        for (key, value) in [
            ("target_display_path", target_display_path),
            ("rel_path", rel_path),
            ("rel_dir", rel_dir),
            ("batch_id", batch_id),
            ("batch_name", batch_name),
            ("batch_root_id", batch_root_id),
            ("batch_root_parent_id", batch_root_parent_id),
        ] {
            if let Some(v) = value {
                form = form.text(key, v.to_string());
            }
        }
        if batch_root_id.is_some() {
            form = form.text("batch_root_owned", "false");
        }
        let resp = self
            .http
            .post(format!("{}/api/files/upload-task", self.base))
            .multipart(form)
            .timeout(Duration::from_secs(120))
            .send()
            .await
            .map_err(|e| LitePanError::Message(format!(" {filename} :{e}")))?;
        let status = resp.status();
        let text = resp.text().await.unwrap_or_default();
        if !status.is_success() {
            return Err(LitePanError::Message(format!(
                " {filename}  HTTP {}:{}",
                status.as_u16(),
                text.chars().take(200).collect::<String>()
            )));
        }
        let payload: Value = serde_json::from_str(&text).unwrap_or(Value::Null);
        Ok(payload.get("data").cloned().unwrap_or(Value::Null))
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn upload_file_path(
        &self,
        account_id: i64,
        path: &str,
        filename: &str,
        file_path: &std::path::Path,
        display_name: Option<&str>,
        target_display_path: Option<&str>,
        rel_path: Option<&str>,
        rel_dir: Option<&str>,
        batch_id: Option<&str>,
        batch_name: Option<&str>,
        batch_root_id: Option<&str>,
        batch_root_parent_id: Option<&str>,
        batch_root_owned: Option<&str>,
    ) -> LpResult<Value> {
        let part = reqwest::multipart::Part::file(file_path)
            .await
            .map_err(|e| LitePanError::Message(format!("读取上传文件失败: {e}")))?
            .file_name(filename.to_string())
            .mime_str("application/octet-stream")
            .map_err(|e| LitePanError::Message(format!(":{e}")))?;
        let mut form = reqwest::multipart::Form::new()
            .text("account_id", account_id.to_string())
            .text("path", path.to_string())
            .text("conflict_policy", "overwrite")
            .text("client_task_id", format!("ark-push-{}", uuid::Uuid::new_v4().simple()))
            .text("display_name", display_name.unwrap_or(filename).to_string())
            .part("file", part);
        for (key, value) in [
            ("target_display_path", target_display_path),
            ("rel_path", rel_path),
            ("rel_dir", rel_dir),
            ("batch_id", batch_id),
            ("batch_name", batch_name),
            ("batch_root_id", batch_root_id),
            ("batch_root_parent_id", batch_root_parent_id),
            ("batch_root_owned", batch_root_owned),
        ] {
            if let Some(v) = value {
                form = form.text(key, v.to_string());
            }
        }
        let resp = self
            .http
            .post(format!("{}/api/files/upload-task", self.base))
            .multipart(form)
            .timeout(Duration::from_secs(600))
            .send()
            .await
            .map_err(|e| LitePanError::Message(format!(" {filename} :{e}")))?;
        let status = resp.status();
        let text = resp.text().await.unwrap_or_default();
        if !status.is_success() {
            return Err(LitePanError::Message(format!(
                " {filename}  HTTP {}:{}",
                status.as_u16(),
                text.chars().take(200).collect::<String>()
            )));
        }
        let payload: Value = serde_json::from_str(&text).unwrap_or(Value::Null);
        Ok(payload.get("data").cloned().unwrap_or(Value::Null))
    }

    pub async fn download_file(&self, account_id: i64, file_id: &str, file_name: &str, max_bytes: usize) -> LpResult<Vec<u8>> {
        let mut url = Url::parse(&format!("{}/api/files/download", self.base))
            .map_err(|e| LitePanError::Message(format!("URL :{e}")))?;
        {
            let mut q = url.query_pairs_mut();
            q.append_pair("account_id", &account_id.to_string());
            q.append_pair("file_id", file_id);
            q.append_pair("force_proxy", "1");
            if !file_name.is_empty() {
                q.append_pair("file_name", file_name);
            }
        }
        let mut resp = self
            .http
            .get(url)
            .send()
            .await
            .map_err(|e| LitePanError::Message(format!(":{e}")))?;
        if resp.status() == StatusCode::UNAUTHORIZED || resp.status() == StatusCode::FORBIDDEN {
            self.login(true).await?;
            let mut url = Url::parse(&format!("{}/api/files/download", self.base))
                .map_err(|e| LitePanError::Message(format!("URL :{e}")))?;
            {
                let mut q = url.query_pairs_mut();
                q.append_pair("account_id", &account_id.to_string());
                q.append_pair("file_id", file_id);
                q.append_pair("force_proxy", "1");
                if !file_name.is_empty() {
                    q.append_pair("file_name", file_name);
                }
            }
            resp = self
                .http
                .get(url)
                .send()
                .await
                .map_err(|e| LitePanError::Message(format!(":{e}")))?;
        }
        if !resp.status().is_success() {
            return Err(LitePanError::Message(format!(
                " HTTP {}",
                resp.status().as_u16()
            )));
        }
        let mut buf = Vec::new();
        let mut stream = resp.bytes_stream();
        while let Some(chunk) = stream.next().await {
            let Ok(chunk) = chunk else { break };
            buf.extend_from_slice(&chunk);
            if buf.len() > max_bytes {
                buf.truncate(max_bytes);
                break;
            }
        }
        Ok(buf)
    }

    pub async fn open_stream(
        &self,
        account_id: i64,
        file_id: &str,
        file_name: &str,
        range: &str,
        ua: &str,
    ) -> LpResult<Response> {
        let mut url = Url::parse(&format!("{}/api/files/download", self.base))
            .map_err(|e| LitePanError::Message(format!("URL :{e}")))?;
        {
            let mut q = url.query_pairs_mut();
            q.append_pair("account_id", &account_id.to_string());
            q.append_pair("file_id", file_id);
            q.append_pair("inline", "1");
            if !file_name.is_empty() {
                q.append_pair("file_name", file_name);
            }
        }
        // 115 CDN 直链与解析时的 User-Agent 绑定：必须把播放器自己的 UA 带给 LitePan，
        // 这样 LitePan 返回的 302 地址才能被同一个播放器直接跟随。
        let effective_ua = if ua.trim().is_empty() { USER_AGENT } else { ua.trim() };
        let header_ua = reqwest::header::HeaderValue::from_str(effective_ua).ok();
        let mut attempt = 0;
        loop {
            let mut req = self.stream_http.get(url.clone());
            if !range.is_empty() {
                req = req.header(reqwest::header::RANGE, range);
            }
            if let Some(value) = header_ua.clone() {
                req = req.header(reqwest::header::USER_AGENT, value);
            }
            let resp = req
                .send()
                .await
                .map_err(|e| LitePanError::Message(format!("?{e}")))?;
            let status = resp.status();
            if (status == StatusCode::UNAUTHORIZED || status == StatusCode::FORBIDDEN) && attempt == 0 {
                self.login(true).await?;
                attempt += 1;
                continue;
            }
            if status.is_redirection() || status.is_success() {
                return Ok(resp);
            }
            let text = resp.text().await.unwrap_or_default();
            let body = text.chars().take(300).collect::<String>();
            return Err(LitePanError::Message(format!(
                "播放请求 HTTP {}:{}",
                status.as_u16(),
                body
            )));
        }
    }

    pub async fn probe(&self) -> Value {
        let mut out = serde_json::Map::new();
        for (name, result) in [
            ("accounts", self.request(Method::GET, "/api/public/accounts", None, None).await),
            ("strm_tasks", self.request(Method::GET, "/api/admin/strm/tasks", None, None).await),
            ("offline_tasks", self.request(Method::GET, "/api/files/offline-download/tasks", None, None).await),
        ] {
            out.insert(
                name.to_string(),
                match result {
                    Ok(v) => v,
                    Err(e) => json!({"error": e.to_string()}),
                },
            );
        }
        Value::Object(out)
    }

    pub fn timeout(&self) -> Duration {
        self.timeout
    }
}

pub fn wire_items(items: &[Value]) -> Vec<Value> {
    items
        .iter()
        .filter_map(|it| {
            let obj = it.as_object()?;
            Some(json!({
                "id": obj.get("id").map(|v| v.to_string().trim_matches('"').to_string()).unwrap_or_default(),
                "name": obj.get("name").and_then(Value::as_str).unwrap_or(""),
                "size": obj.get("size").and_then(Value::as_i64).unwrap_or(0),
                "is_dir": obj.get("is_dir").and_then(Value::as_bool).unwrap_or(false),
            }))
        })
        .collect()
}

pub struct LitePanPool {
    cfg: Config,
    state: Arc<StateStore>,
    clients: RwLock<HashMap<String, Arc<LitePanClient>>>,
    creds_lock: tokio::sync::Mutex<()>,
}

impl LitePanPool {
    pub fn new(cfg: Config, state: Arc<StateStore>) -> Self {
        Self {
            cfg,
            state,
            clients: RwLock::new(HashMap::new()),
            creds_lock: tokio::sync::Mutex::new(()),
        }
    }

    pub fn creds(&self) -> (String, String, String) {
        // 内置引擎模式下始终使用容器 entrypoint 注入的本地凭据。
        // 这样旧的 /state/creds/litepan.json（例如以前连接外部 LitePan 的地址）
        // 不会覆盖内置引擎，也不会让页面重新要求用户登录 LitePan。
        if self.cfg.embedded_engine {
            return (
                self.cfg.litepan_base(),
                self.cfg.litepan_username.clone(),
                self.cfg.litepan_password.clone(),
            );
        }
        let url = {
            let s = self.state.get_str("litepan_url", "");
            if s.is_empty() { self.cfg.litepan_base() } else { s.trim_end_matches('/').to_string() }
        };
        let user = {
            let s = self.state.get_str("litepan_username", "");
            if s.is_empty() { self.cfg.litepan_username.clone() } else { s }
        };
        let pwd = {
            let s = self.state.get_str("litepan_password", "");
            if s.is_empty() { self.cfg.litepan_password.clone() } else { s }
        };
        (url, user, pwd)
    }

    pub fn insecure(&self) -> bool {
        if self.cfg.embedded_engine {
            return false;
        }
        self.state
            .get_bool("litepan_insecure", None)
            .unwrap_or_else(|| self.cfg.insecure_tls())
    }

    pub async fn client_for(&self, payload: &Value) -> Result<Arc<LitePanClient>, LitePanError> {
        let (srv_url, srv_user, srv_pwd) = self.creds();
        let (url, user, pwd) = if self.cfg.embedded_engine {
            (srv_url, srv_user, srv_pwd)
        } else {
            let url = payload
                .get("litepan_url")
                .and_then(Value::as_str)
                .filter(|s| !s.trim().is_empty())
                .unwrap_or(srv_url.as_str())
                .trim_end_matches('/')
                .to_string();
            let user = payload
                .get("username")
                .and_then(Value::as_str)
                .filter(|s| !s.trim().is_empty())
                .unwrap_or(srv_user.as_str())
                .to_string();
            let pwd = payload
                .get("password")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .unwrap_or(srv_pwd.as_str())
                .to_string();
            (url, user, pwd)
        };
        if pwd.is_empty() {
            return Err(LitePanError::Message(String::from(
                "?? LitePan ",
            )));
        }
        let key = crate::util::sha1_hex(&format!("{url}|{user}|{pwd}"));
        let existing = { self.clients.read().get(&key).cloned() };
        let client = if let Some(c) = existing {
            c
        } else {
            let _guard = self.creds_lock.lock().await;
            let existing = { self.clients.read().get(&key).cloned() };
            if let Some(c) = existing {
                c
            } else {
                let c = Arc::new(LitePanClient::new(
                    &url,
                    &user,
                    &pwd,
                    &self.cfg.state_dir,
                    !self.insecure(),
                )?);
                let mut guard = self.clients.write();
                if guard.len() > 8 {
                    guard.clear();
                }
                guard.insert(key, c.clone());
                c
            }
        };
        client.login(false).await?;
        Ok(client)
    }

    pub async fn client_for_account(&self, account_id: i64) -> Result<Arc<LitePanClient>, LitePanError> {
        self.client_for(&json!({"account_id": account_id})).await
    }

    pub async fn pick_account_id(&self, account_id: i64) -> LpResult<i64> {
        if account_id > 0 {
            return Ok(account_id);
        }
        let client = self.client_for(&Value::Null).await?;
        let account = client.pick_account(None).await?;
        Ok(account.get("id").and_then(Value::as_i64).unwrap_or(0))
    }

    pub fn clear(&self) {
        self.clients.write().clear();
    }

    pub fn default_client(&self) -> impl std::future::Future<Output = Result<Arc<LitePanClient>, LitePanError>> + '_ {
        self.client_for(&Value::Null)
    }
}

pub fn provider_from_caps(caps: &Value) -> Option<String> {
    for key in ["default_provider", "provider_kind", "provider", "default", "kind"] {
        if let Some(v) = caps.get(key).and_then(Value::as_str) {
            if !v.trim().is_empty() {
                return Some(v.trim().to_string());
            }
        }
    }
    for key in ["native", "native_offline", "cloud_offline", "offline_native"] {
        if caps.get(key).and_then(Value::as_bool) == Some(true) {
            return Some("native".into());
        }
    }
    for key in ["builtin", "builtin_downloader", "magnet"] {
        if caps.get(key).and_then(Value::as_bool) == Some(true) && caps.get("native").and_then(Value::as_bool) != Some(true) {
            return Some("builtin".into());
        }
    }
    None
}

pub fn name_from_url(url: &str) -> String {
    let raw = url.trim();
    if raw.starts_with("magnet:") {
        return raw.chars().take(80).collect();
    }
    let base = posix_basename(raw);
    if base.is_empty() {
        raw.chars().take(80).collect()
    } else {
        base
    }
}

pub(crate) fn root_candidate_rank(name: &str) -> u8 {
    let low = name.trim().to_lowercase();
    if low == "zpool" {
        0
    } else if matches!(
        low.as_str(),
        "media" | "movies" | "movie" | "video" | "videos" | "nas" | "storage" | "download" | "downloads"
    ) {
        1
    } else if low.contains('云') || low.contains('盘') {
        2
    } else {
        3
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use reqwest::header;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    async fn read_http_request(stream: &mut tokio::net::TcpStream) -> String {
        let mut buf = Vec::new();
        let mut chunk = [0u8; 1024];
        loop {
            let n = stream.read(&mut chunk).await.unwrap_or(0);
            if n == 0 {
                break;
            }
            buf.extend_from_slice(&chunk[..n]);
            if buf.windows(4).any(|w| w == b"\r\n\r\n") {
                break;
            }
        }
        String::from_utf8_lossy(&buf).to_string()
    }

    #[tokio::test]
    async fn open_stream_preserves_upstream_redirect_and_forwards_ua() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let request = read_http_request(&mut stream).await;
            let response = "HTTP/1.1 302 Found\r\nLocation: https://cdn.example/video.mp4?sign=abc\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
            let _ = stream.write_all(response.as_bytes()).await;
            let _ = stream.shutdown().await;
            request
        });
        let dir = std::env::temp_dir().join(format!("ark-litepan-test-{}", std::process::id()));
        let client = LitePanClient::new(
            &format!("http://{addr}"),
            "tester",
            "secret",
            dir.to_str().unwrap(),
            true,
        )
        .unwrap();
        let resp = client
            .open_stream(7, "file-7", "movie.mp4", "", "PlayerUA/1.0")
            .await
            .unwrap();
        let request = server.await.unwrap();

        assert_eq!(resp.status(), StatusCode::FOUND);
        assert_eq!(
            resp.headers()
                .get(header::LOCATION)
                .and_then(|v| v.to_str().ok()),
            Some("https://cdn.example/video.mp4?sign=abc")
        );
        let lower = request.to_lowercase();
        assert!(
            lower.contains("user-agent: playerua/1.0"),
            "request={request}"
        );
        assert!(
            request.contains(
                "/api/files/download?account_id=7&file_id=file-7&inline=1&file_name=movie.mp4"
            ),
            "request={request}"
        );
    }
}
