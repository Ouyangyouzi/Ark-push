use crate::state::StateStore;
use crate::util::{atomic_write, read_json};
use parking_lot::RwLock;
use reqwest::header::{HeaderMap, HeaderValue, ACCEPT, ACCEPT_LANGUAGE, AUTHORIZATION, USER_AGENT};
use reqwest::{Client, Method};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

const API_BASE: &str = "https://proapi.115.com";
const REFRESH_URL: &str = "https://passportapi.115.com/open/refreshToken";
const OAUTH_BASE: &str = "https://oauth.litepan.top";
const DEFAULT_UA: &str =
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36";
const TOKEN_LIFETIME_SECS: i64 = 2 * 60 * 60;
const REFRESH_ADVANCE_SECS: i64 = 15 * 60;
const PROFILE_TTL_SECS: i64 = 5 * 60;

#[derive(Debug, thiserror::Error)]
pub enum Pan115Error {
    #[error("{0}")]
    Message(String),
    #[error("115 认证已失效: {0}")]
    Auth(String),
    #[error("115 未登录")]
    NotLoggedIn,
}

pub type Pan115Result<T> = Result<T, Pan115Error>;

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct Pan115Auth {
    #[serde(default)]
    pub access_token: String,
    #[serde(default)]
    pub refresh_token: String,
    #[serde(default)]
    pub expires_at: i64,
    #[serde(default)]
    pub updated_at: i64,
}

#[derive(Debug, Clone)]
pub struct Pan115Download {
    pub url: String,
    pub size: i64,
    pub name: String,
    pub expires_at: i64,
}

#[derive(Clone)]
pub struct Pan115Store {
    state: Arc<StateStore>,
    http: Client,
    auth: Arc<RwLock<Option<Pan115Auth>>>,
    profile_cache: Arc<RwLock<Option<(i64, Value)>>>,
    offline_cache: Arc<RwLock<Option<(i64, Value)>>>,
    refresh_lock: Arc<tokio::sync::Mutex<()>>,
}

impl Pan115Store {
    pub fn new(state: Arc<StateStore>) -> Self {
        let http = Client::builder()
            .timeout(Duration::from_secs(40))
            .connect_timeout(Duration::from_secs(15))
            .user_agent(DEFAULT_UA)
            .build()
            .unwrap_or_else(|_| Client::new());
        let store = Self {
            state,
            http,
            auth: Arc::new(RwLock::new(None)),
            profile_cache: Arc::new(RwLock::new(None)),
            offline_cache: Arc::new(RwLock::new(None)),
            refresh_lock: Arc::new(tokio::sync::Mutex::new(())),
        };
        *store.auth.write() = store.load_auth();
        store
    }

    fn auth_path(&self) -> PathBuf {
        self.state.dir.join("creds").join("pan115.json")
    }

    fn load_auth(&self) -> Option<Pan115Auth> {
        read_json(&self.auth_path()).and_then(|v| serde_json::from_value(v).ok())
    }

    fn save_auth(&self, auth: &Pan115Auth) {
        let path = self.auth_path();
        if let Some(parent) = path.parent() {
            let _ = std::fs::create_dir_all(parent);
        }
        if let Ok(raw) = serde_json::to_vec(auth) {
            let _ = atomic_write(&path, &raw, Some(0o600));
        }
        *self.auth.write() = Some(auth.clone());
    }

    /// 导出 115 网页 Cookie / OAuth 登录凭据，供配置备份使用。
    pub fn export_backup(&self) -> Value {
        self.auth
            .read()
            .as_ref()
            .and_then(|a| serde_json::to_value(a).ok())
            .unwrap_or(Value::Null)
    }

    /// 从备份恢复 115 登录凭据。
    pub fn import_backup(&self, value: &Value) -> bool {
        if !value.is_object() {
            return false;
        }
        let Ok(auth) = serde_json::from_value::<Pan115Auth>(value.clone()) else {
            return false;
        };
        if auth.access_token.is_empty() && auth.refresh_token.is_empty() {
            return false;
        }
        self.save_auth(&auth);
        *self.profile_cache.write() = None;
        *self.offline_cache.write() = None;
        true
    }

    pub fn status(&self) -> Value {
        let auth = self.auth.read().clone().unwrap_or_default();
        json!({
            "ok": true,
            "connected": !auth.access_token.is_empty(),
            "has_refresh_token": !auth.refresh_token.is_empty(),
            "expires_at": auth.expires_at,
            "expires_in": (auth.expires_at - now()).max(0),
            "updated_at": auth.updated_at,
        })
    }

    pub fn is_connected(&self) -> bool {
        self.auth
            .read()
            .as_ref()
            .map(|a| !a.access_token.is_empty())
            .unwrap_or(false)
    }

    pub async fn profile(&self, force: bool) -> Pan115Result<Value> {
        if !force {
            if let Some((fetched_at, value)) = self.profile_cache.read().clone() {
                if now() - fetched_at < PROFILE_TTL_SECS {
                    return Ok(value);
                }
            }
        }
        let data = self
            .api_call(
                Method::GET,
                "/open/user/info",
                &[],
                None,
                None,
                None,
            )
            .await?;
        let nested_i64 = |path: &str| -> i64 {
            data.pointer(path)
                .and_then(|v| v.as_i64().or_else(|| v.as_str().and_then(|s| s.parse().ok())))
                .unwrap_or(0)
        };
        let vip_info = data.get("vip_info").cloned().unwrap_or(Value::Null);
        let profile = json!({
            "ok": true,
            "user_id": first_str(&data, &["user_id"]),
            "nickname": first_str(&data, &["user_name", "nickname"]),
            "vip": first_str(&vip_info, &["level_name", "name"]),
            "used_bytes": nested_i64("/rt_space_info/all_use/size"),
            "total_bytes": nested_i64("/rt_space_info/all_total/size"),
            "updated_at": now(),
        });
        *self.profile_cache.write() = Some((now(), profile.clone()));
        Ok(profile)
    }

    pub fn set_tokens(&self, access_token: &str, refresh_token: &str) -> Pan115Result<Value> {
        let access_token = access_token.trim();
        let refresh_token = refresh_token.trim();
        if access_token.is_empty() {
            return Err(Pan115Error::Message("access_token 不能为空".into()));
        }
        let old = self.auth.read().clone().unwrap_or_default();
        let refresh = if refresh_token.is_empty() {
            old.refresh_token
        } else {
            refresh_token.to_string()
        };
        let auth = Pan115Auth {
            access_token: access_token.to_string(),
            refresh_token: refresh,
            expires_at: now() + TOKEN_LIFETIME_SECS,
            updated_at: now(),
        };
        *self.profile_cache.write() = None;
        self.save_auth(&auth);
        self.state
            .set_setting("storage_driver", Value::String("115".into()));
        Ok(self.status())
    }

    pub fn clear(&self) {
        let _ = std::fs::remove_file(self.auth_path());
        *self.auth.write() = None;
        *self.profile_cache.write() = None;
    }

    async fn ensure_token(&self) -> Pan115Result<String> {
        let current = self.auth.read().clone();
        let Some(auth) = current else {
            return Err(Pan115Error::NotLoggedIn);
        };
        if !auth.access_token.is_empty()
            && (auth.expires_at <= 0 || auth.expires_at - now() > REFRESH_ADVANCE_SECS)
        {
            return Ok(auth.access_token);
        }
        self.refresh().await
    }

    pub async fn refresh(&self) -> Pan115Result<String> {
        let _guard = self.refresh_lock.lock().await;
        let Some(auth) = self.auth.read().clone() else {
            return Err(Pan115Error::NotLoggedIn);
        };
        if !auth.access_token.is_empty()
            && auth.expires_at > now() + REFRESH_ADVANCE_SECS
        {
            return Ok(auth.access_token);
        }
        let refresh_token = auth.refresh_token.trim().to_string();
        if refresh_token.is_empty() {
            return Err(Pan115Error::Auth("缺少 refresh_token，请重新授权".into()));
        }
        let resp = self
            .http
            .post(refresh_url())
            .header(USER_AGENT, DEFAULT_UA)
            .form(&[("refresh_token", refresh_token.as_str())])
            .send()
            .await
            .map_err(|e| Pan115Error::Message(format!("115 刷新请求失败: {e}")))?;
        let status = resp.status();
        let text = resp.text().await.unwrap_or_default();
        let payload: Value = serde_json::from_str(&text).unwrap_or(Value::Null);
        if !status.is_success() || !api_ok(&payload) {
            let msg = payload
                .get("message")
                .or_else(|| payload.get("msg"))
                .and_then(Value::as_str)
                .unwrap_or(&text);
            return Err(Pan115Error::Auth(format!(
                "115 刷新失败 HTTP {}: {}",
                status.as_u16(),
                truncate(msg, 300)
            )));
        }
        let data = payload.get("data").cloned().unwrap_or(payload);
        let access = first_str(&data, &["access_token", "accessToken"]);
        let next_refresh = first_str(&data, &["refresh_token", "refreshToken"]);
        if access.is_empty() {
            return Err(Pan115Error::Auth("115 刷新响应缺少 access_token".into()));
        }
        let next = Pan115Auth {
            access_token: access,
            refresh_token: if next_refresh.is_empty() {
                refresh_token
            } else {
                next_refresh
            },
            expires_at: now() + TOKEN_LIFETIME_SECS,
            updated_at: now(),
        };
        self.save_auth(&next);
        Ok(next.access_token)
    }

    async fn api_call(
        &self,
        method: Method,
        path: &str,
        query: &[(&str, String)],
        form: Option<&[(&str, String)]>,
        extra_headers: Option<HeaderMap>,
        out: Option<&mut Value>,
    ) -> Pan115Result<Value> {
        let mut token = self.ensure_token().await?;
        let mut retried = false;
        loop {
            let mut url = format!("{}{}", api_base(), path);
            if !query.is_empty() {
                let qs = url::form_urlencoded::Serializer::new(String::new())
                    .extend_pairs(query.iter().map(|(k, v)| (*k, v.as_str())))
                    .finish();
                url.push('?');
                url.push_str(&qs);
            }
            let mut req = self
                .http
                .request(method.clone(), &url)
                .header(AUTHORIZATION, format!("Bearer {token}"))
                .header(ACCEPT, "application/json, text/plain, */*")
                .header(ACCEPT_LANGUAGE, "zh-CN,zh;q=0.9,en;q=0.8");
            if let Some(form) = form {
                req = req.form(form);
            }
            if let Some(headers) = &extra_headers {
                req = req.headers(headers.clone());
            }
            crate::cloud_guard::wait_slot().await;
            let resp = req
                .send()
                .await
                .map_err(|e| Pan115Error::Message(format!("115 请求失败: {e}")))?;
            let status = resp.status();
            let text = resp.text().await.unwrap_or_default();
            let payload: Value = serde_json::from_str(&text).unwrap_or(Value::Null);
            let auth_error = is_auth_error(status.as_u16(), &payload);
            if auth_error && !retried {
                retried = true;
                token = self.refresh().await?;
                continue;
            }
            if !status.is_success() {
                return Err(Pan115Error::Message(format!(
                    "115 HTTP {}: {}",
                    status.as_u16(),
                    truncate(&text, 300)
                )));
            }
            if !api_ok(&payload) {
                let msg = payload
                    .get("message")
                    .or_else(|| payload.get("msg"))
                    .and_then(Value::as_str)
                    .unwrap_or(&text);
                if auth_error {
                    return Err(Pan115Error::Auth(format!(
                        "115 认证失败: {}",
                        truncate(msg, 300)
                    )));
                }
                return Err(Pan115Error::Message(format!(
                    "115 API 错误: {}",
                    truncate(msg, 300)
                )));
            }
            let data = payload.get("data").cloned().unwrap_or(Value::Null);
            if let Some(slot) = out {
                *slot = data.clone();
            }
            return Ok(data);
        }
    }

    pub async fn list_files(&self, parent_id: &str) -> Pan115Result<Vec<Value>> {
        let cid = normalize_id(parent_id);
        let mut out = Vec::new();
        let mut offset = 0usize;
        let mut total = 0i64;
        let mut page = 0usize;
        loop {
            page += 1;
            let limit = if page <= 2 { 300usize } else { 1000usize };
            let mut data = Value::Null;
            self.api_call(
                Method::GET,
                "/open/ufile/files",
                &[
                    ("cid", cid.clone()),
                    ("limit", limit.to_string()),
                    ("offset", offset.to_string()),
                    ("show_dir", "1".to_string()),
                ],
                None,
                None,
                Some(&mut data),
            )
            .await?;
            let items = data
                .as_array()
                .cloned()
                .or_else(|| data.get("data").and_then(Value::as_array).cloned())
                .unwrap_or_default();
            if page == 1 {
                total = data
                    .get("count")
                    .and_then(Value::as_i64)
                    .unwrap_or(items.len() as i64);
            }
            if items.is_empty() {
                break;
            }
            for it in &items {
                if let Some(n) = normalize_item(it) {
                    out.push(n);
                }
            }
            offset += items.len();
            if (total > 0 && out.len() as i64 >= total) || items.len() < limit || page >= 60 {
                break;
            }
        }
        Ok(out)
    }

    pub async fn get_file_info(&self, file_id: &str) -> Pan115Result<Value> {
        let mut data = Value::Null;
        self.api_call(
            Method::GET,
            "/open/folder/get_info",
            &[("file_id", normalize_id(file_id))],
            None,
            None,
            Some(&mut data),
        )
        .await?;
        let raw = data
            .as_array()
            .and_then(|a| a.first())
            .cloned()
            .unwrap_or(data);
        normalize_item(&raw).ok_or_else(|| Pan115Error::Message("115 文件信息为空".into()))
    }

    pub async fn resolve_dir(&self, path: &str, create: bool) -> Pan115Result<Value> {
        let clean = path.trim().trim_matches('/');
        let mut parent_id = "0".to_string();
        let mut walked: Vec<String> = Vec::new();
        if !clean.is_empty() {
            for seg in clean.split('/').filter(|s| !s.trim().is_empty()) {
                let items = self.list_files(&parent_id).await?;
                let found = items.iter().find(|it| {
                    truthy(it.get("is_dir"))
                        && it
                            .get("name")
                            .and_then(Value::as_str)
                            .map(|n| n.eq_ignore_ascii_case(seg))
                            .unwrap_or(false)
                });
                let id = if let Some(it) = found {
                    it.get("id").and_then(Value::as_str).unwrap_or("").to_string()
                } else if create {
                    self.create_folder(&parent_id, seg).await?.get("id").and_then(Value::as_str).unwrap_or("").to_string()
                } else {
                    return Err(Pan115Error::Message(format!("目录不存在: /{clean}")));
                };
                if id.is_empty() {
                    return Err(Pan115Error::Message(format!("115 目录缺少 ID: {seg}")));
                }
                parent_id = id;
                walked.push(seg.to_string());
            }
        }
        let items = self.list_files(&parent_id).await?;
        Ok(json!({
            "parent_id": parent_id,
            "path": walked.join("/"),
            "items": items,
        }))
    }

    pub async fn resolve_dir_root_fallback(&self, path: &str) -> Pan115Result<Value> {
        let clean = path.trim().trim_matches('/');
        if clean.is_empty() {
            return self.resolve_dir("", false).await;
        }
        if let Ok(found) = self.resolve_dir(clean, false).await {
            return Ok(found);
        }
        let roots = self.list_files("0").await?;
        let mut tops: Vec<(u8, String, String)> = roots
            .iter()
            .filter(|item| truthy(item.get("is_dir")))
            .filter_map(|item| {
                let name = item.get("name").and_then(Value::as_str)?.trim().to_string();
                let id = item.get("id").and_then(Value::as_str)?.trim().to_string();
                (!name.is_empty() && !id.is_empty()).then(|| {
                    (crate::litepan::root_candidate_rank(&name), name, id)
                })
            })
            .collect();
        tops.sort_by(|left, right| left.0.cmp(&right.0).then_with(|| left.1.cmp(&right.1)));
        let segments: Vec<&str> = clean.split('/').filter(|seg| !seg.trim().is_empty()).collect();
        if segments.is_empty() {
            return Err(Pan115Error::Message(format!("目录不存在: /{clean}")));
        }
        for (_, top_name, top_id) in tops {
            if segments.first().is_some_and(|seg| *seg == top_name) {
                continue;
            }
            let mut parent_id = top_id;
            let mut walked = vec![top_name];
            let mut ok = true;
            for seg in &segments {
                let listed = match self.list_files(&parent_id).await {
                    Ok(items) => items,
                    Err(_) => {
                        ok = false;
                        break;
                    }
                };
                let Some(hit) = listed.iter().find(|item| {
                    truthy(item.get("is_dir"))
                        && item.get("name").and_then(Value::as_str) == Some(*seg)
                }) else {
                    ok = false;
                    break;
                };
                parent_id = hit
                    .get("id")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                if parent_id.is_empty() {
                    ok = false;
                    break;
                }
                walked.push((*seg).to_string());
            }
            if !ok {
                continue;
            }
            let items = self.list_files(&parent_id).await?;
            return Ok(json!({
                "parent_id": parent_id,
                "path": walked.join("/"),
                "items": items,
            }));
        }
        Err(Pan115Error::Message(format!("目录不存在: /{clean}")))
    }

    pub async fn download_url(&self, file_id: &str, ua: &str) -> Pan115Result<Pan115Download> {
        let info = self.get_file_info(file_id).await?;
        let pick_code = first_str(&info, &["pick_code", "pickcode", "pc", "code"]);
        if pick_code.is_empty() {
            return Err(Pan115Error::Message(format!(
                "115 文件 {} 缺少 pick_code",
                file_id
            )));
        }
        let ua = if ua.trim().is_empty() { DEFAULT_UA } else { ua.trim() };
        let mut headers = HeaderMap::new();
        headers.insert(USER_AGENT, HeaderValue::from_str(ua).unwrap_or(HeaderValue::from_static(DEFAULT_UA)));
        let mut data = Value::Null;
        self.api_call(
            Method::POST,
            "/open/ufile/downurl",
            &[],
            Some(&[("pick_code", pick_code)]),
            Some(headers),
            Some(&mut data),
        )
        .await?;
        let url = find_http_url(&data)
            .ok_or_else(|| Pan115Error::Message("115 未返回下载直链".into()))?;
        let size = first_i64(&info, &["size", "size_byte", "fs", "s"]).max(0);
        let name = first_str(&info, &["name", "file_name", "fn"]);
        Ok(Pan115Download {
            url,
            size,
            name,
            expires_at: now() + 5 * 60,
        })
    }

    pub async fn create_folder(&self, parent_id: &str, name: &str) -> Pan115Result<Value> {
        let name = name.trim();
        if name.is_empty() {
            return Err(Pan115Error::Message("文件夹名称不能为空".into()));
        }
        let mut data = Value::Null;
        self.api_call(
            Method::POST,
            "/open/folder/add",
            &[],
            Some(&[
                ("pid", normalize_id(parent_id)),
                ("file_name", name.to_string()),
            ]),
            None,
            Some(&mut data),
        )
        .await?;
        let id = first_str(&data, &["cid", "file_id", "id"]);
        Ok(json!({"id": id, "name": name, "is_dir": true}))
    }

    pub async fn rename(&self, file_id: &str, new_name: &str) -> Pan115Result<()> {
        self.api_call(
            Method::POST,
            "/open/ufile/update",
            &[],
            Some(&[
                ("file_id", normalize_id(file_id)),
                ("file_name", new_name.trim().to_string()),
            ]),
            None,
            None,
        )
        .await?;
        Ok(())
    }

    pub async fn move_files(&self, ids: &[String], target_parent: &str) -> Pan115Result<()> {
        if ids.is_empty() {
            return Ok(());
        }
        self.api_call(
            Method::POST,
            "/open/ufile/move",
            &[],
            Some(&[
                ("file_ids", ids.join(",")),
                ("to_cid", normalize_id(target_parent)),
            ]),
            None,
            None,
        )
        .await?;
        Ok(())
    }

    pub async fn copy_files(&self, ids: &[String], target_parent: &str) -> Pan115Result<()> {
        if ids.is_empty() {
            return Ok(());
        }
        self.api_call(
            Method::POST,
            "/open/ufile/copy",
            &[],
            Some(&[
                ("file_id", ids.join(",")),
                ("pid", normalize_id(target_parent)),
                ("nodupli", "0".to_string()),
            ]),
            None,
            None,
        )
        .await?;
        Ok(())
    }

    pub async fn delete_files(&self, ids: &[String]) -> Pan115Result<()> {
        if ids.is_empty() {
            return Ok(());
        }
        self.api_call(
            Method::POST,
            "/open/ufile/delete",
            &[],
            Some(&[("file_ids", ids.join(","))]),
            None,
            None,
        )
        .await?;
        Ok(())
    }

    pub fn invalidate_offline_cache(&self) {
        *self.offline_cache.write() = None;
    }

    pub async fn offline_add(&self, urls: &[String], parent_id: &str) -> Pan115Result<Value> {
        self.invalidate_offline_cache();
        let urls: Vec<&str> = urls.iter().map(|s| s.trim()).filter(|s| !s.is_empty()).collect();
        if urls.is_empty() {
            return Err(Pan115Error::Message("离线链接不能为空".into()));
        }
        let mut data = Value::Null;
        self.api_call(
            Method::POST,
            "/open/offline/add_task_urls",
            &[],
            Some(&[
                ("urls", urls.join("\n")),
                ("wp_path_id", normalize_id(parent_id)),
            ]),
            None,
            Some(&mut data),
        )
        .await?;
        Ok(data)
    }

    pub async fn offline_tasks(&self) -> Pan115Result<Value> {
        let mut all_tasks = Vec::new();
        let mut page = 1usize;
        loop {
            let mut data = Value::Null;
            self.api_call(
                Method::GET,
                "/open/offline/get_task_list",
                &[("page", page.to_string())],
                None,
                None,
                Some(&mut data),
            )
            .await?;
            let tasks = data
                .get("tasks")
                .and_then(Value::as_array)
                .cloned()
                .or_else(|| data.as_array().cloned())
                .unwrap_or_default();
            let page_count = data
                .get("page_count")
                .and_then(|v| v.as_i64().or_else(|| v.as_str().and_then(|s| s.parse().ok())))
                .unwrap_or(1)
                .max(1);
            let task_count = tasks.len();
            all_tasks.extend(tasks);
            if task_count == 0 || page as i64 >= page_count || page >= 100 {
                break;
            }
            page += 1;
        }
        Ok(json!({"tasks": all_tasks}))
    }

    /// 只读取内存缓存，不发起任何 115 请求；用于记录页等被动展示场景。
    pub fn offline_tasks_snapshot(&self) -> Option<Value> {
        self.offline_cache.read().as_ref().map(|(_, value)| value.clone())
    }

    pub async fn offline_tasks_cached(&self, force: bool) -> Pan115Result<Value> {
        if !force {
            if let Some((at, value)) = self.offline_cache.read().clone() {
                if chrono::Utc::now().timestamp() - at < 60 {
                    return Ok(value);
                }
            }
        }
        self.invalidate_offline_cache();
        let value = self.offline_tasks().await?;
        *self.offline_cache.write() = Some((chrono::Utc::now().timestamp(), value.clone()));
        Ok(value)
    }

    pub async fn offline_delete(&self, info_hash: &str) -> Pan115Result<()> {
        self.invalidate_offline_cache();
        self.api_call(
            Method::POST,
            "/open/offline/del_task",
            &[],
            Some(&[
                ("info_hash", info_hash.trim().to_string()),
                ("del_source_file", "0".to_string()),
            ]),
            None,
            None,
        )
        .await?;
        Ok(())
    }

    pub async fn recycle_items(&self, limit: usize, offset: usize) -> Pan115Result<Value> {
        let data = self
            .api_call(
                Method::GET,
                "/open/rb/list",
                &[
                    ("limit", limit.clamp(1, 200).to_string()),
                    ("offset", offset.to_string()),
                ],
                None,
                None,
                None,
            )
            .await?;
        let object = data.as_object().cloned().unwrap_or_default();
        let count = object
            .get("count")
            .and_then(|v| v.as_i64().or_else(|| v.as_str().and_then(|s| s.parse().ok())))
            .unwrap_or(0);
        let offset = object
            .get("offset")
            .and_then(|v| v.as_i64().or_else(|| v.as_str().and_then(|s| s.parse().ok())))
            .unwrap_or(0);
        let mut items = Vec::new();
        for (key, value) in object {
            if matches!(key.as_str(), "count" | "offset" | "limit" | "rb_pass") {
                continue;
            }
            let Some(file) = value.as_object() else { continue };
            let tid = file
                .get("id")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or(key.as_str())
                .to_string();
            if tid.is_empty() {
                continue;
            }
            let name = file
                .get("file_name")
                .or_else(|| file.get("name"))
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            let deleted_at = file
                .get("delete_time")
                .or_else(|| file.get("dtime"))
                .and_then(|v| v.as_i64().or_else(|| v.as_str().and_then(|s| s.parse().ok())))
                .unwrap_or(0);
            items.push(json!({
                "tid": tid,
                "name": name,
                "deleted_at": deleted_at,
                "size": file.get("size").and_then(|v| v.as_i64().or_else(|| v.as_str().and_then(|s| s.parse().ok()))).unwrap_or(0),
            }));
        }
        Ok(json!({"count": count, "offset": offset, "items": items}))
    }

    pub async fn recycle_delete(&self, tids: &[String]) -> Pan115Result<()> {
        let clean: Vec<&str> = tids.iter().map(|s| s.trim()).filter(|s| !s.is_empty()).collect();
        if clean.is_empty() {
            return Ok(());
        }
        self.api_call(
            Method::POST,
            "/open/rb/del",
            &[],
            Some(&[("tid", clean.join(","))]),
            None,
            None,
        )
        .await?;
        Ok(())
    }

    pub async fn start_oauth(&self) -> Pan115Result<Value> {
        let resp = self
            .http
            .post(format!("{}/api/oauth/start", oauth_base()))
            .json(&json!({
                "driver_type": "115网盘Open",
                "callback_url": format!("{}/callback-popup", oauth_base()),
            }))
            .send()
            .await
            .map_err(|e| Pan115Error::Message(format!("OAuth 服务连接失败: {e}")))?;
        let text = resp.text().await.unwrap_or_default();
        let payload: Value = serde_json::from_str(&text).unwrap_or(Value::Null);
        if !truthy(payload.get("success")) {
            return Err(Pan115Error::Message(
                payload
                    .get("message")
                    .and_then(Value::as_str)
                    .unwrap_or(&text)
                    .to_string(),
            ));
        }
        let data = payload.get("data").cloned().unwrap_or(payload);
        let session_id = first_str(&data, &["session_id", "sessionId"]);
        let oauth_url = first_str(&data, &["oauth_url", "url"]);
        if session_id.is_empty() || oauth_url.is_empty() {
            return Err(Pan115Error::Message("OAuth 服务未返回 session_id/oauth_url".into()));
        }
        Ok(json!({"session_id": session_id, "oauth_url": oauth_url}))
    }

    pub async fn poll_oauth(&self, session_id: &str, confirm: bool) -> Pan115Result<Value> {
        let resp = self
            .http
            .get(format!("{}/api/oauth/status/{session_id}", oauth_base()))
            .send()
            .await
            .map_err(|e| Pan115Error::Message(format!("OAuth 状态查询失败: {e}")))?;
        let text = resp.text().await.unwrap_or_default();
        let payload: Value = serde_json::from_str(&text).unwrap_or(Value::Null);
        let data = payload.get("data").cloned().unwrap_or(payload.clone());
        let status = first_str(&data, &["status"]);
        if status == "success" {
            let tokens = data
                .get("token_data")
                .or_else(|| data.get("tokens"))
                .or_else(|| data.get("data"))
                .cloned()
                .unwrap_or(Value::Null);
            let access = first_str(&tokens, &["access_token", "accessToken"]);
            let refresh = first_str(&tokens, &["refresh_token", "refreshToken"]);
            if access.is_empty() {
                return Err(Pan115Error::Message("OAuth 成功但未返回 access_token".into()));
            }
            self.set_tokens(&access, &refresh)?;
            if confirm {
                let _ = self
                    .http
                    .post(format!("{}/api/oauth/confirm-received/{session_id}", oauth_base()))
                    .send()
                    .await;
            }
        }
        Ok(json!({"status": status, "data": data, "raw": payload}))
    }
}

fn now() -> i64 {
    chrono::Utc::now().timestamp()
}

fn api_base() -> String {
    std::env::var("PAN115_API_BASE")
        .unwrap_or_else(|_| API_BASE.to_string())
        .trim_end_matches('/')
        .to_string()
}

fn refresh_url() -> String {
    std::env::var("PAN115_REFRESH_URL")
        .unwrap_or_else(|_| REFRESH_URL.to_string())
}

fn oauth_base() -> String {
    std::env::var("PAN115_OAUTH_BASE")
        .unwrap_or_else(|_| OAUTH_BASE.to_string())
        .trim_end_matches('/')
        .to_string()
}

fn normalize_id(raw: &str) -> String {
    let v = raw.trim();
    if v.is_empty() {
        "0".to_string()
    } else {
        v.to_string()
    }
}

fn truthy(v: Option<&Value>) -> bool {
    match v {
        Some(Value::Bool(b)) => *b,
        Some(Value::Number(n)) => n.as_i64().unwrap_or(0) != 0,
        Some(Value::String(s)) => matches!(s.trim().to_ascii_lowercase().as_str(), "1" | "true" | "ok"),
        _ => false,
    }
}

fn api_ok(payload: &Value) -> bool {
    let state_ok = match payload.get("state") {
        Some(v) => truthy(Some(v)),
        None => true,
    };
    if !state_ok {
        return false;
    }
    let code = payload.get("code").and_then(Value::as_i64).unwrap_or(0);
    code == 0 || code == 200
}

fn is_auth_error(status: u16, payload: &Value) -> bool {
    if status == 401 || status == 403 {
        return true;
    }
    let code = payload
        .get("code")
        .and_then(|v| v.as_i64().or_else(|| v.as_str().and_then(|s| s.parse().ok())))
        .unwrap_or(0);
    matches!(code, 99 | 401 | 40140125 | 40140126)
        || code.to_string().starts_with("401")
}

fn first_str(v: &Value, keys: &[&str]) -> String {
    for key in keys {
        if let Some(s) = v.get(*key).and_then(Value::as_str) {
            let s = s.trim();
            if !s.is_empty() {
                return s.to_string();
            }
        }
        if let Some(n) = v.get(*key).and_then(Value::as_i64) {
            return n.to_string();
        }
    }
    String::new()
}

fn first_i64(v: &Value, keys: &[&str]) -> i64 {
    for key in keys {
        if let Some(n) = v.get(*key).and_then(Value::as_i64) {
            return n;
        }
        if let Some(s) = v.get(*key).and_then(Value::as_str) {
            if let Ok(n) = s.trim().parse::<i64>() {
                return n;
            }
        }
    }
    0
}

fn normalize_item(raw: &Value) -> Option<Value> {
    let id = first_str(raw, &["fid", "file_id", "id", "cid"]);
    if id.is_empty() {
        return None;
    }
    let name = first_str(raw, &["fn", "file_name", "name"]);
    if name.is_empty() {
        return None;
    }
    let is_dir = first_str(raw, &["file_category", "fc", "is_dir"]) == "0"
        || truthy(raw.get("is_dir"));
    let size = first_i64(raw, &["fs", "size_byte", "size", "s"]);
    let pick_code = first_str(raw, &["pc", "pick_code", "pickcode", "code"]);
    let modified = first_str(raw, &["upt", "t", "uetime", "utime", "ptime"]);
    Some(json!({
        "id": id,
        "name": name,
        "size": size.max(0),
        "is_dir": is_dir,
        "pick_code": pick_code,
        "modified": modified,
    }))
}

fn find_http_url(v: &Value) -> Option<String> {
    match v {
        Value::String(s) => {
            let s = s.trim().trim_matches('"').to_string();
            if s.starts_with("http://") || s.starts_with("https://") {
                Some(s)
            } else {
                None
            }
        }
        Value::Array(arr) => arr.iter().find_map(find_http_url),
        Value::Object(map) => {
            for key in ["url", "download_url", "downloadUrl", "link", "file_url"] {
                if let Some(found) = map.get(key).and_then(find_http_url) {
                    return Some(found);
                }
            }
            map.values().find_map(find_http_url)
        }
        _ => None,
    }
}

fn truncate(s: &str, n: usize) -> String {
    s.chars().take(n).collect()
}

