use base64::Engine as _;
use num_bigint::BigUint;
use rand::Rng;
use crate::state::StateStore;
use crate::util::{atomic_write, read_json};
use parking_lot::{Mutex, RwLock};
use reqwest::header::{HeaderMap, HeaderValue, ACCEPT, ACCEPT_LANGUAGE, AUTHORIZATION, CONTENT_TYPE, COOKIE, REFERER, USER_AGENT};
use reqwest::{Client, Method};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;
use std::time::Duration;

const API_BASE: &str = "https://proapi.115.com";
const WEB_API_BASE: &str = "https://webapi.115.com";
const QRCODE_API_BASE: &str = "https://qrcodeapi.115.com";
const PASSPORT_API_BASE: &str = "https://passportapi.115.com";
const LIXIAN_BASE: &str = "https://lixian.115.com";
const REFRESH_URL: &str = "https://passportapi.115.com/open/refreshToken";
const OAUTH_BASE: &str = "https://oauth.litepan.top";
const DEFAULT_UA: &str =
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36";
const IPAD_UA: &str = "Mozilla/5.0 (iPad; CPU OS 17_4 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.4 Mobile/15E148 Safari/604.1";
const ANDROID_UA: &str = "Mozilla/5.0 (Linux; Android 14; Pixel 8) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Mobile Safari/537.36";
const TOKEN_LIFETIME_SECS: i64 = 2 * 60 * 60;
const REFRESH_ADVANCE_SECS: i64 = 15 * 60;
const PROFILE_TTL_SECS: i64 = 5 * 60;
/// 115 原生搜索结果缓存：同一关键词短时间内重复搜索不再请求 115，降低风控概率。
const SEARCH_CACHE_TTL_SECS: i64 = 10 * 60;
/// 搜索失败（含登录失效）只做短暂负缓存，避免连续失败刷接口。
const SEARCH_ERROR_CACHE_TTL_SECS: i64 = 60;
/// 父目录路径缓存；成功结果同时写入 fileindex 做持久缓存。
const CATEGORY_PATH_CACHE_TTL_SECS: i64 = 30 * 60;
const CATEGORY_PATH_ERROR_CACHE_TTL_SECS: i64 = 60;
const SEARCH_CACHE_MAX_ENTRIES: usize = 256;
/// 与存储引擎的「智能主动认证刷新」共用同一个开关。
pub const AUTH_REFRESH_SETTING: &str = "auth_active_refresh_enabled";
const DEFAULT_COOKIE_CHECK_INTERVAL_SECS: i64 = 6 * 60 * 60;
const MIN_COOKIE_CHECK_INTERVAL_SECS: i64 = 30 * 60;
const MAX_COOKIE_CHECK_INTERVAL_SECS: i64 = 7 * 24 * 60 * 60;
const AUTH_VERIFIED_SAVE_GAP_SECS: i64 = 15 * 60;
const AUTH_RETRY_BASE_SECS: i64 = 60;
const AUTH_RETRY_MAX_SECS: i64 = 60 * 60;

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
    /// 真实网页/客户端 Cookie（UID/CID/SEID/KID）。
    #[serde(default)]
    pub cookie: String,
    /// 扫码绑定的客户端类型，例如 115ipad / 115android / web。
    #[serde(default)]
    pub app: String,
    #[serde(default)]
    pub user_id: String,
    #[serde(default)]
    pub nickname: String,
    /// 最近一次确认凭据有效的时间（扫码/粘贴登录、后台巡检或成功请求）。
    #[serde(default)]
    pub last_verified_at: i64,
    /// 最近一次真正发出刷新请求的时间；用于失败退避，避免连续打刷新接口。
    #[serde(default)]
    pub last_refresh_at: i64,
    #[serde(default)]
    pub last_auth_attempt_at: i64,
    #[serde(default)]
    pub refresh_failures: u32,
    #[serde(default)]
    pub auth_expired: bool,
    #[serde(default)]
    pub last_auth_error: String,
}

#[derive(Debug, Clone)]
struct Pan115QrSession {
    uid: String,
    time: String,
    sign: String,
    app: String,
    created_at: i64,
}

#[derive(Debug, Clone)]
pub struct Pan115Download {
    pub url: String,
    pub size: i64,
    pub name: String,
    pub expires_at: i64,
}

#[derive(Debug, Clone)]
struct Pan115CachedSearch {
    expires_at: i64,
    rows: Vec<Value>,
    error: Option<String>,
    auth_error: bool,
}

#[derive(Debug, Clone)]
struct Pan115CachedPath {
    expires_at: i64,
    path: String,
    error: Option<String>,
}

#[derive(Clone)]
pub struct Pan115Store {
    state: Arc<StateStore>,
    http: Client,
    auth: Arc<RwLock<Option<Pan115Auth>>>,
    profile_cache: Arc<RwLock<Option<(i64, Value)>>>,
    offline_cache: Arc<RwLock<Option<(i64, Value)>>>,
    search_cache: Arc<RwLock<HashMap<String, Pan115CachedSearch>>>,
    category_path_cache: Arc<RwLock<HashMap<String, Pan115CachedPath>>>,
    search_lock: Arc<tokio::sync::Mutex<()>>,
    refresh_lock: Arc<tokio::sync::Mutex<()>>,
    qr_sessions: Arc<Mutex<HashMap<String, Pan115QrSession>>>,
    last_activity_at: Arc<AtomicI64>,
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
            search_cache: Arc::new(RwLock::new(HashMap::new())),
            category_path_cache: Arc::new(RwLock::new(HashMap::new())),
            search_lock: Arc::new(tokio::sync::Mutex::new(())),
            refresh_lock: Arc::new(tokio::sync::Mutex::new(())),
            qr_sessions: Arc::new(Mutex::new(HashMap::new())),
            last_activity_at: Arc::new(AtomicI64::new(0)),
        };
        let loaded = store.load_auth();
        if let Some(activity) = loaded
            .as_ref()
            .map(|a| a.last_verified_at.max(a.updated_at))
            .filter(|t| *t > 0)
        {
            store.last_activity_at.store(activity, Ordering::Relaxed);
        }
        *store.auth.write() = loaded;
        store
    }

    fn auth_path(&self) -> PathBuf {
        self.state.dir.join("creds").join("pan115.json")
    }

    fn load_auth(&self) -> Option<Pan115Auth> {
        read_json(&self.auth_path()).and_then(|v| {
            let mut auth: Pan115Auth = serde_json::from_value(v).ok()?;
            if auth.last_verified_at == 0 {
                auth.last_verified_at = auth.updated_at;
            }
            Some(auth)
        })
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

    fn mutate_auth<F: FnOnce(&mut Pan115Auth) -> bool>(&self, update: F) {
        let next = {
            let mut guard = self.auth.write();
            match guard.as_mut() {
                Some(auth) => {
                    if update(auth) {
                        Some(auth.clone())
                    } else {
                        None
                    }
                }
                None => None,
            }
        };
        if let Some(auth) = next {
            self.save_auth(&auth);
        }
    }

    fn note_activity(&self) {
        self.last_activity_at.store(now(), Ordering::Relaxed);
    }

    /// 成功请求/主动校验后更新保活元数据；普通成功请求最多每 15 分钟落盘一次。
    fn note_auth_success(&self, cookie: Option<&str>, refreshed: bool) {
        let now_ts = now();
        self.last_activity_at.store(now_ts, Ordering::Relaxed);
        let cookie = cookie.map(|c| c.trim().to_string());
        self.mutate_auth(|auth| {
            if let Some(cookie) = cookie.as_deref() {
                if auth.cookie.trim() != cookie {
                    return false;
                }
            }
            let stale = now_ts.saturating_sub(auth.last_verified_at) >= AUTH_VERIFIED_SAVE_GAP_SECS;
            let dirty = refreshed
                || auth.auth_expired
                || !auth.last_auth_error.is_empty()
                || auth.refresh_failures > 0
                || stale;
            if !dirty {
                return false;
            }
            auth.last_verified_at = now_ts;
            auth.auth_expired = false;
            auth.last_auth_error.clear();
            auth.refresh_failures = 0;
            if refreshed {
                auth.last_refresh_at = now_ts;
            }
            true
        });
    }

    fn note_auth_attempt(&self) {
        let now_ts = now();
        self.mutate_auth(|auth| {
            auth.last_auth_attempt_at = now_ts;
            true
        });
    }

    fn note_auth_failure(&self, message: &str, expired: bool) {
        let text: String = message.chars().take(260).collect();
        let now_ts = now();
        self.mutate_auth(|auth| {
            auth.last_auth_attempt_at = now_ts;
            auth.refresh_failures = auth.refresh_failures.saturating_add(1).min(16);
            auth.last_auth_error = text.clone();
            if expired {
                auth.auth_expired = true;
            }
            true
        });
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
        let Ok(mut auth) = serde_json::from_value::<Pan115Auth>(value.clone()) else {
            return false;
        };
        if auth.access_token.is_empty() && auth.refresh_token.is_empty() && auth.cookie.is_empty() {
            return false;
        }
        if auth.last_verified_at == 0 {
            auth.last_verified_at = auth.updated_at;
        }
        self.last_activity_at
            .store(auth.last_verified_at, Ordering::Relaxed);
        self.save_auth(&auth);
        *self.profile_cache.write() = None;
        *self.offline_cache.write() = None;
        self.clear_search_cache();
        true
    }

    pub fn status(&self) -> Value {
        let auth = self.auth.read().clone().unwrap_or_default();
        let has_cookie = !auth.cookie.trim().is_empty();
        let has_token = !auth.access_token.is_empty();
        let mode = if has_cookie {
            "cookie"
        } else if has_token {
            "oauth"
        } else {
            "none"
        };
        let now_ts = now();
        let next_check_sec = if mode == "cookie" && !auth.auth_expired {
            let last_ok = auth.last_verified_at.max(self.last_activity_at.load(Ordering::Relaxed));
            Some((last_ok + cookie_check_interval_secs() - now_ts).max(0))
        } else {
            None
        };
        json!({
            "ok": true,
            "connected": has_cookie || has_token,
            "mode": mode,
            "has_cookie": has_cookie,
            "app": auth.app,
            "user_id": auth.user_id,
            "nickname": auth.nickname,
            "has_refresh_token": !auth.refresh_token.is_empty(),
            "expires_at": auth.expires_at,
            "expires_in": (auth.expires_at - now_ts).max(0),
            "updated_at": auth.updated_at,
            "auth_active_refresh": self.active_refresh_enabled(),
            "auth_expired": auth.auth_expired,
            "last_verified_at": auth.last_verified_at,
            "last_refresh_at": auth.last_refresh_at,
            "last_activity_at": self.last_activity_at.load(Ordering::Relaxed),
            "last_auth_error": auth.last_auth_error,
            "refresh_failures": auth.refresh_failures,
            "cookie_check_interval_sec": cookie_check_interval_secs(),
            "next_check_in_sec": next_check_sec,
        })
    }

    pub fn active_refresh_enabled(&self) -> bool {
        self.state
            .get_bool(AUTH_REFRESH_SETTING, Some(true))
            .unwrap_or(true)
    }

    pub fn set_active_refresh_enabled(&self, enabled: bool) {
        self.state
            .set_setting(AUTH_REFRESH_SETTING, Value::Bool(enabled));
    }

    pub fn is_connected(&self) -> bool {
        self.auth
            .read()
            .as_ref()
            .map(|a| !a.cookie.trim().is_empty() || !a.access_token.is_empty())
            .unwrap_or(false)
    }

    fn auth_cookie(&self) -> Option<(String, &'static str)> {
        let auth = self.auth.read();
        let a = auth.as_ref()?;
        let cookie = a.cookie.trim();
        if cookie.is_empty() {
            return None;
        }
        Some((cookie.to_string(), app_user_agent(&a.app)))
    }

    fn clear_search_cache(&self) {
        self.search_cache.write().clear();
        self.category_path_cache.write().clear();
    }

    fn cached_search(&self, key: &str) -> Option<Pan115Result<Vec<Value>>> {
        let cache = self.search_cache.read();
        let entry = cache.get(key)?;
        if now() >= entry.expires_at {
            return None;
        }
        Some(match &entry.error {
            Some(message) if entry.auth_error => Err(Pan115Error::Auth(message.clone())),
            Some(message) => Err(Pan115Error::Message(message.clone())),
            None => Ok(entry.rows.clone()),
        })
    }

    fn store_search_cache(
        &self,
        key: String,
        rows: Vec<Value>,
        error: Option<String>,
        auth_error: bool,
        ttl_secs: i64,
    ) {
        let now_ts = now();
        let mut cache = self.search_cache.write();
        if cache.len() >= SEARCH_CACHE_MAX_ENTRIES {
            cache.retain(|_, entry| entry.expires_at > now_ts);
        }
        if cache.len() >= SEARCH_CACHE_MAX_ENTRIES {
            cache.clear();
        }
        cache.insert(
            key,
            Pan115CachedSearch {
                expires_at: now_ts.saturating_add(ttl_secs),
                rows,
                error,
                auth_error,
            },
        );
    }

    fn cached_category_path(&self, cid: &str) -> Option<Pan115Result<String>> {
        let cache = self.category_path_cache.read();
        let entry = cache.get(cid)?;
        if now() >= entry.expires_at {
            return None;
        }
        Some(match &entry.error {
            Some(message) => Err(Pan115Error::Message(message.clone())),
            None => Ok(entry.path.clone()),
        })
    }

    fn store_category_path_cache(
        &self,
        cid: String,
        path: String,
        error: Option<String>,
        ttl_secs: i64,
    ) {
        let now_ts = now();
        let mut cache = self.category_path_cache.write();
        if cache.len() >= SEARCH_CACHE_MAX_ENTRIES {
            cache.retain(|_, entry| entry.expires_at > now_ts);
        }
        if cache.len() >= SEARCH_CACHE_MAX_ENTRIES {
            cache.clear();
        }
        cache.insert(
            cid,
            Pan115CachedPath {
                expires_at: now_ts.saturating_add(ttl_secs),
                path,
                error,
            },
        );
    }

    pub async fn profile(&self, force: bool) -> Pan115Result<Value> {
        if !force {
            if let Some((fetched_at, value)) = self.profile_cache.read().clone() {
                if now() - fetched_at < PROFILE_TTL_SECS {
                    return Ok(value);
                }
            }
        }
        if let Some((cookie, ua)) = self.auth_cookie() {
            let profile = self.cookie_profile(&cookie, ua).await?;
            *self.profile_cache.write() = Some((now(), profile.clone()));
            return Ok(profile);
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
        let now_ts = now();
        let auth = Pan115Auth {
            access_token: access_token.to_string(),
            refresh_token: refresh,
            expires_at: now_ts + TOKEN_LIFETIME_SECS,
            updated_at: now_ts,
            last_verified_at: now_ts,
            last_refresh_at: now_ts,
            last_auth_attempt_at: now_ts,
            refresh_failures: 0,
            auth_expired: false,
            last_auth_error: String::new(),
            ..old
        };
        self.last_activity_at.store(now_ts, Ordering::Relaxed);
        *self.profile_cache.write() = None;
        self.save_auth(&auth);
        self.clear_search_cache();
        self.state
            .set_setting("storage_driver", Value::String("115".into()));
        Ok(self.status())
    }

    pub fn clear(&self) {
        let _ = std::fs::remove_file(self.auth_path());
        *self.auth.write() = None;
        *self.profile_cache.write() = None;
        *self.offline_cache.write() = None;
        self.clear_search_cache();
        self.qr_sessions.lock().clear();
    }

    async fn qr_request_json(
        &self,
        method: Method,
        url: &str,
        form: Option<&[(&str, String)]>,
        ua: &str,
    ) -> Pan115Result<Value> {
        let mut req = self
            .http
            .request(method, url)
            .header(USER_AGENT, ua)
            .header(REFERER, "https://115.com/")
            .header(ACCEPT, "application/json, text/plain, */*");
        if let Some(form) = form {
            req = req.form(form);
        }
        if let Some(rem) = crate::cloud_guard::deadline_remaining() {
            if rem.is_zero() {
                return Err(Pan115Error::Message(
                    "115 请求超时（交互预算已用尽）".into(),
                ));
            }
            req = req.timeout(rem);
        }
        crate::cloud_guard::wait_slot()
            .await
            .map_err(|e| Pan115Error::Message(e.to_string()))?;
        let resp = req
            .send()
            .await
            .map_err(|e| Pan115Error::Message(format!("115 扫码服务连接失败: {e}")))?;
        let status = resp.status();
        let text = resp.text().await.unwrap_or_default();
        if crate::cloud_guard::risk_signal(status.as_u16(), &text) {
            crate::cloud_guard::report_risk("115 qr api").await;
            return Err(Pan115Error::Message(format!(
                "115 扫码接口触发访问保护/风控: {}",
                truncate(&text, 220)
            )));
        }
        let payload: Value = serde_json::from_str(&text).unwrap_or(Value::Null);
        if !status.is_success() {
            return Err(Pan115Error::Message(format!(
                "115 扫码服务 HTTP {}: {}",
                status.as_u16(),
                truncate(&text, 300)
            )));
        }
        if payload.is_null() {
            return Err(Pan115Error::Message(format!(
                "115 扫码服务返回异常: {}",
                truncate(&text, 300)
            )));
        }
        Ok(payload)
    }

    async fn fetch_qr_image(&self, uid: &str, ua: &str) -> Vec<u8> {
        let uid_enc = urlencoding::encode(uid);
        for path in ["/api/1.0/web/1.0/qrcode", "/api/1.0/mac/1.0/qrcode"] {
            let url = format!("{}{}?uid={}", qrcode_base(), path, uid_enc);
            if crate::cloud_guard::wait_slot().await.is_err() {
                break;
            }
            let resp = self
                .http
                .get(&url)
                .header(USER_AGENT, ua)
                .header(REFERER, "https://115.com/")
                .send()
                .await;
            if let Ok(resp) = resp {
                if resp.status().is_success() {
                    if let Ok(bytes) = resp.bytes().await {
                        if !bytes.is_empty() {
                            return bytes.to_vec();
                        }
                    }
                }
            }
        }
        Vec::new()
    }

    pub async fn start_qr_login(&self, app: &str) -> Pan115Result<Value> {
        let app = normalize_qr_app(app)?;
        let ua = qr_user_agent(&app);
        let token_url = format!("{}/api/1.0/web/1.0/token/", qrcode_base());
        let payload = self.qr_request_json(Method::GET, &token_url, None, ua).await?;
        let data = payload.get("data").cloned().unwrap_or(Value::Null);
        let uid = first_str(&data, &["uid"]);
        if uid.is_empty() {
            let msg = first_str(&payload, &["message", "error", "msg"]);
            return Err(Pan115Error::Message(format!(
                "115 未返回扫码 token{}",
                if msg.is_empty() { String::new() } else { format!("：{msg}") }
            )));
        }
        let time = first_str(&data, &["time"]);
        let sign = first_str(&data, &["sign"]);
        let image = self.fetch_qr_image(&uid, ua).await;
        let image_b64 = base64::engine::general_purpose::STANDARD.encode(image);
        let session_id = uuid::Uuid::new_v4().simple().to_string()[..16].to_string();
        {
            let mut sessions = self.qr_sessions.lock();
            sessions.retain(|_, s| now() - s.created_at < 600);
            if sessions.len() >= 16 {
                return Err(Pan115Error::Message("扫码会话过多，请稍后再试".into()));
            }
            sessions.insert(
                session_id.clone(),
                Pan115QrSession {
                    uid: uid.clone(),
                    time,
                    sign,
                    app: app.clone(),
                    created_at: now(),
                },
            );
        }
        let app_label = qr_app_label(&app);
        Ok(json!({
            "ok": true,
            "session_id": session_id,
            "app": app,
            "app_label": app_label,
            "uid": uid,
            "qrcode_content": format!("https://115.com/scan/dg-{uid}"),
            "qr_image_base64": image_b64,
            "hint": format!("请使用 115 网盘 App 扫码登录（识别为 {app_label}）"),
        }))
    }

    pub async fn poll_qr_login(&self, session_id: &str) -> Pan115Result<Value> {
        let session = {
            let mut sessions = self.qr_sessions.lock();
            match sessions.get(session_id).cloned() {
                Some(s) if now() - s.created_at < 300 => s,
                Some(_) => {
                    sessions.remove(session_id);
                    return Ok(json!({"status": "expired", "message": "二维码已过期，请重新获取"}));
                }
                None => {
                    return Err(Pan115Error::Message("扫码会话不存在或已过期，请重新获取二维码".into()))
                }
            }
        };
        let ua = qr_user_agent(&session.app);
        let status_url = format!(
            "{}/get/status/?uid={}&time={}&sign={}&_={}",
            qrcode_base(),
            urlencoding::encode(&session.uid),
            urlencoding::encode(&session.time),
            urlencoding::encode(&session.sign),
            chrono::Utc::now().timestamp_millis()
        );
        let payload = self
            .qr_request_json(Method::GET, &status_url, None, ua)
            .await?;
        let status = payload
            .get("data")
            .and_then(|d| d.get("status"))
            .and_then(|v| v.as_i64().or_else(|| v.as_str().and_then(|s| s.parse().ok())))
            .unwrap_or(0);
        match status {
            0 => Ok(json!({"status": "waiting", "message": "等待扫码…"})),
            1 => Ok(json!({
                "status": "scanned",
                "message": format!("已扫码，请在 115 App 中确认登录（{}）", qr_app_label(&session.app))
            })),
            -1 | -2 => {
                self.qr_sessions.lock().remove(session_id);
                Ok(json!({"status": "expired", "message": "二维码已过期或已取消，请重新获取"}))
            }
            2 => {
                let exchange_url = format!(
                    "{}/app/1.0/{}/1.0/login/qrcode/",
                    passport_base(),
                    session.app
                );
                let resp = self
                    .qr_request_json(
                        Method::POST,
                        &exchange_url,
                        Some(&[("account", session.uid.clone())]),
                        ua,
                    )
                    .await?;
                let state_ok = resp
                    .get("state")
                    .map(|v| truthy(Some(v)))
                    .unwrap_or_else(|| api_ok(&resp));
                if !state_ok {
                    let msg = first_str(&resp, &["message", "error", "msg"]);
                    return Err(Pan115Error::Message(format!(
                        "115 扫码登录确认失败{}",
                        if msg.is_empty() { String::new() } else { format!("：{msg}") }
                    )));
                }
                let data = resp.get("data").cloned().unwrap_or(Value::Null);
                let cookie_raw = cookie_from_qr_data(&data);
                let cookie = normalize_cookie(&cookie_raw).map_err(Pan115Error::Message)?;
                let profile = self.cookie_profile(&cookie, ua).await?;
                self.save_cookie_auth(&cookie, &session.app, &profile)?;
                self.qr_sessions.lock().remove(session_id);
                Ok(json!({
                    "status": "success",
                    "app": session.app,
                    "app_label": qr_app_label(&session.app),
                    "message": format!("扫码登录成功（{}）", qr_app_label(&session.app)),
                    "profile": profile,
                    "status_info": self.status(),
                }))
            }
            other => Ok(json!({
                "status": "waiting",
                "message": format!("等待扫码… (状态 {other})")
            })),
        }
    }

    pub async fn login_cookie(&self, raw_cookie: &str, app: &str) -> Pan115Result<Value> {
        let cookie = normalize_cookie(raw_cookie).map_err(Pan115Error::Message)?;
        let app = normalize_qr_app(app).unwrap_or_else(|_| "web".to_string());
        let ua = app_user_agent(&app);
        let profile = self.cookie_profile(&cookie, ua).await?;
        self.save_cookie_auth(&cookie, &app, &profile)?;
        Ok(json!({
            "ok": true,
            "app": app,
            "profile": profile,
            "status": self.status(),
        }))
    }

    fn save_cookie_auth(&self, cookie: &str, app: &str, profile: &Value) -> Pan115Result<()> {
        let now_ts = now();
        let auth = Pan115Auth {
            access_token: String::new(),
            refresh_token: String::new(),
            expires_at: 0,
            updated_at: now_ts,
            cookie: cookie.trim().to_string(),
            app: app.trim().to_string(),
            user_id: first_str(profile, &["user_id"]),
            nickname: first_str(profile, &["nickname"]),
            last_verified_at: now_ts,
            last_refresh_at: 0,
            last_auth_attempt_at: 0,
            refresh_failures: 0,
            auth_expired: false,
            last_auth_error: String::new(),
        };
        self.last_activity_at.store(now_ts, Ordering::Relaxed);
        *self.profile_cache.write() = Some((now_ts, profile.clone()));
        self.save_auth(&auth);
        self.clear_search_cache();
        self.state
            .set_setting("storage_driver", Value::String("115".into()));
        Ok(())
    }

    async fn cookie_profile(&self, cookie: &str, ua: &str) -> Pan115Result<Value> {
        let info = self
            .web_json(
                Method::GET,
                WEB_API_BASE,
                "/user/info",
                &[("ct", "json".to_string())],
                None,
                cookie,
                ua,
            )
            .await?;
        let space = self
            .web_json(
                Method::GET,
                WEB_API_BASE,
                "/files/index_info",
                &[("count_space_nums", "1".to_string())],
                None,
                cookie,
                ua,
            )
            .await
            .unwrap_or(Value::Null);
        Ok(cookie_profile_from_parts(&info, &space, cookie))
    }

    async fn web_json(
        &self,
        method: Method,
        base: &str,
        path: &str,
        query: &[(&str, String)],
        form: Option<Vec<(String, String)>>,
        cookie: &str,
        ua: &str,
    ) -> Pan115Result<Value> {
        let mut url = format!("{}{}", base.trim_end_matches('/'), path);
        if !query.is_empty() {
            let qs = url::form_urlencoded::Serializer::new(String::new())
                .extend_pairs(query.iter().map(|(k, v)| (*k, v.as_str())))
                .finish();
            url.push('?');
            url.push_str(&qs);
        }
        let mut req = self
            .http
            .request(method, &url)
            .header(COOKIE, cookie)
            .header(USER_AGENT, ua)
            .header(REFERER, "https://115.com/")
            .header(ACCEPT_LANGUAGE, "zh-CN,zh;q=0.9,en;q=0.8")
            .header(ACCEPT, "application/json, text/plain, */*")
            .header("X-Requested-With", "XMLHttpRequest");
        if let Some(form) = form {
            let body = url::form_urlencoded::Serializer::new(String::new())
                .extend_pairs(form.iter().map(|(k, v)| (k.as_str(), v.as_str())))
                .finish();
            req = req
                .header(CONTENT_TYPE, "application/x-www-form-urlencoded;charset=UTF-8")
                .body(body);
        }
        if let Some(rem) = crate::cloud_guard::deadline_remaining() {
            if rem.is_zero() {
                return Err(Pan115Error::Message(
                    "115 请求超时（交互预算已用尽）".into(),
                ));
            }
            req = req.timeout(rem);
        }
        crate::cloud_guard::wait_slot()
            .await
            .map_err(|e| Pan115Error::Message(e.to_string()))?;
        let resp = req
            .send()
            .await
            .map_err(|e| Pan115Error::Message(format!("115 网页接口请求失败: {e}")))?;
        let status = resp.status();
        let text = resp.text().await.unwrap_or_default();
        if crate::cloud_guard::risk_signal(status.as_u16(), &text) {
            crate::cloud_guard::report_risk("115 web api").await;
            return Err(Pan115Error::Message(format!(
                "115 触发访问保护/风控: {}",
                truncate(&text, 240)
            )));
        }
        let payload: Value = serde_json::from_str(&text).unwrap_or(Value::Null);
        if !status.is_success() {
            return Err(Pan115Error::Message(format!(
                "115 网页接口 HTTP {}: {}",
                status.as_u16(),
                truncate(&text, 300)
            )));
        }
        if payload.is_null() {
            return Err(Pan115Error::Message(format!(
                "115 网页接口返回异常: {}",
                truncate(&text, 300)
            )));
        }
        let state_ok = payload
            .get("state")
            .map(|v| truthy(Some(v)))
            .unwrap_or(true);
        let code = payload
            .get("errno")
            .or_else(|| payload.get("errNo"))
            .or_else(|| payload.get("code"))
            .and_then(|v| {
                v.as_i64()
                    .or_else(|| v.as_str().and_then(|s| s.trim().parse::<i64>().ok()))
            })
            .unwrap_or(0);
        if !state_ok || (code != 0 && code != 200) {
            let msg = first_str(&payload, &["error", "error_msg", "message", "msg"]);
            let msg = if msg.is_empty() {
                truncate(&text, 300)
            } else {
                msg
            };
            let auth_like = matches!(code, 99 | 401 | 40140125 | 40140126)
                || msg.contains("登录")
                || msg.contains("未授权")
                || status.as_u16() == 401
                || status.as_u16() == 403;
            if auth_like {
                let message = format!("115 登录已失效，请重新登录：{msg}");
                if self
                    .auth_cookie()
                    .map(|(current, _)| current == cookie)
                    .unwrap_or(false)
                {
                    self.note_auth_failure(&message, true);
                }
                return Err(Pan115Error::Auth(message));
            }
            return Err(Pan115Error::Message(format!("115 网页接口错误: {msg}")));
        }
        self.note_auth_success(Some(cookie), false);
        Ok(payload)
    }

    async fn list_files_cookie(&self, cookie: &str, ua: &str, parent_id: &str) -> Pan115Result<Vec<Value>> {
        let cid = normalize_id(parent_id);
        let mut out = Vec::new();
        let mut offset = 0usize;
        let mut total = 0i64;
        for page in 0..60 {
            // 115 网页列表接口单页最多 1150 条：首页直接取满，小目录一次请求返回，
            // 大目录也能少发几轮请求（每轮都要经过全局云盘节流）。
            let limit = 1150usize;
            let payload = self
                .web_json(
                    Method::GET,
                    WEB_API_BASE,
                    "/files",
                    &[
                        ("aid", "1".to_string()),
                        ("cid", cid.clone()),
                        ("show_dir", "1".to_string()),
                        ("format", "json".to_string()),
                        ("o", "user_ptime".to_string()),
                        ("asc", "1".to_string()),
                        ("natsort", "0".to_string()),
                        ("fc_mix", "0".to_string()),
                        ("snap", "0".to_string()),
                        ("record_open_time", "1".to_string()),
                        ("offset", offset.to_string()),
                        ("limit", limit.to_string()),
                    ],
                    None,
                    cookie,
                    ua,
                )
                .await?;
            let items = payload
                .get("data")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();
            if page == 0 {
                total = first_i64(&payload, &["count", "total"]);
            }
            if page > 0 && total > 0 && offset as i64 >= total {
                break;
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
            if items.len() < 300 && total <= 0 {
                break;
            }
        }
        Ok(out)
    }

    async fn get_file_info_cookie(&self, cookie: &str, ua: &str, file_id: &str) -> Pan115Result<Value> {
        let payload = self
            .web_json(
                Method::GET,
                WEB_API_BASE,
                "/files/get_info",
                &[("file_id", normalize_id(file_id))],
                None,
                cookie,
                ua,
            )
            .await?;
        let raw = payload
            .get("data")
            .and_then(Value::as_array)
            .and_then(|a| a.first())
            .cloned()
            .or_else(|| payload.get("data").cloned())
            .unwrap_or(Value::Null);
        normalize_item(&raw).ok_or_else(|| Pan115Error::Message("115 文件信息为空".into()))
    }

    async fn search_files_cookie(
        &self,
        cookie: &str,
        ua: &str,
        keyword: &str,
        limit: usize,
    ) -> Pan115Result<Vec<Value>> {
        let keyword = keyword.trim();
        if keyword.is_empty() {
            return Ok(Vec::new());
        }
        let limit = limit.clamp(1, 100);
        let payload = self
            .web_json(
                Method::GET,
                WEB_API_BASE,
                "/files/search",
                &[
                    ("aid", "7".to_string()),
                    ("cid", "0".to_string()),
                    ("format", "json".to_string()),
                    ("offset", "0".to_string()),
                    ("limit", limit.to_string()),
                    ("search_value", keyword.to_string()),
                    ("type", "0".to_string()),
                    ("count_folders", "1".to_string()),
                    ("o", "file_name".to_string()),
                    ("asc", "1".to_string()),
                ],
                None,
                cookie,
                ua,
            )
            .await?;
        Ok(parse_search_payload(&payload))
    }

    async fn category_path_cookie(
        &self,
        cookie: &str,
        ua: &str,
        category_id: &str,
    ) -> Pan115Result<String> {
        let cid = normalize_id(category_id);
        if cid == "0" {
            return Ok(String::new());
        }
        let payload = self
            .web_json(
                Method::GET,
                WEB_API_BASE,
                "/category/get",
                &[("cid", cid.clone())],
                None,
                cookie,
                ua,
            )
            .await?;
        Ok(parse_category_path(&payload, &cid))
    }

    async fn create_folder_cookie(
        &self,
        cookie: &str,
        ua: &str,
        parent_id: &str,
        name: &str,
    ) -> Pan115Result<Value> {
        let payload = self
            .web_json(
                Method::POST,
                WEB_API_BASE,
                "/files/add",
                &[],
                Some(vec![
                    ("pid".into(), normalize_id(parent_id)),
                    ("cname".into(), name.to_string()),
                ]),
                cookie,
                ua,
            )
            .await?;
        let data = payload.get("data").cloned().unwrap_or(payload);
        let id = first_str(&data, &["file_id", "cid", "id"]);
        Ok(json!({"id": id, "name": name, "is_dir": true}))
    }

    async fn download_url_cookie(
        &self,
        cookie: &str,
        api_ua: &str,
        file_id: &str,
        ua: &str,
    ) -> Pan115Result<Pan115Download> {
        let info = self.get_file_info_cookie(cookie, api_ua, file_id).await?;
        let pick_code = first_str(&info, &["pick_code", "pickcode", "pc", "code"]);
        if pick_code.is_empty() {
            return Err(Pan115Error::Message(format!(
                "115 文件 {} 缺少 pick_code",
                file_id
            )));
        }
        let ua = if ua.trim().is_empty() { DEFAULT_UA } else { ua.trim() };
        let key = gen_key_115();
        let plain = serde_json::to_vec(&json!({"pickcode": pick_code}))
            .map_err(|e| Pan115Error::Message(format!("115 下载请求编码失败: {e}")))?;
        let encoded = encode_115(&plain, &key);
        let payload = self
            .web_json(
                Method::POST,
                api_base().as_str(),
                "/app/chrome/downurl",
                &[("t", now().to_string())],
                Some(vec![("data".into(), encoded)]),
                cookie,
                ua,
            )
            .await?;
        let encrypted = payload
            .get("data")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim();
        if encrypted.is_empty() {
            return Err(Pan115Error::Message("115 未返回下载数据".into()));
        }
        let decoded = decode_115(encrypted, &key)
            .map_err(|e| Pan115Error::Message(format!("115 下载数据解密失败: {e}")))?;
        let data: Value = serde_json::from_slice(&decoded)
            .map_err(|e| Pan115Error::Message(format!("115 下载数据解析失败: {e}")))?;
        let mut chosen: Option<Value> = None;
        if let Some(map) = data.as_object() {
            for value in map.values() {
                if let Some(obj) = value.as_object() {
                    if first_i64(value, &["file_size", "size"]) > 0 {
                        chosen = Some(Value::Object(obj.clone()));
                        break;
                    }
                }
            }
            if chosen.is_none() {
                chosen = map.values().next().cloned();
            }
        }
        let obj = chosen.ok_or_else(|| Pan115Error::Message("115 未返回下载直链".into()))?;
        let url = obj
            .get("url")
            .and_then(|u| {
                if u.is_string() {
                    Some(u.as_str().unwrap_or("").trim().to_string())
                } else {
                    u.get("url")
                        .and_then(Value::as_str)
                        .map(|s| s.trim().to_string())
                }
            })
            .filter(|s| !s.is_empty())
            .or_else(|| find_http_url(&obj))
            .ok_or_else(|| Pan115Error::Message("115 未返回下载直链".into()))?;
        let size = first_i64(&obj, &["file_size", "size"])
            .max(first_i64(&info, &["size", "size_byte", "fs", "s"]))
            .max(0);
        let name = {
            let n = first_str(&obj, &["file_name", "name"]);
            if n.is_empty() {
                first_str(&info, &["name", "file_name", "fn"])
            } else {
                n
            }
        };
        Ok(Pan115Download {
            url,
            size,
            name,
            expires_at: now() + 5 * 60,
        })
    }

    async fn offline_add_cookie(
        &self,
        cookie: &str,
        ua: &str,
        urls: &[String],
        parent_id: &str,
    ) -> Pan115Result<Value> {
        self.invalidate_offline_cache();
        let uid = cookie_value(cookie, "UID");
        let mut fields: Vec<(String, String)> = urls
            .iter()
            .enumerate()
            .filter(|(_, u)| !u.trim().is_empty())
            .map(|(i, u)| (format!("url[{i}]"), u.trim().to_string()))
            .collect();
        if fields.is_empty() {
            return Err(Pan115Error::Message("离线链接不能为空".into()));
        }
        fields.push(("ac".into(), "add_task_urls".into()));
        fields.push(("wp_path_id".into(), normalize_id(parent_id)));
        fields.push(("app_ver".into(), "27.0.5.7".into()));
        fields.push(("uid".into(), uid));
        let mut obj = serde_json::Map::new();
        for (k, v) in &fields {
            obj.insert(k.clone(), Value::String(v.clone()));
        }
        let plain = serde_json::to_vec(&Value::Object(obj))
            .map_err(|e| Pan115Error::Message(format!("离线任务参数编码失败: {e}")))?;
        let key = gen_key_115();
        let encoded = encode_115(&plain, &key);
        let payload = self
            .web_json(
                Method::POST,
                LIXIAN_BASE,
                "/lixianssp/",
                &[("ac", "add_task_urls".to_string())],
                Some(vec![("data".into(), encoded)]),
                cookie,
                ua,
            )
            .await?;
        let data = payload.get("data").cloned().unwrap_or(Value::Null);
        let decoded = if let Some(raw) = data.as_str() {
            decode_115(raw, &key)
                .ok()
                .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok())
                .unwrap_or(Value::Null)
        } else {
            data
        };
        if let Some(arr) = decoded.get("result").and_then(Value::as_array) {
            return Ok(Value::Array(arr.clone()));
        }
        Ok(decoded)
    }

    async fn offline_tasks_cookie(&self, cookie: &str, ua: &str) -> Pan115Result<Value> {
        let mut all_tasks = Vec::new();
        let mut page = 1usize;
        loop {
            let payload = self
                .web_json(
                    Method::POST,
                    LIXIAN_BASE,
                    "/lixian/",
                    &[
                        ("ct", "lixian".to_string()),
                        ("ac", "task_lists".to_string()),
                        ("page", page.to_string()),
                    ],
                    None,
                    cookie,
                    ua,
                )
                .await?;
            let tasks = payload
                .get("tasks")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();
            let page_count = first_i64(&payload, &["page_count"]).max(1);
            let task_count = tasks.len();
            all_tasks.extend(tasks);
            if task_count == 0 || page as i64 >= page_count || page >= 100 {
                break;
            }
            page += 1;
        }
        Ok(json!({"tasks": all_tasks}))
    }

    async fn offline_delete_cookie(&self, cookie: &str, ua: &str, info_hash: &str) -> Pan115Result<()> {
        self.invalidate_offline_cache();
        self.web_json(
            Method::POST,
            LIXIAN_BASE,
            "/lixian/",
            &[
                ("ct", "lixian".to_string()),
                ("ac", "task_del".to_string()),
            ],
            Some(vec![
                ("hash".into(), info_hash.trim().to_string()),
                ("flag".into(), "0".into()),
            ]),
            cookie,
            ua,
        )
        .await?;
        Ok(())
    }

    async fn rename_cookie(&self, cookie: &str, ua: &str, file_id: &str, new_name: &str) -> Pan115Result<()> {
        let id = normalize_id(file_id);
        let name = new_name.trim().to_string();
        self.web_json(
            Method::POST,
            WEB_API_BASE,
            "/files/batch_rename",
            &[],
            Some(vec![
                ("fid".into(), id.clone()),
                ("file_name".into(), name.clone()),
                (format!("files_new_name[{id}]"), name),
            ]),
            cookie,
            ua,
        )
        .await?;
        Ok(())
    }

    async fn move_files_cookie(
        &self,
        cookie: &str,
        ua: &str,
        ids: &[String],
        target_parent: &str,
    ) -> Pan115Result<()> {
        if ids.is_empty() {
            return Ok(());
        }
        let mut form = vec![("pid".to_string(), normalize_id(target_parent))];
        for (i, id) in ids.iter().enumerate() {
            form.push((format!("fid[{i}]"), normalize_id(id)));
        }
        self.web_json(
            Method::POST,
            WEB_API_BASE,
            "/files/move",
            &[],
            Some(form),
            cookie,
            ua,
        )
        .await?;
        Ok(())
    }

    async fn copy_files_cookie(
        &self,
        cookie: &str,
        ua: &str,
        ids: &[String],
        target_parent: &str,
    ) -> Pan115Result<()> {
        if ids.is_empty() {
            return Ok(());
        }
        let mut form = vec![("pid".to_string(), normalize_id(target_parent))];
        for (i, id) in ids.iter().enumerate() {
            form.push((format!("fid[{i}]"), normalize_id(id)));
        }
        self.web_json(
            Method::POST,
            WEB_API_BASE,
            "/files/copy",
            &[],
            Some(form),
            cookie,
            ua,
        )
        .await?;
        Ok(())
    }

    async fn delete_files_cookie(&self, cookie: &str, ua: &str, ids: &[String]) -> Pan115Result<()> {
        if ids.is_empty() {
            return Ok(());
        }
        let form: Vec<(String, String)> = ids
            .iter()
            .enumerate()
            .map(|(i, id)| (format!("fid[{i}]"), normalize_id(id)))
            .collect();
        self.web_json(
            Method::POST,
            WEB_API_BASE,
            "/rb/delete",
            &[],
            Some(form),
            cookie,
            ua,
        )
        .await?;
        Ok(())
    }

    async fn recycle_items_cookie(
        &self,
        cookie: &str,
        ua: &str,
        limit: usize,
        offset: usize,
    ) -> Pan115Result<Value> {
        let payload = self
            .web_json(
                Method::GET,
                WEB_API_BASE,
                "/rb",
                &[
                    ("aid", "7".to_string()),
                    ("limit", limit.clamp(1, 200).to_string()),
                    ("offset", offset.to_string()),
                ],
                None,
                cookie,
                ua,
            )
            .await?;
        let data = payload.get("data").cloned().unwrap_or(Value::Null);
        let object = data.as_object().cloned().unwrap_or_default();
        let count = first_i64(&payload, &["count"]).max(first_i64(&data, &["count"]));
        let mut items = Vec::new();
        for (key, value) in object {
            if matches!(key.as_str(), "count" | "offset" | "limit" | "rb_pass") {
                continue;
            }
            let Some(file) = value.as_object() else {
                continue;
            };
            let tid = first_str(&value, &["id", "tid"]);
            let tid = if tid.is_empty() { key.clone() } else { tid };
            let name = first_str(&value, &["file_name", "name", "n"]);
            let deleted_at = first_i64(&value, &["delete_time", "dtime"]);
            let size = first_i64(&value, &["size", "file_size", "s"]);
            items.push(json!({
                "tid": tid,
                "name": name,
                "deleted_at": deleted_at,
                "size": size.max(0),
            }));
        }
        Ok(json!({"count": count, "offset": offset, "items": items}))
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
        let now_ts = now();
        if !auth.access_token.is_empty()
            && !auth.auth_expired
            && auth.expires_at > now_ts + REFRESH_ADVANCE_SECS
        {
            return Ok(auth.access_token);
        }
        let refresh_token = auth.refresh_token.trim().to_string();
        if refresh_token.is_empty() {
            let message = "缺少 refresh_token，请重新授权".to_string();
            if !auth.access_token.is_empty() {
                self.note_auth_failure(&message, true);
            }
            return Err(Pan115Error::Auth(message));
        }
        if auth.refresh_failures > 0 && auth.last_auth_attempt_at > 0 {
            let wait = auth_retry_delay_secs(auth.refresh_failures);
            let elapsed = now_ts.saturating_sub(auth.last_auth_attempt_at);
            if elapsed < wait {
                return Err(Pan115Error::Auth(format!(
                    "115 刷新处于退避冷却，{} 秒后重试：{}",
                    wait - elapsed,
                    auth.last_auth_error
                )));
            }
        }
        self.note_auth_attempt();
        crate::cloud_guard::wait_slot()
            .await
            .map_err(|e| Pan115Error::Message(e.to_string()))?;
        let mut refresh_req = self
            .http
            .post(refresh_url())
            .header(USER_AGENT, DEFAULT_UA)
            .form(&[("refresh_token", refresh_token.as_str())]);
        if let Some(rem) = crate::cloud_guard::deadline_remaining() {
            refresh_req = refresh_req.timeout(rem.max(std::time::Duration::from_millis(500)));
        }
        let resp = refresh_req
            .send()
            .await
            .map_err(|e| {
                let msg = format!("115 刷新请求失败: {e}");
                self.note_auth_failure(&msg, false);
                Pan115Error::Message(msg)
            })?;
        let status = resp.status();
        let text = resp.text().await.unwrap_or_default();
        if crate::cloud_guard::risk_signal(status.as_u16(), &text) {
            crate::cloud_guard::report_risk("115 refresh token").await;
            let msg = format!("115 刷新触发访问保护/风控: {}", truncate(&text, 220));
            self.note_auth_failure(&msg, false);
            return Err(Pan115Error::Message(msg));
        }
        let payload: Value = serde_json::from_str(&text).unwrap_or(Value::Null);
        if !status.is_success() || !api_ok(&payload) {
            let msg = payload
                .get("message")
                .or_else(|| payload.get("msg"))
                .and_then(Value::as_str)
                .unwrap_or(&text);
            let lowered = msg.to_ascii_lowercase();
            let expired = matches!(status.as_u16(), 400 | 401 | 403)
                || msg.contains("过期")
                || msg.contains("失效")
                || msg.contains("无效")
                || msg.contains("重新授权")
                || msg.contains("登录")
                || lowered.contains("expired")
                || lowered.contains("invalid")
                || lowered.contains("revoked");
            let message = format!(
                "115 刷新失败 HTTP {}: {}",
                status.as_u16(),
                truncate(msg, 300)
            );
            self.note_auth_failure(&message, expired);
            return Err(if expired {
                Pan115Error::Auth(message)
            } else {
                Pan115Error::Message(message)
            });
        }
        let data = payload.get("data").cloned().unwrap_or(payload);
        let access = first_str(&data, &["access_token", "accessToken"]);
        let next_refresh = first_str(&data, &["refresh_token", "refreshToken"]);
        if access.is_empty() {
            let message = "115 刷新响应缺少 access_token".to_string();
            self.note_auth_failure(&message, true);
            return Err(Pan115Error::Auth(message));
        }
        let now_ts = now();
        let next = Pan115Auth {
            access_token: access,
            refresh_token: if next_refresh.is_empty() {
                refresh_token
            } else {
                next_refresh
            },
            expires_at: now_ts + TOKEN_LIFETIME_SECS,
            updated_at: now_ts,
            cookie: auth.cookie.clone(),
            app: auth.app.clone(),
            user_id: auth.user_id.clone(),
            nickname: auth.nickname.clone(),
            last_verified_at: now_ts,
            last_refresh_at: now_ts,
            last_auth_attempt_at: now_ts,
            refresh_failures: 0,
            auth_expired: false,
            last_auth_error: String::new(),
        };
        self.last_activity_at.store(now_ts, Ordering::Relaxed);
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
            if let Some(rem) = crate::cloud_guard::deadline_remaining() {
                if rem.is_zero() {
                    return Err(Pan115Error::Message(
                        "115 请求超时（交互预算已用尽）".into(),
                    ));
                }
                req = req.timeout(rem);
            }
            crate::cloud_guard::wait_slot()
                .await
                .map_err(|e| Pan115Error::Message(e.to_string()))?;
            let resp = req
                .send()
                .await
                .map_err(|e| Pan115Error::Message(format!("115 请求失败: {e}")))?;
            let status = resp.status();
            let text = resp.text().await.unwrap_or_default();
            if crate::cloud_guard::risk_signal(status.as_u16(), &text) {
                crate::cloud_guard::report_risk("115 open api").await;
                return Err(Pan115Error::Message(format!(
                    "115 触发访问保护/风控: {}",
                    truncate(&text, 240)
                )));
            }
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
            self.note_activity();
            return Ok(data);
        }
    }

    /// 当前原生 115 账号是否支持上传/覆盖写回（需要网页 Cookie 模式）。
    pub fn can_upload(&self) -> bool {
        self.auth_cookie().is_some()
    }

    /// 获取 115 网页端上传信息（user_id + userkey）。
    async fn upload_info_cookie(&self, cookie: &str, ua: &str) -> Pan115Result<(String, String)> {
        let payload = self
            .web_json(
                Method::GET,
                WEB_API_BASE,
                "/files/uploadinfo",
                &[("app_id", "0".to_string())],
                None,
                cookie,
                ua,
            )
            .await?;
        let data = payload.get("data").unwrap_or(&payload);
        let mut userkey = first_str(&payload, &["userkey", "user_key"]);
        if userkey.is_empty() {
            userkey = first_str(data, &["userkey", "user_key"]);
        }
        let mut userid = first_str(&payload, &["user_id", "userid"]);
        if userid.is_empty() {
            userid = first_str(data, &["user_id", "userid"]);
        }
        if userkey.is_empty() {
            return Err(Pan115Error::Message(format!(
                "115 上传信息缺少 userkey: {}",
                truncate(&payload.to_string(), 200)
            )));
        }
        if userid.is_empty() {
            userid = cookie_user_id(cookie).unwrap_or_default();
        }
        if userid.is_empty() {
            return Err(Pan115Error::Message("115 上传信息缺少 user_id".into()));
        }
        Ok((userid, userkey))
    }

    /// 调用 115 上传初始化接口（加密 payload；返回解密后的 JSON）。
    #[allow(clippy::too_many_arguments)]
    async fn initupload_cookie(
        &self,
        cookie: &str,
        userid: &str,
        userkey: &str,
        fileid: &str,
        filename: &str,
        filesize: u64,
        target: &str,
        sign_key: &str,
        sign_val: &str,
    ) -> Pan115Result<Value> {
        let t = now();
        let built = crate::p115crypto::build_upload_init(
            userid, userkey, fileid, filename, filesize, target, sign_key, sign_val, t,
        );
        let url = format!(
            "https://uplb.115.com/4.0/initupload.php?k_ec={}",
            urlencoding::encode(&built.k_ec)
        );
        crate::cloud_guard::wait_slot()
            .await
            .map_err(|e| Pan115Error::Message(e.to_string()))?;
        let resp = self
            .http
            .post(&url)
            .header(COOKIE, cookie)
            .header(USER_AGENT, crate::p115crypto::UPLOAD_UA)
            .header(REFERER, "https://115.com/")
            .header(CONTENT_TYPE, "application/x-www-form-urlencoded")
            .timeout(Duration::from_secs(90))
            .body(built.body)
            .send()
            .await
            .map_err(|e| Pan115Error::Message(format!("115 上传初始化请求失败: {e}")))?;
        let status = resp.status();
        let raw = resp
            .bytes()
            .await
            .map_err(|e| Pan115Error::Message(format!("读取 115 上传初始化响应失败: {e}")))?;
        if !status.is_success() {
            return Err(Pan115Error::Message(format!(
                "115 上传初始化 HTTP {}: {}",
                status.as_u16(),
                truncate(&String::from_utf8_lossy(&raw), 240)
            )));
        }
        let text = String::from_utf8_lossy(&raw);
        let payload: Value = if text.trim_start().starts_with('{') {
            serde_json::from_str(&text).unwrap_or(Value::Null)
        } else {
            let plain = crate::p115crypto::decrypt_upload_response(&raw)
                .map_err(|e| Pan115Error::Message(format!("115 上传响应解密失败: {e}")))?;
            let text2 = String::from_utf8_lossy(&plain);
            serde_json::from_str(&text2).map_err(|e| {
                Pan115Error::Message(format!(
                    "115 上传响应解析失败: {e}: {}",
                    truncate(&text2, 200)
                ))
            })?
        };
        if payload.is_null() {
            return Err(Pan115Error::Message("115 上传初始化返回为空".into()));
        }
        let state_ok = payload
            .get("state")
            .map(|v| truthy(Some(v)))
            .unwrap_or(true);
        if !state_ok {
            let msg = first_str(&payload, &["message", "msg", "error", "error_msg", "errmsg"]);
            let err = if msg.is_empty() {
                truncate(&payload.to_string(), 240)
            } else {
                msg
            };
            return Err(Pan115Error::Message(format!(
                "115 上传初始化失败: {err}"
            )));
        }
        Ok(payload)
    }

    /// 获取 115 上传 OSS 端点与 token 接口地址。
    async fn upload_endpoints(&self, cookie: &str) -> (String, String) {
        let mut endpoint = "http://oss-cn-shenzhen.aliyuncs.com".to_string();
        let mut token_url = "https://uplb.115.com/3.0/gettoken.php".to_string();
        if crate::cloud_guard::wait_slot().await.is_err() {
            return (endpoint, token_url);
        }
        if let Ok(resp) = self
            .http
            .get("https://uplb.115.com/3.0/getuploadinfo.php")
            .header(COOKIE, cookie)
            .header(USER_AGENT, crate::p115crypto::UPLOAD_UA)
            .header(REFERER, "https://115.com/")
            .timeout(Duration::from_secs(30))
            .send()
            .await
        {
            if let Ok(payload) = resp.json::<Value>().await {
                let data = payload.get("data").unwrap_or(&payload);
                let ep = first_str(data, &["endpoint"]);
                if ep.starts_with("http") {
                    endpoint = ep;
                }
                let tu = first_str(data, &["gettokenurl", "gettoken_url"]);
                if tu.starts_with("http") {
                    token_url = tu;
                } else if tu.starts_with('/') {
                    token_url = format!("https://uplb.115.com{tu}");
                }
            }
        }
        (endpoint, token_url)
    }

    /// 获取 115 上传用的阿里云 OSS 临时凭证。
    async fn upload_oss_token_cookie(&self, cookie: &str, token_url: &str) -> Pan115Result<Value> {
        crate::cloud_guard::wait_slot()
            .await
            .map_err(|e| Pan115Error::Message(e.to_string()))?;
        let resp = self
            .http
            .get(token_url)
            .header(COOKIE, cookie)
            .header(USER_AGENT, crate::p115crypto::UPLOAD_UA)
            .header(REFERER, "https://115.com/")
            .timeout(Duration::from_secs(45))
            .send()
            .await
            .map_err(|e| Pan115Error::Message(format!("115 上传凭证请求失败: {e}")))?;
        let status = resp.status();
        let text = resp.text().await.unwrap_or_default();
        if !status.is_success() {
            return Err(Pan115Error::Message(format!(
                "115 上传凭证 HTTP {}: {}",
                status.as_u16(),
                truncate(&text, 200)
            )));
        }
        let payload: Value = serde_json::from_str(&text).unwrap_or(Value::Null);
        if payload.is_null() {
            return Err(Pan115Error::Message(format!(
                "115 上传凭证返回异常: {}",
                truncate(&text, 200)
            )));
        }
        if payload.get("state").map(|v| truthy(Some(v))) == Some(false) {
            let msg = first_str(&payload, &["message", "msg", "error", "error_msg"]);
            return Err(Pan115Error::Message(format!(
                "115 上传凭证失败: {}",
                if msg.is_empty() { truncate(&text, 200) } else { msg }
            )));
        }
        let data = payload
            .get("data")
            .filter(|v| v.is_object())
            .cloned()
            .unwrap_or(payload);
        if first_str(&data, &["AccessKeyId"]).is_empty()
            || first_str(&data, &["SecurityToken"]).is_empty()
        {
            return Err(Pan115Error::Message(format!(
                "115 上传凭证缺少字段: {}",
                truncate(&data.to_string(), 200)
            )));
        }
        Ok(data)
    }

    /// 上传一个文件到指定目录（Cookie 模式，流程：uploadinfo → initupload(加密) → OSS PUT(callback)）。
    async fn upload_new_file_cookie(
        &self,
        cookie: &str,
        ua: &str,
        parent_id: &str,
        name: &str,
        data: &[u8],
    ) -> Pan115Result<Value> {
        let (userid, userkey) = self.upload_info_cookie(cookie, ua).await?;
        let target = format!("U_1_{}", normalize_id(parent_id));
        let fileid = crate::p115crypto::sha1_hex_upper(data);
        let filesize = data.len() as u64;
        let mut sign_key = String::new();
        let mut sign_val = String::new();
        let mut payload = self
            .initupload_cookie(
                cookie, &userid, &userkey, &fileid, name, filesize, &target, &sign_key, &sign_val,
            )
            .await?;
        let mut status = initupload_status(&payload);
        if status == 7 {
            sign_key = first_str(&payload, &["sign_key"]);
            let check = first_str(&payload, &["sign_check"]);
            let parsed = parse_sign_check(&check);
            if let Some((start, end)) = parsed {
                let end = (end as usize + 1).min(data.len());
                let start = (start as usize).min(end);
                sign_val = crate::p115crypto::sha1_hex_upper(&data[start..end]);
                payload = self
                    .initupload_cookie(
                        cookie, &userid, &userkey, &fileid, name, filesize, &target, &sign_key,
                        &sign_val,
                    )
                    .await?;
                status = initupload_status(&payload);
            }
        }
        if status == 2 {
            // 秒传：文件已存在于云端，后续由列目录找到并改名/覆盖
            return Ok(payload);
        }
        if status != 1 {
            let msg = first_str(&payload, &["message", "msg", "error", "error_msg"]);
            return Err(Pan115Error::Message(format!(
                "115 上传初始化失败(status={status}): {}",
                if msg.is_empty() {
                    truncate(&payload.to_string(), 240)
                } else {
                    msg
                }
            )));
        }
        let bucket = {
            let b = first_str(&payload, &["bucket"]);
            if b.is_empty() { "fhnfile".to_string() } else { b }
        };
        let object = first_str(&payload, &["object"]);
        if object.is_empty() {
            return Err(Pan115Error::Message("115 上传初始化未返回 object".into()));
        }
        let callback = payload.get("callback").cloned().unwrap_or(Value::Null);
        let cb_str = callback_value_str(callback.get("callback"));
        let cb_var_str = callback_value_str(callback.get("callback_var"));
        if cb_str.is_empty() {
            return Err(Pan115Error::Message("115 上传初始化未返回 callback".into()));
        }
        let (endpoint, token_url) = self.upload_endpoints(cookie).await;
        let token = self.upload_oss_token_cookie(cookie, &token_url).await?;
        let oss_url = oss_object_url(&endpoint, &bucket, &object).map_err(Pan115Error::Message)?;
        let date = chrono::Utc::now()
            .format("%a, %d %b %Y %H:%M:%S GMT")
            .to_string();
        let cb_b64 = crate::p115crypto::b64_encode(cb_str.as_bytes());
        let cb_var_b64 = crate::p115crypto::b64_encode(cb_var_str.as_bytes());
        let ak_id = first_str(&token, &["AccessKeyId"]);
        let ak_secret = first_str(&token, &["AccessKeySecret"]);
        let sec_token = first_str(&token, &["SecurityToken"]);
        let auth = crate::p115crypto::oss_put_authorization(
            &ak_id,
            &ak_secret,
            &date,
            &cb_b64,
            &cb_var_b64,
            &sec_token,
            &bucket,
            &object,
        );
        crate::cloud_guard::wait_slot()
            .await
            .map_err(|e| Pan115Error::Message(e.to_string()))?;
        let resp = self
            .http
            .put(&oss_url)
            .header(USER_AGENT, crate::p115crypto::UPLOAD_UA)
            .header("x-oss-security-token", &sec_token)
            .header("x-oss-callback", &cb_b64)
            .header("x-oss-callback-var", &cb_var_b64)
            .header("Date", &date)
            .header("Authorization", &auth)
            .timeout(Duration::from_secs(180))
            .body(data.to_vec())
            .send()
            .await
            .map_err(|e| Pan115Error::Message(format!("115 文件上传(OSS)请求失败: {e}")))?;
        let st = resp.status();
        let text = resp.text().await.unwrap_or_default();
        if !st.is_success() {
            return Err(Pan115Error::Message(format!(
                "115 文件上传(OSS) HTTP {}: {}",
                st.as_u16(),
                truncate(&text, 260)
            )));
        }
        let trimmed = text.trim();
        if trimmed.starts_with('{') {
            let parsed: Value = serde_json::from_str(trimmed).unwrap_or(Value::Null);
            if parsed.get("state").map(|v| truthy(Some(v))) == Some(false) {
                let msg = first_str(&parsed, &["message", "msg", "error", "error_msg"]);
                return Err(Pan115Error::Message(format!(
                    "115 文件上传回调失败: {}",
                    if msg.is_empty() { truncate(trimmed, 260) } else { msg }
                )));
            }
        } else if trimmed.starts_with('<') {
            return Err(Pan115Error::Message(format!(
                "115 文件上传(OSS)返回错误: {}",
                truncate(trimmed, 260)
            )));
        }
        Ok(payload)
    }

    /// 上传新文件到指定目录（原生 115，Cookie 模式）。
    /// dir_path 为空时使用 parent_id；两者都为空表示上传到根目录。
    pub async fn upload_file_bytes(
        &self,
        parent_id: &str,
        dir_path: &str,
        name: &str,
        data: &[u8],
    ) -> Pan115Result<Value> {
        let Some((cookie, ua)) = self.auth_cookie() else {
            return Err(Pan115Error::Message(
                "原生 115 当前为开放接口令牌登录，暂不支持在线上传；请使用 115 网页 Cookie 登录，或本地存储 / LitePan 网盘账号".into(),
            ));
        };
        if name.trim().is_empty() {
            return Err(Pan115Error::Message("缺少文件名".into()));
        }
        if data.len() > 32 * 1024 * 1024 {
            return Err(Pan115Error::Message("文件超过 32MB，暂不支持在线上传".into()));
        }
        let mut pid = normalize_id(parent_id);
        if pid.is_empty() && !dir_path.trim().is_empty() {
            let found = self
                .resolve_dir(dir_path.trim().trim_matches('/'), false)
                .await?;
            pid = found
                .get("parent_id")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
        }
        if pid.is_empty() {
            pid = "0".to_string();
        }
        self.upload_new_file_cookie(&cookie, &ua, &pid, name, data)
            .await
    }

    /// 覆盖写回原生 115 文件：上传新内容为临时文件 → 删除原文件 → 临时文件改名回原名。
    pub async fn replace_file_content(
        &self,
        file_id: &str,
        parent_id: &str,
        dir_path: &str,
        name: &str,
        data: &[u8],
    ) -> Pan115Result<Value> {
        let Some((cookie, ua)) = self.auth_cookie() else {
            return Err(Pan115Error::Message(
                "原生 115 当前为开放接口令牌登录，暂不支持在线写入；请使用 115 网页 Cookie 登录，或本地存储 / LitePan 网盘账号".into(),
            ));
        };
        if name.trim().is_empty() {
            return Err(Pan115Error::Message("缺少文件名".into()));
        }
        if data.len() > 32 * 1024 * 1024 {
            return Err(Pan115Error::Message("文件超过 32MB，暂不支持在线写回".into()));
        }
        let mut pid = normalize_id(parent_id);
        if pid.is_empty() && !dir_path.trim().is_empty() {
            let found = self
                .resolve_dir(dir_path.trim().trim_matches('/'), false)
                .await?;
            pid = found
                .get("parent_id")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
        }
        if pid.is_empty() {
            pid = "0".to_string();
        }
        let ts = now();
        let dot = name.rfind('.');
        let (base, ext) = match dot {
            Some(i) if i > 0 => (&name[..i], &name[i..]),
            _ => (name, ""),
        };
        let tmp_name = format!("{base}.arkedit{ts}{ext}");
        self.upload_new_file_cookie(&cookie, &ua, &pid, &tmp_name, data)
            .await?;
        // 上传完成后列目录找到新文件 ID（秒传/回调行为差异时都靠目录结果确认）
        let mut tmp_id = String::new();
        for attempt in 0..8u32 {
            if attempt > 0 {
                tokio::time::sleep(Duration::from_millis(700)).await;
            }
            if let Ok(items) = self.list_files_cookie(&cookie, &ua, &pid).await {
                if let Some(it) = items.iter().find(|it| {
                    !truthy(it.get("is_dir"))
                        && it.get("name").and_then(Value::as_str) == Some(tmp_name.as_str())
                }) {
                    tmp_id = it
                        .get("id")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_string();
                    if !tmp_id.is_empty() {
                        break;
                    }
                }
            }
        }
        if tmp_id.is_empty() {
            return Err(Pan115Error::Message(
                "115 上传后未在目录中找到新文件，已中止（原文件未改动）".into(),
            ));
        }
        // 删除原文件（进回收站，可恢复）
        self.delete_files_cookie(&cookie, &ua, &[file_id.to_string()])
            .await?;
        // 新文件改名回原名
        if let Err(e) = self.rename_cookie(&cookie, &ua, &tmp_id, name).await {
            return Err(Pan115Error::Message(format!(
                "115 新文件已上传但重命名失败（新文件 ID {tmp_id}，原名 {name}，请到网盘手动改回）：{e}"
            )));
        }
        Ok(json!({
            "ok": true,
            "file_id": tmp_id,
            "name": name,
            "size": data.len(),
            "replaced": file_id,
            "mode": "cookie",
        }))
    }

    pub async fn list_files(&self, parent_id: &str) -> Pan115Result<Vec<Value>> {
        if let Some((cookie, ua)) = self.auth_cookie() {
            return self.list_files_cookie(&cookie, ua, parent_id).await;
        }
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

    async fn search_files_token(
        &self,
        keyword: &str,
        limit: usize,
    ) -> Pan115Result<Vec<Value>> {
        let keyword = keyword.trim();
        if keyword.is_empty() {
            return Ok(Vec::new());
        }
        let limit = limit.clamp(1, 100);
        let mut data = Value::Null;
        self.api_call(
            Method::GET,
            "/open/ufile/search",
            &[
                ("search_value", keyword.to_string()),
                ("limit", limit.to_string()),
                ("offset", "0".to_string()),
            ],
            None,
            None,
            Some(&mut data),
        )
        .await?;
        Ok(parse_open_search_payload(&data))
    }

    pub async fn search_files(&self, keyword: &str, limit: usize) -> Pan115Result<Vec<Value>> {
        let keyword = keyword.trim();
        if keyword.is_empty() {
            return Ok(Vec::new());
        }
        let limit = limit.clamp(1, 100);
        let cache_key = format!("{}|{}", keyword.to_lowercase(), limit);
        if let Some(cached) = self.cached_search(&cache_key) {
            return cached;
        }
        // 同一关键词并发的多个搜索只放行一个真正请求 115，其余等待后直接读缓存。
        let _guard = self.search_lock.lock().await;
        if let Some(cached) = self.cached_search(&cache_key) {
            return cached;
        }
        // 有网页 Cookie 时走原网页搜索；仅 OAuth 授权（无 Cookie）时走开放平台搜索接口。
        let result = if let Some((cookie, ua)) = self.auth_cookie() {
            self.search_files_cookie(&cookie, ua, keyword, limit).await
        } else {
            self.search_files_token(keyword, limit).await
        };
        let (rows, error, auth_error, ttl_secs) = match &result {
            Ok(rows) => (rows.clone(), None, false, SEARCH_CACHE_TTL_SECS),
            Err(Pan115Error::Auth(message)) => (
                Vec::new(),
                Some(message.clone()),
                true,
                SEARCH_ERROR_CACHE_TTL_SECS,
            ),
            Err(e) => (
                Vec::new(),
                Some(e.to_string()),
                false,
                SEARCH_ERROR_CACHE_TTL_SECS,
            ),
        };
        self.store_search_cache(cache_key, rows, error, auth_error, ttl_secs);
        result
    }

    /// 绕过搜索缓存直接向 115 查询（供 STRM 定位兜底，缓存未命中时调用）。
    pub async fn search_files_fresh(&self, keyword: &str, limit: usize) -> Pan115Result<Vec<Value>> {
        let keyword = keyword.trim();
        if keyword.is_empty() {
            return Ok(Vec::new());
        }
        let limit = limit.clamp(1, 100);
        let _guard = self.search_lock.lock().await;
        if let Some((cookie, ua)) = self.auth_cookie() {
            self.search_files_cookie(&cookie, ua, keyword, limit).await
        } else {
            self.search_files_token(keyword, limit).await
        }
    }

    /// 绕过目录路径缓存直接查询父目录路径。
    pub async fn category_path_fresh(&self, category_id: &str) -> Pan115Result<String> {
        let cid = normalize_id(category_id);
        if cid == "0" {
            return Ok(String::new());
        }
        let _guard = self.search_lock.lock().await;
        if let Some((cookie, ua)) = self.auth_cookie() {
            self.category_path_cookie(&cookie, ua, &cid).await
        } else {
            self.category_path_token(&cid).await
        }
    }

    async fn category_path_token(&self, category_id: &str) -> Pan115Result<String> {
        let cid = normalize_id(category_id);
        if cid == "0" {
            return Ok(String::new());
        }
        let mut data = Value::Null;
        self.api_call(
            Method::GET,
            "/open/folder/get_info",
            &[("file_id", cid.clone())],
            None,
            None,
            Some(&mut data),
        )
        .await?;
        Ok(parse_open_folder_path(&data, &cid))
    }

    pub async fn category_path(&self, category_id: &str) -> Pan115Result<String> {
        let cid = normalize_id(category_id);
        if cid == "0" {
            return Ok(String::new());
        }
        if let Some(cached) = self.cached_category_path(&cid) {
            return cached;
        }
        let _guard = self.search_lock.lock().await;
        if let Some(cached) = self.cached_category_path(&cid) {
            return cached;
        }
        let result = if let Some((cookie, ua)) = self.auth_cookie() {
            self.category_path_cookie(&cookie, ua, &cid).await
        } else {
            self.category_path_token(&cid).await
        };
        match &result {
            Ok(path) => {
                let ttl_secs = if path.is_empty() {
                    CATEGORY_PATH_ERROR_CACHE_TTL_SECS
                } else {
                    CATEGORY_PATH_CACHE_TTL_SECS
                };
                self.store_category_path_cache(cid, path.clone(), None, ttl_secs);
            }
            Err(Pan115Error::Auth(message)) => {
                self.store_category_path_cache(
                    cid,
                    String::new(),
                    Some(message.clone()),
                    CATEGORY_PATH_ERROR_CACHE_TTL_SECS,
                );
            }
            Err(e) => {
                self.store_category_path_cache(
                    cid,
                    String::new(),
                    Some(e.to_string()),
                    CATEGORY_PATH_ERROR_CACHE_TTL_SECS,
                );
            }
        }
        result
    }

    pub async fn get_file_info(&self, file_id: &str) -> Pan115Result<Value> {
        if let Some((cookie, ua)) = self.auth_cookie() {
            return self.get_file_info_cookie(&cookie, ua, file_id).await;
        }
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
        if let Some((cookie, auth_ua)) = self.auth_cookie() {
            return self.download_url_cookie(&cookie, auth_ua, file_id, ua).await;
        }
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
        if let Some((cookie, ua)) = self.auth_cookie() {
            return self.create_folder_cookie(&cookie, ua, parent_id, name).await;
        }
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
        if let Some((cookie, ua)) = self.auth_cookie() {
            return self.rename_cookie(&cookie, ua, file_id, new_name).await;
        }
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
        if let Some((cookie, ua)) = self.auth_cookie() {
            return self.move_files_cookie(&cookie, ua, ids, target_parent).await;
        }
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
        if let Some((cookie, ua)) = self.auth_cookie() {
            return self.copy_files_cookie(&cookie, ua, ids, target_parent).await;
        }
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
        if let Some((cookie, ua)) = self.auth_cookie() {
            return self.delete_files_cookie(&cookie, ua, ids).await;
        }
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
        if let Some((cookie, ua)) = self.auth_cookie() {
            return self.offline_add_cookie(&cookie, ua, urls, parent_id).await;
        }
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
        if let Some((cookie, ua)) = self.auth_cookie() {
            return self.offline_tasks_cookie(&cookie, ua).await;
        }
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
        if let Some((cookie, ua)) = self.auth_cookie() {
            return self.offline_delete_cookie(&cookie, ua, info_hash).await;
        }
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
        if let Some((cookie, ua)) = self.auth_cookie() {
            return self.recycle_items_cookie(&cookie, ua, limit, offset).await;
        }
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
        if let Some((cookie, ua)) = self.auth_cookie() {
            let mut form: Vec<(String, String)> = tids
                .iter()
                .enumerate()
                .map(|(i, tid)| (format!("tid[{i}]"), tid.trim().to_string()))
                .collect();
            form.push(("ignore_warn".into(), "1".into()));
            self.web_json(
                Method::POST,
                WEB_API_BASE,
                "/rb/delete",
                &[],
                Some(form),
                &cookie,
                ua,
            )
            .await?;
            return Ok(());
        }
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

    async fn cookie_verify(&self, cookie: &str, ua: &str) -> Pan115Result<Value> {
        self.web_json(
            Method::GET,
            WEB_API_BASE,
            "/user/info",
            &[("ct", "json".into())],
            None,
            cookie,
            ua,
        )
        .await
    }

    /// 智能主动认证刷新：与「存储引擎 → 智能主动认证刷新」开关绑定。
    /// - Cookie 模式：空闲时按低频校验，成功续期元数据，失效标红，不刷接口；
    /// - OAuth 模式：到期前 15 分钟预刷新，失败按指数退避，避免连续打刷新接口。
    pub async fn proactive_tick(&self) -> Value {
        if !self.active_refresh_enabled() {
            return json!({"action": "disabled"});
        }
        let Some(auth) = self.auth.read().clone() else {
            return json!({"action": "none"});
        };
        let now_ts = now();
        if !auth.cookie.trim().is_empty() {
            if auth.auth_expired {
                return json!({"action": "skipped", "reason": "expired"});
            }
            let last_ok = auth
                .last_verified_at
                .max(self.last_activity_at.load(Ordering::Relaxed));
            let interval = cookie_check_interval_secs();
            let recently_failed = auth.refresh_failures > 0 && auth.last_auth_attempt_at > 0;
            let due = if recently_failed {
                now_ts
                    >= auth
                        .last_auth_attempt_at
                        .saturating_add(auth_retry_delay_secs(auth.refresh_failures))
            } else {
                now_ts.saturating_sub(last_ok) >= interval
            };
            if !due {
                return json!({"action": "skipped", "reason": "fresh"});
            }
            self.note_auth_attempt();
            let ua = app_user_agent(&auth.app);
            return match self.cookie_verify(&auth.cookie, ua).await {
                Ok(_) => {
                    self.note_auth_success(Some(&auth.cookie), false);
                    tracing::info!("115 原生 Cookie 后台主动校验通过");
                    json!({"action": "verified"})
                }
                Err(Pan115Error::Auth(msg)) => {
                    tracing::warn!(error = %msg, "115 原生 Cookie 后台校验已失效，需要重新扫码");
                    json!({"action": "expired", "error": msg})
                }
                Err(Pan115Error::NotLoggedIn) => json!({"action": "none"}),
                Err(Pan115Error::Message(msg)) => {
                    self.note_auth_failure(&msg, false);
                    tracing::warn!(error = %msg, "115 原生 Cookie 后台校验失败，稍后重试");
                    json!({"action": "retry", "error": msg})
                }
            };
        }
        if !auth.access_token.is_empty() || !auth.refresh_token.is_empty() {
            let needs_refresh = auth.auth_expired
                || (auth.expires_at > 0 && auth.expires_at - now_ts <= REFRESH_ADVANCE_SECS);
            if !needs_refresh {
                return json!({"action": "skipped", "reason": "fresh"});
            }
            if auth.refresh_token.trim().is_empty() {
                return json!({"action": "skipped", "reason": "no_refresh_token"});
            }
            if auth.refresh_failures > 0 && auth.last_auth_attempt_at > 0 {
                let wait = auth_retry_delay_secs(auth.refresh_failures);
                if now_ts < auth.last_auth_attempt_at.saturating_add(wait) {
                    return json!({"action": "skipped", "reason": "backoff"});
                }
            }
            return match self.refresh().await {
                Ok(_) => {
                    tracing::info!("115 原生 OAuth token 后台主动刷新成功");
                    json!({"action": "refreshed"})
                }
                Err(Pan115Error::Auth(msg)) => json!({"action": "failed", "error": msg}),
                Err(Pan115Error::Message(msg)) => json!({"action": "retry", "error": msg}),
                Err(Pan115Error::NotLoggedIn) => json!({"action": "none"}),
            };
        }
        json!({"action": "none"})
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

fn auth_retry_delay_secs(failures: u32) -> i64 {
    let exp = failures.clamp(1, 6);
    AUTH_RETRY_BASE_SECS
        .saturating_mul(1i64 << exp)
        .min(AUTH_RETRY_MAX_SECS)
}

fn cookie_check_interval_secs() -> i64 {
    std::env::var("PAN115_COOKIE_CHECK_INTERVAL_SEC")
        .ok()
        .and_then(|s| s.trim().parse::<i64>().ok())
        .unwrap_or(DEFAULT_COOKIE_CHECK_INTERVAL_SECS)
        .clamp(MIN_COOKIE_CHECK_INTERVAL_SECS, MAX_COOKIE_CHECK_INTERVAL_SECS)
}

/// 后台认证保活调度：每 30 秒检查一次是否到期，实际请求受全局限速与指数退避约束。
pub fn spawn_auth_refresh(store: Arc<Pan115Store>) {
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_secs(30));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        tick.tick().await;
        loop {
            tick.tick().await;
            let result = store.proactive_tick().await;
            let action = result.get("action").and_then(Value::as_str).unwrap_or("");
            if matches!(action, "verified" | "refreshed" | "expired" | "failed" | "retry") {
                tracing::debug!(%action, "115 主动认证刷新调度");
            }
        }
    });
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

fn qrcode_base() -> String {
    std::env::var("PAN115_QRCODE_BASE")
        .unwrap_or_else(|_| QRCODE_API_BASE.to_string())
        .trim_end_matches('/')
        .to_string()
}

fn passport_base() -> String {
    std::env::var("PAN115_PASSPORT_BASE")
        .unwrap_or_else(|_| PASSPORT_API_BASE.to_string())
        .trim_end_matches('/')
        .to_string()
}

fn normalize_qr_app(raw: &str) -> Pan115Result<String> {
    let value = raw.trim().to_ascii_lowercase();
    let app = match value.as_str() {
        "" | "ipad" | "115ipad" | "ios_ipad" => "115ipad",
        "android" | "115android" => "115android",
        "ios" | "115ios" => "115ios",
        "web" | "browser" => "web",
        "tv" => "tv",
        "wechatmini" => "wechatmini",
        "alipaymini" => "alipaymini",
        _ => {
            return Err(Pan115Error::Message(format!(
                "不支持的 115 扫码端类型：{raw}"
            )))
        }
    };
    Ok(app.to_string())
}

fn qr_app_label(app: &str) -> &'static str {
    match app {
        "115ipad" | "ios_ipad" | "ipad" => "iPad 端",
        "115android" | "android" => "Android 端",
        "115ios" | "ios" => "iOS 端",
        "web" => "网页端",
        "tv" => "TV 端",
        "wechatmini" => "微信小程序",
        "alipaymini" => "支付宝小程序",
        _ => "115 客户端",
    }
}

fn app_user_agent(app: &str) -> &'static str {
    let app = app.trim().to_ascii_lowercase();
    if app.contains("ipad") {
        IPAD_UA
    } else if app.contains("android") {
        ANDROID_UA
    } else {
        DEFAULT_UA
    }
}

fn qr_user_agent(app: &str) -> &'static str {
    app_user_agent(app)
}

fn cookie_profile_from_parts(info: &Value, space: &Value, cookie: &str) -> Value {
    let data = info.get("data").cloned().unwrap_or(Value::Null);
    let nickname = if let Some(s) = data.as_str() {
        s.trim().to_string()
    } else {
        first_str(&data, &["user_name", "nickname", "userName", "name"])
    };
    let user_id = if data.is_object() {
        first_str(&data, &["user_id", "userId", "uid"])
    } else {
        String::new()
    };
    let vip_info = data.get("vip_info").cloned().unwrap_or(Value::Null);
    let mut vip = first_str(&vip_info, &["level_name", "name", "vip_name"]);
    if vip.is_empty() {
        vip = first_str(&data, &["vip_name", "vip_level_name"]);
    }
    let nested_i64 = |v: &Value, path: &str| -> i64 {
        v.pointer(path)
            .and_then(|x| {
                x.as_i64()
                    .or_else(|| x.as_f64().map(|f| f as i64))
                    .or_else(|| x.as_str().and_then(|s| s.trim().parse().ok()))
            })
            .unwrap_or(0)
    };
    let used = {
        let v = nested_i64(space, "/data/space_info/all_use/size");
        if v > 0 {
            v
        } else {
            nested_i64(space, "/data/space_info/all_use/size_byte")
                .max(nested_i64(&data, "/rt_space_info/all_use/size"))
        }
    };
    let total = {
        let v = nested_i64(space, "/data/space_info/all_total/size");
        if v > 0 {
            v
        } else {
            nested_i64(space, "/data/space_info/all_total/size_byte")
                .max(nested_i64(&data, "/rt_space_info/all_total/size"))
        }
    };
    json!({
        "ok": true,
        "user_id": if user_id.is_empty() { cookie_value(cookie, "UID") } else { user_id },
        "nickname": if nickname.is_empty() { "115 用户".to_string() } else { nickname },
        "vip": vip,
        "used_bytes": used.max(0),
        "total_bytes": total.max(0),
        "updated_at": now(),
    })
}

fn normalize_cookie(raw: &str) -> Result<String, String> {
    let mut values: HashMap<String, String> = HashMap::new();
    for part in raw.split(';') {
        let part = part.trim();
        if part.is_empty() {
            continue;
        }
        let Some((key, value)) = part.split_once('=') else {
            continue;
        };
        let key = key.trim().to_ascii_uppercase();
        let value = value.trim();
        if !matches!(key.as_str(), "UID" | "CID" | "SEID" | "KID") || value.is_empty() {
            continue;
        }
        values.insert(key, value.to_string());
    }
    if !values.contains_key("UID")
        || (!values.contains_key("CID") && !values.contains_key("SEID"))
    {
        return Err(
            "115 Cookie 需要包含 UID 和 CID/SEID（例如：UID=...; CID=...; SEID=...; KID=...）"
                .into(),
        );
    }
    let mut parts = Vec::new();
    for key in ["UID", "CID", "SEID", "KID"] {
        if let Some(value) = values.get(key) {
            parts.push(format!("{key}={value}"));
        }
    }
    Ok(parts.join("; "))
}

fn cookie_value(cookie: &str, key: &str) -> String {
    let key = key.trim().to_ascii_uppercase();
    for part in cookie.split(';') {
        let part = part.trim();
        if let Some((k, v)) = part.split_once('=') {
            if k.trim().eq_ignore_ascii_case(&key) {
                return v.trim().to_string();
            }
        }
    }
    String::new()
}

fn cookie_from_qr_data(data: &Value) -> String {
    if let Some(cookie) = data.get("cookie") {
        if let Some(s) = cookie.as_str() {
            return s.trim().to_string();
        }
        if let Some(obj) = cookie.as_object() {
            let raw = collect_cookie_object(obj);
            if !raw.is_empty() {
                return raw;
            }
        }
    }
    for path in ["/cookie", "/data/cookie"] {
        if let Some(obj) = data.pointer(path).and_then(Value::as_object) {
            let raw = collect_cookie_object(obj);
            if !raw.is_empty() {
                return raw;
            }
        }
    }
    if let Some(obj) = data.as_object() {
        return collect_cookie_object(obj);
    }
    String::new()
}

fn collect_cookie_object(obj: &serde_json::Map<String, Value>) -> String {
    let mut parts = Vec::new();
    for key in ["UID", "CID", "SEID", "KID"] {
        let found = obj.iter().find_map(|(k, v)| {
            if !k.eq_ignore_ascii_case(key) {
                return None;
            }
            if let Some(s) = v.as_str() {
                let s = s.trim();
                if !s.is_empty() {
                    return Some(s.to_string());
                }
            }
            if let Some(n) = v.as_i64() {
                return Some(n.to_string());
            }
            None
        });
        if let Some(value) = found {
            parts.push(format!("{key}={value}"));
        }
    }
    parts.join("; ")
}

// ---------------- 115 PC/App 接口的 AES-XOR + RSA 编码 ----------------
const RSA_N_HEX: &str = "8686980c0f5a24c4b9d43020cd2c22703ff3f450756529058b1cf88f09b8602136477198a6e2683149659bd122c33592fdb5ad47944ad1ea4d36c6b172aad6338c3bb6ac6227502d010993ac967d1aef00f0c8e038de2e4d3bc2ec368af2e9f10a6f1eda4f7262f136420c07c331b871bf139f74f3010e3c4fe57df3afb71683";
const RSA_E_HEX: &str = "10001";
const XOR_SEED: [u8; 144] = [
    0xf0, 0xe5, 0x69, 0xae, 0xbf, 0xdc, 0xbf, 0x8a, 0x1a, 0x45, 0xe8, 0xbe, 0x7d, 0xa6, 0x73, 0xb8,
    0xde, 0x8f, 0xe7, 0xc4, 0x45, 0xda, 0x86, 0xc4, 0x9b, 0x64, 0x8b, 0x14, 0x6a, 0xb4, 0xf1, 0xaa,
    0x38, 0x01, 0x35, 0x9e, 0x26, 0x69, 0x2c, 0x86, 0x00, 0x6b, 0x4f, 0xa5, 0x36, 0x34, 0x62, 0xa6,
    0x2a, 0x96, 0x68, 0x18, 0xf2, 0x4a, 0xfd, 0xbd, 0x6b, 0x97, 0x8f, 0x4d, 0x8f, 0x89, 0x13, 0xb7,
    0x6c, 0x8e, 0x93, 0xed, 0x0e, 0x0d, 0x48, 0x3e, 0xd7, 0x2f, 0x88, 0xd8, 0xfe, 0xfe, 0x7e, 0x86,
    0x50, 0x95, 0x4f, 0xd1, 0xeb, 0x83, 0x26, 0x34, 0xdb, 0x66, 0x7b, 0x9c, 0x7e, 0x9d, 0x7a, 0x81,
    0x32, 0xea, 0xb6, 0x33, 0xde, 0x3a, 0xa9, 0x59, 0x34, 0x66, 0x3b, 0xaa, 0xba, 0x81, 0x60, 0x48,
    0xb9, 0xd5, 0x81, 0x9c, 0xf8, 0x6c, 0x84, 0x77, 0xff, 0x54, 0x78, 0x26, 0x5f, 0xbe, 0xe8, 0x1e,
    0x36, 0x9f, 0x34, 0x80, 0x5c, 0x45, 0x2c, 0x9b, 0x76, 0xd5, 0x1b, 0x8f, 0xcc, 0xc3, 0xb8, 0xf5,
];
const XOR_CLIENT_KEY: [u8; 12] = [
    0x78, 0x06, 0xad, 0x4c, 0x33, 0x86, 0x5d, 0x18, 0x4c, 0x01, 0x3f, 0x46,
];

fn gen_key_115() -> [u8; 16] {
    rand::thread_rng().gen::<[u8; 16]>()
}

fn xor_derive_key(seed: &[u8], size: usize) -> Vec<u8> {
    let mut key = vec![0u8; size];
    for (i, slot) in key.iter_mut().enumerate() {
        *slot = seed[i % seed.len()].wrapping_add(XOR_SEED[size * i]);
        *slot ^= XOR_SEED[size * (size - i - 1)];
    }
    key
}

fn xor_transform(data: &mut [u8], key: &[u8]) {
    if key.is_empty() || data.is_empty() {
        return;
    }
    let data_size = data.len();
    let key_size = key.len();
    let m = data_size % 4;
    for i in 0..m {
        data[i] ^= key[i % key_size];
    }
    for i in m..data_size {
        data[i] ^= key[(i - m) % key_size];
    }
}

fn rsa_params() -> (BigUint, BigUint, usize) {
    let n = BigUint::parse_bytes(RSA_N_HEX.as_bytes(), 16).expect("valid 115 RSA modulus");
    let e = BigUint::parse_bytes(RSA_E_HEX.as_bytes(), 16).expect("valid 115 RSA exponent");
    let key_len = n.bits() as usize / 8;
    (n, e, key_len)
}

fn rsa_encrypt_115(input: &[u8]) -> Vec<u8> {
    let (n, e, key_len) = rsa_params();
    let mut out = Vec::new();
    let mut rng = rand::thread_rng();
    for chunk in input.chunks(key_len.saturating_sub(11).max(1)) {
        let pad_size = key_len.saturating_sub(chunk.len() + 3);
        let mut msg = vec![0u8; key_len];
        msg[0] = 0;
        msg[1] = 2;
        for slot in msg.iter_mut().skip(2).take(pad_size) {
            let mut b: u8 = rng.gen();
            if b == 0 {
                b = 1;
            }
            *slot = b;
        }
        msg[pad_size + 2] = 0;
        msg[pad_size + 3..].copy_from_slice(chunk);
        let value = BigUint::from_bytes_be(&msg).modpow(&e, &n);
        let raw = value.to_bytes_be();
        if raw.len() < key_len {
            out.extend(std::iter::repeat(0u8).take(key_len - raw.len()));
        }
        out.extend_from_slice(&raw);
    }
    out
}

fn rsa_decrypt_115(input: &[u8]) -> Vec<u8> {
    let (n, e, key_len) = rsa_params();
    let mut out = Vec::new();
    for chunk in input.chunks(key_len.max(1)) {
        let value = BigUint::from_bytes_be(chunk).modpow(&e, &n);
        let raw = value.to_bytes_be();
        if let Some(pos) = raw.iter().position(|b| *b == 0) {
            if pos + 1 < raw.len() {
                out.extend_from_slice(&raw[pos + 1..]);
            }
        } else {
            out.extend_from_slice(&raw);
        }
    }
    out
}

fn encode_115(input: &[u8], key: &[u8; 16]) -> String {
    let mut buf = Vec::with_capacity(16 + input.len());
    buf.extend_from_slice(key);
    buf.extend_from_slice(input);
    let derived = xor_derive_key(key, 4);
    xor_transform(&mut buf[16..], &derived);
    buf[16..].reverse();
    xor_transform(&mut buf[16..], &XOR_CLIENT_KEY);
    base64::engine::general_purpose::STANDARD.encode(rsa_encrypt_115(&buf))
}

fn decode_115(input: &str, key: &[u8; 16]) -> Result<Vec<u8>, String> {
    let raw = base64::engine::general_purpose::STANDARD
        .decode(input.trim())
        .map_err(|e| format!("base64 解码失败: {e}"))?;
    let buf = rsa_decrypt_115(&raw);
    if buf.len() < 16 {
        return Err("115 响应数据长度不足".into());
    }
    let mut output = buf[16..].to_vec();
    let derived = xor_derive_key(&buf[..16], 12);
    xor_transform(&mut output, &derived);
    output.reverse();
    let key_derived = xor_derive_key(key, 4);
    xor_transform(&mut output, &key_derived);
    Ok(output)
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

fn parse_search_payload(payload: &Value) -> Vec<Value> {
    let rows = payload
        .get("data")
        .and_then(Value::as_array)
        .or_else(|| {
            payload
                .get("data")
                .and_then(|d| d.get("data"))
                .and_then(Value::as_array)
        });
    rows.map(|rows| rows.iter().filter_map(normalize_search_item).collect())
        .unwrap_or_default()
}

/// 开放平台 `/open/ufile/search` 的 `data` 是数组，字段与网页搜索不同
/// （file_id/file_name/parent_id/file_category/file_size/pick_code）。
fn parse_open_search_payload(data: &Value) -> Vec<Value> {
    let rows = data
        .as_array()
        .or_else(|| data.get("data").and_then(Value::as_array));
    rows.map(|rows| rows.iter().filter_map(normalize_search_item).collect())
        .unwrap_or_default()
}

/// 开放平台 `/open/folder/get_info` 返回目录详情（含 paths 祖先链），
/// 归一为不带开头斜杠的路径，供搜索结果补齐父目录路径。
fn parse_open_folder_path(data: &Value, category_id: &str) -> String {
    let target = normalize_id(category_id);
    if target == "0" {
        return String::new();
    }
    let raw = if let Some(items) = data.as_array() {
        items
            .iter()
            .find(|item| first_str(item, &["file_id", "id"]) == target)
            .or_else(|| items.first())
            .cloned()
            .unwrap_or(Value::Null)
    } else {
        data.clone()
    };
    if !raw.is_object() {
        return String::new();
    }
    parse_category_path(&raw, &target)
}

fn normalize_search_item(raw: &Value) -> Option<Value> {
    let mut fid = first_str(raw, &["fid", "file_id", "id"]);
    if fid == "0" {
        fid.clear();
    }
    let cid = first_str(raw, &["cid"]);
    let pid = first_str(raw, &["pid", "parent_id"]);
    let name = first_str(raw, &["n", "fn", "file_name", "name"]);
    if name.is_empty() {
        return None;
    }
    let is_dir = truthy(raw.get("is_dir"))
        || first_str(raw, &["file_category"]) == "0"
        || first_str(raw, &["fc"]) == "0"
        || (fid.is_empty() && !cid.is_empty());
    let id = if !fid.is_empty() {
        fid
    } else if is_dir {
        cid.clone()
    } else {
        return None;
    };
    if id.is_empty() || id == "0" {
        return None;
    }
    let parent_id = if is_dir {
        if !pid.is_empty() {
            pid
        } else if !cid.is_empty() && cid != id {
            cid
        } else {
            "0".to_string()
        }
    } else if !cid.is_empty() {
        cid
    } else if !pid.is_empty() {
        pid
    } else {
        "0".to_string()
    };
    let size = first_i64(raw, &["s", "size", "file_size", "fs", "size_byte"]).max(0);
    let modified = first_str(raw, &["t", "upt", "uetime", "utime", "ptime", "user_ptime"]);
    let pick_code = first_str(raw, &["pc", "pick_code", "pickcode", "code"]);
    let path = first_str(raw, &["path"]);
    Some(json!({
        "id": id,
        "name": name,
        "is_dir": is_dir,
        "size": size,
        "modified": modified,
        "pick_code": pick_code,
        "parent_id": parent_id,
        "path": path,
    }))
}

fn parse_category_path(payload: &Value, category_id: &str) -> String {
    let target = normalize_id(category_id);
    let paths = payload
        .get("paths")
        .or_else(|| payload.get("data").and_then(|d| d.get("paths")))
        .and_then(Value::as_array);
    let mut parts = Vec::new();
    let mut last_id = String::new();
    if let Some(paths) = paths {
        for entry in paths {
            let id = first_str(entry, &["file_id", "id", "cid"]);
            if id == "0" {
                continue;
            }
            let name = first_str(entry, &["file_name", "name", "n"]);
            if !name.is_empty() {
                last_id = id;
                parts.push(name);
            }
        }
    }
    // /category/get 的 paths 在部分账号/版本里只返回父级链，不含目标目录本身；
    // 用目标 cid 对比最后一项，缺少时补上顶层的 file_name。
    if last_id != target {
        let mut name = first_str(payload, &["file_name", "name", "n"]);
        if name.is_empty() {
            name = payload
                .get("data")
                .map(|d| first_str(d, &["file_name", "name", "n"]))
                .unwrap_or_default();
        }
        if !name.is_empty() {
            parts.push(name);
        }
    }
    parts.join("/")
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

fn cookie_user_id(cookie: &str) -> Option<String> {
    for part in cookie.split(';') {
        let p = part.trim();
        let rest = p
            .strip_prefix("UID=")
            .or_else(|| p.strip_prefix("uid="))
            .or_else(|| p.strip_prefix("Uid="));
        if let Some(rest) = rest {
            let v = rest.trim();
            if !v.is_empty() && v.chars().all(|c| c.is_ascii_digit()) {
                return Some(v.to_string());
            }
        }
    }
    None
}

fn initupload_status(payload: &Value) -> i64 {
    fn get(v: &Value) -> Option<i64> {
        v.get("status").and_then(|s| {
            s.as_i64()
                .or_else(|| s.as_str().and_then(|x| x.trim().parse::<i64>().ok()))
        })
    }
    if let Some(s) = get(payload) {
        return s;
    }
    if let Some(s) = payload.get("data").and_then(get) {
        return s;
    }
    -1
}

fn parse_sign_check(raw: &str) -> Option<(u64, u64)> {
    let mut parts = raw.trim().split('-');
    let a = parts.next()?.trim().parse::<u64>().ok()?;
    let b = parts.next()?.trim().parse::<u64>().ok()?;
    if a <= b {
        Some((a, b))
    } else {
        Some((b, a))
    }
}

fn callback_value_str(v: Option<&Value>) -> String {
    match v {
        Some(Value::String(s)) => s.clone(),
        Some(Value::Null) | None => String::new(),
        Some(other) => serde_json::to_string(other).unwrap_or_default(),
    }
}

fn oss_object_url(endpoint: &str, bucket: &str, object: &str) -> Result<String, String> {
    let ep = endpoint.trim();
    let default_ep = "http://oss-cn-shenzhen.aliyuncs.com";
    let url = url::Url::parse(if ep.is_empty() { default_ep } else { ep })
        .map_err(|e| format!("115 上传端点非法: {e}"))?;
    let scheme = url.scheme();
    let host = url.host_str().unwrap_or("oss-cn-shenzhen.aliyuncs.com");
    let base = if host.ends_with(".115.com") {
        format!("{scheme}://{host}/")
    } else {
        let h = if host.contains('.') {
            host.to_string()
        } else {
            format!("{host}.aliyuncs.com")
        };
        format!("{scheme}://{bucket}.{h}/")
    };
    Ok(format!("{base}{}", object.trim_start_matches('/')))
}

#[cfg(test)]
mod cookie_tests {
    use super::*;

    #[test]
    fn normalize_cookie_keeps_uid_cid_seid_kid() {
        let cookie = normalize_cookie(
            "foo=bar; uid=12345; CID=abc; SEID=def; KID=xyz; path=/",
        )
        .unwrap();
        assert_eq!(cookie, "UID=12345; CID=abc; SEID=def; KID=xyz");
        assert!(normalize_cookie("foo=bar").is_err());
        assert!(normalize_cookie("UID=12345").is_err());
    }

    #[test]
    fn qr_app_aliases_cover_ipad_and_android() {
        assert_eq!(normalize_qr_app("ipad").unwrap(), "115ipad");
        assert_eq!(normalize_qr_app("115ipad").unwrap(), "115ipad");
        assert_eq!(normalize_qr_app("android").unwrap(), "115android");
        assert_eq!(normalize_qr_app("115android").unwrap(), "115android");
        assert_eq!(normalize_qr_app("web").unwrap(), "web");
        assert!(normalize_qr_app("unknown").is_err());
        assert_eq!(qr_app_label("115ipad"), "iPad 端");
        assert_eq!(qr_app_label("115android"), "Android 端");
    }

    #[test]
    fn qr_cookie_response_parses_object_and_string() {
        let data = json!({
            "cookie": {"UID": "1", "CID": "2", "SEID": "3", "KID": "4"},
            "user_id": 1
        });
        assert_eq!(
            normalize_cookie(&cookie_from_qr_data(&data)).unwrap(),
            "UID=1; CID=2; SEID=3; KID=4"
        );
        let data2 = json!({"cookie": "UID=9; CID=8; SEID=7; KID=6"});
        assert_eq!(
            normalize_cookie(&cookie_from_qr_data(&data2)).unwrap(),
            "UID=9; CID=8; SEID=7; KID=6"
        );
    }

    #[test]
    fn encode_115_produces_rsa_block_output() {
        let key: [u8; 16] = [
            0xee, 0xee, 0x8b, 0x2b, 0xae, 0x1f, 0xd9, 0xb6, 0xd2, 0x2a, 0xdb, 0xb9, 0xe4, 0x25,
            0x68, 0x19,
        ];
        let plain = br#"{"pickcode":"abc123"}"#;
        let encoded = encode_115(plain, &key);
        let raw = base64::engine::general_purpose::STANDARD
            .decode(encoded)
            .unwrap();
        assert_eq!(raw.len() % 128, 0);
        assert!(raw.len() >= 128);
        let mut data = b"hello-115".to_vec();
        let derived = xor_derive_key(&key, 4);
        let before = data.clone();
        xor_transform(&mut data, &derived);
        xor_transform(&mut data, &derived);
        assert_eq!(data, before);
    }

    #[test]
    fn cookie_profile_nickname_and_space_parsing() {
        let profile = cookie_profile_from_parts(
            &json!({"state": true, "data": {"user_id": 42, "user_name": "测试用户"}}),
            &json!({"state": true, "data": {"space_info": {"all_use": {"size": 100}, "all_total": {"size": 1000}}}}),
            "UID=42; CID=1; SEID=2",
        );
        assert_eq!(profile["nickname"], "测试用户");
        assert_eq!(profile["user_id"], "42");
        assert_eq!(profile["used_bytes"], 100);
        assert_eq!(profile["total_bytes"], 1000);
    }

    #[test]
    fn device_user_agent_matches_qr_app() {
        assert_eq!(app_user_agent("115ipad"), IPAD_UA);
        assert_eq!(app_user_agent("115android"), ANDROID_UA);
        assert_eq!(app_user_agent("web"), DEFAULT_UA);
        assert_eq!(app_user_agent(""), DEFAULT_UA);
        assert_eq!(app_user_agent("IPAD"), IPAD_UA);
    }

    #[test]
    fn auth_metadata_defaults_for_old_credentials() {
        let auth: Pan115Auth = serde_json::from_value(json!({
            "cookie": "UID=1; CID=2; SEID=3; KID=4",
            "app": "115ipad",
            "updated_at": 123
        }))
        .unwrap();
        assert_eq!(auth.last_verified_at, 0);
        assert_eq!(auth.last_refresh_at, 0);
        assert!(!auth.auth_expired);
        assert!(auth.last_auth_error.is_empty());
        assert_eq!(auth.refresh_failures, 0);
    }

    #[test]
    fn auth_refresh_backoff_is_exponential_and_capped() {
        assert_eq!(auth_retry_delay_secs(1), 120);
        assert_eq!(auth_retry_delay_secs(2), 240);
        assert_eq!(auth_retry_delay_secs(3), 480);
        assert_eq!(auth_retry_delay_secs(6), 3600);
        assert_eq!(auth_retry_delay_secs(16), 3600);
    }

    #[test]
    fn active_refresh_setting_is_bound_and_persisted() {
        let dir = std::env::temp_dir().join(format!(
            "ark-pan115-auth-test-{}-{}",
            std::process::id(),
            chrono::Utc::now().timestamp_nanos_opt().unwrap_or(0)
        ));
        let state = Arc::new(StateStore::new(dir.to_str().unwrap()));
        let store = Pan115Store::new(state.clone());
        assert!(store.active_refresh_enabled());
        store.set_active_refresh_enabled(false);
        assert!(!store.active_refresh_enabled());
        assert_eq!(store.status()["auth_active_refresh"], json!(false));
        let reopened = Pan115Store::new(state);
        assert!(!reopened.active_refresh_enabled());
        reopened.set_active_refresh_enabled(true);
        assert!(reopened.active_refresh_enabled());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn search_payload_parses_files_folders_and_parent_ids() {
        let rows = parse_search_payload(&json!({
            "state": true,
            "count": 3,
            "data": [
                {"fid": "f1", "cid": "d1", "n": "START-001.mp4", "s": 123, "pc": "pc1", "t": "2026-12-25 10:00"},
                {"cid": "d2", "pid": "d1", "n": "START folder", "fc": 0, "s": "0"},
                {"fid": "", "cid": "d3", "pid": "0", "n": "Top folder", "fc": "0"}
            ]
        }));
        assert_eq!(rows.len(), 3);
        assert_eq!(rows[0]["id"], "f1");
        assert_eq!(rows[0]["name"], "START-001.mp4");
        assert_eq!(rows[0]["is_dir"], false);
        assert_eq!(rows[0]["parent_id"], "d1");
        assert_eq!(rows[0]["size"], 123);
        assert_eq!(rows[0]["pick_code"], "pc1");
        assert_eq!(rows[1]["id"], "d2");
        assert_eq!(rows[1]["is_dir"], true);
        assert_eq!(rows[1]["parent_id"], "d1");
        assert_eq!(rows[2]["id"], "d3");
        assert_eq!(rows[2]["parent_id"], "0");
        assert_eq!(rows[2]["is_dir"], true);
    }

    #[test]
    fn search_payload_handles_fc_flag_and_raw_path() {
        let rows = parse_search_payload(&json!({
            "state": true,
            "data": [
                {"fid": "d2", "cid": "d1", "n": "Old folder shape", "fc": "0"},
                {"fid": "f2", "cid": "d1", "n": "movie.mkv", "fc": "1", "path": "Zpool/movies/movie.mkv"}
            ]
        }));
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0]["id"], "d2");
        assert_eq!(rows[0]["is_dir"], true);
        assert_eq!(rows[0]["parent_id"], "d1");
        assert_eq!(rows[1]["is_dir"], false);
        assert_eq!(rows[1]["path"], "Zpool/movies/movie.mkv");
    }

    #[test]
    fn category_path_joins_non_root_entries() {
        // paths 已包含目标目录时不要重复追加 file_name。
        let path = parse_category_path(
            &json!({
                "state": true,
                "file_name": "movies",
                "paths": [
                    {"file_id": 0, "file_name": "根目录"},
                    {"file_id": "10", "file_name": "Zpool"},
                    {"file_id": "20", "file_name": "movies"}
                ]
            }),
            "20",
        );
        assert_eq!(path, "Zpool/movies");
        // paths 只有父级链时补上目标目录名。
        let path = parse_category_path(
            &json!({
                "state": true,
                "file_name": "movies",
                "paths": [
                    {"file_id": 0, "file_name": "根目录"},
                    {"file_id": "10", "file_name": "Zpool"}
                ]
            }),
            "20",
        );
        assert_eq!(path, "Zpool/movies");
        assert_eq!(
            parse_category_path(&json!({"state": true, "data": {"paths": []}}), "99"),
            ""
        );
    }

    #[test]
    fn open_search_payload_parses_token_search_rows() {
        // 开放平台 /open/ufile/search 返回的 data 是数组，字段与网页搜索不同。
        let rows = parse_open_search_payload(&json!([
            {
                "file_id": "f1",
                "file_name": "START-001.mp4",
                "file_size": "123456",
                "pick_code": "pc1",
                "parent_id": "20",
                "file_category": "1",
                "user_ptime": 1766640000
            },
            {
                "file_id": "30",
                "file_name": "START folder",
                "file_size": 0,
                "parent_id": "0",
                "file_category": 0
            }
        ]));
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0]["id"], "f1");
        assert_eq!(rows[0]["name"], "START-001.mp4");
        assert_eq!(rows[0]["is_dir"], false);
        assert_eq!(rows[0]["parent_id"], "20");
        assert_eq!(rows[0]["size"], 123456);
        assert_eq!(rows[0]["pick_code"], "pc1");
        assert_eq!(rows[0]["modified"], "1766640000");
        assert_eq!(rows[1]["id"], "30");
        assert_eq!(rows[1]["is_dir"], true);
        assert_eq!(rows[1]["parent_id"], "0");

        let wrapped = parse_open_search_payload(&json!({
            "data": [{"file_id": "f2", "file_name": "abc.mkv", "parent_id": "20", "file_category": "1"}]
        }));
        assert_eq!(wrapped.len(), 1);
        assert_eq!(wrapped[0]["id"], "f2");
    }

    #[test]
    fn open_folder_info_path_parses_paths_array() {
        let path = parse_open_folder_path(
            &json!([{
                "file_id": "20",
                "file_name": "movies",
                "file_category": "0",
                "paths": [
                    {"file_id": "0", "file_name": "根目录"},
                    {"file_id": "10", "file_name": "Zpool"},
                    {"file_id": "20", "file_name": "movies"}
                ]
            }]),
            "20",
        );
        assert_eq!(path, "Zpool/movies");

        let object_shape = parse_open_folder_path(
            &json!({
                "paths": [
                    {"file_id": 0, "file_name": "根目录"},
                    {"file_id": "311003", "file_name": "资源片"}
                ]
            }),
            "311003",
        );
        assert_eq!(object_shape, "资源片");

        assert_eq!(parse_open_folder_path(&json!([]), "20"), "");
        assert_eq!(parse_open_folder_path(&json!(null), "20"), "");
    }

    #[test]
    fn search_and_category_caches_hit_expire_and_clear() {
        let dir = std::env::temp_dir().join(format!(
            "ark-pan115-cache-{}-{}",
            std::process::id(),
            chrono::Utc::now().timestamp_nanos_opt().unwrap_or(0)
        ));
        let state = Arc::new(StateStore::new(dir.to_str().unwrap()));
        let store = Pan115Store::new(state);
        assert!(store.cached_search("abc|50").is_none());

        store.store_search_cache(
            "abc|50".into(),
            vec![json!({"id": "f1", "name": "abc.mp4"})],
            None,
            false,
            60,
        );
        let hit = store.cached_search("abc|50").expect("cached hit");
        assert_eq!(hit.unwrap().len(), 1);

        store.store_search_cache(
            "expired|50".into(),
            Vec::new(),
            Some("old error".into()),
            false,
            -1,
        );
        assert!(store.cached_search("expired|50").is_none());

        store.store_search_cache(
            "auth|50".into(),
            Vec::new(),
            Some("登录已失效".into()),
            true,
            60,
        );
        match store.cached_search("auth|50").expect("cached auth error") {
            Err(Pan115Error::Auth(msg)) => assert_eq!(msg, "登录已失效"),
            other => panic!("expected cached auth error, got {:?}", other),
        }

        store.store_category_path_cache("20".into(), "Zpool/movies".into(), None, 60);
        assert_eq!(
            store.cached_category_path("20").expect("cached path").unwrap(),
            "Zpool/movies"
        );
        store.store_category_path_cache(
            "21".into(),
            String::new(),
            Some("timeout".into()),
            -1,
        );
        assert!(store.cached_category_path("21").is_none());

        store.clear_search_cache();
        assert!(store.cached_search("abc|50").is_none());
        assert!(store.cached_category_path("20").is_none());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn proactive_tick_respects_binding_toggle() {
        let dir = std::env::temp_dir().join(format!(
            "ark-pan115-tick-{}-{}",
            std::process::id(),
            chrono::Utc::now().timestamp_nanos_opt().unwrap_or(0)
        ));
        let state = Arc::new(StateStore::new(dir.to_str().unwrap()));
        let store = Pan115Store::new(state);
        store.set_active_refresh_enabled(false);
        assert_eq!(store.proactive_tick().await["action"], "disabled");
        store.set_active_refresh_enabled(true);
        assert_eq!(store.proactive_tick().await["action"], "none");
        let _ = std::fs::remove_dir_all(&dir);
    }
}

