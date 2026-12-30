use crate::playback::PlaybackService;
use crate::state::StateStore;
use crate::strm_tasks::StrmService;
use axum::body::{Body, Bytes};
use axum::extract::ws::{CloseFrame, Message as WsMessage, WebSocket, WebSocketUpgrade};
use axum::extract::{FromRequestParts, Request, State};
use axum::http::header::{self, HeaderMap};
use axum::http::{Method, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Router;
use futures::{SinkExt, StreamExt};
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProxyKind {
    Emby,
    Fnos,
}

#[derive(Debug, Clone)]
pub struct ProxyConfig {
    pub id: String,
    pub kind: ProxyKind,
    pub name: String,
    pub upstream: String,
    pub port: u16,
    pub api_key: String,
    pub auth_mode: String,
    pub username: String,
    pub password: String,
    pub direct_clients: String,
    pub path_maps: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct EmbyProxyConfig {
    #[serde(default)]
    pub id: String,
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub emby_url: String,
    #[serde(default)]
    pub api_key: String,
    #[serde(default)]
    pub auth_mode: String,
    #[serde(default)]
    pub username: String,
    #[serde(default)]
    pub password: String,
    #[serde(default, deserialize_with = "deserialize_loose_string")]
    pub proxy_port: String,
    #[serde(default)]
    pub direct_strm_clients: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct FnosProxyConfig {
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub fnos_url: String,
    #[serde(default)]
    pub api_key: String,
    #[serde(default, deserialize_with = "deserialize_loose_string")]
    pub proxy_port: String,
    #[serde(default)]
    pub direct_strm_clients: String,
    #[serde(default)]
    pub strm_path_maps: String,
}

fn deserialize_loose_string<'de, D>(deserializer: D) -> Result<String, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let value = Value::deserialize(deserializer)?;
    Ok(match value {
        Value::String(s) => s.trim().to_string(),
        Value::Number(n) => n.to_string(),
        _ => String::new(),
    })
}

#[derive(Clone)]
pub struct ProxyState {
    cfg: ProxyConfig,
    strm: Arc<StrmService>,
    playback: Arc<PlaybackService>,
    http: reqwest::Client,
    sources: Arc<RwLock<HashMap<String, SourceEntry>>>,
    tokens: Arc<RwLock<HashMap<String, CachedToken>>>,
    meta_cache: Arc<RwLock<HashMap<String, MetaCacheEntry>>>,
    /// 主端口路径反代时的路径前缀（例如 `/emby-proxy`），独立端口监听时为空。
    prefix: String,
}

#[derive(Clone)]
struct SourceEntry {
    url: String,
    at: Instant,
}

#[derive(Clone)]
struct CachedToken {
    token: String,
    at: Instant,
}

#[derive(Clone)]
struct MetaCacheEntry {
    status: StatusCode,
    content_type: String,
    body: Bytes,
    at: Instant,
}

/// 反代状态类 GET 接口缓存时长，避免高频轮询把 Emby CPU 打满。
fn metadata_cache_ttl(path: &str, query: &str) -> Option<Duration> {
    let p = path.to_ascii_lowercase();
    let q = query.to_ascii_lowercase();
    // 多个页面/脚本会重复用相同关键词搜索 Emby；命中缓存可避免每个标签页
    // 都触发一次全库 SQLite 搜索，显著降低 Emby CPU。
    if p.ends_with("/items") && q.contains("searchterm=") {
        return Some(Duration::from_secs(60));
    }
    // 搜索、播放、图片、字幕、HLS 分片等必须实时，不能缓存
    if q.contains("searchterm=")
        || q.contains("query=")
        || p.contains("/search")
        || p.contains("/playbackinfo")
        || p.contains("/stream")
        || p.contains("/images/")
        || p.contains("/subtitles")
        || p.contains("/videos/")
        || p.contains("/items/")
        || p.contains("/hls/")
        || p.contains(".m3u8")
        || p.contains(".ts")
    {
        return None;
    }
    if p.contains("/system/activitylog") {
        return Some(Duration::from_secs(10));
    }
    // 第三方 Emby 插件会每分钟全量拉取 Person 列表（Limit=200），
    // 这类目录数据无需高频实时，短缓存即可避免持续 CPU 抖动。
    if p.ends_with("/persons") {
        return Some(Duration::from_secs(60));
    }
    if p.contains("/system/info")
        || p.ends_with("/sessions")
        || p.ends_with("/scheduledtasks")
        || p.ends_with("/users")
        || p.contains("/system/status")
    {
        return Some(Duration::from_secs(3));
    }
    None
}

#[cfg(test)]
mod metadata_cache_tests {
    use super::metadata_cache_ttl;
    use std::time::Duration;

    #[test]
    fn caches_status_polling_but_not_search_or_playback() {
        assert_eq!(metadata_cache_ttl("/System/Info", ""), Some(Duration::from_secs(3)));
        assert_eq!(metadata_cache_ttl("/Sessions", ""), Some(Duration::from_secs(3)));
        assert_eq!(metadata_cache_ttl("/System/ActivityLog/Entries", "Limit=20"), Some(Duration::from_secs(10)));
        assert_eq!(
            metadata_cache_ttl("/Persons", "Fields=DateCreated&SortBy=DateCreated&Limit=200&StartIndex=0"),
            Some(Duration::from_secs(60))
        );
        assert_eq!(
            metadata_cache_ttl("/Users/1/Items", "SearchTerm=FC2-PPV-4642124&Limit=40"),
            Some(Duration::from_secs(60))
        );
        assert_eq!(metadata_cache_ttl("/Items/123/PlaybackInfo", ""), None);
        assert_eq!(metadata_cache_ttl("/Videos/123/stream.ts", ""), None);
    }
}

fn cached_response(status: StatusCode, content_type: &str, body: &Bytes) -> Response {
    Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, if content_type.is_empty() { "application/json" } else { content_type })
        .header(header::CACHE_CONTROL, "private, max-age=2")
        .body(Body::from(body.clone()))
        .unwrap_or_else(|e| err(StatusCode::BAD_GATEWAY, e.to_string()))
}

pub struct MediaProxyManager {
    state: Arc<StateStore>,
    playback: Arc<PlaybackService>,
    strm: Arc<StrmService>,
    http: reqwest::Client,
    path_emby_sources: Arc<RwLock<HashMap<String, SourceEntry>>>,
    path_fnos_sources: Arc<RwLock<HashMap<String, SourceEntry>>>,
    tokens: Arc<RwLock<HashMap<String, CachedToken>>>,
    meta_cache: Arc<RwLock<HashMap<String, MetaCacheEntry>>>,
    handles: Arc<RwLock<HashMap<String, tokio::task::JoinHandle<()>>>>,
    last_errors: Arc<RwLock<HashMap<String, String>>>,
}

impl MediaProxyManager {
    pub fn new(
        state: Arc<StateStore>,
        playback: Arc<PlaybackService>,
        strm: Arc<StrmService>,
    ) -> Self {
        Self {
            state,
            playback,
            strm,
            http: reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .timeout(Duration::from_secs(60))
                .build()
                .unwrap_or_else(|_| reqwest::Client::new()),
            path_emby_sources: Arc::new(RwLock::new(HashMap::new())),
            path_fnos_sources: Arc::new(RwLock::new(HashMap::new())),
            tokens: Arc::new(RwLock::new(HashMap::new())),
            meta_cache: Arc::new(RwLock::new(HashMap::new())),
            handles: Arc::new(RwLock::new(HashMap::new())),
            last_errors: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    /// 主端口路径反代用：取当前已启用的第一个对应类型配置。
    pub fn proxy_state_for(&self, kind: ProxyKind) -> Option<ProxyState> {
        let cfg = self.configs().into_iter().find(|cfg| cfg.kind == kind)?;
        let sources = match kind {
            ProxyKind::Emby => self.path_emby_sources.clone(),
            ProxyKind::Fnos => self.path_fnos_sources.clone(),
        };
        Some(ProxyState {
            cfg,
            strm: self.strm.clone(),
            playback: self.playback.clone(),
            http: self.http.clone(),
            sources,
            tokens: self.tokens.clone(),
            meta_cache: self.meta_cache.clone(),
            prefix: String::new(),
        })
    }

    pub fn spawn_all(self: Arc<Self>) {
        let this = self.clone();
        tokio::spawn(async move { this.reload().await });
    }

    pub async fn reload(self: Arc<Self>) {
        let configs = self.configs();
        let wanted: HashSet<String> = configs.iter().map(Self::config_key).collect();
        let mut obsolete = Vec::new();
        {
            let handles = self.handles.read();
            for (key, handle) in handles.iter() {
                if !wanted.contains(key) || handle.is_finished() {
                    obsolete.push(key.clone());
                }
            }
        }
        for key in obsolete {
            let handle = { self.handles.write().remove(&key) };
            if let Some(handle) = handle {
                handle.abort();
                let _ = handle.await;
            }
            self.last_errors.write().remove(&key);
        }
        self.last_errors.write().retain(|key, _| wanted.contains(key));

        for cfg in configs {
            let key = Self::config_key(&cfg);
            if self.handles.read().contains_key(&key) {
                continue;
            }
            let this = self.clone();
            let spawned_key = key.clone();
            let (tx, rx) = tokio::sync::oneshot::channel();
            let handle = tokio::spawn(async move {
                if let Err(e) = this.serve(cfg, Some(tx)).await {
                    this.last_errors
                        .write()
                        .insert(spawned_key.clone(), e.to_string());
                    tracing::warn!("媒体反代运行失败: {e}");
                }
            });
            self.handles.write().insert(key.clone(), handle);
            match tokio::time::timeout(Duration::from_secs(3), rx).await {
                Ok(Ok(Ok(()))) => {
                    self.last_errors.write().remove(&key);
                }
                Ok(Ok(Err(message))) => {
                    self.last_errors.write().insert(key.clone(), message);
                    if let Some(handle) = self.handles.write().remove(&key) {
                        handle.abort();
                    }
                }
                Ok(Err(_)) => {}
                Err(_) => {
                    self.last_errors
                        .write()
                        .insert(key.clone(), "反代监听启动超时".to_string());
                }
            }
        }
    }

    fn config_key(cfg: &ProxyConfig) -> String {
        format!(
            "{}:{:?}:{}:{}:{}:{}:{}:{}:{}:{}",
            cfg.id,
            cfg.kind,
            cfg.port,
            cfg.upstream,
            cfg.api_key,
            cfg.auth_mode,
            cfg.username,
            cfg.password,
            cfg.direct_clients,
            cfg.path_maps
        )
    }

    /// 所有 Emby/Jellyfin 配置 + 是否启用。兼容旧版单配置字段和环境变量。
    pub fn emby_snapshot(&self) -> (bool, Vec<EmbyProxyConfig>) {
        let raw = self.state.get_setting("emby_proxy_configs", Value::Null);
        if let Some(items) = raw.as_array() {
            let mut out = Vec::new();
            for (index, item) in items.iter().enumerate() {
                let cfg: EmbyProxyConfig =
                    serde_json::from_value(item.clone()).unwrap_or_default();
                let cfg = normalize_emby_config(cfg, index);
                if cfg.emby_url.is_empty()
                    && cfg.proxy_port.is_empty()
                    && cfg.name.is_empty()
                    && cfg.api_key.is_empty()
                {
                    continue;
                }
                out.push(cfg);
            }
            let enabled = self
                .state
                .get_bool("emby_proxy_enabled", Some(false))
                .unwrap_or(false)
                && !out.is_empty();
            return (enabled, out);
        }

        let state_url = self.state.get_str("emby_url", "");
        let state_port = self.state.get_str("emby_proxy_port", "");
        let env_url = env_str("EMBY_URL").unwrap_or_default();
        let env_port = env_str("EMBY_PROXY_PORT").unwrap_or_default();
        let uri = non_empty(state_url.clone()).or_else(|| non_empty(env_url)).unwrap_or_default();
        let port = if state_port.trim().is_empty() {
            env_port
        } else {
            state_port.clone()
        };
        if uri.trim().is_empty() && port.trim().is_empty() {
            return (false, Vec::new());
        }
        let has_state = !state_url.trim().is_empty() || !state_port.trim().is_empty();
        let enabled = if has_state {
            self.state
                .get_bool("emby_proxy_enabled", Some(false))
                .unwrap_or(false)
        } else {
            !uri.trim().is_empty() && !port.trim().is_empty()
        };
        let cfg = EmbyProxyConfig {
            id: "legacy-emby".into(),
            name: "Emby".into(),
            emby_url: uri.trim().trim_end_matches('/').to_string(),
            api_key: non_empty(self.state.get_str("emby_api_key", ""))
                .or_else(|| env_str("EMBY_API_KEY"))
                .unwrap_or_default(),
            auth_mode: "key".into(),
            username: String::new(),
            password: String::new(),
            proxy_port: port.trim().to_string(),
            direct_strm_clients: normalize_client_keywords(
                &non_empty(self.state.get_str("emby_direct_strm_clients", ""))
                    .or_else(|| env_str("EMBY_DIRECT_STRM_CLIENTS"))
                    .unwrap_or_default(),
            ),
        };
        (enabled, vec![cfg])
    }

    /// 飞牛影视单配置 + 是否启用。兼容旧版字段和环境变量。
    pub fn fnos_snapshot(&self) -> (bool, FnosProxyConfig) {
        let state_url = self.state.get_str("fnos_url", "");
        let state_port = self.state.get_str("fnos_proxy_port", "");
        let env_url = env_str("FNOS_URL").unwrap_or_default();
        let env_port = env_str("FNOS_PROXY_PORT").unwrap_or_default();
        let uri = non_empty(state_url.clone()).or_else(|| non_empty(env_url)).unwrap_or_default();
        let port = if state_port.trim().is_empty() {
            env_port
        } else {
            state_port.clone()
        };
        let has_state = !state_url.trim().is_empty() || !state_port.trim().is_empty();
        let enabled = if has_state {
            self.state
                .get_bool("fnos_proxy_enabled", Some(false))
                .unwrap_or(false)
        } else {
            !uri.trim().is_empty() && !port.trim().is_empty()
        };
        let cfg = FnosProxyConfig {
            name: non_empty(self.state.get_str("fnos_proxy_name", ""))
                .unwrap_or_else(|| "飞牛影视".into()),
            fnos_url: uri.trim().trim_end_matches('/').to_string(),
            api_key: non_empty(self.state.get_str("fnos_api_key", ""))
                .or_else(|| env_str("FNOS_API_KEY"))
                .unwrap_or_default(),
            proxy_port: port.trim().to_string(),
            direct_strm_clients: normalize_client_keywords(
                &non_empty(self.state.get_str("fnos_direct_strm_clients", ""))
                    .or_else(|| env_str("FNOS_DIRECT_STRM_CLIENTS"))
                    .unwrap_or_default(),
            ),
            strm_path_maps: non_empty(self.state.get_str("fnos_strm_path_maps", ""))
                .or_else(|| env_str("FNOS_STRM_PATH_MAPS"))
                .unwrap_or_default(),
        };
        (enabled, cfg)
    }

    pub fn emby_runtime(&self, cfg: &EmbyProxyConfig) -> (bool, String) {
        match proxy_from_emby(cfg) {
            Some(proxy) => self.runtime_status(&proxy),
            None => (false, String::new()),
        }
    }

    pub fn fnos_runtime(&self, cfg: &FnosProxyConfig) -> (bool, String) {
        match proxy_from_fnos(cfg) {
            Some(proxy) => self.runtime_status(&proxy),
            None => (false, String::new()),
        }
    }

    fn runtime_status(&self, cfg: &ProxyConfig) -> (bool, String) {
        let key = Self::config_key(cfg);
        let running = self
            .handles
            .read()
            .get(&key)
            .map(|handle| !handle.is_finished())
            .unwrap_or(false);
        let error = self
            .last_errors
            .read()
            .get(&key)
            .cloned()
            .unwrap_or_default();
        (running, error)
    }

    fn configs(&self) -> Vec<ProxyConfig> {
        let mut out = Vec::new();
        let (emby_enabled, emby_items) = self.emby_snapshot();
        if emby_enabled {
            for item in &emby_items {
                if let Some(cfg) = proxy_from_emby(item) {
                    out.push(cfg);
                }
            }
        }
        let (fnos_enabled, fnos) = self.fnos_snapshot();
        if fnos_enabled {
            if let Some(cfg) = proxy_from_fnos(&fnos) {
                out.push(cfg);
            }
        }
        out
    }

    async fn serve(
        &self,
        cfg: ProxyConfig,
        mut ready: Option<tokio::sync::oneshot::Sender<Result<(), String>>>,
    ) -> anyhow::Result<()> {
        let state = ProxyState {
            cfg: cfg.clone(),
            strm: self.strm.clone(),
            playback: self.playback.clone(),
            http: self.http.clone(),
            sources: Arc::new(RwLock::new(HashMap::new())),
            tokens: self.tokens.clone(),
            meta_cache: self.meta_cache.clone(),
            prefix: String::new(),
        };
        let app = Router::new().fallback(handle).with_state(state);
        let addr = format!("0.0.0.0:{}", cfg.port);
        let listener = match tokio::net::TcpListener::bind(&addr).await {
            Ok(listener) => {
                if let Some(tx) = ready.take() {
                    let _ = tx.send(Ok(()));
                }
                listener
            }
            Err(e) => {
                let message = format!("反代端口 {} 监听失败: {e}", cfg.port);
                if let Some(tx) = ready.take() {
                    let _ = tx.send(Err(message.clone()));
                }
                return Err(anyhow::anyhow!(message));
            }
        };
        tracing::info!(
            "{:?} {} 反代监听 http://{} -> {}",
            cfg.kind,
            cfg.name,
            addr,
            cfg.upstream
        );
        axum::serve(listener, app).await?;
        Ok(())
    }
}

fn normalize_client_keywords(value: &str) -> String {
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    for part in value.split([';', '；']) {
        let keyword = part.trim();
        if keyword.is_empty() {
            continue;
        }
        let key = keyword.to_lowercase();
        if seen.insert(key) {
            out.push(keyword.to_string());
        }
    }
    out.join(";")
}

fn normalize_emby_config(mut cfg: EmbyProxyConfig, index: usize) -> EmbyProxyConfig {
    if cfg.id.trim().is_empty() {
        cfg.id = format!("emby-{}", index + 1);
    } else {
        cfg.id = cfg.id.trim().to_string();
    }
    cfg.name = if cfg.name.trim().is_empty() {
        if index == 0 {
            "Emby".to_string()
        } else {
            format!("Emby {}", index + 1)
        }
    } else {
        cfg.name.trim().to_string()
    };
    cfg.emby_url = cfg.emby_url.trim().trim_end_matches('/').to_string();
    cfg.api_key = cfg.api_key.trim().to_string();
    cfg.auth_mode = if cfg.auth_mode.trim().eq_ignore_ascii_case("user") {
        "user".to_string()
    } else {
        "key".to_string()
    };
    cfg.username = cfg.username.trim().to_string();
    cfg.proxy_port = cfg.proxy_port.trim().to_string();
    cfg.direct_strm_clients = normalize_client_keywords(&cfg.direct_strm_clients);
    cfg
}

fn proxy_from_emby(cfg: &EmbyProxyConfig) -> Option<ProxyConfig> {
    let port: u16 = cfg.proxy_port.trim().parse().ok()?;
    let upstream = cfg.emby_url.trim().trim_end_matches('/').to_string();
    if port == 0 || upstream.is_empty() {
        return None;
    }
    Some(ProxyConfig {
        id: cfg.id.clone(),
        kind: ProxyKind::Emby,
        name: if cfg.name.trim().is_empty() {
            "Emby".into()
        } else {
            cfg.name.clone()
        },
        upstream,
        port,
        api_key: cfg.api_key.clone(),
        auth_mode: if cfg.auth_mode.trim().eq_ignore_ascii_case("user") {
            "user".to_string()
        } else {
            "key".to_string()
        },
        username: cfg.username.clone(),
        password: cfg.password.clone(),
        direct_clients: cfg.direct_strm_clients.clone(),
        path_maps: String::new(),
    })
}

fn proxy_from_fnos(cfg: &FnosProxyConfig) -> Option<ProxyConfig> {
    let port: u16 = cfg.proxy_port.trim().parse().ok()?;
    let upstream = cfg.fnos_url.trim().trim_end_matches('/').to_string();
    if port == 0 || upstream.is_empty() {
        return None;
    }
    Some(ProxyConfig {
        id: "fnos".into(),
        kind: ProxyKind::Fnos,
        name: if cfg.name.trim().is_empty() {
            "飞牛影视".into()
        } else {
            cfg.name.clone()
        },
        upstream,
        port,
        api_key: cfg.api_key.clone(),
        auth_mode: "key".to_string(),
        username: String::new(),
        password: String::new(),
        direct_clients: cfg.direct_strm_clients.clone(),
        path_maps: cfg.strm_path_maps.clone(),
    })
}

fn emby_client_authorization() -> &'static str {
    "MediaBrowser Client=\"Ark-push\", Device=\"Ark-push\", DeviceId=\"ark-push\", Version=\"1.0\""
}

fn pick_access_token(v: &Value) -> String {
    for key in ["AccessToken", "accessToken"] {
        if let Some(s) = v.get(key).and_then(Value::as_str) {
            if !s.trim().is_empty() {
                return s.trim().to_string();
            }
        }
    }
    if let Some(session) = v.get("SessionInfo") {
        for key in ["AccessToken", "accessToken"] {
            if let Some(s) = session.get(key).and_then(Value::as_str) {
                if !s.trim().is_empty() {
                    return s.trim().to_string();
                }
            }
        }
    }
    String::new()
}

/// 用户名密码登录换 AccessToken（同时兼容 Emby 的 /emby 前缀与 Jellyfin 根路径）。
/// 返回 (AccessToken, 命中的路径前缀)。
async fn emby_login_token(
    client: &reqwest::Client,
    upstream: &str,
    username: &str,
    password: &str,
) -> Result<(String, String), String> {
    let base = upstream.trim().trim_end_matches('/');
    if base.is_empty() {
        return Err("缺少 Emby/Jellyfin 地址".into());
    }
    let prefixes: &[&str] = if base.to_ascii_lowercase().ends_with("/emby") {
        &[""]
    } else {
        &["", "/emby"]
    };
    let mut last_err = String::new();
    for prefix in prefixes {
        let url = format!("{base}{prefix}/Users/AuthenticateByName");
        let resp = client
            .post(&url)
            .header("X-Emby-Authorization", emby_client_authorization())
            .json(&json!({"Username": username, "Pw": password}))
            .send()
            .await;
        let resp = match resp {
            Ok(resp) => resp,
            Err(e) => {
                last_err = format!("网络不可达: {e}");
                continue;
            }
        };
        let status = resp.status();
        let text = resp.text().await.unwrap_or_default();
        if !status.is_success() {
            last_err = format!(
                "HTTP {}: {}",
                status.as_u16(),
                text.chars().take(160).collect::<String>()
            );
            continue;
        }
        let value: Value = serde_json::from_str(&text).unwrap_or_else(|_| json!({}));
        let token = pick_access_token(&value);
        if token.is_empty() {
            last_err = "登录成功但没有返回 AccessToken".into();
            continue;
        }
        return Ok((token, prefix.to_string()));
    }
    Err(format!("登录失败: {last_err}"))
}

/// 反代请求使用的上游令牌：API Key 模式直接返回 Key；账号密码模式登录并缓存 AccessToken。
async fn proxy_auth_token(st: &ProxyState) -> Result<String, String> {
    if st.cfg.auth_mode != "user" {
        return Ok(st.cfg.api_key.clone());
    }
    let username = st.cfg.username.trim();
    let password = st.cfg.password.as_str();
    if username.is_empty() || password.is_empty() {
        return Err("Emby/Jellyfin 反代未配置用户名或密码".into());
    }
    let cache_key = format!("{}\n{}\n{}", st.cfg.upstream, username, password);
    {
        let cache = st.tokens.read();
        if let Some(entry) = cache.get(&cache_key) {
            if entry.at.elapsed() < Duration::from_secs(6 * 3600) {
                return Ok(entry.token.clone());
            }
        }
    }
    let (token, _) = emby_login_token(&st.http, &st.cfg.upstream, username, password).await?;
    st.tokens.write().insert(
        cache_key,
        CachedToken {
            token: token.clone(),
            at: Instant::now(),
        },
    );
    Ok(token)
}

async fn handle(State(st): State<ProxyState>, req: Request) -> Response {
    handle_inner(st, req, None).await
}

/// 主端口路径反代入口：`/emby-proxy/...`、`/fnos-proxy/...`。
/// 这样即使容器只暴露了主端口（未映射独立反代端口），
/// Lucky / 手机端也能通过主端口路径访问反代。
pub async fn handle_prefixed(st: ProxyState, req: Request, prefix: String) -> Response {
    handle_inner(st, req, Some(prefix)).await
}

async fn handle_inner(mut st: ProxyState, req: Request, prefix: Option<String>) -> Response {
    if let Some(p) = prefix {
        let p = p.trim().trim_end_matches('/').to_string();
        if !p.is_empty() && p.starts_with('/') {
            st.prefix = p;
        }
    }
    let raw_path = req.uri().path().to_string();
    let path = strip_route_prefix(&raw_path, &st.prefix);
    if is_websocket(req.headers()) {
        let query = req.uri().query().unwrap_or("").to_string();
        let headers = req.headers().clone();
        let (mut parts, _) = req.into_parts();
        return match WebSocketUpgrade::from_request_parts(&mut parts, &st).await {
            Ok(ws) => ws.on_upgrade(move |socket| ws_bridge(st, socket, path, query, headers)),
            Err(e) => err(StatusCode::BAD_REQUEST, e.to_string()),
        };
    }
    let query = req.uri().query().unwrap_or("").to_string();
    let method = req.method().clone();
    let headers = req.headers().clone();
    let body = axum::body::to_bytes(req.into_body(), 1024 * 1024)
        .await
        .unwrap_or_default();

    // 客户端（如 Emby 网页/插件）会高频轮询 /System/Info、/Sessions、
    // /System/ActivityLog/Entries 等状态接口；这些查询本身很重，直接透传会把
    // Emby 主进程 CPU 长期顶到十几%。这里按路径短缓存 GET 响应，播放/媒体请求
    // 仍原样透传，不影响实际使用。
    if method == Method::GET {
        if let Some(ttl) = metadata_cache_ttl(&path, &query) {
            let key = format!("{}|{}|{}|{}|{}", st.cfg.kind as u8, st.cfg.upstream, path, query, st.prefix);
            {
                let cache = st.meta_cache.read();
                if let Some(entry) = cache.get(&key) {
                    if entry.at.elapsed() < ttl {
                        return cached_response(entry.status, &entry.content_type, &entry.body);
                    }
                }
            }
            match upstream_response(&st, &method, &path, &query, &headers, body.clone()).await {
                Ok(resp) => {
                    let status = StatusCode::from_u16(resp.status().as_u16())
                        .unwrap_or(StatusCode::BAD_GATEWAY);
                    let content_type = resp
                        .headers()
                        .get(reqwest::header::CONTENT_TYPE)
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("")
                        .to_string();
                    let bytes = resp.bytes().await.unwrap_or_default();
                    if status.is_success() && bytes.len() <= 512 * 1024 {
                        st.meta_cache.write().insert(
                            key,
                            MetaCacheEntry {
                                status,
                                content_type: content_type.clone(),
                                body: bytes.clone(),
                                at: Instant::now(),
                            },
                        );
                    }
                    return cached_response(status, &content_type, &bytes);
                }
                Err(e) => return err(StatusCode::BAD_GATEWAY, e),
            }
        }
    }

    if is_playback_info(&path) {
        return handle_playback_info(&st, &method, &path, &query, &headers, body).await;
    }
    if method == Method::GET && is_base_html_player(&path) {
        return handle_base_html_player(&st, &method, &path, &query, &headers).await;
    }
    if is_video_stream(&path, &query) || is_item_file(&path) {
        return handle_stream(&st, &method, &path, &query, &headers).await;
    }
    proxy_upstream(&st, &method, &path, &query, &headers, body).await
}

fn strip_route_prefix(path: &str, prefix: &str) -> String {
    if prefix.is_empty() {
        return path.to_string();
    }
    match path.strip_prefix(prefix) {
        Some("") => "/".to_string(),
        Some(rest) if rest.starts_with('/') => rest.to_string(),
        _ => path.to_string(),
    }
}

fn url_prefix(st: &ProxyState, headers: &HeaderMap) -> String {
    if !st.prefix.is_empty() {
        return st.prefix.clone();
    }
    let raw = headers
        .get("x-forwarded-prefix")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .trim()
        .trim_end_matches('/');
    if raw.is_empty() {
        String::new()
    } else if raw.starts_with('/') {
        raw.to_string()
    } else {
        format!("/{raw}")
    }
}

fn is_websocket(headers: &HeaderMap) -> bool {
    headers
        .get(header::UPGRADE)
        .and_then(|v| v.to_str().ok())
        .map(|v| v.eq_ignore_ascii_case("websocket"))
        .unwrap_or(false)
}

async fn ws_bridge(
    st: ProxyState,
    socket: WebSocket,
    path: String,
    query: String,
    headers: HeaderMap,
) {
    let base = st.cfg.upstream.trim_end_matches('/');
    let ws_base = if base.starts_with("https://") {
        format!("wss://{}", base.trim_start_matches("https://"))
    } else {
        format!("ws://{}", base.trim_start_matches("http://"))
    };
    let mut url = format!("{ws_base}{path}");
    if !query.is_empty() {
        url.push('?');
        url.push_str(&query);
    }
    // 用 IntoClientRequest 生成合规的 WebSocket 升级请求（自动带 Sec-WebSocket-Key/Version）。
    // 手工构造 axum Request 会缺少这些握手头，导致 Emby 每次断开重连都报
    // "Missing, duplicated or incorrect header sec-websocket-key" 并疯狂重试。
    let mut request = match tokio_tungstenite::tungstenite::client::IntoClientRequest::into_client_request(url) {
        Ok(r) => r,
        Err(e) => {
            tracing::warn!("WebSocket 上游地址无效: {e}");
            return;
        }
    };
    for (key, value) in &headers {
        if matches!(
            key.as_str(),
            "host" | "connection" | "upgrade" | "sec-websocket-key" | "sec-websocket-version"
                | "sec-websocket-extensions" | "sec-websocket-protocol"
                | "x-emby-token" | "x-mediabrowser-token" | "authorization"
        ) {
            continue;
        }
        if let (Ok(name), Ok(val)) = (
            axum::http::header::HeaderName::from_bytes(key.as_str().as_bytes()),
            axum::http::HeaderValue::from_str(value.to_str().unwrap_or("")),
        ) {
            request.headers_mut().insert(name, val);
        }
    }
    let token = match proxy_auth_token(&st).await {
        Ok(token) => token,
        Err(e) => {
            tracing::warn!("Emby 反代鉴权失败: {e}");
            return;
        }
    };
    if !token.is_empty() {
        if let Ok(value) = axum::http::HeaderValue::from_str(token.trim()) {
            request.headers_mut().insert("X-MediaBrowser-Token", value);
            // Emby 4.8+ 不认 X-Emby-Token；Jellyfin 不一定认 X-MediaBrowser-Token，
            // 同时带 Authorization: MediaBrowser Token="..." 兼容两边。
            let auth = format!("MediaBrowser Token=\"{}\"", token.trim().replace('"', ""));
            if let Ok(value) = axum::http::HeaderValue::from_str(&auth) {
                request.headers_mut().insert("Authorization", value);
            }
        }
    }
    let upstream = match tokio_tungstenite::connect_async(request).await {
        Ok((socket, _)) => socket,
        Err(e) => {
            tracing::warn!("WebSocket 上游连接失败: {e}");
            return;
        }
    };
    let (mut client_tx, mut client_rx) = socket.split();
    let (mut up_tx, mut up_rx) = upstream.split();
    let client_to_up = async {
        while let Some(msg) = client_rx.next().await {
            let Ok(msg) = msg else { break };
            let Some(msg) = ws_to_upstream(msg) else { break };
            if up_tx.send(msg).await.is_err() {
                break;
            }
        }
        let _ = up_tx.close().await;
    };
    let up_to_client = async {
        while let Some(msg) = up_rx.next().await {
            let Ok(msg) = msg else { break };
            let Some(msg) = upstream_to_ws(msg) else { break };
            if client_tx.send(msg).await.is_err() {
                break;
            }
        }
        let _ = client_tx.close().await;
    };
    tokio::select! {
        _ = client_to_up => {}
        _ = up_to_client => {}
    }
}

fn ws_to_upstream(msg: WsMessage) -> Option<tokio_tungstenite::tungstenite::Message> {
    use tokio_tungstenite::tungstenite::Message as T;
    Some(match msg {
        WsMessage::Text(v) => T::Text(v.to_string().into()),
        WsMessage::Binary(v) => T::Binary(v.to_vec().into()),
        WsMessage::Ping(v) => T::Ping(v.to_vec().into()),
        WsMessage::Pong(v) => T::Pong(v.to_vec().into()),
        WsMessage::Close(frame) => T::Close(frame.map(|f| {
            tokio_tungstenite::tungstenite::protocol::CloseFrame {
                code: tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode::from(f.code),
                reason: f.reason.to_string().into(),
            }
        })),
    })
}

fn upstream_to_ws(msg: tokio_tungstenite::tungstenite::Message) -> Option<WsMessage> {
    use tokio_tungstenite::tungstenite::Message as T;
    Some(match msg {
        T::Text(v) => WsMessage::Text(v.to_string().into()),
        T::Binary(v) => WsMessage::Binary(v.to_vec().into()),
        T::Ping(v) => WsMessage::Ping(v.to_vec().into()),
        T::Pong(v) => WsMessage::Pong(v.to_vec().into()),
        T::Close(frame) => WsMessage::Close(frame.map(|f| CloseFrame {
            code: f.code.into(),
            reason: f.reason.to_string().into(),
        })),
        T::Frame(_) => return None,
    })
}

async fn handle_playback_info(
    st: &ProxyState,
    method: &Method,
    path: &str,
    query: &str,
    headers: &HeaderMap,
    body: Bytes,
) -> Response {
    let api_path = emby_api_path(st.cfg.kind, path);
    let upstream = match upstream_response(st, method, &api_path, query, headers, body).await {
        Ok(r) => r,
        Err(e) => return err(StatusCode::BAD_GATEWAY, e),
    };
    let status = upstream.status();
    let content_type = upstream
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_string();
    let bytes = upstream.bytes().await.unwrap_or_default();
    if !status.is_success() || !content_type.contains("json") {
        return raw_response(status, &content_type, bytes);
    }
    let mut payload: Value = match serde_json::from_slice(&bytes) {
        Ok(v) => v,
        Err(_) => return raw_response(status, &content_type, bytes),
    };
    let path_prefix = url_prefix(st, headers);
    let mut changed = false;
    let mut item_id = item_id_from_path(path).unwrap_or_default();
    if item_id.is_empty() {
        item_id = payload
            .get("ItemId")
            .or_else(|| payload.get("itemId"))
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
    }
    let auth_token = proxy_auth_token(st).await.unwrap_or_else(|e| {
        tracing::warn!("Emby 反代鉴权失败: {e}");
        String::new()
    });
    if let Some(sources) = payload.get_mut("MediaSources").and_then(Value::as_array_mut) {
        for source in sources {
            if normalize_media_streams(source) {
                changed = true;
            }
            let Some(obj) = source.as_object_mut() else { continue };
            let raw_path = obj
                .get("Path")
                .or_else(|| obj.get("path"))
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            // Emby 对 .strm 媒体源返回的 Path 可能是文件系统路径，也可能是 .strm 里的播放 URL；
            // LitePan 也是按 URL 识别，不能只认 .strm 后缀。
            if !looks_like_strm_source(&raw_path) {
                continue;
            }
            let url = read_strm_url(st, &raw_path).unwrap_or_default();
            if url.is_empty() {
                continue;
            }
            let id = obj
                .get("Id")
                .or_else(|| obj.get("ID"))
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            remember_source(st, &id, &item_id, &url);
            // 浏览器不能直接解码 MPEG-TS：不要强行改成直连 302，保留 Emby 原始
            // 转码/HLS 播放信息，让 Emby 自行转封装成浏览器可播放的 HLS。
            if is_ts_source_url(&url) {
                continue;
            }
            let direct_id = if item_id.is_empty() {
                strip_ms(&id).to_string()
            } else {
                item_id.clone()
            };
            obj.insert(
                "DirectStreamUrl".into(),
                Value::String(proxied_video_path(
                    query,
                    &direct_id,
                    &id,
                    &path_prefix,
                    &auth_token,
                )),
            );
            obj.insert("SupportsDirectStream".into(), Value::Bool(true));
            obj.insert("SupportsDirectPlay".into(), Value::Bool(true));
            obj.insert("SupportsTranscoding".into(), Value::Bool(false));
            obj.insert("Protocol".into(), Value::String("Http".into()));
            obj.insert("IsRemote".into(), Value::Bool(true));
            obj.remove("TranscodingUrl");
            obj.remove("TranscodingSubProtocol");
            obj.remove("TranscodingContainer");
            changed = true;
        }
    }
    if changed {
        let body = serde_json::to_vec(&payload)
            .map(Bytes::from)
            .unwrap_or(bytes);
        return raw_response(status, "application/json; charset=utf-8", body);
    }
    raw_response(status, &content_type, bytes)
}

fn is_base_html_player(path: &str) -> bool {
    path.to_ascii_lowercase()
        .ends_with("/web/modules/htmlvideoplayer/basehtmlplayer.js")
}

/// 与 LitePan 一致：去掉 Emby Web 播放器的 crossOrigin=anonymous，否则 302 到网盘直链后会被 CORS 卡住。
async fn handle_base_html_player(
    st: &ProxyState,
    method: &Method,
    path: &str,
    query: &str,
    headers: &HeaderMap,
) -> Response {
    let upstream = match upstream_response(st, method, path, query, headers, Bytes::new()).await {
        Ok(r) => r,
        Err(e) => return err(StatusCode::BAD_GATEWAY, e),
    };
    let status = upstream.status();
    let content_type = upstream
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_string();
    let bytes = upstream.bytes().await.unwrap_or_default();
    if !status.is_success() {
        return raw_response(status, &content_type, bytes);
    }
    let mut text = String::from_utf8_lossy(&bytes).to_string();
    let pattern = "mediaSource.IsRemote&&\"DirectPlay\"===playMethod?null:\"anonymous\"";
    if text.contains(pattern) {
        text = text.replace(pattern, "null");
    }
    let guard = ";try{(function(){var s=Element.prototype.setAttribute;Element.prototype.setAttribute=function(n,v){if(this&&this.tagName&&/^(VIDEO|AUDIO)$/i.test(this.tagName)&&String(n).toLowerCase()==='crossorigin')return;return s.call(this,n,v)};try{Object.defineProperty(HTMLMediaElement.prototype,'crossOrigin',{get:function(){return null},set:function(){return null},configurable:true})}catch(e){}})()}catch(e){};";
    if !text.contains("HTMLMediaElement.prototype,'crossOrigin'") {
        text.insert_str(0, guard);
    }
    Response::builder()
        .status(StatusCode::from_u16(status.as_u16()).unwrap_or(StatusCode::OK))
        .header(header::CONTENT_TYPE, "application/javascript; charset=utf-8")
        .header(header::CACHE_CONTROL, "no-store")
        .body(Body::from(text))
        .unwrap_or_else(|e| err(StatusCode::BAD_GATEWAY, e.to_string()))
}

async fn handle_stream(
    st: &ProxyState,
    method: &Method,
    path: &str,
    query: &str,
    headers: &HeaderMap,
) -> Response {
    if *method == Method::HEAD {
        return proxy_upstream(st, method, path, query, headers, Bytes::new()).await;
    }
    let q = query_map(query);
    let media_source_id = q.get("mediasourceid").or_else(|| q.get("MediaSourceId")).cloned();
    let item_id = item_id_from_path(path);
    let mut url = None;
    if let Some(id) = media_source_id.as_deref() {
        url = lookup_source(st, &format!("ms:{id}"))
            .or_else(|| lookup_source(st, &format!("ms:{}", strip_ms(id))));
    }
    if url.is_none() {
        url = item_id
            .as_deref()
            .and_then(|id| lookup_source(st, &format!("ms:{id}")));
    }
    if url.is_none() {
        if let Some(item_id) = item_id.as_deref() {
            url = fetch_item_strm_url(st, item_id).await;
        }
    }
    let Some(url) = url else {
        return proxy_upstream(st, method, path, query, headers, Bytes::new()).await;
    };
    // Emby 对 TS 等 STRM 源做 HLS 转码时会请求 master.m3u8；
    // 不要把播放列表请求重定向到原始 TS 文件，交给 Emby 上游正常返回 HLS。
    if is_hls_request_path(path) && !is_hls_source_url(&url) {
        return proxy_upstream(st, method, path, query, headers, Bytes::new()).await;
    }
    if matches_client_keywords(headers, &st.cfg.direct_clients) {
        return strm_descriptor(&url);
    }
    if let Some(final_url) = resolve_own_strm_url(st, &url, headers).await {
        return redirect(final_url);
    }
    redirect(url)
}

/// 与 LitePan 的 DirectSTRMClients 一致：客户端名称或 UA 命中关键字时，把 STRM 地址作为
/// 纯文本交给播放器自行读取，而不是由反代代取 302。
fn matches_client_keywords(headers: &HeaderMap, value: &str) -> bool {
    if value.trim().is_empty() {
        return false;
    }
    let client = request_client_name(headers);
    let ua = headers
        .get(header::USER_AGENT)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    let haystack = format!("{client}\n{ua}").to_lowercase();
    value
        .split([';', '；'])
        .map(str::trim)
        .filter(|part| !part.is_empty())
        .any(|part| haystack.contains(&part.to_lowercase()))
}

fn request_client_name(headers: &HeaderMap) -> String {
    for key in ["x-emby-authorization", "authorization"] {
        if let Some(value) = headers.get(key).and_then(|v| v.to_str().ok()) {
            for part in value.split(',') {
                let mut part = part.trim();
                if let Some(rest) = part.get(.."MediaBrowser ".len()) {
                    if rest.eq_ignore_ascii_case("MediaBrowser ") {
                        part = part["MediaBrowser ".len()..].trim();
                    }
                }
                if let Some(prefix) = part.get(.."Client=".len()) {
                    if prefix.eq_ignore_ascii_case("Client=") {
                        return part["Client=".len()..]
                            .trim_matches(|c| c == '"' || c == '\'' || c == ' ')
                            .to_string();
                    }
                }
            }
        }
    }
    headers
        .get("x-emby-client")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .trim()
        .to_string()
}

fn strm_descriptor(url: &str) -> Response {
    let body = format!("{}\n", url.trim());
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "text/plain; charset=utf-8")
        .header(header::CACHE_CONTROL, "no-store")
        .header(header::CONTENT_LENGTH, body.len().to_string())
        .body(Body::from(body))
        .unwrap_or_else(|e| err(StatusCode::BAD_GATEWAY, e.to_string()))
}

/// Parse and validate an Ark STRM play URL into (account_id, file_id).
fn own_strm_parts(st: &ProxyState, url: &str) -> Option<(i64, String)> {
    let parsed = url::Url::parse(url).ok()?;
    let rest = parsed.path().strip_prefix("/api/strm/play/")?;
    let (account, file_key) = rest.split_once('/')?;
    let account_id = account.parse::<i64>().ok()?;
    let query = query_map(parsed.query().unwrap_or(""));
    let token = query
        .get("t")
        .or_else(|| query.get("token"))
        .or_else(|| query.get("key"))?;
    if !st.strm.validate_key(token) {
        return None;
    }
    let file_name = query
        .get("n")
        .or_else(|| query.get("name"))
        .map(String::as_str)
        .unwrap_or("");
    if !st.strm.validate_play_signature_from_encoded(
        account_id,
        file_key,
        file_name,
        token,
        query.get("sig").map(String::as_str),
    ) {
        return None;
    }
    let file_id = crate::playback::decode_file_key(file_key);
    if file_id.is_empty() {
        return None;
    }
    Some((account_id, file_id))
}

async fn resolve_own_strm_url(
    st: &ProxyState,
    url: &str,
    headers: &HeaderMap,
) -> Option<String> {
    if st.playback.mode() != "redirect" {
        return None;
    }
    let (account_id, file_id) = own_strm_parts(st, url)?;
    let ua = headers
        .get(header::USER_AGENT)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    st.playback
        .resolve_redirect_url(account_id, &file_id, ua)
        .await
        .ok()
}

fn collect_item_strm_candidates(payload: &Value, out: &mut Vec<String>) {
    if let Some(obj) = payload.get("Item").filter(|v| v.is_object()) {
        collect_item_strm_candidates(obj, out);
    }
    for key in ["Path", "path"] {
        if let Some(raw) = payload.get(key).and_then(Value::as_str) {
            if !raw.trim().is_empty() {
                out.push(raw.trim().to_string());
            }
        }
    }
    for list_key in ["MediaSources", "mediaSources"] {
        if let Some(sources) = payload.get(list_key).and_then(Value::as_array) {
            for source in sources {
                for key in ["Path", "path", "DirectStreamUrl"] {
                    if let Some(raw) = source.get(key).and_then(Value::as_str) {
                        if !raw.trim().is_empty() {
                            out.push(raw.trim().to_string());
                        }
                    }
                }
            }
        }
    }
}

async fn fetch_item_strm_url(st: &ProxyState, item_id: &str) -> Option<String> {
    let headers = HeaderMap::new();
    let encoded_id = urlencoding::encode(item_id);
    let queries = [
        (emby_api_path(st.cfg.kind, &format!("/Items/{item_id}")), String::new()),
        (
            emby_api_path(st.cfg.kind, "/Items"),
            format!("Ids={encoded_id}&Limit=1&Recursive=true&Fields=Path,MediaSources"),
        ),
    ];
    for (path, query) in queries {
        let Ok(resp) = upstream_response(st, &Method::GET, &path, &query, &headers, Bytes::new()).await
        else {
            continue;
        };
        if !resp.status().is_success() {
            continue;
        }
        let Ok(bytes) = resp.bytes().await else { continue };
        let Ok(payload) = serde_json::from_slice::<Value>(&bytes) else { continue };
        let mut raws = Vec::new();
        collect_item_strm_candidates(&payload, &mut raws);
        for raw in raws {
            if !looks_like_strm_source(&raw) {
                continue;
            }
            if let Some(url) = read_strm_url(st, &raw) {
                remember_source(st, "", item_id, &url);
                return Some(url);
            }
        }
    }
    None
}

fn lookup_source(st: &ProxyState, key: &str) -> Option<String> {
    let map = st.sources.read();
    let entry = map.get(key)?;
    if entry.at.elapsed() > Duration::from_secs(3600) {
        return None;
    }
    Some(entry.url.clone())
}

fn remember_source(st: &ProxyState, media_source_id: &str, item_id: &str, url: &str) {
    if url.trim().is_empty() {
        return;
    }
    let mut map = st.sources.write();
    if map.len() > 512 {
        map.retain(|_, entry| entry.at.elapsed() <= Duration::from_secs(3600));
    }
    let entry = SourceEntry {
        url: url.to_string(),
        at: Instant::now(),
    };
    if !media_source_id.trim().is_empty() {
        let raw = media_source_id.trim();
        map.insert(format!("ms:{raw}"), entry.clone());
        let stripped = strip_ms(raw);
        if !stripped.is_empty() && stripped != raw {
            map.insert(format!("ms:{stripped}"), entry.clone());
        }
    }
    if !item_id.trim().is_empty() {
        map.insert(format!("ms:{}", item_id.trim()), entry);
    }
}

fn normalize_strm_play_url(st: &ProxyState, raw: &str) -> String {
    let url = st
        .strm
        .rewrite_play_url(raw, &st.strm.token(), &st.strm.base_url())
        .map(|value| value.trim().to_string())
        .unwrap_or_else(|| raw.to_string());
    if url.starts_with("http")
        && url.contains("/api/strm/play/")
        && !url.contains('?')
    {
        url.replacen("&t=", "?t=", 1)
    } else {
        url
    }
}

fn read_strm_url(st: &ProxyState, raw: &str) -> Option<String> {
    let raw = raw.trim();
    if raw.is_empty() {
        return None;
    }
    if raw.starts_with("http://") || raw.starts_with("https://") {
        // Emby 对 STRM 媒体源可能把 .strm 内容里的播放地址直接放在 Path 里；
        // 旧 LitePan 路径式地址也要重写成 Ark 自己的播放地址。
        if raw.contains("/api/strm/play/") {
            return Some(normalize_strm_play_url(st, raw));
        }
        return Some(raw.to_string());
    }
    if !raw.to_ascii_lowercase().ends_with(".strm") {
        return None;
    }
    for candidate in strm_path_candidates(st, raw) {
        if !candidate.exists() {
            continue;
        }
        if let Ok(text) = std::fs::read_to_string(&candidate) {
            for line in text.lines() {
                let line = line.trim();
                if line.starts_with("http://") || line.starts_with("https://") {
                    let url = normalize_strm_play_url(st, line);
                    if url.starts_with("http://") || url.starts_with("https://") {
                        return Some(url);
                    }
                }
            }
        }
    }
    None
}

fn strm_path_candidates(st: &ProxyState, raw: &str) -> Vec<PathBuf> {
    let mut out: Vec<PathBuf> = Vec::new();
    out.push(PathBuf::from(raw));
    for line in st.cfg.path_maps.lines() {
        let Some((from, to)) = line.split_once('=') else { continue };
        let from = from.trim();
        let to = to.trim();
        if !from.is_empty() && raw.starts_with(from) {
            out.push(PathBuf::from(format!("{}{}", to.trim_end_matches('/'), &raw[from.len()..])));
        }
    }
    for line in self_path_maps_fallback(st).lines() {
        let Some((from, to)) = line.split_once('=') else { continue };
        let from = from.trim();
        let to = to.trim();
        if !from.is_empty() && raw.starts_with(from) {
            out.push(PathBuf::from(format!("{}{}", to.trim_end_matches('/'), &raw[from.len()..])));
        }
    }
    let root = st.strm.local_root();
    if let Some(rest) = raw.strip_prefix(root) {
        out.push(Path::new(root).join(rest.trim_start_matches('/')));
    }
    let name = Path::new(raw).file_name().and_then(|s| s.to_str()).unwrap_or("");
    if !name.is_empty() {
        out.push(PathBuf::from(name));
    }
    for marker in ["/mnt/strm/litepan", "/strm/litepan", "/mnt/strm", "/strm"] {
        if let Some(rest) = raw.strip_prefix(marker) {
            let candidate = Path::new(root).join(rest.trim_start_matches('/'));
            if !out.contains(&candidate) {
                out.push(candidate);
            }
        }
    }
    out
}

fn self_path_maps_fallback(st: &ProxyState) -> String {
    if st.cfg.path_maps.trim().is_empty() {
        format!("/mnt/strm/litepan={}", st.strm.local_root())
    } else {
        String::new()
    }
}

async fn proxy_upstream(
    st: &ProxyState,
    method: &Method,
    path: &str,
    query: &str,
    headers: &HeaderMap,
    body: Bytes,
) -> Response {
    match upstream_response(st, method, path, query, headers, body).await {
        Ok(resp) => {
            let status = StatusCode::from_u16(resp.status().as_u16()).unwrap_or(StatusCode::BAD_GATEWAY);
            let mut builder = Response::builder().status(status);
            for (key, value) in resp.headers() {
                if matches!(
                    key.as_str(),
                    "connection" | "content-length" | "transfer-encoding" | "content-encoding"
                ) {
                    continue;
                }
                let Ok(value) = reqwest::header::HeaderValue::from_bytes(value.as_bytes()) else {
                    continue;
                };
                builder = builder.header(key.as_str(), value);
            }
            if method == Method::HEAD {
                return builder
                    .body(Body::empty())
                    .unwrap_or_else(|e| err(StatusCode::BAD_GATEWAY, e.to_string()));
            }
            let stream = resp
                .bytes_stream()
                .map(|r| r.map_err(|e| std::io::Error::other(e.to_string())));
            builder
                .body(Body::from_stream(stream))
                .unwrap_or_else(|e| err(StatusCode::BAD_GATEWAY, e.to_string()))
        }
        Err(e) => err(StatusCode::BAD_GATEWAY, e),
    }
}

async fn upstream_response(
    st: &ProxyState,
    method: &Method,
    path: &str,
    query: &str,
    headers: &HeaderMap,
    body: Bytes,
) -> Result<reqwest::Response, String> {
    let mut api_path = emby_api_path(st.cfg.kind, path);
    if st.cfg.upstream.to_ascii_lowercase().ends_with("/emby")
        && api_path.to_ascii_lowercase().starts_with("/emby/")
    {
        api_path = api_path["/emby".len()..].to_string();
    }
    let mut url = format!("{}{}", st.cfg.upstream, api_path);
    if !query.is_empty() {
        url.push('?');
        url.push_str(query);
    }
    let method = reqwest::Method::from_bytes(method.as_str().as_bytes())
        .map_err(|e| format!("无效请求方法: {e}"))?;
    let token = proxy_auth_token(st).await?;
    let mut req = st.http.request(method, &url);
    for (key, value) in headers {
        let Ok(value) = reqwest::header::HeaderValue::from_bytes(value.as_bytes()) else {
            continue;
        };
        // Emby 4.8+ 不再识别 X-Emby-Token（带这个头会直接 401）；丢弃客户端旧/新 token 头，
        // 统一注入 X-MediaBrowser-Token，并同时带 Authorization: MediaBrowser Token="..." 兼容 Jellyfin。
        let key_name = key.as_str().to_ascii_lowercase();
        if matches!(
            key_name.as_str(),
            "host" | "content-length" | "connection" | "transfer-encoding"
            | "x-forwarded-for" | "x-forwarded-proto" | "x-forwarded-host" | "forwarded"
            | "x-emby-token" | "x-mediabrowser-token" | "authorization"
        ) {
            continue;
        }
        req = req.header(key.as_str(), value);
    }
    if !token.is_empty() {
        req = req.header("X-MediaBrowser-Token", token.trim());
        let auth = format!("MediaBrowser Token=\"{}\"", token.trim().replace('"', ""));
        req = req.header(reqwest::header::AUTHORIZATION, auth);
    }
    if !body.is_empty() {
        req = req.body(body);
    }
    req.send()
        .await
        .map_err(|e| format!("上游请求失败: {e}"))
}

fn is_playback_info(path: &str) -> bool {
    let p = path.to_ascii_lowercase();
    p.contains("/items/") && p.ends_with("/playbackinfo")
}

fn is_video_stream(path: &str, query: &str) -> bool {
    let p = path.to_ascii_lowercase();
    for skip in ["/images/", "/additionalparts", "/specialfeatures", "/subtitles"] {
        if p.contains(skip) {
            return false;
        }
    }
    if p.contains("/stream.") || p.contains("/original.") || p.contains("/master.m3u8") {
        return true;
    }
    if (p.contains("/stream") || p.ends_with("/original"))
        && (p.contains("/videos/") || query.to_ascii_lowercase().contains("mediasourceid="))
    {
        return true;
    }
    false
}

fn is_item_file(path: &str) -> bool {
    let p = path.to_ascii_lowercase();
    p.contains("/items/") && (p.ends_with("/download") || p.ends_with("/file"))
}

fn item_id_from_path(path: &str) -> Option<String> {
    let parts: Vec<&str> = path.trim_matches('/').split('/').collect();
    for (i, part) in parts.iter().enumerate() {
        if part.eq_ignore_ascii_case("items") || part.eq_ignore_ascii_case("videos") {
            if let Some(id) = parts.get(i + 1) {
                if !id.is_empty() {
                    return Some((*id).to_string());
                }
            }
        }
    }
    None
}

fn query_map(query: &str) -> HashMap<String, String> {
    let mut out = HashMap::new();
    for (k, v) in url::form_urlencoded::parse(query.as_bytes()) {
        out.insert(k.to_lowercase(), v.to_string());
    }
    out
}

fn strip_ms(id: &str) -> &str {
    id.trim()
        .strip_prefix("mediasource_")
        .or_else(|| id.trim().strip_prefix("MediaSource_"))
        .unwrap_or(id.trim())
}

fn is_strm_path(raw: &str) -> bool {
    raw.trim().to_ascii_lowercase().ends_with(".strm")
}

fn is_strm_play_url(raw: &str) -> bool {
    let raw = raw.trim();
    (raw.starts_with("http://") || raw.starts_with("https://"))
        && (raw.contains("/api/strm/play/")
            || raw.contains("/api/strm/path/")
            || raw.contains("/api/play/stream"))
}

fn looks_like_strm_source(raw: &str) -> bool {
    is_strm_path(raw) || is_strm_play_url(raw)
}

fn media_name_looks_like(name: &str, exts: &[&str]) -> bool {
    let clean = name
        .trim()
        .split(['?', '#'])
        .next()
        .unwrap_or("")
        .to_ascii_lowercase();
    exts.iter().any(|ext| clean.ends_with(ext))
}

fn parse_media_url(url: &str) -> Option<url::Url> {
    url::Url::parse(url).ok().or_else(|| {
        let raw = url.trim();
        if raw.starts_with('/') {
            url::Url::parse(&format!("http://local{raw}")).ok()
        } else {
            None
        }
    })
}

fn url_source_names(url: &str) -> Vec<String> {
    let mut names: Vec<String> = Vec::new();
    if let Some(parsed) = parse_media_url(url) {
        if let Some(last) = parsed.path_segments().and_then(|segments| segments.last()) {
            names.push(last.to_string());
        }
        for (key, value) in parsed.query_pairs() {
            let key = key.to_ascii_lowercase();
            if matches!(key.as_str(), "n" | "name" | "file_name" | "path") {
                names.push(value.into_owned());
            }
        }
    }
    names
}

/// 判断 STRM 指向的源媒体是否为 MPEG-TS（浏览器无法直接解码，需要 Emby 转封装/HLS）。
fn is_ts_source_url(url: &str) -> bool {
    const TS_EXTS: &[&str] = &[".ts", ".m2ts", ".mts"];
    let names = url_source_names(url);
    names.iter().any(|name| media_name_looks_like(name, TS_EXTS))
        || (names.is_empty() && media_name_looks_like(url, TS_EXTS))
}

fn is_hls_source_url(url: &str) -> bool {
    const HLS_EXTS: &[&str] = &[".m3u8", ".m3u"];
    let names = url_source_names(url);
    names.iter().any(|name| media_name_looks_like(name, HLS_EXTS))
        || (names.is_empty() && media_name_looks_like(url, HLS_EXTS))
}

fn is_hls_request_path(path: &str) -> bool {
    let p = path.to_ascii_lowercase();
    p.contains("/master.m3u8") || p.ends_with(".m3u8") || p.contains("/hls")
}

fn emby_api_path(kind: ProxyKind, path: &str) -> String {
    if matches!(kind, ProxyKind::Fnos) {
        let trimmed = path.trim_start_matches('/');
        if !trimmed.to_ascii_lowercase().starts_with("emby/") {
            return format!("/emby/{trimmed}");
        }
    }
    path.to_string()
}

fn proxied_video_path(
    query: &str,
    item_id: &str,
    media_source_id: &str,
    prefix: &str,
    api_key: &str,
) -> String {
    let mut pairs: Vec<(String, String)> = url::form_urlencoded::parse(query.as_bytes())
        .filter(|(key, _)| {
            !key.eq_ignore_ascii_case("MediaSourceId") && !key.eq_ignore_ascii_case("Static")
        })
        .map(|(key, value)| (key.into_owned(), value.into_owned()))
        .collect();
    pairs.push(("MediaSourceId".into(), media_source_id.to_string()));
    pairs.push(("static".into(), "true".into()));
    // 与 LitePan 一致：把 API Key 也带进 DirectStreamUrl，避免部分客户端播放请求缺少鉴权参数。
    if !api_key.trim().is_empty() {
        if !pairs.iter().any(|(k, _)| k.eq_ignore_ascii_case("api_key")) {
            pairs.push(("api_key".into(), api_key.trim().to_string()));
        }
        if !pairs.iter().any(|(k, _)| k.eq_ignore_ascii_case("ApiKey")) {
            pairs.push(("ApiKey".into(), api_key.trim().to_string()));
        }
    }
    let qs = url::form_urlencoded::Serializer::new(String::new())
        .extend_pairs(pairs.iter().map(|(key, value)| (key.as_str(), value.as_str())))
        .finish();
    let id = if item_id.trim().is_empty() {
        strip_ms(media_source_id)
    } else {
        item_id.trim()
    };
    let path = format!("/Videos/{id}/stream?{qs}");
    if prefix.is_empty() {
        path
    } else {
        format!("{}{}", prefix.trim_end_matches('/'), path)
    }
}

fn normalize_media_streams(source: &mut Value) -> bool {
    let Some(streams) = source.get_mut("MediaStreams").and_then(Value::as_array_mut) else {
        return false;
    };
    let mut changed = false;
    for stream in streams {
        let Some(obj) = stream.as_object_mut() else {
            continue;
        };
        for field in ["Type", "Language", "DisplayLanguage", "Title", "DisplayTitle"] {
            if obj.get(field).map(Value::is_null).unwrap_or(true) {
                obj.insert(field.to_string(), Value::String(String::new()));
                changed = true;
            }
        }
    }
    changed
}

fn redirect(url: String) -> Response {
    match header::HeaderValue::from_str(&url) {
        Ok(location) => Response::builder()
            .status(StatusCode::FOUND)
            .header(header::LOCATION, location)
            .header(header::CACHE_CONTROL, "no-store")
            .body(Body::empty())
            .unwrap_or_else(|e| err(StatusCode::BAD_GATEWAY, e.to_string())),
        Err(e) => err(StatusCode::BAD_GATEWAY, e.to_string()),
    }
}

fn raw_response(status: reqwest::StatusCode, content_type: &str, body: Bytes) -> Response {
    let status = StatusCode::from_u16(status.as_u16()).unwrap_or(StatusCode::BAD_GATEWAY);
    let mut builder = Response::builder().status(status);
    if !content_type.is_empty() {
        builder = builder.header(header::CONTENT_TYPE, content_type);
    }
    builder
        .body(Body::from(body))
        .unwrap_or_else(|e| err(StatusCode::BAD_GATEWAY, e.to_string()))
}

fn err(status: StatusCode, message: impl Into<String>) -> Response {
    (
        status,
        [(header::CONTENT_TYPE, "application/json; charset=utf-8")],
        axum::Json(serde_json::json!({"ok": false, "error": message.into()})),
    )
        .into_response()
}

fn control_client() -> reqwest::Client {
    reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .connect_timeout(Duration::from_secs(8))
        .timeout(Duration::from_secs(15))
        .build()
        .unwrap_or_else(|_| reqwest::Client::new())
}

fn media_server_url(base: &str, path: &str, api_key: &str) -> String {
    let base = base.trim().trim_end_matches('/');
    if api_key.trim().is_empty() {
        return format!("{base}{path}");
    }
    let sep = if path.contains('?') { '&' } else { '?' };
    let encoded = urlencoding::encode(api_key.trim());
    format!("{base}{path}{sep}ApiKey={encoded}&api_key={encoded}")
}

fn apply_media_auth(
    req: reqwest::RequestBuilder,
    api_key: &str,
) -> reqwest::RequestBuilder {
    let mut req = req;
    let raw = format!("MediaBrowser Token=\"{}\"", api_key.trim().replace('"', ""));
    if let Ok(value) = reqwest::header::HeaderValue::from_str(&raw) {
        req = req.header(reqwest::header::AUTHORIZATION, value);
    }
    if let Ok(value) = reqwest::header::HeaderValue::from_str(api_key.trim()) {
        req = req.header("X-MediaBrowser-Token", value);
    }
    req
}

async fn resolve_media_auth(
    url: &str,
    auth_mode: &str,
    api_key: &str,
    username: &str,
    password: &str,
) -> Result<(String, String), String> {
    if url.trim().is_empty() {
        return Err("请先填写 Emby/Jellyfin 地址".into());
    }
    let base = url.trim().trim_end_matches('/').to_string();
    if auth_mode.trim().eq_ignore_ascii_case("user") {
        if username.trim().is_empty() || password.is_empty() {
            return Err("请填写 Emby/Jellyfin 用户名和密码".into());
        }
        let (token, prefix) =
            emby_login_token(&control_client(), &base, username.trim(), password).await?;
        let full_base = if prefix.is_empty() {
            base
        } else {
            format!("{base}{prefix}")
        };
        return Ok((full_base, token));
    }
    if api_key.trim().is_empty() {
        return Err("请先填写 Emby/Jellyfin API Key".into());
    }
    Ok((base, api_key.trim().to_string()))
}

pub async fn test_emby_connection_auth(
    url: &str,
    auth_mode: &str,
    api_key: &str,
    username: &str,
    password: &str,
) -> Result<(), String> {
    let (base, token) = resolve_media_auth(url, auth_mode, api_key, username, password).await?;
    let target = media_server_url(&base, "/System/Info", &token);
    let client = control_client();
    let resp = apply_media_auth(client.get(&target), &token)
        .send()
        .await
        .map_err(|e| format!("连接 Emby/Jellyfin 失败: {e}"))?;
    let status = resp.status();
    if status.is_success() || status.is_redirection() {
        Ok(())
    } else {
        Err(format!("Emby/Jellyfin 返回 HTTP {}", status.as_u16()))
    }
}

pub async fn test_emby_connection(url: &str, api_key: &str) -> Result<(), String> {
    test_emby_connection_auth(url, "key", api_key, "", "").await
}

pub async fn test_fnos_connection(url: &str) -> Result<(), String> {
    if url.trim().is_empty() {
        return Err("请先填写飞牛影视地址".into());
    }
    let base = url.trim().trim_end_matches('/');
    let client = control_client();
    let mut last_error = String::new();
    for path in ["/System/Info/Public", "/System/Info", "/"] {
        match client.get(format!("{base}{path}")).send().await {
            Ok(resp) if resp.status().as_u16() < 500 => return Ok(()),
            Ok(resp) => last_error = format!("HTTP {}", resp.status().as_u16()),
            Err(e) => last_error = e.to_string(),
        }
    }
    Err(format!("连接飞牛影视失败: {last_error}"))
}

pub async fn refresh_emby_library_auth(
    url: &str,
    auth_mode: &str,
    api_key: &str,
    username: &str,
    password: &str,
) -> Result<Value, String> {
    let (base, token) = resolve_media_auth(url, auth_mode, api_key, username, password).await?;
    let base = base.as_str();
    let api_key = token.as_str();
    let client = control_client();

    let tasks_url = media_server_url(base, "/ScheduledTasks", api_key);
    if let Ok(resp) = apply_media_auth(client.get(&tasks_url), api_key)
        .send()
        .await
    {
        if resp.status().is_success() {
            if let Ok(payload) = resp.json::<Value>().await {
                let tasks = payload
                    .as_array()
                    .cloned()
                    .or_else(|| payload.get("Items").and_then(Value::as_array).cloned())
                    .unwrap_or_default();
                for task in tasks {
                    let name = task
                        .get("Name")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_lowercase();
                    let key = task
                        .get("Key")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_lowercase();
                    let id = task
                        .get("Id")
                        .or_else(|| task.get("ID"))
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .trim();
                    if id.is_empty()
                        || !(name.contains("扫描媒体库")
                            || name.contains("refresh library")
                            || name.contains("scan media library")
                            || key == "refreshlibrary")
                    {
                        continue;
                    }
                    let target = media_server_url(
                        base,
                        &format!("/ScheduledTasks/Running/{id}"),
                        api_key,
                    );
                    if let Ok(started) = apply_media_auth(client.post(&target), api_key)
                        .send()
                        .await
                    {
                        if started.status().is_success() || started.status().is_redirection() {
                            return Ok(json!({
                                "ok": true,
                                "mode": "scheduled_task",
                                "task_id": id,
                            }));
                        }
                    }
                }
            }
        }
    }

    let target = media_server_url(base, "/Library/Refresh", api_key);
    let resp = apply_media_auth(client.post(&target), api_key)
        .send()
        .await
        .map_err(|e| format!("Emby/Jellyfin 扫库请求失败: {e}"))?;
    let status = resp.status();
    if status.is_success() || status.is_redirection() {
        Ok(json!({"ok": true, "mode": "global"}))
    } else {
        Err(format!("Emby/Jellyfin 扫库失败 HTTP {}", status.as_u16()))
    }
}

pub async fn refresh_emby_library(url: &str, api_key: &str) -> Result<Value, String> {
    refresh_emby_library_auth(url, "key", api_key, "", "").await
}

fn env_str(key: &str) -> Option<String> {
    std::env::var(key)
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

fn env_u16(key: &str) -> Option<u16> {
    env_str(key).and_then(|s| s.parse().ok())
}

fn non_empty(s: String) -> Option<String> {
    if s.trim().is_empty() {
        None
    } else {
        Some(s)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::HeaderValue;

    #[test]
    fn matches_direct_client_by_user_agent_and_authorization() {
        let mut headers = HeaderMap::new();
        headers.insert(header::USER_AGENT, HeaderValue::from_static("Infuse/7.0"));
        assert!(matches_client_keywords(&headers, "Infuse;VidHub"));
        assert!(!matches_client_keywords(&headers, "Yamby"));

        let mut emby_headers = HeaderMap::new();
        emby_headers.insert(
            "x-emby-authorization",
            HeaderValue::from_str("MediaBrowser Client=\"VidHub\", Device=\"Mac\"").unwrap(),
        );
        assert_eq!(request_client_name(&emby_headers), "VidHub");
        assert!(matches_client_keywords(&emby_headers, "VidHub"));
    }

    #[test]
    fn emby_user_auth_config_roundtrip() {
        let cfg = EmbyProxyConfig {
            id: "c1".into(),
            name: "家庭 Emby".into(),
            emby_url: "http://127.0.0.1:8096/".into(),
            api_key: "".into(),
            auth_mode: "user".into(),
            username: " alice ".into(),
            password: "secret".into(),
            proxy_port: "18095".into(),
            direct_strm_clients: "".into(),
        };
        let normalized = normalize_emby_config(cfg, 0);
        assert_eq!(normalized.auth_mode, "user");
        assert_eq!(normalized.username, "alice");
        assert_eq!(normalized.password, "secret");
        let proxy = proxy_from_emby(&normalized).expect("proxy config");
        assert_eq!(proxy.auth_mode, "user");
        assert_eq!(proxy.username, "alice");
        assert_eq!(proxy.password, "secret");
        let json = serde_json::to_value(&normalized).unwrap();
        assert_eq!(json["auth_mode"], "user");
        assert_eq!(json["username"], "alice");
        let parsed: EmbyProxyConfig = serde_json::from_value(json!({
            "id": "c2", "emby_url": "http://x", "api_key": "k"
        }))
        .unwrap();
        assert_eq!(parsed.auth_mode, "");
        assert_eq!(normalize_emby_config(parsed, 1).auth_mode, "key");
    }

    #[test]
    fn request_client_name_handles_non_ascii_headers() {
        let mut headers = HeaderMap::new();
        headers.insert(
            header::AUTHORIZATION,
            HeaderValue::from_bytes("媒体客户端".as_bytes()).unwrap(),
        );
        assert_eq!(request_client_name(&headers), "");
        assert!(!matches_client_keywords(&headers, "Infuse"));
    }
    #[test]
    fn detects_ts_strm_sources_and_hls_requests() {
        assert!(is_ts_source_url(
            "https://ark.example/api/strm/play/1/abc?t=tok&n=%E6%B5%8B%E8%AF%95%E8%A7%86%E9%A2%91.ts"
        ));
        assert!(is_ts_source_url("https://cdn.example/video.m2ts?sign=1"));
        assert!(is_ts_source_url("https://cdn.example/video.mts"));
        assert!(is_ts_source_url(
            "/api/strm/play/1/abc?t=tok&n=video.ts"
        ));
        assert!(!is_ts_source_url(
            "https://ark.example/api/strm/play/1/abc?t=tok&n=movie.mp4"
        ));
        assert!(!is_ts_source_url(
            "https://ark.example/api/strm/play/1/abc?t=tok&n=movie.mkv"
        ));
        assert!(is_hls_request_path("/videos/123/master.m3u8"));
        assert!(is_hls_request_path("/videos/123/hls1/main/0.ts"));
        assert!(!is_hls_request_path("/videos/123/stream"));
        assert!(is_hls_source_url("https://cdn.example/live/index.m3u8?token=1"));
        assert!(!is_hls_source_url(
            "https://ark.example/api/strm/play/1/abc?t=tok&n=video.ts"
        ));
    }

}
