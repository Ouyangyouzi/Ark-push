use crate::actors::{is_actor_name, ActorService};
use crate::auth::{allowed_without_auth, api_key_from_headers, token_from_headers, AuthStore};
use crate::backup;
use crate::config::{iso_now, now_secs, Config};
use crate::netcache::NetCache;
use crate::indexer;
use crate::jobs::JobStore;
use crate::litepan::{name_from_url, provider_from_caps, LitePanClient, LitePanPool};
use crate::match_cache::{
    load_policy as load_cache_policy, norm_pool_root, now_ts as cache_now_ts, pool_key,
    CachePolicy, CacheRecord, CacheTarget, PoolFolder, PoolSnapshot, KIND_CLOUD_ACTOR,
    KIND_CLOUD_CODE, KIND_M3U8_FOLDER, M3U8_POLICY_SETTING, CLOUD_POLICY_SETTING,
    OWNER_CLOUD, OWNER_M3U8,
};
use crate::media_proxy::{EmbyProxyConfig, FnosProxyConfig, ProxyKind};
use crate::organize::{options_from, organize_dir, organize_summary, OrganizeBackend};
use crate::pending::PendingStore;
use crate::upload_records::{NewUploadRecord, UploadRecordStore};
use crate::indexer::detect_code;
use crate::search::{doc_id, match_keyword, normalize_key};
use crate::search_fts::SearchStore;
use crate::state::StateStore;
use crate::util::{
    actor_from_path, atomic_write, content_type_for, ext_lower, fold_actor_variants, html_escape,
    json_bool, json_i64, json_str, nfkc, norm_actor_name, read_json, safe_join, sha1_hex, stem,
    write_json,
};
use axum::body::{Body, Bytes};
use axum::extract::{DefaultBodyLimit, Multipart, Path, Query, Request, State};
use axum::http::header::{self, HeaderMap, HeaderValue};
use axum::http::{Method, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{any, delete, get, post, put};
use axum::{Json, Router};
use base64::Engine as _;
use futures::{stream, StreamExt};
use serde_json::{json, Map, Value};
use std::collections::{HashMap, HashSet};
use std::io::SeekFrom;
use tokio::io::AsyncWriteExt;
use std::path::{Path as FsPath, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncSeekExt};
use tokio_util::io::ReaderStream;
use tower_http::cors::{Any, CorsLayer};

mod local_search_impl;

/// 目录列表内存缓存：搜索校验/补搜时同一目录只请求 LitePan 一次。
#[derive(Default)]
pub struct DirCache {
    inner: parking_lot::RwLock<HashMap<(i64, String), DirCacheEntry>>,
}

struct DirCacheEntry {
    names: Arc<HashSet<String>>,
    rows: Arc<Vec<Value>>,
    at: Instant,
}

impl DirCache {
    const TTL_SECS: u64 = 600;
    const MAX_ENTRIES: usize = 512;

    pub fn get(
        &self,
        account_id: i64,
        parent: &str,
    ) -> Option<(Arc<HashSet<String>>, Arc<Vec<Value>>)> {
        let map = self.inner.read();
        let e = map.get(&(account_id, parent.to_string()))?;
        if e.at.elapsed().as_secs() <= Self::TTL_SECS {
            Some((e.names.clone(), e.rows.clone()))
        } else {
            None
        }
    }

    pub fn put(
        &self,
        account_id: i64,
        parent: &str,
        names: Arc<HashSet<String>>,
        rows: Arc<Vec<Value>>,
    ) {
        let mut map = self.inner.write();
        if map.len() >= Self::MAX_ENTRIES {
            map.retain(|_, e| e.at.elapsed().as_secs() <= Self::TTL_SECS);
        }
        map.insert(
            (account_id, parent.to_string()),
            DirCacheEntry {
                names,
                rows,
                at: Instant::now(),
            },
        );
    }

    pub fn clear(&self) {
        self.inner.write().clear();
    }
}

/// 本地搜索缓存条目：按 (起始目录, 关键词) 缓存，多张卡片并发搜索时合并为一次磁盘遍历。
const LOCAL_SEARCH_CACHE_TTL_SECS: u64 = 45;
const LOCAL_SEARCH_CACHE_MAX_ENTRIES: usize = 256;

#[derive(Clone)]
pub struct LocalSearchEntry {
    items: Vec<Value>,
    truncated: bool,
    errors: Vec<String>,
    at: Instant,
}

fn local_search_cache_get(st: &AppState, key: &str) -> Option<(Vec<Value>, bool, Vec<String>)> {
    let map = st.local_search_cache.lock();
    let entry = map.get(key)?;
    if entry.at.elapsed().as_secs() > LOCAL_SEARCH_CACHE_TTL_SECS {
        return None;
    }
    Some((entry.items.clone(), entry.truncated, entry.errors.clone()))
}

fn local_search_cache_put(st: &AppState, key: String, items: Vec<Value>, truncated: bool, errors: Vec<String>) {
    let mut map = st.local_search_cache.lock();
    if map.len() >= LOCAL_SEARCH_CACHE_MAX_ENTRIES {
        map.retain(|_, e| e.at.elapsed().as_secs() <= LOCAL_SEARCH_CACHE_TTL_SECS);
        if map.len() >= LOCAL_SEARCH_CACHE_MAX_ENTRIES {
            map.clear();
        }
    }
    map.insert(
        key,
        LocalSearchEntry {
            items,
            truncated,
            errors,
            at: Instant::now(),
        },
    );
}

fn clear_local_search_cache(st: &AppState) {
    st.local_search_cache.lock().clear();
    local_search_impl::clear_snapshots();
}

fn normalize_path_segments(raw: &str) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for part in raw.replace('\\', "/").split('/') {
        let seg = part.trim();
        if seg.is_empty() || seg == "." {
            continue;
        }
        if out
            .last()
            .map(|prev: &String| prev.eq_ignore_ascii_case(seg))
            .unwrap_or(false)
        {
            continue;
        }
        out.push(seg.to_string());
    }
    out
}

fn push_unique_anchor(anchors: &mut Vec<String>, raw: &str) {
    let parts = normalize_path_segments(raw);
    if parts.len() < 2 {
        return;
    }
    let anchor = parts.join("/");
    if !anchors.iter().any(|x| x.eq_ignore_ascii_case(&anchor)) {
        anchors.push(anchor);
    }
}

fn canonical_actor_anchors(extra: &[String]) -> Vec<String> {
    let mut anchors: Vec<String> = Vec::new();
    push_unique_anchor(&mut anchors, "Zpool/movies");
    for raw in extra {
        push_unique_anchor(&mut anchors, raw);
    }
    anchors
}

fn canonical_actor_dir_path(raw: &str, anchors: &[String]) -> String {
    let parts = normalize_path_segments(raw);
    if parts.is_empty() {
        return String::new();
    }
    let base = parts.join("/");
    for raw_anchor in anchors {
        let a_parts = normalize_path_segments(raw_anchor);
        if a_parts.len() < 2 {
            continue;
        }
        let anchor = a_parts.join("/");
        let prefixed = parts.len() >= a_parts.len()
            && parts
                .iter()
                .take(a_parts.len())
                .zip(a_parts.iter())
                .all(|(a, b)| a.eq_ignore_ascii_case(b));
        if prefixed {
            if parts.len() == a_parts.len() {
                return anchor;
            }
            return format!("{}/{}", anchor, parts[a_parts.len()..].join("/"));
        }
        let max_k = a_parts.len().saturating_sub(1).min(parts.len());
        for k in (1..=max_k).rev() {
            let a_suffix = &a_parts[a_parts.len() - k..];
            let b_prefix = &parts[..k];
            if a_suffix
                .iter()
                .zip(b_prefix.iter())
                .all(|(a, b)| a.eq_ignore_ascii_case(b))
            {
                let prefix = a_parts[..a_parts.len() - k].join("/");
                if !prefix.is_empty() {
                    return format!("{}/{}", prefix, base);
                }
            }
        }
    }
    base
}

fn actor_path_identity(path: &str) -> String {
    let parts = normalize_path_segments(path);
    if parts.is_empty() {
        return String::new();
    }
    let mut idx = 0usize;
    while idx < parts.len() && parts[idx].eq_ignore_ascii_case("Zpool") {
        idx += 1;
    }
    if idx >= parts.len() {
        return parts.join("/").to_lowercase();
    }
    parts[idx..].join("/").to_lowercase()
}

fn canonical_actor_dir_list(paths: &[String], anchors: &[String]) -> Vec<String> {
    let mut entries: Vec<(String, String, u8)> = Vec::new();
    let mut index_by_identity: HashMap<String, usize> = HashMap::new();
    for raw in paths {
        let raw_parts = normalize_path_segments(raw);
        if raw_parts.len() < 2 {
            continue;
        }
        let canonical = canonical_actor_dir_path(raw, anchors);
        let parts = normalize_path_segments(&canonical);
        if parts.len() < 2 {
            continue;
        }
        let canonical = parts.join("/");
        let identity = actor_path_identity(&canonical);
        if identity.is_empty() {
            continue;
        }
        let rank = if parts[0].eq_ignore_ascii_case("Zpool") { 2u8 } else { 1u8 };
        if let Some(&idx) = index_by_identity.get(&identity) {
            if rank > entries[idx].2 {
                entries[idx].1 = canonical;
                entries[idx].2 = rank;
            }
        } else {
            index_by_identity.insert(identity.clone(), entries.len());
            entries.push((identity, canonical, rank));
        }
    }
    entries.into_iter().map(|(_, path, _)| path).collect()
}

fn json_first_str<'a>(value: &'a Value, keys: &[&str]) -> &'a str {
    for key in keys {
        if let Some(text) = value.get(*key).and_then(Value::as_str) {
            let text = text.trim();
            if !text.is_empty() {
                return text;
            }
        }
    }
    ""
}

fn friendly_driver_label(driver: &str, card_name: &str) -> String {
    let driver = driver.trim();
    let card_name = card_name.trim();
    let low = driver.to_ascii_lowercase();
    let card_low = card_name.to_lowercase();
    let hay = format!("{low} {card_low}");
    if hay.contains("115") {
        return "115网盘".into();
    }
    if hay.contains("123") {
        return "123网盘".into();
    }
    if hay.contains("baidu") || card_low.contains("百度") {
        return "百度网盘".into();
    }
    if hay.contains("quark") || card_low.contains("夸克") {
        return "夸克网盘".into();
    }
    if hay.contains("guangya") || card_low.contains("光鸭") {
        return "光鸭云盘".into();
    }
    if hay.contains("onedrive") {
        return "OneDrive".into();
    }
    if hay.contains("openlist") {
        return "OpenList".into();
    }
    if hay.contains("webdav") {
        return "WebDAV".into();
    }
    if hay.contains("189") || card_low.contains("天翼") {
        return "天翼云盘".into();
    }
    if hay.contains("139") || card_low.contains("移动云") {
        return "移动云盘".into();
    }
    if hay.contains("aliyun") || hay.contains("aliyundrive") || card_low.contains("阿里") {
        return "阿里云盘".into();
    }
    if low == "localfs"
        || low == "local"
        || low == "localup"
        || card_low.contains("本机")
        || card_low.contains("本地")
    {
        return "本地存储".into();
    }
    if !driver.is_empty() {
        return driver.to_string();
    }
    if !card_name.is_empty() {
        return card_name.to_string();
    }
    "网盘".into()
}

fn account_driver_label(account: &Value) -> String {
    let driver = json_first_str(
        account,
        &["driver_type", "driver", "kind", "type", "provider"],
    );
    let card = json_first_str(account, &["driver_card_name", "card_name"]);
    friendly_driver_label(driver, card)
}

/// 演员名 → 已验证目录 的持久缓存（重启后第一次匹配也不用重新扫桶目录）。
#[derive(Default)]
pub struct ActorPathCache {
    path: std::path::PathBuf,
    map: parking_lot::RwLock<HashMap<String, Vec<String>>>,
}

impl ActorPathCache {
    pub fn new(state_dir: &str) -> Self {
        let path = FsPath::new(state_dir).join("actor_paths.json");
        let raw_map = read_json(&path)
            .and_then(|v| serde_json::from_value::<HashMap<String, Vec<String>>>(v).ok())
            .unwrap_or_default();
        let mut map: HashMap<String, Vec<String>> = HashMap::new();
        let mut changed = false;
        for (key, dirs) in raw_map {
            let cleaned = canonical_actor_dir_list(&dirs, &[]);
            if cleaned != dirs {
                changed = true;
            }
            if !cleaned.is_empty() {
                map.insert(key, cleaned);
            }
        }
        let cache = Self {
            path,
            map: parking_lot::RwLock::new(map),
        };
        if changed {
            cache.save();
        }
        cache
    }

    fn key(account_id: i64, name: &str) -> String {
        format!("{account_id}:{}", norm_actor_name(name).to_lowercase())
    }

    fn save(&self) {
        let snapshot: HashMap<String, Vec<String>> = self.map.read().clone();
        if let Ok(raw) = serde_json::to_vec(&snapshot) {
            let _ = atomic_write(&self.path, &raw, None);
        }
    }

    pub fn get(&self, account_id: i64, name: &str) -> Vec<String> {
        self.map
            .read()
            .get(&Self::key(account_id, name))
            .cloned()
            .unwrap_or_default()
    }

    pub fn set(&self, account_id: i64, name: &str, dirs: &[String]) {
        let key = Self::key(account_id, name);
        let dirs = canonical_actor_dir_list(dirs, &[]);
        {
            let mut map = self.map.write();
            if dirs.is_empty() {
                map.remove(&key);
            } else {
                map.insert(key, dirs);
            }
        }
        self.save();
    }

    /// 返回某演员在所有账号下的缓存目录（account_id, dirs），供演员菜单定位目录账号。
    pub fn accounts_for_name(&self, name: &str) -> Vec<(i64, Vec<String>)> {
        let wanted = norm_actor_name(name).to_lowercase();
        if wanted.is_empty() {
            return Vec::new();
        }
        let map = self.map.read();
        let mut out: Vec<(i64, Vec<String>)> = map
            .iter()
            .filter_map(|(key, dirs)| {
                let (aid, n) = key.split_once(':')?;
                if n != wanted {
                    return None;
                }
                let id = aid.parse::<i64>().ok()?;
                Some((id, dirs.clone()))
            })
            .collect();
        out.sort_by_key(|(id, _)| *id);
        out
    }

    pub fn clear_account(&self, account_id: i64) {
        let prefix = format!("{account_id}:");
        {
            let mut map = self.map.write();
            map.retain(|key, _| !key.starts_with(&prefix));
        }
        self.save();
    }

    /// Remove cached actor directory paths matching a deleted cloud/local path
    /// or a deleted item name (used by the deletion watchers).
    pub fn remove_matching(&self, account_id: i64, path_lower: &str, name_lower: &str) -> usize {
        let prefix = format!("{account_id}:");
        let path_lower = path_lower.trim_matches('/').to_lowercase();
        let name_lower = name_lower.trim().to_lowercase();
        if path_lower.is_empty() && name_lower.is_empty() {
            return 0;
        }
        let mut removed = 0usize;
        {
            let mut map = self.map.write();
            map.retain(|key, dirs| {
                if !key.starts_with(&prefix) {
                    return true;
                }
                let before = dirs.len();
                dirs.retain(|raw| {
                    let p = raw
                        .replace('\\', "/")
                        .trim_matches('/')
                        .to_lowercase();
                    if p.is_empty() {
                        return false;
                    }
                    let path_hit = !path_lower.is_empty()
                        && (p == path_lower
                            || p.starts_with(&format!("{path_lower}/"))
                            || path_lower.starts_with(&format!("{p}/")));
                    let name_hit = !name_lower.is_empty()
                        && p.rsplit('/').next().map(|s| s == name_lower).unwrap_or(false);
                    !(path_hit || name_hit)
                });
                removed += before - dirs.len();
                !dirs.is_empty()
            });
        }
        if removed > 0 {
            self.save();
        }
        removed
    }

    pub fn clear_all(&self) {
        self.map.write().clear();
        self.save();
    }
}

/// 演员桶目录的持久缓存：mov-A1 这类目录的内容列表存盘，重启/搜索时不用再扫一遍网盘。
#[derive(Default)]
pub struct BucketCache {
    path: std::path::PathBuf,
    map: parking_lot::RwLock<HashMap<String, (i64, Vec<(String, String)>)>>,
}

impl BucketCache {
    pub fn new(state_dir: &str) -> Self {
        let path = FsPath::new(state_dir).join("bucket_cache.json");
        let mut map = HashMap::new();
        if let Some(obj) = read_json(&path).and_then(|v| v.as_object().cloned()) {
            for (k, val) in obj {
                let at = val.get("at").and_then(Value::as_i64).unwrap_or(0);
                let dirs = val
                    .get("dirs")
                    .and_then(Value::as_array)
                    .map(|a| {
                        a.iter()
                            .filter_map(|x| {
                                let arr = x.as_array()?;
                                Some((arr.first()?.as_str()?.to_string(), arr.get(1)?.as_str()?.to_string()))
                            })
                            .collect::<Vec<_>>()
                    })
                    .unwrap_or_default();
                map.insert(k, (at, dirs));
            }
        }
        Self {
            path,
            map: parking_lot::RwLock::new(map),
        }
    }

    fn key(account_id: i64, path: &str) -> String {
        format!("{account_id}:{}", path.trim_matches('/'))
    }

    pub fn get(&self, account_id: i64, path: &str, ttl: i64) -> Option<Vec<(String, String)>> {
        let map = self.map.read();
        let (at, dirs) = map.get(&Self::key(account_id, path))?;
        if chrono::Utc::now().timestamp() - *at <= ttl {
            Some(dirs.clone())
        } else {
            None
        }
    }

    pub fn put(&self, account_id: i64, path: &str, rows: &[Value]) {
        let mut dirs = Vec::new();
        for it in rows {
            if !json_bool(it, "is_dir", false) {
                continue;
            }
            let name = json_str(it, "name");
            let id = json_str(it, "id");
            if !name.is_empty() {
                dirs.push((name, id));
            }
        }
        let mut map = self.map.write();
        if map.len() > 4096 {
            let now = chrono::Utc::now().timestamp();
            map.retain(|_, (at, _)| now - *at <= 12 * 3600);
        }
        map.insert(Self::key(account_id, path), (chrono::Utc::now().timestamp(), dirs));
    }

    pub fn clear_account(&self, account_id: i64) {
        let prefix = format!("{account_id}:");
        self.map.write().retain(|key, _| !key.starts_with(&prefix));
        self.save();
    }

    pub fn clear_all(&self) {
        self.map.write().clear();
        self.save();
    }

    pub fn save(&self) {
        let mut out = serde_json::Map::new();
        for (k, (at, dirs)) in self.map.read().iter() {
            let arr: Vec<Value> = dirs
                .iter()
                .map(|(n, id)| json!([n, id]))
                .collect();
            out.insert(k.clone(), json!({"at": at, "dirs": arr}));
        }
        if let Ok(raw) = serde_json::to_vec(&Value::Object(out)) {
            let _ = atomic_write(&self.path, &raw, None);
        }
    }
}

pub struct AppState {
    pub cfg: Config,
    pub state: Arc<StateStore>,
    pub auth: Arc<AuthStore>,
    pub pool: Arc<LitePanPool>,
    pub pan115: Arc<crate::pan115::Pan115Store>,
    pub strm: Arc<crate::strm_tasks::StrmService>,
    pub playback: Arc<crate::playback::PlaybackService>,
    pub media_proxy: Arc<crate::media_proxy::MediaProxyManager>,
    pub search: Arc<SearchStore>,
    pub fileindex: Arc<NetCache>,
    pub netcache_wake: Arc<tokio::sync::Notify>,
    pub dir_cache: Arc<DirCache>,
    pub local_search_cache: Arc<parking_lot::Mutex<HashMap<String, LocalSearchEntry>>>,
    pub local_search_slots: Arc<tokio::sync::Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>>,
    pub local_search_permits: Arc<tokio::sync::Semaphore>,
    pub actor_paths: Arc<ActorPathCache>,
    pub bucket_cache: Arc<BucketCache>,
    pub match_cache: Arc<crate::match_cache::MatchCacheStore>,
    pub m3u8_pool_cache: Arc<crate::match_cache::M3u8PoolCache>,
    pub cache_watch: Arc<crate::cache_watch::CacheWatchLog>,
    pub shares: Arc<crate::shares::ShareStore>,
    pub pending: Arc<PendingStore>,
    pub upload_records: Arc<UploadRecordStore>,
    pub jobs: Arc<JobStore>,
    pub ffmpeg: Arc<crate::ffmpeg::FfmpegRuntime>,
    pub downloader: Arc<crate::downloader::DownloadStore>,
    pub subscriptions: Arc<crate::subscriptions::SubscriptionStore>,
    pub crawlers: Arc<crate::crawlers::CrawlerStore>,
    pub actors: Arc<ActorService>,
    pub started_at: String,
}

#[derive(Debug)]
pub struct ApiError {
    pub status: StatusCode,
    pub body: Value,
}

impl ApiError {
    pub fn new(status: StatusCode, error: impl Into<String>) -> Self {
        Self {
            status,
            body: json!({"ok": false, "error": error.into()}),
        }
    }
    pub fn value(status: StatusCode, body: Value) -> Self {
        Self { status, body }
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        json_response(self.status, self.body)
    }
}

type ApiResult = Result<Response, ApiError>;

fn ok(v: Value) -> Response {
    json_response(StatusCode::OK, v)
}

fn ok_status(status: StatusCode, v: Value) -> Response {
    json_response(status, v)
}

fn json_response(status: StatusCode, value: Value) -> Response {
    let mut response = (status, Json(value)).into_response();
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json; charset=utf-8"),
    );
    response
}

fn internal(e: impl std::fmt::Display) -> ApiError {
    ApiError::new(StatusCode::INTERNAL_SERVER_ERROR, format!("内部错误:{e}"))
}

fn bad(e: impl std::fmt::Display) -> ApiError {
    ApiError::new(StatusCode::BAD_REQUEST, e.to_string())
}

fn parse_body(body: &Bytes) -> Result<Value, ApiError> {
    if body.is_empty() {
        return Ok(json!({}));
    }
    let v: Value = serde_json::from_slice(body).map_err(|e| bad(format!("请求体不是合法 JSON:{e}")))?;
    if !v.is_object() {
        return Err(bad("请求体必须是 JSON 对象"));
    }
    Ok(v)
}

fn query_map(q: Option<&str>) -> HashMap<String, String> {
    let mut out = HashMap::new();
    if let Some(q) = q {
        for (k, v) in url::form_urlencoded::parse(q.as_bytes()) {
            if !v.is_empty() && !out.contains_key(k.as_ref()) {
                out.insert(k.to_string(), v.to_string());
            }
        }
    }
    out
}

fn bool_from(v: Option<&Value>, default: bool) -> bool {
    match v {
        Some(Value::Bool(b)) => *b,
        Some(Value::Number(n)) => n.as_i64().unwrap_or(0) != 0,
        Some(Value::String(s)) => matches!(s.to_lowercase().as_str(), "1" | "true" | "on" | "yes"),
        _ => default,
    }
}

fn effective_storage_driver(st: &AppState) -> String {
    if st.pan115.is_connected() {
        "115".to_string()
    } else {
        "litepan".to_string()
    }
}

fn native_active(st: &AppState) -> bool {
    st.pan115.is_connected()
}

const NATIVE_ACCOUNT_ID: i64 = -1;
const NATIVE_CACHE_ACCOUNT: i64 = NATIVE_ACCOUNT_ID;
pub(crate) const LOCAL_ACCOUNT_ID: i64 = -2;

fn native_active_for(st: &AppState, account_id: i64) -> bool {
    if !st.pan115.is_connected() {
        return false;
    }
    if account_id == NATIVE_ACCOUNT_ID {
        return true;
    }
    account_id == 0 && native_active(st)
}

fn native_active_payload(st: &AppState, payload: &Value) -> bool {
    native_active_for(st, json_i64(payload, "account_id", 0))
}

/// Directory operations used by actor discovery and search validation.
/// Native 115 has no LitePan account id, so it gets a separate negative
/// cache key while still writing fileindex rows under account 0.
#[derive(Clone)]
enum ActorStore {
    LitePan {
        client: Arc<crate::litepan::LitePanClient>,
        account_id: i64,
    },
    Native(Arc<crate::pan115::Pan115Store>),
}

impl ActorStore {
    fn cache_id(&self) -> i64 {
        match self {
            Self::LitePan { account_id, .. } => *account_id,
            Self::Native(_) => NATIVE_CACHE_ACCOUNT,
        }
    }

    fn file_account_id(&self) -> i64 {
        match self {
            Self::LitePan { account_id, .. } => *account_id,
            Self::Native(_) => 0,
        }
    }

    async fn resolve_dir(&self, path: &str) -> Result<Value, String> {
        match self {
            Self::LitePan { client, account_id } => client
                .resolve_dir(*account_id, path, false)
                .await
                .map_err(|e| map_store_error(e.to_string())),
            Self::Native(pan) => pan
                .resolve_dir(path, false)
                .await
                .map_err(|e| map_store_error(e.to_string())),
        }
    }

    async fn list_dir(&self, parent_id: &str, path: &str, fresh: bool) -> Result<Value, String> {
        match self {
            Self::LitePan { client, account_id } => {
                if fresh {
                    client
                        .list_dir_fresh(*account_id, parent_id, path, None)
                        .await
                        .map_err(|e| e.to_string())
                } else {
                    client
                        .list_dir(*account_id, parent_id, path, None)
                        .await
                        .map_err(|e| e.to_string())
                }
            }
            Self::Native(pan) => {
                if !path.trim_matches('/').is_empty() {
                    pan.resolve_dir(path, false).await.map_err(|e| e.to_string())
                } else {
                    let parent = if parent_id.trim().is_empty() {
                        "0"
                    } else {
                        parent_id.trim()
                    };
                    let items = pan.list_files(parent).await.map_err(|e| e.to_string())?;
                    Ok(json!({"parent_id": parent, "items": items}))
                }
            }
        }
    }
}

fn map_store_error(message: String) -> String {
    let lower = message.to_lowercase();
    if message.contains("不存在")
        || lower.contains("not found")
        || lower.contains("http 404")
    {
        "notfound".into()
    } else {
        message
    }
}

async fn actor_store_for_with_label(
    st: &AppState,
    payload: &Value,
) -> (Option<ActorStore>, String) {
    if native_active_payload(st, payload) {
        return (
            Some(ActorStore::Native(st.pan115.clone())),
            "115网盘".to_string(),
        );
    }
    let client = match st.pool.client_for(&Value::Null).await {
        Ok(client) => client,
        Err(_) => return (None, "网盘".to_string()),
    };
    let account = client
        .pick_account(
            payload
                .get("account_id")
                .and_then(Value::as_i64)
                .filter(|id| *id > 0),
        )
        .await
        .ok();
    let account_id = account
        .as_ref()
        .and_then(|a| a.get("id").and_then(Value::as_i64))
        .unwrap_or(0);
    let label = account
        .as_ref()
        .map(account_driver_label)
        .unwrap_or_else(|| "网盘".to_string());
    (Some(ActorStore::LitePan { client, account_id }), label)
}

async fn actor_store_for(st: &AppState, payload: &Value) -> Option<ActorStore> {
    actor_store_for_with_label(st, payload).await.0
}

async fn actor_store_for_account_with_label(
    st: &AppState,
    account_id: i64,
) -> (Option<ActorStore>, String) {
    if account_id == LOCAL_ACCOUNT_ID {
        // 本地硬盘不参与网盘演员目录匹配。
        return (None, "本地存储".to_string());
    }
    if account_id <= 0 {
        if st.pan115.is_connected() {
            return (
                Some(ActorStore::Native(st.pan115.clone())),
                "115网盘".to_string(),
            );
        }
        return (None, "网盘".to_string());
    }
    let client = match st.pool.client_for_account(account_id).await {
        Ok(client) => client,
        Err(_) => return (None, "网盘".to_string()),
    };
    let label = match tokio::time::timeout(
        Duration::from_secs(2),
        client.pick_account(Some(account_id)),
    )
    .await
    {
        Ok(Ok(account)) => account_driver_label(&account),
        _ => "网盘".to_string(),
    };
    (Some(ActorStore::LitePan { client, account_id }), label)
}

async fn actor_store_for_account(st: &AppState, account_id: i64) -> Option<ActorStore> {
    actor_store_for_account_with_label(st, account_id).await.0
}

fn invalidate_actor_caches(st: &AppState, cache_account_id: i64) {
    st.dir_cache.clear();
    for alias in cache_account_aliases(cache_account_id) {
        st.actor_paths.clear_account(alias);
    }
    clear_cloud_actor_records_for_account(st, cache_account_id);
    st.bucket_cache.clear_account(cache_account_id);
    invalidate_m3u8_cache_for_account(st, cache_account_id);
    if cache_account_id == NATIVE_CACHE_ACCOUNT {
        clear_cloud_actor_records_for_account(st, 0);
        invalidate_m3u8_cache_for_account(st, 0);
    } else if cache_account_id == 0 {
        clear_cloud_actor_records_for_account(st, NATIVE_CACHE_ACCOUNT);
        invalidate_m3u8_cache_for_account(st, NATIVE_CACHE_ACCOUNT);
    }
    st.playback.invalidate_account(cache_account_id);
}

fn invalidate_actor_caches_for_payload(st: &AppState, payload: &Value) {
    let account_id = if native_active_payload(st, payload) {
        NATIVE_CACHE_ACCOUNT
    } else {
        json_i64(payload, "account_id", 0)
    };
    if account_id > 0 || account_id == NATIVE_CACHE_ACCOUNT {
        invalidate_actor_caches(st, account_id);
    } else {
        st.dir_cache.clear();
        if account_id == LOCAL_ACCOUNT_ID {
            st.actor_paths.clear_account(LOCAL_ACCOUNT_ID);
            clear_cloud_actor_records_for_account(st, LOCAL_ACCOUNT_ID);
            invalidate_m3u8_cache_for_account(st, LOCAL_ACCOUNT_ID);
        } else {
            st.m3u8_pool_cache.clear();
            st.match_cache.clear_owner(OWNER_M3U8);
        }
    }
}

/// 云推送匹配范围：使用「增强功能 → 云推送 → 功能设置」里保存的自动文件夹匹配范围，
/// 兼容旧版 ark_actor_roots 设置。返回空数组表示全局搜索（不限制账号/目录）。
const CLOUD_PUSH_SCOPE_SETTING: &str = "cloud_push_match_scope";

fn current_cloud_push_scope(st: &AppState) -> Value {
    let stored = st.state.get_setting(CLOUD_PUSH_SCOPE_SETTING, Value::Null);
    if stored.is_object() {
        if let Ok(v) = normalize_match_scope(&stored) {
            return v;
        }
    }
    // 旧版「ARK 离线演员匹配范围」迁移：account_id + path 列表 → 目录搜索。
    if let Some(arr) = st
        .state
        .get_setting("ark_actor_roots", Value::Null)
        .as_array()
        .cloned()
    {
        let mut volumes: Vec<Value> = Vec::new();
        for raw in arr {
            let aid = raw
                .get("account_id")
                .and_then(|x| {
                    x.as_i64()
                        .or_else(|| x.as_str().and_then(|s| s.trim().parse::<i64>().ok()))
                })
                .unwrap_or(0);
            let p = raw
                .get("path")
                .and_then(Value::as_str)
                .unwrap_or("")
                .replace('\\', "/")
                .trim_matches('/')
                .trim()
                .to_string();
            if p.is_empty() {
                continue;
            }
            if let Some(vol) = normalize_scope_volume(&json!({"account_id": aid, "path": p})) {
                volumes.push(vol);
            }
        }
        if !volumes.is_empty() {
            if let Ok(v) = normalize_match_scope(&json!({"mode": "volume", "volumes": volumes})) {
                return v;
            }
        }
    }
    json!({"mode": "global", "volume": Value::Null, "volumes": [], "pools": []})
}

fn ark_actor_scope(st: &AppState) -> Vec<(i64, String)> {
    let scope = current_cloud_push_scope(st);
    match scope.get("mode").and_then(Value::as_str) {
        Some("volume") => scope_volume_entries(&scope),
        Some("pool") => scope_pool_entries(&scope),
        _ => Vec::new(),
    }
}

/// 演员目录相关接口实际生效的范围：
/// - auto（默认）：优先下载器固定搜索范围（downloader_match_scope），没配置时兼容旧的云推送范围；
/// - downloader：只认下载器固定范围；- cloud_push：只认云推送范围；- global：不限制。
/// 下载器范围配置损坏时返回 error（fail-closed），不再静默退回全局。
#[derive(Clone, Debug)]
struct EffectiveActorScope {
    entries: Vec<(i64, String)>,
    source: &'static str,
    error: Option<String>,
}

fn effective_actor_scope(st: &AppState, requested: &str) -> EffectiveActorScope {
    let req = requested.trim().to_ascii_lowercase();
    let req = if req.is_empty() { "auto".to_string() } else { req };
    if !matches!(req.as_str(), "auto" | "downloader" | "cloud_push" | "global") {
        return EffectiveActorScope {
            entries: Vec::new(),
            source: "global",
            error: Some(format!(
                "未知的 scope_source：{requested}（可选 auto / downloader / cloud_push / global）"
            )),
        };
    }
    if req == "global" {
        return EffectiveActorScope {
            entries: Vec::new(),
            source: "global",
            error: None,
        };
    }
    let cloud_entries = ark_actor_scope(st);
    if req == "auto" || req == "downloader" {
        let parsed = parse_downloader_scope(st);
        if let Some(err) = parsed.error {
            return EffectiveActorScope {
                entries: Vec::new(),
                source: "downloader",
                error: Some(err),
            };
        }
        if parsed.mode != "global" && !parsed.entries.is_empty() {
            return EffectiveActorScope {
                entries: parsed.entries,
                source: "downloader",
                error: None,
            };
        }
        if req == "downloader" {
            return EffectiveActorScope {
                entries: Vec::new(),
                source: "global",
                error: None,
            };
        }
    }
    if !cloud_entries.is_empty() {
        return EffectiveActorScope {
            entries: cloud_entries,
            source: "cloud_push",
            error: None,
        };
    }
    EffectiveActorScope {
        entries: Vec::new(),
        source: "global",
        error: None,
    }
}

fn path_in_ark_scope_for(path: &str, account_id: i64, scopes: &[(i64, String)]) -> bool {
    let p = path.replace('\\', "/");
    let p = p.trim_matches('/');
    if p.is_empty() {
        return false;
    }
    let p_rel = p.strip_prefix("Zpool/").unwrap_or(p);
    scopes.iter().any(|(aid, s)| {
        if *aid != account_id {
            return false;
        }
        let s = s.replace('\\', "/");
        let s = s.trim_matches('/');
        if s.is_empty() {
            // 存储池搜索：整个账号/驱动器都算命中。
            return true;
        }
        let s_rel = s.strip_prefix("Zpool/").unwrap_or(s);
        p == s
            || p.starts_with(&format!("{s}/"))
            || p_rel == s_rel
            || p_rel.starts_with(&format!("{s_rel}/"))
    })
}

fn path_in_ark_scope(path: &str, scopes: &[(i64, String)]) -> bool {
    scopes
        .iter()
        .any(|(aid, _)| path_in_ark_scope_for(path, *aid, scopes))
}

/// 按账号分别返回范围内的演员目录：account_id / 驱动名 / 演员名 -> 目录列表。
fn local_actor_label(st: &AppState) -> String {
    local_account_config(st)
        .and_then(|c| {
            c.get("name")
                .and_then(Value::as_str)
                .map(|s| s.trim().to_string())
        })
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "本地硬盘".to_string())
}

/// 从候选文件夹里按演员名挑出匹配目录（供本地硬盘演员自动匹配复用）。
fn actor_paths_from_pool_folders(
    folders: &[PoolFolder],
    names: &[String],
) -> HashMap<String, Vec<String>> {
    let mut out: HashMap<String, Vec<String>> = HashMap::new();
    for folder in folders {
        for want in names {
            if actor_name_hit(&folder.name, want) {
                let list = out.entry(want.clone()).or_default();
                if !list.contains(&folder.path) && list.len() < 20 {
                    list.push(folder.path.clone());
                }
            }
        }
    }
    out
}

/// 在本地硬盘的指定范围目录下扫描演员文件夹（返回相对于本地存储根目录的路径）。
/// 复用自动匹配文件夹的挂载点感知遍历：本地磁盘完整递归，网络挂载（NAS）按有限层级/目录数浅层扫描，
/// 不再整段跳过，与 M3U8 推送自动文件夹匹配（match_folders_core）保持同一套扫描策略。
fn local_actor_scan_paths(
    st: &AppState,
    roots: &[String],
    names: &[String],
) -> HashMap<String, Vec<String>> {
    let mut out: HashMap<String, Vec<String>> = HashMap::new();
    for raw_scope in roots {
        let scan = scan_local_pool_folders(st, raw_scope);
        for (name, dirs) in actor_paths_from_pool_folders(&scan.folders, names) {
            let list = out.entry(name).or_default();
            for dir in dirs {
                if !list.contains(&dir) && list.len() < 20 {
                    list.push(dir);
                }
            }
        }
    }
    for dirs in out.values_mut() {
        let mut cleaned: Vec<String> = Vec::new();
        for p in dirs.iter() {
            let norm = normalize_path_segments(p).join("/");
            if norm.split('/').count() < 2 {
                continue;
            }
            if !cleaned.iter().any(|x| x.eq_ignore_ascii_case(&norm)) {
                cleaned.push(norm);
            }
        }
        *dirs = cleaned;
    }
    out.retain(|_, dirs| !dirs.is_empty());
    out
}

fn sort_actor_dirs_for_name(name: &str, dirs: &mut Vec<String>) {
    let exact_key = norm_actor_name(name).to_lowercase();
    dirs.sort_by_key(|p| {
        let base = norm_actor_name(p.rsplit('/').next().unwrap_or("")).to_lowercase();
        let rank = if base == exact_key {
            0
        } else if !exact_key.is_empty() && (base.contains(&exact_key) || exact_key.contains(&base)) {
            1
        } else {
            2
        };
        (rank, p.chars().count())
    });
}

/// 按账号分别返回范围内的演员目录：account_id / 驱动名 / 演员名 -> 目录列表。
/// 支持本地硬盘、网盘存储池以及指定目录范围；scope 为全局时走原有全库逻辑。
async fn actor_dirs_by_account(
    st: &AppState,
    names: &[String],
    scopes: &[(i64, String)],
    refresh: bool,
) -> Vec<(i64, String, HashMap<String, Vec<String>>)> {
    let mut accounts: Vec<i64> = Vec::new();
    for (account_id, _) in scopes {
        if !accounts.contains(account_id) {
            accounts.push(*account_id);
        }
    }
    let mut result = Vec::new();
    for account_id in accounts {
        let roots: Vec<String> = scopes
            .iter()
            .filter(|(a, _)| *a == account_id)
            .map(|(_, p)| p.clone())
            .collect();
        let anchors = canonical_actor_anchors(&roots);
        let mut out: HashMap<String, Vec<String>> = HashMap::new();
        if account_id == LOCAL_ACCOUNT_ID {
            let label = local_actor_label(st);
            if !refresh {
                for name in names {
                    let cached: Vec<String> = cloud_actor_cache_get(st, account_id, name).await
                        .into_iter()
                        .map(|p| normalize_path_segments(&p).join("/"))
                        .filter(|p| {
                            p.split('/').count() >= 2
                                && path_in_ark_scope_for(p, account_id, scopes)
                        })
                        .take(20)
                        .collect();
                    if !cached.is_empty() {
                        out.insert(name.clone(), cached);
                    }
                }
            }
            let already = names.iter().all(|name| {
                out.get(name)
                    .map(|dirs| !dirs.is_empty())
                    .unwrap_or(false)
            });
            if refresh || !already {
                let live = local_actor_scan_paths(st, &roots, names);
                for (name, dirs) in live {
                    let list = out.entry(name).or_default();
                    for dir in dirs {
                        let norm = normalize_path_segments(&dir).join("/");
                        if !path_in_ark_scope_for(&norm, account_id, scopes)
                            || list.contains(&norm)
                            || list.len() >= 20
                        {
                            continue;
                        }
                        list.push(norm);
                    }
                }
            }
            for (name, dirs) in out.iter_mut() {
                sort_actor_dirs_for_name(name, dirs);
                dirs.truncate(20);
                if !dirs.is_empty() {
                    cloud_actor_cache_set(st, account_id, name, dirs);
                }
            }
            out.retain(|_, dirs| !dirs.is_empty());
            result.push((account_id, label, out));
            continue;
        }

        let (store, label) = actor_store_for_account_with_label(st, account_id).await;
        // 先读持久缓存，命中且仍在范围内就直接用，避免每次都列网盘。
        if !refresh {
            for name in names {
                let cached: Vec<String> = canonical_actor_dir_list(
                    (&cloud_actor_cache_get(st, account_id, name).await),
                    &anchors,
                )
                .into_iter()
                .filter(|path| path_in_ark_scope_for(path, account_id, scopes))
                .take(20)
                .collect();
                if !cached.is_empty() {
                    out.insert(name.clone(), cached);
                }
            }
        }
        if let Some(store) = store {
            let file_account_id = store.file_account_id();
            // 先查索引里的同名演员目录（限定在 scope 账号与目录内），避免扫网盘。
            for name in names {
                let list = out.entry(name.clone()).or_default();
                for it in st.fileindex.search(name, 300, file_account_id) {
                    if !json_bool(&it, "is_dir", false) {
                        continue;
                    }
                    let path = json_str(&it, "path").trim_matches('/').to_string();
                    if path.is_empty() || !path_in_ark_scope_for(&path, account_id, scopes) {
                        continue;
                    }
                    let dir_name = json_str(&it, "name");
                    if !actor_name_hit(&dir_name, name)
                        && !actor_name_hit(path.rsplit('/').next().unwrap_or(""), name)
                    {
                        continue;
                    }
                    let canon = canonical_actor_dir_path(&path, &anchors);
                    if !list.contains(&canon) && list.len() < 20 {
                        list.push(canon);
                    }
                }
            }
            let already = names.iter().all(|name| {
                out.get(name)
                    .map(|dirs| !dirs.is_empty())
                    .unwrap_or(false)
            });
            if refresh || !already {
                for root in roots {
                    let root_path = if root.trim().is_empty() {
                        String::new()
                    } else {
                        canonical_actor_dir_path(&root, &anchors)
                    };
                    let live =
                        discover_actor_dirs(st, store.clone(), names, &root_path, 24, refresh).await;
                    for (name, dirs) in live {
                        let list = out.entry(name).or_default();
                        for dir in canonical_actor_dir_list(&dirs, &anchors) {
                            if !path_in_ark_scope_for(&dir, account_id, scopes)
                                || list.contains(&dir)
                                || list.len() >= 20
                            {
                                continue;
                            }
                            list.push(dir);
                        }
                    }
                }
            }
        }
        for (name, dirs) in out.iter_mut() {
            *dirs = canonical_actor_dir_list(dirs, &anchors);
            sort_actor_dirs_for_name(name, dirs);
            dirs.truncate(20);
            if !dirs.is_empty() {
                cloud_actor_cache_set(st, account_id, name, dirs);
            }
        }
        out.retain(|_, dirs| !dirs.is_empty());
        result.push((account_id, label, out));
    }
    result
}

async fn auth_middleware(State(st): State<Arc<AppState>>, req: Request, next: Next) -> Response {
    let path = req.uri().path().to_string();
    if !allowed_without_auth(&path) {
        let q = query_map(req.uri().query());
        let token = token_from_headers(req.headers(), q.get("token").map(String::as_str));
        let mut authed = st.auth.check(token.as_deref());
        if !authed {
            let api_key = api_key_from_headers(req.headers(), q.get("api_key").map(String::as_str));
            authed = st.auth.check_api_key(api_key.as_deref())
                || st.auth.check_cli_key(api_key.as_deref());
        }
        if !authed {
            return ApiError::new(StatusCode::UNAUTHORIZED, "未登录或会话已过期").into_response();
        }
    }
    next.run(req).await
}

pub fn build_router(st: Arc<AppState>) -> Router {
    let cors = CorsLayer::new()
        .allow_origin(Any)
        .allow_methods([Method::GET, Method::POST, Method::OPTIONS, Method::PUT, Method::DELETE])
        .allow_headers([
            header::CONTENT_TYPE,
            header::AUTHORIZATION,
            header::HeaderName::from_static("x-auth-token"),
            header::HeaderName::from_static("x-api-key"),
            header::HeaderName::from_static("x-ark-key"),
            header::HeaderName::from_static("x-plugin-token"),
        ]);

    let router = Router::new()
        .route("/", get(index_page))
        .route("/native", get(native_page))
        .route("/player", get(player_page))
        .route("/health", get(health))
        .route("/api/health", get(health))
        .route(
            "/api/cli",
            get(crate::cli::cli_info).post(crate::cli::cli_handler),
        )
        .route("/api/cli/info", get(crate::cli::cli_info))
        .route(
            "/api/cli/key",
            get(crate::cli::cli_key_get).post(crate::cli::cli_key_post),
        )
        .route("/cli/ark-cli.sh", get(crate::cli::cli_script))
        .route("/userscript", get(userscript_page))
        .route("/userscript/latest.user.js", get(userscript_latest))
        .route("/plugins/sdk.js", get(plugin_sdk))
        .route("/hls.js", get(hls_script))
        .route("/mpegts.js", get(mpegts_script))
        .route("/api/auth/login", post(auth_login))
        .route("/api/auth/logout", post(auth_logout))
        .route("/api/auth/session", get(auth_session))
        .route("/api/auth/update", post(auth_update))
        .route(
            "/api/auth/apikey",
            get(auth_apikey_get)
                .post(auth_apikey_post)
                .delete(auth_apikey_delete),
        )
        .route("/search", get(search_handler).post(search_handler))
        .route("/api/search", get(search_handler).post(search_handler))
        .route("/stats", get(stats))
        .route("/api/stats", get(stats))
        .route("/api/dashboard", get(dashboard))
        .route("/api/config", get(config))
        .route("/api/settings", get(get_settings).post(post_settings))
        .route("/api/push", post(push).get(list_jobs))
        .route("/api/push/{id}", get(get_job))
        .route("/jobs", get(list_jobs))
        .route("/api/jobs", get(list_jobs))
        .route("/sync", post(trigger_sync))
        .route("/api/sync", post(trigger_sync))
        .route("/link", post(trigger_link))
        .route("/api/link", post(trigger_link))
        .route("/api/pending", get(pending_list).post(pending_add))
        .route("/api/pending/generate", post(pending_generate))
        .route("/api/pending/verify", post(pending_verify))
        .route("/api/pending/dismiss", post(pending_dismiss))
        .route(
            "/api/litepan/creds",
            get(litepan_creds_get)
                .post(litepan_creds_post)
                .delete(litepan_creds_delete),
        )
        .route("/api/litepan/status", get(litepan_status))
        .route("/api/match/config", get(match_config_get).post(match_config_post))
        .route("/api/fs/list", get(fs_list))
        .route("/api/local/status", get(local_status))
        .route("/api/local/config", post(local_config_save).delete(local_config_delete))
        .route("/api/nas/mounts", get(nas_mounts_list).post(nas_mount_save))
        .route("/api/nas/scan", post(nas_scan))
        .route("/api/nas/mounts/{id}/mount", post(nas_mount_mount))
        .route("/api/nas/mounts/{id}/unmount", post(nas_mount_unmount))
        .route("/api/nas/mounts/{id}/access", post(nas_mount_access))
        .route("/api/nas/mounts/{id}", delete(nas_mount_delete))
        .route("/api/local/file", get(local_file))
        .route("/api/favorites", get(favorites_get).post(favorites_post))
        .route("/api/backup/export", post(backup_export))
        .route("/api/backup/import", post(backup_import))
        .route("/api/litepan/accounts", post(lp_accounts))
        .route("/api/storage/drivers", get(storage_drivers))
        .route("/api/storage/accounts", get(storage_accounts).post(storage_account_create))
        .route("/api/storage/accounts/{id}", put(storage_account_update).delete(storage_account_delete))
        .route("/api/storage/accounts/{id}/toggle", post(storage_account_toggle))
        .route("/api/storage/accounts/{id}/set-default", post(storage_account_default))
        .route("/api/storage/accounts/{id}/refresh-profile", post(storage_account_refresh_profile))
        .route("/api/storage/accounts/{id}/refresh-auth", post(storage_account_refresh_auth))
        .route("/api/storage/settings", get(storage_settings).put(storage_settings_update))
        .route("/api/storage/overview", get(storage_overview))
        .route("/api/storage/cache/clear", post(storage_cache_clear))
        .route("/api/storage/oauth/start", post(storage_oauth_start))
        .route("/api/storage/oauth/status/{id}", get(storage_oauth_status))
        .route("/api/storage/oauth/confirm/{id}", post(storage_oauth_confirm))
        .route("/api/storage/qr/start", post(storage_qr_start))
        .route("/api/storage/qr/poll", post(storage_qr_poll))
        .route("/api/litepan/offline/tasks", get(lp_offline_tasks))
        .route("/api/litepan/offline/tasks/delete", post(lp_offline_tasks_delete))
        .route("/api/litepan/offline/capabilities", get(lp_offline_capabilities))
        .route("/api/litepan/offline/torrent/prepare", post(lp_offline_torrent_prepare))
        .route("/api/litepan/offline/torrent", post(lp_offline_torrent_add))
        .route("/api/litepan/list", post(lp_list))
        .route("/api/litepan/media-info", post(lp_media_info))
        .route("/api/litepan/resolve", post(lp_resolve))
        .route("/api/litepan/search", post(lp_search))
        .route("/api/litepan/offline", post(lp_offline))
        .route("/api/litepan/organize", post(lp_organize))
        .route("/api/litepan/folder-match", post(lp_folder_match))
        .route("/api/litepan/dirs", post(lp_dirs))
        .route("/api/match", post(match_dir))
        .route("/api/litepan/strm-status", post(lp_strm_status))
        .route("/api/litepan/strm-generate", post(lp_strm_generate))
        .route("/api/litepan/delete", post(lp_delete))
        .route("/api/litepan/move", post(lp_move))
        .route("/api/litepan/copy", post(lp_copy))
        .route("/api/litepan/rename", post(lp_rename))
        .route("/api/litepan/create-folder", post(lp_create_folder))
        .route("/api/litepan/create-file", post(lp_create_file))
        .route("/api/litepan/read-text", post(lp_read_text))
        .route("/api/litepan/save-text", post(lp_save_text))
        .route("/api/litepan/read-file", post(lp_read_file))
        .route("/api/litepan/save-file", post(lp_save_file))
        .route("/api/litepan/upload", post(lp_upload).layer(DefaultBodyLimit::disable()))
        .route("/api/litepan/upload/tasks", get(lp_upload_tasks))
        .route("/api/upload/records", get(upload_records_list))
        .route("/api/upload/records/delete", post(upload_record_delete))
        .route("/api/upload/records/clear", post(upload_records_clear))
        .route("/api/download/records", get(download_records_list))
        .route("/api/download/records/delete", post(download_record_delete))
        .route("/api/download/records/clear", post(download_records_clear))
        .route("/api/litepan/play", post(lp_play))
        .route("/api/litepan/open", post(lp_open))
        .route("/api/play/stream", get(play_stream).head(play_stream))
        .route("/api/pan115/status", get(pan115_status))
        .route("/api/pan115/profile", get(pan115_profile))
        .route("/api/pan115/creds", get(pan115_creds_get).post(pan115_creds_post))
        .route("/api/pan115/clear", post(pan115_clear))
        .route("/api/pan115/oauth/start", post(pan115_oauth_start))
        .route("/api/pan115/oauth/status/{session_id}", get(pan115_oauth_status))
        .route("/api/pan115/oauth/confirm/{session_id}", post(pan115_oauth_confirm))
        .route("/api/pan115/qr/start", post(pan115_qr_start))
        .route("/api/pan115/qr/poll", post(pan115_qr_poll))
        .route("/api/pan115/cookie", post(pan115_cookie_login))
        .route("/api/pan115/list", post(pan115_list))
        .route("/api/pan115/resolve", post(pan115_resolve))
        .route("/api/pan115/offline", post(pan115_offline))
        .route("/api/pan115/offline/tasks", get(pan115_offline_tasks))
        .route("/api/recycle/items", get(recycle_items))
        .route("/api/recycle/delete", post(recycle_delete))
        .route("/api/pan115/rename", post(pan115_rename))
        .route("/api/pan115/move", post(pan115_move))
        .route("/api/pan115/copy", post(pan115_copy))
        .route("/api/pan115/delete", post(pan115_delete))
        .route("/api/pan115/create-folder", post(pan115_create_folder))
        .route("/api/pan115/download", post(pan115_download))
        .route("/api/strm/tasks", get(strm_tasks_list).post(strm_tasks_save))
        .route("/api/strm/tasks/{id}", delete(strm_task_delete))
        .route("/api/strm/tasks/{id}/toggle", post(strm_task_toggle))
        .route("/api/strm/tasks/{id}/run", post(strm_task_run))
        .route("/api/strm/generate", post(strm_generate_now))
        .route("/api/strm/status", get(strm_status))
        .route("/api/strm/keys", get(strm_keys_list).post(strm_keys_create))
        .route("/api/strm/keys/system/rotate", post(strm_system_key_rotate))
        .route("/api/strm/keys/system/replace", post(strm_system_key_replace))
        .route("/api/strm/base/replace", post(strm_base_replace))
        .route("/api/strm/keys/{id}/toggle", post(strm_key_toggle))
        .route("/api/strm/keys/{id}/rotate", post(strm_key_rotate))
        .route("/api/strm/keys/{id}", delete(strm_key_delete))
        .route("/api/strm/play/{account_id}/{file_key}", get(strm_play).head(strm_play))
        .route("/api/strm/read", post(strm_read))
        .route("/api/strm/locate", post(strm_locate))
        .route("/api/media-proxy/status", get(media_proxy_status))
        .route("/api/media-proxy/configs", get(media_proxy_configs))
        .route(
            "/api/media-proxy/emby",
            put(media_proxy_emby_save).post(media_proxy_emby_save),
        )
        .route(
            "/api/media-proxy/fnos",
            put(media_proxy_fnos_save).post(media_proxy_fnos_save),
        )
        .route("/api/media-proxy/test", post(media_proxy_test))
        .route("/api/media-proxy/refresh", post(media_proxy_refresh))
        // 主端口路径反代：容器只暴露主端口时，Lucky / 手机端也能访问反代。
        .route("/emby-proxy", any(emby_path_proxy))
        .route("/emby-proxy/{*path}", any(emby_path_proxy))
        .route("/fnos-proxy", any(fnos_path_proxy))
        .route("/fnos-proxy/{*path}", any(fnos_path_proxy))
        .route("/api/ark/search", post(ark_search))
        .route("/api/ark/play", post(ark_play))
        .route("/api/ark/find-by-code", post(ark_find_by_code))
        .route("/api/ark/rename", post(ark_rename))
        .route("/api/ark/resolve", post(ark_resolve))
        .route("/api/ark/delete", post(ark_delete))
        .route("/api/actor", get(actor_info))
        .route("/api/actors", get(actors_list))
        .route("/api/actors/favorite", post(actor_favorite))
        .route("/api/actor/dirs", post(actor_dirs))
        .route("/api/actor/profiles", post(actor_profiles))
        .route("/api/actor/by-code", post(actor_by_code))
        .route("/api/actor/ranking", get(actor_ranking))
        .route("/api/emby/test", post(emby_test))
        .route("/api/emby/person", post(emby_person))
        .route("/api/emby/media", post(emby_media))
        .route("/api/emby/actor-stats", post(emby_actor_stats))
        .route("/api/emby/actor/works", post(emby_actor_works))
        .route("/api/emby/favorites", post(emby_favorites))
        .route("/api/emby/library", post(emby_library))
        .route("/api/emby/img", get(emby_image))
        .route("/api/emby/play/{id}", get(emby_play_playlist))
        .route("/api/emby/direct/{id}", get(emby_direct_stream))
        .route("/api/emby/hls/proxy", get(emby_hls_proxy))
        .route("/api/emby/favorite", post(emby_favorite))
        .route("/api/emby/played", post(emby_played))
        .route("/api/actor/emby-count", post(emby_count))
        .route("/api/match/actors", post(match_actors_batch))
        .route("/avatar/{file}", get(avatar_file))
        .route("/api/poster/dirs", post(poster_dirs))
        .route("/api/poster/scan", post(poster_scan))
        .route("/api/poster/generate", post(poster_generate))
        .route("/api/poster/status", get(poster_status))
        .route("/api/runtime/ffmpeg", get(runtime_ffmpeg))
        .route("/api/runtime/ffmpeg/install", post(runtime_ffmpeg_install))
        .route("/api/runtime/storage", get(runtime_storage))
        .route("/api/downloader/tasks", get(downloader_list).post(downloader_create))
        .route("/api/downloader/match-folders", post(downloader_match_folders))
        .route("/api/downloader/match-folders/manual", post(downloader_match_folders_manual))
        .route("/api/downloader/settings", get(downloader_settings_get).post(downloader_settings_post))
        .route("/api/cloud-push/settings", get(cloud_push_settings_get).post(cloud_push_settings_post))
        .route("/api/match-cache/settings", get(match_cache_settings_get).post(match_cache_settings_post))
        .route("/api/match-cache/clear", post(match_cache_clear))
        .route("/api/match-cache/reset-stats", post(match_cache_reset_stats))
        .route("/api/shares", get(shares_list).post(shares_create))
        .route("/api/shares/delete", post(share_delete))
        .route("/share/{token}", get(share_page))
        .route("/api/public/share/{token}", get(share_public_info))
        .route("/api/public/share/{token}/download", get(share_public_download))
        .route("/api/downloader/browse", get(downloader_browse))
        .route("/api/downloader/tasks/delete", post(downloader_delete_batch))
        .route("/api/downloader/tasks/{id}", get(downloader_get).delete(downloader_delete))
        .route("/api/downloader/tasks/{id}/cancel", post(downloader_cancel))
        .route("/api/downloader/tasks/{id}/file", get(downloader_file))
        .route("/api/subscriptions", get(subscriptions_list).post(subscriptions_create))
        .route("/api/subscriptions/preview", post(subscriptions_preview))
        .route("/api/subscriptions/batch-delete", post(subscriptions_batch_delete))
        .route("/api/subscriptions/settings", get(subscription_settings_get).post(subscription_settings_post))
        .route("/api/subscriptions/folders", get(subscription_folders_get).post(subscription_folders_post))
        .route("/api/subscriptions/styles", get(subscription_styles_get).post(subscription_styles_post))
        .route("/api/subscriptions/records", get(subscription_records))
        .route("/api/subscriptions/{id}/records/delete", post(subscription_records_delete))
        .route("/api/subscriptions/{id}/records/{post_id}/retry", post(subscription_record_retry))
        .route("/api/subscriptions/{id}/records/{post_id}/file", get(subscription_record_file))
        .route("/api/subscriptions/{id}", delete(subscription_delete))
        .route("/api/subscriptions/{id}/toggle", post(subscription_toggle))
        .route("/api/subscriptions/{id}/start", post(subscription_start))
        .route("/api/subscriptions/{id}/stop", post(subscription_stop))
        .route("/api/subscriptions/{id}/check", post(subscription_check))
        .route("/api/subscriptions/{id}/update", post(subscription_update))
        .route("/api/crawlers", get(crawlers_list).post(crawlers_create))
        .route("/api/crawlers/guide", get(crawlers_guide))
        .route("/api/crawlers/validate", post(crawlers_validate))
        .route("/api/crawlers/batch-import", post(crawlers_batch_import))
        .route("/api/crawlers/test", post(crawlers_test))
        .route("/api/crawlers/{id}", get(crawlers_get).put(crawlers_update).delete(crawlers_delete))
        .route("/api/crawlers/{id}/toggle", post(crawlers_toggle))
        .route("/api/crawlers/{id}/config", post(crawlers_update_config))
        .route("/api/plugins", get(plugins_list))
        .route("/api/plugins/summary", get(plugins_summary))
        .route("/api/plugins/nav", get(plugins_nav))
        .route("/api/plugins/inspect", post(plugins_inspect))
        .route("/api/plugins/install", post(plugins_install))
        .route("/api/plugins/{id}", get(plugin_detail))
        .route("/api/plugins/{id}/enable", post(plugin_enable))
        .route("/api/plugins/{id}/disable", post(plugin_disable))
        .route("/api/plugins/{id}/reload", post(plugin_reload))
        .route("/api/plugins/{id}/rollback", post(plugin_rollback))
        .route("/api/plugins/{id}/uninstall", post(plugin_uninstall))
        .route("/api/plugins/{id}/config", post(plugin_config))
        .fallback(not_found);

    router
        .layer(middleware::from_fn(common_headers))
        .layer(cors)
        .layer(middleware::from_fn_with_state(st.clone(), auth_middleware))
        .with_state(st)
}

async fn common_headers(req: Request, next: Next) -> Response {
    let mut resp = next.run(req).await;
    let h = resp.headers_mut();
    h.insert(
        header::HeaderName::from_static("x-content-type-options"),
        HeaderValue::from_static("nosniff"),
    );
    h.insert(
        header::HeaderName::from_static("access-control-allow-private-network"),
        HeaderValue::from_static("true"),
    );
    resp
}

// ---------------------------------------------------------------- 分享链接
fn share_provider_for_account(st: &AppState, account_id: i64) -> &'static str {
    if account_id == LOCAL_ACCOUNT_ID {
        "local"
    } else if account_id == NATIVE_ACCOUNT_ID || (account_id == 0 && native_active(st)) {
        "native115"
    } else {
        "litepan"
    }
}

fn share_value_str(v: &Value, key: &str) -> String {
    match v.get(key) {
        Some(Value::String(s)) => s.trim().to_string(),
        Some(Value::Number(n)) => n.to_string(),
        Some(Value::Bool(b)) => b.to_string(),
        _ => String::new(),
    }
}

fn share_item_id(it: &Value) -> String {
    match it.get("id") {
        Some(Value::String(s)) => s.clone(),
        Some(Value::Number(n)) => n.to_string(),
        _ => String::new(),
    }
}

fn share_normalize_rel(raw: &str) -> Result<String, String> {
    let normalized = raw.replace('\\', "/");
    let mut out: Vec<&str> = Vec::new();
    for seg in normalized.split('/') {
        let seg = seg.trim();
        if seg.is_empty() || seg == "." {
            continue;
        }
        if seg == ".." {
            return Err("非法路径".to_string());
        }
        out.push(seg);
    }
    Ok(out.join("/"))
}

fn share_crumbs(rel: &str) -> Vec<Value> {
    let mut out = vec![json!({"name": "根目录", "path": ""})];
    let mut acc: Vec<String> = Vec::new();
    for seg in rel.split('/').filter(|s| !s.is_empty()) {
        acc.push(seg.to_string());
        out.push(json!({"name": seg, "path": acc.join("/")}));
    }
    out
}

fn share_public_meta(rec: &crate::shares::ShareRecord, now: i64) -> Value {
    let mut v = rec.to_json(now, false);
    if let Some(obj) = v.as_object_mut() {
        obj.remove("id");
        obj.remove("path");
        obj.remove("account_id");
        obj.remove("provider");
    }
    v
}

fn share_item_json(it: &Value, parent_rel: &str) -> Option<Value> {
    let id = share_item_id(it);
    let name = json_str(it, "name");
    if id.is_empty() || name.is_empty() {
        return None;
    }
    let is_dir = json_bool(it, "is_dir", false);
    let size = if is_dir { 0 } else { json_i64(it, "size", 0).max(0) };
    let rel_path = if parent_rel.is_empty() {
        name.clone()
    } else {
        format!("{parent_rel}/{name}")
    };
    Some(json!({
        "id": id,
        "name": name,
        "is_dir": is_dir,
        "size": size,
        "modified": json_str(it, "modified"),
        "rel_path": rel_path,
    }))
}

fn share_sort_items(items: &mut [Value]) {
    items.sort_by(|a, b| {
        let ad = json_bool(a, "is_dir", false);
        let bd = json_bool(b, "is_dir", false);
        bd.cmp(&ad).then_with(|| {
            json_str(a, "name")
                .to_lowercase()
                .cmp(&json_str(b, "name").to_lowercase())
        })
    });
}

async fn share_cloud_dir_id(
    st: &AppState,
    rec: &crate::shares::ShareRecord,
    rel: &str,
) -> Result<String, String> {
    let mut cid = rec.item_id.clone();
    for seg in rel.split('/').filter(|s| !s.is_empty()) {
        let items: Vec<Value> = if rec.provider == "native115" {
            st.pan115
                .list_files(&cid)
                .await
                .map_err(|e| format!("读取 115 目录失败：{e}"))?
        } else {
            let client = st
                .pool
                .client_for(&Value::Null)
                .await
                .map_err(|e| format!("存储引擎不可用：{e}"))?;
            let data = client
                .list_dir(rec.account_id, &cid, "", Some(25))
                .await
                .map_err(|e| format!("读取网盘目录失败：{e}"))?;
            data.get("items")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default()
        };
        let hit = items.iter().find(|it| {
            json_bool(it, "is_dir", false)
                && json_str(it, "name").eq_ignore_ascii_case(seg)
        });
        let Some(hit) = hit else {
            return Err(format!("目录不存在：{seg}"));
        };
        let id = share_item_id(hit);
        if id.is_empty() {
            return Err("目录缺少 ID".to_string());
        }
        cid = id;
    }
    Ok(cid)
}

async fn share_list_dir(
    st: &AppState,
    rec: &crate::shares::ShareRecord,
    rel: &str,
) -> Result<Vec<Value>, String> {
    let mut items: Vec<Value> = if rec.provider == "local" {
        let base = rec.item_id.trim_matches('/');
        let combined = if rel.is_empty() {
            base.to_string()
        } else if base.is_empty() {
            rel.to_string()
        } else {
            format!("{base}/{rel}")
        };
        let data = local_list_directory(st, &combined)?;
        data.get("items")
            .and_then(Value::as_array)
            .map(|arr| {
                arr.iter()
                    .filter_map(|it| share_item_json(it, rel))
                    .collect()
            })
            .unwrap_or_default()
    } else if rec.provider == "native115" {
        let folder_id = share_cloud_dir_id(st, rec, rel).await?;
        let raw = st
            .pan115
            .list_files(&folder_id)
            .await
            .map_err(|e| format!("读取 115 目录失败：{e}"))?;
        raw.iter()
            .filter_map(|it| share_item_json(it, rel))
            .collect()
    } else {
        let folder_id = share_cloud_dir_id(st, rec, rel).await?;
        let client = st
            .pool
            .client_for(&Value::Null)
            .await
            .map_err(|e| format!("存储引擎不可用：{e}"))?;
        let data = client
            .list_dir(rec.account_id, &folder_id, "", Some(25))
            .await
            .map_err(|e| format!("读取网盘目录失败：{e}"))?;
        data.get("items")
            .and_then(Value::as_array)
            .map(|arr| {
                arr.iter()
                    .filter_map(|it| share_item_json(it, rel))
                    .collect()
            })
            .unwrap_or_default()
    };
    share_sort_items(&mut items);
    Ok(items)
}

struct ShareDownloadTarget {
    file_id: String,
    file_name: String,
}

async fn share_resolve_download_target(
    st: &AppState,
    rec: &crate::shares::ShareRecord,
    rel: &str,
    file_id: &str,
) -> Result<ShareDownloadTarget, String> {
    if !rec.is_dir {
        return Ok(ShareDownloadTarget {
            file_id: rec.item_id.clone(),
            file_name: rec.name.clone(),
        });
    }
    let items = share_list_dir(st, rec, rel).await?;
    let hit = items.iter().find(|it| {
        !json_bool(it, "is_dir", false) && share_item_id(it) == file_id.trim()
    });
    let Some(hit) = hit else {
        return Err("文件不存在或不在分享目录内".to_string());
    };
    Ok(ShareDownloadTarget {
        file_id: share_item_id(hit),
        file_name: json_str(hit, "name"),
    })
}

async fn serve_share_target(
    st: &Arc<AppState>,
    rec: &crate::shares::ShareRecord,
    target: &ShareDownloadTarget,
    headers: &HeaderMap,
    method: Method,
) -> Response {
    if rec.provider == "local" {
        let mut q = HashMap::new();
        q.insert("path".into(), target.file_id.clone());
        q.insert("download".into(), "1".into());
        return local_file(State(st.clone()), Query(q), headers.clone()).await;
    }
    if rec.provider == "native115" {
        return st
            .playback
            .serve_download(
                NATIVE_ACCOUNT_ID,
                &target.file_id,
                &target.file_name,
                headers,
                method,
            )
            .await;
    }
    let client = match st.pool.client_for(&Value::Null).await {
        Ok(c) => c,
        Err(e) => return ApiError::new(StatusCode::BAD_GATEWAY, format!("存储引擎不可用：{e}")).into_response(),
    };
    st.playback
        .serve_with_client_download(
            client,
            rec.account_id,
            &target.file_id,
            &target.file_name,
            headers,
            method,
        )
        .await
}

fn share_status_payload(rec: &crate::shares::ShareRecord, now: i64, status: &str) -> Value {
    let error = match status {
        "expired" => "分享已过期",
        "exhausted" => "分享下载次数已用完",
        _ => "分享不可用",
    };
    json!({
        "ok": false,
        "status": status,
        "error": error,
        "share": share_public_meta(rec, now),
    })
}

async fn share_page(State(st): State<Arc<AppState>>) -> Response {
    serve_file(&st, "share.html", "text/html; charset=utf-8").await
}

async fn share_public_info(
    State(st): State<Arc<AppState>>,
    Path(token): Path<String>,
    Query(q): Query<HashMap<String, String>>,
) -> Response {
    let Some(rec) = st.shares.get_by_token(&token) else {
        return ok_status(
            StatusCode::NOT_FOUND,
            json!({"ok": false, "status": "missing", "error": "分享不存在或已被删除"}),
        );
    };
    let now = crate::shares::now_ts();
    let status = rec.status_at(now);
    if status != "active" {
        return ok_status(StatusCode::GONE, share_status_payload(&rec, now, status));
    }
    let code = q.get("code").map(String::as_str).unwrap_or("");
    if rec.needs_code() && code.trim().is_empty() {
        return ok(json!({
            "ok": true,
            "locked": true,
            "need_code": true,
            "share": share_public_meta(&rec, now),
        }));
    }
    if !rec.code_matches(code) {
        return ok_status(
            StatusCode::UNAUTHORIZED,
            json!({
                "ok": false,
                "locked": true,
                "need_code": true,
                "error": "提取码错误",
                "share": share_public_meta(&rec, now),
            }),
        );
    }
    let mut out = json!({
        "ok": true,
        "locked": false,
        "need_code": rec.needs_code(),
        "share": share_public_meta(&rec, now),
    });
    if rec.is_dir {
        let rel_raw = q.get("path").map(String::as_str).unwrap_or("");
        let rel = match share_normalize_rel(rel_raw) {
            Ok(r) => r,
            Err(e) => return ApiError::new(StatusCode::BAD_REQUEST, e).into_response(),
        };
        match share_list_dir(&st, &rec, &rel).await {
            Ok(items) => {
                out["path"] = json!(rel);
                out["crumbs"] = json!(share_crumbs(&rel));
                out["items"] = json!(items);
            }
            Err(e) => {
                return ok_status(
                    StatusCode::BAD_GATEWAY,
                    json!({"ok": false, "error": format!("读取分享目录失败：{e}")}),
                );
            }
        }
    } else {
        out["path"] = json!("");
        out["crumbs"] = json!([]);
        out["items"] = json!([]);
    }
    ok(out)
}

async fn share_public_download(
    State(st): State<Arc<AppState>>,
    Path(token): Path<String>,
    Query(q): Query<HashMap<String, String>>,
    headers: HeaderMap,
    method: Method,
) -> Response {
    let Some(rec) = st.shares.get_by_token(&token) else {
        return ok_status(
            StatusCode::NOT_FOUND,
            json!({"ok": false, "status": "missing", "error": "分享不存在或已被删除"}),
        );
    };
    let now = crate::shares::now_ts();
    let status = rec.status_at(now);
    if status != "active" {
        return ok_status(StatusCode::GONE, share_status_payload(&rec, now, status));
    }
    let code = q.get("code").map(String::as_str).unwrap_or("");
    if rec.needs_code() && code.trim().is_empty() {
        return ok_status(
            StatusCode::UNAUTHORIZED,
            json!({
                "ok": false,
                "need_code": true,
                "error": "请输入提取码",
                "share": share_public_meta(&rec, now),
            }),
        );
    }
    if !rec.code_matches(code) {
        return ok_status(
            StatusCode::UNAUTHORIZED,
            json!({
                "ok": false,
                "need_code": true,
                "error": "提取码错误",
                "share": share_public_meta(&rec, now),
            }),
        );
    }
    let rel = if rec.is_dir {
        let rel_raw = q.get("path").map(String::as_str).unwrap_or("");
        match share_normalize_rel(rel_raw) {
            Ok(r) => r,
            Err(e) => return ApiError::new(StatusCode::BAD_REQUEST, e).into_response(),
        }
    } else {
        String::new()
    };
    let file_id = q.get("id").map(String::as_str).unwrap_or("");
    let target = match share_resolve_download_target(&st, &rec, &rel, file_id).await {
        Ok(t) => t,
        Err(e) => {
            return ok_status(
                StatusCode::NOT_FOUND,
                json!({"ok": false, "error": e}),
            );
        }
    };
    // HEAD 仅探测响应头，不消耗下载次数（避免下载器先发 HEAD 导致次数被提前用完）。
    if method == Method::HEAD {
        let mut clean_headers = headers.clone();
        clean_headers.remove(header::RANGE);
        return serve_share_target(&st, &rec, &target, &clean_headers, method).await;
    }
    let reserved = match st.shares.reserve_download(&rec.id) {
        Ok(r) => r,
        Err(crate::shares::ReserveError::Missing) => {
            return ok_status(
                StatusCode::NOT_FOUND,
                json!({"ok": false, "status": "missing", "error": "分享不存在或已被删除"}),
            );
        }
        Err(crate::shares::ReserveError::Expired) => {
            return ok_status(StatusCode::GONE, share_status_payload(&rec, now, "expired"));
        }
        Err(crate::shares::ReserveError::Exhausted) => {
            return ok_status(StatusCode::GONE, share_status_payload(&rec, now, "exhausted"));
        }
    };
    // 分享只提供整文件下载：移除 Range，避免一次下载被拆成多次计数或绕过次数限制。
    let mut clean_headers = headers.clone();
    clean_headers.remove(header::RANGE);
    let resp = serve_share_target(&st, &reserved, &target, &clean_headers, method).await;
    let status_code = resp.status();
    if !(status_code.is_success() || status_code.is_redirection()) {
        st.shares.release_download(&rec.id);
    }
    resp
}

async fn shares_list(State(st): State<Arc<AppState>>) -> Response {
    let now = crate::shares::now_ts();
    let rows = st.shares.list();
    let mut active = 0usize;
    let mut expired = 0usize;
    let mut exhausted = 0usize;
    let items: Vec<Value> = rows
        .iter()
        .map(|rec| {
            match rec.status_at(now) {
                "active" => active += 1,
                "expired" => expired += 1,
                "exhausted" => exhausted += 1,
                _ => {}
            }
            rec.to_json(now, true)
        })
        .collect();
    ok(json!({
        "ok": true,
        "items": items,
        "counts": {
            "total": rows.len(),
            "active": active,
            "expired": expired,
            "exhausted": exhausted,
        },
    }))
}

async fn shares_create(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let v = parse_body(&body)?;
    let account_id = json_i64(&v, "account_id", 0);
    let item_id = share_value_str(&v, "item_id");
    let name = json_str(&v, "name").trim().to_string();
    if item_id.is_empty() || name.is_empty() {
        return Err(bad("缺少分享项目信息"));
    }
    let is_dir = json_bool(&v, "is_dir", false);
    let size = json_i64(&v, "size", 0).max(0);
    let provider = share_provider_for_account(&st, account_id).to_string();
    if provider == "local" {
        local_relative_path(&st, &item_id).map_err(bad)?;
    }
    let account_name = json_str(&v, "account_name").trim().to_string();
    let path = json_str(&v, "path")
        .replace('\\', "/")
        .trim_matches('/')
        .to_string();
    let forever = json_bool(&v, "forever", false);
    let now = crate::shares::now_ts();
    let expires_at = if forever {
        0
    } else {
        let raw = json_i64(&v, "expires_in_seconds", 0);
        let secs = if raw <= 0 { 24 * 3600 } else { raw };
        let secs = secs.clamp(60, 3650 * 24 * 3600);
        now + secs
    };
    let access_code = json_str(&v, "access_code").trim().to_string();
    if access_code.chars().count() > 32 {
        return Err(bad("提取码长度不能超过 32 个字符"));
    }
    let max_downloads = json_i64(&v, "max_downloads", 0).clamp(0, 1_000_000);
    let rec = st.shares.insert(crate::shares::ShareRecord {
        id: String::new(),
        token: String::new(),
        provider,
        account_id,
        account_name,
        item_id,
        path,
        name: name.to_string(),
        is_dir,
        size,
        created_at: now,
        expires_at,
        access_code,
        max_downloads,
        download_count: 0,
        last_download_at: 0,
    });
    Ok(ok(json!({"ok": true, "share": rec.to_json(now, true)})))
}

async fn share_delete(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let v = parse_body(&body)?;
    let id = share_value_str(&v, "id");
    if id.is_empty() {
        return Err(bad("缺少分享记录 ID"));
    }
    let Some(removed) = st.shares.delete(&id) else {
        return Err(ApiError::new(StatusCode::NOT_FOUND, "分享记录不存在"));
    };
    Ok(ok(json!({
        "ok": true,
        "deleted": true,
        "id": removed.id,
        "name": removed.name,
    })))
}

async fn not_found(req: Request) -> Response {
    ApiError::new(
        StatusCode::NOT_FOUND,
        format!("未知路径 {} {}", req.method(), req.uri().path()),
    )
    .into_response()
}

fn replace_strm_key_in_tree(
    root: &FsPath,
    new_key: &str,
    base_url: &str,
    strm: &crate::strm_tasks::StrmService,
) -> usize {
    fn walk(
        dir: &FsPath,
        new_key: &str,
        base_url: &str,
        strm: &crate::strm_tasks::StrmService,
        count: &mut usize,
    ) {
        let Ok(entries) = std::fs::read_dir(dir) else { return };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                walk(&path, new_key, base_url, strm, count);
                continue;
            }
            if path.extension().and_then(|v| v.to_str()).unwrap_or_default() != "strm" {
                continue;
            }
            let Ok(bytes) = std::fs::read(&path) else { continue };
            let Ok(text) = String::from_utf8(bytes) else { continue };
            let Some(updated) = strm.rewrite_play_url(&text, new_key, base_url) else {
                continue;
            };
            if atomic_write(&path, updated.as_bytes(), None).is_ok() {
                *count += 1;
            }
        }
    }
    let mut replaced = 0usize;
    walk(root, new_key, base_url, strm, &mut replaced);
    replaced
}

fn replace_strm_base_in_tree(root: &FsPath, base_url: &str, _strm: &crate::strm_tasks::StrmService) -> usize {
    fn walk(dir: &FsPath, base_url: &str, count: &mut usize) {
        let Ok(entries) = std::fs::read_dir(dir) else { return };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                walk(&path, base_url, count);
                continue;
            }
            if path.extension().and_then(|value| value.to_str()).unwrap_or_default() != "strm" {
                continue;
            }
            let Ok(bytes) = std::fs::read(&path) else { continue };
            let Ok(text) = String::from_utf8(bytes) else { continue };
            let line = text.trim().lines().next().unwrap_or("").trim();
            if line.is_empty() {
                continue;
            }
            let marker = line.find("/api/strm/play/").or_else(|| line.find("/api/play/stream"));
            let Some(marker) = marker else { continue };
            let suffix = line[marker..].trim_start_matches('/');
            let updated = format!("{}/{}\n", base_url.trim_end_matches('/'), suffix);
            if updated.trim() != line && atomic_write(&path, updated.as_bytes(), None).is_ok() {
                *count += 1;
            }
        }
    }
    let mut replaced = 0usize;
    walk(root, base_url, &mut replaced);
    replaced
}
fn cleanup_allowed_for_account(st: &AppState, account_id: i64) -> bool {
    let selected = st.state.get_setting("cleanup_accounts", json!([]));
    let ids: Vec<i64> = match selected {
        Value::Array(items) => items
            .iter()
            .map(|v| {
                v.as_i64().or_else(|| v.as_str().and_then(|s| s.parse().ok())).unwrap_or(0)
            })
            .collect(),
        Value::String(raw) => raw
            .split(|c: char| c == ',' || c.is_whitespace())
            .filter_map(|s| s.trim().parse::<i64>().ok())
            .collect(),
        _ => Vec::new(),
    };
    ids.is_empty() || ids.contains(&account_id)
}

// ---------------------------------------------------------------- pages
async fn serve_file(st: &AppState, rel: &str, ctype: &str) -> Response {
    let path = FsPath::new(&st.cfg.ui_dir).join(rel);
    match tokio::fs::read(&path).await {
        Ok(bytes) => {
            let mut resp = (StatusCode::OK, Body::from(bytes)).into_response();
            if let Ok(value) = HeaderValue::from_str(ctype) {
                resp.headers_mut().insert(header::CONTENT_TYPE, value);
            }
            resp.headers_mut().insert(header::CACHE_CONTROL, HeaderValue::from_static("no-cache"));
            resp
        }
        Err(e) => ApiError::new(StatusCode::INTERNAL_SERVER_ERROR, format!("页面缺失({rel}):{e}")).into_response(),
    }
}

async fn index_page(State(st): State<Arc<AppState>>) -> Response {
    serve_file(&st, "index.html", "text/html; charset=utf-8").await
}

async fn player_page(State(st): State<Arc<AppState>>) -> Response {
    serve_file(&st, "player.html", "text/html; charset=utf-8").await
}

async fn native_page(State(st): State<Arc<AppState>>) -> Response {
    serve_file(&st, "native.html", "text/html; charset=utf-8").await
}

async fn userscript_page(State(st): State<Arc<AppState>>) -> Response {
    let path = FsPath::new(&st.cfg.ui_dir).join("userscript").join("latest.user.js");
    let text = match tokio::fs::read_to_string(&path).await {
        Ok(t) => t,
        Err(e) => return ApiError::new(StatusCode::NOT_FOUND, format!("油猴脚本缺失:{e}")).into_response(),
    };
    let html = format!(
        "<!doctype html><html><head><meta charset='utf-8'><title>Ark-push 油猴脚本</title></head><body style='font-family:sans-serif;padding:24px'><h2>Ark-push 油猴脚本</h2><p>点击安装/更新：</p><p><a href='/userscript/latest.user.js'>latest.user.js</a></p><pre style='white-space:pre-wrap;max-height:60vh;overflow:auto;background:#111;color:#ddd;padding:12px'>{}</pre></body></html>",
        html_escape(&text.chars().take(2000).collect::<String>())
    );
    (StatusCode::OK, [(header::CONTENT_TYPE, "text/html; charset=utf-8")], html).into_response()
}

async fn userscript_latest(State(st): State<Arc<AppState>>) -> Response {
    let path = FsPath::new(&st.cfg.ui_dir).join("userscript").join("latest.user.js");
    match tokio::fs::read(&path).await {
        Ok(bytes) => (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "application/javascript; charset=utf-8")],
            bytes,
        )
            .into_response(),
        Err(e) => ApiError::new(StatusCode::NOT_FOUND, format!("油猴脚本缺失:{e}")).into_response(),
    }
}

async fn hls_script(State(st): State<Arc<AppState>>) -> Response {
    let path = FsPath::new(&st.cfg.ui_dir).join("hls.min.js");
    match tokio::fs::read(&path).await {
        Ok(bytes) => {
            let mut resp = (StatusCode::OK, Body::from(bytes)).into_response();
            resp.headers_mut().insert(header::CONTENT_TYPE, HeaderValue::from_static("application/javascript; charset=utf-8"));
            resp.headers_mut().insert(header::CACHE_CONTROL, HeaderValue::from_static("public, max-age=86400"));
            resp
        }
        Err(e) => ApiError::new(StatusCode::INTERNAL_SERVER_ERROR, format!("HLS 播放器缺失:{e}")).into_response(),
    }
}

async fn mpegts_script(State(st): State<Arc<AppState>>) -> Response {
    let path = FsPath::new(&st.cfg.ui_dir).join("mpegts.min.js");
    match tokio::fs::read(&path).await {
        Ok(bytes) => {
            let mut resp = (StatusCode::OK, Body::from(bytes)).into_response();
            resp.headers_mut().insert(header::CONTENT_TYPE, HeaderValue::from_static("application/javascript; charset=utf-8"));
            resp.headers_mut().insert(header::CACHE_CONTROL, HeaderValue::from_static("public, max-age=86400"));
            resp
        }
        Err(e) => ApiError::new(StatusCode::INTERNAL_SERVER_ERROR, format!("TS 播放器缺失:{e}")).into_response(),
    }
}

async fn plugin_sdk(State(st): State<Arc<AppState>>) -> Response {
    serve_file(&st, "plugin-sdk.js", "application/javascript; charset=utf-8").await
}

// ---------------------------------------------------------------- auth
async fn health() -> Response {
    ok(json!({"ok": true, "service": "ark-push"}))
}

async fn auth_login(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let body = parse_body(&body)?;
    let username = json_str(&body, "username");
    let password = body.get("password").and_then(Value::as_str).unwrap_or("");
    let wait = st.auth.locked_remaining("");
    if wait > 0 {
        return Ok(ok_status(
            StatusCode::TOO_MANY_REQUESTS,
            json!({"ok": false, "error": format!("登录失败次数过多,请 {wait} 秒后再试")}),
        ));
    }
    let Some(token) = st.auth.login(&username, password, "") else {
        return Ok(ok_status(
            StatusCode::UNAUTHORIZED,
            json!({"ok": false, "error": "账号或密码错误"}),
        ));
    };
    let mut resp = ok(json!({
        "ok": true,
        "username": st.auth.username(),
        "default_password": st.auth.using_default_password(),
        "token": token,
    }));
    resp.headers_mut().insert(
        header::SET_COOKIE,
        HeaderValue::from_str(&format!(
            "lps_session={token}; Path=/; HttpOnly; SameSite=Lax; Max-Age=604800"
        ))
        .unwrap(),
    );
    Ok(resp)
}

async fn auth_logout(State(st): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    let q: HashMap<String, String> = HashMap::new();
    if let Some(token) = token_from_headers(&headers, q.get("token").map(String::as_str)) {
        st.auth.logout(&token);
    }
    let mut resp = ok(json!({"ok": true}));
    resp.headers_mut().insert(
        header::SET_COOKIE,
        HeaderValue::from_static("lps_session=; Path=/; HttpOnly; Max-Age=0"),
    );
    resp
}

async fn auth_session(State(st): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    let token = token_from_headers(&headers, None);
    let authenticated = st.auth.check(token.as_deref());
    ok(json!({
        "ok": true,
        "authenticated": authenticated,
        "login_required": !authenticated,
        "username": if authenticated { st.auth.username() } else { String::new() },
        "default_password": authenticated && st.auth.using_default_password(),
    }))
}

async fn auth_update(State(st): State<Arc<AppState>>, headers: HeaderMap, body: Bytes) -> ApiResult {
    let body = parse_body(&body)?;
    let token = token_from_headers(&headers, None);
    if !st.auth.check(token.as_deref()) {
        return Ok(ok_status(
            StatusCode::UNAUTHORIZED,
            json!({"ok": false, "error": "未登录或会话已过期", "login_required": true}),
        ));
    }
    let current = body.get("current_password").and_then(Value::as_str).unwrap_or("");
    if current.is_empty() || !st.auth.verify(&st.auth.username(), current) {
        return Ok(ok_status(
            StatusCode::FORBIDDEN,
            json!({"ok": false, "error": "当前密码校验失败"}),
        ));
    }
    let new_user = body.get("username").and_then(Value::as_str).unwrap_or("").trim();
    let new_pwd = body.get("new_password").and_then(Value::as_str).unwrap_or("");
    if !new_user.is_empty() && !(1..=40).contains(&new_user.chars().count()) {
        return Err(bad("用户名长度需在 1 ~ 40 字符"));
    }
    if !new_pwd.is_empty() && new_pwd.chars().count() < 5 {
        return Err(bad("新密码至少 5 位"));
    }
    if new_user.is_empty() && new_pwd.is_empty() {
        return Err(bad("没有要修改的内容"));
    }
    st.auth.set_credentials(
        if new_user.is_empty() { None } else { Some(new_user) },
        if new_pwd.is_empty() { None } else { Some(new_pwd) },
    );
    if let Some(token) = token {
        st.auth.logout(&token);
    }
    let mut resp = ok(json!({"ok": true, "username": st.auth.username(), "relogin": true}));
    resp.headers_mut().insert(
        header::SET_COOKIE,
        HeaderValue::from_static("lps_session=; Path=/; HttpOnly; Max-Age=0"),
    );
    Ok(resp)
}

fn session_authed(st: &AppState, headers: &HeaderMap) -> bool {
    let token = token_from_headers(headers, None);
    st.auth.check(token.as_deref())
}

async fn auth_apikey_get(State(st): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    if !session_authed(&st, &headers) {
        return ok_status(
            StatusCode::UNAUTHORIZED,
            json!({"ok": false, "error": "未登录或会话已过期", "login_required": true}),
        );
    }
    ok(st.auth.api_key_info())
}

async fn auth_apikey_post(
    State(st): State<Arc<AppState>>,
    headers: HeaderMap,
    body: Bytes,
) -> ApiResult {
    if !session_authed(&st, &headers) {
        return Ok(ok_status(
            StatusCode::UNAUTHORIZED,
            json!({"ok": false, "error": "未登录或会话已过期", "login_required": true}),
        ));
    }
    let v = parse_body(&body)?;
    let action = json_str(&v, "action").to_lowercase();
    let id = json_str(&v, "id");
    let name = json_str(&v, "name");
    let info = match action.as_str() {
        "create" | "generate" => {
            let custom = v
                .get("key")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty());
            st.auth
                .create_api_key(&name, custom)
                .map_err(|e| bad(e))?
        }
        "update" => {
            if id.trim().is_empty() {
                return Err(bad("缺少 API Key id"));
            }
            let key = v.get("key").and_then(Value::as_str);
            let name_opt = v.get("name").and_then(Value::as_str);
            let enabled = v.get("enabled").map(|x| bool_from(Some(x), true));
            st.auth
                .update_api_key(&id, name_opt, key, enabled)
                .map_err(|e| bad(e))?
        }
        "set" => {
            let key = v.get("key").and_then(Value::as_str);
            if !id.trim().is_empty() {
                st.auth
                    .update_api_key(&id, v.get("name").and_then(Value::as_str), key, None)
                    .map_err(|e| bad(e))?
            } else if st
                .auth
                .api_key_info()
                .get("count")
                .and_then(Value::as_u64)
                .unwrap_or(0)
                == 0
            {
                st.auth.create_api_key(&name, key).map_err(|e| bad(e))?
            } else {
                let first_id = st.auth.first_api_key_id().unwrap_or_default();
                st.auth
                    .update_api_key(&first_id, None, key, None)
                    .map_err(|e| bad(e))?
            }
        }
        "enable" | "disable" => {
            let enable = action == "enable";
            let target_id = if id.trim().is_empty() {
                st.auth
                    .first_api_key_id()
                    .ok_or_else(|| bad("尚未生成 API Key"))?
            } else {
                id
            };
            st.auth
                .update_api_key(&target_id, None, None, Some(enable))
                .map_err(|e| bad(e))?
        }
        "delete" => {
            if id.trim().is_empty() {
                let count = st
                    .auth
                    .api_key_info()
                    .get("count")
                    .and_then(Value::as_u64)
                    .unwrap_or(0);
                if count > 1 {
                    return Err(bad("请指定要删除的 API Key id"));
                }
                st.auth.delete_all_api_keys();
                st.auth.api_key_info()
            } else {
                st.auth.delete_api_key_by_id(&id).map_err(|e| bad(e))?
            }
        }
        "" => {
            if let Some(key) = v.get("key").and_then(Value::as_str) {
                let first_id = st.auth.first_api_key_id();
                if let Some(first_id) = first_id {
                    st.auth
                        .update_api_key(&first_id, None, Some(key), None)
                        .map_err(|e| bad(e))?
                } else {
                    st.auth.create_api_key(&name, Some(key)).map_err(|e| bad(e))?
                }
            } else if let Some(enabled) = v.get("enabled") {
                let first_id = st
                    .auth
                    .first_api_key_id()
                    .ok_or_else(|| bad("尚未生成 API Key"))?;
                st.auth
                    .update_api_key(&first_id, None, None, Some(bool_from(Some(enabled), true)))
                    .map_err(|e| bad(e))?
            } else {
                return Err(bad("缺少 action"));
            }
        }
        _ => {
            return Err(bad(
                "不支持的 action，仅支持 create/update/set/enable/disable/delete",
            ))
        }
    };
    Ok(ok(info))
}

async fn auth_apikey_delete(State(st): State<Arc<AppState>>, headers: HeaderMap) -> ApiResult {
    if !session_authed(&st, &headers) {
        return Ok(ok_status(
            StatusCode::UNAUTHORIZED,
            json!({"ok": false, "error": "未登录或会话已过期", "login_required": true}),
        ));
    }
    st.auth.delete_all_api_keys();
    Ok(ok(st.auth.api_key_info()))
}

// ---------------------------------------------------------------- search
async fn search_handler(State(st): State<Arc<AppState>>, method: Method, q: Query<HashMap<String, String>>, body: Bytes) -> ApiResult {
    let mut payload = if method == Method::POST {
        let v = parse_body(&body)?;
        let mut m = Map::new();
        for key in [
            "q", "limit", "offset", "filter", "sort", "facets", "attributesToRetrieve",
            "attributesToHighlight", "attributesToCrop", "cropLength", "highlightPreTag",
            "highlightPostTag", "matchingStrategy", "showRankingScore", "distinct",
        ] {
            if let Some(v) = v.get(key) {
                m.insert(key.to_string(), v.clone());
            }
        }
        Value::Object(m)
    } else {
        let mut m = Map::new();
        for (k, v) in &q.0 {
            if !v.is_empty() {
                m.insert(k.clone(), Value::String(v.clone()));
            }
        }
        Value::Object(m)
    };
    if payload.get("limit").is_none() {
        payload["limit"] = json!(20);
    }
    if payload.get("attributesToRetrieve").is_none() {
        payload["attributesToRetrieve"] = json!([
            "id", "title", "path", "year", "type", "netdisk", "poster", "actors",
            "genres", "code", "season", "episode", "has_nfo"
        ]);
    }
    let result = st.search.search(&payload);
    Ok(ok(json!({"ok": true, "result": result})))
}

// ---------------------------------------------------------------- stats/settings
async fn stats(State(st): State<Arc<AppState>>) -> Response {
    ok(json!({
        "ok": true,
        "state": st.state.summary(),
        "link_115": true,
        "link_enabled": st.cfg.link_enabled,
        "sync_interval_min": st.cfg.sync_interval_min,
        "index_alias": "embedded",
        "pending": st.pending.counts(),
        "index": st.search.stats(),
        "meili": {"status": "embedded", "backend": "embedded"},
        "port": st.cfg.http_port,
    }))
}

async fn dashboard(State(st): State<Arc<AppState>>) -> Response {
    let driver = effective_storage_driver(&st);
    let native115 = st.pan115.status();
    let native_connected = st.pan115.is_connected();

    let mut accounts = if driver == "115" {
        vec![json!({
            "id": "native115",
            "name": "115 网页 Cookie",
            "driver_type": "115_open",
            "is_active": true,
            "is_default": true,
            "auth_status": if native_connected { "active" } else { "token_expired" },
            "config": "{\"download_mode\":\"redirect\"}",
            "native": true,
        })]
    } else {
        Vec::new()
    };

    // 多平台账号来自内置/外置存储引擎。仪表盘只做只读聚合，
    // 3 秒拿不到就保留本地账号，避免仪表盘被远端慢接口拖住。
    let st2 = st.clone();
    let fetched = tokio::time::timeout(Duration::from_secs(3), async move {
        let client = storage_client(&st2).await.ok()?;
        client
            .request(Method::GET, "/api/admin/accounts", None, None)
            .await
            .ok()
    })
    .await;
    if let Ok(Some(data)) = fetched {
        if let Some(list) = data
            .as_array()
            .or_else(|| data.get("data").and_then(Value::as_array))
        {
            for account in list {
                accounts.push(account.clone());
            }
        }
    }
    if let Some(local) = local_status_json(&st).get("account").cloned() {
        accounts.push(local);
    }

    let tasks = st.strm.list();
    let strm_enabled = tasks.iter().filter(|t| t.enabled).count();
    let strm_ok = tasks.iter().filter(|t| t.last_status == "ok").count();
    let strm_partial = tasks.iter().filter(|t| t.last_status == "partial").count();
    let strm_files: i64 = tasks
        .iter()
        .filter_map(|t| t.last_report.get("files").and_then(Value::as_i64))
        .sum();
    let strm_last_run = tasks.iter().map(|t| t.last_run).max().unwrap_or(0);

    let (emby_enabled, emby_items) = st.media_proxy.emby_snapshot();
    let (fnos_enabled, fnos_cfg) = st.media_proxy.fnos_snapshot();
    let emby_running = emby_items
        .iter()
        .filter(|cfg| st.media_proxy.emby_runtime(cfg).0)
        .count();
    let fnos_running = st.media_proxy.fnos_runtime(&fnos_cfg).0;
    let proxy_enabled = emby_enabled as i64 + fnos_enabled as i64;

    let state_writable = std::fs::metadata(&st.cfg.state_dir)
        .map(|m| !m.permissions().readonly())
        .unwrap_or(false);
    let search_stats = st.search.stats();
    let actors = st.actors.cache_status();
    let pending = st.pending.counts();

    ok(json!({
        "ok": true,
        "accounts": accounts,
        "storage": {
            "driver": driver,
            "native115_connected": native_connected,
            "native115": native115,
        },
        "index": search_stats,
        "actors": actors,
        "pending": pending,
        "strm": {
            "total": tasks.len(),
            "enabled": strm_enabled,
            "ok": strm_ok,
            "partial": strm_partial,
            "files": strm_files,
            "last_run": strm_last_run,
        },
        "proxy": {
            "enabled": proxy_enabled,
            "total": 2,
            "emby": {
                "enabled": emby_enabled,
                "count": emby_items.len(),
                "running": emby_running,
                "port": emby_items
                    .first()
                    .map(|cfg| cfg.proxy_port.clone())
                    .unwrap_or_default(),
            },
            "fnos": {
                "enabled": fnos_enabled,
                "running": fnos_running,
                "port": fnos_cfg.proxy_port,
            },
        },
        "runtime": {
            "version": env!("CARGO_PKG_VERSION"),
            "build": std::env::var("ARKPUSH_BUILD").unwrap_or_default(),
            "started_at": st.started_at,
            "state_dir": st.cfg.state_dir,
            "state_writable": state_writable,
            "ffmpeg": crate::ffmpeg::which(&st.cfg.state_dir).is_some(),
            "playback_mode": st.playback.mode(),
            "search_backend": search_stats.get("backend").cloned().unwrap_or(json!("embedded")),
        },
        "strm_base_url": st.strm.base_url(),
        "strm_auto_detect_enabled": st.state.get_bool("strm_auto_detect_enabled", Some(true)).unwrap_or(true),
    }))
}

async fn config(State(st): State<Arc<AppState>>) -> Response {
    let (url, user, _) = st.pool.creds();
    ok(json!({
        "ok": true,
        "version": env!("CARGO_PKG_VERSION"),
        "build": std::env::var("ARKPUSH_BUILD").unwrap_or_default(),
        "started_at": st.started_at,
        "litepan_url": url,
        "litepan_username": user,
        "embedded_engine": st.cfg.embedded_engine,
        "link_115": true,
        "index_alias": "embedded",
        "http_port": st.cfg.http_port,
    }))
}

async fn get_settings(State(st): State<Arc<AppState>>) -> Response {
    ok(json!({
        "ok": true,
        "link_115": true,
        "link_115_env": true,
        "cache_dir": cache_dir(&st),
        "cache_dir_default": st.cfg.cache_dir_resolved(),
        "avatar_dir": avatar_dir(&st),
        "avatar_dir_default": st.cfg.avatar_dir_resolved(),
        "theme_color": st.state.get_str("theme_color", "liquid"),
        "player_default_muted": st.state.get_bool("player_default_muted", Some(true)).unwrap_or(true),
        "player_default_volume": st.state.get_setting("player_default_volume", json!(80)).as_i64().unwrap_or(80).clamp(0, 100),
        "cli_enabled": st.state.get_bool("cli_enabled", Some(true)).unwrap_or(true),
        "cleanup_accounts": st.state.get_setting("cleanup_accounts", json!([])),
        "ark_actor_roots": st.state.get_setting("ark_actor_roots", json!([])),
        "storage_driver": effective_storage_driver(&st),
        "playback_mode": st.playback.mode(),
        "strm_base_url": st.strm.base_url(),
        "strm_auto_detect_enabled": st.state.get_bool("strm_auto_detect_enabled", Some(true)).unwrap_or(true),
        "strm_signature_enabled": st.strm.signature_enabled(),
        "strm_default_scan_interval": st.strm.default_scan_interval_minutes(),
        "strm_default_extensions": st.state.get_str("strm_default_extensions", "mp4;mkv;avi;mov;wmv;flv;ts;m2ts;mpg;mpeg;webm;m4v;iso;rmvb;mp3;flac;aac;wav;m4a"),
        "strm_task_concurrency": st.strm.task_concurrency(),
        "strm_iso_filename_enabled": st.strm.iso_filename_enabled(),
        "strm_min_file_size_mb": st.state.get_setting("strm_min_file_size_mb", json!(0)),
        "strm_conflict_policy": st.state.get_str("strm_conflict_policy", "size_desc"),
        "pan115": st.pan115.status(),
        "emby_proxy_enabled": st.state.get_bool("emby_proxy_enabled", Some(false)).unwrap_or(false),
        "emby_proxy_configs": st.media_proxy.emby_snapshot().1.iter().map(|cfg| json!({
            "id": cfg.id.clone(),
            "name": cfg.name.clone(),
            "emby_url": cfg.emby_url.clone(),
            "api_key_set": !cfg.api_key.is_empty(),
            "proxy_port": cfg.proxy_port.clone(),
            "direct_strm_clients": cfg.direct_strm_clients.clone(),
        })).collect::<Vec<_>>(),
        "emby_proxy_port": st.state.get_str("emby_proxy_port", ""),
        "emby_url": st.state.get_str("emby_url", ""),
        "emby_api_key_set": !st.state.get_str("emby_api_key", "").is_empty(),
        "emby_direct_strm_clients": st.state.get_str("emby_direct_strm_clients", ""),
        "fnos_proxy_enabled": st.state.get_bool("fnos_proxy_enabled", Some(false)).unwrap_or(false),
        "fnos_proxy_name": st.state.get_str("fnos_proxy_name", "飞牛影视"),
        "fnos_proxy_port": st.state.get_str("fnos_proxy_port", ""),
        "fnos_url": st.state.get_str("fnos_url", ""),
        "fnos_api_key_set": !st.state.get_str("fnos_api_key", "").is_empty(),
        "fnos_direct_strm_clients": st.state.get_str("fnos_direct_strm_clients", ""),
        "fnos_strm_path_maps": st.state.get_str("fnos_strm_path_maps", ""),
    }))
}

async fn post_settings(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let body = parse_body(&body)?;
    let mut patch = Map::new();
    if body.get("link_115").is_some() {
        patch.insert("link_115".into(), json!(true));
    }
    for key in ["cleanup_accounts", "ark_actor_roots"] {
        if let Some(v) = body.get(key) {
            if !v.is_array() {
                return Err(bad(format!("{key} 需为数组")));
            }
            patch.insert(key.into(), v.clone());
        }
    }
    for key in ["cache_dir", "avatar_dir"] {
        if let Some(v) = body.get(key) {
            let raw = v.as_str().unwrap_or("").trim().to_string();
            if !raw.is_empty() && !raw.starts_with('/') {
                return Err(bad(format!("{key} 必须是容器内绝对路径(以 / 开头)")));
            }
            if !raw.is_empty() {
                let _ = std::fs::create_dir_all(&raw);
            }
            patch.insert(key.into(), if raw.is_empty() { Value::Null } else { Value::String(raw) });
        }
    }
    for key in [
        "playback_mode",
        "strm_base_url",
        "emby_proxy_port",
        "emby_url",
        "emby_direct_strm_clients",
        "fnos_proxy_port",
        "fnos_url",
        "fnos_direct_strm_clients",
        "fnos_strm_path_maps",
    ] {
        if let Some(v) = body.get(key) {
            let raw = v.as_str().unwrap_or("").trim().to_string();
            if key == "playback_mode" && raw != "redirect" && raw != "proxy" {
                return Err(bad("playback_mode 仅支持 redirect/proxy"));
            }
            patch.insert(key.into(), Value::String(raw));
        }
    }
    if let Some(v) = body.get("theme_color") {
        let raw = v.as_str().unwrap_or("").trim().to_lowercase();
        let allowed = ["blue", "teal", "violet", "orange", "rose", "green", "graphite", "graywhite", "frosted", "liquid"];
        if !allowed.contains(&raw.as_str()) {
            return Err(bad("未知的主题颜色"));
        }
        patch.insert("theme_color".into(), Value::String(raw));
    }
    if let Some(v) = body.get("player_default_muted") {
        patch.insert(
            "player_default_muted".into(),
            Value::Bool(bool_from(Some(v), true)),
        );
    }
    if let Some(v) = body.get("player_default_volume") {
        let raw = v
            .as_i64()
            .or_else(|| v.as_str().and_then(|s| s.trim().parse::<i64>().ok()))
            .ok_or_else(|| bad("player_default_volume 需为整数"))?;
        if !(0..=100).contains(&raw) {
            return Err(bad("默认音量需在 0 ~ 100 之间"));
        }
        patch.insert("player_default_volume".into(), json!(raw));
    }
    for key in ["emby_proxy_enabled", "fnos_proxy_enabled", "cli_enabled"] {
        if let Some(v) = body.get(key) {
            patch.insert(key.into(), Value::Bool(bool_from(Some(v), false)));
        }
    }
    for key in ["strm_signature_enabled", "strm_iso_filename_enabled"] {
        if let Some(v) = body.get(key) {
            patch.insert(key.into(), Value::Bool(bool_from(Some(v), false)));
        }
    }
    if let Some(v) = body.get("strm_auto_detect_enabled") {
        patch.insert("strm_auto_detect_enabled".into(), Value::Bool(bool_from(Some(v), true)));
    }
    for (key, min, max) in [
        ("strm_default_scan_interval", 1i64, 1440i64),
        ("strm_task_concurrency", 1, 10),
        ("strm_min_file_size_mb", 0, 10240),
    ] {
        if let Some(v) = body.get(key) {
            let raw = v
                .as_i64()
                .or_else(|| v.as_str().and_then(|s| s.trim().parse::<i64>().ok()))
                .ok_or_else(|| bad(format!("{key} 需为整数")))?;
            if raw < min || raw > max {
                return Err(bad(format!("{key} 需在 {min}-{max} 之间")));
            }
            patch.insert(key.into(), json!(raw));
        }
    }
    if let Some(raw) = body.get("strm_default_extensions").and_then(Value::as_str) {
        let normalized = raw
            .split([';', ',', '\n', ' '])
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|s| s.trim_start_matches('.').to_ascii_lowercase())
            .collect::<Vec<_>>()
            .join(";");
        patch.insert("strm_default_extensions".into(), Value::String(normalized));
    }
    if let Some(raw) = body.get("strm_conflict_policy").and_then(Value::as_str) {
        let value = match raw {
            "size_desc" | "size_asc" | "name_asc" => raw,
            _ => return Err(bad("strm_conflict_policy 仅支持 size_desc/size_asc/name_asc")),
        };
        patch.insert("strm_conflict_policy".into(), Value::String(value.to_string()));
    }
    for key in ["emby_api_key", "fnos_api_key"] {
        if let Some(v) = body.get(key).and_then(Value::as_str) {
            let raw = v.trim();
            if !raw.is_empty() {
                patch.insert(key.into(), Value::String(raw.to_string()));
            }
        }
    }
    if let Some(v) = body.get("storage_driver").and_then(Value::as_str) {
        if v == "115" || v == "litepan" {
            patch.insert("storage_driver".into(), Value::String(v.to_string()));
        }
    }
    if patch.is_empty() {
        return Err(bad("没有可识别的设置项"));
    }
    st.state.set_settings(patch);
    let media_proxy = st.media_proxy.clone();
    tokio::spawn(async move { media_proxy.reload().await });
    Ok(get_settings(State(st)).await)
}

fn cache_dir(st: &AppState) -> String {
    let v = st.state.get_str("cache_dir", "");
    if v.is_empty() { st.cfg.cache_dir_resolved() } else { v }
}

fn avatar_dir(st: &AppState) -> String {
    let v = st.state.get_str("avatar_dir", "");
    if v.is_empty() { st.cfg.avatar_dir_resolved() } else { v }
}

// ---------------------------------------------------------------- push/jobs
async fn push(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    submit_push(st, body, true).await
}

async fn lp_offline(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    submit_push(st, body, false).await
}

async fn submit_push(st: Arc<AppState>, body: Bytes, gate: bool) -> ApiResult {
    let _ = gate;
    let mut payload = parse_body(&body)?;
    for (field, key) in [
        ("litepan_url", "litepan_url"),
        ("username", "litepan_username"),
        ("password", "litepan_password"),
    ] {
        if payload.get(field).and_then(Value::as_str).map(str::is_empty).unwrap_or(true) {
            let saved = st.state.get_str(key, "");
            if !saved.is_empty() {
                payload[field] = Value::String(saved);
            }
        }
    }
    let has_pwd = payload.get("password").and_then(Value::as_str).map(|s| !s.is_empty()).unwrap_or(false);
    let storage_account_id = payload.get("account_id").and_then(Value::as_i64).unwrap_or(0);
    let has_push_target = native_active_payload(&st, &payload)
        || storage_account_id > 0
        || has_pwd
        || st.cfg.push_allow_anon;
    if !has_push_target {
        let mut has_default_account = false;
        if let Ok(Ok(client)) = tokio::time::timeout(
            Duration::from_secs(8),
            st.pool.client_for(&Value::Null),
        )
        .await
        {
            if let Ok(Ok(account)) =
                tokio::time::timeout(Duration::from_secs(8), client.pick_account(None)).await
            {
                has_default_account = account
                    .get("id")
                    .and_then(Value::as_i64)
                    .unwrap_or(0)
                    > 0;
            }
        }
        if !has_default_account {
            return Ok(ok_status(
                StatusCode::UNAUTHORIZED,
                json!({
                    "ok": false,
                    "error": "没有可用的存储账号，请先在容器「存储账号」添加并连接网盘账号"
                }),
            ));
        }
    }
    if payload.get("urls").is_none() && payload.get("url").is_none() && payload.get("magnet").is_none() {
        return Err(bad("缺少 urls/magnet"));
    }
    let job = st.jobs.create(&payload);
    let id = job.get("id").and_then(Value::as_str).unwrap_or("").to_string();
    let st2 = st.clone();
    let payload2 = payload.clone();
    let job_id = id.clone();
    tokio::spawn(async move {
        run_push(st2, &job_id, payload2).await;
    });
    Ok(ok_status(
        StatusCode::ACCEPTED,
        json!({"ok": true, "id": id, "state": "pending", "poll": format!("/api/push/{id}")}),
    ))
}

fn urls_from(payload: &Value) -> Vec<String> {
    let raw = payload
        .get("urls")
        .or_else(|| payload.get("url"))
        .or_else(|| payload.get("magnet"));
    match raw {
        Some(Value::String(s)) => vec![s.trim().to_string()].into_iter().filter(|s| !s.is_empty()).collect(),
        Some(Value::Array(a)) => a.iter().filter_map(Value::as_str).map(|s| s.trim().to_string()).filter(|s| !s.is_empty()).collect(),
        _ => Vec::new(),
    }
}

pub async fn run_push(st: Arc<AppState>, job_id: &str, payload: Value) {
    st.jobs.update(job_id, json!({"state": "running"}));
    match push_chain(&st, job_id, &payload).await {
        Ok(result) => {
            st.jobs.update(job_id, json!({"state": "done", "result": result}));
            tracing::info!("[job {job_id}] done");
        }
        Err(e) => {
            st.jobs.update(job_id, json!({"state": "error", "error": e.to_string()}));
            tracing::error!("[job {job_id}] failed: {e}");
        }
    }
}

async fn push_chain(st: &Arc<AppState>, job_id: &str, payload: &Value) -> Result<Value, String> {
    let urls = urls_from(payload);
    if urls.is_empty() {
        return Err("urls 为空".into());
    }
    if native_active_payload(st, payload) {
        return push_chain_native(st, job_id, payload, urls).await;
    }
    let mut target_path = payload
        .get("target_path")
        .or_else(|| payload.get("target_display_path"))
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_string();
    if !target_path.is_empty() && !target_path.starts_with('/') {
        target_path = format!("/{target_path}");
    }
    let file_name = payload.get("file_name").and_then(Value::as_str).unwrap_or("").trim().to_string();
    let account_id = payload
        .get("account_id")
        .and_then(Value::as_i64)
        .filter(|id| *id > 0);
    let provider_kind = payload.get("provider_kind").and_then(Value::as_str).map(str::to_string);
    let client = st.pool.client_for(payload).await.map_err(|e| e.to_string())?;
    st.jobs.step(job_id, "login", "ok", &client.base);
    let account = client
        .pick_account(account_id)
        .await
        .map_err(|e| e.to_string())?;
    let aid = account.get("id").and_then(Value::as_i64).unwrap_or(0);
    st.jobs.step(job_id, "account", "ok", &format!("{aid}:{}", account.get("name").and_then(Value::as_str).unwrap_or("")));
    let caps = client.offline_capabilities(aid).await.unwrap_or_else(|_| json!({}));
    let kind = provider_kind.or_else(|| provider_from_caps(&caps));
    st.jobs.step(job_id, "capabilities", "ok", &format!("provider_kind={}", kind.clone().unwrap_or_else(|| "default".into())));

    let mut target_parent_id = payload.get("target_parent_id").and_then(Value::as_str).map(str::to_string);
    if !target_path.is_empty() && target_path != "/" && target_parent_id.as_deref().unwrap_or("").is_empty() {
        let create = payload.get("create_dirs").map(|v| bool_from(Some(v), true)).unwrap_or(true);
        match client.resolve_dir(aid, &target_path, create).await {
            Ok(res) => {
                target_parent_id = res.get("parent_id").and_then(Value::as_str).map(str::to_string).filter(|s| !s.is_empty());
                if let Some(p) = res.get("path").and_then(Value::as_str) {
                    if !p.is_empty() {
                        target_path = p.to_string();
                    }
                }
                st.jobs.step(job_id, "resolve", "ok", &format!("{target_path} -> {}", target_parent_id.clone().unwrap_or_default()));
            }
            Err(e) => {
                st.jobs.step(job_id, "resolve", "warn", &e.to_string());
                target_parent_id = None;
            }
        }
    }

    let submitted = client
        .add_offline_urls(
            &urls,
            aid,
            kind.as_deref(),
            if target_path.is_empty() { None } else { Some(&target_path) },
            target_parent_id.as_deref(),
            if file_name.is_empty() { None } else { Some(&file_name) },
        )
        .await;
    let mut task_ids: Vec<String> = Vec::new();
    match submitted {
        Ok(v) => {
            task_ids = task_ids_from(&v);
            st.jobs.step(job_id, "submit", "ok", &format!("任务 {}", task_ids.join(", ")));
        }
        Err(e) => {
            let msg = e.to_string();
            if msg.contains("10008") || msg.contains("任务已存在") {
                task_ids = reuse_existing_offline(&client, st, job_id, &urls, aid, target_parent_id.as_deref()).await?;
            } else {
                return Err(msg);
            }
        }
    }

    let organize = payload.get("organize").map(|v| bool_from(Some(v), false)).unwrap_or(false);
    let opts = payload.get("organize_opts").cloned().unwrap_or_else(|| json!({}));
    let opts_json = if opts.as_object().map(|m| !m.is_empty()).unwrap_or(false) {
        serde_json::to_string(&opts).unwrap_or_default()
    } else {
        String::new()
    };
    let mut registered = Vec::new();
    for url in &urls {
        let name = if urls.len() == 1 && !file_name.is_empty() {
            file_name.clone()
        } else {
            name_from_url(url)
        };
        let id = st
            .pending
            .add(aid, &target_path, &name, 0, url, job_id, organize, &opts_json)
            .map_err(|e| e.to_string())?;
        registered.push(json!({"id": id, "file_name": name, "path": target_path}));
    }
    st.jobs.step(job_id, "register", "ok", &format!("已登记 {} 个待生成项", registered.len()));

    let reg_ids: Vec<i64> = registered.iter().filter_map(|r| r.get("id").and_then(Value::as_i64)).collect();
    let (saved_url, saved_user, saved_pwd) = st.pool.creds();
    let creds = json!({
        "litepan_url": payload.get("litepan_url").cloned().unwrap_or(json!(saved_url)),
        "username": payload.get("username").cloned().unwrap_or(json!(saved_user)),
        "password": payload.get("password").cloned().unwrap_or(json!(saved_pwd)),
    });
    let auto = opts.get("auto_generate").and_then(Value::as_bool).unwrap_or(false);
    if auto && !reg_ids.is_empty() {
        st.jobs.step(job_id, "auto", "pending", "等待离线下载完成后自动整理+生成 STRM");
        let st2 = st.clone();
        let jid = job_id.to_string();
        let tids = task_ids.clone();
        let tp = target_path.clone();
        tokio::spawn(async move {
            watch_and_auto(st2, jid, tids, tp, reg_ids, creds).await;
        });
    } else {
        st.jobs.step(job_id, "auto", "skip", "未勾选自动生成,等用户在「待生成」页点「生成」");
    }

    let cache_aid = if native_active_payload(st, payload) {
        0
    } else {
        json_i64(payload, "account_id", 0).max(0)
    };
    st.fileindex.invalidate_dir(cache_aid, target_path.trim_matches('/'));
    wake_netcache(st);
    let rep = indexer::run_strm_sync(&st.cfg.strm_root, &st.search, &st.state, false).await;
    st.jobs.step(job_id, "index", "ok", &format!("{} 条", rep.get("docs_total").and_then(Value::as_i64).unwrap_or(0)));
    Ok(json!({"submitted": task_ids, "registered": registered}))
}

async fn push_chain_native(
    st: &Arc<AppState>,
    job_id: &str,
    payload: &Value,
    urls: Vec<String>,
) -> Result<Value, String> {
    let mut target_path = payload
        .get("target_path")
        .or_else(|| payload.get("target_display_path"))
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .trim_matches('/')
        .to_string();
    let file_name = payload
        .get("file_name")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_string();
    let create = payload
        .get("create_dirs")
        .map(|v| bool_from(Some(v), true))
        .unwrap_or(true);
    let resolved = if target_path.is_empty() {
        json!({"parent_id": "0", "path": "", "items": []})
    } else {
        st.pan115
            .resolve_dir(&target_path, create)
            .await
            .map_err(|e| e.to_string())?
    };
    let parent_id = resolved
        .get("parent_id")
        .and_then(Value::as_str)
        .unwrap_or("0")
        .to_string();
    if let Some(p) = resolved.get("path").and_then(Value::as_str) {
        if !p.is_empty() {
            target_path = p.to_string();
        }
    }
    st.jobs.step(job_id, "resolve", "ok", &format!("{} -> {}", target_path, parent_id));
    let submitted = st
        .pan115
        .offline_add(&urls, &parent_id)
        .await
        .map_err(|e| e.to_string())?;
    let task_ids = task_ids_from(&submitted);
    st.jobs.step(
        job_id,
        "submit",
        "ok",
        &format!("115 任务 {}", task_ids.join(", ")),
    );
    let organize = payload
        .get("organize")
        .map(|v| bool_from(Some(v), false))
        .unwrap_or(false);
    let opts = payload.get("organize_opts").cloned().unwrap_or_else(|| json!({}));
    let opts_json = if opts.as_object().map(|m| !m.is_empty()).unwrap_or(false) {
        serde_json::to_string(&opts).unwrap_or_default()
    } else {
        String::new()
    };
    let mut registered = Vec::new();
    for url in &urls {
        let name = if urls.len() == 1 && !file_name.is_empty() {
            file_name.clone()
        } else {
            name_from_url(url)
        };
        let id = st
            .pending
            .add(0, &target_path, &name, 0, url, job_id, organize, &opts_json)
            .map_err(|e| e.to_string())?;
        registered.push(json!({"id": id, "file_name": name, "path": target_path}));
    }
    let reg_ids: Vec<i64> = registered
        .iter()
        .filter_map(|r| r.get("id").and_then(Value::as_i64))
        .collect();
    let auto = opts
        .get("auto_generate")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    if auto && !reg_ids.is_empty() {
        st.jobs.step(
            job_id,
            "auto",
            "pending",
            "等待 115 离线完成后自动生成 STRM",
        );
        let st2 = st.clone();
        let jid = job_id.to_string();
        let tids = task_ids.clone();
        tokio::spawn(async move {
            watch_native_auto(st2, jid, tids, reg_ids).await;
        });
    }
    st.fileindex.invalidate_dir(0, &target_path);
    wake_netcache(st);
    Ok(json!({
        "submitted": task_ids,
        "registered": registered,
        "native": true,
    }))
}

async fn native_download_signature(
    st: &AppState,
    parent_id: &str,
    code: &str,
) -> Option<String> {
    let code_up = code.trim().to_uppercase();
    if parent_id.is_empty() || code_up.is_empty() {
        return None;
    }
    let items = st.pan115.list_files(parent_id).await.ok()?;
    for it in &items {
        let name = it.get("name").and_then(Value::as_str).unwrap_or("");
        if name.is_empty() {
            continue;
        }
        let hit = detect_code(name)
            .map(|c| c.to_uppercase() == code_up)
            .unwrap_or(false)
            || name.to_uppercase().contains(&code_up);
        if !hit {
            continue;
        }
        if it.get("is_dir").and_then(Value::as_bool).unwrap_or(false) {
            let id = it.get("id").and_then(Value::as_str).unwrap_or("");
            if id.is_empty() {
                continue;
            }
            let rows = st.pan115.list_files(id).await.ok()?;
            let mut videos = 0usize;
            let mut sig = String::new();
            for r in &rows {
                let n = r.get("name").and_then(Value::as_str).unwrap_or("");
                if n.is_empty() {
                    continue;
                }
                let size = r.get("size").and_then(Value::as_i64).unwrap_or(0);
                if !r.get("is_dir").and_then(Value::as_bool).unwrap_or(false)
                    && crate::indexer::is_video(n)
                    && size > 0
                {
                    videos += 1;
                }
                sig.push_str(&format!("{n}:{size};"));
            }
            if videos == 0 {
                return None;
            }
            return Some(format!("dir:{name}:{sig}"));
        }
        let size = it.get("size").and_then(Value::as_i64).unwrap_or(0);
        if size > 0 {
            return Some(format!("file:{name}:{size}"));
        }
    }
    None
}

async fn watch_native_auto(
    st: Arc<AppState>,
    job_id: String,
    task_ids: Vec<String>,
    pending_ids: Vec<i64>,
) {
    let wanted: HashSet<String> = task_ids
        .iter()
        .map(|s| s.trim().to_lowercase())
        .filter(|s| !s.is_empty())
        .collect();
    let mut target_path = String::new();
    let mut expect_code = String::new();
    if let Some(id) = pending_ids.first() {
        if let Some(entry) = st.pending.get(*id) {
            target_path = entry
                .get("path")
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim_matches('/')
                .to_string();
            let name = entry.get("file_name").and_then(Value::as_str).unwrap_or("");
            expect_code = detect_code(name).unwrap_or_else(|| name.to_string());
        }
    }
    let mut target_pid: Option<String> = None;
    let mut stable_sig: Option<String> = None;
    let mut stable_rounds = 0u32;
    let mut done_rounds = 0u32;
    let mut finished = false;
    let mut no_record_rounds = 0u32;

    for round in 1..=240u32 {
        if !expect_code.is_empty() && round % 2 == 1 {
            if target_pid.is_none() && !target_path.is_empty() {
                if let Ok(resolved) = st.pan115.resolve_dir(&target_path, false).await {
                    let pid = resolved
                        .get("parent_id")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_string();
                    if !pid.is_empty() {
                        target_pid = Some(pid);
                    }
                }
            }
            if let Some(pid) = target_pid.as_deref() {
                if let Some(sig) = native_download_signature(&st, pid, &expect_code).await {
                    if stable_sig.as_deref() == Some(sig.as_str()) {
                        stable_rounds += 1;
                    } else {
                        stable_sig = Some(sig);
                        stable_rounds = 0;
                    }
                    if stable_rounds >= 1 {
                        finished = true;
                    }
                } else {
                    stable_sig = None;
                    stable_rounds = 0;
                }
            }
        }
        if !finished && round % 4 == 1 {
            let tasks = st
                .pan115
                .offline_tasks_cached(false)
                .await
                .unwrap_or(Value::Null);
            let rows = tasks
                .get("tasks")
                .and_then(Value::as_array)
                .cloned()
                .or_else(|| tasks.as_array().cloned())
                .unwrap_or_default();
            let code_up = expect_code.to_uppercase();
            let mut matched = 0usize;
            let mut all_done = true;
            for row in rows {
                let hash = row
                    .get("info_hash")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_lowercase();
                let name = row
                    .get("name")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_uppercase();
                let hit = if !wanted.is_empty() {
                    wanted.contains(&hash)
                } else if !code_up.is_empty() {
                    name.contains(&code_up)
                } else {
                    false
                };
                if !hit {
                    continue;
                }
                matched += 1;
                let status = row
                    .get("status")
                    .and_then(Value::as_i64)
                    .or_else(|| {
                        row.get("status")
                            .and_then(Value::as_str)
                            .and_then(|s| s.parse::<i64>().ok())
                    })
                    .unwrap_or(-1);
                let percent = row
                    .get("percentDone")
                    .or_else(|| row.get("percent_done"))
                    .and_then(|v| {
                        v.as_f64()
                            .or_else(|| v.as_str().and_then(|s| s.parse::<f64>().ok()))
                    })
                    .unwrap_or(0.0);
                if status != 2 && percent < 100.0 {
                    all_done = false;
                }
            }
            if matched > 0 && all_done {
                done_rounds += 1;
                no_record_rounds = 0;
                if done_rounds >= 2 {
                    finished = true;
                }
            } else {
                done_rounds = 0;
                if matched == 0 {
                    no_record_rounds += 1;
                }
            }
            // 原生 115 的离线任务列表在长下载后可能被网盘清掉任务记录；
            // 此时不能一直等任务列表，改由上面的目录落盘签名兜底，这里仅记录状态。
            if no_record_rounds >= 4 {
                st.jobs.step(
                    &job_id,
                    "auto",
                    "running",
                    "115 离线任务列表暂未见本次任务，继续按目录落盘检测",
                );
            }
        }
        if finished {
            break;
        }
        tokio::time::sleep(Duration::from_secs(30)).await;
    }
    if !finished {
        st.jobs
            .step(&job_id, "auto", "warn", "等待 115 离线超时，仍尝试生成 STRM");
    } else {
        st.jobs
            .step(&job_id, "auto", "ok", "离线完成，开始自动整理+生成 STRM");
    }
    match generate_pending_native(&st, &pending_ids).await {
        Ok(rep) => {
            st.jobs.step(
                &job_id,
                "auto",
                "ok",
                &format!("原生 115 整理/STRM 完成: {}", rep),
            );
        }
        Err(e) => st.jobs.step(&job_id, "auto", "error", &e),
    }
}

async fn generate_pending_native(st: &AppState, ids: &[i64]) -> Result<Value, String> {
    let mut groups: HashMap<String, Vec<Value>> = HashMap::new();
    for id in ids {
        if let Some(entry) = st.pending.get(*id) {
            if entry.get("status").and_then(Value::as_str) == Some("pending") {
                let path = entry
                    .get("path")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .trim_matches('/')
                    .to_string();
                groups.entry(path).or_default().push(entry);
            }
        }
    }
    let backend = OrganizeBackend::Native(st.pan115.clone());
    let mut reports = Vec::new();
    for (path, group) in groups {
        let mut target = path.clone();
        let first_name = group
            .first()
            .and_then(|entry| entry.get("file_name").and_then(Value::as_str))
            .unwrap_or("");
        let code = detect_code(first_name).unwrap_or_else(|| first_name.to_string());
        let any_organize = group
            .iter()
            .any(|entry| entry.get("organize").and_then(Value::as_i64).unwrap_or(0) != 0);
        let mut organize_report = Value::Null;
        if any_organize && !code.is_empty() {
            let raw_opts = group
                .first()
                .and_then(|entry| entry.get("organize_opts").and_then(Value::as_str))
                .unwrap_or("");
            let parsed_opts: Value =
                serde_json::from_str(raw_opts).unwrap_or_else(|_| json!({}));
            let mut opts = options_from(&json!({"organize_opts": parsed_opts}));
            opts.cleanup = opts.cleanup && cleanup_allowed_for_account(st, NATIVE_ACCOUNT_ID);
            match organize_dir(&backend, 0, &target, &code, &opts).await {
                Ok(report) => {
                    target = report.target_path.clone();
                    organize_report = organize_summary(&report);
                    st.dir_cache.clear();
                }
                Err(error) => {
                    organize_report = json!({"error": error});
                }
            }
        }
        let resolved = match st.pan115.resolve_dir(&target, false).await {
            Ok(v) => v,
            Err(e) => {
                for entry in &group {
                    if let Some(id) = entry.get("id").and_then(Value::as_i64) {
                        let _ = st.pending.set_status(id, "error", &e.to_string());
                    }
                }
                continue;
            }
        };
        let items = resolved
            .get("items")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        st.fileindex.replace_dir(
            0,
            target.trim_matches('/'),
            &json_str(&resolved, "parent_id"),
            &items,
        );
        let matched = strm_matching_task(st, NATIVE_ACCOUNT_ID, &target);
        let output = matched
            .as_ref()
            .map(|(task, _)| task.output_folder.clone())
            .filter(|value| !value.trim().is_empty())
            .unwrap_or_else(|| {
                target
                    .trim_matches('/')
                    .rsplit('/')
                    .next()
                    .unwrap_or("STRM")
                    .replace("..", "_")
            });
        let (_, rel_dir) = strm_output_root(st, &target, matched.as_ref().map(|(task, _)| task));
        let result = st
            .strm
            .generate_items_at(NATIVE_ACCOUNT_ID, &target, &rel_dir, &output, &items, false)
            .await;
        for entry in &group {
            if let Some(id) = entry.get("id").and_then(Value::as_i64) {
                let want = stem(
                    entry
                        .get("file_name")
                        .and_then(Value::as_str)
                        .unwrap_or(""),
                )
                .to_uppercase();
                let want_code = detect_code(&want).unwrap_or_default().to_uppercase();
                let hit = items.iter().any(|it| {
                    let n = stem(json_str(it, "name").as_str()).to_uppercase();
                    if !want.is_empty() && (want == n || (want.len() >= 4 && n.contains(&want))) {
                        return true;
                    }
                    if want_code.is_empty() {
                        return false;
                    }
                    detect_code(&n)
                        .map(|c| c.to_uppercase() == want_code)
                        .unwrap_or(false)
                        || n.contains(&want_code)
                });
                match (&result, hit) {
                    (Ok(_), true) => {
                        let _ = st.pending.set_status(id, "generated", "");
                    }
                    (Ok(_), false) => {
                        let _ = st.pending.set_status(
                            id,
                            "error",
                            "目录里没有找到该文件（可能尚未下载完成）",
                        );
                    }
                    (Err(e), _) => {
                        let _ = st.pending.set_status(id, "error", e);
                    }
                }
            }
        }
        reports.push(json!({
            "path": path,
            "target": target,
            "items": items.len(),
            "organize": organize_report,
            "ok": result.is_ok(),
            "result": result.ok(),
        }));
    }
    let index = indexer::run_strm_sync(&st.cfg.strm_root, &st.search, &st.state, false).await;
    Ok(json!({"ok": true, "reports": reports, "index": index}))
}

fn task_ids_from(v: &Value) -> Vec<String> {
    let items: Vec<&Value> = match v {
        Value::Array(a) => a.iter().collect(),
        Value::Object(_) => vec![v],
        _ => Vec::new(),
    };
    let mut out = Vec::new();
    for item in items {
        for key in ["id", "task_id", "taskId", "info_hash", "hash"] {
            if let Some(x) = item.get(key) {
                if !x.is_null() && x.as_str() != Some("") {
                    out.push(x.to_string().trim_matches('"').to_string());
                    break;
                }
            }
        }
    }
    out
}

async fn reuse_existing_offline(
    client: &crate::litepan::LitePanClient,
    st: &AppState,
    job_id: &str,
    urls: &[String],
    account_id: i64,
    target_parent_id: Option<&str>,
) -> Result<Vec<String>, String> {
    let tasks = client.offline_tasks().await.unwrap_or_default();
    let mut reused = Vec::new();
    for url in urls {
        let btih = regex::Regex::new(r"btih:([0-9a-zA-Z]{32,40})")
            .ok()
            .and_then(|re| re.captures(url))
            .and_then(|c| c.get(1).map(|m| m.as_str().to_lowercase()));
        let dn = url
            .split('?')
            .nth(1)
            .and_then(|q| {
                url::form_urlencoded::parse(q.as_bytes())
                    .find(|(k, _)| k == "dn")
                    .map(|(_, v)| v.to_string())
            })
            .unwrap_or_default();
        let cand = tasks.iter().find(|t| {
            btih.as_ref().map(|b| t.get("source").and_then(Value::as_str).unwrap_or("").to_lowercase().contains(b)).unwrap_or(false)
        }).or_else(|| {
            if dn.is_empty() { None } else {
                tasks.iter().find(|t| t.get("name").and_then(Value::as_str).unwrap_or("").to_lowercase().contains(&dn.to_lowercase()))
            }
        });
        let Some(cand) = cand else {
            return Err("115 提示链接已存在,但在离线任务列表里找不到对应任务".into());
        };
        let status = cand.get("status").and_then(Value::as_str).unwrap_or("").to_lowercase();
        let progress = cand.get("progress").and_then(Value::as_f64).unwrap_or(0.0);
        let done = matches!(status.as_str(), "success" | "failed" | "error" | "completed" | "canceled" | "cancelled") || progress >= 100.0;
        if !done {
            return Err(format!("该链接已在 115 离线列表,进度 {progress:.0}%"));
        }
        let fid = cand.get("file_id").and_then(Value::as_str).unwrap_or("");
        if !fid.is_empty() {
            if let Some(parent) = target_parent_id {
                let _ = client.copy_files(account_id, &[fid.to_string()], parent, "").await;
            }
        }
        reused.push(cand.get("task_id").or_else(|| cand.get("info_hash")).map(|v| v.to_string().trim_matches('"').to_string()).unwrap_or_default());
        st.jobs.step(job_id, "submit", "ok", "复用已完成离线任务");
    }
    Ok(reused.into_iter().filter(|s| !s.is_empty()).collect())
}

/// 直接看网盘目标目录：本次推送的内容是否已经落盘。
/// 返回用于判断“下载是否还在进行”的签名（名字+大小），None 表示还没出现/还没下完。
async fn fs_download_signature(
    client: &crate::litepan::LitePanClient,
    account_id: i64,
    parent_id: &str,
    code: &str,
) -> Option<String> {
    if parent_id.is_empty() {
        return None;
    }
    let mut listed = client.list_dir(account_id, parent_id, "", None).await.ok()?;
    let mut items = listed
        .get("items")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let code_up = code.to_uppercase();
    let has_code_file = |rows: &[Value]| {
        rows.iter().any(|it| {
            let name = json_str(it, "name");
            !name.is_empty()
                && (detect_code(&name)
                    .map(|c| c.to_uppercase() == code_up)
                    .unwrap_or(false)
                    || name.to_uppercase().contains(&code_up))
        })
    };
    if !has_code_file(&items) {
        // 长下载期间 LitePan 可能有目录缓存，未见匹配文件时强制刷新一次目录。
        if let Ok(fresh) = client.list_dir_fresh(account_id, parent_id, "", None).await {
            listed = fresh;
            items = listed
                .get("items")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();
        }
    }
    for it in &items {
        let name = json_str(it, "name");
        if name.is_empty() {
            continue;
        }
        let hit = detect_code(&name)
            .map(|c| c.to_uppercase() == code_up)
            .unwrap_or(false)
            || name.to_uppercase().contains(&code_up);
        if !hit {
            continue;
        }
        if json_bool(it, "is_dir", false) {
            let id = json_str(it, "id");
            if id.is_empty() {
                continue;
            }
            let sub = client.list_dir(account_id, &id, "", None).await.ok()?;
            let rows = sub.get("items").and_then(Value::as_array).cloned().unwrap_or_default();
            let mut videos = 0usize;
            let mut sig = String::new();
            for r in &rows {
                let n = json_str(r, "name");
                let size = json_i64(r, "size", 0);
                if indexer::is_video(&n) && size > 0 {
                    videos += 1;
                }
                sig.push_str(&format!("{n}:{size};"));
            }
            if videos == 0 {
                return None;
            }
            return Some(format!("dir:{name}:{sig}"));
        }
        let size = json_i64(it, "size", 0);
        if size <= 0 {
            return None;
        }
        return Some(format!("file:{name}:{size}"));
    }
    None
}

async fn watch_and_auto(st: Arc<AppState>, job_id: String, task_ids: Vec<String>, target_path: String, reg_ids: Vec<i64>, creds: Value) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3 * 3600);
    // 统一小写：离线任务里的 info_hash 是小写，脚本磁力链接里的 btih 可能是大写。
    let wanted: HashSet<String> = task_ids
        .into_iter()
        .filter(|s| !s.is_empty())
        .map(|s| s.to_lowercase())
        .collect();

    // LitePan 的离线任务状态在部分 115 账号上会一直停在 pending，
    // 所以除了任务状态，还要直接看目标目录里文件是否已经下载完成。
    let mut expect_code = String::new();
    let mut account_id = 0i64;
    if let Some(id) = reg_ids.first() {
        if let Some(e) = st.pending.get(*id) {
            account_id = e.get("account_id").and_then(Value::as_i64).unwrap_or(0);
            let fname = e.get("file_name").and_then(Value::as_str).unwrap_or("");
            expect_code = detect_code(fname).unwrap_or_else(|| fname.to_string());
        }
    }
    let mut stable_sig: Option<String> = None;
    let mut stable_rounds = 0u32;
    let mut poll_round = 0u32;
    let mut target_pid: Option<String> = None;

    while tokio::time::Instant::now() < deadline {
        let mut finished = false;
        let mut note = String::new();
        if let Ok(client) = st.pool.client_for(&creds).await {
            poll_round = poll_round.saturating_add(1);
            if poll_round == 1 || poll_round % 40 == 0 {
                let _ = client.refresh_offline_tasks().await;
            }
            if let Ok(tasks) = client.offline_tasks_for(account_id, false).await {
                let sel: Vec<&Value> = if !wanted.is_empty() {
                    tasks.iter().filter(|t| {
                        let tid = t.get("task_id").map(|v| v.to_string().trim_matches('"').to_lowercase()).unwrap_or_default();
                        let ih = t.get("info_hash").map(|v| v.to_string().trim_matches('"').to_lowercase()).unwrap_or_default();
                        wanted.contains(&tid) || wanted.contains(&ih)
                    }).collect()
                } else {
                    let code_up = expect_code.to_uppercase();
                    tasks.iter().filter(|t| {
                        let same_target = t.get("target_display_path").and_then(Value::as_str).map(|p| p.trim_end_matches('/')) == Some(target_path.trim_end_matches('/'));
                        if !same_target {
                            return false;
                        }
                        if code_up.is_empty() {
                            return true;
                        }
                        let name = t.get("name").and_then(Value::as_str).unwrap_or("").to_uppercase();
                        let src = t.get("source").and_then(Value::as_str).unwrap_or("").to_uppercase();
                        name.contains(&code_up) || src.contains(&code_up)
                    }).collect()
                };
                if sel.is_empty() && !expect_code.is_empty() {
                    // 任务记录可能在很长一段时间后被清理/重新加载；改由目录落盘检测兜底。
                    note = "离线任务记录暂未见本次任务，继续检查目标目录".to_string();
                }
                if !sel.is_empty() {
                    let done = sel.iter().filter(|t| {
                        let s = t.get("status").and_then(Value::as_str).unwrap_or("").to_lowercase();
                        matches!(s.as_str(), "success" | "failed" | "error" | "completed" | "canceled" | "cancelled")
                            || t.get("progress").and_then(Value::as_f64).unwrap_or(0.0) >= 100.0
                    }).count();
                    note = format!("离线进度 {done}/{} 完成", sel.len());
                    finished = done == sel.len();
                }
            }
            if !finished && !expect_code.is_empty() && account_id > 0 && poll_round % 4 == 1 {
                if target_pid.is_none() {
                    if let Ok(resolved) = client.resolve_dir(account_id, &target_path, false).await {
                        let pid = json_str(&resolved, "parent_id");
                        if !pid.is_empty() {
                            target_pid = Some(pid);
                        }
                    }
                    if target_pid.is_none() {
                        // 长下载期间目录可能被重命名/重建，解析失败时稍后重试，不能直接放弃落盘检测。
                        note = "目标目录暂未解析到，稍后重试".to_string();
                    }
                }
                if let Some(pid) = target_pid.as_deref() {
                    match fs_download_signature(&client, account_id, pid, &expect_code).await {
                        Some(sig) => {
                            if stable_sig.as_deref() == Some(sig.as_str()) {
                                stable_rounds += 1;
                            } else {
                                stable_sig = Some(sig);
                                stable_rounds = 0;
                            }
                            if stable_rounds >= 1 {
                                finished = true;
                                note = format!("检测到 {expect_code} 已落盘且大小稳定,按下载完成处理");
                            } else {
                                note = format!("目标目录已出现 {expect_code},等待文件稳定(1/2)");
                            }
                        }
                        None => {
                            stable_sig = None;
                            stable_rounds = 0;
                        }
                    }
                }
            }
        }
        if !note.is_empty() {
            st.jobs.step(&job_id, "auto", "running", &note);
        }
        if finished {
            st.jobs.step(&job_id, "auto", "ok", "离线完成,开始自动整理+生成 STRM");
            match generate_pending(&st, &reg_ids, &creds).await {
                Ok(rep) => {
                    st.jobs.step(&job_id, "auto", "ok", &format!("自动整理+生成 STRM 完成:{rep}"));
                }
                Err(e) => {
                    st.jobs.step(&job_id, "auto", "error", &format!("自动整理失败:{e}"));
                }
            }
            return;
        }
        tokio::time::sleep(Duration::from_secs(15)).await;
    }
    st.jobs.step(&job_id, "auto", "warn", "等待离线完成超时(3小时),登记保留,可手动点「生成」");
}

/// 容器重启后恢复「离线完成后自动整理+生成 STRM」。
/// 任务状态可能不可靠，这里同样走目标目录落盘检测。
pub fn resume_auto_pending(st: &Arc<AppState>) {
    let rows = st.pending.list(Some("pending"), 200);
    for e in rows {
        let Some(id) = e.get("id").and_then(Value::as_i64) else { continue };
        let raw = e.get("organize_opts").and_then(Value::as_str).unwrap_or("");
        let opts: Value = serde_json::from_str(raw).unwrap_or_else(|_| json!({}));
        if !opts.get("auto_generate").and_then(Value::as_bool).unwrap_or(false) {
            continue;
        }
        let target_path = json_str(&e, "path");
        if target_path.is_empty() {
            continue;
        }
        let (url, user, pwd) = st.pool.creds();
        let creds = json!({"litepan_url": url, "username": user, "password": pwd});
        let job_id = json_str(&e, "job_id");
        // 尽量从磁力链接里恢复 info_hash，这样重启后不会把同目录所有旧任务都当成本次任务。
        let pending_url = json_str(&e, "url");
        let mut task_ids = Vec::new();
        if let Some(cap) = regex::Regex::new(r"btih:([0-9a-zA-Z]{32,40})")
            .ok()
            .and_then(|re| re.captures(&pending_url))
        {
            if let Some(m) = cap.get(1) {
                task_ids.push(m.as_str().to_lowercase());
            }
        }
        let st2 = st.clone();
        tokio::spawn(async move {
            watch_and_auto(st2, job_id, task_ids, target_path, vec![id], creds).await;
        });
        tracing::info!("恢复自动整理任务 pending_id={id} path={}", json_str(&e, "path"));
    }
}

async fn get_job(State(st): State<Arc<AppState>>, Path(id): Path<String>) -> Response {
    match st.jobs.get(&id) {
        Some(job) => ok(json!({"ok": true, "job": job})),
        None => ok_status(StatusCode::NOT_FOUND, json!({"ok": false, "error": "作业不存在(边车重启后内存作业会清空)"})),
    }
}

async fn list_jobs(State(st): State<Arc<AppState>>) -> Response {
    ok(json!({"ok": true, "jobs": st.jobs.recent(20)}))
}

async fn trigger_sync(State(st): State<Arc<AppState>>, q: Query<HashMap<String, String>>, body: Bytes) -> ApiResult {
    let mut full = q.get("full").map(|v| matches!(v.as_str(), "1" | "true" | "on")).unwrap_or(false);
    if let Ok(v) = parse_body(&body) {
        if v.get("full").and_then(Value::as_bool).unwrap_or(false) {
            full = true;
        }
    }
    let st2 = st.clone();
    tokio::spawn(async move {
        let rep = indexer::run_strm_sync(&st2.cfg.strm_root, &st2.search, &st2.state, full).await;
        wake_netcache(&st2);
        tracing::info!("sync report: {rep}");
    });
    Ok(ok_status(StatusCode::ACCEPTED, json!({"ok": true, "started": true, "full": full})))
}

async fn trigger_link(State(st): State<Arc<AppState>>) -> Response {
    let st2 = st.clone();
    tokio::spawn(async move {
        if let Ok(client) = st2.pool.client_for(&Value::Null).await {
            let _ = run_link(&client).await;
        }
        let tasks: Vec<_> = st2
            .strm
            .list()
            .into_iter()
            .filter(|t| t.enabled && t.schedule_mode.as_str() == "manual")
            .collect();
        for task in tasks {
            let svc = st2.strm.clone();
            tokio::spawn(async move {
                if let Err(e) = svc.run_task_value(task).await {
                    tracing::warn!("原生 STRM 联动任务失败: {e}");
                }
            });
        }
    });
    ok_status(StatusCode::ACCEPTED, json!({"ok": true, "started": true}))
}

async fn run_link(client: &crate::litepan::LitePanClient) -> Value {
    let tasks = client.strm_tasks().await.unwrap_or_default();
    let mut triggered = Vec::new();
    for task in tasks {
        let tid = task.get("id").or_else(|| task.get("task_id")).and_then(Value::as_i64).unwrap_or(0);
        if tid == 0 {
            continue;
        }
        let status = task.get("status").and_then(Value::as_str).unwrap_or("").to_lowercase();
        if !status.is_empty() && !matches!(status.as_str(), "running" | "enabled" | "active" | "idle" | "waiting" | "on" | "ready") {
            continue;
        }
        match client.run_strm_task(tid).await {
            Ok(_) => triggered.push(json!({"id": tid, "name": task.get("name").cloned().unwrap_or(json!("")), "mode": "auto"})),
            Err(e) => triggered.push(json!({"id": tid, "error": e.to_string()})),
        }
    }
    json!({"triggered": triggered})
}

// ---------------------------------------------------------------- pending
fn pending_summary_with_actors(st: &AppState) -> Value {
    let mut summary = st.pending.summary();
    if let Some(items) = summary.get_mut("items").and_then(Value::as_array_mut) {
        for item in items {
            let actor = actor_from_path(item.get("path").and_then(Value::as_str).unwrap_or(""));
            item["actor"] = Value::String(actor);
        }
    }
    summary
}

async fn pending_list(State(st): State<Arc<AppState>>) -> Response {
    let summary = pending_summary_with_actors(&st);
    ok(json!({"ok": true, "counts": summary["counts"], "items": summary["items"]}))
}

async fn pending_add(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let v = parse_body(&body)?;
    let account_id = v.get("account_id").and_then(Value::as_i64).unwrap_or(0);
    let path = json_str(&v, "path");
    let file_name = json_str(&v, "file_name");
    let url = json_str(&v, "url");
    if path.is_empty() && file_name.is_empty() && url.is_empty() {
        return Err(bad("缺少 path/file_name/url"));
    }
    let id = st
        .pending
        .add(
            account_id,
            &path,
            &file_name,
            json_i64(&v, "size", 0),
            &url,
            &json_str(&v, "job_id"),
            json_bool(&v, "organize", false),
            v.get("organize_opts").and_then(Value::as_str).unwrap_or(""),
        )
        .map_err(|e| internal(e))?;
    Ok(ok(json!({"ok": true, "id": id, "summary": pending_summary_with_actors(&st)})))
}

async fn pending_generate(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let v = parse_body(&body)?;
    let ids: Vec<i64> = v
        .get("ids")
        .and_then(Value::as_array)
        .map(|a| a.iter().filter_map(Value::as_i64).collect())
        .unwrap_or_default();
    let all = json_bool(&v, "all", false);
    // 只处理还没有生成 STRM 的登记项（待生成 + 失败可重试），已生成的直接忽略。
    let mut ids: Vec<i64> = if ids.is_empty() && all {
        st.pending
            .list(None, 1000)
            .iter()
            .filter(|e| e.get("status").and_then(Value::as_str) != Some("generated"))
            .filter_map(|e| e.get("id").and_then(Value::as_i64))
            .collect()
    } else {
        ids.into_iter()
            .filter(|id| {
                st.pending
                    .get(*id)
                    .and_then(|e| e.get("status").and_then(Value::as_str).map(str::to_string))
                    .map(|s| s != "generated")
                    .unwrap_or(false)
            })
            .collect()
    };
    ids.sort();
    ids.dedup();
    if ids.is_empty() {
        return Err(bad("请选择要生成的登记项"));
    }
    // 先把选中项置为待生成并清掉旧错误，失败项重试时界面能立即反馈。
    for id in &ids {
        let _ = st.pending.set_status(*id, "pending", "");
    }
    let (saved_url, saved_user, saved_pwd) = st.pool.creds();
    let creds = json!({
        "litepan_url": v.get("litepan_url").cloned().unwrap_or(json!(saved_url)),
        "username": v.get("username").cloned().unwrap_or(json!(saved_user)),
        "password": v.get("password").cloned().unwrap_or(json!(saved_pwd)),
    });
    let st2 = st.clone();
    let ids_for_task = ids.clone();
    tokio::spawn(async move {
        if let Err(e) = generate_pending(&st2, &ids_for_task, &creds).await {
            for id in &ids_for_task {
                let _ = st2.pending.set_status(*id, "error", &e);
            }
        }
    });
    Ok(ok_status(StatusCode::ACCEPTED, json!({"ok": true, "started": true, "ids": ids})))
}

async fn generate_pending(st: &AppState, ids: &[i64], creds: &Value) -> Result<Value, String> {
    let has_litepan_item = ids.iter().filter_map(|id| st.pending.get(*id)).any(|e| {
        e.get("account_id").and_then(Value::as_i64).unwrap_or(0) > 0
    });
    if native_active(st) && !has_litepan_item {
        return generate_pending_native(st, ids).await;
    }
    let client = st.pool.client_for(creds).await.map_err(|e| e.to_string())?;
    let backend = OrganizeBackend::Lite(client.clone());
    let mut groups: HashMap<(i64, String), Vec<Value>> = HashMap::new();
    for id in ids {
        if let Some(e) = st.pending.get(*id) {
            if e.get("status").and_then(Value::as_str) == Some("pending") {
                let acc = e.get("account_id").and_then(Value::as_i64).unwrap_or(0);
                let path = e.get("path").and_then(Value::as_str).unwrap_or("").to_string();
                groups.entry((acc, path)).or_default().push(e);
            }
        }
    }
    let mut reports = Vec::new();
    for ((account_id, path), group) in groups {
        let code = detect_code(group[0].get("file_name").and_then(Value::as_str).unwrap_or(""))
            .unwrap_or_else(|| group[0].get("file_name").and_then(Value::as_str).unwrap_or("").to_string());
        let mut target = if path.trim_matches('/').is_empty() { "/".to_string() } else { path.clone() };
        let any_organize = group
            .iter()
            .any(|e| e.get("organize").and_then(Value::as_i64).unwrap_or(0) != 0);
        if any_organize && !code.is_empty() {
            let raw_opts = group
                .first()
                .and_then(|e| e.get("organize_opts").and_then(Value::as_str))
                .unwrap_or("");
            let parsed_opts: Value = serde_json::from_str(raw_opts).unwrap_or_else(|_| json!({}));
            let mut opts = options_from(&json!({"organize_opts": parsed_opts}));
            opts.cleanup = opts.cleanup && cleanup_allowed_for_account(st, account_id);
            match organize_dir(&backend, account_id, &target, &code, &opts).await {
                Ok(rep) => {
                    tracing::info!(
                        "整理完成 path={} target={} moved={} cleaned={} renamed={} removed={}",
                        target, rep.target_path, rep.moved, rep.cleaned, rep.renamed, rep.removed_folders
                    );
                    let summary = organize_summary(&rep);
                    st.dir_cache.clear();
                    target = rep.target_path;
                    reports.push(summary);
                }
                Err(e) => {
                    tracing::warn!("整理失败 path={} code={}: {}", target, code, e);
                }
            }
        }
        let resolved = match client.resolve_dir(account_id, &target, false).await {
            Ok(v) => v,
            Err(e) => {
                for item in &group {
                    if let Some(id) = item.get("id").and_then(Value::as_i64) {
                        let _ = st.pending.set_status(id, "error", &e.to_string());
                    }
                }
                continue;
            }
        };
        let parent_id = resolved.get("parent_id").and_then(Value::as_str).unwrap_or("").to_string();
        let listed = match client.list_dir(account_id, &parent_id, "", None).await {
            Ok(v) => v,
            Err(e) => {
                for item in &group {
                    if let Some(id) = item.get("id").and_then(Value::as_i64) {
                        let _ = st.pending.set_status(id, "error", &e.to_string());
                    }
                }
                continue;
            }
        };
        let items = listed.get("items").and_then(Value::as_array).cloned().unwrap_or_default();
        if items.is_empty() {
            for item in &group {
                if let Some(id) = item.get("id").and_then(Value::as_i64) {
                    let _ = st.pending.set_status(id, "error", "目录里没有找到本次推送的文件(离线可能尚未完成)");
                }
            }
            continue;
        }
        let dirs: Vec<String> = items
            .iter()
            .filter(|it| json_bool(it, "is_dir", false))
            .filter_map(|it| it.get("name").and_then(Value::as_str).map(str::to_string))
            .collect();
        st.fileindex.replace_dir(
            account_id,
            target.trim_matches('/'),
            &parent_id,
            &items,
        );
        let _ = code;
        // 嵌入式引擎(以及原生 115 账号)在 Ark 本地生成 STRM；
        // 只有未启用嵌入式引擎时才转交 LitePan 的 STRM 任务，避免目录不在 LitePan 任务范围时整项报错。
        let embedded = st.cfg.embedded_engine || account_id == LOCAL_ACCOUNT_ID;
        let use_local_strm = native_active_for(st, account_id) || embedded;
        let result: Result<Value, String> = if use_local_strm {
            let strm_account = if native_active_for(st, account_id) {
                NATIVE_ACCOUNT_ID
            } else {
                account_id
            };
            let matched = strm_matching_task(st, strm_account, &target);
            let output = matched
                .as_ref()
                .map(|(task, _)| task.output_folder.clone())
                .filter(|value| !value.trim().is_empty())
                .unwrap_or_else(|| {
                    target
                        .trim_matches('/')
                        .rsplit('/')
                        .next()
                        .unwrap_or("STRM")
                        .replace("..", "_")
                });
            let (_, rel_dir) = strm_output_root(st, &target, matched.as_ref().map(|(task, _)| task));
            let res = st
                .strm
                .generate_items_at(strm_account, &target, &rel_dir, &output, &items, false)
                .await;
            if res.is_ok() {
                let svc = st.search.clone();
                let state = st.state.clone();
                let root = st.cfg.strm_root.clone();
                tokio::spawn(async move {
                    let _ = indexer::run_strm_sync(&root, &svc, &state, false).await;
                });
            }
            res
        } else {
            client
                .generate_directory_strm(account_id, &parent_id, &target, &dirs, &items)
                .await
                .map_err(|e| e.to_string())
        };
        for item in &group {
            if let Some(id) = item.get("id").and_then(Value::as_i64) {
                let want = stem(item.get("file_name").and_then(Value::as_str).unwrap_or("")).to_uppercase();
                let want_code = detect_code(&want).unwrap_or_default().to_uppercase();
                let hit = items.iter().any(|it| {
                    let n = stem(json_str(it, "name").as_str()).to_uppercase();
                    if !want.is_empty() && (want == n || (want.len() >= 4 && n.contains(&want))) {
                        return true;
                    }
                    if want_code.is_empty() {
                        return false;
                    }
                    detect_code(&n)
                        .map(|c| c.to_uppercase() == want_code)
                        .unwrap_or(false)
                        || n.contains(&want_code)
                });
                if hit && result.is_ok() {
                    let _ = st.pending.set_status(id, "generated", "");
                } else if result.is_err() {
                    let _ = st.pending.set_status(id, "error", &result.as_ref().err().map(|e| e.to_string()).unwrap_or_default());
                } else {
                    let _ = st.pending.set_status(id, "error", "目录里没有找到该文件(可能已被整理改名)");
                }
            }
        }
        reports.push(json!({"path": path, "items": items.len(), "ok": result.is_ok()}));
    }
    Ok(json!({"ok": true, "reports": reports}))
}

async fn pending_verify(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let v = parse_body(&body).unwrap_or_else(|_| json!({}));
    let ids: Option<Vec<i64>> = v.get("ids").and_then(Value::as_array).map(|a| a.iter().filter_map(Value::as_i64).collect());
    match verify_pending(&st, ids.as_deref()).await {
        Ok(mut r) => {
            r["summary"] = pending_summary_with_actors(&st);
            Ok(ok(r))
        }
        Err(e) => Ok(ok(json!({"ok": false, "error": e, "summary": pending_summary_with_actors(&st)}))),
    }
}

async fn verify_pending(st: &AppState, ids: Option<&[i64]>) -> Result<Value, String> {
    let client = st.pool.client_for(&Value::Null).await.map_err(|e| e.to_string())?;
    let lf = client.localfs_account_id().await.map_err(|e| e.to_string())?;
    if lf == 0 {
        return Err("LitePan 里没有「本地存储」账号".into());
    }
    let roots = client.strm_output_roots(lf).await;
    if roots.is_empty() {
        return Err("本地存储里没找到 STRM 产物目录(/mnt/strm/litepan)".into());
    }
    let mut entries = st.pending.list(None, 500);
    if let Some(ids) = ids {
        let want: HashSet<i64> = ids.iter().copied().collect();
        entries.retain(|e| e.get("id").and_then(Value::as_i64).map(|i| want.contains(&i)).unwrap_or(false));
    }
    let mut checked = 0;
    let mut verified = 0;
    for e in entries {
        if e.get("status").and_then(Value::as_str) == Some("generated") {
            continue;
        }
        let code = detect_code(e.get("file_name").and_then(Value::as_str).unwrap_or(""));
        let Some(code) = code else { continue };
        checked += 1;
        let rel = e.get("path").and_then(Value::as_str).unwrap_or("").trim_matches('/').to_string();
        let mut found = false;
        for root in &roots {
            if !rel.is_empty() {
                let dir = format!("{root}/{rel}");
                for it in client.list_abs(lf, &dir).await {
                    let name = json_str(&it, "name");
                    if !json_bool(&it, "is_dir", false)
                        && name.to_lowercase().ends_with(".strm")
                        && name.to_uppercase().starts_with(&code)
                    {
                        found = true;
                        break;
                    }
                }
            }
            if found {
                break;
            }
            if search_strm(&client, lf, root, &code, 300).await.is_some() {
                found = true;
                break;
            }
        }
        if found {
            verified += 1;
            if let Some(id) = e.get("id").and_then(Value::as_i64) {
                let _ = st.pending.set_status(id, "generated", "");
            }
        }
    }
    Ok(json!({"ok": true, "checked": checked, "verified": verified}))
}

async fn search_strm(client: &crate::litepan::LitePanClient, account_id: i64, root: &str, code: &str, max_dirs: usize) -> Option<String> {
    let mut queue = vec![root.to_string()];
    let mut visited = 0;
    while let Some(cur) = queue.pop() {
        if visited >= max_dirs {
            break;
        }
        visited += 1;
        for it in client.list_abs(account_id, &cur).await {
            let name = json_str(&it, "name");
            if json_bool(&it, "is_dir", false) {
                queue.push(format!("{cur}/{name}"));
            } else if name.to_lowercase().ends_with(".strm") && name.to_uppercase().starts_with(code) {
                return Some(format!("{cur}/{name}"));
            }
        }
    }
    None
}

async fn pending_dismiss(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let v = parse_body(&body)?;
    let mut ids: Vec<i64> = v
        .get("ids")
        .and_then(Value::as_array)
        .map(|a| a.iter().filter_map(Value::as_i64).collect())
        .unwrap_or_default();
    let id = v.get("id").and_then(Value::as_i64).unwrap_or(0);
    if ids.is_empty() && id > 0 {
        ids.push(id);
    }
    if ids.is_empty() && json_bool(&v, "all", false) {
        ids = st
            .pending
            .list(None, 1000)
            .iter()
            .filter(|e| e.get("status").and_then(Value::as_str) != Some("generated"))
            .filter_map(|e| e.get("id").and_then(Value::as_i64))
            .collect();
    }
    ids.sort();
    ids.dedup();
    if ids.is_empty() {
        return Err(bad("缺少 id"));
    }
    let mut count = 0;
    for id in ids {
        if st.pending.delete(id).map_err(|e| internal(e))? {
            count += 1;
        }
    }
    Ok(ok(json!({
        "ok": true,
        "deleted": count > 0,
        "count": count,
        "summary": pending_summary_with_actors(&st),
    })))
}

// ---------------------------------------------------------------- litepan
async fn litepan_creds_get(State(st): State<Arc<AppState>>) -> Response {
    let (url, user, pwd) = st.pool.creds();
    ok(json!({
        "ok": true, "url": url, "username": user, "has_password": !pwd.is_empty(),
        "saved": !pwd.is_empty(),
        "insecure": st.pool.insecure(), "env_url": st.cfg.litepan_base(),
    }))
}

async fn litepan_creds_post(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let v = parse_body(&body)?;
    let raw_url = v.get("url").or_else(|| v.get("litepan_url")).and_then(Value::as_str).unwrap_or("").trim().trim_end_matches('/').to_string();
    let user = v.get("username").and_then(Value::as_str).unwrap_or("").trim();
    let user = if user.is_empty() { "admin" } else { user };
    let pwd = {
        let given = v.get("password").and_then(Value::as_str).unwrap_or("");
        if given.is_empty() {
            st.state.get_str("litepan_password", "")
        } else {
            given.to_string()
        }
    };
    if pwd.is_empty() {
        return Err(bad("请填写 LitePan 密码"));
    }
    let insecure = v.get("insecure").map(|x| bool_from(Some(x), false)).unwrap_or_else(|| st.pool.insecure());
    let candidates: Vec<String> = if raw_url.is_empty() {
        vec![
            "http://host.docker.internal:5211".into(),
            "http://127.0.0.1:5211".into(),
            "http://172.17.0.1:5211".into(),
        ]
    } else {
        vec![raw_url.to_string()]
    };
    let mut last_err = String::new();
    let mut chosen: Option<(String, Vec<Value>)> = None;
    for cand in &candidates {
        match crate::litepan::LitePanClient::new(cand, user, &pwd, &st.cfg.state_dir, !insecure) {
            Ok(client) => match client.login(true).await {
                Ok(_) => match client.accounts().await {
                    Ok(accounts) => {
                        chosen = Some((cand.clone(), accounts));
                        break;
                    }
                    Err(e) => last_err = e.to_string(),
                },
                Err(e) => last_err = e.to_string(),
            },
            Err(e) => last_err = e.to_string(),
        }
    }
    let Some((url, accounts)) = chosen else {
        return Ok(ok_status(
            StatusCode::BAD_REQUEST,
            json!({"ok": false, "error": format!("连接失败:{last_err}")}),
        ));
    };
    st.state.set_litepan_creds(&url, user, &pwd, Some(insecure));
    st.pool.clear();
    Ok(ok(json!({
        "ok": true, "url": url, "username": user, "has_password": true,
        "saved": true, "insecure": insecure, "accounts": accounts.len(),
    })))
}

async fn litepan_creds_delete(State(st): State<Arc<AppState>>) -> Response {
    st.state.set_litepan_creds("", "", "", None);
    st.pool.clear();
    let (url, user, _) = st.pool.creds();
    ok(json!({
        "ok": true,
        "cleared": true,
        "saved": false,
        "has_password": false,
        "url": url,
        "username": user,
        "env_url": st.cfg.litepan_base(),
    }))
}

async fn litepan_status(State(st): State<Arc<AppState>>) -> Response {
    let (url, user, pwd) = st.pool.creds();
    if pwd.is_empty() {
        return ok(json!({"ok": true, "connected": false, "saved": false, "url": url, "error": "尚未保存 LitePan 密码"}));
    }
    match crate::litepan::LitePanClient::new(&url, &user, &pwd, &st.cfg.state_dir, !st.pool.insecure()) {
        Ok(client) => match client.login(false).await {
            Ok(_) => match client.accounts().await {
                Ok(accounts) => ok(json!({"ok": true, "connected": true, "saved": true, "url": url, "accounts": accounts.len()})),
                Err(e) => ok(json!({"ok": true, "connected": false, "saved": true, "url": url, "error": e.to_string()})),
            },
            Err(e) => ok(json!({"ok": true, "connected": false, "saved": true, "url": url, "error": e.to_string()})),
        },
        Err(e) => ok(json!({"ok": true, "connected": false, "saved": true, "url": url, "error": e.to_string()})),
    }
}

fn pan115_profile_ready(profile: &Value) -> bool {
    profile.get("ok").and_then(Value::as_bool).unwrap_or(false)
        && (profile
            .get("nickname")
            .and_then(Value::as_str)
            .map(|s| !s.trim().is_empty())
            .unwrap_or(false)
            || profile.get("used_bytes").and_then(Value::as_i64).unwrap_or(0) > 0
            || profile.get("total_bytes").and_then(Value::as_i64).unwrap_or(0) > 0)
}

async fn lp_accounts(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let v = parse_body(&body)?;
    let mut out = Vec::new();
    if st.pan115.is_connected() {
        let ready = match tokio::time::timeout(Duration::from_secs(3), st.pan115.profile(false)).await {
            Ok(Ok(profile)) => pan115_profile_ready(&profile),
            _ => false,
        };
        if ready {
            out.push(json!({
                "id": NATIVE_ACCOUNT_ID,
                "name": "115 网页 Cookie",
                "driver": "115_open",
                "native": true,
            }));
        }
    }
    let (_, _, pwd) = st.pool.creds();
    if !pwd.trim().is_empty() {
        if let Ok(Ok(client)) = tokio::time::timeout(
            Duration::from_secs(10),
            st.pool.client_for(&v),
        )
        .await
        {
            if let Ok(Ok(accounts)) =
                tokio::time::timeout(Duration::from_secs(10), client.accounts()).await
            {
                out.extend(accounts.iter().filter_map(|a| {
                    let id = a.get("id").and_then(Value::as_i64).unwrap_or(0);
                    if id <= 0 {
                        return None;
                    }
                    Some(json!({
                        "id": id,
                        "name": a.get("name").or_else(|| a.get("nickname")).and_then(Value::as_str).unwrap_or(""),
                        "driver": a.get("driver").or_else(|| a.get("driver_type")).or_else(|| a.get("type")).and_then(Value::as_str).unwrap_or(""),
                        "native": false,
                    }))
                }));
            }
        }
    }
    Ok(ok(json!({"ok": true, "accounts": out})))
}

async fn storage_client(st: &AppState) -> Result<Arc<crate::litepan::LitePanClient>, ApiError> {
    st.pool
        .client_for(&Value::Null)
        .await
        .map_err(|e| bad(format!("多平台账号引擎不可用: {e}")))
}

async fn storage_drivers(State(st): State<Arc<AppState>>) -> ApiResult {
    let client = storage_client(&st).await?;
    let data = client
        .request(Method::GET, "/api/admin/drivers", None, None)
        .await
        .map_err(|e| bad(e.to_string()))?;
    Ok(ok(json!({"ok": true, "data": data})))
}

async fn storage_accounts(State(st): State<Arc<AppState>>) -> ApiResult {
    let client = storage_client(&st).await?;
    let data = client
        .request(Method::GET, "/api/admin/accounts", None, None)
        .await
        .map_err(|e| bad(e.to_string()))?;
    Ok(ok(json!({"ok": true, "data": data})))
}

async fn storage_account_create(
    State(st): State<Arc<AppState>>,
    body: Bytes,
) -> ApiResult {
    let v = parse_body(&body)?;
    let client = storage_client(&st).await?;
    let data = client
        .request(Method::POST, "/api/admin/accounts", None, Some(v))
        .await
        .map_err(|e| bad(e.to_string()))?;
    Ok(ok(json!({"ok": true, "data": data})))
}

async fn storage_account_update(
    State(st): State<Arc<AppState>>,
    Path(id): Path<i64>,
    body: Bytes,
) -> ApiResult {
    let v = parse_body(&body)?;
    let client = storage_client(&st).await?;
    let data = client
        .request(
            Method::PUT,
            &format!("/api/admin/accounts/{id}"),
            None,
            Some(v),
        )
        .await
        .map_err(|e| bad(e.to_string()))?;
    Ok(ok(json!({"ok": true, "data": data})))
}

async fn storage_account_delete(
    State(st): State<Arc<AppState>>,
    Path(id): Path<i64>,
) -> ApiResult {
    let client = storage_client(&st).await?;
    let data = client
        .request(
            Method::DELETE,
            &format!("/api/admin/accounts/{id}"),
            None,
            None,
        )
        .await
        .map_err(|e| bad(e.to_string()))?;
    Ok(ok(json!({"ok": true, "data": data})))
}

async fn storage_account_toggle(
    State(st): State<Arc<AppState>>,
    Path(id): Path<i64>,
) -> ApiResult {
    let client = storage_client(&st).await?;
    let data = client
        .request(
            Method::POST,
            &format!("/api/admin/accounts/{id}/toggle"),
            None,
            None,
        )
        .await
        .map_err(|e| bad(e.to_string()))?;
    Ok(ok(json!({"ok": true, "data": data})))
}

async fn storage_account_default(
    State(st): State<Arc<AppState>>,
    Path(id): Path<i64>,
) -> ApiResult {
    let client = storage_client(&st).await?;
    let data = client
        .request(
            Method::POST,
            &format!("/api/admin/accounts/{id}/set-default"),
            None,
            None,
        )
        .await
        .map_err(|e| bad(e.to_string()))?;
    Ok(ok(json!({"ok": true, "data": data})))
}

async fn storage_account_refresh_profile(
    State(st): State<Arc<AppState>>,
    Path(id): Path<i64>,
) -> ApiResult {
    let client = storage_client(&st).await?;
    let data = client
        .request(
            Method::POST,
            &format!("/api/admin/accounts/{id}/refresh-profile"),
            None,
            None,
        )
        .await
        .map_err(|e| bad(e.to_string()))?;
    Ok(ok(json!({"ok": true, "data": data})))
}

async fn storage_account_refresh_auth(
    State(st): State<Arc<AppState>>,
    Path(id): Path<i64>,
) -> ApiResult {
    let client = storage_client(&st).await?;
    let data = client
        .request(
            Method::POST,
            &format!("/api/admin/accounts/{id}/refresh-auth"),
            None,
            None,
        )
        .await
        .map_err(|e| bad(e.to_string()))?;
    Ok(ok(json!({"ok": true, "data": data})))
}

fn parse_setting_bool(v: &Value) -> Option<bool> {
    if let Some(b) = v.as_bool() {
        return Some(b);
    }
    match v.as_str()?.trim().to_ascii_lowercase().as_str() {
        "true" | "1" | "on" | "yes" => Some(true),
        "false" | "0" | "off" | "no" => Some(false),
        _ => None,
    }
}

fn auth_refresh_item(enabled: bool) -> Value {
    json!({
        "key": crate::pan115::AUTH_REFRESH_SETTING,
        "value": if enabled { "true" } else { "false" },
        "default": "true",
    })
}

fn api_error_text(e: &ApiError) -> String {
    e.body
        .get("error")
        .and_then(Value::as_str)
        .map(str::to_string)
        .unwrap_or_else(|| format!("{:?}", e))
}

async fn storage_settings(State(st): State<Arc<AppState>>) -> ApiResult {
    let local_explicit = !st
        .state
        .get_setting(crate::pan115::AUTH_REFRESH_SETTING, Value::Null)
        .is_null();
    let mut local_enabled = st.pan115.active_refresh_enabled();
    let mut warning: Option<String> = None;
    let remote: Result<Value, String> = match storage_client(&st).await {
        Ok(client) => client
            .request(Method::GET, "/api/admin/settings", None, None)
            .await
            .map_err(|e| e.to_string()),
        Err(e) => Err(api_error_text(&e)),
    };
    let mut data = match remote {
        Ok(mut data) => {
            if let Some(items) = data.get_mut("items").and_then(Value::as_array_mut) {
                if let Some(pos) = items.iter().position(|it| {
                    it.get("key").and_then(Value::as_str)
                        == Some(crate::pan115::AUTH_REFRESH_SETTING)
                }) {
                    if !local_explicit {
                        if let Some(remote_enabled) =
                            parse_setting_bool(items[pos].get("value").unwrap_or(&Value::Null))
                        {
                            if remote_enabled != local_enabled {
                                st.pan115.set_active_refresh_enabled(remote_enabled);
                                local_enabled = remote_enabled;
                            }
                        }
                    }
                    let item = auth_refresh_item(local_enabled);
                    items[pos]["value"] = item["value"].clone();
                    items[pos]["default"] = item["default"].clone();
                } else {
                    items.insert(0, auth_refresh_item(local_enabled));
                }
            } else if let Some(obj) = data.as_object_mut() {
                obj.insert("items".into(), json!([auth_refresh_item(local_enabled)]));
            } else {
                data = json!({"items": [auth_refresh_item(local_enabled)]});
            }
            data
        }
        Err(e) => {
            warning = Some(format!(
                "多平台存储引擎设置暂不可用，已回退 115 原生认证保活设置：{e}"
            ));
            json!({"items": [auth_refresh_item(local_enabled)], "engine_available": false})
        }
    };
    if warning.is_some() {
        if let Some(obj) = data.as_object_mut() {
            obj.insert("engine_available".into(), json!(false));
        }
    }
    Ok(ok(json!({
        "ok": true,
        "data": data,
        "warning": warning,
        "native115": st.pan115.status(),
    })))
}

async fn storage_settings_update(
    State(st): State<Arc<AppState>>,
    body: Bytes,
) -> ApiResult {
    let v = parse_body(&body)?;
    let mut local_toggle: Option<bool> = None;
    if let Some(raw) = v.get(crate::pan115::AUTH_REFRESH_SETTING) {
        let enabled = parse_setting_bool(raw)
            .ok_or_else(|| bad("auth_active_refresh_enabled 需为 true/false"))?;
        st.pan115.set_active_refresh_enabled(enabled);
        local_toggle = Some(enabled);
    }
    let client = match storage_client(&st).await {
        Ok(client) => client,
        Err(e) => {
            if local_toggle.is_some() {
                return Ok(ok(json!({
                    "ok": true,
                    "data": {"items": [auth_refresh_item(local_toggle.unwrap_or(true))], "engine_available": false},
                    "warning": format!("已保存 115 原生认证保活设置；多平台存储引擎不可用，其余引擎设置未保存：{}", api_error_text(&e)),
                    "native115": st.pan115.status(),
                })));
            }
            return Err(bad(format!("多平台存储引擎不可用：{}", api_error_text(&e))));
        }
    };
    match client
        .request(Method::PUT, "/api/admin/settings", None, Some(v))
        .await
    {
        Ok(data) => Ok(ok(json!({
            "ok": true,
            "data": data,
            "native115": st.pan115.status(),
        }))),
        Err(e) if local_toggle.is_some() => Ok(ok(json!({
            "ok": true,
            "data": {"items": [auth_refresh_item(local_toggle.unwrap_or(true))], "engine_available": false},
            "warning": format!("已保存 115 原生认证保活设置；多平台存储引擎设置保存失败：{e}"),
            "native115": st.pan115.status(),
        }))),
        Err(e) => Err(bad(format!("保存存储引擎设置失败：{e}"))),
    }
}

async fn storage_overview(State(st): State<Arc<AppState>>) -> ApiResult {
    let client = storage_client(&st).await?;
    let data = client
        .request(Method::GET, "/api/admin/overview", None, None)
        .await
        .map_err(|e| bad(e.to_string()))?;
    Ok(ok(json!({"ok": true, "data": data})))
}

async fn storage_cache_clear(State(st): State<Arc<AppState>>) -> ApiResult {
    let client = storage_client(&st).await?;
    let data = client
        .request(Method::POST, "/api/admin/clear-cache", None, None)
        .await
        .map_err(|e| bad(e.to_string()))?;
    Ok(ok(json!({"ok": true, "data": data})))
}

async fn storage_oauth_start(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let v = parse_body(&body)?;
    let client = storage_client(&st).await?;
    let data = client
        .request(Method::POST, "/api/oauth/start", None, Some(v))
        .await
        .map_err(|e| bad(e.to_string()))?;
    Ok(ok(json!({"ok": true, "data": data})))
}

async fn storage_oauth_status(
    State(st): State<Arc<AppState>>,
    Path(id): Path<String>,
) -> ApiResult {
    let client = storage_client(&st).await?;
    let data = client
        .request(
            Method::GET,
            &format!("/api/oauth/status/{id}"),
            None,
            None,
        )
        .await
        .map_err(|e| bad(e.to_string()))?;
    Ok(ok(json!({"ok": true, "data": data})))
}

async fn storage_oauth_confirm(
    State(st): State<Arc<AppState>>,
    Path(id): Path<String>,
) -> ApiResult {
    let client = storage_client(&st).await?;
    let data = client
        .request(
            Method::POST,
            &format!("/api/oauth/confirm-received/{id}"),
            None,
            None,
        )
        .await
        .map_err(|e| bad(e.to_string()))?;
    Ok(ok(json!({"ok": true, "data": data})))
}

async fn storage_qr_start(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let v = parse_body(&body)?;
    let client = storage_client(&st).await?;
    let data = client
        .request(Method::POST, "/api/qr/start", None, Some(v))
        .await
        .map_err(|e| bad(e.to_string()))?;
    Ok(ok(json!({"ok": true, "data": data})))
}

async fn storage_qr_poll(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let v = parse_body(&body)?;
    let client = storage_client(&st).await?;
    let data = client
        .request(Method::POST, "/api/qr/poll", None, Some(v))
        .await
        .map_err(|e| bad(e.to_string()))?;
    Ok(ok(json!({"ok": true, "data": data})))
}

async fn lp_dirs(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let v = parse_body(&body)?;
    if native_active_payload(&st, &v) {
        let depth = v.get("depth").and_then(Value::as_i64).unwrap_or(3).clamp(1, 5) as usize;
        let max_dirs = v.get("max_dirs").and_then(Value::as_i64).unwrap_or(500).clamp(10, 2000) as usize;
        let mut roots: Vec<String> = v
            .get("roots")
            .and_then(Value::as_array)
            .map(|a| a.iter().filter_map(Value::as_str).map(|s| s.trim_matches('/').to_string()).filter(|s| !s.is_empty()).collect())
            .unwrap_or_default();
        if roots.is_empty() {
            if let Some(r) = v.get("root").and_then(Value::as_str).map(|s| s.trim_matches('/')).filter(|s| !s.is_empty()) {
                roots.push(r.to_string());
            }
        }
        st.fileindex.ensure_known();
        let anchors = canonical_actor_anchors(&roots);
        let mut seen_dirs: HashSet<String> = HashSet::new();
        let dirs: Vec<Value> = st
            .fileindex
            .dirs(0, &roots, depth, max_dirs)
            .into_iter()
            .filter_map(|mut it| {
                let path = canonical_actor_dir_path(&json_str(&it, "path"), &anchors);
                if path.is_empty() || !seen_dirs.insert(actor_path_identity(&path)) {
                    return None;
                }
                it["path"] = json!(path);
                Some(it)
            })
            .collect();
        return Ok(ok(json!({
            "ok": true, "roots": roots, "dirs": dirs, "scanned": 0,
            "cached": true, "native": true
        })));
    }
    let client = st.pool.client_for(&v).await.map_err(|e| bad(e.to_string()))?;
    let mut account_id = v.get("account_id").and_then(Value::as_i64).unwrap_or(0);
    if account_id == 0 {
        account_id = client.pick_account(None).await.map_err(|e| bad(e.to_string()))?.get("id").and_then(Value::as_i64).unwrap_or(0);
    }
    let depth = v.get("depth").and_then(Value::as_i64).unwrap_or(3).clamp(1, 5) as usize;
    let max_dirs = v.get("max_dirs").and_then(Value::as_i64).unwrap_or(500).clamp(10, 2000) as usize;
    let refresh = v.get("refresh").map(|x| bool_from(Some(x), false)).unwrap_or(false);
    let mut roots: Vec<String> = v
        .get("roots")
        .and_then(Value::as_array)
        .map(|a| a.iter().filter_map(Value::as_str).map(|s| s.trim_matches('/').to_string()).filter(|s| !s.is_empty()).collect())
        .unwrap_or_default();
    if roots.is_empty() {
        if let Some(r) = v.get("root").and_then(Value::as_str).map(|s| s.trim_matches('/')).filter(|s| !s.is_empty()) {
            roots.push(r.trim_matches('/').to_string());
        }
    }
    if roots.is_empty() {
        if let Ok(tasks) = client.strm_tasks().await {
            for t in tasks {
                let p = t.get("path").and_then(Value::as_str).unwrap_or("").trim_matches('/');
                if !p.is_empty() && !roots.contains(&p.to_string()) {
                    roots.push(p.to_string());
                }
            }
        }
    }
    // 优先用已加载的 fileindex，毫秒级返回；refresh=true 或索引未覆盖时才实时 BFS。
    if !refresh {
        st.fileindex.ensure_known();
        let anchors = canonical_actor_anchors(&roots);
        let mut seen_dirs: HashSet<String> = HashSet::new();
        let idx_dirs: Vec<Value> = st
            .fileindex
            .dirs(account_id, &roots, depth, max_dirs)
            .into_iter()
            .filter_map(|mut it| {
                let path = canonical_actor_dir_path(&json_str(&it, "path"), &anchors);
                if path.is_empty() || !seen_dirs.insert(actor_path_identity(&path)) {
                    return None;
                }
                it["path"] = json!(path);
                Some(it)
            })
            .collect();
        if !idx_dirs.is_empty() {
            return Ok(ok(json!({"ok": true, "roots": roots, "dirs": idx_dirs, "scanned": 0, "cached": true})));
        }
    }
    // 实时 BFS 受全局限速/风控冷却、调用次数与时间预算约束，并把发现的目录写回索引，
    // 重复调用直接命中 index 分支，避免每次 /api/litepan/dirs 都重走整棵目录树。
    if crate::cloud_guard::in_cooldown().await {
        return Ok(ok(json!({
            "ok": true, "roots": roots, "dirs": [], "scanned": 0,
            "cached": false, "truncated": true,
            "errors": ["云盘接口风控冷却中，已跳过实时目录扫描，请稍后重试"],
        })));
    }
    let anchors = canonical_actor_anchors(&roots);
    let mut seen_live: HashSet<String> = HashSet::new();
    let mut dirs = Vec::new();
    let mut upsert_rows: Vec<Value> = Vec::new();
    let mut visited = 0usize;
    let mut live_calls = 0usize;
    let live_call_budget = 80usize;
    let live_deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
    let mut truncated = false;
    'roots: for root in &roots {
        if live_calls >= live_call_budget
            || std::time::Instant::now() >= live_deadline
            || crate::cloud_guard::in_cooldown().await
        {
            truncated = true;
            break;
        }
        let rp = format!("/{}", root.trim_matches('/'));
        live_calls += 1;
        let Ok(resolved) = client.resolve_dir(account_id, &rp, false).await else {
            continue;
        };
        if crate::cloud_guard::in_cooldown().await {
            truncated = true;
            break;
        }
        let start_id = resolved.get("parent_id").and_then(Value::as_str).unwrap_or("").to_string();
        let mut queue: Vec<(String, String, usize)> = vec![(start_id, rp.trim_end_matches('/').to_string(), 0)];
        let mut head = 0usize;
        while head < queue.len() && dirs.len() < max_dirs && visited < max_dirs * 2 {
            if live_calls >= live_call_budget
                || std::time::Instant::now() >= live_deadline
                || crate::cloud_guard::in_cooldown().await
            {
                truncated = true;
                break 'roots;
            }
            let (pid, cur, d) = queue[head].clone();
            head += 1;
            if d >= depth || pid.is_empty() {
                continue;
            }
            visited += 1;
            live_calls += 1;
            let Ok(listed) = client.list_dir(account_id, &pid, "", None).await else {
                continue;
            };
            let items = listed.get("items").and_then(Value::as_array).cloned().unwrap_or_default();
            for it in items {
                if !json_bool(&it, "is_dir", false) {
                    continue;
                }
                let name = json_str(&it, "name");
                let id = json_str(&it, "id");
                if name.is_empty() {
                    continue;
                }
                let full = canonical_actor_dir_path(
                    &format!("{}/{}", cur.trim_end_matches('/'), name),
                    &anchors,
                );
                if full.is_empty() || !seen_live.insert(actor_path_identity(&full)) {
                    continue;
                }
                upsert_rows.push(json!({
                    "id": id, "name": name, "path": full,
                    "is_dir": true, "size": 0, "account_id": account_id,
                }));
                dirs.push(json!({"path": full, "name": name, "id": id}));
                if !id.is_empty() {
                    queue.push((id, format!("/{full}"), d + 1));
                }
                if dirs.len() >= max_dirs {
                    truncated = true;
                    break;
                }
            }
        }
    }
    if !upsert_rows.is_empty() {
        let _ = st.fileindex.upsert(account_id, &upsert_rows);
    }
    let mut errors: Vec<String> = Vec::new();
    if truncated {
        errors.push("实时目录扫描已按风控限速/时间预算提前结束，结果可能不完整，请稍后重试".to_string());
    }
    Ok(ok(json!({
        "ok": true, "roots": roots, "dirs": dirs, "scanned": visited,
        "cached": false, "truncated": truncated, "errors": errors,
    })))
}

async fn lp_organize(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let v = parse_body(&body)?;
    let client = st.pool.client_for(&v).await.map_err(|e| bad(e.to_string()))?;
    let account_id = json_i64(&v, "account_id", 0);
    let path = json_str(&v, "path");
    let code = detect_code(&json_str(&v, "code")).unwrap_or_else(|| json_str(&v, "code"));
    if path.is_empty() || code.is_empty() {
        return Err(bad("缺少 path/code"));
    }
    let resolved = client.resolve_dir(account_id, &path, false).await.map_err(|e| bad(e.to_string()))?;
    let pid = resolved.get("parent_id").and_then(Value::as_str).unwrap_or("").to_string();
    let items = client.list_dir(account_id, &pid, "", None).await.map_err(|e| bad(e.to_string()))?.get("items").and_then(Value::as_array).cloned().unwrap_or_default();
    Ok(ok(json!({"ok": true, "path": path, "code": code, "items": items.len(), "plan": {"keep": [], "junk": [], "rename": []}})))
}

async fn lp_list(State(st): State<Arc<AppState>>, headers: HeaderMap, body: Bytes) -> ApiResult {
    let v = parse_body(&body)?;
    if !ark_guard(&st, &headers, &v) {
        return Ok(ok_status(StatusCode::UNAUTHORIZED, json!({"ok": false, "ark": true, "login_required": true, "error": "请先登录 Ark-push 或提供正确的 X-Ark-Key"})));
    }
    let requested_account = json_i64(&v, "account_id", 0);
    if requested_account == LOCAL_ACCOUNT_ID {
        let path = v
            .get("path")
            .and_then(Value::as_str)
            .or_else(|| v.get("parent_id").and_then(Value::as_str))
            .unwrap_or("");
        let st_list = st.clone();
        let path_list = path.to_string();
        let listed = tokio::task::spawn_blocking(move || local_list_directory(&st_list, &path_list))
            .await
            .unwrap_or_else(|_| Err("本地目录列表任务异常中止".to_string()));
        return listed.map(ok).map_err(|e| bad(e));
    }
    if native_active_for(&st, requested_account) {
        let parent_id = v.get("parent_id").and_then(Value::as_str).unwrap_or("");
        let path = v.get("path").and_then(Value::as_str).unwrap_or("").trim_matches('/');
        let fresh = json_bool(&v, "fresh", false);
        let mut cache_base = path.trim_matches('/').to_string();
        if cache_base.is_empty() && !parent_id.is_empty() && parent_id != "0" {
            cache_base = st.fileindex.path_for_file_id(0, parent_id).unwrap_or_default();
        }
        // 目录缓存优先：打开过的目录立即返回；超过 60 秒再后台刷新，避免每次进入都干等 115 分页。
        if !fresh && (!cache_base.is_empty() || parent_id.is_empty() || parent_id == "0") {
            if let Some((items, last_scan)) = st.fileindex.children(0, &cache_base) {
                let now = chrono::Utc::now().timestamp();
                if now - last_scan > 60 {
                    let st2 = st.clone();
                    let base2 = cache_base.clone();
                    let parent2 = if parent_id.is_empty() { "0".to_string() } else { parent_id.to_string() };
                    tokio::spawn(async move {
                        if let Ok(items) = st2.pan115.list_files(&parent2).await {
                            let (_, removed) = st2.fileindex.replace_dir_with_removed(0, &base2, &parent2, &items);
                            if !removed.is_empty() {
                                cache_watch_paths_deleted(&st2, "cloud_sync", NATIVE_CACHE_ACCOUNT, &removed, &[], "115 目录缓存刷新发现已删除项");
                            }
                        }
                    });
                }
                return Ok(ok(json!({
                    "ok": true,
                    "account_id": NATIVE_ACCOUNT_ID,
                    "parent_id": parent_id,
                    "items": items,
                    "native": true,
                    "cached": true,
                })));
            }
        }
        // 点击子目录时前端已带 parent_id，直接按 parent_id 列目录，避免从根逐级 resolve 造成每次打开都等很久。
        let data = if !parent_id.is_empty() {
            let items = st.pan115.list_files(parent_id).await.map_err(|e| bad(e.to_string()))?;
            json!({"parent_id": parent_id, "items": items})
        } else if !path.is_empty() {
            st.pan115.resolve_dir(path, false).await.map_err(|e| bad(e.to_string()))?
        } else {
            let items = st.pan115.list_files(parent_id).await.map_err(|e| bad(e.to_string()))?;
            json!({"parent_id": parent_id, "items": items})
        };
        if let Some(items) = data.get("items").and_then(Value::as_array) {
            let base = data
                .get("path")
                .and_then(Value::as_str)
                .unwrap_or(path)
                .trim_matches('/')
                .to_string();
            let pid = data
                .get("parent_id")
                .and_then(Value::as_str)
                .unwrap_or(parent_id)
                .to_string();
            let (_, removed) = st.fileindex.replace_dir_with_removed(0, &base, &pid, items);
            if !removed.is_empty() {
                cache_watch_paths_deleted(&st, "cloud_sync", NATIVE_CACHE_ACCOUNT, &removed, &[], "网盘目录列表发现已删除项");
            }
        }
        return Ok(ok(json!({
            "ok": true, "account_id": NATIVE_ACCOUNT_ID,
            "parent_id": data.get("parent_id").cloned().unwrap_or(json!(parent_id)),
            "items": data.get("items").cloned().unwrap_or(json!([])),
            "native": true,
        })));
    }
    let client = st.pool.client_for(&v).await.map_err(|e| bad(e.to_string()))?;
    let mut account_id = v.get("account_id").and_then(Value::as_i64).unwrap_or(0);
    if account_id == 0 {
        account_id = client.pick_account(None).await.map_err(|e| bad(e.to_string()))?.get("id").and_then(Value::as_i64).unwrap_or(0);
    }
    let fresh = json_bool(&v, "fresh", false);
    let parent_id = v.get("parent_id").and_then(Value::as_str).unwrap_or("");
    let path = v.get("path").and_then(Value::as_str).unwrap_or("");
    let mut base = path.trim_matches('/').to_string();
    if base.is_empty() && !parent_id.is_empty() {
        base = st.fileindex.path_for_file_id(account_id, parent_id).unwrap_or_default();
    }
    let cache_allowed = !base.is_empty() || parent_id.is_empty();
    // 目录缓存优先：曾经打开/后台同步过的目录立即返回，不再等网盘接口冷加载。
    if !fresh && cache_allowed {
        if let Some((items, last_scan)) = st.fileindex.children(account_id, &base) {
            let stale = chrono::Utc::now().timestamp() - last_scan > 60;
            if stale {
                let st2 = st.clone();
                let client2 = client.clone();
                let base2 = base.clone();
                let parent2 = parent_id.to_string();
                tokio::spawn(async move {
                    if let Ok(data) = client2.list_dir(account_id, &parent2, "", Some(25)).await {
                        if let Some(items) = data.get("items").and_then(Value::as_array) {
                            let pid = data
                                .get("parent_id")
                                .and_then(Value::as_str)
                                .unwrap_or(&parent2)
                                .to_string();
                            let (_, removed) = st2.fileindex.replace_dir_with_removed(account_id, &base2, &pid, items);
                            if !removed.is_empty() {
                                cache_watch_paths_deleted(&st2, "cloud_sync", account_id, &removed, &[], "网盘目录刷新发现已删除项");
                            }
                        }
                    }
                });
            }
            return Ok(ok(json!({
                "ok": true,
                "account_id": account_id,
                "parent_id": parent_id,
                "items": items,
                "cached": true,
            })));
        }
    }
    let list_path = if parent_id.is_empty() { path } else { "" };
    let data = if fresh {
        client.list_dir_fresh(account_id, parent_id, list_path, Some(25)).await
    } else {
        client.list_dir(account_id, parent_id, list_path, Some(25)).await
    }
    .map_err(|e| bad(e.to_string()))?;
    if let Some(items) = data.get("items").and_then(Value::as_array) {
        let pid = data
            .get("parent_id")
            .and_then(Value::as_str)
            .unwrap_or(parent_id)
            .to_string();
        let mut base = base;
        if base.is_empty() && !pid.is_empty() {
            base = st.fileindex.path_for_file_id(account_id, &pid).unwrap_or_default();
        }
        if !base.is_empty() || pid.is_empty() {
            let (_, removed) = st.fileindex.replace_dir_with_removed(account_id, &base, &pid, items);
            if !removed.is_empty() {
                cache_watch_paths_deleted(&st, "cloud_sync", account_id, &removed, &[], "网盘目录列表发现已删除项");
            }
        }
    }
    Ok(ok(json!({"ok": true, "account_id": account_id, "parent_id": data.get("parent_id").cloned().unwrap_or(json!(parent_id)), "items": data.get("items").cloned().unwrap_or(json!([]))})))
}

fn media_info_cache() -> &'static parking_lot::RwLock<HashMap<String, (Instant, Value)>> {
    static CACHE: std::sync::OnceLock<
        parking_lot::RwLock<HashMap<String, (Instant, Value)>>,
    > = std::sync::OnceLock::new();
    CACHE.get_or_init(|| parking_lot::RwLock::new(HashMap::new()))
}

async fn probe_media_info_source(
    st: &Arc<AppState>,
    payload: &Value,
    file_id: &str,
    name: &str,
    account_id: i64,
    http: reqwest::Client,
) -> Result<Option<crate::media_info::MediaProbe>, String> {
    if file_id.trim().is_empty() {
        return Err("缺少 file_id".into());
    }
    let ua = "Ark-push/1.0";
    if account_id == LOCAL_ACCOUNT_ID {
        let path = local_relative_path(st, file_id)?;
        if !path.is_file() {
            return Err("本地文件不存在".into());
        }
        let probe = crate::media_info::probe_local(&path, name).await?;
        if probe.is_some() {
            return Ok(probe);
        }
        if let Some(bin) = crate::ffmpeg::which(&st.cfg.state_dir) {
            return crate::media_info::probe_with_ffmpeg(&bin, &path.to_string_lossy()).await;
        }
        return Ok(None);
    }
    if native_active_for(st, account_id) {
        let native_id = if account_id == 0 {
            NATIVE_ACCOUNT_ID
        } else {
            account_id
        };
        let url = st.playback.resolve_redirect_url(native_id, file_id, ua).await?;
        let mut src = crate::media_info::ProbeSource::remote(http, url, ua.to_string());
        let probe = crate::media_info::probe_source(&mut src, name).await?;
        if probe.is_some() {
            return Ok(probe);
        }
        return Ok(None);
    }
    let client = st
        .pool
        .client_for(payload)
        .await
        .map_err(|e| e.to_string())?;
    let mut src = crate::media_info::ProbeSource::litepan(
        client,
        http,
        account_id,
        file_id.to_string(),
        name.to_string(),
        ua.to_string(),
    );
    let probe = crate::media_info::probe_source(&mut src, name).await?;
    Ok(probe)
}

async fn probe_media_info_item(
    st: Arc<AppState>,
    payload: Value,
    item: Value,
    http: reqwest::Client,
) -> Value {
    let file_id = json_str(&item, "file_id");
    let name = json_str(&item, "name");
    let size = json_i64(&item, "size", 0);
    let account_id = json_i64(&payload, "account_id", 0);
    let cache_key = format!("{account_id}:{file_id}:{size}");
    if let Some((at, val)) = media_info_cache().read().get(&cache_key).cloned() {
        if at.elapsed() < Duration::from_secs(7 * 24 * 3600) {
            return val;
        }
    }
    let result = match probe_media_info_source(&st, &payload, &file_id, &name, account_id, http).await {
        Ok(Some(probe)) => {
            let resolution = crate::media_info::resolution_label(probe.width, probe.height);
            let dur_text = crate::media_info::duration_text(probe.duration);
            if resolution.is_none() && dur_text.is_none() {
                json!({"file_id": file_id, "ok": false})
            } else {
                json!({
                    "file_id": file_id,
                    "ok": true,
                    "width": probe.width,
                    "height": probe.height,
                    "duration": probe.duration,
                    "resolution": resolution,
                    "duration_text": dur_text,
                    "duration_clock": crate::media_info::duration_clock(probe.duration),
                })
            }
        }
        Ok(None) => json!({"file_id": file_id, "ok": false}),
        Err(e) => {
            tracing::debug!("媒体信息探测失败 {account_id}/{file_id}: {e}");
            json!({"file_id": file_id, "ok": false, "error": e})
        }
    };
    {
        let mut cache = media_info_cache().write();
        if cache.len() > 3000 {
            cache.retain(|_, (at, _)| at.elapsed() < Duration::from_secs(7 * 24 * 3600));
            if cache.len() > 3000 {
                cache.clear();
            }
        }
        cache.insert(cache_key, (Instant::now(), result.clone()));
    }
    result
}

async fn lp_media_info(State(st): State<Arc<AppState>>, headers: HeaderMap, body: Bytes) -> ApiResult {
    let v = parse_body(&body)?;
    if !ark_guard(&st, &headers, &v) {
        return Ok(ok_status(StatusCode::UNAUTHORIZED, json!({"ok": false, "ark": true, "login_required": true, "error": "请先登录 Ark-push 或提供正确的 X-Ark-Key"})));
    }
    let account_id = json_i64(&v, "account_id", 0);
    let mut items: Vec<Value> = v
        .get("items")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    if items.is_empty() && !json_str(&v, "file_id").is_empty() {
        items.push(json!({
            "file_id": json_str(&v, "file_id"),
            "name": json_str(&v, "name"),
            "size": json_i64(&v, "size", 0),
        }));
    }
    items.truncate(40);
    if items.is_empty() {
        return Ok(ok(json!({"ok": true, "items": []})));
    }
    let http = crate::media_info::http_client();
    let payload = json!({
        "account_id": account_id,
        "litepan_url": v.get("litepan_url").cloned().unwrap_or(Value::Null),
        "username": v.get("username").cloned().unwrap_or(Value::Null),
        "password": v.get("password").cloned().unwrap_or(Value::Null),
    });
    let results: Vec<Value> = futures::stream::iter(items.into_iter())
        .map(|item| {
            let st2 = st.clone();
            let payload2 = payload.clone();
            let http2 = http.clone();
            async move { probe_media_info_item(st2, payload2, item, http2).await }
        })
        .buffer_unordered(2)
        .collect()
        .await;
    Ok(ok(json!({"ok": true, "items": results})))
}

async fn lp_resolve(State(st): State<Arc<AppState>>, headers: HeaderMap, body: Bytes) -> ApiResult {
    let v = parse_body(&body)?;
    if !ark_guard(&st, &headers, &v) {
        return Ok(ok_status(StatusCode::UNAUTHORIZED, json!({"ok": false, "ark": true, "login_required": true, "error": "请先登录 Ark-push 或提供正确的 X-Ark-Key"})));
    }
    let requested_account = json_i64(&v, "account_id", 0);
    let path = json_str(&v, "path").trim_matches('/').to_string();
    if path.is_empty() {
        return Err(bad("缺少 path"));
    }
    if requested_account == LOCAL_ACCOUNT_ID {
        return Err(bad("本地目录不需要解析网盘路径"));
    }
    if native_active_for(&st, requested_account) {
        let resolved = st
            .pan115
            .resolve_dir_root_fallback(&path)
            .await
            .map_err(|e| bad(e.to_string()))?;
        return Ok(ok(json!({
            "ok": true,
            "account_id": NATIVE_ACCOUNT_ID,
            "parent_id": json_str(&resolved, "parent_id"),
            "path": json_str(&resolved, "path"),
            "native": true,
        })));
    }
    let client = st.pool.client_for(&v).await.map_err(|e| bad(e.to_string()))?;
    let account_id = if requested_account == 0 {
        client.pick_account(None).await.map_err(|e| bad(e.to_string()))?.get("id").and_then(Value::as_i64).unwrap_or(0)
    } else {
        requested_account
    };
    let resolved = client
        .resolve_dir_root_fallback(account_id, &path)
        .await
        .map_err(|e| bad(e.to_string()))?;
    Ok(ok(json!({
        "ok": true,
        "account_id": account_id,
        "parent_id": json_str(&resolved, "parent_id"),
        "path": json_str(&resolved, "path"),
    })))
}

/// 列出某个目录（带 TTL 缓存）。返回 (目录内名字集合, 原始 items)。
/// Err("notfound") 表示目录已不存在；其它 Err 表示网络/接口异常。
async fn dir_listing(
    cache: &DirCache,
    store: &ActorStore,
    account_id: i64,
    parent: &str,
    known_id: Option<&str>,
) -> Result<(Arc<HashSet<String>>, Arc<Vec<Value>>), String> {
    if let Some(cached) = cache.get(account_id, parent) {
        return Ok(cached);
    }
    let pid = match known_id {
        Some(id) if !id.is_empty() => id.to_string(),
        _ => match store.resolve_dir(parent).await {
            Ok(v) => v
                .get("parent_id")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string(),
            Err(e) => return Err(e),
        },
    };
    if pid.is_empty() {
        return Err("notfound".into());
    }
    match store.list_dir(&pid, "", false).await {
        Ok(listed) => {
            let rows: Vec<Value> = listed
                .get("items")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();
            let names: HashSet<String> = rows.iter().map(|x| json_str(x, "name")).collect();
            let names = Arc::new(names);
            let rows = Arc::new(rows);
            cache.put(account_id, parent, names.clone(), rows.clone());
            Ok((names, rows))
        }
        Err(e) => Err(e),
    }
}

/// 索引里的目录 path -> id，省掉 resolve_dir 往返。
fn dir_id_map(fileindex: &NetCache) -> HashMap<String, String> {
    let mut map = HashMap::new();
    for d in fileindex.all_dirs_cached().iter() {
        let p = json_str(&d, "path").trim_matches('/').to_string();
        let id = json_str(&d, "id");
        if !p.is_empty() && !id.is_empty() {
            map.insert(p, id);
        }
    }
    map
}

/// 按父目录批量校验搜索候选：同一目录只列一次、并发请求、带 TTL 缓存。
async fn validate_index_hits(
    cache: Arc<DirCache>,
    store: ActorStore,
    fileindex: Arc<NetCache>,
    buckets: Arc<BucketCache>,
    account_id: i64,
    items: Vec<Value>,
) -> (Vec<Value>, HashSet<String>) {
    let mut by_parent: HashMap<String, Vec<Value>> = HashMap::new();
    let mut valid: Vec<Value> = Vec::new();
    for it in items {
        let path = json_str(&it, "path").trim_matches('/').to_string();
        if path.is_empty() {
            continue;
        }
        match path.rsplit_once('/') {
            Some((parent, _)) if !parent.is_empty() => {
                by_parent.entry(parent.to_string()).or_default().push(it);
            }
            // 根目录下的条目没有可列出的父目录，直接保留。
            _ => valid.push(it),
        }
    }
    if by_parent.is_empty() {
        return (valid, HashSet::new());
    }
    let dir_ids = dir_id_map(&fileindex);
    let parents: Vec<(String, bool)> = by_parent
        .iter()
        .map(|(p, g)| {
            (
                p.clone(),
                g.iter().all(|x| json_bool(x, "is_dir", false)),
            )
        })
        .collect();
    let results: Vec<(String, Result<(Arc<HashSet<String>>, Arc<Vec<Value>>), String>)> =
        futures::stream::iter(parents.into_iter().map(|(parent, dirs_only)| {
            let cache = cache.clone();
            let store = store.clone();
            let buckets = buckets.clone();
            let known = dir_ids.get(&parent).cloned();
            async move {
                // 演员目录（纯目录校验）优先用持久桶缓存，重启后也不用再列网盘。
                if dirs_only {
                    if let Some(list) = buckets.get(account_id, &parent, 6 * 3600) {
                        let names: HashSet<String> = list.into_iter().map(|(n, _)| n).collect();
                        return (parent, Ok((Arc::new(names), Arc::new(Vec::new()))));
                    }
                }
                let res = match tokio::time::timeout(
                    Duration::from_secs(6),
                    dir_listing(&cache, &store, account_id, &parent, known.as_deref()),
                )
                .await
                {
                    Ok(r) => r,
                    Err(_) => Err("timeout".to_string()),
                };
                if dirs_only {
                    if let Ok((_, rows)) = &res {
                        buckets.put(account_id, &parent, rows.as_ref());
                    }
                }
                (parent, res)
            }
        }))
        .buffer_unordered(1)
        .collect()
        .await;
    buckets.save();

    let mut stale = HashSet::new();
    for (parent, res) in results {
        let group = by_parent.remove(&parent).unwrap_or_default();
        match res {
            Ok((names, _)) => {
                let mut final_names = names;
                // LitePan 的目录列表有缓存：刚下载的文件可能还不在缓存里。
                // 有名字对不上时强制刷新该目录一次，避免把真实文件误判为已删除。
                if group
                    .iter()
                    .any(|it| !final_names.contains(&json_str(it, "name")))
                {
                    let resolved = tokio::time::timeout(
                        Duration::from_secs(5),
                        store.resolve_dir(&parent),
                    )
                    .await;
                    if let Ok(Ok(resolved)) = resolved {
                        let pid = resolved
                            .get("parent_id")
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .to_string();
                        if !pid.is_empty() {
                            let listed = tokio::time::timeout(
                                Duration::from_secs(10),
                                store.list_dir(&pid, "", true),
                            )
                            .await;
                            if let Ok(Ok(listed)) = listed {
                                let rows = listed
                                    .get("items")
                                    .and_then(Value::as_array)
                                    .cloned()
                                    .unwrap_or_default();
                                let set: HashSet<String> = rows
                                    .iter()
                                    .map(|x| json_str(x, "name"))
                                    .collect();
                                final_names = Arc::new(set);
                                if group.iter().all(|x| json_bool(x, "is_dir", false)) {
                                    buckets.put(account_id, &parent, &rows);
                                }
                            }
                        }
                    }
                }
                for it in group {
                    if final_names.contains(&json_str(&it, "name")) {
                        valid.push(it);
                    } else {
                        stale.insert(json_str(&it, "path").trim_matches('/').to_string());
                    }
                }
            }
            Err(err) if err == "notfound" => {
                for it in group {
                    stale.insert(json_str(&it, "path").trim_matches('/').to_string());
                }
            }
            // 网络异常时保守保留，避免把可用结果误删。
            Err(_) => valid.extend(group),
        }
    }
    (valid, stale)
}

/// 按父目录批量校验目录是否仍然存在（复用搜索的并发 + TTL 缓存）。
async fn filter_existing_dirs(
    cache: Arc<DirCache>,
    store: ActorStore,
    fileindex: Arc<NetCache>,
    buckets: Arc<BucketCache>,
    account_id: i64,
    paths: Vec<String>,
) -> Vec<String> {
    let items: Vec<Value> = paths
        .into_iter()
        .map(|p| {
            let name = p.rsplit('/').next().unwrap_or("").to_string();
            json!({"path": p, "name": name, "is_dir": true})
        })
        .collect();
    let (valid, _) = validate_index_hits(cache, store, fileindex, buckets, account_id, items).await;
    valid
        .iter()
        .map(|v| json_str(v, "path").trim_matches('/').to_string())
        .filter(|p| !p.is_empty())
        .collect()
}

fn looks_like_actor_query(k: &str) -> bool {
    k.chars().any(|c| {
        let u = c as u32;
        (0x3040..=0x30ff).contains(&u) || (0x4e00..=0x9fff).contains(&u)
    })
}

/// Local `.strm` files are generated by Ark itself and therefore never exist
/// in the remote storage directory. Validate them against STRM_ROOT instead of
/// asking the storage driver, otherwise every local STRM hit is treated as a
/// deleted remote file and silently dropped from search results.
fn local_strm_path(st: &AppState, path: &str) -> Option<PathBuf> {
    let raw = path.trim().trim_matches('/');
    if raw.is_empty() {
        return None;
    }
    let root = FsPath::new(&st.cfg.strm_root);
    let candidate = if FsPath::new(raw).is_absolute() {
        PathBuf::from(raw)
    } else {
        root.join(raw)
    };
    if FsPath::new(raw)
        .components()
        .any(|c| matches!(c, std::path::Component::ParentDir))
    {
        return None;
    }
    if !candidate.starts_with(root) {
        return None;
    }
    candidate.is_file().then_some(candidate)
}

/// STRM 根目录相对本地存储根目录的路径（用于把 STRM 索引路径映射成"本地硬盘"里的真实相对路径）。
fn local_strm_rel_root(st: &AppState) -> Option<(PathBuf, String)> {
    let root = local_root_path(st).ok()?;
    let root_real = std::fs::canonicalize(&root).unwrap_or(root);
    let strm_real = std::fs::canonicalize(&st.cfg.strm_root)
        .unwrap_or_else(|_| PathBuf::from(st.cfg.strm_root.trim_end_matches('/')));
    let rel = resolve_local_strm_rel_root(&root_real, &strm_real)?;
    Some((root_real, rel))
}

fn local_strm_local_rel(rel_root: &str, path: &str) -> String {
    let path = path.trim_matches('/');
    let rel_root = rel_root.trim_matches('/');
    if path.is_empty() {
        return String::new();
    }
    if rel_root.is_empty() {
        path.to_string()
    } else {
        format!("{rel_root}/{path}")
    }
}

/// Convert globally indexed STRM documents into ordinary search hits.
/// The global FTS index has no account column; these hits are local files
/// shared by all accounts, so they are always attributed to the local disk
/// account and must not be validated against a remote directory listing.
fn local_strm_hits(st: &AppState, keyword: &str, limit: usize) -> Vec<Value> {
    let result = st.search.search(&json!({
        "q": keyword,
        "limit": limit.clamp(1, 200),
        "attributesToRetrieve": ["id", "path", "filename", "stem", "size", "ext", "title"],
    }));
    let Some(hits) = result.get("hits").and_then(Value::as_array) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    let mut seen = HashSet::new();
    let rel_root = local_strm_rel_root(st).map(|(_, r)| r).unwrap_or_default();
    for hit in hits {
        let path = json_str(hit, "path").trim_matches('/').to_string();
        if path.is_empty() || !path.to_ascii_lowercase().ends_with(".strm") {
            continue;
        }
        let name = {
            let filename = json_str(hit, "filename");
            if filename.is_empty() {
                path.rsplit('/').next().unwrap_or("").to_string()
            } else {
                filename
            }
        };
        // 只按文件名/番号命中，避免搜索演员名时把该演员目录下的所有 STRM 全部列出来。
        if !match_keyword(keyword, &name) {
            continue;
        }
        if local_strm_path(st, &path).is_none() || !seen.insert(path.clone()) {
            continue;
        }
        let id = {
            let id = json_str(hit, "id");
            if id.is_empty() { doc_id(&path) } else { id }
        };
        let local_rel = local_strm_local_rel(&rel_root, &path);
        out.push(json!({
            "id": id,
            "name": name,
            "path": path,
            "local_rel": local_rel,
            "is_dir": false,
            "size": json_i64(hit, "size", 0),
            "local_strm": true,
            "account_id": LOCAL_ACCOUNT_ID,
            "account_label": "本地 STRM",
        }));
    }
    out
}

fn local_dir_identity(path: &FsPath) -> Option<(u64, u64)> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let meta = std::fs::metadata(path).ok()?;
        Some((meta.dev(), meta.ino()))
    }
    #[cfg(not(unix))]
    {
        let _ = path;
        None
    }
}

/// 计算 STRM_ROOT 相对本地存储根目录的路径。STRM_ROOT 若通过 bind mount
/// 挂进容器（如 /app/strm ← /mnt/strm/litepan），strip_prefix 得不到相对路径，
/// 此时按设备号 + inode 在本地根目录里定位同一个目录。
fn resolve_local_strm_rel_root(root: &FsPath, strm_real: &FsPath) -> Option<String> {
    // 映射关系在挂载不变时是静态的：旧实现每次本地搜索都从本地根 BFS 最多 6000 个目录并逐目录
    // stat，NFS/SMB 上单次可达数秒；这里缓存结果（含失败结果），避免每个关键词都重走一遍。
    static CACHE: std::sync::LazyLock<
        parking_lot::Mutex<HashMap<(String, String), (Option<String>, Instant)>>,
    > = std::sync::LazyLock::new(|| parking_lot::Mutex::new(HashMap::new()));
    const CACHE_TTL_SECS: u64 = 300;
    let cache_key = (
        root.to_string_lossy().replace('\\', "/"),
        strm_real.to_string_lossy().replace('\\', "/"),
    );
    {
        let cache = CACHE.lock();
        if let Some((hit, at)) = cache.get(&cache_key) {
            if at.elapsed().as_secs() <= CACHE_TTL_SECS {
                return hit.clone();
            }
        }
    }
    let resolved = resolve_local_strm_rel_root_uncached(root, strm_real);
    {
        let mut cache = CACHE.lock();
        if cache.len() >= 16 {
            cache.retain(|_, (_, at)| at.elapsed().as_secs() <= CACHE_TTL_SECS);
        }
        cache.insert(cache_key, (resolved.clone(), Instant::now()));
    }
    resolved
}

fn resolve_local_strm_rel_root_uncached(root: &FsPath, strm_real: &FsPath) -> Option<String> {
    if let Ok(rel) = strm_real.strip_prefix(root) {
        return Some(
            rel.to_string_lossy()
                .replace('\\', "/")
                .trim_matches('/')
                .to_string(),
        );
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let (root_dev, _) = local_dir_identity(root)?;
        let (target_dev, target_ino) = local_dir_identity(strm_real)?;
        // 设备号不同（例如 /mnt 是 NFS/SMB，/app/strm 是另一个挂载）时不可能在目录树内，
        // 直接判定失败，不再逐目录 stat 遍历本地根。
        if root_dev != target_dev {
            return None;
        }
        let deadline = Instant::now() + Duration::from_millis(800);
        let mut queue: std::collections::VecDeque<(PathBuf, String, usize)> =
            std::collections::VecDeque::new();
        queue.push_back((root.to_path_buf(), String::new(), 0));
        let mut visited = 0usize;
        while let Some((dir, rel, depth)) = queue.pop_front() {
            if visited >= 6000 || Instant::now() >= deadline {
                break;
            }
            visited += 1;
            let Ok(entries) = std::fs::read_dir(&dir) else {
                continue;
            };
            let mut children: Vec<(PathBuf, String)> = Vec::new();
            for entry in entries.flatten() {
                if Instant::now() >= deadline {
                    return None;
                }
                let name = entry.file_name().to_string_lossy().to_string();
                if name.starts_with('.') {
                    continue;
                }
                let is_dir = entry
                    .file_type()
                    .map(|t| t.is_dir())
                    .unwrap_or(false);
                if !is_dir {
                    continue;
                }
                let child_rel = if rel.is_empty() {
                    name
                } else {
                    format!("{rel}/{name}")
                };
                let Ok(meta) = std::fs::metadata(entry.path()) else {
                    continue;
                };
                if meta.dev() == target_dev && meta.ino() == target_ino {
                    return Some(child_rel);
                }
                if depth < 7 {
                    children.push((entry.path(), child_rel));
                }
            }
            // 优先进入名称里带 strm 的目录（STRM 输出目录通常如此），减少无谓扫描。
            children.sort_by_key(|(_, rel)| !rel.to_ascii_lowercase().contains("strm"));
            for (path, rel) in children {
                queue.push_back((path, rel, depth + 1));
            }
        }
    }
    None
}

/// Derive local folder paths from STRM index docs. STRM_ROOT often lives inside
/// the local storage root (for example /mnt/strm/litepan), so a folder that only
/// contains .strm files can be located without scanning the whole disk.
fn path_within_scope(rel: &str, scope_path: Option<&str>) -> bool {
    match scope_path {
        None => true,
        Some(scope) if scope.is_empty() => true,
        Some(scope) => {
            rel == scope
                || rel
                    .strip_prefix(scope)
                    .map(|rest| rest.starts_with('/'))
                    .unwrap_or(false)
        }
    }
}

fn path_within_any_scope(rel: &str, scope_paths: &[String]) -> bool {
    if scope_paths.is_empty() {
        return true;
    }
    scope_paths
        .iter()
        .any(|scope| path_within_scope(rel, Some(scope.as_str())))
}

fn local_folder_candidates_from_strm_index(
    st: &AppState,
    root: &FsPath,
    keywords: &[String],
    limit: usize,
    scope_path: Option<&str>,
) -> Vec<(String, String)> {
    let mut out: Vec<(String, String)> = Vec::new();
    if keywords.is_empty() || limit == 0 {
        return out;
    }
    let strm_real = std::fs::canonicalize(&st.cfg.strm_root)
        .unwrap_or_else(|_| PathBuf::from(st.cfg.strm_root.trim_end_matches('/')));
    let Some(rel_root_str) = resolve_local_strm_rel_root(root, &strm_real) else {
        return out;
    };
    let mut seen: HashSet<String> = HashSet::new();
    for kw in keywords {
        let result = st.search.search(&json!({
            "q": kw,
            "limit": 200,
            "attributesToRetrieve": ["path"],
        }));
        let Some(hits) = result.get("hits").and_then(Value::as_array) else {
            continue;
        };
        for hit in hits {
            let hit_path = json_str(hit, "path").trim_matches('/').to_string();
            if hit_path.is_empty()
                || !hit_path.to_ascii_lowercase().ends_with(".strm")
                || local_strm_path(st, &hit_path).is_none()
            {
                continue;
            }
            let parts: Vec<&str> = hit_path.split('/').filter(|s| !s.is_empty()).collect();
            if parts.len() < 2 {
                continue;
            }
            let mut cur = rel_root_str.clone();
            let mut abs = root.to_path_buf();
            if !cur.is_empty() {
                for seg in cur.split('/').filter(|s| !s.is_empty()) {
                    abs.push(seg);
                }
            }
            for seg in &parts[..parts.len() - 1] {
                if !cur.is_empty() {
                    cur.push('/');
                }
                cur.push_str(seg);
                abs.push(seg);
                if !keywords.iter().any(|k| match_keyword(k, seg)) {
                    continue;
                }
                if path_within_scope(&cur, scope_path) && abs.is_dir() && seen.insert(cur.clone()) {
                    out.push((cur.clone(), (*seg).to_string()));
                    if out.len() >= limit {
                        return out;
                    }
                }
            }
        }
    }
    out
}

fn sort_search_items(items: &mut [Value]) {
    items.sort_by(|a, b| {
        json_bool(b, "is_dir", false).cmp(&json_bool(a, "is_dir", false))
    });
}

/// Derive actor folders from the global FTS/STRM index. This is instant and
/// avoids a cold network scan of every `mov-*` bucket for actors whose STRM
/// files have already been generated.
fn actor_dirs_from_search_index(
    st: &AppState,
    names: &[String],
    limit: usize,
) -> HashMap<String, Vec<String>> {
    let mut out: HashMap<String, Vec<String>> = HashMap::new();
    let anchors = canonical_actor_anchors(&[]);
    for name in names {
        let result = st.search.search(&json!({
            "q": name,
            "limit": limit.clamp(1, 200),
            "attributesToRetrieve": ["path", "filename"],
        }));
        let Some(hits) = result.get("hits").and_then(Value::as_array) else {
            continue;
        };
        for hit in hits {
            let path_owned = json_str(hit, "path");
            let parts_owned = normalize_path_segments(&path_owned);
            if parts_owned.len() < 2 {
                continue;
            }
            for (index, part) in parts_owned.iter().enumerate().take(parts_owned.len() - 1) {
                if !actor_name_hit(part, name) {
                    continue;
                }
                let dir = canonical_actor_dir_path(
                    &parts_owned[..=index].join("/"),
                    &anchors,
                );
                if normalize_path_segments(&dir).len() < 2 {
                    break;
                }
                let list = out.entry(name.clone()).or_default();
                let existing = canonical_actor_dir_list(list, &anchors);
                if !existing
                    .iter()
                    .any(|p| actor_path_identity(p) == actor_path_identity(&dir))
                    && list.len() < 20
                {
                    list.push(dir);
                }
                break;
            }
        }
    }
    out
}

/// 搜索结果只保留真正命中关键词的条目：文件按名称命中，文件夹可按名称或完整路径命中，
/// 避免搜索演员名时把演员目录下的所有文件/子目录一起刷出来。
fn search_item_hit(keyword: &str, name: &str, path: &str, is_dir: bool) -> bool {
    match_keyword(keyword, name) || (is_dir && match_keyword(keyword, path))
}

/// 本地硬盘搜索时间预算 / 目录数 / 结果数上限（按需触发的用户搜索，网络文件系统也允许扫描，
/// 与自动匹配文件夹的挂载点感知遍历（walk_local_pool_folders）各自独立，互不影响）。
const LOCAL_SEARCH_TIME_BUDGET_MS: u64 = 10_000;
const LOCAL_SEARCH_MAX_DIRS: usize = 80_000;
const LOCAL_SEARCH_MAX_ITEMS: usize = 2000;
const LOCAL_SEARCH_MAX_DEPTH: usize = 24;
/// 命中目录后展开其子目录/视频文件的预算（按命中目录数均摊）。
const LOCAL_SEARCH_EXPAND_TIME_MS: u64 = 2_500;
const LOCAL_SEARCH_EXPAND_MAX_DIRS: usize = 4_000;
const LOCAL_SEARCH_EXPAND_MAX_ITEMS: usize = 600;
const LOCAL_SEARCH_EXPAND_MAX_PER_DIR: usize = 200;
const LOCAL_SEARCH_EXPAND_MAX_DEPTH: usize = 6;

type LocalSearchComputed = (Vec<Value>, bool, Vec<String>);

struct LocalSearchWalkResult {
    items: Vec<Value>,
    dir_hits: Vec<String>,
    truncated: bool,
}

fn local_search_video_item(rel: &str, name: &str, size: u64) -> Value {
    json!({
        "id": rel, "name": name, "path": rel,
        "is_dir": false, "size": size,
        "account_id": LOCAL_ACCOUNT_ID, "account_label": "本地硬盘",
    })
}

fn local_search_dir_item(rel: &str, name: &str) -> Value {
    json!({
        "id": rel, "name": name, "path": rel,
        "is_dir": true, "size": 0,
        "account_id": LOCAL_ACCOUNT_ID, "account_label": "本地硬盘",
    })
}

/// 广度优先遍历本地目录，按名称收集匹配的文件夹与非 STRM 文件。
/// 同时返回命中的目录（供上层展开目录内的视频文件，避免“只找到作者目录没有视频”）。
/// 返回命中项、命中目录相对路径（相对本地存储根目录）以及是否因预算提前结束。
#[cfg(test)]
fn local_search_walk(
    start: &FsPath,
    start_rel: &str,
    keyword: &str,
    root_real: &FsPath,
    mounts: &[(PathBuf, String)],
    deadline: std::time::Instant,
) -> LocalSearchWalkResult {
    let mut out: Vec<Value> = Vec::new();
    let mut dir_hits: Vec<String> = Vec::new();
    let mut truncated = false;
    let start_abs = std::fs::canonicalize(start).unwrap_or_else(|_| start.to_path_buf());
    let mount_type = |p: &FsPath| -> String {
        crate::util::enclosing_mount(p, mounts)
            .map(|(_, f)| f.clone())
            .unwrap_or_default()
    };
    let mut seen_dirs: HashSet<PathBuf> = HashSet::new();
    seen_dirs.insert(start_abs.clone());
    let mut visited = 0usize;
    let mut queue: std::collections::VecDeque<(PathBuf, String, usize)> =
        std::collections::VecDeque::new();
    queue.push_back((
        start_abs,
        start_rel.trim_matches('/').to_string(),
        0,
    ));
    while let Some((dir, rel, depth)) = queue.pop_front() {
        if visited >= LOCAL_SEARCH_MAX_DIRS
            || out.len() >= LOCAL_SEARCH_MAX_ITEMS
            || std::time::Instant::now() >= deadline
        {
            truncated = true;
            break;
        }
        if crate::util::fstype_is_pseudo(&mount_type(&dir)) {
            continue;
        }
        visited += 1;
        let Ok(entries) = std::fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let name = entry.file_name().to_string_lossy().to_string();
            if name.starts_with('.') {
                continue;
            }
            let Ok(meta) = std::fs::metadata(entry.path()) else {
                continue;
            };
            let child_rel = if rel.is_empty() {
                name.clone()
            } else {
                format!("{rel}/{name}")
            };
            if meta.is_dir() {
                let child_path = entry.path();
                if crate::util::fstype_is_pseudo(&mount_type(&child_path)) {
                    continue;
                }
                let within_depth = depth < LOCAL_SEARCH_MAX_DEPTH;
                if within_depth {
                    let real = std::fs::canonicalize(&child_path).unwrap_or_else(|_| child_path.clone());
                    // 不跟随指向本地存储根目录之外的符号链接，避免越界或目录环。
                    if real.starts_with(root_real) && seen_dirs.insert(real.clone()) {
                        queue.push_back((real, child_rel.clone(), depth + 1));
                    }
                }
                // 目录按名称或完整路径命中（与云端 search_item_hit 保持一致）。
                let hit = match_keyword(keyword, &name)
                    || (within_depth && match_keyword(keyword, &child_rel));
                if hit {
                    if dir_hits.len() < 64 {
                        dir_hits.push(child_rel.clone());
                    }
                    out.push(local_search_dir_item(&child_rel, &name));
                }
            } else if meta.is_file() {
                // .strm 文件统一走全局 STRM 索引，避免路径前缀不同导致重复结果。
                if name.to_ascii_lowercase().ends_with(".strm") {
                    continue;
                }
                if !match_keyword(keyword, &name) {
                    continue;
                }
                out.push(local_search_video_item(&child_rel, &name, meta.len()));
            } else {
                continue;
            }
            if out.len() >= LOCAL_SEARCH_MAX_ITEMS {
                truncated = true;
                break;
            }
        }
    }
    LocalSearchWalkResult {
        items: out,
        dir_hits,
        truncated,
    }
}

/// 展开命中的目录：返回目录内（含子目录，限深限量）的非 STRM 视频文件。
/// 这样按作者名搜索时，即使视频文件名不含作者名，也能返回视频而不是只返回一个目录条目。
#[cfg(test)]
fn local_search_expand_dirs(
    keyword: &str,
    dir_hits: &[String],
    root_real: &FsPath,
    mounts: &[(PathBuf, String)],
    seen: &mut HashSet<String>,
    out: &mut Vec<Value>,
    truncated: &mut bool,
) {
    if dir_hits.is_empty() {
        return;
    }
    let per_dir_deadline = std::time::Duration::from_millis(
        (LOCAL_SEARCH_EXPAND_TIME_MS / dir_hits.len().max(1) as u64).max(250),
    );
    let mount_type = |p: &FsPath| -> String {
        crate::util::enclosing_mount(p, mounts)
            .map(|(_, f)| f.clone())
            .unwrap_or_default()
    };
    let mut expanded_items = 0usize;
    for dir_rel in dir_hits.iter().take(24) {
        if expanded_items >= LOCAL_SEARCH_EXPAND_MAX_ITEMS {
            *truncated = true;
            break;
        }
        let dir_norm = dir_rel.trim_matches('/');
        if dir_norm.is_empty() {
            continue;
        }
        // dir_hits 里的路径是相对本地存储根目录的路径，必须从 root_real 拼接，
        // 不能拼到子目录起点 start 上（否则固定目录搜索时展开路径会变成 start/start/...）。
        let Some(dir_abs) = safe_join(root_real, dir_norm)
            .and_then(|p| std::fs::canonicalize(&p).ok())
            .filter(|p| p.starts_with(root_real) && p.is_dir())
        else {
            continue;
        };
        let deadline = std::time::Instant::now() + per_dir_deadline;
        let mut visited = 0usize;
        let mut added_for_dir = 0usize;
        let mut queue: std::collections::VecDeque<(PathBuf, String, usize)> =
            std::collections::VecDeque::new();
        queue.push_back((dir_abs.clone(), dir_norm.to_string(), 0));
        let mut seen_dirs: HashSet<PathBuf> = HashSet::new();
        seen_dirs.insert(dir_abs);
        while let Some((dir, rel, depth)) = queue.pop_front() {
            if visited >= LOCAL_SEARCH_EXPAND_MAX_DIRS
                || added_for_dir >= LOCAL_SEARCH_EXPAND_MAX_PER_DIR
                || expanded_items >= LOCAL_SEARCH_EXPAND_MAX_ITEMS
                || std::time::Instant::now() >= deadline
            {
                *truncated = true;
                break;
            }
            if crate::util::fstype_is_pseudo(&mount_type(&dir)) {
                continue;
            }
            visited += 1;
            let Ok(entries) = std::fs::read_dir(&dir) else {
                continue;
            };
            let mut children: Vec<(PathBuf, String)> = Vec::new();
            for entry in entries.flatten() {
                let name = entry.file_name().to_string_lossy().to_string();
                if name.starts_with('.') {
                    continue;
                }
                let Ok(meta) = std::fs::metadata(entry.path()) else {
                    continue;
                };
                let child_rel = format!("{rel}/{name}");
                if meta.is_dir() {
                    if depth < LOCAL_SEARCH_EXPAND_MAX_DEPTH {
                        children.push((entry.path(), child_rel));
                    }
                } else if meta.is_file() {
                    if name.to_ascii_lowercase().ends_with(".strm") {
                        continue;
                    }
                    if !crate::indexer::is_video(&name) && !match_keyword(keyword, &name) {
                        continue;
                    }
                    if !seen.insert(child_rel.clone()) {
                        continue;
                    }
                    out.push(local_search_video_item(&child_rel, &name, meta.len()));
                    added_for_dir += 1;
                    expanded_items += 1;
                    if added_for_dir >= LOCAL_SEARCH_EXPAND_MAX_PER_DIR
                        || expanded_items >= LOCAL_SEARCH_EXPAND_MAX_ITEMS
                    {
                        *truncated = true;
                        break;
                    }
                }
            }
            for (child_path, child_rel) in children {
                let real = std::fs::canonicalize(&child_path).unwrap_or_else(|_| child_path.clone());
                if real.starts_with(root_real) && seen_dirs.insert(real.clone()) {
                    queue.push_back((real, child_rel, depth + 1));
                }
            }
        }
    }
}

fn local_search_resolve_dir(
    root_real: &FsPath,
    start_norm: &str,
) -> Result<(PathBuf, String, String), String> {
    if start_norm.is_empty() {
        return Ok((root_real.to_path_buf(), String::new(), String::new()));
    }
    let joined = safe_join(root_real, start_norm)
        .ok_or_else(|| format!("非法的本地目录路径：{start_norm}"))?;
    let label = start_norm.trim_matches('/');
    if !joined.exists() {
        return Err(format!(
            "本地目录不存在或大小写不匹配（Linux/容器区分大小写）：{label}，请重新选择固定搜索目录"
        ));
    }
    let real = std::fs::canonicalize(&joined)
        .map_err(|e| format!("本地目录不可访问：{label}（{e}），请检查挂载或权限"))?;
    if !real.starts_with(root_real) {
        return Err(format!("本地目录不在本地存储根目录内：{label}"));
    }
    if !real.is_dir() {
        return Err(format!("本地路径不是目录：{label}"));
    }
    let real_label = real
        .strip_prefix(root_real)
        .ok()
        .map(|p| p.to_string_lossy().to_string().replace('\\', "/").trim_matches('/').to_string().to_string())
        .filter(|p| !p.is_empty())
        .unwrap_or_else(|| start_norm.to_string());
    Ok((real, start_norm.to_string(), real_label))
}

/// 本地硬盘搜索：本地文件夹（从 STRM 索引反推 + 目录递归扫描）+ 非 STRM 文件 + 本地 STRM。
/// start_rel 为空时搜索整个本地存储池；非空时只搜索该目录（本地存储根目录相对路径）及其子目录。
/// 不再静默返回空：目录不存在/越界/不是目录时把明确错误放到 errors 里。
fn local_search_items_at(st: &AppState, keyword: &str, start_rel: &str, fresh: bool) -> LocalSearchComputed {
    let mut out: Vec<Value> = Vec::new();
    let mut truncated = false;
    let mut errors: Vec<String> = Vec::new();
    if keyword.is_empty() {
        return (out, truncated, errors);
    }
    let mut seen: HashSet<String> = HashSet::new();
    let Ok(root) = local_root_path(st) else {
        errors.push("本地存储根目录未配置或不可访问，请在存储设置中检查本地硬盘配置".into());
        return (out, truncated, errors);
    };
    let root_real = std::fs::canonicalize(&root).unwrap_or_else(|_| root.clone());
    let start_norm = start_rel
        .replace('\\', "/")
        .trim_matches('/')
        .trim()
        .to_string();
    let (start, start_rel_norm, walk_rel) = match local_search_resolve_dir(&root_real, &start_norm) {
        Ok(v) => v,
        Err(e) => {
            errors.push(e);
            return (out, truncated, errors);
        }
    };
    let scope_opt = if start_rel_norm.is_empty() {
        None
    } else {
        Some(start_rel_norm.as_str())
    };
    for (rel, name) in
        local_folder_candidates_from_strm_index(st, &root_real, &[keyword.to_string()], 120, scope_opt)
    {
        if !seen.insert(rel.clone()) {
            continue;
        }
        out.push(local_search_dir_item(&rel, &name));
    }
    let snapshot =
        local_search_impl::snapshot_get_or_build(&root_real, &start, &walk_rel, fresh);
    let walk = local_search_impl::snapshot_search(&snapshot, &root_real, keyword);
    truncated |= walk.truncated;
    let dir_hits = walk.dir_hits.clone();
    for it in walk.items {
        if seen.insert(json_str(&it, "path")) {
            out.push(it);
        }
    }
    // 命中目录后展开其内容，返回目录内的视频（避免只返回目录条目）；展开复用同一份目录快照。
    local_search_impl::snapshot_expand_dirs(
        keyword,
        &dir_hits,
        &snapshot,
        &root_real,
        &mut seen,
        &mut out,
        &mut truncated,
    );
    for it in local_strm_hits(st, keyword, 500) {
        let local_rel = json_str(&it, "local_rel");
        if !start_rel_norm.is_empty()
            && !path_within_scope(&local_rel, Some(start_rel_norm.as_str()))
        {
            continue;
        }
        if !seen.insert(json_str(&it, "path")) {
            continue;
        }
        out.push(it);
    }
    sort_search_items(&mut out);
    (out, truncated, errors)
}

/// 并发合并 + 缓存 + single-flight：同一 (起始目录, 关键词) 的多张卡片请求只真正扫描一次。
async fn local_search_cached(
    st: Arc<AppState>,
    keyword: String,
    start_rel: String,
    fresh: bool,
) -> LocalSearchComputed {
    if keyword.is_empty() {
        return (Vec::new(), false, Vec::new());
    }
    let key = format!(
        "{}\x1f{}",
        start_rel.replace('\\', "/").trim_matches('/'),
        keyword.trim().to_lowercase()
    );
    if !fresh {
        if let Some(hit) = local_search_cache_get(&st, &key) {
            return hit;
        }
    }
    let slot = {
        let mut slots = st.local_search_slots.lock().await;
        slots
            .entry(key.clone())
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
            .clone()
    };
    let guard = slot.lock().await;
    if !fresh {
        if let Some(hit) = local_search_cache_get(&st, &key) {
            return hit;
        }
    }
    let permit = match st.local_search_permits.clone().acquire_owned().await {
        Ok(p) => p,
        Err(_) => return (Vec::new(), false, vec!["本地搜索并发已满，请稍后重试".to_string()]),
    };
    let st2 = st.clone();
    let kw2 = keyword.clone();
    let rel2 = start_rel.clone();
    let result = tokio::task::spawn_blocking(move || {
        let _permit = permit;
        local_search_items_at(&st2, &kw2, &rel2, fresh)
    })
    .await
    .unwrap_or_else(|_| (Vec::new(), false, vec!["本地搜索任务异常中止".to_string()]));
    drop(guard);
    {
        let mut slots = st.local_search_slots.lock().await;
        slots.remove(&key);
    }
    local_search_cache_put(&st, key, result.0.clone(), result.1, result.2.clone());
    result
}

async fn lp_search(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let v = parse_body(&body)?;
    let keyword = json_str(&v, "keyword");
    let scope_str = json_str(&v, "scope");
    let wants_dirs = matches!(scope_str.trim(), "dir" | "dirs");
    if wants_dirs && collect_request_paths(&v).is_empty() {
        return Err(bad("scope=dir 时必须提供非空的搜索目录 path（或 paths 数组）"));
    }
    if keyword.trim().is_empty() {
        return Err(bad("请填写搜索关键词"));
    }
    let global_scope = scope_str_global(&v);
    let account_id = if global_scope {
        0
    } else {
        json_i64(&v, "account_id", 0)
    };
    let effective_scope = resolve_effective_search_scope(&st, &v);
    let scope_is_global = matches!(&effective_scope, EffectiveSearchScope::Global);
    let fresh_local = json_bool(&v, "fresh", false) || json_bool(&v, "refresh", false);

    if !global_scope && account_id == LOCAL_ACCOUNT_ID {
        // 本地硬盘驱动：只搜本地目录与本地 STRM，不混入 115 索引/网盘结果。
        // 范围优先级：显式 scope=dir/paths（paths 可一次多个目录）> 后端 downloader_match_scope 固定范围 > 全局。
        let (targets, mut errors): (Vec<String>, Vec<String>) = match &effective_scope {
            EffectiveSearchScope::Global => (vec![String::new()], Vec::new()),
            EffectiveSearchScope::Paths(paths) => (paths.iter().take(24).cloned().collect(), Vec::new()),
            EffectiveSearchScope::Fixed(entries) => {
                let dirs = local_scope_dirs(entries);
                if dirs.is_empty() {
                    (
                        Vec::new(),
                        vec!["当前固定搜索范围不包含本地硬盘目录；请先在下载器设置中重新选择固定搜索目录（或手动传入搜索目录）".to_string()],
                    )
                } else {
                    (dirs.into_iter().map(|(p, _)| p).collect(), Vec::new())
                }
            }
            EffectiveSearchScope::FixedPaths { entries, paths } => {
                let dirs: Vec<String> = local_scope_dirs(entries).into_iter().map(|(p, _)| p).collect();
                if dirs.is_empty() {
                    (
                        Vec::new(),
                        vec!["当前固定搜索范围不包含本地硬盘目录；无法搜索请求的本地目录".to_string()],
                    )
                } else {
                    let mut out: Vec<String> = Vec::new();
                    for p in paths {
                        if dirs.iter().any(|d| scope_path_within(p, d)) && !out.contains(p) {
                            out.push(p.clone());
                        }
                    }
                    if out.is_empty() {
                        (
                            Vec::new(),
                            vec!["请求的搜索目录不在下载器固定搜索范围内，已拒绝搜索".to_string()],
                        )
                    } else {
                        out.truncate(24);
                        (out, Vec::new())
                    }
                }
            }
            EffectiveSearchScope::Invalid(err) => (Vec::new(), vec![err.clone()]),
        };
        let mut items: Vec<Value> = Vec::new();
        let mut seen: HashSet<String> = HashSet::new();
        let mut truncated = false;
        for dir in &targets {
            let (part, cut, errs) =
                local_search_cached(st.clone(), keyword.clone(), dir.clone(), fresh_local).await;
            truncated |= cut;
            for e in errs {
                if !errors.iter().any(|x| x == &e) {
                    errors.push(e);
                }
            }
            for it in part {
                let key = json_str(&it, "path").to_lowercase();
                if seen.insert(key) {
                    items.push(it);
                }
            }
        }
        sort_search_items(&mut items);
        return Ok(ok(json!({
            "ok": true,
            "keyword": keyword,
            "items": items,
            "local": true,
            "truncated": truncated,
            "errors": errors,
            "scope_applied": !scope_is_global,
            "scope_dirs": targets,
        })));
    }

    if let EffectiveSearchScope::Invalid(err) = &effective_scope {
        return Ok(ok(json!({
            "ok": true,
            "keyword": keyword,
            "items": [],
            "errors": [err.clone()],
            "scope_applied": true,
            "scope_rejected": true,
        })));
    }

    let mut global_items = if global_scope && !keyword.is_empty() {
        let (items, _cut, _errs) =
            local_search_cached(st.clone(), keyword.clone(), String::new(), fresh_local).await;
        items
    } else {
        Vec::new()
    };

    let native_scope_probe = account_scope_for_spec(&effective_scope, NATIVE_ACCOUNT_ID);
    let native_allowed = !matches!(native_scope_probe, AccountPathScope::Denied);
    let native_explicit = account_id == NATIVE_ACCOUNT_ID;
    // 显式指定 115 直连(-1) 时保留直连分支（范围不允许会返回范围提示）。
    // 未指定账号(0) 且已连接 115 直连时：固定范围允许 -1 才只搜直连；固定范围只包含
    // 引擎账号或本地目录时继续走后续引擎账号分支，避免直连分支空结果遮蔽已配置的网盘。
    if native_active_payload(&st, &v) && (native_explicit || native_allowed) {
        st.fileindex.ensure_known();
        let anchors = canonical_actor_anchors(&[]);
        // 115 直连账号(-1)不在固定范围允许的账号里（范围只接受本地 -2 与引擎 >0）；
        // 固定范围只含本地时仍允许返回固定目录内的本地 STRM，但不发任何 115 实时请求。
        let cloud_scope = native_scope_probe;
        let cloud_allowed = !matches!(cloud_scope, AccountPathScope::Denied);
        let strm_scope = local_scope_filter(&effective_scope);
        let mut cooling = crate::cloud_guard::in_cooldown().await;
        let mut out: Vec<Value> = std::mem::take(&mut global_items);
        let mut errors: Vec<String> = Vec::new();
        let mut seen: HashSet<String> = out
            .iter()
            .filter_map(|it| {
                let path = json_str(it, "path");
                (!path.is_empty()).then(|| actor_path_identity(&path))
            })
            .collect();
        if cloud_allowed {
            // 文件夹单独优先查一次，避免同名文件把文件夹挤出 limit。
            let mut hits = st.fileindex.search_dirs(&keyword, 200, -1);
            hits.extend(st.fileindex.search(&keyword, 500, -1));
            for it in hits {
                let path = canonical_actor_dir_path(&json_str(&it, "path"), &anchors);
                if path.is_empty()
                    || !path_in_account_scope(&path, &cloud_scope)
                    || !seen.insert(actor_path_identity(&path))
                {
                    continue;
                }
                out.push(json!({
                    "id": json_str(&it, "id"),
                    "name": json_str(&it, "name"),
                    "path": path,
                    "is_dir": json_bool(&it, "is_dir", false),
                    "size": json_i64(&it, "size", 0),
                    "account_id": NATIVE_ACCOUNT_ID,
                    "account": "115 直连",
                    "account_label": "115 直连",
                }));
            }
            let cur_path = json_str(&v, "path").trim_matches('/').to_string();
            let cur_parent = json_str(&v, "parent_id");
            let cur_scope_ok = !cur_path.is_empty()
                && (path_in_account_scope(&cur_path, &cloud_scope)
                    || path_in_account_scope(&canonical_actor_dir_path(&cur_path, &anchors), &cloud_scope));
            // 用户就在某个目录里搜索时，先查当前目录的实时列表。fileindex 尚未收录、
            // 或刚下载完成的番号文件也必须能立刻搜到。缓存足够新时直接用缓存，避免每次搜索都多等一次 115 请求。
            // 风控冷却期间只读本地缓存/索引，不再发实时请求。
            if !cooling
                && (!cur_path.is_empty() || !cur_parent.is_empty())
                && (cur_path.is_empty() || cur_scope_ok)
            {
                let cached_rows = {
                    let now = chrono::Utc::now().timestamp();
                    st.fileindex.children(0, &cur_path).and_then(|(items, last_scan)| {
                        (now - last_scan <= 60).then_some((cur_path.clone(), items))
                    })
                };
                let listed = if let Some(cached) = cached_rows {
                    Ok(cached)
                } else if !cur_parent.is_empty() {
                    st.pan115
                        .list_files(&cur_parent)
                        .await
                        .map(|items| (cur_path.clone(), items))
                } else {
                    st.pan115.resolve_dir(&cur_path, false).await.map(|res| {
                        let path = res
                            .get("path")
                            .and_then(Value::as_str)
                            .unwrap_or(&cur_path)
                            .trim_matches('/')
                            .to_string();
                        let items = res
                            .get("items")
                            .and_then(Value::as_array)
                            .cloned()
                            .unwrap_or_default();
                        (path, items)
                    })
                };
                if let Ok((base_path, rows)) = listed {
                    let mut upsert_rows = Vec::new();
                    for it in rows {
                        let name = json_str(&it, "name");
                        if name.is_empty() {
                            continue;
                        }
                        let merged = if base_path.is_empty() {
                            name.clone()
                        } else {
                            format!("{base_path}/{name}")
                        };
                        let full = canonical_actor_dir_path(&merged, &anchors);
                        let row = json!({
                            "id": json_str(&it, "id"),
                            "name": name,
                            "path": full.clone(),
                            "is_dir": json_bool(&it, "is_dir", false),
                            "size": json_i64(&it, "size", 0),
                            "account_id": NATIVE_ACCOUNT_ID,
                        });
                        upsert_rows.push(row);
                        if !path_in_account_scope(&full, &cloud_scope) {
                            continue;
                        }
                        if !search_item_hit(&keyword, &name, &full, json_bool(&it, "is_dir", false)) {
                            continue;
                        }
                        if !seen.insert(actor_path_identity(&full)) {
                            continue;
                        }
                        out.push(json!({
                            "id": json_str(&it, "id"),
                            "name": name,
                            "path": full,
                            "is_dir": json_bool(&it, "is_dir", false),
                            "size": json_i64(&it, "size", 0),
                            "account_id": NATIVE_ACCOUNT_ID,
                            "account": "115 直连",
                            "account_label": "115 直连",
                        }));
                    }
                    if !upsert_rows.is_empty() {
                        let _ = st.fileindex.upsert(0, &upsert_rows);
                    }
                }
                if crate::cloud_guard::in_cooldown().await {
                    cooling = true;
                }
            }
            // 索引只有几百条时，演员名通常还不在索引里。和 LitePan 搜索一样，
            // 对中文/日文关键词做一次“演员桶目录”实时兜底，避免原生模式搜不到文件夹。
            let indexed_actor_dirs = if out.is_empty() && looks_like_actor_query(&keyword) {
                actor_dirs_from_search_index(&st, std::slice::from_ref(&keyword), 120)
            } else {
                HashMap::new()
            };
            for (_, dirs) in indexed_actor_dirs {
                for path in dirs.into_iter().take(20) {
                    let path = canonical_actor_dir_path(&path, &anchors);
                    if path.is_empty()
                        || !path_in_account_scope(&path, &cloud_scope)
                        || !seen.insert(actor_path_identity(&path))
                    {
                        continue;
                    }
                    out.push(json!({
                        "id": st.fileindex.file_id_for_path(0, &path).unwrap_or_default(),
                        "name": path.rsplit('/').next().unwrap_or(""),
                        "path": path,
                        "is_dir": true,
                        "size": 0,
                        "account_id": NATIVE_ACCOUNT_ID,
                        "account": "115 网页 Cookie",
                        "account_label": "115 网页 Cookie",
                    }));
                }
            }
            // 整账号扫描的实时演员发现只在范围未限制到具体目录且不在风控冷却时执行。
            if !cooling
                && out.is_empty()
                && looks_like_actor_query(&keyword)
                && matches!(cloud_scope, AccountPathScope::All)
            {
                if let Some(store) = actor_store_for(&st, &v).await {
                    let live = discover_actor_dirs(
                        &st,
                        store.clone(),
                        &[keyword.clone()],
                        "",
                        48,
                        false,
                    )
                    .await;
                    for dirs in live.into_values() {
                        for path in dirs.into_iter().take(20) {
                            let path = canonical_actor_dir_path(&path, &anchors);
                            if path.is_empty() || !seen.insert(actor_path_identity(&path)) {
                                continue;
                            }
                            // 目录 id 已在发现阶段随列表写进缓存，直接取缓存，避免每个目录都从根逐级 resolve。
                            let id = st.fileindex.file_id_for_path(0, &path).unwrap_or_default();
                            out.push(json!({
                                "id": id,
                                "name": path.rsplit('/').next().unwrap_or(""),
                                "path": path,
                                "is_dir": true,
                                "size": 0,
                                "account_id": NATIVE_ACCOUNT_ID,
                                "account": "115 直连",
                                "account_label": "115 直连",
                            }));
                        }
                    }
                    if !out.is_empty() {
                        let rows: Vec<Value> = out.iter().cloned().collect();
                        let _ = st.fileindex.upsert(0, &rows);
                    }
                }
            }
        }
        if cooling {
            errors.push("云盘接口风控冷却中，已跳过实时目录查询，结果可能不完整".to_string());
        }
        // Global STRM index hits are local files and must be returned even
        // though the storage account has no file with the same name.
        for it in local_strm_hits(&st, &keyword, 50) {
            if !local_strm_in_scope(&it, &strm_scope) {
                continue;
            }
            let path = json_str(&it, "path");
            if !seen.insert(actor_path_identity(&path)) {
                continue;
            }
            out.push(it);
        }
        if !cloud_allowed && out.is_empty() && errors.is_empty() {
            errors.push(
                "当前固定搜索范围不包含 115 直连账号；请在下载器设置中调整固定搜索范围".to_string(),
            );
        }
        sort_search_items(&mut out);
        return Ok(ok(json!({
            "ok": true,
            "items": out,
            "native": true,
            "errors": errors,
            "scope_applied": !scope_is_global,
        })));
    }
    if account_id == NATIVE_ACCOUNT_ID {
        return Err(bad("115 直连账号未登录或不可用"));
    }
    let client = match st.pool.client_for(&v).await {
        Ok(c) => c,
        Err(e) if global_scope => {
            return Ok(ok(json!({
                "ok": true, "keyword": keyword, "items": global_items,
                "errors": [e.to_string()],
            })));
        }
        Err(e) => return Err(bad(e.to_string())),
    };
    let accounts = match client.accounts().await {
        Ok(a) => a,
        Err(e) if global_scope => {
            return Ok(ok(json!({
                "ok": true, "keyword": keyword, "items": global_items,
                "errors": [e.to_string()],
            })));
        }
        Err(e) => return Err(bad(e.to_string())),
    };
    let want = account_id;
    let mut out: Vec<Value> = std::mem::take(&mut global_items);
    let mut errors: Vec<String> = Vec::new();
    let mut fallback: Vec<String> = Vec::new();
    let cur_path = v.get("path").and_then(Value::as_str).unwrap_or("").trim_matches('/').to_string();
    let cur_parent = v.get("parent_id").and_then(Value::as_str).unwrap_or("").to_string();
    let mut seen: HashSet<(i64, String)> = out
        .iter()
        .filter_map(|it| {
            let path = json_str(it, "path");
            if path.is_empty() {
                None
            } else {
                Some((
                    json_i64(it, "account_id", 0),
                    actor_path_identity(&path),
                ))
            }
        })
        .collect();
    let anchors = canonical_actor_anchors(&[]);
    let strm_scope = local_scope_filter(&effective_scope);
    let mut cooling = crate::cloud_guard::in_cooldown().await;
    let mut matched_account = false;
    let mut out_of_scope_account = false;
    for a in &accounts {
        let aid = a.get("id").and_then(Value::as_i64).unwrap_or(0);
        if want > 0 && aid != want {
            continue;
        }
        let label = a.get("name").and_then(Value::as_str).unwrap_or("");
        let acct_scope = account_scope_for_spec(&effective_scope, aid);
        if matches!(acct_scope, AccountPathScope::Denied) {
            if want > 0 {
                out_of_scope_account = true;
            }
            continue;
        }
        matched_account = true;
        let scope_all = matches!(acct_scope, AccountPathScope::All);

        // 用户就在某个目录里搜索时，先查当前目录的实时列表。
        // 这样刚下载、还没进 fileindex 的文件也能立刻搜到。
        let cur_scope_ok = !cur_path.is_empty()
            && (path_in_account_scope(&cur_path, &acct_scope)
                || path_in_account_scope(&canonical_actor_dir_path(&cur_path, &anchors), &acct_scope));
        if !cooling
            && (!cur_path.is_empty() || !cur_parent.is_empty())
            && (cur_path.is_empty() || cur_scope_ok)
        {
            let pid = if !cur_parent.is_empty() {
                Some(cur_parent.clone())
            } else {
                match client.resolve_dir(aid, &cur_path, false).await {
                    Ok(r) => Some(
                        r.get("parent_id")
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .to_string(),
                    ),
                    Err(_) => None,
                }
            };
            if let Some(pid) = pid {
                if !pid.is_empty() || cur_path.is_empty() {
                    if let Ok(listed) = client.list_dir(aid, &pid, &cur_path, None).await {
                        let rows = listed.get("items").and_then(Value::as_array).cloned().unwrap_or_default();
                        let mut upsert_rows = Vec::new();
                        for it in rows {
                            let name = json_str(&it, "name");
                            if name.is_empty() {
                                continue;
                            }
                            let raw_full = if cur_path.is_empty() {
                                name.clone()
                            } else {
                                format!("{cur_path}/{name}")
                            };
                            let full = canonical_actor_dir_path(&raw_full, &anchors);
                            upsert_rows.push(json!({
                                "id": json_str(&it, "id"), "name": name,
                                "path": full.clone(), "is_dir": json_bool(&it, "is_dir", false),
                                "size": json_i64(&it, "size", 0), "account_id": aid,
                            }));
                            if !path_in_account_scope(&full, &acct_scope) {
                                continue;
                            }
                            // 只按名称命中；文件夹额外允许按完整路径命中，避免把当前目录下
                            // 同一演员的全部文件当成搜索结果刷屏。
                            if !search_item_hit(&keyword, &name, &full, json_bool(&it, "is_dir", false)) {
                                continue;
                            }
                            if !seen.insert((aid, actor_path_identity(&full))) {
                                continue;
                            }
                            out.push(json!({
                                "id": json_str(&it, "id"), "name": name, "path": full,
                                "is_dir": json_bool(&it, "is_dir", false),
                                "size": json_i64(&it, "size", 0),
                                "account_id": aid, "account_label": label,
                            }));
                        }
                        if !upsert_rows.is_empty() {
                            let _ = st.fileindex.upsert(aid, &upsert_rows);
                        }
                    }
                }
            }
            if crate::cloud_guard::in_cooldown().await {
                cooling = true;
            }
        }

        let net_result = if cooling {
            Err("云盘接口风控冷却中，已跳过实时搜索".to_string())
        } else {
            client
                .net_search(&keyword, aid, 50, false, Some(3))
                .await
                .map_err(|e| e.to_string())
        };
        match net_result {
            Ok(items) => {
                for mut it in items {
                    let name = it.get("name").and_then(Value::as_str).unwrap_or("");
                    let path = it.get("path").and_then(Value::as_str).unwrap_or("");
                    let full = canonical_actor_dir_path(path, &anchors);
                    // LitePan 的 net-search 插件在部分驱动/中文关键词下会返回整目录列表；
                    // 这里必须再按关键词过滤 + 固定范围过滤，范围外的结果直接丢弃。
                    if !search_item_hit(
                        &keyword,
                        name,
                        &full,
                        it.get("is_dir").and_then(Value::as_bool).unwrap_or(false),
                    ) {
                        continue;
                    }
                    if full.is_empty()
                        || !path_in_account_scope(&full, &acct_scope)
                        || !seen.insert((aid, actor_path_identity(&full)))
                    {
                        continue;
                    }
                    it["path"] = json!(full);
                    it["account_id"] = json!(aid);
                    it["account_label"] = json!(label);
                    out.push(it);
                }
                // 搜索插件常常只返回文件；把本地索引里的文件夹结果补进来（纯本地查询，不发远端请求）。
                for it in st.fileindex.search_dirs(&keyword, 120, aid) {
                    let name = json_str(&it, "name");
                    let path = canonical_actor_dir_path(&json_str(&it, "path"), &anchors);
                    if path.is_empty()
                        || !path_in_account_scope(&path, &acct_scope)
                        || !seen.insert((aid, actor_path_identity(&path)))
                    {
                        continue;
                    }
                    out.push(json!({
                        "id": json_str(&it, "id"), "name": name, "path": path,
                        "is_dir": true, "size": 0,
                        "account_id": aid, "account_label": label,
                    }));
                }
            }
            Err(e) => {
                if crate::cloud_guard::in_cooldown().await {
                    cooling = true;
                }
                // 先取本地索引，再按父目录批量实时校验：
                // 同一目录只列一次、2 路并发、120 秒 TTL 缓存，避免几十次串行 HTTP 请求。
                let mut candidates = st.fileindex.search_dirs(&keyword, 120, aid);
                candidates.extend(st.fileindex.search(&keyword, 50, aid));
                candidates.retain(|it| {
                    let name = json_str(it, "name");
                    let path = canonical_actor_dir_path(&json_str(it, "path"), &anchors);
                    path_in_account_scope(&path, &acct_scope)
                        && search_item_hit(&keyword, &name, &path, json_bool(it, "is_dir", false))
                });
                let (valid, stale) = if cooling {
                    (candidates, HashSet::new())
                } else {
                    let (valid, stale) = validate_index_hits(
                        st.dir_cache.clone(),
                        ActorStore::LitePan {
                            client: client.clone(),
                            account_id: aid,
                        },
                        st.fileindex.clone(),
                        st.bucket_cache.clone(),
                        aid,
                        candidates,
                    )
                    .await;
                    if crate::cloud_guard::in_cooldown().await {
                        cooling = true;
                    }
                    (valid, stale)
                };
                // 当前目录实时列表已经命中时，不再触发按前缀/演员名扫描网盘的兜底，避免白等。
                let found_in_dir = out
                    .iter()
                    .any(|x| x.get("account_id").and_then(Value::as_i64) == Some(aid));
                let mut got = 0usize;
                for mut it in valid {
                    let path = canonical_actor_dir_path(&json_str(&it, "path"), &anchors);
                    if path.is_empty()
                        || !path_in_account_scope(&path, &acct_scope)
                        || !seen.insert((aid, actor_path_identity(&path)))
                    {
                        continue;
                    }
                    it["path"] = json!(path);
                    it["account_label"] = json!(label);
                    out.push(it);
                    got += 1;
                }
                // 本地索引没有收录新文件时，用同番号前缀找到兄弟文件所在目录，
                // 再实时列一次该目录。这样 115 里刚下载的 START-663-LTX.mp4
                // 不需要全盘扫描也能被搜索到。
                if got == 0 && !found_in_dir && !cooling {
                    let prefix = keyword
                        .split(['-', '_', ' ', '.'])
                        .next()
                        .unwrap_or(keyword.as_str())
                        .trim();
                    if prefix.chars().count() >= 3 {
                        let hit = st.search.search(&json!({"q": prefix, "limit": 100}));
                        let mut parents: Vec<String> = Vec::new();
                        if let Some(hits) = hit.get("hits").and_then(Value::as_array) {
                            for h in hits {
                                if let Some(path) = h.get("path").and_then(Value::as_str) {
                                    if let Some((parent, _)) = path.rsplit_once('/') {
                                        let parent = canonical_actor_dir_path(parent, &anchors);
                                        if !parent.is_empty()
                                            && path_in_account_scope(&parent, &acct_scope)
                                            && !parents.contains(&parent)
                                        {
                                            parents.push(parent);
                                        }
                                    }
                                }
                            }
                        }
                        let dir_ids = dir_id_map(&st.fileindex);
                        // 最多补搜 4 个目录、2 路并发；配合目录缓存，通常 1-2 秒内完成。
                        let listed: Vec<(String, Vec<Value>)> = futures::stream::iter(
                            parents.into_iter().take(4).map(|parent| {
                                let cache = st.dir_cache.clone();
                                let client = client.clone();
                                let known = dir_ids.get(&parent).cloned();
                                async move {
                                    let store = ActorStore::LitePan {
                                        client: client.clone(),
                                        account_id: aid,
                                    };
                                    match dir_listing(&cache, &store, aid, &parent, known.as_deref()).await {
                                        Ok((_, rows)) => (parent, rows.as_ref().clone()),
                                        Err(_) => (parent, Vec::new()),
                                    }
                                }
                            }),
                        )
                        .buffer_unordered(2)
                        .collect()
                        .await;
                        let mut upsert_rows = Vec::new();
                        for (parent, rows) in listed {
                            for it in rows {
                                let name = json_str(&it, "name");
                                if name.is_empty() {
                                    continue;
                                }
                                let full = canonical_actor_dir_path(&format!("{parent}/{name}"), &anchors);
                                upsert_rows.push(json!({
                                    "id": json_str(&it, "id"), "name": name, "path": full.clone(),
                                    "is_dir": json_bool(&it, "is_dir", false),
                                    "size": json_i64(&it, "size", 0), "account_id": aid,
                                }));
                                if !path_in_account_scope(&full, &acct_scope) {
                                    continue;
                                }
                                if !search_item_hit(
                                    &keyword,
                                    &name,
                                    &full,
                                    json_bool(&it, "is_dir", false),
                                ) {
                                    continue;
                                }
                                if full.is_empty() || !seen.insert((aid, actor_path_identity(&full))) {
                                    continue;
                                }
                                out.push(json!({
                                    "id": json_str(&it, "id"), "name": name, "path": full,
                                    "is_dir": json_bool(&it, "is_dir", false),
                                    "size": json_i64(&it, "size", 0),
                                    "account_id": aid, "account_label": label,
                                }));
                                got += 1;
                                if got >= 20 {
                                    break;
                                }
                            }
                            if got >= 20 {
                                break;
                            }
                        }
                        if !upsert_rows.is_empty() {
                            let _ = st.fileindex.upsert(aid, &upsert_rows);
                        }
                        if crate::cloud_guard::in_cooldown().await {
                            cooling = true;
                        }
                    }
                }
                // 索引很小 / 没有收录演员目录时，按演员名实时找目录（纯本地搜索索引，不发远端请求）。
                // 只对中文/日文关键词生效，避免英文番号搜索也去扫桶。
                if got == 0 && !found_in_dir && looks_like_actor_query(&keyword) {
                    let indexed = actor_dirs_from_search_index(&st, std::slice::from_ref(&keyword), 120);
                    if let Some(paths) = indexed.get(&keyword) {
                        for p in canonical_actor_dir_list(paths, &anchors).into_iter().take(8) {
                            if p.is_empty()
                                || !path_in_account_scope(&p, &acct_scope)
                                || !seen.insert((aid, actor_path_identity(&p)))
                            {
                                continue;
                            }
                            // 目录 id 优先取本地缓存，避免每个候选都从根逐级 resolve 拖慢搜索。
                            let id = st.fileindex.file_id_for_path(aid, &p).unwrap_or_default();
                            let name = p.rsplit('/').next().unwrap_or("").to_string();
                            out.push(json!({
                                "id": id, "name": name, "path": p,
                                "is_dir": true, "size": 0,
                                "account_id": aid, "account_label": label,
                            }));
                            got += 1;
                        }
                    }
                }
                // 整账号桶扫描式的实时演员发现只在范围未限制到目录且不在风控冷却时执行。
                if got == 0 && !found_in_dir && !cooling && scope_all && looks_like_actor_query(&keyword) {
                    let live = discover_actor_dirs(
                        &st,
                        ActorStore::LitePan {
                            client: client.clone(),
                            account_id: aid,
                        },
                        &[keyword.clone()],
                        "",
                        80,
                        false,
                    )
                    .await;
                    if let Some(paths) = live.get(&keyword) {
                        for p in canonical_actor_dir_list(paths, &anchors).into_iter().take(20) {
                            if p.is_empty() || !seen.insert((aid, actor_path_identity(&p))) {
                                continue;
                            }
                            let id = st.fileindex.file_id_for_path(aid, &p).unwrap_or_default();
                            let name = p.rsplit('/').next().unwrap_or("").to_string();
                            out.push(json!({
                                "id": id, "name": name, "path": p,
                                "is_dir": true, "size": 0,
                                "account_id": aid, "account_label": label,
                            }));
                            got += 1;
                        }
                    }
                    if crate::cloud_guard::in_cooldown().await {
                        cooling = true;
                    }
                }
                if !stale.is_empty() {
                    let removed = st.fileindex.remove_paths(aid, &stale);
                    tracing::info!("搜索清理失效索引 account={} removed={}", aid, removed);
                }
                fallback.push(label.to_string());
                // 插件 404/不可用时，如果当前目录或本地索引已经命中，就不再向界面抛错误提示。
                let has_any = got > 0
                    || out.iter().any(|x| x.get("account_id").and_then(Value::as_i64) == Some(aid));
                if !has_any {
                    // net-search 插件 404/未安装是常态，直接用本地索引即可，不向 UI 抛“搜索失败”。
                    if !e.contains("404") && !e.to_lowercase().contains("not found") {
                        errors.push(format!("{label}: {e}"));
                    }
                }
            }
        }
        if !cooling && crate::cloud_guard::in_cooldown().await {
            cooling = true;
        }
    }
    if want > 0 && !matched_account && out_of_scope_account {
        errors.push("请求的存储账号不在下载器固定搜索范围内".to_string());
    } else if want == 0 && !matched_account && !scope_is_global && out.is_empty() {
        errors.push("当前固定搜索范围不包含任何可搜索的网盘账号；请在下载器设置中调整固定搜索范围".to_string());
    }
    // Local STRM files are shared by all storage accounts. Return them once
    // even when the storage driver's search plugin is unavailable or the
    // remote folder no longer exists.
    for it in local_strm_hits(&st, &keyword, 50) {
        if !local_strm_in_scope(&it, &strm_scope) {
            continue;
        }
        let path = json_str(&it, "path").trim_matches('/').to_string();
        let duplicate = out.iter().any(|row| {
            json_str(row, "path").trim_matches('/') == path
        });
        if duplicate {
            continue;
        }
        out.push(it);
    }
    if !out.is_empty() {
        errors.clear();
    }
    sort_search_items(&mut out);
    Ok(ok(json!({
        "ok": true,
        "keyword": keyword,
        "items": out,
        "errors": errors,
        "fallback": fallback,
        "scope_applied": !scope_is_global,
        "out_of_scope": out_of_scope_account,
    })))
}

fn native_offline_items(raw: &Value) -> Vec<Value> {
    let rows = raw
        .get("tasks")
        .and_then(Value::as_array)
        .or_else(|| raw.as_array())
        .cloned()
        .unwrap_or_default();
    rows.into_iter()
        .map(|task| {
            let code = json_i64(&task, "status", -99);
            let (status, message) = match code {
                -1 => ("failed", "离线下载失败"),
                0 => ("pending", "正在分配离线下载资源"),
                1 => ("running", "正在由 115 网盘离线下载"),
                2 => ("success", "离线下载完成"),
                _ => (
                    task.get("status").and_then(Value::as_str).unwrap_or("unknown"),
                    "",
                ),
            };
            let task_id = json_str(&task, "info_hash");
            let progress = json_i64(&task, "percentDone", 0);
            json!({
                "task_id": task_id,
                "info_hash": task_id,
                "account_id": NATIVE_ACCOUNT_ID,
                "account_name": "115 网页 Cookie",
                "driver_type": "115_open",
                "source_kind": "url",
                "source": json_str(&task, "url"),
                "name": json_str(&task, "name"),
                "status": status,
                "status_code": code,
                "progress": progress,
                "percentDone": progress,
                "size": json_i64(&task, "size", 0),
                "file_id": json_str(&task, "file_id"),
                "message": message,
                "target_display_path": "",
                "remote_delete": true,
                "created_at": 0,
                "updated_at": 0,
            })
        })
        .collect()
}

fn with_ok(mut value: Value) -> Value {
    if let Some(obj) = value.as_object_mut() {
        obj.insert("ok".into(), Value::Bool(true));
        value
    } else {
        json!({"ok": true, "data": value})
    }
}

fn download_status_key(task: &Value) -> String {
    task.get("status")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_ascii_lowercase()
}

fn download_status_active(status: &str) -> bool {
    matches!(
        status,
        "pending" | "queued" | "waiting" | "initializing" | "submitting"
            | "running" | "downloading" | "retrying" | "processing" | "active"
    )
}

fn download_status_success(status: &str) -> bool {
    matches!(status, "success" | "completed" | "done")
}

fn download_status_failed(status: &str) -> bool {
    matches!(status, "failed" | "error" | "canceled" | "cancelled" | "removed")
}

fn normalize_download_record(task: &mut Value, origin: &str) {
    let Some(obj) = task.as_object_mut() else { return };
    obj.insert("origin".into(), Value::String(origin.to_string()));
    let task_id = obj
        .get("task_id")
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
        .map(str::to_string)
        .or_else(|| {
            obj.get("id")
                .and_then(Value::as_str)
                .filter(|s| !s.trim().is_empty())
                .map(str::to_string)
        })
        .or_else(|| {
            obj.get("info_hash")
                .and_then(Value::as_str)
                .filter(|s| !s.trim().is_empty())
                .map(str::to_string)
        })
        .unwrap_or_default();
    if !task_id.is_empty() {
        obj.insert("task_id".into(), Value::String(task_id));
    }
    if !obj.contains_key("progress") {
        if let Some(p) = obj.get("percentDone").and_then(Value::as_f64) {
            obj.insert("progress".into(), json!(p));
        }
    }
    if obj.get("account_name").and_then(Value::as_str).map(str::trim).unwrap_or("").is_empty() {
        let aid = obj.get("account_id").and_then(Value::as_i64).unwrap_or(0);
        let name = if origin == "native115" || aid == NATIVE_ACCOUNT_ID {
            "115 网页 Cookie"
        } else if aid > 0 {
            ""
        } else {
            "默认账号"
        };
        if !name.is_empty() {
            obj.insert("account_name".into(), Value::String(name.to_string()));
        }
    }
    if obj.get("driver_type").and_then(Value::as_str).map(str::trim).unwrap_or("").is_empty()
        && (origin == "native115" || obj.get("account_id").and_then(Value::as_i64) == Some(NATIVE_ACCOUNT_ID))
    {
        obj.insert("driver_type".into(), Value::String("115_open".to_string()));
    }
}

fn download_record_sort_key(task: &Value) -> f64 {
    let ts = |key: &str| -> f64 {
        let v = task.get(key);
        let n = v.and_then(Value::as_f64).or_else(|| {
            v.and_then(Value::as_str).and_then(|s| s.trim().parse::<f64>().ok())
        }).unwrap_or(0.0);
        if n > 1e12 { n / 1000.0 } else { n }
    };
    let updated = ts("updated_at");
    if updated > 0.0 { updated } else { ts("created_at") }
}

fn download_records_counts(items: &[Value]) -> Value {
    let mut active = 0i64;
    let mut success = 0i64;
    let mut failed = 0i64;
    for it in items {
        let s = download_status_key(it);
        if download_status_active(&s) {
            active += 1;
        } else if download_status_success(&s) {
            success += 1;
        } else if download_status_failed(&s) {
            failed += 1;
        }
    }
    json!({
        "active": active,
        "success": success,
        "failed": failed,
        "total": items.len(),
    })
}

fn native_offline_capabilities() -> Value {
    json!({
        "ok": true,
        "supported": true,
        "supports_urls": true,
        "supports_batch_urls": true,
        "supports_torrent": true,
        "url_schemes": ["http", "https", "ftp", "magnet", "ed2k"],
        "root_target_allowed": true,
        "remote_delete": true,
        "builtin_enabled": false,
        "builtin_supports_urls": false,
        "builtin_url_schemes": [],
        "builtin_supports_torrent": false,
        "native": true,
    })
}

async fn lp_offline_capabilities(
    State(st): State<Arc<AppState>>,
    Query(q): Query<HashMap<String, String>>,
) -> ApiResult {
    let requested = q
        .get("account_id")
        .and_then(|s| s.trim().parse::<i64>().ok())
        .unwrap_or(0);
    if native_active_for(&st, requested) {
        return Ok(ok(native_offline_capabilities()));
    }
    let client = st
        .pool
        .client_for(&Value::Null)
        .await
        .map_err(|e| bad(e.to_string()))?;
    let aid = if requested > 0 {
        requested
    } else {
        client
            .pick_account(None)
            .await
            .map_err(|e| bad(e.to_string()))?
            .get("id")
            .and_then(Value::as_i64)
            .unwrap_or(0)
    };
    let caps = client
        .offline_capabilities(aid)
        .await
        .map_err(|e| bad(e.to_string()))?;
    Ok(ok(with_ok(caps)))
}

fn find_subslice(data: &[u8], needle: &[u8]) -> Option<usize> {
    if needle.is_empty() || data.len() < needle.len() {
        return None;
    }
    data.windows(needle.len()).position(|w| w == needle)
}

fn parse_multipart_simple(
    content_type: &str,
    body: &[u8],
) -> Result<Vec<(String, Option<String>, Vec<u8>)>, String> {
    let boundary = content_type
        .split(';')
        .filter_map(|part| {
            let part = part.trim();
            part.strip_prefix("boundary=")
                .map(|b| b.trim().trim_matches('"').to_string())
        })
        .find(|b| !b.is_empty())
        .ok_or_else(|| "缺少 multipart boundary".to_string())?;
    let delim = format!("--{boundary}");
    let delim_bytes = delim.as_bytes();
    let next_delim = format!("\r\n--{boundary}");
    let mut parts = Vec::new();
    let mut pos = 0usize;
    while let Some(idx) = find_subslice(&body[pos..], delim_bytes) {
        let mut start = pos + idx + delim_bytes.len();
        if body.get(start..).map(|s| s.starts_with(b"--")).unwrap_or(false) || start >= body.len() {
            break;
        }
        if body.get(start..start + 2) == Some(b"\r\n") {
            start += 2;
        }
        let Some(hdr_len) = find_subslice(&body[start..], b"\r\n\r\n") else {
            break;
        };
        let headers = String::from_utf8_lossy(&body[start..start + hdr_len]).to_string();
        let data_start = start + hdr_len + 4;
        let Some(end_len) = find_subslice(&body[data_start..], next_delim.as_bytes()) else {
            break;
        };
        let data_end = data_start + end_len;
        pos = data_end + 2;
        let mut name = String::new();
        let mut filename = None;
        for line in headers.lines() {
            if !line.to_ascii_lowercase().starts_with("content-disposition:") {
                continue;
            }
            for seg in line.split(';').skip(1) {
                let seg = seg.trim();
                if let Some(v) = seg.strip_prefix("name=") {
                    name = v.trim().trim_matches('"').to_string();
                } else if let Some(v) = seg.strip_prefix("filename=") {
                    filename = Some(v.trim().trim_matches('"').to_string());
                }
            }
        }
        parts.push((name, filename, body[data_start..data_end].to_vec()));
    }
    Ok(parts)
}

async fn lp_offline_torrent_prepare(
    State(st): State<Arc<AppState>>,
    headers: HeaderMap,
    body: Bytes,
) -> ApiResult {
    if body.len() > 18 * 1024 * 1024 {
        return Err(bad("BT 种子文件不能超过 16 MiB"));
    }
    let content_type = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_string();
    let parts = parse_multipart_simple(&content_type, &body).map_err(bad)?;
    let mut account_id = 0i64;
    let mut file: Option<(String, Vec<u8>)> = None;
    for (name, filename, data) in parts {
        if name == "account_id" {
            account_id = String::from_utf8_lossy(&data)
                .trim()
                .parse::<i64>()
                .unwrap_or(0);
        } else if name == "file" {
            file = Some((filename.unwrap_or_default(), data));
        }
    }
    let (filename, data) = file.ok_or_else(|| bad("请选择 .torrent 种子文件"))?;
    if !filename.to_ascii_lowercase().ends_with(".torrent") {
        return Err(bad("只支持 .torrent 种子文件"));
    }
    if data.len() > 16 * 1024 * 1024 {
        return Err(bad("BT 种子文件不能超过 16 MiB"));
    }
    if native_active_for(&st, account_id) {
        let parsed = crate::torrent::parse(&data)
            .map_err(|e| bad(format!("BT 种子解析失败:{e}")))?;
        let id = uuid::Uuid::new_v4().simple().to_string();
        let expires_at = chrono::Utc::now().timestamp() + 30 * 60;
        let files: Vec<Value> = parsed
            .files
            .iter()
            .map(|f| {
                json!({
                    "index": f.index,
                    "path": f.path,
                    "size": f.size,
                    "wanted": true,
                })
            })
            .collect();
        let record = json!({
            "account_id": NATIVE_ACCOUNT_ID,
            "preparation_id": id,
            "torrent_name": parsed.name,
            "total_size": parsed.total_size,
            "info_hash": parsed.info_hash,
            "magnet": parsed.magnet(),
            "files": files,
            "expires_at": expires_at,
        });
        let dir = PathBuf::from(&st.cfg.state_dir).join("offline_torrents");
        std::fs::create_dir_all(&dir).map_err(|e| bad(e.to_string()))?;
        let raw = serde_json::to_vec(&record).map_err(|e| bad(e.to_string()))?;
        atomic_write(&dir.join(format!("{id}.json")), &raw, None)
            .map_err(|e| bad(e.to_string()))?;
        return Ok(ok(json!({
            "ok": true,
            "preparation_id": id,
            "torrent_name": record["torrent_name"],
            "total_size": record["total_size"],
            "files": record["files"],
            "expires_at": expires_at,
            "info_hash": record["info_hash"],
            "native": true,
            "selectable": false,
        })));
    }
    let client = st
        .pool
        .client_for(&Value::Null)
        .await
        .map_err(|e| bad(e.to_string()))?;
    let aid = if account_id > 0 {
        account_id
    } else {
        client
            .pick_account(None)
            .await
            .map_err(|e| bad(e.to_string()))?
            .get("id")
            .and_then(Value::as_i64)
            .unwrap_or(0)
    };
    let data = client
        .prepare_offline_torrent(aid, &filename, &data)
        .await
        .map_err(|e| bad(e.to_string()))?;
    Ok(ok(with_ok(data)))
}

async fn lp_offline_torrent_add(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let v = parse_body(&body)?;
    let account_id = json_i64(&v, "account_id", 0);
    let prep_id = json_str(&v, "preparation_id");
    if prep_id.is_empty()
        || !prep_id
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
    {
        return Err(bad("缺少或非法的 preparation_id"));
    }
    if native_active_for(&st, account_id) {
        let file = PathBuf::from(&st.cfg.state_dir)
            .join("offline_torrents")
            .join(format!("{prep_id}.json"));
        let rec = read_json(&file).ok_or_else(|| bad("BT 种子解析结果已失效，请重新选择种子"))?;
        let expires_at = json_i64(&rec, "expires_at", 0);
        if expires_at > 0 && expires_at < chrono::Utc::now().timestamp() {
            let _ = std::fs::remove_file(&file);
            return Err(bad("BT 种子解析结果已过期，请重新选择种子"));
        }
        let magnet = json_str(&rec, "magnet");
        let torrent_name = json_str(&rec, "torrent_name");
        let mut target_path = v
            .get("target_display_path")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim_matches('/')
            .to_string();
        let mut parent_id = v
            .get("target_parent_id")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        if parent_id.is_empty() && !target_path.is_empty() {
            let resolved = st
                .pan115
                .resolve_dir(&target_path, true)
                .await
                .map_err(|e| bad(e.to_string()))?;
            parent_id = resolved
                .get("parent_id")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            if let Some(p) = resolved.get("path").and_then(Value::as_str) {
                target_path = p.trim_matches('/').to_string();
            }
        }
        if parent_id.is_empty() {
            parent_id = "0".to_string();
        }
        let submitted = st
            .pan115
            .offline_add(std::slice::from_ref(&magnet), &parent_id)
            .await
            .map_err(|e| bad(e.to_string()))?;
        let task_ids = task_ids_from(&submitted);
        let organize = v.get("organize").map(|x| bool_from(Some(x), false)).unwrap_or(false);
        let opts = v.get("organize_opts").cloned().unwrap_or_else(|| json!({}));
        let opts_json = if opts.as_object().map(|m| !m.is_empty()).unwrap_or(false) {
            serde_json::to_string(&opts).unwrap_or_default()
        } else {
            String::new()
        };
        let job_id = format!("torrent-{}", uuid::Uuid::new_v4().simple());
        let pending_id = st
            .pending
            .add(
                0,
                &target_path,
                &torrent_name,
                0,
                &magnet,
                &job_id,
                organize,
                &opts_json,
            )
            .map_err(|e| bad(e.to_string()))?;
        st.fileindex
            .invalidate_dir(0, target_path.trim_matches('/'));
        wake_netcache(&st);
        return Ok(ok(json!({
            "ok": true,
            "native": true,
            "submitted": task_ids,
            "registered": [{"id": pending_id, "file_name": torrent_name, "path": target_path}],
        })));
    }
    let client = st
        .pool
        .client_for(&v)
        .await
        .map_err(|e| bad(e.to_string()))?;
    let aid = if account_id > 0 {
        account_id
    } else {
        client
            .pick_account(None)
            .await
            .map_err(|e| bad(e.to_string()))?
            .get("id")
            .and_then(Value::as_i64)
            .unwrap_or(0)
    };
    let mut payload = v.clone();
    payload["account_id"] = json!(aid);
    let data = client
        .add_offline_torrent(&payload)
        .await
        .map_err(|e| bad(e.to_string()))?;
    let target_path = {
        let p = json_str(&v, "target_display_path");
        if p.is_empty() { json_str(&v, "target_path") } else { p }
    };
    let target_path = target_path.trim_matches('/').to_string();
    let task_name = {
        let n = data.get("name").and_then(Value::as_str).unwrap_or("").trim().to_string();
        if !n.is_empty() {
            n
        } else {
            let s = data.get("source").and_then(Value::as_str).unwrap_or("").trim().to_string();
            if !s.is_empty() { s } else { "BT 离线下载任务".to_string() }
        }
    };
    let size = data.get("size").and_then(Value::as_i64).unwrap_or(0);
    let source_url = data
        .get("source")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let organize = v.get("organize").map(|x| bool_from(Some(x), false)).unwrap_or(false);
    let opts = v.get("organize_opts").cloned().unwrap_or_else(|| json!({}));
    let opts_json = if opts.as_object().map(|m| !m.is_empty()).unwrap_or(false) {
        serde_json::to_string(&opts).unwrap_or_default()
    } else {
        String::new()
    };
    let job_id = format!("torrent-{}", uuid::Uuid::new_v4().simple());
    let pending_id = st
        .pending
        .add(
            aid,
            &target_path,
            &task_name,
            size,
            &source_url,
            &job_id,
            organize,
            &opts_json,
        )
        .map_err(|e| bad(e.to_string()))?;
    let mut out = with_ok(data);
    if let Some(obj) = out.as_object_mut() {
        obj.insert(
            "registered".into(),
            json!([{"id": pending_id, "file_name": task_name, "path": target_path}]),
        );
    }
    Ok(ok(out))
}

async fn lp_offline_tasks(
    State(st): State<Arc<AppState>>,
    Query(q): Query<HashMap<String, String>>,
    body: Bytes,
) -> ApiResult {
    let v = if body.is_empty() { json!({}) } else { parse_body(&body)? };
    let account_id = q
        .get("account_id")
        .and_then(|s| s.parse::<i64>().ok())
        .unwrap_or_else(|| json_i64(&v, "account_id", 0));
    let refresh = q
        .get("refresh")
        .map(|s| matches!(s.trim().to_ascii_lowercase().as_str(), "1" | "true" | "on" | "yes"))
        .unwrap_or(false)
        || json_bool(&v, "refresh", false);
    if native_active_for(&st, account_id) {
        let raw = st
            .pan115
            .offline_tasks_cached(refresh)
            .await
            .map_err(|e| bad(e.to_string()))?;
        let tasks = native_offline_items(&raw);
        return Ok(ok(json!({"ok": true, "tasks": tasks, "native": true})));
    }
    let client = st.pool.client_for(&v).await.map_err(|e| bad(e.to_string()))?;
    let tasks = if account_id > 0 {
        client
            .offline_tasks_for(account_id, refresh)
            .await
            .map_err(|e| bad(e.to_string()))?
    } else {
        client
            .offline_tasks_for(0, refresh)
            .await
            .map_err(|e| bad(e.to_string()))?
    };
    Ok(ok(json!({"ok": true, "tasks": tasks})))
}

async fn lp_offline_tasks_delete(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let v = parse_body(&body)?;
    let clear_finished = v.get("clear_finished").and_then(Value::as_bool).unwrap_or(false);
    if native_active_for(&st, json_i64(&v, "account_id", 0)) {
        let mut ids: Vec<String> = v
            .get("ids")
            .or_else(|| v.get("task_ids"))
            .and_then(Value::as_array)
            .map(|a| a.iter().filter_map(Value::as_str).map(str::to_string).collect())
            .unwrap_or_default();
        if clear_finished {
            let raw = st.pan115.offline_tasks().await.map_err(|e| bad(e.to_string()))?;
            ids = native_offline_items(&raw)
                .into_iter()
                .filter(|task| {
                    let status = task.get("status").and_then(Value::as_str).unwrap_or("");
                    matches!(status, "success" | "failed" | "canceled" | "cancelled")
                })
                .filter_map(|task| task.get("task_id").and_then(Value::as_str).map(str::to_string))
                .filter(|id| !id.is_empty())
                .collect();
        }
        let mut deleted = Vec::new();
        let mut errors = Vec::new();
        for id in &ids {
            match st.pan115.offline_delete(id).await {
                Ok(_) => deleted.push(id.clone()),
                Err(e) => errors.push(format!("{id}: {e}")),
            }
        }
        let count = deleted.len();
        return Ok(ok(json!({
            "ok": errors.is_empty(),
            "deleted": deleted,
            "count": count,
            "errors": errors,
            "native": true
        })));
    }
    let client = st.pool.client_for(&v).await.map_err(|e| bad(e.to_string()))?;
    let mut ids: Vec<String> = v
        .get("ids")
        .or_else(|| v.get("task_ids"))
        .and_then(Value::as_array)
        .map(|a| a.iter().filter_map(Value::as_str).map(str::to_string).collect())
        .unwrap_or_default();
    if clear_finished {
        let existing = if json_i64(&v, "account_id", 0) > 0 {
            client
                .offline_tasks_for(json_i64(&v, "account_id", 0), true)
                .await
                .map_err(|e| bad(e.to_string()))?
        } else {
            client
                .offline_tasks()
                .await
                .map_err(|e| bad(e.to_string()))?
        };
        ids = existing
            .into_iter()
            .filter(|task| {
                let status = task.get("status").and_then(Value::as_str).unwrap_or("");
                matches!(status, "success" | "completed" | "failed" | "error" | "canceled" | "cancelled" | "removed")
            })
            .filter_map(|task| {
                task.get("task_id")
                    .or_else(|| task.get("id"))
                    .and_then(Value::as_str)
                    .map(str::to_string)
            })
            .filter(|id| !id.is_empty())
            .collect();
    }
    if ids.is_empty() {
        return Ok(ok(json!({"ok": true, "deleted": [], "count": 0})));
    }
    let res = client
        .request(
            Method::POST,
            "/api/files/offline-download/tasks/batch-delete",
            None,
            Some(json!({"task_ids": ids})),
        )
        .await
        .map_err(|e| bad(e.to_string()))?;
    Ok(ok(json!({"ok": true, "deleted": ids, "result": res})))
}

async fn download_records_list(
    State(st): State<Arc<AppState>>,
    Query(q): Query<HashMap<String, String>>,
) -> ApiResult {
    let refresh = q
        .get("refresh")
        .map(|s| matches!(s.trim().to_ascii_lowercase().as_str(), "1" | "true" | "on" | "yes"))
        .unwrap_or(false);
    let mut items: Vec<Value> = Vec::new();
    let mut errors: Vec<String> = Vec::new();

    // 读取 LitePan 本地离线任务队列（覆盖所有 LitePan 网盘账号与内置下载器）。
    // refresh=false 时只读取内存/本地任务记录，不主动请求网盘。
    let (_, _, pwd) = st.pool.creds();
    if !pwd.trim().is_empty() {
        match st.pool.client_for(&Value::Null).await {
            Ok(client) => match client.offline_tasks_for(0, refresh).await {
                Ok(tasks) => {
                    for mut task in tasks {
                        normalize_download_record(&mut task, "litepan");
                        items.push(task);
                    }
                }
                Err(e) => errors.push(format!("LitePan: {e}")),
            },
            Err(e) => errors.push(format!("LitePan: {e}")),
        }
    }

    // 115 网页 Cookie 直连的离线任务与 LitePan 账号任务合并展示。
    // refresh=false 时只读取内存缓存（绝不请求 115）；用户手动刷新时才同步。
    let mut native_cache_ready = true;
    if st.pan115.is_connected() {
        let raw_res: Result<Value, String> = if refresh {
            st.pan115
                .offline_tasks_cached(true)
                .await
                .map_err(|e| e.to_string())
        } else if let Some(cached) = st.pan115.offline_tasks_snapshot() {
            Ok(cached)
        } else {
            native_cache_ready = false;
            Ok(Value::Null)
        };
        match raw_res {
            Ok(raw) => {
                if !raw.is_null() {
                    for mut task in native_offline_items(&raw) {
                        normalize_download_record(&mut task, "native115");
                        items.push(task);
                    }
                }
            }
            Err(e) => errors.push(format!("115: {e}")),
        }
    }

    for it in items.iter_mut() {
        let raw_target = {
            let display = json_str(it, "target_display_path");
            if display.trim().is_empty() {
                json_str(it, "target_path")
            } else {
                display
            }
        };
        let actor = actor_from_path(raw_target.trim());
        it["actor"] = json!(actor);
    }
    items.sort_by(|a, b| {
        download_record_sort_key(b)
            .partial_cmp(&download_record_sort_key(a))
            .unwrap_or(std::cmp::Ordering::Equal)
    });
    let counts = download_records_counts(&items);
    let cloud_error = if errors.is_empty() {
        Value::Null
    } else {
        Value::String(errors.join("；"))
    };
    Ok(ok(json!({
        "ok": true,
        "items": items,
        "counts": counts,
        "updated_at": chrono::Utc::now().timestamp(),
        "cloud_error": cloud_error,
        "native_cache_ready": native_cache_ready,
    })))
}

async fn download_record_delete(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let v = parse_body(&body)?;
    let mut origin = json_str(&v, "origin").to_ascii_lowercase();
    if origin.is_empty() {
        origin = json_str(&v, "record_source").to_ascii_lowercase();
    }
    let mut task_id = json_str(&v, "task_id");
    if task_id.is_empty() {
        task_id = json_str(&v, "id");
    }
    if task_id.trim().is_empty() {
        return Err(bad("缺少 task_id"));
    }
    let account_id = json_i64(&v, "account_id", 0);
    if origin == "native115"
        || (origin.is_empty() && account_id == NATIVE_ACCOUNT_ID && st.pan115.is_connected())
    {
        st.pan115
            .offline_delete(task_id.trim())
            .await
            .map_err(|e| bad(e.to_string()))?;
        return Ok(ok(json!({
            "ok": true,
            "deleted": [task_id],
            "count": 1,
        })));
    }
    let client = st.pool.client_for(&v).await.map_err(|e| bad(e.to_string()))?;
    let res = client
        .request(
            Method::POST,
            "/api/files/offline-download/tasks/batch-delete",
            None,
            Some(json!({"task_ids": [task_id]})),
        )
        .await
        .map_err(|e| bad(e.to_string()))?;
    Ok(ok(json!({
        "ok": true,
        "deleted": [task_id],
        "count": 1,
        "result": res,
    })))
}

async fn download_records_clear(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let _v = if body.is_empty() { json!({}) } else { parse_body(&body)? };
    let mut deleted: Vec<String> = Vec::new();
    let mut errors: Vec<String> = Vec::new();

    let (_, _, pwd) = st.pool.creds();
    if !pwd.trim().is_empty() {
        match st.pool.client_for(&Value::Null).await {
            Ok(client) => match client.offline_tasks_for(0, false).await {
                Ok(tasks) => {
                    let ids: Vec<String> = tasks
                        .iter()
                        .filter(|task| {
                            let s = download_status_key(task);
                            download_status_success(&s) || download_status_failed(&s)
                        })
                        .filter_map(|task| {
                            task.get("task_id")
                                .or_else(|| task.get("id"))
                                .and_then(Value::as_str)
                                .map(str::to_string)
                        })
                        .filter(|id| !id.is_empty())
                        .collect();
                    if !ids.is_empty() {
                        match client
                            .request(
                                Method::POST,
                                "/api/files/offline-download/tasks/batch-delete",
                                None,
                                Some(json!({"task_ids": ids})),
                            )
                            .await
                        {
                            Ok(_) => deleted.extend(ids),
                            Err(e) => errors.push(format!("LitePan: {e}")),
                        }
                    }
                }
                Err(e) => errors.push(format!("LitePan: {e}")),
            },
            Err(e) => errors.push(format!("LitePan: {e}")),
        }
    }

    if st.pan115.is_connected() {
        match st.pan115.offline_tasks_snapshot() {
            Some(raw) => {
                let ids: Vec<String> = native_offline_items(&raw)
                    .into_iter()
                    .filter(|task| {
                        let s = download_status_key(task);
                        download_status_success(&s) || download_status_failed(&s)
                    })
                    .filter_map(|task| {
                        task.get("task_id")
                            .and_then(Value::as_str)
                            .map(str::to_string)
                    })
                    .filter(|id| !id.is_empty())
                    .collect();
                for id in ids {
                    match st.pan115.offline_delete(&id).await {
                        Ok(_) => deleted.push(id),
                        Err(e) => errors.push(format!("115 {id}: {e}")),
                    }
                }
            }
            None => errors.push("115: 任务缓存尚未同步，请先刷新云盘下载记录再清除".to_string()),
        }
    }

    let count = deleted.len();
    Ok(ok(json!({
        "ok": errors.is_empty(),
        "deleted": deleted,
        "count": count,
        "errors": errors,
    })))
}

fn strm_account_match(task_account: i64, request_account: i64) -> bool {
    if task_account == request_account {
        return true;
    }
    if task_account == LOCAL_ACCOUNT_ID || request_account == LOCAL_ACCOUNT_ID {
        return false;
    }
    // 0 是旧任务默认值，-1 是原生 115 账号；两者指向同一个来源，需要互相匹配。
    let task_native = task_account == 0 || task_account == NATIVE_ACCOUNT_ID;
    let request_native = request_account == 0 || request_account == NATIVE_ACCOUNT_ID;
    (task_account < 0 || task_account == 0) && (request_account < 0 || request_account == 0) && task_native && request_native
}

fn strm_normalize_path(value: &str) -> String {
    value.replace('\\', "/").trim_matches('/').to_string()
}

/// Return the path of `current` relative to a task root, if the task covers it.
fn strm_relative_under(current: &str, root: &str) -> Option<String> {
    let current = strm_normalize_path(current);
    let root = strm_normalize_path(root);
    if root.is_empty() {
        return None;
    }
    if current == root {
        return Some(String::new());
    }
    if let Some(rest) = current.strip_prefix(&format!("{root}/")) {
        return Some(rest.to_string());
    }
    let current_rel = current.strip_prefix("Zpool/").unwrap_or(&current);
    let root_rel = root.strip_prefix("Zpool/").unwrap_or(&root);
    if current_rel == root_rel {
        return Some(String::new());
    }
    current_rel
        .strip_prefix(&format!("{root_rel}/"))
        .map(str::to_string)
}

fn strm_matching_task(
    st: &AppState,
    account_id: i64,
    path: &str,
) -> Option<(crate::strm_tasks::StrmTask, String)> {
    let mut best: Option<(crate::strm_tasks::StrmTask, String)> = None;
    for task in st.strm.list() {
        if !strm_account_match(task.account_id, account_id) {
            continue;
        }
        let Some(rel) = strm_relative_under(path, &task.path) else {
            continue;
        };
        let better = best
            .as_ref()
            .map(|(current, _)| task.path.trim_matches('/').len() > current.path.trim_matches('/').len())
            .unwrap_or(true);
        if better {
            best = Some((task, rel));
        }
    }
    best
}

fn strm_output_root(st: &AppState, path: &str, task: Option<&crate::strm_tasks::StrmTask>) -> (PathBuf, String) {
    let rel = task
        .and_then(|task| strm_relative_under(path, &task.path))
        .unwrap_or_default();
    let folder = task
        .map(|task| task.output_folder.clone())
        .filter(|value| !value.trim().is_empty())
        .unwrap_or_else(|| {
            path.trim_matches('/')
                .rsplit('/')
                .next()
                .unwrap_or("STRM")
                .replace("..", "_")
        });
    // 与 strm_tasks 的落盘路径保持一致：输出目录与相对目录段都经过安全文件名处理。
    let folder_safe = crate::strm_tasks::safe_segments(&folder).join("/");
    let rel_safe = crate::strm_tasks::safe_segments(&rel).join("/");
    let base = FsPath::new(&st.cfg.strm_root)
        .join(folder_safe)
        .join(rel_safe);
    (base, rel)
}

fn strm_directory_status(st: &AppState, account_id: i64, v: &Value) -> Value {
    let path = strm_normalize_path(json_str(v, "path").as_str());
    let items = v
        .get("items")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let matched = strm_matching_task(st, account_id, &path);
    let (base, rel_dir) = strm_output_root(st, &path, matched.as_ref().map(|(task, _)| task));
    // 与 LitePan 一致：缺少 STRM 的检测只在目录命中了 STRM 任务源目录（或其子目录）时生效。
    if matched.is_none() {
        return json!({
            "matched_task_id": -1,
            "matched_task_name": "",
            "one_off": true,
            "pending_strm": 0,
            "pending_metadata": 0,
            "pending_files": [],
            "output": "",
            "relative_dir": "",
            "scanned": items_len_for_status(v),
        });
    }
    let allowed = st.strm.allowed_extensions();
    let min_size_mb = st
        .state
        .get_setting("strm_min_file_size_mb", json!(0))
        .as_i64()
        .unwrap_or(0)
        .max(0);
    let min_size = min_size_mb.saturating_mul(1024 * 1024);
    let mut pending = HashSet::new();
    let mut names = Vec::new();
    for item in items {
        if json_bool(&item, "is_dir", false) {
            continue;
        }
        let name = json_str(&item, "name");
        // 没有 id 的条目生成阶段会被跳过，这里同样不计入缺失，避免提示永远消不掉。
        if name.is_empty() || json_str(&item, "id").is_empty() {
            continue;
        }
        let ext = FsPath::new(&name)
            .extension()
            .and_then(|v| v.to_str())
            .unwrap_or("")
            .to_ascii_lowercase();
        if !allowed.contains(&ext) {
            continue;
        }
        if min_size > 0 && json_i64(&item, "size", 0) < min_size {
            continue;
        }
        let stem = FsPath::new(&name)
            .file_stem()
            .and_then(|v| v.to_str())
            .unwrap_or(&name)
            .to_string();
        // 与生成阶段共用 strm_output_file_name：非法字符替换、裁剪空白、超长截断加哈希后
        // 文件名可能和原始 stem 不同，直接用原始 stem 检测会误报缺少 STRM。
        let relative = crate::strm_tasks::strm_output_file_name(
            &stem,
            ext == "iso" && st.strm.iso_filename_enabled(),
        );
        let target = base.join(relative);
        if !target.is_file() {
            pending.insert(target);
            if names.len() < 20 {
                names.push(name);
            }
        }
    }
    json!({
        "matched_task_id": matched.as_ref().map(|(task, _)| task.id).unwrap_or(-1),
        "matched_task_name": matched.as_ref().map(|(task, _)| task.name.clone()).unwrap_or_default(),
        "one_off": matched.is_none(),
        "pending_strm": pending.len(),
        "pending_metadata": 0,
        "pending_files": names,
        "output": base.to_string_lossy(),
        "relative_dir": rel_dir,
        "scanned": items_len_for_status(v),
    })
}

fn items_len_for_status(v: &Value) -> usize {
    v.get("items")
        .and_then(Value::as_array)
        .map(Vec::len)
        .unwrap_or(0)
}

async fn lp_strm_status(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let v = parse_body(&body)?;
    let requested_account = json_i64(&v, "account_id", 0);
    if native_active_payload(&st, &v)
        || requested_account == LOCAL_ACCOUNT_ID
        || st.cfg.embedded_engine
    {
        let account_id = if native_active_payload(&st, &v) {
            NATIVE_ACCOUNT_ID
        } else {
            requested_account
        };
        let status = strm_directory_status(&st, account_id, &v);
        return Ok(ok(json!({
            "ok": true, "native": true, "status": status
        })));
    }
    let client = st.pool.client_for(&v).await.map_err(|e| bad(e.to_string()))?;
    let dirs: Vec<String> = v.get("dirs").and_then(Value::as_array).map(|a| a.iter().filter_map(Value::as_str).map(str::to_string).collect()).unwrap_or_default();
    let items = v.get("items").and_then(Value::as_array).cloned().unwrap_or_default();
    let res = client
        .directory_strm_status(json_i64(&v, "account_id", 0), v.get("parent_id").and_then(Value::as_str).unwrap_or(""), v.get("path").and_then(Value::as_str).unwrap_or(""), &dirs, &items)
        .await
        .map_err(|e| bad(e.to_string()))?;
    Ok(ok(json!({"ok": true, "status": res})))
}

async fn lp_strm_generate(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let v = parse_body(&body)?;
    let items = v.get("items").and_then(Value::as_array).cloned().unwrap_or_default();
    if items.is_empty() {
        return Err(bad("items 为空,已拒绝下发:空清单会让 LitePan 清理该目录已生成的 STRM。"));
    }
    let requested_account = json_i64(&v, "account_id", 0);
    let native = native_active_payload(&st, &v);
    if native || requested_account == LOCAL_ACCOUNT_ID || st.cfg.embedded_engine {
        let path = strm_normalize_path(json_str(&v, "path").as_str());
        let account_id = if native {
            NATIVE_ACCOUNT_ID
        } else if requested_account == LOCAL_ACCOUNT_ID {
            LOCAL_ACCOUNT_ID
        } else if requested_account > 0 {
            requested_account
        } else {
            st.pool.pick_account_id(0).await.map_err(|e| bad(e.to_string()))?
        };
        let matched = strm_matching_task(&st, account_id, &path);
        let output = matched
            .as_ref()
            .map(|(task, _)| task.output_folder.clone())
            .filter(|value| !value.trim().is_empty())
            .unwrap_or_else(|| path.rsplit('/').next().unwrap_or("STRM").to_string());
        let (_, rel_dir) = strm_output_root(&st, &path, matched.as_ref().map(|(task, _)| task));
        let res = st
            .strm
            .generate_items_at(account_id, &path, &rel_dir, &output, &items, false)
            .await
            .map_err(|e| ApiError::new(StatusCode::BAD_GATEWAY, e))?;
        let svc = st.search.clone();
        let state = st.state.clone();
        let root = st.cfg.strm_root.clone();
        tokio::spawn(async move {
            let _ = indexer::run_strm_sync(&root, &svc, &state, false).await;
        });
        return Ok(ok(json!({
            "ok": true, "result": res, "native": true,
            "account_id": account_id, "output": output, "relative_dir": rel_dir,
            "index_refresh": "queued"
        })));
    }
    let client = st.pool.client_for(&v).await.map_err(|e| bad(e.to_string()))?;
    let dirs: Vec<String> = v.get("dirs").and_then(Value::as_array).map(|a| a.iter().filter_map(Value::as_str).map(str::to_string).collect()).unwrap_or_default();
    let res = client
        .generate_directory_strm(json_i64(&v, "account_id", 0), v.get("parent_id").and_then(Value::as_str).unwrap_or(""), v.get("path").and_then(Value::as_str).unwrap_or(""), &dirs, &items)
        .await
        .map_err(|e| bad(e.to_string()))?;
    Ok(ok(json!({"ok": true, "result": res, "index_refresh": "queued"})))
}

/// 供删除联动监听器调用：按 account_id + file_id 删除网盘源文件。
/// 复用 lp_delete 的完整逻辑（本地索引清理、目录缓存失效、115 原生/ LitePan 分支）。
pub(crate) async fn delete_cloud_target(
    st: &Arc<AppState>,
    account_id: i64,
    file_id: &str,
) -> Result<Value, String> {
    let file_id = file_id.trim();
    if file_id.is_empty() {
        return Err("缺少 file_id".into());
    }
    if account_id == LOCAL_ACCOUNT_ID {
        return Err("本地存储文件不执行网盘删除".into());
    }
    let body = Bytes::from(
        json!({"account_id": account_id, "file_ids": [file_id]}).to_string(),
    );
    match lp_delete(State(st.clone()), body).await {
        Ok(resp) => {
            let status = resp.status();
            let bytes = axum::body::to_bytes(resp.into_body(), 4 * 1024 * 1024)
                .await
                .unwrap_or_default();
            let val: Value = serde_json::from_slice(&bytes)
                .unwrap_or_else(|_| json!({"ok": status.is_success()}));
            if val.get("ok").and_then(Value::as_bool) == Some(false) {
                return Err(val
                    .get("error")
                    .and_then(Value::as_str)
                    .unwrap_or("删除失败")
                    .to_string());
            }
            Ok(val)
        }
        Err(e) => {
            let msg = e
                .body
                .get("error")
                .and_then(Value::as_str)
                .map(str::to_string)
                .unwrap_or_else(|| format!("HTTP {}", e.status.as_u16()));
            Err(msg)
        }
    }
}

async fn lp_delete(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let v = parse_body(&body)?;
    let ids = string_array(&v, "file_ids");
    if json_i64(&v, "account_id", 0) == LOCAL_ACCOUNT_ID {
        let deleted = local_delete_paths(&st, &ids).map_err(bad)?;
        cache_watch_paths_deleted(&st, "backend", LOCAL_ACCOUNT_ID, &ids, &[], "后端删除本地文件/目录");
        st.actor_paths.clear_account(LOCAL_ACCOUNT_ID);
        st.dir_cache.clear();
        invalidate_m3u8_cache_for_account(&st, LOCAL_ACCOUNT_ID);
        clear_cloud_actor_records_for_account(&st, LOCAL_ACCOUNT_ID);
        return Ok(ok(json!({"ok": true, "deleted": deleted, "native_local": true})));
    }
    if ids.is_empty() {
        return Err(bad("缺少 file_ids"));
    }
    let cache_aid = if native_active_payload(&st, &v) { 0 } else { json_i64(&v, "account_id", 0).max(0) };
    if native_active_payload(&st, &v) {
        let removed_paths: HashSet<String> = st
            .fileindex
            .paths_by_file_ids(cache_aid, &ids)
            .into_iter()
            .collect();
        st.pan115.delete_files(&ids).await.map_err(|e| bad(e.to_string()))?;
        if !removed_paths.is_empty() {
            st.fileindex.remove_paths(cache_aid, &removed_paths);
            for path in &removed_paths {
                if let Some((parent, _)) = path.rsplit_once('/') {
                    st.fileindex.invalidate_dir(cache_aid, parent);
                }
            }
        }
        st.fileindex.remove_file_ids(cache_aid, &ids);
        let path_list: Vec<String> = removed_paths.iter().cloned().collect();
        cache_watch_paths_deleted(&st, "backend", NATIVE_CACHE_ACCOUNT, &path_list, &ids, "后端删除 115 网盘文件/目录");
        invalidate_actor_caches(&st, NATIVE_CACHE_ACCOUNT);
        wake_netcache(&st);
        return Ok(ok(json!({"ok": true, "deleted": ids.len(), "native": true})));
    }
    let requested_aid = json_i64(&v, "account_id", 0);
    let removed_paths: HashSet<String> = st
        .fileindex
        .paths_by_file_ids(cache_aid, &ids)
        .into_iter()
        .collect();
    let client = st.pool.client_for(&v).await.map_err(|e| bad(e.to_string()))?;
    let res = client
        .delete_files(requested_aid, &ids, v.get("parent_id").and_then(Value::as_str).unwrap_or(""))
        .await
        .map_err(|e| bad(e.to_string()))?;
    if !removed_paths.is_empty() {
        st.fileindex.remove_paths(cache_aid, &removed_paths);
        for path in &removed_paths {
            if let Some((parent, _)) = path.rsplit_once('/') {
                st.fileindex.invalidate_dir(cache_aid, parent);
            }
        }
    }
    st.fileindex.remove_file_ids(cache_aid, &ids);
    let cache_actor_aid = if requested_aid > 0 {
        requested_aid
    } else {
        client
            .pick_account(None)
            .await
            .ok()
            .and_then(|a| a.get("id").and_then(Value::as_i64))
            .unwrap_or(0)
    };
    let record_aid = if requested_aid > 0 {
        requested_aid
    } else {
        cache_actor_aid
    };
    let path_list: Vec<String> = removed_paths.iter().cloned().collect();
    cache_watch_paths_deleted(&st, "backend", record_aid, &path_list, &ids, "后端删除网盘文件/目录");
    if cache_actor_aid > 0 {
        invalidate_actor_caches(&st, cache_actor_aid);
    } else {
        st.dir_cache.clear();
    }
    wake_netcache(&st);
    Ok(ok(json!({"ok": true, "result": res, "deleted": ids.len()})))
}

async fn lp_move(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let v = parse_body(&body)?;
    let ids = string_array(&v, "file_ids");
    if ids.is_empty() {
        return Err(bad("缺少 file_ids"));
    }
    let target_parent = v
        .get("target_parent_id")
        .and_then(Value::as_str)
        .unwrap_or("");
    if json_i64(&v, "account_id", 0) == LOCAL_ACCOUNT_ID {
        let moved = local_move_paths(&st, &ids, target_parent).map_err(bad)?;
        st.actor_paths.clear_account(LOCAL_ACCOUNT_ID);
        st.dir_cache.clear();
        invalidate_m3u8_cache_for_account(&st, LOCAL_ACCOUNT_ID);
        clear_cloud_actor_records_for_account(&st, LOCAL_ACCOUNT_ID);
        wake_netcache(&st);
        return Ok(ok(json!({"ok": true, "moved": moved, "native_local": true})));
    }
    let cache_aid = if native_active_payload(&st, &v) { 0 } else { json_i64(&v, "account_id", 0).max(0) };
    let moved_paths: HashSet<String> = st
        .fileindex
        .paths_by_file_ids(cache_aid, &ids)
        .into_iter()
        .collect();
    let target_pid = v.get("target_parent_id").and_then(Value::as_str).unwrap_or("0").to_string();
    if native_active_payload(&st, &v) {
        st.pan115
            .move_files(&ids, v.get("target_parent_id").and_then(Value::as_str).unwrap_or("0"))
            .await
            .map_err(|e| bad(e.to_string()))?;
        invalidate_actor_caches(&st, NATIVE_CACHE_ACCOUNT);
        st.fileindex.remove_paths(cache_aid, &moved_paths);
        st.fileindex.invalidate_dir_by_file_id(cache_aid, &target_pid);
        wake_netcache(&st);
        return Ok(ok(json!({"ok": true, "moved": ids.len(), "native": true})));
    }
    let client = st.pool.client_for(&v).await.map_err(|e| bad(e.to_string()))?;
    let res = client
        .move_files(json_i64(&v, "account_id", 0), &ids, v.get("target_parent_id").and_then(Value::as_str).unwrap_or(""), v.get("parent_id").and_then(Value::as_str).unwrap_or(""))
        .await
        .map_err(|e| bad(e.to_string()))?;
    invalidate_actor_caches_for_payload(&st, &v);
    st.fileindex.remove_paths(cache_aid, &moved_paths);
    st.fileindex.invalidate_dir_by_file_id(cache_aid, &target_pid);
    wake_netcache(&st);
    Ok(ok(json!({"ok": true, "result": res, "moved": ids.len()})))
}

async fn lp_copy(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let v = parse_body(&body)?;
    let ids = string_array(&v, "file_ids");
    if ids.is_empty() {
        return Err(bad("缺少 file_ids"));
    }
    if json_i64(&v, "account_id", 0) == LOCAL_ACCOUNT_ID {
        let target_parent = v
            .get("target_parent_id")
            .and_then(Value::as_str)
            .unwrap_or("");
        let copied = local_copy_paths(&st, &ids, target_parent).map_err(bad)?;
        st.actor_paths.clear_account(LOCAL_ACCOUNT_ID);
        st.dir_cache.clear();
        invalidate_m3u8_cache_for_account(&st, LOCAL_ACCOUNT_ID);
        clear_cloud_actor_records_for_account(&st, LOCAL_ACCOUNT_ID);
        wake_netcache(&st);
        return Ok(ok(json!({"ok": true, "copied": copied, "native_local": true})));
    }
    let cache_aid = if native_active_payload(&st, &v) { 0 } else { json_i64(&v, "account_id", 0).max(0) };
    let target_pid = v.get("target_parent_id").and_then(Value::as_str).unwrap_or("0").to_string();
    if native_active_payload(&st, &v) {
        st.pan115
            .copy_files(&ids, v.get("target_parent_id").and_then(Value::as_str).unwrap_or("0"))
            .await
            .map_err(|e| bad(e.to_string()))?;
        invalidate_actor_caches(&st, NATIVE_CACHE_ACCOUNT);
        st.fileindex.invalidate_dir_by_file_id(cache_aid, &target_pid);
        wake_netcache(&st);
        return Ok(ok(json!({"ok": true, "copied": ids.len(), "native": true})));
    }
    let client = st.pool.client_for(&v).await.map_err(|e| bad(e.to_string()))?;
    let res = client
        .copy_files(json_i64(&v, "account_id", 0), &ids, v.get("target_parent_id").and_then(Value::as_str).unwrap_or(""), v.get("parent_id").and_then(Value::as_str).unwrap_or(""))
        .await
        .map_err(|e| bad(e.to_string()))?;
    invalidate_actor_caches_for_payload(&st, &v);
    st.fileindex.invalidate_dir_by_file_id(cache_aid, &target_pid);
    wake_netcache(&st);
    Ok(ok(json!({"ok": true, "result": res, "copied": ids.len()})))
}

async fn lp_rename(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let v = parse_body(&body)?;
    let file_id = json_str(&v, "file_id");
    let new_name = json_str(&v, "new_name");
    if json_i64(&v, "account_id", 0) == LOCAL_ACCOUNT_ID {
        let path = local_rename_path(&st, &file_id, &new_name).map_err(bad)?;
        return Ok(ok(json!({"ok": true, "new_name": new_name, "path": path, "native_local": true})));
    }
    if file_id.is_empty() || new_name.is_empty() {
        return Err(bad("缺少 file_id 或 new_name"));
    }
    let cache_aid = if native_active_payload(&st, &v) { 0 } else { json_i64(&v, "account_id", 0).max(0) };
    if native_active_payload(&st, &v) {
        st.pan115
            .rename(&file_id, &new_name)
            .await
            .map_err(|e| bad(e.to_string()))?;
        invalidate_actor_caches(&st, NATIVE_CACHE_ACCOUNT);
        st.fileindex.rename_file_id(cache_aid, &file_id, &new_name);
        return Ok(ok(json!({"ok": true, "new_name": new_name, "native": true})));
    }
    let client = st.pool.client_for(&v).await.map_err(|e| bad(e.to_string()))?;
    let res = client
        .rename_file(json_i64(&v, "account_id", 0), &file_id, &new_name, v.get("parent_id").and_then(Value::as_str).unwrap_or(""))
        .await
        .map_err(|e| bad(e.to_string()))?;
    invalidate_actor_caches_for_payload(&st, &v);
    st.fileindex.rename_file_id(cache_aid, &file_id, &new_name);
    Ok(ok(json!({"ok": true, "result": res, "new_name": new_name})))
}

async fn lp_create_folder(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let v = parse_body(&body)?;
    let name = json_str(&v, "name");
    if json_i64(&v, "account_id", 0) == LOCAL_ACCOUNT_ID {
        let result = local_create_folder(
            &st,
            v.get("parent_id").and_then(Value::as_str).unwrap_or(""),
            &name,
        )
        .map_err(bad)?;
        st.actor_paths.clear_account(LOCAL_ACCOUNT_ID);
        invalidate_m3u8_cache_for_account(&st, LOCAL_ACCOUNT_ID);
        clear_cloud_actor_records_for_account(&st, LOCAL_ACCOUNT_ID);
        st.dir_cache.clear();
        return Ok(ok(json!({"ok": true, "result": result, "name": name, "native_local": true})));
    }
    if name.is_empty() {
        return Err(bad("缺少 name"));
    }
    let cache_aid = if native_active_payload(&st, &v) { 0 } else { json_i64(&v, "account_id", 0).max(0) };
    let parent_cache_path = v
        .get("parent_id")
        .and_then(Value::as_str)
        .filter(|p| !p.is_empty() && *p != "0")
        .and_then(|p| st.fileindex.path_for_file_id(cache_aid, p))
        .unwrap_or_default();
    if native_active_payload(&st, &v) {
        let res = st
            .pan115
            .create_folder(v.get("parent_id").and_then(Value::as_str).unwrap_or("0"), &name)
            .await
            .map_err(|e| bad(e.to_string()))?;
        invalidate_actor_caches(&st, NATIVE_CACHE_ACCOUNT);
        st.fileindex.invalidate_dir(cache_aid, &parent_cache_path);
        wake_netcache(&st);
        return Ok(ok(json!({"ok": true, "result": res, "name": name, "native": true})));
    }
    let client = st.pool.client_for(&v).await.map_err(|e| bad(e.to_string()))?;
    let res = client
        .create_folder(json_i64(&v, "account_id", 0), v.get("parent_id").and_then(Value::as_str).unwrap_or(""), &name)
        .await
        .map_err(|e| bad(e.to_string()))?;
    invalidate_actor_caches_for_payload(&st, &v);
    st.fileindex.invalidate_dir(cache_aid, &parent_cache_path);
    wake_netcache(&st);
    Ok(ok(json!({"ok": true, "result": res, "name": name})))
}

fn save_upload_record(
    st: &AppState,
    task_id: String,
    account_id: i64,
    account_name: &str,
    driver_type: &str,
    file_name: &str,
    target_path: &str,
    target_display_path: &str,
    rel_path: &str,
    rel_dir: &str,
    batch_id: &str,
    batch_name: &str,
    size: i64,
    uploaded_bytes: i64,
    status: &str,
    error: &str,
) {
    let now = now_secs();
    let label = if account_name.trim().is_empty() {
        if account_id == LOCAL_ACCOUNT_ID {
            "本地存储".to_string()
        } else {
            format!("账号 #{account_id}")
        }
    } else {
        account_name.trim().to_string()
    };
    let clean_target = target_path.trim_matches('/').to_string();
    let rec = NewUploadRecord {
        task_id,
        account_id,
        account_name: label,
        driver_type: if driver_type.is_empty() && account_id == LOCAL_ACCOUNT_ID {
            "localfs".to_string()
        } else {
            driver_type.to_string()
        },
        file_name: file_name.to_string(),
        target_path: clean_target.clone(),
        target_display_path: if target_display_path.is_empty() {
            clean_target
        } else {
            target_display_path.to_string()
        },
        rel_path: rel_path.to_string(),
        rel_dir: rel_dir.to_string(),
        batch_id: batch_id.to_string(),
        batch_name: batch_name.to_string(),
        size,
        uploaded_bytes,
        status: status.to_string(),
        message: String::new(),
        error: error.chars().take(1000).collect(),
        created_at: now,
        updated_at: now,
    };
    if let Err(e) = st.upload_records.add(&rec) {
        tracing::warn!("save upload record failed: {e}");
    }
}

async fn lp_upload(
    State(st): State<Arc<AppState>>,
    mut multipart: Multipart,
) -> ApiResult {
    let mut account_id = 0i64;
    let mut account_name = String::new();
    let mut parent_id = String::new();
    let mut target_display_path = String::new();
    let mut rel_path = String::new();
    let mut rel_dir = String::new();
    let mut batch_id = String::new();
    let mut batch_name = String::new();
    let mut batch_root_id = String::new();
    let mut batch_root_parent_id = String::new();
    let mut batch_root_owned = String::new();
    let mut file_name = String::new();
    let mut display_name = String::new();
    let tmp_dir = FsPath::new(&st.cfg.state_dir).join("upload_tmp");
    std::fs::create_dir_all(&tmp_dir).map_err(|e| bad(e.to_string()))?;
    let tmp_path = tmp_dir.join(format!("{}.part", uuid::Uuid::new_v4().simple()));
    let mut wrote_file = false;
    while let Some(field) = multipart.next_field().await.map_err(|e| bad(e.to_string()))? {
        let name = field.name().unwrap_or("").to_string();
        if name == "file" {
            file_name = field
                .file_name()
                .map(|s| FsPath::new(s).file_name().and_then(|v| v.to_str()).unwrap_or(s).to_string())
                .unwrap_or_default();
            let mut file = tokio::fs::File::create(&tmp_path)
                .await
                .map_err(|e| bad(e.to_string()))?;
            let mut stream = field;
            while let Some(chunk) = stream.chunk().await.map_err(|e| bad(e.to_string()))? {
                file.write_all(&chunk).await.map_err(|e| bad(e.to_string()))?;
            }
            file.flush().await.map_err(|e| bad(e.to_string()))?;
            wrote_file = true;
        } else {
            let value = field.text().await.map_err(|e| bad(e.to_string()))?;
            match name.as_str() {
                "account_id" => account_id = value.trim().parse::<i64>().unwrap_or(0),
                "account_name" => account_name = value.trim().to_string(),
                "parent_id" => parent_id = value.trim().to_string(),
                "target_display_path" => target_display_path = value.trim().to_string(),
                "rel_path" => rel_path = value.trim().to_string(),
                "rel_dir" => rel_dir = value.trim().to_string(),
                "display_name" => display_name = value.trim().to_string(),
                "batch_id" => batch_id = value.trim().to_string(),
                "batch_name" => batch_name = value.trim().to_string(),
                "batch_root_id" => batch_root_id = value.trim().to_string(),
                "batch_root_parent_id" => batch_root_parent_id = value.trim().to_string(),
                "batch_root_owned" => batch_root_owned = value.trim().to_string(),
                _ => {}
            }
        }
    }
    let cleanup = |path: &FsPath| { let _ = std::fs::remove_file(path); };
    if !wrote_file || file_name.is_empty() {
        cleanup(&tmp_path);
        return Err(bad("缺少上传文件"));
    }
    let size = std::fs::metadata(&tmp_path).map(|m| m.len() as i64).unwrap_or(0);
    let base_target = if rel_dir.is_empty() {
        parent_id.trim_matches('/').to_string()
    } else {
        format!("{}/{}", parent_id.trim_matches('/'), rel_dir.trim_matches('/'))
            .trim_matches('/')
            .to_string()
    };
    if account_id == LOCAL_ACCOUNT_ID {
        let account_label = if account_name.is_empty() {
            local_status_json(&st)
                .get("name")
                .and_then(Value::as_str)
                .unwrap_or("本地存储")
                .to_string()
        } else {
            account_name.clone()
        };
        let result: Result<(String, String), String> = (|| {
            let root = local_root_path(&st)?;
            let base = if rel_dir.is_empty() {
                parent_id.clone()
            } else {
                format!("{}/{}", parent_id.trim_matches('/'), rel_dir.trim_matches('/'))
            };
            let dir = local_relative_path(&st, &base)?;
            std::fs::create_dir_all(&dir).map_err(|e| e.to_string())?;
            let target = safe_join(&dir, &file_name).ok_or_else(|| "非法文件名".to_string())?;
            std::fs::copy(&tmp_path, &target).map_err(|e| e.to_string())?;
            let rel = target
                .strip_prefix(&root)
                .unwrap_or(&target)
                .to_string_lossy()
                .replace('\\', "/");
            Ok((rel, base.trim_matches('/').to_string()))
        })();
        cleanup(&tmp_path);
        match result {
            Ok((rel, target_path)) => {
                save_upload_record(
                    &st,
                    format!("local-{}", uuid::Uuid::new_v4().simple()),
                    account_id,
                    &account_label,
                    "localfs",
                    &file_name,
                    &target_path,
                    &target_display_path,
                    &rel_path,
                    &rel_dir,
                    &batch_id,
                    &batch_name,
                    size,
                    size,
                    "success",
                    "",
                );
                st.fileindex.invalidate_dir(account_id, target_path.as_str());
                wake_netcache(&st);
                Ok(ok(json!({"ok": true, "name": file_name, "path": rel, "size": size, "native_local": true})))
            }
            Err(msg) => {
                save_upload_record(
                    &st,
                    format!("failed-{}", uuid::Uuid::new_v4().simple()),
                    account_id,
                    &account_label,
                    "localfs",
                    &file_name,
                    &base_target,
                    &target_display_path,
                    &rel_path,
                    &rel_dir,
                    &batch_id,
                    &batch_name,
                    size,
                    0,
                    "failed",
                    &msg,
                );
                Err(bad(msg))
            }
        }
    } else if account_id < 0 {
        let account_label = if account_name.is_empty() {
            "原生 115 直连".to_string()
        } else {
            account_name.clone()
        };
        let msg = "原生 115 直连暂不支持上传，请使用 LitePan 网盘账号";
        save_upload_record(
            &st,
            format!("failed-{}", uuid::Uuid::new_v4().simple()),
            account_id,
            &account_label,
            "115",
            &file_name,
            &base_target,
            &target_display_path,
            &rel_path,
            &rel_dir,
            &batch_id,
            &batch_name,
            size,
            0,
            "failed",
            msg,
        );
        cleanup(&tmp_path);
        Err(bad(msg))
    } else {
        let account_label = if account_name.is_empty() {
            format!("账号 #{account_id}")
        } else {
            account_name.clone()
        };
        let client = match st.pool.client_for(&json!({})).await {
            Ok(c) => c,
            Err(e) => {
                let msg = e.to_string();
                save_upload_record(
                    &st,
                    format!("failed-{}", uuid::Uuid::new_v4().simple()),
                    account_id,
                    &account_label,
                    "",
                    &file_name,
                    &base_target,
                    &target_display_path,
                    &rel_path,
                    &rel_dir,
                    &batch_id,
                    &batch_name,
                    size,
                    0,
                    "failed",
                    &msg,
                );
                cleanup(&tmp_path);
                return Err(bad(msg));
            }
        };
        let res = client
            .upload_file_path(
                account_id,
                &parent_id,
                &file_name,
                &tmp_path,
                if display_name.is_empty() { None } else { Some(&display_name) },
                if target_display_path.is_empty() { None } else { Some(&target_display_path) },
                if rel_path.is_empty() { None } else { Some(&rel_path) },
                if rel_dir.is_empty() { None } else { Some(&rel_dir) },
                if batch_id.is_empty() { None } else { Some(&batch_id) },
                if batch_name.is_empty() { None } else { Some(&batch_name) },
                if batch_root_id.is_empty() { None } else { Some(&batch_root_id) },
                if batch_root_parent_id.is_empty() { None } else { Some(&batch_root_parent_id) },
                if batch_root_owned.is_empty() { None } else { Some(&batch_root_owned) },
            )
            .await;
        cleanup(&tmp_path);
        let res = match res {
            Ok(v) => v,
            Err(e) => {
                let msg = e.to_string();
                save_upload_record(
                    &st,
                    format!("failed-{}", uuid::Uuid::new_v4().simple()),
                    account_id,
                    &account_label,
                    "",
                    &file_name,
                    &base_target,
                    &target_display_path,
                    &rel_path,
                    &rel_dir,
                    &batch_id,
                    &batch_name,
                    size,
                    0,
                    "failed",
                    &msg,
                );
                return Err(bad(msg));
            }
        };
        invalidate_actor_caches_for_payload(&st, &json!({"account_id": account_id}));
        st.fileindex.invalidate_dir_by_file_id(account_id, parent_id.trim_matches('/'));
        wake_netcache(&st);
        Ok(ok(with_ok(res)))
    }
}

async fn upload_records_list(
    State(st): State<Arc<AppState>>,
    Query(q): Query<HashMap<String, String>>,
) -> ApiResult {
    let limit = q
        .get("limit")
        .and_then(|s| s.trim().parse::<usize>().ok())
        .unwrap_or(500)
        .clamp(1, 2000);
    let mut items: Vec<Value> = Vec::new();
    let local_rows = st.upload_records.list(limit);
    for r in local_rows {
        let status = r.get("status").and_then(Value::as_str).unwrap_or("").to_string();
        let size = r.get("size").and_then(Value::as_i64).unwrap_or(0);
        let uploaded = r.get("uploaded_bytes").and_then(Value::as_i64).unwrap_or(0);
        let task_id = r.get("task_id").and_then(Value::as_str).unwrap_or("").to_string();
        let mut out = r.clone();
        out["id"] = Value::String(if task_id.is_empty() {
            format!("local-db-{}", r.get("id").and_then(Value::as_i64).unwrap_or(0))
        } else {
            task_id
        });
        out["source"] = json!("local");
        out["task_id"] = out["id"].clone();
        out["progress"] = json!(if status == "success" { 100 } else { 0 });
        out["phase"] = json!(if status == "success" { "done" } else { "failed" });
        out["speed_bytes_per_second"] = json!(0);
        out["total_bytes"] = json!(size);
        out["uploaded_bytes"] = json!(uploaded);
        if out.get("driver_type").and_then(Value::as_str).unwrap_or("").is_empty() {
            out["driver_type"] = json!("localfs");
        }
        items.push(out);
    }

    let mut cloud_error: Option<String> = None;
    let (_, _, pwd) = st.pool.creds();
    if !pwd.trim().is_empty() {
        match st.pool.client_for(&json!({})).await {
            Ok(client) => match client.upload_tasks(0).await {
                Ok(tasks) => {
                    if let Some(arr) = tasks.as_array() {
                        for t in arr {
                            items.push(normalize_cloud_upload_task(t));
                        }
                    } else if let Some(arr) = tasks.get("tasks").and_then(Value::as_array) {
                        for t in arr {
                            items.push(normalize_cloud_upload_task(t));
                        }
                    }
                }
                Err(e) => cloud_error = Some(e.to_string()),
            },
            Err(e) => cloud_error = Some(e.to_string()),
        }
    }

    items.sort_by(|a, b| {
        let ta = value_time_secs(a.get("created_at"));
        let tb = value_time_secs(b.get("created_at"));
        tb.partial_cmp(&ta).unwrap_or(std::cmp::Ordering::Equal)
    });
    if items.len() > limit {
        items.truncate(limit);
    }
    let mut counts = json!({"total": items.len(), "active": 0, "success": 0, "failed": 0});
    let mut active = 0i64;
    let mut success = 0i64;
    let mut failed = 0i64;
    for it in &items {
        match it.get("status").and_then(Value::as_str).unwrap_or("") {
            "success" | "skipped" => success += 1,
            "failed" | "canceled" | "cancelled" => failed += 1,
            _ => active += 1,
        }
    }
    counts["active"] = json!(active);
    counts["success"] = json!(success);
    counts["failed"] = json!(failed);
    Ok(ok(json!({
        "ok": true,
        "items": items,
        "counts": counts,
        "cloud_error": cloud_error,
        "updated_at": now_secs(),
    })))
}

fn value_time_secs(v: Option<&Value>) -> f64 {
    let n = match v {
        Some(Value::Number(n)) => n.as_f64().unwrap_or(0.0),
        Some(Value::String(s)) => s.trim().parse::<f64>().unwrap_or(0.0),
        _ => 0.0,
    };
    if n > 1e12 {
        n / 1000.0
    } else {
        n
    }
}

fn normalize_cloud_upload_task(t: &Value) -> Value {
    let task_id = t.get("task_id").and_then(Value::as_str).unwrap_or("").to_string();
    let total = t.get("total_bytes").and_then(Value::as_i64).unwrap_or(0);
    let uploaded = t.get("uploaded_bytes").and_then(Value::as_i64).unwrap_or(0);
    let mut progress = t.get("progress").and_then(Value::as_i64).unwrap_or(0);
    if progress <= 0 && total > 0 && uploaded > 0 {
        progress = (uploaded * 100 / total).clamp(0, 100);
    }
    let status = t
        .get("status")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_lowercase();
    let mut target_display = t
        .get("target_display_path")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    if target_display.is_empty() {
        target_display = t
            .get("target_path")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
    }
    let account_name = t
        .get("account_name")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let account_id = t.get("account_id").and_then(Value::as_i64).unwrap_or(0);
    let mut out = t.clone();
    out["id"] = Value::String(if task_id.is_empty() {
        format!("litepan-{}-{}", account_id, t.get("created_at").map(|v| v.to_string()).unwrap_or_default())
    } else {
        task_id
    });
    out["source"] = json!("litepan");
    out["task_id"] = out["id"].clone();
    out["file_name"] = t.get("file_name").cloned().unwrap_or(json!(""));
    out["account_id"] = json!(account_id);
    out["account_name"] = Value::String(if account_name.is_empty() {
        format!("账号 #{account_id}")
    } else {
        account_name
    });
    out["target_path"] = t.get("target_path").cloned().unwrap_or(json!(""));
    out["target_display_path"] = Value::String(target_display);
    out["size"] = json!(total);
    out["total_bytes"] = json!(total);
    out["uploaded_bytes"] = json!(uploaded);
    out["progress"] = json!(progress.clamp(0, 100));
    out["speed_bytes_per_second"] = t
        .get("speed_bytes_per_second")
        .cloned()
        .unwrap_or(json!(0));
    out["status"] = Value::String(status);
    out["message"] = t.get("message").cloned().unwrap_or(json!(""));
    out["error"] = t.get("error").cloned().unwrap_or(json!(""));
    out["created_at"] = t.get("created_at").cloned().unwrap_or(json!(0));
    out["updated_at"] = t.get("updated_at").cloned().unwrap_or(json!(0));
    out
}

async fn upload_record_delete(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let v = parse_body(&body)?;
    let source = json_str(&v, "source").to_lowercase();
    let id = {
        let a = json_str(&v, "id");
        if a.is_empty() { json_str(&v, "task_id") } else { a }
    };
    if id.is_empty() {
        return Err(bad("缺少 id"));
    }
    if source == "local" {
        let deleted = st
            .upload_records
            .delete_by_task_id(&id)
            .map_err(|e| internal(e))?;
        return Ok(ok(json!({"ok": true, "deleted": deleted})));
    }
    if source == "litepan" || source.is_empty() {
        let client = st
            .pool
            .client_for(&json!({}))
            .await
            .map_err(|e| bad(e.to_string()))?;
        client
            .delete_upload_task(&id)
            .await
            .map_err(|e| bad(e.to_string()))?;
        return Ok(ok(json!({"ok": true, "deleted": true})));
    }
    Err(bad("未知的记录来源"))
}

async fn upload_records_clear(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let v = parse_body(&body)?;
    let scope = {
        let s = json_str(&v, "scope").to_lowercase();
        if s.is_empty() { "done".to_string() } else { s }
    };
    let source = json_str(&v, "source").to_lowercase();
    let mut deleted_local = 0usize;
    let mut deleted_cloud = 0usize;
    let mut errors: Vec<String> = Vec::new();
    if source.is_empty() || source == "local" {
        deleted_local = st.upload_records.clear(&scope).map_err(|e| internal(e))?;
    }
    if source.is_empty() || source == "litepan" {
        let (_, _, pwd) = st.pool.creds();
        if !pwd.trim().is_empty() {
            match st.pool.client_for(&json!({})).await {
                Ok(client) => match client.upload_tasks(0).await {
                    Ok(tasks) => {
                        let arr = tasks
                            .as_array()
                            .cloned()
                            .or_else(|| tasks.get("tasks").and_then(Value::as_array).cloned())
                            .unwrap_or_default();
                        for t in arr {
                            let status = t
                                .get("status")
                                .and_then(Value::as_str)
                                .unwrap_or("")
                                .to_lowercase();
                            let finished = matches!(
                                status.as_str(),
                                "success" | "skipped" | "failed" | "canceled" | "cancelled"
                            );
                            if !finished {
                                continue;
                            }
                            let matches_scope = match scope.as_str() {
                                "success" => matches!(status.as_str(), "success" | "skipped"),
                                "failed" => matches!(status.as_str(), "failed" | "canceled" | "cancelled"),
                                _ => true,
                            };
                            if !matches_scope {
                                continue;
                            }
                            let tid = t.get("task_id").and_then(Value::as_str).unwrap_or("");
                            if tid.is_empty() {
                                continue;
                            }
                            match client.delete_upload_task(tid).await {
                                Ok(_) => deleted_cloud += 1,
                                Err(e) => errors.push(format!("{tid}: {e}")),
                            }
                        }
                    }
                    Err(e) => errors.push(e.to_string()),
                },
                Err(e) => errors.push(e.to_string()),
            }
        }
    }
    Ok(ok(json!({
        "ok": true,
        "deleted": deleted_local + deleted_cloud,
        "deleted_local": deleted_local,
        "deleted_cloud": deleted_cloud,
        "errors": errors,
    })))
}

async fn lp_upload_tasks(
    State(st): State<Arc<AppState>>,
    Query(q): Query<HashMap<String, String>>,
) -> ApiResult {
    let account_id = q
        .get("account_id")
        .and_then(|s| s.trim().parse::<i64>().ok())
        .unwrap_or(0);
    if account_id == LOCAL_ACCOUNT_ID {
        return Ok(ok(json!({"ok": true, "tasks": [], "native_local": true})));
    }
    if account_id < 0 {
        return Err(bad("原生 115 直连暂不支持上传任务查询，请使用 LitePan 网盘账号"));
    }
    let client = st.pool.client_for(&json!({})).await.map_err(|e| bad(e.to_string()))?;
    let tasks = client
        .upload_tasks(account_id)
        .await
        .map_err(|e| bad(e.to_string()))?;
    Ok(ok(json!({"ok": true, "tasks": tasks})))
}

async fn lp_create_file(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let v = parse_body(&body)?;
    let name = json_str(&v, "name");
    if name.is_empty() {
        return Err(bad("缺少 name"));
    }
    let client = st.pool.client_for(&v).await.map_err(|e| bad(e.to_string()))?;
    let path = v.get("path").and_then(Value::as_str).unwrap_or("/");
    let res = client
        .upload_file(json_i64(&v, "account_id", 0), path, &name, Vec::new())
        .await
        .map_err(|e| bad(e.to_string()))?;
    Ok(ok(json!({"ok": true, "result": res, "name": name})))
}

const TEXT_PREVIEW_MAX_BYTES: usize = 2 * 1024 * 1024;
const FILE_PREVIEW_MAX_BYTES: usize = 16 * 1024 * 1024;

async fn read_local_prefix(path: &FsPath, limit: usize) -> Result<Vec<u8>, String> {
    let file = tokio::fs::File::open(path)
        .await
        .map_err(|e| format!("打开文件失败: {e}"))?;
    let mut out = Vec::new();
    let mut limited = file.take((limit + 1) as u64);
    limited
        .read_to_end(&mut out)
        .await
        .map_err(|e| format!("读取文件失败: {e}"))?;
    Ok(out)
}

async fn fetch_remote_prefix(url: &str, ua: &str, limit: usize) -> Result<Vec<u8>, String> {
    let client = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::limited(8))
        .connect_timeout(Duration::from_secs(10))
        .timeout(Duration::from_secs(40))
        .build()
        .map_err(|e| format!("初始化下载客户端失败: {e}"))?;
    let mut req = client
        .get(url)
        .header(header::RANGE, format!("bytes=0-{limit}"))
        .header(header::REFERER, "https://115.com/")
        .header(header::ACCEPT, "*/*");
    if !ua.trim().is_empty() {
        req = req.header(header::USER_AGENT, ua.trim());
    }
    let resp = req.send().await.map_err(|e| format!("下载文件失败: {e}"))?;
    let status = resp.status();
    if !status.is_success() {
        return Err(format!("下载文件失败: HTTP {}", status.as_u16()));
    }
    let mut out = Vec::new();
    let mut stream = resp.bytes_stream();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|e| format!("读取文件失败: {e}"))?;
        if out.len() >= limit + 1 {
            break;
        }
        let take = (limit + 1 - out.len()).min(chunk.len());
        out.extend_from_slice(&chunk[..take]);
        if out.len() >= limit + 1 {
            break;
        }
    }
    Ok(out)
}

fn preview_can_edit(st: &AppState, account_id: i64, native: bool) -> bool {
    if account_id == LOCAL_ACCOUNT_ID {
        return true;
    }
    if native {
        return st.pan115.can_upload();
    }
    account_id != 0
}

/// 解析本地预览/编辑目标路径：先按本地存储根目录相对路径解析（本地目录列表的 id 就是相对路径），
/// 失败后再按 STRM 根目录解析（搜索结果里的本地 STRM 条目只带 STRM 索引路径）。
fn resolve_local_preview_path(st: &AppState, file_id: &str, path: &str) -> Result<PathBuf, String> {
    let mut last_err: Option<String> = None;
    for cand in [file_id, path] {
        let c = cand.trim().trim_matches('/');
        if c.is_empty() {
            continue;
        }
        match local_relative_path(st, c) {
            Ok(p) if p.is_file() => return Ok(p),
            Ok(_) => {
                if last_err.is_none() {
                    last_err = Some("不是文件".to_string());
                }
            }
            Err(e) => {
                if let Some(p) = local_strm_path(st, c) {
                    return Ok(p);
                }
                if last_err.is_none() {
                    last_err = Some(e);
                }
            }
        }
    }
    Err(last_err.unwrap_or_else(|| "文件不存在".to_string()))
}

async fn read_account_prefix(
    st: &Arc<AppState>,
    v: &Value,
    account_id: i64,
    file_id: &str,
    name: &str,
    limit: usize,
) -> Result<Vec<u8>, String> {
    if account_id == LOCAL_ACCOUNT_ID {
        let path = resolve_local_preview_path(st, file_id, &json_str(v, "path"))?;
        let meta = tokio::fs::metadata(&path)
            .await
            .map_err(|e| format!("文件不存在: {e}"))?;
        if !meta.is_file() {
            return Err("不是文件".into());
        }
        return read_local_prefix(&path, limit).await;
    }
    if native_active_for(st, account_id) {
        let ua = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0 Safari/537.36";
        let link = st
            .pan115
            .download_url(file_id, ua)
            .await
            .map_err(|e| e.to_string())?;
        return fetch_remote_prefix(&link.url, ua, limit).await;
    }
    let client = st
        .pool
        .client_for(v)
        .await
        .map_err(|e| e.to_string())?;
    client
        .download_file(account_id, file_id, name, limit + 1)
        .await
        .map_err(|e| e.to_string())
}

async fn lp_read_text(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let v = parse_body(&body)?;
    let account_id = json_i64(&v, "account_id", 0);
    let file_id = json_str(&v, "file_id");
    let name = json_str(&v, "name");
    if file_id.is_empty() {
        return Err(bad("缺少 file_id"));
    }
    let limit = TEXT_PREVIEW_MAX_BYTES;
    let native = native_active_for(&st, account_id);
    let can_edit = preview_can_edit(&st, account_id, native);
    let raw = read_account_prefix(&st, &v, account_id, &file_id, &name, limit)
        .await
        .map_err(bad)?;
    let truncated = raw.len() > limit;
    let bytes = if truncated { &raw[..limit] } else { &raw[..] };
    Ok(ok(json!({
        "ok": true,
        "name": name,
        "size": if truncated { 0 } else { bytes.len() },
        "truncated": truncated,
        "limit": limit,
        "can_edit": can_edit && !truncated,
        "editable": can_edit && !truncated,
        "writable_native": native && can_edit,
        "encoding_hint": if truncated { "binary_or_large" } else { "text" },
        "base64": base64::engine::general_purpose::STANDARD.encode(bytes),
    })))
}

async fn lp_read_file(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let v = parse_body(&body)?;
    let account_id = json_i64(&v, "account_id", 0);
    let file_id = json_str(&v, "file_id");
    let name = json_str(&v, "name");
    if file_id.is_empty() {
        return Err(bad("缺少 file_id"));
    }
    let limit = json_i64(&v, "limit", FILE_PREVIEW_MAX_BYTES as i64)
        .clamp(1024, (FILE_PREVIEW_MAX_BYTES * 3 / 2) as i64) as usize;
    let native = native_active_for(&st, account_id);
    let can_edit = preview_can_edit(&st, account_id, native);
    let raw = read_account_prefix(&st, &v, account_id, &file_id, &name, limit)
        .await
        .map_err(bad)?;
    let truncated = raw.len() > limit;
    let bytes = if truncated { &raw[..limit] } else { &raw[..] };
    Ok(ok(json!({
        "ok": true,
        "name": name,
        "size": bytes.len(),
        "truncated": truncated,
        "limit": limit,
        "can_edit": can_edit && !truncated,
        "editable": can_edit && !truncated,
        "writable_native": native && can_edit,
        "base64": base64::engine::general_purpose::STANDARD.encode(bytes),
    })))
}

/// 统一把字节写回任意存储账号：本地直接原子写盘；原生 115 上传替换；LitePan 网盘账号覆盖上传。
async fn save_account_bytes(
    st: &Arc<AppState>,
    v: &Value,
    bytes: Vec<u8>,
) -> Result<Value, String> {
    let account_id = json_i64(v, "account_id", 0);
    let file_id = json_str(v, "file_id");
    let name = json_str(v, "name");
    let parent_id = json_str(v, "parent_id");
    let dir_path = json_str(v, "path");
    if file_id.is_empty() {
        return Err("缺少 file_id".into());
    }
    if bytes.len() > FILE_PREVIEW_MAX_BYTES {
        return Err("文件超过 16MB，暂不支持在线保存".into());
    }
    if account_id == LOCAL_ACCOUNT_ID {
        let joined = if dir_path.trim().is_empty() || name.trim().is_empty() {
            String::new()
        } else {
            format!("{}/{}", dir_path.trim().trim_matches('/'), name.trim())
        };
        let path = resolve_local_preview_path(st, &file_id, &joined)?;
        let meta = tokio::fs::metadata(&path)
            .await
            .map_err(|e| format!("文件不存在: {e}"))?;
        if !meta.is_file() {
            return Err("不是文件".into());
        }
        let path2 = path.clone();
        let data = bytes.clone();
        tokio::task::spawn_blocking(move || {
            crate::util::atomic_write(&path2, &data, None)
                .map_err(|e| format!("保存失败: {e}"))
        })
        .await
        .map_err(|e| format!("保存任务失败: {e}"))??;
        st.actor_paths.clear_account(LOCAL_ACCOUNT_ID);
        st.dir_cache.clear();
        invalidate_m3u8_cache_for_account(st, LOCAL_ACCOUNT_ID);
        clear_cloud_actor_records_for_account(st, LOCAL_ACCOUNT_ID);
        wake_netcache(st);
        return Ok(json!({
            "ok": true,
            "size": bytes.len(),
            "native_local": true,
        }));
    }
    if native_active_for(st, account_id) {
        let res = st
            .pan115
            .replace_file_content(&file_id, &parent_id, &dir_path, &name, &bytes)
            .await
            .map_err(|e| format!("保存失败: {e}"))?;
        invalidate_actor_caches_for_payload(st, &json!({"account_id": account_id}));
        invalidate_m3u8_cache_for_account(st, account_id);
        clear_cloud_actor_records_for_account(st, account_id);
        wake_netcache(st);
        return Ok(json!({
            "ok": true,
            "size": bytes.len(),
            "native": true,
            "result": res,
        }));
    }
    if name.is_empty() {
        return Err("缺少文件名".into());
    }
    let client = st
        .pool
        .client_for(v)
        .await
        .map_err(|e| e.to_string())?;
    let target_dir = if !parent_id.trim().is_empty() {
        parent_id.trim().to_string()
    } else {
        dir_path
    };
    let res = client
        .upload_file(account_id, &target_dir, &name, bytes.clone())
        .await
        .map_err(|e| format!("保存失败: {e}"))?;
    invalidate_actor_caches_for_payload(st, &json!({"account_id": account_id}));
    st.fileindex
        .invalidate_dir_by_file_id(account_id, target_dir.trim_matches('/'));
    wake_netcache(st);
    Ok(json!({
        "ok": true,
        "size": bytes.len(),
        "result": res,
    }))
}

async fn lp_save_text(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let v = parse_body(&body)?;
    let content = v.get("content").and_then(Value::as_str).unwrap_or("");
    let bytes = content.as_bytes().to_vec();
    if bytes.len() > TEXT_PREVIEW_MAX_BYTES {
        return Err(bad("文本超过 2MB，暂不支持在线保存"));
    }
    let res = save_account_bytes(&st, &v, bytes).await.map_err(bad)?;
    Ok(ok(res))
}

async fn lp_save_file(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let v = parse_body(&body)?;
    let raw = json_str(&v, "base64");
    if raw.is_empty() {
        return Err(bad("缺少 base64 内容"));
    }
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(raw.trim().as_bytes())
        .map_err(|e| bad(format!("内容解码失败: {e}")))?;
    if bytes.len() > FILE_PREVIEW_MAX_BYTES {
        return Err(bad("文件超过 16MB，暂不支持在线保存"));
    }
    let res = save_account_bytes(&st, &v, bytes).await.map_err(bad)?;
    Ok(ok(res))
}

fn string_array(v: &Value, key: &str) -> Vec<String> {
    v.get(key)
        .and_then(Value::as_array)
        .map(|a| {
            a.iter()
                .filter_map(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
                .collect()
        })
        .or_else(|| {
            v.get(key)
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(|s| vec![s.to_string()])
        })
        .unwrap_or_default()
}

async fn lp_play(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let v = parse_body(&body)?;
    let account_id = json_i64(&v, "account_id", 0);
    let file_id = json_str(&v, "file_id");
    let name = json_str(&v, "name");
    if file_id.is_empty() {
        return Err(bad("缺少 file_id"));
    }
    if account_id == LOCAL_ACCOUNT_ID {
        if name.to_lowercase().ends_with(".strm") {
            let path = local_relative_path(&st, &file_id).map_err(bad)?;
            let text = tokio::fs::read_to_string(&path).await.map_err(|e| bad(e.to_string()))?;
            let url = text.lines().map(str::trim).find(|line| !line.is_empty()).unwrap_or("");
            if !url.starts_with("http://") && !url.starts_with("https://") {
                return Ok(ok(json!({"ok": false, "error": "strm 内容不是可播放的直链"})));
            }
            return Ok(ok(json!({"ok": true, "kind": "redirect", "url": url, "name": name})));
        }
        let qs = url::form_urlencoded::Serializer::new(String::new())
            .append_pair("path", file_id.trim_matches('/'))
            .finish();
        return Ok(ok(json!({"ok": true, "kind": "proxy", "url": format!("/api/local/file?{qs}"), "name": name})));
    }
    if native_active_for(&st, account_id) {
        if indexer::is_video(&name) {
            let qs = url::form_urlencoded::Serializer::new(String::new())
                .append_pair("account_id", &account_id.to_string())
                .append_pair("file_id", &file_id)
                .append_pair("file_name", &name)
                .finish();
            return Ok(ok(json!({
                "ok": true, "kind": "proxy",
                "url": format!("/api/play/stream?{qs}"),
                "name": name,
            })));
        }
        return Ok(ok(json!({"ok": false, "error": "原生 115 模式暂不支持直接播放该类型文件"})));
    }
    let client = st.pool.client_for(&v).await.map_err(|e| bad(e.to_string()))?;
    if name.to_lowercase().ends_with(".strm") {
        let raw = client.download_file(account_id, &file_id, &name, 65536).await.map_err(|e| bad(e.to_string()))?;
        let text = String::from_utf8_lossy(&raw);
        let url = text.lines().map(str::trim).find(|l| !l.is_empty()).unwrap_or("");
        if !url.starts_with("http://") && !url.starts_with("https://") {
            return Ok(ok(json!({"ok": false, "error": format!("strm 内容不是可播放的直链:{url}")})));
        }
        return Ok(ok(json!({"ok": true, "kind": "redirect", "url": url, "name": name})));
    }
    if indexer::is_video(&name) {
        let qs = url::form_urlencoded::Serializer::new(String::new())
            .append_pair("account_id", &account_id.to_string())
            .append_pair("file_id", &file_id)
            .append_pair("file_name", &name)
            .append_pair("litepan_url", v.get("litepan_url").and_then(Value::as_str).unwrap_or(""))
            .append_pair("username", v.get("username").and_then(Value::as_str).unwrap_or(""))
            .append_pair("password", v.get("password").and_then(Value::as_str).unwrap_or(""))
            .finish();
        return Ok(ok(json!({"ok": true, "kind": "proxy", "url": format!("/api/play/stream?{qs}"), "name": name})));
    }
    Ok(ok(json!({"ok": false, "error": "不是视频或 strm 文件,无法播放"})))
}

async fn lp_open(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let v = parse_body(&body)?;
    let account_id = json_i64(&v, "account_id", 0);
    let file_id = json_str(&v, "file_id");
    let name = json_str(&v, "name");
    let download = json_bool(&v, "download", false);
    if file_id.is_empty() {
        return Err(bad("缺少 file_id"));
    }
    if account_id == LOCAL_ACCOUNT_ID {
        let mut qs = url::form_urlencoded::Serializer::new(String::new());
        qs.append_pair("path", file_id.trim_matches('/'));
        if download {
            qs.append_pair("download", "1");
        }
        return Ok(ok(json!({"ok": true, "kind": "proxy", "url": format!("/api/local/file?{}", qs.finish()), "name": name})));
    }
    if native_active_for(&st, account_id) {
        let mut qs = url::form_urlencoded::Serializer::new(String::new());
        qs.append_pair("account_id", &account_id.to_string());
        qs.append_pair("file_id", &file_id);
        qs.append_pair("file_name", &name);
        if download {
            qs.append_pair("download", "1");
        }
        return Ok(ok(json!({
            "ok": true, "kind": "proxy",
            "url": format!("/api/play/stream?{}", qs.finish()),
            "name": name,
        })));
    }
    st.pool.client_for(&v).await.map_err(|e| bad(e.to_string()))?;
    let mut qs = url::form_urlencoded::Serializer::new(String::new());
    qs.append_pair("account_id", &account_id.to_string());
    qs.append_pair("file_id", &file_id);
    qs.append_pair("file_name", &name);
    qs.append_pair("litepan_url", v.get("litepan_url").and_then(Value::as_str).unwrap_or(""));
    qs.append_pair("username", v.get("username").and_then(Value::as_str).unwrap_or(""));
    qs.append_pair("password", v.get("password").and_then(Value::as_str).unwrap_or(""));
    if download {
        qs.append_pair("download", "1");
    }
    Ok(ok(json!({"ok": true, "kind": "proxy", "url": format!("/api/play/stream?{}", qs.finish()), "name": name})))
}

async fn play_stream(
    State(st): State<Arc<AppState>>,
    Query(q): Query<HashMap<String, String>>,
    headers: HeaderMap,
    method: Method,
) -> Response {
    let account_id = q.get("account_id").and_then(|s| s.parse::<i64>().ok()).unwrap_or(0);
    let file_id = q.get("file_id").cloned().unwrap_or_default();
    let file_name = q.get("file_name").cloned().unwrap_or_default();
    let download = q
        .get("download")
        .map(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "on" | "yes"))
        .unwrap_or(false);
    let force_proxy = q
        .get("proxy")
        .map(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "on" | "yes"))
        .unwrap_or(false);
    if file_id.is_empty() {
        return ApiError::new(StatusCode::BAD_REQUEST, "缺少 file_id").into_response();
    }
    if native_active_for(&st, account_id) {
        if download {
            return st
                .playback
                .serve_download(account_id, &file_id, &file_name, &headers, method)
                .await;
        }
        if force_proxy {
            return st
                .playback
                .serve_proxy(account_id, &file_id, &file_name, &headers, method)
                .await;
        }
        return st
            .playback
            .serve(account_id, &file_id, &file_name, &headers, method)
            .await;
    }
    let payload = json!({
        "litepan_url": q.get("litepan_url").cloned().unwrap_or_default(),
        "username": q.get("username").cloned().unwrap_or_default(),
        "password": q.get("password").cloned().unwrap_or_default(),
    });
    let client = match st.pool.client_for(&payload).await {
        Ok(c) => c,
        Err(e) => return ApiError::new(StatusCode::BAD_GATEWAY, e.to_string()).into_response(),
    };
    if download {
        return st
            .playback
            .serve_with_client_download(client, account_id, &file_id, &file_name, &headers, method)
            .await;
    }
    if force_proxy {
        return st
            .playback
            .serve_with_client_proxy(client, account_id, &file_id, &file_name, &headers, method)
            .await;
    }
    st.playback
        .serve_with_client(client, account_id, &file_id, &file_name, &headers, method)
        .await
}

// ---------------------------------------------------------------- 115 native

async fn pan115_status(State(st): State<Arc<AppState>>) -> Response {
    ok(st.pan115.status())
}

async fn pan115_profile(State(st): State<Arc<AppState>>) -> Response {
    match tokio::time::timeout(Duration::from_secs(5), st.pan115.profile(false)).await {
        Ok(Ok(profile)) => ok(profile),
        _ => ok(json!({
            "ok": false,
            "nickname": "",
            "vip": "",
            "used_bytes": 0,
            "total_bytes": 0,
        })),
    }
}

async fn pan115_creds_get(State(st): State<Arc<AppState>>) -> Response {
    ok(json!({
        "ok": true,
        "status": st.pan115.status(),
        "storage_driver": effective_storage_driver(&st),
        "playback_mode": st.playback.mode(),
        "strm_base_url": st.strm.base_url(),
    }))
}

async fn pan115_creds_post(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let v = parse_body(&body)?;
    let access = json_str(&v, "access_token");
    let refresh = json_str(&v, "refresh_token");
    let result = st
        .pan115
        .set_tokens(&access, &refresh)
        .map_err(|e| bad(e.to_string()))?;
    let mut patch = Map::new();
    if let Some(driver) = v.get("storage_driver").and_then(Value::as_str) {
        if driver == "115" || driver == "litepan" {
            patch.insert("storage_driver".into(), json!(driver));
        }
    }
    if let Some(mode) = v.get("playback_mode").and_then(Value::as_str) {
        if mode == "redirect" || mode == "proxy" {
            patch.insert("playback_mode".into(), json!(mode));
        }
    }
    if let Some(base) = v.get("strm_base_url").and_then(Value::as_str) {
        patch.insert("strm_base_url".into(), json!(base.trim_end_matches('/')));
    }
    if !patch.is_empty() {
        st.state.set_settings(patch);
    }
    Ok(ok(json!({"ok": true, "status": result})))
}

async fn pan115_clear(State(st): State<Arc<AppState>>) -> Response {
    st.pan115.clear();
    if st.state.get_str("storage_driver", "") == "115" {
        st.state.set_setting("storage_driver", json!("litepan"));
    }
    ok(json!({"ok": true, "status": st.pan115.status()}))
}

async fn pan115_qr_start(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let v = parse_body(&body)?;
    let app = json_str(&v, "app");
    let data = st
        .pan115
        .start_qr_login(&app)
        .await
        .map_err(|e| bad(e.to_string()))?;
    Ok(ok(data))
}

async fn pan115_qr_poll(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let v = parse_body(&body)?;
    let session_id = json_str(&v, "session_id");
    if session_id.is_empty() {
        return Err(bad("缺少 session_id"));
    }
    let data = st
        .pan115
        .poll_qr_login(&session_id)
        .await
        .map_err(|e| bad(e.to_string()))?;
    Ok(ok(data))
}

async fn pan115_cookie_login(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let v = parse_body(&body)?;
    let cookie = json_str(&v, "cookie");
    let app = json_str(&v, "app");
    if cookie.trim().is_empty() {
        return Err(bad("请填写 115 Cookie"));
    }
    let data = st
        .pan115
        .login_cookie(&cookie, &app)
        .await
        .map_err(|e| bad(e.to_string()))?;
    Ok(ok(data))
}

async fn pan115_oauth_start(State(st): State<Arc<AppState>>) -> ApiResult {
    let data = st
        .pan115
        .start_oauth()
        .await
        .map_err(|e| ApiError::new(StatusCode::BAD_GATEWAY, e.to_string()))?;
    Ok(ok(json!({"ok": true, "data": data})))
}

async fn pan115_oauth_status(
    State(st): State<Arc<AppState>>,
    Path(session_id): Path<String>,
) -> ApiResult {
    let data = st
        .pan115
        .poll_oauth(&session_id, false)
        .await
        .map_err(|e| ApiError::new(StatusCode::BAD_GATEWAY, e.to_string()))?;
    Ok(ok(json!({"ok": true, "data": data})))
}

async fn pan115_oauth_confirm(
    State(st): State<Arc<AppState>>,
    Path(session_id): Path<String>,
) -> ApiResult {
    let data = st
        .pan115
        .poll_oauth(&session_id, true)
        .await
        .map_err(|e| ApiError::new(StatusCode::BAD_GATEWAY, e.to_string()))?;
    Ok(ok(json!({"ok": true, "data": data, "status": st.pan115.status()})))
}

async fn pan115_list(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let v = parse_body(&body)?;
    let path = json_str(&v, "path");
    if !path.trim().is_empty() {
        let resolved = st
            .pan115
            .resolve_dir(&path, false)
            .await
            .map_err(|e| bad(e.to_string()))?;
        let parent_id = resolved.get("parent_id").cloned().unwrap_or(json!("0"));
        let items = resolved.get("items").cloned().unwrap_or(json!([]));
        let pid = parent_id.as_str().unwrap_or("").to_string();
        if let Some(rows) = items.as_array() {
            let (_, removed) = st.fileindex.replace_dir_with_removed(0, path.trim_matches('/'), &pid, rows);
            if !removed.is_empty() {
                cache_watch_paths_deleted(&st, "cloud_sync", NATIVE_CACHE_ACCOUNT, &removed, &[], "115 目录列表发现已删除项");
            }
        }
        return Ok(ok(json!({
            "ok": true, "path": path.trim_matches('/'), "parent_id": parent_id,
            "items": items, "account_id": 0,
        })));
    }
    let parent_id = v
        .get("parent_id")
        .or_else(|| v.get("cid"))
        .and_then(Value::as_str)
        .unwrap_or("0");
    let items = st
        .pan115
        .list_files(parent_id)
        .await
        .map_err(|e| bad(e.to_string()))?;
    let base = if parent_id.is_empty() || parent_id == "0" {
        String::new()
    } else {
        st.fileindex.path_for_file_id(0, parent_id).unwrap_or_default()
    };
    let (_, removed) = st.fileindex.replace_dir_with_removed(0, &base, parent_id, &items);
    if !removed.is_empty() {
        cache_watch_paths_deleted(&st, "cloud_sync", NATIVE_CACHE_ACCOUNT, &removed, &[], "115 目录列表发现已删除项");
    }
    Ok(ok(json!({"ok": true, "parent_id": parent_id, "items": items, "account_id": 0})))
}

async fn pan115_resolve(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let v = parse_body(&body)?;
    let path = json_str(&v, "path");
    if path.trim().is_empty() {
        return Err(bad("缺少 path"));
    }
    let resolved = st
        .pan115
        .resolve_dir(&path, json_bool(&v, "create", false))
        .await
        .map_err(|e| bad(e.to_string()))?;
    Ok(ok(json!({"ok": true, "result": resolved})))
}

async fn pan115_offline(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let v = parse_body(&body)?;
    let urls = if let Some(arr) = v.get("urls").and_then(Value::as_array) {
        arr.iter().filter_map(Value::as_str).map(|s| s.trim().to_string()).filter(|s| !s.is_empty()).collect::<Vec<_>>()
    } else {
        json_str(&v, "url").split('\n').filter(|s| !s.trim().is_empty()).map(|s| s.trim().to_string()).collect()
    };
    if urls.is_empty() {
        return Err(bad("离线链接不能为空"));
    }
    let parent = v.get("parent_id").and_then(Value::as_str).unwrap_or("0");
    let result = st
        .pan115
        .offline_add(&urls, parent)
        .await
        .map_err(|e| bad(e.to_string()))?;
    let target_path = {
        let p = json_str(&v, "target_display_path");
        if p.is_empty() { json_str(&v, "target_path") } else { p }
    };
    let target_path = target_path.trim_matches('/').to_string();
    let file_name = json_str(&v, "file_name");
    let organize = v.get("organize").map(|x| bool_from(Some(x), false)).unwrap_or(false);
    let opts = v.get("organize_opts").cloned().unwrap_or_else(|| json!({}));
    let opts_json = if opts.as_object().map(|m| !m.is_empty()).unwrap_or(false) {
        serde_json::to_string(&opts).unwrap_or_default()
    } else {
        String::new()
    };
    let job_id = format!("pan115-{}", uuid::Uuid::new_v4().simple());
    let mut registered = Vec::new();
    for url in &urls {
        let name = if urls.len() == 1 && !file_name.is_empty() {
            file_name.clone()
        } else {
            name_from_url(url)
        };
        let id = st
            .pending
            .add(0, &target_path, &name, 0, url, &job_id, organize, &opts_json)
            .map_err(|e| bad(e.to_string()))?;
        registered.push(json!({"id": id, "file_name": name, "path": target_path}));
    }
    Ok(ok(json!({"ok": true, "result": result, "registered": registered})))
}

async fn pan115_offline_tasks(State(st): State<Arc<AppState>>) -> ApiResult {
    let result = st
        .pan115
        .offline_tasks()
        .await
        .map_err(|e| bad(e.to_string()))?;
    Ok(ok(json!({"ok": true, "result": result})))
}

async fn recycle_items(
    State(st): State<Arc<AppState>>,
    Query(q): Query<HashMap<String, String>>,
) -> ApiResult {
    let account_id = q
        .get("account_id")
        .and_then(|s| s.parse::<i64>().ok())
        .unwrap_or(0);
    if account_id > 0 || !st.pan115.is_connected() {
        return Ok(ok(json!({
            "ok": true,
            "supported": false,
            "items": [],
        "error": "当前网盘驱动尚未提供回收站接口；115 网页 Cookie 支持回收站。"
        })));
    }
    let limit = q
        .get("limit")
        .and_then(|s| s.parse::<usize>().ok())
        .unwrap_or(100);
    let offset = q
        .get("offset")
        .and_then(|s| s.parse::<usize>().ok())
        .unwrap_or(0);
    let data = st
        .pan115
        .recycle_items(limit, offset)
        .await
        .map_err(|e| bad(e.to_string()))?;
    Ok(ok(json!({
        "ok": true,
        "supported": true,
        "account_id": NATIVE_ACCOUNT_ID,
        "account": "115 网页 Cookie",
        "items": data.get("items").cloned().unwrap_or(json!([])),
        "count": data.get("count").cloned().unwrap_or(json!(0)),
        "offset": data.get("offset").cloned().unwrap_or(json!(0)),
    })))
}

async fn recycle_delete(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let v = parse_body(&body)?;
    let account_id = json_i64(&v, "account_id", 0);
    if account_id > 0 || !st.pan115.is_connected() {
        return Ok(ok_status(
            StatusCode::BAD_REQUEST,
            json!({"ok": false, "error": "当前网盘驱动尚未提供回收站删除接口"}),
        ));
    }
    let tids: Vec<String> = v
        .get("tids")
        .or_else(|| v.get("ids"))
        .and_then(Value::as_array)
        .map(|a| {
            a.iter()
                .filter_map(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
                .collect()
        })
        .unwrap_or_default();
    if tids.is_empty() {
        return Err(bad("缺少要删除的回收站记录"));
    }
    st.pan115
        .recycle_delete(&tids)
        .await
        .map_err(|e| bad(e.to_string()))?;
    let count = tids.len();
    Ok(ok(json!({"ok": true, "deleted": tids, "count": count})))
}

async fn pan115_rename(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let v = parse_body(&body)?;
    let file_id = json_str(&v, "file_id");
    let new_name = json_str(&v, "new_name");
    st.pan115
        .rename(&file_id, &new_name)
        .await
        .map_err(|e| bad(e.to_string()))?;
    invalidate_actor_caches(&st, NATIVE_CACHE_ACCOUNT);
    st.fileindex.rename_file_id(0, &file_id, &new_name);
    Ok(ok(json!({"ok": true})))
}

async fn pan115_move(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let v = parse_body(&body)?;
    let ids = string_array(&v, "file_ids");
    let moved_paths: HashSet<String> = st
        .fileindex
        .paths_by_file_ids(0, &ids)
        .into_iter()
        .collect();
    let target_pid = v.get("target_parent_id").and_then(Value::as_str).unwrap_or("0").to_string();
    st.pan115
        .move_files(&ids, v.get("target_parent_id").and_then(Value::as_str).unwrap_or("0"))
        .await
        .map_err(|e| bad(e.to_string()))?;
    invalidate_actor_caches(&st, NATIVE_CACHE_ACCOUNT);
    st.fileindex.remove_paths(0, &moved_paths);
    st.fileindex.invalidate_dir_by_file_id(0, &target_pid);
    wake_netcache(&st);
    Ok(ok(json!({"ok": true, "moved": ids.len()})))
}

async fn pan115_copy(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let v = parse_body(&body)?;
    let ids = string_array(&v, "file_ids");
    let target_pid = v.get("target_parent_id").and_then(Value::as_str).unwrap_or("0").to_string();
    st.pan115
        .copy_files(&ids, v.get("target_parent_id").and_then(Value::as_str).unwrap_or("0"))
        .await
        .map_err(|e| bad(e.to_string()))?;
    invalidate_actor_caches(&st, NATIVE_CACHE_ACCOUNT);
    st.fileindex.invalidate_dir_by_file_id(0, &target_pid);
    wake_netcache(&st);
    Ok(ok(json!({"ok": true, "copied": ids.len()})))
}

async fn pan115_delete(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let v = parse_body(&body)?;
    let ids = string_array(&v, "file_ids");
    if ids.is_empty() {
        return Err(bad("缺少 file_ids"));
    }
    let removed_paths: HashSet<String> = st
        .fileindex
        .paths_by_file_ids(0, &ids)
        .into_iter()
        .collect();
    st.pan115
        .delete_files(&ids)
        .await
        .map_err(|e| bad(e.to_string()))?;
    if !removed_paths.is_empty() {
        st.fileindex.remove_paths(0, &removed_paths);
        for path in &removed_paths {
            if let Some((parent, _)) = path.rsplit_once('/') {
                st.fileindex.invalidate_dir(0, parent);
            }
        }
    }
    st.fileindex.remove_file_ids(0, &ids);
    let path_list: Vec<String> = removed_paths.iter().cloned().collect();
    cache_watch_paths_deleted(&st, "backend", NATIVE_CACHE_ACCOUNT, &path_list, &ids, "后端删除 115 网盘文件/目录");
    invalidate_actor_caches(&st, NATIVE_CACHE_ACCOUNT);
    wake_netcache(&st);
    Ok(ok(json!({"ok": true, "deleted": ids.len()})))
}

async fn pan115_create_folder(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let v = parse_body(&body)?;
    let result = st
        .pan115
        .create_folder(
            v.get("parent_id").and_then(Value::as_str).unwrap_or("0"),
            &json_str(&v, "name"),
        )
        .await
        .map_err(|e| bad(e.to_string()))?;
    invalidate_actor_caches(&st, NATIVE_CACHE_ACCOUNT);
    let parent_cache_path = v
        .get("parent_id")
        .and_then(Value::as_str)
        .filter(|p| !p.is_empty() && *p != "0")
        .and_then(|p| st.fileindex.path_for_file_id(0, p))
        .unwrap_or_default();
    st.fileindex.invalidate_dir(0, &parent_cache_path);
    wake_netcache(&st);
    Ok(ok(json!({"ok": true, "result": result})))
}

async fn pan115_download(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let v = parse_body(&body)?;
    let link = st
        .pan115
        .download_url(&json_str(&v, "file_id"), v.get("ua").and_then(Value::as_str).unwrap_or(""))
        .await
        .map_err(|e| bad(e.to_string()))?;
    Ok(ok(json!({"ok": true, "url": link.url, "size": link.size, "name": link.name, "expires_at": link.expires_at})))
}

// ---------------------------------------------------------------- STRM native

async fn strm_tasks_list(State(st): State<Arc<AppState>>) -> Response {
    let token_set = !st.strm.token().is_empty();
    ok(json!({
        "ok": true,
        "tasks": st.strm.list(),
        "base_url": st.strm.base_url(),
        "token_set": token_set,
    }))
}

async fn strm_tasks_save(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let v = parse_body(&body)?;
    let inputs = if let Some(arr) = v.get("tasks").and_then(Value::as_array) {
        arr.clone()
    } else {
        vec![v]
    };
    let mut saved = Vec::new();
    for input in inputs {
        let task = st.strm.upsert(input).map_err(bad)?;
        saved.push(task);
    }
    Ok(ok(json!({"ok": true, "tasks": saved})))
}

async fn strm_task_delete(State(st): State<Arc<AppState>>, Path(id): Path<i64>) -> Response {
    let deleted = st.strm.delete(id);
    ok(json!({"ok": true, "deleted": deleted, "id": id}))
}

async fn strm_task_toggle(State(st): State<Arc<AppState>>, Path(id): Path<i64>) -> ApiResult {
    let task = st.strm.toggle(id).ok_or_else(|| bad("STRM 任务不存在"))?;
    Ok(ok(json!({"ok": true, "id": id, "enabled": task.enabled})))
}

async fn strm_task_run(State(st): State<Arc<AppState>>, Path(id): Path<i64>) -> ApiResult {
    if !st.strm.mark_queued(id).map_err(bad)? {
        return Err(bad("STRM 任务正在运行"));
    }
    let svc = st.strm.clone();
    let search = st.search.clone();
    let state = st.state.clone();
    let root = st.cfg.strm_root.clone();
    tokio::spawn(async move {
        match svc.run_task(id).await {
            Ok(_) => {
                let _ = indexer::run_strm_sync(&root, &search, &state, false).await;
            }
            Err(e) => {
                if let Some(task) = svc.get(id) {
                    tracing::warn!("STRM 任务 {id} 执行失败(account_id={}): {}", task.account_id, e);
                } else {
                    tracing::warn!("STRM 任务 {id} 执行失败: {e}");
                }
            }
        }
    });
    Ok(ok_status(
        StatusCode::ACCEPTED,
        json!({"ok": true, "started": true, "id": id}),
    ))
}

async fn strm_generate_now(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let v = parse_body(&body)?;
    let task = st.strm.upsert(v).map_err(bad)?;
    let report = st
        .strm
        .run_task(task.id)
        .await
        .map_err(|e| ApiError::new(StatusCode::BAD_GATEWAY, e))?;
    let index = indexer::run_strm_sync(&st.cfg.strm_root, &st.search, &st.state, false).await;
    Ok(ok(json!({"ok": true, "task": task, "report": report, "index": index})))
}

async fn strm_status(State(st): State<Arc<AppState>>) -> Response {
    let token_set = !st.strm.token().is_empty();
    ok(json!({
        "ok": true,
        "tasks": st.strm.list(),
        "base_url": st.strm.base_url(),
        "token_set": token_set,
        "playback_mode": st.playback.mode(),
        "pan115_connected": st.pan115.is_connected(),
    }))
}

async fn strm_keys_list(State(st): State<Arc<AppState>>) -> Response {
    ok(st.strm.keys_snapshot())
}

async fn strm_keys_create(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let v = parse_body(&body)?;
    let result = st.strm.create_key(v).map_err(bad)?;
    Ok(ok(result))
}

async fn strm_key_toggle(
    State(st): State<Arc<AppState>>,
    Path(id): Path<i64>,
) -> ApiResult {
    let result = st.strm.toggle_key(id).map_err(bad)?;
    Ok(ok(result))
}

async fn strm_key_rotate(
    State(st): State<Arc<AppState>>,
    Path(id): Path<i64>,
) -> ApiResult {
    let result = st.strm.rotate_key(id).map_err(bad)?;
    Ok(ok(result))
}

async fn strm_key_delete(
    State(st): State<Arc<AppState>>,
    Path(id): Path<i64>,
) -> ApiResult {
    let result = st.strm.delete_key(id).map_err(bad)?;
    Ok(ok(result))
}

async fn strm_system_key_rotate(State(st): State<Arc<AppState>>) -> Response {
    ok(st.strm.rotate_system_key())
}

async fn strm_system_key_replace(State(st): State<Arc<AppState>>) -> ApiResult {
    let old = st.strm.token();
    let result = st.strm.rotate_system_key();
    let new = str::trim(&result["key"].as_str().unwrap_or_default().to_string()).to_string();
    let root = FsPath::new(&st.cfg.strm_root).to_path_buf();
    let base_url = st.strm.base_url();
    let replaced = replace_strm_key_in_tree(&root, &new, &base_url, &st.strm);
    Ok(ok(json!({
        "ok": true,
        "key": new,
        "old_key": old,
        "base_url": base_url,
        "replaced_files": replaced,
        "root": root.to_string_lossy(),
    })))
}

async fn strm_base_replace(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let v = parse_body(&body)?;
    let base_url = json_str(&v, "base_url")
        .trim_end_matches('/')
        .to_string();
    if base_url.is_empty() || (!base_url.starts_with("http://") && !base_url.starts_with("https://")) {
        return Err(bad("base_url 必须是完整的 http/https 地址"));
    }
    st.state.set_setting("strm_base_url", json!(base_url.clone()));
    let root = FsPath::new(&st.cfg.strm_root).to_path_buf();
    let replaced = replace_strm_base_in_tree(&root, &base_url, &st.strm);
    Ok(ok(json!({
        "ok": true,
        "base_url": base_url,
        "replaced_files": replaced,
        "root": root.to_string_lossy(),
    })))
}

async fn strm_read(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let v = parse_body(&body)?;
    let path = json_str(&v, "path");
    let file = local_strm_path(&st, &path)
        .ok_or_else(|| bad("STRM 文件不存在或路径无效"))?;
    let text = tokio::fs::read_to_string(&file)
        .await
        .map_err(|e| bad(e.to_string()))?;
    let url = text
        .lines()
        .map(str::trim)
        .find(|line| !line.is_empty())
        .unwrap_or("");
    if !url.starts_with("http://") && !url.starts_with("https://") {
        return Err(bad("STRM 内容不是可播放的直链"));
    }
    Ok(ok(json!({
        "ok": true, "url": url,
        "name": file.file_name().and_then(|v| v.to_str()).unwrap_or("video"),
    })))
}

/// 从全局搜索命中的 STRM 文件解析出源文件所在存储账号与目录，供「进入目录」复用存储池。
async fn strm_locate(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let v = parse_body(&body)?;
    let path = json_str(&v, "path");
    let file = local_strm_path(&st, &path).ok_or_else(|| bad("STRM 文件不存在或路径无效"))?;
    let text = tokio::fs::read_to_string(&file)
        .await
        .map_err(|e| bad(e.to_string()))?;
    let line = text
        .lines()
        .map(str::trim)
        .find(|l| !l.is_empty())
        .unwrap_or("");
    let marker = "/api/strm/play/";
    let Some(pos) = line.find(marker) else {
        return Err(bad("该 STRM 文件不是 Ark-push 生成的播放地址，无法定位源目录"));
    };
    let rest = &line[pos + marker.len()..];
    let rest = rest.split(['?', '#']).next().unwrap_or(rest);
    let mut segs = rest.split('/').filter(|s| !s.is_empty());
    let acc_raw = segs.next().unwrap_or("");
    let key_raw = segs.next().unwrap_or("");
    let account_id: i64 = acc_raw
        .parse()
        .map_err(|_| bad("STRM 播放地址缺少账号信息"))?;
    if key_raw.is_empty() {
        return Err(bad("STRM 播放地址缺少文件标识"));
    }
    let file_id = crate::playback::decode_file_key(key_raw);
    if file_id.is_empty() {
        return Err(bad("无法解析 STRM 源文件标识"));
    }
    if account_id == LOCAL_ACCOUNT_ID {
        let norm = file_id.replace('\\', "/").trim_matches('/').to_string();
        let (parent, name) = match norm.rsplit_once('/') {
            Some((p, n)) => (p.to_string(), n.to_string()),
            None => (String::new(), norm.clone()),
        };
        return Ok(ok(json!({
            "ok": true, "account_id": LOCAL_ACCOUNT_ID,
            "path": parent, "name": name, "file_id": norm, "source": "local",
        })));
    }
    let mut src_path = String::new();
    let mut tried: Vec<i64> = Vec::new();
    let candidates: Vec<i64> = if account_id == 0 || account_id == NATIVE_ACCOUNT_ID {
        vec![0, NATIVE_ACCOUNT_ID]
    } else {
        vec![account_id]
    };
    for cid in candidates {
        if tried.contains(&cid) {
            continue;
        }
        tried.push(cid);
        if let Some(p) = st.fileindex.path_for_file_id(cid, &file_id) {
            if !p.trim().is_empty() {
                src_path = p;
                break;
            }
        }
    }
    if src_path.is_empty() {
        return Err(bad(
            "未在存储池目录缓存中找到源文件所在目录，请先打开对应目录或刷新索引后重试",
        ));
    }
    let norm = src_path
        .replace('\\', "/")
        .trim_matches('/')
        .to_string();
    let (parent, name) = match norm.rsplit_once('/') {
        Some((p, n)) => (p.to_string(), n.to_string()),
        None => (String::new(), norm.clone()),
    };
    let out_account = if account_id == NATIVE_ACCOUNT_ID || (account_id == 0 && st.pan115.is_connected()) {
        NATIVE_ACCOUNT_ID
    } else {
        account_id
    };
    Ok(ok(json!({
        "ok": true, "account_id": out_account,
        "path": parent, "name": name, "file_id": file_id,
        "source_path": norm, "source": "cloud",
    })))
}

async fn strm_play(
    State(st): State<Arc<AppState>>,
    Path((account_id, file_key)): Path<(i64, String)>,
    Query(q): Query<HashMap<String, String>>,
    headers: HeaderMap,
    method: Method,
) -> Response {
    let header_key = headers
        .get("x-api-key")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|v| !v.is_empty())
        .map(str::to_string)
        .or_else(|| {
            headers
                .get(header::AUTHORIZATION)
                .and_then(|v| v.to_str().ok())
                .and_then(|v| v.trim().strip_prefix("Bearer "))
                .map(str::trim)
                .filter(|v| !v.is_empty())
                .map(str::to_string)
        });
    let got = q
        .get("t")
        .or_else(|| q.get("token"))
        .or_else(|| q.get("key"))
        .cloned()
        .or(header_key)
        .unwrap_or_default();
    if !st.strm.validate_key(&got) {
        return ApiError::new(StatusCode::FORBIDDEN, "STRM 播放令牌无效").into_response();
    }
    let file_name = q.get("n").or_else(|| q.get("name")).cloned().unwrap_or_default();
    if !st.strm.validate_play_signature_from_encoded(
        account_id,
        &file_key,
        &file_name,
        &got,
        q.get("sig").map(String::as_str),
    ) {
        return ApiError::new(StatusCode::FORBIDDEN, "STRM 路径签名无效").into_response();
    }
    let file_id = crate::playback::decode_file_key(&file_key);
    if account_id == LOCAL_ACCOUNT_ID {
        let q = Query(HashMap::from([("path".to_string(), file_id)]));
        return local_file(State(st), q, headers).await;
    }
    if file_id.is_empty() {
        return ApiError::new(StatusCode::BAD_REQUEST, "缺少 file_id").into_response();
    }
    let force_proxy = q
        .get("proxy")
        .map(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "on" | "yes"))
        .unwrap_or(false);
    if force_proxy {
        return st
            .playback
            .serve_proxy(account_id, &file_id, &file_name, &headers, method)
            .await;
    }
    st.playback
        .serve(account_id, &file_id, &file_name, &headers, method)
        .await
}

fn header_first(headers: &HeaderMap, key: &str) -> String {
    headers
        .get(key)
        .and_then(|value| value.to_str().ok())
        .map(|value| value.split(',').next().unwrap_or("").trim().to_string())
        .unwrap_or_default()
}

fn proxy_public_base(headers: &HeaderMap, port: &str) -> String {
    let port = port.trim();
    if port.is_empty() {
        return String::new();
    }
    let scheme = {
        let value = header_first(headers, "x-forwarded-proto");
        if value.is_empty() { "http".to_string() } else { value }
    };
    let host = {
        let value = header_first(headers, "x-forwarded-host");
        if value.is_empty() {
            header_first(headers, "host")
        } else {
            value
        }
    };
    if host.trim().is_empty() {
        return format!("{scheme}://127.0.0.1:{port}");
    }
    let hostname = if host.starts_with('[') {
        host.split(']')
            .next()
            .map(|value| format!("{value}]"))
            .unwrap_or_else(|| host.clone())
    } else {
        host.split(':').next().unwrap_or(&host).to_string()
    };
    format!("{scheme}://{hostname}:{port}")
}

/// 主端口路径反代的对外基址：优先使用反代透传的 Host/Proto。
fn main_port_base(headers: &HeaderMap, main_port: u16) -> String {
    let scheme = {
        let value = header_first(headers, "x-forwarded-proto");
        if value.is_empty() { "http".to_string() } else { value }
    };
    let forwarded_host = header_first(headers, "x-forwarded-host");
    if !forwarded_host.trim().is_empty() {
        return format!("{scheme}://{forwarded_host}");
    }
    let host = header_first(headers, "host");
    if host.trim().is_empty() {
        return format!("{scheme}://127.0.0.1:{main_port}");
    }
    // 访问主界面时 Host 里带的端口就是用户实际映射/访问主服务的端口，优先保留，
    // 这样 `ports: 7701:5866` 这类映射也能得到正确的主端口路径入口。
    let host_has_port = if host.starts_with('[') {
        host.contains("]:")
    } else {
        host.contains(':')
    };
    if host_has_port {
        return format!("{scheme}://{host}");
    }
    let hostname = if host.starts_with('[') {
        host.split(']')
            .next()
            .map(|value| format!("{value}]"))
            .unwrap_or_else(|| host.clone())
    } else {
        host.split(':').next().unwrap_or(&host).to_string()
    };
    format!("{scheme}://{hostname}:{main_port}")
}

fn emby_state_json(st: &AppState, headers: &HeaderMap) -> Value {
    let (enabled, items) = st.media_proxy.emby_snapshot();
    let list: Vec<Value> = items
        .iter()
        .map(|cfg| {
            let (running, last_error) = st.media_proxy.emby_runtime(cfg);
            json!({
                "id": cfg.id.clone(),
                "name": cfg.name.clone(),
                "emby_url": cfg.emby_url.clone(),
                "auth_mode": cfg.auth_mode.clone(),
                "username": cfg.username.clone(),
                "api_key_set": !cfg.api_key.is_empty(),
                "password_set": !cfg.password.is_empty(),
                "proxy_port": cfg.proxy_port.clone(),
                "direct_strm_clients": cfg.direct_strm_clients.clone(),
                "running": running,
                "last_error": last_error,
                "proxy_url": proxy_public_base(headers, &cfg.proxy_port),
                "path_proxy_url": format!("{}/emby-proxy", main_port_base(headers, st.cfg.http_port)),
            })
        })
        .collect();
    json!({"enabled": enabled, "items": list})
}

fn fnos_state_json(st: &AppState, headers: &HeaderMap) -> Value {
    let (enabled, cfg) = st.media_proxy.fnos_snapshot();
    let (running, last_error) = st.media_proxy.fnos_runtime(&cfg);
    json!({
        "enabled": enabled,
        "name": cfg.name.clone(),
        "fnos_url": cfg.fnos_url.clone(),
        "api_key_set": !cfg.api_key.is_empty(),
        "proxy_port": cfg.proxy_port.clone(),
        "direct_strm_clients": cfg.direct_strm_clients.clone(),
        "strm_path_maps": cfg.strm_path_maps.clone(),
        "running": running,
        "last_error": last_error,
        "proxy_url": proxy_public_base(headers, &cfg.proxy_port),
        "path_proxy_url": format!("{}/fnos-proxy", main_port_base(headers, st.cfg.http_port)),
    })
}

fn value_string(value: Option<&Value>) -> String {
    match value {
        Some(Value::String(text)) => text.trim().to_string(),
        Some(Value::Number(number)) => number.to_string(),
        _ => String::new(),
    }
}

fn normalize_proxy_url(raw: &str, label: &str) -> Result<String, ApiError> {
    let value = raw.trim().trim_end_matches('/').to_string();
    if value.is_empty() {
        return Ok(value);
    }
    if !value.starts_with("http://") && !value.starts_with("https://") {
        return Err(bad(format!("{label}地址必须以 http:// 或 https:// 开头")));
    }
    Ok(value)
}

fn normalize_proxy_port(raw: &str, label: &str, required: bool) -> Result<String, ApiError> {
    let value = raw.trim();
    if value.is_empty() {
        if required {
            return Err(bad(format!("请填写{label}反代端口")));
        }
        return Ok(String::new());
    }
    let port: u16 = value
        .parse()
        .map_err(|_| bad(format!("{label}反代端口必须是 1-65535 的数字")))?;
    if port == 0 {
        return Err(bad(format!("{label}反代端口必须是 1-65535 的数字")));
    }
    Ok(port.to_string())
}

async fn media_proxy_status(State(st): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    let emby = emby_state_json(&st, &headers);
    let fnos = fnos_state_json(&st, &headers);
    let emby_enabled = emby.get("enabled").and_then(Value::as_bool).unwrap_or(false);
    let fnos_enabled = fnos.get("enabled").and_then(Value::as_bool).unwrap_or(false);
    let emby_items = emby
        .get("items")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let emby_running = emby_items
        .iter()
        .filter(|item| item.get("running").and_then(Value::as_bool).unwrap_or(false))
        .count();
    ok(json!({
        "ok": true,
        "emby": {
            "enabled": emby_enabled,
            "port": emby_items
                .first()
                .and_then(|item| item.get("proxy_port"))
                .and_then(Value::as_str)
                .unwrap_or(""),
            "url": emby_items
                .first()
                .and_then(|item| item.get("emby_url"))
                .and_then(Value::as_str)
                .unwrap_or(""),
            "count": emby_items.len(),
            "running": emby_running,
            "items": emby_items,
        },
        "fnos": {
            "enabled": fnos_enabled,
            "port": fnos.get("proxy_port").cloned().unwrap_or(json!("")),
            "url": fnos.get("fnos_url").cloned().unwrap_or(json!("")),
            "running": fnos.get("running").cloned().unwrap_or(json!(false)),
            "item": fnos,
        },
    }))
}

async fn media_proxy_configs(State(st): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    ok(json!({
        "ok": true,
        "emby": emby_state_json(&st, &headers),
        "fnos": fnos_state_json(&st, &headers),
    }))
}

async fn media_proxy_emby_save(
    State(st): State<Arc<AppState>>,
    headers: HeaderMap,
    body: Bytes,
) -> ApiResult {
    let body = parse_body(&body)?;
    let enabled = bool_from(body.get("enabled"), false);
    let inputs = body
        .get("items")
        .and_then(Value::as_array)
        .cloned()
        .ok_or_else(|| bad("items 需为数组"))?;
    let (_, existing) = st.media_proxy.emby_snapshot();
    let existing_by_id: HashMap<String, EmbyProxyConfig> = existing
        .into_iter()
        .map(|cfg| (cfg.id.clone(), cfg))
        .collect();
    let (fnos_enabled, fnos_cfg) = st.media_proxy.fnos_snapshot();
    let fnos_port = if fnos_enabled {
        fnos_cfg.proxy_port.trim().to_string()
    } else {
        String::new()
    };
    let mut configs: Vec<EmbyProxyConfig> = Vec::new();
    let mut seen_ids: HashSet<String> = HashSet::new();
    let mut seen_names: HashSet<String> = HashSet::new();
    let mut seen_ports: HashSet<String> = HashSet::new();
    for (index, raw) in inputs.iter().enumerate() {
        let Some(obj) = raw.as_object() else {
            return Err(bad(format!("第 {} 个配置格式错误", index + 1)));
        };
        let name = obj
            .get("name")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_string();
        if name.is_empty() {
            return Err(bad("请填写 Emby/Jellyfin 配置名称"));
        }
        if name.chars().count() > 40 {
            return Err(bad("Emby/Jellyfin 配置名称不能超过 40 个字符"));
        }
        let name_key = name.to_lowercase();
        if !seen_names.insert(name_key) {
            return Err(bad("Emby/Jellyfin 配置名称不能重复"));
        }
        let raw_url = obj
            .get("emby_url")
            .or_else(|| obj.get("url"))
            .and_then(Value::as_str)
            .unwrap_or("");
        let emby_url = normalize_proxy_url(raw_url, "Emby/Jellyfin ")?;
        if emby_url.is_empty() {
            return Err(bad("请填写 Emby/Jellyfin 地址"));
        }
        let port = normalize_proxy_port(
            &value_string(obj.get("proxy_port").or_else(|| obj.get("port"))),
            "Emby/Jellyfin ",
            enabled,
        )?;
        if !port.is_empty() {
            if !seen_ports.insert(port.clone()) {
                return Err(bad("多个 Emby/Jellyfin 反代不能使用同一个端口"));
            }
            if !fnos_port.is_empty() && fnos_port == port {
                return Err(bad("反代端口与飞牛影视反代端口冲突"));
            }
        }
        let mut id = obj
            .get("id")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_string();
        if !id.is_empty() && !seen_ids.insert(id.clone()) {
            return Err(bad("Emby/Jellyfin 配置重复"));
        }
        if id.is_empty() {
            id = uuid::Uuid::new_v4().to_string();
            seen_ids.insert(id.clone());
        }
        let mut api_key = obj
            .get("api_key")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_string();
        if api_key.is_empty() {
            if let Some(old) = existing_by_id.get(&id) {
                api_key = old.api_key.clone();
            }
        }
        let mut auth_mode = obj
            .get("auth_mode")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_ascii_lowercase();
        if auth_mode != "user" {
            auth_mode = "key".to_string();
        }
        let mut username = obj
            .get("username")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_string();
        let mut password = obj
            .get("password")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        if let Some(old) = existing_by_id.get(&id) {
            if username.is_empty() {
                username = old.username.clone();
            }
            if password.is_empty() {
                password = old.password.clone();
            }
        }
        if auth_mode == "user" {
            if username.is_empty() || password.is_empty() {
                return Err(bad("请填写 Emby/Jellyfin 用户名和密码"));
            }
        } else if api_key.is_empty() {
            return Err(bad("请填写 Emby/Jellyfin API Key"));
        }
        let direct_strm_clients = obj
            .get("direct_strm_clients")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_string();
        configs.push(EmbyProxyConfig {
            id,
            name,
            emby_url,
            api_key,
            auth_mode,
            username,
            password,
            proxy_port: port,
            direct_strm_clients,
        });
    }
    let save_enabled = enabled && !configs.is_empty();
    let raw_configs = serde_json::to_value(&configs).map_err(|e| bad(e.to_string()))?;
    let mut patch = Map::new();
    patch.insert("emby_proxy_configs".into(), raw_configs);
    patch.insert("emby_proxy_enabled".into(), json!(save_enabled));
    if let Some(first) = configs.first() {
        patch.insert("emby_url".into(), json!(first.emby_url));
        patch.insert("emby_proxy_port".into(), json!(first.proxy_port));
        patch.insert("emby_api_key".into(), json!(first.api_key));
        patch.insert(
            "emby_direct_strm_clients".into(),
            json!(first.direct_strm_clients),
        );
    } else {
        for key in [
            "emby_url",
            "emby_proxy_port",
            "emby_api_key",
            "emby_direct_strm_clients",
        ] {
            patch.insert(key.into(), json!(""));
        }
    }
    st.state.set_settings(patch);
    st.media_proxy.clone().reload().await;
    Ok(ok(json!({
        "ok": true,
        "emby": emby_state_json(&st, &headers),
    })))
}

async fn media_proxy_fnos_save(
    State(st): State<Arc<AppState>>,
    headers: HeaderMap,
    body: Bytes,
) -> ApiResult {
    let body = parse_body(&body)?;
    let enabled = bool_from(body.get("enabled"), false);
    let (_, existing) = st.media_proxy.fnos_snapshot();
    let name = body
        .get("name")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .unwrap_or("飞牛影视")
        .to_string();
    let raw_url = body
        .get("fnos_url")
        .and_then(Value::as_str)
        .unwrap_or("");
    let fnos_url = normalize_proxy_url(raw_url, "飞牛影视")?;
    if enabled && fnos_url.is_empty() {
        return Err(bad("启用飞牛影视反代前请填写飞牛影视地址"));
    }
    let port = normalize_proxy_port(
        &value_string(body.get("proxy_port")),
        "飞牛影视",
        enabled,
    )?;
    if !port.is_empty() {
        let (emby_enabled, emby_items) = st.media_proxy.emby_snapshot();
        if emby_enabled
            && emby_items
                .iter()
                .any(|cfg| cfg.proxy_port.trim() == port)
        {
            return Err(bad("反代端口与 Emby/Jellyfin 反代端口冲突"));
        }
    }
    let api_key = body
        .get("api_key")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
        .unwrap_or_else(|| existing.api_key.clone());
    let direct_strm_clients = body
        .get("direct_strm_clients")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_string();
    let strm_path_maps = body
        .get("strm_path_maps")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_string();
    let mut patch = Map::new();
    patch.insert("fnos_proxy_enabled".into(), json!(enabled));
    patch.insert("fnos_proxy_name".into(), json!(name));
    patch.insert("fnos_url".into(), json!(fnos_url));
    patch.insert("fnos_proxy_port".into(), json!(port));
    patch.insert("fnos_api_key".into(), json!(api_key));
    patch.insert(
        "fnos_direct_strm_clients".into(),
        json!(direct_strm_clients),
    );
    patch.insert("fnos_strm_path_maps".into(), json!(strm_path_maps));
    st.state.set_settings(patch);
    st.media_proxy.clone().reload().await;
    Ok(ok(json!({
        "ok": true,
        "fnos": fnos_state_json(&st, &headers),
    })))
}

async fn media_proxy_test(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let body = parse_body(&body)?;
    let kind = body
        .get("kind")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_lowercase();
    if kind == "emby" || kind == "jellyfin" || kind.is_empty() {
        let id = body.get("id").and_then(Value::as_str).unwrap_or("").trim();
        let (_, items) = st.media_proxy.emby_snapshot();
        let old = items.iter().find(|cfg| cfg.id == id);
        let url = body
            .get("emby_url")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(str::to_string)
            .or_else(|| old.map(|cfg| cfg.emby_url.clone()))
            .unwrap_or_default();
        let api_key = body
            .get("api_key")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(str::to_string)
            .or_else(|| old.map(|cfg| cfg.api_key.clone()))
            .unwrap_or_default();
        let auth_mode = body
            .get("auth_mode")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|s| s.to_ascii_lowercase())
            .or_else(|| old.map(|cfg| cfg.auth_mode.clone()))
            .unwrap_or_else(|| "key".to_string());
        let username = body
            .get("username")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .or_else(|| old.map(|cfg| cfg.username.clone()))
            .unwrap_or_default();
        let password = body
            .get("password")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .or_else(|| old.map(|cfg| cfg.password.clone()))
            .unwrap_or_default();
        crate::media_proxy::test_emby_connection_auth(
            &url, &auth_mode, &api_key, &username, &password,
        )
        .await
        .map_err(bad)?;
        return Ok(ok(json!({"ok": true, "kind": "emby"})));
    }
    if kind == "fnos" {
        let (_, existing) = st.media_proxy.fnos_snapshot();
        let url = body
            .get("fnos_url")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(str::to_string)
            .unwrap_or(existing.fnos_url);
        crate::media_proxy::test_fnos_connection(&url)
            .await
            .map_err(bad)?;
        return Ok(ok(json!({"ok": true, "kind": "fnos"})));
    }
    Err(bad("未知的反代类型"))
}

async fn media_proxy_refresh(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let body = parse_body(&body)?;
    let id = body
        .get("config_id")
        .or_else(|| body.get("id"))
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim();
    let (_, items) = st.media_proxy.emby_snapshot();
    let cfg = if id.is_empty() {
        items.first()
    } else {
        items.iter().find(|cfg| cfg.id == id)
    }
    .ok_or_else(|| bad("所选 Emby/Jellyfin 配置不存在"))?;
    if cfg.emby_url.trim().is_empty() {
        return Err(bad("请先填写 Emby/Jellyfin 地址"));
    }
    let result = crate::media_proxy::refresh_emby_library_auth(
        &cfg.emby_url,
        &cfg.auth_mode,
        &cfg.api_key,
        &cfg.username,
        &cfg.password,
    )
    .await
    .map_err(|e| ApiError::new(StatusCode::BAD_GATEWAY, e))?;
    Ok(ok(json!({
        "ok": true,
        "config_id": cfg.id.clone(),
        "config_name": cfg.name.clone(),
        "result": result,
    })))
}

async fn emby_path_proxy(State(st): State<Arc<AppState>>, req: Request) -> Response {
    match st.media_proxy.proxy_state_for(ProxyKind::Emby) {
        Some(proxy) => {
            crate::media_proxy::handle_prefixed(proxy, req, "/emby-proxy".to_string()).await
        }
        None => ApiError::new(
            StatusCode::BAD_GATEWAY,
            "Emby/Jellyfin 反代未启用，请先在「增强功能 → 反代配置」启用",
        )
        .into_response(),
    }
}

async fn fnos_path_proxy(State(st): State<Arc<AppState>>, req: Request) -> Response {
    match st.media_proxy.proxy_state_for(ProxyKind::Fnos) {
        Some(proxy) => {
            crate::media_proxy::handle_prefixed(proxy, req, "/fnos-proxy".to_string()).await
        }
        None => ApiError::new(
            StatusCode::BAD_GATEWAY,
            "飞牛影视反代未启用，请先在「增强功能 → 反代配置」启用",
        )
        .into_response(),
    }
}

// ---------------------------------------------------------------- match / actors
async fn match_config_get(State(st): State<Arc<AppState>>) -> Response {
    ok(json!({"ok": true, "match": st.state.match_config()}))
}

async fn match_config_post(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let v = parse_body(&body)?;
    let Some(match_cfg) = v.get("match") else {
        return Err(bad("缺少 match 配置"));
    };
    if !match_cfg.is_object() {
        return Err(bad("缺少 match 配置"));
    }
    let raw = serde_json::to_vec(match_cfg).map_err(|_| bad("match 配置无法序列化"))?;
    if raw.len() > 256 * 1024 {
        return Ok(ok_status(StatusCode::PAYLOAD_TOO_LARGE, json!({"ok": false, "error": "match 配置过大(上限 256KB)"})));
    }
    st.state.set_match_config(match_cfg.clone());
    Ok(ok(json!({"ok": true, "saved": true})))
}

async fn match_dir(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let v = parse_body(&body)?;
    let code = v.get("code").or_else(|| v.get("q")).and_then(Value::as_str).unwrap_or("").trim();
    if code.is_empty() {
        return Err(bad("缺少 code"));
    }
    let key: String = code.to_uppercase().chars().filter(|c| c.is_ascii_alphanumeric()).collect();
    if key.is_empty() {
        return Ok(ok(json!({
            "ok": true, "matched": false, "dir": "", "dirs": [], "dir_items": [],
            "actor": "", "actors": [], "hits": 0
        })));
    }
    st.fileindex.ensure_known();
    let root_hint = v.get("root").and_then(Value::as_str).unwrap_or("").trim();
    let refresh = bool_from(v.get("refresh"), false);
    let mut anchor_extra: Vec<String> = Vec::new();
    if !root_hint.is_empty() {
        anchor_extra.push(root_hint.to_string());
    }
    let anchors = canonical_actor_anchors(&anchor_extra);
    let (store, store_label) = actor_store_for_with_label(&st, &v).await;
    if refresh {
        if let Some(store) = &store {
            st.dir_cache.clear();
            st.bucket_cache.clear_account(store.cache_id());
        }
    }
    let mut actors = Vec::new();
    let eff_scope = effective_actor_scope(
        &st,
        v.get("scope_source").and_then(Value::as_str).unwrap_or(""),
    );
    let scope_source = eff_scope.source;
    if let Some(err) = eff_scope.error {
        return Ok(ok(json!({
            "ok": true, "matched": false, "dir": "", "dirs": [], "dir_items": [],
            "actor": "", "actors": [], "hits": 0, "source": "",
            "scope_source": scope_source, "errors": [err],
        })));
    }
    let actor_scope = eff_scope.entries;
    let cache_policy = cloud_cache_policy(&st);
    let store_account_guess = store.as_ref().map(|s| s.cache_id()).unwrap_or(0);
    let code_cache_key = cloud_code_record_key(store_account_guess, &key);
    if cache_policy.enabled && refresh {
        st.match_cache.remove(&code_cache_key);
    }
    let mut dirs: Vec<String> = if cache_policy.enabled && !refresh {
        match cloud_code_cache_lookup(
            &st,
            &code_cache_key,
            store_account_guess,
            &actor_scope,
            &anchors,
            &cache_policy,
        )
        .await
        {
            Some(cached) => cached,
            None => Vec::new(),
        }
    } else {
        Vec::new()
    };
    let cache_hit = !dirs.is_empty();
    if dirs.is_empty() {
        let mut raw_dirs: Vec<String> = Vec::new();
        for it in st.fileindex.search(code, 200, 0) {
            let name = json_str(&it, "name");
            let path = json_str(&it, "path");
            if !normalize_key(&[&name, &path]).contains(&key) {
                continue;
            }
            let d = if json_bool(&it, "is_dir", false) {
                path.clone()
            } else {
                path.rsplit_once('/').map(|(d, _)| d.to_string()).unwrap_or_default()
            };
            if !actor_scope.is_empty() {
                let item_aid = json_i64(&it, "account_id", 0);
                if !path_in_ark_scope_for(&d, item_aid, &actor_scope) {
                    continue;
                }
            }
            let d = canonical_actor_dir_path(&d, &anchors);
            if normalize_path_segments(&d).len() >= 2 {
                raw_dirs.push(d);
            }
            if raw_dirs.len() >= 32 {
                break;
            }
        }
        dirs = canonical_actor_dir_list(&raw_dirs, &anchors);
        dirs.truncate(8);
        // fileindex 只增不删：删除/改名后的旧目录必须实时核对，否则脚本会显示两个候选。
        if !dirs.is_empty() {
            if let Some(store) = &store {
                let account_id = store.cache_id();
                let scoped_store_ok = actor_scope.is_empty()
                    || actor_scope.iter().any(|(aid, _)| {
                        *aid == account_id
                            || (*aid == NATIVE_ACCOUNT_ID && account_id == NATIVE_CACHE_ACCOUNT)
                    });
                if scoped_store_ok {
                    dirs = filter_existing_dirs(
                        st.dir_cache.clone(),
                        store.clone(),
                        st.fileindex.clone(),
                        st.bucket_cache.clone(),
                        account_id,
                        dirs,
                    )
                    .await;
                    dirs = canonical_actor_dir_list(&dirs, &anchors);
                    dirs.truncate(8);
                }
            }
        }
    }
    if !dirs.is_empty() && cache_policy.enabled {
        let targets: Vec<CacheTarget> = dirs
            .iter()
            .take(8)
            .map(|p| {
                let path = p.replace('\\', "/").trim_matches('/').to_string();
                let name = path.rsplit('/').next().unwrap_or("").to_string();
                CacheTarget {
                    account_id: store_account_guess,
                    path,
                    name,
                    parent_id: String::new(),
                    account_name: store_label.clone(),
                }
            })
            .collect();
        upsert_cache_record(
            &st,
            OWNER_CLOUD,
            KIND_CLOUD_CODE,
            code_cache_key.clone(),
            code.trim().to_string(),
            store_account_guess,
            String::new(),
            key.clone(),
            targets,
            &cache_policy,
        );
    }
    if cache_policy.enabled {
        if cache_hit {
            st.match_cache.record_hit(OWNER_CLOUD);
        } else {
            st.match_cache.record_miss(OWNER_CLOUD);
        }
    }
    if let Some(d) = dirs.first() {
        let a = actor_from_path(d);
        if !a.is_empty() {
            actors.push(a);
        }
    }
    let store_account_id = store.as_ref().map(|s| s.cache_id()).unwrap_or(0);
    let dir_items: Vec<Value> = dirs
        .iter()
        .map(|path| {
            json!({
                "path": path,
                "account_id": store_account_id,
                "account_label": store_label,
                "driver_label": store_label,
            })
        })
        .collect();
    Ok(ok(json!({
        "ok": true, "matched": !dirs.is_empty(),
        "dir": dirs.first().cloned().unwrap_or_default(),
        "dirs": dirs, "dir_items": dir_items,
        "account_id": store_account_id, "account_label": store_label,
        "actor": actors.first().cloned().unwrap_or_default(),
        "actors": actors, "hits": 0, "source": if dirs.is_empty() { "" } else if cache_hit { "cache" } else { "fileindex" },
        "scope_source": scope_source,
    })))
}

#[axum::debug_handler]
async fn actor_info(State(st): State<Arc<AppState>>, Query(q): Query<HashMap<String, String>>) -> Response {
    let name = q.get("name").cloned().unwrap_or_default();
    if name.is_empty() {
        return ok_status(StatusCode::BAD_REQUEST, json!({"ok": false, "error": "缺少 name"}));
    }
    let mut info = st.actors.get(&name).await;
    let ban = st.actors.banned();
    if ban.get("banned").and_then(Value::as_bool).unwrap_or(false) {
        info["javxy"] = ban;
    }
    ok(info)
}

async fn actor_profiles(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let v = parse_body(&body)?;
    let names: Vec<String> = v.get("names").and_then(Value::as_array).map(|a| a.iter().filter_map(Value::as_str).map(str::to_string).collect()).unwrap_or_default();
    let (profiles, ban) = st.actors.profiles(&names).await;
    let mut payload = json!({"ok": true, "profiles": profiles});
    if ban.get("banned").and_then(Value::as_bool).unwrap_or(false) {
        payload["javxy"] = ban.clone();
        payload["note"] = ban.get("note").cloned().unwrap_or(json!(""));
    }
    Ok(ok(payload))
}

async fn actor_by_code(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let v = parse_body(&body)?;
    st.fileindex.ensure_known();
    let code = json_str(&v, "code");
    let key: String = code.to_uppercase().chars().filter(|c| c.is_ascii_alphanumeric()).collect();
    if key.len() < 4 {
        return Ok(ok(json!({"ok": true, "actors": [], "title": ""})));
    }
    let mut actors = Vec::new();
    let eff_scope = effective_actor_scope(
        &st,
        v.get("scope_source").and_then(Value::as_str).unwrap_or(""),
    );
    let scope_source = eff_scope.source;
    if let Some(err) = eff_scope.error {
        return Ok(ok(json!({
            "ok": true, "code": code, "actors": [], "title": "",
            "source": "fileindex", "scope_source": scope_source, "errors": [err],
        })));
    }
    let actor_scope = eff_scope.entries;
    for it in st.fileindex.search(&code, 100, 0) {
        let name = json_str(&it, "name");
        if !normalize_key(&[&name]).contains(&key) {
            continue;
        }
        let dir = json_str(&it, "path");
        if !actor_scope.is_empty() {
            let item_aid = json_i64(&it, "account_id", 0);
            if !path_in_ark_scope_for(&dir, item_aid, &actor_scope) {
                continue;
            }
        }
        let a = actor_from_path(&dir);
        if !a.is_empty() && !actors.contains(&a) {
            actors.push(a);
        }
    }
    Ok(ok(json!({"ok": true, "code": code, "actors": actors, "title": "", "source": "fileindex", "scope_source": scope_source})))
}

fn lcs_len(a: &str, b: &str) -> usize {
    let a: Vec<char> = a.chars().collect();
    let b: Vec<char> = b.chars().collect();
    if a.is_empty() || b.is_empty() {
        return 0;
    }
    let mut prev = vec![0usize; b.len() + 1];
    let mut best = 0usize;
    for i in 1..=a.len() {
        let mut cur = vec![0usize; b.len() + 1];
        for j in 1..=b.len() {
            if a[i - 1] == b[j - 1] {
                cur[j] = prev[j - 1] + 1;
                best = best.max(cur[j]);
            }
        }
        prev = cur;
    }
    best
}

/// 演员名与目录名匹配：精确/包含，外加繁简、异体、日文写法的最长公共子串兜底。
/// 与油猴脚本的 actorNameHit 对齐，避免 “Z/ZZ” 这种单字母目录被当成演员目录。
fn actor_name_hit(dir_name: &str, want: &str) -> bool {
    let a = fold_actor_variants(&norm_actor_name(dir_name).to_lowercase());
    let b = fold_actor_variants(&norm_actor_name(want).to_lowercase());
    let al = a.chars().count();
    let bl = b.chars().count();
    if al < 2 || bl < 2 {
        return false;
    }
    let short = al.min(bl);
    let long = al.max(bl);
    if long - short > 6 {
        return false;
    }
    // 目录名只有一两个字、演员名却很长时，不能因为包含一个字母就算命中（ZZ ≠ 测试演员ZZ）。
    if short <= 2 && a != b {
        return false;
    }
    if a == b || a.contains(&b) || b.contains(&a) {
        return true;
    }
    let need = std::cmp::max(3, (short as f64 * 0.6).ceil() as usize);
    lcs_len(&a, &b) >= need
}

async fn actor_match_roots(st: &AppState, store: &ActorStore) -> Vec<String> {
    let mut roots: Vec<String> = Vec::new();
    let anchors = canonical_actor_anchors(&[]);
    {
        let task_paths: Vec<String> = match store {
            ActorStore::LitePan { client, .. } => client
                .strm_tasks()
                .await
                .unwrap_or_default()
                .into_iter()
                .filter_map(|t| t.get("path").and_then(Value::as_str).map(str::to_string))
                .collect(),
            ActorStore::Native(_) => st.strm.list().into_iter().map(|t| t.path).collect(),
        };
        for p in task_paths {
            let p = canonical_actor_dir_path(&p, &anchors);
            if normalize_path_segments(&p).is_empty() {
                continue;
            }
            if !roots.iter().any(|r| r.eq_ignore_ascii_case(&p)) {
                roots.push(p);
            }
        }
    }
    if roots.is_empty() {
        roots.push("Zpool/movies".into());
    } else if !roots.iter().any(|r| r.eq_ignore_ascii_case("Zpool/movies")) {
        // 本地 STRM 任务可能指向某个演员子目录；搜索没有 root hint 时仍保留
        // 默认媒体根，避免任务路径失配后完全找不到演员桶。
        roots.push("Zpool/movies".into());
    }
    roots
}

/// 有的演员能搜到、有的搜不到，旧逻辑是索引未命中就做整棵树 BFS（600 个目录，经常超时）。
/// 改成“演员桶目录”定向探测：索引父目录 + 根目录一级子目录，最多 80 次 resolve，8 路并发。
/// 是否是“演员桶”：mov-A7 / mov-10 / FC2-xxx 这类目录，而不是演员目录本身。
fn bucketish(name: &str) -> bool {
    let low = name.to_lowercase();
    low.starts_with("mov-")
        || low.starts_with("fc2-")
        || low.starts_with("91-")
        || low.starts_with("300mium")
        || low.starts_with("heydouga")
}

/// 是否是“桶容器”：mov / 91 / FC2 / 步兵 这类，下面才是 mov-A7 这种演员桶。
fn containerish(name: &str) -> bool {
    let low = name.to_lowercase();
    matches!(
        low.as_str(),
        "mov" | "movies" | "91" | "fc2" | "步兵" | "骑兵" | "无码" | "無碼" | "有码" | "有碼" | "素人" | "糖心vlog"
    ) || low.contains("movies")
}

fn has_exact_dir(out: &HashMap<String, Vec<String>>, want: &str) -> bool {
    let k = norm_actor_name(want).to_lowercase();
    out.get(want)
        .map(|v| {
            v.iter().any(|p| {
                norm_actor_name(p.rsplit('/').next().unwrap_or("")).to_lowercase() == k
            })
        })
        .unwrap_or(false)
}

async fn discover_actor_dirs(
    st: &AppState,
    store: ActorStore,
    names: &[String],
    root_hint: &str,
    max_targets: usize,
    refresh: bool,
) -> HashMap<String, Vec<String>> {
    let mut out: HashMap<String, Vec<String>> = HashMap::new();
    let cache_id = store.cache_id();
    let file_account_id = store.file_account_id();
    let mut buckets: Vec<String> = Vec::new();
    let mut bucket_ids: HashMap<String, String> = HashMap::new();
    let mut roots: Vec<String> = Vec::new();
    let hint = root_hint.trim_matches('/').trim();
    let hint = if hint.is_empty() {
        String::new()
    } else {
        canonical_actor_dir_path(hint, &canonical_actor_anchors(&[hint.to_string()]))
    };
    let mut anchor_extra: Vec<String> = Vec::new();
    if !hint.is_empty() {
        anchor_extra.push(hint.clone());
    }
    let anchors = canonical_actor_anchors(&anchor_extra);
    if !hint.is_empty() {
        // 脚本已经给了演员根目录，就只扫它，避免把几十个 STRM 任务目录都算进来。
        roots.push(hint);
    } else {
        for r in actor_match_roots(st, &store).await.into_iter().take(3) {
            let r = canonical_actor_dir_path(&r, &anchors);
            if !roots.iter().any(|x| x.eq_ignore_ascii_case(&r)) {
                roots.push(r);
            }
        }
    }
    let mut expand: Vec<(String, String)> = Vec::new();
    // 先放配置的根目录及一级子目录（mov、mov-A2…这些才是真正的“演员桶”）。
    for root in roots.iter().cloned().take(8) {
        if buckets.len() >= 80 {
            break;
        }
        let root_path = canonical_actor_dir_path(root.trim_matches('/'), &anchors);
        if root_path.is_empty() {
            continue;
        }
        // STRM 任务经常把“演员目录”本身当根（.../mov-A7/桃園怜奈），
        // 这种情况直接取它的父目录当桶，不用再列一遍演员目录里的几十个文件。
        if let Some((parent, _)) = root_path.rsplit_once('/') {
            let parent_base = parent.rsplit('/').next().unwrap_or("");
            if bucketish(parent_base) {
                if !buckets.contains(&parent.to_string()) {
                    buckets.push(parent.to_string());
                }
                continue;
            }
        }
        let rp = format!("/{}", root_path);
        let resolved = match tokio::time::timeout(
            Duration::from_secs(6),
            store.resolve_dir(&rp),
        )
        .await
        {
            Ok(Ok(v)) => v,
            _ => continue,
        };
        let pid = resolved.get("parent_id").and_then(Value::as_str).unwrap_or("").to_string();
        if pid.is_empty() {
            continue;
        }
        if !buckets.contains(&root_path) {
            buckets.push(root_path.clone());
        }
        // 根目录如果本身就是演员目录（STRM 任务常见），它的父目录才是演员桶。
        if let Some((parent, _)) = root_path.rsplit_once('/') {
            if parent.split('/').count() >= 2 && !buckets.contains(&parent.to_string()) {
                buckets.push(parent.to_string());
            }
        }
        let listed = match tokio::time::timeout(
            Duration::from_secs(6),
            store.list_dir(&pid, "", false),
        )
        .await
        {
            Ok(Ok(v)) => v,
            _ => continue,
        };
        let items = listed.get("items").and_then(Value::as_array).cloned().unwrap_or_default();
        for it in items {
            if !json_bool(&it, "is_dir", false) {
                continue;
            }
            let name = json_str(&it, "name");
            if name.is_empty() {
                continue;
            }
            let full = canonical_actor_dir_path(&format!("{root_path}/{name}"), &anchors);
            for want in names {
                if actor_name_hit(&name, want) {
                    let e = out.entry(want.clone()).or_default();
                    if !e.contains(&full) && e.len() < 20 {
                        e.push(full.clone());
                    }
                }
            }
            if bucketish(&name) {
                if buckets.len() < 120 && !buckets.contains(&full) {
                    let id = json_str(&it, "id");
                    if !id.is_empty() {
                        bucket_ids.insert(full.clone(), id);
                    }
                    buckets.push(full);
                }
            } else if containerish(&name) {
                expand.push((full, json_str(&it, "id")));
            } else if buckets.len() < 120 && !buckets.contains(&full) {
                buckets.push(full);
            }
        }
    }
    // 展开一层容器：Zpool/movies/mov → mov-A2 / mov-A7…，这些才是演员目录的父目录。
    // 索引为空（新部署/换了服务器）时，这一步是演员匹配能否成功的关键。
    let expanded: Vec<(String, Vec<Value>)> = futures::stream::iter(expand.into_iter().take(3).map(|(base, id)| {
        let store = store.clone();
        async move {
            if id.is_empty() {
                return (base, Vec::new());
            }
            match store.list_dir(&id, "", false).await {
                Ok(v) => (base, v.get("items").and_then(Value::as_array).cloned().unwrap_or_default()),
                Err(_) => (base, Vec::new()),
            }
        }
    }))
    .buffer_unordered(1)
    .collect()
    .await;
    for (base, rows) in expanded {
        for it in rows {
            if !json_bool(&it, "is_dir", false) {
                continue;
            }
            let name = json_str(&it, "name");
            if name.is_empty() {
                continue;
            }
            let full = canonical_actor_dir_path(&format!("{base}/{name}"), &anchors);
            for want in names {
                if actor_name_hit(&name, want) {
                    let e = out.entry(want.clone()).or_default();
                    if !e.contains(&full) && e.len() < 20 {
                        e.push(full.clone());
                    }
                }
            }
            if bucketish(&name) && buckets.len() < 120 && !buckets.contains(&full) {
                let id = json_str(&it, "id");
                if !id.is_empty() {
                    bucket_ids.insert(full.clone(), id);
                }
                buckets.push(full);
            }
        }
    }
    // 再补充索引里出现过的“桶目录”（mov-A7 / mov-10 / FC2-xxx 这种）。
    for d in st.fileindex.all_dirs_cached().iter() {
        let p = canonical_actor_dir_path(&json_str(d, "path"), &anchors);
        if let Some((parent, _)) = p.rsplit_once('/') {
            let base = parent.rsplit('/').next().unwrap_or("");
            if parent.split('/').count() >= 3 && bucketish(base) && !buckets.contains(&parent.to_string()) {
                buckets.push(parent.to_string());
            }
        }
        if buckets.len() >= 120 {
            break;
        }
    }
    // mov / mov-A2 这类才是演员桶，优先探测；和已知根目录相关的桶排最前。
    // LitePan 的目录请求基本是串行的，桶太多会让首次匹配拖到十几秒。
    let related = |b: &str| {
        roots.iter().any(|r| {
            let r = r.trim_matches('/');
            b == r || b.starts_with(&format!("{r}/")) || r.starts_with(&format!("{b}/"))
        })
    };
    buckets.sort_by_key(|b| {
        let base = b.rsplit('/').next().unwrap_or("").to_lowercase();
        let bucket_rank = if bucketish(&base) { 0 } else { 1 };
        let root_rank = if related(b) { 0 } else { 1 };
        // 保持收集顺序（根目录一级子目录先收集），不要按长度重排，
        // 否则像 mov-A3 这种真正有演员的桶会被挤到后面。
        (bucket_rank, root_rank)
    });
    buckets.dedup();

    // 直接列“桶目录”（用已知目录 id），在目录名里找演员。
    // 不再去 resolve 大量不存在的路径：远端反代下每个坏请求可能卡到 30 秒，
    // 一批探测就会把 /api/actor/dirs 拖成 504。
    // 已知目录 id：优先用本轮列目录得到的 id，其次用索引缓存里的 id，
    // 省掉每个桶都从根逐级 resolve 的多轮请求。
    let index_dir_ids = dir_id_map(&st.fileindex);
    let targets: Vec<(String, Option<String>)> = buckets
        .iter()
        .take(max_targets.min(6))
        .map(|b| {
            let known = bucket_ids
                .get(b)
                .cloned()
                .or_else(|| index_dir_ids.get(b.trim_matches('/')).cloned());
            (b.clone(), known)
        })
        .collect();
    tracing::info!(
        "actor discover names={:?} buckets={} list_targets={}",
        names,
        buckets.len(),
        targets.len()
    );
    let mut stream = futures::stream::iter(targets.into_iter().map(|(base, id)| {
        let store = store.clone();
        let cache = st.dir_cache.clone();
        let buckets = st.bucket_cache.clone();
        async move {
            // 桶目录内容持久缓存：重启后也不用重新扫网盘。
            if !refresh {
                if let Some(dirs) = buckets.get(cache_id, &base, 6 * 3600) {
                    let rows = dirs
                        .into_iter()
                        .map(|(n, i)| json!({"name": n, "id": i, "is_dir": true}))
                        .collect();
                    return (base, rows);
                }
            }
            match tokio::time::timeout(
                Duration::from_secs(9),
                dir_listing(&cache, &store, cache_id, &base, id.as_deref()),
            )
            .await
            {
                Ok(Ok((_, rows))) => {
                    buckets.put(cache_id, &base, rows.as_ref());
                    (base, rows.as_ref().clone())
                }
                _ => (base, Vec::new()),
            }
        }
    }))
    .buffer_unordered(2);

    let mut upserts = Vec::new();
    while let Some((base, rows)) = stream.next().await {
        for it in rows {
            if !json_bool(&it, "is_dir", false) {
                continue;
            }
            let name = json_str(&it, "name");
            if name.is_empty() {
                continue;
            }
            let full = canonical_actor_dir_path(&format!("{base}/{name}"), &anchors);
            for want in names {
                if actor_name_hit(&name, want) {
                    let e = out.entry(want.clone()).or_default();
                    if !e.contains(&full) && e.len() < 20 {
                        e.push(full.clone());
                        upserts.push(json!({
                            "id": json_str(&it, "id"), "name": name,
                            "path": full, "is_dir": true, "size": 0, "account_id": file_account_id,
                        }));
                    }
                }
            }
        }
        // 常规匹配在前 2 个名字都精确命中后提前停止以保速度；
        // 手动刷新时必须继续扫完桶，才能发现同名演员的其它目录位置。
        if !refresh && names.iter().take(2).all(|w| has_exact_dir(&out, w)) {
            break;
        }
    }
    drop(stream);
    st.bucket_cache.save();
    if !upserts.is_empty() {
        let _ = st.fileindex.upsert(file_account_id, &upserts);
    }
    for (_, dirs) in out.iter_mut() {
        *dirs = canonical_actor_dir_list(dirs, &anchors);
    }
    out.retain(|_, dirs| !dirs.is_empty());
    out
}

async fn actor_dirs(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let v = parse_body(&body)?;
    let mut names: Vec<String> = v.get("names").and_then(Value::as_array).map(|a| a.iter().filter_map(Value::as_str).map(|s| s.trim().to_string()).collect()).unwrap_or_default();
    if names.is_empty() {
        if let Some(s) = v.get("name").and_then(Value::as_str) {
            names.push(s.trim().to_string());
        }
    }
    names.retain(|n| !n.is_empty());
    if names.is_empty() {
        return Err(bad("缺少 names"));
    }
    st.fileindex.ensure_known();
    let root_hint = v.get("root").and_then(Value::as_str).unwrap_or("").trim_matches('/').to_string();
    let refresh = bool_from(v.get("refresh"), false);
    let mut anchor_extra: Vec<String> = Vec::new();
    if !root_hint.trim().is_empty() {
        anchor_extra.push(root_hint.clone());
    }
    let anchors = canonical_actor_anchors(&anchor_extra);
    let mut map = Map::new();
    let eff_scope = effective_actor_scope(
        &st,
        v.get("scope_source").and_then(Value::as_str).unwrap_or(""),
    );
    let scope_source = eff_scope.source;
    if let Some(err) = eff_scope.error {
        let mut empty_map = Map::new();
        for name in &names {
            empty_map.insert(name.clone(), json!([]));
        }
        return Ok(ok(json!({
            "ok": true, "map": empty_map, "candidates": [], "source": "scope",
            "scope_source": scope_source, "scope": [], "errors": [err],
            "tree": {"ready": true, "building": false, "age": 0, "scanned": 0}
        })));
    }
    let scope = eff_scope.entries;
    if !scope.is_empty() {
        // 已经配置了“离线演员匹配范围”：只在这些目录下检索，
        // 不再回落到全盘 mov-* 扫描，避免把本地硬盘/其它网盘算进来。
        if refresh {
            st.dir_cache.clear();
            let mut scoped_accounts: Vec<i64> = Vec::new();
            for (account_id, _) in &scope {
                if !scoped_accounts.contains(account_id) {
                    scoped_accounts.push(*account_id);
                }
            }
            for account_id in scoped_accounts {
                st.actor_paths.clear_account(account_id);
                clear_cloud_actor_records_for_account(st.as_ref(), account_id);
                st.bucket_cache.clear_account(account_id);
            }
        }
        let scoped_accounts = actor_dirs_by_account(&st, &names, &scope, refresh).await;
        let mut merged_by_name: HashMap<String, Vec<String>> = HashMap::new();
        let mut candidates: Vec<Value> = Vec::new();
        let mut seen_candidates: HashSet<(String, String, i64)> = HashSet::new();
        for (account_id, label, dirs) in scoped_accounts {
            let push_aid = if account_id == 0 && st.pan115.is_connected() {
                NATIVE_ACCOUNT_ID
            } else {
                account_id
            };
            for (name, paths) in dirs {
                let list = merged_by_name.entry(name.clone()).or_default();
                for path in canonical_actor_dir_list(&paths, &anchors) {
                    if !list.contains(&path) && list.len() < 20 {
                        list.push(path.clone());
                    }
                    if seen_candidates.insert((name.clone(), path.clone(), push_aid)) {
                        candidates.push(json!({
                            "name": name.clone(),
                            "path": path,
                            "account_id": push_aid,
                            "account_label": label.clone(),
                            "driver_label": label.clone(),
                        }));
                    }
                }
            }
        }
        for name in &names {
            let dirs = merged_by_name.remove(name).unwrap_or_default();
            map.insert(name.clone(), json!(dirs));
        }
        return Ok(ok(json!({
            "ok": true, "map": map, "candidates": candidates, "source": "scope",
            "scope_source": scope_source,
            "scope": scope.iter().map(|(a, p)| json!({"account_id": a, "path": p})).collect::<Vec<_>>(),
            "tree": {"ready": true, "building": false, "age": 0, "scanned": 0}
        })));
    }
    let (store, store_label) = actor_store_for_with_label(&st, &v).await;
    if refresh {
        if let Some(store) = &store {
            let account_id = store.cache_id();
            for name in &names {
                cloud_actor_cache_set(st.as_ref(), account_id, name, &[]);
            }
            st.bucket_cache.clear_account(account_id);
        }
        st.dir_cache.clear();
    }
    let all_dirs = st.fileindex.all_dirs_cached();
    let mut verified_paths: HashSet<String> = HashSet::new();
    // 先读持久缓存：重启后第一次匹配也能秒回，不用重新扫 mov-A* 桶。
    if let Some(store) = &store {
        let account_id = store.cache_id();
        if !refresh {
            for name in &names {
                let cached =
                    canonical_actor_dir_list((&cloud_actor_cache_get(st.as_ref(), account_id, name).await), &anchors);
                if cached.is_empty() {
                    continue;
                }
                for path in &cached {
                    verified_paths.insert(path.clone());
                }
                map.insert(name.clone(), json!(cached));
            }
        }
    }
    for name in &names {
        let mut dirs: Vec<String> = map
            .get(name)
            .and_then(Value::as_array)
            .map(|a| a.iter().filter_map(Value::as_str).map(str::to_string).collect())
            .unwrap_or_default();
        for it in st.fileindex.search(name, 300, 0) {
            if !json_bool(&it, "is_dir", false) {
                continue;
            }
            let p = canonical_actor_dir_path(&json_str(&it, "path"), &anchors);
            if normalize_path_segments(&p).len() >= 2 && !dirs.contains(&p) && dirs.len() < 20 {
                if !refresh {
                    verified_paths.insert(p.clone());
                }
                dirs.push(p);
            }
        }
        // 繁简/异体/日文写法的模糊匹配，同样只读缓存的目录列表，不做整棵树扫描。
        for d in all_dirs.iter() {
            if !actor_name_hit(&json_str(d, "name"), name) {
                continue;
            }
            let p = canonical_actor_dir_path(&json_str(d, "path"), &anchors);
            if normalize_path_segments(&p).len() >= 2 && !dirs.contains(&p) && dirs.len() < 20 {
                if !refresh {
                    verified_paths.insert(p.clone());
                }
                dirs.push(p);
            }
        }
        if !dirs.is_empty() {
            let dirs = canonical_actor_dir_list(&dirs, &anchors);
            map.insert(name.clone(), json!(dirs));
        }
    }
    // 索引没收录的新演员目录，用“桶目录”定向补搜。
    // 只有“存在完全同名目录”才算命中；模糊命中不能挡住精确补搜。
    for (name, dirs) in actor_dirs_from_search_index(&st, &names, 160) {
        let mut merged: Vec<String> = map
            .get(&name)
            .and_then(Value::as_array)
            .map(|a| a.iter().filter_map(Value::as_str).map(str::to_string).collect())
            .unwrap_or_default();
        for dir in canonical_actor_dir_list(&dirs, &anchors) {
            if !merged.contains(&dir) && merged.len() < 20 {
                if !refresh {
                    verified_paths.insert(dir.clone());
                }
                merged.push(dir);
            }
        }
        if !merged.is_empty() {
            let merged = canonical_actor_dir_list(&merged, &anchors);
            map.insert(name, json!(merged));
        }
    }
    let has_exact = |name: &str| {
        let want = norm_actor_name(name).to_lowercase();
        map.get(name)
            .and_then(Value::as_array)
            .map(|arr| {
                arr.iter().filter_map(Value::as_str).any(|p| {
                    norm_actor_name(p.rsplit('/').next().unwrap_or("")).to_lowercase() == want
                })
            })
            .unwrap_or(false)
    };
    // 只有前 2 个名字（通常是女演员及别名）没命中时才扫桶；
    // 男演员/片商名没有目录很正常，不能因此每次都跑一遍慢扫描。
    let need_discover = refresh || names.iter().take(2).any(|n| !has_exact(n));
    if need_discover {
        if let Some(store) = &store {
            let live =
                discover_actor_dirs(&st, store.clone(), &names, &root_hint, 40, refresh).await;
            for (name, dirs) in live {
                if !dirs.is_empty() {
                    let mut merged: Vec<String> = map
                        .get(&name)
                        .and_then(Value::as_array)
                        .map(|a| a.iter().filter_map(Value::as_str).map(str::to_string).collect())
                        .unwrap_or_default();
                    for d in canonical_actor_dir_list(&dirs, &anchors) {
                        if !merged.contains(&d) {
                            verified_paths.insert(d.clone());
                            merged.push(d);
                        }
                    }
                    let merged = canonical_actor_dir_list(&merged, &anchors);
                    map.insert(name, json!(merged));
                }
            }
        }
    }
    // 最后统一批量实时核对，过滤掉已删除/改名的目录（并发 + 目录缓存）。
    if let Some(store) = &store {
        let account_id = store.cache_id();
        let mut clean = Map::new();
        for (name, arr) in map {
            let paths: Vec<String> = arr
                .as_array()
                .map(|a| a.iter().filter_map(Value::as_str).map(str::to_string).collect())
                .unwrap_or_default();
            let paths = canonical_actor_dir_list(&paths, &anchors);
            let (trusted, pending): (Vec<String>, Vec<String>) = paths
                .into_iter()
                .partition(|path| verified_paths.contains(path));
            let mut live = trusted;
            if !pending.is_empty() {
                let checked = filter_existing_dirs(
                    st.dir_cache.clone(),
                    store.clone(),
                    st.fileindex.clone(),
                    st.bucket_cache.clone(),
                    account_id,
                    pending,
                )
                .await;
                for path in canonical_actor_dir_list(&checked, &anchors) {
                    if !live.contains(&path) {
                        live.push(path);
                    }
                }
            }
            if !live.is_empty() {
                let exact_key = norm_actor_name(&name).to_lowercase();
                let mut live = live;
                // 完全同名的目录排最前面，模糊命中的靠后，脚本默认就选对的。
                live.sort_by_key(|p| {
                    let base = norm_actor_name(p.rsplit('/').next().unwrap_or("")).to_lowercase();
                    let rank = if base == exact_key {
                        0
                    } else if !exact_key.is_empty() && (base.contains(&exact_key) || exact_key.contains(&base)) {
                        1
                    } else {
                        2
                    };
                    (rank, p.chars().count())
                });
                clean.insert(name, json!(live));
            }
        }
        map = clean;
    }
    let mut normalized = Map::new();
    for (name, arr) in map {
        let paths: Vec<String> = arr
            .as_array()
            .map(|a| a.iter().filter_map(Value::as_str).map(str::to_string).collect())
            .unwrap_or_default();
        let dirs = canonical_actor_dir_list(&paths, &anchors);
        if !dirs.is_empty() {
            normalized.insert(name, json!(dirs));
        }
    }
    map = normalized;
    // 只持久化“命中”的结果：下次重启后第一次匹配也能直接秒回。
    if let Some(store) = &store {
        let account_id = store.cache_id();
        for name in &names {
            if let Some(arr) = map.get(name).and_then(Value::as_array) {
                let dirs: Vec<String> = arr.iter().filter_map(Value::as_str).map(str::to_string).collect();
                if !dirs.is_empty() {
                    cloud_actor_cache_set(st.as_ref(), account_id, name, &dirs);
                }
            }
        }
    }
    let store_account_id = store.as_ref().map(|s| s.cache_id()).unwrap_or(0);
    let mut candidates: Vec<Value> = Vec::new();
    if let Some(store) = &store {
        let aid = store.cache_id();
        for (name, arr) in &map {
            let paths = arr.as_array().cloned().unwrap_or_default();
            for path in paths {
                if let Some(path) = path.as_str() {
                    candidates.push(json!({
                        "name": name.clone(),
                        "path": path,
                        "account_id": aid,
                        "account_label": store_label.clone(),
                        "driver_label": store_label.clone(),
                    }));
                }
            }
        }
    }
    let cache_key = store
        .as_ref()
        .map(|s| s.cache_id())
        .map(|id| if id < 0 { 0 } else { id })
        .unwrap_or(0);
    let info = st.fileindex.sync_info(cache_key);
    let age = if info.finished_at > 0 {
        chrono::Utc::now().timestamp() - info.finished_at
    } else {
        -1
    };
    Ok(ok(json!({
        "ok": true, "map": map, "candidates": candidates,
        "account_id": store_account_id, "account_label": store_label,
        "source": "netcache+live",
        "scope_source": scope_source,
        "tree": {
            "ready": !info.building,
            "building": info.building,
            "age": age,
            "scanned": info.scanned,
        }
    })))
}

async fn actors_list(
    State(st): State<Arc<AppState>>,
    Query(q): Query<HashMap<String, String>>,
) -> Response {
    let force = q
        .get("refresh")
        .map(|value| matches!(value.as_str(), "1" | "true" | "yes"))
        .unwrap_or(false);
    let actors = st.actors.clone();
    let mut all = match tokio::task::spawn_blocking(move || actors.actors_list_cached(force)).await {
        Ok(list) => list.as_ref().clone(),
        Err(_) => return internal("演员列表缓存读取失败").into_response(),
    };
    // 用演员目录缓存（与存储池目录解析共用）补充每个目录所属账号，修复本地存储/多账号时“进入目录”走错账号。
    for item in all.iter_mut() {
        let name = item
            .get("name")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        if name.is_empty() {
            continue;
        }
        let folders: Vec<String> = item
            .get("folders")
            .and_then(Value::as_array)
            .map(|arr| {
                arr.iter()
                    .filter_map(Value::as_str)
                    .map(str::to_string)
                    .collect()
            })
            .unwrap_or_default();
        let entries = st.actor_paths.accounts_for_name(&name);
        if entries.is_empty() && folders.is_empty() {
            continue;
        }
        let label_for = |aid: i64| -> String {
            if aid == LOCAL_ACCOUNT_ID {
                local_actor_label(&st)
            } else if aid == NATIVE_ACCOUNT_ID || (aid == 0 && st.pan115.is_connected()) {
                "115网盘".to_string()
            } else {
                "网盘账号".to_string()
            }
        };
        let mut folder_items: Vec<Value> = Vec::new();
        let mut seen: HashSet<(String, Option<i64>)> = HashSet::new();
        let mut push_item = |path: &str, aid: Option<i64>, out: &mut Vec<Value>| {
            let p = path.trim();
            if p.is_empty() || !seen.insert((p.to_string(), aid)) {
                return;
            }
            let mut obj = json!({"path": p});
            if let Some(id) = aid {
                obj["account_id"] = json!(id);
                obj["driver_label"] = json!(label_for(id));
            }
            out.push(obj);
        };
        if folders.is_empty() {
            for (aid, dirs) in &entries {
                for dir in dirs {
                    push_item(dir, Some(*aid), &mut folder_items);
                }
            }
        } else {
            for path in &folders {
                let mut matched = false;
                for (aid, dirs) in &entries {
                    if dirs.iter().any(|d| d == path) {
                        push_item(path, Some(*aid), &mut folder_items);
                        matched = true;
                    }
                }
                if !matched {
                    push_item(path, None, &mut folder_items);
                }
            }
        }
        if !folder_items.is_empty() {
            item["folderItems"] = json!(folder_items);
        }
    }
    // 合并 Emby 同步下来的播放次数 / 收藏次数（演员页收藏与按播放/收藏排序用）
    if let Some(c) = st.actors.emby_stats_cached() {
        let map = c.get("actors").and_then(Value::as_object).cloned().unwrap_or_default();
        for item in all.iter_mut() {
            let name = item.get("name").and_then(Value::as_str).unwrap_or("").to_string();
            if name.is_empty() {
                continue;
            }
            let norm = name.trim().to_lowercase();
            let hit = map.get(&name).or_else(|| {
                map.iter()
                    .find(|(k, _)| k.trim().to_lowercase() == norm)
                    .map(|(_, v)| v)
            });
            if let Some(st_hit) = hit {
                if let Some(obj) = item.as_object_mut() {
                    let plays = obj.get("plays").and_then(Value::as_i64).unwrap_or(0)
                        .max(st_hit.get("plays").and_then(Value::as_i64).unwrap_or(0));
                    let favs = obj.get("favorites").and_then(Value::as_i64).unwrap_or(0)
                        .max(st_hit.get("favorites").and_then(Value::as_i64).unwrap_or(0));
                    obj.insert("plays".into(), json!(plays));
                    obj.insert("favorites".into(), json!(favs));
                }
            }
        }
    }
    let total = all.len();
    let scanned = all
        .iter()
        .filter(|item| item.get("scanned").and_then(Value::as_bool).unwrap_or(false))
        .count();
    let fav_raw = st.state.get_setting("actor_favorites", json!([]));
    let actor_favs: HashSet<String> = fav_raw
        .as_array()
        .map(|arr| {
            arr.iter()
                .filter_map(Value::as_str)
                .map(|s| s.trim().to_lowercase())
                .filter(|s| !s.is_empty())
                .collect()
        })
        .unwrap_or_default();
    let keyword = q.get("q").map(|value| value.trim().to_lowercase()).unwrap_or_default();
    let exact_name = q.get("name").map(|value| value.trim().to_string()).unwrap_or_default();
    let sort_key = q.get("sort").map(|v| v.trim().to_lowercase()).unwrap_or_default();
    let sort_dir = q.get("order").map(|v| v.trim().to_lowercase()).unwrap_or_default();
    let fav_only = matches!(
        q.get("fav_only").map(|v| v.trim().to_lowercase()).as_deref(),
        Some("1") | Some("true") | Some("yes")
    );
    let metadata_sort = matches!(sort_key.as_str(), "age" | "height" | "measurements" | "cup");
    let filtered: Vec<&Value> = if !exact_name.is_empty() {
        all.iter()
            .filter(|item| item.get("name").and_then(Value::as_str).unwrap_or("") == exact_name)
            .collect()
    } else if keyword.is_empty() {
        all.iter().collect()
    } else {
        all.iter()
            .filter(|item| {
                let name = item.get("name").and_then(Value::as_str).unwrap_or("").to_lowercase();
                let facts = item.get("facts").and_then(Value::as_str).unwrap_or("").to_lowercase();
                name.contains(&keyword) || facts.contains(&keyword)
            })
            .collect()
    };
    let filtered: Vec<&Value> = if fav_only {
        filtered
            .into_iter()
            .filter(|item| {
                let name = item
                    .get("name")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .trim()
                    .to_lowercase();
                actor_favs.contains(&name)
                    || item.get("favorites").and_then(Value::as_i64).unwrap_or(0) > 0
            })
            .collect()
    } else {
        filtered
    };
    let mut meta_pending = false;
    if metadata_sort {
        let field_key = match sort_key.as_str() {
            "age" => "age",
            "height" => "height_cm",
            "cup" => "cup_rank",
            _ => "measurements_score",
        };
        let mut missing: Vec<String> = Vec::new();
        for item in &filtered {
            let has = item.get(field_key).and_then(Value::as_i64).is_some();
            if !has {
                if let Some(name) = item.get("name").and_then(Value::as_str) {
                    if !missing.iter().any(|x| x == name) {
                        missing.push(name.to_string());
                    }
                }
            }
        }
        if !missing.is_empty() && !st.actors.banned_active() {
            meta_pending = true;
            missing.truncate(400);
            let st_bg = st.clone();
            tokio::spawn(async move {
                st_bg.actors.ensure_profiles(&missing).await;
                st_bg.actors.invalidate_actors_cache();
            });
        }
    }
    let mut filtered_owned: Vec<Value> = filtered
        .into_iter()
        .map(|item| {
            let mut it = item.clone();
            st.actors.apply_profile_fields(&mut it);
            let name = it
                .get("name")
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim()
                .to_lowercase();
            it["actor_favorite"] = json!(actor_favs.contains(&name));
            it
        })
        .collect();
    let filtered_total = filtered_owned.len();
    let offset = q.get("offset").and_then(|value| value.parse::<usize>().ok()).unwrap_or(0);
    let limit = q.get("limit").and_then(|value| value.parse::<usize>().ok());
    let numeric_field = |item: &Value, key: &str| -> Option<i64> {
        match key {
            "works" | "count" => item.get("works").and_then(Value::as_i64),
            "downloads" => item.get("downloads").and_then(Value::as_i64),
            "pushes" => item.get("pushes").and_then(Value::as_i64),
            "plays" => item.get("plays").and_then(Value::as_i64),
            "favorites" => item.get("favorites").and_then(Value::as_i64),
            "age" => item.get("age").and_then(Value::as_i64),
            "height" => item.get("height_cm").and_then(Value::as_i64),
            "measurements" => item.get("measurements_score").and_then(Value::as_i64),
            "cup" => item.get("cup_rank").and_then(Value::as_i64),
            "matches" => item.get("matches").and_then(Value::as_i64),
            _ => None,
        }
    };
    if !filtered_owned.is_empty() {
        let asc = sort_dir == "asc";
        let key = if sort_key.is_empty() { "works" } else { sort_key.as_str() };
        filtered_owned.sort_by(|a, b| {
            let name_a = a.get("name").and_then(Value::as_str).unwrap_or("");
            let name_b = b.get("name").and_then(Value::as_str).unwrap_or("");
            let ord = if key == "name" {
                let o = name_a.cmp(name_b);
                if asc { o } else { o.reverse() }
            } else {
                match (numeric_field(a, key), numeric_field(b, key)) {
                    (Some(x), Some(y)) => {
                        if asc { x.cmp(&y) } else { y.cmp(&x) }
                    }
                    (Some(_), None) => std::cmp::Ordering::Less,
                    (None, Some(_)) => std::cmp::Ordering::Greater,
                    (None, None) => std::cmp::Ordering::Equal,
                }
            };
            ord.then_with(|| name_a.cmp(name_b))
        });
    }
    let items: Vec<Value> = match limit {
        Some(limit) => filtered_owned
            .into_iter()
            .skip(offset)
            .take(limit.min(500))
            .collect(),
        None => filtered_owned,
    };
    ok(json!({
        "ok": true,
        "items": items,
        "total": total,
        "scanned": scanned,
        "filtered": filtered_total,
        "offset": offset,
        "limit": limit.unwrap_or(filtered_total),
        "meta_pending": meta_pending,
    }))
}

async fn actor_favorite(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let v = parse_body(&body)?;
    let name = json_str(&v, "name");
    let name = name.trim();
    if name.is_empty() {
        return Err(bad("缺少演员名"));
    }
    let favorite = bool_from(v.get("favorite"), true);
    let mut list: Vec<String> = st
        .state
        .get_setting("actor_favorites", json!([]))
        .as_array()
        .map(|arr| {
            arr.iter()
                .filter_map(Value::as_str)
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .collect()
        })
        .unwrap_or_default();
    let norm = name.to_lowercase();
    if favorite {
        if !list.iter().any(|x| x.trim().to_lowercase() == norm) {
            list.push(name.to_string());
        }
    } else {
        list.retain(|x| x.trim().to_lowercase() != norm);
    }
    st.state.set_setting("actor_favorites", json!(list));
    Ok(ok(json!({"ok": true, "name": name, "favorite": favorite})))
}

async fn actor_ranking(State(st): State<Arc<AppState>>, Query(q): Query<HashMap<String, String>>) -> Response {
    let limit = q.get("limit").and_then(|s| s.parse::<usize>().ok()).unwrap_or(24);
    ok(st.actors.ranking(limit))
}

fn emby_media_client() -> &'static reqwest::Client {
    static CLIENT: std::sync::OnceLock<reqwest::Client> = std::sync::OnceLock::new();
    CLIENT.get_or_init(|| {
        reqwest::Client::builder()
            // 播放/转码与 HLS 分片代理需要较长超时：Emby 首次转码或远程源拉流可能超过 12 秒
            .danger_accept_invalid_certs(true)
            .connect_timeout(Duration::from_secs(15))
            .timeout(Duration::from_secs(1800))
            .build()
            .unwrap_or_else(|_| reqwest::Client::new())
    })
}

fn emby_client() -> &'static reqwest::Client {
    static CLIENT: std::sync::OnceLock<reqwest::Client> = std::sync::OnceLock::new();
    CLIENT.get_or_init(|| {
        reqwest::Client::builder()
            // 家庭媒体服务器经常用自签证书
            .danger_accept_invalid_certs(true)
            .timeout(Duration::from_secs(12))
            .build()
            .unwrap_or_else(|_| reqwest::Client::new())
    })
}

fn emby_base(url: &str) -> String {
    let mut u = url.trim().trim_end_matches('/').to_string();
    if u.is_empty() {
        return u;
    }
    if !u.starts_with("http://") && !u.starts_with("https://") {
        u = format!("http://{u}");
    }
    u
}

struct EmbyAuth {
    base: String,
    prefix: String,
    token: String,
    server: String,
    version: String,
}

fn emby_pick(v: &Value, keys: &[&str]) -> String {
    for k in keys {
        if let Some(s) = v.get(*k).and_then(Value::as_str) {
            if !s.trim().is_empty() {
                return s.trim().to_string();
            }
        }
    }
    String::new()
}

/// 同时兼容 Emby(/emby) 和 Jellyfin(根路径)：
/// - API Key: GET System/Info
/// - 用户名密码: POST Users/AuthenticateByName 换 AccessToken
async fn emby_auth(v: &Value) -> Result<EmbyAuth, String> {
    // 兼容两种入参：{url,key,...} 和 {name, emby:{url,key,...}}
    let src = v.get("emby").filter(|x| x.is_object()).unwrap_or(v);
    let base = emby_base(&json_str(src, "url"));
    if base.is_empty() {
        return Err("缺少服务地址".into());
    }
    let mode = json_str(src, "mode");
    let key = json_str(src, "key");
    let user = json_str(src, "user");
    let pass = json_str(src, "pass");
    let use_key = if mode == "user" { false } else { !key.is_empty() };
    let client = emby_client();
    let prefixes = ["", "/emby"];

    if use_key {
        for p in prefixes {
            let url = format!("{base}{p}/System/Info?api_key={}", urlencoding::encode(&key));
            if let Ok(resp) = client.get(&url).header("X-MediaBrowser-Token", &key).send().await {
                if resp.status().is_success() {
                    let info: Value = resp.json().await.unwrap_or_else(|_| json!({}));
                    return Ok(EmbyAuth {
                        base: base.clone(),
                        prefix: p.to_string(),
                        token: key.clone(),
                        server: emby_pick(&info, &["ServerName", "Name"]),
                        version: emby_pick(&info, &["Version"]),
                    });
                }
            }
        }
        return Err("API Key 无效，或服务地址不可达".into());
    }

    if user.is_empty() || pass.is_empty() {
        return Err("请填写 API Key，或用户名 + 密码".into());
    }
    let mut last_err = String::new();
    for p in prefixes {
        let url = format!("{base}{p}/Users/AuthenticateByName");
        let resp = client
            .post(&url)
            .header(
                "X-Emby-Authorization",
                "MediaBrowser Client=\"Ark-push\", Device=\"Ark-push\", DeviceId=\"ark-push\", Version=\"1.0\"",
            )
            .json(&json!({"Username": user, "Pw": pass}))
            .send()
            .await;
        let Ok(resp) = resp else {
            last_err = "网络不可达".into();
            continue;
        };
        let status = resp.status();
        let text = resp.text().await.unwrap_or_default();
        if !status.is_success() {
            last_err = format!("HTTP {}: {}", status.as_u16(), text.chars().take(160).collect::<String>());
            continue;
        }
        let val: Value = serde_json::from_str(&text).unwrap_or_else(|_| json!({}));
        let token = emby_pick(&val, &["AccessToken", "accessToken"]);
        if token.is_empty() {
            last_err = "登录成功但没有返回 AccessToken".into();
            continue;
        }
        let info_url = format!("{base}{p}/System/Info?api_key={}", urlencoding::encode(&token));
        let info: Value = match client
            .get(&info_url)
            .header("X-MediaBrowser-Token", &token)
            .send()
            .await
        {
            Ok(r) if r.status().is_success() => r.json().await.unwrap_or_else(|_| json!({})),
            _ => json!({}),
        };
        return Ok(EmbyAuth {
            base: base.clone(),
            prefix: p.to_string(),
            token,
            server: emby_pick(&info, &["ServerName", "Name"]),
            version: emby_pick(&info, &["Version"]),
        });
    }
    Err(format!("登录失败:{last_err}"))
}

fn media_person_page_url(auth: &EmbyAuth, id: &str, service: &str) -> String {
    if service == "jellyfin" {
        format!("{}{}/web/index.html#!/details?id={}", auth.base, auth.prefix, id)
    } else {
        format!("{}{}/web/index.html#!/item?id={}", auth.base, auth.prefix, id)
    }
}

/// 在 Emby/Jellyfin 里找演员(Person)的 Id 和资料。
async fn emby_find_person_item(auth: &EmbyAuth, name: &str) -> Result<(Value, String), String> {
    let client = emby_client();
    let q = urlencoding::encode(name);
    let url = format!(
        "{}{}/Persons?SearchTerm={}&Limit=20&Fields=Name,Overview,PremiereDate,ProductionYear&api_key={}",
        auth.base,
        auth.prefix,
        q,
        urlencoding::encode(&auth.token)
    );
    let resp = client
        .get(&url)
        .header("X-MediaBrowser-Token", &auth.token)
        .send()
        .await
        .map_err(|e| format!("查询演员失败:{e}"))?;
    let status = resp.status();
    let text = resp.text().await.unwrap_or_default();
    if !status.is_success() {
        return Err(format!("查询演员失败:HTTP {}:{}", status.as_u16(), text.chars().take(160).collect::<String>()));
    }
    let val: Value = serde_json::from_str(&text).unwrap_or_else(|_| json!({}));
    let want = norm_actor_name(name).to_lowercase();
    let items = val.get("Items").and_then(Value::as_array).cloned().unwrap_or_default();
    let mut fallback: Option<(Value, String)> = None;
    for it in items {
        let id = emby_pick(&it, &["Id", "id"]);
        if id.is_empty() {
            continue;
        }
        let n = emby_pick(&it, &["Name", "name"]);
        if norm_actor_name(&n).to_lowercase() == want {
            return Ok((it, n));
        }
        if fallback.is_none() {
            let matched = if n.is_empty() { name.to_string() } else { n };
            fallback = Some((it, matched));
        }
    }
    if let Some(hit) = fallback {
        return Ok(hit);
    }
    Err("服务里没有找到这个演员".into())
}

async fn emby_find_person(auth: &EmbyAuth, name: &str) -> Result<(String, String), String> {
    let (item, matched_name) = emby_find_person_item(auth, name).await?;
    let id = emby_pick(&item, &["Id", "id"]);
    if id.is_empty() {
        return Err("服务里没有找到这个演员".into());
    }
    Ok((id, matched_name))
}

async fn emby_person_library_count(auth: &EmbyAuth, id: &str) -> i64 {
    let client = emby_client();
    let url = format!(
        "{}{}/Items?Recursive=true&PersonIds={}&IncludeItemTypes=Movie,Episode&Limit=1&api_key={}",
        auth.base,
        auth.prefix,
        urlencoding::encode(id),
        urlencoding::encode(&auth.token)
    );
    match client.get(&url).header("X-MediaBrowser-Token", &auth.token).send().await {
        Ok(resp) if resp.status().is_success() => {
            let val: Value = resp.json().await.unwrap_or_else(|_| json!({}));
            val.get("TotalRecordCount").and_then(Value::as_i64).unwrap_or(0)
        }
        _ => 0,
    }
}

async fn emby_test(State(_st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let v = parse_body(&body)?;
    match emby_auth(&v).await {
        Ok(a) => Ok(ok(json!({
            "ok": true, "server": if a.server.is_empty() { "Emby".to_string() } else { a.server },
            "version": if a.version.is_empty() { "?".to_string() } else { a.version },
            "prefix": a.prefix,
        }))),
        Err(e) => Ok(ok(json!({"ok": false, "error": e}))),
    }
}

async fn emby_person(State(_st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let v = parse_body(&body)?;
    let name = json_str(&v, "name");
    if name.is_empty() {
        return Ok(ok(json!({"ok": false, "error": "缺少演员名"})));
    }
    let Ok(auth) = emby_auth(&v).await else {
        return Ok(ok(json!({"ok": false, "error": "匹配服务连接失败,请先在设置里测试连接", "name": name})));
    };
    let requested_service = json_str(&v, "service");
    let service = if requested_service.is_empty() { "emby" } else { requested_service.as_str() };
    let q = urlencoding::encode(&name);
    let list = format!("{}{}/web/index.html#!/search.html?query={}", auth.base, auth.prefix, q);
    match emby_find_person(&auth, &name).await {
        Ok((id, matched_name)) => {
            let details = media_person_page_url(&auth, &id, &service);
            Ok(ok(json!({
                "ok": true, "id": id, "name": matched_name,
                "details": details, "list": list,
            })))
        }
        Err(e) => Ok(ok(json!({"ok": true, "id": "", "name": name, "details": "", "list": list, "note": e}))),
    }
}

async fn emby_media(State(_st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let v = parse_body(&body)?;
    let code = json_str(&v, "code");
    let title = json_str(&v, "title");
    let query_in = json_str(&v, "query");
    let query = if !code.is_empty() {
        code.clone()
    } else if !query_in.is_empty() {
        query_in
    } else {
        title.clone()
    };
    if query.trim().is_empty() {
        return Ok(ok(json!({"ok": false, "error": "缺少查询内容"})));
    }
    let Ok(auth) = emby_auth(&v).await else {
        return Ok(ok(json!({"ok": false, "error": "匹配服务连接失败,请先在设置里测试连接"})));
    };
    let requested_service = json_str(&v, "service");
    let service = if requested_service.is_empty() {
        "emby".to_string()
    } else {
        requested_service.as_str().to_string()
    };
    let encoded = urlencoding::encode(&query);
    let list = format!(
        "{}{}/web/index.html#!/search.html?query={}",
        auth.base, auth.prefix, encoded
    );
    let client = emby_client();
    let url = format!(
        "{}{}/Items?Recursive=true&SearchTerm={}&IncludeItemTypes=Movie,Episode&Limit=20&Fields=Path,ProviderIds,Name&api_key={}",
        auth.base,
        auth.prefix,
        encoded,
        urlencoding::encode(&auth.token)
    );
    let mut hit: Option<(String, String)> = None;
    if let Ok(resp) = client
        .get(&url)
        .header("X-MediaBrowser-Token", &auth.token)
        .send()
        .await
    {
        if resp.status().is_success() {
            let val: Value = resp.json().await.unwrap_or_else(|_| json!({}));
            let items = val
                .get("Items")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();
            let code_low = code.to_lowercase();
            for it in items {
                let id = emby_pick(&it, &["Id", "id"]);
                if id.is_empty() {
                    continue;
                }
                let name = emby_pick(&it, &["Name", "name"]);
                let path = emby_pick(&it, &["Path", "path"]);
                let provider = it.get("ProviderIds").cloned().unwrap_or(Value::Null);
                let provider_text = provider.to_string().to_lowercase();
                let hay = format!(
                    "{} {} {}",
                    name.to_lowercase(),
                    path.to_lowercase(),
                    provider_text
                );
                if !code_low.is_empty() && hay.contains(&code_low) {
                    hit = Some((id, name));
                    break;
                }
                if hit.is_none() {
                    hit = Some((id, name));
                }
            }
        }
    }
    if let Some((id, name)) = hit {
        let details = media_person_page_url(&auth, &id, &service);
        return Ok(ok(json!({
            "ok": true, "id": id, "name": name,
            "details": details, "list": list,
        })));
    }
    Ok(ok(json!({
        "ok": true, "id": "", "name": title,
        "details": "", "list": list,
    })))
}

fn emby_service_label(service: &str) -> &'static str {
    match service {
        "jellyfin" => "Jellyfin",
        "fn" => "飞牛影视",
        "webdav" => "WebDAV",
        _ => "Emby",
    }
}

async fn emby_auth_stored(st: &AppState) -> Result<(EmbyAuth, String), String> {
    let match_cfg = st.state.match_config();
    if match_cfg.get("enabled").and_then(Value::as_bool) == Some(false) {
        return Err("匹配服务未启用".into());
    }
    let raw_service = match_cfg
        .get("service")
        .and_then(Value::as_str)
        .unwrap_or("emby")
        .trim()
        .to_lowercase();
    let service = if raw_service.is_empty() { "emby".to_string() } else { raw_service };
    if service == "webdav" || service == "fn" {
        return Err("内嵌作品列表与播放目前仅支持 Emby / Jellyfin".into());
    }
    let cfg = match_cfg
        .get("svcs")
        .and_then(|svcs| svcs.get(&service))
        .cloned()
        .unwrap_or_else(|| match_cfg.clone());
    if json_str(&cfg, "url").trim().is_empty() {
        return Err(format!(
            "请先在「增强功能 → 匹配服务」里填写 {} 访问地址",
            emby_service_label(&service)
        ));
    }
    let auth = emby_auth(&cfg).await?;
    Ok((auth, service))
}

async fn emby_user_id(auth: &EmbyAuth, preferred: &str) -> Result<String, String> {
    let url = format!(
        "{}{}/Users?api_key={}",
        auth.base,
        auth.prefix,
        urlencoding::encode(&auth.token)
    );
    let resp = emby_client()
        .get(&url)
        .header("X-MediaBrowser-Token", &auth.token)
        .send()
        .await
        .map_err(|e| format!("获取媒体用户失败:{e}"))?;
    if !resp.status().is_success() {
        return Err(format!("获取媒体用户失败:HTTP {}", resp.status().as_u16()));
    }
    let val: Value = resp.json().await.unwrap_or_else(|_| json!([]));
    let arr = val
        .as_array()
        .cloned()
        .or_else(|| val.get("Items").and_then(Value::as_array).cloned())
        .unwrap_or_default();
    let want = preferred.trim().to_lowercase();
    let mut first = String::new();
    for it in &arr {
        let id = emby_pick(it, &["Id", "id"]);
        if id.is_empty() {
            continue;
        }
        if first.is_empty() {
            first = id.clone();
        }
        let name = emby_pick(it, &["Name", "name"]);
        if !want.is_empty() && name.to_lowercase() == want {
            return Ok(id);
        }
    }
    if first.is_empty() {
        Err("媒体服务里没有可用用户".into())
    } else {
        Ok(first)
    }
}

fn emby_stats_path(st: &AppState) -> PathBuf {
    PathBuf::from(cache_dir(st)).join("emby_actor_stats.json")
}

fn emby_update_actor_stat(st: &AppState, name: &str, plays: i64, favorites: i64, works: i64) {
    let name = name.trim();
    if name.is_empty() {
        return;
    }
    let path = emby_stats_path(st);
    let mut root = read_json(&path).unwrap_or_else(|| json!({"version": 1, "actors": {}}));
    if !root.is_object() {
        root = json!({"version": 1, "actors": {}});
    }
    let obj = root.as_object_mut().unwrap();
    let actors = obj
        .entry("actors".to_string())
        .or_insert_with(|| json!({}))
        .as_object_mut();
    let Some(actors) = actors else { return };
    let ent = actors.entry(name.to_string()).or_insert_with(|| json!({}));
    if let Some(e) = ent.as_object_mut() {
        let old_plays = e.get("plays").and_then(Value::as_i64).unwrap_or(0);
        let old_fav = e.get("favorites").and_then(Value::as_i64).unwrap_or(0);
        let old_works = e.get("works").and_then(Value::as_i64).unwrap_or(0);
        e.insert("plays".into(), json!(old_plays.max(plays)));
        e.insert("favorites".into(), json!(old_fav.max(favorites)));
        e.insert("works".into(), json!(old_works.max(works)));
    }
    obj.insert("updated_at".into(), json!(now_secs()));
    if let Some(parent) = path.parent() {
        let _ = std::fs::create_dir_all(parent);
    }
    let _ = write_json(&path, &root);
}

fn emby_item_actor_names(it: &Value) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    if let Some(people) = it.get("People").and_then(Value::as_array) {
        for p in people {
            let typ = p.get("Type").and_then(Value::as_str).unwrap_or("").trim().to_lowercase();
            if !typ.is_empty() && typ != "actor" {
                continue;
            }
            let name = emby_pick(p, &["Name", "name"]);
            if !name.is_empty() && !out.iter().any(|x| x == &name) {
                out.push(name);
            }
        }
    }
    if out.is_empty() {
        if let Some(actors) = it.get("Actors").and_then(Value::as_array) {
            for a in actors {
                let name = a.as_str().map(str::trim).unwrap_or("").to_string();
                if !name.is_empty() && !out.iter().any(|x| x == &name) {
                    out.push(name);
                }
            }
        }
    }
    out
}

async fn emby_actor_stats(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let v = parse_body(&body).unwrap_or_else(|_| json!({}));
    let refresh = bool_from(v.get("refresh"), false);
    let path = emby_stats_path(&st);
    let cached = read_json(&path);
    if !refresh {
        if let Some(c) = &cached {
            let at = c.get("updated_at").and_then(Value::as_i64).unwrap_or(0);
            if at > 0 && now_secs() - at < 300 {
                return Ok(ok(json!({
                    "ok": true, "cached": true, "updated_at": at,
                    "actors": c.get("actors").cloned().unwrap_or_else(|| json!({})),
                    "total_items": c.get("total_items").cloned().unwrap_or(json!(0)),
                    "total_favorites": c.get("total_favorites").cloned().unwrap_or(json!(0)),
                })));
            }
        }
    }
    let (auth, service) = match emby_auth_stored(&st).await {
        Ok(x) => x,
        Err(e) => {
            return Ok(ok(json!({
                "ok": false, "error": e, "actors": {},
                "cached": cached.is_some(),
            })))
        }
    };
    let uid = emby_user_id(&auth, "").await.unwrap_or_default();
    let client = emby_client();
    let mut actors: Map<String, Value> = Map::new();
    let mut start = 0usize;
    let page = 500usize;
    let mut total_items = 0i64;
    let mut total_favorites = 0i64;
    let mut last_err = String::new();
    loop {
        let url = if uid.is_empty() {
            format!(
                "{}{}/Items?Recursive=true&IncludeItemTypes=Movie,Episode&Fields=People,Actors,UserData&StartIndex={}&Limit={}&api_key={}",
                auth.base, auth.prefix, start, page, urlencoding::encode(&auth.token)
            )
        } else {
            format!(
                "{}{}/Users/{}/Items?Recursive=true&IncludeItemTypes=Movie,Episode&Fields=People,Actors,UserData&StartIndex={}&Limit={}&api_key={}",
                auth.base, auth.prefix, urlencoding::encode(&uid), start, page, urlencoding::encode(&auth.token)
            )
        };
        let resp = match client.get(&url).header("X-MediaBrowser-Token", &auth.token).send().await {
            Ok(r) => r,
            Err(e) => {
                last_err = format!("同步收藏/播放次数失败:{e}");
                break;
            }
        };
        if !resp.status().is_success() {
            last_err = format!("同步收藏/播放次数失败:HTTP {}", resp.status().as_u16());
            break;
        }
        let val: Value = resp.json().await.unwrap_or_else(|_| json!({}));
        let items = val.get("Items").and_then(Value::as_array).cloned().unwrap_or_default();
        let total_count = val.get("TotalRecordCount").and_then(Value::as_i64).unwrap_or(0) as usize;
        if items.is_empty() {
            break;
        }
        for it in &items {
            let fav = it.pointer("/UserData/IsFavorite").and_then(Value::as_bool).unwrap_or(false);
            let play = it.pointer("/UserData/PlayCount").and_then(Value::as_i64).unwrap_or(0);
            let names = emby_item_actor_names(it);
            for name in names {
                let ent = actors.entry(name).or_insert_with(|| json!({"plays": 0, "favorites": 0, "works": 0}));
                if let Some(e) = ent.as_object_mut() {
                    let plays = e.get("plays").and_then(Value::as_i64).unwrap_or(0) + play;
                    let favs = e.get("favorites").and_then(Value::as_i64).unwrap_or(0) + if fav { 1 } else { 0 };
                    let works = e.get("works").and_then(Value::as_i64).unwrap_or(0) + 1;
                    e.insert("plays".into(), json!(plays));
                    e.insert("favorites".into(), json!(favs));
                    e.insert("works".into(), json!(works));
                }
            }
            total_items += 1;
            if fav {
                total_favorites += 1;
            }
        }
        start += items.len();
        if items.len() < page || (total_count > 0 && start >= total_count) || start >= 20000 {
            break;
        }
    }
    let payload = json!({
        "version": 1,
        "service": service,
        "updated_at": now_secs(),
        "actors": Value::Object(actors.clone()),
        "total_items": total_items,
        "total_favorites": total_favorites,
    });
    if let Some(parent) = path.parent() {
        let _ = std::fs::create_dir_all(parent);
    }
    let _ = write_json(&path, &payload);
    st.actors.invalidate_actors_cache();
    Ok(ok(json!({
        "ok": true, "cached": false, "synced": true, "updated_at": now_secs(),
        "actors": Value::Object(actors), "total_items": total_items,
        "total_favorites": total_favorites, "service": service,
        "note": last_err,
    })))
}

fn fmt_runtime_text(secs: i64) -> String {
    if secs <= 0 {
        return String::new();
    }
    let h = secs / 3600;
    let m = (secs % 3600) / 60;
    let s = secs % 60;
    if h > 0 {
        format!("{h}:{m:02}:{s:02}")
    } else {
        format!("{m}:{s:02}")
    }
}

fn emby_item_json(it: &Value) -> Value {
    let id = emby_pick(it, &["Id", "id"]);
    let name = emby_pick(it, &["Name", "name"]);
    let series_name = emby_pick(it, &["SeriesName", "seriesName"]);
    let overview = emby_pick(it, &["Overview", "overview"]);
    let year = it.get("ProductionYear").and_then(Value::as_i64).unwrap_or(0);
    let premiere = emby_pick(it, &["PremiereDate", "premiereDate"]);
    let runtime_ticks = it.get("RunTimeTicks").and_then(Value::as_i64).unwrap_or(0);
    let runtime_secs = if runtime_ticks > 0 { runtime_ticks / 10_000_000 } else { 0 };
    let media_sources = it.get("MediaSources").and_then(Value::as_array);
    let first_source = media_sources.and_then(|a| a.first());
    let streams = first_source
        .and_then(|m| m.get("MediaStreams"))
        .and_then(Value::as_array)
        .or_else(|| it.get("MediaStreams").and_then(Value::as_array));
    let mut width = it.get("Width").and_then(Value::as_i64).unwrap_or(0);
    let mut height = it.get("Height").and_then(Value::as_i64).unwrap_or(0);
    let mut video_codec = emby_pick(it, &["VideoCodec", "videoCodec"]);
    let mut audio_codec = emby_pick(it, &["AudioCodec", "audioCodec"]);
    if let Some(ss) = streams {
        for st in ss {
            let typ = st.get("Type").and_then(Value::as_str).unwrap_or("");
            if typ.eq_ignore_ascii_case("Video") && width == 0 && height == 0 {
                width = st.get("Width").and_then(Value::as_i64).unwrap_or(0);
                height = st.get("Height").and_then(Value::as_i64).unwrap_or(0);
                if video_codec.is_empty() {
                    video_codec = emby_pick(st, &["Codec", "codec"]);
                }
            } else if typ.eq_ignore_ascii_case("Audio") && audio_codec.is_empty() {
                audio_codec = emby_pick(st, &["Codec", "codec"]);
            }
        }
    }
    if width == 0 {
        width = first_source
            .and_then(|m| m.get("Width"))
            .and_then(Value::as_i64)
            .unwrap_or(0);
    }
    if height == 0 {
        height = first_source
            .and_then(|m| m.get("Height"))
            .and_then(Value::as_i64)
            .unwrap_or(0);
    }
    let resolution = if height >= 2000 || width >= 3800 {
        "4K".to_string()
    } else if height >= 1000 || width >= 1900 {
        "1080p".to_string()
    } else if height >= 700 || width >= 1200 {
        "720p".to_string()
    } else if height > 0 {
        format!("{height}p")
    } else {
        String::new()
    };
    let resolution_label = if width > 0 && height > 0 {
        format!("{resolution} · {width}×{height}")
    } else {
        resolution.clone()
    };
    let container = emby_pick(it, &["Container", "container"]);
    let container = if container.is_empty() {
        first_source
            .and_then(|m| m.get("Container"))
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string()
    } else {
        container
    };
    let bitrate = it.get("BitRate").and_then(Value::as_i64).unwrap_or(0);
    let rating = it.get("CommunityRating").and_then(Value::as_f64).unwrap_or(0.0);
    let official_rating = emby_pick(it, &["OfficialRating", "officialRating"]);
    let play_count = it.pointer("/UserData/PlayCount").and_then(Value::as_i64).unwrap_or(0);
    let is_favorite = it.pointer("/UserData/IsFavorite").and_then(Value::as_bool).unwrap_or(false);
    let played = it.pointer("/UserData/Played").and_then(Value::as_bool).unwrap_or(false);
    let position_ticks = it.pointer("/UserData/PlaybackPositionTicks").and_then(Value::as_i64).unwrap_or(0);
    let added_at = emby_pick(it, &["DateCreated", "dateCreated"]);
    let index_number = it.get("IndexNumber").and_then(Value::as_i64).unwrap_or(0);
    let parent_index = it.get("ParentIndexNumber").and_then(Value::as_i64).unwrap_or(0);
    let image_tag = it
        .pointer("/ImageTags/Primary")
        .and_then(Value::as_str)
        .unwrap_or("");
    let mut image_url = String::new();
    if !id.is_empty() {
        image_url = format!(
            "/api/emby/img?id={}&type=Primary&w=360{}",
            urlencoding::encode(&id),
            if image_tag.is_empty() { String::new() } else { format!("&tag={}", urlencoding::encode(image_tag)) }
        );
    }
    let backdrop_tag = it
        .pointer("/BackdropImageTags/0")
        .and_then(Value::as_str)
        .unwrap_or("");
    let backdrop_url = if !id.is_empty() && !backdrop_tag.is_empty() {
        format!(
            "/api/emby/img?id={}&type=Backdrop&w=900&tag={}",
            urlencoding::encode(&id),
            urlencoding::encode(backdrop_tag)
        )
    } else {
        String::new()
    };
    let mut display_name = name.clone();
    if !series_name.is_empty() && !name.to_lowercase().starts_with(&series_name.to_lowercase()) {
        display_name = format!("{series_name} - {name}");
    }
    let genres: Vec<String> = it
        .get("Genres")
        .and_then(Value::as_array)
        .map(|a| a.iter().filter_map(Value::as_str).map(str::to_string).collect())
        .unwrap_or_default();
    let actors: Vec<String> = emby_item_actor_names(it);
    json!({
        "id": id,
        "name": display_name,
        "genres": genres,
        "actors": actors,
        "raw_name": name,
        "series_name": series_name,
        "overview": overview,
        "year": year,
        "premiere": premiere,
        "runtime_secs": runtime_secs,
        "duration": fmt_runtime_text(runtime_secs),
        "width": width,
        "height": height,
        "resolution": resolution,
        "resolution_label": resolution_label,
        "container": container,
        "video_codec": video_codec,
        "audio_codec": audio_codec,
        "bitrate": bitrate,
        "rating": rating,
        "official_rating": official_rating,
        "play_count": play_count,
        "is_favorite": is_favorite,
        "played": played,
        "position_ticks": position_ticks,
        "added_at": added_at,
        "season": parent_index,
        "episode": index_number,
        "path": emby_pick(it, &["Path", "path"]),
        "image_url": image_url,
        "backdrop_url": backdrop_url,
    })
}

async fn emby_actor_works(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let v = parse_body(&body)?;
    let name = json_str(&v, "name");
    if name.is_empty() {
        return Ok(ok(json!({"ok": false, "error": "缺少演员名"})));
    }
    let (auth, service) = match emby_auth_stored(&st).await {
        Ok(x) => x,
        Err(e) => return Ok(ok(json!({"ok": false, "error": e, "name": name, "items": []}))),
    };
    let uid = emby_user_id(&auth, "").await.unwrap_or_default();
    let (person_id, matched_name) = match emby_find_person(&auth, &name).await {
        Ok(hit) => hit,
        Err(e) => {
            return Ok(ok(json!({
                "ok": false, "error": e, "name": name, "items": [],
                "service": service, "label": emby_service_label(&service),
            })))
        }
    };
    let fields = "Overview,ProductionYear,PremiereDate,RunTimeTicks,MediaSources,MediaStreams,Path,ProviderIds,UserData,ImageTags,BackdropImageTags,CommunityRating,OfficialRating,Container,Width,Height,VideoCodec,AudioCodec,BitRate,IndexNumber,ParentIndexNumber,SeriesName,DateCreated,Genres,People,Actors";
    let url = if uid.is_empty() {
        format!(
            "{}{}/Items?Recursive=true&PersonIds={}&IncludeItemTypes=Movie,Episode&Fields={}&SortBy=DateCreated&SortOrder=Descending&Limit=300&api_key={}",
            auth.base, auth.prefix, urlencoding::encode(&person_id), fields, urlencoding::encode(&auth.token)
        )
    } else {
        format!(
            "{}{}/Users/{}/Items?Recursive=true&PersonIds={}&IncludeItemTypes=Movie,Episode&Fields={}&SortBy=DateCreated&SortOrder=Descending&Limit=300&api_key={}",
            auth.base, auth.prefix, urlencoding::encode(&uid), urlencoding::encode(&person_id), fields, urlencoding::encode(&auth.token)
        )
    };
    let resp = emby_client()
        .get(&url)
        .header("X-MediaBrowser-Token", &auth.token)
        .send()
        .await;
    let val: Value = match resp {
        Ok(r) if r.status().is_success() => r.json().await.unwrap_or_else(|_| json!({})),
        Ok(r) => {
            return Ok(ok(json!({
                "ok": false, "error": format!("获取演员作品失败:HTTP {}", r.status().as_u16()),
                "name": matched_name, "items": [], "service": service,
                "label": emby_service_label(&service),
            })))
        }
        Err(e) => {
            return Ok(ok(json!({
                "ok": false, "error": format!("获取演员作品失败:{e}"),
                "name": matched_name, "items": [], "service": service,
                "label": emby_service_label(&service),
            })))
        }
    };
    let raw_items = val.get("Items").and_then(Value::as_array).cloned().unwrap_or_default();
    let mut items: Vec<Value> = raw_items
        .iter()
        .map(|it| {
            let mut j = emby_item_json(it);
            let iid = j.get("id").and_then(Value::as_str).unwrap_or("").to_string();
            if !iid.is_empty() {
                j["web_url"] = json!(media_person_page_url(&auth, &iid, &service));
            }
            j
        })
        .collect();
    let total = val.get("TotalRecordCount").and_then(Value::as_i64).unwrap_or(items.len() as i64);
    let plays: i64 = items.iter().map(|it| it.get("play_count").and_then(Value::as_i64).unwrap_or(0)).sum();
    let favorites: i64 = items.iter().filter(|it| it.get("is_favorite").and_then(Value::as_bool).unwrap_or(false)).count() as i64;
    let works = items.len() as i64;
    emby_update_actor_stat(&st, &matched_name, plays, favorites, works);
    if matched_name != name {
        emby_update_actor_stat(&st, &name, plays, favorites, works);
    }
    let mut actor = json!({"name": matched_name, "id": person_id});
    if let Some(obj) = actor.as_object_mut() {
        let fields = st.actors.profile_fields_for(&matched_name);
        for (k, val) in fields {
            obj.insert(k, val);
        }
    }
    Ok(ok(json!({
        "ok": true, "name": matched_name, "actor": actor, "items": items, "total": total,
        "stats": {"plays": plays, "favorites": favorites, "works": works},
        "service": service, "label": emby_service_label(&service),
    })))
}

fn emby_fields() -> &'static str {
    "Overview,ProductionYear,PremiereDate,RunTimeTicks,MediaSources,MediaStreams,Path,ProviderIds,UserData,ImageTags,BackdropImageTags,CommunityRating,OfficialRating,Container,Width,Height,VideoCodec,AudioCodec,BitRate,IndexNumber,ParentIndexNumber,SeriesName,DateCreated,Genres,People,Actors"
}

fn emby_items_with_web_url(items: &[Value], auth: &EmbyAuth, service: &str) -> Vec<Value> {
    items
        .iter()
        .map(|it| {
            let mut j = emby_item_json(it);
            let iid = j.get("id").and_then(Value::as_str).unwrap_or("").to_string();
            if !iid.is_empty() {
                j["web_url"] = json!(media_person_page_url(auth, &iid, service));
            }
            j
        })
        .collect()
}

/// 读取 Emby / Jellyfin 媒体库（favorite_only=true 时只返回当前用户收藏的影片/剧集）。
async fn emby_library_items(st: &Arc<AppState>, favorite_only: bool) -> Value {
    let (auth, service) = match emby_auth_stored(st).await {
        Ok(x) => x,
        Err(e) => return json!({"ok": false, "error": e, "items": [], "total": 0}),
    };
    let uid = emby_user_id(&auth, "").await.unwrap_or_default();
    let fields = emby_fields();
    let client = emby_client();
    let build_url = |with_filter: bool| -> String {
        let base_path = if uid.is_empty() {
            format!("{}{}/Items", auth.base, auth.prefix)
        } else {
            format!(
                "{}{}/Users/{}/Items",
                auth.base,
                auth.prefix,
                urlencoding::encode(&uid)
            )
        };
        let mut url = format!(
            "{}?Recursive=true&IncludeItemTypes=Movie,Episode&Fields={}&SortBy=DateCreated&SortOrder=Descending&Limit=500&api_key={}",
            base_path,
            fields,
            urlencoding::encode(&auth.token)
        );
        if with_filter {
            url.push_str("&Filters=IsFavorite");
        }
        url
    };
    let mut raw_items: Vec<Value> = Vec::new();
    let mut total = 0i64;
    let mut last_err = String::new();
    // 收藏页优先让服务端按收藏过滤；某些老版本/代理不支持 Filters 时回退到全量查询后本地过滤。
    let attempts: Vec<bool> = if favorite_only {
        vec![true, false]
    } else {
        vec![false]
    };
    for with_filter in attempts {
        let resp = client
            .get(build_url(with_filter))
            .header("X-MediaBrowser-Token", &auth.token)
            .send()
            .await;
        match resp {
            Ok(r) if r.status().is_success() => {
                let val: Value = r.json().await.unwrap_or_else(|_| json!({}));
                let items = val
                    .get("Items")
                    .and_then(Value::as_array)
                    .cloned()
                    .unwrap_or_default();
                let count = val
                    .get("TotalRecordCount")
                    .and_then(Value::as_i64)
                    .unwrap_or(items.len() as i64);
                if favorite_only && with_filter && items.is_empty() {
                    // 服务端可能未实现 Filters，继续走全量回退
                    last_err.clear();
                    continue;
                }
                raw_items = items;
                total = count;
                if !favorite_only {
                    last_err.clear();
                }
                if favorite_only && !with_filter {
                    last_err.clear();
                }
                break;
            }
            Ok(r) => {
                last_err = if favorite_only {
                    format!("获取收藏失败:HTTP {}", r.status().as_u16())
                } else {
                    format!("获取媒体库失败:HTTP {}", r.status().as_u16())
                };
            }
            Err(e) => {
                last_err = if favorite_only {
                    format!("获取收藏失败:{e}")
                } else {
                    format!("获取媒体库失败:{e}")
                };
            }
        }
    }
    let mut items = emby_items_with_web_url(&raw_items, &auth, &service);
    if favorite_only {
        items.retain(|it| it.get("is_favorite").and_then(Value::as_bool).unwrap_or(false));
    }
    let total = if total > 0 {
        total.min(items.len() as i64)
    } else {
        items.len() as i64
    };
    json!({
        "ok": true, "items": items, "total": total,
        "service": service, "label": emby_service_label(&service),
        "note": last_err,
    })
}

/// 收藏页：读取当前媒体用户收藏的影片/剧集（Emby / Jellyfin）。
async fn emby_favorites(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let _ = parse_body(&body).unwrap_or_else(|_| json!({}));
    Ok(ok(emby_library_items(&st, true).await))
}

/// 媒体页：读取 Emby / Jellyfin 媒体库全部影片/剧集（类似 Emby 视频播放页列表）。
async fn emby_library(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let _ = parse_body(&body).unwrap_or_else(|_| json!({}));
    Ok(ok(emby_library_items(&st, false).await))
}

async fn emby_image(
    State(st): State<Arc<AppState>>,
    Query(q): Query<HashMap<String, String>>,
) -> Response {
    let id = q.get("id").cloned().unwrap_or_default();
    if id.trim().is_empty() {
        return (StatusCode::BAD_REQUEST, "缺少 id").into_response();
    }
    let kind = q.get("type").cloned().unwrap_or_else(|| "Primary".to_string());
    let kind = match kind.as_str() {
        "Backdrop" => "Backdrop",
        "Thumb" => "Thumb",
        "Logo" => "Logo",
        _ => "Primary",
    };
    let w = q
        .get("w")
        .and_then(|v| v.parse::<i64>().ok())
        .unwrap_or(320)
        .clamp(40, 1600);
    let Ok((auth, _)) = emby_auth_stored(&st).await else {
        return (StatusCode::NOT_FOUND, "匹配服务未连接").into_response();
    };
    let url = format!(
        "{}{}/Items/{}/Images/{}?maxWidth={}&quality=80&api_key={}",
        auth.base,
        auth.prefix,
        urlencoding::encode(&id),
        kind,
        w,
        urlencoding::encode(&auth.token)
    );
    let resp = match emby_client()
        .get(&url)
        .header("X-MediaBrowser-Token", &auth.token)
        .send()
        .await
    {
        Ok(r) if r.status().is_success() => r,
        _ => return (StatusCode::NOT_FOUND, "图片不存在").into_response(),
    };
    let ct = resp
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .filter(|v| v.starts_with("image/"))
        .unwrap_or("image/jpeg")
        .to_string();
    let Ok(bytes) = resp.bytes().await else {
        return (StatusCode::BAD_GATEWAY, "图片读取失败").into_response();
    };
    let mut out = Response::new(Body::from(bytes));
    *out.status_mut() = StatusCode::OK;
    let headers = out.headers_mut();
    if let Ok(v) = HeaderValue::from_str(&ct) {
        headers.insert(header::CONTENT_TYPE, v);
    }
    headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("public, max-age=86400"));
    out
}

fn emby_hls_proxy_url(raw: &str, base: &reqwest::Url) -> String {
    let Ok(mut u) = base.join(raw.trim()) else {
        return raw.to_string();
    };
    let pairs: Vec<(String, String)> = u
        .query_pairs()
        .filter(|(k, _)| k != "api_key")
        .map(|(k, v)| (k.into_owned(), v.into_owned()))
        .collect();
    u.set_query(None);
    if !pairs.is_empty() {
        let mut qp = u.query_pairs_mut();
        for (k, v) in pairs {
            qp.append_pair(&k, &v);
        }
    }
    let encoded = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(u.as_str());
    format!("/api/emby/hls/proxy?u={encoded}")
}

/// 重写 m3u8 里的 URI="..." 属性（#EXT-X-KEY / #EXT-X-MEDIA / #EXT-X-MAP 等）
fn rewrite_uri_attrs(line: &str, base: &reqwest::Url) -> String {
    let mut out = String::new();
    let mut rest = line;
    while let Some(idx) = rest.find("URI=\"") {
        let cut = idx + 5;
        out.push_str(&rest[..cut]);
        let after = &rest[cut..];
        match after.find('"') {
            Some(endq) => {
                let raw = &after[..endq];
                out.push_str(&emby_hls_proxy_url(raw, base));
                out.push('"');
                rest = &after[endq + 1..];
            }
            None => {
                out.push_str(after);
                rest = "";
            }
        }
    }
    out.push_str(rest);
    out
}

/// 把上游 HLS 播放列表里所有地址改成经由 Ark 代理（浏览器只访问 Ark 同源地址，
/// 避免内网 Emby 不可达、自签证书、api_key 暴露等跨域问题）。
fn rewrite_playlist(text: &str, base: &reqwest::Url) -> String {
    let mut out = String::new();
    for raw_line in text.lines() {
        let line = raw_line.trim_end_matches('\r');
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        if trimmed.starts_with('#') {
            out.push_str(&rewrite_uri_attrs(line, base));
            out.push('\n');
        } else {
            out.push_str(&emby_hls_proxy_url(trimmed, base));
            out.push('\n');
        }
    }
    out
}

/// 读取媒体条目的 PlaybackInfo，返回首个 MediaSource 的 Id 与 Container。
async fn emby_playback_source(auth: &EmbyAuth, id: &str) -> (String, String) {
    let client = emby_media_client();
    let info_url = format!(
        "{}{}/Items/{}/PlaybackInfo?api_key={}",
        auth.base,
        auth.prefix,
        urlencoding::encode(id),
        urlencoding::encode(&auth.token)
    );
    let mut media_source_id = id.to_string();
    let mut container = String::new();
    if let Ok(resp) = client
        .get(&info_url)
        .header("X-MediaBrowser-Token", &auth.token)
        .send()
        .await
    {
        if resp.status().is_success() {
            let info: Value = resp.json().await.unwrap_or_else(|_| json!({}));
            if let Some(first) = info
                .get("MediaSources")
                .and_then(Value::as_array)
                .and_then(|a| a.first())
            {
                let msid = emby_pick(first, &["Id", "id"]);
                if !msid.is_empty() {
                    media_source_id = msid;
                }
                container = emby_pick(first, &["Container", "container"]);
            }
        }
    }
    (media_source_id, container)
}

/// 构造 Emby 原始文件直链（Static=true）：不在 Emby 端转码，由浏览器自行解码。
fn emby_direct_stream_url(auth: &EmbyAuth, id: &str, media_source_id: &str) -> String {
    let session_id = format!("ark-{}", &uuid::Uuid::new_v4().to_string()[..12]);
    format!(
        "{}{}/Videos/{}/stream?Static=true&MediaSourceId={}&api_key={}&DeviceId=ark-push-web&PlaySessionId={}",
        auth.base,
        auth.prefix,
        urlencoding::encode(id),
        urlencoding::encode(media_source_id),
        urlencoding::encode(&auth.token),
        urlencoding::encode(&session_id)
    )
}

async fn emby_play_playlist(
    State(st): State<Arc<AppState>>,
    Path(id): Path<String>,
    Query(q): Query<HashMap<String, String>>,
) -> Response {
    let mode = q
        .get("mode")
        .map(|s| s.trim().to_ascii_lowercase())
        .unwrap_or_default();
    if mode == "hls" {
        return emby_play_hls(st, id, q).await;
    }
    let id = id.trim().to_string();
    if id.is_empty() {
        return (StatusCode::BAD_REQUEST, "缺少媒体 id").into_response();
    }
    let (auth, _) = match emby_auth_stored(&st).await {
        Ok(x) => x,
        Err(e) => return (StatusCode::BAD_REQUEST, e).into_response(),
    };
    let (media_source_id, _container) = emby_playback_source(&auth, &id).await;
    let url = emby_direct_stream_url(&auth, &id, &media_source_id);
    let mut out = Response::new(Body::empty());
    *out.status_mut() = StatusCode::FOUND;
    let headers = out.headers_mut();
    match HeaderValue::from_str(&url) {
        Ok(v) => {
            headers.insert(header::LOCATION, v);
        }
        Err(_) => return (StatusCode::INTERNAL_SERVER_ERROR, "直链地址无效").into_response(),
    }
    headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    headers.insert("X-Ark-Play-Mode", HeaderValue::from_static("direct-302"));
    out
}

/// 同源 302 直连兜底：由 Ark 代理原始文件字节（支持 Range），仍然不转码，由浏览器本地解码。
async fn emby_direct_stream(
    State(st): State<Arc<AppState>>,
    Path(id): Path<String>,
    req_headers: HeaderMap,
) -> Response {
    let id = id.trim().to_string();
    if id.is_empty() {
        return (StatusCode::BAD_REQUEST, "缺少媒体 id").into_response();
    }
    let (auth, _) = match emby_auth_stored(&st).await {
        Ok(x) => x,
        Err(e) => return (StatusCode::BAD_REQUEST, e).into_response(),
    };
    let (media_source_id, _container) = emby_playback_source(&auth, &id).await;
    let url = emby_direct_stream_url(&auth, &id, &media_source_id);
    let client = emby_media_client();
    let mut req = client
        .get(url)
        .header("X-MediaBrowser-Token", &auth.token);
    if let Some(range) = req_headers.get(header::RANGE) {
        if let Ok(v) = range.to_str() {
            req = req.header(header::RANGE, v);
        }
    }
    if let Some(if_range) = req_headers.get(header::IF_RANGE) {
        if let Ok(v) = if_range.to_str() {
            req = req.header(header::IF_RANGE, v);
        }
    }
    let resp = match req.send().await {
        Ok(r) => r,
        Err(e) => return (StatusCode::BAD_GATEWAY, format!("直连媒体失败:{e}")).into_response(),
    };
    let status = resp.status();
    if !(status.is_success() || status == StatusCode::PARTIAL_CONTENT || status == StatusCode::NOT_MODIFIED) {
        return (
            StatusCode::BAD_GATEWAY,
            format!("直连媒体失败:HTTP {}", status.as_u16()),
        )
            .into_response();
    }
    let mut out_headers = HeaderMap::new();
    for name in [
        header::CONTENT_TYPE,
        header::CONTENT_RANGE,
        header::ACCEPT_RANGES,
        header::CONTENT_LENGTH,
        header::LAST_MODIFIED,
        header::ETAG,
    ] {
        if let Some(v) = resp.headers().get(&name) {
            out_headers.insert(name.clone(), v.clone());
        }
    }
    if !out_headers.contains_key(header::ACCEPT_RANGES) {
        out_headers.insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));
    }
    out_headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    let mut out = Response::new(Body::from_stream(resp.bytes_stream()));
    *out.status_mut() = status;
    *out.headers_mut() = out_headers;
    out
}

async fn emby_play_hls(
    st: Arc<AppState>,
    id: String,
    q: HashMap<String, String>,
) -> Response {
    let id = id.trim().to_string();
    if id.is_empty() {
        return (StatusCode::BAD_REQUEST, "缺少媒体 id").into_response();
    }
    let (auth, _) = match emby_auth_stored(&st).await {
        Ok(x) => x,
        Err(e) => return (StatusCode::BAD_REQUEST, e).into_response(),
    };
    let client = emby_media_client();
    let (media_source_id, _container) = emby_playback_source(&auth, &id).await;
    let session_id = format!("ark-{}", &uuid::Uuid::new_v4().to_string()[..12]);
    let start_ticks = q
        .get("start_ticks")
        .and_then(|v| v.parse::<i64>().ok())
        .unwrap_or(0)
        .max(0);
    let mut master = format!(
        "{}{}/Videos/{}/master.m3u8?MediaSourceId={}&api_key={}&DeviceId=ark-push-web&PlaySessionId={}&VideoCodec=h264&AudioCodec=aac&TranscodingContainer=ts&TranscodingProtocol=hls&SegmentContainer=ts&MinSegments=1&BreakOnNonKeyFrames=true&AllowVideoStreamCopy=true&AllowAudioStreamCopy=true&MaxAudioChannels=2",
        auth.base,
        auth.prefix,
        urlencoding::encode(&id),
        urlencoding::encode(&media_source_id),
        urlencoding::encode(&auth.token),
        urlencoding::encode(&session_id)
    );
    if start_ticks > 0 {
        master.push_str(&format!("&StartTimeTicks={start_ticks}"));
    }
    let resp = match client
        .get(&master)
        .header("X-MediaBrowser-Token", &auth.token)
        .send()
        .await
    {
        Ok(r) => r,
        Err(e) => return (StatusCode::BAD_GATEWAY, format!("连接媒体服务失败:{e}")).into_response(),
    };
    let final_url = resp.url().clone();
    let status = resp.status();
    let text = resp.text().await.unwrap_or_default();
    if !status.is_success() {
        return (
            StatusCode::BAD_GATEWAY,
            format!(
                "媒体服务转码失败:HTTP {} {}",
                status.as_u16(),
                text.chars().take(240).collect::<String>()
            ),
        )
            .into_response();
    }
    let base = if final_url.scheme() == "http" || final_url.scheme() == "https" {
        final_url
    } else if let Ok(u) = reqwest::Url::parse(&master) {
        u
    } else {
        return (StatusCode::INTERNAL_SERVER_ERROR, "播放地址解析失败").into_response();
    };
    let body = rewrite_playlist(&text, &base);
    let mut out = Response::new(Body::from(body));
    *out.status_mut() = StatusCode::OK;
    let headers = out.headers_mut();
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/vnd.apple.mpegurl"),
    );
    headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    out
}

async fn emby_hls_proxy(
    State(st): State<Arc<AppState>>,
    Query(q): Query<HashMap<String, String>>,
    req_headers: HeaderMap,
) -> Response {
    let raw = q.get("u").cloned().unwrap_or_default();
    let Ok(bytes) = base64::engine::general_purpose::URL_SAFE_NO_PAD.decode(raw.trim()) else {
        return (StatusCode::BAD_REQUEST, "无效的播放地址").into_response();
    };
    let Ok(decoded) = String::from_utf8(bytes) else {
        return (StatusCode::BAD_REQUEST, "无效的播放地址").into_response();
    };
    let (auth, _) = match emby_auth_stored(&st).await {
        Ok(x) => x,
        Err(e) => return (StatusCode::BAD_REQUEST, e).into_response(),
    };
    let Some(base) = reqwest::Url::parse(&emby_base(&auth.base)).ok() else {
        return (StatusCode::INTERNAL_SERVER_ERROR, "媒体服务地址无效").into_response();
    };
    let Ok(mut url) = reqwest::Url::parse(&decoded) else {
        return (StatusCode::BAD_REQUEST, "无效的播放地址").into_response();
    };
    if url.scheme() != "http" && url.scheme() != "https" {
        return (StatusCode::BAD_REQUEST, "无效的播放地址").into_response();
    }
    if url.host_str() != base.host_str()
        || url.port_or_known_default() != base.port_or_known_default()
    {
        return (StatusCode::BAD_REQUEST, "播放地址不在媒体服务范围内").into_response();
    }
    let pairs: Vec<(String, String)> = url
        .query_pairs()
        .filter(|(k, _)| k != "api_key")
        .map(|(k, v)| (k.into_owned(), v.into_owned()))
        .collect();
    url.set_query(None);
    {
        let mut qp = url.query_pairs_mut();
        for (k, v) in pairs {
            qp.append_pair(&k, &v);
        }
        qp.append_pair("api_key", &auth.token);
    }
    let client = emby_media_client();
    let mut req = client
        .get(url.clone())
        .header("X-MediaBrowser-Token", &auth.token);
    if let Some(range) = req_headers.get(header::RANGE) {
        if let Ok(v) = range.to_str() {
            req = req.header(header::RANGE, v);
        }
    }
    let resp = match req.send().await {
        Ok(r) => r,
        Err(e) => return (StatusCode::BAD_GATEWAY, format!("媒体流代理失败:{e}")).into_response(),
    };
    let status = resp.status();
    let content_type = resp
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("application/octet-stream")
        .to_lowercase();
    let is_playlist = content_type.contains("mpegurl") || url.path().to_lowercase().ends_with(".m3u8");
    if is_playlist {
        if !status.is_success() {
            return (
                StatusCode::BAD_GATEWAY,
                format!("媒体播放列表获取失败:HTTP {}", status.as_u16()),
            )
                .into_response();
        }
        let text = resp.text().await.unwrap_or_default();
        let body = rewrite_playlist(&text, &url);
        let mut out = Response::new(Body::from(body));
        *out.status_mut() = StatusCode::OK;
        out.headers_mut().insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/vnd.apple.mpegurl"),
        );
        out.headers_mut()
            .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
        return out;
    }
    let mut out_headers = HeaderMap::new();
    for name in [
        header::CONTENT_TYPE,
        header::CONTENT_RANGE,
        header::ACCEPT_RANGES,
        header::CONTENT_LENGTH,
    ] {
        if let Some(v) = resp.headers().get(&name) {
            out_headers.insert(name.clone(), v.clone());
        }
    }
    let mut out = Response::new(Body::from_stream(resp.bytes_stream()));
    *out.status_mut() = status;
    *out.headers_mut() = out_headers;
    out
}

async fn emby_favorite(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let v = parse_body(&body)?;
    let id = json_str(&v, "id");
    if id.is_empty() {
        return Ok(ok(json!({"ok": false, "error": "缺少媒体 id"})));
    }
    let favorite = bool_from(v.get("favorite"), true);
    let (auth, _) = match emby_auth_stored(&st).await {
        Ok(x) => x,
        Err(e) => return Ok(ok(json!({"ok": false, "error": e}))),
    };
    let uid = match emby_user_id(&auth, "").await {
        Ok(x) => x,
        Err(e) => return Ok(ok(json!({"ok": false, "error": e}))),
    };
    let url = format!(
        "{}{}/Users/{}/FavoriteItems/{}?api_key={}",
        auth.base,
        auth.prefix,
        urlencoding::encode(&uid),
        urlencoding::encode(&id),
        urlencoding::encode(&auth.token)
    );
    let client = emby_client();
    let resp = if favorite {
        client.post(&url).header("X-MediaBrowser-Token", &auth.token).send().await
    } else {
        client.delete(&url).header("X-MediaBrowser-Token", &auth.token).send().await
    };
    match resp {
        Ok(r) if r.status().is_success() => Ok(ok(json!({
            "ok": true, "id": id, "is_favorite": favorite,
        }))),
        Ok(r) => Ok(ok(json!({
            "ok": false, "error": format!("收藏操作失败:HTTP {}", r.status().as_u16()),
        }))),
        Err(e) => Ok(ok(json!({"ok": false, "error": format!("收藏操作失败:{e}")}))),
    }
}

async fn emby_played(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let v = parse_body(&body)?;
    let id = json_str(&v, "id");
    if id.is_empty() {
        return Ok(ok(json!({"ok": false, "error": "缺少媒体 id"})));
    }
    let (auth, _) = match emby_auth_stored(&st).await {
        Ok(x) => x,
        Err(e) => return Ok(ok(json!({"ok": false, "error": e}))),
    };
    let uid = match emby_user_id(&auth, "").await {
        Ok(x) => x,
        Err(e) => return Ok(ok(json!({"ok": false, "error": e}))),
    };
    let url = format!(
        "{}{}/Users/{}/PlayedItems/{}?api_key={}",
        auth.base,
        auth.prefix,
        urlencoding::encode(&uid),
        urlencoding::encode(&id),
        urlencoding::encode(&auth.token)
    );
    match emby_client()
        .post(&url)
        .header("X-MediaBrowser-Token", &auth.token)
        .send()
        .await
    {
        Ok(r) if r.status().is_success() => Ok(ok(json!({"ok": true, "id": id}))),
        Ok(r) => Ok(ok(json!({
            "ok": false, "error": format!("标记已播放失败:HTTP {}", r.status().as_u16()),
        }))),
        Err(e) => Ok(ok(json!({"ok": false, "error": format!("标记已播放失败:{e}")}))),
    }
}

async fn emby_count(State(_st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let v = parse_body(&body)?;
    let name = json_str(&v, "name");
    if name.is_empty() {
        return Ok(ok(json!({"ok": false, "error": "缺少演员名", "name": name, "count": 0})));
    }
    let Ok(auth) = emby_auth(&v).await else {
        return Ok(ok(json!({"ok": false, "error": "匹配服务未连接", "name": name, "count": 0})));
    };
    let Ok((id, _)) = emby_find_person(&auth, &name).await else {
        return Ok(ok(json!({"ok": true, "name": name, "count": 0})));
    };
    let count = emby_person_library_count(&auth, &id).await;
    Ok(ok(json!({"ok": true, "name": name, "count": count})))
}

fn media_actor_facts(overview: &str, premiere: &str, year: i64) -> String {
    let text = overview.split_whitespace().collect::<Vec<_>>().join(" ");
    if !text.is_empty() {
        let short: String = text.chars().take(140).collect();
        return if short.len() < text.len() { format!("{short}…") } else { short };
    }
    let mut parts = Vec::new();
    if !premiere.trim().is_empty() {
        let date: String = premiere.trim().chars().take(10).collect();
        parts.push(format!("出生 {date}"));
    }
    if year > 0 {
        parts.push(format!("{year} 年"));
    }
    parts.join(" · ")
}

fn media_actor_age(premiere: &str, year: i64) -> Option<i64> {
    if let Some(age) = crate::actors::age_from_birthday(premiere) {
        if (1..=120).contains(&age) {
            return Some(age);
        }
    }
    if year > 0 {
        if let Ok(now_year) = chrono::Local::now().format("%Y").to_string().parse::<i64>() {
            let age = now_year - year;
            if (1..=120).contains(&age) {
                return Some(age);
            }
        }
    }
    None
}

async fn media_actor_item(auth: &EmbyAuth, name: &str, service: &str) -> (String, Value) {
    let (item, matched_name) = match emby_find_person_item(auth, name).await {
        Ok(hit) => hit,
        Err(_) => return (name.to_string(), json!({"found": false})),
    };
    let id = emby_pick(&item, &["Id", "id"]);
    if id.is_empty() {
        return (name.to_string(), json!({"found": false}));
    }
    let overview = emby_pick(&item, &["Overview", "overview"]);
    let premiere = emby_pick(&item, &["PremiereDate", "premiereDate"]);
    let year = item.get("ProductionYear").and_then(Value::as_i64).unwrap_or(0);
    let facts = media_actor_facts(&overview, &premiere, year);
    let image_tag = item
        .pointer("/ImageTags/Primary")
        .and_then(Value::as_str)
        .or_else(|| item.get("PrimaryImageTag").and_then(Value::as_str))
        .unwrap_or("")
        .to_string();
    let mut image_url = String::new();
    if !image_tag.is_empty() {
        let url = format!(
            "{}{}/Items/{}/Images/Primary?maxWidth=240&quality=65&api_key={}",
            auth.base,
            auth.prefix,
            urlencoding::encode(&id),
            urlencoding::encode(&auth.token)
        );
        if let Ok(resp) = emby_client()
            .get(&url)
            .header("X-MediaBrowser-Token", &auth.token)
            .send()
            .await
        {
            if resp.status().is_success() {
                let mime = resp
                    .headers()
                    .get(header::CONTENT_TYPE)
                    .and_then(|v| v.to_str().ok())
                    .filter(|v| v.starts_with("image/"))
                    .unwrap_or("image/jpeg")
                    .to_string();
                if let Ok(bytes) = resp.bytes().await {
                    if !bytes.is_empty() && bytes.len() <= 4 * 1024 * 1024 {
                        image_url = format!(
                            "data:{mime};base64,{}",
                            base64::engine::general_purpose::STANDARD.encode(&bytes)
                        );
                    }
                }
            }
        }
    }
    let count = emby_person_library_count(auth, &id).await;
    let link = media_person_page_url(auth, &id, service);
    (
        name.to_string(),
        json!({
            "found": true,
            "id": id,
            "name": matched_name,
            "overview": overview,
            "facts": facts,
            "age": media_actor_age(&premiere, year),
            "birthday": premiere,
            "count": count,
            "has_image": !image_url.is_empty(),
            "image_url": image_url,
            "link": link,
            "service": service,
        }),
    )
}

async fn match_actors_batch(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let v = parse_body(&body)?;
    let match_cfg = v
        .get("match")
        .filter(|value| value.is_object())
        .cloned()
        .unwrap_or_else(|| st.state.match_config());
    let requested_service = json_str(&v, "service");
    let service = if requested_service.is_empty() {
        match_cfg
            .get("service")
            .and_then(Value::as_str)
            .unwrap_or("emby")
            .to_string()
    } else {
        requested_service
    };
    let label = match service.as_str() {
        "jellyfin" => "Jellyfin",
        "fn" => "飞牛影视",
        "webdav" => "WebDAV",
        _ => "Emby",
    };
    if match_cfg.get("enabled").and_then(Value::as_bool) == Some(false) {
        return Ok(ok(json!({
            "ok": true, "connected": false, "service": service, "label": label,
            "error": "匹配服务未启用", "items": {}
        })));
    }
    if service == "webdav" {
        return Ok(ok(json!({
            "ok": true, "connected": false, "service": service, "label": label,
            "error": "WebDAV 不支持演员资料查询", "items": {}
        })));
    }
    let cfg = match_cfg
        .get("svcs")
        .and_then(|svcs| svcs.get(&service))
        .cloned()
        .unwrap_or_else(|| json!({}));
    if json_str(&cfg, "url").trim().is_empty() {
        return Ok(ok(json!({
            "ok": true, "connected": false, "service": service, "label": label,
            "error": "请先在增强功能 → 匹配服务里配置访问地址", "items": {}
        })));
    }
    let auth = match emby_auth(&cfg).await {
        Ok(auth) => auth,
        Err(e) => {
            return Ok(ok(json!({
                "ok": true, "connected": false, "service": service, "label": label,
                "error": e, "items": {}
            })))
        }
    };
    let mut names: Vec<String> = v
        .get("names")
        .and_then(Value::as_array)
        .map(|items| {
            items
                .iter()
                .filter_map(Value::as_str)
                .map(str::trim)
                .filter(|name| !name.is_empty())
                .map(str::to_string)
                .collect()
        })
        .unwrap_or_default();
    names.sort();
    names.dedup();
    names.truncate(80);
    let results: Vec<(String, Value)> = stream::iter(names)
        .map(|name| {
            let auth = &auth;
            let service = service.clone();
            async move { media_actor_item(auth, &name, &service).await }
        })
        .buffer_unordered(8)
        .collect()
        .await;
    let mut items = Map::new();
    for (name, info) in results {
        items.insert(name, info);
    }
    Ok(ok(json!({
        "ok": true,
        "connected": true,
        "service": service,
        "label": label,
        "items": items,
    })))
}

// ---------------------------------------------------------------- Ark
fn ark_guard(st: &AppState, headers: &HeaderMap, body: &Value) -> bool {
    let token = token_from_headers(headers, body.get("token").and_then(Value::as_str));
    if st.auth.check(token.as_deref()) {
        return true;
    }
    let api_key = api_key_from_headers(headers, body.get("api_key").and_then(Value::as_str));
    if st.auth.check_api_key(api_key.as_deref())
        || st.auth.check_cli_key(api_key.as_deref())
    {
        return true;
    }
    let key = headers
        .get("X-Ark-Key")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty());
    key.map(|k| st.auth.verify_password(k)).unwrap_or(false)
}

// ---------------------------------------------------------------- automatic netcache sync

pub fn wake_netcache(st: &AppState) {
    st.netcache_wake.notify_one();
}

#[derive(Clone)]
enum CacheAccount {
    Native,
    Lite {
        client: Arc<LitePanClient>,
        account_id: i64,
    },
}

impl CacheAccount {
    fn cache_id(&self) -> i64 {
        match self {
            CacheAccount::Native => 0,
            CacheAccount::Lite { account_id, .. } => *account_id,
        }
    }
}

pub fn spawn_netcache_sync(st: Arc<AppState>) {
    // 安全默认值：禁止后台自动轮询所有网盘目录。云盘接口的批量自动遍历容易触发风控；
    // 仅当显式设置 NETCACHE_AUTO_SYNC=on 时才启用（启用后仍使用全局云盘节流）。
    let auto_sync = std::env::var("NETCACHE_AUTO_SYNC")
        .map(|s| matches!(s.trim().to_ascii_lowercase().as_str(), "1" | "true" | "on" | "yes"))
        .unwrap_or(false);
    if !auto_sync {
        tracing::info!("netcache auto sync disabled (risk-control safe mode)");
        return;
    }
    tokio::spawn(async move {
        let refresh_sec = std::env::var("NETCACHE_TTL_SEC")
            .ok()
            .and_then(|s| s.parse::<i64>().ok())
            .unwrap_or(3600)
            .clamp(60, 7 * 86400);
        let loop_sec = std::env::var("NETCACHE_SYNC_INTERVAL_SEC")
            .ok()
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(300)
            .clamp(60, 3600);
        loop {
            let started = std::time::Instant::now();
            sync_netcache_cycle(&st, refresh_sec).await;
            let elapsed = started.elapsed().as_secs();
            let wait = if elapsed >= loop_sec { 2 } else { loop_sec - elapsed };
            tokio::select! {
                _ = tokio::time::sleep(Duration::from_secs(wait.max(1))) => {}
                _ = st.netcache_wake.notified() => {}
            }
        }
    });
}

async fn netcache_accounts(st: &AppState) -> Vec<CacheAccount> {
    let mut out = Vec::new();
    if st.pan115.is_connected() {
        out.push(CacheAccount::Native);
    }
    let (_, _, pwd) = st.pool.creds();
    if !pwd.trim().is_empty() {
        if let Ok(Ok(client)) =
            tokio::time::timeout(Duration::from_secs(10), st.pool.client_for(&Value::Null)).await
        {
            if let Ok(Ok(accounts)) =
                tokio::time::timeout(Duration::from_secs(12), client.accounts()).await
            {
                for a in accounts {
                    let id = a.get("id").and_then(Value::as_i64).unwrap_or(0);
                    if id <= 0 || out.iter().any(|x| x.cache_id() == id) {
                        continue;
                    }
                    let driver = a
                        .get("driver")
                        .or_else(|| a.get("driver_type"))
                        .or_else(|| a.get("type"))
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_ascii_lowercase();
                    if driver == "localfs" || driver == "local" || driver == "localup" {
                        continue;
                    }
                    out.push(CacheAccount::Lite {
                        client: client.clone(),
                        account_id: id,
                    });
                }
            }
        }
    }
    out
}

async fn netcache_list_dir(
    st: &AppState,
    account: &CacheAccount,
    parent_id: &str,
) -> Result<Vec<Value>, String> {
    match account {
        CacheAccount::Native => {
            let items = tokio::time::timeout(
                Duration::from_secs(15),
                st.pan115.list_files(parent_id),
            )
            .await
            .map_err(|_| "timeout".to_string())?
            .map_err(|e| e.to_string())?;
            Ok(items)
        }
        CacheAccount::Lite { client, account_id } => {
            let data = tokio::time::timeout(
                Duration::from_secs(15),
                client.list_dir(*account_id, parent_id, "", Some(15)),
            )
            .await
            .map_err(|_| "timeout".to_string())?
            .map_err(|e| e.to_string())?;
            Ok(data
                .get("items")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default())
        }
    }
}

async fn sync_netcache_cycle(st: &Arc<AppState>, refresh_sec: i64) {
    let accounts = netcache_accounts(st).await;
    for account in accounts {
        sync_netcache_account(st, account, refresh_sec).await;
    }
}

async fn sync_netcache_account(st: &Arc<AppState>, account: CacheAccount, refresh_sec: i64) {
    use futures::StreamExt;
    let cache_id = account.cache_id();
    let started = chrono::Utc::now().timestamp();
    let stale_before = started - refresh_sec;
    let mut info = st.fileindex.sync_info(cache_id);
    info.building = true;
    info.started_at = started;
    info.error.clear();
    st.fileindex.set_sync_info(cache_id, info.clone());
    let mut scanned = 0usize;
    let mut errors = 0usize;
    let cycle_started = std::time::Instant::now();
    let max_seconds = 30u64;

    if st.fileindex.root_last_scan(cache_id) < stale_before {
        match netcache_list_dir(st, &account, "").await {
            Ok(items) => {
                let (_, removed) = st.fileindex.replace_dir_with_removed(cache_id, "", "", &items);
                if !removed.is_empty() {
                    cache_watch_paths_deleted(st, "cloud_sync", cache_id, &removed, &[], "网盘后台同步发现已删除项");
                }
                scanned += 1;
            }
            Err(e) => {
                errors += 1;
                st.fileindex.note_dir_error(cache_id, "", &e);
            }
        }
    }

    loop {
        if cycle_started.elapsed().as_secs() >= max_seconds || scanned >= 20_000 {
            break;
        }
        let pending = st.fileindex.pending_dirs(cache_id, stale_before, 8);
        if pending.is_empty() {
            break;
        }
        let total_now = st.fileindex.dir_count_account(cache_id) + 1;
        st.fileindex
            .update_sync_progress(cache_id, scanned, total_now);
        let results: Vec<(String, String, Result<Vec<Value>, String>)> =
            futures::stream::iter(pending.into_iter().map(|(path, dir_id)| {
                let account = account.clone();
                let st = st.clone();
                async move {
                    let res = netcache_list_dir(&st, &account, &dir_id).await;
                    (path, dir_id, res)
                }
            }))
            .buffer_unordered(1)
            .collect()
            .await;
        let mut progressed = false;
        for (path, dir_id, res) in results {
            match res {
                Ok(items) => {
                    let (_, removed) = st.fileindex.replace_dir_with_removed(cache_id, &path, &dir_id, &items);
                    if !removed.is_empty() {
                        cache_watch_paths_deleted(st, "cloud_sync", cache_id, &removed, &[], "网盘后台同步发现已删除项");
                    }
                    scanned += 1;
                    progressed = true;
                }
                Err(e) => {
                    errors += 1;
                    st.fileindex.note_dir_error(cache_id, &path, &e);
                }
            }
        }
        if !progressed {
            break;
        }
    }

    let remaining = st.fileindex.pending_dirs(cache_id, stale_before, 1).len() > 0
        || st.fileindex.root_last_scan(cache_id) < stale_before;
    let total_final = st.fileindex.dir_count_account(cache_id) + 1;
    info.building = remaining;
    info.scanned = scanned;
    info.total = total_final;
    info.finished_at = chrono::Utc::now().timestamp();
    if errors > 0 && info.error.is_empty() {
        info.error = format!("{errors} 个目录刷新失败，稍后自动重试");
    }
    st.fileindex.set_sync_info(cache_id, info);
    if scanned > 0 || errors > 0 {
        tracing::info!(
            "netcache sync account={cache_id} listed={scanned} errors={errors} items={} remaining={remaining}",
            st.fileindex.count_account(cache_id)
        );
    }
}

async fn ark_search(State(st): State<Arc<AppState>>, headers: HeaderMap, body: Bytes) -> ApiResult {
    let v = parse_body(&body)?;
    if !ark_guard(&st, &headers, &v) {
        return Ok(ok_status(StatusCode::UNAUTHORIZED, json!({"ok": false, "ark": true, "login_required": true, "error": "请先登录 Ark-push(统一账号密码)或提供正确的 X-Ark-Key"})));
    }
    let keyword = json_str(&v, "keyword");
    if keyword.is_empty() {
        return Err(bad("请填写搜索关键词"));
    }
    let parse_aid = |x: &Value| -> Option<i64> {
        x.as_i64()
            .or_else(|| x.as_str().and_then(|s| s.trim().parse::<i64>().ok()))
    };
    let mut requested: Vec<i64> = Vec::new();
    if let Some(arr) = v.get("account_ids").and_then(Value::as_array) {
        for x in arr {
            if let Some(id) = parse_aid(x) {
                if !requested.contains(&id) {
                    requested.push(id);
                }
            }
        }
    }
    if let Some(id) = v.get("account_id").and_then(parse_aid) {
        if !requested.contains(&id) {
            requested.push(id);
        }
    }
    let mut errors: Vec<String> = Vec::new();
    let local_requested = requested.contains(&LOCAL_ACCOUNT_ID);
    if local_requested {
        errors.push("本地硬盘没有网盘索引数据：/api/ark/search 只搜索网盘索引（account_id:-2 不支持），本地搜索请调用 /api/litepan/search".to_string());
        requested.retain(|id| *id != LOCAL_ACCOUNT_ID);
    }
    if local_requested && requested.is_empty() {
        return Ok(ok(json!({
            "ok": true, "keyword": keyword, "items": [], "building": false,
            "source": "netcache", "errors": errors, "local_unsupported": true,
            "scope_applied": false, "accounts": [], "out_of_scope": [], "cached": true,
        })));
    }
    let spec = resolve_effective_search_scope(&st, &v);
    if let EffectiveSearchScope::Invalid(err) = &spec {
        errors.push(err.clone());
        return Ok(ok(json!({
            "ok": true, "keyword": keyword, "items": [], "building": false,
            "source": "netcache", "errors": errors, "scope_applied": true,
            "scope_rejected": true, "accounts": [], "out_of_scope": [], "cached": true,
        })));
    }
    let scope_is_global = matches!(spec, EffectiveSearchScope::Global);
    // 请求账号 -> 索引账号：-1（115 原生）在 fileindex 里存为 0；0 或缺省表示全部账号。
    let want_all = requested.is_empty() || requested.contains(&0);
    let want_index: Vec<i64> = if want_all {
        Vec::new()
    } else {
        let mut ids: Vec<i64> = Vec::new();
        for id in &requested {
            let idx = if *id == NATIVE_ACCOUNT_ID {
                0
            } else if *id > 0 {
                *id
            } else {
                continue;
            };
            if !ids.contains(&idx) {
                ids.push(idx);
            }
        }
        ids
    };
    let summary = st.fileindex.summary();
    let mut index_accounts: Vec<i64> = Vec::new();
    for s in &summary {
        let aid = json_i64(s, "account_id", 0);
        if aid >= 0 && !index_accounts.contains(&aid) {
            index_accounts.push(aid);
        }
    }
    let mut candidate_accounts: Vec<i64> = index_accounts.clone();
    if !want_all {
        for id in &want_index {
            if !candidate_accounts.contains(id) {
                candidate_accounts.push(*id);
            }
        }
    }
    candidate_accounts.sort_unstable();
    let anchors = canonical_actor_anchors(&[]);
    let mut items: Vec<Value> = Vec::new();
    let mut seen: HashSet<(i64, String)> = HashSet::new();
    let mut searched_accounts: Vec<Value> = Vec::new();
    let mut building = false;
    let mut out_of_scope: Vec<i64> = Vec::new();
    for aid in candidate_accounts {
        if !want_all && !want_index.contains(&aid) {
            continue;
        }
        let acct_scope = account_scope_for_spec(&spec, aid);
        if matches!(acct_scope, AccountPathScope::Denied) {
            if !want_all {
                out_of_scope.push(if aid == 0 { NATIVE_ACCOUNT_ID } else { aid });
            }
            continue;
        }
        if summary.iter().any(|s| {
            json_i64(s, "account_id", -99) == aid
                && s.get("building").and_then(Value::as_bool).unwrap_or(false)
        }) {
            building = true;
        }
        let query_aid = if aid == 0 { NATIVE_ACCOUNT_ID } else { aid };
        let mut count = 0usize;
        for mut it in st.fileindex.search(&keyword, 300, query_aid) {
            let raw_path = json_str(&it, "path");
            if !path_in_account_scope(&raw_path, &acct_scope) {
                continue;
            }
            let item_aid = json_i64(&it, "account_id", 0);
            let path = canonical_actor_dir_path(&raw_path, &anchors);
            if path.is_empty() || !seen.insert((item_aid, actor_path_identity(&path))) {
                continue;
            }
            it["path"] = json!(path);
            it["account_label"] = json!(if item_aid == 0 {
                "115 网页 Cookie"
            } else {
                "网盘存储"
            });
            items.push(it);
            count += 1;
            if items.len() >= 300 {
                break;
            }
        }
        searched_accounts.push(json!({
            "account_id": if aid == 0 { NATIVE_ACCOUNT_ID } else { aid },
            "hits": count,
        }));
        if items.len() >= 300 {
            break;
        }
    }
    if !out_of_scope.is_empty() {
        errors.push(format!(
            "请求的账号不在下载器固定搜索范围内，已忽略：{}",
            out_of_scope
                .iter()
                .map(|id| id.to_string())
                .collect::<Vec<String>>()
                .join(",")
        ));
    }
    if items.is_empty() {
        wake_netcache(&st);
        if building {
            errors.push("目录缓存正在后台同步，请稍候重试".to_string());
        }
    }
    Ok(ok(json!({
        "ok": true, "keyword": keyword, "items": items, "building": building,
        "source": "netcache",
        "errors": errors,
        "scope_applied": !scope_is_global,
        "scope_rejected": false,
        "accounts": searched_accounts,
        "out_of_scope": out_of_scope,
        "cached": true,
    })))
}
async fn collect_code_files_in_actor_dirs(
    store: &ActorStore,
    account_id: i64,
    dirs: &[String],
    key: &str,
    out: &mut Vec<Value>,
    seen: &mut HashSet<(String, String)>,
) {
    let store_ref = store.clone();
    let resolved: Vec<(String, String)> = stream::iter(
        dirs.iter()
            .take(4)
            .cloned()
            .map(|dir| {
                let store = store_ref.clone();
                async move {
                    let path = format!("/{}", dir.trim_matches('/'));
                    match tokio::time::timeout(Duration::from_secs(8), store.resolve_dir(&path)).await {
                        Ok(Ok(value)) => value
                            .get("parent_id")
                            .and_then(Value::as_str)
                            .map(|id| (dir, id.to_string())),
                        _ => None,
                    }
                }
            }),
    )
    .buffer_unordered(1)
    .filter_map(|item| async move { item })
    .collect()
    .await;
    let store_ref = store.clone();
    let listed: Vec<(String, Vec<Value>)> = stream::iter(resolved.into_iter().map(|(dir, parent_id)| {
        let store = store_ref.clone();
        async move {
            match tokio::time::timeout(
                Duration::from_secs(12),
                store.list_dir(&parent_id, "", true),
            )
            .await
            {
                Ok(Ok(value)) => (
                    dir,
                    value
                        .get("items")
                        .and_then(Value::as_array)
                        .cloned()
                        .unwrap_or_default(),
                ),
                _ => (dir, Vec::new()),
            }
        }
    }))
    .buffer_unordered(1)
    .collect()
    .await;
    let mut code_dirs: Vec<(String, String)> = Vec::new();
    for (base, rows) in listed {
        for item in rows {
            let name = json_str(&item, "name");
            if name.is_empty() {
                continue;
            }
            let path = format!("{}/{}", base.trim_matches('/'), name);
            if json_bool(&item, "is_dir", false) {
                if normalize_key(&[&name]).contains(key) {
                    let id = json_str(&item, "id");
                    if !id.is_empty() {
                        code_dirs.push((path, id));
                    }
                }
                continue;
            }
            if !indexer::is_video(&name) || !normalize_key(&[&name]).contains(key) {
                continue;
            }
            let id = json_str(&item, "id");
            if id.is_empty() || !seen.insert((id.clone(), path.clone())) {
                continue;
            }
            out.push(json!({
                "id": id,
                "name": name,
                "path": path,
                "size": json_i64(&item, "size", 0),
                "is_dir": false,
                "account_id": account_id,
                "account_label": "",
            }));
        }
    }
    if code_dirs.is_empty() {
        return;
    }
    let store_ref = store.clone();
    let nested: Vec<(String, Vec<Value>)> = stream::iter(code_dirs.into_iter().map(|(dir, parent_id)| {
        let store = store_ref.clone();
        async move {
            match tokio::time::timeout(
                Duration::from_secs(12),
                store.list_dir(&parent_id, "", true),
            )
            .await
            {
                Ok(Ok(value)) => (
                    dir,
                    value
                        .get("items")
                        .and_then(Value::as_array)
                        .cloned()
                        .unwrap_or_default(),
                ),
                _ => (dir, Vec::new()),
            }
        }
    }))
    .buffer_unordered(1)
    .collect()
    .await;
    for (base, rows) in nested {
        for item in rows {
            let name = json_str(&item, "name");
            if name.is_empty()
                || json_bool(&item, "is_dir", false)
                || !indexer::is_video(&name)
                || !normalize_key(&[&name]).contains(key)
            {
                continue;
            }
            let id = json_str(&item, "id");
            let path = format!("{}/{}", base.trim_matches('/'), name);
            if id.is_empty() || !seen.insert((id.clone(), path.clone())) {
                continue;
            }
            out.push(json!({
                "id": id,
                "name": name,
                "path": path,
                "size": json_i64(&item, "size", 0),
                "is_dir": false,
                "account_id": account_id,
                "account_label": "",
            }));
        }
    }
}

async fn ark_find_by_code(State(st): State<Arc<AppState>>, headers: HeaderMap, body: Bytes) -> ApiResult {
    let v = parse_body(&body)?;
    if !ark_guard(&st, &headers, &v) {
        return Ok(ok_status(StatusCode::UNAUTHORIZED, json!({"ok": false, "ark": true, "login_required": true})));
    }
    let code = json_str(&v, "code");
    let key: String = code.to_uppercase().chars().filter(|c| c.is_ascii_alphanumeric()).collect();
    if key.len() < 4 {
        return Ok(ok(json!({"ok": true, "items": []})));
    }
    let want = v.get("account_id").and_then(Value::as_i64).unwrap_or(0);
    let mut out = Vec::new();
    let mut seen = HashSet::new();
    let eff_scope = effective_actor_scope(
        &st,
        v.get("scope_source").and_then(Value::as_str).unwrap_or(""),
    );
    let scope_source = eff_scope.source;
    if let Some(err) = eff_scope.error {
        return Ok(ok(json!({
            "ok": true, "items": [], "source": "none", "cached": false,
            "scope_source": scope_source, "errors": [err],
        })));
    }
    let scope = eff_scope.entries;
    for it in st.fileindex.search(&code, 200, want) {
        let name = json_str(&it, "name");
        if json_bool(&it, "is_dir", false) || !indexer::is_video(&name) {
            continue;
        }
        if !normalize_key(&[&name]).contains(&key) {
            continue;
        }
        if !scope.is_empty()
            && !path_in_ark_scope_for(
                &json_str(&it, "path"),
                json_i64(&it, "account_id", 0),
                &scope,
            )
        {
            continue;
        }
        let id = json_str(&it, "id");
        let path = json_str(&it, "path");
        if !seen.insert((id.clone(), path.clone())) {
            continue;
        }
        out.push(json!({
            "id": id, "name": name, "path": path, "size": json_i64(&it, "size", 0),
            "is_dir": false, "account_id": json_i64(&it, "account_id", 0),
        }));
    }
    if out.is_empty() {
        let actor_names: Vec<String> = v
            .get("actors")
            .and_then(Value::as_array)
            .map(|items| {
                items
                    .iter()
                    .filter_map(Value::as_str)
                    .map(str::trim)
                    .filter(|name| !name.is_empty())
                    .take(8)
                    .map(str::to_string)
                    .collect()
            })
            .unwrap_or_default();
        if !actor_names.is_empty() {
            if !scope.is_empty() {
                for (account_id, _label, dirs) in
                    actor_dirs_by_account(&st, &actor_names, &scope, false).await
                {
                    if dirs.is_empty() {
                        continue;
                    }
                    if let Some(store) = actor_store_for_account(&st, account_id).await {
                        let mut paths: Vec<String> = Vec::new();
                        for values in dirs.values() {
                            for path in values {
                                if !paths.contains(path) {
                                    paths.push(path.clone());
                                }
                            }
                        }
                        if !paths.is_empty() {
                            collect_code_files_in_actor_dirs(
                                &store,
                                store.file_account_id(),
                                &paths,
                                &key,
                                &mut out,
                                &mut seen,
                            )
                            .await;
                        }
                    }
                }
                return Ok(ok(json!({
                    "ok": true, "items": out,
                    "source": if out.is_empty() { "none" } else { "fileindex" },
                    "cached": false, "scoped": true, "scope_source": scope_source,
                })));
            }
            if let Some(store) = actor_store_for(&st, &v).await {
                let cache_id = store.cache_id();
                let mut dirs: Vec<String> = Vec::new();
                for name in &actor_names {
                    for path in cloud_actor_cache_get(&st, cache_id, name).await {
                        if !dirs.contains(&path) {
                            dirs.push(path);
                        }
                    }
                }
                if dirs.is_empty() {
                    let live =
                        discover_actor_dirs(&st, store.clone(), &actor_names, "", 32, false).await;
                    for values in live.values() {
                        for path in values {
                            if !dirs.contains(path) {
                                dirs.push(path.clone());
                            }
                        }
                    }
                }
                if !dirs.is_empty() {
                    collect_code_files_in_actor_dirs(
                        &store,
                        store.file_account_id(),
                        &dirs,
                        &key,
                        &mut out,
                        &mut seen,
                    )
                    .await;
                }
            }
        }
    }
    Ok(ok(json!({"ok": true, "items": out, "source": if out.is_empty() { "none" } else { "fileindex" }, "cached": false, "scope_source": scope_source})))
}

async fn ark_resolve(State(st): State<Arc<AppState>>, headers: HeaderMap, body: Bytes) -> ApiResult {
    let v = parse_body(&body)?;
    if !ark_guard(&st, &headers, &v) {
        return Ok(ok_status(StatusCode::UNAUTHORIZED, json!({"ok": false, "ark": true, "login_required": true})));
    }
    let name = json_str(&v, "name");
    let path = json_str(&v, "path").trim_matches('/').to_string();
    if name.is_empty() || path.is_empty() {
        return Err(bad("缺少 path/name"));
    }
    let client = st.pool.client_for(&v).await.map_err(|e| bad(e.to_string()))?;
    let account_id = v.get("account_id").and_then(Value::as_i64).unwrap_or(0);
    let account_id = if account_id == 0 {
        client.pick_account(None).await.map_err(|e| bad(e.to_string()))?.get("id").and_then(Value::as_i64).unwrap_or(0)
    } else { account_id };
    let mut hit = None;
    for candidate in [path.clone(), path.rsplit_once('/').map(|(d, _)| d.to_string()).unwrap_or_default()] {
        if candidate.is_empty() { continue; }
        let resolved = client.resolve_dir(account_id, &candidate, false).await;
        if let Ok(res) = resolved {
            let pid = res.get("parent_id").and_then(Value::as_str).unwrap_or("");
            if let Ok(listed) = client.list_dir(account_id, pid, "", None).await {
                if let Some(it) = listed.get("items").and_then(Value::as_array).and_then(|a| a.iter().find(|i| json_str(i, "name") == name)) {
                    hit = Some(it.clone());
                    break;
                }
            }
        }
    }
    Ok(ok(json!({"ok": true, "item": hit.map(|it| json!({
        "id": json_str(&it, "id"), "name": name, "path": format!("{}/{}", path.trim_end_matches('/'), name),
        "size": json_i64(&it, "size", 0), "is_dir": false, "account_id": account_id,
    }))})))
}

async fn ark_play(State(st): State<Arc<AppState>>, headers: HeaderMap, body: Bytes) -> ApiResult {
    let v = parse_body(&body)?;
    if !ark_guard(&st, &headers, &v) {
        return Ok(ok_status(StatusCode::UNAUTHORIZED, json!({"ok": false, "ark": true, "login_required": true})));
    }
    lp_play(State(st), body).await
}

async fn ark_rename(State(st): State<Arc<AppState>>, headers: HeaderMap, body: Bytes) -> ApiResult {
    let v = parse_body(&body)?;
    if !ark_guard(&st, &headers, &v) {
        return Ok(ok_status(StatusCode::UNAUTHORIZED, json!({"ok": false, "ark": true, "login_required": true})));
    }
    lp_rename(State(st), body).await
}

async fn ark_delete(State(st): State<Arc<AppState>>, headers: HeaderMap, body: Bytes) -> ApiResult {
    let v = parse_body(&body)?;
    if !ark_guard(&st, &headers, &v) {
        return Ok(ok_status(StatusCode::UNAUTHORIZED, json!({"ok": false, "ark": true, "login_required": true})));
    }
    lp_delete(State(st), body).await
}

// ---------------------------------------------------------------- backup / fs / avatar
async fn backup_export(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let v = parse_body(&body)?;
    let password = v.get("password").and_then(Value::as_str).unwrap_or("");
    if password.chars().count() < 8 {
        return Err(bad("请设置至少 8 位的备份密码"));
    }
    let include_creds = v
        .get("include_creds")
        .map(|x| bool_from(Some(x), true))
        .unwrap_or(true);
    let note = v
        .get("note")
        .and_then(Value::as_str)
        .unwrap_or("")
        .chars()
        .take(120)
        .collect::<String>();
    let mut settings = st.state.settings_snapshot();
    if !include_creds {
        for key in [
            "litepan_url",
            "litepan_username",
            "litepan_password",
            "litepan_insecure",
            "auth_user",
            "auth_password_hash",
            "emby_api_key",
            "fnos_api_key",
            "emby_proxy_configs",
            "api_key",
            "api_key_enabled",
            "api_key_created_at",
            "api_key_last_used_at",
            "api_keys",
            "cli_key",
            "cli_key_created_at",
            "strm_token",
        ] {
            settings.remove(key);
        }
    }
    let mut payload = json!({
        "kind": "arkpan-push-backup",
        "version": 3,
        "note": note,
        "include_creds": include_creds,
        "exported_at": now_secs(),
        "exported_at_iso": iso_now(),
        "container_version": env!("CARGO_PKG_VERSION"),
        "settings": settings,
    });
    if include_creds {
        let (url, user, pwd) = st.pool.creds();
        payload["creds"] = json!({
            "litepan": {"url": url, "username": user, "password": pwd, "insecure": st.pool.insecure()},
            "match": st.state.match_config(),
            "auth": st.state.auth_creds(),
            "pan115": st.pan115.export_backup(),
        });
        payload["tasks"] = json!(st.pending.export_all(5000));
        payload["shares"] = json!(st.shares.export_all());
        payload["subscriptions"] = st.subscriptions.export_backup();
        payload["downloader"] = st.downloader.export_backup();
        payload["strm"] = st.strm.export_backup();
        payload["crawlers"] = json!(st.crawlers.export_backup());
    }
    let envelope = backup::encrypt(&payload, password).map_err(|e| bad(e.to_string()))?;
    let mut resp = ok(envelope);
    resp.headers_mut().insert(
        header::CONTENT_DISPOSITION,
        HeaderValue::from_str(&format!(
            "attachment; filename=\"ark-backup-{}.json\"",
            chrono::Local::now().format("%Y%m%d-%H%M%S")
        ))
        .unwrap(),
    );
    resp.headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    Ok(resp)
}

async fn backup_import(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let v = parse_body(&body)?;
    let data = v.get("data").cloned().unwrap_or(v.clone());
    let password = v.get("password").and_then(Value::as_str).unwrap_or("");
    let data = if backup::is_encrypted(&data) {
        match backup::decrypt(&data, password) {
            Ok(d) => d,
            Err(e) => {
                return Ok(ok_status(
                    StatusCode::BAD_REQUEST,
                    json!({"ok": false, "error": e.to_string(), "encrypted": true}),
                ))
            }
        }
    } else {
        data
    };
    if data.get("kind").and_then(Value::as_str) != Some("arkpan-push-backup") {
        return Err(bad("不是有效的备份文件"));
    }
    let known = [
        "link_115",
        "cleanup_accounts",
        "ark_actor_roots",
        "cache_dir",
        "avatar_dir",
        "browse_favorites",
        "storage_driver",
        "playback_mode",
        "strm_base_url",
        "strm_auto_detect_enabled",
        "strm_signature_enabled",
        "strm_default_scan_interval",
        "strm_task_concurrency",
        "strm_iso_filename_enabled",
        "strm_default_extensions",
        "strm_min_file_size_mb",
        "strm_conflict_policy",
        "strm_token",
        "theme_color",
        "cli_enabled",
        "cli_key",
        "cli_key_created_at",
        "local_account",
        "emby_proxy_enabled",
        "emby_proxy_port",
        "emby_url",
        "emby_api_key",
        "emby_proxy_configs",
        "emby_direct_strm_clients",
        "fnos_proxy_enabled",
        "fnos_proxy_name",
        "fnos_proxy_port",
        "fnos_url",
        "fnos_api_key",
        "fnos_direct_strm_clients",
        "fnos_strm_path_maps",
        "litepan_url",
        "litepan_username",
        "litepan_password",
        "litepan_insecure",
        "auth_user",
        "auth_password_hash",
        "api_key",
        "api_key_enabled",
        "api_key_created_at",
        "api_key_last_used_at",
        "api_keys",
        "cloud_push_match_scope",
        "downloader_match_scope",
        "m3u8_cache_policy",
        "cloud_push_cache_policy",
        "downloader_target",
        "downloader_save_dir",
        "downloader_concurrency",
        "downloader_max_retries",
        "downloader_record_retention",
    ];
    let mut clean = Map::new();
    if let Some(settings) = data.get("settings").and_then(Value::as_object) {
        for (k, v) in settings {
            if known.contains(&k.as_str()) {
                clean.insert(k.clone(), v.clone());
            }
        }
    }
    let count = clean.len();
    let reload_api_keys = clean.contains_key("api_keys")
        || clean.contains_key("api_key")
        || clean.contains_key("api_key_enabled")
        || clean.contains_key("api_key_created_at")
        || clean.contains_key("api_key_last_used_at");
    if !clean.is_empty() {
        st.state.set_settings(clean);
    }
    if reload_api_keys {
        st.auth.reload_api_keys();
    }
    let lit = data.get("creds").and_then(|c| c.get("litepan"));
    if let Some(lit) = lit {
        let pwd = lit.get("password").and_then(Value::as_str).unwrap_or("");
        if !pwd.is_empty() {
            let url = lit
                .get("url")
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim()
                .trim_end_matches('/');
            let user = lit
                .get("username")
                .and_then(Value::as_str)
                .unwrap_or("admin")
                .trim();
            let insecure = lit.get("insecure").and_then(Value::as_bool);
            let default_url = st.cfg.litepan_base();
            let url_arg = if url.is_empty() { default_url.as_str() } else { url };
            st.state.set_litepan_creds(
                url_arg,
                if user.is_empty() { "admin" } else { user },
                pwd,
                insecure,
            );
            st.pool.clear();
        }
    }
    if let Some(m) = data.get("creds").and_then(|c| c.get("match")) {
        if m.is_object() {
            st.state.set_match_config(m.clone());
        }
    }
    if let Some(auth) = data.get("creds").and_then(|c| c.get("auth")) {
        st.state.set_auth_creds(
            auth.get("username").and_then(Value::as_str),
            auth.get("password_hash").and_then(Value::as_str),
        );
    }
    let has_pan115 = data
        .get("creds")
        .and_then(|c| c.get("pan115"))
        .map(|p| st.pan115.import_backup(p))
        .unwrap_or(false);
    let tasks = data
        .get("tasks")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let added = st.pending.import_all(&tasks, 5000);
    let shares = data
        .get("shares")
        .and_then(Value::as_array)
        .map(|rows| st.shares.import_all(rows))
        .unwrap_or(0);
    let subscriptions = data
        .get("subscriptions")
        .filter(|v| v.is_object())
        .map(|v| st.subscriptions.import_backup(v))
        .unwrap_or(0);
    let downloader = data
        .get("downloader")
        .filter(|v| v.is_object())
        .map(|v| st.downloader.import_backup(v))
        .unwrap_or(0);
    let (strm_tasks, strm_keys) = data
        .get("strm")
        .filter(|v| v.is_object())
        .map(|v| st.strm.import_backup(v))
        .unwrap_or((0, 0));
    let crawlers = data
        .get("crawlers")
        .and_then(Value::as_array)
        .map(|rows| st.crawlers.import_backup(rows))
        .unwrap_or(0);
    if count > 0 {
        st.actors.invalidate_actors_cache();
    }
    Ok(ok(json!({
        "ok": true,
        "settings": count,
        "tasks": added,
        "shares": shares,
        "subscriptions": subscriptions,
        "downloader": downloader,
        "strm_tasks": strm_tasks,
        "strm_keys": strm_keys,
        "crawlers": crawlers,
        "has_litepan": data.get("creds").and_then(|c| c.get("litepan")).is_some(),
        "has_match": data.get("creds").and_then(|c| c.get("match")).is_some(),
        "has_auth": data.get("creds").and_then(|c| c.get("auth")).is_some(),
        "has_pan115": has_pan115,
    })))
}

fn container_roots() -> &'static [&'static str] {
    &[
        "/state",
        "/cache",
        "/avatars",
        "/app",
        "/mnt",
        "/media",
        "/mounts",
        "/data",
        "/tmp",
        "/volume1",
        "/volume2",
    ]
}

fn container_path_allowed(real: &FsPath) -> bool {
    real == FsPath::new("/")
        || container_roots()
            .iter()
            .any(|root| real == FsPath::new(root) || real.starts_with(FsPath::new(root)))
}

fn local_account_config(st: &AppState) -> Option<Value> {
    let cfg = st.state.get_setting("local_account", Value::Null);
    let root = cfg.get("root_path").and_then(Value::as_str).unwrap_or("").trim();
    if root.is_empty() {
        return None;
    }
    Some(cfg)
}

fn local_root_path(st: &AppState) -> Result<PathBuf, String> {
    let cfg = local_account_config(st).ok_or_else(|| "本地存储尚未配置".to_string())?;
    let root = cfg.get("root_path").and_then(Value::as_str).unwrap_or("").trim();
    let real = std::fs::canonicalize(root).map_err(|e| format!("本地根目录不可访问: {e}"))?;
    if !real.is_dir() {
        return Err("本地根目录不是文件夹".into());
    }
    if !container_path_allowed(&real) {
        return Err("本地根目录不在允许的容器目录范围内".into());
    }
    Ok(real)
}

fn local_status_json(st: &AppState) -> Value {
    let cfg = local_account_config(st);
    let mut out = json!({"ok": true, "configured": false, "id": LOCAL_ACCOUNT_ID});
    let Some(cfg) = cfg else { return out; };
    let root = cfg.get("root_path").and_then(Value::as_str).unwrap_or("");
    let exists = local_root_path(st).is_ok();
    out["configured"] = json!(true);
    out["name"] = cfg.get("name").cloned().unwrap_or_else(|| json!("本地存储"));
    out["root_path"] = json!(root);
    out["exists"] = json!(exists);
    out["account"] = json!({
        "id": LOCAL_ACCOUNT_ID,
        "name": cfg.get("name").and_then(Value::as_str).unwrap_or("本地存储"),
        "driver_type": "localfs",
        "native_local": true,
        "is_active": true,
        "is_default": false,
        "auth_status": if exists { "active" } else { "failed" },
        "config": cfg,
    });
    out
}

async fn local_status(State(st): State<Arc<AppState>>) -> Response {
    ok(local_status_json(&st))
}

async fn local_config_save(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let v = parse_body(&body)?;
    let name = v.get("name").and_then(Value::as_str).unwrap_or("").trim();
    let raw = v.get("root_path").and_then(Value::as_str).unwrap_or("").trim();
    if raw.is_empty() {
        return Err(bad("请选择本地根目录"));
    }
    let real = std::fs::canonicalize(raw).map_err(|e| bad(format!("本地根目录不可访问: {e}")))?;
    if !real.is_dir() {
        return Err(bad("本地根目录不是文件夹"));
    }
    if !container_path_allowed(&real) {
        return Err(bad("本地根目录不在允许的容器目录范围内"));
    }
    let cfg = json!({
        "name": if name.is_empty() { "本地存储" } else { name },
        "root_path": real.to_string_lossy(),
        "root_display": raw,
        "updated_at": now_secs(),
    });
    st.state.set_setting("local_account", cfg);
    Ok(ok(local_status_json(&st)))
}

async fn local_config_delete(State(st): State<Arc<AppState>>) -> Response {
    st.state.set_setting("local_account", Value::Null);
    ok(json!({"ok": true, "deleted": true}))
}

fn nas_public_list(st: &AppState) -> Vec<Value> {
    crate::nas::load_mounts(&st.state)
        .iter()
        .map(|m| m.public_json())
        .collect()
}

async fn nas_mounts_list(State(st): State<Arc<AppState>>) -> Response {
    ok(json!({
        "ok": true,
        "mounts": nas_public_list(&st),
        "capability": crate::nas::capability(),
    }))
}

fn nas_find_input<'a>(mounts: &'a [crate::nas::NasMount], id: &str) -> Option<crate::nas::NasMount> {
    mounts.iter().find(|m| m.id == id).cloned()
}

async fn nas_scan(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let v = parse_body(&body)?;
    let result = crate::nas::scan_nas(&st.state, &v).await.map_err(bad)?;
    Ok(ok(result))
}

async fn nas_mount_save(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let v = parse_body(&body)?;
    let id = json_str(&v, "id");
    let existing = if id.trim().is_empty() {
        None
    } else {
        nas_find_input(&crate::nas::load_mounts(&st.state), id.trim())
    };
    let old = existing.clone();
    let mount = crate::nas::upsert_from_input(&st.state, &v, existing).map_err(bad)?;
    let mut unmount_err = String::new();
    if let Some(old_mount) = old.as_ref() {
        if crate::nas::is_mounted(&old_mount.mount_path)
            && crate::nas::needs_remount(old_mount, &mount)
        {
            if let Err(err) = crate::nas::unmount_one(&st.state, old_mount).await {
                unmount_err = err;
            }
        }
    }
    let (mounted, error) = if !unmount_err.is_empty() {
        (crate::nas::is_mounted(&mount.mount_path), unmount_err)
    } else {
        match crate::nas::mount_one(&st.state, &mount).await {
            Ok(()) => (true, String::new()),
            Err(err) => (false, err),
        }
    };
    crate::nas::set_mount_error(&st.state, &mount.id, &error);
    let item = nas_find_input(&crate::nas::load_mounts(&st.state), &mount.id)
        .map(|m| m.public_json())
        .unwrap_or(Value::Null);
    Ok(ok(json!({
        "ok": true,
        "item": item,
        "mounted": mounted,
        "error": error,
    })))
}

async fn nas_mount_access(
    State(st): State<Arc<AppState>>,
    Path(id): Path<String>,
    body: Bytes,
) -> ApiResult {
    let v = parse_body(&body)?;
    let read_only = v
        .get("read_only")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let old = nas_find_input(&crate::nas::load_mounts(&st.state), &id)
        .ok_or_else(|| bad("NAS 挂载不存在"))?;
    let updated = crate::nas::update_read_only(&st.state, &id, read_only)
        .ok_or_else(|| bad("NAS 挂载不存在"))?;
    let was_mounted = crate::nas::is_mounted(&old.mount_path);
    let (mounted, error) = if was_mounted {
        match crate::nas::unmount_one(&st.state, &old).await {
            Ok(()) => match crate::nas::mount_one(&st.state, &updated).await {
                Ok(()) => (true, String::new()),
                Err(err) => (false, err),
            },
            Err(err) => (true, err),
        }
    } else {
        (false, String::new())
    };
    crate::nas::set_mount_error(&st.state, &id, &error);
    let item = nas_find_input(&crate::nas::load_mounts(&st.state), &id)
        .map(|m| m.public_json())
        .unwrap_or(Value::Null);
    Ok(ok(json!({
        "ok": true,
        "item": item,
        "mounted": mounted,
        "error": error,
    })))
}

async fn nas_mount_mount(
    State(st): State<Arc<AppState>>,
    Path(id): Path<String>,
) -> ApiResult {
    let mount = nas_find_input(&crate::nas::load_mounts(&st.state), &id)
        .ok_or_else(|| bad("NAS 挂载不存在"))?;
    let (mounted, error) = match crate::nas::mount_one(&st.state, &mount).await {
        Ok(()) => (true, String::new()),
        Err(err) => (false, err),
    };
    crate::nas::set_mount_error(&st.state, &id, &error);
    let item = nas_find_input(&crate::nas::load_mounts(&st.state), &id)
        .map(|m| m.public_json())
        .unwrap_or(Value::Null);
    Ok(ok(json!({"ok": true, "item": item, "mounted": mounted, "error": error})))
}

async fn nas_mount_unmount(
    State(st): State<Arc<AppState>>,
    Path(id): Path<String>,
) -> ApiResult {
    let mount = nas_find_input(&crate::nas::load_mounts(&st.state), &id)
        .ok_or_else(|| bad("NAS 挂载不存在"))?;
    if let Err(err) = crate::nas::unmount_one(&st.state, &mount).await {
        crate::nas::set_mount_error(&st.state, &id, &err);
        return Err(bad(err));
    }
    crate::nas::set_mount_error(&st.state, &id, "");
    let item = nas_find_input(&crate::nas::load_mounts(&st.state), &id)
        .map(|m| m.public_json())
        .unwrap_or(Value::Null);
    Ok(ok(json!({"ok": true, "item": item, "mounted": false})))
}

async fn nas_mount_delete(
    State(st): State<Arc<AppState>>,
    Path(id): Path<String>,
) -> ApiResult {
    let mount = nas_find_input(&crate::nas::load_mounts(&st.state), &id)
        .ok_or_else(|| bad("NAS 挂载不存在"))?;
    let _ = crate::nas::unmount_one(&st.state, &mount).await;
    let removed = crate::nas::remove_mount(&st.state, &id);
    Ok(ok(json!({"ok": true, "deleted": removed, "id": id})))
}

fn local_list_directory(st: &AppState, rel: &str) -> Result<Value, String> {
    let root = local_root_path(st)?;
    let rel_clean = rel.trim_matches('/');
    let target = if rel_clean.is_empty() {
        root.clone()
    } else {
        safe_join(&root, rel_clean).ok_or_else(|| "非法的本地目录".to_string())?
    };
    let real = std::fs::canonicalize(&target).map_err(|e| format!("目录不可访问: {e}"))?;
    if !real.starts_with(&root) || !real.is_dir() {
        return Err("目录不在本地存储根目录内".into());
    }
    let mut items = Vec::new();
    for entry in std::fs::read_dir(&real).map_err(|e| e.to_string())?.flatten() {
        let name = entry.file_name().to_string_lossy().to_string();
        if name.starts_with('.') {
            continue;
        }
        let meta = match entry.metadata() {
            Ok(m) => m,
            Err(_) => continue,
        };
        let is_dir = meta.is_dir();
        let rel_path = if rel_clean.is_empty() {
            name.clone()
        } else {
            format!("{rel_clean}/{name}")
        };
        let modified = meta
            .modified()
            .ok()
            .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
            .and_then(|d| chrono::DateTime::from_timestamp(d.as_secs() as i64, 0))
            .map(|d| d.with_timezone(&chrono::Local).format("%Y-%m-%d %H:%M").to_string())
            .unwrap_or_default();
        items.push(json!({
            "id": rel_path,
            "name": name,
            "path": rel_path,
            "is_dir": is_dir,
            "size": if is_dir { 0 } else { meta.len() },
            "modified": modified,
            "account_id": LOCAL_ACCOUNT_ID,
        }));
    }
    items.sort_by(|a, b| {
        let ad = a.get("is_dir").and_then(Value::as_bool).unwrap_or(false);
        let bd = b.get("is_dir").and_then(Value::as_bool).unwrap_or(false);
        bd.cmp(&ad).then_with(|| {
            a.get("name").and_then(Value::as_str).unwrap_or("").to_lowercase()
                .cmp(&b.get("name").and_then(Value::as_str).unwrap_or("").to_lowercase())
        })
    });
    Ok(json!({
        "ok": true,
        "account_id": LOCAL_ACCOUNT_ID,
        "parent_id": rel_clean,
        "path": rel_clean,
        "native_local": true,
        "items": items,
    }))
}

fn local_relative_path(st: &AppState, rel: &str) -> Result<PathBuf, String> {
    let root = local_root_path(st)?;
    let rel = rel.trim().trim_matches('/');
    if rel.is_empty() {
        return Ok(root);
    }
    let target = safe_join(&root, rel).ok_or_else(|| "非法的本地路径".to_string())?;
    let real = std::fs::canonicalize(&target).map_err(|e| format!("本地路径不可访问: {e}"))?;
    if !real.starts_with(&root) {
        return Err("本地路径不在存储根目录内".into());
    }
    Ok(real)
}

fn local_safe_name(name: &str) -> Result<&str, String> {
    let value = name.trim();
    if value.is_empty()
        || value == "."
        || value == ".."
        || value.contains('/')
        || value.contains('\\')
    {
        return Err("名称不能包含路径分隔符".into());
    }
    Ok(value)
}

fn local_delete_paths(st: &AppState, ids: &[String]) -> Result<usize, String> {
    let root = local_root_path(st)?;
    let mut count = 0;
    for rel in ids {
        let path = local_relative_path(st, rel)?;
        if path == root {
            return Err("不能删除本地存储根目录".into());
        }
        if path.is_dir() {
            std::fs::remove_dir_all(&path).map_err(|e| e.to_string())?;
        } else {
            std::fs::remove_file(&path).map_err(|e| e.to_string())?;
        }
        count += 1;
    }
    Ok(count)
}

fn local_rename_path(st: &AppState, rel: &str, new_name: &str) -> Result<String, String> {
    let source = local_relative_path(st, rel)?;
    let name = local_safe_name(new_name)?;
    let parent = source.parent().ok_or_else(|| "无法定位父目录".to_string())?;
    let target = parent.join(name);
    if target.exists() {
        return Err("目标名称已存在".into());
    }
    std::fs::rename(&source, &target).map_err(|e| e.to_string())?;
    Ok(target.to_string_lossy().to_string())
}

fn local_create_folder(st: &AppState, parent_rel: &str, name: &str) -> Result<Value, String> {
    let parent = local_relative_path(st, if parent_rel.is_empty() { "" } else { parent_rel })?;
    let name = local_safe_name(name)?;
    let target = parent.join(name);
    std::fs::create_dir(&target).map_err(|e| e.to_string())?;
    let root = local_root_path(st)?;
    let rel = target.strip_prefix(&root).unwrap_or(&target).to_string_lossy().replace('\\', "/");
    Ok(json!({"id": rel, "name": name, "is_dir": true}))
}

fn local_resolve_parent_dir(st: &AppState, rel: &str) -> Result<PathBuf, String> {
    let root = local_root_path(st)?;
    let rel = rel.trim().trim_matches('/');
    if rel.is_empty() || rel == "0" {
        return Ok(root);
    }
    let dir = local_relative_path(st, rel)?;
    if !dir.is_dir() {
        return Err("目标不是本地文件夹".into());
    }
    Ok(dir)
}

fn local_plan_transfer(
    st: &AppState,
    ids: &[String],
    target_parent: &str,
) -> Result<Vec<(PathBuf, PathBuf)>, String> {
    let root = local_root_path(st)?;
    let target_dir = local_resolve_parent_dir(st, target_parent)?;
    let mut plan: Vec<(PathBuf, PathBuf)> = Vec::with_capacity(ids.len());
    let mut destinations: HashSet<PathBuf> = HashSet::new();
    for rel in ids {
        let rel = rel.trim();
        if rel.is_empty() {
            continue;
        }
        let src = local_relative_path(st, rel)?;
        if src == root {
            return Err("不能移动或复制本地存储根目录".into());
        }
        if target_dir == src || (src.is_dir() && target_dir.starts_with(&src)) {
            return Err("不能把文件夹移动到它自己或它的子目录里".into());
        }
        let name = src
            .file_name()
            .ok_or_else(|| "无法读取项目名称".to_string())?
            .to_os_string();
        let dest = target_dir.join(&name);
        if dest == src || dest.exists() || destinations.contains(&dest) {
            return Err(format!(
                "目标目录已存在同名项目：{}",
                name.to_string_lossy()
            ));
        }
        destinations.insert(dest.clone());
        plan.push((src, dest));
    }
    if plan.is_empty() {
        return Err("缺少要操作的项目".into());
    }
    Ok(plan)
}

fn local_move_paths(st: &AppState, ids: &[String], target_parent: &str) -> Result<usize, String> {
    let plan = local_plan_transfer(st, ids, target_parent)?;
    let mut moved = 0usize;
    for (src, dest) in plan {
        let label = src
            .file_name()
            .map(|s| s.to_string_lossy().to_string())
            .unwrap_or_default();
        std::fs::rename(&src, &dest).map_err(|e| format!("移动「{label}」失败：{e}"))?;
        moved += 1;
    }
    Ok(moved)
}

fn local_copy_recursive(src: &FsPath, dest: &PathBuf, root: &PathBuf) -> Result<(), String> {
    let real = std::fs::canonicalize(src)
        .map_err(|e| format!("源项目不可访问：{e}"))?;
    if !real.starts_with(root) {
        return Err("源项目不在本地存储根目录内".into());
    }
    let meta = std::fs::metadata(&real).map_err(|e| format!("读取源项目失败：{e}"))?;
    if meta.is_dir() {
        std::fs::create_dir_all(dest).map_err(|e| format!("创建目标目录失败：{e}"))?;
        for entry in std::fs::read_dir(&real).map_err(|e| format!("读取目录失败：{e}"))?.flatten() {
            let child = entry.path();
            let child_dest = dest.join(entry.file_name());
            local_copy_recursive(&child, &child_dest, root)?;
        }
    } else {
        if let Some(parent) = dest.parent() {
            std::fs::create_dir_all(parent).map_err(|e| format!("创建目标目录失败：{e}"))?;
        }
        std::fs::copy(&real, dest).map_err(|e| format!("复制文件失败：{e}"))?;
    }
    Ok(())
}

fn local_copy_paths(st: &AppState, ids: &[String], target_parent: &str) -> Result<usize, String> {
    let plan = local_plan_transfer(st, ids, target_parent)?;
    let root = local_root_path(st)?;
    let mut copied = 0usize;
    for (src, dest) in plan {
        if let Err(e) = local_copy_recursive(&src, &dest, &root) {
            if dest.is_dir() {
                let _ = std::fs::remove_dir_all(&dest);
            } else {
                let _ = std::fs::remove_file(&dest);
            }
            return Err(e);
        }
        copied += 1;
    }
    Ok(copied)
}

fn local_file_media_type(name: &str) -> &'static str {
    match name.rsplit('.').next().unwrap_or("").to_ascii_lowercase().as_str() {
        "mp4" | "m4v" => "video/mp4",
        "mkv" => "video/x-matroska",
        "webm" => "video/webm",
        "mov" => "video/quicktime",
        "avi" => "video/x-msvideo",
        "ts" | "m2ts" => "video/mp2t",
        "mp3" => "audio/mpeg",
        "flac" => "audio/flac",
        "wav" => "audio/wav",
        "m4a" => "audio/mp4",
        "aac" => "audio/aac",
        "jpg" | "jpeg" => "image/jpeg",
        "png" => "image/png",
        "gif" => "image/gif",
        "webp" => "image/webp",
        "svg" => "image/svg+xml",
        "txt" => "text/plain; charset=utf-8",
        "srt" => "text/plain; charset=utf-8",
        "ass" | "ssa" => "text/plain; charset=utf-8",
        "json" => "application/json; charset=utf-8",
        _ => "application/octet-stream",
    }
}

async fn local_file(
    State(st): State<Arc<AppState>>,
    Query(q): Query<HashMap<String, String>>,
    headers: HeaderMap,
) -> Response {
    let rel = q.get("path").cloned().unwrap_or_default();
    let path = match local_relative_path(&st, &rel) {
        Ok(p) => p,
        Err(e) => return ApiError::new(StatusCode::NOT_FOUND, e).into_response(),
    };
    let meta = match tokio::fs::metadata(&path).await {
        Ok(m) if m.is_file() => m,
        Ok(_) => return ApiError::new(StatusCode::BAD_REQUEST, "不是文件").into_response(),
        Err(e) => return ApiError::new(StatusCode::NOT_FOUND, e.to_string()).into_response(),
    };
    let total = meta.len();
    let name = path.file_name().and_then(|s| s.to_str()).unwrap_or("");
    let download = q
        .get("download")
        .map(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "on" | "yes"))
        .unwrap_or(false);
    let range = headers
        .get(header::RANGE)
        .and_then(|v| v.to_str().ok())
        .and_then(|raw| raw.strip_prefix("bytes="))
        .and_then(|raw| raw.split(',').next())
        .and_then(|raw| {
            let (a, b) = raw.split_once('-')?;
            let start = a.parse::<u64>().ok()?;
            let end = if b.is_empty() { total.saturating_sub(1) } else { b.parse::<u64>().ok()? };
            (start <= end && start < total).then_some((start, end.min(total.saturating_sub(1))))
        });
    let (start, end, status) = match range {
        Some((start, end)) => (start, end, StatusCode::PARTIAL_CONTENT),
        None => (0, total.saturating_sub(1), StatusCode::OK),
    };
    let len = if total == 0 { 0 } else { end.saturating_sub(start) + 1 };
    let mut file = match tokio::fs::File::open(&path).await {
        Ok(f) => f,
        Err(e) => return ApiError::new(StatusCode::NOT_FOUND, e.to_string()).into_response(),
    };
    if start > 0 && file.seek(SeekFrom::Start(start)).await.is_err() {
        return ApiError::new(StatusCode::RANGE_NOT_SATISFIABLE, "Range 无效").into_response();
    }
    let body = Body::from_stream(ReaderStream::new(file.take(len)));
    let mut builder = Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, local_file_media_type(name))
        .header(header::CONTENT_LENGTH, len.to_string())
        .header(header::ACCEPT_RANGES, "bytes");
    if status == StatusCode::PARTIAL_CONTENT {
        builder = builder.header(
            header::CONTENT_RANGE,
            format!("bytes {start}-{end}/{total}"),
        );
    }
    if download {
        if let Ok(cd) = axum::http::HeaderValue::from_str(&crate::playback::content_disposition_attachment(name)) {
            builder = builder.header(header::CONTENT_DISPOSITION, cd);
        }
    }
    builder.body(body).unwrap_or_else(|e| ApiError::new(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response())
}

async fn fs_list(State(_st): State<Arc<AppState>>, Query(q): Query<HashMap<String, String>>) -> Response {
    let raw = q.get("path").cloned().unwrap_or_else(|| "/".into());
    let real = std::fs::canonicalize(&raw).unwrap_or_else(|_| PathBuf::from(&raw));
    if !container_path_allowed(&real) || !real.is_dir() {
        return ok_status(StatusCode::BAD_REQUEST, json!({"ok": false, "error": "只能浏览容器内的白名单目录(/state、/cache、/avatars、/mnt、/data、/tmp)"}));
    }
    let mut items = Vec::new();
    if let Ok(entries) = std::fs::read_dir(&real) {
        for e in entries.flatten() {
            let name = e.file_name().to_string_lossy().to_string();
            if name.starts_with('.') || !e.path().is_dir() {
                continue;
            }
            items.push(json!({"name": name, "path": e.path(), "is_dir": true}));
        }
    }
    items.sort_by(|a, b| a.get("name").and_then(Value::as_str).unwrap_or("").cmp(b.get("name").and_then(Value::as_str).unwrap_or("")));
    ok(json!({"ok": true, "path": real, "parent": real.parent().unwrap_or(FsPath::new("/")), "items": items}))
}

async fn favorites_get(State(st): State<Arc<AppState>>) -> Response {
    ok(json!({"ok": true, "favorites": st.state.get_setting("browse_favorites", json!([]))}))
}

async fn favorites_post(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let v = parse_body(&body)?;
    let fav = v.get("favorites").cloned().unwrap_or_else(|| v.clone());
    st.state.set_setting("browse_favorites", fav.clone());
    Ok(ok(json!({"ok": true, "favorites": fav})))
}

async fn avatar_file(State(st): State<Arc<AppState>>, Path(file): Path<String>) -> Response {
    if !regex::Regex::new(r"^[0-9a-f]{20}\.jpg$").map(|r| r.is_match(&file)).unwrap_or(false) {
        return ApiError::new(StatusCode::NOT_FOUND, "not found").into_response();
    }
    let path = PathBuf::from(avatar_dir(&st)).join(&file);
    match tokio::fs::read(&path).await {
        Ok(bytes) => (StatusCode::OK, [(header::CONTENT_TYPE, "image/jpeg")], bytes).into_response(),
        Err(_) => ApiError::new(StatusCode::NOT_FOUND, "not found").into_response(),
    }
}

// ---------------------------------------------------------------- poster / runtime
async fn poster_dirs(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let v = parse_body(&body).unwrap_or_else(|_| json!({}));
    let sub = v.get("path").or_else(|| v.get("sub")).and_then(Value::as_str).unwrap_or("");
    let root = st.cfg.strm_root.clone();
    let Some(base) = safe_join(FsPath::new(&root), sub) else {
        return Err(bad("路径越界"));
    };
    let mut dirs = Vec::new();
    if let Ok(entries) = std::fs::read_dir(&base) {
        for e in entries.flatten() {
            if e.path().is_dir() {
                let name = e.file_name().to_string_lossy().to_string();
                let rel = e.path().strip_prefix(&root).unwrap_or(&e.path()).to_string_lossy().replace('\\', "/");
                dirs.push(json!({"name": name, "path": rel}));
            }
        }
    }
    dirs.sort_by(|a, b| a.get("name").and_then(Value::as_str).unwrap_or("").cmp(b.get("name").and_then(Value::as_str).unwrap_or("")));
    Ok(ok(json!({"ok": true, "path": sub, "dirs": dirs})))
}

async fn poster_scan(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let v = parse_body(&body).unwrap_or_else(|_| json!({}));
    let sub = v.get("path").or_else(|| v.get("sub")).and_then(Value::as_str).unwrap_or("");
    let root = st.cfg.strm_root.clone();
    let Some(base) = safe_join(FsPath::new(&root), sub) else {
        return Err(bad("路径越界"));
    };
    let mut items = Vec::new();
    let mut stack = vec![base.clone()];
    while let Some(cur) = stack.pop() {
        let Ok(entries) = std::fs::read_dir(&cur) else { continue };
        for e in entries.flatten() {
            let p = e.path();
            if p.is_dir() {
                stack.push(p);
            } else if p.extension().and_then(|s| s.to_str()).map(|s| s.eq_ignore_ascii_case("strm")).unwrap_or(false) {
                let rel = p.strip_prefix(&root).unwrap_or(&p).to_string_lossy().replace('\\', "/");
                let name = p.file_name().unwrap_or_default().to_string_lossy().to_string();
                let dir = p.parent().and_then(|d| d.strip_prefix(&root).ok()).map(|d| d.to_string_lossy().replace('\\', "/")).unwrap_or_default();
                let has = ["poster.jpg", "folder.jpg"].iter().any(|n| p.parent().map(|d| d.join(n).exists()).unwrap_or(false));
                items.push(json!({"rel": rel, "name": name, "dir": dir, "has_poster": has, "size": std::fs::metadata(&p).map(|m| m.len()).unwrap_or(0)}));
            }
        }
    }
    items.sort_by(|a, b| a.get("rel").and_then(Value::as_str).unwrap_or("").cmp(b.get("rel").and_then(Value::as_str).unwrap_or("")));
    Ok(ok(json!({"ok": true, "items": items})))
}

async fn poster_generate(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let _ = parse_body(&body).unwrap_or_else(|_| json!({}));
    let msg = if crate::ffmpeg::which(&st.cfg.state_dir).is_none() {
        "尚未安装 FFmpeg，请先在海报生成面板点击「安装 FFmpeg」"
    } else {
        "当前 Rust 版本未内置 FFmpeg 抽帧;请安装 ffmpeg 后使用原版海报功能,或在后续版本启用。"
    };
    Ok(ok(json!({"ok": false, "error": msg})))
}

async fn poster_status(State(st): State<Arc<AppState>>) -> Response {
    ok(json!({"ok": true, "job": {"state": "idle"}, "ffmpeg": crate::ffmpeg::which(&st.cfg.state_dir).is_some()}))
}

async fn runtime_ffmpeg(State(st): State<Arc<AppState>>) -> Response {
    ok(st.ffmpeg.status(&st.cfg.state_dir))
}

async fn runtime_ffmpeg_install(State(st): State<Arc<AppState>>) -> Response {
    match st.ffmpeg.start_install(&st.cfg.state_dir) {
        Ok(()) => ok_status(StatusCode::ACCEPTED, json!({"ok": true, "installing": true})),
        Err(e) => ok_status(StatusCode::CONFLICT, json!({"ok": false, "error": e})),
    }
}

// ---------------------------------------------------------------- downloader (HLS / m3u8)
pub(crate) fn resolve_local_target_dir(st: &AppState, rel: &str) -> Result<String, String> {
    let root = local_root_path(st)?;
    let rel = rel.trim_matches('/');
    let target = if rel.is_empty() {
        root.clone()
    } else {
        safe_join(&root, rel).ok_or_else(|| "非法的本地目录".to_string())?
    };
    let real = std::fs::canonicalize(&target).map_err(|e| format!("目录不可访问: {e}"))?;
    if !real.starts_with(&root) || !real.is_dir() {
        return Err("目录不在本地存储根目录内".into());
    }
    Ok(real.to_string_lossy().to_string())
}

fn check_dir_writable(dir: &FsPath) -> Result<(), String> {
    let probe = dir.join(format!(".ark_write_test_{}", std::process::id()));
    match std::fs::write(&probe, b"ok") {
        Ok(_) => {
            let _ = std::fs::remove_file(&probe);
            Ok(())
        }
        Err(e) => Err(format!("目录不可写: {e}")),
    }
}

fn normalize_scope_volume(raw: &Value) -> Option<Value> {
    if !raw.is_object() {
        return None;
    }
    let aid = raw
        .get("account_id")
        .and_then(|x| {
            x.as_i64()
                .or_else(|| x.as_str().and_then(|s| s.trim().parse::<i64>().ok()))
        })
        .unwrap_or(0);
    if aid == 0 || aid == NATIVE_ACCOUNT_ID || aid < LOCAL_ACCOUNT_ID {
        return None;
    }
    let path = raw
        .get("path")
        .and_then(Value::as_str)
        .unwrap_or("")
        .replace('\\', "/")
        .trim_matches('/')
        .to_string();
    let account_name = raw
        .get("account_name")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_string();
    let mut name = raw
        .get("name")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_string();
    if name.is_empty() {
        name = if path.is_empty() {
            "根目录".to_string()
        } else {
            path.rsplit('/').next().unwrap_or("").to_string()
        };
    }
    Some(json!({
        "account_id": aid,
        "account_name": account_name,
        "path": path,
        "name": name,
    }))
}

const MAX_MATCH_SCOPE_VOLUMES: usize = 50;

fn push_scope_volume(
    out: &mut Vec<Value>,
    seen: &mut HashSet<(i64, String)>,
    vol: Value,
) {
    let aid = vol.get("account_id").and_then(Value::as_i64).unwrap_or(0);
    let path = vol.get("path").and_then(Value::as_str).unwrap_or("").to_string();
    if seen.insert((aid, path)) {
        out.push(vol);
    }
}

/// Normalize the configured fixed search directories. New payloads carry a
/// `volumes` array (multiple directories across local + engine accounts);
/// legacy payloads with a single `volume` object are still accepted.
fn normalize_scope_volumes(raw: &Value) -> Result<Vec<Value>, String> {
    let mut out: Vec<Value> = Vec::new();
    let mut seen: HashSet<(i64, String)> = HashSet::new();
    if let Some(volumes_raw) = raw.get("volumes") {
        if volumes_raw.is_null() {
            return Ok(out);
        }
        let arr = volumes_raw
            .as_array()
            .ok_or_else(|| "固定搜索目录列表格式无效".to_string())?;
        if arr.len() > MAX_MATCH_SCOPE_VOLUMES {
            return Err(format!(
                "固定搜索目录最多添加 {} 个",
                MAX_MATCH_SCOPE_VOLUMES
            ));
        }
        for item in arr {
            match normalize_scope_volume(item) {
                Some(vol) => push_scope_volume(&mut out, &mut seen, vol),
                None => {
                    return Err(if item.is_object() {
                        "所选目录无效（仅支持本地硬盘或网盘引擎存储账号）".to_string()
                    } else {
                        "固定搜索目录格式无效".to_string()
                    });
                }
            }
        }
        return Ok(out);
    }
    if let Some(volume_raw) = raw.get("volume") {
        if !volume_raw.is_null() {
            match normalize_scope_volume(volume_raw) {
                Some(vol) => push_scope_volume(&mut out, &mut seen, vol),
                None => {
                    return Err(if volume_raw.is_object() {
                        "所选卷无效（仅支持本地硬盘或网盘引擎存储账号）".to_string()
                    } else {
                        "固定搜索目录格式无效".to_string()
                    });
                }
            }
        }
    }
    Ok(out)
}

fn normalize_scope_pools(raw: &Value) -> Result<Vec<Value>, String> {
    let mut out: Vec<Value> = Vec::new();
    let mut seen: HashSet<i64> = HashSet::new();
    let Some(pools_raw) = raw.get("pools") else {
        return Ok(out);
    };
    if pools_raw.is_null() {
        return Ok(out);
    }
    let arr = pools_raw
        .as_array()
        .ok_or_else(|| "存储池搜索列表格式无效".to_string())?;
    if arr.len() > MAX_MATCH_SCOPE_VOLUMES {
        return Err(format!("存储池最多选择 {} 个", MAX_MATCH_SCOPE_VOLUMES));
    }
    for item in arr {
        let Some(obj) = item.as_object() else {
            return Err("存储池格式无效".to_string());
        };
        let aid = obj
            .get("account_id")
            .and_then(|x| {
                x.as_i64()
                    .or_else(|| x.as_str().and_then(|s| s.trim().parse::<i64>().ok()))
            })
            .unwrap_or(0);
        if aid != LOCAL_ACCOUNT_ID && aid <= 0 {
            return Err("所选存储池无效（仅支持本地硬盘或网盘引擎存储账号）".to_string());
        }
        if !seen.insert(aid) {
            continue;
        }
        let account_name = obj
            .get("account_name")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_string();
        let mut name = obj
            .get("name")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_string();
        if name.is_empty() {
            name = if !account_name.is_empty() {
                account_name.clone()
            } else if aid == LOCAL_ACCOUNT_ID {
                "本地硬盘".to_string()
            } else {
                format!("账号 #{aid}")
            };
        }
        out.push(json!({
            "account_id": aid,
            "account_name": if account_name.is_empty() { name.clone() } else { account_name },
            "name": name,
            "path": "",
        }));
    }
    Ok(out)
}

fn scope_pool_entries(scope: &Value) -> Vec<(i64, String)> {
    let mut out: Vec<(i64, String)> = Vec::new();
    let mut seen: HashSet<i64> = HashSet::new();
    if let Some(arr) = scope.get("pools").and_then(Value::as_array) {
        for item in arr {
            let aid = item.get("account_id").and_then(Value::as_i64).unwrap_or(0);
            if (aid == LOCAL_ACCOUNT_ID || aid > 0) && seen.insert(aid) {
                out.push((aid, String::new()));
            }
        }
    }
    out
}

fn normalize_match_scope(raw: &Value) -> Result<Value, String> {
    let mode_raw = raw
        .get("mode")
        .and_then(Value::as_str)
        .unwrap_or("global")
        .trim()
        .to_ascii_lowercase();
    let volumes = normalize_scope_volumes(raw)?;
    let pools = normalize_scope_pools(raw)?;
    let mode = match mode_raw.as_str() {
        "volume" | "dir" => {
            if volumes.is_empty() {
                return Err("请先添加至少一个固定搜索目录（存储账号与目录）".to_string());
            }
            "volume"
        }
        "pool" => {
            if pools.is_empty() {
                return Err("请先选择至少一个存储池（本地硬盘或网盘账号）".to_string());
            }
            "pool"
        }
        _ => "global",
    };
    let volume = volumes.first().cloned().unwrap_or(Value::Null);
    Ok(json!({
        "mode": mode,
        "volume": volume,
        "volumes": volumes,
        "pools": pools,
        "updated_at": raw.get("updated_at").and_then(Value::as_i64).unwrap_or_else(now_secs),
    }))
}

fn push_scope_entry(
    out: &mut Vec<(i64, String)>,
    seen: &mut HashSet<(i64, String)>,
    raw: &Value,
) {
    if let Some(vol) = normalize_scope_volume(raw) {
        let aid = vol.get("account_id").and_then(Value::as_i64).unwrap_or(0);
        let path = vol.get("path").and_then(Value::as_str).unwrap_or("").to_string();
        if (aid == LOCAL_ACCOUNT_ID || aid > 0) && seen.insert((aid, path.clone())) {
            out.push((aid, path));
        }
    }
}

fn scope_volume_entries(scope: &Value) -> Vec<(i64, String)> {
    let mut out: Vec<(i64, String)> = Vec::new();
    let mut seen: HashSet<(i64, String)> = HashSet::new();
    if let Some(arr) = scope.get("volumes").and_then(Value::as_array) {
        for item in arr {
            push_scope_entry(&mut out, &mut seen, item);
        }
    } else if let Some(vol) = scope.get("volume") {
        if !vol.is_null() {
            push_scope_entry(&mut out, &mut seen, vol);
        }
    }
    out
}

const DOWNLOADER_SCOPE_SETTING: &str = "downloader_match_scope";

fn global_scope_value() -> Value {
    json!({"mode": "global", "volume": Value::Null, "volumes": [], "pools": []})
}

fn invalid_scope_value(message: &str) -> Value {
    json!({"mode": "invalid", "volume": Value::Null, "volumes": [], "pools": [], "error": message})
}

/// 下载器固定搜索范围解析结果。配置损坏时进入 invalid（fail-closed），绝不静默退回 global。
#[derive(Clone, Debug)]
struct DownloaderScopeState {
    mode: String,
    entries: Vec<(i64, String)>,
    error: Option<String>,
}

fn parse_downloader_scope(st: &AppState) -> DownloaderScopeState {
    let stored = st.state.get_setting(DOWNLOADER_SCOPE_SETTING, Value::Null);
    if stored.is_null() {
        return DownloaderScopeState {
            mode: "global".into(),
            entries: Vec::new(),
            error: None,
        };
    }
    if !stored.is_object() {
        return DownloaderScopeState {
            mode: "invalid".into(),
            entries: Vec::new(),
            error: Some("下载器固定搜索范围配置已损坏，已拒绝搜索；请在下载器设置中重新保存固定搜索范围".into()),
        };
    }
    let raw_mode = stored
        .get("mode")
        .and_then(Value::as_str)
        .map(|s| s.trim().to_ascii_lowercase());
    if !matches!(
        raw_mode.as_deref(),
        Some("global") | Some("volume") | Some("dir") | Some("pool")
    ) {
        return DownloaderScopeState {
            mode: "invalid".into(),
            entries: Vec::new(),
            error: Some(format!(
                "下载器固定搜索范围配置无效（缺少或未知 mode: {}），已拒绝搜索；请在下载器设置中重新保存固定搜索范围",
                raw_mode.unwrap_or_default()
            )),
        };
    }
    match normalize_match_scope(&stored) {
        Ok(scope) => {
            let mode = scope
                .get("mode")
                .and_then(Value::as_str)
                .unwrap_or("global")
                .to_string();
            let entries = match mode.as_str() {
                "volume" => scope_volume_entries(&scope),
                "pool" => scope_pool_entries(&scope),
                _ => Vec::new(),
            };
            DownloaderScopeState {
                mode,
                entries,
                error: None,
            }
        }
        Err(e) => DownloaderScopeState {
            mode: "invalid".into(),
            entries: Vec::new(),
            error: Some(format!(
                "下载器固定搜索范围配置无效（{e}），已拒绝搜索；请在下载器设置中重新保存固定搜索范围"
            )),
        },
    }
}

fn current_match_scope(st: &AppState) -> Value {
    let parsed = parse_downloader_scope(st);
    if let Some(err) = parsed.error {
        return invalid_scope_value(&err);
    }
    if parsed.mode == "global" {
        return global_scope_value();
    }
    let stored = st.state.get_setting(DOWNLOADER_SCOPE_SETTING, Value::Null);
    normalize_match_scope(&stored).unwrap_or_else(|e| invalid_scope_value(&e))
}

/// 搜索接口实际生效的范围。
/// - 后端固定范围为 global 时：显式 global → Global；显式目录（scope:"dir"/"dirs" + path/paths）→ Paths。
/// - 后端固定范围为 volume/pool 时：固定范围强制生效；显式目录必须落在固定范围内（FixedPaths）；
///   global/scope=global 一律 Invalid（拒绝绕过）；配置损坏同样 Invalid（fail-closed）。
#[derive(Clone, Debug)]
enum EffectiveSearchScope {
    Global,
    Fixed(Vec<(i64, String)>),
    Paths(Vec<String>),
    FixedPaths {
        entries: Vec<(i64, String)>,
        paths: Vec<String>,
    },
    Invalid(String),
}

fn scope_str_global(v: &Value) -> bool {
    json_bool(v, "global", false)
        || matches!(json_str(v, "scope").trim(), "global" | "all")
}

fn collect_request_paths(v: &Value) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for key in ["paths", "dirs", "directories", "search_paths"] {
        if let Some(arr) = v.get(key).and_then(Value::as_array) {
            for p in arr {
                if let Some(raw) = p.as_str() {
                    let norm = norm_scope_path(raw);
                    if !norm.is_empty() && !out.contains(&norm) {
                        out.push(norm);
                    }
                }
            }
        }
    }
    if let Some(raw) = v.get("path").and_then(Value::as_str) {
        let norm = norm_scope_path(raw);
        if !norm.is_empty() && !out.contains(&norm) {
            out.push(norm);
        }
    }
    out
}

fn norm_scope_path(raw: &str) -> String {
    raw.replace('\\', "/")
        .trim_matches('/')
        .trim()
        .to_string()
}

/// path 是否在 scope 目录内（自动兼容 Zpool/ 前缀差异；scope 为空表示账号根目录）。
fn scope_path_within(path: &str, scope: &str) -> bool {
    let p = norm_scope_path(path);
    let s = norm_scope_path(scope);
    if s.is_empty() {
        return !p.is_empty();
    }
    if p == s || p.starts_with(&format!("{s}/")) {
        return true;
    }
    let p_rel = p.strip_prefix("Zpool/").unwrap_or(&p);
    let s_rel = s.strip_prefix("Zpool/").unwrap_or(&s);
    if s_rel.is_empty() {
        return !p_rel.is_empty();
    }
    p_rel == s_rel || p_rel.starts_with(&format!("{s_rel}/"))
}

fn resolve_effective_search_scope(st: &AppState, v: &Value) -> EffectiveSearchScope {
    let parsed = parse_downloader_scope(st);
    if let Some(err) = parsed.error {
        return EffectiveSearchScope::Invalid(err);
    }
    let stored_fixed = parsed.mode != "global";
    let scope_str = json_str(v, "scope");
    let wants_dirs = matches!(scope_str.trim(), "dir" | "dirs");
    let has_paths_array = v.get("paths").map(|x| x.is_array()).unwrap_or(false);
    let explicit_paths = if wants_dirs || has_paths_array {
        collect_request_paths(v)
    } else {
        Vec::new()
    };
    if scope_str_global(v) {
        return if stored_fixed {
            EffectiveSearchScope::Invalid(
                "下载器已启用固定搜索范围，禁止使用 global / scope=global 跳过固定范围；请在下载器设置中调整固定搜索范围，或走手动搜索入口".to_string(),
            )
        } else {
            EffectiveSearchScope::Global
        };
    }
    match (stored_fixed, explicit_paths.is_empty()) {
        (false, true) => EffectiveSearchScope::Global,
        (false, false) => EffectiveSearchScope::Paths(explicit_paths),
        (true, true) => EffectiveSearchScope::Fixed(parsed.entries),
        (true, false) => EffectiveSearchScope::FixedPaths {
            entries: parsed.entries,
            paths: explicit_paths,
        },
    }
}

/// 单个账号在固定范围里的约束。
#[derive(Clone, Debug)]
enum AccountPathScope {
    All,
    Paths(Vec<String>),
    Denied,
}

fn account_scope_for(entries: &[(i64, String)], aid: i64) -> AccountPathScope {
    let mut found = false;
    let mut paths: Vec<String> = Vec::new();
    for (entry_aid, path) in entries {
        if *entry_aid != aid {
            continue;
        }
        found = true;
        let norm = norm_scope_path(path);
        if norm.is_empty() {
            return AccountPathScope::All;
        }
        if !paths.contains(&norm) {
            paths.push(norm);
        }
    }
    if !found {
        AccountPathScope::Denied
    } else {
        AccountPathScope::Paths(paths)
    }
}

/// 把范围解析结果落到某个账号：显式目录必须同时落在固定范围内的该账号目录里。
fn account_scope_for_spec(spec: &EffectiveSearchScope, aid: i64) -> AccountPathScope {
    match spec {
        EffectiveSearchScope::Global => AccountPathScope::All,
        EffectiveSearchScope::Fixed(entries) => account_scope_for(entries, aid),
        EffectiveSearchScope::Paths(paths) => AccountPathScope::Paths(paths.clone()),
        EffectiveSearchScope::FixedPaths { entries, paths } => {
            let fixed = account_scope_for(entries, aid);
            match fixed {
                AccountPathScope::Denied => AccountPathScope::Denied,
                AccountPathScope::All => AccountPathScope::Paths(paths.clone()),
                AccountPathScope::Paths(fixed_paths) => {
                    let mut out: Vec<String> = Vec::new();
                    for p in paths {
                        if fixed_paths
                            .iter()
                            .any(|f| f.is_empty() || scope_path_within(p, f))
                            && !out.contains(p)
                        {
                            out.push(p.clone());
                        }
                    }
                    if out.is_empty() {
                        AccountPathScope::Denied
                    } else {
                        AccountPathScope::Paths(out)
                    }
                }
            }
        }
        EffectiveSearchScope::Invalid(_) => AccountPathScope::Denied,
    }
}

fn path_in_account_scope(path: &str, scope: &AccountPathScope) -> bool {
    match scope {
        AccountPathScope::All => true,
        AccountPathScope::Denied => false,
        AccountPathScope::Paths(paths) => {
            let norm = norm_scope_path(path);
            if norm.is_empty() {
                return false;
            }
            paths.iter().any(|p| scope_path_within(&norm, p))
        }
    }
}

/// 本地 STRM 命中项受固定范围约束：None 表示全局不限；Some(空) 表示全部不允许。
fn local_scope_filter(spec: &EffectiveSearchScope) -> Option<Vec<String>> {
    match spec {
        EffectiveSearchScope::Global => None,
        EffectiveSearchScope::Paths(paths) => Some(paths.clone()),
        EffectiveSearchScope::Fixed(entries) => Some(
            local_scope_dirs(entries)
                .into_iter()
                .map(|(p, _)| p)
                .collect(),
        ),
        EffectiveSearchScope::FixedPaths { entries, paths } => {
            let dirs: Vec<String> = local_scope_dirs(entries)
                .into_iter()
                .map(|(p, _)| p)
                .collect();
            if dirs.is_empty() {
                return Some(Vec::new());
            }
            Some(
                paths
                    .iter()
                    .filter(|p| dirs.iter().any(|d| scope_path_within(p, d)))
                    .cloned()
                    .collect(),
            )
        }
        EffectiveSearchScope::Invalid(_) => Some(Vec::new()),
    }
}

fn local_strm_in_scope(it: &Value, scope: &Option<Vec<String>>) -> bool {
    let Some(paths) = scope else {
        return true;
    };
    if paths.is_empty() {
        return false;
    }
    let mut rel = json_str(it, "local_rel");
    if rel.is_empty() {
        rel = json_str(it, "path");
    }
    let rel = rel.replace('\\', "/");
    let rel = rel.trim_matches('/');
    paths.iter().any(|p| p.is_empty() || scope_path_within(rel, p))
}

fn local_scope_dirs(entries: &[(i64, String)]) -> Vec<(String, bool)> {
    let mut out: Vec<(String, bool)> = Vec::new();
    for (aid, path) in entries {
        if *aid != LOCAL_ACCOUNT_ID {
            continue;
        }
        let norm = norm_scope_path(path);
        if !out.iter().any(|(p, _)| p == &norm) {
            out.push((norm, true));
        }
    }
    out
}

#[cfg(test)]
mod match_scope_tests {
    use super::*;

    fn scope_volume(aid: i64, path: &str) -> Value {
        json!({"account_id": aid, "account_name": format!("账号 {aid}"), "path": path})
    }

    #[test]
    fn normalize_match_scope_supports_multiple_directories_and_legacy_volume() {
        let normalized = normalize_match_scope(&json!({
            "mode": "volume",
            "volumes": [
                scope_volume(-2, "/mswu/mov-91/"),
                scope_volume(7, "电影/动作"),
                scope_volume(-2, "mswu/mov-91"),
            ]
        }))
        .unwrap();
        assert_eq!(normalized["mode"], "volume");
        let volumes = normalized["volumes"].as_array().unwrap();
        assert_eq!(volumes.len(), 2);
        assert_eq!(volumes[0]["account_id"], -2);
        assert_eq!(volumes[0]["path"], "mswu/mov-91");
        assert_eq!(volumes[0]["name"], "mov-91");
        assert_eq!(volumes[1]["account_id"], 7);
        assert_eq!(volumes[1]["path"], "电影/动作");
        assert_eq!(normalized["volume"], volumes[0]);
        assert_eq!(
            scope_volume_entries(&normalized),
            vec![
                (-2, "mswu/mov-91".to_string()),
                (7, "电影/动作".to_string())
            ]
        );

        let legacy = normalize_match_scope(&json!({
            "mode": "volume",
            "volume": {"account_id": 5, "path": "a/b", "name": "b"}
        }))
        .unwrap();
        assert_eq!(legacy["volumes"].as_array().unwrap().len(), 1);
        assert_eq!(legacy["volume"]["account_id"], 5);
        assert_eq!(legacy["volumes"][0]["path"], "a/b");
        assert_eq!(legacy["volumes"][0]["name"], "b");
    }

    #[test]
    fn normalize_match_scope_global_keeps_last_directories() {
        let normalized = normalize_match_scope(&json!({
            "mode": "global",
            "volumes": [scope_volume(-2, "a"), scope_volume(3, "b/c")]
        }))
        .unwrap();
        assert_eq!(normalized["mode"], "global");
        assert_eq!(normalized["volumes"].as_array().unwrap().len(), 2);
        assert_eq!(normalized["volume"]["path"], "a");
        let empty =
            normalize_match_scope(&json!({"mode": "global", "volume": null})).unwrap();
        assert_eq!(empty["mode"], "global");
        assert_eq!(empty["volumes"].as_array().unwrap().len(), 0);
        assert!(empty["volume"].is_null());
    }

    #[test]
    fn normalize_match_scope_supports_storage_pool_search() {
        let normalized = normalize_match_scope(&json!({
            "mode": "pool",
            "pools": [
                {"account_id": -2, "account_name": "本地硬盘"},
                {"account_id": 7, "account_name": "115 主号", "name": "115 主号"},
                {"account_id": 7, "account_name": "重复账号"},
                {"account_id": 9}
            ],
            "volumes": [scope_volume(-2, "a")]
        }))
        .unwrap();
        assert_eq!(normalized["mode"], "pool");
        let pools = normalized["pools"].as_array().unwrap();
        assert_eq!(pools.len(), 3);
        assert_eq!(pools[0]["account_id"], -2);
        assert_eq!(pools[0]["name"], "本地硬盘");
        assert_eq!(pools[0]["path"], "");
        assert_eq!(pools[1]["account_id"], 7);
        assert_eq!(pools[1]["account_name"], "115 主号");
        assert_eq!(pools[2]["account_id"], 9);
        assert_eq!(pools[2]["name"], "账号 #9");
        assert_eq!(normalized["volumes"].as_array().unwrap().len(), 1);
        assert_eq!(
            scope_pool_entries(&normalized),
            vec![(-2, String::new()), (7, String::new()), (9, String::new())]
        );

        assert!(normalize_match_scope(&json!({"mode": "pool", "pools": []})).is_err());
        assert!(normalize_match_scope(&json!({"mode": "pool"})).is_err());
        assert!(normalize_match_scope(&json!({
            "mode": "pool",
            "pools": [{"account_id": -1, "name": "native"}]
        }))
        .is_err());

        let global = normalize_match_scope(&json!({
            "mode": "global",
            "pools": [{"account_id": 5, "account_name": "网盘"}]
        }))
        .unwrap();
        assert_eq!(global["mode"], "global");
        assert_eq!(global["pools"].as_array().unwrap().len(), 1);
    }

    #[test]
    fn normalize_match_scope_rejects_empty_invalid_and_excess_directories() {
        assert!(normalize_match_scope(&json!({"mode": "volume", "volumes": []})).is_err());
        assert!(normalize_match_scope(&json!({"mode": "volume"})).is_err());
        assert!(normalize_match_scope(&json!({
            "mode": "volume",
            "volumes": [{"account_id": 0, "path": "x"}]
        }))
        .is_err());
        let many: Vec<Value> = (0..=MAX_MATCH_SCOPE_VOLUMES)
            .map(|i| scope_volume(-2, &format!("dir-{i}")))
            .collect();
        assert!(normalize_match_scope(&json!({"mode": "volume", "volumes": many})).is_err());
    }

    #[test]
    fn path_within_any_scope_matches_every_configured_directory() {
        let scopes = vec!["mswu/mov-91".to_string(), "电影/动作".to_string()];
        assert!(path_within_any_scope("mswu/mov-91/演员甲", &scopes));
        assert!(path_within_any_scope("电影/动作/演员乙", &scopes));
        assert!(!path_within_any_scope("mswu/mov-910/演员甲", &scopes));
        assert!(!path_within_any_scope("电影/动作2/演员乙", &scopes));
        assert!(path_within_any_scope("任意/目录", &[]));
    }

    #[test]
    fn effective_scope_account_filtering() {
        let entries = vec![
            (-2, "mswu/mov-91".to_string()),
            (7, "电影/动作".to_string()),
        ];
        let fixed = EffectiveSearchScope::Fixed(entries.clone());
        assert!(matches!(account_scope_for_spec(&fixed, -2), AccountPathScope::Paths(_)));
        assert!(matches!(account_scope_for_spec(&fixed, 7), AccountPathScope::Paths(_)));
        assert!(matches!(account_scope_for_spec(&fixed, 8), AccountPathScope::Denied));
        assert!(matches!(account_scope_for_spec(&fixed, 0), AccountPathScope::Denied));
        let a7 = account_scope_for_spec(&fixed, 7);
        assert!(path_in_account_scope("电影/动作/演员", &a7));
        assert!(!path_in_account_scope("电影/动作2/演员", &a7));
        assert!(!path_in_account_scope("其他/动作", &a7));
        // 显式目录与固定范围取交集：范围外的显式目录被拒绝
        let fixed_paths = EffectiveSearchScope::FixedPaths {
            entries: entries.clone(),
            paths: vec!["电影/动作/子目录".into(), "范围外/目录".into()],
        };
        let fp = account_scope_for_spec(&fixed_paths, 7);
        assert!(path_in_account_scope("电影/动作/子目录/a", &fp));
        assert!(!path_in_account_scope("电影/动作/其他", &fp));
        assert!(!path_in_account_scope("范围外/目录/a", &fp));
        assert!(matches!(account_scope_for_spec(&fixed_paths, 8), AccountPathScope::Denied));

        // pool 模式：path 为空 = 整个账号
        let pool = EffectiveSearchScope::Fixed(vec![(7, String::new()), (8, "a".into())]);
        assert!(matches!(account_scope_for_spec(&pool, 7), AccountPathScope::All));
        assert!(path_in_account_scope("任意/目录", &account_scope_for_spec(&pool, 7)));
        assert!(matches!(account_scope_for_spec(&pool, 9), AccountPathScope::Denied));

        // 本地过滤：全局 None；固定范围只留本地目录；不包含本地则为空（全部拒绝）
        assert!(local_scope_filter(&EffectiveSearchScope::Global).is_none());
        assert_eq!(
            local_scope_filter(&fixed),
            Some(vec!["mswu/mov-91".to_string()])
        );
        let cloud_only = EffectiveSearchScope::Fixed(vec![(7, "电影".into())]);
        assert_eq!(local_scope_filter(&cloud_only), Some(Vec::<String>::new()));
        let invalid = EffectiveSearchScope::Invalid("bad".into());
        assert_eq!(local_scope_filter(&invalid), Some(Vec::<String>::new()));

        // 本地 STRM 命中过滤
        let hit = json!({"local_rel": "mswu/mov-91/演员/x.strm"});
        assert!(local_strm_in_scope(&hit, &local_scope_filter(&fixed)));
        let hit_out = json!({"local_rel": "mswu/其他/x.strm"});
        assert!(!local_strm_in_scope(&hit_out, &local_scope_filter(&fixed)));
        assert!(local_strm_in_scope(&hit_out, &None));
    }

    #[test]
    fn scope_path_within_handles_zpool_prefix_and_boundaries() {
        assert!(scope_path_within("Zpool/movies/a", "movies"));
        assert!(scope_path_within("movies/a", "Zpool/movies"));
        assert!(scope_path_within("movies", "movies"));
        assert!(!scope_path_within("movies2/a", "movies"));
        assert!(scope_path_within("任意/a", ""));
        assert!(!scope_path_within("", ""));
    }
}

#[cfg(test)]
mod local_walk_tests {
    use super::*;

    fn temp_dir(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "ark_local_walk_{}_{}_{}",
            tag,
            std::process::id(),
            uuid::Uuid::new_v4()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn mkdirs(base: &FsPath, paths: &[&str]) {
        for p in paths {
            std::fs::create_dir_all(base.join(p)).unwrap();
        }
    }

    fn paths(scan: &LocalPoolScan) -> Vec<String> {
        scan.folders.iter().map(|f| f.path.clone()).collect()
    }

    #[test]
    fn finds_author_folder_inside_network_mounted_subscription_dir() {
        let base = temp_dir("net");
        mkdirs(&base, &["mswu/订阅下载/恋母小王/作品1", "mswu/订阅下载/其他作者"]);
        let mounts = vec![
            (base.clone(), "ext4".to_string()),
            (base.join("mswu"), "cifs".to_string()),
        ];
        // 固定搜索目录 = NAS 上的订阅下载目录：v1.0.2 会直接跳过递归导致候选为空
        let scan = walk_local_pool_folders(&base.join("mswu/订阅下载"), "mswu/订阅下载", &mounts);
        assert!(scan.network);
        assert!(!scan.truncated);
        let got = paths(&scan);
        assert!(got.contains(&"mswu/订阅下载/恋母小王".to_string()), "{got:?}");
        assert!(got.contains(&"mswu/订阅下载/其他作者".to_string()), "{got:?}");
        assert!(got.contains(&"mswu/订阅下载/恋母小王/作品1".to_string()), "{got:?}");
        let _ = std::fs::remove_dir_all(&base);
    }

    #[test]
    fn finds_author_folder_under_network_mount_from_local_root() {
        let base = temp_dir("netroot");
        mkdirs(&base, &["mswu/订阅下载/恋母小王", "local/恋母小王"]);
        let mounts = vec![
            (base.clone(), "ext4".to_string()),
            (base.join("mswu"), "nfs4".to_string()),
        ];
        let scan = walk_local_pool_folders(&base, "", &mounts);
        assert!(scan.network);
        let got = paths(&scan);
        assert!(got.contains(&"mswu/订阅下载/恋母小王".to_string()), "{got:?}");
        assert!(got.contains(&"local/恋母小王".to_string()), "{got:?}");
        let _ = std::fs::remove_dir_all(&base);
    }

    #[test]
    fn network_walk_stays_shallow_while_local_walk_keeps_full_depth() {
        let base = temp_dir("depth");
        mkdirs(&base, &["mswu/a/b/c/d/e/恋母小王", "disk/a/b/c/d/e/恋母小王"]);
        let mounts = vec![
            (base.clone(), "ext4".to_string()),
            (base.join("mswu"), "cifs".to_string()),
        ];
        let scan = walk_local_pool_folders(&base, "", &mounts);
        let got = paths(&scan);
        assert!(got.contains(&"mswu/a/b/c".to_string()), "{got:?}");
        assert!(!got.iter().any(|p| p.starts_with("mswu/a/b/c/d")), "{got:?}");
        assert!(got.contains(&"disk/a/b/c/d/e/恋母小王".to_string()), "{got:?}");
        let _ = std::fs::remove_dir_all(&base);
    }

    #[test]
    fn skips_pseudo_filesystems_and_reports_truncation_when_network_budget_runs_out() {
        let base = temp_dir("budget");
        mkdirs(&base, &["proc/恋母小王", "mswu/订阅下载/恋母小王"]);
        for i in 0..(NET_WALK_MAX_DIRS + 5) {
            std::fs::create_dir_all(base.join(format!("mswu/d{i:04}"))).unwrap();
        }
        let mounts = vec![
            (base.clone(), "ext4".to_string()),
            (base.join("mswu"), "cifs".to_string()),
            (base.join("proc"), "proc".to_string()),
        ];
        let scan = walk_local_pool_folders(&base, "", &mounts);
        let got = paths(&scan);
        assert!(!got.iter().any(|p| p.starts_with("proc")), "{got:?}");
        assert!(scan.truncated, "network dir budget should truncate the walk");
        let _ = std::fs::remove_dir_all(&base);
    }
    #[test]
    fn actor_paths_from_pool_folders_finds_nested_author_dirs() {
        let folders = vec![
            PoolFolder { id: "mswu/订阅下载".into(), name: "订阅下载".into(), path: "mswu/订阅下载".into() },
            PoolFolder { id: "mswu/订阅下载/恋母小王".into(), name: "恋母小王".into(), path: "mswu/订阅下载/恋母小王".into() },
            PoolFolder { id: "mswu/订阅下载/恋母小王/作品A".into(), name: "作品A".into(), path: "mswu/订阅下载/恋母小王/作品A".into() },
            PoolFolder { id: "mswu/mov-91/L-L/其他".into(), name: "其他".into(), path: "mswu/mov-91/L-L/其他".into() },
        ];
        let names = vec!["恋母小王".to_string()];
        let got = actor_paths_from_pool_folders(&folders, &names);
        assert_eq!(
            got.get("恋母小王").cloned().unwrap_or_default(),
            vec!["mswu/订阅下载/恋母小王".to_string()]
        );
    }

}

#[cfg(test)]
mod local_search_tests {
    use super::*;

    fn temp_dir(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "ark_local_search_{}_{}_{}",
            tag,
            std::process::id(),
            uuid::Uuid::new_v4()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn paths_of(items: &[Value], want_dir: bool) -> Vec<String> {
        items
            .iter()
            .filter(|it| json_bool(it, "is_dir", false) == want_dir)
            .map(|it| json_str(it, "path"))
            .collect()
    }

    #[test]
    fn walk_finds_duplicate_named_folders_and_files() {
        let base = temp_dir("dup");
        std::fs::create_dir_all(base.join("mswu/mov-91/L-L/妈妈的点点滴滴")).unwrap();
        std::fs::create_dir_all(base.join("movies/91/L-L/妈妈的点点滴滴")).unwrap();
        std::fs::create_dir_all(base.join("other/恋母小王")).unwrap();
        std::fs::write(
            base.join("mswu/mov-91/L-L/妈妈的点点滴滴/妈妈的点点滴滴 01.mp4"),
            b"x",
        )
        .unwrap();
        std::fs::write(
            base.join("movies/91/L-L/妈妈的点点滴滴/妈妈的点点滴滴 01.strm"),
            b"x",
        )
        .unwrap();
        let root_real = std::fs::canonicalize(&base).unwrap();
        let mounts = vec![(root_real.clone(), "ext4".to_string())];
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        let walk =
            local_search_walk(&root_real, "", "妈妈的点点滴滴", &root_real, &mounts, deadline);
        assert!(!walk.truncated);
        let items = walk.items;
        let dirs = paths_of(&items, true);
        assert!(
            dirs.contains(&"mswu/mov-91/L-L/妈妈的点点滴滴".to_string()),
            "{dirs:?}"
        );
        assert!(
            dirs.contains(&"movies/91/L-L/妈妈的点点滴滴".to_string()),
            "{dirs:?}"
        );
        let files = paths_of(&items, false);
        assert!(
            files.contains(&"mswu/mov-91/L-L/妈妈的点点滴滴/妈妈的点点滴滴 01.mp4".to_string()),
            "{files:?}"
        );
        // .strm 文件由全局 STRM 索引负责，目录扫描不重复返回
        assert!(!files.iter().any(|p| p.ends_with(".strm")), "{files:?}");
        let _ = std::fs::remove_dir_all(&base);
    }

    #[test]
    fn walk_scoped_to_subdirectory_only_returns_descendants() {
        let base = temp_dir("scope");
        std::fs::create_dir_all(base.join("mswu/恋母小王")).unwrap();
        std::fs::create_dir_all(base.join("movies/恋母小王")).unwrap();
        let root_real = std::fs::canonicalize(&base).unwrap();
        let start = std::fs::canonicalize(base.join("mswu")).unwrap();
        let mounts = vec![(root_real.clone(), "ext4".to_string())];
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        let walk =
            local_search_walk(&start, "mswu", "恋母小王", &root_real, &mounts, deadline);
        assert!(!walk.truncated);
        let items = walk.items;
        let dirs = paths_of(&items, true);
        assert_eq!(dirs, vec!["mswu/恋母小王".to_string()]);
        let _ = std::fs::remove_dir_all(&base);
    }

    #[test]
    fn local_strm_local_rel_joins_rel_root() {
        assert_eq!(
            local_strm_local_rel("strm/litepan", "movies/91/a.strm"),
            "strm/litepan/movies/91/a.strm"
        );
        assert_eq!(local_strm_local_rel("", "movies/a.strm"), "movies/a.strm");
        assert_eq!(
            local_strm_local_rel("strm/litepan", "/movies/a.strm"),
            "strm/litepan/movies/a.strm"
        );
        assert_eq!(local_strm_local_rel("strm/litepan", ""), "");
    }

    #[test]
    fn scoped_search_expands_hit_dir_to_video_files() {
        let base = temp_dir("expand");
        std::fs::create_dir_all(base.join("mswu/订阅下载/爱意随风/作品A")).unwrap();
        std::fs::create_dir_all(base.join("mswu/订阅下载/其他作者")).unwrap();
        std::fs::write(base.join("mswu/订阅下载/爱意随风/作品A/IPX-001.mp4"), b"v").unwrap();
        std::fs::write(base.join("mswu/订阅下载/爱意随风/cover.jpg"), b"j").unwrap();
        std::fs::write(base.join("mswu/订阅下载/爱意随风/作品A/IPX-001.strm"), b"s").unwrap();
        let root_real = std::fs::canonicalize(&base).unwrap();
        let mounts = vec![(root_real.clone(), "ext4".to_string())];
        let (start, start_rel, walk_rel) =
            local_search_resolve_dir(&root_real, "mswu/订阅下载").expect("resolve dir");
        assert_eq!(start_rel, "mswu/订阅下载");
        assert_eq!(walk_rel, "mswu/订阅下载");
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        let walk = local_search_walk(&start, &walk_rel, "爱意随风", &root_real, &mounts, deadline);
        assert!(walk.dir_hits.contains(&"mswu/订阅下载/爱意随风".to_string()), "{:?}", walk.dir_hits);
        let mut seen: HashSet<String> = HashSet::new();
        let mut out: Vec<Value> = Vec::new();
        let mut truncated = false;
        local_search_expand_dirs(
            "爱意随风",
            &walk.dir_hits,
            &root_real,
            &mounts,
            &mut seen,
            &mut out,
            &mut truncated,
        );
        let files = paths_of(&out, false);
        assert!(
            files.contains(&"mswu/订阅下载/爱意随风/作品A/IPX-001.mp4".to_string()),
            "{files:?}"
        );
        assert!(!files.iter().any(|f| f.ends_with(".strm")), "{files:?}");
        assert!(!files.iter().any(|f| f.ends_with(".jpg")), "{files:?}");
        let _ = std::fs::remove_dir_all(&base);
    }

    #[test]
    fn resolve_dir_reports_explicit_errors() {
        let base = temp_dir("resolve");
        std::fs::create_dir_all(base.join("mov-91")).unwrap();
        std::fs::write(base.join("mov-91/a.txt"), b"x").unwrap();
        let root_real = std::fs::canonicalize(&base).unwrap();
        let (start, rel, walk) = local_search_resolve_dir(&root_real, "").expect("empty start = root");
        assert_eq!(start, root_real);
        assert_eq!(rel, "");
        assert_eq!(walk, "");
        let (_, rel2, walk2) = local_search_resolve_dir(&root_real, "mov-91").expect("existing dir");
        assert_eq!(rel2, "mov-91");
        assert_eq!(walk2, "mov-91");
        let err = local_search_resolve_dir(&root_real, "MOV-91/no-such").unwrap_err();
        assert!(err.contains("不存在") || err.contains("不可访问"), "{err}");
        let err = local_search_resolve_dir(&root_real, "mov-91/a.txt").unwrap_err();
        assert!(err.contains("不是目录"), "{err}");
        let err = local_search_resolve_dir(&root_real, "../outside").unwrap_err();
        assert!(err.contains("非法") || err.contains("不在本地存储根目录内"), "{err}");
        let _ = std::fs::remove_dir_all(&base);
    }
}

fn current_download_target(st: &AppState) -> Value {
    let stored = st.state.get_setting("downloader_target", Value::Null);
    if stored.is_object() && stored.get("account_id").is_some() {
        let account_id = stored.get("account_id").and_then(Value::as_i64).unwrap_or(0);
        if account_id > 0 {
            return stored;
        }
        if account_id == LOCAL_ACCOUNT_ID {
            let rel = stored.get("path").and_then(Value::as_str).unwrap_or("");
            let resolved = resolve_local_target_dir(st, rel)
                .ok()
                .or_else(|| stored.get("resolved_dir").and_then(Value::as_str).map(str::to_string))
                .unwrap_or_else(|| st.cfg.download_dir_resolved());
            let mut t = stored.clone();
            t["kind"] = json!("local");
            t["resolved_dir"] = json!(resolved);
            return t;
        }
    }
    let saved = st.state.get_str("downloader_save_dir", "");
    let dir = if saved.trim().is_empty() {
        st.cfg.download_dir_resolved()
    } else {
        saved
    };
    json!({
        "kind": "local_dir",
        "account_id": LOCAL_ACCOUNT_ID,
        "account_name": "",
        "parent_id": "",
        "path": "",
        "resolved_dir": dir,
    })
}

fn download_target_display(target: &Value) -> String {
    let kind = target.get("kind").and_then(Value::as_str).unwrap_or("local_dir");
    let account_name = target.get("account_name").and_then(Value::as_str).unwrap_or("").trim();
    let path = target.get("path").and_then(Value::as_str).unwrap_or("").trim_matches('/');
    if kind == "local_dir" || account_name.is_empty() {
        return target.get("resolved_dir").and_then(Value::as_str).unwrap_or("").to_string();
    }
    if path.is_empty() {
        format!("{account_name} / 根目录")
    } else {
        format!("{account_name} / {path}")
    }
}

pub(crate) async fn resolve_download_target(st: &AppState, spec: &Value) -> Result<Value, String> {
    let account_id = spec
        .get("account_id")
        .and_then(|v| {
            v.as_i64()
                .or_else(|| v.as_str().and_then(|s| s.trim().parse::<i64>().ok()))
        })
        .unwrap_or(0);
    let account_name = spec
        .get("account_name")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_string();
    let path = spec
        .get("path")
        .and_then(Value::as_str)
        .unwrap_or("")
        .replace('\\', "/")
        .trim_matches('/')
        .to_string();
    let mut parent_id = spec
        .get("parent_id")
        .map(|v| match v {
            Value::String(s) => s.trim().to_string(),
            Value::Number(n) => n.to_string(),
            _ => String::new(),
        })
        .unwrap_or_default();
    if account_id == LOCAL_ACCOUNT_ID {
        let resolved = resolve_local_target_dir(st, &path)?;
        check_dir_writable(FsPath::new(&resolved))?;
        return Ok(json!({
            "kind": "local",
            "account_id": LOCAL_ACCOUNT_ID,
            "account_name": if account_name.is_empty() { "本地存储".to_string() } else { account_name },
            "parent_id": if parent_id.is_empty() { path.clone() } else { parent_id },
            "path": path,
            "resolved_dir": resolved,
        }));
    }
    if account_id == NATIVE_ACCOUNT_ID {
        return Err("115 网页 Cookie 直连账号暂不支持上传保存，请改用本地硬盘，或在「存储账号」使用网盘引擎登录的 115 账号".into());
    }
    if account_id <= 0 {
        return Err("无效的存储账号".into());
    }
    let client = st
        .pool
        .client_for(&Value::Null)
        .await
        .map_err(|e| format!("存储引擎不可用: {e}"))?;
    if let Ok(accounts) = client.accounts().await {
        if !accounts.is_empty()
            && !accounts
                .iter()
                .any(|a| a.get("id").and_then(Value::as_i64) == Some(account_id))
        {
            return Err("所选存储账号不存在或已移除".into());
        }
    }
    if !path.is_empty() {
        let resolved = client
            .resolve_dir(account_id, &path, false)
            .await
            .map_err(|e| format!("目标文件夹不可用: {e}"))?;
        if let Some(pid) = resolved.get("parent_id").and_then(Value::as_str) {
            if !pid.is_empty() {
                parent_id = pid.to_string();
            }
        }
    }
    Ok(json!({
        "kind": "engine",
        "account_id": account_id,
        "account_name": account_name,
        "parent_id": parent_id,
        "path": path,
    }))
}

fn folder_candidate_score(name: &str, path: &str, prefixes: &[String], fallback_prefix: &str) -> (String, i64) {
    let mut best: Option<&String> = None;
    for p in prefixes {
        if match_keyword(p, name) {
            if best.map_or(true, |b| p.chars().count() > b.chars().count()) {
                best = Some(p);
            }
        }
    }
    let matched = best.cloned().unwrap_or_else(|| fallback_prefix.to_string());
    let ml = matched.to_lowercase();
    let nl = name.to_lowercase();
    let mut score = 50 + (matched.chars().count() as i64) * 12;
    if nl == ml {
        score += 40;
    } else if nl.starts_with(&ml) {
        score += 28;
    } else if nl.contains(&ml) {
        score += 8;
    }
    let depth = path.split('/').filter(|s| !s.is_empty()).count() as i64;
    score -= depth.min(8) * 2;
    (matched, score)
}

async fn downloader_match_folders_impl(st: Arc<AppState>, body: Bytes, manual: bool) -> ApiResult {
    let v = parse_body(&body)?;
    let mut prefixes: Vec<String> = Vec::new();
    if let Some(arr) = v.get("prefixes").and_then(Value::as_array) {
        for p in arr {
            if let Some(raw) = p.as_str() {
                let s = raw.trim().to_string();
                if !s.is_empty() && !prefixes.iter().any(|x| x == &s) {
                    prefixes.push(s);
                }
            }
        }
    }
    if prefixes.is_empty() {
        let kw = json_str(&v, "keyword").trim().to_string();
        if !kw.is_empty() {
            prefixes.push(kw);
        }
    }
    if prefixes.is_empty() {
        return Err(bad("缺少 keyword 或 prefixes"));
    }
    let want_account = json_i64(&v, "account_id", 0);
    let limit = json_i64(&v, "limit", 40).clamp(1, 100) as usize;
    let mut ignored_overrides: Vec<&str> = Vec::new();
    let (ignore_scope, scope_mode, volume) = if manual {
        let ignore_scope = json_bool(&v, "ignore_scope", false);
        let scope_mode = v.get("scope_mode").and_then(Value::as_str).unwrap_or("").to_string();
        let volume = v
            .get("volumes")
            .cloned()
            .or_else(|| v.get("volume").cloned());
        (ignore_scope, scope_mode, volume)
    } else {
        // 自动匹配入口不接受任何范围覆盖参数，固定范围由服务端强制生效。
        if json_bool(&v, "ignore_scope", false) {
            ignored_overrides.push("ignore_scope");
        }
        if v.get("scope_mode")
            .and_then(Value::as_str)
            .map(|x| !x.trim().is_empty())
            .unwrap_or(false)
        {
            ignored_overrides.push("scope_mode");
        }
        if v.get("volumes").is_some() || v.get("volume").is_some() {
            ignored_overrides.push("volumes");
        }
        (false, String::new(), None)
    };
    let (items, errors) = match_folders_core(
        &st,
        &prefixes,
        want_account,
        limit,
        ignore_scope,
        &scope_mode,
        volume.as_ref(),
    )
    .await;
    Ok(ok(json!({
        "ok": true, "items": items, "errors": errors,
        "manual": manual, "scope_enforced": !manual,
        "ignored_overrides": ignored_overrides,
    })))
}

async fn downloader_match_folders(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    downloader_match_folders_impl(st, body, false).await
}

async fn downloader_match_folders_manual(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    {
        let v = parse_body(&body)?;
        if !json_bool(&v, "manual", false) {
            return Err(bad("手动搜索入口需在请求体中显式传 manual:true"));
        }
    }
    downloader_match_folders_impl(st, body, true).await
}

fn m3u8_cache_policy(st: &AppState) -> CachePolicy {
    load_cache_policy(&st.state, M3U8_POLICY_SETTING)
}

fn cloud_cache_policy(st: &AppState) -> CachePolicy {
    load_cache_policy(&st.state, CLOUD_POLICY_SETTING)
}

fn m3u8_folder_record_key(account_id: i64, root: &str, prefix: &str) -> String {
    format!(
        "m3u8_folder|{}|{}|{}",
        account_id,
        norm_pool_root(root),
        prefix.trim().to_lowercase()
    )
}

fn cloud_actor_record_key(account_id: i64, name: &str) -> String {
    format!(
        "cloud_actor|{}|{}",
        account_id,
        norm_actor_name(name).to_lowercase()
    )
}

fn cloud_code_record_key(account_id: i64, code_key: &str) -> String {
    format!("cloud_code|{}|{}", account_id, code_key)
}

fn build_cloud_pool_folders(st: &AppState, account_id: i64, root: &str) -> Vec<PoolFolder> {
    let root_norm = norm_pool_root(root);
    let roots: Vec<String> = if root_norm.is_empty() {
        Vec::new()
    } else {
        vec![root_norm.clone()]
    };
    let rows = st.fileindex.dirs(account_id, &roots, 64, 200_000);
    let mut seen: HashSet<String> = HashSet::new();
    let mut out: Vec<PoolFolder> = Vec::new();
    for it in rows {
        let path = json_str(&it, "path")
            .replace('\\', "/")
            .trim_matches('/')
            .to_string();
        let name = json_str(&it, "name");
        if path.is_empty()
            || name.is_empty()
            || !path_within_scope(&path, Some(root_norm.as_str()))
            || !seen.insert(path.clone())
        {
            continue;
        }
        out.push(PoolFolder {
            id: json_str(&it, "id"),
            name,
            path,
        });
    }
    out
}

const LOCAL_WALK_MAX_FOLDERS: usize = 20_000;
const LOCAL_WALK_MAX_DEPTH: usize = 16;
const LOCAL_WALK_TIME_BUDGET_MS: u64 = 3000;
const NET_WALK_MAX_PUSH_DEPTH: usize = 2;
const NET_WALK_MAX_DIRS: usize = 400;
const LOCAL_NET_SNAPSHOT_TTL_SECS: i64 = 600;
const LOCAL_PARTIAL_SNAPSHOT_TTL_SECS: i64 = 60;

#[derive(Debug, Default)]
struct LocalPoolScan {
    folders: Vec<PoolFolder>,
    /// 是否因耗时/网络目录预算提前停止（结果可能不完整）
    truncated: bool,
    /// 扫描是否触及网络文件系统（SMB/NFS/FUSE）
    network: bool,
}

fn local_partial_scan_hint() -> String {
    "本地存储位于网络文件系统（SMB/NFS/FUSE）或目录过大，自动匹配已限制扫描范围/耗时，可能未列出全部文件夹；可在「自动文件夹匹配 → 搜索范围」把固定搜索目录（目录搜索）设为存放作者文件夹的目录（例如订阅下载目录），或设置环境变量 ALLOW_NETWORK_FS_SCAN=1 放开递归扫描".to_string()
}

/// 在指定本地根目录下遍历文件夹。普通本地磁盘走完整递归（深度 16、2 万目录）；
/// 位于 SMB/NFS/FUSE 等网络挂载下的目录只做有限层级（挂载点下最多 2 层参与递归、
/// 共最多列出 3 层）与有限目录数/耗时的浅层扫描，避免打满 NAS 的 SMB 请求，
/// 同时保证自动匹配文件夹在 NAS 本地存储上仍然可用。
fn walk_local_pool_folders(
    start: &FsPath,
    root_norm: &str,
    mounts: &[(PathBuf, String)],
) -> LocalPoolScan {
    let mut out: Vec<PoolFolder> = Vec::new();
    if !root_norm.is_empty() {
        if let Some(name) = root_norm.rsplit('/').next() {
            if !name.is_empty() {
                out.push(PoolFolder {
                    id: root_norm.to_string(),
                    name: name.to_string(),
                    path: root_norm.to_string(),
                });
            }
        }
    }
    let start_abs = std::fs::canonicalize(start).unwrap_or_else(|_| start.to_path_buf());
    let mount_fstype = |p: &FsPath| -> String {
        crate::util::enclosing_mount(p, mounts)
            .map(|(_, f)| f.clone())
            .unwrap_or_default()
    };
    let allow_net = crate::util::network_fs_scan_allowed();
    let is_net = |p: &FsPath| !allow_net && crate::util::fstype_is_network(&mount_fstype(p));
    let is_pseudo = |p: &FsPath| crate::util::fstype_is_pseudo(&mount_fstype(p));
    let mut scan = LocalPoolScan::default();
    let start_net = is_net(&start_abs);
    scan.network = start_net;
    let deadline = std::time::Instant::now()
        + std::time::Duration::from_millis(LOCAL_WALK_TIME_BUDGET_MS);
    let mut net_dirs_left = NET_WALK_MAX_DIRS;
    let mut seen: HashSet<String> = HashSet::new();
    // (目录, 相对路径, 深度, 网络挂载内层级)
    let mut stack: Vec<(PathBuf, String, usize, Option<usize>)> = vec![(
        start_abs.clone(),
        root_norm.to_string(),
        0,
        if start_net { Some(0) } else { None },
    )];
    while let Some((dir, rel, depth, net_depth)) = stack.pop() {
        if out.len() >= LOCAL_WALK_MAX_FOLDERS {
            scan.truncated = true;
            break;
        }
        if std::time::Instant::now() >= deadline {
            scan.truncated = true;
            break;
        }
        if net_depth.is_some() {
            if net_dirs_left == 0 {
                scan.truncated = true;
                continue;
            }
            net_dirs_left = net_dirs_left.saturating_sub(1);
        }
        let Ok(entries) = std::fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            if std::time::Instant::now() >= deadline {
                scan.truncated = true;
                break;
            }
            let Ok(ft) = entry.file_type() else {
                continue;
            };
            if !ft.is_dir() {
                continue;
            }
            let name = entry.file_name().to_string_lossy().to_string();
            if name.starts_with('.') {
                continue;
            }
            let entry_path = entry.path();
            if is_pseudo(&entry_path) {
                continue;
            }
            let child_rel = if rel.is_empty() {
                name.clone()
            } else {
                format!("{rel}/{name}")
            };
            if !seen.insert(child_rel.clone()) {
                continue;
            }
            let child_is_net = is_net(&entry_path);
            if child_is_net {
                scan.network = true;
            }
            let child_net_depth = match (net_depth, child_is_net) {
                (Some(d), _) => Some(d + 1),
                (None, true) => Some(0),
                (None, false) => None,
            };
            out.push(PoolFolder {
                id: child_rel.clone(),
                name: name.clone(),
                path: child_rel.clone(),
            });
            if out.len() >= LOCAL_WALK_MAX_FOLDERS {
                scan.truncated = true;
                break;
            }
            let can_descend = match child_net_depth {
                Some(nd) => nd <= NET_WALK_MAX_PUSH_DEPTH,
                None => depth < LOCAL_WALK_MAX_DEPTH,
            };
            if can_descend {
                stack.push((entry_path, child_rel, depth + 1, child_net_depth));
            }
        }
    }
    scan.folders = out;
    scan
}

fn scan_local_pool_folders(st: &AppState, root: &str) -> LocalPoolScan {
    let Ok(base) = local_root_path(st) else {
        return LocalPoolScan::default();
    };
    let root_norm = norm_pool_root(root);
    let start = if root_norm.is_empty() {
        base.clone()
    } else {
        match safe_join(&base, &root_norm) {
            Some(p) => p,
            None => return LocalPoolScan::default(),
        }
    };
    if !start.is_dir() {
        return LocalPoolScan::default();
    }
    let mounts = crate::util::read_self_mounts();
    walk_local_pool_folders(&start, &root_norm, &mounts)
}

fn ensure_cloud_pool_snapshot(
    st: &AppState,
    account_id: i64,
    root: &str,
    policy: &CachePolicy,
) -> PoolSnapshot {
    let key = pool_key(account_id, root);
    let now = cache_now_ts();
    if let Some(snap) = st.m3u8_pool_cache.get_fresh(&key, now) {
        return snap;
    }
    let folders = build_cloud_pool_folders(st, account_id, root);
    let snap = PoolSnapshot {
        folders,
        built_at: now,
        expires_at: now + policy.ttl_hours.max(1) * 3600,
        negative: HashMap::new(),
        partial: false,
    };
    st.m3u8_pool_cache.put(key, snap.clone());
    snap
}

fn ensure_local_pool_snapshot(
    st: &AppState,
    root: &str,
    policy: &CachePolicy,
) -> PoolSnapshot {
    let key = pool_key(LOCAL_ACCOUNT_ID, root);
    let now = cache_now_ts();
    if let Some(snap) = st.m3u8_pool_cache.get_fresh(&key, now) {
        return snap;
    }
    let scan = scan_local_pool_folders(st, root);
    let base_ttl = policy.ttl_hours.max(1) * 3600;
    let ttl = if scan.truncated {
        base_ttl.min(LOCAL_PARTIAL_SNAPSHOT_TTL_SECS)
    } else if scan.network {
        // 网络文件系统（NAS）上的浅层扫描结果只缓存较短时间，新建的作者文件夹能尽快被匹配到。
        base_ttl.min(LOCAL_NET_SNAPSHOT_TTL_SECS)
    } else {
        base_ttl
    };
    let snap = PoolSnapshot {
        folders: scan.folders,
        built_at: now,
        expires_at: now + ttl,
        negative: HashMap::new(),
        partial: scan.truncated,
    };
    st.m3u8_pool_cache.put(key, snap.clone());
    snap
}

#[derive(Clone, Debug)]
enum CacheLiveState {
    Exists,
    Missing,
    Error(String),
}

fn cache_error_is_missing(msg: &str) -> bool {
    let lower = msg.to_lowercase();
    msg.contains("不存在")
        || lower.contains("notfound")
        || lower.contains("not found")
        || lower.contains("http 404")
}

async fn store_verify_dir_fresh(store: &ActorStore, path: &str) -> Result<bool, String> {
    let clean = path.replace('\\', "/").trim_matches('/').to_string();
    if clean.is_empty() {
        return Ok(true);
    }
    match store {
        ActorStore::Native(pan) => {
            let res = tokio::time::timeout(
                Duration::from_secs(15),
                pan.resolve_dir(&clean, false),
            )
            .await
            .map_err(|_| "timeout".to_string())?;
            match res {
                Ok(_) => Ok(true),
                Err(e) => {
                    let msg = e.to_string();
                    if cache_error_is_missing(&msg) {
                        Ok(false)
                    } else {
                        Err(msg)
                    }
                }
            }
        }
        ActorStore::LitePan { client, account_id } => {
            let mut pid = String::new();
            for seg in clean.split('/').filter(|seg| !seg.trim().is_empty()) {
                let listed = tokio::time::timeout(
                    Duration::from_secs(12),
                    client.list_dir_fresh(*account_id, &pid, "", Some(12)),
                )
                .await
                .map_err(|_| "timeout".to_string())?
                .map_err(|e| e.to_string())?;
                let items = listed
                    .get("items")
                    .and_then(Value::as_array)
                    .cloned()
                    .unwrap_or_default();
                let hit = items.iter().find(|it| {
                    json_bool(it, "is_dir", false)
                        && json_str(it, "name").eq_ignore_ascii_case(seg)
                });
                let Some(hit) = hit else {
                    return Ok(false);
                };
                let id = json_str(hit, "id");
                if id.is_empty() {
                    return Err("目录缺少 ID".to_string());
                }
                pid = id;
            }
            Ok(true)
        }
    }
}

async fn cache_target_live_check(st: &AppState, target: &CacheTarget) -> CacheLiveState {
    let rel = target.norm_path();
    if rel.is_empty() {
        return CacheLiveState::Missing;
    }
    if target.account_id == LOCAL_ACCOUNT_ID {
        let root = match local_root_path(st) {
            Ok(root) => root,
            Err(e) => return CacheLiveState::Error(e),
        };
        return match safe_join(&root, &rel) {
            Some(p) if p.is_dir() => CacheLiveState::Exists,
            Some(_) => CacheLiveState::Missing,
            None => CacheLiveState::Missing,
        };
    }
    let Some(store) = actor_store_for_account(st, target.account_id).await else {
        return CacheLiveState::Error("存储账号不可用".to_string());
    };
    match store_verify_dir_fresh(&store, &rel).await {
        Ok(true) => CacheLiveState::Exists,
        Ok(false) => CacheLiveState::Missing,
        Err(e) => {
            if cache_error_is_missing(&e) {
                CacheLiveState::Missing
            } else {
                CacheLiveState::Error(e)
            }
        }
    }
}

fn cache_retry_later(mut rec: CacheRecord, now: i64, note: String) -> CacheRecord {
    rec.last_checked_at = now;
    rec.next_check_at = now + 600;
    rec.updated_at = now;
    rec.last_note = note;
    rec
}

fn sample_code_for_targets(st: &AppState, targets: &[CacheTarget]) -> (String, String) {
    for t in targets {
        let rel = t.norm_path();
        if rel.is_empty() {
            continue;
        }
        if t.account_id == LOCAL_ACCOUNT_ID {
            let Ok(root) = local_root_path(st) else {
                continue;
            };
            let Some(dir) = safe_join(&root, &rel) else {
                continue;
            };
            let Ok(rd) = std::fs::read_dir(&dir) else {
                continue;
            };
            for entry in rd.flatten().take(80) {
                let name = entry.file_name().to_string_lossy().to_string();
                if let Some(code) = detect_code(&name) {
                    let path = entry.path();
                    let rel_file = path
                        .strip_prefix(&root)
                        .unwrap_or(path.as_path())
                        .to_string_lossy().to_string()
                        .replace('\\', "/");
                    return (code, rel_file);
                }
            }
            continue;
        }
        let file_aid = if t.account_id == NATIVE_CACHE_ACCOUNT {
            0
        } else {
            t.account_id
        };
        for (path, name) in st.fileindex.sample_file_under(file_aid, &rel, 80) {
            if let Some(code) = detect_code(&name) {
                return (code, path);
            }
        }
    }
    (String::new(), String::new())
}

fn refresh_cache_record(mut rec: CacheRecord, policy: &CachePolicy, now: i64) -> CacheRecord {
    rec.last_checked_at = now;
    rec.next_check_at = now + policy.ttl_hours.max(1) * 3600;
    rec.updated_at = now;
    rec
}

/// Store a cache record after a successful match.  A single fixed cache period
/// is used; when the same targets are seen again after expiry, just renew it.
fn upsert_cache_record(
    st: &AppState,
    owner: &str,
    kind: &str,
    key: String,
    display: String,
    scope_account: i64,
    scope_root: String,
    lookup: String,
    targets: Vec<CacheTarget>,
    policy: &CachePolicy,
) {
    if targets.is_empty() {
        return;
    }
    let now = cache_now_ts();
    if let Some(existing) = st.match_cache.get(&key) {
        if existing.targets_equal(&targets) {
            if existing.next_check_at <= 0 || existing.is_due(now) {
                let mut rec = refresh_cache_record(existing, policy, now);
                rec.last_note = "后台检索匹配到，按普通缓存续期".to_string();
                st.match_cache.put(rec);
            }
            return;
        }
    }
    let (mut sample_code, sample_path) = sample_code_for_targets(st, &targets);
    if sample_code.is_empty() && kind == KIND_CLOUD_CODE && !lookup.trim().is_empty() {
        sample_code = lookup.trim().to_string();
    }
    let rec = CacheRecord::new(
        owner,
        kind,
        key,
        display,
        scope_account,
        scope_root,
        lookup,
        targets,
        sample_code,
        sample_path,
        policy,
    );
    st.match_cache.put(rec);
    st.match_cache.record_write(owner);
}

fn m3u8_scope_root_for(
    account_id: i64,
    path: &str,
    scope_vols: &[(i64, String)],
    scoped: bool,
) -> String {
    if !scoped {
        return String::new();
    }
    let mut best = String::new();
    let mut found = false;
    for (aid, root) in scope_vols {
        if *aid != account_id {
            continue;
        }
        if path_within_scope(path, Some(root.as_str())) {
            if !found || root.len() > best.len() {
                best = root.clone();
                found = true;
            }
        }
    }
    best
}

fn record_m3u8_folder_matches(
    st: &AppState,
    items: &[Value],
    prefixes: &[String],
    scope_vols: &[(i64, String)],
    scoped: bool,
    policy: &CachePolicy,
) {
    if !policy.enabled || items.is_empty() {
        return;
    }
    for prefix in prefixes {
        let mut groups: HashMap<(i64, String), Vec<CacheTarget>> = HashMap::new();
        for it in items {
            let matched = json_str(it, "matched_prefix");
            let name = json_str(it, "name");
            if matched != *prefix && !match_keyword(prefix, &name) {
                continue;
            }
            let aid = json_i64(it, "account_id", 0);
            if aid == 0 || aid == NATIVE_ACCOUNT_ID {
                continue;
            }
            let path = json_str(it, "path")
                .replace('\\', "/")
                .trim_matches('/')
                .to_string();
            if path.is_empty() {
                continue;
            }
            let root = m3u8_scope_root_for(aid, &path, scope_vols, scoped);
            let list = groups.entry((aid, root)).or_default();
            if list.len() >= 5 || list.iter().any(|t| t.norm_path() == path) {
                continue;
            }
            list.push(CacheTarget {
                account_id: aid,
                path,
                name: json_str(it, "name"),
                parent_id: json_str(it, "parent_id"),
                account_name: json_str(it, "account_name"),
            });
        }
        for ((aid, root), targets) in groups {
            let key = m3u8_folder_record_key(aid, &root, prefix);
            upsert_cache_record(
                st,
                OWNER_M3U8,
                KIND_M3U8_FOLDER,
                key,
                prefix.clone(),
                aid,
                root,
                prefix.clone(),
                targets,
                policy,
            );
        }
    }
}

fn emby_config_from_state(st: &AppState) -> Option<Value> {
    let match_cfg = st.state.match_config();
    if let Some(svc) = match_cfg
        .get("svcs")
        .and_then(|v| v.get("emby"))
        .filter(|v| v.is_object())
    {
        let url = json_str(svc, "url");
        if !url.trim().is_empty() {
            let mut out = json!({
                "url": url.trim(),
                "mode": json_str(svc, "mode"),
                "key": json_str(svc, "key"),
                "user": json_str(svc, "user"),
                "pass": json_str(svc, "pass"),
            });
            if json_str(svc, "mode").trim().is_empty() {
                out["mode"] = json!("key");
            }
            return Some(out);
        }
    }
    let (_, items) = st.media_proxy.emby_snapshot();
    if let Some(cfg) = items.iter().find(|c| !c.emby_url.trim().is_empty()) {
        return Some(json!({
            "url": cfg.emby_url.trim(),
            "mode": cfg.auth_mode,
            "key": cfg.api_key,
            "user": cfg.username,
            "pass": cfg.password,
        }));
    }
    None
}

fn emby_norm_path(raw: &str) -> String {
    raw.replace('\\', "/")
        .split('/')
        .filter(|s| !s.is_empty())
        .collect::<Vec<_>>()
        .join("/")
        .to_lowercase()
}

fn emby_payload_paths(v: &Value) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    if let Some(obj) = v.get("Item").filter(|x| x.is_object()) {
        out.extend(emby_payload_paths(obj));
    }
    for key in ["Path", "path"] {
        if let Some(raw) = v.get(key).and_then(Value::as_str) {
            let s = raw.trim();
            if !s.is_empty() && !out.iter().any(|x| x == s) {
                out.push(s.to_string());
            }
        }
    }
    for list_key in ["MediaSources", "mediaSources"] {
        if let Some(sources) = v.get(list_key).and_then(Value::as_array) {
            for source in sources {
                for key in ["Path", "path", "DirectStreamUrl"] {
                    if let Some(raw) = source.get(key).and_then(Value::as_str) {
                        let s = raw.trim();
                        if !s.is_empty() && !out.iter().any(|x| x == s) {
                            out.push(s.to_string());
                        }
                    }
                }
            }
        }
    }
    out
}

fn emby_path_matches_folder(emby_path: &str, folder_path: &str) -> bool {
    let ep = emby_norm_path(emby_path);
    let f = emby_norm_path(folder_path);
    if ep.is_empty() || f.is_empty() {
        return false;
    }
    if ep == f || ep.contains(&format!("/{f}/")) || ep.ends_with(&format!("/{f}")) {
        return true;
    }
    let segs: Vec<&str> = f.split('/').filter(|s| !s.is_empty()).collect();
    if segs.len() < 2 {
        return ep.split('/').any(|s| s == f);
    }
    for n in (2..segs.len()).rev() {
        let tail = segs[segs.len() - n..].join("/");
        if ep.contains(&format!("/{tail}/")) || ep.ends_with(&format!("/{tail}")) {
            return true;
        }
    }
    false
}

fn emby_path_matches_targets(emby_path: &str, targets: &[CacheTarget]) -> bool {
    let ep = emby_norm_path(emby_path);
    if ep.is_empty() {
        return false;
    }
    for t in targets {
        let tp = t.norm_path().to_lowercase();
        if !tp.is_empty() && (ep == tp || ep.ends_with(&format!("/{tp}"))) {
            return true;
        }
        if !t.path.trim().is_empty() && emby_path_matches_folder(emby_path, &t.path) {
            return true;
        }
    }
    false
}

pub(crate) async fn emby_verify_cache_target(
    st: &AppState,
    rec: &CacheRecord,
) -> Result<(bool, String, String), String> {
    let Some(cfg) = emby_config_from_state(st) else {
        return Err("未配置 Emby 匹配服务".into());
    };
    let auth = emby_auth(&cfg).await?;
    let client = emby_client();
    let token_enc = urlencoding::encode(&auth.token);
    if !rec.emby_item_id.trim().is_empty() {
        let id = rec.emby_item_id.trim();
        let url = format!(
            "{}{}/Items/{}?Fields=Path,MediaSources&api_key={}",
            auth.base,
            auth.prefix,
            urlencoding::encode(id),
            token_enc
        );
        let resp = client
            .get(&url)
            .header("X-MediaBrowser-Token", &auth.token)
            .send()
            .await
            .map_err(|e| format!("Emby 请求失败: {e}"))?;
        let status = resp.status();
        if status.as_u16() == 404 {
            return Ok((false, String::new(), String::new()));
        }
        if !status.is_success() {
            return Err(format!("Emby HTTP {}", status.as_u16()));
        }
        let val: Value = resp.json().await.unwrap_or(Value::Null);
        let paths = emby_payload_paths(&val);
        if let Some(hit) = paths
            .iter()
            .find(|p| emby_path_matches_targets(p, &rec.targets))
        {
            return Ok((true, id.to_string(), hit.clone()));
        }
        return Ok((false, String::new(), String::new()));
    }
    let mut terms: Vec<String> = Vec::new();
    if !rec.sample_code.trim().is_empty() {
        terms.push(rec.sample_code.trim().to_string());
    }
    if rec.kind == KIND_CLOUD_CODE && !rec.lookup.trim().is_empty() {
        let lookup = rec.lookup.trim().to_string();
        if !terms.iter().any(|t| t.eq_ignore_ascii_case(&lookup)) {
            terms.push(lookup);
        }
    }
    if terms.is_empty() {
        for t in &rec.targets {
            let name = t.name.trim();
            if !name.is_empty() {
                terms.push(name.to_string());
                break;
            }
        }
    }
    if terms.is_empty() {
        return Err("缺少可用于 Emby 校验的番号或文件名样本".into());
    }
    for term in terms {
        let encoded = urlencoding::encode(&term);
        let urls = [
            format!(
                "{}{}/Items?Recursive=true&SearchTerm={}&IncludeItemTypes=Movie,Episode,Video,MusicVideo&Fields=Path,MediaSources,ProviderIds&Limit=30&api_key={}",
                auth.base, auth.prefix, encoded, token_enc
            ),
            format!(
                "{}{}/Items?Recursive=true&SearchTerm={}&Fields=Path,MediaSources,ProviderIds&Limit=30&api_key={}",
                auth.base, auth.prefix, encoded, token_enc
            ),
        ];
        for url in urls {
            let resp = client
                .get(&url)
                .header("X-MediaBrowser-Token", &auth.token)
                .send()
                .await
                .map_err(|e| format!("Emby 请求失败: {e}"))?;
            let status = resp.status();
            if status.as_u16() == 401 || status.as_u16() == 403 {
                return Err(format!("Emby 鉴权失败 HTTP {}", status.as_u16()));
            }
            if !status.is_success() {
                return Err(format!("Emby HTTP {}", status.as_u16()));
            }
            let val: Value = resp.json().await.unwrap_or(Value::Null);
            let items = val
                .get("Items")
                .and_then(Value::as_array)
                .cloned()
                .or_else(|| val.as_array().cloned())
                .unwrap_or_default();
            for it in items {
                let paths = emby_payload_paths(&it);
                if let Some(hit) = paths
                    .iter()
                    .find(|p| emby_path_matches_targets(p, &rec.targets))
                {
                    return Ok((
                        true,
                        emby_pick(&it, &["Id", "id"]),
                        hit.clone(),
                    ));
                }
            }
        }
    }
    Ok((false, String::new(), String::new()))
}

fn invalidate_record_target(st: &AppState, rec: &CacheRecord) {
    match rec.kind.as_str() {
        KIND_CLOUD_ACTOR => {
            let aid = rec
                .targets
                .first()
                .map(|t| t.account_id)
                .unwrap_or(rec.scope_account);
            st.actor_paths.set(aid, &rec.lookup, &[]);
        }
        KIND_M3U8_FOLDER => {
            let aid = rec
                .targets
                .first()
                .map(|t| t.account_id)
                .unwrap_or(rec.scope_account);
            st.m3u8_pool_cache.invalidate_account(aid);
        }
        _ => {}
    }
}

async fn evaluate_due_record(
    st: &AppState,
    mut rec: CacheRecord,
    policy: &CachePolicy,
) -> Option<CacheRecord> {
    let now = cache_now_ts();
    if !rec.is_due(now) {
        return Some(rec);
    }
    if rec.targets.is_empty() {
        invalidate_record_target(st, &rec);
        st.match_cache.remove(&rec.key);
        return None;
    }
    // 1) 正常缓存流程优先：后台实时检查目标是否仍然存在；命中则按普通缓存续期并跳过 Emby。
    let mut existing: Vec<CacheTarget> = Vec::new();
    let mut missing: Vec<CacheTarget> = Vec::new();
    let mut errors: Vec<String> = Vec::new();
    for target in &rec.targets {
        match cache_target_live_check(st, target).await {
            CacheLiveState::Exists => existing.push(target.clone()),
            CacheLiveState::Missing => missing.push(target.clone()),
            CacheLiveState::Error(e) => errors.push(e),
        }
    }
    if !existing.is_empty() {
        let pruned = !missing.is_empty();
        if pruned {
            for target in &missing {
                let aid = target.account_id;
                st.m3u8_pool_cache.invalidate_account(aid);
                let aliases = cache_account_aliases(aid);
                for alias in aliases {
                    st.actor_paths.remove_matching(
                        alias,
                        &target.norm_path().to_lowercase(),
                        &target.name.trim().to_lowercase(),
                    );
                }
                record_cache_deletion_event(
                    st,
                    "cache_recheck",
                    aid,
                    "",
                    &target.path,
                    &target.name,
                    0,
                    "到期实时检查发现目标已不存在，已从缓存目标中移除",
                );
            }
            rec.targets = existing;
        }
        rec = refresh_cache_record(rec, policy, now);
        rec.last_note = if pruned {
            format!(
                "后台实时检查命中 {} 个目标，已移除 {} 个失效目标，按普通缓存续期（跳过 Emby）",
                rec.targets.len(),
                missing.len()
            )
        } else {
            "后台实时检查命中，按普通缓存续期（跳过 Emby）".to_string()
        };
        st.match_cache.put(rec.clone());
        return Some(rec);
    }

    let all_definitely_missing = missing.len() == rec.targets.len() && errors.is_empty();
    // 2) 正常检查没有命中时，Emby 只负责校验缓存是否还值得保留。
    if policy.emby_verify {
        if rec.sample_code.is_empty() {
            let (code, path) = sample_code_for_targets(st, &rec.targets);
            if !code.is_empty() {
                rec.sample_code = code;
                rec.sample_path = path;
            }
        }
        if rec.sample_code.is_empty() && rec.kind == KIND_CLOUD_CODE && !rec.lookup.is_empty() {
            rec.sample_code = rec.lookup.clone();
        }
        match emby_verify_cache_target(st, &rec).await {
            Ok((true, item_id, item_path)) => {
                rec.emby_item_id = item_id;
                rec.emby_path = item_path;
                rec = refresh_cache_record(rec, policy, now);
                rec.last_note = if all_definitely_missing {
                    "普通检索未命中，Emby 校验存在，保留缓存".to_string()
                } else {
                    "普通检索暂时失败，Emby 校验存在，保留缓存".to_string()
                };
                st.match_cache.put(rec.clone());
                return Some(rec);
            }
            Ok((false, _, _)) => {
                if all_definitely_missing {
                    let reason = "普通检索实时检查确认目标不存在，Emby 也未找到，清理缓存".to_string();
                    invalidate_record_target(st, &rec);
                    st.match_cache.remove(&rec.key);
                    let mut targets = rec.targets.clone();
                    let first = targets.pop().unwrap_or_else(|| CacheTarget {
                        account_id: rec.scope_account,
                        path: String::new(),
                        name: rec.display.clone(),
                        parent_id: String::new(),
                        account_name: String::new(),
                    });
                    record_cache_deletion_event(
                        st,
                        "emby_verify",
                        first.account_id,
                        "",
                        &first.path,
                        &first.name,
                        1,
                        &reason,
                    );
                    return None;
                }
                let note = "普通检索暂时失败，Emby 也未命中，保留缓存稍后重试".to_string();
                rec = cache_retry_later(rec, now, note);
                st.match_cache.put(rec.clone());
                return Some(rec);
            }
            Err(err) => {
                if all_definitely_missing {
                    let reason = "普通检索实时检查确认目标不存在，Emby 暂不可用，按缓存到期清理".to_string();
                    invalidate_record_target(st, &rec);
                    st.match_cache.remove(&rec.key);
                    let mut targets = rec.targets.clone();
                    let first = targets.pop().unwrap_or_else(|| CacheTarget {
                        account_id: rec.scope_account,
                        path: String::new(),
                        name: rec.display.clone(),
                        parent_id: String::new(),
                        account_name: String::new(),
                    });
                    record_cache_deletion_event(
                        st,
                        "cache_expired",
                        first.account_id,
                        "",
                        &first.path,
                        &first.name,
                        1,
                        &reason,
                    );
                    return None;
                }
                let note = format!("普通检索暂时失败，Emby 校验也失败，稍后重试：{err}");
                rec = cache_retry_later(rec, now, note);
                st.match_cache.put(rec.clone());
                return Some(rec);
            }
        }
    }
    if all_definitely_missing {
        let reason = "缓存到期，普通检索实时检查确认目标不存在，清理缓存".to_string();
        invalidate_record_target(st, &rec);
        st.match_cache.remove(&rec.key);
        let mut targets = rec.targets.clone();
        let first = targets.pop().unwrap_or_else(|| CacheTarget {
            account_id: rec.scope_account,
            path: String::new(),
            name: rec.display.clone(),
            parent_id: String::new(),
            account_name: String::new(),
        });
        record_cache_deletion_event(
            st,
            "cache_expired",
            first.account_id,
            "",
            &first.path,
            &first.name,
            1,
            &reason,
        );
        return None;
    }
    let note = format!(
        "普通检索暂时失败{}，保留缓存稍后重试",
        if errors.is_empty() {
            String::new()
        } else {
            format!("：{}", errors.first().cloned().unwrap_or_default())
        }
    );
    rec = cache_retry_later(rec, now, note);
    st.match_cache.put(rec.clone());
    Some(rec)
}


fn cache_account_canon(account_id: i64) -> i64 {
    if account_id == 0 || account_id == NATIVE_CACHE_ACCOUNT {
        NATIVE_CACHE_ACCOUNT
    } else {
        account_id
    }
}

fn cache_account_aliases(account_id: i64) -> Vec<i64> {
    let mut out = Vec::new();
    let canon = cache_account_canon(account_id);
    for id in [account_id, canon, 0, NATIVE_CACHE_ACCOUNT] {
        if canon == NATIVE_CACHE_ACCOUNT && (id == 0 || id == NATIVE_CACHE_ACCOUNT) && !out.contains(&id) {
            out.push(id);
        } else if canon != NATIVE_CACHE_ACCOUNT && id == account_id && !out.contains(&id) {
            out.push(id);
        }
    }
    out
}

fn cache_path_relation(a: &str, b: &str) -> bool {
    if a.is_empty() || b.is_empty() {
        return false;
    }
    a == b
        || a.starts_with(&format!("{b}/"))
        || b.starts_with(&format!("{a}/"))
}

fn cache_record_matches_deletion(
    rec: &CacheRecord,
    account_id: i64,
    path_lower: &str,
    name_lower: &str,
) -> bool {
    let want_aid = cache_account_canon(account_id);
    let sample_path = rec
        .sample_path
        .replace('\\', "/")
        .trim_matches('/')
        .to_lowercase();
    for target in &rec.targets {
        if cache_account_canon(target.account_id) != want_aid {
            continue;
        }
        let tp = target.norm_path().to_lowercase();
        if !path_lower.is_empty() {
            if cache_path_relation(&tp, path_lower) {
                return true;
            }
            if !sample_path.is_empty() && cache_path_relation(&sample_path, path_lower) {
                return true;
            }
            continue;
        }
        if name_lower.is_empty() {
            continue;
        }
        let target_name = target.name.trim().to_lowercase();
        if !target_name.is_empty() && target_name == name_lower {
            return true;
        }
        if tp.rsplit('/').next().map(|s| s == name_lower).unwrap_or(false) {
            return true;
        }
        let display = rec.display.trim().to_lowercase();
        if !display.is_empty() && display == name_lower {
            return true;
        }
        let sample_code = rec.sample_code.trim().to_lowercase();
        if sample_code.len() >= 3 && name_lower.contains(&sample_code) {
            return true;
        }
        if rec.kind == KIND_CLOUD_CODE {
            let lookup = rec.lookup.trim().to_lowercase();
            if lookup.len() >= 2 && (lookup == name_lower || name_lower.contains(&lookup)) {
                return true;
            }
        }
    }
    false
}

fn record_cache_deletion_event(
    st: &AppState,
    source: &str,
    account_id: i64,
    file_id: &str,
    path: &str,
    name: &str,
    cleared: usize,
    note: &str,
) -> usize {
    tracing::info!(
        "缓存删除事件 source={source} account={account_id} file_id={file_id} path={path} name={name} cleared={cleared} note={note}"
    );
    st.cache_watch.push(crate::cache_watch::DeletionEvent {
        at: cache_now_ts(),
        source: source.to_string(),
        account_id,
        file_id: file_id.to_string(),
        path: path.to_string(),
        name: name.to_string(),
        cleared,
        note: note.to_string(),
    });
    cleared
}

fn cache_watch_scrub_actor_paths(st: &AppState, account_id: i64, path_lower: &str, name_lower: &str) {
    for alias in cache_account_aliases(account_id) {
        st.actor_paths.remove_matching(alias, path_lower, name_lower);
    }
}

fn cache_watch_invalidate_account_caches(st: &AppState, account_id: i64) {
    let mut targets = cache_account_aliases(account_id);
    targets.push(account_id);
    for alias in targets {
        st.bucket_cache.clear_account(alias);
        st.m3u8_pool_cache.invalidate_account(alias);
    }
    st.dir_cache.clear();
}

/// Clear every cache record whose target matches a detected deletion and
/// persist a deletion event for diagnostics/UI.
pub(crate) fn cache_watch_deleted(
    st: &AppState,
    source: &str,
    account_id: i64,
    file_id: &str,
    path: &str,
    name: &str,
    note: &str,
) -> usize {
    let path_lower = path.replace('\\', "/").trim_matches('/').to_lowercase();
    let name_lower = name.trim().to_lowercase();
    if path_lower.is_empty() && name_lower.is_empty() && file_id.trim().is_empty() {
        return 0;
    }
    let removed = st.match_cache.remove_where_records(|rec| {
        cache_record_matches_deletion(rec, account_id, &path_lower, &name_lower)
    });
    let mut affected: HashSet<i64> = HashSet::new();
    for rec in &removed {
        invalidate_record_target(st, rec);
        for target in &rec.targets {
            if cache_account_canon(target.account_id) == cache_account_canon(account_id) {
                affected.insert(target.account_id);
            }
        }
        affected.insert(rec.scope_account);
        for target in &rec.targets {
            let tp = target.norm_path().to_lowercase();
            if !tp.is_empty() {
                for alias in cache_account_aliases(target.account_id) {
                    st.actor_paths.remove_matching(alias, &tp, &target.name.trim().to_lowercase());
                }
            }
        }
    }
    cache_watch_scrub_actor_paths(st, account_id, &path_lower, &name_lower);
    let cleared = removed.len();
    if cleared > 0 || !path_lower.is_empty() {
        if affected.is_empty() {
            affected.insert(account_id);
        }
        for aid in affected {
            cache_watch_invalidate_account_caches(st, aid);
        }
    }
    record_cache_deletion_event(
        st,
        source,
        account_id,
        file_id,
        &path_lower,
        &name_lower,
        cleared,
        note,
    )
}

pub(crate) fn cache_watch_paths_deleted(
    st: &AppState,
    source: &str,
    account_id: i64,
    paths: &[String],
    ids: &[String],
    note: &str,
) -> usize {
    let mut total = 0usize;
    let mut any_path = false;
    for raw in paths {
        let path = raw.replace('\\', "/").trim_matches('/').to_string();
        if path.is_empty() {
            continue;
        }
        any_path = true;
        let name = path.rsplit('/').next().unwrap_or("").to_string();
        total += cache_watch_deleted(st, source, account_id, "", &path, &name, note);
    }
    if !any_path {
        for id in ids {
            if id.trim().is_empty() {
                continue;
            }
            total += cache_watch_deleted(st, source, account_id, id, "", "", note);
        }
    }
    total
}

const LOCAL_CACHE_WATCH_NET_MAX_CHECKS: usize = 64;

/// 本地缓存记录存活检查：网络挂载（NAS）上限制单次检查的元数据请求数并轮转，
/// 避免每 10 秒对大量目录同步 stat 造成周期性 CPU/IO 尖峰；本地磁盘仍全量检查。
fn local_cache_watch_events(root: &FsPath, records: &[CacheRecord]) -> Vec<(String, String)> {
    let mut events: Vec<(String, String)> = Vec::new();
    if records.is_empty() {
        return events;
    }
    let mounts = crate::util::read_self_mounts();
    let root_real = std::fs::canonicalize(root).unwrap_or_else(|_| root.to_path_buf());
    let root_is_network = !crate::util::network_fs_scan_allowed()
        && crate::util::enclosing_mount(&root_real, &mounts)
            .map(|(_, fstype)| crate::util::fstype_is_network(fstype))
            .unwrap_or(false);
    let mut budget = if root_is_network {
        LOCAL_CACHE_WATCH_NET_MAX_CHECKS
    } else {
        usize::MAX
    };
    let total = records.len();
    let start = if root_is_network {
        static CURSOR: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        let pos = CURSOR.fetch_add(LOCAL_CACHE_WATCH_NET_MAX_CHECKS, std::sync::atomic::Ordering::Relaxed);
        pos % total
    } else {
        0
    };
    let mut checked: HashMap<String, bool> = HashMap::new();
    let mut seen_events: HashSet<String> = HashSet::new();
    'records: for offset in 0..total {
        let rec = &records[(start + offset) % total];
        let local_target = rec
            .targets
            .iter()
            .find(|t| t.account_id == LOCAL_ACCOUNT_ID);
        let Some(target) = local_target else {
            continue;
        };
        let rel = target.norm_path();
        if !rel.is_empty() {
            if budget == 0 {
                break 'records;
            }
            let exists = if let Some(hit) = checked.get(&rel) {
                *hit
            } else {
                budget -= 1;
                let hit = safe_join(root, &rel).map(|p| p.exists()).unwrap_or(false);
                checked.insert(rel.clone(), hit);
                hit
            };
            if !exists && seen_events.insert(rel.clone()) {
                events.push((rel.clone(), target.name.clone()));
            }
        }
        let sample = rec
            .sample_path
            .replace('\\', "/")
            .trim_matches('/')
            .to_string();
        if !sample.is_empty() {
            if budget == 0 {
                break 'records;
            }
            let exists = if let Some(hit) = checked.get(&sample) {
                *hit
            } else {
                budget -= 1;
                let hit = safe_join(root, &sample).map(|p| p.exists()).unwrap_or(false);
                checked.insert(sample.clone(), hit);
                hit
            };
            if !exists && seen_events.insert(sample.clone()) {
                let name = sample.rsplit('/').next().unwrap_or("").to_string();
                events.push((sample, name));
            }
        }
    }
    events
}

async fn run_local_cache_watch(st: &AppState) {
    let Ok(root) = local_root_path(st) else {
        return;
    };
    let records = st.match_cache.snapshot();
    if records.is_empty() {
        return;
    }
    let events = tokio::task::spawn_blocking(move || local_cache_watch_events(&root, &records))
        .await
        .unwrap_or_default();
    for (path, name) in events {
        cache_watch_deleted(
            st,
            "local_watch",
            LOCAL_ACCOUNT_ID,
            "",
            &path,
            &name,
            "本地存储实时检查发现文件/目录已被删除",
        );
    }
}

async fn run_115_recycle_watch(st: &Arc<AppState>, logged_error: &mut bool) {
    let res = tokio::time::timeout(Duration::from_secs(20), st.pan115.recycle_items(100, 0)).await;
    let data = match res {
        Ok(Ok(v)) => v,
        Ok(Err(e)) => {
            if !*logged_error {
                tracing::warn!("115 回收站删除监听失败: {e}");
                *logged_error = true;
            }
            return;
        }
        Err(_) => {
            if !*logged_error {
                tracing::warn!("115 回收站删除监听超时");
                *logged_error = true;
            }
            return;
        }
    };
    *logged_error = false;
    let mut items: Vec<(String, String, i64)> = Vec::new();
    if let Some(arr) = data.get("items").and_then(Value::as_array) {
        for it in arr {
            let tid = json_str(it, "tid");
            if tid.is_empty() {
                continue;
            }
            items.push((tid, json_str(it, "name"), json_i64(it, "deleted_at", 0)));
        }
    }
    let (initialized, new_items) = st.cache_watch.rb_diff(&items);
    let now = cache_now_ts();
    if !initialized {
        st.cache_watch.rb_mark_seen(&items, now);
        tracing::info!("115 回收站删除监听已建立基线（{} 条）", items.len());
        return;
    }
    for (tid, name, deleted_at) in &new_items {
        let cleared = cache_watch_deleted(
            st,
            "115_recycle",
            NATIVE_CACHE_ACCOUNT,
            "",
            "",
            name,
            "115 回收站检测到新删除记录",
        );
        tracing::info!(
            "115 回收站检测到新删除 tid={} name={} deleted_at={} cleared={}",
            tid,
            name,
            deleted_at,
            cleared
        );
    }
    st.cache_watch.rb_mark_seen(&items, now);
}

pub fn spawn_cache_watch_worker(st: Arc<AppState>) {
    tokio::spawn(async move {
        let rb_interval = std::env::var("CACHE_WATCH_RB_INTERVAL_SEC")
            .ok()
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(30)
            .clamp(10, 3600);
        let mut tick = tokio::time::interval(Duration::from_secs(10));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut last_rb = 0i64;
        let mut rb_error_logged = false;
        loop {
            tick.tick().await;
            run_local_cache_watch(&st).await;
            let now = cache_now_ts();
            if st.pan115.is_connected() && now - last_rb >= rb_interval as i64 {
                last_rb = now;
                run_115_recycle_watch(&st, &mut rb_error_logged).await;
            }
        }
    });
}

fn cloud_actor_cache_set(st: &AppState, account_id: i64, name: &str, dirs: &[String]) {
    let policy = cloud_cache_policy(st);
    let key = cloud_actor_record_key(account_id, name);
    if !policy.enabled {
        st.actor_paths.set(account_id, name, dirs);
        return;
    }
    if dirs.is_empty() {
        st.match_cache.remove(&key);
        st.actor_paths.set(account_id, name, &[]);
        return;
    }
    let targets: Vec<CacheTarget> = dirs
        .iter()
        .filter_map(|raw| {
            let path = raw
                .replace('\\', "/")
                .trim_matches('/')
                .to_string();
            if path.is_empty() {
                return None;
            }
            let name = path.rsplit('/').next().unwrap_or("").to_string();
            Some(CacheTarget {
                account_id,
                path,
                name,
                parent_id: String::new(),
                account_name: String::new(),
            })
        })
        .collect();
    upsert_cache_record(
        st,
        OWNER_CLOUD,
        KIND_CLOUD_ACTOR,
        key,
        name.to_string(),
        account_id,
        String::new(),
        name.to_string(),
        targets,
        &policy,
    );
    st.actor_paths.set(account_id, name, dirs);
}

async fn cloud_actor_cache_get(st: &AppState, account_id: i64, name: &str) -> Vec<String> {
    let policy = cloud_cache_policy(st);
    if !policy.enabled {
        return st.actor_paths.get(account_id, name);
    }
    let key = cloud_actor_record_key(account_id, name);
    if let Some(mut rec) = st.match_cache.get(&key) {
        let now = cache_now_ts();
        if rec.is_due(now) {
            match evaluate_due_record(st, rec.clone(), &policy).await {
                Some(updated) => rec = updated,
                None => {
                    st.match_cache.record_miss(OWNER_CLOUD);
                    return Vec::new();
                }
            }
        }
        let dirs: Vec<String> = rec
            .targets
            .iter()
            .map(|t| t.path.clone())
            .filter(|p| !p.is_empty())
            .collect();
        if !dirs.is_empty() {
            st.match_cache.record_hit(OWNER_CLOUD);
            return dirs;
        }
        st.match_cache.record_miss(OWNER_CLOUD);
    } else {
        st.match_cache.record_miss(OWNER_CLOUD);
    }
    let dirs = st.actor_paths.get(account_id, name);
    if !dirs.is_empty() {
        cloud_actor_cache_set(st, account_id, name, &dirs);
    }
    dirs
}

async fn cloud_code_cache_lookup(
    st: &AppState,
    key: &str,
    store_account_id: i64,
    actor_scope: &[(i64, String)],
    anchors: &[String],
    policy: &CachePolicy,
) -> Option<Vec<String>> {
    if !policy.enabled {
        return None;
    }
    let mut rec = st.match_cache.get(key)?;
    let now = cache_now_ts();
    if rec.is_due(now) {
        rec = evaluate_due_record(st, rec, policy).await?;
    }
    let mut dirs: Vec<String> = Vec::new();
    for t in &rec.targets {
        if store_account_id != 0 && t.account_id != store_account_id {
            continue;
        }
        let p = t.norm_path();
        if p.is_empty() {
            continue;
        }
        if !actor_scope.is_empty() && !path_in_ark_scope_for(&p, t.account_id, actor_scope) {
            continue;
        }
        let c = canonical_actor_dir_path(&p, anchors);
        if normalize_path_segments(&c).len() >= 2 && !dirs.contains(&c) {
            dirs.push(c);
        }
        if dirs.len() >= 8 {
            break;
        }
    }
    if dirs.is_empty() {
        None
    } else {
        Some(dirs)
    }
}

fn clear_cloud_actor_records_for_account(st: &AppState, account_id: i64) {
    st.match_cache
        .remove_prefix(&format!("cloud_actor|{}|", account_id));
}

fn invalidate_m3u8_cache_for_account(st: &AppState, account_id: i64) {
    st.m3u8_pool_cache.invalidate_account(account_id);
    st.match_cache.remove_where(|rec| {
        rec.owner == OWNER_M3U8
            && (rec.scope_account == account_id
                || rec.targets.iter().any(|t| t.account_id == account_id))
    });
}

pub(crate) fn prune_m3u8_cache_for_scope(st: &AppState, scope: &Value) {
    let mode = scope
        .get("mode")
        .and_then(Value::as_str)
        .unwrap_or("global");
    let mut keep_keys: HashSet<(i64, String)> = HashSet::new();
    let mut keep_global = false;
    match mode {
        "volume" => {
            for (aid, path) in scope_volume_entries(scope) {
                keep_keys.insert(pool_key(aid, &path));
            }
        }
        "pool" => {
            for (aid, path) in scope_pool_entries(scope) {
                keep_keys.insert(pool_key(aid, &path));
            }
        }
        _ => {
            keep_global = true;
        }
    }
    st.m3u8_pool_cache.retain_keys(&keep_keys);
    if keep_global {
        st.m3u8_pool_cache.clear();
    }
    st.match_cache.remove_where(|rec| {
        if rec.owner != OWNER_M3U8 {
            return false;
        }
        if keep_global {
            // 全局搜索：只保留整池分区记录，目录分区需要重新按池建立。
            return !rec.scope_root.is_empty();
        }
        !keep_keys.contains(&(rec.scope_account, norm_pool_root(&rec.scope_root)))
    });
}

pub(crate) fn clear_m3u8_match_cache(st: &AppState) {
    st.m3u8_pool_cache.clear();
    st.match_cache.clear_owner(OWNER_M3U8);
}

fn cache_owner_settings(owner: &str) -> (&'static str, &'static str) {
    if owner == OWNER_CLOUD {
        (CLOUD_POLICY_SETTING, OWNER_CLOUD)
    } else {
        (M3U8_POLICY_SETTING, OWNER_M3U8)
    }
}

fn cache_settings_payload(st: &AppState, owner: &str) -> Value {
    let (setting_key, owner_key) = cache_owner_settings(owner);
    let policy = load_cache_policy(&st.state, setting_key);
    let mut summary = st.match_cache.summary(owner_key, policy.ttl_hours);
    if owner_key == OWNER_M3U8 {
        if let Some(obj) = summary.as_object_mut() {
            obj.insert("pools".into(), st.m3u8_pool_cache.summary());
        }
    }
    json!({
        "ok": true,
        "owner": owner_key,
        "policy": policy.to_value(),
        "summary": summary,
        "emby_configured": emby_config_from_state(st).is_some(),
        "deletions": st.cache_watch.summary(),
    })
}

async fn match_cache_settings_get(
    State(st): State<Arc<AppState>>,
    Query(q): Query<HashMap<String, String>>,
) -> Response {
    let owner = q
        .get("owner")
        .map(|s| s.trim().to_lowercase())
        .unwrap_or_else(|| OWNER_M3U8.to_string());
    ok(cache_settings_payload(&st, &owner))
}

async fn match_cache_settings_post(
    State(st): State<Arc<AppState>>,
    body: Bytes,
) -> ApiResult {
    let v = parse_body(&body)?;
    let owner = json_str(&v, "owner").trim().to_lowercase();
    let owner = if owner == OWNER_CLOUD {
        OWNER_CLOUD
    } else {
        OWNER_M3U8
    };
    let raw = v.get("policy").cloned().unwrap_or(Value::Null);
    if !raw.is_object() {
        return Err(bad("缺少缓存设置 policy"));
    }
    let mut policy = CachePolicy::from_value(&raw);
    policy.normalize();
    let (setting_key, _) = cache_owner_settings(owner);
    crate::match_cache::save_policy(&st.state, setting_key, &policy);
    Ok(ok(cache_settings_payload(&st, owner)))
}

async fn match_cache_reset_stats(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let v = parse_body(&body)?;
    let owner = json_str(&v, "owner").trim().to_lowercase();
    let owner = if owner == OWNER_CLOUD {
        OWNER_CLOUD
    } else {
        OWNER_M3U8
    };
    st.match_cache.reset_stats(owner);
    Ok(ok(cache_settings_payload(&st, owner)))
}

async fn match_cache_clear(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let v = parse_body(&body)?;
    let owner = json_str(&v, "owner").trim().to_lowercase();
    if owner == OWNER_CLOUD {
        st.actor_paths.clear_all();
        st.bucket_cache.clear_all();
        st.dir_cache.clear();
        st.match_cache.clear_owner(OWNER_CLOUD);
    } else {
        clear_m3u8_match_cache(&st);
    }
    let owner = if owner == OWNER_CLOUD {
        OWNER_CLOUD
    } else {
        OWNER_M3U8
    };
    Ok(ok(cache_settings_payload(&st, owner)))
}

async fn run_match_cache_due(
    st: &Arc<AppState>,
    owner: &str,
    setting_key: &str,
    limit: usize,
) {
    let policy = load_cache_policy(&st.state, setting_key);
    if !policy.enabled {
        return;
    }
    let now = cache_now_ts();
    for mut rec in st.match_cache.due(owner, now, limit) {
        let current = st.match_cache.get(&rec.key);
        if current.as_ref().map(|r| r.updated_at) != Some(rec.updated_at) {
            continue;
        }
        let _ = evaluate_due_record(st, rec, &policy).await;
    }
}

pub fn spawn_match_cache_worker(st: Arc<AppState>) {
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_secs(60));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tick.tick().await;
            run_match_cache_due(&st, OWNER_M3U8, M3U8_POLICY_SETTING, 6).await;
            run_match_cache_due(&st, OWNER_CLOUD, CLOUD_POLICY_SETTING, 6).await;
        }
    });
}

/// Shared folder matching used by HTTP /api/downloader/match-folders and M3U8 subscriptions.
pub(crate) async fn match_folders_core(
    st: &Arc<AppState>,
    prefixes_in: &[String],
    want_account_in: i64,
    limit: usize,
    ignore_scope_flag: bool,
    scope_mode_str: &str,
    volume_override: Option<&Value>,
) -> (Vec<Value>, Vec<String>) {
    let mut prefixes: Vec<String> = prefixes_in.to_vec();
    prefixes.truncate(8);
    let want_account = want_account_in;
    let limit = limit.clamp(1, 100);
    let primary_prefix = prefixes.first().cloned().unwrap_or_default();
    let mut out: Vec<(i64, Value)> = Vec::new();
    let mut seen: HashSet<String> = HashSet::new();
    let mut errors: Vec<String> = Vec::new();
    let mut cache_hits: u64 = 0;
    let mut cache_misses: u64 = 0;

    // 固定搜索范围（downloader_match_scope）默认强制生效；只有显式手动入口
    // 才允许临时覆盖范围。配置损坏时拒绝搜索（fail-closed），不再静默退回全局。
    let parsed_scope = parse_downloader_scope(st);
    let manual_global = ignore_scope_flag
        || scope_mode_str.trim().eq_ignore_ascii_case("global")
        || scope_mode_str.trim().eq_ignore_ascii_case("all");
    if let Some(err) = parsed_scope.error.as_ref() {
        if !manual_global {
            return (Vec::new(), vec![err.clone()]);
        }
    }
    let stored_scope: Option<Value> = if parsed_scope.error.is_some() {
        None
    } else if parsed_scope.mode == "global" {
        Some(json!({"mode": "global", "volume": Value::Null, "volumes": [], "pools": []}))
    } else {
        normalize_match_scope(&st.state.get_setting(DOWNLOADER_SCOPE_SETTING, Value::Null)).ok()
    };
    let manual_override = ignore_scope_flag
        || !scope_mode_str.trim().is_empty()
        || volume_override.is_some();
    let invalid_manual_err = |msg: &str| -> (Vec<Value>, Vec<String>) {
        (Vec::new(), vec![msg.to_string()])
    };
    let requested_scope = if manual_override {
        if manual_global {
            json!({"mode": "global", "volume": Value::Null, "volumes": [], "pools": []})
        } else if scope_mode_str.trim().eq_ignore_ascii_case("pool") {
            let override_pools: Vec<Value> = match volume_override {
                Some(v) if v.is_array() => normalize_scope_pools(&json!({"pools": v.clone()}))
                    .unwrap_or_default(),
                _ => Vec::new(),
            };
            if override_pools.is_empty() {
                match stored_scope.clone() {
                    Some(s) => s,
                    None => {
                        return invalid_manual_err(
                            "手动搜索的范围参数无效，且后端固定搜索范围配置损坏，已拒绝搜索",
                        );
                    }
                }
            } else {
                json!({
                    "mode": "pool",
                    "volume": Value::Null,
                    "volumes": [],
                    "pools": override_pools,
                })
            }
        } else if scope_mode_str.trim().eq_ignore_ascii_case("volume") {
            let override_volumes: Vec<Value> = match volume_override {
                Some(v) if v.is_array() => normalize_scope_volumes(&json!({"volumes": v.clone()}))
                    .unwrap_or_default(),
                Some(v) if v.is_object() => normalize_scope_volume(v).into_iter().collect(),
                _ => Vec::new(),
            };
            if override_volumes.is_empty() {
                match stored_scope.clone() {
                    Some(s) => s,
                    None => {
                        return invalid_manual_err(
                            "手动搜索的范围参数无效，且后端固定搜索范围配置损坏，已拒绝搜索",
                        );
                    }
                }
            } else {
                json!({
                    "mode": "volume",
                    "volume": override_volumes.first().cloned().unwrap_or(Value::Null),
                    "volumes": override_volumes,
                })
            }
        } else {
            match stored_scope.clone() {
                Some(s) => s,
                None => {
                    return invalid_manual_err("后端固定搜索范围配置损坏，已拒绝搜索");
                }
            }
        }
    } else {
        match stored_scope.clone() {
            Some(s) => s,
            None => {
                return (
                    Vec::new(),
                    vec![parsed_scope
                        .error
                        .unwrap_or_else(|| "下载器固定搜索范围配置无效，已拒绝搜索".to_string())],
                );
            }
        }
    };
    let scope_vols: Vec<(i64, String)> =
        match requested_scope.get("mode").and_then(Value::as_str) {
            Some("volume") => scope_volume_entries(&requested_scope),
            Some("pool") => scope_pool_entries(&requested_scope),
            _ => Vec::new(),
        };
    let scoped = !scope_vols.is_empty();
    let local_scope_paths: Vec<String> = scope_vols
        .iter()
        .filter(|(aid, _)| *aid == LOCAL_ACCOUNT_ID)
        .map(|(_, path)| path.clone())
        .collect();
    let mut engine_scope_map: HashMap<i64, Vec<String>> = HashMap::new();
    for (aid, path) in &scope_vols {
        if *aid > 0 {
            engine_scope_map.entry(*aid).or_default().push(path.clone());
        }
    }
    let scan_local = if scoped {
        !local_scope_paths.is_empty()
    } else {
        want_account == 0 || want_account == LOCAL_ACCOUNT_ID
    };
    let scan_cloud = if scoped {
        !engine_scope_map.is_empty()
    } else {
        want_account != LOCAL_ACCOUNT_ID
    };

    if scan_local {
        if let Ok(root) = local_root_path(st) {
            let policy = m3u8_cache_policy(st);
            let local_name = local_account_config(st)
                .and_then(|c| c.get("name").and_then(Value::as_str).map(str::to_string))
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| "本地硬盘".to_string());
            let scope_paths: Vec<Option<String>> = if scoped {
                local_scope_paths.iter().cloned().map(Some).collect()
            } else {
                vec![None]
            };
            let dir_count = scope_paths.len().max(1);
            let candidate_cap = if scoped { (160 * dir_count).min(400) } else { 160 };
            let mut local_candidates: Vec<(String, String)> = Vec::new();
            let mut local_seen: HashSet<String> = HashSet::new();
            for scope_opt in scope_paths.iter() {
                if local_candidates.len() >= candidate_cap {
                    break;
                }
                let scope_str = scope_opt.clone().unwrap_or_default();
                if let Some(sp) = scope_opt.as_deref() {
                    let joined = if sp.is_empty() {
                        Some(root.clone())
                    } else {
                        safe_join(&root, sp)
                    };
                    let accessible = joined
                        .and_then(|p| std::fs::canonicalize(&p).ok())
                        .filter(|p| p.starts_with(&root) && p.is_dir())
                        .is_some();
                    if !accessible {
                        errors.push(format!(
                            "固定匹配目录的本地目录不可访问：{}，请在 M3U8 推送设置中重新选择目录",
                            if sp.is_empty() { "根目录" } else { sp }
                        ));
                        continue;
                    }
                }
                let mut hit_prefixes: Vec<String> = Vec::new();
                if policy.enabled {
                    let now = cache_now_ts();
                    for p in &prefixes {
                        let rkey = m3u8_folder_record_key(LOCAL_ACCOUNT_ID, &scope_str, p);
                        let mut hit = false;
                        if let Some(mut rec) = st.match_cache.get(&rkey) {
                            if rec.is_due(now) {
                                match evaluate_due_record(st, rec.clone(), &policy).await {
                                    Some(updated) => rec = updated,
                                    None => rec.targets.clear(),
                                }
                            }
                            if !rec.is_due(now) && !rec.targets.is_empty() {
                                for t in &rec.targets {
                                    if t.account_id != LOCAL_ACCOUNT_ID {
                                        continue;
                                    }
                                    let tp = t.norm_path();
                                    if tp.is_empty()
                                        || !path_within_scope(&tp, scope_opt.as_deref())
                                    {
                                        continue;
                                    }
                                    hit = true;
                                    if local_seen.insert(tp.clone()) {
                                        let nm = if t.name.is_empty() {
                                            tp.rsplit('/').next().unwrap_or("").to_string()
                                        } else {
                                            t.name.clone()
                                        };
                                        local_candidates.push((tp, nm));
                                    }
                                }
                            }
                        }
                        if hit {
                            cache_hits += 1;
                            hit_prefixes.push(p.clone());
                        } else {
                            cache_misses += 1;
                        }
                    }
                }
                let scan_prefixes: Vec<String> = if policy.enabled {
                    prefixes
                        .iter()
                        .filter(|p| !hit_prefixes.iter().any(|h| h == *p))
                        .cloned()
                        .collect()
                } else {
                    prefixes.clone()
                };
                if !scan_prefixes.is_empty() && local_candidates.len() < candidate_cap {
                    let remaining_cap = candidate_cap.saturating_sub(local_candidates.len());
                    // 先用本地 STRM 索引快速拿候选，再用按池快照补齐索引里还没有的目录。
                    let mut rels: Vec<(String, String)> = local_folder_candidates_from_strm_index(
                        st,
                        &root,
                        &scan_prefixes,
                        remaining_cap.min(160).max(1),
                        scope_opt.as_deref(),
                    );
                    for (rel, name) in rels.drain(..) {
                        if local_candidates.len() >= candidate_cap {
                            break;
                        }
                        if local_seen.insert(rel.clone()) {
                            local_candidates.push((rel, name));
                        }
                    }
                    let snap = if policy.enabled {
                        ensure_local_pool_snapshot(st, &scope_str, &policy)
                    } else {
                        let scan = scan_local_pool_folders(st, &scope_str);
                        PoolSnapshot {
                            folders: scan.folders,
                            built_at: cache_now_ts(),
                            expires_at: cache_now_ts() + 60,
                            negative: HashMap::new(),
                            partial: scan.truncated,
                        }
                    };
                    if snap.partial && !errors.iter().any(|e| e == &local_partial_scan_hint()) {
                        errors.push(local_partial_scan_hint());
                    }
                    for f in snap.folders {
                        if local_candidates.len() >= candidate_cap {
                            break;
                        }
                        if !path_within_scope(&f.path, scope_opt.as_deref()) {
                            continue;
                        }
                        if !scan_prefixes.iter().any(|p| match_keyword(p, &f.name)) {
                            continue;
                        }
                        if local_seen.insert(f.path.clone()) {
                            local_candidates.push((f.path, f.name));
                        }
                    }
                }
            }
            for (rel, name) in local_candidates {
                if !seen.insert(format!("-2:{rel}")) {
                    continue;
                }
                let (matched, score) =
                    folder_candidate_score(&name, &rel, &prefixes, &primary_prefix);
                out.push((score, json!({
                    "account_id": LOCAL_ACCOUNT_ID,
                    "account_name": local_name,
                    "parent_id": rel,
                    "path": rel,
                    "name": name,
                    "matched_prefix": matched,
                    "score": score,
                })));
            }
        }
    }
    if scan_cloud {
        if let Ok(client) = st.pool.client_for(&Value::Null).await {
            let accounts = client.accounts().await.unwrap_or_default();
            let mut account_map: HashMap<i64, String> = HashMap::new();
            for a in &accounts {
                let aid = a.get("id").and_then(Value::as_i64).unwrap_or(0);
                if aid > 0 {
                    account_map.insert(
                        aid,
                        a.get("name").and_then(Value::as_str).unwrap_or("").to_string(),
                    );
                }
            }
            let mut aids: Vec<i64> = if scoped {
                engine_scope_map.keys().copied().collect()
            } else if want_account > 0 {
                vec![want_account]
            } else {
                account_map.keys().copied().collect()
            };
            aids.sort_unstable();
            aids.dedup();
            if !account_map.is_empty() {
                for aid in &aids {
                    if !account_map.contains_key(aid) {
                        errors.push(if scoped {
                            "固定匹配目录的存储账号不存在或已移除，请在 M3U8 推送设置中重新选择目录"
                                .to_string()
                        } else {
                            "所选存储账号不存在或已移除".to_string()
                        });
                    }
                }
            }
            let policy = m3u8_cache_policy(st);
            for aid in aids {
                if !account_map.is_empty() && !account_map.contains_key(&aid) {
                    continue;
                }
                let account_name = account_map
                    .get(&aid)
                    .cloned()
                    .unwrap_or_else(|| format!("账号 #{aid}"));
                let engine_scope_paths: Vec<String> = if scoped {
                    engine_scope_map.get(&aid).cloned().unwrap_or_default()
                } else {
                    Vec::new()
                };
                let engine_scoped = !engine_scope_paths.is_empty();
                let mut dirs: Vec<(String, String, String)> = Vec::new();
                let mut dir_seen: HashSet<String> = HashSet::new();
                let now = cache_now_ts();
                let roots: Vec<String> = if engine_scoped {
                    engine_scope_paths.clone()
                } else {
                    vec![String::new()]
                };
                for root in roots {
                    let key = pool_key(aid, &root);
                    let mut snap: Option<PoolSnapshot> = None;
                    let mut need_live: Vec<String> = Vec::new();
                    for p in &prefixes {
                        let mut covered = false;
                        if policy.enabled {
                            let rkey = m3u8_folder_record_key(aid, &root, p);
                            let mut hit = false;
                            if let Some(mut rec) = st.match_cache.get(&rkey) {
                                if rec.is_due(now) {
                                    match evaluate_due_record(st, rec.clone(), &policy).await {
                                        Some(updated) => rec = updated,
                                        None => rec.targets.clear(),
                                    }
                                }
                                if !rec.is_due(now) && !rec.targets.is_empty() {
                                    for t in &rec.targets {
                                        if t.account_id != aid {
                                            continue;
                                        }
                                        let tp = t.norm_path();
                                        if tp.is_empty()
                                            || !path_within_scope(&tp, Some(root.as_str()))
                                        {
                                            continue;
                                        }
                                        hit = true;
                                        if dir_seen.insert(tp.clone()) {
                                            let nm = if t.name.is_empty() {
                                                tp.rsplit('/').next().unwrap_or("").to_string()
                                            } else {
                                                t.name.clone()
                                            };
                                            dirs.push((t.parent_id.clone(), tp, nm));
                                        }
                                    }
                                    covered = hit;
                                }
                            }
                            if hit {
                                cache_hits += 1;
                            } else {
                                cache_misses += 1;
                            }
                        }
                        if covered {
                            continue;
                        }
                        // 只有缓存记录没有覆盖到的前缀才需要池快照；全部命中缓存时
                        // 不再克隆整池目录列表，避免大存储池下白白消耗时间。
                        if snap.is_none() {
                            let built = if policy.enabled {
                                st.m3u8_pool_cache.get_fresh(&key, now).unwrap_or_else(|| {
                                    let fresh = PoolSnapshot {
                                        folders: build_cloud_pool_folders(st, aid, &root),
                                        built_at: now,
                                        expires_at: now + policy.ttl_hours.max(1) * 3600,
                                        negative: HashMap::new(),
                                        partial: false,
                                    };
                                    st.m3u8_pool_cache.put(key.clone(), fresh.clone());
                                    fresh
                                })
                            } else {
                                PoolSnapshot {
                                    folders: build_cloud_pool_folders(st, aid, &root),
                                    built_at: now,
                                    expires_at: now + 60,
                                    negative: HashMap::new(),
                                    partial: false,
                                }
                            };
                            snap = Some(built);
                        }
                        let mut snap_hit = false;
                        if let Some(snap_ref) = snap.as_ref() {
                            for f in &snap_ref.folders {
                                if !path_within_scope(&f.path, Some(root.as_str())) {
                                    continue;
                                }
                                if !match_keyword(p, &f.name) {
                                    continue;
                                }
                                snap_hit = true;
                                if dir_seen.insert(f.path.clone()) {
                                    dirs.push((f.id.clone(), f.path.clone(), f.name.clone()));
                                }
                            }
                        }
                        if !snap_hit {
                            need_live.push(p.clone());
                        }
                    }
                    if !need_live.is_empty() && dirs.len() < 200 {
                        let mut call_list: Vec<String> = Vec::new();
                        if let Some(snap_ref) = snap.as_ref() {
                            for p in need_live.iter().take(4) {
                                let nk = p.trim().to_lowercase();
                                let until = snap_ref.negative.get(&nk).copied().unwrap_or(0);
                                if until <= now {
                                    call_list.push(p.clone());
                                }
                            }
                        }
                        if !call_list.is_empty() {
                            let net_limit = if engine_scoped { 200 } else { 80 };
                            // 串行实时搜索并遵守全局限速/风控冷却，避免同时并发请求打爆网盘接口。
                            let mut results: Vec<(String, Vec<Value>)> = Vec::new();
                            let mut skipped_cooling = false;
                            for p in call_list.iter() {
                                if crate::cloud_guard::in_cooldown().await {
                                    skipped_cooling = true;
                                    break;
                                }
                                let items = client
                                    .net_search(p, aid, net_limit, true, Some(4))
                                    .await
                                    .unwrap_or_default();
                                results.push((p.clone(), items));
                                if crate::cloud_guard::in_cooldown().await {
                                    skipped_cooling = true;
                                    break;
                                }
                            }
                            if skipped_cooling && !errors.iter().any(|e| e.contains("风控冷却")) {
                                errors.push(
                                    "云盘接口风控冷却中，已跳过部分实时文件夹搜索，请稍后重试".to_string(),
                                );
                            }
                            if let Some(snap_mut) = snap.as_mut() {
                                for (p, items) in results {
                                    let p = &p;
                                    let mut found = false;
                                    for it in items {
                                        if !json_bool(&it, "is_dir", false) {
                                            continue;
                                        }
                                        let path = json_str(&it, "path")
                                            .replace('\\', "/")
                                            .trim_matches('/')
                                            .to_string();
                                        let name = json_str(&it, "name");
                                        if path.is_empty()
                                            || name.is_empty()
                                            || !path_within_scope(&path, Some(root.as_str()))
                                        {
                                            continue;
                                        }
                                        found = true;
                                        let id = json_str(&it, "id");
                                        if dir_seen.insert(path.clone()) {
                                            dirs.push((id.clone(), path.clone(), name.clone()));
                                        }
                                        if !snap_mut
                                            .folders
                                            .iter()
                                            .any(|f| f.path.eq_ignore_ascii_case(&path))
                                        {
                                            snap_mut.folders.push(PoolFolder {
                                                id,
                                                name,
                                                path,
                                            });
                                        }
                                    }
                                    if !found {
                                        snap_mut
                                            .negative
                                            .insert(p.trim().to_lowercase(), now + 300);
                                    }
                                }
                            }
                        }
                    }
                    if policy.enabled {
                        if let Some(snap) = snap {
                            st.m3u8_pool_cache.put(key, snap);
                        }
                    }
                }
                for (id, path, name) in dirs {
                    if !seen.insert(format!("{aid}:{path}")) {
                        continue;
                    }
                    let (matched, score) =
                        folder_candidate_score(&name, &path, &prefixes, &primary_prefix);
                    out.push((score, json!({
                        "account_id": aid,
                        "account_name": account_name,
                        "parent_id": id,
                        "path": path,
                        "name": name,
                        "matched_prefix": matched,
                        "score": score,
                    })));
                }
            }
        }
    }
    out.sort_by(|a, b| {
        b.0.cmp(&a.0).then_with(|| {
            let pa = a.1.get("path").and_then(Value::as_str).unwrap_or("");
            let pb = b.1.get("path").and_then(Value::as_str).unwrap_or("");
            pa.len().cmp(&pb.len()).then_with(|| pa.cmp(pb))
        })
    });
    let items: Vec<Value> = out.into_iter().take(limit).map(|(_, v)| v).collect();
    let cache_policy = m3u8_cache_policy(st);
    if cache_policy.enabled {
        st.match_cache
            .record_lookup(OWNER_M3U8, cache_hits, cache_misses);
    }
    record_m3u8_folder_matches(st, &items, &prefixes, &scope_vols, scoped, &cache_policy);
    (items, errors)
}

// ---------------------------------------------------------------- v0.1.140 视频整理匹配
fn organize_folder_match_key(text: &str) -> String {
    text.trim()
        .to_uppercase()
        .chars()
        .filter(|c| c.is_ascii_alphanumeric())
        .collect()
}

fn organize_generic_dir(name: &str) -> bool {
    let low = name.trim().to_lowercase();
    if low.is_empty() {
        return true;
    }
    if matches!(
        low.as_str(),
        "zpool"
            | "movies"
            | "movie"
            | "cloud"
            | "download"
            | "downloads"
            | "云下载"
            | "下载"
            | "记录文件"
            | "其他"
            | "未分类"
            | "新建文件夹"
            | "strm"
            | "115"
            | "123"
            | "百度网盘"
            | "夸克"
            | "夸克网盘"
    ) {
        return true;
    }
    static RE: std::sync::OnceLock<regex::Regex> = std::sync::OnceLock::new();
    let re = RE.get_or_init(|| {
        regex::Regex::new(r"(?i)^(?:mov(?:-\d+)?|\d+|[a-z]{2,8}[-_]\d{2,8}(?:[-_][a-z0-9]+)?)$")
            .unwrap()
    });
    re.is_match(name.trim())
}

/// 从视频文件名中识别番号：支持常见 ABC-123 以及 FC2-123 / FC2-PPV-123。
fn detect_organize_code(name: &str) -> Option<String> {
    let stem = crate::util::stem(name).trim();
    if stem.is_empty() {
        return None;
    }
    let up = stem.to_uppercase();
    static FC2: std::sync::OnceLock<regex::Regex> = std::sync::OnceLock::new();
    let fc2 = FC2.get_or_init(|| {
        regex::Regex::new(r"(?i)(?:^|[^A-Z0-9])FC2(?:[-_\s]*PPV)?[-_\s]*(\d{3,8})(?:$|[^0-9])")
            .unwrap()
    });
    if let Some(c) = fc2.captures(&up) {
        if let Some(m) = c.get(1) {
            let digits = m.as_str();
            let whole = c.get(0).map(|m| m.as_str()).unwrap_or("");
            return Some(if whole.contains("PPV") {
                format!("FC2-PPV-{digits}")
            } else {
                format!("FC2-{digits}")
            });
        }
    }
    crate::indexer::detect_code(stem)
}

/// 从当前目录路径向上找到最近的演员文件夹：跳过番号目录与「云下载 / mov-xx」等容器目录。
fn organize_derive_actor_target(dir_path: &str, code_key: &str) -> Option<(String, String)> {
    let parts = normalize_path_segments(dir_path);
    if parts.len() < 2 {
        return None;
    }
    let mut end = parts.len();
    while end > 0 {
        let seg = &parts[end - 1];
        let seg_key = organize_folder_match_key(seg);
        let code_seg = !code_key.is_empty() && seg_key.contains(code_key);
        if code_seg || organize_generic_dir(seg) {
            end -= 1;
            continue;
        }
        break;
    }
    if end < 2 {
        return None;
    }
    let target_parts = &parts[..end];
    let name = target_parts.last().cloned().unwrap_or_default();
    if name.is_empty() {
        return None;
    }
    if organize_folder_match_key(&name) == code_key {
        return None;
    }
    Some((target_parts.join("/"), name))
}

fn organize_source_dir(path: &str, name: &str) -> String {
    let parts = normalize_path_segments(path);
    if parts.is_empty() {
        return String::new();
    }
    let last = parts.last().map(String::as_str).unwrap_or("");
    let nm = name.trim();
    if !nm.is_empty()
        && (last.eq_ignore_ascii_case(nm)
            || last.eq_ignore_ascii_case(crate::util::stem(nm)))
    {
        return parts[..parts.len() - 1].join("/");
    }
    parts.join("/")
}

fn organize_title_trim_char(c: char) -> bool {
    c.is_whitespace()
        || matches!(
            c,
            '"' | '\'' | '“' | '”' | '‘' | '’' | '【' | '】' | '[' | ']' | '(' | ')' | '（' | '）'
                | '《' | '》' | '<' | '>' | '·' | '.' | ',' | '，' | '。' | ':' | '：' | '!' | '！'
                | '?' | '？' | '-' | '_' | '|' | '/' | '\\'
        )
}

/// 与 ARK 视频下载器 / M3U8 自动匹配一致：取标题前 2~5 个字作为候选前缀。
fn build_organize_title_prefixes(title: &str) -> Vec<String> {
    let chars0: Vec<char> = title.trim().chars().collect();
    let mut start = 0usize;
    while start < chars0.len() && organize_title_trim_char(chars0[start]) {
        start += 1;
    }
    let raw_trim: String = chars0[start..].iter().collect();
    let raw = raw_trim
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");
    if raw.is_empty() {
        return Vec::new();
    }
    let chars: Vec<char> = raw.chars().collect();
    let mut out: Vec<String> = Vec::new();
    for n in [2usize, 3, 4, 5] {
        if chars.len() < n {
            continue;
        }
        let p: String = chars[..n].iter().collect::<String>().trim().to_string();
        if p.chars().count() >= 2 && !p.is_empty() && !out.contains(&p) {
            out.push(p);
        }
    }
    if out.is_empty() {
        out.push(raw);
    }
    out
}

fn organize_push_target(
    out: &mut Vec<Value>,
    seen: &mut HashSet<String>,
    aid: i64,
    aname: &str,
    path: &str,
    name: &str,
    parent_id: &str,
    prefix: &str,
    score: i64,
    source: &str,
    actor: &str,
) {
    let p = normalize_path_segments(path).join("/");
    if p.is_empty() {
        return;
    }
    let key = format!("{}:{}", aid, p.to_lowercase());
    if !seen.insert(key) {
        return;
    }
    let target_name = if !name.trim().is_empty() {
        name.trim().to_string()
    } else {
        p.rsplit('/').next().unwrap_or("").to_string()
    };
    out.push(json!({
        "account_id": aid,
        "account_name": aname,
        "parent_id": parent_id,
        "path": p,
        "name": target_name,
        "matched_prefix": prefix,
        "score": score,
        "source": source,
        "actor": actor,
    }));
}

async fn folder_match_account_label(st: &AppState, account_id: i64, hint: &str) -> String {
    let h = hint.trim();
    if !h.is_empty() {
        return h.to_string();
    }
    if account_id == LOCAL_ACCOUNT_ID {
        return local_actor_label(st);
    }
    if account_id > 0 {
        if let Ok(client) = st.pool.client_for(&Value::Null).await {
            if let Ok(accounts) = client.accounts().await {
                for a in accounts {
                    if a.get("id").and_then(Value::as_i64) == Some(account_id) {
                        let n = a.get("name").and_then(Value::as_str).unwrap_or("").trim();
                        if !n.is_empty() {
                            return n.to_string();
                        }
                    }
                }
            }
        }
    }
    if account_id == 0 {
        "全部账号".to_string()
    } else {
        format!("账号 #{}", account_id)
    }
}

/// 右键「番号文件夹整理」/「名称匹配」共用的匹配入口。
async fn lp_folder_match(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let v = parse_body(&body)?;
    let mode_raw = json_str(&v, "mode").to_lowercase();
    let mode = if mode_raw == "code" { "code" } else { "title" };
    let name = json_str(&v, "name").trim().to_string();
    if name.is_empty() {
        return Err(bad("缺少文件名"));
    }
    let path = json_str(&v, "path").replace('\\', "/");
    let account_id = json_i64(&v, "account_id", 0);
    let account_hint = json_str(&v, "account_name");
    let source_dir = organize_source_dir(&path, &name);

    if mode == "code" {
        let Some(code) = detect_organize_code(&name) else {
            return Ok(ok(json!({
                "ok": true, "mode": "code", "code": "", "actor": "",
                "matched": false, "target": Value::Null, "candidates": [],
                "source_dir": source_dir, "reason": "没认出番号，保持原地",
            })));
        };
        let code_key = organize_folder_match_key(&code);
        let mut candidates: Vec<Value> = Vec::new();
        let mut seen: HashSet<String> = HashSet::new();
        let mut actor_names: Vec<String> = Vec::new();
        let same_label = folder_match_account_label(&st, account_id, &account_hint).await;

        if !source_dir.is_empty() {
            if let Some((tp, actor)) = organize_derive_actor_target(&source_dir, &code_key) {
                organize_push_target(
                    &mut candidates, &mut seen, account_id, &same_label, &tp, &actor, &tp,
                    "", 200, "path", &actor,
                );
                if !actor_names.iter().any(|x| x.eq_ignore_ascii_case(&actor)) {
                    actor_names.push(actor);
                }
            }
        }

        st.fileindex.ensure_known();
        for it in st.fileindex.search(&code, 200, 0) {
            let item_name = json_str(&it, "name");
            let item_path = json_str(&it, "path");
            if item_name.is_empty() || item_path.is_empty() {
                continue;
            }
            if !normalize_key(&[&item_name, &item_path]).contains(&code_key) {
                continue;
            }
            let raw_aid = json_i64(&it, "account_id", 0);
            let item_aid = if raw_aid == 0 { account_id } else { raw_aid };
            if account_id != 0 && item_aid != account_id {
                continue;
            }
            let is_dir = json_bool(&it, "is_dir", false);
            let dir_path = if is_dir {
                item_path.clone()
            } else {
                item_path.rsplit_once('/').map(|(d, _)| d.to_string()).unwrap_or_default()
            };
            if dir_path.is_empty() {
                continue;
            }
            if let Some((tp, actor)) = organize_derive_actor_target(&dir_path, &code_key) {
                let label = if item_aid == account_id {
                    same_label.clone()
                } else {
                    folder_match_account_label(&st, item_aid, "").await
                };
                organize_push_target(
                    &mut candidates, &mut seen, item_aid, &label, &tp, &actor, &tp,
                    "", 160, "index", &actor,
                );
                if !actor_names.iter().any(|x| x.eq_ignore_ascii_case(&actor)) {
                    actor_names.push(actor);
                }
            }
            let a = actor_from_path(&dir_path);
            if a.is_empty() || organize_generic_dir(&a) || detect_organize_code(&a).is_some() {
                continue;
            }
            if a.chars().count() < 2 {
                continue;
            }
            if !actor_names.iter().any(|x| x.eq_ignore_ascii_case(&a)) && actor_names.len() < 8 {
                actor_names.push(a);
            }
        }

        for actor in actor_names.iter().take(8) {
            let (items, _errors) =
                match_folders_core(&st, std::slice::from_ref(actor), account_id, 20, false, "", None)
                    .await;
            for it in items {
                let aid = json_i64(&it, "account_id", 0);
                if account_id != 0 && aid != account_id {
                    continue;
                }
                let p = json_str(&it, "path").to_string();
                let nm = json_str(&it, "name").to_string();
                let base = p.rsplit('/').next().unwrap_or("");
                if !actor_name_hit(&nm, actor) && !actor_name_hit(base, actor) {
                    continue;
                }
                let label = json_str(&it, "account_name");
                let parent_id = json_str(&it, "parent_id");
                let sc = json_i64(&it, "score", 0);
                let exact_bonus = if norm_actor_name(&nm).eq_ignore_ascii_case(&norm_actor_name(actor)) {
                    30
                } else {
                    0
                };
                organize_push_target(
                    &mut candidates, &mut seen, aid, &label, &p, &nm, &parent_id, actor,
                    100 + sc / 10 + exact_bonus, "actor", actor,
                );
            }
        }

        candidates.sort_by(|a, b| {
            let sa = a.get("score").and_then(Value::as_i64).unwrap_or(0);
            let sb = b.get("score").and_then(Value::as_i64).unwrap_or(0);
            sb.cmp(&sa).then_with(|| {
                let pa = a.get("path").and_then(Value::as_str).unwrap_or("");
                let pb = b.get("path").and_then(Value::as_str).unwrap_or("");
                pa.len().cmp(&pb.len()).then_with(|| pa.cmp(pb))
            })
        });
        let target = candidates.first().cloned().unwrap_or(Value::Null);
        let matched = !target.is_null();
        let actor = if matched {
            target.get("actor").and_then(Value::as_str).unwrap_or("").to_string()
        } else {
            actor_names.first().cloned().unwrap_or_default()
        };
        if candidates.len() > 8 {
            candidates.truncate(8);
        }
        return Ok(ok(json!({
            "ok": true, "mode": "code", "code": code, "actor": actor,
            "matched": matched, "target": target, "candidates": candidates,
            "source_dir": source_dir,
            "reason": if matched { "" } else { "没匹配到演员文件夹，保持原地不动" },
        })));
    }

    let title_raw = {
        let title_field = json_str(&v, "title");
        let t = title_field.trim();
        if t.is_empty() { crate::util::stem(&name).to_string() } else { t.to_string() }
    };
    let prefixes = build_organize_title_prefixes(&title_raw);
    let explicit_prefix = json_str(&v, "prefix").trim().to_string();
    let try_list: Vec<String> = if !explicit_prefix.is_empty() {
        vec![explicit_prefix.clone()]
    } else {
        prefixes.iter().rev().cloned().collect()
    };
    let mut candidates: Vec<Value> = Vec::new();
    let mut seen: HashSet<String> = HashSet::new();
    let mut matched_prefix = String::new();
    let mut errors: Vec<String> = Vec::new();
    for pref in &try_list {
        let (items, errs) =
            match_folders_core(&st, std::slice::from_ref(pref), account_id, 40, false, "", None)
                .await;
        for e in errs {
            if !errors.contains(&e) && errors.len() < 3 {
                errors.push(e);
            }
        }
        let mut usable: Vec<Value> = items
            .into_iter()
            .filter(|it| account_id == 0 || json_i64(it, "account_id", 0) == account_id)
            .collect();
        if usable.is_empty() {
            continue;
        }
        matched_prefix = if explicit_prefix.is_empty() {
            pref.clone()
        } else {
            explicit_prefix.clone()
        };
        for it in usable.drain(..) {
            let aid = json_i64(&it, "account_id", 0);
            let label = json_str(&it, "account_name");
            let p = json_str(&it, "path");
            let nm = json_str(&it, "name");
            let parent_id = json_str(&it, "parent_id");
            let sc = json_i64(&it, "score", 0);
            let mp = json_str(&it, "matched_prefix").to_string();
            organize_push_target(
                &mut candidates, &mut seen, aid, &label, &p, &nm, &parent_id, &mp,
                100 + sc, "title", "",
            );
        }
        break;
    }
    let target = candidates.first().cloned().unwrap_or(Value::Null);
    let matched = !target.is_null();
    if candidates.len() > 8 {
        candidates.truncate(8);
    }
    Ok(ok(json!({
        "ok": true, "mode": "title", "title": title_raw,
        "code": "", "prefixes": prefixes, "matched_prefix": matched_prefix,
        "matched": matched, "target": target, "candidates": candidates,
        "source_dir": source_dir, "errors": errors,
        "reason": if matched {
            ""
        } else if prefixes.is_empty() {
            "无法从标题提取前缀，保持在本地"
        } else {
            "没匹配到文件夹，保持在本地"
        },
    })))
}

pub(crate) fn sanitize_folder_name(raw: &str) -> String {
    let cleaned: String = raw
        .trim()
        .chars()
        .map(|c| match c {
            '/' | '\\' | ':' | '*' | '?' | '"' | '<' | '>' | '|' => '_',
            c if c.is_control() => '_',
            c => c,
        })
        .collect();
    let cleaned = cleaned.trim_matches('.').trim().to_string();
    if cleaned.is_empty() {
        "未命名文件夹".to_string()
    } else {
        cleaned.chars().take(120).collect()
    }
}

/// 在已有路径后追加文件夹名；若路径最后一段已经是同名文件夹则直接复用，避免重复创建作者文件夹。
pub(crate) fn append_folder_segment(path: &str, segment: &str) -> String {
    let seg = sanitize_folder_name(segment);
    let base = path.replace('\\', "/").trim_matches('/').to_string();
    let last = base.rsplit('/').next().unwrap_or("");
    if !last.is_empty() && last.eq_ignore_ascii_case(&seg) {
        return base;
    }
    if base.is_empty() {
        seg
    } else {
        format!("{base}/{seg}")
    }
}

/// Create a folder path (recursively if needed) on local disk or a network engine and
/// return a resolved download target ready to be passed to DownloadStore::submit.
pub(crate) async fn ensure_folder_path_target(
    st: &AppState,
    account_id: i64,
    account_name: &str,
    path: &str,
) -> Result<Value, String> {
    let path = path
        .replace('\\', "/")
        .trim_matches('/')
        .to_string();
    if account_id == LOCAL_ACCOUNT_ID {
        let root = local_root_path(st)?;
        if !path.is_empty() {
            let dir = safe_join(&root, &path).ok_or_else(|| "非法的本地目录".to_string())?;
            std::fs::create_dir_all(&dir).map_err(|e| format!("新建本地文件夹失败: {e}"))?;
        }
        invalidate_m3u8_cache_for_account(st, LOCAL_ACCOUNT_ID);
        return resolve_download_target(
            st,
            &json!({
                "account_id": LOCAL_ACCOUNT_ID,
                "account_name": if account_name.is_empty() { "本地存储" } else { account_name },
                "path": path,
            }),
        )
        .await;
    }
    if account_id == NATIVE_ACCOUNT_ID {
        return Err("115 网页 Cookie 直连账号暂不支持保存，请改用本地硬盘或网盘引擎账号".into());
    }
    if account_id <= 0 {
        return Err("无效的存储账号".into());
    }
    let client = st
        .pool
        .client_for(&Value::Null)
        .await
        .map_err(|e| format!("存储引擎不可用: {e}"))?;
    client
        .resolve_dir(account_id, &path, true)
        .await
        .map_err(|e| format!("新建网盘文件夹失败: {e}"))?;
    invalidate_m3u8_cache_for_account(st, account_id);
    let mut parent_id = String::new();
    if let Ok(resolved) = client.resolve_dir(account_id, &path, false).await {
        if let Some(pid) = resolved.get("parent_id").and_then(Value::as_str) {
            parent_id = pid.to_string();
        }
    }
    resolve_download_target(
        st,
        &json!({
            "account_id": account_id,
            "account_name": account_name,
            "parent_id": parent_id,
            "path": path,
        }),
    )
    .await
}

/// Base volume/directory for auto-created subscription folders.
/// Uses the saved fixed match volume when scope is volume, otherwise the current
/// M3U8 download target / local storage root.
pub(crate) async fn subscription_base_target(
    st: &AppState,
) -> Result<(i64, String, String), String> {
    let scope = current_match_scope(st);
    let scope_mode = scope.get("mode").and_then(Value::as_str).unwrap_or("");
    if scope_mode == "volume" || scope_mode == "pool" {
        let first_volume = if scope_mode == "pool" {
            scope
                .get("pools")
                .and_then(Value::as_array)
                .and_then(|arr| arr.first())
                .map(|p| {
                    json!({
                        "account_id": p.get("account_id").cloned().unwrap_or(Value::Null),
                        "account_name": p.get("account_name").cloned().unwrap_or(Value::Null),
                        "path": "",
                    })
                })
        } else {
            scope
                .get("volumes")
                .and_then(Value::as_array)
                .and_then(|arr| arr.first())
                .cloned()
                .or_else(|| scope.get("volume").cloned())
        };
        if let Some(vol) = first_volume.as_ref() {
            let aid = vol.get("account_id").and_then(Value::as_i64).unwrap_or(0);
            if aid == LOCAL_ACCOUNT_ID || aid > 0 {
                let path = vol
                    .get("path")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .trim_matches('/')
                    .to_string();
                let mut name = vol
                    .get("account_name")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .trim()
                    .to_string();
                if name.is_empty() {
                    name = if aid == LOCAL_ACCOUNT_ID {
                        local_account_config(st)
                            .and_then(|c| c.get("name").and_then(Value::as_str).map(str::to_string))
                            .unwrap_or_else(|| "本地硬盘".to_string())
                    } else {
                        format!("账号 #{aid}")
                    };
                }
                return Ok((aid, path, name));
            }
        }
    }
    let target = current_download_target(st);
    let aid = target
        .get("account_id")
        .and_then(Value::as_i64)
        .unwrap_or(LOCAL_ACCOUNT_ID);
    let account_name = target
        .get("account_name")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_string();
    if aid == LOCAL_ACCOUNT_ID {
        let mut path = target
            .get("path")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim_matches('/')
            .to_string();
        if path.is_empty() {
            if let (Some(resolved), Ok(root)) = (
                target.get("resolved_dir").and_then(Value::as_str),
                local_root_path(st),
            ) {
                if let Ok(rel) = FsPath::new(resolved).strip_prefix(&root) {
                    path = rel
                        .to_string_lossy()
                        .replace('\\', "/")
                        .trim_matches('/')
                        .to_string();
                }
            }
        }
        let name = if account_name.is_empty() {
            local_account_config(st)
                .and_then(|c| c.get("name").and_then(Value::as_str).map(str::to_string))
                .unwrap_or_else(|| "本地硬盘".to_string())
        } else {
            account_name
        };
        return Ok((LOCAL_ACCOUNT_ID, path, name));
    }
    if aid > 0 {
        let path = target
            .get("path")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim_matches('/')
            .to_string();
        let name = if account_name.is_empty() {
            format!("账号 #{aid}")
        } else {
            account_name
        };
        return Ok((aid, path, name));
    }
    let _root = local_root_path(st)?;
    let name = local_account_config(st)
        .and_then(|c| c.get("name").and_then(Value::as_str).map(str::to_string))
        .unwrap_or_else(|| "本地硬盘".to_string());
    Ok((LOCAL_ACCOUNT_ID, String::new(), name))
}

/// Auto-create the subscription folder under the active match volume / download target.
pub(crate) async fn create_subscription_folder_target(
    st: &AppState,
    folder_name: &str,
) -> Result<Value, String> {
    let (aid, base_path, account_name) = subscription_base_target(st).await?;
    let folder = sanitize_folder_name(folder_name);
    let rel = if base_path.is_empty() {
        folder
    } else {
        format!("{}/{}", base_path, folder)
    };
    ensure_folder_path_target(st, aid, &account_name, &rel).await
}


/// 在默认订阅下载文件夹下创建一级文件夹（可选）与作者文件夹，返回可提交下载任务的目录目标。
/// 一级文件夹 / 作者文件夹优先于自动匹配文件夹；完整订阅与续接订阅勾选对应选项时均会调用。
pub(crate) async fn ensure_subscription_style_folder(
    st: &AppState,
    style_name: &str,
    author_name: Option<&str>,
) -> Result<Value, String> {
    ensure_subscription_style_folder_at(st, None, style_name, author_name).await
}

/// 同 ensure_subscription_style_folder，但允许指定“订阅文件夹”（base）作为根；
/// base 为空时回退到默认订阅下载文件夹。
pub(crate) async fn ensure_subscription_style_folder_at(
    st: &AppState,
    base_target: Option<&Value>,
    style_name: &str,
    author_name: Option<&str>,
) -> Result<Value, String> {
    let base = match base_target {
        Some(t) if t.is_object() => t.clone(),
        _ => st.subscriptions.default_target(),
    };
    if !base.is_object() {
        return Err("请先设置订阅文件夹（默认订阅下载文件夹），设置后才能创建一级文件夹或作者文件夹".into());
    }
    let acc_id = base
        .get("account_id")
        .and_then(|x| {
            x.as_i64()
                .or_else(|| x.as_str().and_then(|s| s.trim().parse::<i64>().ok()))
        })
        .unwrap_or(0);
    if acc_id == 0 || acc_id == -1 {
        return Err("订阅文件夹账号无效，无法创建一级文件夹或作者文件夹".into());
    }
    let acc_name = base
        .get("account_name")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_string();
    let mut path = base
        .get("path")
        .and_then(Value::as_str)
        .unwrap_or("")
        .replace('\\', "/")
        .trim_matches('/')
        .to_string();
    let style = style_name.trim();
    if !style.is_empty() {
        path = append_folder_segment(&path, style);
    }
    if let Some(author) = author_name.map(str::trim).filter(|x| !x.is_empty()) {
        path = append_folder_segment(&path, author);
    }
    ensure_folder_path_target(st, acc_id, &acc_name, &path).await
}

fn subscription_settings_payload(st: &AppState) -> Value {
    let target = st.subscriptions.default_target();
    let retention = st.subscriptions.record_retention();
    let no_video = st.subscriptions.no_video_cleanup();
    let check_interval_secs = st.subscriptions.check_interval_secs();
    let (check_interval_value, check_interval_unit) =
        crate::subscriptions::check_interval_parts(check_interval_secs);
    let check_gap_secs = st.subscriptions.check_gap_secs();
    let (check_gap_value, check_gap_unit) =
        crate::subscriptions::check_gap_parts(check_gap_secs);
    let concurrency = st.downloader.concurrency();
    json!({
        "ok": true,
        "configured": target.is_object(),
        "default_target": target,
        "record_retention": retention.to_value(),
        "record_mode": retention.mode,
        "record_limit": retention.limit,
        "no_video_cleanup": no_video.to_value(),
        "no_video_auto_delete": no_video.auto_delete,
        "no_video_delete_value": no_video.value,
        "no_video_delete_unit": no_video.unit,
        "max_retries": st.subscriptions.max_retries(),
        "check_interval_secs": check_interval_secs,
        "check_interval_value": check_interval_value,
        "check_interval_unit": check_interval_unit,
        "check_interval": {
            "seconds": check_interval_secs,
            "value": check_interval_value,
            "unit": check_interval_unit,
        },
        "check_gap_secs": check_gap_secs,
        "check_gap_value": check_gap_value,
        "check_gap_unit": check_gap_unit,
        "check_gap": {
            "seconds": check_gap_secs,
            "value": check_gap_value,
            "unit": check_gap_unit,
        },
        "concurrency": concurrency,
        "resolution": st.subscriptions.resolution(),
        "resolution_label": crate::subscriptions::subscription_resolution_label(&st.subscriptions.resolution()),
        "record_sort": st.subscriptions.record_sort(),
        "style_history": st.subscriptions.style_history(),
        "folder_targets": st.subscriptions.folder_targets(),
    })
}

async fn subscription_settings_get(State(st): State<Arc<AppState>>) -> Response {
    ok(subscription_settings_payload(&st))
}

async fn subscription_settings_post(
    State(st): State<Arc<AppState>>,
    body: Bytes,
) -> ApiResult {
    let v = parse_body(&body)?;
    let mut changed = false;
    if let Some(raw) = v.get("target") {
        st.subscriptions
            .set_default_target(&st, raw)
            .await
            .map_err(bad)?;
        changed = true;
    }
    if let Some(retention) =
        crate::record_retention::parse_retention_update(&v).map_err(bad)?
    {
        st.subscriptions.set_record_retention(retention);
        changed = true;
    }
    if let Some(cfg) =
        crate::subscriptions::parse_no_video_cleanup_update(&v).map_err(bad)?
    {
        st.subscriptions.set_no_video_cleanup(cfg);
        changed = true;
    }
    if let Some(raw) = v.get("max_retries") {
        let n = raw
            .as_i64()
            .or_else(|| raw.as_str().and_then(|s| s.trim().parse::<i64>().ok()))
            .unwrap_or(-1);
        if !(0..=10).contains(&n) {
            return Err(bad("订阅下载重试次数需在 0 ~ 10 之间"));
        }
        st.subscriptions.set_max_retries(n as usize);
        changed = true;
    }
    if let Some(secs) =
        crate::subscriptions::parse_check_interval_update(&v).map_err(bad)?
    {
        st.subscriptions
            .set_check_interval_secs(secs)
            .map_err(bad)?;
        changed = true;
    }
    if let Some(secs) =
        crate::subscriptions::parse_check_gap_update(&v).map_err(bad)?
    {
        st.subscriptions
            .set_check_gap_secs(secs)
            .map_err(bad)?;
        changed = true;
    }
    if let Some(raw) = v.get("concurrency") {
        let n = raw
            .as_i64()
            .or_else(|| raw.as_str().and_then(|s| s.trim().parse::<i64>().ok()))
            .unwrap_or(0);
        if !(1..=8).contains(&n) {
            return Err(bad("同时下载任务数需在 1 ~ 8 之间"));
        }
        let limit = n as usize;
        st.state.set_setting("downloader_concurrency", json!(limit));
        st.downloader.set_concurrency(limit);
        changed = true;
    }
    if v.get("resolution").is_some() {
        let raw = v.get("resolution").and_then(Value::as_str).unwrap_or("");
        st.subscriptions.set_resolution(raw).map_err(bad)?;
        changed = true;
    }
    if v.get("record_sort").is_some() {
        let raw = v.get("record_sort").and_then(Value::as_str).unwrap_or("");
        st.subscriptions.set_record_sort(raw).map_err(bad)?;
        changed = true;
    }
    if !changed {
        return Err(bad("没有可保存的订阅设置"));
    }
    Ok(ok(subscription_settings_payload(&st)))
}

async fn subscription_folders_get(State(st): State<Arc<AppState>>) -> Response {
    ok(json!({
        "ok": true,
        "items": st.subscriptions.folder_targets(),
        "default_target": st.subscriptions.default_target(),
        "configured": st.subscriptions.is_default_configured(),
    }))
}

async fn subscription_folders_post(
    State(st): State<Arc<AppState>>,
    body: Bytes,
) -> ApiResult {
    let v = parse_body(&body)?;
    let action = v
        .get("action")
        .and_then(Value::as_str)
        .unwrap_or("add")
        .trim()
        .to_ascii_lowercase();
    match action.as_str() {
        "add" => {
            let raw = v.get("target").cloned().unwrap_or(Value::Null);
            if !raw.is_object() {
                return Err(bad("请选择要添加的订阅文件夹"));
            }
            let normalized = crate::subscriptions::normalize_target_spec(
                &st,
                &raw,
                "订阅文件夹",
                bool_from(raw.get("create_folder"), false),
            )
            .await
            .map_err(bad)?;
            let items = st.subscriptions.add_folder_target(normalized.clone());
            Ok(ok(json!({"ok": true, "items": items, "target": normalized})))
        }
        "remove" | "delete" => {
            let raw = v.get("target").cloned().unwrap_or(Value::Null);
            let items = st.subscriptions.remove_folder_target(&raw).map_err(bad)?;
            let cleared = st.subscriptions.clear_base_target(&raw);
            Ok(ok(json!({"ok": true, "items": items, "subscriptions_reset": cleared})))
        }
        "default" | "set_default" => {
            let raw = v.get("target").cloned().unwrap_or(Value::Null);
            if !raw.is_object() {
                return Err(bad("请选择要设为默认的订阅文件夹"));
            }
            let normalized = crate::subscriptions::normalize_target_spec(
                &st,
                &raw,
                "订阅文件夹",
                bool_from(raw.get("create_folder"), false),
            )
            .await
            .map_err(bad)?;
            st.subscriptions.set_folder_target_default(normalized);
            Ok(ok(json!({
                "ok": true,
                "items": st.subscriptions.folder_targets(),
                "default_target": st.subscriptions.default_target(),
                "configured": st.subscriptions.is_default_configured(),
            })))
        }
        _ => Err(bad("无效的订阅文件夹操作")),
    }
}

async fn subscription_styles_get(State(st): State<Arc<AppState>>) -> Response {
    ok(json!({"ok": true, "items": st.subscriptions.style_history()}))
}

async fn subscription_styles_post(
    State(st): State<Arc<AppState>>,
    body: Bytes,
) -> ApiResult {
    let v = parse_body(&body)?;
    let action = v
        .get("action")
        .and_then(Value::as_str)
        .unwrap_or("add")
        .trim()
        .to_ascii_lowercase();
    let raw_name = v.get("name").and_then(Value::as_str).unwrap_or("").trim();
    match action.as_str() {
        "add" => {
            let name = crate::subscriptions::normalize_style_name(raw_name).map_err(bad)?;
            let (items, added) = st.subscriptions.add_style(&name).map_err(bad)?;
            let folder = ensure_subscription_style_folder(&st, &name, None).await;
            let mut out = json!({
                "ok": true,
                "items": items,
                "added": added,
                "name": name,
            });
            if let Some(o) = out.as_object_mut() {
                match folder {
                    Ok(_) => {
                        o.insert("folder_created".into(), json!(true));
                    }
                    Err(e) => {
                        o.insert("folder_created".into(), json!(false));
                        o.insert("folder_error".into(), json!(e));
                    }
                }
            }
            Ok(ok(out))
        }
        "rename" | "update" => {
            let new_raw = v
                .get("new_name")
                .or_else(|| v.get("to"))
                .and_then(Value::as_str)
                .unwrap_or("");
            let new_name = crate::subscriptions::normalize_style_name(new_raw).map_err(bad)?;
            let items = st
                .subscriptions
                .rename_style(raw_name, &new_name)
                .map_err(bad)?;
            let folder = ensure_subscription_style_folder(&st, &new_name, None).await;
            let mut out = json!({
                "ok": true,
                "items": items,
                "name": new_name,
            });
            if let Some(o) = out.as_object_mut() {
                match folder {
                    Ok(_) => {
                        o.insert("folder_created".into(), json!(true));
                    }
                    Err(e) => {
                        o.insert("folder_created".into(), json!(false));
                        o.insert("folder_error".into(), json!(e));
                    }
                }
            }
            Ok(ok(out))
        }
        "delete" | "remove" => {
            let items = st.subscriptions.remove_style(raw_name).map_err(bad)?;
            Ok(ok(json!({"ok": true, "items": items, "deleted": true, "name": raw_name})))
        }
        _ => Err(bad("无效的一级文件夹操作")),
    }
}

fn downloader_task_brief(task: &Value) -> Value {
    json!({
        "id": task.get("id").cloned().unwrap_or(Value::Null),
        "status": task.get("status").cloned().unwrap_or(Value::Null),
        "progress": task.get("progress").cloned().unwrap_or(json!(0)),
        "speed": task.get("speed").cloned().unwrap_or(json!(0)),
        "size": task.get("size").cloned().unwrap_or(json!(0)),
        "error": task.get("error").cloned().unwrap_or(json!("")),
        "retries": task.get("retries").cloned().unwrap_or(json!(0)),
    })
}

fn downloader_task_record(task: &Value) -> Value {
    let mut out = downloader_task_brief(task);
    if let Some(o) = out.as_object_mut() {
        for key in [
            "file_name",
            "title",
            "file_url",
            "uploaded",
            "remote_path",
            "save_dir",
            "target_kind",
            "target_account_id",
            "target_account_name",
            "target_path",
            "author_name",
            "folder_key",
            "folder_name",
            "max_retries",
        ] {
            o.insert(key.to_string(), task.get(key).cloned().unwrap_or(Value::Null));
        }
    }
    out
}

async fn subscription_records(State(st): State<Arc<AppState>>) -> Response {
    st.subscriptions.purge_expired_skipped();
    let retention = st.subscriptions.record_retention();
    let no_video = st.subscriptions.no_video_cleanup();
    let items: Vec<Value> = st
        .subscriptions
        .list()
        .into_iter()
        .map(|sub| {
            let mut v = sub.to_records_json();
            if let Some(records) = v.get_mut("records").and_then(Value::as_array_mut) {
                for rec in records.iter_mut() {
                    let tid = rec
                        .get("task_id")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_string();
                    let mut resolved: Option<Value> = if tid.is_empty() {
                        None
                    } else {
                        st.downloader.get(&tid)
                    };
                    if resolved.is_none() {
                        if let Some(snap) = rec.get("task_snapshot").filter(|x| x.is_object()) {
                            let mut task = snap.clone();
                            let has_output = task
                                .get("output_path")
                                .and_then(Value::as_str)
                                .map(|x| !x.is_empty())
                                .unwrap_or(false);
                            let uploaded = task
                                .get("remote_path")
                                .and_then(Value::as_str)
                                .map(|x| !x.is_empty())
                                .unwrap_or(false);
                            if has_output && !uploaded {
                                let post_id = rec
                                    .get("id")
                                    .and_then(Value::as_str)
                                    .unwrap_or("");
                                task["file_url"] = json!(format!(
                                    "/api/subscriptions/{}/records/{}/file",
                                    sub.id, post_id
                                ));
                            }
                            resolved = Some(task);
                        }
                    }
                    if let Some(task) = resolved {
                        rec["task"] = downloader_task_record(&task);
                    }
                }
            }
            if !sub.current_task_id.is_empty() {
                if let Some(task) = st.downloader.get(&sub.current_task_id) {
                    v["current_task"] = downloader_task_brief(&task);
                }
            }
            v
        })
        .collect();
    ok(json!({
        "ok": true,
        "items": items,
        "record_retention": retention.to_value(),
        "record_mode": retention.mode,
        "record_limit": retention.limit,
        "no_video_cleanup": no_video.to_value(),
        "no_video_auto_delete": no_video.auto_delete,
        "no_video_delete_value": no_video.value,
        "no_video_delete_unit": no_video.unit,
        "max_retries": st.subscriptions.max_retries(),
        "record_sort": st.subscriptions.record_sort(),
    }))
}

async fn subscription_record_file(
    State(st): State<Arc<AppState>>,
    Path((id, post_id)): Path<(String, String)>,
    Query(q): Query<HashMap<String, String>>,
    headers: HeaderMap,
) -> Response {
    let Some(sub) = st.subscriptions.get(&id) else {
        return ApiError::new(StatusCode::NOT_FOUND, "订阅不存在").into_response();
    };
    let Some(post) = sub
        .history
        .iter()
        .find(|x| x.id == post_id)
        .or_else(|| sub.current.as_ref().filter(|x| x.id == post_id))
        .or_else(|| sub.pending.iter().find(|x| x.id == post_id))
    else {
        return ApiError::new(StatusCode::NOT_FOUND, "订阅记录不存在").into_response();
    };
    if !post.status.eq_ignore_ascii_case("completed") {
        return ApiError::new(StatusCode::CONFLICT, "任务尚未完成").into_response();
    }
    let snap = &post.task_snapshot;
    let uploaded = snap
        .get("remote_path")
        .and_then(Value::as_str)
        .map(|x| !x.is_empty())
        .unwrap_or(false);
    let output = snap
        .get("output_path")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim();
    if uploaded || output.is_empty() {
        return ApiError::new(StatusCode::NOT_FOUND, "订阅记录没有可播放的本地文件").into_response();
    }
    let name = snap
        .get("file_name")
        .and_then(Value::as_str)
        .unwrap_or("video.mp4")
        .to_string();
    let inline = q
        .get("inline")
        .map(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes" | "on"))
        .unwrap_or(false);
    serve_local_download(&PathBuf::from(output), &name, &headers, inline).await
}

async fn subscription_records_delete(
    State(st): State<Arc<AppState>>,
    Path(id): Path<String>,
    body: Bytes,
) -> ApiResult {
    let v = parse_body(&body)?;
    let mut ids: Vec<String> = Vec::new();
    if let Some(arr) = v.get("ids").and_then(Value::as_array) {
        for x in arr {
            let raw = if let Some(s) = x.as_str() {
                s.trim().to_string()
            } else if let Some(n) = x.as_i64() {
                n.to_string()
            } else {
                String::new()
            };
            if !raw.is_empty() && !ids.contains(&raw) {
                ids.push(raw);
            }
        }
    } else if let Some(s) = v.get("post_id").and_then(Value::as_str) {
        let raw = s.trim().to_string();
        if !raw.is_empty() {
            ids.push(raw);
        }
    }
    if ids.is_empty() {
        return Err(bad("请选择要删除的订阅记录"));
    }
    let (sub, cancel_tasks, removed) = st
        .subscriptions
        .delete_records(&id, &ids)
        .map_err(bad)?;
    for task_id in cancel_tasks {
        st.downloader.cancel(&task_id);
    }
    Ok(ok(json!({
        "ok": true,
        "id": id,
        "deleted": removed,
        "item": sub.to_public_json(),
    })))
}

async fn subscription_record_retry(
    State(st): State<Arc<AppState>>,
    Path((id, post_id)): Path<(String, String)>,
) -> ApiResult {
    if !st.subscriptions.is_default_configured() {
        return Err(bad("请先设置默认订阅下载文件夹，设置后才能重试订阅下载"));
    }
    let sub = st
        .subscriptions
        .retry_record(&id, &post_id)
        .map_err(bad)?;
    Ok(ok(json!({"ok": true, "item": sub.to_public_json()})))
}

async fn subscriptions_list(State(st): State<Arc<AppState>>) -> Response {
    st.subscriptions.purge_expired_skipped();
    let items = st.subscriptions.list();
    let out: Vec<Value> = items
        .into_iter()
        .map(|sub| {
            let mut v = sub.to_public_json();
            if !sub.current_task_id.is_empty() {
                if let Some(task) = st.downloader.get(&sub.current_task_id) {
                    v["task"] = downloader_task_brief(&task);
                }
            }
            let crawler_entry = st.crawlers.get(&sub.crawler_id).or_else(|| {
                if sub.crawler_id.trim().is_empty() {
                    if sub.source.eq_ignore_ascii_case("search") && !sub.keyword.trim().is_empty() {
                        st.crawlers
                            .resolve_keyword("", &sub.keyword, None)
                            .ok()
                            .map(|(e, _)| e)
                    } else {
                        st.crawlers
                            .resolve_url(&sub.author_url)
                            .ok()
                            .map(|(e, _)| e)
                    }
                } else {
                    None
                }
            });
            if let Some(entry) = crawler_entry {
                v["crawler_name"] = json!(entry.manifest.name);
                if let Some(mode) = entry
                    .manifest
                    .modes
                    .iter()
                    .find(|m| m.value.eq_ignore_ascii_case(&sub.mode))
                {
                    if !mode.label.trim().is_empty() {
                        v["mode_label"] = json!(mode.label);
                    }
                }
            }
            v
        })
        .collect();
    ok(json!({"ok": true, "items": out}))
}

async fn subscriptions_preview(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let v = parse_body(&body)?;
    let raw = v.get("url").and_then(Value::as_str).unwrap_or("").trim();
    let keyword = v.get("keyword").and_then(Value::as_str).unwrap_or("").trim();
    let source = v
        .get("source")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    let is_search = source == "search" || source == "keyword" || (raw.is_empty() && !keyword.is_empty());
    let crawler_id = v.get("crawler_id").and_then(Value::as_str).unwrap_or("");
    let mut preview = if is_search {
        if keyword.is_empty() {
            return Err(bad("请填写搜索关键词"));
        }
        st.subscriptions
            .preview_search(&st, keyword, crawler_id, raw)
            .await
            .map_err(bad)?
    } else {
        if raw.is_empty() {
            return Err(bad("请填写作者主页链接"));
        }
        st.subscriptions
            .preview_author(&st, raw, crawler_id)
            .await
            .map_err(bad)?
    };
    let groups: Vec<Vec<String>> = preview
        .get("match_groups")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(|g| {
                    g.as_array().map(|xs| {
                        xs.iter()
                            .filter_map(|x| x.as_str().map(|s| s.to_string()))
                            .collect::<Vec<_>>()
                    })
                })
                .filter(|g| !g.is_empty())
                .collect()
        })
        .unwrap_or_default();
    let mut candidates: Vec<Value> = Vec::new();
    let mut match_errors: Vec<String> = Vec::new();
    for prefixes in groups {
        let (items, errs) = match_folders_core(&st, &prefixes, 0, 12, false, "", None).await;
        match_errors.extend(errs);
        if !items.is_empty() {
            candidates = items;
            break;
        }
    }
    if let Some(o) = preview.as_object_mut() {
        o.insert("match_candidates".into(), json!(candidates));
        o.insert("match_errors".into(), json!(match_errors));
        o.insert("default_target".into(), st.subscriptions.default_target());
        o.insert("default_configured".into(), json!(st.subscriptions.is_default_configured()));
    }
    Ok(ok(json!({"ok": true, "preview": preview})))
}

async fn subscriptions_create(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let v = parse_body(&body)?;
    let sub = st.subscriptions.create(&st, &v).await.map_err(bad)?;
    let mut out = sub.to_public_json();
    if !sub.current_task_id.is_empty() {
        if let Some(task) = st.downloader.get(&sub.current_task_id) {
            out["task"] = json!({
                "id": task.get("id").cloned().unwrap_or(Value::Null),
                "status": task.get("status").cloned().unwrap_or(Value::Null),
                "progress": task.get("progress").cloned().unwrap_or(json!(0)),
                "error": task.get("error").cloned().unwrap_or(json!("")),
            });
        }
    }
    Ok(ok(json!({"ok": true, "item": out})))
}

async fn subscription_delete(State(st): State<Arc<AppState>>, Path(id): Path<String>) -> Response {
    match st.subscriptions.remove(&id) {
        Some(sub) => {
            if !sub.current_task_id.is_empty() {
                st.downloader.cancel(&sub.current_task_id);
            }
            ok(json!({"ok": true, "deleted": true, "id": id}))
        }
        None => ApiError::new(StatusCode::NOT_FOUND, "订阅不存在").into_response(),
    }
}

async fn subscriptions_batch_delete(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let v = parse_body(&body)?;
    let ids: Vec<String> = v
        .get("ids")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(|x| x.as_str().map(|s| s.trim().to_string()))
                .filter(|s| !s.is_empty())
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    if ids.is_empty() {
        return Err(bad("请先勾选要删除的订阅"));
    }
    let removed = st.subscriptions.remove_many(&ids);
    let mut deleted_ids: Vec<String> = Vec::new();
    for sub in &removed {
        if !sub.current_task_id.is_empty() {
            st.downloader.cancel(&sub.current_task_id);
        }
        deleted_ids.push(sub.id.clone());
    }
    let missing: Vec<String> = ids
        .iter()
        .filter(|id| !deleted_ids.iter().any(|d| d == *id))
        .cloned()
        .collect();
    Ok(ok(json!({
        "ok": true,
        "deleted": deleted_ids,
        "count": deleted_ids.len(),
        "missing": missing,
    })))
}

async fn subscription_toggle(State(st): State<Arc<AppState>>, Path(id): Path<String>) -> Response {
    let Some(existing) = st.subscriptions.get(&id) else {
        return ApiError::new(StatusCode::NOT_FOUND, "订阅不存在").into_response();
    };
    if existing.enabled {
        let task_id = existing.current_task_id.clone();
        match st.subscriptions.stop(&id) {
            Some(sub) => {
                if !task_id.is_empty() {
                    st.downloader.cancel(&task_id);
                }
                ok(json!({"ok": true, "item": sub.to_public_json()}))
            }
            None => ApiError::new(StatusCode::NOT_FOUND, "订阅不存在").into_response(),
        }
    } else {
        if !st.subscriptions.is_default_configured() {
            return ApiError::new(
                StatusCode::BAD_REQUEST,
                "请先设置默认订阅下载文件夹，设置后才能启用订阅下载",
            )
            .into_response();
        }
        match st.subscriptions.start(&id) {
            Some(sub) => ok(json!({"ok": true, "item": sub.to_public_json()})),
            None => ApiError::new(StatusCode::NOT_FOUND, "订阅不存在").into_response(),
        }
    }
}

async fn subscription_start(State(st): State<Arc<AppState>>, Path(id): Path<String>) -> Response {
    if !st.subscriptions.is_default_configured() {
        return ApiError::new(
            StatusCode::BAD_REQUEST,
            "请先设置默认订阅下载文件夹，设置后才能启用订阅下载",
        )
        .into_response();
    }
    match st.subscriptions.start(&id) {
        Some(sub) => ok(json!({"ok": true, "item": sub.to_public_json()})),
        None => ApiError::new(StatusCode::NOT_FOUND, "订阅不存在").into_response(),
    }
}

async fn subscription_stop(State(st): State<Arc<AppState>>, Path(id): Path<String>) -> Response {
    let Some(before) = st.subscriptions.get(&id) else {
        return ApiError::new(StatusCode::NOT_FOUND, "订阅不存在").into_response();
    };
    let task_id = before.current_task_id.clone();
    match st.subscriptions.stop(&id) {
        Some(sub) => {
            if !task_id.is_empty() {
                st.downloader.cancel(&task_id);
            }
            ok(json!({"ok": true, "item": sub.to_public_json()}))
        }
        None => ApiError::new(StatusCode::NOT_FOUND, "订阅不存在").into_response(),
    }
}

async fn subscription_check(State(st): State<Arc<AppState>>, Path(id): Path<String>) -> Response {
    match st.subscriptions.trigger_check(&id) {
        Some(sub) => ok(json!({"ok": true, "item": sub.to_public_json()})),
        None => ApiError::new(StatusCode::NOT_FOUND, "订阅不存在").into_response(),
    }
}

async fn subscription_update(State(st): State<Arc<AppState>>, Path(id): Path<String>, body: Bytes) -> ApiResult {
    let v = parse_body(&body)?;
    let updated = st.subscriptions.update_config(&st, &id, &v).await.map_err(bad)?;
    Ok(ok(json!({"ok": true, "item": updated.to_public_json()})))
}

async fn downloader_create(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let payload = parse_body(&body)?;
    let target = match payload.get("target") {
        Some(t) if t.is_object() => resolve_download_target(&st, t).await.map_err(bad)?,
        _ => current_download_target(&st),
    };
    let id = st.downloader.submit(&payload, &target).map_err(bad)?;
    let task = st.downloader.get(&id).unwrap_or(json!({"id": id}));
    Ok(ok_status(
        StatusCode::ACCEPTED,
        json!({"ok": true, "id": id, "state": "queued", "task": task}),
    ))
}

async fn validate_match_scope_directories(st: &AppState, scope: &Value) -> Result<(), String> {
    let mode = scope.get("mode").and_then(Value::as_str).unwrap_or("global");
    if mode == "volume" {
        let volumes = scope
            .get("volumes")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        if volumes.is_empty() {
            return Err("请先添加至少一个固定搜索目录（存储账号与目录）".to_string());
        }
        let mut root_cache: Option<PathBuf> = None;
        let mut account_ids_cache: Option<Vec<i64>> = None;
        for vol in &volumes {
            let aid = vol.get("account_id").and_then(Value::as_i64).unwrap_or(0);
            let path = vol.get("path").and_then(Value::as_str).unwrap_or("");
            if aid == LOCAL_ACCOUNT_ID {
                let root = match &root_cache {
                    Some(r) => r.clone(),
                    None => {
                        let r = local_root_path(st)?;
                        root_cache = Some(r.clone());
                        r
                    }
                };
                if !path.is_empty() {
                    let joined = safe_join(&root, path)
                        .ok_or_else(|| format!("非法的本地固定目录: {path}"))?;
                    let real = std::fs::canonicalize(&joined)
                        .map_err(|e| format!("固定目录不可访问（{path}）: {e}"))?;
                    if !real.starts_with(&root) || !real.is_dir() {
                        return Err(format!("固定目录不在本地存储根目录内: {path}"));
                    }
                }
            } else if aid > 0 {
                let ids = match &account_ids_cache {
                    Some(ids) => ids.clone(),
                    None => {
                        let mut ids: Vec<i64> = Vec::new();
                        if let Ok(client) = st.pool.client_for(&Value::Null).await {
                            if let Ok(accounts) = client.accounts().await {
                                ids = accounts
                                    .iter()
                                    .filter_map(|a| a.get("id").and_then(Value::as_i64))
                                    .collect();
                            }
                        }
                        account_ids_cache = Some(ids.clone());
                        ids
                    }
                };
                if !ids.is_empty() && !ids.contains(&aid) {
                    return Err(format!("所选目录的存储账号不存在或已移除（账号 #{aid}）"));
                }
            } else {
                return Err("所选目录无效（仅支持本地硬盘或网盘引擎存储账号）".to_string());
            }
        }
    } else if mode == "pool" {
        let pools = scope
            .get("pools")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        if pools.is_empty() {
            return Err("请先选择至少一个存储池（本地硬盘或网盘账号）".to_string());
        }
    }
    Ok(())
}

async fn cloud_push_settings_get(State(st): State<Arc<AppState>>) -> Response {
    ok(json!({
        "ok": true,
        "match_scope": current_cloud_push_scope(&st),
        "legacy_roots": st.state.get_setting("ark_actor_roots", Value::Null),
    }))
}

async fn cloud_push_settings_post(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let v = parse_body(&body)?;
    let raw = v.get("match_scope").cloned().unwrap_or(Value::Null);
    let scope = if raw.is_null() {
        json!({"mode": "global", "volume": Value::Null, "volumes": [], "pools": [], "updated_at": now_secs()})
    } else if raw.is_object() {
        let scope = normalize_match_scope(&raw).map_err(bad)?;
        validate_match_scope_directories(&st, &scope).await.map_err(bad)?;
        scope
    } else {
        return Err(bad("match_scope 格式无效"));
    };
    st.state.set_setting(CLOUD_PUSH_SCOPE_SETTING, scope);
    // 搜索范围变化后，旧的演员路径缓存、目录缓存与桶缓存可能属于范围外，统一清理。
    st.dir_cache.clear();
    st.actor_paths.clear_all();
    st.bucket_cache.clear_all();
    st.match_cache.clear_owner(OWNER_CLOUD);
    Ok(ok(json!({
        "ok": true,
        "saved": true,
        "cache_cleared": true,
        "match_scope": current_cloud_push_scope(&st),
    })))
}

async fn downloader_settings_get(State(st): State<Arc<AppState>>) -> Response {
    let target = current_download_target(&st);
    ok(json!({
        "ok": true,
        "save_dir": download_target_display(&target),
        "target": target,
        "default_dir": st.cfg.download_dir_resolved(),
        "concurrency": st.downloader.concurrency(),
        "max_retries": st.downloader.max_retries(),
        "match_scope": current_match_scope(&st),
        "record_retention": st.downloader.record_retention().to_value(),
        "ffmpeg": crate::ffmpeg::which(&st.cfg.state_dir).is_some(),
    }))
}

async fn downloader_settings_post(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let v = parse_body(&body)?;
    let mut saved_concurrency: Option<usize> = None;
    let mut saved_scope = false;
    let mut saved_retries: Option<usize> = None;
    let mut saved_retention = false;
    if let Some(raw) = v.get("match_scope") {
        let scope = if raw.is_null() {
            json!({"mode": "global", "volume": Value::Null, "volumes": [], "updated_at": now_secs()})
        } else if raw.is_object() {
            let scope = normalize_match_scope(raw).map_err(bad)?;
            if scope.get("mode").and_then(Value::as_str) == Some("volume") {
                let volumes = scope
                    .get("volumes")
                    .and_then(Value::as_array)
                    .cloned()
                    .unwrap_or_default();
                if volumes.is_empty() {
                    return Err(bad("请先添加至少一个固定搜索目录（存储账号与目录）"));
                }
                let mut root_cache: Option<PathBuf> = None;
                let mut account_ids_cache: Option<Vec<i64>> = None;
                for vol in &volumes {
                    let aid = vol.get("account_id").and_then(Value::as_i64).unwrap_or(0);
                    let path = vol.get("path").and_then(Value::as_str).unwrap_or("");
                    if aid == LOCAL_ACCOUNT_ID {
                        let root = match &root_cache {
                            Some(r) => r.clone(),
                            None => {
                                let r = local_root_path(&st).map_err(bad)?;
                                root_cache = Some(r.clone());
                                r
                            }
                        };
                        if !path.is_empty() {
                            let joined = safe_join(&root, path)
                                .ok_or_else(|| bad(format!("非法的本地固定目录: {path}")))?;
                            let real = std::fs::canonicalize(&joined)
                                .map_err(|e| bad(format!("固定目录不可访问（{path}）: {e}")))?;
                            if !real.starts_with(&root) || !real.is_dir() {
                                return Err(bad(format!(
                                    "固定目录不在本地存储根目录内: {path}"
                                )));
                            }
                        }
                    } else if aid > 0 {
                        let ids = match &account_ids_cache {
                            Some(ids) => ids.clone(),
                            None => {
                                let mut ids: Vec<i64> = Vec::new();
                                if let Ok(client) = st.pool.client_for(&Value::Null).await {
                                    if let Ok(accounts) = client.accounts().await {
                                        ids = accounts
                                            .iter()
                                            .filter_map(|a| {
                                                a.get("id").and_then(Value::as_i64)
                                            })
                                            .collect();
                                    }
                                }
                                account_ids_cache = Some(ids.clone());
                                ids
                            }
                        };
                        if !ids.is_empty() && !ids.contains(&aid) {
                            return Err(bad(format!(
                                "所选目录的存储账号不存在或已移除（账号 #{}）",
                                aid
                            )));
                        }
                    } else {
                        return Err(bad("所选目录无效（仅支持本地硬盘或网盘引擎存储账号）"));
                    }
                }
            }
            scope
        } else {
            return Err(bad("match_scope 格式无效"));
        };
        prune_m3u8_cache_for_scope(&st, &scope);
        st.state.set_setting("downloader_match_scope", scope);
        // 搜索范围变化后，旧目录/演员路径/桶缓存与本地搜索缓存可能属于范围外，统一清理。
        st.dir_cache.clear();
        st.actor_paths.clear_all();
        st.bucket_cache.clear_all();
        st.match_cache.clear_owner(OWNER_CLOUD);
        clear_local_search_cache(&st);
        saved_scope = true;
    }
    if let Some(raw) = v.get("concurrency") {
        let n = raw
            .as_i64()
            .or_else(|| raw.as_str().and_then(|s| s.trim().parse::<i64>().ok()))
            .unwrap_or(0);
        if !(1..=8).contains(&n) {
            return Err(bad("同时下载任务数需在 1 ~ 8 之间"));
        }
        let limit = n as usize;
        st.state.set_setting("downloader_concurrency", json!(limit));
        st.downloader.set_concurrency(limit);
        saved_concurrency = Some(limit);
    }
    if let Some(raw) = v.get("max_retries") {
        let n = raw
            .as_i64()
            .or_else(|| raw.as_str().and_then(|s| s.trim().parse::<i64>().ok()))
            .unwrap_or(-1);
        if !(0..=10).contains(&n) {
            return Err(bad("任务失败重试次数需在 0 ~ 10 之间"));
        }
        let retries = n as usize;
        st.state.set_setting("downloader_max_retries", json!(retries));
        st.downloader.set_max_retries(retries);
        saved_retries = Some(retries);
    }
    if let Some(retention) =
        crate::record_retention::parse_retention_update(&v).map_err(bad)?
    {
        let deleted = st.downloader.set_record_retention(retention.clone());
        st.state
            .set_setting("downloader_record_retention", retention.to_value());
        saved_retention = true;
        tracing::info!(
            "downloader record retention saved ({} {}), pruned {} records",
            retention.mode,
            retention.limit,
            deleted
        );
    }
    if v.get("account_id").is_none() && v.get("save_dir").is_none() {
        if saved_concurrency.is_some() || saved_scope || saved_retries.is_some() || saved_retention {
            let target = current_download_target(&st);
            return Ok(ok(json!({
                "ok": true,
                "concurrency": st.downloader.concurrency(),
                "max_retries": st.downloader.max_retries(),
                "target": target,
                "save_dir": download_target_display(&target),
                "match_scope": current_match_scope(&st),
                "record_retention": st.downloader.record_retention().to_value(),
            })));
        }
        return Err(bad("没有可保存的设置"));
    }
    if v.get("account_id").is_some() {
        let account_id = json_i64(&v, "account_id", 0);
        let account_name = v
            .get("account_name")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_string();
        let parent_id = v
            .get("parent_id")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_string();
        let path = v
            .get("path")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim_matches('/')
            .to_string();
        if account_id == LOCAL_ACCOUNT_ID {
            let resolved = resolve_local_target_dir(&st, &path).map_err(bad)?;
            check_dir_writable(FsPath::new(&resolved)).map_err(bad)?;
            let target = json!({
                "kind": "local",
                "account_id": LOCAL_ACCOUNT_ID,
                "account_name": if account_name.is_empty() { "本地存储".to_string() } else { account_name.clone() },
                "parent_id": parent_id,
                "path": path,
                "resolved_dir": resolved,
                "updated_at": now_secs(),
            });
            st.state.set_setting("downloader_target", target.clone());
            st.state.set_setting("downloader_save_dir", json!(""));
            return Ok(ok(json!({
                "ok": true,
                "target": target,
                "save_dir": download_target_display(&target),
                "concurrency": st.downloader.concurrency(),
                "max_retries": st.downloader.max_retries(),
                "match_scope": current_match_scope(&st),
                "record_retention": st.downloader.record_retention().to_value(),
            })));
        }
        if account_id == NATIVE_ACCOUNT_ID {
            return Err(bad(
                "115 网页 Cookie 直连账号暂不支持上传保存，请改用本地硬盘，或在「存储账号」使用网盘引擎登录的 115 账号",
            ));
        }
        if account_id <= 0 {
            return Err(bad("无效的存储账号"));
        }
        if let Ok(client) = st.pool.client_for(&Value::Null).await {
            if let Ok(accounts) = client.accounts().await {
                let exists = accounts
                    .iter()
                    .any(|a| a.get("id").and_then(Value::as_i64) == Some(account_id));
                if !accounts.is_empty() && !exists {
                    return Err(bad("所选存储账号不存在或已移除"));
                }
            }
        }
        let target = json!({
            "kind": "engine",
            "account_id": account_id,
            "account_name": account_name,
            "parent_id": parent_id,
            "path": path,
            "updated_at": now_secs(),
        });
        st.state.set_setting("downloader_target", target.clone());
        st.state.set_setting("downloader_save_dir", json!(""));
        return Ok(ok(json!({
            "ok": true,
            "target": target,
            "save_dir": download_target_display(&target),
            "concurrency": st.downloader.concurrency(),
            "max_retries": st.downloader.max_retries(),
            "match_scope": current_match_scope(&st),
            "record_retention": st.downloader.record_retention().to_value(),
        })));
    }
    let raw = v
        .get("save_dir")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_string();
    let canonical = crate::downloader::validate_save_dir(&raw).map_err(bad)?;
    let target = json!({
        "kind": "local_dir",
        "account_id": LOCAL_ACCOUNT_ID,
        "account_name": "",
        "parent_id": "",
        "path": "",
        "resolved_dir": canonical,
    });
    st.state.set_setting("downloader_target", Value::Null);
    st.state.set_setting("downloader_save_dir", json!(canonical.clone()));
    Ok(ok(json!({
        "ok": true,
        "target": target,
        "save_dir": canonical,
        "concurrency": st.downloader.concurrency(),
        "max_retries": st.downloader.max_retries(),
        "match_scope": current_match_scope(&st),
        "record_retention": st.downloader.record_retention().to_value(),
    })))
}

async fn downloader_browse(
    State(_st): State<Arc<AppState>>,
    Query(q): Query<HashMap<String, String>>,
) -> Response {
    match crate::downloader::browse_dirs(q.get("path").map(String::as_str)) {
        Ok(v) => ok(v),
        Err(e) => ApiError::new(StatusCode::BAD_REQUEST, e).into_response(),
    }
}

async fn downloader_list(State(st): State<Arc<AppState>>) -> Response {
    ok(json!({
        "ok": true,
        "tasks": st.downloader.list(),
        "stats": st.downloader.stats(),
        "download_dir": st.cfg.download_dir_resolved(),
        "max_retries": st.downloader.max_retries(),
        "record_retention": st.downloader.record_retention().to_value(),
        "ffmpeg": crate::ffmpeg::which(&st.cfg.state_dir).is_some(),
    }))
}

async fn downloader_get(State(st): State<Arc<AppState>>, Path(id): Path<String>) -> Response {
    match st.downloader.get(&id) {
        Some(task) => ok(json!({"ok": true, "task": task})),
        None => ApiError::new(StatusCode::NOT_FOUND, "下载任务不存在").into_response(),
    }
}

async fn downloader_cancel(State(st): State<Arc<AppState>>, Path(id): Path<String>) -> Response {
    if st.downloader.get(&id).is_none() {
        return ApiError::new(StatusCode::NOT_FOUND, "下载任务不存在").into_response();
    }
    let cancelled = st.downloader.cancel(&id);
    ok(json!({"ok": true, "cancelled": cancelled, "task": st.downloader.get(&id)}))
}

async fn downloader_delete(State(st): State<Arc<AppState>>, Path(id): Path<String>) -> Response {
    if st.downloader.get(&id).is_none() {
        return ApiError::new(StatusCode::NOT_FOUND, "下载任务不存在").into_response();
    }
    st.downloader.delete(&id);
    ok(json!({"ok": true, "deleted": true, "id": id}))
}

async fn downloader_delete_batch(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let v = parse_body(&body)?;
    let mut ids: Vec<String> = Vec::new();
    if let Some(arr) = v.get("ids").and_then(Value::as_array) {
        for x in arr {
            let raw = if let Some(s) = x.as_str() {
                s.trim().to_string()
            } else if let Some(n) = x.as_i64() {
                n.to_string()
            } else {
                String::new()
            };
            if !raw.is_empty() && !ids.contains(&raw) {
                ids.push(raw);
            }
        }
    }
    if ids.is_empty() {
        return Err(bad("请选择要删除的 M3U8 记录"));
    }
    let mut deleted_ids: Vec<String> = Vec::new();
    let mut missing: Vec<String> = Vec::new();
    for id in &ids {
        if st.downloader.get(id).is_some() {
            st.downloader.delete(id);
            deleted_ids.push(id.clone());
        } else {
            missing.push(id.clone());
        }
    }
    Ok(ok(json!({
        "ok": true,
        "deleted": deleted_ids.len(),
        "ids": deleted_ids,
        "missing": missing,
    })))
}

async fn downloader_file(
    State(st): State<Arc<AppState>>,
    Path(id): Path<String>,
    Query(q): Query<HashMap<String, String>>,
    headers: HeaderMap,
) -> Response {
    let Some(task) = st.downloader.get(&id) else {
        return ApiError::new(StatusCode::NOT_FOUND, "下载任务不存在").into_response();
    };
    if task.get("status").and_then(Value::as_str) != Some("completed") {
        return ApiError::new(StatusCode::CONFLICT, "任务尚未完成").into_response();
    }
    let path = PathBuf::from(task.get("output_path").and_then(Value::as_str).unwrap_or(""));
    let name = task
        .get("file_name")
        .and_then(Value::as_str)
        .unwrap_or("video.mp4")
        .to_string();
    let inline = q
        .get("inline")
        .map(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes" | "on"))
        .unwrap_or(false);
    serve_local_download(&path, &name, &headers, inline).await
}

async fn serve_local_download(
    path: &FsPath,
    name: &str,
    headers: &HeaderMap,
    inline: bool,
) -> Response {
    let meta = match tokio::fs::metadata(path).await {
        Ok(m) if m.is_file() => m,
        Ok(_) => return ApiError::new(StatusCode::BAD_REQUEST, "不是文件").into_response(),
        Err(e) => return ApiError::new(StatusCode::NOT_FOUND, e.to_string()).into_response(),
    };
    let total = meta.len();
    let range = headers
        .get(header::RANGE)
        .and_then(|v| v.to_str().ok())
        .and_then(|raw| raw.strip_prefix("bytes="))
        .and_then(|raw| raw.split(',').next())
        .and_then(|raw| {
            let (a, b) = raw.split_once('-')?;
            let start = a.parse::<u64>().ok()?;
            let end = if b.is_empty() {
                total.saturating_sub(1)
            } else {
                b.parse::<u64>().ok()?
            };
            (start <= end && start < total).then_some((start, end.min(total.saturating_sub(1))))
        });
    let (start, end, status) = match range {
        Some((start, end)) => (start, end, StatusCode::PARTIAL_CONTENT),
        None => (0, total.saturating_sub(1), StatusCode::OK),
    };
    let len = if total == 0 { 0 } else { end.saturating_sub(start) + 1 };
    let mut file = match tokio::fs::File::open(path).await {
        Ok(f) => f,
        Err(e) => return ApiError::new(StatusCode::NOT_FOUND, e.to_string()).into_response(),
    };
    if start > 0 && file.seek(SeekFrom::Start(start)).await.is_err() {
        return ApiError::new(StatusCode::RANGE_NOT_SATISFIABLE, "Range 无效").into_response();
    }
    let body = Body::from_stream(ReaderStream::new(file.take(len)));
    let mut builder = Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, content_type_for(name))
        .header(header::CONTENT_LENGTH, len.to_string())
        .header(header::ACCEPT_RANGES, "bytes");
    if status == StatusCode::PARTIAL_CONTENT {
        builder = builder.header(
            header::CONTENT_RANGE,
            format!("bytes {start}-{end}/{total}"),
        );
    }
    if !inline {
        if let Ok(cd) = HeaderValue::from_str(&crate::playback::content_disposition_attachment(name)) {
            builder = builder.header(header::CONTENT_DISPOSITION, cd);
        }
    }
    builder
        .body(body)
        .unwrap_or_else(|e| ApiError::new(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response())
}

async fn runtime_storage(State(st): State<Arc<AppState>>) -> Response {
    let mut items = Vec::new();
    for name in ["state.json", "litepan_session.json", "pending.db", "netcache.db", "match_cache_records.json", "cache", "avatars", "plugins", "plugin-data", "ffmpeg", "search_index.json"] {
        let p = PathBuf::from(&st.cfg.state_dir).join(name);
        if p.is_dir() {
            items.push(json!({"name": name, "kind": "dir", "exists": true}));
        } else if p.is_file() {
            items.push(json!({"name": name, "kind": "file", "exists": true, "bytes": std::fs::metadata(&p).map(|m| m.len()).unwrap_or(0)}));
        } else {
            items.push(json!({"name": name, "kind": "missing", "exists": false}));
        }
    }
    ok(json!({"ok": true, "state_dir": st.cfg.state_dir, "state_writable": std::fs::metadata(&st.cfg.state_dir).map(|m| !m.permissions().readonly()).unwrap_or(false), "items": items, "ffmpeg": crate::ffmpeg::which(&st.cfg.state_dir).is_some(), "downloader": st.downloader.stats()}))
}

// ---------------------------------------------------------------- crawlers (订阅爬虫管理)
async fn crawlers_list(State(st): State<Arc<AppState>>) -> Response {
    let mut payload = st.crawlers.list_payload();
    if let Some(o) = payload.as_object_mut() {
        o.insert("ok".into(), json!(true));
    }
    ok(payload)
}

async fn crawlers_guide() -> Response {
    ok(json!({
        "ok": true,
        "schema": 1,
        "guide": crate::crawlers::CRAWLER_AUTHORING_GUIDE,
    }))
}

fn crawler_content_from_body(v: &Value) -> Result<String, String> {
    if let Some(s) = v.get("content").and_then(Value::as_str) {
        return Ok(s.to_string());
    }
    if let Some(c) = v.get("crawler") {
        return serde_json::to_string(c).map_err(|e| format!("爬虫对象序列化失败：{e}"));
    }
    if v.get("schema").is_some() || v.get("url").is_some() {
        return serde_json::to_string(v).map_err(|e| format!("爬虫对象序列化失败：{e}"));
    }
    Err("请提供 content（爬虫 JSON 文件文本）".into())
}

async fn crawlers_get(State(st): State<Arc<AppState>>, Path(id): Path<String>) -> ApiResult {
    match st.crawlers.get_full_payload(&id) {
        Some(item) => Ok(ok(json!({"ok": true, "item": item}))),
        None => Err(ApiError::new(StatusCode::NOT_FOUND, "爬虫不存在")),
    }
}

async fn crawlers_validate(body: Bytes) -> ApiResult {
    let v = parse_body(&body)?;
    let content = crawler_content_from_body(&v).map_err(bad)?;
    let manifest = crate::crawlers::validate_crawler_content(&content).map_err(bad)?;
    Ok(ok(json!({"ok": true, "valid": true, "manifest": manifest})))
}

async fn crawlers_create(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let v = parse_body(&body)?;
    let content = crawler_content_from_body(&v).map_err(bad)?;
    let item = st.crawlers.create_from_content(&content).map_err(bad)?;
    let mut payload = st.crawlers.list_payload();
    if let Some(o) = payload.as_object_mut() {
        o.insert("ok".into(), json!(true));
        o.insert("item".into(), item);
    }
    Ok(ok(payload))
}

async fn crawlers_update(
    State(st): State<Arc<AppState>>,
    Path(id): Path<String>,
    body: Bytes,
) -> ApiResult {
    let v = parse_body(&body)?;
    let content = crawler_content_from_body(&v).map_err(bad)?;
    let item = st
        .crawlers
        .update_from_content(&id, &content)
        .map_err(bad)?;
    let mut payload = st.crawlers.list_payload();
    if let Some(o) = payload.as_object_mut() {
        o.insert("ok".into(), json!(true));
        o.insert("item".into(), item);
    }
    Ok(ok(payload))
}

async fn crawlers_delete(State(st): State<Arc<AppState>>, Path(id): Path<String>) -> ApiResult {
    let result = st.crawlers.delete(&id).map_err(bad)?;
    let mut payload = st.crawlers.list_payload();
    if let Some(o) = payload.as_object_mut() {
        o.insert("ok".into(), json!(true));
        o.insert("deleted".into(), result.get("deleted").cloned().unwrap_or(json!(true)));
    }
    Ok(ok(payload))
}

async fn crawlers_toggle(
    State(st): State<Arc<AppState>>,
    Path(id): Path<String>,
    body: Bytes,
) -> ApiResult {
    let v = parse_body(&body)?;
    let enabled = v
        .get("enabled")
        .map(|x| bool_from(Some(x), true));
    let item = st.crawlers.toggle(&id, enabled).map_err(bad)?;
    let mut payload = st.crawlers.list_payload();
    if let Some(o) = payload.as_object_mut() {
        o.insert("ok".into(), json!(true));
        o.insert("item".into(), item);
    }
    Ok(ok(payload))
}

async fn crawlers_update_config(
    State(st): State<Arc<AppState>>,
    Path(id): Path<String>,
    body: Bytes,
) -> ApiResult {
    let v = parse_body(&body)?;
    let item = st.crawlers.update_config(&id, &v).map_err(bad)?;
    let mut payload = st.crawlers.list_payload();
    if let Some(o) = payload.as_object_mut() {
        o.insert("ok".into(), json!(true));
        o.insert("item".into(), item);
    }
    Ok(ok(payload))
}

async fn crawlers_batch_import(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let v = parse_body(&body)?;
    let rows = v
        .get("items")
        .or_else(|| v.get("files"))
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    if rows.is_empty() {
        return Err(bad("请选择要导入的爬虫文件"));
    }
    let mut imported: Vec<Value> = Vec::new();
    let mut failed: Vec<Value> = Vec::new();
    for row in rows {
        let file = row
            .get("name")
            .or_else(|| row.get("file"))
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_string();
        let content = row.get("content").and_then(Value::as_str).unwrap_or("");
        if content.trim().is_empty() {
            failed.push(json!({"file": file, "error": "文件内容为空"}));
            continue;
        }
        match st.crawlers.create_from_content(content) {
            Ok(item) => {
                let mut row = json!({
                    "file": file,
                    "id": item.get("id").cloned().unwrap_or(Value::Null),
                    "name": item.get("name").cloned().unwrap_or(Value::Null),
                });
                if let Some(from) = item.get("renamed_from") {
                    row["renamed_from"] = from.clone();
                }
                if let Some(from) = item.get("renamed_name_from") {
                    row["renamed_name_from"] = from.clone();
                }
                imported.push(row);
            }
            Err(e) => failed.push(json!({"file": file, "error": e})),
        }
    }
    let mut payload = st.crawlers.list_payload();
    if let Some(o) = payload.as_object_mut() {
        o.insert("ok".into(), json!(true));
        o.insert("imported".into(), json!(imported));
        o.insert("failed".into(), json!(failed));
    }
    Ok(ok(payload))
}

async fn crawlers_test(State(st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let v = parse_body(&body)?;
    let raw = v.get("url").and_then(Value::as_str).unwrap_or("").trim();
    let keyword = v.get("keyword").and_then(Value::as_str).unwrap_or("").trim();
    let crawler_id = v.get("crawler_id").and_then(Value::as_str).unwrap_or("");
    let check_article = v
        .get("check_article")
        .map(|x| bool_from(Some(x), true))
        .unwrap_or(true);
    let prefer_resolution = v
        .get("resolution")
        .and_then(Value::as_str)
        .unwrap_or("");
    if raw.is_empty() && keyword.is_empty() {
        return Err(bad("请填写要测试的作者主页链接或搜索关键词"));
    }
    let result = if !keyword.is_empty() && raw.is_empty() {
        st.crawlers
            .test_search_crawler(crawler_id, keyword, "", check_article, prefer_resolution)
            .await
            .map_err(bad)?
    } else {
        st.crawlers
            .test_crawler(crawler_id, raw, check_article)
            .await
            .map_err(bad)?
    };
    Ok(ok(json!({"ok": true, "result": result})))
}

// ---------------------------------------------------------------- plugins
async fn plugins_list(State(_st): State<Arc<AppState>>) -> Response {
    ok(json!({"ok": true, "items": [], "nav": [], "api_version": "1.0", "container_version": env!("CARGO_PKG_VERSION"), "allow_install": false}))
}

async fn plugins_summary(State(_st): State<Arc<AppState>>) -> Response {
    ok(json!({"ok": true, "installed": 0, "enabled": 0, "nav": [], "need_token": false, "api_version": "1.0", "container_version": env!("CARGO_PKG_VERSION"), "enabled_globally": false, "allow_install": false}))
}

async fn plugins_nav(State(_st): State<Arc<AppState>>) -> Response {
    ok(json!({"ok": true, "nav": []}))
}

async fn plugins_inspect(State(_st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let _ = parse_body(&body).unwrap_or_else(|_| json!({}));
    Ok(ok(json!({"ok": false, "error": "当前 Rust 版本尚未启用插件安装;原 Python 插件可通过原版容器继续使用。"})))
}

async fn plugins_install(State(_st): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let _ = parse_body(&body).unwrap_or_else(|_| json!({}));
    Ok(ok(json!({"ok": false, "error": "当前 Rust 版本尚未启用插件安装;原 Python 插件可通过原版容器继续使用。"})))
}

async fn plugin_detail(State(_st): State<Arc<AppState>>, Path(id): Path<String>) -> Response {
    ok_status(StatusCode::NOT_FOUND, json!({"ok": false, "error": format!("插件不存在:{id}")}))
}

async fn plugin_enable(State(_st): State<Arc<AppState>>, Path(id): Path<String>) -> Response {
    ok_status(StatusCode::NOT_FOUND, json!({"ok": false, "error": format!("插件不存在:{id}")}))
}

async fn plugin_disable(State(_st): State<Arc<AppState>>, Path(id): Path<String>) -> Response {
    ok_status(StatusCode::NOT_FOUND, json!({"ok": false, "error": format!("插件不存在:{id}")}))
}

async fn plugin_reload(State(_st): State<Arc<AppState>>, Path(id): Path<String>) -> Response {
    ok_status(StatusCode::NOT_FOUND, json!({"ok": false, "error": format!("插件不存在:{id}")}))
}

async fn plugin_rollback(State(_st): State<Arc<AppState>>, Path(id): Path<String>) -> Response {
    ok_status(StatusCode::NOT_FOUND, json!({"ok": false, "error": format!("插件不存在:{id}")}))
}

async fn plugin_uninstall(State(_st): State<Arc<AppState>>, Path(id): Path<String>) -> Response {
    ok_status(StatusCode::NOT_FOUND, json!({"ok": false, "error": format!("插件不存在:{id}")}))
}

async fn plugin_config(State(_st): State<Arc<AppState>>, Path(id): Path<String>) -> Response {
    ok_status(StatusCode::NOT_FOUND, json!({"ok": false, "error": format!("插件不存在:{id}")}))
}

// ---------------------------------------------------------------- helper
pub fn detect_search_doc_id(path: &str) -> String {
    doc_id(path)
}
