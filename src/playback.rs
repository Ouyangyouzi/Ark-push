use crate::litepan::{LitePanClient, LitePanPool};
use crate::pan115::{Pan115Download, Pan115Store};
use axum::body::Body;
use axum::http::header::{self, HeaderMap, HeaderValue};
use axum::http::{Method, StatusCode};
use axum::response::{IntoResponse, Response};
use base64::Engine;
use futures::StreamExt;
use parking_lot::RwLock;
use serde_json::Value;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

struct CachedLink {
    link: Pan115Download,
    at: Instant,
}

struct CachedRedirect {
    url: String,
    at: Instant,
}

#[derive(Clone)]
pub struct PlaybackService {
    pan115: Arc<Pan115Store>,
    pool: Arc<LitePanPool>,
    cache: Arc<RwLock<HashMap<String, CachedLink>>>,
    redirects: Arc<RwLock<HashMap<String, CachedRedirect>>>,
}

impl PlaybackService {
    pub fn new(pan115: Arc<Pan115Store>, pool: Arc<LitePanPool>) -> Self {
        Self {
            pan115,
            pool,
            cache: Arc::new(RwLock::new(HashMap::new())),
            redirects: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    pub fn mode(&self) -> String {
        // 播放策略固定：能拿到直链的驱动一律 302；没有直链的驱动走各自的本机代理。
        "redirect".into()
    }

    pub async fn serve(
        &self,
        account_id: i64,
        file_id: &str,
        file_name: &str,
        headers: &HeaderMap,
        method: Method,
    ) -> Response {
        let ua = request_user_agent(headers);
        if self.use_native_for(account_id) {
            let range = request_range(headers);
            let link = match self.native_link(file_id, ua).await {
                Ok(link) => link,
                Err(e) => return error_response(StatusCode::BAD_GATEWAY, e.to_string()),
            };
            if self.mode() == "redirect" {
                return redirect_response(&link.url);
            }
            return self.proxy_native(&link.url, ua, &range, method).await;
        }

        // LitePan 引擎：账号 ID > 0 或未配置原生 115 时，由 LitePan 解析直链。
        // 必须保留 LitePan 返回的 302，不能在这里跟随重定向变成 200 代理流。
        let client = match self.pool.client_for(&Value::Null).await {
            Ok(c) => c,
            Err(e) => return error_response(StatusCode::BAD_GATEWAY, e.to_string()),
        };
        self.serve_with_client(client, account_id, file_id, file_name, headers, method)
            .await
    }

    /// 强制本机代理模式：用于浏览器无法直接播放、需要按 Range 同源拉流的 TS 等格式。
    pub async fn serve_proxy(
        &self,
        account_id: i64,
        file_id: &str,
        file_name: &str,
        headers: &HeaderMap,
        method: Method,
    ) -> Response {
        let ua = request_user_agent(headers);
        if self.use_native_for(account_id) {
            let range = request_range(headers);
            let link = match self.native_link(file_id, ua).await {
                Ok(link) => link,
                Err(e) => return error_response(StatusCode::BAD_GATEWAY, e.to_string()),
            };
            return self.proxy_native(&link.url, ua, &range, method).await;
        }
        let client = match self.pool.client_for(&Value::Null).await {
            Ok(c) => c,
            Err(e) => return error_response(StatusCode::BAD_GATEWAY, e.to_string()),
        };
        self.serve_with_client_proxy(client, account_id, file_id, file_name, headers, method)
            .await
    }

    /// 下载模式：始终以附件形式返回，强制浏览器保存为文件而不是在线打开。
    pub async fn serve_download(
        &self,
        account_id: i64,
        file_id: &str,
        file_name: &str,
        headers: &HeaderMap,
        method: Method,
    ) -> Response {
        let ua = request_user_agent(headers);
        if self.use_native_for(account_id) {
            let range = request_range(headers);
            let link = match self.native_link(file_id, ua).await {
                Ok(link) => link,
                Err(e) => return error_response(StatusCode::BAD_GATEWAY, e.to_string()),
            };
            return proxy_download_url(&link.url, ua, &range, method, file_name).await;
        }
        let client = match self.pool.client_for(&Value::Null).await {
            Ok(c) => c,
            Err(e) => return error_response(StatusCode::BAD_GATEWAY, e.to_string()),
        };
        self.serve_with_client_opts(
            client,
            account_id,
            file_id,
            file_name,
            headers,
            method,
            true,
            false,
        )
        .await
    }

    pub fn invalidate_account(&self, account_id: i64) {
        {
            let mut redirects = self.redirects.write();
            if account_id <= 0 {
                redirects.clear();
            } else {
                let prefix = format!("{account_id}:");
                redirects.retain(|key, _| !key.starts_with(&prefix));
            }
        }
        // 原生 115 直链缓存没有账号前缀；文件发生删除/移动/重命名时直接清空。
        if account_id <= 0 {
            self.cache.write().clear();
        }
    }

    fn redirect_key(account_id: i64, file_id: &str, ua: &str) -> String {
        format!("{account_id}:{file_id}:{ua}")
    }

    fn cached_redirect(&self, account_id: i64, file_id: &str, ua: &str) -> Option<String> {
        let key = Self::redirect_key(account_id, file_id, ua);
        self.redirects
            .read()
            .get(&key)
            .filter(|item| item.at.elapsed() < Duration::from_secs(180))
            .map(|item| item.url.clone())
    }

    fn remember_redirect(&self, account_id: i64, file_id: &str, ua: &str, url: String) {
        let key = Self::redirect_key(account_id, file_id, ua);
        let mut map = self.redirects.write();
        if map.len() > 512 {
            map.retain(|_, item| item.at.elapsed() < Duration::from_secs(180));
        }
        map.insert(
            key,
            CachedRedirect {
                url,
                at: Instant::now(),
            },
        );
    }

    pub async fn serve_with_client(
        &self,
        client: Arc<LitePanClient>,
        account_id: i64,
        file_id: &str,
        file_name: &str,
        headers: &HeaderMap,
        method: Method,
    ) -> Response {
        self.serve_with_client_opts(
            client,
            account_id,
            file_id,
            file_name,
            headers,
            method,
            false,
            false,
        )
        .await
    }

    pub async fn serve_with_client_download(
        &self,
        client: Arc<LitePanClient>,
        account_id: i64,
        file_id: &str,
        file_name: &str,
        headers: &HeaderMap,
        method: Method,
    ) -> Response {
        self.serve_with_client_opts(
            client,
            account_id,
            file_id,
            file_name,
            headers,
            method,
            true,
            false,
        )
        .await
    }

    /// 强制本机代理模式：用于浏览器无法直接播放、需要按 Range 同源拉流的 TS 等格式。
    pub async fn serve_with_client_proxy(
        &self,
        client: Arc<LitePanClient>,
        account_id: i64,
        file_id: &str,
        file_name: &str,
        headers: &HeaderMap,
        method: Method,
    ) -> Response {
        self.serve_with_client_opts(
            client,
            account_id,
            file_id,
            file_name,
            headers,
            method,
            false,
            true,
        )
        .await
    }

    async fn serve_with_client_opts(
        &self,
        client: Arc<LitePanClient>,
        account_id: i64,
        file_id: &str,
        file_name: &str,
        headers: &HeaderMap,
        method: Method,
        download: bool,
        force_proxy: bool,
    ) -> Response {
        let ua = request_user_agent(headers);
        let range = request_range(headers);
        if !download && !force_proxy {
            // 取消跨 Range 复用 302：115 CDN 的直链带 uc=10 使用次数计数，
            // 浏览器每次 seek 都会重新请求 /api/play/stream，若复用同一个 CDN 地址，
            // 几次拖动就会耗尽次数并让后续 Range 请求 403/卡死。每次都向 LitePan
            // 重新换取新鲜直链即可，LitePan 侧已有缓存，开销很小。
            if range.is_empty() {
                if let Some(location) = self.cached_redirect(account_id, file_id, ua) {
                    return redirect_response(&location);
                }
            }
        }
        let upstream = match client
            .open_stream(account_id, file_id, file_name, &range, ua)
            .await
        {
            Ok(r) => r,
            Err(e) => return error_response(StatusCode::BAD_GATEWAY, e.to_string()),
        };
        if upstream.status().is_redirection() {
            if let Some(location) = upstream
                .headers()
                .get(header::LOCATION)
                .and_then(|v| v.to_str().ok())
            {
                if download {
                    return proxy_download_url(location, ua, &range, method, file_name).await;
                }
                if force_proxy {
                    return proxy_inline_url(location, ua, &range, method, file_name).await;                }
                self.remember_redirect(account_id, file_id, ua, location.to_string());
                return redirect_response(location);
            }
            return error_response(
                StatusCode::BAD_GATEWAY,
                "LitePan 返回重定向但缺少 Location",
            );
        }
        let status = StatusCode::from_u16(upstream.status().as_u16()).unwrap_or(StatusCode::OK);
        let mut builder = Response::builder().status(status);
        let mut content_type = upstream
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_string();
        if (content_type.is_empty() || content_type.starts_with("application/octet-stream"))
            && !file_name.is_empty()
        {
            if let Some(mime) = mime_guess::from_path(file_name).first_raw() {
                content_type = mime.to_string();
            }
        }
        if !content_type.is_empty() {
            builder = builder.header(header::CONTENT_TYPE, content_type);
        }
        for key in [
            header::CONTENT_LENGTH,
            header::CONTENT_RANGE,
            header::ACCEPT_RANGES,
            header::ETAG,
            header::LAST_MODIFIED,
        ] {
            if let Some(v) = upstream.headers().get(&key) {
                if let Ok(s) = v.to_str() {
                    builder = builder.header(key, s);
                }
            }
        }
        if download {
            if let Ok(cd) = HeaderValue::from_str(&content_disposition_attachment(file_name)) {
                builder = builder.header(header::CONTENT_DISPOSITION, cd);
            }
        } else if let Some(v) = upstream.headers().get(header::CONTENT_DISPOSITION) {
            if let Ok(s) = v.to_str() {
                builder = builder.header(header::CONTENT_DISPOSITION, s);
            }
        } else if status.is_success() {
            builder = builder.header(header::CONTENT_DISPOSITION, "inline");
        }
        if method == Method::HEAD {
            return builder
                .body(Body::empty())
                .unwrap_or_else(|e| error_response(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()));
        }
        let stream = upstream
            .bytes_stream()
            .map(|r| r.map_err(|e| std::io::Error::other(e.to_string())));
        builder
            .body(Body::from_stream(stream))
            .unwrap_or_else(|e| error_response(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))
    }

    fn use_native(&self) -> bool {
        self.pan115.is_connected()
    }

    fn use_native_for(&self, account_id: i64) -> bool {
        if account_id < 0 {
            return self.pan115.is_connected();
        }
        if account_id > 0 {
            return false;
        }
        self.use_native()
    }

    pub async fn resolve_redirect_url(
        &self,
        account_id: i64,
        file_id: &str,
        ua: &str,
    ) -> Result<String, String> {
        if let Some(location) = self.cached_redirect(account_id, file_id, ua) {
            return Ok(location);
        }
        let location = if self.use_native_for(account_id) {
            self.native_link(file_id, ua).await.map(|link| link.url)?
        } else {
            let client = self
                .pool
                .client_for(&Value::Null)
                .await
                .map_err(|e| e.to_string())?;
            let resp = client
                .open_stream(account_id, file_id, "", "", ua)
                .await
                .map_err(|e| e.to_string())?;
            if resp.status().is_redirection() {
                resp.headers()
                    .get(header::LOCATION)
                    .and_then(|v| v.to_str().ok())
                    .map(str::to_string)
                    .ok_or_else(|| "当前播放源需要本机代理".to_string())?
            } else {
                return Err("当前播放源需要本机代理".into());
            }
        };
        self.remember_redirect(account_id, file_id, ua, location.clone());
        Ok(location)
    }

    async fn native_link(&self, file_id: &str, ua: &str) -> Result<Pan115Download, String> {
        let key = format!("{}:{}:{}", self.mode(), file_id, ua);
        if let Some(cached) = self.cache.read().get(&key) {
            if cached.at.elapsed() < Duration::from_secs(240)
                && cached.link.expires_at > chrono::Utc::now().timestamp()
            {
                return Ok(cached.link.clone());
            }
        }
        let link = self
            .pan115
            .download_url(file_id, ua)
            .await
            .map_err(|e| e.to_string())?;
        self.cache.write().insert(
            key,
            CachedLink {
                link: link.clone(),
                at: Instant::now(),
            },
        );
        Ok(link)
    }

    async fn proxy_native(
        &self,
        url: &str,
        ua: &str,
        range: &str,
        method: Method,
    ) -> Response {
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(600))
            .connect_timeout(Duration::from_secs(15))
            .build()
            .unwrap_or_else(|_| reqwest::Client::new());
        let mut req = client.request(method.clone(), url);
        if !ua.trim().is_empty() {
            req = req.header(reqwest::header::USER_AGENT, ua);
        }
        req = req
            .header(reqwest::header::REFERER, "https://115.com/")
            .header(reqwest::header::ACCEPT, "*/*")
            .header(reqwest::header::ACCEPT_ENCODING, "identity");
        if !range.is_empty() && method != Method::HEAD {
            req = req.header(reqwest::header::RANGE, range);
        }
        let upstream = match req.send().await {
            Ok(r) => r,
            Err(e) => return error_response(StatusCode::BAD_GATEWAY, e.to_string()),
        };
        let status = StatusCode::from_u16(upstream.status().as_u16()).unwrap_or(StatusCode::OK);
        let mut builder = Response::builder().status(status);
        for key in [
            reqwest::header::CONTENT_TYPE,
            reqwest::header::CONTENT_LENGTH,
            reqwest::header::CONTENT_RANGE,
            reqwest::header::ACCEPT_RANGES,
            reqwest::header::ETAG,
        ] {
            if let Some(v) = upstream.headers().get(&key) {
                if let Ok(s) = v.to_str() {
                    builder = builder.header(key.as_str(), s);
                }
            }
        }
        if method == Method::HEAD {
            return builder
                .body(Body::empty())
                .unwrap_or_else(|e| error_response(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()));
        }
        let stream = upstream
            .bytes_stream()
            .map(|r| r.map_err(|e| std::io::Error::other(e.to_string())));
        builder
            .body(Body::from_stream(stream))
            .unwrap_or_else(|e| error_response(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))
    }
}

pub fn content_disposition_attachment(file_name: &str) -> String {
    let clean: String = file_name
        .chars()
        .filter(|c| !matches!(c, '\r' | '\n' | '\0'))
        .collect();
    let clean = clean.trim().trim_matches('"');
    let name = if clean.is_empty() { "download" } else { clean };
    let fallback: String = name
        .chars()
        .map(|c| {
            if c.is_ascii() && c != '\\' && c != '"' && c != ';' {
                c
            } else {
                '_'
            }
        })
        .collect();
    let encoded =
        percent_encoding::utf8_percent_encode(name, percent_encoding::NON_ALPHANUMERIC).to_string();
    format!("attachment; filename=\"{fallback}\"; filename*=UTF-8''{encoded}")
}

async fn proxy_download_url(
    url: &str,
    ua: &str,
    range: &str,
    method: Method,
    file_name: &str,
) -> Response {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(6 * 3600))
        .connect_timeout(Duration::from_secs(15))
        .build()
        .unwrap_or_else(|_| reqwest::Client::new());
    let mut req = client.request(method.clone(), url);
    if !ua.trim().is_empty() {
        req = req.header(reqwest::header::USER_AGENT, ua);
    }
    req = req
        .header(reqwest::header::REFERER, "https://115.com/")
        .header(reqwest::header::ACCEPT, "*/*")
        .header(reqwest::header::ACCEPT_ENCODING, "identity");
    if !range.is_empty() && method != Method::HEAD {
        req = req.header(reqwest::header::RANGE, range);
    }
    let upstream = match req.send().await {
        Ok(r) => r,
        Err(e) => return error_response(StatusCode::BAD_GATEWAY, e.to_string()),
    };
    let status = StatusCode::from_u16(upstream.status().as_u16()).unwrap_or(StatusCode::OK);
    let mut builder = Response::builder().status(status);
    for key in [
        reqwest::header::CONTENT_TYPE,
        reqwest::header::CONTENT_LENGTH,
        reqwest::header::CONTENT_RANGE,
        reqwest::header::ACCEPT_RANGES,
        reqwest::header::ETAG,
        reqwest::header::LAST_MODIFIED,
    ] {
        if let Some(v) = upstream.headers().get(&key) {
            if let Ok(s) = v.to_str() {
                builder = builder.header(key.as_str(), s);
            }
        }
    }
    if let Ok(cd) = HeaderValue::from_str(&content_disposition_attachment(file_name)) {
        builder = builder.header(header::CONTENT_DISPOSITION, cd);
    }
    if method == Method::HEAD {
        return builder
            .body(Body::empty())
            .unwrap_or_else(|e| error_response(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()));
    }
    let stream = upstream
        .bytes_stream()
        .map(|r| r.map_err(|e| std::io::Error::other(e.to_string())));
    builder
        .body(Body::from_stream(stream))
        .unwrap_or_else(|e| error_response(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))
}

async fn proxy_inline_url(
    url: &str,
    ua: &str,
    range: &str,
    method: Method,
    file_name: &str,
) -> Response {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(6 * 3600))
        .connect_timeout(Duration::from_secs(15))
        .build()
        .unwrap_or_else(|_| reqwest::Client::new());
    let mut req = client.request(method.clone(), url);
    if !ua.trim().is_empty() {
        req = req.header(reqwest::header::USER_AGENT, ua);
    }
    req = req
        .header(reqwest::header::REFERER, "https://115.com/")
        .header(reqwest::header::ACCEPT, "*/*")
        .header(reqwest::header::ACCEPT_ENCODING, "identity");
    if !range.is_empty() && method != Method::HEAD {
        req = req.header(reqwest::header::RANGE, range);
    }
    let upstream = match req.send().await {
        Ok(r) => r,
        Err(e) => return error_response(StatusCode::BAD_GATEWAY, e.to_string()),
    };
    let status = StatusCode::from_u16(upstream.status().as_u16()).unwrap_or(StatusCode::OK);
    let mut builder = Response::builder().status(status);
    let mut content_type = String::from(
        upstream
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or(""),
    );
    if (content_type.is_empty() || content_type.starts_with("application/octet-stream"))
        && !file_name.is_empty()
    {
        if let Some(mime) = mime_guess::from_path(file_name).first_raw() {
            content_type = String::from(mime);
        }
    }
    if !content_type.is_empty() {
        builder = builder.header(header::CONTENT_TYPE, content_type);
    }
    for key in [
        header::CONTENT_LENGTH,
        header::CONTENT_RANGE,
        header::ACCEPT_RANGES,
        header::ETAG,
        header::LAST_MODIFIED,
    ] {
        if let Some(v) = upstream.headers().get(&key) {
            if let Ok(s) = v.to_str() {
                builder = builder.header(key, s);
            }
        }
    }
    builder = builder.header(header::CONTENT_DISPOSITION, "inline");
    if method == Method::HEAD {
        return builder
            .body(Body::empty())
            .unwrap_or_else(|e| error_response(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()));
    }
    let stream = upstream
        .bytes_stream()
        .map(|r| r.map_err(|e| std::io::Error::other(e)));
    builder
        .body(Body::from_stream(stream))
        .unwrap_or_else(|e| error_response(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))
}

fn redirect_response(url: &str) -> Response {
    match HeaderValue::from_str(url) {
        Ok(location) => Response::builder()
            .status(StatusCode::FOUND)
            .header(header::LOCATION, location)
            .header(
                header::CACHE_CONTROL,
                "no-store, no-cache, must-revalidate, max-age=0",
            )
            .header(header::PRAGMA, "no-cache")
            .header(header::EXPIRES, "0")
            .header(header::REFERRER_POLICY, "no-referrer")
            .body(Body::empty())
            .unwrap_or_else(|e| error_response(StatusCode::INTERNAL_SERVER_ERROR, e.to_string())),
        Err(e) => error_response(StatusCode::BAD_GATEWAY, e.to_string()),
    }
}

fn error_response(status: StatusCode, message: impl Into<String>) -> Response {
    (
        status,
        [(header::CONTENT_TYPE, "application/json; charset=utf-8")],
        axum::Json(serde_json::json!({"ok": false, "error": message.into()})),
    )
        .into_response()
}

fn request_user_agent(headers: &HeaderMap) -> &str {
    headers
        .get(header::USER_AGENT)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
}

fn request_range(headers: &HeaderMap) -> String {
    headers
        .get(header::RANGE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_string()
}

pub fn decode_file_key(raw: &str) -> String {
    let raw = raw.trim();
    if raw.is_empty() {
        return String::new();
    }
    if raw.chars().all(|c| c.is_ascii_digit()) {
        return raw.to_string();
    }
    base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(raw)
        .ok()
        .and_then(|b| String::from_utf8(b).ok())
        .unwrap_or_else(|| raw.to_string())
}

#[cfg(test)]
mod tests {
    use super::decode_file_key;
    use base64::Engine;

    #[test]
    fn decodes_raw_numeric_file_id() {
        assert_eq!(decode_file_key("123456"), "123456");
    }

    #[test]
    fn decodes_url_safe_file_key() {
        let key = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(b"987654321");
        assert_eq!(decode_file_key(&key), "987654321");
    }

    #[tokio::test]
    async fn serve_with_client_preserves_redirect_for_storage_account() {
        use super::{LitePanClient, PlaybackService};
        use crate::config::Config;
        use crate::litepan::LitePanPool;
        use crate::pan115::Pan115Store;
        use crate::state::StateStore;
        use axum::http::header::{self, HeaderMap, HeaderValue};
        use axum::http::{Method, StatusCode};
        use std::sync::Arc;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let seen = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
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
            let _ = stream
                .write_all(
                    b"HTTP/1.1 302 Found\r\nLocation: https://cdn.example/video.mp4\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                )
                .await;
            let _ = stream.shutdown().await;
            String::from_utf8_lossy(&buf).to_string()
        });

        let state_dir =
            std::env::temp_dir().join(format!("ark-playback-test-{}", std::process::id()));
        std::env::set_var("STATE_DIR", &state_dir);
        let state = Arc::new(StateStore::new(state_dir.to_str().unwrap()));
        let cfg = Config::from_env().unwrap();
        let service = PlaybackService::new(
            Arc::new(Pan115Store::new(state.clone())),
            Arc::new(LitePanPool::new(cfg, state)),
        );
        let client = Arc::new(
            LitePanClient::new(
                &format!("http://{addr}"),
                "tester",
                "secret",
                state_dir.to_str().unwrap(),
                true,
            )
            .unwrap(),
        );
        let mut headers = HeaderMap::new();
        headers.insert(header::USER_AGENT, HeaderValue::from_static("VLC/3.0"));

        let response = service
            .serve_with_client(
                client,
                42,
                "file-42",
                "movie.mp4",
                &headers,
                Method::GET,
            )
            .await;
        assert_eq!(response.status(), StatusCode::FOUND);
        assert_eq!(
            response
                .headers()
                .get(header::LOCATION)
                .and_then(|value| value.to_str().ok()),
            Some("https://cdn.example/video.mp4")
        );
        let request = seen.await.unwrap();
        assert!(
            request.to_lowercase().contains("user-agent: vlc/3.0"),
            "{request}"
        );

        let _ = std::fs::remove_dir_all(&state_dir);
    }

    #[tokio::test]
    async fn serve_with_client_proxy_streams_redirect_target_with_range() {
        use super::{LitePanClient, PlaybackService};
        use crate::config::Config;
        use crate::litepan::LitePanPool;
        use crate::pan115::Pan115Store;
        use crate::state::StateStore;
        use axum::body::to_bytes;
        use axum::http::header::{self, HeaderMap, HeaderValue};
        use axum::http::{Method, StatusCode};
        use std::sync::Arc;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let cdn_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let cdn_addr = cdn_listener.local_addr().unwrap();
        let cdn = tokio::spawn(async move {
            let (mut stream, _) = cdn_listener.accept().await.unwrap();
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
            let _ = stream
                .write_all(
                    b"HTTP/1.1 206 Partial Content\r\nContent-Type: video/mp2t\r\nContent-Length: 4\r\nContent-Range: bytes 2-5/10\r\nAccept-Ranges: bytes\r\nConnection: close\r\n\r\n2345",
                )
                .await;
            let _ = stream.shutdown().await;
            String::from_utf8_lossy(&buf).to_string()
        });

        let lp_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let lp_addr = lp_listener.local_addr().unwrap();
        let location = format!("http://{cdn_addr}/video.ts?sign=abc");
        let lp = tokio::spawn(async move {
            let (mut stream, _) = lp_listener.accept().await.unwrap();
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
            let reply = format!(
                "HTTP/1.1 302 Found\r\nLocation: {location}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
            );
            let _ = stream.write_all(reply.as_bytes()).await;
            let _ = stream.shutdown().await;
            String::from_utf8_lossy(&buf).to_string()
        });

        let state_dir =
            std::env::temp_dir().join(format!("ark-playback-proxy-test-{}", std::process::id()));
        std::env::set_var("STATE_DIR", &state_dir);
        let state = Arc::new(StateStore::new(state_dir.to_str().unwrap()));
        let cfg = Config::from_env().unwrap();
        let service = PlaybackService::new(
            Arc::new(Pan115Store::new(state.clone())),
            Arc::new(LitePanPool::new(cfg, state)),
        );
        let client = Arc::new(
            LitePanClient::new(
                &format!("http://{lp_addr}"),
                "tester",
                "secret",
                state_dir.to_str().unwrap(),
                true,
            )
            .unwrap(),
        );
        let mut headers = HeaderMap::new();
        headers.insert(header::USER_AGENT, HeaderValue::from_static("Mozilla/5.0 TS"));
        headers.insert(header::RANGE, HeaderValue::from_static("bytes=2-5"));

        let response = service
            .serve_with_client_proxy(
                client,
                42,
                "file-42",
                "测试视频.ts",
                &headers,
                Method::GET,
            )
            .await;
        assert_eq!(response.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(
            response
                .headers()
                .get(header::CONTENT_TYPE)
                .and_then(|value| value.to_str().ok()),
            Some("video/mp2t")
        );
        assert_eq!(
            response
                .headers()
                .get(header::CONTENT_DISPOSITION)
                .and_then(|value| value.to_str().ok()),
            Some("inline")
        );
        assert_eq!(
            response
                .headers()
                .get(header::CONTENT_RANGE)
                .and_then(|value| value.to_str().ok()),
            Some("bytes 2-5/10")
        );
        let body = to_bytes(response.into_body(), 1024).await.unwrap();
        assert_eq!(&body[..], b"2345");

        let cdn_request = cdn.await.unwrap();
        assert!(
            cdn_request.to_lowercase().contains("range: bytes=2-5"),
            "{cdn_request}"
        );
        let lp_request = lp.await.unwrap();
        assert!(
            lp_request.to_lowercase().contains("user-agent: mozilla/5.0 ts"),
            "{lp_request}"
        );
        let _ = std::fs::remove_dir_all(&state_dir);
    }
}
