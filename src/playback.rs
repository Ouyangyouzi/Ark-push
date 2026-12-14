use crate::litepan::LitePanPool;
use crate::pan115::{Pan115Download, Pan115Store};
use crate::state::StateStore;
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

#[derive(Clone)]
pub struct PlaybackService {
    state: Arc<StateStore>,
    pan115: Arc<Pan115Store>,
    pool: Arc<LitePanPool>,
    cache: Arc<RwLock<HashMap<String, CachedLink>>>,
}

impl PlaybackService {
    pub fn new(state: Arc<StateStore>, pan115: Arc<Pan115Store>, pool: Arc<LitePanPool>) -> Self {
        Self {
            state,
            pan115,
            pool,
            cache: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    pub fn mode(&self) -> String {
        let mode = self.state.get_str("playback_mode", "redirect").to_lowercase();
        if mode == "proxy" { "proxy".into() } else { "redirect".into() }
    }

    pub async fn serve(
        &self,
        account_id: i64,
        file_id: &str,
        file_name: &str,
        headers: &HeaderMap,
        method: Method,
    ) -> Response {
        let ua = headers
            .get(header::USER_AGENT)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        let range = headers
            .get(header::RANGE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_string();
        if self.use_native_for(account_id) {
            let link = match self.native_link(file_id, ua).await {
                Ok(link) => link,
                Err(e) => return error_response(StatusCode::BAD_GATEWAY, e),
            };
            if self.mode() == "redirect" {
                return redirect_response(&link.url);
            }
            return self.proxy_native(&link.url, ua, &range, method).await;
        }

        // LitePan 回退：LitePan 的 /api/files/download 本身负责 115 代理/302，
        // 这里保留原有行为，避免未配置原生 115 时影响现有部署。
        let client = match self.pool.client_for(&Value::Null).await {
            Ok(c) => c,
            Err(e) => return error_response(StatusCode::BAD_GATEWAY, e.to_string()),
        };
        let upstream = match client
            .open_stream(account_id, file_id, file_name, &range)
            .await
        {
            Ok(r) => r,
            Err(e) => return error_response(StatusCode::BAD_GATEWAY, e.to_string()),
        };
        let status = StatusCode::from_u16(upstream.status().as_u16()).unwrap_or(StatusCode::OK);
        let mut builder = Response::builder().status(status);
        for key in [
            header::CONTENT_TYPE,
            header::CONTENT_LENGTH,
            header::CONTENT_RANGE,
            header::ACCEPT_RANGES,
        ] {
            if let Some(v) = upstream.headers().get(&key) {
                if let Ok(s) = v.to_str() {
                    builder = builder.header(key, s);
                }
            }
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
        if !self.use_native_for(account_id) {
            return Err("当前不是原生 115 模式".into());
        }
        self.native_link(file_id, ua)
            .await
            .map(|link| link.url)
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
}
