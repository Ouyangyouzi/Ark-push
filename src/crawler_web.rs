//! 爬虫影院：不落盘的临时浏览 + 直接播放。
//!
//! 只使用现有爬虫（作者页/文章页解析 + 防风控请求），所有列表、解析结果和封面都只放内存缓存；
//! 重启后重新抓取。视频由 `/api/crawler-web/stream` 带爬虫的 Cookie/UA/Referer 代理给浏览器，
//! m3u8 会重写分片/密钥 URI，mp4 透传 Range。

use crate::crawlers::{parse_first_content_image, CrawlerPost};
use crate::server::AppState;
use axum::body::{Body, Bytes};
use axum::extract::{Query, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use futures::StreamExt;
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

const DEFAULT_PORT: u16 = 5867;
pub const PAGE_HTML: &str = include_str!("../ui/crawler-web.html");

pub fn port() -> u16 {
    std::env::var("CRAWLER_WEB_PORT")
        .ok()
        .and_then(|s| s.trim().parse::<u16>().ok())
        .filter(|p| *p > 0)
        .unwrap_or(DEFAULT_PORT)
}

#[derive(Default)]
struct WebCache {
    manual_authors: parking_lot::Mutex<Vec<Value>>,
    author_names: parking_lot::RwLock<HashMap<String, String>>,
    posts: parking_lot::RwLock<HashMap<String, (Instant, Value)>>,
    media: parking_lot::RwLock<HashMap<String, (Instant, Value)>>,
    /// 同一作者/同一批文章里所有图片 URL 的出现次数，用于剔除全站重复横幅。
    image_freq: parking_lot::RwLock<HashMap<String, (Instant, HashMap<String, String>)>>,
}

fn cache() -> &'static WebCache {
    static CACHE: OnceLock<WebCache> = OnceLock::new();
    CACHE.get_or_init(WebCache::default)
}

fn setting_bool(st: &AppState, key: &str, default: bool) -> bool {
    st.state.get_bool(key, Some(default)).unwrap_or(default)
}

fn setting_i64(st: &AppState, key: &str, default: i64) -> i64 {
    st.state
        .get_setting(key, json!(default))
        .as_i64()
        .unwrap_or(default)
}

fn cache_ttl(st: &AppState) -> Duration {
    let mins = setting_i64(st, "crawler_web_cache_ttl_min", 15).clamp(1, 240) as u64;
    Duration::from_secs(mins * 60)
}

fn enabled(st: &AppState) -> bool {
    setting_bool(st, "crawler_web_enabled", true)
}

fn config_json(st: &AppState) -> Value {
    json!({
        "ok": true,
        "enabled": enabled(st),
        "title": st.state.get_str("crawler_web_title", "爬虫影院"),
        "only_video": setting_bool(st, "crawler_web_only_video", true),
        "autoplay": setting_bool(st, "crawler_web_autoplay", true),
        "prefer_resolution": st.state.get_str("crawler_web_prefer_resolution", ""),
        "cache_ttl_min": setting_i64(st, "crawler_web_cache_ttl_min", 15).clamp(1, 240),
        "poster_ratio": st.state.get_str("crawler_web_poster_ratio", "2:3"),
        "port": port(),
    })
}

fn disabled_response() -> Response {
    (
        StatusCode::FORBIDDEN,
        Json(json!({"ok": false, "error": "爬虫影院未启用，请在「增强功能 → 爬虫影院」打开开关"})),
    )
        .into_response()
}

fn json_ok(v: Value) -> Response {
    Json(v).into_response()
}

fn json_err(status: StatusCode, msg: impl Into<String>) -> Response {
    (status, Json(json!({"ok": false, "error": msg.into()}))).into_response()
}

fn author_key(crawler_id: &str, url: &str) -> String {
    format!("{}|{}", crawler_id.trim(), url.trim())
}

fn site_origin(entry: &crate::crawlers::CrawlerEntry) -> String {
    let site = entry.manifest.site.trim();
    if !site.is_empty() {
        return site.trim_end_matches('/').to_string();
    }
    let s = entry.manifest.search.site.trim();
    if !s.is_empty() {
        return s.trim_end_matches('/').to_string();
    }
    entry.manifest.url.author_url.trim()
        .split('/')
        .take(3)
        .collect::<Vec<_>>()
        .join("/")
}

fn authors_list(st: &AppState) -> Vec<Value> {
    let mut out: Vec<Value> = Vec::new();
    // 每个已启用爬虫的「全部内容」入口（不依赖订阅）
    for entry in st.crawlers.list().into_iter().filter(|e| e.manifest.enabled) {
        let origin = site_origin(&entry);
        if origin.is_empty() { continue; }
        let key = author_key(&entry.manifest.id, &origin);
        out.push(json!({
            "id": key,
            "name": entry.manifest.name,
            "url": origin,
            "crawler_id": entry.manifest.id,
            "source": "all",
            "avatar": "",
            "post_count": 0,
        }));
    }
    let mut seen: HashSet<String> = HashSet::new();
    for sub in st.subscriptions.list() {
        if sub.source.eq_ignore_ascii_case("search") || sub.author_url.trim().is_empty() {
            continue;
        }
        let key = author_key(&sub.crawler_id, &sub.author_url);
        if !seen.insert(key.clone()) {
            continue;
        }
        let name = if !sub.author_name.trim().is_empty() {
            sub.author_name.trim().to_string()
        } else if !sub.title.trim().is_empty() {
            sub.title.trim().to_string()
        } else {
            sub.author_id.clone()
        };
        out.push(json!({
            "id": key,
            "name": name,
            "url": sub.author_url,
            "crawler_id": sub.crawler_id,
            "source": "subscription",
            "post_count": 0,
        }));
    }
    for a in cache().manual_authors.lock().iter() {
        let cid = a.get("crawler_id").and_then(Value::as_str).unwrap_or("");
        let url = a.get("url").and_then(Value::as_str).unwrap_or("");
        let key = author_key(cid, url);
        if seen.insert(key.clone()) {
            let mut item = a.clone();
            item["id"] = json!(key);
            item["source"] = json!("manual");
            out.push(item);
        }
    }
    let names = cache().author_names.read();
    for item in out.iter_mut() {
        let key = item.get("id").and_then(Value::as_str).unwrap_or("").to_string();
        if let Some(n) = names.get(&key) {
            if !n.trim().is_empty() {
                item["name"] = json!(n);
            }
        }
    }
    out.sort_by(|a, b| {
        let an = a.get("name").and_then(Value::as_str).unwrap_or("").to_lowercase();
        let bn = b.get("name").and_then(Value::as_str).unwrap_or("").to_lowercase();
        an.cmp(&bn)
    });
    out
}

async fn config_handler(State(st): State<Arc<AppState>>) -> Response {
    json_ok(config_json(&st))
}

async fn crawlers_handler(State(st): State<Arc<AppState>>) -> Response {
    let items: Vec<Value> = st
        .crawlers
        .list()
        .into_iter()
        .filter(|e| e.manifest.enabled)
        .map(|e| {
            json!({
                "id": e.manifest.id,
                "name": e.manifest.name,
                "site": e.manifest.site,
            })
        })
        .collect();
    json_ok(json!({"ok": true, "items": items}))
}

async fn authors_get(State(st): State<Arc<AppState>>) -> Response {
    if !enabled(&st) {
        return disabled_response();
    }
    json_ok(json!({"ok": true, "items": authors_list(&st)}))
}

async fn authors_post(State(st): State<Arc<AppState>>, body: Bytes) -> Response {
    if !enabled(&st) {
        return disabled_response();
    }
    let v: Value = serde_json::from_slice(&body).unwrap_or_else(|_| json!({}));
    let raw_url = v.get("url").and_then(Value::as_str).unwrap_or("").trim().to_string();
    let crawler_id = v.get("crawler_id").and_then(Value::as_str).unwrap_or("").trim().to_string();
    if raw_url.is_empty() {
        return json_err(StatusCode::BAD_REQUEST, "缺少作者主页链接");
    }
    let (entry, resolved) = match st.crawlers.resolve_for_request(&raw_url, &crawler_id) {
        Ok(x) => x,
        Err(e) => return json_err(StatusCode::BAD_REQUEST, e),
    };
    let canonical = resolved.author_url.clone();
    let key = author_key(&entry.manifest.id, &canonical);
    let mut list = cache().manual_authors.lock();
    if !list.iter().any(|a| {
        a.get("url").and_then(Value::as_str) == Some(canonical.as_str())
            && a.get("crawler_id").and_then(Value::as_str) == Some(entry.manifest.id.as_str())
    }) {
        list.push(json!({
            "id": key,
            "name": resolved.author_id.clone(),
            "url": canonical,
            "crawler_id": entry.manifest.id,
            "source": "manual",
            "post_count": 0,
        }));
    }
    json_ok(json!({
        "ok": true,
        "author": {
            "id": key,
            "name": resolved.author_id,
            "url": canonical,
            "crawler_id": entry.manifest.id,
            "source": "manual",
        }
    }))
}

async fn posts_handler(
    State(st): State<Arc<AppState>>,
    Query(q): Query<HashMap<String, String>>,
) -> Response {
    if !enabled(&st) {
        return disabled_response();
    }
    let crawler_id = q.get("crawler_id").cloned().unwrap_or_default();
    let author_url = q.get("author_url").cloned().unwrap_or_default();
    let refresh = q
        .get("refresh")
        .map(|s| matches!(s.as_str(), "1" | "true" | "yes" | "on"))
        .unwrap_or(false);
    if author_url.trim().is_empty() {
        return json_err(StatusCode::BAD_REQUEST, "缺少 author_url");
    }
    // 「全部内容」入口：不依赖 url.match，直接读取爬虫站点列表页。
    let is_all_site = !crawler_id.trim().is_empty()
        && st.crawlers.get(crawler_id.trim()).map(|e| site_origin(&e) == author_url.trim().trim_end_matches('/')).unwrap_or(false);
    let (entry, resolved) = if is_all_site {
        let e = st.crawlers.get(crawler_id.trim()).filter(|e| e.manifest.enabled)
            .unwrap_or_else(|| st.crawlers.list().into_iter().find(|e| e.manifest.enabled).unwrap());
        let origin = author_url.trim().trim_end_matches('/').to_string();
        let mut vars: HashMap<String, String> = HashMap::new();
        vars.insert("origin".into(), origin.clone());
        vars.insert("host".into(), url::Url::parse(&origin).ok().and_then(|u| u.host_str().map(str::to_string)).unwrap_or_default());
        vars.insert("base".into(), origin.clone());
        vars.insert("author_id".into(), "all".to_string());
        vars.insert("author_url".into(), origin.clone());
        vars.insert("page".into(), "1".to_string());
        vars.insert("next_page".into(), "2".to_string());
        let r = crate::crawlers::ResolvedUrl {
            raw: origin.clone(), origin: origin.clone(),
            host: vars.get("host").cloned().unwrap_or_default(),
            author_id: "all".into(), author_url: origin.clone(), vars, keyword: String::new(),
        };
        (e, r)
    } else {
        match st.crawlers.resolve_for_subscription(&crawler_id, &author_url) {
            Ok(x) => x,
            Err(e) => return json_err(StatusCode::BAD_REQUEST, e),
        }
    };
    let key = author_key(&entry.manifest.id, &resolved.author_url);
    let ttl = cache_ttl(&st);
    if !refresh {
        if let Some((at, val)) = cache().posts.read().get(&key).cloned() {
            if at.elapsed() < ttl {
                return json_ok(val);
            }
        }
    }
    if is_all_site {
        let max_pages = q.get("pages").and_then(|s| s.parse::<u32>().ok()).unwrap_or(24);
        let (author_name, posts) = match st.crawlers.fetch_site_posts_paced(&entry, &resolved.author_url, max_pages).await {
            Ok(x) => x,
            Err(e) => return json_err(StatusCode::BAD_GATEWAY, e),
        };
        let key = author_key(&entry.manifest.id, &resolved.author_url);
        let name = if author_name.trim().is_empty() { entry.manifest.name.clone() } else { author_name };
        cache().author_names.write().insert(key.clone(), name.clone());
        let items: Vec<Value> = posts.iter().enumerate().map(|(i, p)| post_json(p, i)).collect();
        let out = json!({
            "ok": true,
            "author": { "id": key, "name": name, "url": resolved.author_url, "crawler_id": entry.manifest.id, "source": "all" },
            "posts": items,
            "total": items.len(),
            "cached": false,
            "mode": "all",
        });
        {
            let mut map = cache().posts.write();
            map.retain(|_, (at, _)| at.elapsed() < ttl);
            map.insert(key, (Instant::now(), out.clone()));
        }
        return json_ok(out);
    }
    let (author_name, posts) = match st.crawlers.fetch_all_posts_paced(&entry, &resolved).await {
        Ok(x) => x,
        Err(e) => return json_err(StatusCode::BAD_GATEWAY, e),
    };
    let first_html_for_avatar = st.crawlers.fetch_text_paced(&entry, &resolved.author_url, "作者主页").await.unwrap_or(None).unwrap_or_default();
    let name = if author_name.trim().is_empty() {
        resolved.author_id.clone()
    } else {
        author_name
    };
    let avatar = parse_first_content_image(&first_html_for_avatar, &resolved.author_url);
    cache()
        .author_names
        .write()
        .insert(key.clone(), name.clone());
    let items: Vec<Value> = posts
        .iter()
        .enumerate()
        .map(|(i, p)| post_json(p, i))
        .collect();
    let out = json!({
        "ok": true,
        "author": {
            "id": key,
            "name": name,
            "url": resolved.author_url,
            "crawler_id": entry.manifest.id,
        },
        "posts": items,
        "total": items.len(),
        "cached": false,
    });
    {
        let mut map = cache().posts.write();
        map.retain(|_, (at, _)| at.elapsed() < ttl);
        map.insert(key, (Instant::now(), out.clone()));
    }
    json_ok(out)
}

fn post_json(p: &CrawlerPost, index: usize) -> Value {
    json!({
        "id": p.id,
        "url": p.url,
        "title": p.title,
        "date": p.date,
        "order": index + 1,
        "cover_url": "",
    })
}

fn media_cache_key(crawler_id: &str, post_url: &str) -> String {
    format!("{}|{}", crawler_id.trim(), post_url.trim())
}

async fn resolve_media(
    st: &Arc<AppState>,
    crawler_id: &str,
    post_url: &str,
    refresh: bool,
) -> Result<Option<Value>, String> {
    let key = media_cache_key(crawler_id, post_url);
    let ttl = cache_ttl(st);
    if !refresh {
        if let Some((at, val)) = cache().media.read().get(&key).cloned() {
            if at.elapsed() < ttl {
                return Ok(Some(val));
            }
        }
    }
    let entry = st
        .crawlers
        .entry_for_url_or_id(crawler_id, post_url)
        .ok_or_else(|| "未找到匹配该文章页的爬虫".to_string())?;
    let prefer = st.state.get_str("crawler_web_prefer_resolution", "");
    let previous_cover = if !refresh {
        cache().media.read().get(&key).and_then(|(_, v)| v.get("cover_url").and_then(Value::as_str).map(str::to_string)).unwrap_or_default()
    } else {
        String::new()
    };
    let media = st
        .crawlers
        .fetch_article_media_best_effort(&entry, post_url, &prefer)
        .await?;
    let Some(media) = media else {
        let val = json!({
            "ok": true,
            "has_video": false,
            "video_url": "",
            "title": "",
            "cover_url": "",
            "image_candidates": [],
            "post_url": post_url,
            "crawler_id": entry.manifest.id,
        });
        {
            let mut map = cache().media.write();
            map.retain(|_, (at, _)| at.elapsed() < ttl);
            map.insert(key, (Instant::now(), val.clone()));
        }
        return Ok(Some(val));
    };
    let cover_url = if media.cover_url.is_empty() { previous_cover } else { media.cover_url };
    if cover_url.to_ascii_lowercase().contains(".m3u8") || cover_url.to_ascii_lowercase().contains(".mp4") {
        // 视频直链不是海报，忽略
        let val = json!({
            "ok": true,
            "has_video": !media.video_url.is_empty(),
            "video_url": media.video_url,
            "title": media.title,
            "cover_url": "",
            "image_candidates": media.image_candidates,
            "post_url": post_url,
            "referer": post_url,
            "crawler_id": entry.manifest.id,
            "is_hls": media.video_url.to_ascii_lowercase().contains(".m3u8"),
        });
        {
            let mut map = cache().media.write();
            map.retain(|_, (at, _)| at.elapsed() < ttl);
            map.insert(key, (Instant::now(), val.clone()));
        }
        return Ok(Some(val));
    }
    let has_video = !media.video_url.is_empty();
    let is_hls = media.video_url.to_ascii_lowercase().contains(".m3u8");
    let val = json!({
        "ok": true,
        "has_video": has_video,
        "video_url": media.video_url,
        "title": media.title,
        "cover_url": cover_url,
        "image_candidates": media.image_candidates,
        "post_url": post_url,
        "referer": post_url,
        "crawler_id": entry.manifest.id,
        "is_hls": is_hls,
    });
    {
        let mut map = cache().media.write();
        map.retain(|_, (at, _)| at.elapsed() < ttl);
        map.insert(key, (Instant::now(), val.clone()));
    }
    Ok(Some(val))
}

fn record_and_pick_poster(author_key: &str, post_url: &str, candidates: &[String]) -> String {
    let ttl = Duration::from_secs(3600);
    let mut freq = cache().image_freq.write();
    let entry = freq.entry(author_key.to_string()).or_insert_with(|| (Instant::now(), HashMap::new()));
    let (at, seen_posts) = (&mut entry.0, &mut entry.1);
    if at.elapsed() > ttl {
        *at = Instant::now();
        seen_posts.clear();
    }
    let mut local_rank: HashMap<String, usize> = HashMap::new();
    let mut local_idx = 0usize;
    let mut first_seen_in_this_post: HashSet<String> = HashSet::new();
    for u in candidates {
        if first_seen_in_this_post.insert(u.clone()) {
            local_idx += 1;
            local_rank.insert(u.clone(), local_idx);
            seen_posts.entry(u.clone()).or_insert_with(|| post_url.to_string());
        }
    }
    let is_video = |u: &String| {
        let low = u.to_ascii_lowercase();
        low.contains(".m3u8") || low.contains(".mp4")
    };
    // 首篇：取第一张内容图。后续文章：跳过已在別的文章出现过的全站横幅/广告，取首张未出现过的内容图。
    let best = candidates.iter().find(|u| {
        !is_video(u) && local_rank.get(*u).copied().unwrap_or(99) == 1
            && seen_posts.get(*u).map(|s| s == post_url).unwrap_or(true)
    }).or_else(|| candidates.iter().find(|u| {
        !is_video(u) && seen_posts.get(*u).map(|s| s == post_url).unwrap_or(true)
    })).or_else(|| candidates.iter().find(|u| !is_video(u)));
    best.cloned().unwrap_or_default()
}

fn author_scope_key(crawler_id: &str, author_url: &str) -> String {
    // 同一作者/同一批文章共用去重桶；首页「全部内容」按爬虫分桶。
    let base = author_url.split("/archives/").next().unwrap_or(author_url);
    author_key(crawler_id, base)
}

async fn check_handler(
    State(st): State<Arc<AppState>>,
    Query(q): Query<HashMap<String, String>>,
) -> Response {
    if !enabled(&st) {
        return disabled_response();
    }
    let crawler_id = q.get("crawler_id").cloned().unwrap_or_default();
    let post_url = q.get("post_url").cloned().unwrap_or_default();
    if post_url.trim().is_empty() {
        return json_err(StatusCode::BAD_REQUEST, "缺少 post_url");
    }
    match resolve_media(&st, &crawler_id, &post_url, false).await {
        Ok(Some(mut v)) => {
            let scope = q.get("author_url").map(|s| s.as_str()).unwrap_or("");
            let scope_key = if scope.trim().is_empty() {
                author_scope_key(&crawler_id, &post_url)
            } else {
                author_scope_key(&crawler_id, scope)
            };
            if let Some(cands) = v.get("image_candidates").and_then(Value::as_array) {
                let urls: Vec<String> = cands.iter().filter_map(|x| x.as_str().map(str::to_string)).collect();
                if !urls.is_empty() {
                    let picked = record_and_pick_poster(&scope_key, &post_url, &urls);
                    if !picked.is_empty() {
                        v["cover_url"] = json!(picked);
                    }
                }
            }
            json_ok(v)
        }
        Ok(None) => json_ok(json!({"ok": true, "has_video": false, "video_url": "", "cover_url": ""})),
        Err(e) => json_err(StatusCode::BAD_GATEWAY, e),
    }
}

async fn media_handler(
    State(st): State<Arc<AppState>>,
    Query(q): Query<HashMap<String, String>>,
) -> Response {
    if !enabled(&st) {
        return disabled_response();
    }
    let crawler_id = q.get("crawler_id").cloned().unwrap_or_default();
    let post_url = q.get("post_url").cloned().unwrap_or_default();
    let refresh = q
        .get("refresh")
        .map(|s| matches!(s.as_str(), "1" | "true" | "yes" | "on"))
        .unwrap_or(false);
    if post_url.trim().is_empty() {
        return json_err(StatusCode::BAD_REQUEST, "缺少 post_url");
    }
    match resolve_media(&st, &crawler_id, &post_url, refresh).await {
        Ok(Some(v)) => json_ok(v),
        Ok(None) => json_ok(json!({"ok": true, "has_video": false})),
        Err(e) => json_err(StatusCode::BAD_GATEWAY, e),
    }
}

fn proxy_stream_url(url: &str, crawler_id: &str, referer: &str) -> String {
    format!(
        "/api/crawler-web/stream?url={}&crawler_id={}&referer={}",
        urlencoding::encode(url),
        urlencoding::encode(crawler_id),
        urlencoding::encode(referer)
    )
}

fn rewrite_playlist(text: &str, base_url: &str, crawler_id: &str, referer: &str) -> String {
    let uri_re = regex::Regex::new(r#"URI="([^"]+)""#).ok();
    let uri_single_re = regex::Regex::new(r#"URI='([^']+)'"#).ok();
    let mut out = String::with_capacity(text.len() + 256);
    for raw_line in text.lines() {
        let line = raw_line.trim();
        if line.is_empty() {
            out.push('\n');
            continue;
        }
        if line.starts_with('#') {
            let mut replaced = line.to_string();
            for re in [uri_re.as_ref(), uri_single_re.as_ref()].into_iter().flatten() {
                replaced = re
                    .replace_all(&replaced, |caps: &regex::Captures| {
                        let raw = caps.get(1).map(|m| m.as_str()).unwrap_or("");
                        let abs = resolve_url(base_url, raw);
                        let proxied = proxy_stream_url(&abs, crawler_id, referer);
                        if caps.get(0).map(|m| m.as_str()).unwrap_or("").starts_with("URI='") {
                            format!("URI='{}'", proxied)
                        } else {
                            format!("URI=\"{}\"", proxied)
                        }
                    })
                    .to_string();
            }
            out.push_str(&replaced);
            out.push('\n');
            continue;
        }
        let abs = resolve_url(base_url, line);
        out.push_str(&proxy_stream_url(&abs, crawler_id, referer));
        out.push('\n');
    }
    out
}

fn resolve_url(base: &str, raw: &str) -> String {
    let raw = raw.trim();
    if raw.starts_with("http://") || raw.starts_with("https://") {
        return raw.to_string();
    }
    url::Url::parse(base)
        .ok()
        .and_then(|b| b.join(raw).ok())
        .map(|u| u.to_string())
        .unwrap_or_else(|| raw.to_string())
}

async fn stream_handler(
    State(st): State<Arc<AppState>>,
    Query(q): Query<HashMap<String, String>>,
    headers: HeaderMap,
) -> Response {
    if !enabled(&st) {
        return disabled_response();
    }
    let url = q.get("url").cloned().unwrap_or_default();
    let crawler_id = q.get("crawler_id").cloned().unwrap_or_default();
    let referer = q.get("referer").cloned().unwrap_or_default();
    if url.trim().is_empty() {
        return json_err(StatusCode::BAD_REQUEST, "缺少 url");
    }
    let range = headers
        .get(header::RANGE)
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    let resp = match st
        .crawlers
        .open_upstream(&crawler_id, &url, &referer, range.as_deref())
        .await
    {
        Ok(r) => r,
        Err(e) => return json_err(StatusCode::BAD_GATEWAY, e),
    };
    let status = resp.status();
    if !status.is_success() {
        return json_err(
            StatusCode::BAD_GATEWAY,
            format!("上游返回 HTTP {}", status.as_u16()),
        );
    }
    let final_url = resp.url().to_string();
    let ctype = resp
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_ascii_lowercase();
    let is_m3u8 = ctype.contains("mpegurl")
        || ctype.contains("x-mpegurl")
        || final_url.to_ascii_lowercase().contains(".m3u8")
        || url.to_ascii_lowercase().contains(".m3u8");
    if is_m3u8 {
        let bytes = match resp.bytes().await {
            Ok(b) => b,
            Err(e) => return json_err(StatusCode::BAD_GATEWAY, format!("读取播放列表失败：{e}")),
        };
        if bytes.len() > 8 * 1024 * 1024 {
            return json_err(StatusCode::BAD_GATEWAY, "播放列表过大");
        }
        let text = String::from_utf8_lossy(&bytes);
        if !text.contains("#EXTM3U") && !text.contains("#EXTINF") {
            // 不是播放列表：按原样透传
            return (
                StatusCode::OK,
                [(header::CONTENT_TYPE, "application/octet-stream")],
                Body::from(bytes),
            )
                .into_response();
        }
        let rewritten = rewrite_playlist(&text, &final_url, &crawler_id, &referer);
        return (
            StatusCode::OK,
            [
                (header::CONTENT_TYPE, "application/vnd.apple.mpegurl".to_string()),
                (header::CACHE_CONTROL, "no-store".to_string()),
            ],
            Body::from(rewritten),
        )
            .into_response();
    }
    let mut builder = Response::builder().status(status);
    for (name, value) in [
        (header::CONTENT_TYPE, resp.headers().get(header::CONTENT_TYPE).cloned()),
        (header::CONTENT_LENGTH, resp.headers().get(header::CONTENT_LENGTH).cloned()),
        (header::CONTENT_RANGE, resp.headers().get(header::CONTENT_RANGE).cloned()),
        (header::ACCEPT_RANGES, resp.headers().get(header::ACCEPT_RANGES).cloned()),
    ] {
        if let Some(v) = value {
            builder = builder.header(name, v);
        }
    }
    builder = builder.header(header::CACHE_CONTROL, "no-store");
    let stream = resp.bytes_stream().map(|r| r.map_err(std::io::Error::other));
    builder
        .body(Body::from_stream(stream))
        .unwrap_or_else(|_| StatusCode::BAD_GATEWAY.into_response())
}

async fn cover_handler(
    State(st): State<Arc<AppState>>,
    Query(q): Query<HashMap<String, String>>,
) -> Response {
    if !enabled(&st) {
        return disabled_response();
    }
    let url = q.get("url").cloned().unwrap_or_default();
    let crawler_id = q.get("crawler_id").cloned().unwrap_or_default();
    let referer = q.get("referer").cloned().unwrap_or_default();
    if url.trim().is_empty() {
        return json_err(StatusCode::BAD_REQUEST, "缺少 url");
    }
    let resp = match st
        .crawlers
        .open_upstream(&crawler_id, &url, &referer, None)
        .await
    {
        Ok(r) => r,
        Err(e) => return json_err(StatusCode::BAD_GATEWAY, e),
    };
    if !resp.status().is_success() {
        return json_err(StatusCode::BAD_GATEWAY, "封面加载失败");
    }
    let ctype = resp
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("image/jpeg")
        .to_string();
    let bytes = match resp.bytes().await {
        Ok(b) => b,
        Err(_) => return json_err(StatusCode::BAD_GATEWAY, "封面读取失败"),
    };
    (
        StatusCode::OK,
        [
            (header::CONTENT_TYPE, ctype),
            (header::CACHE_CONTROL, "public, max-age=3600".to_string()),
        ],
        Body::from(bytes),
    )
        .into_response()
}

async fn page_handler() -> Response {
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "text/html; charset=utf-8")],
        PAGE_HTML,
    )
        .into_response()
}

async fn hls_handler(State(st): State<Arc<AppState>>) -> Response {
    let path = std::path::Path::new(&st.cfg.ui_dir).join("hls.min.js");
    match tokio::fs::read(&path).await {
        Ok(bytes) => (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "application/javascript; charset=utf-8")],
            Body::from(bytes),
        )
            .into_response(),
        Err(_) => StatusCode::NOT_FOUND.into_response(),
    }
}

pub fn api_router() -> Router<Arc<AppState>> {
    Router::new()
        .route("/api/crawler-web/config", get(config_handler))
        .route("/api/crawler-web/crawlers", get(crawlers_handler))
        .route("/api/crawler-web/authors", get(authors_get).post(authors_post))
        .route("/api/crawler-web/posts", get(posts_handler))
        .route("/api/crawler-web/check", get(check_handler))
        .route("/api/crawler-web/media", get(media_handler))
        .route("/api/crawler-web/stream", get(stream_handler).head(stream_handler))
        .route("/api/crawler-web/cover", get(cover_handler))
}

pub fn router(st: Arc<AppState>) -> Router {
    Router::new()
        .route("/", get(page_handler))
        .route("/crawler-web", get(page_handler))
        .route("/hls.js", get(hls_handler))
        .merge(api_router())
        .with_state(st)
}

pub fn spawn(st: Arc<AppState>) {
    let port = port();
    tokio::spawn(async move {
        let addr = format!("0.0.0.0:{port}");
        match tokio::net::TcpListener::bind(&addr).await {
            Ok(listener) => {
                tracing::info!("爬虫影院预览端口监听 http://{addr}/");
                if let Err(e) = axum::serve(listener, router(st.clone())).await {
                    tracing::warn!("爬虫影院服务异常退出: {e}");
                }
            }
            Err(e) => {
                tracing::warn!("爬虫影院端口 {port} 绑定失败（可设置 CRAWLER_WEB_PORT 换端口）: {e}");
            }
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crawlers::parse_article_cover;

    #[test]
    fn rewrites_playlist_segments_and_key_uris() {
        let src = "#EXTM3U\n#EXT-X-KEY:METHOD=AES-128,URI=\"/key.bin\"\n#EXTINF:6.0,\nseg-1.ts\n#EXTINF:6.0,\nhttps://cdn.example.com/seg-2.ts\n#EXT-X-ENDLIST\n";
        let out = rewrite_playlist(src, "https://site.example.com/media/video/playlist.m3u8", "mock", "https://site.example.com/post/1/");
        assert!(out.contains("URI=\"/api/crawler-web/stream?url=https%3A%2F%2Fsite.example.com%2Fkey.bin&crawler_id=mock&referer=https%3A%2F%2Fsite.example.com%2Fpost%2F1%2F\""));
        assert!(out.contains("url=https%3A%2F%2Fsite.example.com%2Fmedia%2Fvideo%2Fseg-1.ts"));
        assert!(out.contains("url=https%3A%2F%2Fcdn.example.com%2Fseg-2.ts"));
        assert!(out.contains("#EXT-X-ENDLIST"));
    }

    #[test]
    fn resolves_relative_and_absolute_urls() {
        let base = "https://site.example.com/media/video/playlist.m3u8";
        assert_eq!(resolve_url(base, "seg.ts"), "https://site.example.com/media/video/seg.ts");
        assert_eq!(resolve_url(base, "../key.bin"), "https://site.example.com/media/key.bin");
        assert_eq!(resolve_url(base, "https://cdn.example.com/a.ts"), "https://cdn.example.com/a.ts");
    }

    #[test]
    fn parses_first_image_and_skips_ads() {
        let html = r#"<html><head><meta property="og:image" content="/img/ad-banner.jpg"></head><body>
          <img src="/img/favicon.png"><img data-src="/img/poster1.jpg"><img src="/img/poster2.jpg">
          <video poster="/img/video-poster.jpg" src="/v.mp4"></video></body></html>"#;
        let base = "https://site.example.com/post/1/";
        assert_eq!(parse_first_content_image(html, base), "https://site.example.com/img/poster1.jpg");
        let html2 = r#"<html><head><meta property="og:image" content="https://cdn.example.com/og-cover.jpg"></head><body><img src="/img/a.jpg"></body></html>"#;
        assert_eq!(parse_first_content_image(html2, base), "https://cdn.example.com/og-cover.jpg");
    }

    #[test]
    fn parses_common_cover_meta_tags() {
        let html = r#"<html><head><meta content="https://img.example.com/a.jpg?x=1&amp;y=2" property="og:image"></head></html>"#;
        assert_eq!(parse_article_cover(html), "https://img.example.com/a.jpg?x=1&y=2");
        let html2 = r#"<video poster="/poster.jpg" src="/a.mp4"></video>"#;
        assert_eq!(parse_article_cover(html2), "/poster.jpg");
        assert_eq!(parse_article_cover("<html></html>"), "");
    }
}

#[cfg(test)]
mod poster_tests {
    use super::*;

    #[test]
    fn skips_sitewide_repeated_banner_across_posts() {
        cache().image_freq.write().clear();
        let scope = "test|https://site.example.com/author/1/";
        let banner = "https://site.example.com/img/hjw-banner.jpg".to_string();
        for i in 1..=3 {
            let unique = format!("https://site.example.com/img/post-{i}.jpg");
            let url = format!("https://site.example.com/archives/{i}/");
            let candidates = if i == 1 {
                vec![unique.clone(), banner.clone()]
            } else {
                vec![banner.clone(), unique.clone()]
            };
            let picked = record_and_pick_poster(scope, &url, &candidates);
            assert_eq!(picked, unique);
        }
    }
}
