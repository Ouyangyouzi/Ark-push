use parking_lot::{Mutex, RwLock};
use rand::Rng;
use regex::Regex;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

const USER_AGENT: &str = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/159.0.0.0 Safari/537.36";
const FETCH_ATTEMPTS: usize = 3;
const FETCH_RETRY_DELAY_MS: u64 = 500;
const FETCH_RETRY_MAX_DELAY_MS: u64 = 8000;
/// 订阅后台检查 / 文章抓取在未配置 cooldown_secs 时的自动防风控基础间隔。
const AUTO_PACE_BASE_MS: u64 = 450;
const AUTO_PACE_JITTER_MS: u64 = 750;
const MAX_RETRY_AFTER_SECS: u64 = 60;

fn jitter_ms(max_inclusive: u64) -> u64 {
    if max_inclusive == 0 {
        return 0;
    }
    rand::thread_rng().gen_range(0..=max_inclusive)
}

fn retry_delay(attempt: usize, retry_after_secs: Option<u64>) -> Duration {
    if let Some(secs) = retry_after_secs {
        return Duration::from_secs(secs.clamp(1, MAX_RETRY_AFTER_SECS));
    }
    let exp = FETCH_RETRY_DELAY_MS.saturating_mul(1u64 << attempt.min(5));
    let base = exp.min(FETCH_RETRY_MAX_DELAY_MS);
    Duration::from_millis(base + jitter_ms((base / 2).min(1500)))
}

fn parse_retry_after(headers: &reqwest::header::HeaderMap) -> Option<u64> {
    let raw = headers
        .get(reqwest::header::RETRY_AFTER)
        .and_then(|v| v.to_str().ok())
        .map(str::trim)?;
    if raw.is_empty() {
        return None;
    }
    if let Ok(secs) = raw.parse::<u64>() {
        return Some(secs.clamp(1, MAX_RETRY_AFTER_SECS));
    }
    // 常见 HTTP-date 形式：尝试按 RFC 2822 解析（失败则忽略，退回指数退避）。
    if let Ok(dt) = chrono::DateTime::parse_from_rfc2822(raw) {
        let now = chrono::Utc::now();
        let secs = (dt.with_timezone(&chrono::Utc) - now).num_seconds();
        if secs > 0 {
            return Some((secs as u64).clamp(1, MAX_RETRY_AFTER_SECS));
        }
    }
    None
}

fn request_host_key(url: &str) -> Option<String> {
    url::Url::parse(url)
        .ok()
        .and_then(|u| u.host_str().map(|h| h.to_ascii_lowercase()))
        .filter(|h| !h.is_empty())
}

fn error_chain<E: std::error::Error + 'static>(err: &E) -> String {
    let mut parts: Vec<String> = Vec::new();
    let mut cur: Option<&(dyn std::error::Error + 'static)> = Some(err);
    while let Some(e) = cur {
        let text = e.to_string();
        if !text.is_empty() && !parts.iter().any(|p| p == &text) {
            parts.push(text);
        }
        cur = e.source();
    }
    if parts.is_empty() {
        "未知错误".to_string()
    } else {
        parts.join("：")
    }
}

fn default_schema() -> u32 {
    1
}
fn default_version() -> String {
    "1.0.0".to_string()
}
fn default_true() -> bool {
    true
}
fn default_page_url() -> String {
    "{author_url}page/{page}/".to_string()
}
fn default_page_start() -> u32 {
    2
}
fn default_max_pages() -> u32 {
    60
}
fn default_new_max_pages() -> u32 {
    30
}
fn default_id_group() -> String {
    "id".to_string()
}
fn default_url_group() -> String {
    "url".to_string()
}
fn default_title_group() -> String {
    "title".to_string()
}
fn default_name_group() -> String {
    "url".to_string()
}
fn default_min_length() -> usize {
    1
}
fn default_max_keywords() -> usize {
    8
}
fn default_trim_chars() -> String {
    "\"'“”‘’【】[]()（）《》<>·.,，。:：!！?？-_|/\\".to_string()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CrawlerManifest {
    #[serde(default = "default_schema")]
    pub schema: u32,
    #[serde(default)]
    pub id: String,
    #[serde(default)]
    pub name: String,
    #[serde(default = "default_version")]
    pub version: String,
    #[serde(default)]
    pub description: String,
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default)]
    pub url: CrawlerUrlConfig,
    #[serde(default)]
    pub headers: BTreeMap<String, String>,
    /// 站点根地址（用于设置面板展示，并作为 search.site 默认值）。
    #[serde(default)]
    pub site: String,
    /// 请求 Cookie（可选，用户手动配置）。
    #[serde(default)]
    pub cookie: String,
    /// 自定义 User-Agent（可选，留空使用默认浏览器 UA）。
    #[serde(default)]
    pub user_agent: String,
    /// 每次请求前冷却秒数（0 表示不等待）。
    #[serde(default)]
    pub cooldown_secs: u64,
    /// 同一爬虫最大并发请求数（0 使用默认防风控值 1，范围 1~16）。
    #[serde(default)]
    pub max_concurrency: u32,
    /// 是否覆盖全局失败重试次数。
    #[serde(default)]
    pub override_retries: bool,
    /// 覆盖时的总尝试次数（1~20）。
    #[serde(default)]
    pub retry_count: u32,
    /// 代理地址（可选；填 null 表示该爬虫不使用代理）。
    #[serde(default)]
    pub proxy: String,
    #[serde(default)]
    pub author_name: AuthorNameConfig,
    #[serde(default)]
    pub posts: PostsConfig,
    #[serde(default)]
    pub article: ArticleConfig,
    #[serde(default)]
    pub modes: Vec<CrawlerMode>,
    #[serde(default)]
    pub folder_match: FolderMatchConfig,
    /// 关键词搜索订阅配置（可选）；配置后「添加订阅 → 关键词订阅」可选择该爬虫。
    #[serde(default)]
    pub search: CrawlerSearchConfig,
}

impl Default for CrawlerManifest {
    fn default() -> Self {
        Self {
            schema: 1,
            id: String::new(),
            name: String::new(),
            version: default_version(),
            description: String::new(),
            enabled: true,
            url: CrawlerUrlConfig::default(),
            headers: BTreeMap::new(),
            site: String::new(),
            cookie: String::new(),
            user_agent: String::new(),
            cooldown_secs: 0,
            max_concurrency: 0,
            override_retries: false,
            retry_count: 0,
            proxy: String::new(),
            author_name: AuthorNameConfig::default(),
            posts: PostsConfig::default(),
            article: ArticleConfig::default(),
            modes: Vec::new(),
            folder_match: FolderMatchConfig::default(),
            search: CrawlerSearchConfig::default(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CrawlerUrlConfig {
    #[serde(rename = "match", default)]
    pub match_regex: String,
    #[serde(default)]
    pub author_url: String,
    #[serde(default = "default_page_url")]
    pub page_url: String,
    #[serde(default = "default_page_start")]
    pub page_start: u32,
    #[serde(default = "default_max_pages")]
    pub max_pages: u32,
    #[serde(default = "default_new_max_pages")]
    pub new_max_pages: u32,
    #[serde(default)]
    pub next_page_regex: String,
}

impl Default for CrawlerUrlConfig {
    fn default() -> Self {
        Self {
            match_regex: String::new(),
            author_url: String::new(),
            page_url: default_page_url(),
            page_start: default_page_start(),
            max_pages: default_max_pages(),
            new_max_pages: default_new_max_pages(),
            next_page_regex: String::new(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct AuthorNameConfig {
    #[serde(default)]
    pub regexes: Vec<TextRegexRule>,
    #[serde(default)]
    pub fallback: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct TextRegexRule {
    #[serde(default)]
    pub regex: String,
    #[serde(default)]
    pub group: String,
    #[serde(default)]
    pub cut_before: Vec<String>,
    #[serde(default)]
    pub cut_after: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PostsConfig {
    #[serde(default)]
    pub item_regex: String,
    #[serde(default = "default_id_group")]
    pub id_group: String,
    #[serde(default)]
    pub id_regex: String,
    #[serde(default = "default_url_group")]
    pub url_group: String,
    #[serde(default)]
    pub url_template: String,
    #[serde(default = "default_title_group")]
    pub title_group: String,
    #[serde(default)]
    pub date_group: String,
}

impl Default for PostsConfig {
    fn default() -> Self {
        Self {
            item_regex: String::new(),
            id_group: default_id_group(),
            id_regex: String::new(),
            url_group: default_url_group(),
            url_template: String::new(),
            title_group: default_title_group(),
            date_group: String::new(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ArticleConfig {
    #[serde(default)]
    pub video_regexes: Vec<VideoRegexRule>,
    #[serde(default)]
    pub title_regex: String,
    #[serde(default = "default_title_group")]
    pub title_group: String,
    #[serde(default = "default_true")]
    pub require_m3u8: bool,
}

impl Default for ArticleConfig {
    fn default() -> Self {
        Self {
            video_regexes: Vec::new(),
            title_regex: String::new(),
            title_group: default_title_group(),
            require_m3u8: true,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VideoRegexRule {
    #[serde(default)]
    pub regex: String,
    #[serde(default = "default_name_group")]
    pub group: String,
    #[serde(default = "default_true")]
    pub js_unescape: bool,
    /// 固定分辨率标签（如 "1080p"）；同一文章页返回多档清晰度时用于选择保存分辨率。
    #[serde(default)]
    pub resolution: String,
    /// 从该正则的命名捕获组读取分辨率/清晰度（如 (?P<quality>\d+)）。
    #[serde(default)]
    pub resolution_group: String,
    /// true 时收集该正则的所有匹配（每个匹配视为一个清晰度候选），默认 false 只取第一个。
    #[serde(default)]
    pub all_matches: bool,
}

fn default_search_max_pages() -> u32 {
    10
}
fn default_search_new_max_pages() -> u32 {
    5
}
fn default_search_page_start() -> u32 {
    2
}

/// 关键词搜索订阅配置：用于「添加订阅 → 关键词订阅」，按关键词搜索网站并订阅搜索结果。
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CrawlerSearchConfig {
    /// 站点根地址（如 https://www.example.com），用于填充 `{origin}` / `{host}` / `{base}`；url 为完整绝对链接时可留空。
    #[serde(default)]
    pub site: String,
    /// 第 1 页搜索链接模板；必须包含 `{keyword}` 或 `{keyword_raw}`。
    #[serde(default)]
    pub url: String,
    /// 第 2 页起翻页模板；留空时若 `url` 含 `{page}` 则复用 `url`，否则只抓第 1 页。
    #[serde(default)]
    pub page_url: String,
    #[serde(default = "default_search_page_start")]
    pub page_start: u32,
    #[serde(default = "default_search_max_pages")]
    pub max_pages: u32,
    #[serde(default = "default_search_new_max_pages")]
    pub new_max_pages: u32,
    #[serde(default)]
    pub next_page_regex: String,
    /// 可选：搜索结果列表 HTML 与作者页不同时，单独指定列表项正则（分组字段沿用 posts）。
    #[serde(default)]
    pub item_regex: String,
}

impl Default for CrawlerSearchConfig {
    fn default() -> Self {
        Self {
            site: String::new(),
            url: String::new(),
            page_url: String::new(),
            page_start: default_search_page_start(),
            max_pages: default_search_max_pages(),
            new_max_pages: default_search_new_max_pages(),
            next_page_regex: String::new(),
            item_regex: String::new(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CrawlerMode {
    #[serde(default)]
    pub value: String,
    #[serde(default)]
    pub label: String,
    #[serde(default)]
    pub description: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct FolderMatchConfig {
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub rules: Vec<FolderRule>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FolderRule {
    #[serde(rename = "type", default)]
    pub kind: String,
    #[serde(default)]
    pub regex: String,
    #[serde(default)]
    pub group: String,
    #[serde(default)]
    pub all_matches: bool,
    #[serde(default)]
    pub cut_before: Vec<String>,
    #[serde(default)]
    pub cut_after: Vec<String>,
    #[serde(default)]
    pub strip_leading_regex: String,
    #[serde(default)]
    pub strip_trailing_regex: String,
    #[serde(default)]
    pub split_regex: String,
    #[serde(default = "default_trim_chars")]
    pub trim_chars: String,
    #[serde(default = "default_true")]
    pub collapse_whitespace: bool,
    #[serde(default)]
    pub lengths: Vec<usize>,
    #[serde(default = "default_min_length")]
    pub min_length: usize,
    #[serde(default = "default_max_keywords")]
    pub max_keywords: usize,
}

impl Default for FolderRule {
    fn default() -> Self {
        Self {
            kind: String::new(),
            regex: String::new(),
            group: String::new(),
            all_matches: false,
            cut_before: Vec::new(),
            cut_after: Vec::new(),
            strip_leading_regex: String::new(),
            strip_trailing_regex: String::new(),
            split_regex: String::new(),
            trim_chars: default_trim_chars(),
            collapse_whitespace: true,
            lengths: Vec::new(),
            min_length: default_min_length(),
            max_keywords: default_max_keywords(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct CrawlerEntry {
    pub manifest: CrawlerManifest,
    pub source_file: String,
    pub raw: String,
}

#[derive(Debug, Clone)]
pub struct ResolvedUrl {
    pub raw: String,
    pub origin: String,
    pub host: String,
    pub author_id: String,
    pub author_url: String,
    pub vars: HashMap<String, String>,
    /// 非空表示这是「关键词订阅」的搜索结果目标（值为关键词原文）。
    pub keyword: String,
}

#[derive(Debug, Clone)]
pub struct CrawlerPost {
    pub id: String,
    pub url: String,
    pub title: String,
    pub date: String,
}

#[derive(Debug, Clone)]
struct CrawlerLoadError {
    file: String,
    error: String,
}

#[derive(Default)]
struct CrawlerRegistry {
    entries: Vec<CrawlerEntry>,
    errors: Vec<CrawlerLoadError>,
}

pub struct CrawlerStore {
    dir: PathBuf,
    http: reqwest::Client,
    state: RwLock<CrawlerRegistry>,
    last_request: Mutex<HashMap<String, Instant>>,
    semaphores: RwLock<HashMap<String, std::sync::Arc<tokio::sync::Semaphore>>>,
    /// 站点下发的前端 SHA-256 工作量证明 Cookie（如海角网的 `hjv`），按站点 origin 缓存。
    pow_cookies: Mutex<HashMap<String, (String, i64)>>,
}

/// 解析 403 页面里的前端 PoW 挑战：`var c="<16 位十六进制>"` + `document.cookie="<name>="+n`，
/// 找到满足 `sha256("<c>:<n>").starts_with("000")` 的最小 n（浏览器里通常几十毫秒~几百毫秒）。
fn parse_pow_challenge(html: &str) -> Option<(String, String)> {
    let re_c = Regex::new(r#"var\s+c\s*=\s*\"([0-9a-fA-F]{8,64})\""#).ok()?;
    let re_cookie = Regex::new(r#"document\.cookie\s*=\s*\"([A-Za-z0-9_]+)\s*=\""#).ok()?;
    let c = re_c.captures(html)?.get(1)?.as_str().to_string();
    let name = re_cookie.captures(html)?.get(1)?.as_str().to_string();
    if c.is_empty() || name.is_empty() {
        return None;
    }
    Some((c, name))
}

fn solve_pow_cookie(challenge: &str, cookie_name: &str) -> Option<String> {
    use sha2::{Digest, Sha256};
    for n in 0..50_000_000u64 {
        let mut hasher = Sha256::new();
        hasher.update(format!("{challenge}:{n}").as_bytes());
        let digest = hasher.finalize();
        if digest[0] == 0 && digest[1] == 0 && (digest[2] >> 5) == 0 {
            return Some(format!("{cookie_name}={n}"));
        }
    }
    None
}

fn pow_origin(url: &str) -> Option<String> {
    let u = url::Url::parse(url).ok()?;
    if u.scheme() != "http" && u.scheme() != "https" {
        return None;
    }
    Some(format!("{}://{}", u.scheme(), u.host_str()?))
}

fn decode_html_entities(s: &str) -> String {
    s.replace("&amp;", "&")
        .replace("&quot;", "\"")
        .replace("&#039;", "'")
        .replace("&#39;", "'")
        .replace("&#x27;", "'")
        .replace("&apos;", "'")
        .replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&nbsp;", " ")
        .replace("&#8217;", "’")
        .replace("&#8216;", "‘")
        .replace("&#8220;", "“")
        .replace("&#8221;", "”")
        .replace("&#8211;", "–")
        .replace("&#8212;", "—")
        .replace("&#8230;", "…")
}

fn decode_js_url(raw: &str) -> String {
    let decoded = serde_json::from_str::<String>(&format!("\"{raw}\""))
        .unwrap_or_else(|_| raw.replace("\\/", "/"));
    decoded
        .replace("\\/", "/")
        .replace("\\u0026", "&")
        .replace("&amp;", "&")
}

fn origin_of(u: &url::Url) -> String {
    let mut out = format!("{}://{}", u.scheme(), u.host_str().unwrap_or(""));
    if let Some(port) = u.port() {
        out.push_str(&format!(":{port}"));
    }
    out
}

fn is_valid_placeholder_name(name: &str) -> bool {
    !name.is_empty()
        && !name.chars().next().map(|c| c.is_ascii_digit()).unwrap_or(true)
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_')
}

fn template_keys(tpl: &str) -> Result<Vec<String>, String> {
    let mut keys = Vec::new();
    let mut rest = tpl;
    while let Some(open) = rest.find('{') {
        let after = &rest[open + 1..];
        let Some(close) = after.find('}') else {
            return Err("模板中的 { 没有闭合".to_string());
        };
        let name = &after[..close];
        if !is_valid_placeholder_name(name) {
            return Err(format!("模板占位符 {{{name}}} 无效"));
        }
        if !keys.iter().any(|k| k == name) {
            keys.push(name.to_string());
        }
        rest = &after[close + 1..];
    }
    if rest.contains('}') {
        return Err("模板中存在多余的 }".to_string());
    }
    Ok(keys)
}

fn validate_template(tpl: &str, allowed: &HashSet<String>, label: &str) -> Result<Vec<String>, String> {
    let keys = template_keys(tpl).map_err(|e| format!("{label}: {e}"))?;
    let mut allowed_list: Vec<&str> = allowed.iter().map(|s| s.as_str()).collect();
    allowed_list.sort_unstable();
    for k in &keys {
        if !allowed.contains(k) {
            return Err(format!(
                "{label} 使用了未定义的占位符 {{{k}}}；可用占位符：{}",
                allowed_list.join(", ")
            ));
        }
    }
    Ok(keys)
}

fn expand_template(tpl: &str, vars: &HashMap<String, String>) -> Result<String, String> {
    let mut out = String::with_capacity(tpl.len() + 32);
    let mut rest = tpl;
    while let Some(open) = rest.find('{') {
        out.push_str(&rest[..open]);
        let after = &rest[open + 1..];
        let Some(close) = after.find('}') else {
            return Err("模板中的 { 没有闭合".to_string());
        };
        let name = &after[..close];
        if !is_valid_placeholder_name(name) {
            return Err(format!("模板占位符 {{{name}}} 无效"));
        }
        let val = vars
            .get(name)
            .ok_or_else(|| format!("模板占位符 {{{name}}} 未定义"))?;
        out.push_str(val);
        rest = &after[close + 1..];
    }
    if rest.contains('}') {
        return Err("模板中存在多余的 }".to_string());
    }
    out.push_str(rest);
    Ok(out)
}

fn regex_capture_names(re: &Regex) -> HashSet<String> {
    re.capture_names()
        .flatten()
        .map(|s| s.to_string())
        .collect()
}

fn group_exists(re: &Regex, group: &str) -> bool {
    let g = group.trim();
    if g.is_empty() {
        return true;
    }
    if let Ok(idx) = g.parse::<usize>() {
        return idx < re.captures_len();
    }
    re.capture_names().flatten().any(|n| n == g)
}

fn validate_group(re: &Regex, group: &str, label: &str) -> Result<(), String> {
    if group_exists(re, group) {
        Ok(())
    } else {
        let mut names: Vec<&str> = re.capture_names().flatten().collect();
        names.sort_unstable();
        Err(format!(
            "{label} 使用的捕获组 `{}` 不存在；正则命名捕获组有：{}",
            group.trim(),
            if names.is_empty() {
                "（无，请使用 (?P<名称>...)）".to_string()
            } else {
                names.join(", ")
            }
        ))
    }
}

fn extract_capture(caps: &regex::Captures, group: &str, defaults: &[&str]) -> Option<String> {
    let g = group.trim();
    if !g.is_empty() {
        if let Ok(idx) = g.parse::<usize>() {
            return caps.get(idx).map(|m| m.as_str().to_string());
        }
        return caps.name(g).map(|m| m.as_str().to_string());
    }
    for name in defaults {
        if let Some(m) = caps.name(name) {
            return Some(m.as_str().to_string());
        }
    }
    caps.get(1).map(|m| m.as_str().to_string())
}

fn apply_cut_markers(mut s: String, cut_before: &[String], cut_after: &[String]) -> String {
    for marker in cut_before {
        if marker.is_empty() {
            continue;
        }
        if let Some(pos) = s.find(marker.as_str()) {
            s.truncate(pos);
        }
    }
    for marker in cut_after {
        if marker.is_empty() {
            continue;
        }
        if let Some(pos) = s.find(marker.as_str()) {
            let next = s[pos + marker.len()..].to_string();
            s = next;
        }
    }
    s
}

fn validate_manifest(mut m: CrawlerManifest) -> Result<CrawlerManifest, String> {
    if m.schema != 1 {
        return Err(format!("不支持的爬虫 schema：{}（当前仅支持 1）", m.schema));
    }
    m.id = m.id.trim().to_ascii_lowercase();
    if m.id.is_empty() {
        return Err("缺少 id（小写字母/数字/下划线/连字符）".into());
    }
    if m.id.len() > 40
        || !m
            .id
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_' || c == '-')
    {
        return Err("id 只能包含小写字母、数字、下划线和连字符，长度 1~40".into());
    }
    m.name = m.name.trim().to_string();
    if m.name.is_empty() {
        return Err("缺少爬虫名称 name".into());
    }
    if m.name.chars().count() > 60 {
        return Err("name 不能超过 60 个字符".into());
    }
    if m.version.trim().is_empty() {
        m.version = default_version();
    }
    m.version = m.version.trim().to_string();
    m.description = m.description.trim().to_string();

    // ---- url ----
    let match_re = Regex::new(m.url.match_regex.trim())
        .map_err(|e| format!("url.match 正则无效：{e}"))?;
    let url_capture_names = regex_capture_names(&match_re);
    if !url_capture_names.contains("author_id") {
        return Err("url.match 必须包含命名捕获组 (?P<author_id>...)，用于提取作者 ID".into());
    }
    if m.url.author_url.trim().is_empty() {
        return Err("缺少 url.author_url（作者主页标准链接模板）".into());
    }
    let mut url_allowed: HashSet<String> = url_capture_names.iter().cloned().collect();
    for k in ["origin", "host", "base", "author_id"] {
        url_allowed.insert(k.to_string());
    }
    validate_template(m.url.author_url.trim(), &url_allowed, "url.author_url")?;
    let mut page_allowed = url_allowed.clone();
    for k in ["author_url", "page", "next_page"] {
        page_allowed.insert(k.to_string());
    }
    validate_template(m.url.page_url.trim(), &page_allowed, "url.page_url")?;
    if m.url.page_start == 0 || m.url.page_start > 20 {
        return Err("url.page_start 需在 1~20 之间".into());
    }
    m.url.max_pages = m.url.max_pages.clamp(1, 200);
    m.url.new_max_pages = m.url.new_max_pages.clamp(1, 200);
    let next_pat = m.url.next_page_regex.trim().to_string();
    if !next_pat.is_empty() {
        let sample = next_pat.replace("{next_page}", "2").replace("{page}", "2");
        Regex::new(&sample).map_err(|e| format!("url.next_page_regex 正则无效：{e}"))?;
    }
    m.url.match_regex = m.url.match_regex.trim().to_string();
    m.url.author_url = m.url.author_url.trim().to_string();
    m.url.page_url = m.url.page_url.trim().to_string();
    m.url.next_page_regex = next_pat;

    // ---- runtime settings ----
    m.site = m.site.trim().trim_end_matches('/').to_string();
    if m.site.is_empty() {
        m.site = m.search.site.trim().trim_end_matches('/').to_string();
    }
    if !m.site.is_empty() {
        let s = if m.site.starts_with("http://") || m.site.starts_with("https://") {
            m.site.clone()
        } else {
            format!("https://{}", m.site)
        };
        let u = url::Url::parse(&s).map_err(|_| format!("site 不是有效的网站地址：{}", m.site))?;
        if u.scheme() != "http" && u.scheme() != "https" {
            return Err("site 需为 http:// 或 https:// 网站地址".into());
        }
        m.site = origin_of(&u);
    }
    // 兼容旧文件：把 headers 里的 Cookie / User-Agent 迁移到独立设置字段
    let header_keys: Vec<String> = m
        .headers
        .keys()
        .filter(|k| {
            let lk = k.trim().to_ascii_lowercase();
            lk == "cookie" || lk == "user-agent"
        })
        .cloned()
        .collect();
    let mut header_cookie: Option<String> = None;
    let mut header_ua: Option<String> = None;
    for k in header_keys {
        let lk = k.trim().to_ascii_lowercase();
        if let Some(v) = m.headers.remove(&k) {
            if lk == "cookie" {
                header_cookie = Some(v);
            } else if lk == "user-agent" {
                header_ua = Some(v);
            }
        }
    }
    if m.cookie.trim().is_empty() {
        if let Some(v) = header_cookie {
            m.cookie = v;
        }
    }
    if m.user_agent.trim().is_empty() {
        if let Some(v) = header_ua {
            m.user_agent = v;
        }
    }
    m.cookie = m.cookie.replace(['\r', '\n'], " ").trim().to_string();
    m.user_agent = m.user_agent.replace(['\r', '\n'], " ").trim().to_string();
    if m.cookie.chars().count() > 16384 {
        return Err("Cookie 不能超过 16384 个字符".into());
    }
    if m.user_agent.chars().count() > 512 {
        return Err("User-Agent 不能超过 512 个字符".into());
    }
    m.proxy = m.proxy.trim().to_string();
    if m.proxy.eq_ignore_ascii_case("null") {
        m.proxy.clear();
    }
    if !m.proxy.is_empty() {
        reqwest::Proxy::all(&m.proxy).map_err(|e| format!("代理地址无效：{e}"))?;
    }
    m.cooldown_secs = m.cooldown_secs.min(3600);
    m.max_concurrency = m.max_concurrency.min(16);
    m.retry_count = m.retry_count.min(20);
    if m.override_retries && m.retry_count == 0 {
        m.retry_count = FETCH_ATTEMPTS as u32;
    }

    // ---- headers ----
    for (k, v) in &m.headers {
        reqwest::header::HeaderName::from_bytes(k.as_bytes())
            .map_err(|e| format!("headers 名称 `{k}` 无效：{e}"))?;
        reqwest::header::HeaderValue::from_str(v)
            .map_err(|e| format!("headers `{k}` 的值无效：{e}"))?;
    }

    // ---- author_name ----
    if m.author_name.regexes.is_empty() && m.author_name.fallback.trim().is_empty() {
        return Err("author_name 至少需要一个 regexes 规则或 fallback".into());
    }
    for (i, rule) in m.author_name.regexes.iter().enumerate() {
        let label = format!("author_name.regexes[{i}]");
        let re = Regex::new(rule.regex.trim()).map_err(|e| format!("{label} 正则无效：{e}"))?;
        if !rule.group.trim().is_empty() {
            validate_group(&re, &rule.group, &label)?;
        } else if re.captures_len() < 2 {
            return Err(format!(
                "{label} 没有捕获组：请在正则里用 (?P<name>...) 捕获作者名，或在 group 指定组名"
            ));
        }
        if rule.regex.trim().is_empty() {
            return Err(format!("{label} 缺少 regex"));
        }
    }

    // ---- posts ----
    let item_re = Regex::new(m.posts.item_regex.trim())
        .map_err(|e| format!("posts.item_regex 正则无效：{e}"))?;
    if m.posts.item_regex.trim().is_empty() {
        return Err("缺少 posts.item_regex".into());
    }
    let item_names = regex_capture_names(&item_re);
    let id_group = m.posts.id_group.trim().to_string();
    let id_regex = m.posts.id_regex.trim().to_string();
    if !id_group.is_empty() {
        validate_group(&item_re, &id_group, "posts.id_group")?;
    } else if id_regex.is_empty() {
        return Err("posts.id_group 为空时必须提供 posts.id_regex".into());
    }
    if !id_regex.is_empty() {
        let re = Regex::new(&id_regex).map_err(|e| format!("posts.id_regex 正则无效：{e}"))?;
        if re.captures_len() < 2 {
            return Err("posts.id_regex 需要一个捕获组（例如 /archives/(\\d+)/）".into());
        }
    }
    let title_group = m.posts.title_group.trim().to_string();
    if title_group.is_empty() {
        return Err("posts.title_group 不能为空".into());
    }
    validate_group(&item_re, &title_group, "posts.title_group")?;
    let date_group = m.posts.date_group.trim().to_string();
    if !date_group.is_empty() {
        validate_group(&item_re, &date_group, "posts.date_group")?;
    }
    let url_group = m.posts.url_group.trim().to_string();
    let url_template = m.posts.url_template.trim().to_string();
    if url_template.is_empty() && url_group.is_empty() {
        return Err("posts.url_template 与 posts.url_group 至少需要填写一个".into());
    }
    if url_template.is_empty() {
        validate_group(&item_re, &url_group, "posts.url_group")?;
    } else {
        let mut allowed = item_names.clone();
        for k in [
            "origin",
            "host",
            "base",
            "author_id",
            "author_url",
            "author_name",
            "page",
            "url",
        ] {
            allowed.insert(k.to_string());
        }
        validate_template(&url_template, &allowed, "posts.url_template")?;
    }
    m.posts.id_group = id_group;
    m.posts.id_regex = id_regex;
    m.posts.url_group = url_group;
    m.posts.url_template = url_template;
    m.posts.title_group = title_group;
    m.posts.date_group = date_group;

    // ---- article ----
    if m.article.video_regexes.is_empty() {
        return Err("article.video_regexes 至少需要一条规则".into());
    }
    for (i, rule) in m.article.video_regexes.iter().enumerate() {
        let label = format!("article.video_regexes[{i}]");
        if rule.regex.trim().is_empty() {
            return Err(format!("{label} 缺少 regex"));
        }
        let re = Regex::new(rule.regex.trim()).map_err(|e| format!("{label} 正则无效：{e}"))?;
        if rule.group.trim().is_empty() {
            if re.captures_len() < 2 {
                return Err(format!(
                    "{label} 需要捕获组（推荐 (?P<url>...) 并把 group 设为 url）"
                ));
            }
        } else {
            validate_group(&re, &rule.group, &label)?;
        }
        if !rule.resolution_group.trim().is_empty() {
            validate_group(&re, &rule.resolution_group, &format!("{label}.resolution_group"))?;
        }
        if rule.resolution.chars().count() > 16 {
            return Err(format!("{label}.resolution 不能超过 16 个字符"));
        }
    }
    let title_regex = m.article.title_regex.trim().to_string();
    let article_title_group = m.article.title_group.trim().to_string();
    if !title_regex.is_empty() {
        let re = Regex::new(&title_regex)
            .map_err(|e| format!("article.title_regex 正则无效：{e}"))?;
        if article_title_group.is_empty() {
            if re.captures_len() < 2 {
                return Err("article.title_regex 需要捕获组，或把 article.title_group 设为组名".into());
            }
        } else {
            validate_group(&re, &article_title_group, "article.title_group")?;
        }
    }
    m.article.title_regex = title_regex;
    m.article.title_group = article_title_group;

    // ---- search（关键词订阅） ----
    m.search.site = m.search.site.trim().trim_end_matches('/').to_string();
    if m.search.site.is_empty() && !m.search.url.trim().is_empty() && !m.site.is_empty() {
        m.search.site = m.site.clone();
    }
    m.search.url = m.search.url.trim().to_string();
    m.search.page_url = m.search.page_url.trim().to_string();
    m.search.next_page_regex = m.search.next_page_regex.trim().to_string();
    m.search.item_regex = m.search.item_regex.trim().to_string();
    // 兼容已安装的旧版海角网爬虫：作者/搜索真实分页分别是 /author/{id}/new/page/{page}/
    // 与 /search/{keyword}/{page}/；旧版两者都写成 /page/{page}/ 且 next_page_regex 匹配不到，
    // 导致只抓到第 1 页、把第 1 页最后一条误当成「第一条」。加载时自动修正。
    if m.id == "hjw01" {
        if m.url.page_url == "{author_url}/page/{page}/" {
            m.url.page_url = "{author_url}page/{page}/".to_string();
        }
        if m.url.next_page_regex == "/page/{next_page}/" {
            m.url.next_page_regex.clear();
        }
        if m.search.page_url.contains("/search/{keyword}/page/{page}") {
            m.search.page_url = m
                .search
                .page_url
                .replace("/search/{keyword}/page/{page}", "/search/{keyword}/{page}");
        }
        if m.search.next_page_regex == "/page/{next_page}/" {
            m.search.next_page_regex.clear();
        }
        if m.search.page_url.contains("/search/{keyword}/{page}") && m.search.max_pages < 60 {
            m.search.max_pages = 60;
        }
    }
    if m.search.url.is_empty() {
        if !m.search.page_url.is_empty() || !m.search.item_regex.is_empty() {
            return Err(
                "search.url 不能为空：请填写关键词搜索页链接模板，例如 {origin}/search/{keyword}/"
                    .into(),
            );
        }
        m.search.site.clear();
        m.search.next_page_regex.clear();
    } else {
        let mut allowed: HashSet<String> = [
            "origin",
            "host",
            "base",
            "keyword",
            "keyword_raw",
            "keyword_query",
        ]
        .iter()
        .map(|s| s.to_string())
        .collect();
        validate_template(&m.search.url, &allowed, "search.url")?;
        let site_origin = if m.search.site.is_empty() {
            String::new()
        } else {
            let s = if m.search.site.starts_with("http://")
                || m.search.site.starts_with("https://")
            {
                m.search.site.clone()
            } else {
                format!("https://{}", m.search.site)
            };
            let u = url::Url::parse(&s).map_err(|_| {
                format!(
                    "search.site 不是有效的站点地址：{}（示例：https://www.example.com）",
                    m.search.site
                )
            })?;
            if u.scheme() != "http" && u.scheme() != "https" {
                return Err("search.site 需为 http:// 或 https:// 站点地址".into());
            }
            origin_of(&u)
        };
        let using_site = m.search.url.contains("{origin}")
            || m.search.url.contains("{host}")
            || m.search.url.contains("{base}")
            || m.search.page_url.contains("{origin}")
            || m.search.page_url.contains("{host}")
            || m.search.page_url.contains("{base}");
        if using_site && site_origin.is_empty() {
            return Err(
                "search.url 使用了 {origin}/{host}/{base}，请同时填写 search.site（站点根地址，如 https://www.example.com）"
                    .into(),
            );
        }
        let host = url::Url::parse(&site_origin)
            .ok()
            .and_then(|u| u.host_str().map(str::to_string))
            .unwrap_or_default();
        let sample_kw = "测试";
        let mut vars: HashMap<String, String> = HashMap::new();
        vars.insert("origin".into(), site_origin.clone());
        vars.insert("host".into(), host);
        vars.insert("base".into(), site_origin.clone());
        vars.insert("keyword".into(), urlencoding::encode(sample_kw).to_string());
        vars.insert("keyword_raw".into(), sample_kw.to_string());
        vars.insert(
            "keyword_query".into(),
            urlencoding::encode(sample_kw).replace("%20", "+"),
        );
        vars.insert("page".into(), "1".to_string());
        vars.insert("next_page".into(), "2".to_string());
        let expanded = expand_template(&m.search.url, &vars)
            .map_err(|e| format!("search.url 模板无效：{e}"))?;
        let abs = if expanded.starts_with("http://") || expanded.starts_with("https://") {
            expanded.clone()
        } else if !site_origin.is_empty() {
            resolve_against(&format!("{site_origin}/"), &expanded)?
        } else {
            return Err(
                "search.url 需为完整的 http(s) 链接，或填写 search.site 后使用 {origin} 等占位符"
                    .into(),
            );
        };
        let u = url::Url::parse(&abs).map_err(|e| format!("search.url 展开后不是有效链接：{e}"))?;
        if u.scheme() != "http" && u.scheme() != "https" {
            return Err("search.url 需为 http(s) 链接".into());
        }
        let mut page_allowed = allowed.clone();
        for k in ["search_url", "page", "next_page"] {
            page_allowed.insert(k.to_string());
        }
        validate_template(&m.search.page_url, &page_allowed, "search.page_url")?;
        if !m.search.page_url.is_empty() {
            let expanded_p = expand_template(&m.search.page_url, &vars)
                .map_err(|e| format!("search.page_url 模板无效：{e}"))?;
            let abs_p = if expanded_p.starts_with("http://") || expanded_p.starts_with("https://")
            {
                expanded_p
            } else {
                resolve_against(&abs, &expanded_p)?
            };
            url::Url::parse(&abs_p)
                .map_err(|e| format!("search.page_url 展开后不是有效链接：{e}"))?;
        }
        if m.search.page_start == 0 || m.search.page_start > 20 {
            return Err("search.page_start 需在 1~20 之间".into());
        }
        m.search.max_pages = m.search.max_pages.clamp(1, 200);
        m.search.new_max_pages = m.search.new_max_pages.clamp(1, 200);
        if !m.search.next_page_regex.is_empty() {
            let sample = m
                .search
                .next_page_regex
                .replace("{next_page}", "2")
                .replace("{page}", "2")
                .replace("{keyword_query}", "test")
                .replace("{keyword_raw}", "test")
                .replace("{keyword}", "test");
            Regex::new(&sample).map_err(|e| format!("search.next_page_regex 正则无效：{e}"))?;
        }
        if !m.search.item_regex.is_empty() {
            let re =
                Regex::new(&m.search.item_regex).map_err(|e| format!("search.item_regex 正则无效：{e}"))?;
            validate_group(&re, &m.posts.title_group, "search.posts.title_group")?;
            if !m.posts.id_group.is_empty() {
                validate_group(&re, &m.posts.id_group, "search.posts.id_group")?;
            }
            if !m.posts.date_group.is_empty() {
                validate_group(&re, &m.posts.date_group, "search.posts.date_group")?;
            }
            if m.posts.url_template.is_empty() && !m.posts.url_group.is_empty() {
                validate_group(&re, &m.posts.url_group, "search.posts.url_group")?;
            }
        }
    }

    // ---- modes ----
    if m.modes.is_empty() {
        return Err("modes 不能为空：至少定义一个订阅模式（full / resume）".into());
    }
    let mut seen_modes = HashSet::new();
    let mut normalized_modes = Vec::new();
    for (i, mode) in m.modes.iter().enumerate() {
        let value = mode.value.trim().to_ascii_lowercase();
        let default_label = match value.as_str() {
            "full" => "完整订阅",
            "resume" => "续接订阅",
            _ => {
                return Err(format!(
                    "modes[{i}].value 无效：`{}`（仅支持 full / resume）",
                    mode.value
                ))
            }
        };
        if !seen_modes.insert(value.clone()) {
            return Err(format!("modes 中出现重复的 value：`{value}`"));
        }
        let label = if mode.label.trim().is_empty() {
            default_label.to_string()
        } else {
            mode.label.trim().to_string()
        };
        if label.chars().count() > 24 {
            return Err(format!("modes[{i}].label 不能超过 24 个字符"));
        }
        let description = mode.description.trim().to_string();
        if description.chars().count() > 240 {
            return Err(format!("modes[{i}].description 不能超过 240 个字符"));
        }
        normalized_modes.push(CrawlerMode {
            value,
            label,
            description,
        });
    }
    m.modes = normalized_modes;

    // ---- folder_match ----
    m.folder_match.description = m.folder_match.description.trim().to_string();
    if m.folder_match.description.is_empty() {
        return Err("folder_match.description 不能为空：请用中文写明该网站自动匹配文件夹的规则".into());
    }
    if m.folder_match.description.chars().count() > 240 {
        return Err("folder_match.description 不能超过 240 个字符".into());
    }
    if m.folder_match.rules.is_empty() {
        return Err("folder_match.rules 不能为空：请为该网站定义自动匹配文件夹规则".into());
    }
    for (i, rule) in m.folder_match.rules.iter().enumerate() {
        let label = format!("folder_match.rules[{i}]");
        let kind = rule.kind.trim().to_ascii_lowercase();
        match kind.as_str() {
            "author" | "title_prefix" | "title_regex" => {}
            _ => {
                return Err(format!(
                    "{label}.type 无效：`{}`（仅支持 author / title_prefix / title_regex）",
                    rule.kind
                ))
            }
        }
        if kind == "title_regex" && rule.regex.trim().is_empty() {
            return Err(format!("{label} 类型为 title_regex，必须提供 regex"));
        }
        if !rule.regex.trim().is_empty() {
            let re = Regex::new(rule.regex.trim())
                .map_err(|e| format!("{label}.regex 正则无效：{e}"))?;
            if !rule.group.trim().is_empty() {
                validate_group(&re, &rule.group, &label)?;
            } else if re.captures_len() < 2 {
                return Err(format!(
                    "{label}.regex 需要捕获组（推荐 (?P<keyword>...) 或使用 group 指定）"
                ));
            }
        }
        for (field, pat) in [
            ("strip_leading_regex", rule.strip_leading_regex.trim()),
            ("strip_trailing_regex", rule.strip_trailing_regex.trim()),
            ("split_regex", rule.split_regex.trim()),
        ] {
            if !pat.is_empty() {
                Regex::new(pat).map_err(|e| format!("{label}.{field} 正则无效：{e}"))?;
            }
        }
        if rule.min_length == 0 || rule.min_length > 20 {
            return Err(format!("{label}.min_length 需在 1~20 之间"));
        }
        if rule.max_keywords == 0 || rule.max_keywords > 8 {
            return Err(format!("{label}.max_keywords 需在 1~8 之间"));
        }
        if rule.lengths.len() > 8 {
            return Err(format!("{label}.lengths 最多 8 个"));
        }
        for &n in &rule.lengths {
            if n == 0 || n > 20 {
                return Err(format!("{label}.lengths 中的长度需在 1~20 之间"));
            }
        }
    }
    for rule in m.folder_match.rules.iter_mut() {
        rule.kind = rule.kind.trim().to_ascii_lowercase();
        rule.regex = rule.regex.trim().to_string();
        rule.group = rule.group.trim().to_string();
        rule.strip_leading_regex = rule.strip_leading_regex.trim().to_string();
        rule.strip_trailing_regex = rule.strip_trailing_regex.trim().to_string();
        rule.split_regex = rule.split_regex.trim().to_string();
    }
    Ok(m)
}

fn parse_manifest_content(content: &str) -> Result<CrawlerManifest, String> {
    let value: Value = serde_json::from_str(content).map_err(|e| format!("JSON 解析失败：{e}"))?;
    if !value.is_object() {
        return Err("爬虫文件必须是一个 JSON 对象".into());
    }
    let manifest: CrawlerManifest =
        serde_json::from_value(value).map_err(|e| format!("爬虫字段格式错误：{e}"))?;
    validate_manifest(manifest)
}

pub fn validate_crawler_content(content: &str) -> Result<CrawlerManifest, String> {
    parse_manifest_content(content)
}

fn crawler_config_json(m: &CrawlerManifest) -> Value {
    json!({
        "site": m.site,
        "cookie": m.cookie,
        "user_agent": m.user_agent,
        "cooldown_secs": m.cooldown_secs,
        "max_concurrency": m.max_concurrency,
        "override_retries": m.override_retries,
        "retry_count": m.retry_count,
        "proxy": m.proxy,
    })
}

pub fn crawler_public_info(entry: &CrawlerEntry) -> Value {
    let m = &entry.manifest;
    json!({
        "id": m.id,
        "name": m.name,
        "version": m.version,
        "description": m.description,
        "enabled": m.enabled,
        "source_file": entry.source_file,
        "modes": m.modes,
        "folder_match": {
            "description": m.folder_match.description,
            "rules": m.folder_match.rules,
        },
        "url_match": m.url.match_regex,
        "url_author_template": m.url.author_url,
        "search": {
            "enabled": !m.search.url.trim().is_empty(),
            "site": m.search.site,
            "url": m.search.url,
        },
        "config": crawler_config_json(m),
    })
}

pub fn crawler_item_summary(entry: &CrawlerEntry) -> Value {
    let m = &entry.manifest;
    json!({
        "id": m.id,
        "name": m.name,
        "version": m.version,
        "description": m.description,
        "enabled": m.enabled,
        "source_file": entry.source_file,
        "modes": m.modes,
        "folder_match_description": m.folder_match.description,
        "url_match": m.url.match_regex,
        "search_enabled": !m.search.url.trim().is_empty(),
        "search_site": m.search.site,
        "site": m.site,
        "config": crawler_config_json(m),
    })
}

pub fn flatten_match_keywords(groups: &[Vec<String>]) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for group in groups {
        for kw in group {
            let kw = kw.trim();
            if !kw.is_empty() && !out.iter().any(|x| x == kw) {
                out.push(kw.to_string());
            }
        }
    }
    out
}

impl CrawlerEntry {
    pub fn allows_mode(&self, mode: &str) -> bool {
        self.manifest
            .modes
            .iter()
            .any(|m| m.value.eq_ignore_ascii_case(mode))
    }

    pub fn modes_text(&self) -> String {
        self.manifest
            .modes
            .iter()
            .map(|m| format!("{}（{}）", m.label, m.value))
            .collect::<Vec<_>>()
            .join(" / ")
    }

    pub fn folder_match_groups(&self, author_name: &str, title: &str) -> Vec<Vec<String>> {
        // 自动匹配文件夹始终以作者名为第一优先级：即使爬虫规则里标题规则排在前面，
        // 也把 author 规则产出的关键词组提到最前面，找不到作者名文件夹时再按标题规则匹配。
        let mut author_groups: Vec<Vec<String>> = Vec::new();
        let mut other_groups: Vec<Vec<String>> = Vec::new();
        for rule in &self.manifest.folder_match.rules {
            let keywords = folder_rule_keywords(rule, author_name, title);
            if keywords.is_empty() {
                continue;
            }
            if rule.kind.trim().eq_ignore_ascii_case("author") {
                author_groups.push(keywords);
            } else {
                other_groups.push(keywords);
            }
        }
        let mut groups = author_groups;
        groups.extend(other_groups);
        groups
    }

    pub fn resolve_url(&self, raw: &str) -> Result<ResolvedUrl, String> {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Err("作者主页链接为空".into());
        }
        let u = url::Url::parse(trimmed).map_err(|_| "作者主页链接格式不正确".to_string())?;
        if u.scheme() != "http" && u.scheme() != "https" {
            return Err("作者主页链接需以 http:// 或 https:// 开头".into());
        }
        let match_re = Regex::new(&self.manifest.url.match_regex)
            .map_err(|e| format!("爬虫 url.match 正则无效：{e}"))?;
        let caps = match_re.captures(trimmed).ok_or_else(|| {
            format!(
                "该链接不匹配爬虫「{}」的 url.match 规则：{}",
                self.manifest.name, self.manifest.url.match_regex
            )
        })?;
        let origin = origin_of(&u);
        let host = u.host_str().unwrap_or("").to_string();
        let mut vars: HashMap<String, String> = HashMap::new();
        vars.insert("origin".into(), origin.clone());
        vars.insert("host".into(), host.clone());
        vars.insert("base".into(), origin.clone());
        for (idx, name) in match_re.capture_names().enumerate() {
            if let (Some(name), Some(m)) = (name, caps.get(idx)) {
                vars.insert(name.to_string(), decode_html_entities(m.as_str().trim()));
            }
        }
        let author_id = vars
            .get("author_id")
            .cloned()
            .unwrap_or_default()
            .trim()
            .to_string();
        if author_id.is_empty() {
            return Err("url.match 没有提取到 author_id，请检查命名捕获组 (?P<author_id>...)".into());
        }
        vars.insert("author_id".into(), author_id.clone());
        let author_url = expand_template(self.manifest.url.author_url.trim(), &vars)
            .map_err(|e| format!("生成作者标准链接失败：{e}"))?;
        vars.insert("author_url".into(), author_url.clone());
        Ok(ResolvedUrl {
            raw: trimmed.to_string(),
            origin,
            host,
            author_id,
            author_url,
            vars,
            keyword: String::new(),
        })
    }

    pub fn search_supported(&self) -> bool {
        !self.manifest.search.url.trim().is_empty()
    }

    /// 关键词订阅：把关键词解析为站点搜索链接目标；`origin_hint` 可提供站点根地址（如编辑已有订阅时）。
    pub fn resolve_keyword(&self, keyword: &str, origin_hint: Option<&str>) -> Result<ResolvedUrl, String> {
        let kw = keyword.trim();
        if kw.is_empty() {
            return Err("请填写搜索关键词".into());
        }
        if kw.chars().count() > 80 {
            return Err("搜索关键词不能超过 80 个字符".into());
        }
        let cfg = &self.manifest.search;
        if cfg.url.trim().is_empty() {
            return Err(format!(
                "爬虫「{}」未配置关键词搜索（search.url），不能用于关键词订阅",
                self.manifest.name
            ));
        }
        let mut site_origin = String::new();
        if let Some(hint) = origin_hint.map(str::trim).filter(|s| !s.is_empty()) {
            if let Ok(u) = url::Url::parse(hint) {
                if u.scheme() == "http" || u.scheme() == "https" {
                    site_origin = origin_of(&u);
                }
            }
        }
        if site_origin.is_empty() && !cfg.site.trim().is_empty() {
            let raw_site = cfg.site.trim().trim_end_matches('/');
            let s = if raw_site.starts_with("http://") || raw_site.starts_with("https://") {
                raw_site.to_string()
            } else {
                format!("https://{raw_site}")
            };
            let u = url::Url::parse(&s)
                .map_err(|_| format!("爬虫「{}」的 search.site 不是有效地址：{raw_site}", self.manifest.name))?;
            if u.scheme() != "http" && u.scheme() != "https" {
                return Err(format!("爬虫「{}」的 search.site 需为 http(s) 地址", self.manifest.name));
            }
            site_origin = origin_of(&u);
        }
        let host = url::Url::parse(&site_origin)
            .ok()
            .and_then(|u| u.host_str().map(str::to_string))
            .unwrap_or_default();
        let kw_encoded = urlencoding::encode(kw).to_string();
        let kw_query = kw_encoded.replace("%20", "+");
        let mut vars: HashMap<String, String> = HashMap::new();
        vars.insert("origin".into(), site_origin.clone());
        vars.insert("host".into(), host);
        vars.insert("base".into(), site_origin.clone());
        vars.insert("keyword".into(), kw_encoded);
        vars.insert("keyword_raw".into(), kw.to_string());
        vars.insert("keyword_query".into(), kw_query);
        vars.insert("page".into(), "1".to_string());
        vars.insert("next_page".into(), "2".to_string());
        let expanded = expand_template(cfg.url.trim(), &vars)
            .map_err(|e| format!("生成搜索链接失败：{e}"))?;
        let abs = if expanded.starts_with("http://") || expanded.starts_with("https://") {
            expanded
        } else if !site_origin.is_empty() {
            resolve_against(&format!("{site_origin}/"), &expanded)?
        } else {
            return Err(format!(
                "爬虫「{}」的 search.url 需要完整 http(s) 链接或在 search.site 配置站点地址",
                self.manifest.name
            ));
        };
        let parsed = url::Url::parse(&abs).map_err(|_| format!("搜索链接格式不正确：{abs}"))?;
        let origin = origin_of(&parsed);
        let host = parsed.host_str().unwrap_or("").to_string();
        vars.insert("origin".into(), origin.clone());
        vars.insert("host".into(), host.clone());
        vars.insert("base".into(), origin.clone());
        vars.insert("search_url".into(), abs.clone());
        vars.insert("author_id".into(), kw.to_string());
        vars.insert("author_url".into(), abs.clone());
        vars.insert("author_name".into(), kw.to_string());
        Ok(ResolvedUrl {
            raw: kw.to_string(),
            origin,
            host,
            author_id: kw.to_string(),
            author_url: abs,
            vars,
            keyword: kw.to_string(),
        })
    }
}

fn folder_rule_keywords(rule: &FolderRule, author_name: &str, title: &str) -> Vec<String> {
    let kind = rule.kind.trim();
    let source = match kind {
        "author" => author_name,
        "title_prefix" | "title_regex" => title,
        _ => return Vec::new(),
    };
    let min_len = rule.min_length.max(1);
    let max_kw = rule.max_keywords.clamp(1, 8);
    let lengths: Vec<usize> = if kind == "title_prefix" && rule.lengths.is_empty() {
        vec![2, 3, 4, 5]
    } else {
        rule.lengths.clone()
    };
    let trim_chars = rule.trim_chars.as_str();
    let collapse = rule.collapse_whitespace;
    let strip_lead = if rule.strip_leading_regex.trim().is_empty() {
        None
    } else {
        Regex::new(rule.strip_leading_regex.trim()).ok()
    };
    let strip_trail = if rule.strip_trailing_regex.trim().is_empty() {
        None
    } else {
        Regex::new(rule.strip_trailing_regex.trim()).ok()
    };
    let split_re = if rule.split_regex.trim().is_empty() {
        None
    } else {
        Regex::new(rule.split_regex.trim()).ok()
    };

    let mut bases: Vec<String> = Vec::new();
    if !rule.regex.trim().is_empty() {
        let Ok(re) = Regex::new(rule.regex.trim()) else {
            return Vec::new();
        };
        let push_caps = |caps: &regex::Captures, out: &mut Vec<String>| {
            if let Some(v) = extract_capture(caps, &rule.group, &["keyword", "name"]) {
                out.push(v);
            }
        };
        if rule.all_matches {
            for caps in re.captures_iter(source) {
                push_caps(&caps, &mut bases);
            }
        } else if let Some(caps) = re.captures(source) {
            push_caps(&caps, &mut bases);
        }
    } else {
        bases.push(source.to_string());
    }

    let mut out: Vec<String> = Vec::new();
    let mut seen: HashSet<String> = HashSet::new();
    let mut push_kw = |kw: String, out: &mut Vec<String>, seen: &mut HashSet<String>| {
        if out.len() >= max_kw {
            return;
        }
        let kw = kw.trim().to_string();
        if kw.is_empty() || kw.chars().count() < min_len {
            return;
        }
        if seen.insert(kw.clone()) {
            out.push(kw);
        }
    };
    for base in bases {
        let s = apply_cut_markers(base, &rule.cut_before, &rule.cut_after);
        let mut s = decode_html_entities(&s);
        if let Some(re) = &strip_lead {
            s = re.replacen(&s, 1, "").to_string();
        }
        if let Some(re) = &strip_trail {
            s = re.replacen(&s, 1, "").to_string();
        }
        let pieces: Vec<String> = if let Some(re) = &split_re {
            re.split(&s).map(|x| x.to_string()).collect()
        } else {
            vec![s]
        };
        for piece in pieces {
            let cleaned = clean_keyword(&piece, trim_chars, collapse);
            if cleaned.is_empty() {
                continue;
            }
            let chars: Vec<char> = cleaned.chars().collect();
            if lengths.is_empty() {
                push_kw(cleaned, &mut out, &mut seen);
            } else {
                let mut added_here = false;
                let before = out.len();
                for &n in &lengths {
                    if n == 0 || chars.len() < n {
                        continue;
                    }
                    let prefix: String = chars[..n].iter().collect();
                    let p = clean_keyword(&prefix, trim_chars, collapse);
                    if !p.is_empty() && p.chars().count() >= min_len {
                        push_kw(p, &mut out, &mut seen);
                        added_here = true;
                    }
                }
                if !added_here && out.len() == before && chars.len() >= min_len {
                    push_kw(cleaned, &mut out, &mut seen);
                }
            }
        }
    }
    out
}

fn clean_keyword(raw: &str, trim_chars: &str, collapse: bool) -> String {
    let mut s = raw.trim().to_string();
    if !trim_chars.is_empty() {
        let tc = trim_chars;
        s = s.trim_matches(|c: char| tc.contains(c)).trim().to_string();
    }
    if collapse {
        s = s.split_whitespace().collect::<Vec<_>>().join(" ");
    }
    s.trim().to_string()
}

fn parse_author_name_with(entry: &CrawlerEntry, html: &str, resolved: &ResolvedUrl) -> String {
    for rule in &entry.manifest.author_name.regexes {
        let Ok(re) = Regex::new(rule.regex.trim()) else {
            continue;
        };
        let Some(caps) = re.captures(html) else {
            continue;
        };
        let Some(raw) = extract_capture(&caps, &rule.group, &["name", "title"]) else {
            continue;
        };
        let name = decode_html_entities(&apply_cut_markers(
            raw,
            &rule.cut_before,
            &rule.cut_after,
        ))
        .trim()
        .to_string();
        if !name.is_empty() {
            return name;
        }
    }
    let fallback = entry.manifest.author_name.fallback.trim();
    if fallback.is_empty() {
        return String::new();
    }
    expand_template(fallback, &resolved.vars).unwrap_or_default().trim().to_string()
}

fn resolve_against(page_url: &str, raw: &str) -> Result<String, String> {
    let raw = raw.trim();
    let base = url::Url::parse(page_url).map_err(|e| format!("页面链接无效：{e}"))?;
    let joined = base
        .join(raw)
        .map_err(|e| format!("文章链接 `{raw}` 无法解析：{e}"))?;
    Ok(joined.to_string())
}

fn parse_page_posts_with(
    entry: &CrawlerEntry,
    html: &str,
    page_url: &str,
    resolved: &ResolvedUrl,
) -> Result<Vec<CrawlerPost>, String> {
    // 关键词搜索页单独配置了 item_regex 时覆盖 posts.item_regex（其余分组字段沿用 posts）。
    let mut search_cfg;
    let cfg = if !resolved.keyword.is_empty()
        && !entry.manifest.search.item_regex.trim().is_empty()
    {
        search_cfg = entry.manifest.posts.clone();
        search_cfg.item_regex = entry.manifest.search.item_regex.clone();
        &search_cfg
    } else {
        &entry.manifest.posts
    };
    let re = Regex::new(cfg.item_regex.trim())
        .map_err(|e| format!("posts.item_regex 正则无效：{e}"))?;
    let id_re = if cfg.id_regex.trim().is_empty() {
        None
    } else {
        Some(
            Regex::new(cfg.id_regex.trim())
                .map_err(|e| format!("posts.id_regex 正则无效：{e}"))?,
        )
    };
    let mut out: Vec<CrawlerPost> = Vec::new();
    let mut seen: HashSet<String> = HashSet::new();
    for caps in re.captures_iter(html) {
        let mut vars = resolved.vars.clone();
        for (idx, name) in re.capture_names().enumerate() {
            if let (Some(name), Some(m)) = (name, caps.get(idx)) {
                vars.insert(name.to_string(), decode_html_entities(m.as_str().trim()));
            }
        }
        let url = if !cfg.url_template.trim().is_empty() {
            let expanded = expand_template(cfg.url_template.trim(), &vars)?;
            resolve_against(page_url, &expanded)?
        } else {
            let raw_url = extract_capture(&caps, &cfg.url_group, &["url"])
                .unwrap_or_default();
            let raw_url = decode_html_entities(raw_url.trim());
            if raw_url.is_empty() {
                continue;
            }
            resolve_against(page_url, &raw_url)?
        };
        let raw_id = extract_capture(&caps, &cfg.id_group, &["id"]).unwrap_or_default();
        let mut id = decode_html_entities(raw_id.trim());
        if id.is_empty() {
            if let Some(ire) = &id_re {
                if let Some(c) = ire.captures(&url) {
                    id = c
                        .get(1)
                        .map(|m| m.as_str().trim().to_string())
                        .unwrap_or_default();
                }
            }
        }
        if id.is_empty() {
            id = url.clone();
        }
        let raw_title = extract_capture(&caps, &cfg.title_group, &["title"])
            .unwrap_or_default();
        let title = decode_html_entities(raw_title.trim());
        if title.is_empty() {
            continue;
        }
        let date = if cfg.date_group.trim().is_empty() {
            String::new()
        } else {
            decode_html_entities(
                extract_capture(&caps, &cfg.date_group, &["date"])
                    .unwrap_or_default()
                    .trim(),
            )
        };
        if !seen.insert(id.clone()) {
            continue;
        }
        out.push(CrawlerPost {
            id,
            url,
            title,
            date,
        });
    }
    Ok(out)
}

/// 把分辨率标签（"1080p"、"720"、"4K" 等）归一化为数值排名；"auto"/空 返回 0。
pub fn resolution_rank(label: &str) -> i32 {
    let s = label.trim().to_ascii_lowercase();
    if s.is_empty() || s == "auto" || s == "自动" {
        return 0;
    }
    if s.contains("4k") || s.contains("uhd") || s.contains("2160") {
        return 2160;
    }
    let digits: String = s.chars().filter(|c| c.is_ascii_digit()).collect();
    if let Ok(n) = digits.parse::<i32>() {
        if (200..=5000).contains(&n) {
            return n;
        }
    }
    0
}

fn infer_resolution_from_url(url: &str) -> String {
    if let Ok(re) = Regex::new(r"(?i)(\d{3,4})p(?:[^a-z]|$)") {
        if let Some(c) = re.captures(url) {
            if let Some(m) = c.get(1) {
                let n = m.as_str();
                if resolution_rank(n) > 0 {
                    return n.to_string();
                }
            }
        }
    }
    String::new()
}

#[derive(Debug, Clone)]
struct ArticleVideoCandidate {
    url: String,
    resolution: String,
}

fn article_video_candidates(entry: &CrawlerEntry, html: &str) -> Vec<ArticleVideoCandidate> {
    let cfg = &entry.manifest.article;
    let mut out: Vec<ArticleVideoCandidate> = Vec::new();
    for rule in &cfg.video_regexes {
        let Ok(re) = Regex::new(rule.regex.trim()) else {
            continue;
        };
        let collect_all = rule.all_matches || !rule.resolution_group.trim().is_empty();
        let mut handle = |caps: &regex::Captures| {
            let Some(raw) = extract_capture(caps, &rule.group, &["url"]) else {
                return;
            };
            let raw = raw.trim();
            if raw.is_empty() {
                return;
            }
            let decoded = if rule.js_unescape {
                decode_js_url(raw)
            } else {
                decode_html_entities(raw)
            };
            let decoded = decoded.trim().to_string();
            if decoded.is_empty() {
                return;
            }
            if cfg.require_m3u8 && !decoded.contains(".m3u8") {
                return;
            }
            let mut quality = rule.resolution.trim().to_string();
            if !rule.resolution_group.trim().is_empty() {
                if let Some(q) = extract_capture(caps, &rule.resolution_group, &["quality", "resolution"]) {
                    let q = q.trim().to_string();
                    if !q.is_empty() {
                        quality = q;
                    }
                }
            }
            if out.iter().any(|c| c.url == decoded) {
                return;
            }
            let resolution = if quality.is_empty() {
                infer_resolution_from_url(&decoded)
            } else {
                quality
            };
            out.push(ArticleVideoCandidate {
                url: decoded,
                resolution,
            });
        };
        if collect_all {
            for caps in re.captures_iter(html) {
                handle(&caps);
            }
        } else if let Some(caps) = re.captures(html) {
            handle(&caps);
        }
    }
    out
}

fn pick_article_video_candidate(
    cands: &[ArticleVideoCandidate],
    prefer_resolution: &str,
) -> Option<ArticleVideoCandidate> {
    if cands.is_empty() {
        return None;
    }
    let prefer_rank = resolution_rank(prefer_resolution);
    let best = if prefer_rank > 0 {
        let mut hit: Option<usize> = None;
        for (i, c) in cands.iter().enumerate() {
            if resolution_rank(&c.resolution) == prefer_rank {
                hit = Some(i);
                break;
            }
        }
        if hit.is_none() {
            let mut lower: Option<(i32, usize)> = None;
            let mut upper: Option<(i32, usize)> = None;
            for (i, c) in cands.iter().enumerate() {
                let r = resolution_rank(&c.resolution);
                if r <= 0 {
                    continue;
                }
                if r < prefer_rank {
                    if lower.map(|(lr, _)| r > lr).unwrap_or(true) {
                        lower = Some((r, i));
                    }
                } else if upper.map(|(ur, _)| r < ur).unwrap_or(true) {
                    upper = Some((r, i));
                }
            }
            hit = lower.map(|(_, i)| i).or_else(|| upper.map(|(_, i)| i));
        }
        hit.unwrap_or(0)
    } else {
        let mut high: Option<(i32, usize)> = None;
        for (i, c) in cands.iter().enumerate() {
            let r = resolution_rank(&c.resolution);
            if r > 0 && high.map(|(hr, _)| r > hr).unwrap_or(true) {
                high = Some((r, i));
            }
        }
        high.map(|(_, i)| i).unwrap_or(0)
    };
    Some(cands[best].clone())
}

pub fn parse_article_video_with_pref(
    entry: &CrawlerEntry,
    html: &str,
    prefer_resolution: &str,
) -> Option<(String, String)> {
    let cfg = &entry.manifest.article;
    let cands = article_video_candidates(entry, html);
    let chosen = pick_article_video_candidate(&cands, prefer_resolution)?;
    let title = if cfg.title_regex.trim().is_empty() {
        String::new()
    } else {
        Regex::new(cfg.title_regex.trim())
            .ok()
            .and_then(|re| re.captures(html))
            .and_then(|caps| extract_capture(&caps, &cfg.title_group, &["title"]))
            .map(|s| decode_html_entities(s.trim()))
            .unwrap_or_default()
    };
    Some((chosen.url, title))
}

/// 从文章页按出现顺序提取图片链接（og:image / twitter:image / video poster / <img>）。
/// 用于爬虫影院海报：优先取网站提供的首张海报，跳过明显广告/图标。
pub fn parse_article_images(html: &str, base_url: &str) -> Vec<String> {
    static META_RE: std::sync::OnceLock<Regex> = std::sync::OnceLock::new();
    static CONTENT_RE: std::sync::OnceLock<Regex> = std::sync::OnceLock::new();
    static VIDEO_POSTER_RE: std::sync::OnceLock<Regex> = std::sync::OnceLock::new();
    static VIDEO_SRC_RE: std::sync::OnceLock<Regex> = std::sync::OnceLock::new();
    static IMG_RE: std::sync::OnceLock<Regex> = std::sync::OnceLock::new();
    static IMG_ATTR_RE: std::sync::OnceLock<Regex> = std::sync::OnceLock::new();
    let meta_re = META_RE.get_or_init(|| Regex::new(r#"(?is)<meta[^>]+(?:property|name)\s*=\s*["'](?:og:image(?::secure_url|:url)?|twitter:image(?::src)?)["'][^>]*>"#).unwrap());
    let content_re = CONTENT_RE.get_or_init(|| Regex::new(r#"(?is)content\s*=\s*["']([^"']+)["']"#).unwrap());
    let video_poster_re = VIDEO_POSTER_RE.get_or_init(|| Regex::new(r#"(?is)<video[^>]+poster\s*=\s*["']([^"']+)["']"#).unwrap());
    let video_src_re = VIDEO_SRC_RE.get_or_init(|| Regex::new(r#"(?is)<video[^>]+src\s*=\s*["']([^"']+)["']"#).unwrap());
    let img_re = IMG_RE.get_or_init(|| Regex::new(r#"(?is)<img[^>]*>"#).unwrap());
    let img_attr_re = IMG_ATTR_RE.get_or_init(|| Regex::new(r#"(?is)(?:data-src|data-original|data-lazy-src|src)\s*=\s*["']([^"']+)["']"#).unwrap());

    let mut out: Vec<String> = Vec::new();
    let mut push = |raw: &str| {
        let u = decode_html_entities(raw.trim());
        if u.is_empty() { return; }
        if u.starts_with("data:") { return; }
        let lower = u.to_ascii_lowercase();
        if lower.contains("blank.gif") || lower.contains("placeholder") || lower.contains("loading.")
            || lower.contains("/icon") || lower.contains("avatar") || lower.contains("qrcode")
            || lower.contains("ad-banner") || lower.contains("advert") || lower.contains("/ads/")
            || lower.contains("banner") || lower.contains("/ad/") || lower.contains("ad_") || lower.ends_with("_ad.jpg")
            || lower.ends_with(".svg") || lower.ends_with(".ico") || lower.contains("favicon") || lower.ends_with("ico.png") { return; }
        let abs = absolutize_url(base_url, &u);
        if !abs.starts_with("http://") && !abs.starts_with("https://") { return; }
        if !out.contains(&abs) { out.push(abs); }
    };
    // 按 HTML 中的出现顺序取第一张内容图：多张图片时默认首张。
    let mut found: Vec<(usize, String)> = Vec::new();
    for m in meta_re.find_iter(html) {
        if let Some(cm) = content_re.captures(m.as_str()) {
            let raw = cm.get(1).map(|x| x.as_str()).unwrap_or("");
            let u = decode_html_entities(raw.trim());
            if !u.is_empty() && !u.starts_with("data:") {
                found.push((m.start(), absolutize_url(base_url, &u)));
            }
        }
    }
    for re in [video_poster_re, video_src_re] {
        if let Some(cm) = re.captures(html) {
            found.push((cm.get(0).unwrap().start(), absolutize_url(base_url, cm.get(1).map(|x| x.as_str()).unwrap_or(""))));
        }
    }
    for m in img_re.find_iter(html) {
        if let Some(cm) = img_attr_re.captures(m.as_str()) {
            found.push((m.start(), absolutize_url(base_url, cm.get(1).map(|x| x.as_str()).unwrap_or(""))));
        }
    }
    found.sort_by_key(|(pos, _)| *pos);
    for (_, abs) in found {
        let lower = abs.to_ascii_lowercase();
        if lower.contains("blank.gif") || lower.contains("placeholder") || lower.contains("loading.")
            || lower.contains("/icon") || lower.contains("avatar") || lower.contains("qrcode")
            || lower.contains("ad-banner") || lower.contains("advert") || lower.contains("/ads/")
            || lower.contains("banner") || lower.contains("/ad/") || lower.contains("ad_")
            || lower.ends_with("_ad.jpg") || lower.ends_with(".svg") || lower.ends_with(".ico")
            || lower.ends_with("ico.png") || lower.contains("favicon") { continue; }
        if !abs.starts_with("http://") && !abs.starts_with("https://") { continue; }
        push(&abs);
    }
    out
}

/// 从作者/列表页提取首张可用图片作为作者头像（跳过广告、图标、头像框）。
pub fn parse_first_content_image(html: &str, base_url: &str) -> String {
    parse_article_images(html, base_url)
        .into_iter()
        .next()
        .unwrap_or_default()
}

/// 文章页解析结果：视频直链 + 标题 + 封面图（og:image / twitter:image / video poster）。
#[derive(Debug, Clone, Serialize)]
pub struct ArticleMedia {
    pub video_url: String,
    pub title: String,
    pub cover_url: String,
    /// 文章页按出现顺序提取的前几张内容图，供容器端剔除全站重复横幅后选用。
    pub image_candidates: Vec<String>,
}

/// 从文章 HTML 里提取封面图地址（只做文本解析，不下载图片）。
pub fn parse_article_cover(html: &str) -> String {
    let patterns = [
        r#"(?is)<meta[^>]+(?:property|name)\s*=\s*["'](?:og:image|og:image:secure_url|twitter:image|twitter:image:src)["'][^>]*>"#,
        r#"(?is)<video[^>]+poster\s*=\s*["']([^"']+)["']"#,
    ];
    for (i, pat) in patterns.iter().enumerate() {
        let Ok(re) = Regex::new(pat) else { continue };
        if i == 0 {
            for m in re.find_iter(html) {
                let tag = m.as_str();
                let Ok(cre) = Regex::new(r#"(?is)content\s*=\s*["']([^"']+)["']"#) else { continue };
                if let Some(c) = cre.captures(tag) {
                    let u = decode_html_entities(c.get(1).map(|x| x.as_str()).unwrap_or("").trim());
                    if !u.is_empty() {
                        return u;
                    }
                }
            }
        } else if let Some(c) = re.captures(html) {
            let u = decode_html_entities(c.get(1).map(|x| x.as_str()).unwrap_or("").trim());
            if !u.is_empty() {
                return u;
            }
        }
    }
    String::new()
}

fn absolutize_url(base: &str, raw: &str) -> String {
    let raw = raw.trim();
    if raw.starts_with("http://") || raw.starts_with("https://") {
        return raw.to_string();
    }
    if raw.starts_with("//") {
        if let Ok(base_url) = url::Url::parse(base) {
            return format!("{}:{}", base_url.scheme(), raw);
        }
    }
    url::Url::parse(base)
        .ok()
        .and_then(|b| b.join(raw).ok())
        .map(|u| u.to_string())
        .unwrap_or_else(|| raw.to_string())
}

pub fn parse_article_video_with(entry: &CrawlerEntry, html: &str) -> Option<(String, String)> {
    parse_article_video_with_pref(entry, html, "")
}

impl CrawlerStore {
    pub fn new(state_dir: &str) -> Self {
        let dir = Path::new(state_dir).join("crawlers");
        let http = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(10))
            .timeout(Duration::from_secs(25))
            .pool_idle_timeout(Duration::from_secs(45))
            .build()
            .unwrap_or_else(|_| reqwest::Client::new());
        let store = Self {
            dir,
            http,
            state: RwLock::new(CrawlerRegistry::default()),
            last_request: Mutex::new(HashMap::new()),
            semaphores: RwLock::new(HashMap::new()),
            pow_cookies: Mutex::new(HashMap::new()),
        };
        store.reload();
        store
    }

    fn reload(&self) {
        let mut custom: Vec<CrawlerEntry> = Vec::new();
        let mut errors: Vec<CrawlerLoadError> = Vec::new();
        let mut seen_ids: HashSet<String> = HashSet::new();
        if let Ok(rd) = std::fs::read_dir(&self.dir) {
            let mut files: Vec<PathBuf> = rd
                .flatten()
                .map(|e| e.path())
                .filter(|p| p.is_file())
                .filter(|p| {
                    p.file_name()
                        .and_then(|s| s.to_str())
                        .map(|n| n.ends_with(".json"))
                        .unwrap_or(false)
                })
                .collect();
            files.sort();
            for path in files {
                let file = path
                    .file_name()
                    .and_then(|s| s.to_str())
                    .unwrap_or("")
                    .to_string();
                let raw = match std::fs::read_to_string(&path) {
                    Ok(s) => s,
                    Err(e) => {
                        errors.push(CrawlerLoadError {
                            file,
                            error: format!("读取文件失败：{e}"),
                        });
                        continue;
                    }
                };
                match parse_manifest_content(&raw) {
                    Ok(manifest) => {
                        if !seen_ids.insert(manifest.id.clone()) {
                            errors.push(CrawlerLoadError {
                                file,
                                error: format!("爬虫 id `{}` 重复，已忽略该文件", manifest.id),
                            });
                            continue;
                        }
                        custom.push(CrawlerEntry {
                            manifest,
                            source_file: file,
                            raw,
                        });
                    }
                    Err(e) => errors.push(CrawlerLoadError { file, error: e }),
                }
            }
        }
        let entries = custom;
        let mut reg = self.state.write();
        reg.entries = entries;
        reg.errors = errors;
        let limits: Vec<(String, u32)> = reg
            .entries
            .iter()
            .map(|e| {
                let limit = if e.manifest.max_concurrency == 0 {
                    1
                } else {
                    e.manifest.max_concurrency.clamp(1, 16)
                };
                (e.manifest.id.clone(), limit)
            })
            .collect();
        drop(reg);
        let mut sems: HashMap<String, std::sync::Arc<tokio::sync::Semaphore>> = HashMap::new();
        for (id, limit) in limits {
            sems.insert(id, std::sync::Arc::new(tokio::sync::Semaphore::new(limit as usize)));
        }
        *self.semaphores.write() = sems;
    }

    pub fn list_payload(&self) -> Value {
        let reg = self.state.read();
        let items: Vec<Value> = reg.entries.iter().map(crawler_item_summary).collect();
        let errors: Vec<Value> = reg
            .errors
            .iter()
            .map(|e| json!({"file": e.file, "error": e.error}))
            .collect();
        json!({
            "items": items,
            "errors": errors,
            "guide_version": 5,
        })
    }

    /// 导出已安装的爬虫。
    pub fn export_backup(&self) -> Vec<Value> {
        let reg = self.state.read();
        reg.entries
            .iter()
            .map(|e| json!({"file": e.source_file, "content": e.raw}))
            .collect()
    }

    /// 从备份恢复爬虫，整体替换当前爬虫文件。
    pub fn import_backup(&self, rows: &[Value]) -> usize {
        let existing: Vec<String> = {
            let reg = self.state.read();
            reg.entries
                .iter()
                .map(|e| e.source_file.clone())
                .collect()
        };
        for file in existing {
            if !file.is_empty() {
                let _ = std::fs::remove_file(self.dir.join(&file));
            }
        }
        let mut count = 0usize;
        for row in rows {
            let content = row.get("content").and_then(Value::as_str).unwrap_or("");
            if content.trim().is_empty() {
                continue;
            }
            let Ok(manifest) = parse_manifest_content(content) else {
                continue;
            };
            let file_name = format!("{}.crawler.json", manifest.id);
            if self.persist_manifest(&manifest, &file_name).is_ok() {
                count += 1;
            }
        }
        self.reload();
        count
    }

    pub fn list(&self) -> Vec<CrawlerEntry> {
        self.state.read().entries.clone()
    }

    pub fn get(&self, id: &str) -> Option<CrawlerEntry> {
        let id = id.trim();
        self.state
            .read()
            .entries
            .iter()
            .find(|e| e.manifest.id == id)
            .cloned()
    }

    pub fn get_full_payload(&self, id: &str) -> Option<Value> {
        let entry = self.get(id)?;
        let mut info = crawler_public_info(&entry);
        if let Some(o) = info.as_object_mut() {
            o.insert("content".into(), entry.raw.clone().into());
            o.insert(
                "normalized".into(),
                serde_json::to_value(&entry.manifest).unwrap_or(Value::Null),
            );
        }
        Some(info)
    }

    fn persist_manifest(&self, manifest: &CrawlerManifest, file_name: &str) -> Result<(), String> {
        std::fs::create_dir_all(&self.dir).map_err(|e| format!("创建爬虫目录失败：{e}"))?;
        let raw = serde_json::to_string_pretty(manifest)
            .map_err(|e| format!("序列化爬虫失败：{e}"))?;
        let final_path = self.dir.join(file_name);
        let tmp_path = self.dir.join(format!(".{file_name}.{}.tmp", uuid::Uuid::new_v4().simple()));
        std::fs::write(&tmp_path, format!("{raw}\n")).map_err(|e| {
            let _ = std::fs::remove_file(&tmp_path);
            format!("写入爬虫文件失败：{e}")
        })?;
        std::fs::rename(&tmp_path, &final_path).map_err(|e| {
            let _ = std::fs::remove_file(&tmp_path);
            format!("保存爬虫文件失败：{e}")
        })?;
        Ok(())
    }

    fn unique_crawler_id(&self, base: &str, entries: &[CrawlerEntry]) -> String {
        let base = base.trim();
        for n in 2..=9999u32 {
            let suffix = format!("_{n}");
            let max_base = 40usize.saturating_sub(suffix.len());
            let mut stem: String = base.chars().take(max_base).collect();
            stem = stem.trim_end_matches(|c| c == '_' || c == '-').to_string();
            if stem.is_empty() {
                stem = "crawler".chars().take(max_base).collect();
            }
            let cand = format!("{stem}{suffix}");
            if !entries.iter().any(|e| e.manifest.id == cand) {
                return cand;
            }
        }
        format!("crawler_{}", &uuid::Uuid::new_v4().simple().to_string()[..8])
    }

    fn unique_crawler_name(&self, base: &str, entries: &[CrawlerEntry]) -> String {
        let base = base.trim();
        for n in 2..=9999u32 {
            let suffix = format!(" ({n})");
            let max_base = 60usize.saturating_sub(suffix.chars().count());
            let stem: String = base.chars().take(max_base).collect();
            let stem = stem.trim();
            let stem = if stem.is_empty() { "爬虫" } else { stem };
            let cand = format!("{stem}{suffix}");
            if !entries
                .iter()
                .any(|e| e.manifest.name.trim().eq_ignore_ascii_case(cand.trim()))
            {
                return cand;
            }
        }
        format!("{base} (副本)").chars().take(60).collect()
    }

    pub fn create_from_content(&self, content: &str) -> Result<Value, String> {
        let entries = self.state.read().entries.clone();
        let mut manifest = parse_manifest_content(content)?;
        let mut renamed_from: Option<String> = None;
        let mut renamed_name_from: Option<String> = None;
        if let Some(existing) = entries.iter().find(|e| e.manifest.id == manifest.id) {
            let same = serde_json::to_value(&existing.manifest).ok()
                == serde_json::to_value(&manifest).ok();
            if same {
                return Err(format!(
                    "爬虫 id `{}` 已存在且内容相同，无需重复导入",
                    manifest.id
                ));
            }
            renamed_from = Some(manifest.id.clone());
            manifest.id = self.unique_crawler_id(&manifest.id, &entries);
        }
        if entries
            .iter()
            .any(|e| e.manifest.name.trim().eq_ignore_ascii_case(manifest.name.trim()))
        {
            renamed_name_from = Some(manifest.name.clone());
            manifest.name = self.unique_crawler_name(&manifest.name, &entries);
        }
        let file_name = format!("{}.crawler.json", manifest.id);
        self.persist_manifest(&manifest, &file_name)?;
        self.reload();
        let entry = self
            .get(&manifest.id)
            .ok_or_else(|| "保存后未能加载爬虫".to_string())?;
        let mut info = crawler_public_info(&entry);
        if let Some(o) = info.as_object_mut() {
            if let Some(from) = renamed_from {
                o.insert("renamed_from".into(), json!(from));
            }
            if let Some(from) = renamed_name_from {
                o.insert("renamed_name_from".into(), json!(from));
            }
        }
        Ok(info)
    }

    pub fn update_from_content(&self, id: &str, content: &str) -> Result<Value, String> {
        let id = id.trim();
        let existing = self.get(id).ok_or_else(|| "爬虫不存在".to_string())?;
        let manifest = parse_manifest_content(content)?;
        if manifest.id != existing.manifest.id {
            return Err(format!(
                "爬虫 id 不可修改（文件 id 为 {}，提交内容 id 为 {}）",
                existing.manifest.id, manifest.id
            ));
        }
        self.persist_manifest(&manifest, &existing.source_file)?;
        self.reload();
        let entry = self
            .get(id)
            .ok_or_else(|| "更新后未能加载爬虫".to_string())?;
        Ok(crawler_public_info(&entry))
    }

    pub fn delete(&self, id: &str) -> Result<Value, String> {
        let entry = self.get(id).ok_or_else(|| "爬虫不存在".to_string())?;
        let path = self.dir.join(&entry.source_file);
        if path.exists() {
            std::fs::remove_file(&path).map_err(|e| format!("删除爬虫文件失败：{e}"))?;
        }
        self.reload();
        Ok(json!({"ok": true, "deleted": true, "id": id}))
    }

    pub fn toggle(&self, id: &str, enabled: Option<bool>) -> Result<Value, String> {
        let entry = self.get(id).ok_or_else(|| "爬虫不存在".to_string())?;
        let mut manifest = entry.manifest.clone();
        manifest.enabled = enabled.unwrap_or(!manifest.enabled);
        self.persist_manifest(&manifest, &entry.source_file)?;
        self.reload();
        let updated = self.get(id).ok_or_else(|| "更新后未能加载爬虫".to_string())?;
        Ok(crawler_public_info(&updated))
    }

    pub fn update_config(&self, id: &str, v: &Value) -> Result<Value, String> {
        let id = id.trim();
        let existing = self.get(id).ok_or_else(|| "爬虫不存在".to_string())?;
        let mut manifest = existing.manifest.clone();
        if let Some(s) = v.get("site").and_then(Value::as_str) {
            let site = s.trim().trim_end_matches('/').to_string();
            manifest.site = site.clone();
            if !manifest.search.url.trim().is_empty() || !manifest.search.site.trim().is_empty() {
                manifest.search.site = site;
            }
        }
        if let Some(s) = v.get("cookie").and_then(Value::as_str) {
            manifest.cookie = s.trim().to_string();
        }
        if let Some(s) = v.get("user_agent").and_then(Value::as_str) {
            manifest.user_agent = s.trim().to_string();
        }
        if let Some(s) = v.get("proxy").and_then(Value::as_str) {
            manifest.proxy = s.trim().to_string();
        }
        let num = |key: &str, cur: u64| -> u64 {
            match v.get(key) {
                Some(x) if x.is_null() => 0,
                Some(x) => x
                    .as_u64()
                    .or_else(|| x.as_f64().map(|f| f.max(0.0).round() as u64))
                    .or_else(|| {
                        x.as_str()
                            .and_then(|s| s.trim().parse::<f64>().ok())
                            .map(|f| f.max(0.0).round() as u64)
                    })
                    .unwrap_or(cur),
                None => cur,
            }
        };
        if v.get("cooldown_secs").is_some() {
            manifest.cooldown_secs = num("cooldown_secs", manifest.cooldown_secs);
        }
        if v.get("max_concurrency").is_some() {
            manifest.max_concurrency = num("max_concurrency", manifest.max_concurrency as u64) as u32;
        }
        if v.get("retry_count").is_some() {
            manifest.retry_count = num("retry_count", manifest.retry_count as u64) as u32;
        }
        if let Some(x) = v.get("override_retries") {
            manifest.override_retries = x
                .as_bool()
                .or_else(|| x.as_i64().map(|n| n != 0))
                .unwrap_or(manifest.override_retries);
        }
        let manifest = validate_manifest(manifest)?;
        self.persist_manifest(&manifest, &existing.source_file)?;
        self.reload();
        let entry = self
            .get(id)
            .ok_or_else(|| "更新后未能加载爬虫".to_string())?;
        Ok(crawler_public_info(&entry))
    }

    /// 爬虫影院「全部内容」：翻某个爬虫的站点首页/列表页，抓该爬虫规则匹配的所有作品，不依赖订阅。
    pub async fn fetch_site_posts_paced(
        &self,
        entry: &CrawlerEntry,
        origin: &str,
        max_pages: u32,
    ) -> Result<(String, Vec<CrawlerPost>), String> {
        let mut vars: HashMap<String, String> = HashMap::new();
        vars.insert("origin".into(), origin.to_string());
        vars.insert("host".into(), url::Url::parse(origin).ok().and_then(|u| u.host_str().map(str::to_string)).unwrap_or_default());
        vars.insert("base".into(), origin.to_string());
        vars.insert("author_id".into(), "all".to_string());
        vars.insert("author_url".into(), origin.to_string());
        vars.insert("page".into(), "1".to_string());
        vars.insert("next_page".into(), "2".to_string());
        let mut resolved = ResolvedUrl {
            raw: origin.to_string(),
            origin: origin.to_string(),
            host: url::Url::parse(origin).ok().and_then(|u| u.host_str().map(str::to_string)).unwrap_or_default(),
            author_id: "all".to_string(),
            author_url: origin.to_string(),
            vars,
            keyword: String::new(),
        };
        let site_label = if entry.manifest.name.trim().is_empty() {
            entry.manifest.id.clone()
        } else {
            entry.manifest.name.trim().to_string()
        };
        let first_url = self.page_url_for(entry, &resolved, 1)?;
        let Some(first_html) = self.fetch_text_paced(entry, &first_url, "站点首页").await? else {
            return Err(format!("无法打开站点首页：{first_url}"));
        };
        let author_name = parse_author_name_with(entry, &first_html, &resolved);
        let name = if author_name.trim().is_empty() { site_label } else { author_name };
        let mut all: Vec<CrawlerPost> = Vec::new();
        let mut seen: HashSet<String> = HashSet::new();
        let limit = max_pages.clamp(1, 50);
        for page in 1..=limit {
            let (html, page_url) = if page == 1 {
                (first_html.clone(), first_url.clone())
            } else {
                resolved.vars.insert("page".into(), page.to_string());
                resolved.vars.insert("next_page".into(), (page + 1).to_string());
                let page_url = self.page_url_for(entry, &resolved, page)?;
                let Some(h) = self.fetch_text_paced(entry, &page_url, "站点列表页").await? else {
                    break;
                };
                (h, page_url)
            };
            let posts = parse_page_posts_with(entry, &html, &page_url, &resolved)?;
            if posts.is_empty() { break; }
            let mut new_count = 0usize;
            for p in posts {
                if seen.insert(p.id.clone()) {
                    all.push(p);
                    new_count += 1;
                }
            }
            if page > 1 && new_count == 0 { break; }
            if !self.page_has_next(entry, &resolved, &html, page)? { break; }
        }
        Ok((name, all))
    }

    pub fn resolve_entry_url(&self, entry: &CrawlerEntry, raw: &str) -> Result<ResolvedUrl, String> {
        entry.resolve_url(raw)
    }

    pub fn resolve_for_request(
        &self,
        raw_url: &str,
        crawler_id: &str,
    ) -> Result<(CrawlerEntry, ResolvedUrl), String> {
        let id = crawler_id.trim();
        if !id.is_empty() {
            let entry = self
                .get(id)
                .ok_or_else(|| format!("指定的爬虫 `{id}` 不存在"))?;
            let resolved = entry.resolve_url(raw_url)?;
            return Ok((entry, resolved));
        }
        self.resolve_url(raw_url)
    }

    pub fn resolve_url(&self, raw_url: &str) -> Result<(CrawlerEntry, ResolvedUrl), String> {
        let trimmed = raw_url.trim();
        if trimmed.is_empty() {
            return Err("请填写作者主页链接".into());
        }
        let entries = self.state.read().entries.clone();
        let mut disabled_match: Option<CrawlerEntry> = None;
        for entry in entries.iter() {
            let Ok(re) = Regex::new(&entry.manifest.url.match_regex) else {
                continue;
            };
            if !re.is_match(trimmed) {
                continue;
            }
            if !entry.manifest.enabled {
                disabled_match = Some(entry.clone());
                continue;
            }
            let resolved = entry.resolve_url(trimmed)?;
            return Ok((entry.clone(), resolved));
        }
        if let Some(entry) = disabled_match {
            return Err(format!(
                "匹配的爬虫「{}」已停用，请先在「增强功能 → 爬虫」中启用它",
                entry.manifest.name
            ));
        }
        Err("未找到匹配该网址的爬虫。请先在「增强功能 → 爬虫」中添加对应网站的爬虫，并确认其 url.match 能匹配该链接。".into())
    }

    pub fn resolve_for_subscription(
        &self,
        crawler_id: &str,
        author_url: &str,
    ) -> Result<(CrawlerEntry, ResolvedUrl), String> {
        let id = crawler_id.trim();
        if !id.is_empty() {
            let entry = self
                .get(id)
                .ok_or_else(|| format!("订阅绑定的爬虫 `{id}` 不存在，请重新添加对应爬虫"))?;
            if !entry.manifest.enabled {
                return Err(format!(
                    "订阅绑定的爬虫「{}」已停用，请在「增强功能 → 爬虫」中启用",
                    entry.manifest.name
                ));
            }
            let resolved = entry.resolve_url(author_url).map_err(|e| {
                format!("订阅绑定的爬虫「{}」无法解析作者链接：{e}", entry.manifest.name)
            })?;
            return Ok((entry, resolved));
        }
        self.resolve_url(author_url)
    }

    /// 关键词订阅：按指定爬虫（或自动选择第一个支持搜索的爬虫）把关键词解析为搜索结果目标。
    pub fn resolve_keyword(
        &self,
        crawler_id: &str,
        keyword: &str,
        origin_hint: Option<&str>,
    ) -> Result<(CrawlerEntry, ResolvedUrl), String> {
        let kw = keyword.trim();
        if kw.is_empty() {
            return Err("请填写搜索关键词".into());
        }
        let entries = self.state.read().entries.clone();
        let id = crawler_id.trim();
        let entry = if !id.is_empty() {
            let entry = self
                .get(id)
                .ok_or_else(|| format!("指定的爬虫 `{id}` 不存在"))?;
            if !entry.manifest.enabled {
                return Err(format!(
                    "爬虫「{}」已停用，请先在「增强功能 → 爬虫」中启用",
                    entry.manifest.name
                ));
            }
            entry
        } else {
            let mut picked: Option<CrawlerEntry> = None;
            let mut disabled: Option<CrawlerEntry> = None;
            for entry in entries.iter() {
                if !entry.search_supported() {
                    continue;
                }
                if entry.manifest.enabled {
                    picked = Some(entry.clone());
                    break;
                } else if disabled.is_none() {
                    disabled = Some(entry.clone());
                }
            }
            match picked {
                Some(e) => e,
                None => {
                    if let Some(e) = disabled {
                        return Err(format!(
                            "支持关键词搜索的爬虫「{}」已停用，请先在「增强功能 → 爬虫」中启用",
                            e.manifest.name
                        ));
                    }
                    return Err(
                        "当前没有支持关键词订阅的爬虫：请先在「增强功能 → 爬虫」中导入或启用带 search 配置的爬虫。"
                            .into(),
                    );
                }
            }
        };
        if !entry.search_supported() {
            return Err(format!(
                "爬虫「{}」未配置关键词搜索（search.url），不能用于关键词订阅",
                entry.manifest.name
            ));
        }
        let resolved = entry.resolve_keyword(kw, origin_hint)?;
        Ok((entry, resolved))
    }

    /// 已保存的关键词订阅在后台检查时使用：校验绑定爬虫并重新解析关键词。
    pub fn resolve_keyword_for_subscription(
        &self,
        crawler_id: &str,
        keyword: &str,
        stored_url: &str,
    ) -> Result<(CrawlerEntry, ResolvedUrl), String> {
        let id = crawler_id.trim();
        let entry = self
            .get(id)
            .ok_or_else(|| format!("订阅绑定的爬虫 `{id}` 不存在，请重新添加对应爬虫"))?;
        if !entry.manifest.enabled {
            return Err(format!(
                "订阅绑定的爬虫「{}」已停用，请在「增强功能 → 爬虫」中启用",
                entry.manifest.name
            ));
        }
        if !entry.search_supported() {
            return Err(format!(
                "订阅绑定的爬虫「{}」未配置关键词搜索（search.url）",
                entry.manifest.name
            ));
        }
        let hint = if stored_url.trim().is_empty() {
            None
        } else {
            Some(stored_url.trim())
        };
        let resolved = entry
            .resolve_keyword(keyword, hint)
            .map_err(|e| format!("订阅绑定的爬虫「{}」无法解析关键词：{e}", entry.manifest.name))?;
        Ok((entry, resolved))
    }

    fn http_client_for(&self, entry: &CrawlerEntry) -> Result<reqwest::Client, String> {
        let proxy = entry.manifest.proxy.trim();
        if proxy.is_empty() {
            return Ok(self.http.clone());
        }
        let p = reqwest::Proxy::all(proxy).map_err(|e| format!("代理地址无效：{e}"))?;
        reqwest::Client::builder()
            .proxy(p)
            .connect_timeout(Duration::from_secs(10))
            .timeout(Duration::from_secs(25))
            .pool_idle_timeout(Duration::from_secs(45))
            .build()
            .map_err(|e| format!("创建代理请求客户端失败：{e}"))
    }

    async fn wait_pace_slot(&self, key: &str) {
        let wait = {
            let map = self.last_request.lock();
            map.get(key)
                .map(|next| next.saturating_duration_since(Instant::now()))
                .unwrap_or(Duration::ZERO)
        };
        if !wait.is_zero() {
            tokio::time::sleep(wait).await;
        }
    }

    fn mark_pace_slot(&self, key: &str, base_ms: u64, jitter_max_ms: u64) {
        let delay = base_ms.saturating_add(jitter_ms(jitter_max_ms));
        self.last_request.lock().insert(
            key.to_string(),
            Instant::now() + Duration::from_millis(delay),
        );
    }

    async fn fetch_text(&self, entry: &CrawlerEntry, url: &str, label: &str) -> Result<Option<String>, String> {
        self.fetch_text_mode(entry, url, label, false).await
    }

    /// 订阅后台检查 / 文章抓取：未配置 cooldown_secs 时也自动加入随机间隔，降低触发站点风控的概率。
    pub async fn fetch_text_paced(&self, entry: &CrawlerEntry, url: &str, label: &str) -> Result<Option<String>, String> {
        self.fetch_text_mode(entry, url, label, true).await
    }

    async fn fetch_text_mode(
        &self,
        entry: &CrawlerEntry,
        url: &str,
        label: &str,
        background_pace: bool,
    ) -> Result<Option<String>, String> {
        let sem = self.semaphores.read().get(&entry.manifest.id).cloned();
        let _permit = match sem {
            Some(s) => Some(
                s.acquire_owned()
                    .await
                    .map_err(|e| format!("爬虫并发限制器异常：{e}"))?,
            ),
            None => None,
        };
        let cooldown_ms = entry.manifest.cooldown_secs.saturating_mul(1000);
        let (pace_base_ms, pace_jitter_max_ms) = if cooldown_ms > 0 {
            // 固定冷却 + 随机抖动，避免每次请求都精确卡在同一秒触发风控。
            (cooldown_ms, (cooldown_ms / 2).min(3000))
        } else if background_pace {
            (AUTO_PACE_BASE_MS, AUTO_PACE_JITTER_MS)
        } else {
            (0, 0)
        };
        let pace_key = request_host_key(url).unwrap_or_else(|| entry.manifest.id.clone());
        let client = self.http_client_for(entry)?;
        let ua = if entry.manifest.user_agent.trim().is_empty() {
            USER_AGENT
        } else {
            entry.manifest.user_agent.trim()
        };
        let mut headers = reqwest::header::HeaderMap::new();
        headers.insert(
            reqwest::header::USER_AGENT,
            reqwest::header::HeaderValue::from_str(ua)
                .map_err(|e| format!("User-Agent 无效：{e}"))?,
        );
        headers.insert(
            reqwest::header::ACCEPT,
            reqwest::header::HeaderValue::from_static(
                "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
            ),
        );
        headers.insert(
            reqwest::header::ACCEPT_LANGUAGE,
            reqwest::header::HeaderValue::from_static("zh-CN,zh;q=0.9"),
        );
        let mut has_referer = false;
        for (k, v) in &entry.manifest.headers {
            if k.trim().eq_ignore_ascii_case("referer") {
                has_referer = true;
            }
            let name = reqwest::header::HeaderName::from_bytes(k.as_bytes())
                .map_err(|e| format!("爬虫请求头名称 `{k}` 无效：{e}"))?;
            let value = reqwest::header::HeaderValue::from_str(v)
                .map_err(|e| format!("爬虫请求头 `{k}` 的值无效：{e}"))?;
            headers.insert(name, value);
        }
        if !has_referer {
            let site_ref = if !entry.manifest.site.trim().is_empty() {
                let s = entry.manifest.site.trim().trim_end_matches('/');
                if s.starts_with("http://") || s.starts_with("https://") {
                    Some(format!("{s}/"))
                } else {
                    Some(format!("https://{s}/"))
                }
            } else {
                url::Url::parse(url).ok().map(|u| {
                    let mut origin = format!("{}://{}", u.scheme(), u.host_str().unwrap_or(""));
                    if let Some(port) = u.port() {
                        origin.push_str(&format!(":{port}"));
                    }
                    format!("{origin}/")
                })
            };
            if let Some(referer) = site_ref {
                if let Ok(v) = reqwest::header::HeaderValue::from_str(&referer) {
                    headers.insert(reqwest::header::REFERER, v);
                }
            }
        }
        if !entry.manifest.cookie.trim().is_empty() {
            let value = reqwest::header::HeaderValue::from_str(entry.manifest.cookie.trim())
                .map_err(|e| format!("Cookie 无效：{e}"))?;
            headers.insert(reqwest::header::COOKIE, value);
        } else if let Some(origin) = pow_origin(url) {
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs() as i64;
            let mut map = self.pow_cookies.lock();
            if let Some((cookie, exp)) = map.get(&origin) {
                if *exp > now {
                    if let Ok(v) = reqwest::header::HeaderValue::from_str(cookie) {
                        headers.insert(reqwest::header::COOKIE, v);
                    }
                } else {
                    map.remove(&origin);
                }
            }
        }
        let attempts: usize = if entry.manifest.override_retries {
            entry.manifest.retry_count.clamp(1, 20) as usize
        } else {
            FETCH_ATTEMPTS
        };
        let mut last_error = String::new();
        for attempt in 0..attempts {
            self.wait_pace_slot(&pace_key).await;
            let resp = match client.get(url).headers(headers.clone()).send().await {
                Ok(resp) => resp,
                Err(e) => {
                    self.mark_pace_slot(&pace_key, pace_base_ms, pace_jitter_max_ms);
                    last_error = format!("请求{label}失败: {}", error_chain(&e));
                    if attempt + 1 < attempts {
                        tracing::warn!(
                            "crawler fetch {} attempt {}/{} failed: {}; retrying",
                            url,
                            attempt + 1,
                            attempts,
                            last_error
                        );
                        tokio::time::sleep(retry_delay(attempt, None)).await;
                        continue;
                    }
                    last_error.push_str("；若服务器无法访问该站点，请在「爬虫设置」中填写代理 / Cookie / User-Agent 后重试");
                    return Err(last_error);
                }
            };
            let mut status = resp.status();
            if status == reqwest::StatusCode::NOT_FOUND {
                self.mark_pace_slot(&pace_key, pace_base_ms, pace_jitter_max_ms);
                return Ok(None);
            }
            // retry_after 必须在读取响应体前解析（resp.text() 会消费 resp）
            let retry_after = parse_retry_after(resp.headers());
            if !status.is_success() {
                let origin = pow_origin(url).unwrap_or_default();
                // 部分站点（海角网等）在边缘用 JS SHA-256 工作量证明 Cookie 拦截非浏览器请求：
                // 403 页面给出 `var c="..."` 与 `document.cookie="hjv="+n; ...`，
                // 前端算到 sha256(c:n) 前 3 个十六进制位为 0 后写 Cookie 并 reload。
                // 后端直接解同一个哈希并缓存 Cookie，下一次请求自动带上，无需用户手填 Cookie。
                if status == reqwest::StatusCode::FORBIDDEN && !origin.is_empty() {
                    if let Ok(body_text) = resp.text().await {
                        if let Some((challenge, cookie_name)) = parse_pow_challenge(&body_text) {
                            if let Some(cookie) = solve_pow_cookie(&challenge, &cookie_name) {
                                self.pow_cookies.lock().insert(
                                    origin.clone(),
                                    (
                                        cookie.clone(),
                                        std::time::SystemTime::now()
                                            .duration_since(std::time::UNIX_EPOCH)
                                            .unwrap_or_default()
                                            .as_secs() as i64
                                            + 86400,
                                    ),
                                );
                                let mut retry_headers = headers.clone();
                                if let Ok(v) = reqwest::header::HeaderValue::from_str(&cookie) {
                                    retry_headers.insert(reqwest::header::COOKIE, v);
                                    let retry = client.get(url).headers(retry_headers).send().await;
                                    self.mark_pace_slot(&pace_key, pace_base_ms, pace_jitter_max_ms);
                                    match retry {
                                        Ok(retry_resp) if retry_resp.status().is_success() => {
                                            match retry_resp.text().await {
                                                Ok(text) => return Ok(Some(text)),
                                                Err(e) => {
                                                    last_error = format!("读取{label}失败: {}", error_chain(&e));
                                                    if attempt + 1 < attempts {
                                                        tokio::time::sleep(retry_delay(attempt, None)).await;
                                                        continue;
                                                    }
                                                    return Err(last_error);
                                                }
                                            }
                                        }
                                        Ok(bad_resp) => {
                                            status = bad_resp.status();
                                            tracing::warn!(
                                                "crawler pow cookie solved for {origin} but retry got {status}"
                                            );
                                        }
                                        Err(e) => {
                                            tracing::warn!(
                                                "crawler pow cookie retry failed for {origin}: {}",
                                                error_chain(&e)
                                            );
                                        }
                                        Err(e) => {
                                            tracing::warn!(
                                                "crawler pow cookie retry failed for {origin}: {}",
                                                error_chain(&e)
                                            );
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
                self.mark_pace_slot(&pace_key, pace_base_ms, pace_jitter_max_ms);
                last_error = if status == reqwest::StatusCode::FORBIDDEN {
                    format!(
                        "{label}返回 HTTP 403（可能触发站点风控，请到爬虫设置填写 Cookie / User-Agent 或配置代理）"
                    )
                } else {
                    format!("{label}返回 HTTP {}", status.as_u16())
                };
                let retryable = status == reqwest::StatusCode::TOO_MANY_REQUESTS
                    || status == reqwest::StatusCode::REQUEST_TIMEOUT
                    || status.is_server_error();
                if retryable && attempt + 1 < attempts {
                    tracing::warn!(
                        "crawler fetch {} attempt {}/{} got {}; retrying",
                        url,
                        attempt + 1,
                        attempts,
                        last_error
                    );
                    tokio::time::sleep(retry_delay(attempt, retry_after)).await;
                    continue;
                }
                return Err(last_error);
            }
            match resp.text().await {
                Ok(text) => {
                    self.mark_pace_slot(&pace_key, pace_base_ms, pace_jitter_max_ms);
                    return Ok(Some(text));
                }
                Err(e) => {
                    self.mark_pace_slot(&pace_key, pace_base_ms, pace_jitter_max_ms);
                    last_error = format!("读取{label}失败: {}", error_chain(&e));
                    if attempt + 1 < attempts {
                        tracing::warn!(
                            "crawler fetch body {} attempt {}/{} failed: {}; retrying",
                            url,
                            attempt + 1,
                            attempts,
                            last_error
                        );
                        tokio::time::sleep(retry_delay(attempt, None)).await;
                        continue;
                    }
                    return Err(last_error);
                }
            }
        }
        Err(last_error)
    }

    fn is_search_target(resolved: &ResolvedUrl) -> bool {
        !resolved.keyword.trim().is_empty()
    }

    fn page_label(resolved: &ResolvedUrl) -> &'static str {
        if Self::is_search_target(resolved) {
            "搜索页"
        } else {
            "作者主页"
        }
    }

    fn page_url_for(
        &self,
        entry: &CrawlerEntry,
        resolved: &ResolvedUrl,
        page: u32,
    ) -> Result<String, String> {
        if Self::is_search_target(resolved) {
            let cfg = &entry.manifest.search;
            if page <= 1 {
                return Ok(resolved.author_url.clone());
            }
            let tpl = if !cfg.page_url.trim().is_empty() {
                cfg.page_url.trim().to_string()
            } else if cfg.url.contains("{page}") {
                cfg.url.trim().to_string()
            } else {
                return Ok(resolved.author_url.clone());
            };
            let mut vars = resolved.vars.clone();
            vars.insert("search_url".into(), resolved.author_url.clone());
            vars.insert("author_url".into(), resolved.author_url.clone());
            vars.insert("page".into(), page.to_string());
            vars.insert("next_page".into(), page.saturating_add(1).to_string());
            let expanded = expand_template(&tpl, &vars)?;
            return resolve_against(&resolved.author_url, &expanded);
        }
        let cfg = &entry.manifest.url;
        if page < cfg.page_start.max(1) {
            return Ok(resolved.author_url.clone());
        }
        let mut vars = resolved.vars.clone();
        vars.insert("author_url".into(), resolved.author_url.clone());
        vars.insert("page".into(), page.to_string());
        let next = page.saturating_add(1).to_string();
        vars.insert("next_page".into(), next);
        let expanded = expand_template(cfg.page_url.trim(), &vars)?;
        resolve_against(&resolved.author_url, &expanded)
    }

    fn max_pages_for(entry: &CrawlerEntry, resolved: &ResolvedUrl, new_only: bool) -> u32 {
        let n = if Self::is_search_target(resolved) {
            if new_only {
                entry.manifest.search.new_max_pages
            } else {
                entry.manifest.search.max_pages
            }
        } else if new_only {
            entry.manifest.url.new_max_pages
        } else {
            entry.manifest.url.max_pages
        };
        n.clamp(1, 200)
    }

    fn search_supports_more_pages(entry: &CrawlerEntry) -> bool {
        !entry.manifest.search.page_url.trim().is_empty() || entry.manifest.search.url.contains("{page}")
    }

    fn page_has_next(
        &self,
        entry: &CrawlerEntry,
        resolved: &ResolvedUrl,
        html: &str,
        page: u32,
    ) -> Result<bool, String> {
        let search = Self::is_search_target(resolved);
        let pat = if search {
            entry.manifest.search.next_page_regex.trim()
        } else {
            entry.manifest.url.next_page_regex.trim()
        };
        if pat.is_empty() {
            return Ok(true);
        }
        let next = page.saturating_add(1).to_string();
        let mut expanded = pat
            .replace("{next_page}", &next)
            .replace("{page}", &next);
        if search {
            let kw = resolved.vars.get("keyword").cloned().unwrap_or_default();
            let kwq = resolved
                .vars
                .get("keyword_query")
                .cloned()
                .unwrap_or_default();
            expanded = expanded
                .replace("{keyword_query}", &kwq)
                .replace("{keyword_raw}", &resolved.keyword)
                .replace("{keyword}", &kw);
        }
        let re = Regex::new(&expanded).map_err(|e| format!("翻页正则无效：{e}"))?;
        Ok(re.is_match(html))
    }

    pub async fn fetch_all_posts(
        &self,
        entry: &CrawlerEntry,
        resolved: &ResolvedUrl,
    ) -> Result<(String, Vec<CrawlerPost>), String> {
        self.fetch_all_posts_mode(entry, resolved, false).await
    }

    /// 订阅创建 / 补全历史时使用：分页抓取加入防风控随机间隔。
    pub async fn fetch_all_posts_paced(
        &self,
        entry: &CrawlerEntry,
        resolved: &ResolvedUrl,
    ) -> Result<(String, Vec<CrawlerPost>), String> {
        self.fetch_all_posts_mode(entry, resolved, true).await
    }

    async fn fetch_all_posts_mode(
        &self,
        entry: &CrawlerEntry,
        resolved: &ResolvedUrl,
        paced: bool,
    ) -> Result<(String, Vec<CrawlerPost>), String> {
        let search = Self::is_search_target(resolved);
        let label = Self::page_label(resolved);
        let first_url = self.page_url_for(entry, resolved, 1)?;
        let first_html = if paced {
            self.fetch_text_paced(entry, &first_url, label).await?
        } else {
            self.fetch_text(entry, &first_url, label).await?
        }
        .ok_or_else(|| {
            if search {
                format!("搜索页不存在（HTTP 404）：{first_url}")
            } else {
                "作者主页不存在（HTTP 404）".to_string()
            }
        })?;
        let author_name = if search {
            resolved.keyword.clone()
        } else {
            parse_author_name_with(entry, &first_html, resolved)
        };
        let first_page_url = first_url;
        let mut all: Vec<CrawlerPost> = Vec::new();
        let mut seen: HashSet<String> = HashSet::new();
        let max_pages = Self::max_pages_for(entry, resolved, false);
        for page in 1..=max_pages {
            if page > 1 && search && !Self::search_supports_more_pages(entry) {
                break;
            }
            let (html, page_url) = if page == 1 {
                (first_html.clone(), first_page_url.clone())
            } else {
                let page_url = self.page_url_for(entry, resolved, page)?;
                let fetched = if paced {
                    self.fetch_text_paced(entry, &page_url, label).await?
                } else {
                    self.fetch_text(entry, &page_url, label).await?
                };
                match fetched {
                    Some(h) => (h, page_url),
                    None => break,
                }
            };
            let posts = parse_page_posts_with(entry, &html, &page_url, resolved)?;
            if posts.is_empty() {
                break;
            }
            let mut new_count = 0usize;
            for p in posts {
                if seen.insert(p.id.clone()) {
                    all.push(p);
                    new_count += 1;
                }
            }
            if page > 1 && new_count == 0 {
                break;
            }
            if !self.page_has_next(entry, resolved, &html, page)? {
                break;
            }
        }
        if all.is_empty() {
            if search {
                return Err(format!(
                    "关键词「{}」没有搜索到作品，请检查关键词或爬虫「{}」的 search/posts 规则",
                    resolved.keyword, entry.manifest.name
                ));
            }
            return Err(format!(
                "作者主页（{}）没有找到文章，请检查链接或爬虫「{}」的 posts 规则",
                resolved.author_id, entry.manifest.name
            ));
        }
        Ok((author_name, all))
    }

    pub async fn fetch_new_posts(
        &self,
        entry: &CrawlerEntry,
        resolved: &ResolvedUrl,
        seen: &HashSet<String>,
    ) -> Result<Vec<CrawlerPost>, String> {
        let search = Self::is_search_target(resolved);
        let label = Self::page_label(resolved);
        let mut out: Vec<CrawlerPost> = Vec::new();
        let mut emitted: HashSet<String> = HashSet::new();
        let max_pages = Self::max_pages_for(entry, resolved, true);
        for page in 1..=max_pages {
            if page > 1 && search && !Self::search_supports_more_pages(entry) {
                break;
            }
            let page_url = self.page_url_for(entry, resolved, page)?;
            let Some(html) = self.fetch_text_paced(entry, &page_url, label).await? else {
                break;
            };
            let posts = parse_page_posts_with(entry, &html, &page_url, resolved)?;
            if posts.is_empty() {
                break;
            }
            let mut all_seen = true;
            for p in posts {
                if seen.contains(&p.id) {
                    continue;
                }
                all_seen = false;
                if emitted.insert(p.id.clone()) {
                    out.push(p);
                }
            }
            if all_seen {
                break;
            }
            if !self.page_has_next(entry, resolved, &html, page)? {
                break;
            }
        }
        Ok(out)
    }

    pub async fn fetch_article_video(
        &self,
        entry: &CrawlerEntry,
        url: &str,
        prefer_resolution: &str,
    ) -> Result<Option<(String, String)>, String> {
        let html = self
            .fetch_text_paced(entry, url, "文章页面")
            .await?
            .ok_or_else(|| "文章页面不存在（HTTP 404）".to_string())?;
        let Some((mut video_url, title)) = parse_article_video_with_pref(entry, &html, prefer_resolution) else {
            return Ok(None);
        };
        if !video_url.starts_with("http://") && !video_url.starts_with("https://") {
            if let Ok(base) = url::Url::parse(url) {
                if let Ok(joined) = base.join(&video_url) {
                    video_url = joined.to_string();
                }
            }
        }
        Ok(Some((video_url, title)))
    }

    /// 文章页解析：视频直链 + 标题 + 封面图（优先使用页面提供的首张海报图，多张取首张）。
    pub async fn fetch_article_media_best_effort(
        &self,
        entry: &CrawlerEntry,
        url: &str,
        prefer_resolution: &str,
    ) -> Result<Option<ArticleMedia>, String> {
        let html = self
            .fetch_text_paced(entry, url, "文章页面")
            .await?
            .ok_or_else(|| "文章页面不存在（HTTP 404）".to_string())?;
        let title = if entry.manifest.article.title_regex.trim().is_empty() {
            String::new()
        } else {
            Regex::new(entry.manifest.article.title_regex.trim())
                .ok()
                .and_then(|re| re.captures(&html))
                .and_then(|caps| extract_capture(&caps, &entry.manifest.article.title_group, &["title"]))
                .map(|s| decode_html_entities(s.trim()))
                .unwrap_or_default()
        };
        let title = if title.is_empty() {
            Regex::new(r"(?is)<title[^>]*>\s*([^<]+)\s*</title>")
                .ok()
                .and_then(|re| re.captures(&html))
                .and_then(|caps| caps.get(1))
                .map(|m| decode_html_entities(m.as_str().trim()))
                .unwrap_or_default()
        } else {
            title
        };
        let images: Vec<String> = parse_article_images(&html, url).into_iter().take(8).collect();
        let cover_url = images.first().cloned().unwrap_or_default();
        let video_url = parse_article_video_with_pref(entry, &html, prefer_resolution)
            .map(|(u, _)| absolutize_url(url, &u))
            .unwrap_or_default();
        Ok(Some(ArticleMedia {
            video_url,
            title,
            cover_url,
            image_candidates: images,
        }))
    }

    /// 文章页解析：视频直链 + 标题 + 封面图，用于爬虫影院直接播放和海报展示。
    pub async fn fetch_article_media(
        &self,
        entry: &CrawlerEntry,
        url: &str,
        prefer_resolution: &str,
    ) -> Result<Option<ArticleMedia>, String> {
        let html = self
            .fetch_text_paced(entry, url, "文章页面")
            .await?
            .ok_or_else(|| "文章页面不存在（HTTP 404）".to_string())?;
        let Some((video_url, title)) = parse_article_video_with_pref(entry, &html, prefer_resolution) else {
            return Ok(None);
        };
        let video_url = absolutize_url(url, &video_url);
        let cover = parse_article_cover(&html);
        let cover_url = if cover.is_empty() {
            String::new()
        } else {
            absolutize_url(url, &cover)
        };
        Ok(Some(ArticleMedia {
            video_url,
            title,
            cover_url,
            image_candidates: parse_article_images(&html, url).into_iter().take(8).collect(),
        }))
    }

    /// 按 crawler_id（或 URL 自动匹配）找到爬虫条目。
    pub fn entry_for_url_or_id(&self, crawler_id: &str, url: &str) -> Option<CrawlerEntry> {
        let id = crawler_id.trim();
        if !id.is_empty() {
            return self.get(id).filter(|e| e.manifest.enabled)
        }
        let entries = self.state.read().entries.clone();
        for entry in entries.iter().filter(|e| e.manifest.enabled) {
            let Ok(re) = Regex::new(&entry.manifest.url.match_regex) else {
                continue;
            };
            if re.is_match(url) {
                return Some(entry.clone());
            }
        }
        // 流媒体 CDN 链接通常不是作者页链接：退回到站点 host 相同的已启用爬虫。
        let host = url::Url::parse(url)
            .ok()
            .and_then(|u| u.host_str().map(|h| h.to_ascii_lowercase()));
        if let Some(host) = host {
            for entry in entries.iter().filter(|e| e.manifest.enabled) {
                let site = entry.manifest.site.trim();
                let site_host = if site.is_empty() {
                    entry
                        .manifest
                        .url
                        .author_url
                        .trim()
                        .trim_start_matches("http://")
                        .trim_start_matches("https://")
                        .split('/')
                        .next()
                        .unwrap_or("")
                        .to_ascii_lowercase()
                } else {
                    site.trim_start_matches("http://")
                        .trim_start_matches("https://")
                        .split('/')
                        .next()
                        .unwrap_or("")
                        .to_ascii_lowercase()
                };
                if !site_host.is_empty() && (host == site_host || host.ends_with(&format!(".{site_host}"))) {
                    return Some(entry.clone());
                }
            }
        }
        entries.iter().find(|e| e.manifest.enabled).cloned()
    }

    fn build_upstream_headers(
        &self,
        entry: &CrawlerEntry,
        url: &str,
        referer: &str,
    ) -> Result<reqwest::header::HeaderMap, String> {
        let ua = if entry.manifest.user_agent.trim().is_empty() {
            USER_AGENT
        } else {
            entry.manifest.user_agent.trim()
        };
        let mut headers = reqwest::header::HeaderMap::new();
        headers.insert(
            reqwest::header::USER_AGENT,
            reqwest::header::HeaderValue::from_str(ua)
                .map_err(|e| format!("User-Agent 无效：{e}"))?,
        );
        headers.insert(
            reqwest::header::ACCEPT,
            reqwest::header::HeaderValue::from_static("*/*"),
        );
        let mut has_referer = false;
        for (k, v) in &entry.manifest.headers {
            if k.trim().eq_ignore_ascii_case("referer") {
                has_referer = true;
            }
            let name = reqwest::header::HeaderName::from_bytes(k.as_bytes())
                .map_err(|e| format!("爬虫请求头名称 `{k}` 无效：{e}"))?;
            let value = reqwest::header::HeaderValue::from_str(v)
                .map_err(|e| format!("爬虫请求头 `{k}` 的值无效：{e}"))?;
            headers.insert(name, value);
        }
        if !has_referer {
            let ref_url = if !referer.trim().is_empty() {
                referer.trim().to_string()
            } else if !entry.manifest.site.trim().is_empty() {
                let s = entry.manifest.site.trim().trim_end_matches('/');
                if s.starts_with("http://") || s.starts_with("https://") {
                    format!("{s}/")
                } else {
                    format!("https://{s}/")
                }
            } else {
                url::Url::parse(url)
                    .ok()
                    .map(|u| {
                        let mut origin = format!("{}://{}", u.scheme(), u.host_str().unwrap_or(""));
                        if let Some(port) = u.port() {
                            origin.push_str(&format!(":{port}"));
                        }
                        format!("{origin}/")
                    })
                    .unwrap_or_default()
            };
            if let Ok(v) = reqwest::header::HeaderValue::from_str(&ref_url) {
                headers.insert(reqwest::header::REFERER, v);
            }
        }
        if !entry.manifest.cookie.trim().is_empty() {
            let value = reqwest::header::HeaderValue::from_str(entry.manifest.cookie.trim())
                .map_err(|e| format!("Cookie 无效：{e}"))?;
            headers.insert(reqwest::header::COOKIE, value);
        } else if let Some(origin) = pow_origin(url) {
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs() as i64;
            let mut map = self.pow_cookies.lock();
            if let Some((cookie, exp)) = map.get(&origin) {
                if *exp > now {
                    if let Ok(v) = reqwest::header::HeaderValue::from_str(cookie) {
                        headers.insert(reqwest::header::COOKIE, v);
                    }
                } else {
                    map.remove(&origin);
                }
            }
        }
        Ok(headers)
    }

    fn stream_client_for(&self, entry: &CrawlerEntry) -> Result<reqwest::Client, String> {
        let proxy = entry.manifest.proxy.trim();
        let builder = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(10))
            .pool_idle_timeout(Duration::from_secs(45));
        let builder = if proxy.is_empty() {
            builder
        } else {
            let p = reqwest::Proxy::all(proxy).map_err(|e| format!("代理地址无效：{e}"))?;
            builder.proxy(p)
        };
        builder
            .build()
            .map_err(|e| format!("创建流媒体请求客户端失败：{e}"))
    }

    /// 给爬虫影院流代理/封面代理发上游 GET；不设总超时，避免长视频流被 25s 客户端超时掐断。
    pub async fn open_upstream(
        &self,
        crawler_id: &str,
        url: &str,
        referer: &str,
        range: Option<&str>,
    ) -> Result<reqwest::Response, String> {
        let url = url.trim();
        if !url.starts_with("http://") && !url.starts_with("https://") {
            return Err("只允许代理 http/https 地址".into());
        }
        let entry = self
            .entry_for_url_or_id(crawler_id, url)
            .ok_or_else(|| "未找到可用的爬虫配置".to_string())?;
        let mut headers = self.build_upstream_headers(&entry, url, referer)?;
        if let Some(r) = range.map(str::trim).filter(|s| !s.is_empty()) {
            if let Ok(v) = reqwest::header::HeaderValue::from_str(r) {
                headers.insert(reqwest::header::RANGE, v);
            }
        }
        let client = self.stream_client_for(&entry)?;
        client
            .get(url)
            .headers(headers)
            .send()
            .await
            .map_err(|e| format!("请求上游失败：{}", error_chain(&e)))
    }

    pub async fn test_crawler(
        &self,
        crawler_id: &str,
        raw_url: &str,
        check_article: bool,
    ) -> Result<Value, String> {
        let (entry, resolved) = if crawler_id.trim().is_empty() {
            self.resolve_url(raw_url)?
        } else {
            let entry = self
                .get(crawler_id)
                .ok_or_else(|| format!("指定的爬虫 `{}` 不存在", crawler_id.trim()))?;
            let resolved = entry.resolve_url(raw_url)?;
            (entry, resolved)
        };
        self.test_resolved(&entry, &resolved, check_article).await
    }

    pub async fn test_search_crawler(
        &self,
        crawler_id: &str,
        keyword: &str,
        origin_hint: &str,
        check_article: bool,
        prefer_resolution: &str,
    ) -> Result<Value, String> {
        let hint = if origin_hint.trim().is_empty() {
            None
        } else {
            Some(origin_hint.trim())
        };
        let (entry, resolved) = self.resolve_keyword(crawler_id, keyword, hint)?;
        self.test_resolved_with_pref(&entry, &resolved, check_article, prefer_resolution)
            .await
    }

    async fn test_resolved(
        &self,
        entry: &CrawlerEntry,
        resolved: &ResolvedUrl,
        check_article: bool,
    ) -> Result<Value, String> {
        self.test_resolved_with_pref(entry, resolved, check_article, "").await
    }

    async fn test_resolved_with_pref(
        &self,
        entry: &CrawlerEntry,
        resolved: &ResolvedUrl,
        check_article: bool,
        prefer_resolution: &str,
    ) -> Result<Value, String> {
        let (author_name, posts) = self.fetch_all_posts(entry, resolved).await?;
        let latest_title = posts.first().map(|p| p.title.as_str()).unwrap_or("");
        let groups = entry.folder_match_groups(&author_name, latest_title);
        let keywords = flatten_match_keywords(&groups);
        let video = if check_article {
            if let Some(first_post) = posts.first() {
                match self
                    .fetch_article_video(entry, &first_post.url, prefer_resolution)
                    .await
                {
                    Ok(Some((url, title))) => json!({
                        "ok": true,
                        "url": url,
                        "title": title,
                        "post_id": first_post.id,
                        "post_url": first_post.url,
                    }),
                    Ok(None) => json!({
                        "ok": false,
                        "error": "文章页面未解析到 m3u8 视频（请检查 article.video_regexes）",
                        "post_id": first_post.id,
                        "post_url": first_post.url,
                    }),
                    Err(e) => json!({
                        "ok": false,
                        "error": e,
                        "post_id": first_post.id,
                        "post_url": first_post.url,
                    }),
                }
            } else {
                json!({"ok": false, "error": "没有作品可测试视频"})
            }
        } else {
            Value::Null
        };
        Ok(json!({
            "crawler": crawler_public_info(entry),
            "source": if Self::is_search_target(resolved) { "search" } else { "author" },
            "keyword": resolved.keyword,
            "author_id": resolved.author_id,
            "author_url": resolved.author_url,
            "origin": resolved.origin,
            "author_name": author_name,
            "posts_count": posts.len(),
            "latest": posts.iter().take(5).map(|p| json!({"id": p.id, "url": p.url, "title": p.title})).collect::<Vec<_>>(),
            "first": posts.last().map(|p| json!({"id": p.id, "url": p.url, "title": p.title})),
            "match_groups": groups,
            "match_keywords": keywords,
            "video": video,
        }))
    }
}

pub const CRAWLER_AUTHORING_GUIDE: &str = r####"你是「Ark-push」的订阅爬虫编写助手。
请根据下面的目标网址，实际访问并分析该网站的作者主页、作品列表页和文章页 HTML，然后为该网站编写一个可直接导入的爬虫 JSON 文件。

目标网址（作者主页/订阅链接）：[[TARGET_URL]]

==============================
一、交付要求
==============================
1. 只输出一个 JSON 对象（放在一个 ```json 代码块里即可），不要输出脚本、Python/JS 代码或额外解释。
2. 文件保存为 `<id>.crawler.json`，用户会在「增强功能 → 爬虫 → 添加爬虫」中粘贴或导入（支持一次选择多个 `.crawler.json` 文件批量导入；如果导入的爬虫 id/名称与已有爬虫重名但文件内容不同，系统会自动重命名，不会覆盖已有爬虫）。
3. 运行时没有 Node/Python，爬虫是声明式 JSON 配置；HTML 抓取用 HTTP GET，正则使用 Rust regex 语法：
   - 命名捕获组必须写 `(?P<name>...)`（不要用 `(?<name>...)`）。
   - 不支持环视（lookahead/lookbehind）和反向引用（\1）；需要时改用多次简单正则或 split。
   - HTML 实体（&amp; 等）会自动解码，不需要在正则里额外处理。
4. 必须实际抓取目标网址和至少一篇作品文章页来确认真实 HTML 结构，再写正则；不要凭空猜测类名或字段。
5. 若目标网址页面依赖登录、验证码、JS 渲染或你无法访问，请在 JSON 之前用一句话说明无法访问原因；否则直接给最终 JSON。
6. 该爬虫必须同时写好：
   - `url.match` 与 `url.author_url`：识别该网站作者主页链接并生成标准作者页链接；
   - `author_name` / `posts` / `article`：抓作者名、作品列表、分页、文章页 m3u8 视频；
   - `modes`：这个网站的订阅模式选项（值只能是 full / resume，标签和说明可按该网站语义自定义，可只开放其中一个）；
   - `folder_match`：这个网站专用的「自动匹配文件夹」规则，必须作者名优先、作品标题前缀兜底（含中文 description 与 rules）；
   - `search`（推荐）：关键词搜索订阅配置，让用户在「添加订阅 → 关键词订阅」中只输入关键词（如演员名）就能搜索并订阅该关键词的结果。
   - 运行时设置（`site` / `cookie` / `user_agent` / `cooldown_secs` / `max_concurrency` / `override_retries` / `retry_count` / `proxy`）均为可选字段：可以在 JSON 中给出合理默认值，也可以省略，之后由用户在「爬虫设置」弹窗中配置并自动保存。
   - 站点若带 Cloudflare 的 JS 工作量证明（PoW）Cookie 挑战（例如返回 403 页面里有 `var c="..."` 与 `document.cookie="hjv="+n`，要求 `sha256(c + ":" + n)` 前 3 位为 0），后端已内置自动求解并缓存该 Cookie，无需在 `description` 里要求用户手填，也不要把挑战页误判成登录墙。只有确需登录态或人工验证码时才在 `description` 里提醒填写 Cookie / User-Agent 或代理。
7. 写完后自查：JSON 能被解析；所有正则能编译；所有 `{占位符}` 都在本文档列出的可用范围内；`url.match` 与 `author_url` 生成的标准链接都能匹配；用目标网址走一遍能解析出作者名、作品列表、标题和文章页 m3u8 地址；实际请求作者页第 2 页、搜索页第 2 页确认分页模板正确。

==============================
二、完整字段规范
==============================
顶层字段（不要添加未列出的字段，多余字段会被校验拒绝）：
- `schema`: 固定为 1
- `id`: 爬虫唯一标识，小写字母/数字/下划线/连字符，长度 1~40；例如 `example_site`
- `name`: 显示名称（中文，≤60 字），例如 `示例站点`
- `version`: 版本号，例如 `1.0.0`
- `description`: 适配的网站/页面说明
- `enabled`: true 或 false（导入后是否启用）
- `url`: 链接识别与分页配置（见下）
- `headers`: 可选，额外 HTTP 请求头对象，例如 `{"Referer": "https://example.com/"}`；不写则用默认浏览器 UA。Cookie 与 User-Agent 推荐改用下面的 `cookie` / `user_agent` 字段（旧文件中的 headers.Cookie / headers.User-Agent 会自动迁移）
- `site`: 可选，网站根地址（例如 `https://www.example.com`）；不写时取 `search.site`，用于「爬虫设置」面板展示，也可作为 `search.site` 的默认值
- `cookie`: 可选，请求 Cookie 字符串（遇到登录墙或访问不稳定时由用户在「爬虫设置」中填写；也可直接写在爬虫 JSON 里；JS PoW 挑战页由后端自动求解，不需要填）
- `user_agent`: 可选，自定义 User-Agent；留空使用默认浏览器 UA
- `cooldown_secs`: 可选，每次请求前的冷却秒数（0~3600，默认 0）。运行时对订阅后台检查、分页补全历史、文章页抓取在未配置冷却时也会自动加 0.45~1.2 秒随机间隔；如需更保守可设为 2~5 秒，实际等待会在冷却基础上再加最多 50% 的随机抖动，避免固定节奏触发风控
- `max_concurrency`: 可选，同一爬虫最大并发请求数（0 表示使用默认值 1，范围 1~16；建议保持 0 或 1，避免并发请求触发站点风控）。后端没有全局云盘排队机制，站点防风控靠单爬虫串行间隔 + 接口缓存减少实际请求次数
- `override_retries`: 可选，是否覆盖全局失败重试次数（默认 false）
- `retry_count`: 可选，覆盖全局时的总尝试次数（1~20；`override_retries=true` 且为 0 时按 3 次）；运行时会自动使用指数退避 + 随机抖动，遇到 HTTP 429/503 会遵守 `Retry-After`，无需在爬虫里写重试逻辑
- `proxy`: 可选，该爬虫独立代理地址（例如 `http://127.0.0.1:7890`；填 `null` 表示该爬虫不使用代理）
- `author_name`: 作者名提取规则
- `posts`: 作品列表提取规则
- `article`: 文章页视频提取规则
- `search`: 可选（推荐），关键词搜索订阅配置（见下）
- `modes`: 订阅模式数组（至少 1 项）
- `folder_match`: 自动匹配文件夹规则

1) url 对象
- `match`（必填）: 正则，匹配用户输入的作者主页链接（如 `https://www.example.com/author/123/`），必须包含命名捕获组 `(?P<author_id>...)` 提取作者 ID（数字或字符串都可以）。注意也要能匹配 `author_url` 模板生成的标准链接，因为后台定时检查时用标准链接。
- `author_url`（必填）: 作者标准主页链接模板，例如 `{origin}/author/{author_id}/new/`。可用占位符：`{origin}`（协议+域名+端口，如 https://www.example.com）、`{host}`（仅域名）、`{author_id}`（URL 命名捕获值）、以及 `match` 中定义的其他命名捕获组。
- `page_url`: 第 2 页及以后的分页链接模板，默认 `{author_url}page/{page}/`。可用占位符：`{author_url}`（标准作者主页）、`{page}`（页码，从 2 开始）、`{next_page}`（下一页页码），以及 `author_url` 可用占位符。若网站分页用 `?page=2`，写成 `{author_url}?page={page}`（注意此时 `author_url` 本身不要带问号查询）。
- `page_start`: 从第几页开始使用 `page_url`，默认 2（第 1 页始终抓 `author_url`）。通常不用改。
- `max_pages`: 完整订阅最多抓多少页，默认 60
- `new_max_pages`: 每次检查更新最多抓多少页，默认 30
- `next_page_regex`: 可选，正则；在页面 HTML 中匹配到才算还有下一页，例如 `"/page/{next_page}/"` 或 `rel="next"`。只支持替换 `{next_page}` / `{page}`（当前页页码，替换成下一页页码）；其他 `{2}` 之类会按正则量词原样保留。留空时运行时会一直翻到某页没有新作品/没有内容或达到 max_pages。
- 重要：`url.match` 里使用 `^https?://...`，普通域名前若有 www 可选，用 `(?:www\\.)?`；路径末尾用 `(?:/|$)` 兼容带/不带斜杠。
- 分页必须实测：用 `url.page_url` 实际请求第 2 页和第 3 页，确认返回的是对应页的作品列表而不是 404/第 1 页；例如海角网作者页第 2 页是 `{author_url}page/2/`（即 `/author/{id}/new/page/2/`，不是 `/author/{id}/new/2/`）。

2) author_name 对象
- `regexes`: 数组，按顺序尝试，取第一个非空结果：
  - `regex`: 正则，必须包含捕获组（推荐 `(?P<name>...)`）
  - `group`: 捕获组名，默认空（空时依次尝试 name、title、第 1 个捕获组）
  - `cut_before`: 可选字符串数组；捕获文本中若出现其中任意标记，只保留标记之前的部分（常用于 `<title>作者的最新发布 - 站点</title>` 去掉后缀）
  - `cut_after`: 可选字符串数组；只保留标记之后的部分
- `fallback`: 所有正则都失败时的兜底模板；可用 `{author_id}`、`{origin}`，留空则作者名为空（建议至少保留 `{author_id}` 或站点固定值，避免作者文件夹为空）。

3) posts 对象（作品列表）
- `item_regex`（必填）: 匹配列表中每篇作品的正则，需带命名捕获组：
  - 推荐 `(?P<id>...)` 作品 ID、`(?P<title>...)` 标题、可选 `(?P<url>...)` 链接、可选 `(?P<date>...)` 日期
  - 若标题需从 HTML 属性中取，注意转义和引号；如 `<a\s+href="(?P<url>/archives/\d+/)"[^>]*\stitle="(?P<title>[^"]+)"` 这类写法也可以在同一条正则里同时捕获 `id`，或配合 `id_regex`。
- `id_group`: 作品 ID 捕获组名，默认 `id`；若列表里没有 ID 可捕获，把它设为 `""` 并提供 `id_regex`
- `id_regex`: 从最终文章 URL 中提取 ID 的正则（需 1 个捕获组），例如 `/archives/(\d+)/`；用于列表项没有 `(?P<id>...)` 时
- `url_group`: 文章链接捕获组名，默认 `url`
- `url_template`: 用捕获值拼文章链接的模板，例如 `{origin}/archives/{id}/`。`url_template` 与 `url_group` 至少填一个；`url_template` 非空时优先。可用占位符：`{origin}`、`{host}`、`{author_id}`、`{author_url}`、`{author_name}`、`{page}`、所有 `item_regex` 的命名捕获组（如 `{id}`、`{url}`）
- `title_group`: 标题捕获组名，默认 `title`（必填且必须存在于 `item_regex`）
- `date_group`: 可选日期捕获组名，默认空
- 列表顺序（重要）：`item_regex` 必须按网站默认顺序抓取（通常是最新作品在前、最旧作品在后），同一页内和分页之间保持该顺序；订阅会自动反转为「最早 → 最新」逐个下载。续接订阅的「检查已下载并续下」依赖这个顺序和完整的作品列表来核对已下载记录（例如共 60 集、已下载到第 32 集，就从第 33 集继续），因此不要颠倒顺序、跳过历史页或漏抓作品。

4) article 对象（文章页视频）
- `video_regexes`: 数组，按顺序尝试，用第一个匹配成功且满足 m3u8 要求的结果：
  - `regex`: 正则，必须包含视频地址捕获组（推荐 `(?P<url>...)`）
  - `group`: 捕获组名，默认 `url`
  - `js_unescape`: 默认 true；如果视频 URL 在 JS 字符串里含 `\/`、`\u0026` 等转义，保持 true；若原文 URL 已正常可设 false
- `title_regex`: 可选，文章标题正则，例如 `(?is)<title[^>]*>(?P<title>.*?)</title>`，在作品标题为空时作为兜底
- `title_group`: 标题捕获组名，默认 `title`
- `require_m3u8`: 默认 true；视频地址必须包含 `.m3u8`（下载器只处理 m3u8）。若是相对路径，运行时会自动基于文章 URL 转成绝对地址。
- 若文章页有多个视频地址或多种写法，按优先级写多条 `video_regexes`；不要把 m3u8 正则写成只匹配某一种引号/转义形式。
- 多分辨率（重要）：如果文章页同时给出多个清晰度（例如 `"quality":"1080"` / `"720"`，或 URL 里带 `1080P_4000K`、`720p`），在对应规则上写 `"all_matches": true` 收集所有清晰度；用 `"resolution_group": "quality"` 从捕获组读取清晰度（数字或 1080p 均可）；也可写固定 `"resolution": "1080p"`，或留空由 URL 中的 `1080P`/`720p` 自动识别。订阅的「保存分辨率」（添加订阅时单独选择，默认取订阅下载设置里的全局保存分辨率）会按清晰度挑选对应的 m3u8：设置 1080p 就选 1080p，没有 1080p 时取不高于它的最高档（再没有则取最接近的最低档）；自动则取最高档。单清晰度规则不需要写这些字段。
- 若规则带 `resolution_group`，必须确保该捕获组存在于同一条 `regex` 中；`all_matches` 时每个匹配都会作为一个清晰度候选。
- 注意 JSON 中反斜杠要双写：正则 `\d` 写成 `"\\d"`，`\s` 写成 `"\\s"`；匹配 JS 转义的 `\/` 写成 `"\\\\/"`（在 JSON 里要正确转义）。

5) modes 对象（订阅模式，页面会按爬虫动态显示）
- 数组，至少 1 项，值只能是 `full` 或 `resume`，不能重复；可只开放一个或调整顺序：
  - `value`: `"full"` 表示完整订阅（从最早作品开始全部补齐，然后持续跟踪更新）；`"resume"` 表示续接订阅（可选择跳过历史、检查已下载续下或补全历史）
  - `label`: 下拉按钮显示名称（≤24 字），默认“完整订阅”/“续接订阅”
  - `description`: 该模式在这个网站上的说明（≤240 字），会显示在添加订阅弹窗里
- 续接订阅（resume）在添加/编辑订阅弹窗中由用户设置两个开关，爬虫无需新增任何字段：
  - 「跳过历史作品」对应 `resume_skip_history`（默认 true）：不下载已有历史作品，只下载订阅后新发布的作品；
  - 「检查已下载并续下」对应 `resume_check_downloaded`：检查已有完成下载记录（按文章链接或规范化后的作品标题 + 作者匹配），跳过已下载作品，把剩余历史按最早→最新排队并持续追更；例如共 60 集、已下载到第 32 集，就从第 33 集开始。开启它时会自动关闭跳过历史；两个开关都关闭时则补全全部历史作品。
  - 因此爬虫需要保证作品列表完整、顺序为最新→最旧、作品标题与文章页/下载记录中的标题尽量一致，才能让进度识别准确。
- 例如某网站首次抓取历史分页不稳定，可以只保留 resume；但通常两个都给。

6) folder_match 对象（该网站专用的自动匹配文件夹规则，必须作者名优先）
- `description`（必填）: 中文说明，≤240 字，描述这个网站的作品标题/作者名如何转成文件夹匹配关键词以及严格优先级：先按作者名（含作者名+数字后缀等变体）精确命中，作者名找不到时才按作品标题前 2~5 个字的前缀兜底，绝不因为标题前缀相近就把别的作者文件夹算作命中；匹配不到时使用默认订阅下载文件夹。
- `rules`（必填，至少 1 条）: 按优先级从高到低排列。后台先用第 1 组关键词搜索目录，只有第 1 组完全没命中时才用第 2 组，以此类推；同一组内任意关键词命中文件夹名即可（文件夹名包含关键词；匹配会自动归一化大小写、符号和中文拼音）。所有规则都没匹配到时才使用默认订阅下载文件夹。
- 规则公共字段：
  - `type`: 必填，`"author"`（从作者名生成）、`"title_prefix"`（从作品标题生成前缀）、`"title_regex"`（用正则从作品标题提取关键词）
  - `regex`: 可选（`title_regex` 必填；author/title_prefix 填了就先从源文本提取捕获组再处理）。必须带捕获组，推荐 `(?P<keyword>...)`
  - `group`: `regex` 使用的捕获组名；留空时依次尝试 keyword、name、第 1 个捕获组
  - `all_matches`: 默认 false；true 时提取正则所有匹配（如标题里多个演员），false 只取第一个匹配
  - `cut_before` / `cut_after`: 可选字符串数组，先按标记截断文本（同 author_name）
  - `strip_leading_regex` / `strip_trailing_regex`: 可选正则，取关键词前删掉标题前缀/后缀；请用 ^ 或 $ 锚定，例如 `^\[[^\]]+\]\s*` 去掉 `[字幕组] `
  - `split_regex`: 可选正则，把文本拆成多段分别作为关键词，例如 `[/、,，|]+`
  - `trim_chars`: 可选，两端要修剪掉的字符集合，默认会去掉空白和 `"'“”‘’【】[]()（）《》<>·.,，。:：!！?？-_|/\\` 等标点；设为 `""` 可关闭标点修剪
  - `collapse_whitespace`: 默认 true，把连续空白合并成一个空格
  - `lengths`: 前缀长度数组，只对 title_prefix 有意义，默认 `[2,3,4,5]`；表示取处理后标题的前 2/3/4/5 个字分别作为关键词（依次生成）
  - `min_length`: 关键词最短字数，默认 1；用于避免过短误匹配，title_prefix 建议设为 2
  - `max_keywords`: 单条规则最多保留几个关键词，默认 8，最大 8
- 推荐写法示例（按网站选择/组合）：
  A. 作者名优先 + 标题前 2~5 字兜底（默认推荐）：
     `{"type":"author"}` 然后 `{"type":"title_prefix","lengths":[2,3,4,5],"min_length":2}`
  B. 标题带 `[系列]` 前缀，先去前缀再取前 3~6 字：
     `{"type":"title_prefix","strip_leading_regex":"^\\[[^\\]]+\\]\\s*","lengths":[3,4,5,6],"min_length":2}`
  C. 标题格式 `[演员] 标题`，按方括号内演员名匹配文件夹：
     `{"type":"title_regex","regex":"^\\[(?P<keyword>[^\\]]+)\\]","group":"keyword"}`
  D. 标题里有 `演员：A/B/C` 或多个演员：
     `{"type":"title_regex","regex":"演员[:：](?P<keyword>[^\\n<|-]+)","split_regex":"[/、,，]+","min_length":2}`
  E. 站点标题格式是 `作品名 - 演员名`，按末尾演员名匹配：
     `{"type":"title_regex","regex":"-\\s*(?P<keyword>[^-]+?)\\s*$","group":"keyword","min_length":2}`
- 选规则前先观察作品标题实际格式和用户网盘里的文件夹命名习惯；若标题前缀会误匹配太广，优先用 title_regex 精确提取，或用 strip_leading_regex 去掉噪声前缀。

7) search 对象（关键词订阅，可选但推荐）
- 用于「添加订阅 → 关键词订阅」：用户只输入关键词（例如演员名），系统按 `search.site` + `search.url` 访问站点搜索页，用 `posts` 规则（或 `search.item_regex`）解析搜索结果并作为订阅持续更新。
- 字段：
  - `site`: 站点根地址（例如 `https://www.example.com`）；`url` 里用 `{origin}` / `{host}` / `{base}` 时必填，`url` 是完整绝对链接时可留空。
  - `url`（必填才启用关键词订阅）: 第 1 页搜索链接模板，必须是 http(s) 绝对链接或配合 `site`/`{origin}`。可用占位符：`{origin}`（站点根，如 https://www.example.com）、`{host}`、`{base}`（同 origin）、`{keyword}`（UTF-8 URL 编码后的关键词）、`{keyword_raw}`（原始关键词）、`{keyword_query}`（form 查询编码，空格为 `+`）、`{page}`（页码，默认替第 1 页为 1）。模板必须包含 `{keyword}`、`{keyword_raw}` 或 `{keyword_query}` 之一。
  - `page_url`: 第 2 页起的翻页模板，可用上面所有占位符以及 `{search_url}`（第 1 页完整搜索链接）、`{page}`、`{next_page}`；留空时：若 `url` 含 `{page}` 就用 `url`，否则只抓第 1 页。
  - `page_start`: 可分页起始页，默认 2（第 1 页用 `url`，从该页起用 `page_url`）。
  - `max_pages`: 完整订阅最多抓多少页搜索，默认 10；`new_max_pages`: 每次更新检查最多抓多少页，默认 5。关键词结果很多时（例如 20 页）请把 `max_pages` 调大（如 60），否则「第一条」只会是第 10 页最后一条而不是全站最早一条。
  - `next_page_regex`: 可选，同 `url.next_page_regex` 的写法（支持 `{next_page}`、`{page}`，以及 `{keyword}`/`{keyword_raw}`/`{keyword_query}`）；留空时程序会一直翻页直到某页没有作品（空结果页 / 404 / 标题为未找到）或达到 `max_pages`。**重要**：不要把作者页的分页规则直接套到搜索页；搜索页路径可能是 `/search/{keyword}/{page}/` 而不是 `/search/{keyword}/page/{page}/`，必须实际请求第 2 页确认返回的是第 2 页结果而不是 404 页。若翻页链接由 JS 渲染、原始 HTML 中没有下一页链接，请把 `next_page_regex` 留空并确保最后一页之后返回空结果；不要写一个永远匹配不到的 `next_page_regex`，否则只会抓第 1 页，导致「第一条」识别成第 1 页最后一条。
  - `page_url` / 分页自查（必做）：用 `search.page_url` 规则实际请求第 2 页和第 3 页，确认第 2 页 HTML 的标题/列表确实是第 2 页；再翻到最后一页，确认「第一条」应该是最后一页的最后一条（全站最早作品），而不是第 1 页最后一条。
  - `item_regex`: 可选；搜索结果列表 HTML 与作者页不同时填这里，捕获组规则（`id_group`、`id_regex`、`url_group`、`url_template`、`title_group`、`date_group`）沿用 `posts` 的定义；留空则复用 `posts.item_regex`。
  - 关键词订阅会把关键词本身当作作者名（用于「作者文件夹」命名和自动匹配文件夹），默认保存文件夹名也是该关键词。
  - 提示：如果搜索页分页参数是查询参数（如 `?search=关键词&page=2`），可写 `page_url: "{origin}/video/search?search={keyword_query}&page={page}"`；如果分页是路径末尾数字（如 `/search/关键词/2/`），必须写成 `{origin}/search/{keyword}/{page}/`，不要凭空猜成 `/page/{page}/`；如果搜索结果是相对链接，`posts.url_template` 建议用 `{origin}` 拼成绝对地址。

8) 防风控与稳定性要求（生成爬虫时必须考虑）
- 后端已取消全局云盘/站点请求排队与冷却机制；降低站点风控靠三件事：单爬虫串行（`max_concurrency` 0 或 1）+ 自动随机间隔、接口缓存减少重复调用、以及正确解析分页避免重复翻页。
- 即使不写 `cooldown_secs`，运行时也会对分页抓取/文章抓取自动加入 0.45~1.2 秒随机间隔；对容易风控的站点建议在 JSON 里写 `"cooldown_secs": 2`（或提醒用户在爬虫设置里配置），实际等待会带随机抖动。
- `next_page_regex` 必须基于真实页面 HTML 测试；如果站点靠 JS 渲染分页按钮而原始 HTML 无翻页链接，就留空并依赖「空结果页停止」，同时把 `max_pages` 设得足够覆盖全部历史页。
- 请求头使用默认浏览器 UA/Accept-Language 即可；若 403 页面是 Cloudflare 的 JS SHA-256 PoW 挑战，后端会自动求解并缓存 Cookie 后重试，不需要用户操作；若确需登录态或人工验证码，在 `description` 里说明需要在爬虫设置中填写 Cookie / User-Agent 或配置代理，不要试图用更高并发重试。
- 运行时已内置指数退避、随机抖动与 `Retry-After` 支持，爬虫 JSON 不需要写任何延时或重试脚本。

==============================
三、完整示例（不要照抄域名/正则，要按目标网站真实结构修改）
==============================
```json
{
  "schema": 1,
  "id": "example_site",
  "name": "示例站点",
  "version": "1.0.0",
  "description": "适配 example.com 作者页与文章页",
  "enabled": true,
  "site": "https://example.com",
  "url": {
    "match": "^https?://(?:www\\.)?example\\.com/author/(?P<author_id>\\d+)(?:/|$)",
    "author_url": "{origin}/author/{author_id}/new/",
    "page_url": "{author_url}page/{page}/",
    "page_start": 2,
    "max_pages": 60,
    "new_max_pages": 30,
    "next_page_regex": "/page/{next_page}/"
  },
  "headers": {},
  "author_name": {
    "regexes": [
      {
        "regex": "<span[^>]*class=\"[^\"]*blogger-name-text[^\"]*\"[^>]*>(?P<name>[^<]+)</span>",
        "group": "name",
        "cut_before": [],
        "cut_after": []
      },
      {
        "regex": "(?is)<title[^>]*>(?P<name>.*?)</title>",
        "group": "name",
        "cut_before": ["的最新发布", "|"],
        "cut_after": []
      }
    ],
    "fallback": "作者-{author_id}"
  },
  "posts": {
    "item_regex": "<a\\s+href=\"/archives/(?P<id>\\d+)/\"[^>]*\\stitle=\"(?P<title>[^\"]+)\"",
    "id_group": "id",
    "id_regex": "",
    "url_group": "url",
    "url_template": "{origin}/archives/{id}/",
    "title_group": "title",
    "date_group": ""
  },
  "article": {
    "video_regexes": [
      {
        "regex": "\"video\"\\s*:\\s*\\{\\s*\"url\"\\s*:\\s*\"(?P<url>[^\"]+)\"",
        "group": "url",
        "js_unescape": true
      },
      {
        "regex": "(?P<url>https?:\\\\?/\\\\?/[^\"'\\s<>]+?\\.m3u8(?:\\?[^\"'\\s<>]*)?)",
        "group": "url",
        "js_unescape": true
      }
    ],
    "title_regex": "(?is)<title[^>]*>(?P<title>.*?)</title>",
    "title_group": "title",
    "require_m3u8": true
  },
  "search": {
    "site": "https://example.com",
    "url": "{origin}/search/{keyword}/",
    "page_url": "{origin}/search/{keyword}/{page}/",
    "page_start": 2,
    "max_pages": 60,
    "new_max_pages": 30,
    "next_page_regex": "",
    "item_regex": ""
  },
  "modes": [
    {
      "value": "full",
      "label": "完整订阅",
      "description": "从最早的作品开始按顺序下载全部历史作品，之后持续跟踪新发布的作品。"
    },
    {
      "value": "resume",
      "label": "续接订阅",
      "description": "默认跳过已有历史作品，只下载订阅后新发布的作品；可在下方开关改为检查已下载并续下或补全历史。"
    }
  ],
  "folder_match": {
    "description": "优先按作者名匹配文件夹（含作者名后带数字后缀等变体）；作者名找不到时，才按作品标题前 2~5 个字的前缀兜底；匹配不到时使用默认订阅下载文件夹。",
    "rules": [
      {
        "type": "author"
      },
      {
        "type": "title_prefix",
        "lengths": [2, 3, 4, 5],
        "min_length": 2
      }
    ]
  }
}
```

==============================
四、输出前自检清单
==============================
- [ ] `schema` = 1；`id` 唯一；`name`/`version`/`description` 已填写。
- [ ] `url.match` 能匹配目标网址，且包含 `(?P<author_id>...)`；`url.author_url` 生成的标准链接也能被 `url.match` 匹配。
- [ ] `url.page_url` 与 `next_page_regex` 对应真实分页规则（或确认网站没有下一页标记时留空）；已实测第 2、3 页。
- [ ] `posts.item_regex` 能从真实列表 HTML 抓到 `id`（或 `id_regex`）和 `title`，能拼出可访问的文章 URL；列表顺序为网站默认的最新→最旧，历史分页完整，便于续接订阅的「检查已下载并续下」识别进度。
- [ ] `article.video_regexes` 能从真实文章页抓到 `.m3u8` 地址，并注意 JSON 反斜杠转义；文章页有多档清晰度时已配置 `all_matches` / `resolution_group`（或 `resolution`），可配合「保存分辨率」选择。
- [ ] 若网站提供搜索页，已写 `search.site` + `search.url`（含 `{keyword}` 或 `{keyword_query}`），并实际抓取搜索页第 1、2 页和最后一页确认真实 HTML 结构、分页 URL 与作品顺序；`search.item_regex` 留空时 `posts` 规则也能解析搜索结果；确认最后一页最后一条才是「第一条（最早作品）」。
- [ ] 防风控：后端没有全局排队机制；`max_concurrency` 保持 0 或 1；`cooldown_secs` 按站点风控强度设置或留 0 使用运行时自动随机间隔；分页规则不会导致提前停止翻页；若 403 为 JS PoW 挑战则无需手填 Cookie。
- [ ] `folder_match`：第 1 条规则必须是 `{"type":"author"}`（作者名优先，容忍作者名后带数字/日期后缀的文件夹），第 2 条才是 `title_prefix` 兜底，并已在 description 中说明优先级与避免前缀误匹配。
- [ ] `modes` 至少包含 full 或 resume，label/description 写清该网站模式行为。
- [ ] 没有字段拼写错误或未列出的字段（校验会拒绝未知字段）。
- [ ] 最终只给一个可导入的 JSON 代码块。
"####;

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_state(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "ark-crawlers-{tag}-{}",
            uuid::Uuid::new_v4().simple()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn sample_custom() -> String {
        json!({
            "schema": 1,
            "id": "demo_site",
            "name": "演示站",
            "version": "1.0.0",
            "description": "测试用",
            "enabled": true,
            "url": {
                "match": "^https?://[^/\\s]+/creator/(?P<author_id>[A-Za-z0-9_-]+)(?:/|$)",
                "author_url": "{origin}/creator/{author_id}/",
                "page_url": "{author_url}?page={page}",
                "page_start": 2,
                "max_pages": 5,
                "new_max_pages": 3,
                "next_page_regex": "page={next_page}"
            },
            "headers": {},
            "author_name": {
                "regexes": [
                    {"regex": "<h1[^>]*>(?P<name>[^<]+)</h1>", "group": "name", "cut_before": [], "cut_after": []}
                ],
                "fallback": "作者-{author_id}"
            },
            "posts": {
                "item_regex": "<a class=\"post\" href=\"(?P<url>[^\"]+)\" data-id=\"(?P<id>[^\"]+)\"[^>]*>(?P<title>[^<]+)</a>",
                "id_group": "id",
                "id_regex": "",
                "url_group": "url",
                "url_template": "",
                "title_group": "title",
                "date_group": ""
            },
            "article": {
                "video_regexes": [
                    {"regex": "source:\\s*\"(?P<url>[^\"]+\\.m3u8[^\"]*)\"", "group": "url", "js_unescape": true}
                ],
                "title_regex": "(?is)<title[^>]*>(?P<title>.*?)</title>",
                "title_group": "title",
                "require_m3u8": true
            },
            "modes": [
                {"value": "resume", "label": "只追新作品", "description": "只下载新发布的作品"},
                {"value": "full", "label": "补全历史", "description": "补齐历史作品"}
            ],
            "folder_match": {
                "description": "标题按演员名匹配，匹配不到时用作者名",
                "rules": [
                    {"type": "title_regex", "regex": "^\\[(?P<keyword>[^\\]]+)\\]", "group": "keyword", "split_regex": "[/、,]+", "min_length": 2},
                    {"type": "author"}
                ]
            }
        })
        .to_string()
    }

    #[test]
    fn custom_crawler_save_resolve_modes_and_folder_rules() {
        let dir = temp_state("custom");
        let store = CrawlerStore::new(dir.to_str().unwrap());
        let created = store.create_from_content(&sample_custom()).unwrap();
        assert_eq!(created["id"], "demo_site");
        assert_eq!(created["modes"][0]["label"], "只追新作品");
        assert_eq!(created["folder_match"]["description"], "标题按演员名匹配，匹配不到时用作者名");

        let (entry, resolved) = store
            .resolve_url("https://video.example.org/creator/abc_1/works")
            .unwrap();
        assert_eq!(entry.manifest.id, "demo_site");
        assert_eq!(resolved.author_id, "abc_1");
        assert_eq!(resolved.author_url, "https://video.example.org/creator/abc_1/");
        assert!(entry.allows_mode("resume"));
        assert!(entry.allows_mode("full"));
        assert!(!entry.allows_mode("other"));
        assert_eq!(entry.modes_text(), "只追新作品（resume） / 补全历史（full）");

        // 自动匹配始终以作者名第一优先级：author 组在前，title_regex 组在后。
        let groups = entry.folder_match_groups("演员甲", "[演员乙/演员丙] 某标题");
        assert_eq!(groups.len(), 2);
        assert_eq!(groups[0], vec!["演员甲".to_string()]);
        assert_eq!(groups[1], vec!["演员乙".to_string(), "演员丙".to_string()]);

        let html = r##"
            <h1>作者&辛</h1>
            <a class="post" href="/watch/10" data-id="p10">【系列】标题一 &amp; 二</a>
            <a class="post" href="/watch/11" data-id="p11">标题二</a>
        "##;
        let author = parse_author_name_with(&entry, html, &resolved);
        assert_eq!(author, "作者&辛");
        let posts = parse_page_posts_with(&entry, html, &resolved.author_url, &resolved).unwrap();
        assert_eq!(posts.len(), 2);
        assert_eq!(posts[0].id, "p10");
        assert_eq!(posts[0].url, "https://video.example.org/watch/10");
        assert_eq!(posts[0].title, "【系列】标题一 & 二");

        let article = r#"<title>视频页</title><script>source: "https:\/\/cdn.example.org\/v\/1.m3u8?token=a"</script>"#;
        let (video, title) = parse_article_video_with(&entry, article).unwrap();
        assert_eq!(video, "https://cdn.example.org/v/1.m3u8?token=a");
        assert_eq!(title, "视频页");

        // Reload from disk should persist.
        let store2 = CrawlerStore::new(dir.to_str().unwrap());
        assert!(store2.get("demo_site").is_some());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn custom_crawler_validates_and_supports_toggle_delete() {
        let dir = temp_state("validate");
        let store = CrawlerStore::new(dir.to_str().unwrap());
        let mut v: Value = serde_json::from_str(&sample_custom()).unwrap();
        // unknown field
        v["extra"] = json!(1);
        let unknown_err = store.create_from_content(&v.to_string()).unwrap_err();
        assert!(unknown_err.contains("extra"), "unexpected error: {unknown_err}");
        let mut v: Value = serde_json::from_str(&sample_custom()).unwrap();
        v["url"]["match"] = json!("^https?://x/(?P<id>\\d+)");
        assert!(store.create_from_content(&v.to_string()).unwrap_err().contains("author_id"));
        let mut v: Value = serde_json::from_str(&sample_custom()).unwrap();
        v["url"]["author_url"] = json!("{origin}/creator/{missing}/");
        assert!(store.create_from_content(&v.to_string()).unwrap_err().contains("未定义"));
        let mut v: Value = serde_json::from_str(&sample_custom()).unwrap();
        v["folder_match"]["rules"] = json!([]);
        assert!(store.create_from_content(&v.to_string()).unwrap_err().contains("folder_match.rules"));
        let mut v: Value = serde_json::from_str(&sample_custom()).unwrap();
        v["id"] = json!("custom_id");
        assert!(store.create_from_content(&v.to_string()).is_ok());
        store.delete("custom_id").unwrap();

        assert!(store.create_from_content(&sample_custom()).is_ok());
        let err = store.create_from_content(&sample_custom()).unwrap_err();
        assert!(err.contains("已存在"));
        let toggled = store.toggle("demo_site", None).unwrap();
        assert_eq!(toggled["enabled"], false);
        assert!(store.resolve_url("https://video.example.org/creator/abc/").is_err());
        let toggled = store.toggle("demo_site", Some(true)).unwrap();
        assert_eq!(toggled["enabled"], true);
        let deleted = store.delete("demo_site").unwrap();
        assert_eq!(deleted["deleted"], true);
        assert!(store.get("demo_site").is_none());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn legacy_hjw_search_paging_is_migrated_on_load() {
        let mut v: Value = serde_json::from_str(&sample_custom()).unwrap();
        v["id"] = json!("hjw01");
        v["url"]["page_url"] = json!("{author_url}/page/{page}/");
        v["url"]["next_page_regex"] = json!("/page/{next_page}/");
        v["search"] = json!({
            "site": "https://www.hjw01.com",
            "url": "{origin}/search/{keyword}/",
            "page_url": "{origin}/search/{keyword}/page/{page}/",
            "page_start": 2,
            "max_pages": 10,
            "new_max_pages": 5,
            "next_page_regex": "/page/{next_page}/",
            "item_regex": ""
        });
        let m = parse_manifest_content(&v.to_string()).unwrap();
        assert_eq!(m.url.page_url, "{author_url}page/{page}/");
        assert_eq!(m.url.next_page_regex, "");
        assert_eq!(m.search.page_url, "{origin}/search/{keyword}/{page}/");
        assert_eq!(m.search.next_page_regex, "");
        assert_eq!(m.search.max_pages, 60);
    }

    #[test]
    fn guide_mentions_key_schema_and_keywords() {
        for needle in [
            "[[TARGET_URL]]",
            "folder_match",
            "modes",
            "author_id",
            "title_regex",
            "url_template",
            "resume_check_downloaded",
            "检查已下载并续下",
            "Ark-push",
            "search.url",
            "search.site",
            "{keyword_query}",
            "关键词订阅",
            "resolution_group",
            "保存分辨率",
            "site",
            "cookie",
            "user_agent",
            "cooldown_secs",
            "max_concurrency",
            "override_retries",
            "retry_count",
            "proxy",
            "批量导入",
            "自动重命名",
            "/search/{keyword}/{page}/",
            "防风控",
            "next_page_regex",
            "第一条",
        ] {
            assert!(CRAWLER_AUTHORING_GUIDE.contains(needle), "guide missing {needle}");
        }
        assert!(
            CRAWLER_AUTHORING_GUIDE.starts_with("你是「Ark-push」"),
            "guide title should start with Ark-push"
        );
        assert!(!CRAWLER_AUTHORING_GUIDE.contains("M3U8 超级下载器"));
        assert!(validate_crawler_content(&sample_custom()).is_ok());
    }

    #[test]
    fn custom_search_and_resolution_selection() {
        let dir = temp_state("search");
        let store = CrawlerStore::new(dir.to_str().unwrap());
        let mut v: Value = serde_json::from_str(&sample_custom()).unwrap();
        v["search"] = json!({
            "site": "https://video.example.org",
            "url": "{origin}/search/{keyword}/",
            "page_url": "{origin}/search/{keyword}/page/{page}/",
            "page_start": 2,
            "max_pages": 10,
            "new_max_pages": 5,
            "next_page_regex": "/page/{next_page}/",
            "item_regex": ""
        });
        v["article"]["video_regexes"] = json!([
            {"regex": "\"format\":\"hls\",\"videoUrl\":\"(?P<url>[^\"]+?\\.m3u8[^\"]*)\",\"quality\":\"(?P<quality>\\d+)\"", "group": "url", "js_unescape": true, "resolution": "", "resolution_group": "quality", "all_matches": true}
        ]);
        assert!(store.create_from_content(&v.to_string()).is_ok());

        let (entry, resolved) = store.resolve_keyword("", "演员 甲", None).unwrap();
        assert_eq!(entry.manifest.id, "demo_site");
        assert_eq!(resolved.author_id, "演员 甲");
        assert!(resolved.author_url.starts_with("https://video.example.org/search/"));
        assert!(resolved.author_url.contains("%E6%BC%94%E5%91%98%20%E7%94%B2"));
        let p2 = store.page_url_for(&entry, &resolved, 2).unwrap();
        assert!(p2.ends_with("/page/2/"), "unexpected page url {p2}");

        let html = r#"<script>var x = {"mediaDefinitions":[{"group":1,"format":"hls","videoUrl":"https:\/\/cdn.example.com\/hls\/1080P_4000K\/master.m3u8?h=a","quality":"1080"},{"group":1,"format":"hls","videoUrl":"https:\/\/cdn.example.com\/hls\/720P_4000K\/master.m3u8?h=b","quality":"720"},{"group":1,"format":"hls","videoUrl":"https:\/\/cdn.example.com\/hls\/480P_2000K\/master.m3u8?h=c","quality":"480"}]};</script>"#;
        let (u1080, _) = parse_article_video_with_pref(&entry, html, "1080p").unwrap();
        assert!(u1080.contains("/1080P_4000K/"), "got {u1080}");
        let (u720, _) = parse_article_video_with_pref(&entry, html, "720p").unwrap();
        assert!(u720.contains("/720P_4000K/"), "got {u720}");
        let (u4k, _) = parse_article_video_with_pref(&entry, html, "4K").unwrap();
        assert!(u4k.contains("/1080P_4000K/"), "fallback highest, got {u4k}");
        let (u360, _) = parse_article_video_with_pref(&entry, html, "360p").unwrap();
        assert!(u360.contains("/480P_2000K/"), "lowest above, got {u360}");
        let (uauto, _) = parse_article_video_with_pref(&entry, html, "").unwrap();
        assert!(uauto.contains("/1080P_4000K/"), "auto highest, got {uauto}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn duplicate_import_auto_renames_different_content() {
        let dir = temp_state("dup");
        let store = CrawlerStore::new(dir.to_str().unwrap());
        let base = sample_custom();
        store.create_from_content(&base).unwrap();
        let err = store.create_from_content(&base).unwrap_err();
        assert!(err.contains("内容相同"), "unexpected err: {err}");
        let mut v: Value = serde_json::from_str(&base).unwrap();
        v["description"] = json!("另一个版本");
        let renamed = store.create_from_content(&v.to_string()).unwrap();
        assert_eq!(renamed["id"], "demo_site_2");
        assert_eq!(renamed["name"], "演示站 (2)");
        assert_eq!(renamed["renamed_from"], "demo_site");
        assert_eq!(renamed["renamed_name_from"], "演示站");
        assert!(store.get("demo_site_2").is_some());
        let mut v2: Value = serde_json::from_str(&base).unwrap();
        v2["description"] = json!("第三个版本");
        let third = store.create_from_content(&v2.to_string()).unwrap();
        assert_eq!(third["id"], "demo_site_3");
        assert_eq!(third["name"], "演示站 (3)");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn crawler_backup_roundtrip_keeps_runtime_config() {
        let dir = temp_state("backup");
        let store = CrawlerStore::new(dir.to_str().unwrap());
        store.create_from_content(&sample_custom()).unwrap();
        store
            .update_config(
                "demo_site",
                &json!({
                    "site": "https://video.example.org",
                    "cookie": "sid=backup",
                    "user_agent": "BackupUA/1.0",
                    "cooldown_secs": 3,
                    "max_concurrency": 2,
                    "override_retries": true,
                    "retry_count": 4,
                    "proxy": ""
                }),
            )
            .unwrap();
        let backup = store.export_backup();
        assert_eq!(backup.len(), 1);
        let content = backup[0]["content"].as_str().unwrap_or("");
        assert!(content.contains("sid=backup"));
        assert!(content.contains("BackupUA/1.0"));
        let dir2 = temp_state("backup2");
        let store2 = CrawlerStore::new(dir2.to_str().unwrap());
        assert_eq!(store2.import_backup(&backup), 1);
        let entry = store2.get("demo_site").unwrap();
        assert_eq!(entry.manifest.cookie, "sid=backup");
        assert_eq!(entry.manifest.user_agent, "BackupUA/1.0");
        assert_eq!(entry.manifest.cooldown_secs, 3);
        let _ = std::fs::remove_dir_all(&dir);
        let _ = std::fs::remove_dir_all(&dir2);
    }

    #[tokio::test]
    async fn fetch_text_retries_transient_http_errors_then_succeeds() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            for attempt in 0..3 {
                let (mut sock, _) = listener.accept().await.unwrap();
                let mut buf = [0u8; 2048];
                let _ = sock.read(&mut buf).await;
                let resp = if attempt < 2 {
                    "HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                } else {
                    "HTTP/1.1 200 OK\r\nContent-Type: text/html\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok"
                };
                sock.write_all(resp.as_bytes()).await.unwrap();
            }
        });
        let dir = temp_state("retry");
        let store = CrawlerStore::new(dir.to_str().unwrap());
        store.create_from_content(&sample_custom()).unwrap();
        let (entry, _resolved) = store
            .resolve_url("https://video.example.org/creator/abc/")
            .unwrap();
        let text = store
            .fetch_text(&entry, &format!("http://{addr}/retry"), "测试页面")
            .await
            .unwrap();
        assert_eq!(text.as_deref(), Some("ok"));
        server.await.unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn crawler_config_updates_and_fetch_uses_cookie_and_ua() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (tx, rx) = tokio::sync::oneshot::channel::<String>();
        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 4096];
            let n = sock.read(&mut buf).await.unwrap_or(0);
            let req = String::from_utf8_lossy(&buf[..n]).to_string();
            let _ = tx.send(req);
            sock.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: text/html\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok")
                .await
                .unwrap();
        });
        let dir = temp_state("cfg");
        let store = CrawlerStore::new(dir.to_str().unwrap());
        store.create_from_content(&sample_custom()).unwrap();
        let updated = store
            .update_config(
                "demo_site",
                &json!({
                    "site": "https://video.example.org/watch",
                    "cookie": "sid=abc; theme=dark",
                    "user_agent": "ArkTestUA/1.0",
                    "cooldown_secs": 0,
                    "max_concurrency": 1,
                    "override_retries": true,
                    "retry_count": 4,
                    "proxy": "null"
                }),
            )
            .unwrap();
        let cfg = &updated["config"];
        assert_eq!(cfg["site"], "https://video.example.org");
        assert_eq!(cfg["cookie"], "sid=abc; theme=dark");
        assert_eq!(cfg["user_agent"], "ArkTestUA/1.0");
        assert_eq!(cfg["max_concurrency"], 1);
        assert_eq!(cfg["override_retries"], true);
        assert_eq!(cfg["retry_count"], 4);
        assert_eq!(cfg["proxy"], "");
        let (entry, _) = store
            .resolve_url("https://video.example.org/creator/abc/")
            .unwrap();
        assert_eq!(entry.manifest.cookie, "sid=abc; theme=dark");
        let text = store
            .fetch_text(&entry, &format!("http://{addr}/cfg"), "测试页面")
            .await
            .unwrap();
        assert_eq!(text.as_deref(), Some("ok"));
        let req = rx.await.unwrap();
        let lower = req.to_ascii_lowercase();
        assert!(lower.contains("cookie: sid=abc; theme=dark"), "missing cookie header: {req}");
        assert!(lower.contains("arktestua/1.0"), "missing custom user-agent: {req}");
        server.await.unwrap();
        let err = store
            .update_config("demo_site", &json!({"proxy": "://bad"}))
            .unwrap_err();
        assert!(!err.is_empty(), "unexpected err: {err}");
        let _ = std::fs::remove_dir_all(&dir);
    }
}
