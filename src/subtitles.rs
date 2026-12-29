//! 字幕功能：在线字幕源检索、字幕内容抓取、字幕保存到存储池。
//!
//! 检索逻辑参考《115字幕助手》油猴脚本：
//! - 迅雷（api-shoulei-ssl.xunlei.com/oracle/subtitle）返回 JSON 列表；
//! - 字幕猫（subtitlecat.com）返回 HTML 列表页，详情页里再解析真实下载链接；
//! - 自定义源按 JSON 解析，URL 模板里的 `{kw}` 会被替换成检索关键词。
//!
//! 所有字幕源、字幕设置都保存在容器本地状态里（state 文件），随容器持久化。

use serde_json::{json, Value};
use std::time::Duration;

pub const SOURCES_KEY: &str = "subtitle_sources";
pub const SETTINGS_KEY: &str = "subtitle_settings";

const UA: &str = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36";

/// 内置字幕源（用户可在「增强功能 → 字幕」里增删）。
pub fn default_sources() -> Value {
    json!([
        {
            "id": "xunlei",
            "name": "迅雷字幕（在线）",
            "kind": "xunlei",
            "url": "https://api-shoulei-ssl.xunlei.com/oracle/subtitle?name={kw}",
            "enabled": true
        },
        {
            "id": "subtitlecat",
            "name": "字幕猫（在线）",
            "kind": "subtitlecat",
            "url": "https://subtitlecat.com/index.php?search={kw}",
            "enabled": true
        }
    ])
}

/// 字幕设置默认值。
pub fn default_settings() -> Value {
    json!({
        "font_size": 32,
        "offset_ms": 0,
        "color": "#ffffff",
        "effect": "border",
        "position": "bottom",
        "auto_search": true,
        "auto_save": false,
        "save_account_id": 0,
        "save_dir_path": "",
        "save_dir_name": "",
        "source_ids": ["xunlei", "subtitlecat"]
    })
}

fn ext_re() -> regex::Regex {
    regex::Regex::new(r"(?i)\.(mp4|mkv|avi|wmv|mov|m4v|flv|rmvb|webm|ts|m2ts|rmvb|mpeg|mpg|iso|strm)\b")
        .unwrap()
}

/// 清洗视频文件名：去掉扩展名、压制组标记、界面文字。
pub fn clean_video_name(raw: &str) -> String {
    let mut s = String::from(raw).split_whitespace().collect::<Vec<_>>().join(" ");
    for prefix in ["正在播放：", "正在播放:", "当前播放：", "当前播放:", "播放中：", "播放中:"] {
        if let Some(rest) = s.strip_prefix(prefix) {
            s = rest.trim().to_string();
        }
    }
    if let Some(m) = ext_re().find(&s) {
        s = s[..m.end()].to_string();
    } else {
        for word in ["属性", "打开目录", "删除", "最近观看", "正在加载", "客户端下载", "下载", "分享", "收藏", "更多"] {
            if let Some(pos) = s.find(word) {
                s = s[..pos].to_string();
            }
        }
    }
    s.trim().to_string()
}

/// 由文件名生成检索关键词（番号 / 中文片名 / 标题+年份）。
pub fn build_keywords(name: &str) -> Vec<String> {
    let mut list: Vec<String> = Vec::new();
    let push = |k: &str, list: &mut Vec<String>| {
        let k = k
            .trim()
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ")
            .trim_matches(|c: char| c == '.' || c == '-' || c == '_' || c.is_whitespace())
            .to_string();
        if k.chars().count() < 2 {
            return;
        }
        if !list.contains(&k) {
            list.push(k);
        }
    };

    let clean = clean_video_name(name);
    push(&clean, &mut list);
    let base = ext_re().replace(&clean, "").trim_end_matches('.').to_string();
    push(&base, &mut list);

    let code_re = regex::Regex::new(r"(?i)\b([A-Z]{2,6})-?(\d{2,5})\b").unwrap();
    let skip = ["HEVC", "AVC", "WEB", "AAC", "DTS", "BDRIP", "HDR", "SDR", "UHD", "MP4", "MKV", "X26", "H26", "FLAC"];
    if let Some(c) = code_re.captures(&base) {
        let head = c.get(1).map(|m| m.as_str()).unwrap_or("").to_string();
        if !skip.iter().any(|s| s.eq_ignore_ascii_case(&head)) {
            let tail = c.get(2).map(|m| m.as_str()).unwrap_or("");
            push(&format!("{head}-{tail}"), &mut list);
        }
    }

    // 中文片名通常是第一段（例如 "喜爱夜蒲1.高清720P"）
    for seg in base.split(['.', '．']) {
        let seg = seg.trim();
        if !seg.is_empty() && seg.chars().any(|c| ('\u{4e00}'..='\u{9fa5}').contains(&c)) {
            push(seg, &mut list);
            break;
        }
    }

    let tag_re = regex::Regex::new(
        r"(?i)\[[^\]]*\]|\([^)]*\)|\b(2160p|1080p|1080i|720p|576p|480p|4k|8k|uhd|hdr10?\+?|dovi|sdr|bluray|blu-ray|bdrip|brrip|web-?dl|webrip|hdtv|hddvd|remux|x264|x265|h\.?264|h\.?265|hevc|avc|10bit|8bit|aac5?\.?1?|ac3|dts(-hd)?|truehd|atmos|flac|dolby.?digital)\b",
    )
    .unwrap();
    let noise_re = regex::Regex::new(
        "(高清|超清|蓝光|原盘|国语|粤语|英语|日语|韩语|双语|中字|中英|简体|繁体|内封|外挂|完整版|未删减|修复版|加长版|出品|压制|发布)",
    )
    .unwrap();
    let size_re = regex::Regex::new(r"(?i)\b\d+(\.\d+)?\s*(g|gb|m|mb|t|tb)\b").unwrap();
    let mut cleaned = tag_re.replace_all(&base, " ").to_string();
    cleaned = noise_re.replace_all(&cleaned, " ").to_string();
    cleaned = size_re.replace_all(&cleaned, " ").to_string();
    cleaned = cleaned.replace(['.', '．', '_'], " ");
    cleaned = regex::Regex::new(r"\s+").unwrap().replace_all(&cleaned, " ").trim().to_string();
    push(&cleaned, &mut list);

    let year_re = regex::Regex::new(r"\b(19\d{2}|20\d{2})\b").unwrap();
    if let Some(y) = year_re.find(&cleaned) {
        let title = cleaned[..y.start()].trim().to_string();
        let year = y.as_str();
        if !title.is_empty() {
            push(&format!("{title} {year}"), &mut list);
            push(&title, &mut list);
        }
    }

    let cn_re = regex::Regex::new(r"[\u{4e00}-\u{9fa5}][\u{4e00}-\u{9fa5}]{1,20}\d{0,2}").unwrap();
    if let Some(c) = cn_re.find(&base) {
        push(c.as_str(), &mut list);
    }

    let words: Vec<&str> = cleaned.split(' ').filter(|w| !w.is_empty()).collect();
    if words.len() > 3 {
        push(&words[..3].join(" "), &mut list);
    }
    if words.len() > 1 {
        push(words[0], &mut list);
    }
    list.truncate(10);
    list
}

/// 归一化：只保留字母数字与中文，用于模糊匹配。
pub fn normalize_for_match(s: &str) -> String {
    s.chars()
        .filter(|c| c.is_ascii_alphanumeric() || ('\u{4e00}'..='\u{9fa5}').contains(c))
        .flat_map(|c| c.to_lowercase())
        .collect()
}

/// 从关键词里提取可用于过滤的特征词。
pub fn build_match_tokens(keywords: &[String]) -> Vec<String> {
    let mut tokens: Vec<String> = Vec::new();
    let code_re = regex::Regex::new(r"(?i)\b([A-Za-z]{2,6})-?(\d{2,5})\b").unwrap();
    let cn_re = regex::Regex::new(r"[\u{4e00}-\u{9fa5}]{2,}").unwrap();
    let en_re = regex::Regex::new(r"^[A-Za-z][A-Za-z\s]{3,}").unwrap();
    let skip = ["HEVC", "AVC", "WEB", "AAC", "DTS", "BDRIP", "HDR", "SDR", "UHD", "MP4", "MKV", "X26", "H26", "FLAC"];
    for k in keywords {
        if let Some(c) = code_re.captures(k) {
            let head = c.get(1).map(|m| m.as_str()).unwrap_or("");
            if !skip.iter().any(|s| s.eq_ignore_ascii_case(head)) {
                let tail = c.get(2).map(|m| m.as_str()).unwrap_or("");
                tokens.push(normalize_for_match(&format!("{head}{tail}")));
            }
        }
        if let Some(c) = cn_re.find(k) {
            tokens.push(normalize_for_match(c.as_str()));
        }
        if let Some(c) = en_re.find(k) {
            let text = c.as_str().trim();
            if text.split_whitespace().count() >= 2 {
                tokens.push(normalize_for_match(text));
            }
        }
    }
    let mut seen = Vec::new();
    for t in tokens {
        if t.chars().count() >= 3 && !seen.contains(&t) {
            seen.push(t);
        }
    }
    seen.sort_by(|a, b| b.chars().count().cmp(&a.chars().count()));
    seen
}

fn http_client() -> Result<reqwest::Client, String> {
    reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::limited(8))
        .connect_timeout(Duration::from_secs(10))
        .timeout(Duration::from_secs(25))
        .user_agent(UA)
        .build()
        .map_err(|e| format!("初始化请求失败: {e}"))
}

/// 下载文本/二进制内容（字幕源、字幕文件都走这里）。
pub async fn http_get_bytes(url: &str) -> Result<Vec<u8>, String> {
    let client = http_client()?;
    let resp = client
        .get(url)
        .header("Accept", "*/*")
        .header("Referer", "https://subtitlecat.com/")
        .send()
        .await
        .map_err(|e| format!("请求失败: {e}"))?;
    let status = resp.status();
    if !status.is_success() {
        return Err(format!("请求失败 HTTP {}", status.as_u16()));
    }
    let bytes = resp
        .bytes()
        .await
        .map_err(|e| format!("读取响应失败: {e}"))?;
    Ok(bytes.to_vec())
}

/// 字节转文本：优先 UTF-8，其次 GBK（中文字幕常见），最后宽松 UTF-8。
pub fn decode_text(bytes: &[u8]) -> String {
    if let Ok(text) = std::str::from_utf8(bytes) {
        return text.to_string();
    }
    let (text, had_errors) = encoding_rs::GBK.decode_without_bom_handling(bytes);
    let text = text.into_owned();
    if !text.is_empty() && !had_errors {
        return text;
    }
    if text.is_empty() {
        return String::from_utf8_lossy(bytes).to_string();
    }
    text
}

fn fill_template(template: &str, keyword: &str) -> String {
    template
        .replace("{kw}", &urlencoding::encode(keyword))
        .replace("{keyword}", &urlencoding::encode(keyword))
}

/// 解析字幕源返回内容（xunlei JSON / 字幕猫 HTML / 自定义 JSON）。
fn parse_source_items(kind: &str, body: &str) -> Vec<Value> {
    let mut out: Vec<Value> = Vec::new();
    if kind == "subtitlecat" {
        parse_subtitlecat_html(body, &mut out);
        return out;
    }
    let parsed: Option<Value> = serde_json::from_str(body.trim()).ok();
    let Some(parsed) = parsed else { return out; };
    // 迅雷接口用 code 标记错误，code != 0 时 data 不可信。
    if let Some(code) = parsed.get("code").and_then(Value::as_i64) {
        if code != 0 {
            return out;
        }
    }
    let arr = parsed
        .get("data")
        .and_then(Value::as_array)
        .cloned()
        .or_else(|| parsed.as_array().cloned())
        .unwrap_or_default();
    for item in arr {
        if !item.is_object() {
            continue;
        }
        let name = ["name", "title", "file_name", "filename"]
            .iter()
            .find_map(|k| item.get(*k).and_then(Value::as_str))
            .unwrap_or("")
            .trim()
            .to_string();
        let url = ["url", "link", "download", "download_url", "src"]
            .iter()
            .find_map(|k| item.get(*k).and_then(Value::as_str))
            .unwrap_or("")
            .trim()
            .to_string();
        let lang = ["extra_name", "lang", "language", "type"]
            .iter()
            .find_map(|k| item.get(*k).and_then(Value::as_str))
            .unwrap_or("")
            .trim()
            .to_string();
        if name.is_empty() && url.is_empty() {
            continue;
        }
        // 迅雷只保留有下载地址的条目（与参考脚本一致）。
        if kind == "xunlei" && url.is_empty() {
            continue;
        }
        let format = ["ext", "format"]
            .iter()
            .find_map(|k| item.get(*k).and_then(Value::as_str))
            .map(|v| v.trim().trim_start_matches('.').to_ascii_lowercase())
            .filter(|v| !v.is_empty())
            .unwrap_or_else(|| guess_format(&name, &url));
        out.push(json!({
            "name": name,
            "url": url,
            "lang": lang,
            "format": format,
            "zh": is_chinese_lang(&lang),
        }));
    }
    out
}

/// 从文件名或链接里猜字幕格式。
fn guess_format(name: &str, url: &str) -> String {
    let re = regex::Regex::new(r"(?i)\.(srt|ass|ssa|vtt|sub)\b").unwrap();
    re.find(name)
        .or_else(|| re.find(url))
        .map(|m| m.as_str().trim_start_matches('.').to_ascii_lowercase())
        .unwrap_or_else(|| "srt".to_string())
}

/// 字幕猫列表页解析：抓取结果表格（table.sub-table）里的行，取链接、标题与语言。
fn parse_subtitlecat_html(html: &str, out: &mut Vec<Value>) {
    let row_re = regex::Regex::new(r"(?is)<tr[^>]*>(.*?)</tr>").unwrap();
    let anchor_re = regex::Regex::new(r#"(?is)<a[^>]+href=["']([^"']+)["'][^>]*>(.*?)</a>"#).unwrap();
    let cell_re = regex::Regex::new(r"(?is)<td[^>]*>(.*?)</td>").unwrap();
    let tag_re = regex::Regex::new(r"(?is)<[^>]+>").unwrap();
    let ext_re = regex::Regex::new(r"(?i)\.(srt|ass|ssa|vtt|sub)\b").unwrap();
    // 只认结果表格里的行；thead 的表头行没有字幕链接，会被自动跳过。
    let table_html = extract_subtitlecat_results(html);
    for row in row_re.captures_iter(&table_html) {
        let row_html = row.get(1).map(|m| m.as_str()).unwrap_or("");
        let Some(anc) = anchor_re.captures(row_html) else { continue };
        let href = anc.get(1).map(|m| m.as_str()).unwrap_or("").trim().to_string();
        // 字幕猫详情页形如 subs/1774/xxx.html，用它排除站点导航等无关链接。
        if !href.starts_with("subs/") && !href.contains("/subs/") {
            continue;
        }
        let raw_name = anc.get(2).map(|m| m.as_str()).unwrap_or("");
        let name = html_decode(&tag_re.replace_all(raw_name, " ").to_string());
        let name = name.split_whitespace().collect::<Vec<_>>().join(" ");
        if name.is_empty() {
            continue;
        }
        let detail_url = absolute_subtitlecat_url(&href);
        let cells: Vec<String> = cell_re
            .captures_iter(row_html)
            .map(|c| {
                html_decode(&tag_re.replace_all(c.get(1).map(|m| m.as_str()).unwrap_or(""), " ").to_string())
                    .split_whitespace()
                    .collect::<Vec<_>>()
                    .join(" ")
            })
            .collect();
        // 第一格是标题（可能带 “translated from …”）；字幕猫列表页不逐条给语言，
        // 语言要在详情页的下载链接（如 -zh-CN.srt）里判断，这里只记录可用信息。
        let first_cell = cells.first().cloned().unwrap_or_default();
        let lang = cells
            .iter()
            .skip(1)
            .find(|c| !c.is_empty() && !c.contains("download") && !c.contains("Size"))
            .cloned()
            .unwrap_or_default();
        let format = ext_re
            .find(&name)
            .or_else(|| ext_re.find(&href))
            .map(|m| m.as_str().trim_start_matches('.').to_ascii_lowercase())
            .unwrap_or_else(|| "srt".to_string());
        out.push(json!({
            "name": name,
            "url": "",
            "detail_url": detail_url,
            "lang": lang,
            "format": format,
            "zh": is_chinese_lang(&lang) || contains_chinese(&first_cell),
        }));
    }
}

/// 取出字幕猫页面里的结果表格内容（没有结果时是隐藏的 “0 subtitles found” 表）。
fn extract_subtitlecat_results(html: &str) -> String {
    let table_re = regex::Regex::new(r#"(?is)<table[^>]*class=["'][^"']*sub-table[^"']*["'][^>]*>(.*?)</table>"#).unwrap();
    match table_re.captures(html) {
        Some(cap) => cap.get(1).map(|m| m.as_str().to_string()).unwrap_or_default(),
        None => String::new(),
    }
}

/// 文本里是否含中文字符。
fn contains_chinese(text: &str) -> bool {
    text.chars()
        .any(|c| ('\u{4e00}'..='\u{9fa5}').contains(&c))
}

/// 是否中文语言标记。
fn is_chinese_lang(lang: &str) -> bool {
    let l = lang.to_ascii_lowercase();
    l.contains("中文")
        || l.contains("简体")
        || l.contains("繁体")
        || l.contains("chinese")
        || l.contains("zh-cn")
        || l.contains("zh_cn")
        || l.contains("zh-tw")
        || l.contains("zh_tw")
        || l.contains("chs")
        || l.contains("cht")
}

/// 字幕猫链接补全为绝对地址（相对路径按站点根目录解析）。
fn absolute_subtitlecat_url(href: &str) -> String {
    if href.starts_with("http") {
        return href.to_string();
    }
    if let Ok(base) = url::Url::parse("https://www.subtitlecat.com/index.php") {
        if let Ok(joined) = base.join(href) {
            return joined.to_string();
        }
    }
    format!(
        "https://www.subtitlecat.com/{}",
        href.trim_start_matches("./").trim_start_matches('/')
    )
}

fn html_decode(input: &str) -> String {
    input
        .replace("&amp;", "&")
        .replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&quot;", "\"")
        .replace("&#39;", "'")
        .replace("&nbsp;", " ")
}

/// 字幕猫详情页：找出真实字幕下载链接。
pub fn resolve_subtitlecat_detail(html: &str, detail_url: &str) -> Option<String> {
    let anchor_re = regex::Regex::new(r#"<a[^>]+href=["']([^"']+)["'][^>]*>(.*?)</a>"#).unwrap();
    let tag_re = regex::Regex::new(r"<[^>]+>").unwrap();
    let ext_re = regex::Regex::new(r"(?i)\.(srt|ass|ssa|vtt|sub)(\?|$)").unwrap();
    let mut candidates: Vec<(String, String)> = Vec::new();
    for cap in anchor_re.captures_iter(html) {
        let href = cap.get(1).map(|m| m.as_str()).unwrap_or("").trim().to_string();
        let text = html_decode(&tag_re.replace_all(cap.get(2).map(|m| m.as_str()).unwrap_or(""), "").to_string());
        if href.is_empty() {
            continue;
        }
        if ext_re.is_match(&href) || href.to_lowercase().contains("download.php") {
            candidates.push((href, text));
        }
    }
    let pick = candidates
        .iter()
        .find(|(href, text)| {
            let hay = format!("{href} {text}").to_lowercase();
            hay.contains("zh-cn")
                || hay.contains("zh_cn")
                || hay.contains("-zh.")
                || hay.contains("simplified")
                || hay.contains("简体")
                || hay.contains("chinese")
        })
        .or_else(|| {
            candidates
                .iter()
                .find(|(href, text)| {
                    let hay = format!("{href} {text}").to_lowercase();
                    hay.contains("zh") || hay.contains("中文")
                })
        })
        .or_else(|| candidates.first());
    let (href, _) = pick?;
    if href.starts_with("http") {
        return Some(href.clone());
    }
    // 相对地址按详情页 URL 解析（对齐 new URL(href, detailUrl)）。
    if let Ok(base) = url::Url::parse(detail_url) {
        if let Ok(joined) = base.join(&href) {
            return Some(joined.to_string());
        }
    }
    Some(format!(
        "{}/{}",
        detail_url.trim_end_matches('/'),
        href.trim_start_matches("./").trim_start_matches('/')
    ))
}

/// 单个字幕源检索。
async fn search_one_source(src: &Value, keywords: &[String]) -> Vec<Value> {
    let kind = src.get("kind").and_then(Value::as_str).unwrap_or("custom");
    let template = src.get("url").and_then(Value::as_str).unwrap_or("");
    if template.trim().is_empty() {
        return Vec::new();
    }
    let source_id = src.get("id").and_then(Value::as_str).unwrap_or("custom").to_string();
    let source_name = src.get("name").and_then(Value::as_str).unwrap_or("字幕源").to_string();
    let tokens = build_match_tokens(keywords);
    let mut fallback: Vec<Value> = Vec::new();
    for kw in keywords {
        let url = fill_template(template, kw);
        let Ok(bytes) = http_get_bytes(&url).await else { continue };
        let body = decode_text(&bytes);
        let items = parse_source_items(kind, &body);
        if items.is_empty() {
            continue;
        }
        let mut matched: Vec<Value> = Vec::new();
        for item in &items {
            let hay = normalize_for_match(&format!(
                "{} {} {} {}",
                item.get("name").and_then(Value::as_str).unwrap_or(""),
                item.get("lang").and_then(Value::as_str).unwrap_or(""),
                item.get("url").and_then(Value::as_str).unwrap_or(""),
                item.get("detail_url").and_then(Value::as_str).unwrap_or("")
            ));
            let ok = tokens.is_empty() || tokens.iter().any(|t| hay.contains(t.as_str()));
            if !ok {
                continue;
            }
            let mut item = item.clone();
            if let Some(obj) = item.as_object_mut() {
                obj.insert("source".into(), json!(source_name.clone()));
                obj.insert("source_id".into(), json!(source_id.clone()));
                obj.insert("keyword".into(), json!(kw.clone()));
                obj.insert("fuzzy".into(), json!(false));
            }
            matched.push(item);
        }
        if !matched.is_empty() {
            return matched;
        }
        if fallback.is_empty() {
            fallback = items;
        }
    }
    if fallback.is_empty() {
        Vec::new()
    } else {
        fallback
            .into_iter()
            .map(|mut item| {
                if let Some(obj) = item.as_object_mut() {
                    obj.insert("source".into(), json!(source_name.clone()));
                    obj.insert("source_id".into(), json!(source_id.clone()));
                    obj.insert("fuzzy".into(), json!(true));
                }
                item
            })
            .collect()
    }
}

/// 多源检索字幕。
pub async fn search_subtitles(keyword: &str, sources: &[Value], limit: usize) -> Vec<Value> {
    let keywords = build_keywords(keyword);
    if keywords.is_empty() {
        return Vec::new();
    }
    let mut all: Vec<Value> = Vec::new();
    for src in sources {
        if src.get("enabled").and_then(Value::as_bool) == Some(false) {
            continue;
        }
        let kind = src.get("kind").and_then(Value::as_str).unwrap_or("custom");
        let mut items = if kind == "subtitlecat" {
            // 字幕猫搜索是模糊的，只用最"干净"的关键词查一次（对齐参考脚本）。
            match preferred_keyword(&keywords) {
                Some(kw) => search_one_source(src, &[kw]).await,
                None => Vec::new(),
            }
        } else {
            search_one_source(src, &keywords).await
        };
        all.append(&mut items);
    }
    // 中文条目优先，其次按来源顺序稳定排序。
    all.sort_by(|a, b| {
        let za = a.get("zh").and_then(Value::as_bool).unwrap_or(false);
        let zb = b.get("zh").and_then(Value::as_bool).unwrap_or(false);
        zb.cmp(&za)
    });
    all.truncate(limit.max(1));
    all
}

/// 挑选最适合做检索的关键词：优先纯番号，其次含中文的短词。
fn preferred_keyword(keywords: &[String]) -> Option<String> {
    // 纯番号型（ABP-123 这种）最准，优先用。
    let code_like: Vec<&String> = keywords
        .iter()
        .filter(|k| {
            k.len() <= 20
                && k.chars()
                    .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == ' ')
        })
        .collect();
    if let Some(best) = code_like.iter().min_by_key(|k| k.chars().count()) {
        return Some((*best).clone());
    }
    // 含中文的关键词取最短的那个：长串（带压制信息）往往搜不到。
    let cn: Vec<&String> = keywords
        .iter()
        .filter(|k| k.chars().any(|c| ('\u{4e00}'..='\u{9fa5}').contains(&c)))
        .collect();
    if let Some(best) = cn.iter().min_by_key(|k| k.chars().count()) {
        return Some((*best).clone());
    }
    keywords
        .iter()
        .min_by_key(|k| k.chars().count())
        .cloned()
}

/// 抓取字幕正文，返回 (内容, 格式)。
pub async fn fetch_subtitle_content(
    url: &str,
    detail_url: &str,
    format_hint: &str,
) -> Result<(String, String), String> {
    let mut format = format_hint.trim().trim_start_matches('.').to_ascii_lowercase();
    let mut target = url.trim().to_string();
    if target.is_empty() && !detail_url.trim().is_empty() {
        let bytes = http_get_bytes(detail_url.trim()).await?;
        let html = decode_text(&bytes);
        target = resolve_subtitlecat_detail(&html, detail_url.trim())
            .ok_or_else(|| "详情页未找到字幕下载链接".to_string())?;
    }
    if target.is_empty() {
        return Err("缺少字幕下载地址".into());
    }
    if format.is_empty() {
        if let Some(ext) = regex::Regex::new(r"(?i)\.(srt|ass|ssa|vtt|sub)(\?|$)")
            .unwrap()
            .find(&target)
        {
            format = ext.as_str().trim_end_matches(['?', '$']).to_ascii_lowercase();
        }
    }
    let bytes = http_get_bytes(&target).await?;
    let text = decode_text(&bytes);
    Ok((text, if format.is_empty() { "srt".into() } else { format }))
}

/// SRT/ASS 转 VTT，并套用字幕设置（字号/颜色/描边/位置）。
pub fn to_vtt(content: &str, format: &str, settings: &Value) -> String {
    let size = settings.get("font_size").and_then(Value::as_i64).unwrap_or(32);
    let size = size.to_string();
    let color = settings
        .get("color")
        .and_then(Value::as_str)
        .unwrap_or("#ffffff")
        .to_string();
    let effect = settings.get("effect").and_then(Value::as_str).unwrap_or("border");
    let offset = settings.get("offset_ms").and_then(Value::as_i64).unwrap_or(0);
    let effect_css = match effect {
        "stroke" => "text-shadow:-1px -1px 0 #000,1px -1px 0 #000,-1px 1px 0 #000,1px 1px 0 #000;",
        "shadow" => "text-shadow:2px 2px 4px rgba(0,0,0,.85);",
        "none" => "",
        _ => "text-shadow:-1px 0 #000,0 1px #000,1px 0 #000,0 -1px #000;",
    };
    let mut vtt = vtt_header(&size, &color, &effect_css);
    let src = content.replace("\r\n", "\n");
    if format.eq_ignore_ascii_case("vtt") && src.trim_start().to_ascii_uppercase().starts_with("WEBVTT") {
        return src;
    }
    if format.eq_ignore_ascii_case("ass") || format.eq_ignore_ascii_case("ssa") {
        return ass_to_vtt(&src, offset, &vtt);
    }
    let time_re = regex::Regex::new(r"(\d{1,2}:\d{2}:\d{2})[,.](\d{1,3})\s*-->\s*(\d{1,2}:\d{2}:\d{2})[,.](\d{1,3})").unwrap();
    for block in src.split("\n\n") {
        let lines: Vec<&str> = block
            .lines()
            .map(str::trim_end)
            .filter(|l| !l.trim().is_empty())
            .collect();
        if lines.len() < 2 {
            continue;
        }
        let mut idx = None;
        for (i, line) in lines.iter().enumerate() {
            if time_re.is_match(line) {
                idx = Some(i);
                break;
            }
        }
        let Some(idx) = idx else { continue };
        let time_line = &lines[idx];
        let text = lines[idx + 1..].join("\n");
        if text.trim().is_empty() {
            continue;
        }
        let adjusted = adjust_time_line(time_line, offset);
        vtt.push_str(&adjusted);
        vtt.push('\n');
        vtt.push_str(&text);
        vtt.push_str("\n\n");
    }
    vtt
}

/// 构造 VTT 头部（样式块）。
fn vtt_header(size: &str, color: &str, effect_css: &str) -> String {
    format!(
        "WEBVTT\n\nSTYLE\n::cue {{\n  font-size: {size}px;\n  color: {color};\n  {effect_css}\n  background-color: rgba(0,0,0,.6);\n  border-radius: 8px;\n  padding: 6px 12px;\n  font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Arial, sans-serif;\n}}\n\n"
    )
}

/// ASS/SSA 转 VTT：解析 [Events] 段的 Dialogue 行。
fn ass_to_vtt(src: &str, offset_ms: i64, header: &str) -> String {
    let mut vtt = header.to_string();
    let mut in_events = false;
    let mut format_fields: Vec<String> = Vec::new();
    for line in src.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        if trimmed.starts_with('[') {
            in_events = trimmed.to_ascii_lowercase().starts_with("[events");
            continue;
        }
        if !in_events {
            continue;
        }
        let lower = trimmed.to_ascii_lowercase();
        if lower.starts_with("format:") {
            format_fields = trimmed["format:".len()..]
                .split(',')
                .map(|s| s.trim().to_ascii_lowercase())
                .collect();
            continue;
        }
        if !lower.starts_with("dialogue:") {
            continue;
        }
        let payload = trimmed["dialogue:".len()..].trim();
        // Text 字段永远是最后一个；按 Format 里 text 的实际位置切分，
        // 这样正文里的逗号不会被误当成字段分隔符。
        let text_index = format_fields
            .iter()
            .position(|f| f == "text")
            .unwrap_or(9);
        let split_count = (text_index + 1).max(10);
        let parts: Vec<&str> = payload.splitn(split_count, ',').collect();
        if parts.len() <= text_index {
            continue;
        }
        let start = parts[1].trim();
        let end = parts[2].trim();
        let text = parts[text_index..].join(",").trim().to_string();
        if text.is_empty() {
            continue;
        }
        let text = strip_ass_tags(&text);
        if text.is_empty() {
            continue;
        }
        let (s_start, s_end) = match (ass_time_to_vtt(start), ass_time_to_vtt(end)) {
            (Some(a), Some(b)) => (a, b),
            _ => continue,
        };
        let (s_start, s_end) = if offset_ms == 0 {
            (s_start, s_end)
        } else {
            (
                shift_vtt_time(&s_start, offset_ms),
                shift_vtt_time(&s_end, offset_ms),
            )
        };
        vtt.push_str(&format!("{s_start} --> {s_end}\n"));
        vtt.push_str(&text);
        vtt.push_str("\n\n");
    }
    vtt
}

/// 去掉 ASS 覆写标签（{\...}），只保留纯文本。
fn strip_ass_tags(text: &str) -> String {
    let mut out = String::new();
    let mut depth = 0usize;
    for ch in text.chars() {
        match ch {
            '{' => depth += 1,
            '}' => {
                if depth > 0 {
                    depth -= 1;
                }
            }
            _ if depth == 0 => out.push(ch),
            _ => {}
        }
    }
    out.replace("\\N", "\n").replace("\\n", "\n").trim().to_string()
}

/// ASS 时间码 (H:MM:SS.cc) 转 VTT 时间码。
fn ass_time_to_vtt(raw: &str) -> Option<String> {
    let t = raw.trim();
    let parts: Vec<&str> = t.split(':').collect();
    if parts.len() != 3 {
        return None;
    }
    let h: i64 = parts[0].trim().parse().ok()?;
    let m: i64 = parts[1].trim().parse().ok()?;
    let s: f64 = parts[2].trim().parse().ok()?;
    let total_ms = h * 3_600_000 + m * 60_000 + (s * 1000.0).round() as i64;
    Some(format_vtt_ms(total_ms.max(0)))
}

/// 时间戳整体偏移（毫秒）。
fn shift_vtt_time(stamp: &str, offset_ms: i64) -> String {
    let re = regex::Regex::new(r"(\d{1,2}):(\d{2}):(\d{2})[.](\d{3})").unwrap();
    let mut out = String::new();
    let mut last = 0usize;
    for cap in re.captures_iter(stamp) {
        let whole = cap.get(0).unwrap();
        out.push_str(&stamp[last..whole.start()]);
        let h: i64 = cap.get(1).map(|m| m.as_str().parse().unwrap_or(0)).unwrap_or(0);
        let m: i64 = cap.get(2).map(|m| m.as_str().parse().unwrap_or(0)).unwrap_or(0);
        let s: i64 = cap.get(3).map(|m| m.as_str().parse().unwrap_or(0)).unwrap_or(0);
        let ms: i64 = cap.get(4).map(|m| m.as_str().parse().unwrap_or(0)).unwrap_or(0);
        let total = (h * 3_600_000 + m * 60_000 + s * 1000 + ms + offset_ms).max(0);
        out.push_str(&format_vtt_ms(total));
        last = whole.end();
    }
    out.push_str(&stamp[last..]);
    out
}

/// 毫秒转 VTT 时间戳。
fn format_vtt_ms(total: i64) -> String {
    let hh = total / 3_600_000;
    let mm = (total % 3_600_000) / 60_000;
    let ss = (total % 60_000) / 1000;
    let mmm = total % 1000;
    format!("{hh:02}:{mm:02}:{ss:02}.{mmm:03}")
}

fn adjust_time_line(line: &str, offset_ms: i64) -> String {    if offset_ms == 0 {
        return line.replace(',', ".");
    }
    let re = regex::Regex::new(r"(\d{1,2}):(\d{2}):(\d{2})[,.](\d{1,3})").unwrap();
    let mut out = String::new();
    let mut last = 0usize;
    for cap in re.captures_iter(line) {
        let whole = cap.get(0).unwrap();
        out.push_str(&line[last..whole.start()]);
        let h: i64 = cap.get(1).map(|m| m.as_str().parse().unwrap_or(0)).unwrap_or(0);
        let m: i64 = cap.get(2).map(|m| m.as_str().parse().unwrap_or(0)).unwrap_or(0);
        let s: i64 = cap.get(3).map(|m| m.as_str().parse().unwrap_or(0)).unwrap_or(0);
        let ms: i64 = cap.get(4).map(|m| m.as_str().parse().unwrap_or(0)).unwrap_or(0);
        let mut total = h * 3_600_000 + m * 60_000 + s * 1000 + ms + offset_ms;
        if total < 0 {
            total = 0;
        }
        let hh = total / 3_600_000;
        let mm = (total % 3_600_000) / 60_000;
        let ss = (total % 60_000) / 1000;
        let mmm = total % 1000;
        out.push_str(&format!(
            "{:02}:{:02}:{:02}.{:03}",
            hh, mm, ss, mmm
        ));
        last = whole.end();
    }
    out.push_str(&line[last..]);
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn clean_video_name_strips_extension() {
        assert_eq!(clean_video_name("ABP-123.mp4"), "ABP-123.mp4");
        assert_eq!(
            clean_video_name("正在播放：喜爱夜蒲1.高清720P.mp4"),
            "喜爱夜蒲1.高清720P.mp4"
        );
    }

    #[test]
    fn build_keywords_extracts_code() {
        let kws = build_keywords("ABP-123 2024 1080p");
        assert!(kws.iter().any(|k| k.contains("ABP-123")), "keywords: {kws:?}");
    }

    #[test]
    fn build_keywords_handles_chinese_title() {
        let kws = build_keywords("喜爱夜蒲1.高清720P.mp4");
        assert!(
            kws.iter().any(|k| k.contains("喜爱夜蒲")),
            "keywords: {kws:?}"
        );
    }

    #[test]
    fn normalize_for_match_strips_punctuation() {
        assert_eq!(normalize_for_match("ABP-123 中文字幕"), "abp123中文字幕");
    }

    #[test]
    fn build_match_tokens_finds_code() {
        let toks = build_match_tokens(&["ABP-123".to_string()]);
        assert!(toks.iter().any(|t| t == "abp123"), "tokens: {toks:?}");
    }

    #[test]
    fn decode_text_handles_utf8_and_gbk() {
        assert_eq!(decode_text("中文字幕".as_bytes()), "中文字幕");
        // "中文" 的 GBK 编码
        let gbk = [0xD6, 0xD0, 0xCE, 0xC4];
        assert_eq!(decode_text(&gbk), "中文");
    }

    #[test]
    fn parse_source_items_reads_xunlei_json() {
        let body = r#"{"code":0,"data":[{"name":"ABP-123.srt","url":"https://x/1.srt","extra_name":"简体中文","ext":".srt"}]}"#;
        let items = parse_source_items("xunlei", body);
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].get("name").unwrap().as_str().unwrap(), "ABP-123.srt");
        assert_eq!(items[0].get("format").unwrap().as_str().unwrap(), "srt");
    }

    #[test]
    fn parse_source_items_skips_error_code() {
        let body = r#"{"code":1,"result":"err","data":[{"name":"x","url":"u"}]}"#;
        assert!(parse_source_items("xunlei", body).is_empty());
    }

    #[test]
    fn parse_subtitlecat_html_reads_table_rows() {
        let html = r#"<table class="table sub-table"><tbody>
          <tr><td><a href="subs/1774/Avengers.srt">Avengers.srt</a> (translated from English)</td><td>👍</td></tr>
          <tr><td><a href="subs/1571/Other.srt">Other.srt</a></td><td>⭐</td></tr>
        </tbody></table>"#;
        let mut out = Vec::new();
        parse_subtitlecat_html(html, &mut out);
        assert_eq!(out.len(), 2);
        assert_eq!(
            out[0].get("detail_url").unwrap().as_str().unwrap(),
            "https://www.subtitlecat.com/subs/1774/Avengers.srt"
        );
        assert_eq!(out[0].get("name").unwrap().as_str().unwrap(), "Avengers.srt");
    }

    #[test]
    fn parse_subtitlecat_html_ignores_nav_links() {
        // 页面里没有字幕结果时，不应该把导航链接当成字幕条目。
        let html = r#"<table class="table sub-table" style="display:none"><tbody></tbody></table>
          <a href="register.php">Get Your</a>
          <a href="about.php">About</a>
          <a href="subtitles.php">Video to SRT</a>"#;
        let mut out = Vec::new();
        parse_subtitlecat_html(html, &mut out);
        assert!(out.is_empty(), "unexpected items: {out:?}");
    }

    #[test]
    fn resolve_subtitlecat_detail_picks_zh_cn_suffix() {
        let html = r#"<a href="/subs/1863/Movie.-af.srt">Download</a><a href="/subs/1787/Movie.-zh-CN.srt">Download</a>"#;
        let got = resolve_subtitlecat_detail(html, "https://www.subtitlecat.com/subs/1774/Movie.html").unwrap();
        assert_eq!(got, "https://www.subtitlecat.com/subs/1787/Movie.-zh-CN.srt");
    }

    #[test]
    fn preferred_keyword_picks_shortest_chinese() {
        let kws = build_keywords("喜爱夜蒲1.高清720P.mp4");
        let pick = preferred_keyword(&kws).unwrap();
        assert!(pick.chars().count() <= 6, "pick: {pick} all: {kws:?}");
    }

    #[test]
    fn resolve_subtitlecat_detail_picks_chinese() {
        let html = r#"<a href="/d/en.srt">English</a><a href="/d/zh.srt">简体中文</a>"#;
        let got = resolve_subtitlecat_detail(html, "https://subtitlecat.com/sub/1.html").unwrap();
        assert_eq!(got, "https://subtitlecat.com/d/zh.srt");
    }

    #[test]
    fn to_vtt_converts_srt() {
        let srt = "1\n00:00:01,000 --> 00:00:03,000\n第一句\n\n2\n00:00:04,500 --> 00:00:06,000\n第二句\n";
        let settings = default_settings();
        let vtt = to_vtt(srt, "srt", &settings);
        assert!(vtt.starts_with("WEBVTT"));
        assert!(vtt.contains("00:00:01.000 --> 00:00:03.000"));
        assert!(vtt.contains("第一句"));
        assert!(vtt.contains("00:00:04.500 --> 00:00:06.000"));
    }

    #[test]
    fn to_vtt_applies_offset() {
        let srt = "1\n00:00:10,000 --> 00:00:12,000\nx\n";
        let mut settings = default_settings();
        settings["offset_ms"] = json!(2000);
        let vtt = to_vtt(srt, "srt", &settings);
        assert!(vtt.contains("00:00:12.000 --> 00:00:14.000"), "vtt: {vtt}");
    }

    #[test]
    fn to_vtt_converts_ass() {
        let ass = "[Script Info]\nTitle: x\n\n[Events]\nFormat: Layer, Start, End, Style, Name, MarginL, MarginR, MarginV, Effect, Text\nDialogue: 0,0:00:01.00,0:00:03.00,Default,,0,0,0,,{\\pos(1,2)}你好\n";
        let settings = default_settings();
        let vtt = to_vtt(ass, "ass", &settings);
        assert!(vtt.starts_with("WEBVTT"));
        assert!(vtt.contains("00:00:01.000 --> 00:00:03.000"), "vtt: {vtt}");
        assert!(vtt.contains("你好"));
        assert!(!vtt.contains("\\pos"));
    }

    #[test]
    fn to_vtt_keeps_commas_in_ass_text() {
        let ass = "[Events]\nFormat: Layer, Start, End, Style, Name, MarginL, MarginR, MarginV, Effect, Text\nDialogue: 0,0:00:05.50,0:00:07.25,Default,,0,0,0,,第二句,带逗号\n";
        let settings = default_settings();
        let vtt = to_vtt(ass, "ass", &settings);
        assert!(vtt.contains("第二句,带逗号"), "vtt: {vtt}");
        assert!(vtt.contains("00:00:05.500 --> 00:00:07.250"), "vtt: {vtt}");
    }

    #[test]
    fn adjust_time_line_clamps_negative() {
        let out = adjust_time_line("00:00:01,000 --> 00:00:02,000", -5000);
        assert!(out.starts_with("00:00:00.000"), "out: {out}");
    }

    #[test]
    fn strip_ass_tags_removes_overrides() {
        assert_eq!(strip_ass_tags("{\\b1}你好{\\b0}"), "你好");
        assert_eq!(strip_ass_tags("第一行\\N第二行"), "第一行\n第二行");
    }

    #[test]
    fn preferred_keyword_prefers_code() {
        let kws = build_keywords("ABP-123 喜爱夜蒲 2024");
        let pick = preferred_keyword(&kws).unwrap();
        assert!(pick.chars().all(|c| c.is_ascii_alphanumeric() || c == '-'), "{pick}");
    }
}
