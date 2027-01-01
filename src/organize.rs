use crate::indexer::detect_code;
use crate::litepan::LitePanClient;
use crate::pan115::Pan115Store;
use crate::util::ext_lower;
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

#[derive(Debug, Clone, Default)]
pub struct OrganizeOptions {
    pub cleanup: bool,
    pub rename: bool,
    pub keep_code_folder: bool,
    pub min_size: i64,
}

pub fn options_from(v: &Value) -> OrganizeOptions {
    let mut o = OrganizeOptions {
        cleanup: true,
        rename: true,
        keep_code_folder: false,
        // 与旧 Python 版一致：默认丢弃 150MB 以下的广告/预告小视频
        min_size: 150 * 1024 * 1024,
    };
    if let Some(opts) = v.get("organize_opts").and_then(Value::as_object) {
        if let Some(x) = opts.get("cleanup").and_then(Value::as_bool) {
            o.cleanup = x;
        }
        if let Some(x) = opts.get("rename").and_then(Value::as_bool) {
            o.rename = x;
        }
        if let Some(x) = opts.get("keep_code_folder").and_then(Value::as_bool) {
            o.keep_code_folder = x;
        }
        if let Some(x) = opts.get("min_size").and_then(Value::as_i64) {
            // 脚本/界面传的是 MB，这里统一换算成字节，否则 150 会被当成 150 字节，
            // 导致广告小视频、预告片永远不会被判定为垃圾。
            o.min_size = x.max(0).saturating_mul(1024 * 1024);
        }
    }
    // 后台自动整理（watch_and_auto / generate_pending）摊平 organize_opts 后调用 options_from，
    // 这里把同一作业上下文里的前端勾选状态合并进来，保证「整理改名/清理垃圾/保留番号文件夹」
    // 与请求完全一致，而不是回退到默认值。
    if let Some(ctx) = crate::server::current_organize_run_ctx() {
        o.cleanup = ctx.cleanup && o.cleanup;
        o.rename = ctx.rename && o.rename;
        o.keep_code_folder = ctx.keep_code_folder;
        if !ctx.organize {
            o.cleanup = false;
            o.rename = false;
        }
        if ctx.min_size > 0 {
            o.min_size = ctx.min_size;
        }
    }
    o
}

#[derive(Debug, Clone)]
struct Entry {
    id: String,
    name: String,
    parent_id: String,
    is_dir: bool,
    size: i64,
    depth: usize,
}

fn is_video(name: &str) -> bool {
    matches!(
        ext_lower(name).as_str(),
        "mp4" | "mkv" | "avi" | "wmv" | "mov" | "m4v" | "ts" | "flv" | "rmvb" | "webm" | "m2ts"
    )
}

fn is_subtitle(name: &str) -> bool {
    matches!(ext_lower(name).as_str(), "srt" | "ass" | "ssa" | "vtt" | "sub")
}

fn is_image(name: &str) -> bool {
    matches!(ext_lower(name).as_str(), "jpg" | "jpeg" | "png" | "webp" | "bmp" | "gif")
}

fn is_junk_ext(name: &str) -> bool {
    matches!(
        ext_lower(name).as_str(),
        "txt" | "url" | "html" | "htm" | "mht" | "mhtml" | "nfo" | "md" | "json" | "xml"
            | "log" | "cue" | "sfv" | "exe" | "msi" | "bat" | "cmd" | "lnk" | "db" | "torrent"
            | "pdf" | "doc" | "docx" | "xls" | "xlsx" | "ppt" | "pptx" | "ini" | "bak" | "tmp"
            | "diz" | "webloc" | "website" | "apk" | "swf" | "vbs" | "scr" | "hta" | "zip"
            | "rar" | "7z" | "chm" | "tif" | "tiff" | "heic" | "jfif"
    )
}

/// 与油猴脚本 115 离线的 JUNK_KEYWORDS 对齐：每个规则的所有空白分词都要命中文件名。
/// 例如 `"社 區 最 新 情 報"` 必须四个词都出现；单看「社区」会误伤正片。
/// 与油猴脚本 matchesKeyword(name, "file" | "folder") 对齐：
/// 带 # 前缀的规则只用于垃圾文件夹名，其余规则用于文件名；
/// 引号包裹的规则要求所有空白分词都命中，避免「社区」等单字误伤正片。
fn matches_junk_keyword(name: &str, folder: bool) -> bool {
    const RULES: &[&str] = &[
        "#論壇文宣",
        "#宣傳文本",
        "#文宣",
        "最新地址",
        "最新网址",
        "论坛地址",
        "永久地址",
        "地址发布",
        "扫码 安装",
        "扫码 下载",
        "免費 掃碼",
        "澳门 赌场",
        "皇冠 赌场",
        "免费18禁手游",
        "免费黄游手游",
        "在线影城",
        "秀场 小视频",
        "裸秀 主播 免费看",
        "第一会所 宣传",
        "SIS 影视联盟",
        "\"最 新 位 址 獲 取\"",
        "\"社 區 最 新 情 報\"",
        "\"聚 合 全 網 H 直 播\"",
    ];
    let low = name.to_lowercase();
    RULES.iter().any(|rule| {
        let folder_only = rule.starts_with('#');
        if folder_only && !folder {
            return false;
        }
        let body = if folder_only { &rule[1..] } else { rule };
        let quoted = body.starts_with('"') && body.ends_with('"');
        let body = if quoted { &body[1..body.len() - 1] } else { body };
        let tokens: Vec<&str> = body.split_whitespace().filter(|s| !s.is_empty()).collect();
        !tokens.is_empty() && tokens.iter().all(|t| low.contains(&t.to_lowercase()))
    })
}

fn has_ad_marker(name: &str) -> bool {
    matches_junk_keyword(name, false)
}

fn classify(name: &str, size: i64, min_size: i64) -> (bool, &'static str) {
    if is_subtitle(name) {
        return (true, "subtitle");
    }
    if has_ad_marker(name) {
        return (false, "ad");
    }
    if is_image(name) {
        let artwork = regex::Regex::new(r"(?i)poster|cover|fanart|folder|thumb|海报|封面|预览")
            .map(|r| r.is_match(name))
            .unwrap_or(false);
        let stem = name
            .rsplit_once('.')
            .map(|(s, _)| s)
            .unwrap_or(name)
            .trim();
        let has_code = detect_code(name).is_some();
        let ad_image = stem.to_lowercase().contains("1024")
            || stem.to_lowercase().contains("2048")
            || regex::Regex::new(r"(?:^|[^a-z])qr")
                .map(|r| r.is_match(&stem.to_lowercase()))
                .unwrap_or(false);
        if ad_image {
            return (false, "ad-image");
        }
        if has_code || artwork {
            return (true, "image");
        }
        return (false, "image-no-code");
    }
    if is_junk_ext(name) {
        return (false, "not-video");
    }
    if is_video(name) {
        // 与油猴脚本 classify 一致：size 为 0（115/网络盘拿不到精确大小）时不能放行，
        // 否则缺少大小字段的垃圾视频会被当成正常片源留下甚至改名。
        if min_size > 0 && size < min_size {
            return (false, "too-small");
        }
        return (true, "video");
    }
    (true, "unknown")
}

fn strip_domain_prefix(name: &str) -> String {
    // 与油猴脚本 x("stripDomainPrefix") 一致：域名@/域名开头都不是正片标题的一部分。
    let domain_re = regex::Regex::new(
        r"(?i)(?:^|[^A-Za-z0-9])(?:[A-Za-z0-9-]+\.)+(?:com|net|org|co|la|cc|tv|me|vip|xyz)(?![A-Za-z0-9])",
    )
    .ok();
    let mut s = name.trim().to_string();
    if let (Some(at), Some(re)) = (s.rfind('@'), domain_re.as_ref()) {
        if re.is_match(&s[..at]) {
            s = s[at + 1..].trim().to_string();
        }
    }
    if let Some(re) = domain_re.as_ref() {
        let bracket = regex::Regex::new(
            r"(?i)^\s*(?:\[[^\]]*(?:\.com|\.net|\.org|\.co|\.la|\.cc|\.tv|\.me|\.vip|\.xyz)[^\]]*\]|\([^)]*(?:\.com|\.net|\.org|\.co|\.la|\.cc|\.tv|\.me|\.vip|\.xyz)[^)]*\)|【[^】]*(?:\.com|\.net|\.org|\.co|\.la|\.cc|\.tv|\.me|\.vip|\.xyz)[^】]*】)\s*",
        )
        .ok();
        if let Some(br) = bracket {
            s = br.replace(&s, "").trim().to_string();
        }
    }
    s
}

/// 与油猴脚本 fc2Marker / fc2Base 一致：FC2 只看紧挨番号的 _1 / -CD1 / -sp 等标记。
fn fc2_marker(stem: &str, code: &str) -> String {
    let num = code.trim_start_matches("FC2-PPV-").trim_start_matches('0');
    let esc = regex::escape(num);
    let body = format!(r"(?:FC2[-_.\s]*(?:PPV[-_.\s]*)?|PPV[-_.\s]*)0*{esc}");
    let sep = r"[-_.\s\[\](){}]*";
    let code_span = regex::Regex::new(&format!(r"(?i){body}"))
        .ok()
        .and_then(|r| r.find(stem))
        .map(|m| m.end())
        .unwrap_or(0);
    let after = if code_span <= stem.len() { &stem[code_span..] } else { "" };
    let cd = regex::Regex::new(&format!(
        r"(?i)^{sep}(?:cd|part|pt|disc|vol|volume|ep){sep}0*(\d{{1,3}}|[ab])(?=$|[^A-Za-z0-9])"
    ))
    .ok()
    .and_then(|r| r.captures(after))
    .map(|c| c.get(1).map(|m| m.as_str()).unwrap_or(""));
    if let Some(m) = cd {
        let v = if m.chars().all(|c| c.is_ascii_digit()) {
            format!("cd{}", m.trim_start_matches('0'))
        } else {
            format!("cd{}", m.to_lowercase())
        };
        return v;
    }
    let sp = regex::Regex::new(&format!(r"(?i)^{sep}sp0*(\d{{0,3}})(?=$|[^A-Za-z0-9])"))
        .ok()
        .and_then(|r| r.captures(after));
    if let Some(c) = sp {
        return format!("sp{}", c.get(1).map(|m| m.as_str()).unwrap_or(""));
    }
    let simple = regex::Regex::new(
        r"(?i)^[-_.\s\[\](){}]+0*(\d{1,3})(?:$|[^A-Za-z0-9])",
    )
    .ok()
    .and_then(|r| r.captures(after));
    if let Some(c) = simple {
        return format!("cd{}", c.get(1).map(|m| m.as_str()).unwrap_or("").trim_start_matches('0'));
    }
    String::new()
}

/// FC2 改名规则（与油猴脚本 fc2Base / fc2Layout 一致）：
/// 结果固定为 `FC2-PPV-<数字>[-cdN/-sp]`，绝不把广告站点名或 `PPV-` 当成 C 字幕后缀。
fn fc2_target_name(original: &str, code: &str) -> String {
    // 先按合法扩展名拆一次（像 hhd800.com@FC2-PPV-4524307_1.mp4 里的 .com 不是扩展名）。
    let (raw_stem, ext) = match original.rfind('.') {
        Some(i)
            if i + 1 < original.len()
                && regex::Regex::new(r"(?i)^\.[a-z0-9]{1,8}$")
                    .map(|r| r.is_match(&original[i..]))
                    .unwrap_or(false) =>
        {
            (&original[..i], &original[i..])
        }
        _ => (original, ""),
    };
    let stem = strip_domain_prefix(raw_stem);
    let canonical = format!("FC2-PPV-{}", code.trim_start_matches("FC2-PPV-").trim_start_matches('0'));
    if is_subtitle(original) {
        return format!("{canonical}{ext}");
    }
    let marker = fc2_marker(&stem, &canonical);
    if marker.is_empty() {
        format!("{canonical}{ext}")
    } else {
        format!("{canonical}-{marker}{ext}")
    }
}

fn suffixes(name: &str, code: &str) -> Vec<String> {
    if code.to_uppercase().starts_with("FC2-PPV-") {
        return Vec::new();
    }
    let low = name.to_lowercase();
    let up = code.to_uppercase();
    // 与油猴脚本 115 改名规范一致：先剥离番号本体，避免把 PPV-1234567 当成后缀，
    // 也能识别 FC2-PPV-1234567 / 100826_001 这类独立编号体系。
    let body_pat = if up.starts_with("FC2-PPV-") {
        let num = up.trim_start_matches("FC2-PPV-").trim_start_matches('0');
        format!(r"(?:fc2[-_.\s]*(?:ppv[-_.\s]*)?|ppv[-_.\s]*)0*{}(?:[^0-9]|$)", num)
    } else if let Some((a, b)) = up.rsplit_once('-') {
        format!(r"{}[-_.\s]*0*{}(?:[^0-9]|$)", regex::escape(&a.to_lowercase()), b.trim_start_matches('0'))
    } else {
        regex::escape(&low)
    };
    let code_span = regex::Regex::new(&format!("(?i){body_pat}")).ok().and_then(|re| re.find(&low)).map(|m| (m.start(), m.end()));
    let masked = low.clone();
    let after = code_span.map(|(_, b)| &low[b..]).unwrap_or("");
    let mut tags = Vec::new();
    let add = |tags: &mut Vec<String>, t: &str| {
        if !tags.iter().any(|x| x == t) { tags.push(t.to_string()); }
    };
    let has_ltx = regex::Regex::new(r"(?:^|[^a-z0-9])ltx(?:$|[^a-z0-9])").map(|r| r.is_match(&masked)).unwrap_or(false);
    let has_c = regex::Regex::new(r"中字|中文|字幕|中文字幕|chs|cht|big5|gb|chinese|subtitle|subbed").map(|r| r.is_match(&low)).unwrap_or(false)
        || regex::Regex::new(r"(?:^|[^a-z0-9])(?:uc|cu|unc|c|ch)(?:$|[^a-z0-9])").map(|r| r.is_match(after)).unwrap_or(false);
    if has_ltx { add(&mut tags, "LTX"); }
    if has_c { add(&mut tags, "C"); }
    if !has_ltx && regex::Regex::new(r"破解|hack|crack|uncensored|uncensor|restored|无码|無碼").map(|r| r.is_match(&low)).unwrap_or(false) {
        add(&mut tags, "破解");
    }
    if regex::Regex::new(r"流出|leak|leaked").map(|r| r.is_match(&low)).unwrap_or(false) {
        add(&mut tags, "流出");
    }
    if regex::Regex::new(r"(?:^|[^a-z0-9])vr(?:$|[^a-z0-9])").map(|r| r.is_match(&low)).unwrap_or(false) {
        add(&mut tags, "VR");
    }
    if regex::Regex::new(r"(?:^|[^a-z0-9])8k(?:$|[^a-z0-9])").map(|r| r.is_match(&low)).unwrap_or(false) {
        add(&mut tags, "8K");
    }
    if regex::Regex::new(r"(?:^|[^a-z0-9])(?:4k|2160p|uhd)(?:$|[^a-z0-9])").map(|r| r.is_match(&low)).unwrap_or(false) {
        add(&mut tags, "4K");
    }
    if regex::Regex::new(r"(?:^|[^a-z0-9])1440p(?:$|[^a-z0-9])").map(|r| r.is_match(&low)).unwrap_or(false) {
        add(&mut tags, "1440P");
    }
    if regex::Regex::new(r"(?:^|[^a-z0-9])(?:1080p|fhd|x1080x)(?:$|[^a-z0-9])|\.h265\b").map(|r| r.is_match(&low)).unwrap_or(false) {
        add(&mut tags, "1080P");
    }
    if regex::Regex::new(r"(?:^|[^a-z0-9])(?:720p|hd)(?:$|[^a-z0-9])").map(|r| r.is_match(&low)).unwrap_or(false)
        && !tags.iter().any(|x| x == "1080P" || x == "4K" || x == "8K") {
        add(&mut tags, "720P");
    }
    if regex::Regex::new(r"(?:^|[^a-z0-9])60\s*fps(?:$|[^a-z0-9])").map(|r| r.is_match(&low)).unwrap_or(false) {
        add(&mut tags, "60FPS");
    }
    if regex::Regex::new(r"(?:^|[^a-z0-9])120\s*fps(?:$|[^a-z0-9])").map(|r| r.is_match(&low)).unwrap_or(false) {
        add(&mut tags, "120FPS");
    }
    if let Some(cap) = regex::Regex::new(r"(?:^|[^a-z0-9])(8k|4k|2160p|1440p|1080p|fhd|720p|uhd)(60|120)(?:\s*fps)?(?:$|[^a-z0-9])")
        .ok().and_then(|r| r.captures(&low)) {
        let res = match cap.get(1).map(|m| m.as_str()).unwrap_or("") {
            "8k" => "8K", "4k" | "2160p" | "uhd" => "4K", "1440p" => "1440P",
            "1080p" | "fhd" => "1080P", "720p" => "720P", _ => "",
        };
        if !res.is_empty() { add(&mut tags, res); }
        add(&mut tags, &format!("{}FPS", cap.get(2).map(|m| m.as_str()).unwrap_or("")));
    }
    let cd_pat = r"(?:part|pt|cd|disc|vol|volume|ep|sp)[-_.\s\[\](){}]*0*(\d{1,3}|[ab])(?:$|[^a-z0-9])";
    let cd_in_body = regex::Regex::new(cd_pat).ok().and_then(|r| r.captures(&low));
    let cd_in_after = regex::Regex::new(&format!(r"{body_pat}[-_.\s\[\](){{}}]*0*(\d{{1,3}}|[ab])(?:$|[^a-z0-9])")).ok()
        .and_then(|r| r.captures(&low));
    if let Some(cap) = cd_in_body.or(cd_in_after) {
        let n = cap.get(1).map(|m| m.as_str()).unwrap_or("");
        let n = if n.len() > 1 && n.chars().all(|c| c.is_ascii_digit()) {
            n.trim_start_matches('0').to_string()
        } else { n.to_lowercase() };
        add(&mut tags, &format!("cd{n}"));
    }
    let order = ["C", "8K", "4K", "1440P", "1080P", "720P", "VR", "60FPS", "120FPS", "LTX", "破解", "流出"];
    tags.sort_by_key(|t| {
        if t.starts_with("cd") { 20 } else { order.iter().position(|x| x == t).unwrap_or(30) }
    });
    tags.dedup();
    if up.ends_with("-C") { tags.retain(|t| t != "C"); }
    tags
}
fn target_name(original: &str, code: &str) -> String {
    let code = canonical_code_folder(code);
    if code.starts_with("FC2-PPV-") {
        return fc2_target_name(original, &code);
    }
    let original = strip_domain_prefix(original);
    let ext = match original.rfind('.') {
        Some(i) if i + 1 < original.len() => &original[i..],
        _ => "",
    };
    let tags = suffixes(&original, &code);
    if tags.is_empty() {
        format!("{code}{ext}")
    } else {
        format!("{code}-{}{ext}", tags.join("-"))
    }
}

/// 整理/改名只依赖这几项文件能力，LitePan 与原生 115 共用同一套整理逻辑。
pub enum OrganizeBackend {
    Lite(Arc<LitePanClient>),
    Native(Arc<Pan115Store>),
}

impl OrganizeBackend {
    pub async fn resolve_dir(
        &self,
        account_id: i64,
        path: &str,
        create: bool,
    ) -> Result<Value, String> {
        match self {
            Self::Lite(client) => client
                .resolve_dir(account_id, path, create)
                .await
                .map_err(|e| e.to_string()),
            Self::Native(native) => native
                .resolve_dir(path, create)
                .await
                .map_err(|e| e.to_string()),
        }
    }

    pub async fn list_dir(&self, account_id: i64, parent_id: &str) -> Result<Value, String> {
        match self {
            Self::Lite(client) => client
                .list_dir(account_id, parent_id, "", None)
                .await
                .map_err(|e| e.to_string()),
            Self::Native(native) => {
                let items = native
                    .list_files(parent_id)
                    .await
                    .map_err(|e| e.to_string())?;
                Ok(json!({ "parent_id": parent_id, "items": items }))
            }
        }
    }

    /// 绕过服务端目录缓存强制刷新，整理/清理前确认刚下载完成的文件确实可见。
    pub async fn list_dir_fresh(&self, account_id: i64, parent_id: &str) -> Result<Value, String> {
        match self {
            Self::Lite(client) => client
                .list_dir_fresh(account_id, parent_id, "", None)
                .await
                .map_err(|e| e.to_string()),
            Self::Native(native) => {
                let items = native
                    .list_files(parent_id)
                    .await
                    .map_err(|e| e.to_string())?;
                Ok(json!({ "parent_id": parent_id, "items": items }))
            }
        }
    }

    pub async fn move_files(
        &self,
        account_id: i64,
        ids: &[String],
        target_parent_id: &str,
        source_parent_id: &str,
    ) -> Result<(), String> {
        match self {
            Self::Lite(client) => client
                .move_files(account_id, ids, target_parent_id, source_parent_id)
                .await
                .map(|_| ())
                .map_err(|e| e.to_string()),
            Self::Native(native) => native
                .move_files(ids, target_parent_id)
                .await
                .map_err(|e| e.to_string()),
        }
    }

    pub async fn delete_files(
        &self,
        account_id: i64,
        ids: &[String],
        parent_id: &str,
    ) -> Result<(), String> {
        match self {
            Self::Lite(client) => client
                .delete_files(account_id, ids, parent_id)
                .await
                .map(|_| ())
                .map_err(|e| e.to_string()),
            Self::Native(native) => native
                .delete_files(ids)
                .await
                .map_err(|e| e.to_string()),
        }
    }

    pub async fn rename_file(
        &self,
        account_id: i64,
        file_id: &str,
        new_name: &str,
        parent_id: &str,
    ) -> Result<(), String> {
        match self {
            Self::Lite(client) => client
                .rename_file(account_id, file_id, new_name, parent_id)
                .await
                .map(|_| ())
                .map_err(|e| e.to_string()),
            Self::Native(native) => native
                .rename(file_id, new_name)
                .await
                .map_err(|e| e.to_string()),
        }
    }
}

async fn walk(
    backend: &OrganizeBackend,
    account_id: i64,
    parent_id: &str,
    depth: usize,
    max_depth: usize,
    out: &mut Vec<Entry>,
) {
    if depth > max_depth || out.len() >= 300 {
        return;
    }
    let listed = match backend.list_dir_fresh(account_id, parent_id).await {
        Ok(v) => v,
        Err(_) => match backend.list_dir(account_id, parent_id).await {
            Ok(v) => v,
            Err(_) => return,
        },
    };
    let items = listed.get("items").and_then(Value::as_array).cloned().unwrap_or_default();
    let mut dirs = Vec::new();
    for it in items {
        if out.len() >= 300 {
            break;
        }
        let name = it.get("name").and_then(Value::as_str).unwrap_or("").to_string();
        if name.is_empty() {
            continue;
        }
        let id = it.get("id").and_then(Value::as_str).unwrap_or("").to_string();
        let is_dir = it.get("is_dir").and_then(Value::as_bool).unwrap_or(false);
        out.push(Entry {
            id: id.clone(),
            name,
            parent_id: parent_id.to_string(),
            is_dir,
            size: it.get("size").and_then(Value::as_i64).unwrap_or(0),
            depth,
        });
        if is_dir && !id.is_empty() {
            dirs.push(id);
        }
    }
    for id in dirs {
        Box::pin(walk(backend, account_id, &id, depth + 1, max_depth, out)).await;
    }
}

pub struct OrganizeReport {
    pub target_path: String,
    pub moved: usize,
    pub cleaned: usize,
    pub renamed: usize,
    pub removed_folders: usize,
}

/// 与油猴脚本 fc2Layout 一致：FC2-PPV 与番号文件夹本身都是规范名，不带 -HD/-1080P 之类尾巴。
fn canonical_code_folder(code: &str) -> String {
    let up = code.trim().to_uppercase();
    if up.starts_with("FC2-PPV-") {
        format!("FC2-PPV-{}", up.trim_start_matches("FC2-PPV-").trim_start_matches('0'))
    } else {
        up
    }
}

/// 判断目录名是否就是这个番号（允许大小写/下划线/hd 等尾巴）的文件夹。
fn is_code_folder_name(name: &str, code: &str) -> bool {
    let low = name.trim().to_lowercase();
    let canonical = canonical_code_folder(code).to_lowercase();
    if low == canonical {
        return true;
    }
    let norm = low.replace(['_', ' ', '.'], "-");
    let c_norm = canonical.replace(['_', ' ', '.'], "-");
    if norm == c_norm || norm.starts_with(&format!("{c_norm}-")) {
        return true;
    }
    detect_code(name).map(|c| c.to_uppercase() == code).unwrap_or(false)
}

pub async fn organize_dir(
    backend: &OrganizeBackend,
    account_id: i64,
    path: &str,
    code: &str,
    opts: &OrganizeOptions,
) -> Result<OrganizeReport, String> {
    let path = path.trim_matches('/').to_string();
    let code = canonical_code_folder(code);
    if code.is_empty() {
        return Err("整理需要番号".into());
    }
    let root = backend.resolve_dir(account_id, &path, false).await?;
    let root_id = root.get("parent_id").and_then(Value::as_str).unwrap_or("").to_string();
    if root_id.is_empty() {
        return Err(format!("目录不存在:{path}"));
    }
    let mut top = Vec::new();
    // 第一层用 max_depth=2，把番号文件夹的子目录也一并扫到，
    // 否则「論壇文宣」这类垃圾目录和里面的广告文件会被完全跳过。
    walk(backend, account_id, &root_id, 0, 2, &mut top).await;

    let root_is_code_folder = path
        .rsplit('/')
        .next()
        .map(|tail| is_code_folder_name(tail, &code))
        .unwrap_or(false);
    let flat_mode = !opts.keep_code_folder;

    // 在 top 中找出与本次番号对应的文件夹（允许 fc2-ppv-4534539-HD 这类尾巴）。
    let mut residue: Vec<Entry> = top
        .iter()
        .filter(|e| e.is_dir && is_code_folder_name(&e.name, &code))
        .cloned()
        .collect();
    // 番号文件夹名本身可能不含可识别番号（例如「新建文件夹」「1080P」等）：
    // 如果目录名没有指向别的番号，且里面直接放着本次番号的文件，也把它当作残留番号文件夹整理。
    if residue.is_empty() {
        for d in top
            .iter()
            .filter(|e| e.is_dir && detect_code(&e.name).is_none())
        {
            let listed = match backend.list_dir_fresh(account_id, &d.id).await {
                Ok(v) => v,
                Err(_) => match backend.list_dir(account_id, &d.id).await {
                    Ok(v) => v,
                    Err(_) => continue,
                },
            };
            let hit = listed
                .get("items")
                .and_then(Value::as_array)
                .map(|items| {
                    items.iter().any(|it| {
                        if it.get("is_dir").and_then(Value::as_bool).unwrap_or(false) {
                            return false;
                        }
                        let name = it.get("name").and_then(Value::as_str).unwrap_or("");
                        detect_code(name)
                            .map(|c| c.to_uppercase() == code)
                            .unwrap_or(false)
                    })
                })
                .unwrap_or(false);
            if hit {
                residue.push(d.clone());
            }
        }
    }
    let residue_ids: HashSet<String> = residue.iter().map(|e| e.id.clone()).collect();
    let mut entries = Vec::new();
    if residue_ids.is_empty() {
        // 没有残留番号文件夹：处理目标目录本身（以及已扫到的子目录垃圾）
        entries = top;
    } else {
        for d in &residue {
            walk(backend, account_id, &d.id, 0, 4, &mut entries).await;
        }
        // 同一批下载可能还有直接落在目标目录、名字带本番号的文件，一起参与改名/清理。
        for e in &top {
            if !e.is_dir
                && detect_code(&e.name)
                    .map(|c| c.to_uppercase() == code)
                    .unwrap_or(false)
            {
                entries.push(e.clone());
            }
        }
        // 残留番号文件夹本身也要参与最后的“搬空即删”/改名
        entries.extend(residue.iter().cloned());
    }

    let scope_ids: HashSet<String> = if residue_ids.is_empty() {
        let mut ids = HashSet::from([root_id.clone()]);
        for e in &entries {
            if e.is_dir {
                ids.insert(e.id.clone());
            }
        }
        ids
    } else {
        let mut ids = residue_ids.clone();
        for e in &entries {
            if e.is_dir {
                ids.insert(e.id.clone());
            }
        }
        ids
    };

    // 与油猴脚本 115 离线一致：保留番号文件夹时，如果当前目录本身就是番号文件夹
    // （或只有一个已匹配的残留番号文件夹），直接把它规范改名，绝不再嵌套一层 {path}/{code}。
    let mut target_id = root_id.clone();
    let mut target_path = path.clone();
    let mut renamed_folders = 0usize;
    if opts.keep_code_folder {
        let single_residue = if residue.len() == 1 { Some(&residue[0]) } else { None };
        if root_is_code_folder {
            if opts.rename && path.rsplit('/').next() != Some(code.as_str()) {
                let parent = path.rsplit_once('/').map(|(p, _)| p).unwrap_or("");
                let new_path = if parent.is_empty() { code.clone() } else { format!("{parent}/{code}") };
                if backend.rename_file(account_id, &root_id, &code, parent).await.is_ok() {
                    target_path = new_path;
                    renamed_folders += 1;
                }
            }
        } else if let Some(d) = single_residue {
            target_id = d.id.clone();
            target_path = format!("{path}/{}", d.name);
            if opts.rename && d.name != code {
                if backend.rename_file(account_id, &d.id, &code, &root_id).await.is_ok() {
                    target_path = format!("{path}/{code}");
                    renamed_folders += 1;
                }
            }
        } else {
            let folder = code.clone();
            let resolved = backend
                .resolve_dir(account_id, &format!("{path}/{folder}"), true)
                .await?;
            target_id = resolved.get("parent_id").and_then(Value::as_str).unwrap_or("").to_string();
            target_path = format!("{path}/{folder}");
        }
    }

    let mut keep: Vec<Entry> = Vec::new();
    let mut junk: Vec<Entry> = Vec::new();
    let mut junk_folders: Vec<Entry> = Vec::new();
    let mut flatten_folders: HashSet<String> = HashSet::new();
    for e in &entries {
        if !scope_ids.contains(&e.parent_id) {
            continue;
        }
        if e.is_dir {
            // 与油猴脚本 scanJunkTree 一致：垃圾规则命中的文件夹整棵删除，
            // 其余目录里的文件继续扫描，不留「論壇文宣」这类广告目录。
            if opts.cleanup && matches_junk_keyword(&e.name, true) {
                junk_folders.push(e.clone());
            } else if flat_mode && residue_ids.contains(&e.id) {
                // 平铺模式：已识别的番号文件夹在内容搬走后删除
                flatten_folders.insert(e.id.clone());
            }
            continue;
        }
        let (ok, _reason) = classify(&e.name, e.size, opts.min_size);
        if ok {
            // 平铺模式只碰与本片番号相关的文件，避免误动演员目录里的其他影片；
            // 但扫描到的广告/垃圾文件始终按规则清理。
            if residue_ids.is_empty() && !root_is_code_folder {
                let belongs = detect_code(&e.name)
                    .map(|c| c.to_uppercase() == code)
                    .unwrap_or(false)
                    || e.name.to_uppercase().contains(&code);
                if !belongs {
                    continue;
                }
            }
            keep.push(e.clone());
        } else {
            // 与油猴脚本 115 离线一致：目标目录里扫到的垃圾无条件清理，不要求带本片番号
            // （广告小视频、广告图、txt、过小视频等一律清理，包括 13MB/23MB 的垃圾）。
            junk.push(e.clone());
        }
    }

    let mut moved = 0usize;
    let mut by_src: HashMap<String, Vec<String>> = HashMap::new();
    for f in &keep {
        if f.parent_id != target_id {
            by_src.entry(f.parent_id.clone()).or_default().push(f.id.clone());
        }
    }
    for (src, ids) in by_src {
        if backend.move_files(account_id, &ids, &target_id, &src).await.is_ok() {
            moved += ids.len();
        } else {
            for id in ids {
                if backend.move_files(account_id, &[id], &target_id, &src).await.is_ok() {
                    moved += 1;
                }
            }
        }
    }

    let mut cleaned = 0usize;
    if opts.cleanup {
        let mut by_parent: HashMap<String, Vec<String>> = HashMap::new();
        for j in &junk {
            by_parent.entry(j.parent_id.clone()).or_default().push(j.id.clone());
        }
        for (pid, ids) in by_parent {
            if backend.delete_files(account_id, &ids, &pid).await.is_ok() {
                cleaned += ids.len();
            } else {
                for id in ids {
                    if backend.delete_files(account_id, &[id], &pid).await.is_ok() {
                        cleaned += 1;
                    }
                }
            }
        }
        // 深层的垃圾文件夹先删，避免父目录删掉后子目录 ID 失效
        junk_folders.sort_by_key(|d| std::cmp::Reverse(d.depth));
        for d in junk_folders {
            if d.id == target_id {
                continue;
            }
            if backend.delete_files(account_id, &[d.id.clone()], &d.parent_id).await.is_ok() {
                cleaned += 1;
            }
        }
    }

    let mut renamed = 0usize;
    if opts.rename {
        let mut counts: HashMap<String, usize> = HashMap::new();
        for f in &keep {
            let want = target_name(&f.name, &code);
            if want != f.name {
                counts.entry(want.clone()).or_insert(0);
            }
        }
        let mut seen: HashMap<String, usize> = HashMap::new();
        for f in &keep {
            if !is_video(&f.name) && !is_subtitle(&f.name) {
                continue;
            }
            let mut want = target_name(&f.name, &code);
            if want == f.name {
                continue;
            }
            let total = counts.get(&want).copied().unwrap_or(1);
            if total > 1 {
                let n = seen.entry(want.clone()).or_insert(0);
                *n += 1;
                let (stem, ext) = match want.rfind('.') {
                    Some(i) => (want[..i].to_string(), want[i..].to_string()),
                    None => (want.clone(), String::new()),
                };
                want = format!("{stem}.{:02}{ext}", n);
            }
            if backend.rename_file(account_id, &f.id, &want, &target_id).await.is_ok() {
                renamed += 1;
            }
        }
    }

    // 删除已搬空的残留番号文件夹（最深优先）
    let mut removed_folders = renamed_folders;
    let mut dirs: Vec<Entry> = entries.into_iter().filter(|e| e.is_dir).collect();
    dirs.sort_by_key(|d| std::cmp::Reverse(d.depth));
    for d in dirs {
        if d.id == target_id || d.id == root_id
            || (!flatten_folders.contains(&d.id) && !residue_ids.contains(&d.id))
        {
            continue;
        }
        if let Ok(listed) = backend.list_dir(account_id, &d.id).await {
            let empty = listed.get("items").and_then(Value::as_array).map(|a| a.is_empty()).unwrap_or(false);
            if empty
                && backend
                    .delete_files(account_id, &[d.id.clone()], &d.parent_id)
                    .await
                    .is_ok()
            {
                removed_folders += 1;
            }
        }
    }

    Ok(OrganizeReport {
        target_path,
        moved,
        cleaned,
        renamed,
        removed_folders,
    })
}

pub fn organize_summary(report: &OrganizeReport) -> Value {
    json!({
        "target_path": report.target_path,
        "moved": report.moved,
        "cleaned": report.cleaned,
        "renamed": report.renamed,
        "removed_folders": report.removed_folders,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn junk_matches_userscript_keywords_and_extensions() {
        let min_size = 150 * 1024 * 1024;
        assert_eq!(classify("JUR-909.mp4", 1_900_000, min_size), (false, "too-small"));
        assert_eq!(classify("JUR-909.mp4", 0, min_size), (false, "too-small"));
        assert_eq!(classify("JUR-909-LTX.mp4", 7_300_000_000, min_size), (true, "video"));
        assert_eq!(classify("社 區 最 新 情 報.mp4", 23 * 1024 * 1024, min_size), (false, "ad"));
        assert_eq!(classify("START-141.mp4", 23 * 1024 * 1024, 150 * 1024 * 1024), (false, "too-small"));
        assert_eq!(classify("offkab@sukebei.txt", 72, 150 * 1024 * 1024), (false, "not-video"));
        assert_eq!(classify("FC2-PPV-5025632.mp4", 4 * 1024 * 1024 * 1024, 150 * 1024 * 1024), (true, "video"));
        // 精确广告词不会误伤含「社区」的正片标题
        assert_eq!(classify("社区最新情.mp4", 1024 * 1024 * 1024, 150 * 1024 * 1024), (true, "video"));
    }

    #[test]
    fn junk_folder_and_code_folder_rules_match_userscript() {
        assert!(matches_junk_keyword("論壇文宣", true));
        assert!(!matches_junk_keyword("論壇文宣", false));
        assert!(matches_junk_keyword("#論壇文宣", true));
        assert!(matches_junk_keyword("★★★三國志侵略版-免费18禁手游-扫码安装.png", false));
        assert_eq!(canonical_code_folder("fc2-ppv-4534539"), "FC2-PPV-4534539");
        assert!(is_code_folder_name("fc2-ppv-4534539-HD", "FC2-PPV-4534539"));
        assert!(is_code_folder_name("FC2-PPV-4534539", "FC2-PPV-4534539"));
        assert!(!is_code_folder_name("論壇文宣", "FC2-PPV-4534539"));
        assert!(is_code_folder_name("JUR-909", "JUR-909"));
    }

    #[test]
    fn fc2_rename_uses_canonical_code_and_only_adjacent_disc_marker() {
        assert_eq!(
            target_name("hhd800.com@FC2-PPV-4524307_1.mp4", "FC2-PPV-4524307"),
            "FC2-PPV-4524307-cd1.mp4"
        );
        assert_eq!(
            target_name("PPV-4524307.mp4", "FC2-PPV-4524307"),
            "FC2-PPV-4524307.mp4"
        );
        assert_eq!(
            target_name("4k688.com@FC2-PPV-5025632.mp4", "FC2-PPV-5025632"),
            "FC2-PPV-5025632.mp4"
        );
        assert_eq!(
            target_name("FC2-PPV-4524307_C.mp4", "FC2-PPV-4524307"),
            "FC2-PPV-4524307.mp4"
        );
        assert_eq!(
            target_name("ABC-123-1080P-C.mp4", "ABC-123"),
            "ABC-123-C-1080P.mp4"
        );
    }
}
