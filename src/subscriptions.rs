use crate::config::now_secs;
use crate::crawlers::{
    crawler_public_info, flatten_match_keywords, CrawlerEntry, CrawlerPost, ResolvedUrl,
};
use crate::downloader::DEFAULT_MAX_RETRIES;
use crate::record_retention::RecordRetention;
use crate::server::AppState;
use parking_lot::RwLock;
use regex::Regex;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

const USER_AGENT: &str = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/159.0.0.0 Safari/537.36";
/// 订阅自动检查更新的默认间隔（秒）；用户可在订阅下载设置中调整。
pub const DEFAULT_CHECK_INTERVAL_SECS: u64 = 180;
pub const MIN_CHECK_INTERVAL_SECS: u64 = 10;
pub const MAX_CHECK_INTERVAL_SECS: u64 = 7 * 24 * 60 * 60;
/// 多个订阅同时到检查时间时，检查完一个订阅后等待的默认间隔（秒）；0 表示不等待。
pub const DEFAULT_CHECK_GAP_SECS: u64 = 0;
pub const MAX_CHECK_GAP_SECS: u64 = 24 * 60 * 60;
const WORKER_TICK_SECS: u64 = 5;

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct SubPost {
    #[serde(default)]
    pub id: String,
    #[serde(default)]
    pub url: String,
    #[serde(default)]
    pub title: String,
    #[serde(default)]
    pub date: String,
    #[serde(default)]
    pub status: String,
    #[serde(default)]
    pub task_id: String,
    #[serde(default)]
    pub error: String,
    #[serde(default)]
    pub finished_at: i64,
    /// 最近一次下载任务的元数据快照；即使 M3U8 记录被自动清理，订阅记录仍可打开目录/播放。
    #[serde(default)]
    pub task_snapshot: Value,
}

/// 订阅下载里「无视频跳过」记录的自动清理设置。
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct NoVideoCleanup {
    #[serde(default = "default_no_video_auto_delete")]
    pub auto_delete: bool,
    #[serde(default = "default_no_video_value")]
    pub value: i64,
    #[serde(default = "default_no_video_unit")]
    pub unit: String,
}

fn default_no_video_auto_delete() -> bool { true }
fn default_no_video_value() -> i64 { 20 }
fn default_no_video_unit() -> String { "minutes".to_string() }
fn default_resume_skip_history() -> bool { true }

impl Default for NoVideoCleanup {
    fn default() -> Self {
        Self { auto_delete: true, value: 20, unit: "minutes".to_string() }
    }
}

fn normalize_no_video_unit(raw: &str) -> Option<&'static str> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "minute" | "minutes" | "min" | "m" | "分钟" => Some("minutes"),
        "hour" | "hours" | "h" | "小时" | "时" => Some("hours"),
        "day" | "days" | "d" | "天" | "日" => Some("days"),
        _ => None,
    }
}

fn parse_i64_value(raw: &Value) -> Option<i64> {
    raw.as_i64().or_else(|| raw.as_str().and_then(|s| s.trim().parse::<i64>().ok()))
}

fn parse_u64_value(raw: &Value) -> Option<u64> {
    raw.as_u64()
        .or_else(|| raw.as_i64().filter(|n| *n >= 0).map(|n| n as u64))
        .or_else(|| raw.as_f64().filter(|n| n.is_finite() && *n >= 0.0 && n.fract() == 0.0).map(|n| n as u64))
        .or_else(|| raw.as_str().and_then(|s| s.trim().parse::<u64>().ok()))
}

fn check_interval_unit_multiplier(unit: &str) -> Option<u64> {
    match unit.trim().to_ascii_lowercase().as_str() {
        "second" | "seconds" | "sec" | "secs" | "s" | "秒" => Some(1),
        "minute" | "minutes" | "min" | "mins" | "m" | "分钟" | "分" => Some(60),
        "hour" | "hours" | "h" | "hr" | "hrs" | "小时" | "时" => Some(3600),
        "day" | "days" | "d" | "天" | "日" => Some(86400),
        _ => None,
    }
}

fn normalize_check_interval_secs(secs: u64) -> Result<u64, String> {
    if !(MIN_CHECK_INTERVAL_SECS..=MAX_CHECK_INTERVAL_SECS).contains(&secs) {
        return Err(format!(
            "自动检查更新间隔需在 {} 秒 ~ {} 天之间",
            MIN_CHECK_INTERVAL_SECS,
            MAX_CHECK_INTERVAL_SECS / 86400
        ));
    }
    Ok(secs)
}

/// 返回用于界面显示的值与单位：能被 3600 整除按小时，能被 60 整除按分钟，否则按秒。
pub fn check_interval_parts(secs: u64) -> (u64, &'static str) {
    if secs >= 3600 && secs % 3600 == 0 {
        (secs / 3600, "hours")
    } else if secs >= 60 && secs % 60 == 0 {
        (secs / 60, "minutes")
    } else {
        (secs, "seconds")
    }
}

fn parse_check_interval_value(value: u64, unit: &str) -> Result<u64, String> {
    let mult = check_interval_unit_multiplier(unit)
        .ok_or_else(|| "自动检查更新间隔单位无效（支持秒 / 分钟 / 小时 / 天）".to_string())?;
    let secs = value
        .checked_mul(mult)
        .ok_or_else(|| "自动检查更新间隔过大".to_string())?;
    normalize_check_interval_secs(secs)
}

/// 解析订阅设置里的检查更新间隔：支持
/// `check_interval: {value, unit}`、`check_interval: 秒数`、`check_interval_secs`，
/// 以及 `check_interval_value` + `check_interval_unit`。
pub fn parse_check_interval_update(v: &Value) -> Result<Option<u64>, String> {
    if let Some(raw) = v.get("check_interval") {
        if raw.is_null() {
            return Ok(Some(DEFAULT_CHECK_INTERVAL_SECS));
        }
        if let Some(secs) = parse_u64_value(raw) {
            return normalize_check_interval_secs(secs).map(Some);
        }
        if raw.is_object() {
            let value = raw
                .get("value")
                .and_then(parse_u64_value)
                .ok_or_else(|| "自动检查更新间隔需填写正整数".to_string())?;
            let unit = raw.get("unit").and_then(Value::as_str).unwrap_or("minutes");
            return parse_check_interval_value(value, unit).map(Some);
        }
        return Err("自动检查更新间隔格式无效".into());
    }
    if let Some(raw) = v.get("check_interval_secs") {
        if raw.is_null() {
            return Ok(Some(DEFAULT_CHECK_INTERVAL_SECS));
        }
        let secs = parse_u64_value(raw)
            .ok_or_else(|| "自动检查更新间隔需填写正整数".to_string())?;
        return normalize_check_interval_secs(secs).map(Some);
    }
    let value_raw = v.get("check_interval_value");
    let unit_raw = v.get("check_interval_unit");
    if value_raw.is_some() || unit_raw.is_some() {
        let value = value_raw
            .and_then(parse_u64_value)
            .ok_or_else(|| "自动检查更新间隔需填写正整数".to_string())?;
        let unit = unit_raw.and_then(Value::as_str).unwrap_or("minutes");
        return parse_check_interval_value(value, unit).map(Some);
    }
    Ok(None)
}

/// 返回逐个订阅检查间隔的界面展示值与单位；0 默认按分钟显示。
pub fn check_gap_parts(secs: u64) -> (u64, &'static str) {
    if secs == 0 {
        (0, "minutes")
    } else if secs >= 3600 && secs % 3600 == 0 {
        (secs / 3600, "hours")
    } else if secs >= 60 && secs % 60 == 0 {
        (secs / 60, "minutes")
    } else {
        (secs, "seconds")
    }
}

fn normalize_check_gap_secs(secs: u64) -> Result<u64, String> {
    if secs > MAX_CHECK_GAP_SECS {
        return Err(format!(
            "逐个订阅检查间隔需在 0 秒 ~ {} 小时之间",
            MAX_CHECK_GAP_SECS / 3600
        ));
    }
    Ok(secs)
}

fn parse_check_gap_value(value: u64, unit: &str) -> Result<u64, String> {
    let mult = check_interval_unit_multiplier(unit)
        .ok_or_else(|| "逐个订阅检查间隔单位无效（支持秒 / 分钟 / 小时 / 天）".to_string())?;
    let secs = value
        .checked_mul(mult)
        .ok_or_else(|| "逐个订阅检查间隔过大".to_string())?;
    normalize_check_gap_secs(secs)
}

/// 解析逐个订阅检查间隔：支持
/// `check_gap: {value, unit}`、`check_gap: 秒数`、`check_gap_secs`，
/// 以及 `check_gap_value` + `check_gap_unit`。
pub fn parse_check_gap_update(v: &Value) -> Result<Option<u64>, String> {
    if let Some(raw) = v.get("check_gap") {
        if raw.is_null() {
            return Ok(Some(DEFAULT_CHECK_GAP_SECS));
        }
        if let Some(secs) = parse_u64_value(raw) {
            return normalize_check_gap_secs(secs).map(Some);
        }
        if raw.is_object() {
            let value = raw
                .get("value")
                .and_then(parse_u64_value)
                .ok_or_else(|| "逐个订阅检查间隔需填写非负整数".to_string())?;
            let unit = raw.get("unit").and_then(Value::as_str).unwrap_or("minutes");
            return parse_check_gap_value(value, unit).map(Some);
        }
        return Err("逐个订阅检查间隔格式无效".into());
    }
    if let Some(raw) = v.get("check_gap_secs") {
        if raw.is_null() {
            return Ok(Some(DEFAULT_CHECK_GAP_SECS));
        }
        let secs = parse_u64_value(raw)
            .ok_or_else(|| "逐个订阅检查间隔需填写非负整数".to_string())?;
        return normalize_check_gap_secs(secs).map(Some);
    }
    let value_raw = v.get("check_gap_value");
    let unit_raw = v.get("check_gap_unit");
    if value_raw.is_some() || unit_raw.is_some() {
        let value = value_raw
            .and_then(parse_u64_value)
            .ok_or_else(|| "逐个订阅检查间隔需填写非负整数".to_string())?;
        let unit = unit_raw.and_then(Value::as_str).unwrap_or("minutes");
        return parse_check_gap_value(value, unit).map(Some);
    }
    Ok(None)
}

/// 判断当前是否允许自动检查下一个到期订阅：手动触发始终允许；
/// 间隔为 0 或从未检查过时立即允许；否则需等上一个订阅检查完成后达到间隔。
fn check_gap_allows(now: i64, last_finished_at: i64, gap_secs: u64, forced: bool) -> bool {
    forced
        || gap_secs == 0
        || last_finished_at == 0
        || now.saturating_sub(last_finished_at) >= gap_secs as i64
}

fn parse_bool_value(raw: &Value) -> Option<bool> {
    match raw {
        Value::Bool(b) => Some(*b),
        Value::Number(n) => Some(n.as_i64().unwrap_or(0) != 0),
        Value::String(s) => match s.trim().to_ascii_lowercase().as_str() {
            "1" | "true" | "on" | "yes" | "enable" | "enabled" => Some(true),
            "0" | "false" | "off" | "no" | "disable" | "disabled" => Some(false),
            _ => None,
        },
        _ => None,
    }
}

impl NoVideoCleanup {
    pub fn normalized(mut self) -> Self {
        let unit = normalize_no_video_unit(&self.unit).unwrap_or("minutes");
        self.unit = unit.to_string();
        let max = match unit {
            "days" => 365,
            "hours" => 24 * 365,
            _ => 60 * 24 * 365,
        };
        self.value = self.value.clamp(1, max);
        self
    }

    pub fn delay_secs(&self) -> i64 {
        let r = self.clone().normalized();
        r.value * match r.unit.as_str() {
            "days" => 86_400,
            "hours" => 3_600,
            _ => 60,
        }
    }

    pub fn to_value(&self) -> Value {
        json!({
            "auto_delete": self.auto_delete,
            "value": self.value,
            "unit": self.unit,
            "delay_seconds": self.delay_secs(),
        })
    }

    pub fn from_value(raw: &Value) -> Result<Self, String> {
        match raw {
            Value::Null => Ok(Self::default()),
            Value::Object(o) => {
                let auto_delete = o
                    .get("auto_delete")
                    .or_else(|| o.get("enabled"))
                    .or_else(|| o.get("delete"))
                    .and_then(parse_bool_value)
                    .unwrap_or(true);
                let value = o
                    .get("value")
                    .or_else(|| o.get("delay_value"))
                    .or_else(|| o.get("delete_value"))
                    .and_then(parse_i64_value)
                    .unwrap_or(20);
                if !(1..=60 * 24 * 365).contains(&value) {
                    return Err("无视频记录删除时间需为正整数".into());
                }
                let raw_unit = o
                    .get("unit")
                    .or_else(|| o.get("delay_unit"))
                    .or_else(|| o.get("delete_unit"))
                    .and_then(Value::as_str)
                    .unwrap_or("minutes");
                let unit = normalize_no_video_unit(raw_unit)
                    .ok_or_else(|| "删除时间单位仅支持 minutes / hours / days".to_string())?;
                Ok(Self { auto_delete, value, unit: unit.to_string() }.normalized())
            }
            _ => Err("无视频记录清理设置格式无效".into()),
        }
    }
}

pub fn parse_no_video_cleanup_update(v: &Value) -> Result<Option<NoVideoCleanup>, String> {
    for key in ["no_video_cleanup", "skipped_cleanup", "no_video_record_cleanup"] {
        if let Some(raw) = v.get(key) {
            if raw.is_null() {
                return Ok(Some(NoVideoCleanup::default()));
            }
            return NoVideoCleanup::from_value(raw).map(Some);
        }
    }
    let auto = v
        .get("no_video_auto_delete")
        .or_else(|| v.get("skip_auto_delete"))
        .or_else(|| v.get("no_video_delete_enabled"));
    let value = v
        .get("no_video_delete_value")
        .or_else(|| v.get("no_video_delay_value"))
        .or_else(|| v.get("skip_delete_value"));
    let unit = v
        .get("no_video_delete_unit")
        .or_else(|| v.get("no_video_delay_unit"))
        .or_else(|| v.get("skip_delete_unit"));
    if auto.is_none() && value.is_none() && unit.is_none() {
        return Ok(None);
    }
    let mut obj = serde_json::Map::new();
    if let Some(x) = auto { obj.insert("auto_delete".into(), x.clone()); }
    if let Some(x) = value { obj.insert("value".into(), x.clone()); }
    if let Some(x) = unit { obj.insert("unit".into(), x.clone()); }
    NoVideoCleanup::from_value(&Value::Object(obj)).map(Some)
}

/// 一级文件夹名会作为文件夹名使用；拒绝空值、路径分隔符与 Windows 非法字符。
pub fn normalize_style_name(raw: &str) -> Result<String, String> {
    let name = raw.trim();
    if name.is_empty() {
        return Err("一级文件夹名不能为空".into());
    }
    if name.chars().count() > 40 {
        return Err("一级文件夹名不能超过 40 个字符".into());
    }
    if name == "." || name == ".." || name.starts_with('.') || name.ends_with('.') {
        return Err("一级文件夹名不能以点开头或结尾".into());
    }
    if name
        .chars()
        .any(|c| c.is_control() || matches!(c, '/' | '\\' | ':' | '*' | '?' | '"' | '<' | '>' | '|'))
    {
        return Err("一级文件夹名不能包含 \\ / : * ? \" < > | 等路径字符".into());
    }
    Ok(name.to_string())
}

fn sub_active_count(s: &Subscription) -> usize {
    let mut ids: HashSet<&str> = s.pending.iter().map(|p| p.id.as_str()).collect();
    if let Some(cur) = &s.current {
        ids.insert(cur.id.as_str());
    }
    ids.len()
}

/// 按设置清理订阅历史记录（只删除已完成/失败/跳过历史，不删除未完成队列）。
fn prune_records_items(items: &mut [Subscription], retention: &RecordRetention) -> usize {
    if retention.is_off() {
        return 0;
    }
    let limit = retention.limit.clamp(1, 1000);
    if retention.mode == "per_user" {
        let mut deleted = 0usize;
        for s in items.iter_mut() {
            let allowed = limit.saturating_sub(sub_active_count(s));
            if s.history.len() > allowed {
                let cut = s.history.len() - allowed;
                let removed: HashSet<String> = s.history.drain(..cut).map(|p| p.id).collect();
                deleted += cut;
                s.recent.retain(|p| !removed.contains(&p.id));
            }
            let live: HashSet<String> = s.history.iter().map(|p| p.id.clone()).collect();
            s.recent.retain(|p| live.contains(&p.id));
        }
        return deleted;
    }
    let active_total: usize = items.iter().map(sub_active_count).sum();
    let allowed = limit.saturating_sub(active_total);
    let total_history: usize = items.iter().map(|s| s.history.len()).sum();
    if total_history <= allowed {
        return 0;
    }
    let excess = total_history - allowed;
    let mut entries: Vec<(i64, usize, usize, String)> = Vec::new();
    for (si, s) in items.iter().enumerate() {
        for (hi, p) in s.history.iter().enumerate() {
            entries.push((p.finished_at, si, hi, p.id.clone()));
        }
    }
    entries.sort_by_key(|(ts, si, hi, _)| (*ts, *si, *hi));
    let mut remove_by_sub: Vec<HashSet<String>> = vec![HashSet::new(); items.len()];
    for (_, si, _, id) in entries.into_iter().take(excess) {
        remove_by_sub[si].insert(id);
    }
    let mut deleted = 0usize;
    for (si, s) in items.iter_mut().enumerate() {
        if remove_by_sub[si].is_empty() {
            continue;
        }
        let before = s.history.len();
        s.history.retain(|p| !remove_by_sub[si].contains(&p.id));
        deleted += before - s.history.len();
        let live: HashSet<String> = s.history.iter().map(|p| p.id.clone()).collect();
        s.recent.retain(|p| live.contains(&p.id));
    }
    deleted
}

fn purge_no_video_items(items: &mut [Subscription], cfg: &NoVideoCleanup, now: i64) -> usize {
    if !cfg.auto_delete {
        return 0;
    }
    let delay = cfg.delay_secs();
    let mut deleted = 0usize;
    for s in items.iter_mut() {
        let is_expired = |p: &SubPost| {
            p.status.eq_ignore_ascii_case("skipped")
                && p.finished_at > 0
                && now.saturating_sub(p.finished_at) >= delay
        };
        let mut removed_ids: HashSet<String> = HashSet::new();
        let before = s.history.len();
        s.history.retain(|p| {
            if is_expired(p) {
                removed_ids.insert(p.id.clone());
                false
            } else {
                true
            }
        });
        let removed_history = before - s.history.len();
        if removed_history > 0 {
            s.skipped_count = (s.skipped_count - removed_history as i64).max(0);
            deleted += removed_history;
        }
        s.recent.retain(|p| !is_expired(p) && !removed_ids.contains(&p.id));
    }
    deleted
}

/// 订阅文件夹（基础保存位置）的稳定标识：账号 + 归一化路径。
pub fn folder_target_uid(target: &Value) -> String {
    let aid = target
        .get("account_id")
        .and_then(|v| v.as_i64().or_else(|| v.as_str().and_then(|s| s.trim().parse::<i64>().ok())))
        .unwrap_or(0);
    let path = target
        .get("path")
        .and_then(Value::as_str)
        .unwrap_or("")
        .replace('\\', "/")
        .trim_matches('/')
        .to_lowercase();
    crate::util::sha1_hex(&format!("{aid}:{path}")).chars().take(16).collect()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Subscription {
    pub id: String,
    pub author_url: String,
    pub author_id: String,
    /// 订阅来源："author"（默认，作者主页订阅）或 "search"（关键词订阅）。
    #[serde(default)]
    pub source: String,
    /// 关键词订阅的搜索关键词（作者订阅为空）。
    #[serde(default)]
    pub keyword: String,
    /// 保存分辨率偏好（空 = 跟随订阅下载设置的全局保存分辨率；"1080" 等 = 指定分辨率）。
    #[serde(default)]
    pub resolution: String,
    /// 绑定的爬虫 id；旧数据为空时运行时按作者链接自动识别。
    #[serde(default)]
    pub crawler_id: String,
    pub author_name: String,
    pub title: String,
    /// "full" = download all historical posts oldest->newest then follow updates;
    /// "resume" = configurable via resume_skip_history / resume_check_downloaded.
    pub mode: String,
    /// 续接订阅：是否跳过已有历史作品（默认 true，保持旧版续接行为）。
    #[serde(default = "default_resume_skip_history")]
    pub resume_skip_history: bool,
    /// 续接订阅：是否检查已下载作品并从下一篇未下载作品继续（开启时覆盖跳过历史）。
    #[serde(default)]
    pub resume_check_downloaded: bool,
    /// 续接订阅：补齐漏下作品（检查下载记录与保存文件夹已有文件，只下载之前漏下的作品并持续追更）。
    #[serde(default)]
    pub resume_fill_missing: bool,
    #[serde(default)]
    pub enabled: bool,
    /// "auto" = title-prefix folder matching using current match scope;
    /// "manual" = fixed target folder chosen by user.
    pub folder_mode: String,
    #[serde(default)]
    pub auto_create_folder: bool,
    #[serde(default)]
    pub folder_name: String,
    #[serde(default)]
    pub target: Value,
    /// Optional folder picked from automatic match candidates (auto mode).
    #[serde(default)]
    pub preferred_target: Value,
    /// 订阅文件夹（基础保存位置）：一级分类文件夹 / 作者文件夹会创建在它下面；为空时使用默认订阅文件夹。
    #[serde(default)]
    pub base_target: Value,
    /// 选中的一级文件夹（仅完整订阅有效；优先于自动匹配，低于手动选择文件夹）。
    #[serde(default)]
    pub style_name: String,
    /// 开启后在（一级文件夹下或无一级文件夹时直接）按作者名创建子文件夹。
    #[serde(default)]
    pub create_author_folder: bool,
    #[serde(default)]
    pub created_at: i64,
    #[serde(default)]
    pub updated_at: i64,
    #[serde(default)]
    pub last_checked_at: i64,
    #[serde(default)]
    pub last_error: String,
    #[serde(default)]
    pub last_task_id: String,
    #[serde(default)]
    pub current_task_id: String,
    #[serde(default)]
    pub current: Option<SubPost>,
    #[serde(default)]
    pub pending: Vec<SubPost>,
    #[serde(default)]
    pub seen_ids: Vec<String>,
    #[serde(default)]
    pub downloaded_count: i64,
    #[serde(default)]
    pub skipped_count: i64,
    #[serde(default)]
    pub error_count: i64,
    #[serde(default)]
    pub last_downloaded_at: i64,
    #[serde(default)]
    pub recent: Vec<SubPost>,
    /// Full chronological record of every finished/skipped/errored post.
    #[serde(default)]
    pub history: Vec<SubPost>,
}

impl Subscription {
    pub fn is_search(&self) -> bool {
        self.source.eq_ignore_ascii_case("search")
    }

    /// 关键词订阅的显示名（无关键词时回退作者名/标题）。
    pub fn display_name(&self) -> String {
        if self.is_search() && !self.keyword.trim().is_empty() {
            return self.keyword.trim().to_string();
        }
        if !self.author_name.trim().is_empty() {
            return self.author_name.clone();
        }
        self.title.clone()
    }

    pub fn to_public_json(&self) -> Value {
        let mut v = serde_json::to_value(self).unwrap_or_else(|_| json!({}));
        if let Some(o) = v.as_object_mut() {
            let mut pending_ids: HashSet<&str> = self.pending.iter().map(|p| p.id.as_str()).collect();
            if let Some(cur) = &self.current {
                pending_ids.insert(cur.id.as_str());
            }
            let pending_count = pending_ids.len();
            o.insert("pending_count".into(), json!(pending_count));
            o.insert("seen_count".into(), json!(self.seen_ids.len()));
            o.insert("total_count".into(), json!(self.seen_ids.len()));
            o.remove("seen_ids");
            o.remove("pending");
            o.remove("history");
            o.insert(
                "queue_preview".into(),
                json!(self
                    .pending
                    .iter()
                    .take(5)
                    .map(|p| json!({"id": p.id, "title": p.title, "status": p.status}))
                    .collect::<Vec<_>>()),
            );
        }
        v
    }

    /// Record-page payload: every post of this subscription in the exact order the
    /// worker processes them (finished history oldest->newest, then current, then queue).
    pub fn to_records_json(&self) -> Value {
        let mut seq: Vec<&SubPost> = self.history.iter().collect();
        let current_id = self.current.as_ref().map(|p| p.id.as_str());
        if let Some(cur) = &self.current {
            seq.push(cur);
        }
        for p in &self.pending {
            // pending[0] stays in the queue while it is the current task; do not list it twice.
            if Some(p.id.as_str()) == current_id {
                continue;
            }
            seq.push(p);
        }
        let records: Vec<Value> = seq
            .iter()
            .enumerate()
            .map(|(i, p)| {
                json!({
                    "order": i + 1,
                    "id": p.id,
                    "url": p.url,
                    "title": p.title,
                    "date": p.date,
                    "status": p.status,
                    "task_id": p.task_id,
                    "error": p.error,
                    "finished_at": p.finished_at,
                    "task_snapshot": p.task_snapshot,
                })
            })
            .collect();
        let mut pending_ids: HashSet<&str> = self.pending.iter().map(|p| p.id.as_str()).collect();
        if let Some(cur) = &self.current {
            pending_ids.insert(cur.id.as_str());
        }
        let pending_count = pending_ids.len();
        let status = if !self.enabled {
            "paused"
        } else if self.current.is_some() {
            "downloading"
        } else if !self.pending.is_empty() {
            "queued"
        } else {
            "monitoring"
        };
        json!({
            "id": self.id,
            "source": if self.is_search() { "search" } else { "author" },
            "keyword": self.keyword,
            "resolution": self.resolution,
            "author_id": self.author_id,
            "crawler_id": self.crawler_id,
            "author_name": self.author_name,
            "author_url": self.author_url,
            "mode": self.mode,
            "resume_skip_history": self.resume_skip_history,
            "resume_check_downloaded": self.resume_check_downloaded,
            "resume_fill_missing": self.resume_fill_missing,
            "enabled": self.enabled,
            "status": status,
            "folder_mode": self.folder_mode,
            "auto_create_folder": self.auto_create_folder,
            "folder_name": self.folder_name,
            "style_name": self.style_name,
            "create_author_folder": self.create_author_folder,
            "target": self.target,
            "base_target": self.base_target,
            "downloaded_count": self.downloaded_count,
            "skipped_count": self.skipped_count,
            "error_count": self.error_count,
            "pending_count": pending_count,
            "record_count": records.len(),
            "history_count": self.history.len(),
            "last_checked_at": self.last_checked_at,
            "last_error": self.last_error,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
            "last_downloaded_at": self.last_downloaded_at,
            "records": records,
        })
    }
}

#[derive(Debug, Clone)]
struct DownloadedMark {
    title_key: String,
    author_key: String,
    referer_key: String,
    /// 来自订阅保存文件夹中的实际文件（文件名可能因 150 字节上限被截断）。
    from_folder: bool,
}

fn normalize_progress_key(raw: &str) -> String {
    raw.chars()
        .filter(|c| c.is_alphanumeric())
        .flat_map(|c| c.to_lowercase())
        .collect()
}

fn normalize_progress_url(raw: &str) -> String {
    let s = raw.trim();
    if s.is_empty() {
        return String::new();
    }
    if let Ok(mut u) = url::Url::parse(s) {
        u.set_query(None);
        u.set_fragment(None);
        let mut out = u.to_string();
        while out.ends_with('/') {
            out.pop();
        }
        return out.to_lowercase();
    }
    s.trim_end_matches('/').to_lowercase()
}

fn collect_downloaded_marks(downloads: &[Value]) -> Vec<DownloadedMark> {
    let mut marks = Vec::new();
    for task in downloads {
        let status = task.get("status").and_then(Value::as_str).unwrap_or("");
        if !status.eq_ignore_ascii_case("completed") {
            continue;
        }
        let title_key = normalize_progress_key(
            task.get("title").and_then(Value::as_str).unwrap_or(""),
        );
        let author_key = normalize_progress_key(
            task.get("author_name").and_then(Value::as_str).unwrap_or(""),
        );
        let referer_key = normalize_progress_url(
            task.get("referer").and_then(Value::as_str).unwrap_or(""),
        );
        if title_key.is_empty() && referer_key.is_empty() {
            continue;
        }
        marks.push(DownloadedMark {
            title_key: title_key.clone(),
            author_key: author_key.clone(),
            referer_key: referer_key.clone(),
            from_folder: false,
        });
        // 下载记录里的实际文件名 / 输出路径也能识别作品，避免标题与文件名轻微差异导致漏判。
        for raw in [
            task.get("file_name").and_then(Value::as_str).unwrap_or(""),
            task.get("output_path")
                .and_then(Value::as_str)
                .and_then(|p| p.rsplit(['/', '\\']).next())
                .unwrap_or(""),
        ] {
            let key = normalize_file_name_key(raw);
            if key.is_empty() || key == title_key {
                continue;
            }
            if marks.iter().any(|m| {
                !m.from_folder
                    && m.title_key == key
                    && m.author_key == author_key
                    && m.referer_key == referer_key
            }) {
                continue;
            }
            marks.push(DownloadedMark {
                title_key: key,
                author_key: author_key.clone(),
                referer_key: referer_key.clone(),
                from_folder: false,
            });
        }
    }
    marks
}

fn post_matches_downloaded(post: &SubPost, author_key: &str, marks: &[DownloadedMark]) -> bool {
    let post_url = normalize_progress_url(&post.url);
    let post_title = normalize_progress_key(&post.title);
    marks.iter().any(|m| {
        if !post_url.is_empty() && !m.referer_key.is_empty() && m.referer_key == post_url {
            return true;
        }
        if post_title.is_empty() || m.title_key.is_empty() {
            return false;
        }
        let title_hit = if m.title_key == post_title {
            true
        } else {
            // 下载文件名最多保留 150 字节，超长标题会被截断，按前缀识别同一条作品。
            m.from_folder
                && m.title_key.chars().count() >= 35
                && post_title.starts_with(&m.title_key)
        };
        if !title_hit {
            return false;
        }
        m.author_key.is_empty() || author_key.is_empty() || m.author_key == author_key
    })
}

fn is_media_file_ext(ext: &str) -> bool {
    matches!(
        ext,
        "mp4" | "mkv" | "ts" | "mov" | "avi" | "flv" | "webm" | "m4v" | "wmv" | "mpg" | "mpeg" | "strm"
    )
}

/// 去掉媒体扩展名（仅识别常见视频后缀，避免误伤标题本来就带小数点的情况）。
fn media_file_stem(name: &str) -> &str {
    let trimmed = name.trim();
    if let Some(path) = Path::new(trimmed).file_name().and_then(|s| s.to_str()) {
        if let Some(ext) = Path::new(path).extension().and_then(|e| e.to_str()) {
            if is_media_file_ext(&ext.to_ascii_lowercase()) {
                if let Some(stem) = Path::new(path).file_stem().and_then(|s| s.to_str()) {
                    return stem;
                }
            }
        }
        return path;
    }
    trimmed
}

/// 去掉同名文件自动重命名产生的副本后缀，如 " (1)"、"（2）"、"_1712345678901"。
fn strip_copy_suffix(stem: &str) -> String {
    let mut s = stem.trim().to_string();
    if let Some(idx) = s.rfind('_') {
        let tail = &s[idx + 1..];
        if tail.len() >= 10 && tail.chars().all(|c| c.is_ascii_digit()) {
            s.truncate(idx);
            s = s.trim_end().to_string();
        }
    }
    loop {
        let t = s.trim_end();
        let Some(last) = t.chars().last() else {
            break;
        };
        let Some(open_char) = (match last {
            ')' => Some('('),
            '）' => Some('（'),
            ']' => Some('['),
            '】' => Some('【'),
            _ => None,
        }) else {
            break;
        };
        let Some(open_pos) = t.rfind(open_char) else {
            break;
        };
        let Some((close_pos, _)) = t.char_indices().last() else {
            break;
        };
        let inner = &t[open_pos + open_char.len_utf8()..close_pos];
        let inner_trim = inner.trim();
        if inner_trim.is_empty() || !inner_trim.chars().all(|c| c.is_ascii_digit()) {
            break;
        }
        s = t[..open_pos].trim_end().to_string();
    }
    s
}

fn normalize_file_name_key(raw: &str) -> String {
    let raw = raw.trim();
    if raw.is_empty() {
        return String::new();
    }
    let stem = media_file_stem(raw);
    let cleaned = strip_copy_suffix(stem);
    normalize_progress_key(&cleaned)
}

fn active_download_output_paths(downloads: &[Value]) -> HashSet<PathBuf> {
    let mut out: HashSet<PathBuf> = HashSet::new();
    for task in downloads {
        let status = task.get("status").and_then(Value::as_str).unwrap_or("");
        if status.eq_ignore_ascii_case("completed")
            || status.eq_ignore_ascii_case("error")
            || status.eq_ignore_ascii_case("cancelled")
        {
            continue;
        }
        let Some(path) = task
            .get("output_path")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        else {
            continue;
        };
        out.insert(PathBuf::from(path));
    }
    out
}

fn collect_file_marks_in_dir(
    dir: &Path,
    author_key: &str,
    active_paths: &HashSet<PathBuf>,
) -> Vec<DownloadedMark> {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return Vec::new();
    };
    let active_names: HashSet<String> = active_paths
        .iter()
        .filter_map(|p| p.file_name().and_then(|s| s.to_str()))
        .map(|s| s.to_lowercase())
        .collect();
    let mut marks = Vec::new();
    for entry in entries.flatten() {
        let path = entry.path();
        let is_nonempty_file = path
            .metadata()
            .map(|m| m.is_file() && m.len() > 0)
            .unwrap_or(false);
        if !is_nonempty_file {
            continue;
        }
        let name = entry.file_name().to_string_lossy().to_string();
        if name.starts_with('.') {
            continue;
        }
        if active_paths.contains(&path) || active_names.contains(&name.to_lowercase()) {
            // 正在下载中的任务会直接写入最终路径，不能当成已下载完成。
            continue;
        }
        let lower = name.to_ascii_lowercase();
        if lower.ends_with(".part")
            || lower.ends_with(".tmp")
            || lower.ends_with(".crdownload")
            || lower.ends_with(".download")
        {
            continue;
        }
        let ext = path
            .extension()
            .and_then(|e| e.to_str())
            .map(|e| e.to_ascii_lowercase())
            .unwrap_or_default();
        if !is_media_file_ext(&ext) {
            continue;
        }
        let key = normalize_file_name_key(&name);
        if key.is_empty() {
            continue;
        }
        marks.push(DownloadedMark {
            title_key: key,
            author_key: author_key.to_string(),
            referer_key: String::new(),
            from_folder: true,
        });
    }
    marks
}

fn local_target_dir_for(
    st: &AppState,
    spec: &Value,
    segments: &[&str],
) -> Option<PathBuf> {
    if !spec.is_object() {
        return None;
    }
    let account_id = spec
        .get("account_id")
        .and_then(|x| {
            x.as_i64()
                .or_else(|| x.as_str().and_then(|s| s.trim().parse::<i64>().ok()))
        })
        .unwrap_or(0);
    if account_id != crate::server::LOCAL_ACCOUNT_ID {
        return None;
    }
    let mut path = spec
        .get("path")
        .and_then(Value::as_str)
        .unwrap_or("")
        .replace('\\', "/")
        .trim_matches('/')
        .to_string();
    for seg in segments {
        let seg = seg.trim();
        if !seg.is_empty() {
            path = crate::server::append_folder_segment(&path, seg);
        }
    }
    crate::server::resolve_local_target_dir(st, &path)
        .ok()
        .map(PathBuf::from)
}

fn push_unique_dir(dirs: &mut Vec<PathBuf>, dir: Option<PathBuf>) {
    if let Some(dir) = dir {
        if !dirs.contains(&dir) {
            dirs.push(dir);
        }
    }
}

/// 推导订阅当前实际可能写入的本地目录（含作者子目录），用于识别文件夹里已下载好的视频。
fn local_scan_dirs_for_config(
    st: &AppState,
    folder_mode: &str,
    target: &Value,
    preferred_target: &Value,
    base_target: &Value,
    style_name: &str,
    author_name: &str,
    folder_name: &str,
) -> Vec<PathBuf> {
    let mut dirs: Vec<PathBuf> = Vec::new();
    let author_owned = if !author_name.trim().is_empty() {
        author_name.trim().to_string()
    } else {
        folder_name.trim().to_string()
    };
    let author = author_owned.trim();
    if folder_mode == "manual" {
        push_unique_dir(&mut dirs, local_target_dir_for(st, target, &[]));
        if !author.is_empty() {
            push_unique_dir(&mut dirs, local_target_dir_for(st, target, &[author]));
        }
        return dirs;
    }
    let base = if base_target.is_object() {
        base_target.clone()
    } else {
        st.subscriptions.default_target()
    };
    let style = style_name.trim();
    if !style.is_empty() {
        push_unique_dir(&mut dirs, local_target_dir_for(st, &base, &[style]));
        if !author.is_empty() {
            push_unique_dir(&mut dirs, local_target_dir_for(st, &base, &[style, author]));
        }
    }
    if preferred_target.is_object() {
        push_unique_dir(&mut dirs, local_target_dir_for(st, preferred_target, &[]));
        if !author.is_empty() {
            push_unique_dir(&mut dirs, local_target_dir_for(st, preferred_target, &[author]));
        }
    }
    if style.is_empty() {
        push_unique_dir(&mut dirs, local_target_dir_for(st, &base, &[]));
        if !author.is_empty() {
            push_unique_dir(&mut dirs, local_target_dir_for(st, &base, &[author]));
        }
    }
    dirs
}

fn subscription_file_marks(
    st: &AppState,
    folder_mode: &str,
    target: &Value,
    preferred_target: &Value,
    base_target: &Value,
    style_name: &str,
    author_name: &str,
    folder_name: &str,
    downloads: &[Value],
) -> Vec<DownloadedMark> {
    let author_key = normalize_progress_key(author_name);
    let active_paths = active_download_output_paths(downloads);
    let mut marks = Vec::new();
    for dir in local_scan_dirs_for_config(
        st,
        folder_mode,
        target,
        preferred_target,
        base_target,
        style_name,
        author_name,
        folder_name,
    ) {
        marks.extend(collect_file_marks_in_dir(&dir, &author_key, &active_paths));
    }
    marks
}

fn collect_downloaded_marks_with_files(
    st: &AppState,
    folder_mode: &str,
    target: &Value,
    preferred_target: &Value,
    base_target: &Value,
    style_name: &str,
    author_name: &str,
    folder_name: &str,
    downloads: &[Value],
) -> Vec<DownloadedMark> {
    let mut marks = collect_downloaded_marks(downloads);
    marks.extend(subscription_file_marks(
        st,
        folder_mode,
        target,
        preferred_target,
        base_target,
        style_name,
        author_name,
        folder_name,
        downloads,
    ));
    marks
}

fn build_initial_pending_with_marks(
    posts_newest_first: &[SubPost],
    mode: &str,
    resume_skip_history: bool,
    resume_check_downloaded: bool,
    author_name: &str,
    marks: &[DownloadedMark],
) -> Vec<SubPost> {
    let mut queue: Vec<SubPost> = if mode == "full" {
        posts_newest_first.to_vec()
    } else if resume_skip_history {
        Vec::new()
    } else if resume_check_downloaded {
        let author_key = normalize_progress_key(author_name);
        posts_newest_first
            .iter()
            .filter(|p| !post_matches_downloaded(p, &author_key, marks))
            .cloned()
            .collect()
    } else {
        posts_newest_first.to_vec()
    };
    queue.reverse();
    for p in &mut queue {
        p.status = "pending".into();
    }
    queue
}

/// Build the initial pending queue. Crawler posts arrive newest -> oldest; the queue is
/// always built oldest -> newest. Resume without skip_history either queues all history
/// or, with check_downloaded, only posts not already completed in download records.
fn build_initial_pending(
    posts_newest_first: &[SubPost],
    mode: &str,
    resume_skip_history: bool,
    resume_check_downloaded: bool,
    author_name: &str,
    downloads: &[Value],
) -> Vec<SubPost> {
    let marks = if resume_check_downloaded {
        collect_downloaded_marks(downloads)
    } else {
        Vec::new()
    };
    build_initial_pending_with_marks(
        posts_newest_first,
        mode,
        resume_skip_history,
        resume_check_downloaded,
        author_name,
        &marks,
    )
}

fn backfill_missing_posts_with_marks(
    posts_newest_first: &[SubPost],
    known_ids: &HashSet<String>,
    author_name: &str,
    check_downloaded: bool,
    marks: &[DownloadedMark],
) -> Vec<SubPost> {
    let author_key = normalize_progress_key(author_name);
    let mut missing: Vec<SubPost> = posts_newest_first
        .iter()
        .filter(|p| {
            !known_ids.contains(&p.id)
                && !(check_downloaded && post_matches_downloaded(p, &author_key, marks))
        })
        .cloned()
        .collect();
    missing.reverse();
    for p in &mut missing {
        p.status = "pending".into();
    }
    missing
}

/// Missing historical posts for full/resume backfill: not already in subscription
/// history/current/pending and, when check_downloaded is enabled, not already downloaded.
fn backfill_missing_posts(
    posts_newest_first: &[SubPost],
    known_ids: &HashSet<String>,
    author_name: &str,
    check_downloaded: bool,
    downloads: &[Value],
) -> Vec<SubPost> {
    let marks = if check_downloaded {
        collect_downloaded_marks(downloads)
    } else {
        Vec::new()
    };
    backfill_missing_posts_with_marks(
        posts_newest_first,
        known_ids,
        author_name,
        check_downloaded,
        &marks,
    )
}

/// 开启「检查已下载并续下」时，从现有待下载队列中剔除已经下载完成（下载记录或目标文件夹已有文件）
/// 以及已经出现在历史记录中的作品，避免再次整批下载。
fn prune_downloaded_pending(
    pending: &mut Vec<SubPost>,
    history: &[SubPost],
    author_name: &str,
    marks: &[DownloadedMark],
) -> usize {
    let author_key = normalize_progress_key(author_name);
    let finished_ids: HashSet<&str> = history
        .iter()
        .filter(|p| matches!(p.status.as_str(), "completed" | "skipped"))
        .map(|p| p.id.as_str())
        .collect();
    let before = pending.len();
    pending.retain(|p| {
        !finished_ids.contains(p.id.as_str()) && !post_matches_downloaded(p, &author_key, marks)
    });
    before - pending.len()
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
struct SubscriptionSettingsFile {
    #[serde(default)]
    default_target: Value,
    #[serde(default)]
    record_retention: Value,
    #[serde(default)]
    no_video_cleanup: Value,
    #[serde(default)]
    max_retries: Value,
    #[serde(default)]
    check_interval_secs: Value,
    #[serde(default)]
    check_gap_secs: Value,
    #[serde(default)]
    style_history: Value,
    /// 订阅文件夹：可保存多个候选，其中一个为默认（default_target）。
    #[serde(default)]
    folder_targets: Value,
    /// 全局保存分辨率偏好（空 = 自动取最高清晰度；"1080"/"720"/"480"/"2160" 等）。
    #[serde(default)]
    resolution: Value,
    /// 订阅下载记录默认排序规则。
    #[serde(default)]
    record_sort: Value,
    #[serde(default)]
    updated_at: i64,
}

pub const DEFAULT_RECORD_SORT: &str = "newest";

/// 归一化订阅下载记录排序规则。
pub fn normalize_record_sort(raw: &str) -> Result<String, String> {
    let s = raw.trim().to_ascii_lowercase();
    let code = match s.as_str() {
        "" | "newest" | "latest" | "order_desc" | "desc" => "newest",
        "oldest" | "order_asc" | "asc" => "oldest",
        "finished_desc" | "recent" => "finished_desc",
        "finished_asc" => "finished_asc",
        "status" => "status",
        _ => {
            return Err(
                "订阅记录排序规则无效（可选：newest=最新作品在前 / oldest=最早作品在前 / finished_desc=最近完成在前 / finished_asc=最早完成在前 / status=按状态优先）"
                    .into(),
            )
        }
    };
    Ok(code.to_string())
}

/// 归一化保存分辨率："auto"/"" → ""（自动最高），"4K" → "2160"，"1080p" → "1080"。
pub fn normalize_subscription_resolution(raw: &str) -> Result<String, String> {
    let s = raw.trim().to_ascii_lowercase();
    if s.is_empty() {
        return Ok(String::new());
    }
    if s == "auto" || s == "自动" {
        return Ok("auto".into());
    }
    if s == "4k" || s == "uhd" || s == "2160" || s == "2160p" {
        return Ok("2160".into());
    }
    let digits: String = s.chars().filter(|c| c.is_ascii_digit()).collect();
    let n: i32 = digits.parse().map_err(|_| {
        "保存分辨率无效（可选：自动最高 / 4K / 1080p / 720p / 480p / 360p）".to_string()
    })?;
    if !(144..=4320).contains(&n) {
        return Err("保存分辨率需在 144 ~ 4320 之间，或选择「自动（最高）」".into());
    }
    Ok(n.to_string())
}

pub fn subscription_resolution_label(code: &str) -> &'static str {
    match code.trim() {
        "" => "跟随全局设置",
        "auto" | "0" => "自动（最高）",
        "2160" => "4K",
        "1080" => "1080p",
        "720" => "720p",
        "480" => "480p",
        "360" => "360p",
        "240" => "240p",
        _ => "自定义",
    }
}

pub struct SubscriptionStore {
    path: PathBuf,
    settings_path: PathBuf,
    default_target: RwLock<Value>,
    record_retention: RwLock<RecordRetention>,
    no_video_cleanup: RwLock<NoVideoCleanup>,
    max_retries: RwLock<usize>,
    check_interval_secs: RwLock<u64>,
    check_gap_secs: RwLock<u64>,
    /// 最近一次订阅检查完成时间（秒）；用于多个订阅之间的逐个检查间隔控制。
    last_check_finished_at: RwLock<i64>,
    /// 手动「立即检查」触发的订阅，跳过一次逐个检查间隔等待。
    forced_checks: RwLock<HashSet<String>>,
    style_history: RwLock<Vec<String>>,
    folder_targets: RwLock<Vec<Value>>,
    resolution: RwLock<String>,
    record_sort: RwLock<String>,
    items: RwLock<Vec<Subscription>>,
}

impl SubscriptionStore {
    pub fn new(state_dir: &str) -> Self {
        let path = PathBuf::from(state_dir).join("subscriptions.json");
        let settings_path = PathBuf::from(state_dir).join("subscription_settings.json");
        let settings: SubscriptionSettingsFile = std::fs::read(&settings_path)
            .ok()
            .and_then(|b| serde_json::from_slice::<SubscriptionSettingsFile>(&b).ok())
            .unwrap_or_default();
        let default_target = if settings.default_target.is_object() {
            settings.default_target
        } else {
            Value::Null
        };
        let record_retention = if settings.record_retention.is_object() {
            RecordRetention::from_value(&settings.record_retention).unwrap_or_default()
        } else {
            RecordRetention::default()
        };
        let no_video_cleanup = if settings.no_video_cleanup.is_object() {
            NoVideoCleanup::from_value(&settings.no_video_cleanup).unwrap_or_default()
        } else {
            NoVideoCleanup::default()
        };
        let max_retries = parse_i64_value(&settings.max_retries)
            .filter(|n| (0..=10).contains(n))
            .map(|n| n as usize)
            .unwrap_or(DEFAULT_MAX_RETRIES);
        let check_interval_secs = parse_u64_value(&settings.check_interval_secs)
            .and_then(|n| normalize_check_interval_secs(n).ok())
            .unwrap_or(DEFAULT_CHECK_INTERVAL_SECS);
        let check_gap_secs = parse_u64_value(&settings.check_gap_secs)
            .and_then(|n| normalize_check_gap_secs(n).ok())
            .unwrap_or(DEFAULT_CHECK_GAP_SECS);
        let style_history: Vec<String> = settings
            .style_history
            .as_array()
            .map(|arr| {
                let mut out: Vec<String> = Vec::new();
                for v in arr {
                    if let Some(raw) = v.as_str() {
                        if let Ok(name) = normalize_style_name(raw) {
                            if !out.contains(&name) {
                                out.push(name);
                            }
                        }
                    }
                }
                out
            })
            .unwrap_or_default();
        let mut folder_targets: Vec<Value> = settings
            .folder_targets
            .as_array()
            .map(|arr| {
                arr.iter()
                    .filter(|v| v.is_object())
                    .cloned()
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
        if folder_targets.is_empty() && default_target.is_object() {
            folder_targets.push(default_target.clone());
        }
        if default_target.is_object() && !folder_targets.iter().any(|t| t == &default_target) {
            folder_targets.insert(0, default_target.clone());
        }
        let mut resolution = String::new();
        if let Some(raw) = settings.resolution.as_str() {
            if let Ok(norm) = normalize_subscription_resolution(raw) {
                resolution = norm;
            }
        }
        let record_sort = settings
            .record_sort
            .as_str()
            .and_then(|raw| normalize_record_sort(raw).ok())
            .unwrap_or_else(|| DEFAULT_RECORD_SORT.to_string());
        let mut items = std::fs::read(&path)
            .ok()
            .and_then(|b| serde_json::from_slice::<Vec<Subscription>>(&b).ok())
            .unwrap_or_default();
        // Migrate state written before full history existed: rebuild history from recent (newest-first).
        let mut history_cleaned = false;
        for s in &mut items {
            // 旧版本把“文章中没有可下载的视频”这类跳过记录写进了 last_error，
            // 导致订阅卡片一直显示「检查失败」；这里清理掉这类历史残留。
            if !s.last_error.is_empty() {
                let e = s.last_error.to_string();
                let stale = e.contains("文章中没有可下载的视频")
                    || s.history.iter().any(|p| p.status == "skipped" && e.contains(p.title.trim()));
                if stale && s.error_count == 0 {
                    s.last_error.clear();
                    history_cleaned = true;
                }
            }
            if s.history.is_empty() && !s.recent.is_empty() {
                s.history = s.recent.iter().rev().cloned().collect();
            }
            // 清理历史中同一作品留下的重复记录（如旧的失败记录与重试成功记录同时存在）：保留最新一条。
            if s.history.len() > 1 {
                let mut seen: HashSet<String> = HashSet::new();
                let mut kept_rev: Vec<SubPost> = Vec::new();
                let mut removed: Vec<SubPost> = Vec::new();
                for p in s.history.iter().rev() {
                    if seen.insert(p.id.clone()) {
                        kept_rev.push(p.clone());
                    } else {
                        removed.push(p.clone());
                    }
                }
                if !removed.is_empty() {
                    for p in removed {
                        match p.status.to_ascii_lowercase().as_str() {
                            "completed" => s.downloaded_count = (s.downloaded_count - 1).max(0),
                            "skipped" => s.skipped_count = (s.skipped_count - 1).max(0),
                            "error" => s.error_count = (s.error_count - 1).max(0),
                            _ => {}
                        }
                    }
                    kept_rev.reverse();
                    s.history = kept_rev;
                    let live: HashSet<String> = s.history.iter().map(|p| p.id.clone()).collect();
                    s.recent.retain(|p| live.contains(&p.id));
                    history_cleaned = true;
                }
            }
        }
        let store = Self {
            path,
            settings_path,
            default_target: RwLock::new(default_target),
            record_retention: RwLock::new(record_retention),
            no_video_cleanup: RwLock::new(no_video_cleanup),
            max_retries: RwLock::new(max_retries),
            check_interval_secs: RwLock::new(check_interval_secs),
            check_gap_secs: RwLock::new(check_gap_secs),
            last_check_finished_at: RwLock::new(0),
            forced_checks: RwLock::new(HashSet::new()),
            style_history: RwLock::new(style_history),
            folder_targets: RwLock::new(folder_targets),
            resolution: RwLock::new(resolution),
            record_sort: RwLock::new(record_sort),
            items: RwLock::new(items),
        };
        if history_cleaned {
            let items_guard = store.items.read();
            store.save_locked(&items_guard);
        }
        store.prune_all();
        store.purge_expired_skipped();
        store
    }

    pub fn default_target(&self) -> Value {
        self.default_target.read().clone()
    }

    pub fn folder_targets(&self) -> Vec<Value> {
        let def = self.default_target.read().clone();
        let list = self.folder_targets.read().clone();
        let mut out: Vec<Value> = Vec::new();
        let push = |mut v: Value, is_default: bool, out: &mut Vec<Value>| {
            let uid = folder_target_uid(&v);
            if let Some(o) = v.as_object_mut() {
                o.insert("is_default".into(), json!(is_default));
                o.insert("folder_target_uid".into(), json!(uid));
            }
            out.push(v);
        };
        if def.is_object() {
            push(def.clone(), true, &mut out);
        }
        for t in list {
            if def.is_object() && Self::same_target_entry(&t, &def) {
                continue;
            }
            push(t, false, &mut out);
        }
        out
    }

    fn same_target_entry(a: &Value, b: &Value) -> bool {
        let aid_a = a.get("account_id").and_then(|v| v.as_i64().or_else(|| v.as_str().and_then(|s| s.trim().parse::<i64>().ok()))).unwrap_or(0);
        let aid_b = b.get("account_id").and_then(|v| v.as_i64().or_else(|| v.as_str().and_then(|s| s.trim().parse::<i64>().ok()))).unwrap_or(0);
        let pa = a.get("path").and_then(Value::as_str).unwrap_or("").replace('\\', "/").trim_matches('/').to_lowercase();
        let pb = b.get("path").and_then(Value::as_str).unwrap_or("").replace('\\', "/").trim_matches('/').to_lowercase();
        aid_a == aid_b && pa == pb
    }

    pub fn add_folder_target(&self, normalized: Value) -> Vec<Value> {
        {
            let mut list = self.folder_targets.write();
            if !list.iter().any(|t| Self::same_target_entry(t, &normalized)) {
                let mut v = normalized.clone();
                if let Some(o) = v.as_object_mut() {
                    let uid = folder_target_uid(&normalized);
                    o.insert("folder_target_uid".into(), json!(uid));
                }
                list.push(v);
            }
        }
        self.persist_settings();
        self.folder_targets()
    }

    pub fn remove_folder_target(&self, spec: &Value) -> Result<Vec<Value>, String> {
        let is_def = Self::same_target_entry(&self.default_target.read().clone(), spec);
        if is_def {
            return Err("这是当前默认订阅文件夹，请先把其它订阅文件夹设为默认后再删除".into());
        }
        let mut list = self.folder_targets.write();
        let before = list.len();
        list.retain(|t| !Self::same_target_entry(t, spec));
        if list.len() == before {
            return Err("订阅文件夹不存在".into());
        }
        drop(list);
        self.persist_settings();
        Ok(self.folder_targets())
    }

    /// 删除订阅文件夹后，把引用了它的订阅回退到默认订阅文件夹。
    pub fn clear_base_target(&self, spec: &Value) -> usize {
        let mut items = self.items.write();
        let mut changed = 0usize;
        for s in items.iter_mut() {
            if s.base_target.is_object() && Self::same_target_entry(&s.base_target, spec) {
                s.base_target = Value::Null;
                changed += 1;
            }
        }
        if changed > 0 {
            self.save_locked(&items);
        }
        changed
    }

    pub fn set_folder_target_default(&self, spec: Value) {
        let uid = spec.get("folder_target_uid").and_then(Value::as_str).unwrap_or("").to_string();
        {
            let mut list = self.folder_targets.write();
            let mut found: Option<Value> = None;
            if let Some(cur) = list.iter().find(|t| {
                (!uid.is_empty() && t.get("folder_target_uid").and_then(Value::as_str) == Some(uid.as_str()))
                    || Self::same_target_entry(t, &spec)
            }) {
                found = Some(cur.clone());
            }
            if let Some(mut v) = found {
                if v.get("folder_target_uid").and_then(Value::as_str).map(|s| s.is_empty()).unwrap_or(true) {
                    v["folder_target_uid"] = json!(folder_target_uid(&v));
                }
                *self.default_target.write() = v;
            } else {
                *self.default_target.write() = spec;
            }
        }
        self.persist_settings();
    }

    pub fn is_default_configured(&self) -> bool {
        self.default_target.read().is_object()
    }

    fn persist_settings(&self) {
        let file = SubscriptionSettingsFile {
            default_target: self.default_target.read().clone(),
            record_retention: self.record_retention.read().to_value(),
            no_video_cleanup: self.no_video_cleanup.read().to_value(),
            max_retries: json!(*self.max_retries.read()),
            check_interval_secs: json!(*self.check_interval_secs.read()),
            check_gap_secs: json!(*self.check_gap_secs.read()),
            style_history: json!(self.style_history.read().clone()),
            folder_targets: json!(self.folder_targets.read().clone()),
            resolution: json!(*self.resolution.read()),
            record_sort: json!(*self.record_sort.read()),
            updated_at: now_secs(),
        };
        let raw = match serde_json::to_vec(&file) {
            Ok(v) => v,
            Err(e) => {
                tracing::error!("subscription settings serialize failed: {e}");
                return;
            }
        };
        if let Err(e) = crate::util::atomic_write(&self.settings_path, &raw, None) {
            tracing::error!("subscription settings save failed: {e}");
        }
    }

    pub fn record_retention(&self) -> RecordRetention {
        self.record_retention.read().clone()
    }

    /// 全局保存分辨率偏好（"" = 自动最高）。
    pub fn resolution(&self) -> String {
        self.resolution.read().clone()
    }

    pub fn record_sort(&self) -> String {
        self.record_sort.read().clone()
    }

    pub fn set_record_sort(&self, raw: &str) -> Result<String, String> {
        let norm = normalize_record_sort(raw)?;
        *self.record_sort.write() = norm.clone();
        self.persist_settings();
        Ok(norm)
    }

    pub fn set_resolution(&self, raw: &str) -> Result<String, String> {
        let norm = normalize_subscription_resolution(raw)?;
        *self.resolution.write() = norm.clone();
        self.persist_settings();
        Ok(norm)
    }

    /// 订阅实际使用的保存分辨率：订阅自身设置优先，否则跟随全局设置。
    pub fn effective_resolution(&self, sub: &Subscription) -> String {
        let own = sub.resolution.trim();
        if !own.is_empty() {
            return normalize_subscription_resolution(own).unwrap_or_else(|_| own.to_string());
        }
        self.resolution()
    }

    pub fn set_record_retention(&self, retention: RecordRetention) -> usize {
        let retention = retention.normalized();
        *self.record_retention.write() = retention.clone();
        let deleted = {
            let mut items = self.items.write();
            let d = prune_records_items(&mut items, &retention);
            if d > 0 {
                self.save_locked(&items);
            }
            d
        };
        self.persist_settings();
        tracing::info!(
            "subscription record retention set to {} ({}), pruned {} old records",
            retention.summary(),
            retention.mode,
            deleted
        );
        deleted
    }

    pub fn prune_all(&self) -> usize {
        let retention = self.record_retention();
        if retention.is_off() {
            return 0;
        }
        let mut items = self.items.write();
        let deleted = prune_records_items(&mut items, &retention);
        if deleted > 0 {
            self.save_locked(&items);
        }
        deleted
    }

    pub fn no_video_cleanup(&self) -> NoVideoCleanup {
        self.no_video_cleanup.read().clone()
    }

    pub fn set_no_video_cleanup(&self, cfg: NoVideoCleanup) -> usize {
        let cfg = cfg.normalized();
        *self.no_video_cleanup.write() = cfg;
        self.persist_settings();
        self.purge_expired_skipped()
    }

    pub fn purge_expired_skipped(&self) -> usize {
        let cfg = self.no_video_cleanup();
        if !cfg.auto_delete {
            return 0;
        }
        let now = now_secs();
        let mut items = self.items.write();
        let removed = purge_no_video_items(&mut items, &cfg, now);
        if removed > 0 {
            self.save_locked(&items);
            tracing::info!("purged {removed} expired no-video subscription records");
        }
        removed
    }

    pub fn max_retries(&self) -> usize {
        *self.max_retries.read()
    }

    pub fn set_max_retries(&self, retries: usize) {
        let retries = retries.min(10);
        *self.max_retries.write() = retries;
        self.persist_settings();
        tracing::info!("subscription max retries set to {retries}");
    }

    pub fn check_interval_secs(&self) -> u64 {
        *self.check_interval_secs.read()
    }

    pub fn set_check_interval_secs(&self, secs: u64) -> Result<u64, String> {
        let secs = normalize_check_interval_secs(secs)?;
        *self.check_interval_secs.write() = secs;
        self.persist_settings();
        tracing::info!("subscription check interval set to {secs}s");
        Ok(secs)
    }

    pub fn check_gap_secs(&self) -> u64 {
        *self.check_gap_secs.read()
    }

    pub fn set_check_gap_secs(&self, secs: u64) -> Result<u64, String> {
        let secs = normalize_check_gap_secs(secs)?;
        *self.check_gap_secs.write() = secs;
        self.persist_settings();
        tracing::info!("subscription check gap set to {secs}s");
        Ok(secs)
    }

    pub fn mark_check_finished(&self, finished_at: i64) {
        *self.last_check_finished_at.write() = finished_at;
    }

    pub fn last_check_finished_at(&self) -> i64 {
        *self.last_check_finished_at.read()
    }

    pub fn take_forced_check(&self, id: &str) -> bool {
        self.forced_checks.write().remove(id)
    }

    pub fn clear_forced_check(&self, id: &str) {
        self.forced_checks.write().remove(id);
    }

    pub fn style_history(&self) -> Vec<String> {
        self.style_history.read().clone()
    }

    pub fn add_style(&self, raw: &str) -> Result<(Vec<String>, bool), String> {
        let name = normalize_style_name(raw)?;
        let (items, added) = {
            let mut history = self.style_history.write();
            let added = !history.iter().any(|x| x == &name);
            if added {
                history.push(name);
                if history.len() > 200 {
                    history.remove(0);
                }
            }
            (history.clone(), added)
        };
        if added {
            self.persist_settings();
            tracing::info!("subscription style history added: {}", items.last().cloned().unwrap_or_default());
        }
        Ok((items, added))
    }

    pub fn rename_style(&self, raw_old: &str, raw_new: &str) -> Result<Vec<String>, String> {
        let old = raw_old.trim();
        let new_name = normalize_style_name(raw_new)?;
        let items = {
            let mut history = self.style_history.write();
            let Some(idx) = history.iter().position(|x| x == old) else {
                return Err("一级文件夹不存在".into());
            };
            if old == new_name {
                return Ok(history.clone());
            }
            if history.iter().any(|x| x == &new_name) {
                return Err("该一级文件夹名已存在".into());
            }
            history[idx] = new_name.clone();
            history.clone()
        };
        {
            let mut items = self.items.write();
            let mut changed = false;
            for s in items.iter_mut() {
                if s.style_name == old {
                    s.style_name = new_name.clone();
                    s.updated_at = now_secs();
                    changed = true;
                }
            }
            if changed {
                self.save_locked(&items);
            }
        }
        self.persist_settings();
        tracing::info!("subscription style renamed: {} -> {}", old, new_name);
        Ok(items)
    }

    pub fn remove_style(&self, raw_name: &str) -> Result<Vec<String>, String> {
        let name = raw_name.trim();
        let items = {
            let mut history = self.style_history.write();
            let before = history.len();
            history.retain(|x| x != name);
            if history.len() == before {
                return Err("一级文件夹不存在".into());
            }
            history.clone()
        };
        self.persist_settings();
        tracing::info!("subscription style history removed: {}", name);
        Ok(items)
    }

    pub async fn set_default_target(
        &self,
        st: &AppState,
        raw: &Value,
    ) -> Result<Value, String> {
        if raw.is_null() {
            *self.default_target.write() = Value::Null;
            self.persist_settings();
            return Ok(Value::Null);
        }
        let normalized = normalize_target_spec(
            st,
            raw,
            "默认订阅下载文件夹",
            bool_value(raw.get("create_folder")),
        )
        .await?;
        {
            let mut list = self.folder_targets.write();
            if !list.iter().any(|t| Self::same_target_entry(t, &normalized)) {
                list.push(normalized.clone());
            }
        }
        *self.default_target.write() = normalized.clone();
        self.persist_settings();
        Ok(normalized)
    }

    fn save_locked(&self, items: &[Subscription]) {
        let raw = match serde_json::to_vec(items) {
            Ok(v) => v,
            Err(e) => {
                tracing::error!("subscriptions serialize failed: {e}");
                return;
            }
        };
        if let Err(e) = crate::util::atomic_write(&self.path, &raw, None) {
            tracing::error!("subscriptions save failed: {e}");
        }
    }

    pub fn list(&self) -> Vec<Subscription> {
        self.items.read().clone()
    }

    /// 导出订阅列表与订阅设置，供配置备份使用。
    pub fn export_backup(&self) -> Value {
        let settings = SubscriptionSettingsFile {
            default_target: self.default_target.read().clone(),
            record_retention: self.record_retention.read().to_value(),
            no_video_cleanup: self.no_video_cleanup.read().to_value(),
            max_retries: json!(*self.max_retries.read()),
            check_interval_secs: json!(*self.check_interval_secs.read()),
            check_gap_secs: json!(*self.check_gap_secs.read()),
            style_history: json!(self.style_history.read().clone()),
            folder_targets: json!(self.folder_targets.read().clone()),
            resolution: json!(*self.resolution.read()),
            record_sort: json!(*self.record_sort.read()),
            updated_at: now_secs(),
        };
        json!({"items": self.list(), "settings": settings})
    }

    /// 从备份恢复订阅列表与订阅设置。
    pub fn import_backup(&self, data: &Value) -> usize {
        let items: Vec<Subscription> = data
            .get("items")
            .cloned()
            .and_then(|v| serde_json::from_value::<Vec<Subscription>>(v).ok())
            .unwrap_or_default();
        let count = items.len();
        if let Some(raw_settings) = data.get("settings") {
            if let Ok(file) =
                serde_json::from_value::<SubscriptionSettingsFile>(raw_settings.clone())
            {
                if file.default_target.is_object() {
                    *self.default_target.write() = file.default_target;
                }
                if file.record_retention.is_object() {
                    if let Ok(v) = RecordRetention::from_value(&file.record_retention) {
                        *self.record_retention.write() = v.normalized();
                    }
                }
                if file.no_video_cleanup.is_object() {
                    if let Ok(v) = NoVideoCleanup::from_value(&file.no_video_cleanup) {
                        *self.no_video_cleanup.write() = v.normalized();
                    }
                }
                if let Some(n) = parse_i64_value(&file.max_retries)
                    .filter(|n| (0..=10).contains(n))
                {
                    *self.max_retries.write() = n as usize;
                }
                if let Some(n) = parse_u64_value(&file.check_interval_secs)
                    .and_then(|n| normalize_check_interval_secs(n).ok())
                {
                    *self.check_interval_secs.write() = n;
                }
                if let Some(n) = parse_u64_value(&file.check_gap_secs)
                    .and_then(|n| normalize_check_gap_secs(n).ok())
                {
                    *self.check_gap_secs.write() = n;
                }
                if let Some(arr) = file.style_history.as_array() {
                    let mut out: Vec<String> = Vec::new();
                    for value in arr {
                        if let Some(raw) = value.as_str() {
                            if let Ok(name) = normalize_style_name(raw) {
                                if !out.contains(&name) {
                                    out.push(name);
                                }
                            }
                        }
                    }
                    *self.style_history.write() = out;
                }
                if let Some(arr) = file.folder_targets.as_array() {
                    let targets: Vec<Value> = arr.iter().filter(|v| v.is_object()).cloned().collect();
                    if !targets.is_empty() {
                        *self.folder_targets.write() = targets;
                    }
                }
                if let Some(raw) = file.record_sort.as_str() {
                    if let Ok(norm) = normalize_record_sort(raw) {
                        *self.record_sort.write() = norm;
                    }
                }
            }
        }
        {
            let mut guard = self.items.write();
            *guard = items;
            self.save_locked(&guard);
        }
        self.persist_settings();
        count
    }

    pub fn get(&self, id: &str) -> Option<Subscription> {
        self.items.read().iter().find(|s| s.id == id).cloned()
    }

    fn find_by_author(&self, author_url: &str) -> Option<Subscription> {
        self.items
            .read()
            .iter()
            .find(|s| !s.is_search() && s.author_url == author_url)
            .cloned()
    }

    fn find_by_search(&self, crawler_id: &str, keyword: &str) -> Option<Subscription> {
        let kw = keyword.trim().to_lowercase();
        let cid = crawler_id.trim();
        self.items
            .read()
            .iter()
            .find(|s| {
                s.is_search()
                    && s.keyword.trim().to_lowercase() == kw
                    && (cid.is_empty() || s.crawler_id.trim() == cid)
            })
            .cloned()
    }

    fn mutate<F: FnOnce(&mut Subscription)>(&self, id: &str, f: F) -> Option<Subscription> {
        let mut items = self.items.write();
        let idx = items.iter().position(|s| s.id == id)?;
        f(&mut items[idx]);
        items[idx].updated_at = now_secs();
        let out = items[idx].clone();
        self.save_locked(&items);
        Some(out)
    }

    pub fn remove(&self, id: &str) -> Option<Subscription> {
        let mut items = self.items.write();
        let idx = items.iter().position(|s| s.id == id)?;
        let removed = items.remove(idx);
        self.save_locked(&items);
        self.clear_forced_check(id);
        Some(removed)
    }

    /// 批量删除订阅；返回实际被删除的订阅（用于取消其当前下载任务）。
    pub fn remove_many(&self, ids: &[String]) -> Vec<Subscription> {
        let wanted: HashSet<&str> = ids
            .iter()
            .map(|s| s.trim())
            .filter(|s| !s.is_empty())
            .collect();
        if wanted.is_empty() {
            return Vec::new();
        }
        let mut items = self.items.write();
        let mut removed: Vec<Subscription> = Vec::new();
        items.retain(|s| {
            if wanted.contains(s.id.as_str()) {
                removed.push(s.clone());
                false
            } else {
                true
            }
        });
        if !removed.is_empty() {
            self.save_locked(&items);
        }
        drop(items);
        for s in &removed {
            self.clear_forced_check(&s.id);
        }
        removed
    }

    pub(crate) fn serial_author_key(s: &Subscription) -> String {
        let name = s.author_name.trim().to_lowercase();
        if !name.is_empty() {
            return format!("author:{name}");
        }
        s.author_url.trim().trim_end_matches('/').to_lowercase()
    }

    /// 检查是否有另一个已启用订阅正在下载同一位作者，避免同一作者被多个订阅并发下载。
    fn any_other_active_same_author(&self, id: &str, key: &str) -> bool {
        if key.is_empty() {
            return false;
        }
        self.items.read().iter().any(|s| {
            s.id != id
                && s.enabled
                && (s.current.is_some() || !s.current_task_id.is_empty())
                && Self::serial_author_key(s) == key
        })
    }

    /// 原子领取订阅队列中的第一篇待处理文章并标记为 resolving。
    /// 只有当前没有正在解析/下载的任务时才允许领取，保证同一订阅严格一篇一篇串行执行。
    fn claim_next_post(&self, id: &str) -> Option<(Subscription, SubPost)> {
        let mut items = self.items.write();
        let s = items.iter_mut().find(|s| s.id == id)?;
        if !s.enabled
            || !s.current_task_id.is_empty()
            || s.current.is_some()
            || s.pending.is_empty()
        {
            return None;
        }
        let mut post = s.pending[0].clone();
        post.status = "resolving".into();
        post.task_id.clear();
        post.error.clear();
        post.finished_at = 0;
        if let Some(front) = s.pending.first_mut() {
            front.status = "resolving".into();
            front.task_id.clear();
            front.error.clear();
            front.finished_at = 0;
        }
        s.current = Some(post.clone());
        s.last_error.clear();
        s.updated_at = now_secs();
        let out = s.clone();
        self.save_locked(&items);
        Some((out, post))
    }

    pub fn start(&self, id: &str) -> Option<Subscription> {
        self.mutate(id, |s| {
            s.enabled = true;
            s.last_checked_at = 0;
            s.last_error.clear();
        })
    }

    pub fn stop(&self, id: &str) -> Option<Subscription> {
        self.clear_forced_check(id);
        self.mutate(id, |s| {
            s.enabled = false;
            s.last_error.clear();
            let current = s.current.take();
            s.current_task_id.clear();
            for p in &mut s.pending {
                if matches!(p.status.as_str(), "downloading" | "resolving" | "queued" | "running") {
                    p.status = "pending".into();
                    p.task_id.clear();
                    p.error.clear();
                    p.finished_at = 0;
                }
            }
            if let Some(mut cur) = current {
                if !s.pending.iter().any(|p| p.id == cur.id) {
                    cur.status = "pending".into();
                    cur.task_id.clear();
                    cur.error.clear();
                    cur.finished_at = 0;
                    s.pending.insert(0, cur);
                }
            }
        })
    }

    pub fn trigger_check(&self, id: &str) -> Option<Subscription> {
        let out = self.mutate(id, |s| {
            s.last_checked_at = 0;
        });
        if out.is_some() {
            self.forced_checks.write().insert(id.to_string());
        }
        out
    }

    /// 容器异常重启：当前作品仍在解析/尚未提交下载任务时，重新放回队列头等待自动开始。
    pub fn recover_after_restart(&self) {
        let mut items = self.items.write();
        let mut changed = false;
        for s in items.iter_mut() {
            if !s.enabled {
                continue;
            }
            if s.current.is_some() && s.current_task_id.is_empty() {
                if let Some(mut cur) = s.current.take() {
                    cur.status = "pending".into();
                    cur.task_id.clear();
                    cur.error.clear();
                    cur.finished_at = 0;
                    s.pending.retain(|p| p.id != cur.id);
                    s.pending.insert(0, cur);
                    s.last_error.clear();
                    changed = true;
                }
            }
        }
        if changed {
            self.save_locked(&items);
        }
    }

    /// 重试订阅记录里的失败/跳过作品：移除旧记录并重新放回待下载队列头。
    pub fn retry_record(&self, id: &str, post_id: &str) -> Result<Subscription, String> {
        let mut items = self.items.write();
        let idx = items
            .iter()
            .position(|s| s.id == id)
            .ok_or_else(|| "订阅不存在".to_string())?;
        let now = now_secs();
        let out = {
            let s = &mut items[idx];
            if !s.enabled {
                return Err("订阅未启用，请先启用订阅后再重试".into());
            }
            if let Some(cur) = &s.current {
                if cur.id == post_id {
                    return Err("该作品正在处理中，无需重试".into());
                }
            }
            if s.pending.iter().any(|p| p.id == post_id) {
                return Err("该作品已在排队中".into());
            }
            let old = s
                .history
                .iter()
                .find(|p| p.id == post_id)
                .cloned()
                .or_else(|| s.recent.iter().find(|p| p.id == post_id).cloned())
                .ok_or_else(|| "下载记录不存在".to_string())?;
            let status = old.status.to_ascii_lowercase();
            if status == "completed" {
                return Err("已完成的记录无需重试".into());
            }
            if matches!(status.as_str(), "pending" | "resolving" | "downloading") {
                return Err("该作品正在处理中".into());
            }
            s.history.retain(|p| p.id != post_id);
            s.recent.retain(|p| p.id != post_id);
            if status == "skipped" {
                s.skipped_count = (s.skipped_count - 1).max(0);
            } else {
                s.error_count = (s.error_count - 1).max(0);
            }
            let mut post = old;
            post.status = "pending".into();
            post.task_id.clear();
            post.error.clear();
            post.finished_at = 0;
            post.task_snapshot = Value::Null;
            s.pending.insert(0, post);
            s.last_error.clear();
            s.updated_at = now;
            s.clone()
        };
        self.save_locked(&items);
        drop(items);
        Ok(out)
    }

    /// 批量删除订阅记录：历史记录同步修正计数，队列/当前记录移出并返回需要取消的下载任务。
    pub fn delete_records(
        &self,
        id: &str,
        post_ids: &[String],
    ) -> Result<(Subscription, Vec<String>, usize), String> {
        let wanted: HashSet<&str> = post_ids
            .iter()
            .map(|s| s.trim())
            .filter(|s| !s.is_empty())
            .collect();
        if wanted.is_empty() {
            return Err("请选择要删除的订阅记录".into());
        }
        let mut items = self.items.write();
        let idx = items
            .iter()
            .position(|s| s.id == id)
            .ok_or_else(|| "订阅不存在".to_string())?;
        let now = now_secs();
        let out = {
            let s = &mut items[idx];
            let mut found: HashSet<String> = HashSet::new();
            let mut cancel_tasks: Vec<String> = Vec::new();
            let push_cancel = |tid: &str, out: &mut Vec<String>| {
                let t = tid.trim();
                if !t.is_empty() && !out.iter().any(|x| x == t) {
                    out.push(t.to_string());
                }
            };
            let mut downloaded_count = s.downloaded_count;
            let mut skipped_count = s.skipped_count;
            let mut error_count = s.error_count;
            let mut history = std::mem::take(&mut s.history);
            history.retain(|p| {
                if !wanted.contains(p.id.as_str()) {
                    return true;
                }
                found.insert(p.id.clone());
                match p.status.to_ascii_lowercase().as_str() {
                    "completed" => downloaded_count = (downloaded_count - 1).max(0),
                    "skipped" => skipped_count = (skipped_count - 1).max(0),
                    "error" | "cancelled" | "canceled" => error_count = (error_count - 1).max(0),
                    _ => {}
                }
                false
            });
            s.history = history;
            s.downloaded_count = downloaded_count;
            s.skipped_count = skipped_count;
            s.error_count = error_count;
            s.recent.retain(|p| !wanted.contains(p.id.as_str()));
            let mut pending = std::mem::take(&mut s.pending);
            pending.retain(|p| {
                if !wanted.contains(p.id.as_str()) {
                    return true;
                }
                found.insert(p.id.clone());
                push_cancel(&p.task_id, &mut cancel_tasks);
                false
            });
            s.pending = pending;
            let current_id = s
                .current
                .as_ref()
                .filter(|p| wanted.contains(p.id.as_str()))
                .map(|p| p.id.clone());
            if let Some(cur_id) = current_id {
                found.insert(cur_id);
                let tid = s.current_task_id.clone();
                push_cancel(&tid, &mut cancel_tasks);
                s.current_task_id.clear();
                s.current = None;
            }
            s.updated_at = now;
            (s.clone(), cancel_tasks, found.len())
        };
        self.save_locked(&items);
        tracing::info!(
            "deleted {} subscription record(s) from {}",
            out.2,
            id
        );
        Ok(out)
    }

    pub async fn preview_author(
        &self,
        st: &AppState,
        raw_url: &str,
        crawler_id: &str,
    ) -> Result<Value, String> {
        let (crawler, resolved) = st.crawlers.resolve_for_request(raw_url, crawler_id)?;
        let (author_name, posts) = st.crawlers.fetch_all_posts(&crawler, &resolved).await?;
        let latest_title = posts.first().map(|p| p.title.as_str()).unwrap_or("");
        let groups = crawler.folder_match_groups(&author_name, latest_title);
        let keywords = flatten_match_keywords(&groups);
        let existing = self.find_by_author(&resolved.author_url);
        Ok(json!({
            "source": "author",
            "keyword": "",
            "crawler": crawler_public_info(&crawler),
            "author_id": resolved.author_id,
            "author_url": resolved.author_url,
            "author_name": author_name,
            "posts_count": posts.len(),
            "latest": posts.iter().take(5).map(|p| json!({"id": p.id, "url": p.url, "title": p.title})).collect::<Vec<_>>(),
            "first": posts.last().map(|p| json!({"id": p.id, "url": p.url, "title": p.title})),
            "match_groups": groups,
            "match_keywords": keywords,
            "existing": existing.map(|s| s.to_public_json()),
        }))
    }

    /// 关键词订阅预览：按关键词搜索并返回预览（结构同 preview_author，source=search）。
    pub async fn preview_search(
        &self,
        st: &AppState,
        keyword: &str,
        crawler_id: &str,
        origin_hint: &str,
    ) -> Result<Value, String> {
        let hint = if origin_hint.trim().is_empty() {
            None
        } else {
            Some(origin_hint.trim())
        };
        let (crawler, resolved) = st.crawlers.resolve_keyword(crawler_id, keyword, hint)?;
        let (author_name, posts) = st.crawlers.fetch_all_posts(&crawler, &resolved).await?;
        let latest_title = posts.first().map(|p| p.title.as_str()).unwrap_or("");
        let groups = crawler.folder_match_groups(&author_name, latest_title);
        let keywords = flatten_match_keywords(&groups);
        let existing = self.find_by_search(&crawler.manifest.id, &author_name);
        Ok(json!({
            "source": "search",
            "keyword": resolved.keyword,
            "crawler": crawler_public_info(&crawler),
            "author_id": resolved.author_id,
            "author_url": resolved.author_url,
            "search_url": resolved.author_url,
            "author_name": author_name,
            "posts_count": posts.len(),
            "latest": posts.iter().take(5).map(|p| json!({"id": p.id, "url": p.url, "title": p.title})).collect::<Vec<_>>(),
            "first": posts.last().map(|p| json!({"id": p.id, "url": p.url, "title": p.title})),
            "match_groups": groups,
            "match_keywords": keywords,
            "existing": existing.map(|s| s.to_public_json()),
        }))
    }

    pub async fn create(&self, st: &AppState, v: &Value) -> Result<Subscription, String> {
        let raw_url = v.get("url").and_then(Value::as_str).unwrap_or("").trim();
        let keyword_raw = v
            .get("keyword")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim();
        let source_raw = v
            .get("source")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_ascii_lowercase();
        let is_search = source_raw == "search"
            || source_raw == "keyword"
            || (raw_url.is_empty() && !keyword_raw.is_empty());
        if is_search {
            if keyword_raw.is_empty() {
                return Err("请填写搜索关键词".into());
            }
        } else if raw_url.is_empty() {
            return Err("请填写作者主页链接，或切换到「关键词订阅」填写搜索关键词".into());
        }
        if !self.is_default_configured() {
            return Err("请先设置默认订阅下载文件夹，设置后才能添加或使用订阅下载".into());
        }
        let crawler_id_req = v
            .get("crawler_id")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim();
        let (crawler, resolved) = if is_search {
            st.crawlers
                .resolve_keyword(crawler_id_req, keyword_raw, None)?
        } else {
            st.crawlers.resolve_for_request(raw_url, crawler_id_req)?
        };
        if !crawler.manifest.enabled {
            return Err(format!(
                "爬虫「{}」已停用，请先在「增强功能 → 爬虫」中启用",
                crawler.manifest.name
            ));
        }
        let author_id = resolved.author_id.clone();
        let author_url = resolved.author_url.clone();
        let keyword_owned = if is_search {
            resolved.keyword.clone()
        } else {
            String::new()
        };
        if is_search {
            if self
                .find_by_search(&crawler.manifest.id, &keyword_owned)
                .is_some()
            {
                return Err("该关键词已存在订阅，请先删除现有订阅后再重新添加".into());
            }
        } else if self.find_by_author(&author_url).is_some() {
            return Err("该作者已存在订阅，请先删除现有订阅后再重新添加".into());
        }
        let resolution_req = match v.get("resolution").and_then(Value::as_str) {
            Some(raw) if !raw.trim().is_empty() => normalize_subscription_resolution(raw)?,
            _ => String::new(),
        };
        let mode_raw = v
            .get("mode")
            .and_then(Value::as_str)
            .unwrap_or("resume")
            .trim()
            .to_ascii_lowercase();
        let mode = match mode_raw.as_str() {
            "full" | "all" | "new" | "完整" | "全新" => "full",
            "resume" | "continue" | "now" | "续接" => "resume",
            _ => return Err("订阅模式无效（full=完整订阅，resume=续接订阅）".into()),
        };
        if !crawler.allows_mode(mode) {
            return Err(format!(
                "当前爬虫「{}」不支持「{}」订阅模式；可选模式：{}",
                crawler.manifest.name,
                mode,
                crawler.modes_text()
            ));
        }
        let resume_fill_missing = bool_value(v.get("resume_fill_missing"));
        let resume_check_downloaded = bool_value(v.get("resume_check_downloaded")) && !resume_fill_missing;
        let resume_check_any = resume_check_downloaded || resume_fill_missing;
        let resume_skip_history = if resume_check_any {
            false
        } else if v.get("resume_skip_history").is_some() {
            bool_value(v.get("resume_skip_history"))
        } else {
            true
        };
        let folder_mode = match v
            .get("folder_mode")
            .and_then(Value::as_str)
            .unwrap_or("auto")
            .trim()
            .to_ascii_lowercase()
            .as_str()
        {
            "manual" => "manual",
            _ => "auto",
        };
        let auto_create_folder = bool_value(v.get("auto_create_folder"));
        let mut folder_name = v
            .get("folder_name")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_string();

        let preferred_target = if folder_mode == "auto" {
            let raw_pref = v.get("preferred_target").cloned().unwrap_or(Value::Null);
            if raw_pref.is_object() {
                normalize_target_spec(st, &raw_pref, "固定保存文件夹", false).await?
            } else {
                Value::Null
            }
        } else {
            Value::Null
        };
        let style_name = match v
            .get("style_name")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            Some(raw) => normalize_style_name(raw)?,
            None => String::new(),
        };
        let create_author_folder = bool_value(v.get("create_author_folder"));
        let base_target = match v.get("base_target") {
            Some(raw) if raw.is_object() => {
                normalize_target_spec(st, raw, "订阅文件夹", false).await?
            }
            _ => Value::Null,
        };

        let (author_name, raw_posts) = st.crawlers.fetch_all_posts_paced(&crawler, &resolved).await?;
        let posts: Vec<SubPost> = raw_posts.into_iter().map(sub_post_from_crawler).collect();
        if folder_name.is_empty() {
            folder_name = author_name.clone();
        }

        let target = if folder_mode == "manual" {
            let t = v.get("target").cloned().unwrap_or(Value::Null);
            if !t.is_object() {
                return Err("手动指定文件夹时请选择保存目录".into());
            }
            let acc_id = t
                .get("account_id")
                .and_then(|x| {
                    x.as_i64()
                        .or_else(|| x.as_str().and_then(|s| s.trim().parse::<i64>().ok()))
                })
                .unwrap_or(0);
            if acc_id == 0 || acc_id == -1 {
                return Err("手动保存账号无效（请选择本地硬盘或网盘引擎账号）".into());
            }
            let acc_name = t
                .get("account_name")
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim()
                .to_string();
            let path = t
                .get("path")
                .and_then(Value::as_str)
                .unwrap_or("")
                .replace('\\', "/")
                .trim_matches('/')
                .to_string();
            let create_flag = bool_value(t.get("create_folder"))
                || bool_value(v.get("create_manual_folder"));
            if create_flag {
                crate::server::ensure_folder_path_target(st, acc_id, &acc_name, &path).await?;
            } else {
                crate::server::resolve_download_target(
                    st,
                    &json!({
                        "account_id": acc_id,
                        "account_name": acc_name,
                        "path": path,
                    }),
                )
                .await?;
            }
            json!({
                "account_id": acc_id,
                "account_name": acc_name,
                "path": path,
            })
        } else {
            Value::Null
        };

        let now = now_secs();
        let seen_ids: Vec<String> = posts.iter().map(|p| p.id.clone()).collect();
        let downloads: Vec<Value> =
            if mode == "resume" && resume_check_any && !resume_skip_history {
                st.downloader.list()
            } else {
                Vec::new()
            };
        let marks = if mode == "resume" && resume_check_any && !resume_skip_history {
            collect_downloaded_marks_with_files(
                st,
                folder_mode,
                &target,
                &preferred_target,
                &base_target,
                &style_name,
                &author_name,
                &folder_name,
                &downloads,
            )
        } else {
            Vec::new()
        };
        let pending = build_initial_pending_with_marks(
            &posts,
            mode,
            resume_skip_history,
            resume_check_any,
            &author_name,
            &marks,
        );
        let sub = Subscription {
            id: uuid::Uuid::new_v4().simple().to_string()[..12].to_string(),
            author_url: author_url.clone(),
            author_id,
            source: if is_search { "search".into() } else { "author".into() },
            keyword: keyword_owned.clone(),
            resolution: resolution_req,
            crawler_id: crawler.manifest.id.clone(),
            author_name: author_name.clone(),
            title: author_name,
            mode: mode.to_string(),
            resume_skip_history,
            resume_check_downloaded,
            resume_fill_missing,
            enabled: false,
            folder_mode: folder_mode.to_string(),
            auto_create_folder,
            folder_name,
            target,
            preferred_target,
            base_target,
            style_name,
            create_author_folder,
            created_at: now,
            updated_at: now,
            last_checked_at: now,
            last_error: String::new(),
            last_task_id: String::new(),
            current_task_id: String::new(),
            current: None,
            pending,
            seen_ids,
            downloaded_count: 0,
            skipped_count: 0,
            error_count: 0,
            last_downloaded_at: 0,
            recent: Vec::new(),
            history: Vec::new(),
        };
        {
            let mut items = self.items.write();
            if is_search {
                if items.iter().any(|s| {
                    s.is_search()
                        && s.crawler_id == crawler.manifest.id
                        && s.keyword.trim().to_lowercase() == keyword_owned.trim().to_lowercase()
                }) {
                    return Err("该关键词已存在订阅".into());
                }
            } else if items.iter().any(|s| !s.is_search() && s.author_url == author_url) {
                return Err("该作者已存在订阅".into());
            }
            items.push(sub.clone());
            self.save_locked(&items);
        }
        if !sub.style_name.is_empty() {
            let _ = self.add_style(&sub.style_name);
        }
        Ok(sub)
    }

    pub async fn update_config(
        &self,
        st: &AppState,
        id: &str,
        v: &Value,
    ) -> Result<Subscription, String> {
        let Some(existing) = self.get(id) else {
            return Err("订阅不存在".into());
        };
        if !self.is_default_configured() {
            return Err("请先设置默认订阅下载文件夹，设置后才能修改或使用订阅下载".into());
        }
        let (crawler, existing_resolved) = resolve_sub_target(
            st,
            &existing.crawler_id,
            &existing.source,
            &existing.keyword,
            &existing.author_url,
        )?;
        let mode = match v.get("mode").and_then(Value::as_str) {
            Some(raw) => match raw.trim().to_ascii_lowercase().as_str() {
                "full" | "all" | "new" | "完整" | "全新" => "full".to_string(),
                "resume" | "continue" | "now" | "续接" => "resume".to_string(),
                _ => return Err("订阅模式无效（full=完整订阅，resume=续接订阅）".into()),
            },
            None => existing.mode.clone(),
        };
        if !crawler.allows_mode(&mode) {
            return Err(format!(
                "当前爬虫「{}」不支持「{}」订阅模式；可选模式：{}",
                crawler.manifest.name,
                mode,
                crawler.modes_text()
            ));
        }
        let resume_fill_missing = if v.get("resume_fill_missing").is_some() {
            bool_value(v.get("resume_fill_missing"))
        } else {
            existing.resume_fill_missing
        };
        let mut resume_check_downloaded = if v.get("resume_check_downloaded").is_some() {
            bool_value(v.get("resume_check_downloaded"))
        } else {
            existing.resume_check_downloaded
        };
        if resume_fill_missing {
            resume_check_downloaded = false;
        }
        let resume_check_any = resume_check_downloaded || resume_fill_missing;
        let mut resume_skip_history = if v.get("resume_skip_history").is_some() {
            bool_value(v.get("resume_skip_history"))
        } else {
            existing.resume_skip_history
        };
        if resume_check_any {
            resume_skip_history = false;
        }
        let folder_mode = match v
            .get("folder_mode")
            .and_then(Value::as_str)
            .unwrap_or(&existing.folder_mode)
            .trim()
            .to_ascii_lowercase()
            .as_str()
        {
            "manual" => "manual",
            _ => "auto",
        };
        let auto_create_folder = if v.get("auto_create_folder").is_some() {
            bool_value(v.get("auto_create_folder"))
        } else {
            existing.auto_create_folder
        };
        let folder_name = v
            .get("folder_name")
            .and_then(Value::as_str)
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| existing.folder_name.clone());
        let style_name = match v.get("style_name") {
            Some(raw) => {
                let raw = raw.as_str().unwrap_or("").trim();
                if raw.is_empty() {
                    String::new()
                } else {
                    normalize_style_name(raw)?
                }
            }
            None => existing.style_name.clone(),
        };
        let create_author_folder = if v.get("create_author_folder").is_some() {
            bool_value(v.get("create_author_folder"))
        } else {
            existing.create_author_folder
        };
        let base_target = if v.get("base_target").is_some() {
            let raw_bt = v.get("base_target").cloned().unwrap_or(Value::Null);
            if raw_bt.is_object() {
                normalize_target_spec(st, &raw_bt, "订阅文件夹", false).await?
            } else {
                Value::Null
            }
        } else {
            existing.base_target.clone()
        };
        let target = if folder_mode == "manual" {
            let t = v.get("target").cloned().unwrap_or_else(|| existing.target.clone());
            if !t.is_object() {
                return Err("手动指定文件夹时请选择保存目录".into());
            }
            let acc_id = t
                .get("account_id")
                .and_then(|x| {
                    x.as_i64()
                        .or_else(|| x.as_str().and_then(|s| s.trim().parse::<i64>().ok()))
                })
                .unwrap_or(0);
            if acc_id == 0 || acc_id == -1 {
                return Err("手动保存账号无效（请选择本地硬盘或网盘引擎账号）".into());
            }
            let acc_name = t
                .get("account_name")
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim()
                .to_string();
            let path = t
                .get("path")
                .and_then(Value::as_str)
                .unwrap_or("")
                .replace('\\', "/")
                .trim_matches('/')
                .to_string();
            let create_flag = bool_value(t.get("create_folder"))
                || bool_value(v.get("create_manual_folder"));
            if create_flag {
                crate::server::ensure_folder_path_target(st, acc_id, &acc_name, &path).await?;
            } else {
                crate::server::resolve_download_target(
                    st,
                    &json!({
                        "account_id": acc_id,
                        "account_name": acc_name,
                        "path": path,
                    }),
                )
                .await?;
            }
            json!({
                "account_id": acc_id,
                "account_name": acc_name,
                "path": path,
            })
        } else {
            Value::Null
        };
        let preferred_target = if folder_mode == "manual" {
            Value::Null
        } else if v.get("preferred_target").is_some() {
            let raw_pref = v.get("preferred_target").cloned().unwrap_or(Value::Null);
            if raw_pref.is_object() {
                normalize_target_spec(st, &raw_pref, "固定保存文件夹", false).await?
            } else {
                Value::Null
            }
        } else {
            existing.preferred_target.clone()
        };
        let mut backfill: Vec<SubPost> = Vec::new();
        let mut extra_seen_ids: Vec<String> = Vec::new();
        let mut downloaded_marks: Vec<DownloadedMark> = Vec::new();
        let check_downloaded = mode == "resume" && resume_check_any;
        let should_backfill = if mode == "full" {
            existing.mode != "full"
        } else if mode == "resume" && !resume_skip_history {
            existing.mode != "resume"
                || existing.resume_skip_history
                || existing.resume_check_downloaded != resume_check_downloaded
                || existing.resume_fill_missing != resume_fill_missing
                || resume_check_any
        } else {
            false
        };
        if check_downloaded {
            let downloads = st.downloader.list();
            downloaded_marks = collect_downloaded_marks_with_files(
                st,
                folder_mode,
                &target,
                &preferred_target,
                &base_target,
                &style_name,
                &existing.author_name,
                &folder_name,
                &downloads,
            );
        }
        let resolution_update = match v.get("resolution").and_then(Value::as_str) {
            Some(raw) => Some(normalize_subscription_resolution(raw)?),
            None => None,
        };
        if should_backfill {
            // 完整订阅 / 续接补全历史（含检查已下载进度）：把缺失作品按旧→新补到队列前部。
            let (_, raw_posts) = st
                .crawlers
                .fetch_all_posts_paced(&crawler, &existing_resolved)
                .await?;
            let posts: Vec<SubPost> = raw_posts.into_iter().map(sub_post_from_crawler).collect();
            let mut known: HashSet<String> = existing.history.iter().map(|p| p.id.clone()).collect();
            if let Some(cur) = &existing.current {
                known.insert(cur.id.clone());
            }
            for p in &existing.pending {
                known.insert(p.id.clone());
            }
            backfill = backfill_missing_posts_with_marks(
                &posts,
                &known,
                &existing.author_name,
                check_downloaded,
                &downloaded_marks,
            );
            if check_downloaded {
                let author_key = normalize_progress_key(&existing.author_name);
                for p in &posts {
                    if post_matches_downloaded(p, &author_key, &downloaded_marks) {
                        extra_seen_ids.push(p.id.clone());
                    }
                }
            }
        }
        let crawler_id_value = crawler.manifest.id.clone();
        let updated = self.mutate(id, |s| {
            s.crawler_id = crawler_id_value;
            s.mode = mode.clone();
            s.resume_skip_history = if s.mode == "resume" { resume_skip_history } else { true };
            s.resume_check_downloaded = if s.mode == "resume" { resume_check_downloaded } else { false };
            s.resume_fill_missing = if s.mode == "resume" { resume_fill_missing } else { false };
            if check_downloaded {
                prune_downloaded_pending(
                    &mut s.pending,
                    &s.history,
                    &s.author_name,
                    &downloaded_marks,
                );
            }
            for id in &extra_seen_ids {
                if !s.seen_ids.iter().any(|x| x == id) {
                    s.seen_ids.push(id.clone());
                }
            }
            if !backfill.is_empty() {
                for p in &backfill {
                    if !s.seen_ids.iter().any(|x| x == &p.id) {
                        s.seen_ids.push(p.id.clone());
                    }
                }
                backfill.extend(std::mem::take(&mut s.pending));
                s.pending = backfill;
            }
            s.folder_mode = folder_mode.to_string();
            s.auto_create_folder = auto_create_folder;
            s.folder_name = folder_name;
            s.target = target;
            s.preferred_target = preferred_target;
            s.base_target = base_target;
            s.style_name = style_name;
            s.create_author_folder = create_author_folder;
            if let Some(res) = resolution_update {
                s.resolution = res;
            }
            s.last_error.clear();
        });
        if let Some(ref sub) = updated {
            if !sub.style_name.is_empty() {
                let _ = self.add_style(&sub.style_name);
            }
        }
        updated.ok_or_else(|| "订阅不存在".to_string())
    }
}

pub(crate) async fn normalize_target_spec(
    st: &AppState,
    t: &Value,
    label: &str,
    allow_create: bool,
) -> Result<Value, String> {
    if !t.is_object() {
        return Err(format!("{label}格式无效，请选择文件夹"));
    }
    let acc_id = t
        .get("account_id")
        .and_then(|x| {
            x.as_i64()
                .or_else(|| x.as_str().and_then(|s| s.trim().parse::<i64>().ok()))
        })
        .unwrap_or(0);
    if acc_id == 0 || acc_id == -1 {
        return Err(format!("{label}账号无效（请选择本地硬盘或网盘引擎账号）"));
    }
    let acc_name = t
        .get("account_name")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_string();
    let path = t
        .get("path")
        .and_then(Value::as_str)
        .unwrap_or("")
        .replace('\\', "/")
        .trim_matches('/')
        .to_string();
    let parent_id = t
        .get("parent_id")
        .map(|v| match v {
            Value::String(s) => s.trim().to_string(),
            Value::Number(n) => n.to_string(),
            _ => String::new(),
        })
        .unwrap_or_default();
    let resolved = if allow_create {
        crate::server::ensure_folder_path_target(st, acc_id, &acc_name, &path).await?
    } else {
        crate::server::resolve_download_target(
            st,
            &json!({
                "account_id": acc_id,
                "account_name": acc_name,
                "parent_id": parent_id,
                "path": path,
            }),
        )
        .await?
    };
    let resolved_name = resolved
        .get("account_name")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let resolved_parent = resolved
        .get("parent_id")
        .cloned()
        .unwrap_or(Value::Null);
    Ok(json!({
        "account_id": acc_id,
        "account_name": if acc_name.is_empty() { resolved_name } else { acc_name },
        "parent_id": resolved_parent,
        "path": path,
    }))
}

fn bool_value(v: Option<&Value>) -> bool {
    match v {
        Some(Value::Bool(b)) => *b,
        Some(Value::Number(n)) => n.as_i64().unwrap_or(0) != 0,
        Some(Value::String(s)) => {
            matches!(s.trim().to_ascii_lowercase().as_str(), "1" | "true" | "on" | "yes")
        }
        _ => false,
    }
}

pub fn build_title_prefixes(title: &str) -> Vec<String> {
    let raw = title.trim();
    let raw = raw.trim_start_matches(|c: char| {
        c.is_whitespace()
            || "\"'“”‘’【】[]()（）《》<>·.,，。:：!！?？-_|/\\".contains(c)
    });
    let raw = raw.split_whitespace().collect::<Vec<_>>().join(" ");
    let chars: Vec<char> = raw.chars().collect();
    let mut out: Vec<String> = Vec::new();
    for n in [2usize, 3, 4, 5] {
        if chars.len() < n {
            continue;
        }
        let p: String = chars[..n].iter().collect();
        let p = p.trim().to_string();
        if p.chars().count() >= 2 && !out.contains(&p) {
            out.push(p);
        }
    }
    if out.is_empty() && !raw.is_empty() {
        out.push(raw.to_string());
    }
    out
}

/// 自动匹配顺序：先按作者名匹配；作者名匹配不到时，再按作品标题前 2~5 个字的前缀匹配。
pub(crate) fn subscription_match_groups(author_name: &str, title: &str) -> Vec<Vec<String>> {
    let mut groups: Vec<Vec<String>> = Vec::new();
    let author = author_name.trim();
    if !author.is_empty() {
        groups.push(vec![author.to_string()]);
    }
    let title_prefixes = build_title_prefixes(title);
    if !title_prefixes.is_empty() {
        groups.push(title_prefixes);
    }
    groups
}

fn sub_post_from_crawler(p: CrawlerPost) -> SubPost {
    SubPost {
        id: p.id,
        url: p.url,
        title: p.title,
        date: p.date,
        status: "pending".into(),
        task_id: String::new(),
        error: String::new(),
        finished_at: 0,
        task_snapshot: Value::Null,
    }
}

fn subscription_author_folder_name(sub: &Subscription) -> String {
    let a = sub.author_name.trim();
    if a.is_empty() {
        sub.folder_name.trim().to_string()
    } else {
        a.to_string()
    }
}

fn folder_name_matches_author(name: &str, author: &str) -> bool {
    let n = crate::server::sanitize_folder_name(name.trim()).to_lowercase();
    let a = crate::server::sanitize_folder_name(author.trim()).to_lowercase();
    !n.is_empty() && !a.is_empty() && n == a
}

/// 在显式选择的文件夹（手动选择或候选文件夹）下按需追加作者文件夹；
/// 若目标路径最后一段已经是作者文件夹，则直接复用，不重复创建。
async fn ensure_author_subfolder_under_target(
    st: &Arc<AppState>,
    target: &Value,
    author: &str,
) -> Result<Value, String> {
    let account_id = target
        .get("account_id")
        .and_then(|x| {
            x.as_i64()
                .or_else(|| x.as_str().and_then(|s| s.trim().parse::<i64>().ok()))
        })
        .unwrap_or(0);
    if account_id == 0 || account_id == -1 {
        return Err("保存文件夹账号无效".into());
    }
    let account_name = target
        .get("account_name")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_string();
    let base_path = target
        .get("path")
        .and_then(Value::as_str)
        .unwrap_or("")
        .replace('\\', "/")
        .trim_matches('/')
        .to_string();
    let path = if author.trim().is_empty() {
        base_path
    } else {
        crate::server::append_folder_segment(&base_path, author)
    };
    crate::server::ensure_folder_path_target(st, account_id, &account_name, &path).await
}

/// 自动匹配模式下开启作者文件夹时，优先复用已存在的同名作者文件夹，避免另建重复目录。
async fn find_existing_author_folder_target(st: &Arc<AppState>, author: &str) -> Option<Value> {
    let author = author.trim();
    if author.is_empty() {
        return None;
    }
    let prefixes = vec![author.to_string()];
    let mut items = Vec::new();
    for ignore_scope in [false, true] {
        let (found, _) =
            crate::server::match_folders_core(st, &prefixes, 0, 12, ignore_scope, "", None).await;
        items = found;
        if !items.is_empty() {
            break;
        }
    }
    for it in items {
        let name = it.get("name").and_then(Value::as_str).unwrap_or("");
        let path = it.get("path").and_then(Value::as_str).unwrap_or("");
        let normalized_path = path.replace('\\', "/");
        let last = normalized_path.rsplit('/').next().unwrap_or("");
        if !folder_name_matches_author(name, author) && !folder_name_matches_author(last, author) {
            continue;
        }
        let aid = it.get("account_id").and_then(Value::as_i64).unwrap_or(0);
        if aid == 0 || aid == -1 {
            continue;
        }
        let spec = json!({
            "account_id": aid,
            "account_name": it.get("account_name").and_then(Value::as_str).unwrap_or(""),
            "parent_id": it.get("parent_id").cloned().unwrap_or(json!("")),
            "path": path,
        });
        if let Ok(target) = crate::server::resolve_download_target(st, &spec).await {
            return Some(target);
        }
    }
    None
}

#[cfg(test)]
mod base_target_tests {
    use super::*;

    #[test]
    fn base_target_uid_normalizes_account_and_path() {
        let a = json!({"account_id": -2, "path": "/mswu/Sub/"});
        let b = json!({"account_id": "-2", "path": "mswu/sub"});
        let c = json!({"account_id": 7, "path": "mswu/sub"});
        assert_eq!(folder_target_uid(&a), folder_target_uid(&b));
        assert_ne!(folder_target_uid(&a), folder_target_uid(&c));
    }

    #[test]
    fn subscription_uses_own_base_target_or_default() {
        let dir = std::env::temp_dir().join(format!("ark-sub-base-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let store = SubscriptionStore::new(dir.to_str().unwrap());
        store.add_folder_target(json!({"account_id": -2, "account_name": "本地", "path": "mswu/A"}));
        store.add_folder_target(json!({"account_id": -2, "account_name": "本地", "path": "mswu/B"}));
        store.set_folder_target_default(json!({"account_id": -2, "account_name": "本地", "path": "mswu/B"}));
        let targets = store.folder_targets();
        assert_eq!(targets.len(), 2);
        assert!(targets.iter().any(|t| t["is_default"] == json!(true) && t["path"] == json!("mswu/B")));
        assert!(targets.iter().any(|t| t["is_default"] == json!(false) && t["path"] == json!("mswu/A")));
        assert!(store.remove_folder_target(&json!({"account_id": -2, "path": "mswu/B"})).is_err());
        let after = store.remove_folder_target(&json!({"account_id": -2, "path": "mswu/A"})).unwrap();
        assert_eq!(after.len(), 1);
        drop(store);
        let reopened = SubscriptionStore::new(dir.to_str().unwrap());
        assert_eq!(reopened.folder_targets().len(), 1);
        assert_eq!(reopened.folder_targets()[0]["is_default"], json!(true));
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// 订阅实际使用的“订阅文件夹”：优先订阅自身选择的 base_target，否则回退到默认订阅文件夹。
fn subscription_base_target_spec(st: &AppState, sub: &Subscription) -> Value {
    if sub.base_target.is_object() {
        return sub.base_target.clone();
    }
    st.subscriptions.default_target()
}

async fn resolve_subscription_target(
    st: &Arc<AppState>,
    sub: &Subscription,
    title: &str,
    crawler: &CrawlerEntry,
) -> Result<Value, String> {
    let author_folder = subscription_author_folder_name(sub);
    if sub.folder_mode == "manual" {
        if !sub.target.is_object() {
            return Err("未配置手动保存文件夹".into());
        }
        if sub.create_author_folder && !author_folder.is_empty() {
            return ensure_author_subfolder_under_target(st, &sub.target, &author_folder).await;
        }
        return crate::server::resolve_download_target(st, &sub.target).await;
    }
    let base_target = subscription_base_target_spec(st, sub);
    let base_ready = if base_target.is_object() {
        Some(base_target)
    } else {
        None
    };
    let style = sub.style_name.trim();
    if !style.is_empty() {
        let author = if sub.create_author_folder && !author_folder.is_empty() {
            Some(author_folder.as_str())
        } else {
            None
        };
        return crate::server::ensure_subscription_style_folder_at(st, base_ready.as_ref(), style, author).await;
    }
    if sub.preferred_target.is_object() {
        if sub.create_author_folder && !author_folder.is_empty() {
            return ensure_author_subfolder_under_target(st, &sub.preferred_target, &author_folder).await;
        }
        return crate::server::resolve_download_target(st, &sub.preferred_target).await;
    }
    if sub.create_author_folder && !author_folder.is_empty() {
        // 订阅文件夹已指定（或默认存在）时，作者文件夹创建/复用在该订阅文件夹下；
        // 只有在没有可用订阅文件夹时才去全局搜索已有作者文件夹。
        if base_ready.is_some() {
            return crate::server::ensure_subscription_style_folder_at(st, base_ready.as_ref(), "", Some(author_folder.as_str())).await;
        }
        if let Some(target) = find_existing_author_folder_target(st, &author_folder).await {
            return Ok(target);
        }
        return crate::server::ensure_subscription_style_folder_at(st, None, "", Some(author_folder.as_str())).await;
    }
    let mut errors: Vec<String> = Vec::new();
    let groups = crawler.folder_match_groups(&sub.author_name, title);
    for prefixes in groups {
        let (items, group_errors) =
            crate::server::match_folders_core(st, &prefixes, 0, 8, false, "", None).await;
        errors.extend(group_errors);
        for it in items {
            let aid = it.get("account_id").and_then(Value::as_i64).unwrap_or(0);
            if aid == 0 || aid == -1 {
                continue;
            }
            let spec = json!({
                "account_id": aid,
                "account_name": it.get("account_name").and_then(Value::as_str).unwrap_or(""),
                "parent_id": it.get("parent_id").cloned().unwrap_or(json!("")),
                "path": it.get("path").and_then(Value::as_str).unwrap_or(""),
            });
            if let Ok(target) = crate::server::resolve_download_target(st, &spec).await {
                return Ok(target);
            }
        }
    }
    if let Some(base) = base_ready.as_ref() {
        return crate::server::resolve_download_target(st, base)
            .await
            .map_err(|e| format!("订阅文件夹不可用: {e}"));
    }
    if sub.auto_create_folder {
        let name = if sub.folder_name.trim().is_empty() {
            sub.author_name.as_str()
        } else {
            sub.folder_name.trim()
        };
        return crate::server::create_subscription_folder_target(st, name).await;
    }
    let hint = if errors.is_empty() {
        String::new()
    } else {
        format!("（{}）", errors.join("; "))
    };
    Err(format!(
        "未找到匹配文件夹且未设置默认订阅下载文件夹{}",
        hint
    ))
}

/// 将同一作品的历史记录替换为最新结果：先移除旧记录并修正计数，再追加本次结果。
fn replace_history_post(s: &mut Subscription, p: &SubPost) {
    let mut kept: Vec<SubPost> = Vec::with_capacity(s.history.len() + 1);
    for old in std::mem::take(&mut s.history) {
        if old.id == p.id {
            match old.status.to_ascii_lowercase().as_str() {
                "completed" => s.downloaded_count = (s.downloaded_count - 1).max(0),
                "skipped" => s.skipped_count = (s.skipped_count - 1).max(0),
                "error" => s.error_count = (s.error_count - 1).max(0),
                _ => {}
            }
        } else {
            kept.push(old);
        }
    }
    s.history = kept;
    s.recent.retain(|x| x.id != p.id);
    s.history.push(p.clone());
    s.recent.insert(0, p.clone());
    s.recent.truncate(20);
}

fn finish_current(st: &Arc<AppState>, sub_id: &str, success: bool, err: &str, task: Option<&Value>) {
    let now = now_secs();
    let snapshot = task.filter(|v| v.is_object()).cloned().unwrap_or(Value::Null);
    let _ = st.subscriptions.mutate(sub_id, |s| {
        let mut post = s
            .current
            .take()
            .or_else(|| s.pending.first().cloned());
        s.current_task_id.clear();
        if let Some(p) = post.as_mut() {
            p.finished_at = now;
            p.task_snapshot = snapshot.clone();
            if success {
                p.status = "completed".into();
                p.error.clear();
                s.last_downloaded_at = now;
                s.last_error.clear();
            } else {
                p.status = "error".into();
                p.error = if err.is_empty() {
                    "下载失败".to_string()
                } else {
                    err.to_string()
                };
                s.last_error = format!("{}: {}", p.title, p.error);
            }
            if let Some(pos) = s.pending.iter().position(|x| x.id == p.id) {
                s.pending.remove(pos);
            }
            replace_history_post(s, &p);
            if success {
                s.downloaded_count += 1;
            } else {
                s.error_count += 1;
            }
        }
    });
    st.subscriptions.prune_all();
}

fn finish_early(st: &Arc<AppState>, sub_id: &str, status: &str, msg: &str) {
    let now = now_secs();
    let _ = st.subscriptions.mutate(sub_id, |s| {
        let mut post = s
            .current
            .take()
            .or_else(|| s.pending.first().cloned());
        s.current_task_id.clear();
        if let Some(p) = post.as_mut() {
            p.finished_at = now;
            p.status = status.to_string();
            p.error = msg.to_string();
            p.task_snapshot = Value::Null;
            if status == "skipped" {
                // 跳过（如文章中没有可下载视频）不算检查失败，不写入 last_error，
                // 否则订阅卡片会错误地显示「检查失败」并一直保留红色错误。
                s.skipped_count += 1;
            } else {
                s.last_error = format!("{}: {}", p.title, msg);
                s.error_count += 1;
            }
            if let Some(pos) = s.pending.iter().position(|x| x.id == p.id) {
                s.pending.remove(pos);
            }
            replace_history_post(s, &p);
        }
    });
    st.subscriptions.prune_all();
    st.subscriptions.purge_expired_skipped();
}

fn post_is_active(st: &Arc<AppState>, sub_id: &str, post_id: &str) -> bool {
    st.subscriptions
        .get(sub_id)
        .map(|s| {
            s.enabled
                && s.current
                    .as_ref()
                    .map(|c| c.id == post_id)
                    .unwrap_or(false)
        })
        .unwrap_or(false)
}

/// 按订阅来源解析订阅目标：作者订阅解析作者链接，关键词订阅按关键词重新解析搜索目标。
fn resolve_sub_target(
    st: &AppState,
    crawler_id: &str,
    source: &str,
    keyword: &str,
    author_url: &str,
) -> Result<(CrawlerEntry, ResolvedUrl), String> {
    let is_search = source.eq_ignore_ascii_case("search") || !keyword.trim().is_empty();
    if is_search {
        st.crawlers
            .resolve_keyword_for_subscription(crawler_id, keyword, author_url)
    } else {
        st.crawlers.resolve_for_subscription(crawler_id, author_url)
    }
}

async fn start_post(st: &Arc<AppState>, sub: &Subscription, post: SubPost) {
    let crawler = match resolve_sub_target(
        st,
        &sub.crawler_id,
        &sub.source,
        &sub.keyword,
        &sub.author_url,
    ) {
        Ok((crawler, _)) => crawler,
        Err(e) => {
            finish_early(st, &sub.id, "error", &e);
            return;
        }
    };
    let prefer_resolution = st.subscriptions.effective_resolution(sub);
    let article = match st
        .crawlers
        .fetch_article_video(&crawler, &post.url, &prefer_resolution)
        .await
    {
        Ok(Some(info)) => info,
        Ok(None) => {
            if !post_is_active(st, &sub.id, &post.id) {
                return;
            }
            finish_early(st, &sub.id, "skipped", "文章中没有可下载的视频");
            return;
        }
        Err(e) => {
            if !post_is_active(st, &sub.id, &post.id) {
                return;
            }
            finish_early(st, &sub.id, "error", &e);
            return;
        }
    };
    if !post_is_active(st, &sub.id, &post.id) {
        return;
    }
    let title = if post.title.trim().is_empty() {
        article.1.clone()
    } else {
        post.title.clone()
    };
    let target = match resolve_subscription_target(st, sub, &title, &crawler).await {
        Ok(t) => {
            if !post_is_active(st, &sub.id, &post.id) {
                return;
            }
            t
        }
        Err(e) => {
            if !post_is_active(st, &sub.id, &post.id) {
                return;
            }
            finish_early(st, &sub.id, "error", &e);
            return;
        }
    };
    let origin = url::Url::parse(&post.url)
        .ok()
        .and_then(|u| {
            u.host_str()
                .map(|h| format!("{}://{}", u.scheme(), h))
        })
        .unwrap_or_default();
    let payload = json!({
        "url": article.0,
        "title": title,
        "referer": post.url,
        "origin": origin,
        "user_agent": USER_AGENT,
        "author_name": sub.author_name,
        "max_retries": st.subscriptions.max_retries(),
    });
    match st.downloader.submit(&payload, &target) {
        Ok(task_id) => {
            let mut cancelled_race = false;
            let _ = st.subscriptions.mutate(&sub.id, |s| {
                let still_current = s.enabled
                    && s.current
                        .as_ref()
                        .map(|c| c.id == post.id && c.task_id.is_empty())
                        .unwrap_or(false);
                if !still_current {
                    cancelled_race = true;
                    if let Some(front) = s.pending.iter_mut().find(|p| p.id == post.id) {
                        front.status = "pending".into();
                        front.task_id.clear();
                    }
                    return;
                }
                s.last_task_id = task_id.clone();
                s.current_task_id = task_id.clone();
                if let Some(cur) = s.current.as_mut() {
                    cur.task_id = task_id.clone();
                    cur.status = "downloading".into();
                }
                if let Some(front) = s.pending.first_mut() {
                    if front.id == post.id {
                        front.task_id = task_id.clone();
                        front.status = "downloading".into();
                    }
                }
            });
            if cancelled_race {
                st.downloader.cancel(&task_id);
            }
        }
        Err(e) => {
            finish_early(st, &sub.id, "error", &format!("提交下载任务失败: {e}"));
        }
    }
}

/// 把检查更新抓到的新作品按「旧 → 新」追加到队列末尾。
/// 抓取结果按页面顺序通常是新 → 旧；统一反转后再追加，
/// 确保无论完整订阅还是续接订阅，都严格从历史最早的作品开始逐个下载。
fn append_new_posts_chronological(s: &mut Subscription, new_posts: Vec<SubPost>) {
    let mut queued: Vec<SubPost> = Vec::new();
    for mut p in new_posts {
        if s.seen_ids.iter().any(|id| id == &p.id) {
            continue;
        }
        s.seen_ids.push(p.id.clone());
        p.status = "pending".into();
        queued.push(p);
    }
    if queued.is_empty() {
        return;
    }
    queued.reverse();
    s.pending.extend(queued);
}

async fn worker_tick(st: &Arc<AppState>) {
    st.subscriptions.purge_expired_skipped();
    if !st.subscriptions.is_default_configured() {
        return;
    }
    let check_interval_secs = st.subscriptions.check_interval_secs() as i64;
    let check_gap_secs = st.subscriptions.check_gap_secs();
    let subs = st.subscriptions.list();
    for sub in subs {
        if !sub.enabled {
            continue;
        }
        if !sub.current_task_id.is_empty() {
            let task_id = sub.current_task_id.clone();
            let task = st.downloader.get(&task_id);
            let status = task
                .as_ref()
                .and_then(|t| t.get("status"))
                .and_then(Value::as_str)
                .unwrap_or("");
            if status == "completed" {
                finish_current(st, &sub.id, true, "", task.as_ref());
            } else if status == "error" || status == "cancelled" {
                let err = task
                    .as_ref()
                    .and_then(|t| t.get("error"))
                    .and_then(Value::as_str)
                    .unwrap_or("下载失败")
                    .to_string();
                finish_current(st, &sub.id, false, &err, task.as_ref());
            } else if task.is_none() {
                finish_current(st, &sub.id, false, "下载任务不存在", None);
            } else {
                continue;
            }
        }
        let Some(mut sub) = st.subscriptions.get(&sub.id) else {
            continue;
        };
        if !sub.enabled {
            continue;
        }
        let now = now_secs();
        let due = sub.last_checked_at == 0 || now - sub.last_checked_at >= check_interval_secs;
        if due {
            // 多个订阅同时到期时，检查完一个订阅后按设置的间隔等待，再检查下一个；
            // 手动「立即检查」可跳过等待，避免用户点击后迟迟不执行。
            let forced = st.subscriptions.take_forced_check(&sub.id);
            let allowed = check_gap_allows(
                now,
                st.subscriptions.last_check_finished_at(),
                check_gap_secs,
                forced,
            );
            if allowed {
                let seen: HashSet<String> = sub.seen_ids.iter().cloned().collect();
                let check_result = match resolve_sub_target(
                    st,
                    &sub.crawler_id,
                    &sub.source,
                    &sub.keyword,
                    &sub.author_url,
                ) {
                    Ok((crawler, resolved)) => {
                        st.crawlers.fetch_new_posts(&crawler, &resolved, &seen).await
                    }
                    Err(e) => Err(e),
                };
                let finished_at = now_secs();
                match check_result {
                    Ok(raw_new_posts) => {
                        let mut new_posts: Vec<SubPost> =
                            raw_new_posts.into_iter().map(sub_post_from_crawler).collect();
                        let mut skipped_ids: Vec<String> = Vec::new();
                        let check_new_posts =
                            sub.mode == "resume" && (sub.resume_check_downloaded || sub.resume_fill_missing);
                        if !new_posts.is_empty() && check_new_posts {
                            let downloads = st.downloader.list();
                            let marks = collect_downloaded_marks_with_files(
                                st,
                                &sub.folder_mode,
                                &sub.target,
                                &sub.preferred_target,
                                &sub.base_target,
                                &sub.style_name,
                                &sub.author_name,
                                &sub.folder_name,
                                &downloads,
                            );
                            let author_key = normalize_progress_key(&sub.author_name);
                            new_posts.retain(|p| {
                                if post_matches_downloaded(p, &author_key, &marks) {
                                    skipped_ids.push(p.id.clone());
                                    false
                                } else {
                                    true
                                }
                            });
                        }
                        let _ = st.subscriptions.mutate(&sub.id, |s| {
                            s.last_checked_at = now;
                            s.last_error.clear();
                            for id in &skipped_ids {
                                if !s.seen_ids.iter().any(|x| x == id) {
                                    s.seen_ids.push(id.clone());
                                }
                            }
                            append_new_posts_chronological(s, new_posts);
                        });
                    }
                    Err(e) => {
                        let _ = st.subscriptions.mutate(&sub.id, |s| {
                            s.last_checked_at = now;
                            s.last_error = format!("检查更新失败: {e}");
                        });
                    }
                }
                st.subscriptions.mark_check_finished(finished_at);
            }
        }
        let Some(sub2) = st.subscriptions.get(&sub.id) else {
            continue;
        };
        if !sub2.enabled
            || !sub2.current_task_id.is_empty()
            || sub2.current.is_some()
            || sub2.pending.is_empty()
        {
            continue;
        }
        // 严格串行：同一作者只允许一个进行中的下载任务，且必须有文章视频解析完成后才提交下一任务。
        if let Some(active_tid) = st.downloader.active_task_id_for_author(&sub2.author_name) {
            if !active_tid.is_empty() {
                continue;
            }
        }
        let key = SubscriptionStore::serial_author_key(&sub2);
        if st.subscriptions.any_other_active_same_author(&sub2.id, &key) {
            continue;
        }
        let Some((claimed_sub, post)) = st.subscriptions.claim_next_post(&sub2.id) else {
            continue;
        };
        start_post(st, &claimed_sub, post).await;
        sub.last_error.clear();
    }
}

pub fn spawn_worker(st: Arc<AppState>) {
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_secs(WORKER_TICK_SECS));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tick.tick().await;
            worker_tick(&st).await;
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn builds_title_prefixes() {
        let prefixes = build_title_prefixes("测试标题 内容");
        assert_eq!(prefixes[0], "测试");
        assert_eq!(prefixes[1], "测试标");
        assert_eq!(prefixes[2], "测试标题");
    }

    #[test]
    fn records_json_orders_history_current_pending() {
        let mk = |id: &str, title: &str, status: &str| SubPost {
            id: id.into(),
            url: format!("https://example.com/archives/{id}/"),
            title: title.into(),
            date: String::new(),
            status: status.into(),
            task_id: String::new(),
            error: String::new(),
            finished_at: 0,
            task_snapshot: Value::Null,
        };
        let sub = Subscription {
            id: "s1".into(),
            author_url: "https://example.com/author/1/new/".into(),
            author_id: "1".into(),
            source: "author".into(),
            keyword: String::new(),
            resolution: String::new(),
            crawler_id: "demo_site".into(),
            author_name: "测试作者".into(),
            title: "测试作者".into(),
            mode: "full".into(),
            resume_skip_history: true,
            resume_check_downloaded: false,
            resume_fill_missing: false,
            enabled: true,
            folder_mode: "auto".into(),
            auto_create_folder: false,
            folder_name: "测试作者".into(),
            target: Value::Null,
            preferred_target: Value::Null,
            base_target: Value::Null,
            style_name: String::new(),
            create_author_folder: false,
            created_at: 1,
            updated_at: 1,
            last_checked_at: 1,
            last_error: String::new(),
            last_task_id: String::new(),
            current_task_id: String::new(),
            current: Some(mk("3", "第三篇", "downloading")),
            pending: vec![mk("3", "第三篇", "downloading"), mk("4", "第四篇", "pending"), mk("5", "第五篇", "pending")],
            seen_ids: vec![],
            downloaded_count: 1,
            skipped_count: 1,
            error_count: 0,
            last_downloaded_at: 0,
            recent: vec![mk("2", "第二篇", "skipped"), mk("1", "第一篇", "completed")],
            history: vec![mk("1", "第一篇", "completed"), mk("2", "第二篇", "skipped")],
        };
        let v = sub.to_records_json();
        let recs = v["records"].as_array().unwrap();
        let titles: Vec<&str> = recs.iter().map(|r| r["title"].as_str().unwrap()).collect();
        assert_eq!(titles, vec!["第一篇", "第二篇", "第三篇", "第四篇", "第五篇"]);
        assert_eq!(recs[0]["order"], 1);
        assert_eq!(recs[4]["order"], 5);
        assert_eq!(v["record_count"], 5);
        assert_eq!(v["pending_count"], 3);
        assert_eq!(v["status"], "downloading");
        assert_eq!(sub.to_public_json()["pending_count"], 3);
    }

    fn test_sub(id: &str, enabled: bool, current: Option<SubPost>, pending: Vec<SubPost>, history: Vec<SubPost>) -> Subscription {
        Subscription {
            id: id.into(),
            author_url: "https://example.com/author/1/new/".into(),
            author_id: "1".into(),
            source: "author".into(),
            keyword: String::new(),
            resolution: String::new(),
            crawler_id: "demo_site".into(),
            author_name: "测试作者".into(),
            title: "测试作者".into(),
            mode: "full".into(),
            resume_skip_history: true,
            resume_check_downloaded: false,
            resume_fill_missing: false,
            enabled,
            folder_mode: "auto".into(),
            auto_create_folder: false,
            folder_name: "测试作者".into(),
            target: Value::Null,
            preferred_target: Value::Null,
            base_target: Value::Null,
            style_name: String::new(),
            create_author_folder: false,
            created_at: 1,
            updated_at: 1,
            last_checked_at: 1,
            last_error: String::new(),
            last_task_id: String::new(),
            current_task_id: String::new(),
            current,
            pending,
            seen_ids: vec![],
            downloaded_count: 0,
            skipped_count: 0,
            error_count: 0,
            last_downloaded_at: 0,
            recent: vec![],
            history,
        }
    }

    fn test_post(id: &str, status: &str, error: &str) -> SubPost {
        SubPost {
            id: id.into(),
            url: format!("https://example.com/archives/{id}/"),
            title: format!("作品{id}"),
            date: String::new(),
            status: status.into(),
            task_id: String::new(),
            error: error.into(),
            finished_at: 100,
            task_snapshot: Value::Null,
        }
    }

    #[test]
    fn retry_record_requeues_failed_and_rejects_completed() {
        let dir = std::env::temp_dir().join(format!("ark-sub-retry-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let mut sub = test_sub(
            "s1",
            true,
            None,
            vec![],
            vec![test_post("1", "completed", ""), test_post("2", "error", "失败")],
        );
        sub.error_count = 1;
        sub.recent = vec![test_post("2", "error", "失败"), test_post("1", "completed", "")];
        std::fs::write(dir.join("subscriptions.json"), serde_json::to_vec(&vec![sub]).unwrap()).unwrap();
        let store = SubscriptionStore::new(dir.to_str().unwrap());
        let out = store.retry_record("s1", "2").unwrap();
        assert_eq!(out.pending.len(), 1);
        assert_eq!(out.pending[0].id, "2");
        assert_eq!(out.pending[0].status, "pending");
        assert_eq!(out.error_count, 0);
        assert_eq!(out.history.len(), 1);
        assert!(store.retry_record("s1", "1").is_err());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn recover_after_restart_requeues_resolving_current() {
        let dir = std::env::temp_dir().join(format!("ark-sub-recover-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let sub = test_sub(
            "s2",
            true,
            Some(test_post("9", "resolving", "")),
            vec![test_post("9", "resolving", "")],
            vec![],
        );
        std::fs::write(dir.join("subscriptions.json"), serde_json::to_vec(&vec![sub]).unwrap()).unwrap();
        let store = SubscriptionStore::new(dir.to_str().unwrap());
        store.recover_after_restart();
        let out = store.get("s2").unwrap();
        assert!(out.current.is_none());
        assert_eq!(out.pending[0].id, "9");
        assert_eq!(out.pending[0].status, "pending");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn record_retention_global_and_per_author() {
        let a = test_sub("a", true, None, vec![], (1..=4).map(|i| { let mut p = test_post(&format!("a{i}"), "completed", ""); p.finished_at = i; p }).collect());
        let mut b = test_sub("b", true, None, vec![], (1..=4).map(|i| { let mut p = test_post(&format!("b{i}"), "completed", ""); p.finished_at = 10 + i; p }).collect());
        b.author_name = "作者B".into();
        let mut items = vec![a, b];
        let per = RecordRetention { mode: "per_user".into(), limit: 2 };
        assert_eq!(prune_records_items(&mut items, &per), 4);
        assert_eq!(items[0].history.len(), 2);
        assert_eq!(items[0].history[0].id, "a3");
        assert_eq!(items[1].history.len(), 2);
        assert_eq!(items[1].history[1].id, "b4");
        let global = RecordRetention { mode: "global".into(), limit: 3 };
        assert_eq!(prune_records_items(&mut items, &global), 1);
        assert_eq!(items[0].history.len() + items[1].history.len(), 3);
        assert!(items[0].history.iter().all(|p| p.id != "a3"));
    }

    #[test]
    fn no_video_cleanup_only_removes_expired_skipped_and_respects_switch() {
        let mut skip = test_post("skip1", "skipped", "");
        skip.finished_at = 1000;
        let mut done = test_post("done1", "completed", "");
        done.finished_at = 900;
        let mut sub = test_sub("s", true, None, vec![], vec![done, skip]);
        sub.skipped_count = 1;
        let mut items = vec![sub];
        let cfg = NoVideoCleanup { auto_delete: true, value: 20, unit: "minutes".into() };
        assert_eq!(purge_no_video_items(&mut items, &cfg, 1000 + 19 * 60), 0);
        assert_eq!(purge_no_video_items(&mut items, &cfg, 1000 + 20 * 60), 1);
        assert_eq!(items[0].history.len(), 1);
        assert_eq!(items[0].skipped_count, 0);

        let mut skip2 = test_post("skip2", "skipped", "");
        skip2.finished_at = 1000;
        let sub2 = test_sub("s2", true, None, vec![], vec![skip2]);
        let mut items2 = vec![sub2];
        let off = NoVideoCleanup { auto_delete: false, value: 1, unit: "minutes".into() };
        assert_eq!(purge_no_video_items(&mut items2, &off, 999_999), 0);
        assert_eq!(items2[0].history.len(), 1);

        let parsed = parse_no_video_cleanup_update(&json!({"no_video_cleanup": {"auto_delete": true, "value": 2, "unit": "days"}})).unwrap().unwrap();
        assert_eq!(parsed.delay_secs(), 2 * 86400);
    }

    #[test]
    fn append_folder_segment_reuses_existing_author_folder() {
        assert_eq!(
            crate::server::append_folder_segment("mswu/订阅下载", "爱意随风"),
            "mswu/订阅下载/爱意随风"
        );
        assert_eq!(
            crate::server::append_folder_segment("mswu/订阅下载/爱意随风", "爱意随风"),
            "mswu/订阅下载/爱意随风"
        );
        assert_eq!(
            crate::server::append_folder_segment("", "作者A"),
            "作者A"
        );
        assert!(folder_name_matches_author("爱意随风", "爱意随风"));
        assert!(folder_name_matches_author(" 作者A ", "作者A"));
        assert!(!folder_name_matches_author("其他目录", "作者A"));
    }

    #[test]
    fn style_history_add_rename_delete_updates_subscriptions() {
        let dir = std::env::temp_dir().join(format!("ark-sub-style-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let mut sub = test_sub("s1", false, None, vec![], vec![]);
        sub.style_name = "熟女".into();
        sub.create_author_folder = true;
        std::fs::write(dir.join("subscriptions.json"), serde_json::to_vec(&vec![sub]).unwrap()).unwrap();
        let store = SubscriptionStore::new(dir.to_str().unwrap());
        let (items, added) = store.add_style("熟女").unwrap();
        assert!(added);
        assert_eq!(items, vec!["熟女".to_string()]);
        let (items, added_again) = store.add_style(" 熟女 ").unwrap();
        assert!(!added_again);
        assert_eq!(items.len(), 1);
        assert!(store.add_style("a/b").is_err());
        let renamed = store.rename_style("熟女", "人妻").unwrap();
        assert_eq!(renamed, vec!["人妻".to_string()]);
        assert_eq!(store.get("s1").unwrap().style_name, "人妻");
        assert!(store.rename_style("熟女", "别的").is_err());
        assert!(store.rename_style("人妻", "人妻").unwrap() == vec!["人妻".to_string()]);
        let after_remove = store.remove_style("人妻").unwrap();
        assert!(after_remove.is_empty());
        assert_eq!(store.get("s1").unwrap().style_name, "人妻");
        drop(store);
        let store2 = SubscriptionStore::new(dir.to_str().unwrap());
        assert!(store2.style_history().is_empty());
        assert_eq!(store2.get("s1").unwrap().style_name, "人妻");
        assert!(normalize_style_name("..").is_err());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn subscription_match_groups_prioritizes_author_then_title_prefixes() {
        let groups = subscription_match_groups(" 作者甲 ", "标题测试内容");
        assert_eq!(groups.len(), 2);
        assert_eq!(groups[0], vec!["作者甲".to_string()]);
        assert_eq!(
            groups[1],
            vec![
                "标题".to_string(),
                "标题测".to_string(),
                "标题测试".to_string(),
                "标题测试内".to_string()
            ]
        );
        let no_author = subscription_match_groups("", "标题测试内容");
        assert_eq!(no_author.len(), 1);
        assert_eq!(no_author[0][0], "标题");
        let author_only = subscription_match_groups("作者乙", "");
        assert_eq!(author_only, vec![vec!["作者乙".to_string()]]);
        assert!(subscription_match_groups("", "").is_empty());
    }

    #[test]
    fn retry_success_replaces_failed_history_record() {
        let mut sub = test_sub(
            "s1",
            true,
            None,
            vec![],
            vec![
                test_post("1", "completed", ""),
                test_post("2", "error", "下载失败"),
            ],
        );
        sub.downloaded_count = 1;
        sub.error_count = 1;
        let mut ok = test_post("2", "completed", "");
        ok.finished_at = 123;
        replace_history_post(&mut sub, &ok);
        assert_eq!(sub.history.len(), 2);
        assert_eq!(sub.history.iter().filter(|p| p.id == "2").count(), 1);
        assert_eq!(sub.history[1].status, "completed");
        assert_eq!(sub.error_count, 0);
        assert_eq!(sub.downloaded_count, 1);
        sub.downloaded_count += 1;
        assert_eq!(sub.recent[0].id, "2");
        assert_eq!(sub.recent[0].status, "completed");
        assert_eq!(sub.recent.iter().filter(|p| p.id == "2").count(), 1);
    }

    #[test]
    fn load_dedupes_failed_and_success_history_for_same_post() {
        let dir = std::env::temp_dir().join(format!("ark-sub-dedupe-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let mut sub = test_sub(
            "s1",
            false,
            None,
            vec![],
            vec![
                test_post("1", "completed", ""),
                test_post("2", "error", "失败"),
                test_post("2", "completed", ""),
            ],
        );
        sub.downloaded_count = 2;
        sub.error_count = 1;
        std::fs::write(dir.join("subscriptions.json"), serde_json::to_vec(&vec![sub]).unwrap()).unwrap();
        let store = SubscriptionStore::new(dir.to_str().unwrap());
        let out = store.get("s1").unwrap();
        assert_eq!(out.history.len(), 2);
        assert_eq!(out.history.iter().filter(|p| p.id == "2").count(), 1);
        assert_eq!(out.history[1].status, "completed");
        assert_eq!(out.downloaded_count, 2);
        assert_eq!(out.error_count, 0);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn delete_records_removes_history_pending_current_and_counts() {
        let dir = std::env::temp_dir().join(format!("ark-sub-delrec-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let mut cur = test_post("cur", "downloading", "");
        cur.task_id = "task-cur".into();
        let mut q1 = test_post("q1", "pending", "");
        q1.task_id = "task-q1".into();
        let mut h2 = test_post("h2", "skipped", "");
        h2.finished_at = crate::config::now_secs();
        let mut sub = test_sub(
            "s1",
            true,
            Some(cur),
            vec![q1, test_post("q2", "pending", "")],
            vec![
                test_post("h1", "completed", ""),
                h2.clone(),
                test_post("h3", "error", "bad"),
            ],
        );
        sub.current_task_id = "task-cur".into();
        sub.downloaded_count = 1;
        sub.skipped_count = 1;
        sub.error_count = 1;
        sub.recent = vec![test_post("h3", "error", "bad"), h2];
        std::fs::write(dir.join("subscriptions.json"), serde_json::to_vec(&vec![sub]).unwrap()).unwrap();
        let store = SubscriptionStore::new(dir.to_str().unwrap());
        let ids: Vec<String> = ["h1", "h2", "h3", "q1", "cur", "missing"]
            .into_iter()
            .map(str::to_string)
            .collect();
        let (out, mut cancel, removed) = store.delete_records("s1", &ids).unwrap();
        cancel.sort();
        assert_eq!(removed, 5);
        assert_eq!(cancel, vec!["task-cur".to_string(), "task-q1".to_string()]);
        assert!(out.history.is_empty());
        assert!(out.recent.is_empty());
        assert!(out.current.is_none());
        assert_eq!(out.pending.len(), 1);
        assert_eq!(out.pending[0].id, "q2");
        assert_eq!(out.current_task_id, "");
        assert_eq!(out.downloaded_count, 0);
        assert_eq!(out.skipped_count, 0);
        assert_eq!(out.error_count, 0);
        let (_, _, removed_again) = store.delete_records("s1", &["missing".to_string()]).unwrap();
        assert_eq!(removed_again, 0);
        assert!(store.delete_records("nope", &["x".to_string()]).is_err());
        assert!(store.delete_records("s1", &[]).is_err());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn check_interval_setting_parses_and_persists() {
        let dir = std::env::temp_dir().join(format!("ark-sub-interval-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let store = SubscriptionStore::new(dir.to_str().unwrap());
        assert_eq!(store.check_interval_secs(), DEFAULT_CHECK_INTERVAL_SECS);
        assert_eq!(store.check_interval_secs(), 180);
        assert_eq!(check_interval_parts(180), (3, "minutes"));
        assert_eq!(check_interval_parts(10800), (3, "hours"));
        assert_eq!(check_interval_parts(43200), (12, "hours"));
        assert_eq!(check_interval_parts(90), (90, "seconds"));

        assert_eq!(
            parse_check_interval_update(&json!({"check_interval": {"value": 3, "unit": "hours"}})).unwrap(),
            Some(10800)
        );
        assert_eq!(
            parse_check_interval_update(&json!({"check_interval": {"value": 12, "unit": "hours"}})).unwrap(),
            Some(43200)
        );
        assert_eq!(
            parse_check_interval_update(&json!({"check_interval_secs": 7200})).unwrap(),
            Some(7200)
        );
        assert_eq!(
            parse_check_interval_update(&json!({"check_interval_value": 2, "check_interval_unit": "hours"})).unwrap(),
            Some(7200)
        );
        assert_eq!(
            parse_check_interval_update(&json!({"check_interval": 90})).unwrap(),
            Some(90)
        );
        assert_eq!(parse_check_interval_update(&json!({"foo": 1})).unwrap(), None);
        assert!(parse_check_interval_update(&json!({"check_interval": {"value": 0, "unit": "minutes"}})).is_err());
        assert!(parse_check_interval_update(&json!({"check_interval": {"value": 8, "unit": "days"}})).is_err());
        assert!(parse_check_interval_update(&json!({"check_interval": {"value": 1, "unit": "weeks"}})).is_err());

        assert_eq!(store.set_check_interval_secs(10800).unwrap(), 10800);
        drop(store);
        let reopened = SubscriptionStore::new(dir.to_str().unwrap());
        assert_eq!(reopened.check_interval_secs(), 10800);
        let saved: Value = serde_json::from_slice(&std::fs::read(dir.join("subscription_settings.json")).unwrap()).unwrap();
        assert_eq!(saved["check_interval_secs"], json!(10800));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn check_gap_setting_parses_persists_and_gates() {
        let dir = std::env::temp_dir().join(format!("ark-sub-gap-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let store = SubscriptionStore::new(dir.to_str().unwrap());
        assert_eq!(store.check_gap_secs(), DEFAULT_CHECK_GAP_SECS);
        assert_eq!(store.check_gap_secs(), 0);
        assert_eq!(check_gap_parts(0), (0, "minutes"));
        assert_eq!(check_gap_parts(60), (1, "minutes"));
        assert_eq!(check_gap_parts(300), (5, "minutes"));
        assert_eq!(check_gap_parts(3600), (1, "hours"));
        assert_eq!(check_gap_parts(90), (90, "seconds"));

        assert_eq!(
            parse_check_gap_update(&json!({"check_gap": {"value": 5, "unit": "minutes"}})).unwrap(),
            Some(300)
        );
        assert_eq!(
            parse_check_gap_update(&json!({"check_gap": {"value": 0, "unit": "minutes"}})).unwrap(),
            Some(0)
        );
        assert_eq!(
            parse_check_gap_update(&json!({"check_gap_secs": 180})).unwrap(),
            Some(180)
        );
        assert_eq!(
            parse_check_gap_update(&json!({"check_gap_value": 1, "check_gap_unit": "hours"})).unwrap(),
            Some(3600)
        );
        assert_eq!(
            parse_check_gap_update(&json!({"check_gap": 90})).unwrap(),
            Some(90)
        );
        assert_eq!(parse_check_gap_update(&json!({"foo": 1})).unwrap(), None);
        assert!(parse_check_gap_update(&json!({"check_gap": {"value": "abc", "unit": "minutes"}})).is_err());
        assert!(parse_check_gap_update(&json!({"check_gap": {"value": 25, "unit": "hours"}})).is_err());
        assert!(parse_check_gap_update(&json!({"check_gap": {"value": 1, "unit": "weeks"}})).is_err());

        // 间隔判断：0 不等待；从未检查立即检查；否则需达到间隔；手动触发始终放行。
        assert!(check_gap_allows(1000, 999, 0, false));
        assert!(check_gap_allows(1000, 0, 300, false));
        assert!(!check_gap_allows(1000, 800, 300, false));
        assert!(check_gap_allows(1000, 700, 300, false));
        assert!(check_gap_allows(1000, 999, 300, true));

        assert_eq!(store.set_check_gap_secs(300).unwrap(), 300);
        store.mark_check_finished(12345);
        drop(store);
        let reopened = SubscriptionStore::new(dir.to_str().unwrap());
        assert_eq!(reopened.check_gap_secs(), 300);
        assert_eq!(reopened.last_check_finished_at(), 0);
        let saved: Value = serde_json::from_slice(&std::fs::read(dir.join("subscription_settings.json")).unwrap()).unwrap();
        assert_eq!(saved["check_gap_secs"], json!(300));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn new_posts_are_appended_oldest_first_for_both_modes() {
        for mode in ["full", "resume"] {
            let mut sub = test_sub("s1", true, None, vec![], vec![]);
            sub.mode = mode.to_string();
            sub.pending = vec![test_post("old", "pending", "")];
            // 作者页抓取结果按从新到旧返回，入队后必须是旧→新追加在已有队列之后。
            append_new_posts_chronological(
                &mut sub,
                vec![
                    test_post("new3", "pending", ""),
                    test_post("new2", "pending", ""),
                    test_post("new1", "pending", ""),
                ],
            );
            let ids: Vec<&str> = sub.pending.iter().map(|p| p.id.as_str()).collect();
            assert_eq!(ids, vec!["old", "new1", "new2", "new3"], "mode {mode}");
            assert!(sub.pending.iter().all(|p| p.status == "pending"));
            assert_eq!(sub.seen_ids.len(), 3);

            // 已见过的作品不重复入队；新作品继续按旧→新追加到末尾。
            append_new_posts_chronological(
                &mut sub,
                vec![
                    test_post("new3", "pending", ""),
                    test_post("new5", "pending", ""),
                    test_post("new4", "pending", ""),
                ],
            );
            let ids: Vec<&str> = sub.pending.iter().map(|p| p.id.as_str()).collect();
            assert_eq!(ids, vec!["old", "new1", "new2", "new3", "new4", "new5"], "mode {mode}");
        }
    }

    #[test]
    fn claim_next_post_is_strictly_single_flight_and_fifo() {
        let dir = std::env::temp_dir().join(format!("ark-sub-claim-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let sub = test_sub(
            "s1",
            true,
            None,
            vec![
                test_post("3", "pending", ""),
                test_post("5", "pending", ""),
                test_post("6", "pending", ""),
            ],
            vec![],
        );
        std::fs::write(dir.join("subscriptions.json"), serde_json::to_vec(&vec![sub]).unwrap()).unwrap();
        let store = SubscriptionStore::new(dir.to_str().unwrap());
        // 只有第一篇会被领取，且在任务结束前不能再次领取下一篇。
        let (claimed, post) = store.claim_next_post("s1").expect("first claim");
        assert_eq!(post.id, "3");
        assert_eq!(claimed.current.as_ref().map(|p| p.id.as_str()), Some("3"));
        assert_eq!(claimed.pending[0].status, "resolving");
        assert!(store.claim_next_post("s1").is_none(), "must not start a second post while one is active");
        // 模拟第一篇下载完成并清理当前任务后，才能领取下一篇（FIFO 顺序）。
        store.mutate("s1", |s| {
            s.current = None;
            s.current_task_id.clear();
            s.pending.remove(0);
        });
        let (_, post2) = store.claim_next_post("s1").expect("second claim");
        assert_eq!(post2.id, "5");
        // 停用后不再领取。
        store.mutate("s1", |s| {
            s.enabled = false;
            s.current = None;
            s.current_task_id.clear();
        });
        assert!(store.claim_next_post("s1").is_none());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn other_active_subscription_with_same_author_is_detected() {
        let dir = std::env::temp_dir().join(format!("ark-sub-serial-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let mut s1 = test_sub("s1", true, Some(test_post("3", "downloading", "")), vec![test_post("3", "downloading", "")], vec![]);
        s1.author_name = "同作者".into();
        let mut s2 = test_sub("s2", true, None, vec![test_post("5", "pending", "")], vec![]);
        s2.author_name = "同作者".into();
        std::fs::write(dir.join("subscriptions.json"), serde_json::to_vec(&vec![s1, s2]).unwrap()).unwrap();
        let store = SubscriptionStore::new(dir.to_str().unwrap());
        let key = SubscriptionStore::serial_author_key(&store.get("s2").unwrap());
        assert!(store.any_other_active_same_author("s2", &key), "s1 is active on same author");
        assert!(!store.any_other_active_same_author("s1", &key));
        store.mutate("s1", |s| { s.current = None; s.current_task_id.clear(); });
        assert!(!store.any_other_active_same_author("s2", &key));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn resume_progress_queues_only_undownloaded_history() {
        // Crawler posts arrive newest -> oldest: ids 6..1; chronological queue is 1..6.
        let posts: Vec<SubPost> = (1..=6)
            .rev()
            .map(|i| SubPost {
                id: i.to_string(),
                url: format!("https://example.com/archives/{i}/"),
                title: format!("剧集{i}"),
                date: String::new(),
                status: "pending".into(),
                task_id: String::new(),
                error: String::new(),
                finished_at: 0,
                task_snapshot: Value::Null,
            })
            .collect();
        fn ids(q: &[SubPost]) -> String {
            q.iter().map(|p| p.id.as_str()).collect::<Vec<_>>().join(",")
        }

        let full = build_initial_pending(&posts, "full", true, false, "作者甲", &[]);
        assert_eq!(ids(&full), "1,2,3,4,5,6");

        let skip = build_initial_pending(&posts, "resume", true, false, "作者甲", &[]);
        assert!(skip.is_empty(), "default resume skips history");

        let all = build_initial_pending(&posts, "resume", false, false, "作者甲", &[]);
        assert_eq!(ids(&all), "1,2,3,4,5,6");

        // Works 1-3 are completed: 1 by URL (query/fragment ignored), 2 by title+author,
        // 3 by normalized title. Error record for 4 and other-author record for 5 are ignored.
        let downloads = vec![
            json!({"status":"completed","title":"其他标题","author_name":"作者甲","referer":"https://example.com/archives/1/?utm=1#x"}),
            json!({"status":"completed","title":"剧集2","author_name":"作者甲","referer":""}),
            json!({"status":"completed","title":"剧集 3","author_name":"作者甲","referer":"https://example.com/archives/999/"}),
            json!({"status":"error","title":"剧集4","author_name":"作者甲","referer":"https://example.com/archives/4/"}),
            json!({"status":"completed","title":"剧集5","author_name":"别的作者","referer":""}),
            json!({"status":"completed","title":"剧集6","author_name":"作者甲","referer":""}),
        ];
        let rest = build_initial_pending(&posts, "resume", false, true, "作者甲", &downloads);
        assert_eq!(ids(&rest), "4,5");
        assert!(rest.iter().all(|p| p.status == "pending"));

        let known: HashSet<String> = ["1", "2"].into_iter().map(String::from).collect();
        let missing = backfill_missing_posts(&posts, &known, "作者甲", true, &downloads);
        assert_eq!(ids(&missing), "4,5");
        let missing_all = backfill_missing_posts(&posts, &known, "作者甲", false, &[]);
        assert_eq!(ids(&missing_all), "3,4,5,6");
    }

    #[test]
    fn file_name_keys_ignore_extension_and_copy_suffix() {
        assert_eq!(
            normalize_file_name_key("剧集 01 (1).mp4"),
            normalize_progress_key("剧集 01")
        );
        assert_eq!(
            normalize_file_name_key("剧集 02_1712345678901.mp4"),
            normalize_progress_key("剧集 02")
        );
        assert_eq!(
            normalize_file_name_key("剧集 03.mp4"),
            normalize_progress_key("剧集 03")
        );
        assert_eq!(
            normalize_file_name_key("标题带点.2024.mp4"),
            normalize_progress_key("标题带点.2024")
        );
    }

    #[test]
    fn folder_file_marks_skip_existing_downloaded_files() {
        let dir = std::env::temp_dir().join(format!("ark-sub-files-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        for name in [
            "第1集.mp4",
            "第2集 (1).mp4",
            "第3集.mp4.part",
            "第4集.jpg",
            "第5集_1712345678901.mp4",
        ] {
            std::fs::write(dir.join(name), b"x").unwrap();
        }
        let long_title = "超长标题片段".repeat(12);
        let truncated: String = long_title.chars().take(50).collect();
        std::fs::write(dir.join(format!("{truncated}.mp4")), b"x").unwrap();
        std::fs::write(dir.join("第6集.mp4"), b"").unwrap();
        std::fs::write(dir.join("第7集.mp4"), b"x").unwrap();
        let mut active = HashSet::new();
        active.insert(dir.join("第7集.mp4"));

        let marks = collect_file_marks_in_dir(&dir, &normalize_progress_key("作者甲"), &active);
        let mk = |title: &str| SubPost {
            id: title.into(),
            url: String::new(),
            title: title.into(),
            date: String::new(),
            status: "pending".into(),
            task_id: String::new(),
            error: String::new(),
            finished_at: 0,
            task_snapshot: Value::Null,
        };
        let author = normalize_progress_key("作者甲");
        assert!(post_matches_downloaded(&mk("第1集"), &author, &marks));
        assert!(post_matches_downloaded(&mk("第2集"), &author, &marks));
        assert!(!post_matches_downloaded(&mk("第3集"), &author, &marks), ".part is not downloaded");
        assert!(!post_matches_downloaded(&mk("第4集"), &author, &marks), "non-video file ignored");
        assert!(post_matches_downloaded(&mk("第5集"), &author, &marks));
        assert!(!post_matches_downloaded(&mk("第6集"), &author, &marks), "empty file is not downloaded");
        assert!(!post_matches_downloaded(&mk("第7集"), &author, &marks), "active download output ignored");
        assert!(post_matches_downloaded(&mk(&long_title), &author, &marks), "truncated filename matches long title");
        assert!(!post_matches_downloaded(
            &mk("第1集"),
            &normalize_progress_key("别的作者"),
            &marks
        ));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn prune_downloaded_pending_removes_finished_and_folder_files() {
        let mut pending = vec![
            test_post("1", "pending", ""),
            test_post("2", "pending", ""),
            test_post("3", "pending", ""),
        ];
        let history = vec![test_post("1", "completed", "")];
        let marks = vec![DownloadedMark {
            title_key: normalize_progress_key("作品2"),
            author_key: normalize_progress_key("测试作者"),
            referer_key: String::new(),
            from_folder: true,
        }];
        let removed = prune_downloaded_pending(&mut pending, &history, "测试作者", &marks);
        assert_eq!(removed, 2);
        let ids: Vec<&str> = pending.iter().map(|p| p.id.as_str()).collect();
        assert_eq!(ids, vec!["3"]);
    }

    #[test]
    fn record_sort_defaults_persists_and_validates() {
        let dir = std::env::temp_dir().join(format!("ark-sub-sort-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let store = SubscriptionStore::new(dir.to_str().unwrap());
        assert_eq!(store.record_sort(), DEFAULT_RECORD_SORT);
        assert_eq!(store.record_sort(), "newest");
        assert_eq!(store.set_record_sort("oldest").unwrap(), "oldest");
        assert_eq!(store.set_record_sort("status").unwrap(), "status");
        assert!(store.set_record_sort("bad_sort").is_err());
        assert_eq!(store.set_record_sort("finished_desc").unwrap(), "finished_desc");
        let reopened = SubscriptionStore::new(dir.to_str().unwrap());
        assert_eq!(reopened.record_sort(), "finished_desc");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn remove_many_deletes_only_matching_subscriptions() {
        let dir = std::env::temp_dir().join(format!("ark-sub-rmmany-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let a = test_sub("a", false, None, vec![], vec![]);
        let b = test_sub("b", true, None, vec![], vec![]);
        std::fs::write(dir.join("subscriptions.json"), serde_json::to_vec(&vec![a, b]).unwrap()).unwrap();
        let store = SubscriptionStore::new(dir.to_str().unwrap());
        let removed = store.remove_many(&["a".into(), "missing".into()]);
        assert_eq!(removed.len(), 1);
        assert_eq!(removed[0].id, "a");
        assert!(store.get("a").is_none());
        assert!(store.get("b").is_some());
        let reopened = SubscriptionStore::new(dir.to_str().unwrap());
        assert!(reopened.get("a").is_none());
        assert!(reopened.get("b").is_some());
        let _ = std::fs::remove_dir_all(&dir);
    }
}
