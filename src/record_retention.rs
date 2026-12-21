use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

pub const DEFAULT_MODE: &str = "global";
pub const DEFAULT_LIMIT: usize = 50;
pub const MIN_LIMIT: usize = 1;
pub const MAX_LIMIT: usize = 1000;

fn default_mode() -> String {
    DEFAULT_MODE.to_string()
}

fn default_limit() -> usize {
    DEFAULT_LIMIT
}

/// 下载记录自动清理设置。
/// - global: 全部记录合计最多保留最近 `limit` 条
/// - per_user: 每个用户（M3U8 按作者，订阅记录按作者订阅）最多保留最近 `limit` 条
/// - off: 不自动清理
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RecordRetention {
    #[serde(default = "default_mode")]
    pub mode: String,
    #[serde(default = "default_limit")]
    pub limit: usize,
}

impl Default for RecordRetention {
    fn default() -> Self {
        Self {
            mode: DEFAULT_MODE.to_string(),
            limit: DEFAULT_LIMIT,
        }
    }
}

pub fn normalize_mode(raw: &str) -> Option<&'static str> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "global" | "all" | "total" | "全局" => Some("global"),
        "per_user" | "per-user" | "user" | "author" | "per_author" | "per-author"
        | "按用户" | "按作者" => Some("per_user"),
        "off" | "none" | "disabled" | "close" | "关闭" | "不清理" => Some("off"),
        _ => None,
    }
}

fn parse_limit(raw: &Value) -> Result<usize, String> {
    let n = raw
        .as_u64()
        .or_else(|| raw.as_i64().and_then(|v| u64::try_from(v).ok()))
        .or_else(|| {
            raw.as_str()
                .and_then(|s| s.trim().parse::<u64>().ok())
        })
        .unwrap_or(0) as usize;
    if !(MIN_LIMIT..=MAX_LIMIT).contains(&n) {
        return Err(format!("保留条数需在 {MIN_LIMIT} ~ {MAX_LIMIT} 之间"));
    }
    Ok(n)
}

impl RecordRetention {
    pub fn normalized(mut self) -> Self {
        self.mode = normalize_mode(&self.mode)
            .unwrap_or(DEFAULT_MODE)
            .to_string();
        self.limit = self.limit.clamp(MIN_LIMIT, MAX_LIMIT);
        self
    }

    pub fn is_off(&self) -> bool {
        self.mode == "off"
    }

    pub fn summary(&self) -> String {
        match self.mode.as_str() {
            "off" => "不自动清理".to_string(),
            "per_user" => format!("按用户保留最近 {} 条", self.limit),
            _ => format!("全局保留最近 {} 条", self.limit),
        }
    }

    pub fn to_value(&self) -> Value {
        json!({"mode": self.mode, "limit": self.limit})
    }

    pub fn from_value(raw: &Value) -> Result<Self, String> {
        match raw {
            Value::Null => Ok(Self::default()),
            Value::Object(obj) => {
                let mode_raw = obj
                    .get("mode")
                    .or_else(|| obj.get("record_mode"))
                    .and_then(Value::as_str)
                    .unwrap_or(DEFAULT_MODE);
                let mode = normalize_mode(mode_raw)
                    .ok_or_else(|| "记录清理模式仅支持 global / per_user / off".to_string())?;
                let limit = match obj.get("limit").or_else(|| obj.get("record_limit")) {
                    Some(v) => parse_limit(v)?,
                    None => DEFAULT_LIMIT,
                };
                Ok(Self {
                    mode: mode.to_string(),
                    limit,
                })
            }
            _ => Err("记录清理设置格式无效".into()),
        }
    }
}

/// 从设置接口请求体中解析记录清理设置。
/// 兼容 `{"record_retention":{"mode":"global","limit":20}}` 以及
/// `{"record_mode":"per_user","record_limit":20}` 两种写法。
pub fn parse_retention_update(v: &Value) -> Result<Option<RecordRetention>, String> {
    for key in ["record_retention", "records_retention", "retention"] {
        if let Some(raw) = v.get(key) {
            if raw.is_null() {
                return Ok(Some(RecordRetention::default()));
            }
            return RecordRetention::from_value(raw).map(Some);
        }
    }
    let mode_raw = v
        .get("record_mode")
        .or_else(|| v.get("record_keep_mode"))
        .or_else(|| v.get("retention_mode"));
    let limit_raw = v
        .get("record_limit")
        .or_else(|| v.get("record_keep_limit"))
        .or_else(|| v.get("retention_limit"));
    if mode_raw.is_none() && limit_raw.is_none() {
        return Ok(None);
    }
    let mut obj = serde_json::Map::new();
    if let Some(m) = mode_raw {
        obj.insert("mode".into(), m.clone());
    }
    if let Some(l) = limit_raw {
        obj.insert("limit".into(), l.clone());
    }
    RecordRetention::from_value(&Value::Object(obj)).map(Some)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_is_global_50() {
        let r = RecordRetention::default();
        assert_eq!(r.mode, "global");
        assert_eq!(r.limit, 50);
    }

    #[test]
    fn parses_nested_and_flat_settings() {
        let r = parse_retention_update(&json!({"record_retention": {"mode": "per_user", "limit": 20}}))
            .unwrap()
            .unwrap();
        assert_eq!(r.mode, "per_user");
        assert_eq!(r.limit, 20);

        let flat = parse_retention_update(&json!({"record_mode": "global", "record_limit": "100"}))
            .unwrap()
            .unwrap();
        assert_eq!(flat.mode, "global");
        assert_eq!(flat.limit, 100);

        assert!(parse_retention_update(&json!({"concurrency": 4})).unwrap().is_none());
        assert!(parse_retention_update(&json!({"record_retention": {"mode": "global", "limit": 0}})).is_err());
        assert!(parse_retention_update(&json!({"record_retention": {"mode": "weird", "limit": 20}})).is_err());
    }
}
