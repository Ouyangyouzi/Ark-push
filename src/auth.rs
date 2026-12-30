use crate::state::StateStore;
use base64::Engine;
use parking_lot::RwLock;
use rand::RngCore;
use sha2::Sha256;
use std::collections::HashMap;
use std::sync::Arc;
use subtle::ConstantTimeEq;

pub const DEFAULT_USER: &str = "admin";
pub const DEFAULT_PASSWORD: &str = "admin";
pub const PBKDF2_ITERATIONS: u32 = 200_000;
pub const SESSION_TTL: i64 = 7 * 86400;
pub const MAX_SESSIONS: usize = 200;

pub const FAIL_LIMIT: usize = 0;
pub const FAIL_LOCK_SECONDS: i64 = 0;

const EXACT_ALLOW: &[&str] = &[
    "/",
    "/crawler-web",
    "/crawler-web/",
    "/player",
    "/native",
    "/health",
    "/api/health",
    "/api/push",
    "/api/litepan/offline",
    "/api/litepan/list",
    "/api/search",
    "/api/actors",
    "/api/match",
    "/api/actor/dirs",
    "/api/actor/profiles",
    "/api/actor/by-code",
    "/api/actor",
    "/api/play/stream",
    "/api/play/transcode",
    "/userscript",
    "/userscript/latest.user.js",
    "/emby-proxy",
    "/fnos-proxy",
];

const PREFIX_ALLOW: &[&str] = &[
    "/api/settings",
    "/api/auth/",
    "/api/public/share/",
    "/share/",
    "/api/ark/",
    "/api/crawler-web/",
    "/api/strm/play/",
    "/api/play/transcode/",
    "/emby-proxy/",
    "/fnos-proxy/",
    "/avatar/",
    "/plugins/sdk.js",
    "/cli/",
];

pub fn allowed_without_auth(path: &str) -> bool {
    EXACT_ALLOW.contains(&path) || PREFIX_ALLOW.iter().any(|p| path.starts_with(p))
}

fn hash_password(password: &str, salt: &[u8], iterations: u32) -> String {
    let mut dk = [0u8; 32];
    pbkdf2::pbkdf2_hmac::<Sha256>(password.as_bytes(), salt, iterations, &mut dk);
    format!(
        "pbkdf2${iterations}${}${}",
        hex::encode(salt),
        hex::encode(dk)
    )
}

mod hex {
    pub fn encode(bytes: impl AsRef<[u8]>) -> String {
        bytes
            .as_ref()
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect::<String>()
    }
    pub fn decode(s: &str) -> Option<Vec<u8>> {
        if s.len() % 2 != 0 {
            return None;
        }
        (0..s.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&s[i..i + 2], 16).ok())
            .collect()
    }
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct ApiKeyEntry {
    pub id: String,
    pub name: String,
    pub key: String,
    #[serde(default = "default_api_key_enabled")]
    pub enabled: bool,
    #[serde(default)]
    pub created_at: i64,
    #[serde(default)]
    pub last_used_at: i64,
}

fn default_api_key_enabled() -> bool {
    true
}

fn random_api_key_id() -> String {
    let mut buf = [0u8; 6];
    rand::rngs::OsRng.fill_bytes(&mut buf);
    format!(
        "key_{}",
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(buf)
    )
}

fn load_api_keys(state: &StateStore) -> Vec<ApiKeyEntry> {
    let mut keys: Vec<ApiKeyEntry> = state
        .get_setting("api_keys", serde_json::json!([]))
        .as_array()
        .map(|arr| {
            arr.iter()
                .filter_map(|v| serde_json::from_value::<ApiKeyEntry>(v.clone()).ok())
                .filter(|k| !k.key.trim().is_empty())
                .collect()
        })
        .unwrap_or_default();
    if keys.is_empty() {
        let legacy_key = state.get_str("api_key", "");
        if !legacy_key.trim().is_empty() {
            let created_at = state
                .get_setting("api_key_created_at", serde_json::json!(0))
                .as_i64()
                .unwrap_or(0);
            let last_used_at = state
                .get_setting("api_key_last_used_at", serde_json::json!(0))
                .as_i64()
                .unwrap_or(0);
            let enabled = state.get_bool("api_key_enabled", Some(true)).unwrap_or(true);
            keys.push(ApiKeyEntry {
                id: random_api_key_id(),
                name: "默认 API Key".to_string(),
                key: legacy_key.trim().to_string(),
                enabled,
                created_at,
                last_used_at,
            });
            if let Ok(raw) = serde_json::to_value(&keys) {
                state.set_setting("api_keys", raw);
            }
        }
    }
    keys
}

fn mask_api_key_value(key: &str) -> String {
    let chars: Vec<char> = key.chars().collect();
    if chars.len() > 14 {
        let head: String = chars[..8].iter().collect();
        let tail: String = chars[chars.len() - 4..].iter().collect();
        format!("{head}…{tail}")
    } else if !chars.is_empty() {
        "••••••••".to_string()
    } else {
        String::new()
    }
}

fn validate_custom_api_key(raw: &str) -> Result<String, String> {
    let key = raw.trim();
    let len = key.chars().count();
    if !(8..=128).contains(&len) {
        return Err("API Key 长度需在 8 ~ 128 个字符之间".into());
    }
    if !key.chars().all(|c| c.is_ascii_graphic()) {
        return Err("API Key 只能包含可见 ASCII 字符，不能有空格或中文".into());
    }
    Ok(key.to_string())
}

fn clean_api_key_name(raw: &str, existing: &[ApiKeyEntry]) -> String {
    let name = raw.trim();
    if name.is_empty() {
        format!("API Key {}", existing.len() + 1)
    } else {
        name.chars().take(64).collect()
    }
}

pub struct AuthStore {
    state: Arc<StateStore>,
    ttl: i64,
    sessions: RwLock<HashMap<String, i64>>,
    fails: RwLock<HashMap<String, Vec<i64>>>,
    locked_until: RwLock<HashMap<String, i64>>,
    api_keys: RwLock<Vec<ApiKeyEntry>>,
    api_key_last_persist: RwLock<i64>,
}

impl AuthStore {
    pub fn new(state: Arc<StateStore>) -> Self {
        let now = chrono::Utc::now().timestamp();
        let mut sessions = HashMap::new();
        if let Some(map) = state.get_setting("auth_sessions", serde_json::json!({})).as_object() {
            for (token, exp) in map {
                if let Some(exp) = exp.as_i64() {
                    if exp > now {
                        sessions.insert(token.clone(), exp);
                    }
                }
            }
        }
        let api_keys = load_api_keys(&state);
        let api_key_last_persist = api_keys
            .iter()
            .map(|k| k.last_used_at)
            .max()
            .unwrap_or(0);
        let store = Self {
            state,
            ttl: SESSION_TTL,
            sessions: RwLock::new(sessions),
            fails: RwLock::new(HashMap::new()),
            locked_until: RwLock::new(HashMap::new()),
            api_keys: RwLock::new(api_keys),
            api_key_last_persist: RwLock::new(api_key_last_persist),
        };
        if store.state.auth_creds().as_object().map(|m| m.is_empty()).unwrap_or(true) {
            let _ = store.state.set_auth_creds(Some(DEFAULT_USER), None);
        }
        store
    }

    pub fn username(&self) -> String {
        let u = self.state.get_str("auth_user", DEFAULT_USER);
        if u.is_empty() { DEFAULT_USER.to_string() } else { u }
    }

    fn stored_hash(&self) -> String {
        self.state.get_str("auth_password_hash", "")
    }

    pub fn using_default_password(&self) -> bool {
        self.stored_hash().is_empty()
    }

    pub fn verify(&self, username: &str, password: &str) -> bool {
        if username.trim() != self.username() {
            return false;
        }
        let stored = self.stored_hash();
        if stored.is_empty() {
            return constant_eq(password.as_bytes(), DEFAULT_PASSWORD.as_bytes());
        }
        let parts: Vec<&str> = stored.split('$').collect();
        if parts.len() != 4 || parts[0] != "pbkdf2" {
            return false;
        }
        let Ok(iters) = parts[1].parse::<u32>() else {
            return false;
        };
        let Some(salt) = hex::decode(parts[2]) else {
            return false;
        };
        let calc = hash_password(password, &salt, iters);
        constant_eq(calc.as_bytes(), stored.as_bytes())
    }

    pub fn verify_password(&self, password: &str) -> bool {
        self.verify(&self.username(), password)
    }

    fn new_token() -> String {
        let mut buf = [0u8; 32];
        rand::rngs::OsRng.fill_bytes(&mut buf);
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(buf)
    }

    pub fn issue_session(&self, ttl: Option<i64>) -> String {
        let token = Self::new_token();
        let exp = chrono::Utc::now().timestamp() + ttl.unwrap_or(self.ttl);
        {
            let mut sessions = self.sessions.write();
            sessions.insert(token.clone(), exp);
            Self::prune(&mut sessions);
        }
        self.persist();
        token
    }

    pub fn login(&self, username: &str, password: &str, ip: &str) -> Option<String> {
        let ip = if ip.is_empty() { "unknown" } else { ip };
        let now = chrono::Utc::now().timestamp();
        if self.locked_until.read().get(ip).copied().unwrap_or(0) > now {
            return None;
        }
        if !self.verify(username, password) {
            if FAIL_LIMIT > 0 {
                let mut fails = self.fails.write();
                let list = fails.entry(ip.to_string()).or_default();
                list.retain(|t| now - *t < 300);
                list.push(now);
                if list.len() >= FAIL_LIMIT {
                    self.locked_until
                        .write()
                        .insert(ip.to_string(), now + FAIL_LOCK_SECONDS);
                    fails.insert(ip.to_string(), Vec::new());
                }
            }
            return None;
        }
        self.fails.write().remove(ip);
        self.locked_until.write().remove(ip);
        Some(self.issue_session(None))
    }

    pub fn logout(&self, token: &str) {
        self.sessions.write().remove(token);
        self.persist();
    }

    pub fn check(&self, token: Option<&str>) -> bool {
        let Some(token) = token.filter(|t| !t.is_empty()) else {
            return false;
        };
        let now = chrono::Utc::now().timestamp();
        let mut sessions = self.sessions.write();
        match sessions.get(token) {
            Some(exp) if *exp >= now => true,
            Some(_) => {
                sessions.remove(token);
                drop(sessions);
                self.persist();
                false
            }
            None => false,
        }
    }

    // ---------------------------------------------------------------- API Key
    pub fn first_api_key_id(&self) -> Option<String> {
        self.api_keys.read().first().map(|k| k.id.clone())
    }

    fn persist_api_keys(&self) {
        let snapshot = self.api_keys.read().clone();
        let mut patch = serde_json::Map::new();
        patch.insert(
            "api_keys".into(),
            serde_json::to_value(&snapshot).unwrap_or(serde_json::json!([])),
        );
        // 兼容旧版本读取的单 Key 字段。
        if let Some(first) = snapshot.first() {
            patch.insert(
                "api_key".into(),
                serde_json::Value::String(first.key.clone()),
            );
            patch.insert(
                "api_key_enabled".into(),
                serde_json::Value::Bool(first.enabled),
            );
            patch.insert(
                "api_key_created_at".into(),
                serde_json::json!(first.created_at),
            );
            patch.insert(
                "api_key_last_used_at".into(),
                serde_json::json!(first.last_used_at),
            );
        } else {
            patch.insert("api_key".into(), serde_json::Value::String(String::new()));
            patch.insert("api_key_enabled".into(), serde_json::Value::Bool(false));
            patch.insert("api_key_created_at".into(), serde_json::json!(0));
            patch.insert("api_key_last_used_at".into(), serde_json::json!(0));
        }
        self.state.set_settings(patch);
    }

    pub fn reload_api_keys(&self) {
        let keys = load_api_keys(&self.state);
        *self.api_key_last_persist.write() = keys.iter().map(|k| k.last_used_at).max().unwrap_or(0);
        *self.api_keys.write() = keys;
    }

    pub fn check_api_key(&self, key: Option<&str>) -> bool {
        let Some(key) = key.map(str::trim).filter(|s| !s.is_empty()) else {
            return false;
        };
        let now = chrono::Utc::now().timestamp();
        let matched = {
            let mut keys = self.api_keys.write();
            let mut hit = false;
            for entry in keys.iter_mut() {
                if entry.enabled
                    && !entry.key.is_empty()
                    && constant_eq(key.as_bytes(), entry.key.as_bytes())
                {
                    entry.last_used_at = now;
                    hit = true;
                    break;
                }
            }
            hit
        };
        if matched {
            let mut last = self.api_key_last_persist.write();
            if now - *last >= 30 {
                *last = now;
                drop(last);
                self.persist_api_keys();
            }
        }
        matched
    }

    pub fn create_api_key(&self, name: &str, custom_key: Option<&str>) -> Result<serde_json::Value, String> {
        let key = match custom_key.map(str::trim).filter(|s| !s.is_empty()) {
            Some(raw) => validate_custom_api_key(raw)?,
            None => {
                let mut buf = [0u8; 32];
                rand::rngs::OsRng.fill_bytes(&mut buf);
                format!(
                    "ark_{}",
                    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(buf)
                )
            }
        };
        let mut keys = self.api_keys.write();
        if keys.iter().any(|k| k.key == key) {
            return Err("该 API Key 已存在，请更换自定义 Key".into());
        }
        let entry = ApiKeyEntry {
            id: random_api_key_id(),
            name: clean_api_key_name(name, &keys),
            key,
            enabled: true,
            created_at: chrono::Utc::now().timestamp(),
            last_used_at: 0,
        };
        keys.push(entry);
        drop(keys);
        self.persist_api_keys();
        Ok(self.api_key_info())
    }

    pub fn update_api_key(
        &self,
        id: &str,
        name: Option<&str>,
        key: Option<&str>,
        enabled: Option<bool>,
    ) -> Result<serde_json::Value, String> {
        let id = id.trim();
        let mut keys = self.api_keys.write();
        let Some(idx) = keys.iter().position(|k| k.id == id) else {
            return Err("API Key 不存在".into());
        };
        if let Some(name) = name {
            let trimmed = name.trim();
            if !trimmed.is_empty() {
                keys[idx].name = trimmed.chars().take(64).collect();
            }
        }
        if let Some(raw) = key {
            let trimmed = raw.trim();
            if !trimmed.is_empty() {
                let new_key = validate_custom_api_key(trimmed)?;
                if keys.iter().enumerate().any(|(i, k)| i != idx && k.key == new_key) {
                    return Err("该 API Key 已存在，请更换自定义 Key".into());
                }
                keys[idx].key = new_key;
            }
        }
        if let Some(enabled) = enabled {
            keys[idx].enabled = enabled;
        }
        drop(keys);
        self.persist_api_keys();
        Ok(self.api_key_info())
    }

    pub fn delete_api_key_by_id(&self, id: &str) -> Result<serde_json::Value, String> {
        let id = id.trim();
        {
            let mut keys = self.api_keys.write();
            let before = keys.len();
            keys.retain(|k| k.id != id);
            if keys.len() == before {
                return Err("API Key 不存在".into());
            }
        }
        self.persist_api_keys();
        Ok(self.api_key_info())
    }

    pub fn delete_all_api_keys(&self) {
        self.api_keys.write().clear();
        self.persist_api_keys();
    }

    pub fn api_key_info(&self) -> serde_json::Value {
        let entries = self.api_keys.read().clone();
        let keys: Vec<serde_json::Value> = entries
            .iter()
            .map(|k| {
                serde_json::json!({
                    "id": k.id,
                    "name": k.name,
                    "key": k.key,
                    "masked": mask_api_key_value(&k.key),
                    "enabled": k.enabled,
                    "created_at": k.created_at,
                    "last_used_at": k.last_used_at,
                })
            })
            .collect();
        let first = entries.first();
        serde_json::json!({
            "ok": true,
            "exists": !entries.is_empty(),
            "enabled": entries.iter().any(|k| k.enabled),
            "count": entries.len(),
            "key": first.map(|k| k.key.clone()).unwrap_or_default(),
            "masked": first.map(|k| mask_api_key_value(&k.key)).unwrap_or_default(),
            "created_at": first.map(|k| k.created_at).unwrap_or(0),
            "last_used_at": first.map(|k| k.last_used_at).unwrap_or(0),
            "keys": keys,
        })
    }

    fn new_cli_key_value() -> String {
        let mut buf = [0u8; 32];
        rand::rngs::OsRng.fill_bytes(&mut buf);
        format!(
            "arkcli_{}",
            base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(buf)
        )
    }

    pub fn ensure_cli_key(&self) -> String {
        let existing = self.state.get_str("cli_key", "");
        let existing = existing.trim();
        if !existing.is_empty() {
            return existing.to_string();
        }
        let key = Self::new_cli_key_value();
        let now = chrono::Utc::now().timestamp();
        self.state.set_setting("cli_key", serde_json::json!(key));
        self.state
            .set_setting("cli_key_created_at", serde_json::json!(now));
        key
    }

    pub fn cli_key_info(&self) -> serde_json::Value {
        let key = self.ensure_cli_key();
        let created_at = self.state.get_setting("cli_key_created_at", serde_json::json!(0));
        serde_json::json!({
            "ok": true,
            "key": key,
            "masked": mask_api_key_value(&key),
            "created_at": created_at,
            "enabled": self.state.get_bool("cli_enabled", Some(true)).unwrap_or(true),
            "source": "cli",
        })
    }

    pub fn reset_cli_key(&self) -> serde_json::Value {
        let key = Self::new_cli_key_value();
        let now = chrono::Utc::now().timestamp();
        self.state.set_setting("cli_key", serde_json::json!(key));
        self.state
            .set_setting("cli_key_created_at", serde_json::json!(now));
        self.cli_key_info()
    }

    pub fn set_cli_key(&self, raw: &str) -> Result<serde_json::Value, String> {
        let key = raw.trim();
        if key.len() < 8 || key.len() > 128 {
            return Err("CLI Key 长度需为 8-128 个字符".into());
        }
        if key.chars().any(|c| c.is_whitespace() || !c.is_ascii_graphic()) {
            return Err("CLI Key 只能包含可见 ASCII 字符，不能包含空格".into());
        }
        let now = chrono::Utc::now().timestamp();
        self.state.set_setting("cli_key", serde_json::json!(key));
        self.state
            .set_setting("cli_key_created_at", serde_json::json!(now));
        Ok(self.cli_key_info())
    }

    pub fn check_cli_key(&self, key: Option<&str>) -> bool {
        let Some(k) = key.map(str::trim).filter(|s| !s.is_empty()) else {
            return false;
        };
        let stored = self.state.get_str("cli_key", "");
        let stored = stored.trim();
        if stored.is_empty() || stored.len() != k.len() {
            return false;
        }
        bool::from(stored.as_bytes().ct_eq(k.as_bytes()))
    }

    pub fn locked_remaining(&self, ip: &str) -> i64 {
        let now = chrono::Utc::now().timestamp();
        (self
            .locked_until
            .read()
            .get(if ip.is_empty() { "unknown" } else { ip })
            .copied()
            .unwrap_or(0)
            - now)
            .max(0)
    }

    pub fn set_credentials(&self, username: Option<&str>, password: Option<&str>) {
        let mut patch = serde_json::Map::new();
        if let Some(user) = username.map(str::trim).filter(|s| !s.is_empty()) {
            patch.insert("auth_user".into(), serde_json::Value::String(user.to_string()));
        }
        let mut new_hash = None;
        if let Some(pwd) = password.filter(|s| !s.is_empty()) {
            let mut salt = [0u8; 16];
            rand::rngs::OsRng.fill_bytes(&mut salt);
            let h = hash_password(pwd, &salt, PBKDF2_ITERATIONS);
            patch.insert(
                "auth_password_hash".into(),
                serde_json::Value::String(h.clone()),
            );
            new_hash = Some(h);
        }
        if patch.is_empty() {
            return;
        }
        self.state.set_settings(patch);
        let _ = self.state.set_auth_creds(username, new_hash.as_deref());
        self.sessions.write().clear();
        self.fails.write().clear();
        self.locked_until.write().clear();
        self.persist();
    }

    fn prune(sessions: &mut HashMap<String, i64>) {
        let now = chrono::Utc::now().timestamp();
        sessions.retain(|_, exp| *exp > now);
        if sessions.len() > MAX_SESSIONS {
            let mut items: Vec<(String, i64)> = sessions.drain().collect();
            items.sort_by_key(|(_, exp)| -(*exp));
            items.truncate(MAX_SESSIONS);
            sessions.extend(items);
        }
    }

    fn persist(&self) {
        let map = self.sessions.read().clone();
        let value = serde_json::to_value(map).unwrap_or_else(|_| serde_json::json!({}));
        self.state.set_setting("auth_sessions", value);
    }
}

fn constant_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    a.ct_eq(b).into()
}

pub fn cookie_token(cookie_header: Option<&str>) -> Option<String> {
    let raw = cookie_header?;
    for part in raw.split(';') {
        let Some((k, v)) = part.trim().split_once('=') else {
            continue;
        };
        if k == "lps_session" && !v.trim().is_empty() {
            return Some(v.trim().to_string());
        }
    }
    None
}

pub fn api_key_from_headers(
    headers: &axum::http::HeaderMap,
    query_key: Option<&str>,
) -> Option<String> {
    if let Some(k) = headers
        .get("X-API-Key")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        return Some(k.to_string());
    }
    if let Some(raw) = headers
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
    {
        if let Some(prefix) = raw.get(..7) {
            if prefix.eq_ignore_ascii_case("bearer ") {
                let token = raw[7..].trim();
                if !token.is_empty() {
                    return Some(token.to_string());
                }
            }
        }
    }
    query_key
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

pub fn token_from_headers(headers: &axum::http::HeaderMap, query_token: Option<&str>) -> Option<String> {
    if let Some(tok) = headers
        .get("X-Auth-Token")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        return Some(tok.to_string());
    }
    if let Some(tok) = headers
        .get(axum::http::header::COOKIE)
        .and_then(|v| v.to_str().ok())
        .and_then(|h| cookie_token(Some(h)))
    {
        return Some(tok);
    }
    query_token
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}
