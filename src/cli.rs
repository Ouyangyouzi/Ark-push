use crate::auth::api_key_from_headers;
use crate::server::AppState;
use axum::body::Bytes;
use axum::extract::{OriginalUri, State};
use axum::http::{header, HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde_json::{json, Map, Value};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

const CLI_SCRIPT: &str = include_str!("../ui/ark-cli.sh");

pub fn cli_enabled(st: &AppState) -> bool {
    st.state.get_bool("cli_enabled", Some(true)).unwrap_or(true)
}

pub fn command_entries() -> Vec<Value> {
    vec![
        json!({"name":"help","usage":"help","description":"显示全部 CLI 命令与用法"}),
        json!({"name":"status","usage":"status","description":"读取仪表盘运行概况（存储池、索引、演员、待处理、STRM、反代、运行时）"}),
        json!({"name":"stats","usage":"stats","description":"读取状态 / 索引 / 待处理统计"}),
        json!({"name":"api","usage":"api <METHOD> <PATH> [JSON_BODY]","description":"调用任意 Ark-push 内部 API（完整权限，如 api GET /api/settings、api POST /api/settings '{\"theme_color\":\"teal\"}'）"}),
        json!({"name":"accounts","usage":"accounts","description":"列出存储池账号、本地硬盘与 LitePan 账号"}),
        json!({"name":"browse","usage":"browse <account_id> [path] [--parent-id ID] [--fresh] [--limit N]","description":"浏览存储池目录（-2 本地硬盘，-1 原生 115，>0 网盘账号）"}),
        json!({"name":"search","usage":"search <关键词> [--limit N] [--offset N] [--filter JSON] [--sort JSON]","description":"搜索媒体索引"}),
        json!({"name":"push","usage":"push <url...> [--account ID] [--path DIR] [--parent-id ID]","description":"提交离线下载 / 云推送任务"}),
        json!({"name":"jobs","usage":"jobs [id]","description":"查看最近推送任务列表或单个任务详情"}),
        json!({"name":"offline-tasks","usage":"offline-tasks","description":"查看网盘离线下载任务"}),
        json!({"name":"pending","usage":"pending","description":"查看待处理记录"}),
        json!({"name":"actors","usage":"actors [关键词] [--limit N] [--offset N]","description":"列出演员及作品/下载/推送统计"}),
        json!({"name":"ranking","usage":"ranking [--limit N]","description":"查看演员热度排行榜"}),
        json!({"name":"shares","usage":"shares","description":"列出全部公开分享记录"}),
        json!({"name":"share-create","usage":"share-create --account ID --item-id ID --name NAME [--path P] [--dir] [--forever] [--expires SEC] [--code CODE] [--max-downloads N]","description":"创建分享链接"}),
        json!({"name":"share-delete","usage":"share-delete <id>","description":"删除分享记录并使链接失效"}),
        json!({"name":"strm","usage":"strm [status|tasks|run <id>|toggle <id>|generate]","description":"查看或操作 STRM 状态与任务"}),
        json!({"name":"downloader","usage":"downloader [tasks|settings|get <id>|cancel <id>|delete <id>]","description":"查看或操作 M3U8/下载器任务"}),
        json!({"name":"subscriptions","usage":"subscriptions [list|start <id>|stop <id>|toggle <id>|check <id>]","description":"查看或操作订阅任务"}),
        json!({"name":"sync","usage":"sync [--full]","description":"触发 STRM 同步 / 索引"}),
        json!({"name":"settings","usage":"settings","description":"读取全部设置"}),
        json!({"name":"settings-set","usage":"settings-set <key> <value>","description":"修改设置项（value 可为 JSON 或普通字符串，等价 api POST /api/settings）"}),
    ]
}

fn help_text() -> String {
    let mut out = String::from("Ark-push CLI 命令列表\n=====================\n");
    for item in command_entries() {
        let usage = item.get("usage").and_then(Value::as_str).unwrap_or("");
        let desc = item.get("description").and_then(Value::as_str).unwrap_or("");
        out.push_str(&format!("  {usage}\n      {desc}\n"));
    }
    out.push_str("\n提示：api 命令可调用任意 /api/... 接口，拥有完整管理权限；未知需求可直接使用 api。\n");
    out
}

pub async fn cli_info(State(st): State<Arc<AppState>>) -> Response {
    (
        StatusCode::OK,
        Json(json!({
            "ok": true,
            "enabled": cli_enabled(&st),
            "endpoint": "/api/cli",
            "script_path": "/cli/ark-cli.sh",
            "auth": "X-API-Key / Authorization: Bearer / ?api_key=",
            "version": env!("CARGO_PKG_VERSION"),
            "commands": command_entries(),
        })),
    )
        .into_response()
}

fn cli_session_ok(st: &AppState, headers: &HeaderMap) -> bool {
    let token = crate::auth::token_from_headers(headers, None);
    st.auth.check(token.as_deref())
}

fn cli_key_unauth() -> Response {
    (
        StatusCode::UNAUTHORIZED,
        Json(json!({"ok": false, "error": "未登录或会话已过期", "login_required": true})),
    )
        .into_response()
}

pub async fn cli_key_get(State(st): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    if !cli_session_ok(&st, &headers) {
        return cli_key_unauth();
    }
    (StatusCode::OK, Json(st.auth.cli_key_info())).into_response()
}

pub async fn cli_key_post(
    State(st): State<Arc<AppState>>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    if !cli_session_ok(&st, &headers) {
        return cli_key_unauth();
    }
    let raw = String::from_utf8_lossy(&body).to_string();
    let v: Value = match serde_json::from_str(&raw) {
        Ok(v) => v,
        Err(e) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({"ok": false, "error": format!("JSON 解析失败：{e}")})),
            )
                .into_response()
        }
    };
    let action = v.get("action").and_then(Value::as_str).unwrap_or("").to_lowercase();
    match action.as_str() {
        "reset" | "generate" => (StatusCode::OK, Json(st.auth.reset_cli_key())).into_response(),
        "set" | "save" => {
            let key = v.get("key").and_then(Value::as_str).unwrap_or("");
            match st.auth.set_cli_key(key) {
                Ok(info) => (StatusCode::OK, Json(info)).into_response(),
                Err(e) => (
                    StatusCode::BAD_REQUEST,
                    Json(json!({"ok": false, "error": e})),
                )
                    .into_response(),
            }
        }
        _ => (
            StatusCode::BAD_REQUEST,
            Json(json!({"ok": false, "error": "action 仅支持 set / reset"})),
        )
            .into_response(),
    }
}

pub async fn cli_script() -> Response {
    let mut resp = Response::new(axum::body::Body::from(CLI_SCRIPT));
    *resp.status_mut() = StatusCode::OK;
    resp.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/x-shellscript; charset=utf-8"),
    );
    resp.headers_mut().insert(
        header::CONTENT_DISPOSITION,
        HeaderValue::from_static("inline; filename=\"ark-cli.sh\""),
    );
    resp
}

enum CliFail {
    Bad(String),
    Api(String),
}

impl From<String> for CliFail {
    fn from(value: String) -> Self {
        CliFail::Api(value)
    }
}

struct CliResponse {
    output: String,
    result: Option<Value>,
}

fn ok_response(res: CliResponse) -> CliResponse {
    res
}

fn json_cli_response(res: CliResponse) -> Value {
    let mut obj = Map::new();
    obj.insert("ok".into(), json!(true));
    obj.insert("output".into(), json!(res.output));
    if let Some(v) = res.result {
        obj.insert("result".into(), v);
    }
    Value::Object(obj)
}

fn pretty(value: &Value) -> String {
    serde_json::to_string_pretty(value).unwrap_or_else(|_| value.to_string())
}

fn text_fail(status: StatusCode, msg: &str) -> Response {
    let mut resp = Response::new(axum::body::Body::from(format!("错误：{msg}\n")));
    *resp.status_mut() = status;
    resp.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/plain; charset=utf-8"),
    );
    resp
}

fn json_fail(status: StatusCode, msg: &str) -> Response {
    (status, Json(json!({"ok": false, "error": msg}))).into_response()
}

pub async fn cli_handler(
    State(st): State<Arc<AppState>>,
    headers: HeaderMap,
    uri: OriginalUri,
    body: Bytes,
) -> Response {
    if !cli_enabled(&st) {
        return text_fail(
            StatusCode::FORBIDDEN,
            "CLI 服务已关闭，请在「增强功能 → CLI」中启用",
        );
    }
    let ct = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_lowercase();
    let want_json = ct.contains("application/json");
    let raw = String::from_utf8_lossy(&body).to_string();
    let command_line = if want_json {
        let parsed: Value = match serde_json::from_str(&raw) {
            Ok(v) => v,
            Err(e) => {
                let msg = format!("JSON 解析失败：{e}");
                return if want_json {
                    json_fail(StatusCode::BAD_REQUEST, &msg)
                } else {
                    text_fail(StatusCode::BAD_REQUEST, &msg)
                };
            }
        };
        if let Some(cmd) = parsed.get("command").and_then(Value::as_str) {
            cmd.to_string()
        } else if let Some(arr) = parsed.get("argv").and_then(Value::as_array) {
            arr.iter()
                .filter_map(Value::as_str)
                .collect::<Vec<_>>()
                .join(" ")
        } else {
            let msg = "缺少 command 字段（或使用 argv 数组）".to_string();
            return json_fail(StatusCode::BAD_REQUEST, &msg);
        }
    } else {
        raw
    };
    let line = command_line.trim().to_string();
    if line.is_empty() {
        let msg = "请输入命令；使用 help 查看全部命令";
        return if want_json {
            json_fail(StatusCode::BAD_REQUEST, msg)
        } else {
            text_fail(StatusCode::BAD_REQUEST, msg)
        };
    }
    let gw = Gateway::new(&st, &headers, &uri);
    match run_command(&st, &gw, &line).await {
        Ok(res) => {
            if want_json {
                (StatusCode::OK, Json(json_cli_response(res))).into_response()
            } else {
                let mut resp = Response::new(axum::body::Body::from(format!("{}\n", res.output)));
                *resp.status_mut() = StatusCode::OK;
                resp.headers_mut().insert(
                    header::CONTENT_TYPE,
                    HeaderValue::from_static("text/plain; charset=utf-8"),
                );
                resp
            }
        }
        Err(CliFail::Bad(msg)) => {
            if want_json {
                json_fail(StatusCode::BAD_REQUEST, &msg)
            } else {
                text_fail(StatusCode::BAD_REQUEST, &msg)
            }
        }
        Err(CliFail::Api(msg)) => {
            if want_json {
                json_fail(StatusCode::BAD_GATEWAY, &msg)
            } else {
                text_fail(StatusCode::BAD_GATEWAY, &msg)
            }
        }
    }
}

struct Gateway {
    base: String,
    key: Option<String>,
    cookie: Option<String>,
    http: reqwest::Client,
}

impl Gateway {
    fn new(st: &Arc<AppState>, headers: &HeaderMap, uri: &OriginalUri) -> Self {
        let port = if st.cfg.http_port == 0 {
            5866
        } else {
            st.cfg.http_port
        };
        let query_key = uri.0.query().and_then(|q| {
            url::form_urlencoded::parse(q.as_bytes())
                .find(|(k, _)| k == "api_key")
                .map(|(_, v)| v.into_owned())
        });
        let key = api_key_from_headers(headers, query_key.as_deref());
        let cookie = headers
            .get(header::COOKIE)
            .and_then(|v| v.to_str().ok())
            .map(str::to_string);
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(120))
            .connect_timeout(Duration::from_secs(5))
            .no_proxy()
            .build()
            .unwrap_or_else(|_| reqwest::Client::new());
        Self {
            base: format!("http://127.0.0.1:{port}"),
            key,
            cookie,
            http,
        }
    }

    async fn request(
        &self,
        method: reqwest::Method,
        path: &str,
        body: Option<&Value>,
    ) -> Result<Value, String> {
        let url = format!("{}{}", self.base, path);
        let mut req = self.http.request(method, &url);
        if let Some(k) = &self.key {
            req = req.header("X-API-Key", k);
        }
        if let Some(c) = &self.cookie {
            req = req.header(header::COOKIE, c);
        }
        if let Some(b) = body {
            req = req.json(b);
        }
        let resp = req
            .send()
            .await
            .map_err(|e| format!("调用 Ark-push 接口失败：{e}"))?;
        let status = resp.status();
        let text = resp.text().await.unwrap_or_default();
        let val: Value = serde_json::from_str(&text).unwrap_or_else(|_| {
            json!({"ok": false, "error": text.chars().take(400).collect::<String>()})
        });
        if !status.is_success() || val.get("ok").and_then(Value::as_bool) == Some(false) {
            let err = val
                .get("error")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
                .unwrap_or_else(|| format!("Ark-push 接口返回 HTTP {}", status.as_u16()));
            return Err(err);
        }
        Ok(val)
    }

    async fn get(&self, path: &str) -> Result<Value, String> {
        self.request(reqwest::Method::GET, path, None).await
    }

    async fn post(&self, path: &str, body: &Value) -> Result<Value, String> {
        self.request(reqwest::Method::POST, path, Some(body)).await
    }

    async fn delete(&self, path: &str) -> Result<Value, String> {
        self.request(reqwest::Method::DELETE, path, None).await
    }
}

fn take_token(input: &str) -> Option<(String, &str)> {
    let trimmed = input.trim_start();
    if trimmed.is_empty() {
        return None;
    }
    let end = trimmed
        .find(|c: char| c.is_whitespace())
        .unwrap_or(trimmed.len());
    let token = trimmed[..end].to_string();
    let rest = trimmed[end..].trim_start();
    Some((token, rest))
}

fn take_token_owned(input: &str) -> Result<(String, String), CliFail> {
    let Some((tok, rest)) = take_token(input) else {
        return Err(CliFail::Bad("缺少参数".into()));
    };
    Ok((tok, rest.to_string()))
}

fn shell_split(input: &str) -> Result<Vec<String>, String> {
    let mut out = Vec::new();
    let mut cur = String::new();
    let mut has = false;
    let mut chars = input.chars().peekable();
    let mut quote: Option<char> = None;
    while let Some(c) = chars.next() {
        match quote {
            Some(q) => {
                if c == q {
                    quote = None;
                } else if c == '\\' && q == '"' {
                    if let Some(n) = chars.next() {
                        cur.push(n);
                    }
                } else {
                    cur.push(c);
                }
            }
            None => {
                if c.is_whitespace() {
                    if has {
                        out.push(std::mem::take(&mut cur));
                        has = false;
                    }
                } else if c == '\'' || c == '"' {
                    quote = Some(c);
                    has = true;
                } else if c == '\\' {
                    if let Some(n) = chars.next() {
                        cur.push(n);
                        has = true;
                    }
                } else {
                    cur.push(c);
                    has = true;
                }
            }
        }
    }
    if quote.is_some() {
        return Err("引号未闭合".into());
    }
    if has {
        out.push(cur);
    }
    Ok(out)
}

fn split_flags(rest: &str) -> Result<(Vec<String>, HashMap<String, String>), String> {
    let tokens = shell_split(rest)?;
    let mut pos = Vec::new();
    let mut flags = HashMap::new();
    let mut i = 0;
    while i < tokens.len() {
        let t = &tokens[i];
        if let Some(body) = t.strip_prefix("--") {
            if let Some((k, v)) = body.split_once('=') {
                flags.insert(k.to_lowercase(), v.to_string());
            } else {
                let key = body.to_lowercase();
                let next = tokens.get(i + 1);
                match next {
                    Some(v) if !v.starts_with("--") => {
                        flags.insert(key, v.clone());
                        i += 1;
                    }
                    _ => {
                        flags.insert(key, "true".into());
                    }
                }
            }
        } else {
            pos.push(t.clone());
        }
        i += 1;
    }
    Ok((pos, flags))
}

fn flag_str(flags: &HashMap<String, String>, key: &str) -> Option<String> {
    flags
        .get(key)
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

fn flag_i64(flags: &HashMap<String, String>, key: &str) -> Option<i64> {
    flags.get(key).and_then(|v| v.trim().parse::<i64>().ok())
}

fn flag_bool(flags: &HashMap<String, String>, key: &str) -> bool {
    flags.get(key).map(|v| v == "true" || v == "1" || v == "yes").unwrap_or(false)
}

async fn run_command(st: &Arc<AppState>, gw: &Gateway, line: &str) -> Result<CliResponse, CliFail> {
    let Some((cmd, rest)) = take_token(line) else {
        return Err(CliFail::Bad("请输入命令；使用 help 查看全部命令".into()));
    };
    let cmd = cmd.to_lowercase();
    match cmd.as_str() {
        "help" | "--help" | "-h" | "?" => Ok(CliResponse {
            output: help_text(),
            result: Some(json!({"commands": command_entries()})),
        }),
        "status" | "dashboard" => {
            let v = gw.get("/api/dashboard").await?;
            Ok(CliResponse {
                output: pretty(&v),
                result: Some(v),
            })
        }
        "stats" => {
            let v = gw.get("/api/stats").await?;
            Ok(CliResponse {
                output: pretty(&v),
                result: Some(v),
            })
        }
        "api" => {
            let (method_raw, r1) = take_token_owned(rest)?;
            let (path, body_raw) = take_token_owned(&r1)?;
            let method = method_raw.to_uppercase();
            let m = match method.as_str() {
                "GET" => reqwest::Method::GET,
                "POST" => reqwest::Method::POST,
                "PUT" => reqwest::Method::PUT,
                "DELETE" => reqwest::Method::DELETE,
                "PATCH" => reqwest::Method::PATCH,
                "HEAD" => reqwest::Method::HEAD,
                _ => {
                    return Err(CliFail::Bad(format!(
                        "不支持的 HTTP 方法：{method_raw}（可用 GET/POST/PUT/DELETE/PATCH/HEAD）"
                    )))
                }
            };
            if !(path.starts_with("/api/") || path == "/health" || path == "/api/health")
                || path.contains("..")
                || path.contains("://")
            {
                return Err(CliFail::Bad(
                    "PATH 必须是以 /api/ 开头的内部路径，且不能包含 .. 或协议".into(),
                ));
            }
            let body_val = if body_raw.trim().is_empty() {
                None
            } else {
                let txt = body_raw.trim();
                let unwrapped = if txt.len() >= 2
                    && ((txt.starts_with('\'') && txt.ends_with('\''))
                        || (txt.starts_with('"') && txt.ends_with('"')))
                {
                    &txt[1..txt.len() - 1]
                } else {
                    txt
                };
                let parsed: Value = serde_json::from_str(txt)
                    .or_else(|_| serde_json::from_str(unwrapped))
                    .map_err(|e| {
                        CliFail::Bad(format!("BODY 不是合法 JSON：{e}。包含空格时请用引号包裹整个 JSON"))
                    })?;
                Some(parsed)
            };
            let v = gw.request(m, &path, body_val.as_ref()).await?;
            Ok(CliResponse {
                output: pretty(&v),
                result: Some(v),
            })
        }
        "accounts" => {
            let storage = match gw.get("/api/storage/accounts").await {
                Ok(v) => v.get("data").cloned().unwrap_or(json!([])),
                Err(e) => json!({"error": e}),
            };
            let local = gw.get("/api/local/status").await.unwrap_or(Value::Null);
            let litepan = gw
                .post("/api/litepan/accounts", &json!({}))
                .await
                .unwrap_or(Value::Null);
            let v = json!({
                "storage_accounts": storage,
                "local_storage": local,
                "litepan_accounts": litepan.get("accounts").cloned().unwrap_or(Value::Null),
                "account_id_hint": "-2=本地硬盘, -1=原生115, >0=网盘账号 ID"
            });
            Ok(CliResponse {
                output: pretty(&v),
                result: Some(v),
            })
        }
        "browse" => {
            let (pos, flags) = split_flags(rest)?;
            let account_id = pos
                .first()
                .and_then(|s| s.parse::<i64>().ok())
                .or_else(|| flag_i64(&flags, "account"))
                .ok_or_else(|| CliFail::Bad("用法：browse <account_id> [path] [--parent-id ID] [--fresh] [--limit N]".into()))?;
            let path = if pos.len() > 1 {
                pos[1..].join(" ")
            } else {
                flag_str(&flags, "path").unwrap_or_default()
            };
            let parent_id = flag_str(&flags, "parent-id").unwrap_or_default();
            let fresh = flag_bool(&flags, "fresh");
            let limit = flag_i64(&flags, "limit").unwrap_or(200).clamp(1, 1000) as usize;
            let body = json!({
                "account_id": account_id,
                "parent_id": parent_id,
                "path": path,
                "fresh": fresh
            });
            let resp = gw.post("/api/litepan/list", &body).await?;
            let items = resp.get("items").and_then(Value::as_array).cloned().unwrap_or_default();
            let total = items.len();
            let truncated = total > limit;
            let trimmed: Vec<Value> = items
                .into_iter()
                .take(limit)
                .map(|it| {
                    json!({
                        "id": it.get("id").cloned().unwrap_or(Value::Null),
                        "name": it.get("name").cloned().unwrap_or(Value::Null),
                        "is_dir": it.get("is_dir").cloned().unwrap_or(json!(false)),
                        "size": it.get("size").cloned().unwrap_or(json!(0)),
                        "modified": it.get("modified").cloned().unwrap_or(Value::Null),
                        "path": it.get("path").cloned().unwrap_or(Value::Null),
                    })
                })
                .collect();
            let v = json!({
                "account_id": account_id,
                "parent_id": resp.get("parent_id").cloned().unwrap_or(Value::Null),
                "path": resp.get("path").cloned().unwrap_or(json!(path)),
                "total": total,
                "truncated": truncated,
                "items": trimmed
            });
            Ok(CliResponse {
                output: pretty(&v),
                result: Some(v),
            })
        }
        "search" => {
            let (pos, flags) = split_flags(rest)?;
            let query = pos.join(" ");
            if query.trim().is_empty() {
                return Err(CliFail::Bad("用法：search <关键词> [--limit N] [--offset N]".into()));
            }
            let limit = flag_i64(&flags, "limit").unwrap_or(20).clamp(1, 100);
            let offset = flag_i64(&flags, "offset").unwrap_or(0).max(0);
            let mut body = json!({"q": query, "limit": limit, "offset": offset});
            if let Some(f) = flag_str(&flags, "filter") {
                body["filter"] = serde_json::from_str(&f).unwrap_or(json!(f));
            }
            if let Some(s) = flag_str(&flags, "sort") {
                body["sort"] = serde_json::from_str(&s).unwrap_or(json!([s]));
            }
            let resp = gw.post("/api/search", &body).await?;
            let result = resp.get("result").cloned().unwrap_or(resp);
            Ok(CliResponse {
                output: pretty(&result),
                result: Some(result),
            })
        }
        "push" => {
            let (pos, flags) = split_flags(rest)?;
            if pos.is_empty() {
                return Err(CliFail::Bad("用法：push <url...> [--account ID] [--path DIR] [--parent-id ID]".into()));
            }
            let account_id = flag_i64(&flags, "account").unwrap_or(0);
            let target_path = flag_str(&flags, "path").unwrap_or_default();
            let target_parent_id = flag_str(&flags, "parent-id").unwrap_or_default();
            let body = json!({
                "account_id": account_id,
                "urls": pos,
                "target_path": target_path,
                "target_display_path": target_path,
                "target_parent_id": target_parent_id,
                "create_dirs": !flag_bool(&flags, "no-create-dirs"),
            });
            let v = gw.post("/api/litepan/offline", &body).await?;
            Ok(CliResponse {
                output: pretty(&v),
                result: Some(v),
            })
        }
        "jobs" => {
            let (pos, _) = split_flags(rest).map_err(CliFail::Bad)?;
            let v = if let Some(id) = pos.first() {
                gw.get(&format!("/api/push/{}", urlencoding::encode(id))).await?
            } else {
                gw.get("/api/push").await?
            };
            Ok(CliResponse {
                output: pretty(&v),
                result: Some(v),
            })
        }
        "offline-tasks" => {
            let v = gw.get("/api/litepan/offline/tasks").await?;
            Ok(CliResponse {
                output: pretty(&v),
                result: Some(v),
            })
        }
        "pending" => {
            let v = gw.get("/api/pending").await?;
            Ok(CliResponse {
                output: pretty(&v),
                result: Some(v),
            })
        }
        "actors" => {
            let (pos, flags) = split_flags(rest).map_err(CliFail::Bad)?;
            let limit = flag_i64(&flags, "limit").unwrap_or(50).clamp(1, 500);
            let offset = flag_i64(&flags, "offset").unwrap_or(0).max(0);
            let mut path = format!("/api/actors?limit={limit}&offset={offset}");
            let q = pos.join(" ");
            if !q.trim().is_empty() {
                path.push_str(&format!("&q={}", urlencoding::encode(q.trim())));
            }
            let v = gw.get(&path).await?;
            Ok(CliResponse {
                output: pretty(&v),
                result: Some(v),
            })
        }
        "ranking" => {
            let (_, flags) = split_flags(rest).map_err(CliFail::Bad)?;
            let limit = flag_i64(&flags, "limit").unwrap_or(30).clamp(1, 100);
            let v = gw.get(&format!("/api/actor/ranking?limit={limit}")).await?;
            Ok(CliResponse {
                output: pretty(&v),
                result: Some(v),
            })
        }
        "shares" => {
            let v = gw.get("/api/shares").await?;
            Ok(CliResponse {
                output: pretty(&v),
                result: Some(v),
            })
        }
        "share-create" => {
            let (_, flags) = split_flags(rest).map_err(CliFail::Bad)?;
            let account_id = flag_i64(&flags, "account")
                .ok_or_else(|| CliFail::Bad("缺少 --account（-2 表示本地硬盘）".into()))?;
            let item_id = flag_str(&flags, "item-id")
                .ok_or_else(|| CliFail::Bad("缺少 --item-id".into()))?;
            let name = flag_str(&flags, "name")
                .ok_or_else(|| CliFail::Bad("缺少 --name".into()))?;
            let mut body = json!({
                "account_id": account_id,
                "item_id": item_id,
                "name": name,
                "path": flag_str(&flags, "path").unwrap_or_default(),
                "account_name": flag_str(&flags, "account-name").unwrap_or_default(),
                "is_dir": flag_bool(&flags, "dir"),
                "size": flag_i64(&flags, "size").unwrap_or(0),
                "forever": flag_bool(&flags, "forever"),
                "expires_in_seconds": flag_i64(&flags, "expires").unwrap_or(86400),
                "access_code": flag_str(&flags, "code").unwrap_or_default(),
                "max_downloads": flag_i64(&flags, "max-downloads").unwrap_or(0),
            });
            if let Some(a) = flag_str(&flags, "account-name") {
                body["account_name"] = json!(a);
            }
            let resp = gw.post("/api/shares", &body).await?;
            Ok(CliResponse {
                output: pretty(&resp),
                result: Some(resp),
            })
        }
        "share-delete" => {
            let (pos, _) = split_flags(rest).map_err(CliFail::Bad)?;
            let id = pos
                .first()
                .ok_or_else(|| CliFail::Bad("用法：share-delete <id>".into()))?;
            let v = gw.post("/api/shares/delete", &json!({"id": id})).await?;
            Ok(CliResponse {
                output: pretty(&v),
                result: Some(v),
            })
        }
        "strm" => {
            let (pos, _) = split_flags(rest).map_err(CliFail::Bad)?;
            let sub = pos.first().map(|s| s.to_lowercase()).unwrap_or_else(|| "status".into());
            let v = match sub.as_str() {
                "status" => gw.get("/api/strm/status").await?,
                "tasks" | "list" => gw.get("/api/strm/tasks").await?,
                "run" => {
                    let id = pos.get(1).ok_or_else(|| CliFail::Bad("用法：strm run <id>".into()))?;
                    gw.post(&format!("/api/strm/tasks/{}/run", urlencoding::encode(id)), &json!({})).await?
                }
                "toggle" => {
                    let id = pos.get(1).ok_or_else(|| CliFail::Bad("用法：strm toggle <id>".into()))?;
                    gw.post(&format!("/api/strm/tasks/{}/toggle", urlencoding::encode(id)), &json!({})).await?
                }
                "generate" | "sync" => gw.post("/api/strm/generate", &json!({})).await?,
                _ => return Err(CliFail::Bad("用法：strm [status|tasks|run <id>|toggle <id>|generate]".into())),
            };
            Ok(CliResponse {
                output: pretty(&v),
                result: Some(v),
            })
        }
        "downloader" => {
            let (pos, _) = split_flags(rest).map_err(CliFail::Bad)?;
            let sub = pos.first().map(|s| s.to_lowercase()).unwrap_or_else(|| "tasks".into());
            let v = match sub.as_str() {
                "tasks" | "list" => gw.get("/api/downloader/tasks").await?,
                "settings" => gw.get("/api/downloader/settings").await?,
                "get" => {
                    let id = pos.get(1).ok_or_else(|| CliFail::Bad("用法：downloader get <id>".into()))?;
                    gw.get(&format!("/api/downloader/tasks/{}", urlencoding::encode(id))).await?
                }
                "cancel" => {
                    let id = pos.get(1).ok_or_else(|| CliFail::Bad("用法：downloader cancel <id>".into()))?;
                    gw.post(&format!("/api/downloader/tasks/{}/cancel", urlencoding::encode(id)), &json!({})).await?
                }
                "delete" => {
                    let id = pos.get(1).ok_or_else(|| CliFail::Bad("用法：downloader delete <id>".into()))?;
                    gw.delete(&format!("/api/downloader/tasks/{}", urlencoding::encode(id))).await?
                }
                _ => return Err(CliFail::Bad("用法：downloader [tasks|settings|get <id>|cancel <id>|delete <id>]".into())),
            };
            Ok(CliResponse {
                output: pretty(&v),
                result: Some(v),
            })
        }
        "subscriptions" | "subs" => {
            let (pos, _) = split_flags(rest).map_err(CliFail::Bad)?;
            let sub = pos.first().map(|s| s.to_lowercase()).unwrap_or_else(|| "list".into());
            let v = match sub.as_str() {
                "list" => gw.get("/api/subscriptions").await?,
                "start" | "stop" | "toggle" | "check" => {
                    let id = pos.get(1).ok_or_else(|| CliFail::Bad(format!("用法：subscriptions {sub} <id>")))?;
                    gw.post(&format!("/api/subscriptions/{}/{}", urlencoding::encode(id), sub), &json!({})).await?
                }
                _ => return Err(CliFail::Bad("用法：subscriptions [list|start <id>|stop <id>|toggle <id>|check <id>]".into())),
            };
            Ok(CliResponse {
                output: pretty(&v),
                result: Some(v),
            })
        }
        "sync" => {
            let (_, flags) = split_flags(rest).map_err(CliFail::Bad)?;
            let v = gw.post("/api/sync", &json!({"full": flag_bool(&flags, "full")})).await?;
            Ok(CliResponse {
                output: pretty(&v),
                result: Some(v),
            })
        }
        "settings" | "settings-get" => {
            let v = gw.get("/api/settings").await?;
            Ok(CliResponse {
                output: pretty(&v),
                result: Some(v),
            })
        }
        "settings-set" => {
            let (key, r1) = take_token_owned(rest)?;
            let raw_val = r1.trim();
            if raw_val.is_empty() {
                return Err(CliFail::Bad("用法：settings-set <key> <value>".into()));
            }
            let val: Value = serde_json::from_str(raw_val).unwrap_or_else(|_| json!(raw_val));
            let mut patch = Map::new();
            patch.insert(key.clone(), val);
            let v = gw.post("/api/settings", &Value::Object(patch)).await?;
            Ok(CliResponse {
                output: pretty(&v),
                result: Some(v),
            })
        }
        _ => {
            let _ = st;
            Err(CliFail::Bad(format!(
                "未知命令：{cmd}。输入 help 查看全部命令"
            )))
        }
    }
}

#[allow(dead_code)]
fn _unused(_: CliFail) -> Option<CliResponse> {
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn command_entries_have_unique_non_empty_names() {
        let entries = command_entries();
        assert_eq!(entries.len(), 22);
        let mut names: Vec<String> = entries
            .iter()
            .filter_map(|e| e.get("name").and_then(Value::as_str).map(str::to_string))
            .collect();
        assert_eq!(names.len(), entries.len());
        for e in &entries {
            assert!(e.get("usage").and_then(Value::as_str).is_some());
            assert!(e.get("description").and_then(Value::as_str).is_some());
        }
        names.sort();
        names.dedup();
        assert_eq!(names.len(), entries.len());
    }

    #[test]
    fn shell_split_handles_quotes_unicode_and_flags() {
        let toks = shell_split("browse -2 \"云下载/六户翠蘭\" --limit 2").unwrap();
        assert_eq!(toks, vec!["browse", "-2", "云下载/六户翠蘭", "--limit", "2"]);
        let toks = shell_split("api POST /api/settings '{\"theme_color\":\"teal\"}'").unwrap();
        assert_eq!(toks.len(), 4);
        assert_eq!(toks[3], "{\"theme_color\":\"teal\"}");
        assert!(shell_split("browse \"unterminated").is_err());
    }
}
