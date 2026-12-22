use crate::auth::api_key_from_headers;
use crate::server::AppState;
use axum::body::Bytes;
use axum::extract::{OriginalUri, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde_json::{json, Value};
use std::sync::Arc;
use std::time::Duration;

const PROTOCOL_VERSIONS: &[&str] = &["2025-11-25", "2025-06-18", "2025-03-26", "2024-11-05"];
const LATEST_PROTOCOL: &str = "2025-06-18";

pub fn mcp_enabled(st: &AppState) -> bool {
    st.state.get_bool("mcp_enabled", Some(true)).unwrap_or(true)
}

pub fn tool_definitions() -> Vec<Value> {
    vec![
        json!({
            "name": "ark_dashboard",
            "title": "运行概况",
            "description": "读取 Ark-push 仪表盘概况：存储池账号、媒体索引文档数、演员缓存、待处理、STRM、反代与运行时信息。",
            "inputSchema": {"type": "object", "properties": {}, "additionalProperties": false},
            "annotations": {"readOnlyHint": true}
        }),
        json!({
            "name": "ark_search",
            "title": "搜索媒体",
            "description": "搜索 Ark-push 媒体索引（标题、番号、演员、路径等）。",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "query": {"type": "string", "description": "搜索关键词"},
                    "limit": {"type": "integer", "minimum": 1, "maximum": 100, "description": "返回条数，默认 20"},
                    "offset": {"type": "integer", "minimum": 0, "description": "偏移量，默认 0"},
                    "filter": {"type": "string", "description": "可选过滤表达式"},
                    "sort": {"type": "array", "items": {"type": "string"}, "description": "可选排序字段"}
                },
                "required": ["query"],
                "additionalProperties": false
            },
            "annotations": {"readOnlyHint": true}
        }),
        json!({
            "name": "ark_list_storage_accounts",
            "title": "存储池账号",
            "description": "列出存储池账号（网盘 / LitePan 账号与本地硬盘）。浏览目录时使用 account_id：-2 为本地硬盘，-1 为原生 115，大于 0 为网盘账号 ID。",
            "inputSchema": {"type": "object", "properties": {}, "additionalProperties": false},
            "annotations": {"readOnlyHint": true}
        }),
        json!({
            "name": "ark_browse",
            "title": "浏览存储池目录",
            "description": "列出指定存储池目录下的文件与文件夹。account_id=-2 表示本地硬盘，-1 表示原生 115，>0 为网盘账号；不传 parent_id/path 时读取根目录。",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "account_id": {"type": "integer", "description": "存储池账号 ID；本地硬盘为 -2"},
                    "parent_id": {"type": "string", "description": "父目录 ID（可选）"},
                    "path": {"type": "string", "description": "目录路径（可选）"},
                    "fresh": {"type": "boolean", "description": "是否忽略缓存实时读取，默认 false"},
                    "limit": {"type": "integer", "minimum": 1, "maximum": 1000, "description": "最多返回条目数，默认 200"}
                },
                "required": ["account_id"],
                "additionalProperties": false
            },
            "annotations": {"readOnlyHint": true}
        }),
        json!({
            "name": "ark_list_actors",
            "title": "演员列表",
            "description": "列出演员及其作品数、下载、推送、匹配统计，可按演员名或资料关键词过滤。",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "q": {"type": "string", "description": "可选关键词"},
                    "limit": {"type": "integer", "minimum": 1, "maximum": 200, "description": "返回条数，默认 50"},
                    "offset": {"type": "integer", "minimum": 0, "description": "偏移量，默认 0"}
                },
                "additionalProperties": false
            },
            "annotations": {"readOnlyHint": true}
        }),
        json!({
            "name": "ark_actor_ranking",
            "title": "演员热度排行",
            "description": "读取演员热度排行榜（热度 = 下载×5 + 匹配×2 + 作品数）。",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "limit": {"type": "integer", "minimum": 1, "maximum": 100, "description": "返回条数，默认 30"}
                },
                "additionalProperties": false
            },
            "annotations": {"readOnlyHint": true}
        }),
        json!({
            "name": "ark_pending_list",
            "title": "待处理列表",
            "description": "读取待整理/待处理记录与数量统计。",
            "inputSchema": {"type": "object", "properties": {}, "additionalProperties": false},
            "annotations": {"readOnlyHint": true}
        }),
        json!({
            "name": "ark_list_shares",
            "title": "分享记录",
            "description": "列出全部分享记录（含分享链接、提取码、有效期、下载次数与状态）。",
            "inputSchema": {"type": "object", "properties": {}, "additionalProperties": false},
            "annotations": {"readOnlyHint": true}
        }),
        json!({
            "name": "ark_create_share",
            "title": "创建分享链接",
            "description": "为存储池中的文件或文件夹创建公开分享链接，可设置有效期/长期生效、提取码和下载次数上限。",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "account_id": {"type": "integer", "description": "存储池账号 ID；本地硬盘为 -2"},
                    "item_id": {"type": "string", "description": "文件/文件夹 ID（本地存储为相对存储根目录的路径）"},
                    "name": {"type": "string", "description": "分享显示名称"},
                    "path": {"type": "string", "description": "显示路径（可选）"},
                    "account_name": {"type": "string", "description": "存储池名称（可选）"},
                    "is_dir": {"type": "boolean", "description": "是否为文件夹，默认 false"},
                    "size": {"type": "integer", "description": "文件大小（字节，可选）"},
                    "forever": {"type": "boolean", "description": "是否长期生效，默认 false"},
                    "expires_in_seconds": {"type": "integer", "description": "有效期秒数（forever=false 时生效，默认 86400）"},
                    "access_code": {"type": "string", "description": "提取码（可选，留空表示无需提取码）"},
                    "max_downloads": {"type": "integer", "description": "可下载次数上限，0 表示不限，1 表示下载一次后失效"}
                },
                "required": ["account_id", "item_id", "name"],
                "additionalProperties": false
            }
        }),
        json!({
            "name": "ark_delete_share",
            "title": "删除分享记录",
            "description": "删除分享记录，使分享链接立即失效（不会删除源文件/文件夹）。",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "id": {"type": "string", "description": "分享记录 ID"}
                },
                "required": ["id"],
                "additionalProperties": false
            }
        }),
        json!({
            "name": "ark_list_jobs",
            "title": "推送/离线任务列表",
            "description": "查看最近 20 条云推送 / 离线下载任务记录。",
            "inputSchema": {"type": "object", "properties": {}, "additionalProperties": false},
            "annotations": {"readOnlyHint": true}
        }),
        json!({
            "name": "ark_get_job",
            "title": "推送/离线任务详情",
            "description": "查看单个推送/离线任务的状态与结果。",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "id": {"type": "string", "description": "任务 ID"}
                },
                "required": ["id"],
                "additionalProperties": false
            },
            "annotations": {"readOnlyHint": true}
        }),
        json!({
            "name": "ark_offline_download",
            "title": "提交离线下载",
            "description": "提交云离线下载任务（支持 http/https/magnet/ed2k 等链接），可指定存储池账号与保存目录。",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "account_id": {"type": "integer", "description": "存储池账号 ID，0 使用默认账号"},
                    "urls": {
                        "oneOf": [
                            {"type": "string"},
                            {"type": "array", "items": {"type": "string"}}
                        ],
                        "description": "一个或多个下载链接 / 磁力链接"
                    },
                    "target_path": {"type": "string", "description": "保存目录路径（可选）"},
                    "target_parent_id": {"type": "string", "description": "保存目录 ID（可选）"},
                    "create_dirs": {"type": "boolean", "description": "目录不存在时自动创建，默认 true"}
                },
                "required": ["urls"],
                "additionalProperties": false
            }
        }),
    ]
}

pub async fn mcp_info(State(st): State<Arc<AppState>>) -> Response {
    (
        StatusCode::OK,
        Json(json!({
            "ok": true,
            "enabled": mcp_enabled(&st),
            "endpoint": "/mcp",
            "transport": "streamable-http",
            "protocol_versions": PROTOCOL_VERSIONS,
            "latest_protocol": LATEST_PROTOCOL,
            "auth": "X-API-Key / Authorization: Bearer / ?api_key=",
            "version": env!("CARGO_PKG_VERSION"),
            "tools": tool_definitions(),
        })),
    )
        .into_response()
}

pub async fn mcp_get(State(st): State<Arc<AppState>>) -> Response {
    if !mcp_enabled(&st) {
        return rpc_http_error(
            StatusCode::FORBIDDEN,
            Value::Null,
            -32000,
            "MCP 服务已关闭，请在「增强功能 → MCP」中启用",
        );
    }
    let mut resp = (
        StatusCode::METHOD_NOT_ALLOWED,
        Json(json!({
            "ok": false,
            "error": "MCP Streamable HTTP 端点请使用 POST /mcp（本服务不提供独立 SSE 推送流）"
        })),
    )
        .into_response();
    resp.headers_mut()
        .insert(header::ALLOW, header::HeaderValue::from_static("POST"));
    resp
}

pub async fn mcp_delete(State(st): State<Arc<AppState>>) -> Response {
    if !mcp_enabled(&st) {
        return rpc_http_error(
            StatusCode::FORBIDDEN,
            Value::Null,
            -32000,
            "MCP 服务已关闭，请在「增强功能 → MCP」中启用",
        );
    }
    StatusCode::OK.into_response()
}

pub async fn mcp_post(
    State(st): State<Arc<AppState>>,
    headers: HeaderMap,
    uri: OriginalUri,
    body: Bytes,
) -> Response {
    if !mcp_enabled(&st) {
        return rpc_http_error(
            StatusCode::FORBIDDEN,
            Value::Null,
            -32000,
            "MCP 服务已关闭，请在「增强功能 → MCP」中启用",
        );
    }
    let parsed: Value = match serde_json::from_slice(&body) {
        Ok(v) => v,
        Err(e) => {
            return rpc_http_error(
                StatusCode::BAD_REQUEST,
                Value::Null,
                -32700,
                &format!("JSON 解析失败：{e}"),
            )
        }
    };
    let gw = Gateway::new(&st, &headers, &uri);
    if let Value::Array(items) = parsed {
        let mut out = Vec::new();
        for item in items {
            if let Some(resp) = handle_message(&st, &gw, item).await {
                out.push(resp);
            }
        }
        if out.is_empty() {
            return StatusCode::ACCEPTED.into_response();
        }
        return (StatusCode::OK, Json(Value::Array(out))).into_response();
    }
    match handle_message(&st, &gw, parsed).await {
        Some(resp) => (StatusCode::OK, Json(resp)).into_response(),
        None => StatusCode::ACCEPTED.into_response(),
    }
}

async fn handle_message(st: &Arc<AppState>, gw: &Gateway, msg: Value) -> Option<Value> {
    let Some(obj) = msg.as_object() else {
        return Some(rpc_error(Value::Null, -32600, "无效的 JSON-RPC 请求"));
    };
    let method = obj.get("method").and_then(Value::as_str).unwrap_or("");
    let has_id = obj.contains_key("id");
    let id = obj.get("id").cloned().unwrap_or(Value::Null);
    if !has_id {
        // JSON-RPC 通知（例如 notifications/initialized）无需响应
        return None;
    }
    if method.is_empty() {
        return Some(rpc_error(id, -32600, "缺少 method"));
    }
    let params = obj.get("params").cloned().unwrap_or_else(|| json!({}));
    match method {
        "initialize" => {
            let requested = params
                .get("protocolVersion")
                .and_then(Value::as_str)
                .unwrap_or(LATEST_PROTOCOL);
            let ver = if PROTOCOL_VERSIONS.contains(&requested) {
                requested
            } else {
                LATEST_PROTOCOL
            };
            Some(rpc_result(
                id,
                json!({
                    "protocolVersion": ver,
                    "capabilities": { "tools": { "listChanged": false } },
                    "serverInfo": {
                        "name": "ark-push",
                        "title": "Ark-push Media Library Workbench",
                        "version": env!("CARGO_PKG_VERSION")
                    },
                    "instructions": "Ark-push 远程控制 MCP。可用工具查询运行概况、搜索媒体、浏览存储池目录、查看演员与分享记录、创建/删除分享、提交离线下载任务等。工具通过 ARK-PUSH 的 API Key 鉴权，请妥善保管访问地址与 API Key。"
                }),
            ))
        }
        "ping" => Some(rpc_result(id, json!({}))),
        "tools/list" => Some(rpc_result(id, json!({ "tools": tool_definitions() }))),
        "tools/call" => {
            let name = params.get("name").and_then(Value::as_str).unwrap_or("");
            let args = params.get("arguments").cloned().unwrap_or_else(|| json!({}));
            if !args.is_object() {
                return Some(rpc_error(id, -32602, "tools/call 的 arguments 必须是对象"));
            }
            match call_tool(st, gw, name, &args).await {
                Ok(value) => {
                    let text = serde_json::to_string_pretty(&value)
                        .unwrap_or_else(|_| value.to_string());
                    Some(rpc_result(
                        id,
                        json!({
                            "content": [{ "type": "text", "text": text }],
                            "structuredContent": value,
                            "isError": false
                        }),
                    ))
                }
                Err(ToolError::Unknown) => {
                    Some(rpc_error(id, -32602, &format!("未知工具：{name}")))
                }
                Err(ToolError::Failed(msg)) => Some(rpc_result(
                    id,
                    json!({
                        "content": [{ "type": "text", "text": msg }],
                        "isError": true
                    }),
                )),
            }
        }
        "resources/list" => Some(rpc_result(id, json!({ "resources": [] }))),
        "resources/templates/list" => Some(rpc_result(id, json!({ "resourceTemplates": [] }))),
        "prompts/list" => Some(rpc_result(id, json!({ "prompts": [] }))),
        "logging/setLevel" => Some(rpc_result(id, json!({}))),
        _ => Some(rpc_error(id, -32601, &format!("未知方法：{method}"))),
    }
}

fn rpc_result(id: Value, result: Value) -> Value {
    json!({ "jsonrpc": "2.0", "id": id, "result": result })
}

fn rpc_error(id: Value, code: i64, message: &str) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "error": { "code": code, "message": message }
    })
}

fn rpc_http_error(status: StatusCode, id: Value, code: i64, message: &str) -> Response {
    (status, Json(rpc_error(id, code, message))).into_response()
}

enum ToolError {
    Unknown,
    Failed(String),
}

impl From<String> for ToolError {
    fn from(value: String) -> Self {
        ToolError::Failed(value)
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
            .timeout(Duration::from_secs(35))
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
            json!({"ok": false, "error": text.chars().take(300).collect::<String>()})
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
}

fn arg_str(args: &Value, key: &str) -> Option<String> {
    args.get(key)
        .and_then(Value::as_str)
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

fn arg_i64(args: &Value, key: &str) -> Option<i64> {
    args.get(key).and_then(|v| {
        v.as_i64()
            .or_else(|| v.as_str().and_then(|s| s.trim().parse::<i64>().ok()))
    })
}

fn arg_bool(args: &Value, key: &str) -> Option<bool> {
    args.get(key).and_then(Value::as_bool)
}

fn req_str(args: &Value, key: &str) -> Result<String, ToolError> {
    arg_str(args, key).ok_or_else(|| ToolError::Failed(format!("缺少必填参数 {key}")))
}

async fn call_tool(
    _st: &Arc<AppState>,
    gw: &Gateway,
    name: &str,
    args: &Value,
) -> Result<Value, ToolError> {
    match name {
        "ark_dashboard" => {
            let d = gw.get("/api/dashboard").await?;
            Ok(json!({
                "accounts": d.get("accounts").cloned().unwrap_or(json!([])),
                "storage": d.get("storage").cloned().unwrap_or(Value::Null),
                "index": d.get("index").cloned().unwrap_or(Value::Null),
                "actors": d.get("actors").cloned().unwrap_or(Value::Null),
                "pending": d.get("pending").cloned().unwrap_or(Value::Null),
                "strm": d.get("strm").cloned().unwrap_or(Value::Null),
                "proxy": d.get("proxy").cloned().unwrap_or(Value::Null),
                "runtime": d.get("runtime").cloned().unwrap_or(Value::Null),
            }))
        }
        "ark_search" => {
            let query = req_str(args, "query")?;
            let limit = arg_i64(args, "limit").unwrap_or(20).clamp(1, 100);
            let offset = arg_i64(args, "offset").unwrap_or(0).max(0);
            let mut body = json!({"q": query, "limit": limit, "offset": offset});
            if let Some(f) = args.get("filter").filter(|v| !v.is_null()) {
                body["filter"] = f.clone();
            }
            if let Some(s) = args.get("sort").filter(|v| !v.is_null()) {
                body["sort"] = s.clone();
            }
            let resp = gw.post("/api/search", &body).await?;
            Ok(resp.get("result").cloned().unwrap_or(resp))
        }
        "ark_list_storage_accounts" => {
            let storage = match gw.get("/api/storage/accounts").await {
                Ok(v) => v.get("data").cloned().unwrap_or(json!([])),
                Err(e) => json!({"error": e}),
            };
            let local = gw.get("/api/local/status").await.unwrap_or(Value::Null);
            Ok(json!({
                "storage_accounts": storage,
                "local_storage": local,
                "account_id_hint": "-2=本地硬盘, -1=原生115, >0=网盘账号 ID"
            }))
        }
        "ark_browse" => {
            let account_id = arg_i64(args, "account_id")
                .ok_or_else(|| ToolError::Failed("缺少必填参数 account_id（-2 表示本地硬盘）".into()))?;
            let parent_id = arg_str(args, "parent_id").unwrap_or_default();
            let path = arg_str(args, "path").unwrap_or_default();
            let fresh = arg_bool(args, "fresh").unwrap_or(false);
            let limit = arg_i64(args, "limit").unwrap_or(200).clamp(1, 1000) as usize;
            let body = json!({
                "account_id": account_id,
                "parent_id": parent_id,
                "path": path,
                "fresh": fresh
            });
            let resp = gw.post("/api/litepan/list", &body).await?;
            let items = resp
                .get("items")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();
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
            Ok(json!({
                "account_id": account_id,
                "parent_id": resp.get("parent_id").cloned().unwrap_or(Value::Null),
                "path": resp.get("path").cloned().unwrap_or(json!(path)),
                "total": total,
                "truncated": truncated,
                "items": trimmed
            }))
        }
        "ark_list_actors" => {
            let limit = arg_i64(args, "limit").unwrap_or(50).clamp(1, 200);
            let offset = arg_i64(args, "offset").unwrap_or(0).max(0);
            let mut path = format!("/api/actors?limit={limit}&offset={offset}");
            if let Some(q) = arg_str(args, "q") {
                path.push_str(&format!("&q={}", urlencoding::encode(&q)));
            }
            gw.get(&path).await.map_err(Into::into)
        }
        "ark_actor_ranking" => {
            let limit = arg_i64(args, "limit").unwrap_or(30).clamp(1, 100);
            gw.get(&format!("/api/actor/ranking?limit={limit}"))
                .await
                .map_err(Into::into)
        }
        "ark_pending_list" => gw.get("/api/pending").await.map_err(Into::into),
        "ark_list_shares" => gw.get("/api/shares").await.map_err(Into::into),
        "ark_create_share" => {
            let account_id = arg_i64(args, "account_id").ok_or_else(|| {
                ToolError::Failed("缺少必填参数 account_id（-2 表示本地硬盘）".into())
            })?;
            let item_id = req_str(args, "item_id")?;
            let name = req_str(args, "name")?;
            let mut body = json!({
                "account_id": account_id,
                "item_id": item_id,
                "name": name,
                "is_dir": arg_bool(args, "is_dir").unwrap_or(false),
                "size": arg_i64(args, "size").unwrap_or(0),
                "forever": arg_bool(args, "forever").unwrap_or(false),
                "expires_in_seconds": arg_i64(args, "expires_in_seconds").unwrap_or(86400),
                "access_code": arg_str(args, "access_code").unwrap_or_default(),
                "max_downloads": arg_i64(args, "max_downloads").unwrap_or(0),
            });
            if let Some(p) = arg_str(args, "path") {
                body["path"] = json!(p);
            }
            if let Some(a) = arg_str(args, "account_name") {
                body["account_name"] = json!(a);
            }
            let resp = gw.post("/api/shares", &body).await?;
            let share = resp.get("share").cloned().unwrap_or(resp);
            Ok(json!({
                "share": share,
                "public_path_hint": "公开分享页地址 = Ark-push 访问地址 + share.url_path"
            }))
        }
        "ark_delete_share" => {
            let id = req_str(args, "id")?;
            let resp = gw.post("/api/shares/delete", &json!({"id": id})).await?;
            Ok(json!({
                "deleted": true,
                "id": resp.get("id").cloned().unwrap_or(Value::Null),
                "name": resp.get("name").cloned().unwrap_or(Value::Null),
                "message": "分享记录已删除，分享链接已失效"
            }))
        }
        "ark_list_jobs" => gw.get("/api/push").await.map_err(Into::into),
        "ark_get_job" => {
            let id = req_str(args, "id")?;
            gw.get(&format!("/api/push/{}", urlencoding::encode(&id)))
                .await
                .map_err(Into::into)
        }
        "ark_offline_download" => {
            let raw = args
                .get("urls")
                .or_else(|| args.get("url"))
                .or_else(|| args.get("magnet"))
                .cloned()
                .unwrap_or(Value::Null);
            let urls: Vec<String> = match raw {
                Value::String(s) => vec![s.trim().to_string()]
                    .into_iter()
                    .filter(|s| !s.is_empty())
                    .collect(),
                Value::Array(a) => a
                    .iter()
                    .filter_map(Value::as_str)
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty())
                    .collect(),
                _ => Vec::new(),
            };
            if urls.is_empty() {
                return Err(ToolError::Failed("urls 不能为空，请提供至少一个下载链接或磁力链接".into()));
            }
            let account_id = arg_i64(args, "account_id").unwrap_or(0);
            let target_path = arg_str(args, "target_path").unwrap_or_default();
            let target_parent_id = arg_str(args, "target_parent_id").unwrap_or_default();
            let body = json!({
                "account_id": account_id,
                "urls": urls,
                "target_path": target_path,
                "target_display_path": target_path,
                "target_parent_id": target_parent_id,
                "create_dirs": arg_bool(args, "create_dirs").unwrap_or(true),
            });
            gw.post("/api/litepan/offline", &body).await.map_err(Into::into)
        }
        _ => Err(ToolError::Unknown),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tool_definitions_are_valid_and_unique() {
        let tools = tool_definitions();
        assert!(tools.len() >= 10);
        let mut names = std::collections::HashSet::new();
        for t in &tools {
            let name = t.get("name").and_then(Value::as_str).expect("tool name");
            assert!(names.insert(name.to_string()), "duplicate tool {name}");
            assert!(!t.get("description").and_then(Value::as_str).unwrap_or("").is_empty());
            let schema = t.get("inputSchema").and_then(Value::as_object).expect("inputSchema");
            assert_eq!(schema.get("type").and_then(Value::as_str), Some("object"));
        }
    }
}
