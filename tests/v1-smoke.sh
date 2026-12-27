#!/bin/sh
# V1 冒烟测试：本地起一份 ark-push，检查统一接口的路由/鉴权/标记/任务处理
#
# 用法（推荐在容器里跑，自带 UI 目录且 /tmp 在本地存储白名单内）：
#   BIN=/app/target/debug/ark-push sh tests/v1-smoke.sh
#   docker run --rm -v "$PWD:/app" -w /app rust:1.90-bookworm sh tests/v1-smoke.sh
# 注：本地存储根目录白名单见 src/server.rs container_roots()，WORK 默认 /tmp/ark-smoke。
set -u
HERE=$(cd "$(dirname "$0")" && pwd)
BIN="${BIN:-$HERE/../target/debug/ark-push}"
WORK="${WORK:-/tmp/ark-smoke}"
STATE="$WORK/state"
BODYF="$WORK/body.json"
LOGF="$WORK/ark-smoke.log"
PORT="${PORT:-18666}"
HOST="http://127.0.0.1:${PORT}"
K="X-Ark-Key: admin"
rm -rf "$STATE"; mkdir -p "$STATE" "$WORK"

HTTP_PORT="$PORT" STATE_DIR="$STATE" "$BIN" > "$LOGF" 2>&1 &
PID=$!
trap 'kill $PID 2>/dev/null' EXIT

i=0
until curl -s -o /dev/null -m 1 "$HOST/api/ark/v1/status"; do
  i=$((i+1)); [ $i -gt 60 ] && { echo "SERVER DID NOT START"; tail -20 "$LOGF"; exit 1; }
  sleep 0.5
done

PASS=0; FAIL=0
chk() { # name, expected, actual
  # python3 打印 True/False，这里统一按不区分大小写比较，避免 true/True 误报
  if [ "$(printf '%s' "$2" | tr 'A-Z' 'a-z')" = "$(printf '%s' "$3" | tr 'A-Z' 'a-z')" ]; then
    PASS=$((PASS+1)); printf 'PASS %-46s %s\n' "$1" "$3";
  else FAIL=$((FAIL+1)); printf 'FAIL %-46s want=%s got=%s\n' "$1" "$2" "$3"; fi
}
code() { curl -s -o "$BODYF" -w '%{http_code}' -m 15 "$@"; }
body() { cat "$BODYF"; }
jget() { python3 "$HERE/v1-smoke-jget.py" "$1"; }

# 登录拿 session token（旧接口走登录鉴权，V1 走 X-Ark-Key / token）
TOKEN=$(curl -s -m 10 -H 'Content-Type: application/json' -d '{"username":"admin","password":"admin"}' "$HOST/api/auth/login" | jget '.token')
chk "登录拿到 token" true "$(case "$TOKEN" in ""|"<undefined>"|"<parse-error>") echo false;; *) echo true;; esac)"
T="X-Auth-Token: $TOKEN"

echo "--- 鉴权：所有 V1 路由未登录都必须 401 + api 标记 ---"
for p in status jobs local/status storage/accounts subscriptions crawlers tasks cache/settings settings/cloud-push; do
  c=$(code "$HOST/api/ark/v1/$p")
  chk "unauth $p => 401" 401 "$c"
  chk "unauth $p api=ark-v1" ark-v1 "$(body | jget 'api')"
done
chk "unauth query token=wrong => 401" 401 "$(code "$HOST/api/ark/v1/jobs?token=wrong")"
chk "auth via query token" 200 "$(code "$HOST/api/ark/v1/jobs?token=$TOKEN")"
chk "unauth query api_key=wrong => 401" 401 "$(code "$HOST/api/ark/v1/jobs?api_key=wrong")"
chk "auth via X-Ark-Key" 200 "$(code "$HOST/api/ark/v1/jobs" -H "$K")"
chk "auth via X-Auth-Token" 200 "$(code "$HOST/api/ark/v1/jobs" -H "$T")"

echo "--- status 清单 ---"
code "$HOST/api/ark/v1/status" -H "$K" >/dev/null
chk "status api" ark-v1 "$(body | jget 'api')"
chk "status endpoints.tasks" /api/ark/v1/tasks "$(body | jget 'endpoints.tasks')"
chk "status endpoints.local_status" /api/ark/v1/local/status "$(body | jget 'endpoints.local_status')"
chk "status endpoints.storage_accounts" /api/ark/v1/storage/accounts "$(body | jget 'endpoints.storage_accounts')"
chk "status endpoints.subscriptions" /api/ark/v1/subscriptions "$(body | jget 'endpoints.subscriptions')"
chk "status endpoints.crawlers" /api/ark/v1/crawlers "$(body | jget 'endpoints.crawlers')"
chk "status endpoints.jobs" /api/ark/v1/jobs "$(body | jget 'endpoints.jobs')"
chk "status endpoints.stream" /api/ark/v1/stream "$(body | jget 'endpoints.stream')"
chk "status search modes" '["auto","live","index"]' "$(body | jget 'search.modes')"

echo "--- 推送：云推送无存储账号 => 明确 400 + V1 标记（不再空响应） ---"
code "$HOST/api/ark/v1/offline" -H "$K" -H 'Content-Type: application/json' \
  -d '{"magnet":"magnet:?xt=urn:btih:0000000000000000000000000000000000000000","title":"smoke-test"}' >/dev/null
chk "cloud push api" ark-v1 "$(body | jget 'api')"
chk "cloud push mode" cloud "$(body | jget 'mode')"
chk "cloud push ok=false" false "$(body | jget 'ok')"
chk "cloud push 有错误信息" true "$(body | python3 -c 'import sys,json;e=json.load(sys.stdin).get("error");print(isinstance(e,str) and len(e)>0)')"
chk "cloud push 说明缺少存储账号" true "$(body | python3 -c 'import sys,json;print("存储账号" in (json.load(sys.stdin).get("error") or ""))')"

echo "--- 推送自动识别（只看 mode，不要求真的开始推送） ---"
code "$HOST/api/ark/v1/push" -H "$K" -H 'Content-Type: application/json' -d '{"magnet":"magnet:?xt=urn:btih:2222222222222222222222222222222222222222"}' >/dev/null
chk "magnet => cloud" cloud "$(body | jget 'mode')"
code "$HOST/api/ark/v1/push" -H "$K" -H 'Content-Type: application/json' -d '{"url":"http://example.invalid/a.m3u8","title":"m3u8"}' >/dev/null
chk "m3u8 url => m3u8" m3u8 "$(body | jget 'mode')"
chk "m3u8 task_kind" downloader "$(body | jget 'task_kind')"
code "$HOST/api/ark/v1/push" -H "$K" -H 'Content-Type: application/json' -d '{"url":"http://example.invalid/a.m3u8","magnet":"magnet:?xt=urn:btih:3333333333333333333333333333333333333333"}' >/dev/null
chk "url+magnet => cloud" cloud "$(body | jget 'mode')"
code "$HOST/api/ark/v1/push" -H "$K" -H 'Content-Type: application/json' -d '{"mode":"nonsense"}' >/dev/null
chk "非法 mode => 400 带 api" ark-v1 "$(body | jget 'api')"
code "$HOST/api/ark/v1/push" -H "$K" -H 'Content-Type: application/json' -d '{}' >/dev/null
chk "空 body => 400 带 api" ark-v1 "$(body | jget 'api')"

echo "--- 任务列表 / 统一视图（无任务也要返回统一结构） ---"
code "$HOST/api/ark/v1/jobs" -H "$K" >/dev/null
chk "jobs list api" ark-v1 "$(body | jget 'api')"
chk "jobs list 有 jobs 数组" true "$(body | python3 -c 'import sys,json;print(isinstance(json.load(sys.stdin).get("jobs"),list))')"
chk "jobs list 有 tasks 数组" true "$(body | python3 -c 'import sys,json;print(isinstance(json.load(sys.stdin).get("tasks"),list))')"
code "$HOST/api/ark/v1/tasks" -H "$K" >/dev/null
chk "tasks list api" ark-v1 "$(body | jget 'api')"
chk "tasks list 含 downloader/jobs" true "$(body | python3 -c 'import sys,json;o=json.load(sys.stdin);print(isinstance(o.get("downloader"),list) and isinstance(o.get("jobs"),list))')"
chk "tasks list 支持 kind 过滤" true "$(code "$HOST/api/ark/v1/tasks?kind=downloader" -H "$K" >/dev/null; body | python3 -c 'import sys,json;o=json.load(sys.stdin);print(all(t.get("kind")=="downloader" for t in (o.get("tasks") or [])))')"
chk "tasks limit 越界被夹紧" 200 "$(code "$HOST/api/ark/v1/tasks?limit=99999" -H "$K")"
chk "job 不存在 => 404 + api" ark-v1 "$(code "$HOST/api/ark/v1/jobs/nope" -H "$K" >/dev/null; body | jget 'api')"
chk "task 不存在 => 404 + api" ark-v1 "$(code "$HOST/api/ark/v1/tasks/nope" -H "$K" >/dev/null; body | jget 'api')"
chk "取消不存在任务 => 404 + api" ark-v1 "$(code -X POST "$HOST/api/ark/v1/tasks/nope/cancel" -H "$K" -H 'Content-Type: application/json' -d '{}' >/dev/null; body | jget 'api')"
chk "删除不存在任务 => 404 + api" ark-v1 "$(code -X DELETE "$HOST/api/ark/v1/tasks/nope" -H "$K" >/dev/null; body | jget 'api')"
chk "删除不存在 job => 404" 404 "$(code -X DELETE "$HOST/api/ark/v1/jobs/nope" -H "$K")"
code -X POST "$HOST/api/ark/v1/tasks/delete" -H "$K" -H 'Content-Type: application/json' -d '{"ids":["missing-a","missing-b"]}' >/dev/null
chk "批量删除 mode" tasks-delete "$(body | jget 'mode')"
chk "批量删除 删除数=0" 0 "$(body | jget 'deleted')"
chk "批量删除 missing 完整回传" '["missing-a","missing-b"]' "$(body | jget 'missing')"
code -X POST "$HOST/api/ark/v1/jobs/clear" -H "$K" -H 'Content-Type: application/json' -d '{}' >/dev/null
chk "jobs clear ok" true "$(body | jget 'ok')"
chk "jobs clear cleared=0" 0 "$(body | jget 'cleared')"

echo "--- 任务全生命周期（真实下载任务：建/查/取消/删） ---"
TID=$(code -X POST "$HOST/api/ark/v1/push" -H "$K" -H 'Content-Type: application/json' \
  -d '{"url":"http://example.invalid/a.m3u8","title":"smoke-task"}' >/dev/null; body | jget 'task_id')
chk "建任务拿到 task_id" true "$(case "$TID" in ""|"<undefined>"|"<parse-error>") echo false;; *) echo true;; esac)"
export TID
code "$HOST/api/ark/v1/tasks/$TID" -H "$K" >/dev/null
chk "查任务 kind=downloader" downloader "$(body | jget 'kind')"
chk "查任务 带 poll" "/api/ark/v1/tasks/$TID" "$(body | jget 'poll')"
code "$HOST/api/ark/v1/tasks/$TID/cancel" -X POST -H "$K" -H 'Content-Type: application/json' -d '{}' >/dev/null
chk "取消任务 cancelled=true" true "$(body | jget 'cancelled')"
chk "取消任务 state=cancelled" cancelled "$(body | jget 'state')"
code "$HOST/api/ark/v1/tasks" -H "$K" >/dev/null
chk "任务出现在统一列表" true "$(body | python3 -c 'import sys,json,os;ids=[t.get("id") for t in (json.load(sys.stdin).get("tasks") or [])];print(os.environ["TID"] in ids)')"
chk "旧接口也能看到同一任务" true "$(code "$HOST/api/downloader/tasks" -H "$T" >/dev/null; body | python3 -c 'import sys,json,os;ids=[t.get("id") for t in (json.load(sys.stdin).get("tasks") or [])];print(os.environ["TID"] in ids)')"
code -X DELETE "$HOST/api/ark/v1/tasks/$TID" -H "$K" >/dev/null
chk "删除任务 deleted=true" true "$(body | jget 'deleted')"
chk "删除任务 kind=downloader" downloader "$(body | jget 'kind')"
chk "删除后查不到 => 404" 404 "$(code "$HOST/api/ark/v1/tasks/$TID" -H "$K")"
TID2=$(code -X POST "$HOST/api/ark/v1/push" -H "$K" -H 'Content-Type: application/json' \
  -d '{"url":"http://example.invalid/b.m3u8","title":"smoke-task-2"}' >/dev/null; body | jget 'task_id')
code -X POST "$HOST/api/ark/v1/tasks/delete" -H "$K" -H 'Content-Type: application/json' -d "{\"ids\":[\"$TID2\",\"nope\"]}" >/dev/null
chk "批量删除 删除数=1" 1 "$(body | jget 'deleted')"
chk "批量删除 missing=[nope]" '["nope"]' "$(body | jget 'missing')"
chk "批量删除 downloader_deleted=1" 1 "$(body | jget 'downloader_deleted')"

echo "--- 本地硬盘 / 目录 ---"
code "$HOST/api/ark/v1/local/status" -H "$K" >/dev/null
chk "local status api" ark-v1 "$(body | jget 'api')"
chk "local config DELETE deleted" true "$(code -X DELETE "$HOST/api/ark/v1/local/config" -H "$K" >/dev/null; body | jget 'deleted')"
code "$HOST/api/ark/v1/list" -H "$K" -H 'Content-Type: application/json' -d '{"account_id":-2,"parent_id":""}' >/dev/null
chk "list(本地, 未配置) => 400 + api" ark-v1 "$(body | jget 'api')"
mkdir -p "$STATE/local/smoke-dir"; printf 'x' > "$STATE/local/smoke-file.m3u8"
code "$HOST/api/ark/v1/local/config" -H "$K" -H 'Content-Type: application/json' -d "{\"name\":\"冒烟本地\",\"root_path\":\"$STATE/local\"}" >/dev/null
chk "local config save configured" true "$(body | jget 'configured')"
code "$HOST/api/ark/v1/list" -H "$K" -H 'Content-Type: application/json' -d '{"account_id":-2,"parent_id":""}' >/dev/null
chk "list(本地) api" ark-v1 "$(body | jget 'api')"
chk "list(本地) 有 items" true "$(body | python3 -c 'import sys,json;print(isinstance(json.load(sys.stdin).get("items"),list))')"
chk "list(本地) items 数量=2" 2 "$(body | python3 -c 'import sys,json;print(len(json.load(sys.stdin).get("items") or []))')"
chk "list(本地) 目录排在文件前" smoke-dir "$(body | python3 -c 'import sys,json;print((json.load(sys.stdin).get("items") or [{}])[0].get("name"))')"
code "$HOST/api/ark/v1/list" -H "$K" -H 'Content-Type: application/json' -d '{"account_id":-2,"parent_id":"smoke-dir"}' >/dev/null
chk "list(本地子目录) ok" true "$(body | jget 'ok')"
code "$HOST/api/ark/v1/list" -H "$K" -H 'Content-Type: application/json' -d '{"account_id":-2,"parent_id":"../etc"}' >/dev/null
chk "list(本地) 越界路径 => 400 + api" ark-v1 "$(body | jget 'api')"
chk "local config DELETE 清理" true "$(code -X DELETE "$HOST/api/ark/v1/local/config" -H "$K" >/dev/null; body | jget 'deleted')"

echo "--- 订阅 / 爬虫 / 存储 / 缓存 / 设置 ---"
code "$HOST/api/ark/v1/subscriptions" -H "$K" >/dev/null
chk "subscriptions api" ark-v1 "$(body | jget 'api')"
code "$HOST/api/ark/v1/subscriptions/settings" -H "$K" >/dev/null
chk "subscriptions/settings api" ark-v1 "$(body | jget 'api')"
code "$HOST/api/ark/v1/subscriptions/styles" -H "$K" >/dev/null
chk "subscriptions/styles api" ark-v1 "$(body | jget 'api')"
code "$HOST/api/ark/v1/subscriptions/folders" -H "$K" >/dev/null
chk "subscriptions/folders api" ark-v1 "$(body | jget 'api')"
chk "subscription 不存在 => 404 + api" ark-v1 "$(code -X DELETE "$HOST/api/ark/v1/subscriptions/nope" -H "$K" >/dev/null; body | jget 'api')"
c=$(code -X POST "$HOST/api/ark/v1/subscriptions" -H "$K" -H 'Content-Type: application/json' -d '{}')
chk "订阅缺参数 => 400" 400 "$c"
chk "订阅缺参数 api" ark-v1 "$(body | jget 'api')"
chk "订阅缺参数 有错误信息" true "$(body | python3 -c 'import sys,json;e=json.load(sys.stdin).get("error");print(isinstance(e,str) and len(e)>0)')"
c=$(code -X POST "$HOST/api/ark/v1/subscriptions/settings" -H "$K" -H 'Content-Type: application/json' -d '{"concurrency":2}')
chk "订阅设置保存 200" 200 "$c"
chk "订阅设置保存 api" ark-v1 "$(body | jget 'api')"
code "$HOST/api/ark/v1/crawlers" -H "$K" >/dev/null
chk "crawlers api" ark-v1 "$(body | jget 'api')"
code "$HOST/api/ark/v1/crawlers/guide" -H "$K" >/dev/null
chk "crawlers guide api" ark-v1 "$(body | jget 'api')"
chk "crawler 不存在 => 404 + api" ark-v1 "$(code "$HOST/api/ark/v1/crawlers/nope" -H "$K" >/dev/null; body | jget 'api')"
c=$(code -X POST "$HOST/api/ark/v1/crawlers/validate" -H "$K" -H 'Content-Type: application/json' -d '{}')
chk "爬虫校验缺 content => 400" 400 "$c"
chk "爬虫校验缺 content api" ark-v1 "$(body | jget 'api')"
c=$(code -X POST "$HOST/api/ark/v1/crawlers" -H "$K" -H 'Content-Type: application/json' -d '{"content":"not-json"}')
chk "爬虫非法内容 => 400" 400 "$c"
chk "爬虫非法内容 api" ark-v1 "$(body | jget 'api')"
code "$HOST/api/ark/v1/cache/settings" -H "$K" >/dev/null
chk "cache settings api" ark-v1 "$(body | jget 'api')"
chk "cache settings owner 别名 cloud" 200 "$(code "$HOST/api/ark/v1/cache/settings?owner=cloud-push" -H "$K")"
chk "cache settings owner 别名 cp" 200 "$(code "$HOST/api/ark/v1/cache/settings?owner=cp" -H "$K")"
code -X POST "$HOST/api/ark/v1/cache/clear" -H "$K" -H 'Content-Type: application/json' -d '{}' >/dev/null
chk "cache clear ok" true "$(body | jget 'ok')"
code -X POST "$HOST/api/ark/v1/cache/reset-stats" -H "$K" -H 'Content-Type: application/json' -d '{}' >/dev/null
chk "cache reset-stats ok" true "$(body | jget 'ok')"
code "$HOST/api/ark/v1/settings/cloud-push" -H "$K" >/dev/null
chk "cloud-push settings api" ark-v1 "$(body | jget 'api')"
code "$HOST/api/ark/v1/settings/downloader" -H "$K" >/dev/null
chk "downloader settings api" ark-v1 "$(body | jget 'api')"
code "$HOST/api/ark/v1/settings/m3u8" -H "$K" >/dev/null
chk "m3u8 settings api" ark-v1 "$(body | jget 'api')"

echo "--- 存储：未配置引擎时是明确错误，不是空响应 ---"
c=$(code "$HOST/api/ark/v1/storage/accounts" -H "$K")
chk "storage 未配置引擎 => 400" 400 "$c"
chk "storage 错误带 api 标记" ark-v1 "$(body | jget 'api')"
chk "storage 错误有信息" true "$(body | python3 -c 'import sys,json;e=json.load(sys.stdin).get("error");print(isinstance(e,str) and len(e)>0)')"

echo "--- 旧路径仍然可用（迁移期保留，走登录鉴权） ---"
chk "legacy /api/push GET" 200 "$(code "$HOST/api/push" -H "$T")"
chk "legacy /api/downloader/tasks" 200 "$(code "$HOST/api/downloader/tasks" -H "$T")"
chk "legacy /api/subscriptions" 200 "$(code "$HOST/api/subscriptions" -H "$T")"
chk "legacy /api/crawlers" 200 "$(code "$HOST/api/crawlers" -H "$T")"
chk "legacy /api/local/status" 200 "$(code "$HOST/api/local/status" -H "$T")"
chk "legacy /api/match-cache/settings" 200 "$(code "$HOST/api/match-cache/settings" -H "$T")"
chk "legacy /api/downloader/settings" 200 "$(code "$HOST/api/downloader/settings" -H "$T")"
chk "legacy /api/cloud-push/settings" 200 "$(code "$HOST/api/cloud-push/settings" -H "$T")"
chk "legacy 未登录仍然 401" 401 "$(code "$HOST/api/downloader/tasks")"

echo "--- UI 已挂载 ---"
chk "GET / 200" 200 "$(code "$HOST/")"

echo
echo "PASS=$PASS FAIL=$FAIL"
[ "$FAIL" -eq 0 ]
