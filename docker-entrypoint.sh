#!/bin/sh
set -eu

if [ "${ARK_EMBEDDED_ENGINE:-on}" = "off" ]; then
  exec /usr/local/bin/ark-push "$@"
fi

PORT="${ARK_LITEPAN_PORT:-15211}"
STATE_DIR="${STATE_DIR:-/state}"
DATA_DIR="$STATE_DIR/litepan"
STRM_DIR="${STRM_ROOT:-/app/strm}"
LOG_FILE="$STATE_DIR/litepan.log"
PASS_FILE="$DATA_DIR/admin_password"

mkdir -p "$DATA_DIR" "$STRM_DIR"
if [ ! -s "$PASS_FILE" ]; then
  (umask 077; head -c 64 /dev/urandom | base64 | tr -dc 'A-Za-z0-9' | head -c 32 > "$PASS_FILE")
fi
ADMIN_PASSWORD="$(cat "$PASS_FILE")"
BASE="http://127.0.0.1:$PORT"

/usr/local/bin/litepan -listen "127.0.0.1:$PORT" -data-dir "$DATA_DIR" -strm-dir "$STRM_DIR" >>"$LOG_FILE" 2>&1 &
LITEPAN_PID=$!

cleanup() {
  kill "$LITEPAN_PID" 2>/dev/null || true
}
trap cleanup TERM INT EXIT

READY=0
for _ in $(seq 1 90); do
  CODE="$(curl -sS -o /dev/null -w '%{http_code}' --max-time 2 "$BASE/api/public/system-config" 2>/dev/null || true)"
  case "$CODE" in
    2*|3*|401|403) READY=1; break ;;
  esac
  if ! kill -0 "$LITEPAN_PID" 2>/dev/null; then
    echo "内置多平台存储引擎启动失败：" >&2
    tail -n 80 "$LOG_FILE" >&2 || true
    exit 1
  fi
  sleep 1
done
if [ "$READY" != "1" ]; then
  echo "内置多平台存储引擎启动超时：" >&2
  tail -n 80 "$LOG_FILE" >&2 || true
  exit 1
fi

JAR="$(mktemp)"
LOGIN_OK=0
if curl -fsS -c "$JAR" -X POST "$BASE/api/auth/login" \
  -H "Content-Type: application/x-www-form-urlencoded" \
  --data-urlencode "username=admin" \
  --data-urlencode "password=$ADMIN_PASSWORD" \
  --data "remember=1" >/dev/null 2>&1; then
  LOGIN_OK=1
elif curl -fsS -c "$JAR" -X POST "$BASE/api/auth/login" \
  -H "Content-Type: application/x-www-form-urlencoded" \
  -d "username=admin&password=admin&remember=1" >/dev/null 2>&1; then
  if curl -fsS -b "$JAR" -X POST "$BASE/api/admin/update-credentials" \
    -H "Content-Type: application/json" \
    -d "{\"admin_username\":\"admin\",\"admin_password\":\"$ADMIN_PASSWORD\"}" >/dev/null 2>&1; then
    LOGIN_OK=1
  fi
fi
rm -f "$JAR"
if [ "$LOGIN_OK" != "1" ]; then
  echo "内置多平台存储引擎自动登录失败：" >&2
  tail -n 80 "$LOG_FILE" >&2 || true
  exit 1
fi

export LITEPAN_URL="$BASE"
export LITEPAN_USERNAME=admin
export LITEPAN_PASSWORD="$ADMIN_PASSWORD"
export ARK_EMBEDDED_ENGINE=on

exec /usr/local/bin/ark-push "$@"
