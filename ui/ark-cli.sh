#!/usr/bin/env bash
# Ark-push remote CLI. Install on any machine with bash + curl:
#   curl -fsSL "<ARK_URL>/cli/ark-cli.sh" -o ark-cli.sh && chmod +x ark-cli.sh
#   ./ark-cli.sh configure "<ARK_URL>" "<API_KEY>"
#   ./ark-cli.sh help
set -euo pipefail

CFG="${ARK_CLI_CONFIG:-$HOME/.ark-cli}"
if [ -f "$CFG" ]; then
  # shellcheck disable=SC1090
  . "$CFG"
fi

if [ "${1:-}" = "configure" ]; then
  if [ $# -lt 3 ]; then
    echo "用法: ark-cli configure <URL> <API_KEY>" >&2
    exit 2
  fi
  url="${2%/}"
  key="$3"
  umask 077
  {
    printf 'ARK_URL=%q\n' "$url"
    printf 'ARK_API_KEY=%q\n' "$key"
  } > "$CFG"
  echo "已保存配置到 $CFG"
  exit 0
fi

local_help() {
  echo "Ark-push CLI"
  echo "用法:"
  echo "  ark-cli configure <URL> <API_KEY>  保存服务地址和 API Key"
  echo "  ark-cli <command> [args...]         执行命令（命令与服务端 /api/cli 一致）"
  echo "环境变量: ARK_URL, ARK_API_KEY, ARK_CLI_CONFIG"
  echo "示例: ark-cli status | ark-cli browse -2 云下载 | ark-cli api GET /api/settings"
}

if [ $# -eq 0 ] || [ "${1:-}" = "--help" ] || [ "${1:-}" = "-h" ]; then
  local_help
  exit 0
fi

if [ -z "${ARK_URL:-}" ] || [ -z "${ARK_API_KEY:-}" ]; then
  if [ "${1:-}" = "help" ]; then
    local_help
    exit 0
  fi
  echo "未配置 ARK_URL / ARK_API_KEY，请先执行: ark-cli configure <URL> <API_KEY>" >&2
  exit 2
fi

cmd="$*"
curl -sS --max-time 180 -X POST "${ARK_URL%/}/api/cli" \
  -H "X-API-Key: ${ARK_API_KEY}" \
  -H "Content-Type: text/plain; charset=utf-8" \
  --data-binary "$cmd"
echo
