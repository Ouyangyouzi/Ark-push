#!/usr/bin/env sh
# Ark-push 更新脚本：拉取新镜像、重建容器，并清掉被替换下来的旧镜像层。
# 用法：sh scripts/update.sh
set -eu

cd "$(dirname "$0")/.."

echo "==> docker compose pull"
docker compose pull

echo "==> recreate container"
docker compose up -d --force-recreate --remove-orphans

echo "==> prune old image layers"
# 只删 dangling（被新 latest 取代的旧镜像），不会动正在运行容器使用的镜像。
docker image prune -f

# 服务器上如果也构建过镜像，顺手清理 24 小时前的构建缓存。
docker builder prune -f --filter "until=24h" >/dev/null 2>&1 || true

echo "==> done"
docker compose ps
docker image inspect ghcr.io/ouyangyouzi/ark-push:latest \
  --format 'image={{.Id}} created={{.Created}}' 2>/dev/null || true
