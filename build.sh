#!/usr/bin/env bash
# 从本地源码构建 easy_proxies 镜像（不拉取远程镜像）。
# 用法：./build.sh [docker compose build 的额外参数，如 --no-cache]
set -euo pipefail

cd "$(dirname "$0")"

IMAGE="ghcr.io/jasonwong1991/easy_proxies:latest"

command -v docker >/dev/null 2>&1 || { echo "错误：未找到 docker 命令" >&2; exit 1; }
docker compose version >/dev/null 2>&1 || { echo "错误：未找到 docker compose 插件" >&2; exit 1; }

VERSION="$(git describe --tags --always --dirty 2>/dev/null || echo dev)"
COMMIT="$(git rev-parse --short HEAD 2>/dev/null || true)"
BUILD_DATE="$(date -u +%Y-%m-%dT%H:%M:%SZ)"

echo "==> 本地源码构建：version=${VERSION} commit=${COMMIT:-unknown}"
echo "==> 目标镜像：${IMAGE}（该 tag 仅作名称使用，内容来自本地构建）"

EASY_PROXIES_VERSION="$VERSION" \
EASY_PROXIES_COMMIT="$COMMIT" \
EASY_PROXIES_BUILD_DATE="$BUILD_DATE" \
docker compose build "$@"

IMAGE_ID="$(docker image inspect "$IMAGE" --format '{{.Id}}')"
echo "==> 构建完成：${IMAGE_ID}"
docker run --rm --network none --entrypoint easy_proxies "$IMAGE" --version
