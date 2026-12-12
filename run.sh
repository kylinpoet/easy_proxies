#!/usr/bin/env bash
# 启动/重启 easy_proxies 容器（默认使用本地构建的镜像），并等待面板就绪。
# 用法：./run.sh
set -euo pipefail

cd "$(dirname "$0")"

IMAGE="ghcr.io/jasonwong1991/easy_proxies:latest"
DASHBOARD_PORT="${DASHBOARD_PORT:-9091}"
DASHBOARD_URL="http://127.0.0.1:${DASHBOARD_PORT}/"
WAIT_SECONDS="${WAIT_SECONDS:-90}"

command -v docker >/dev/null 2>&1 || { echo "错误：未找到 docker 命令" >&2; exit 1; }
docker compose version >/dev/null 2>&1 || { echo "错误：未找到 docker compose 插件" >&2; exit 1; }

if ! docker image inspect "$IMAGE" >/dev/null 2>&1; then
    echo "错误：本地镜像 ${IMAGE} 不存在，请先执行 ./build.sh" >&2
    exit 1
fi

echo "==> 启动容器"
docker compose up -d --force-recreate

echo "==> 等待面板就绪（最多 ${WAIT_SECONDS} 秒）"
attempts=$(( WAIT_SECONDS / 2 ))
ready=false
for _ in $(seq 1 "$attempts"); do
    code="$(curl -s -o /dev/null -w '%{http_code}' --max-time 3 "$DASHBOARD_URL" || true)"
    if [ "$code" = "200" ]; then
        ready=true
        break
    fi
    sleep 2
done

if [ "$ready" != "true" ]; then
    echo "错误：面板未在 ${WAIT_SECONDS} 秒内就绪，最近日志：" >&2
    docker logs --tail 30 easy_proxies >&2 || true
    exit 1
fi

echo "==> 已就绪"
docker ps --filter name=easy_proxies --format '容器：{{.Names}}  状态：{{.Status}}  镜像：{{.Image}}'
docker exec easy_proxies easy_proxies --version
echo ""
echo "代理入口（用户名/密码见 data/config.yaml）："
echo "  HTTP   http://<用户名>:<密码>@<本机IP>:2323"
echo "  SOCKS5 socks5://<用户名>:<密码>@<本机IP>:2323"
echo "  粘性会话端口：2324"
echo "面板：http://<本机IP>:${DASHBOARD_PORT}/"
echo "查看日志：docker compose logs -f"
