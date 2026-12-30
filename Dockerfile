# syntax=docker/dockerfile:1
FROM golang:1.27-bookworm AS engine-builder
# 内置多平台存储引擎：LitePan 以本地子进程运行，用户不需要单独部署或登录。
ARG LITEPAN_REPO=https://github.com/Ponphil/LitePan.git
ARG LITEPAN_REF=v1.0.0
ENV GOTOOLCHAIN=local \
    CGO_ENABLED=0 \
    GOPROXY=https://goproxy.cn,https://proxy.golang.org,direct
WORKDIR /src
RUN git clone --depth 1 --branch "$LITEPAN_REF" "$LITEPAN_REPO" .
COPY docker/litepan-force-refresh.patch /tmp/litepan-force-refresh.patch
RUN git apply /tmp/litepan-force-refresh.patch
RUN --mount=type=cache,target=/go/pkg/mod \
    go mod download
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    go test ./internal/auth -run '^TestManualRefreshRecentlyDone$'
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    go build -trimpath -ldflags="-s -w" -o /out/litepan ./cmd/litepan

FROM rust:1.90-bookworm AS builder
WORKDIR /app
# 网络抖动时自动重试，避免一次超时整层重来
ENV CARGO_NET_RETRY=10 \
    CARGO_HTTP_TIMEOUT=120 \
    CARGO_HTTP_MULTIPLEXING=false
COPY Cargo.toml Cargo.lock ./
COPY src ./src
COPY ui/ark-cli.sh ./ui/ark-cli.sh
COPY ui/crawler-web.html ./ui/crawler-web.html
# 关键：依赖源码/编译产物全部走 BuildKit 持久缓存。
# 只改业务代码时不会再重新下载 crates，也不会从零编译依赖。
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/usr/local/cargo/git \
    --mount=type=cache,target=/app/target \
    cargo build --release \
 && cp /app/target/release/ark-push /app/ark-push

FROM debian:bookworm-slim
RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates curl fuse3 tzdata wget cifs-utils nfs-common smbclient \
 && rm -rf /var/lib/apt/lists/*
WORKDIR /app
# UI 先复制：以后只改 Rust 代码时，这一层内容不变，可被 Docker/GHCR 直接复用。
COPY ui /app/ui
# 最后才是每次发布都会变化的二进制层，旧层可以安全 prune。
COPY --from=builder /app/ark-push /usr/local/bin/ark-push
COPY --from=engine-builder /out/litepan /usr/local/bin/litepan
COPY docker-entrypoint.sh /docker-entrypoint.sh
RUN chmod +x /docker-entrypoint.sh
ENV TZ=Asia/Shanghai \
    HTTP_PORT=5866 \
    CRAWLER_WEB_PORT=5867 \
    STATE_DIR=/state \
    STRM_ROOT=/app/strm \
    UI_DIR=/app/ui \
    ARK_EMBEDDED_ENGINE=on \
    LINK_ENABLED=off \
    LOG_LEVEL=info
EXPOSE 5866 5867
VOLUME ["/state"]
HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=5 \
  CMD wget -qO- "http://127.0.0.1:${HTTP_PORT:-5866}/health" || exit 1
ENTRYPOINT ["/docker-entrypoint.sh"]
CMD ["serve"]
