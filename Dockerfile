# syntax=docker/dockerfile:1
FROM rust:1.90-bookworm AS builder
WORKDIR /app
# 网络抖动时自动重试，避免一次超时整层重来
ENV CARGO_NET_RETRY=10 \
    CARGO_HTTP_TIMEOUT=120 \
    CARGO_HTTP_MULTIPLEXING=false
COPY Cargo.toml Cargo.lock ./
COPY src ./src
# 关键：依赖源码/编译产物全部走 BuildKit 持久缓存。
# 只改业务代码时不会再重新下载 crates，也不会从零编译依赖。
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/usr/local/cargo/git \
    --mount=type=cache,target=/app/target \
    cargo build --release \
 && cp /app/target/release/ark-push /app/ark-push

FROM debian:bookworm-slim
RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates tzdata wget \
 && rm -rf /var/lib/apt/lists/*
WORKDIR /app
# UI 先复制：以后只改 Rust 代码时，这一层内容不变，可被 Docker/GHCR 直接复用。
COPY ui /app/ui
# 最后才是每次发布都会变化的二进制层，旧层可以安全 prune。
COPY --from=builder /app/ark-push /usr/local/bin/ark-push
ENV TZ=Asia/Shanghai \
    HTTP_PORT=7701 \
    STATE_DIR=/state \
    STRM_ROOT=/app/strm \
    UI_DIR=/app/ui \
    LITEPAN_URL=http://host.docker.internal:5211 \
    LITEPAN_USERNAME=admin \
    LINK_ENABLED=on \
    LINK_115=off \
    LOG_LEVEL=info
EXPOSE 7701
VOLUME ["/state"]
HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=5 \
  CMD wget -qO- "http://127.0.0.1:${HTTP_PORT:-7701}/health" || exit 1
ENTRYPOINT ["/usr/local/bin/ark-push"]
CMD ["serve"]
