# Ark-push

> **内置多平台存储引擎 + 115 原生直连（Rust 重写版）** · 不依赖 Meilisearch · 单端口 `5866`
>
> 版本号见 [`Cargo.toml`](./Cargo.toml) 与 GitHub Releases；镜像标签见下方 GHCR 地址。

Ark-push 是 `Arkpan-push` 的 Rust 重写实现：搜索、离线推送、STRM、演员资料、备份等工作流全部在容器内完成，并内置多平台存储引擎（115 / 123 / 百度 / 夸克 / OneDrive / OpenList / WebDAV / 本地存储等）。**不需要另外部署或登录 LitePan**；添加网盘账号时直接选择驱动并授权即可。它**移除了 Meilisearch 进程和 `/meili_data` 卷**，全文检索改为进程内嵌的 SQLite FTS5 索引。

## 主要特性

- 单进程 HTTP 服务（工作台、播放器、油猴脚本、插件 SDK 均在 `5866` 端口）
- 爬虫影院：把已添加爬虫抓到的视频按发布者做成海报墙网页，直接在浏览器/手机播放（容器内直接访问 `/crawler-web`，或独立预览端口 `5867`；不落盘）
- 认证：PBKDF2-SHA256 + HttpOnly Cookie，支持 `X-Auth-Token` / `X-Ark-Key`
- 内置多平台存储引擎：容器内自动启动并保活，无需用户登录 LitePan，不占用宿主机端口
- 115 原生直连：OAuth/refresh token 保活、文件管理、离线、302 直连或本机代理播放
- 存储账号：115 / 123 / 百度 / 夸克 / OneDrive / OpenList / WebDAV / 本地存储等驱动直接登录；115 网页 Cookie 与本地存储可独立使用
- STRM 任务与密钥、Emby / 飞牛 PlaybackInfo 改写与 Stream 302 反代、运行仪表盘
- 推送作业与待生成管理（SQLite `pending.db`）
- 内嵌搜索：SQLite FTS5 trigram + 拼音别名，支持 `filter`/`sort`/`highlight`/`facets`
- 文件与目录 BFS 索引、演员资料与目录匹配、兼容旧版加密备份
- CLI：`serve`、`sync`、`link`、`doctor`、`probe`、`push`
- 空载内存约 6–10 MB（旧版约 500 MB）

> 功能以实际代码为准。部分兼容接口为占位实现，详见 [`src/server.rs`](./src/server.rs) 的路由与 handler。

## 快速开始

```bash
cd Ark-push
docker compose up -d          # 默认拉取 GHCR 预构建镜像
# 打开 http://<NAS-IP>:5866，默认账号 admin / admin，登录后请立即修改密码
# 爬虫影院：http://<NAS-IP>:5866/crawler-web（增强功能 → 爬虫影院可开关；设置与海报比例在影院右上角 ⚙）
```

完整安装、配置、备份与排错见 **[INSTALL.md](./INSTALL.md)**。

## 部署

### Docker Compose（推荐）

仓库根目录的 `docker-compose.yml` 默认从 GHCR 拉取预构建镜像，完整模板如下：

```yaml
services:
  ark-push:
    image: ghcr.io/ouyangyouzi/ark-push:latest
    # build: .   # 想本地编译时才取消注释，并把 image 改成 ark-push:local
    container_name: ark-push
    restart: unless-stopped
    # 和 LitePan 一样使用 host 模式；Web 里改反代端口后立即生效
    network_mode: host
    environment:
      - TZ=Asia/Shanghai
      - STATE_DIR=/state
      - STRM_ROOT=/app/strm
      - LOG_LEVEL=info
    volumes:
      # 必挂：登录状态、凭据、索引、数据库、任务配置
      - ./data/state:/state
      # STRM 输出目录示例（容器内固定 /app/strm）
      # 示例 1：默认放在项目目录
      - ./data/strm:/app/strm
      # 示例 2：NAS /volume1/media/strm
      # - /volume1/media/strm:/app/strm
      # 示例 3：Emby/飞牛看到的 /mnt/strm
      # - /mnt/strm:/app/strm
```

- 所有网盘账号都在 Web「存储账号 → 添加账号」中登录，不需要在 compose 中写账号、密码或域名。
- 内置多平台引擎默认开启；`ARK_EMBEDDED_ENGINE=off` 仅用于高级用户改接外部 LitePan。
- `network_mode: host` 下 Web 里设置的反代端口直接监听宿主机；STRM 输出目录固定为容器内 `/app/strm`，请按上面示例挂载可写目录供 Emby/飞牛读取。
- 若报 `401 Unauthorized` / `denied`：先 `docker login ghcr.io`，或到仓库 **Packages → ark-push → Package settings → Change visibility → Public**。
- 想换成自己 fork 的镜像，把 `image` 改成 `ghcr.io/<你的用户名>/<仓库名>:latest`。

workflow 自动推送的标签：`latest`、`main`、`sha-<提交哈希>`。

### 其他方式

```bash
# 从源码本地构建：取消 compose 里的 build 注释、image 改 ark-push:local
docker compose up -d --build

# 本地直接运行（需 Rust 1.90+ 与相关环境变量）
cargo run --release -- serve

# 开发模式（热重载，端口 17701）
docker compose -f docker-compose.dev.yml up -d --build
```

## 配置

全部环境变量见 **[.env.example](./.env.example)**。网盘账号凭据保存在容器 `/state`，由内置引擎自动加载和刷新。

常用项：`HTTP_PORT`、`STATE_DIR`、`STRM_ROOT`、`ARK_EMBEDDED_ENGINE`、`LINK_ENABLED`、`SYNC_INTERVAL_MIN`、`LINK_INTERVAL_MIN`、`OFFLINE_TIMEOUT_MIN`、`NETCACHE_TTL_SEC`、`NETCACHE_SYNC_INTERVAL_SEC`、`STRM_WATCH_NETWORK`、`STRM_WATCH_INTERVAL_SEC`、`STRM_WATCH_FULL_INTERVAL_SEC`、`ALLOW_NETWORK_FS_SCAN`、`LOG_LEVEL`、`TZ`。布尔值支持 `1`/`true`/`on`/`yes`/`y`。

> NAS 保护：当 `STRM_ROOT` 或本地存储根目录位于 SMB / NFS / FUSE 等网络文件系统时，Ark-push 默认关闭后台递归目录监听，并跳过高开销的全盘递归匹配扫描（仍支持目录浏览、直链播放、下载和按已知目录直接读取）。如确实需要恢复网络盘递归扫描，可设置 `STRM_WATCH_NETWORK=1` 或 `ALLOW_NETWORK_FS_SCAN=1`，并通过 `STRM_WATCH_INTERVAL_SEC` / `STRM_WATCH_FULL_INTERVAL_SEC` 控制频率。

> 云盘防风控与认证保活：所有云盘 API 共用全局限速（`CLOUD_API_MIN_INTERVAL_MS`，默认 2000ms 叠加随机抖动）；遇到 429/限流/风控提示会进入全局指数冷却。115 原生 Cookie/扫码登录使用与登录端一致的设备 UA，并与「存储引擎 → 智能主动认证刷新」开关绑定：OAuth token 到期前 15 分钟预刷新，失败按指数退避；Cookie 模式仅在空闲时按 `PAN115_COOKIE_CHECK_INTERVAL_SEC`（默认 6 小时）低频校验，失效后标记并暂停后台请求，不会高频刷接口。任务繁忙或同一账号多工具共用时建议关闭主动刷新。

数据全部在 `/state`（`state.json`、`pending.db`、`search_fts.db`、`netcache.db`、`creds/`）。目录缓存与搜索索引为派生数据，可删除后由后台自动重建；`state.json` 与 `pending.db` 建议备份。

## CLI

```bash
ark-push serve                 # 启动 HTTP 服务（默认）
ark-push sync [--full]         # 一次性同步本地 STRM 搜索索引
ark-push link [--dry-run]      # 触发 STRM 任务
ark-push doctor                # 健康检查
ark-push probe                 # 存储引擎能力探测
ark-push push --magnet <URL> [--target <路径>] [--file-name <名称>]
```

容器内可用 `docker compose exec ark-push ark-push doctor` 调用。

## 与旧版的主要差异

搜索后端由 Meilisearch 改为 SQLite FTS5 trigram + BM25；中文用 trigram 子串匹配并写入拼音别名，错字容忍弱于 Meili；改用 HTTP/1.1 keep-alive；索引文件由 Meili 数据目录改为 `/state/search_fts.db`。接口入口保持兼容，排序结果可能与旧版不同。

## 更新与磁盘占用

更新时不需要重新下载整个镜像：Docker 会按层复用，只有二进制层会变化。

推荐用自带脚本更新并清理被替换下来的旧镜像层：

```bash
sh scripts/update.sh
```

等价于：

```bash
docker compose pull
docker compose up -d --force-recreate
docker image prune -f
docker builder prune -f --filter "until=24h"
```

注意：

- `docker image prune -f` 只删除 dangling 镜像（旧 `latest` 被替换后留下的层），不会删除运行中容器的镜像。
- 不要使用 `docker image prune -a`，它会删除所有未被容器引用的镜像（包括你其它服务的旧镜像）。
- UI 层已经在 Dockerfile 中放在二进制之前，只改 Rust 代码时 UI 层会被复用。
- `/state` 是唯一需要持久化的数据卷，不要放进镜像。

## 许可

仅限个人学习与自用，跟随上游 LitePan 项目用途。
