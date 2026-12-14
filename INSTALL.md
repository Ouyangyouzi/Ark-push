# Ark-push 安装与部署指南

本文覆盖从零部署、配置、备份到排错的完整流程。若只想快速启动，见 [README.md 快速开始](./README.md#快速开始)。

---

## 前置条件

| 方式 | 要求 |
|------|------|
| Docker Compose（推荐） | Docker 20.10+ 且包含 `docker compose` 插件；2 GB 以上可用内存 |
| GHCR 镜像 | 同上，且能访问 `ghcr.io` |
| 源码运行 | Rust 1.90+（`rustup`）、`git`；若需要静态资源，保留仓库中的 `ui/` 目录 |

Ark-push **内置多平台存储引擎**：115 / 123 / 百度 / 夸克 / OneDrive / OpenList / WebDAV / 本地存储等驱动都在容器内运行，用户直接在 Web「存储账号 → 添加账号」中登录，不需要另外部署 LitePan，也不需要填写 LitePan 地址或账号。115 网页 Cookie 与本地存储可以脱离多平台驱动独立使用。

---

## 方式一：Docker Compose 一键部署（推荐）

### 1. 获取代码

```bash
git clone https://github.com/Ouyangyouzi/Ark-push.git
cd Ark-push
```

### 2. 检查 Compose 模板

仓库自带的 `docker-compose.yml` 已经是可直接运行的模板，默认从 GHCR 拉取预构建镜像：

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
      - ./data/strm:/app/strm
      # - /volume1/media/strm:/app/strm
      # - /mnt/strm:/app/strm
```

关于 `image` 这一行：

- `ghcr.io/ouyangyouzi/ark-push:latest` 是**完整的远程拉取地址**：`ghcr.io` 是仓库域名，`ouyangyouzi/ark-push` 是你的仓库路径，`latest` 是标签。因为模板里没有 `build`，`docker compose up` 会直接拉取它，不会在本机编译。
- 若看到 `ark-push:latest` 这种没有域名和路径的名字，那是**本地镜像标签**，Docker 会去 Docker Hub 找同名官方镜像（找不到就报错）——它不是你的 GHCR 拉取地址。
- 想换成自己 fork 的镜像，把这一行改成 `ghcr.io/<你的用户名>/<仓库名>:latest`。

按实际情况调整：

- **端口**：host 模式下直接在 Web 设置里改监听端口，不需要写 `ports` 映射。
- **需要本地 STRM / 海报目录**：取消注释 `./data/strm:/app/strm`，并改成实际路径。

也可以在仓库根目录放一个 `.env` 文件（参考 `.env.example`）来覆盖变量，Compose 会自动读取。

### 3. 启动

```bash
# GHCR 包若为私有，先登录（或把包改为 Public，见方式二）
docker login ghcr.io

docker compose up -d
```

首次会从 GHCR 拉取镜像，通常几秒到几十秒。查看进度：

```bash
docker compose logs -f ark-push
```

### 4. 验证

```bash
curl http://localhost:5866/health
# {"ok":true,"service":"ark-push"}

docker compose ps          # 状态应为 Up，健康检查为 healthy
docker compose exec ark-push ark-push doctor
```

浏览器打开 `http://<NAS-IP>:5866`，使用默认账号 `admin` / `admin` 登录。

### 5. 首次登录后必做

1. **修改密码**：「设置 → 账号与安全」。默认密码仅用于首次登录。
2. **添加存储账号**：「存储账号 → 添加账号」直接选择 115 / 123 / 百度 / 夸克 / OneDrive / OpenList / WebDAV / 本地存储；115 网页 Cookie 也可单独登录。
3. **配置索引根目录**：在设置页填写需要索引的网盘根目录（`roots`）。
4. **触发首次索引**：「设置 → 同步」或 `docker compose exec ark-push ark-push sync --full`。

---

## 方式二：从源码本地构建（Compose）

若不想用 GHCR 镜像，可以自己编译。修改 `docker-compose.yml`：

```yaml
image: ark-push:local   # 本地镜像名，Docker 不会去远程拉这个名字
build: .                # 取消这行注释，让 Compose 从 Dockerfile 构建
```

```bash
docker compose up -d --build
```

首次会下载 Rust 基础镜像并编译依赖，通常需要几分钟。此方式不需要登录 GHCR。

### GHCR 私有包处理

方式一默认从 GHCR 拉取。GHCR 包默认是私有的，两种解决办法任选其一：

- **匿名拉取**：进入 GitHub 仓库 → 右侧 **Packages** → ark-push → **Package settings** → **Change visibility → Public**。
- **保持私有**：拉取前先登录,用有 `read:packages` 权限的 GitHub Token：

```bash
echo "<TOKEN>" | docker login ghcr.io -u Ouyangyouzi --password-stdin
```

### 自己 fork 后构建

fork 仓库后，把 compose 里的 `image` 改成 `ghcr.io/<你的用户名>/<仓库名>:latest`。首次需要在仓库 **Actions** 页点击允许 workflow 运行，并确认 `Settings → Actions → General → Workflow permissions` 中勾选了 `read and write permissions`（用于推送 GHCR）。

---

## 方式三：从源码本地运行

适合开发调试，或在不支持 Docker 的环境中使用。

### 1. 安装 Rust

```bash
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh
rustc --version    # 需 1.90+
```

Windows 请从 [rustup.rs](https://rustup.rs/) 下载安装器。

### 2. 构建

```bash
git clone https://github.com/Ouyangyouzi/Ark-push.git
cd Ark-push
cargo build --release
```

产物位于 `target/release/ark-push`。

### 3. 配置并运行

```bash
export STATE_DIR=./data/state
export UI_DIR=./ui
export HTTP_PORT=5866

mkdir -p "$STATE_DIR"
./target/release/ark-push serve
```

Windows PowerShell 中用 `$env:STATE_DIR = "./data/state"` 设置环境变量。

> 源码运行同样使用内置多平台引擎，但需要自行准备 `litepan` 可执行文件并通过 entrypoint 启动；日常部署建议直接用 Docker 镜像。

---

## 开发模式（热重载）

```bash
docker compose -f docker-compose.dev.yml up -d --build
# 访问 http://<NAS-IP>:17701
```

特点：

- 整个项目目录挂载到容器 `/app`，修改 `src/*.rs` 后 `cargo watch --poll` 自动重编译重启
- 修改 `ui/*` 后刷新浏览器即生效
- 状态仍保存在 `./data/state`，重建容器不会丢登录与待生成
- 使用 `--poll` 兼容 Windows / NAS 的 bind mount（inotify 不一定能收到宿主变更）

首次启动会安装 `cargo-watch` 并编译依赖，CPU 会短暂升高，编译完成后回落。日常使用请用正式 Compose，不要长期运行 dev 容器。

---

## 配置参考

完整环境变量模板见 `.env.example`。常用项：

| 变量 | 默认值 | 说明 |
|------|--------|------|
| `HTTP_PORT` | `5866` | 监听端口 |
| `STATE_DIR` | `/state` | 状态目录（必须可写） |
| `STRM_ROOT` | `/app/strm` | STRM / 海报根目录 |
| `UI_DIR` | `/app/ui` | 静态资源目录 |
| `ARK_EMBEDDED_ENGINE` | `on` | 内置多平台存储引擎；`off` 时改接外部 LitePan（高级用法） |
| `ARK_LITEPAN_PORT` | `15211` | 内置引擎在容器内监听的端口（仅 127.0.0.1） |
| `LINK_ENABLED` | `on` | STRM 定时调度 |
| `PUSH_ALLOW_ANON` | `off` | 允许匿名推送 |
| `SYNC_INTERVAL_MIN` | `10` | 索引同步间隔（分钟） |
| `LINK_INTERVAL_MIN` | `60` | STRM 任务间隔（分钟） |
| `OFFLINE_TIMEOUT_MIN` | `120` | 离线任务超时（分钟） |
| `NETDISK_MAX_DIRS` | `20000` | 网盘 BFS 最大目录数 |
| `LOG_LEVEL` | `info` | `trace` / `debug` / `info` / `warn` / `error` |
| `TZ` | `Asia/Shanghai` | 时区 |

布尔变量接受 `1` / `true` / `on` / `yes` / `y`，其他值视为 false。

### 数据与备份

`/state` 目录内容：

| 文件 | 说明 | 能否删除 |
|------|------|----------|
| `state.json` | 设置、会话、认证信息 | 否（删除会重置登录与配置） |
| `pending.db` | 待生成任务 | 否 |
| `search_fts.db` | FTS5 全文索引 | 可删除，之后重建 |
| `fileindex/*.json` | 文件与目录索引 | 可删除，之后重建 |
| `creds/` | 网盘 / 外部服务连接凭据 | 可删除，需重新登录 |
| `cache/`、`avatars/` | 缓存与头像 | 可删除 |

推荐备份方式：

```bash
# 停止容器后打包，避免 SQLite WAL 文件不一致
docker compose down
tar -czf ark-push-state-$(date +%F).tar.gz ./data/state
docker compose up -d
```

也可以在 Web 界面使用「备份 → 导出」，生成兼容旧版格式的加密备份文件。

### 升级

```bash
cd Ark-push
git pull
docker compose up -d --build     # 源码构建方式
# 或
docker compose pull && docker compose up -d   # GHCR 镜像方式
```

升级前建议先备份 `/state`。

---

## 常见问题排查

### 容器反复重启

```bash
docker compose logs --tail=200 ark-push
```

常见原因：`STATE_DIR` 无写权限、`5866` 端口被占用、内置引擎无法启动（查看 `docker compose logs ark-push` 与 `/state/litepan.log`）。

### 健康检查失败

确认容器内可访问 `http://127.0.0.1:5866/health`。若改过 `HTTP_PORT`，Compose 中的健康检查会自动读取该变量。

### 内置存储引擎启动失败

```bash
docker compose exec ark-push ark-push doctor
docker compose logs --tail=100 ark-push
```

- 内置引擎日志：`/state/litepan.log`
- 确认 `ARK_EMBEDDED_ENGINE` 没有被误设为 `off`
- 内置引擎只监听容器内 `127.0.0.1:15211`，不会暴露到局域网
- 如果端口被占用，可设置 `ARK_LITEPAN_PORT=其他端口`

### 搜索无结果

1. 确认已在设置页填写索引根目录（`roots`）
2. 执行一次 `ark-push sync --full`
3. 查看 `/api/stats` 的 `numberOfDocuments` 是否大于 0
4. 若索引损坏，删除 `data/state/search_fts.db` 后重新同步

### 内存占用高

空载 RSS 约 6–10 MB。若内存增长明显，通常是 `fileindex/<account>.json` 过大。可降低 `NETDISK_MAX_DIRS`（默认 20000）减少遍历量。

### 端口冲突

修改 `docker-compose.yml` 中的端口映射，例如 `"7702:5866"`，然后 `docker compose up -d`。

---

## 卸载

```bash
docker compose down
# 若需彻底清除数据（不可恢复）：
# rm -rf ./data/state
```

卸载前请确认已导出需要的备份。
