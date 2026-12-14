# 原生 115 / STRM / Emby & 飞牛反代测试支线

分支：`feat/native-litepan-port-test`
版本：`0.1.55-native.1`

> 目标：把 LitePan 的 115 登录保活、STRM 任务、播放 302、Emby/飞牛反代与离线完成联动
> 移植进 Ark-push。LitePan 登录仍保留为可选回退，不破坏现有部署。

## 界面入口

- **顶部导航 → 仪表盘**：存储账号在线、搜索索引、演员目录、STRM 任务、后台任务、运行状态与快捷入口。
- **顶部导航 → 存储账号**：统一网盘账号列表、115 原生直连 OAuth、账号操作菜单（打开 / 编辑 / 禁用 / 默认 / 刷新 / 删除）、云下载、云下载记录和回收站；「添加账号」弹窗内提供 LitePan 账号登录、115 原生直连和多平台驱动，不再显示手动切换存储引擎的按钮。账号使用固定宽度小卡片，容量以圆形水位显示；低于 70% 为蓝色、70%～84% 为黄色、85%～94% 为橙色、95% 以上为红色。115 原生直连在线时，LitePan 中同驱动的 115 账号会合并到原生卡片，避免同一网盘重复显示。
- **设置 → 其他**：115 原生直连令牌、播放模式和多平台引擎保活设置；多平台引擎设置不再放在账号弹窗里。
- **设置 → 索引与扫描**：默认只需选择一次媒体总目录并点「开始扫描」；手动维护、自动扫描和高级缓存规则收在可折叠的「高级设置」中。
- **顶部导航 → 增强功能 → STRM 任务**：STRM 外部地址、STRM 任务、STRM 密钥列表。
- **顶部导航 → 增强功能 → 匹配服务**：Emby / Jellyfin / 飞牛影视 / WebDAV 配置与连接测试。
- **顶部导航 → 增强功能 → 反代配置**：Emby/飞牛反代配置。
- `http://127.0.0.1:17702/native` 仍保留为最小 API 冒烟页；日常使用和验收请打开主界面 `/`。

## 回归结果（2026-12-13）

- `scripts/integration-test.ps1`：**67 / 67 通过**，覆盖原生 115 与 LitePan 账号合并列表、按账号 ID 浏览、LitePan 多平台驱动/账号/概览/引擎设置、LitePan 服务端凭据清除与空密码复用、原生 115 文件操作、云下载记录删除、115 回收站读取/删除、演员目录、整理改名、垃圾清理、待生成联动、STRM 生成与去重、搜索索引刷新、302/本机代理播放、Emby/飞牛 PlaybackInfo 改写与 Stream 302、仪表盘聚合。
- 浏览器 UI 实测：顶部 Dock 为 `仪表盘 / 演员 / 存储 / 待生成 / 海报 / 插件 / 增强功能 / 存储账号 / 设置`；存储账号页显示账号操作菜单、115 原生直连、云下载（内含下载记录标签）和回收站；添加账号弹窗内包含 LitePan 账号登录、115 原生直连及多平台驱动；设置页不再出现重复的多平台引擎设置。
- 浏览器 UI 实测：仪表盘「管理账号」可跳到存储账号；增强功能三个标签（STRM 任务 / 匹配服务 / 反代配置）正常；STRM 任务「浏览」会打开源目录选择器，可选存储、筛选目录、进入子目录并回填路径。
- 浏览器 UI 实测：存储页显示 `文件 N · 文件夹 M`，文件筛选二级菜单包含视频 / 图片 / 音频 / 文档字幕 / 应用压缩包 / 其他；搜索 `ABC-001` 返回 6 条索引结果；演员、待生成、海报、插件页面均能正常渲染。
- 浏览器 UI 实测：仅登录 115 原生（没有 LitePan 凭据）时，浏览/播放/待生成/海报不再被错误提示去设置 LitePan；LitePan 账号没有凭据时仍会提示并跳转存储账号。
- 隔离容器备份/恢复回环通过：`storage_driver`、`playback_mode`、`strm_base_url`、Emby 反代配置和 API Key 可导出并恢复；恢复后 `115 / proxy / https://backup.example` 与导出前一致。

## 已实现并实测通过

### 1. 115 登录与保活

- 界面位置：**存储账号 → 115 原生直连**。卡片标注 OAuth 授权（`access_token` / `refresh_token`），提供打开、OAuth 登录/重新授权、刷新信息和删除账号。Ark 按账号自动路由，不再需要手动切换存储引擎。LitePan 当前 115 驱动也是官方 Open API OAuth，不含网页 Cookie 登录。
- 首次授权走 `https://oauth.litepan.top`，不需要自己注册 115 开放平台应用。
- 授权后 Ark 直接用 `refresh_token` 向 115 刷新，不再依赖 LitePan 进程。
- 令牌持久化：

```text
/state/creds/pan115.json
```

- 后台每 15 分钟提前刷新；接口返回 401 时也会自动刷新一次再重试。
- 实测：把 `expires_at` 改成过期时间后，第一次列表请求自动刷新并写回新令牌。

### 2. 原生 115 文件能力

- 列目录、按路径解析目录、文件信息、下载直链。
- 新建目录、重命名、移动、复制、删除。
- 离线任务：提交、任务列表、删除。
- 原生模式下 `/api/litepan/list`、`/api/litepan/offline` 会切到原生实现。

### 3. STRM 任务

- 任务持久化：

```text
/state/strm_tasks.json
```

- 任务弹窗按 LitePan 模型提供：任务名称、扫描方式（更新/全量/仅缺失）、分组目录、账号及目录浏览、API 补偿间隔、执行计划、递归、定时启用、排除目录/文件关键词。
- 支持递归扫描、定时执行、立即执行、删除任务。
- STRM 内容为 Ark 播放地址：

```text
http://<strm_base_url>/api/strm/play/<account>/<base64_file_id>?t=<token>&n=<name>
```

- 兼容普通秘钥：`?key=<key>`、`?t=<key>`、`X-Api-Key` 或 `Authorization: Bearer <key>` 均可用于播放鉴权。
- 播放地址默认 **302 跳转到 115 直链**；`playback_mode=proxy` 时本机代理。
- 全量任务会清理旧 STRM，但只删除“内容包含 Ark 播放地址和当前 token”的文件，用户自己的 `.strm` 不会被删。
- 实测：旧文件 `OLD-999.strm` 被删除，`keep-user.strm` 保留，已存在的同名文件计为 `skipped`。
- 编辑任务不会清空 `last_run / last_status / last_error / last_report`。

#### STRM 密钥列表

- 系统内置 `STRM 媒体访问` Key，可直接复制；刷新后旧播放地址需要重新生成 STRM。
- 普通秘钥最多 10 个，支持只读查询/任务执行类型、30/90/365 天或永不过期、启用禁用、刷新和删除。
- 持久化：

```text
/state/strm_keys.json
```

接口：

```text
GET    /api/strm/keys
POST   /api/strm/keys
POST   /api/strm/keys/system/rotate
POST   /api/strm/keys/{id}/toggle
POST   /api/strm/keys/{id}/rotate
DELETE /api/strm/keys/{id}
```

### 4. 离线完成联动

- `/api/push` 在原生模式提交 115 离线任务。
- 勾选 `organize_opts.auto_generate=true` 后，后台轮询离线任务，完成时自动整理并生成 STRM。
- 待生成登记会自动标记为 `generated`。
- 实测：mock 离线任务完成后，任务 `steps.auto=ok`，`ABC-001.strm` 自动生成。

### 5. Emby / 飞牛反代

- 独立端口监听，不影响 Ark 主端口。
- `PlaybackInfo` 改写：
  - `SupportsDirectPlay=true`
  - `SupportsDirectStream=true`
  - `SupportsTranscoding=false`
  - `Protocol=Http`
  - `IsRemote=true`
  - `DirectStreamUrl` 指向反代自身 `/Videos/<id>/stream?...`，避免客户端跨域直连 115。
  - 补齐 `MediaStreams` 中 `Type/Language/DisplayLanguage/Title/DisplayTitle`，避免部分客户端因 null 报错。
- 支持 `Videos/{id}/stream`、`Videos/{id}/original`、`Items/{id}/Download`、`Items/{id}/File`。
- 非直连客户端请求 Stream 时，反代会先解析 STRM，再 **单次 302 直接跳到 115 直链**，不再让客户端多跳一次。
- 支持 Range、HEAD、泛型 HTTP 透传。
- 支持 WebSocket 隧道（Emby/飞牛实时通道）。
- 飞牛自动补 `/emby` API 前缀，并支持 `路径=本地路径` 形式的 STRM 路径映射。
- 直连 STRM 客户端白名单：命中 `X-Emby-Client` / `X-Emby-Authorization` / `User-Agent` 时返回 `.strm` 文本，否则 302。

### 6. 原生演员目录与搜索兜底

- 原生 115 模式不再要求先启动 LitePan：演员桶探测、目录校验和搜索实时兜底都走 `pan115`。
- 演员匹配优先读 `/state/actor_paths.json`，再读 `/state/bucket_cache.json`，最后列 `mov-*` 演员桶。
- 搜索中文/日文关键词且索引未命中时，会实时探测演员桶并返回目录结果；已有索引时走本地 FTS，不额外扫描。
- 实测：空索引下 `彩月七緒` 返回 `Zpool/movies/mov/mov-A1/彩月七緒`，`桃園怜奈` 返回 `Zpool/movies/mov/mov-A2/桃園怜奈`。

### 7. 多平台存储账号

「顶部导航 → 存储账号」会读取 LitePan 的完整驱动注册表，并按每个驱动的 `fields` 动态生成登录表单。当前界面显示 9 个可用驱动：

```text
115_open
123_open
baidu_open
quark
guangya
onedrive
openlist
webdav
localfs
```

LitePan 标记为实验性的 `189_cloud` / `139_cloud` 仍从注册表返回，但默认不在账号弹窗中显示，避免把未验证驱动暴露给普通用户。

支持的能力：

- 驱动卡片选择、账号名称、启用/禁用、设为默认。
- 根据驱动字段自动生成密码、下拉、数字、布尔和本地路径输入框。
- OAuth 驱动：打开授权页并轮询，成功后自动回填 `access_token`、`refresh_token` 等字段。
- 扫码驱动：显示二维码并轮询，成功后自动回填 Cookie/Token。
- 刷新账号资料、删除账号、账号状态和空间用量展示。
- 编辑账号时，未修改的令牌字段不会重复覆盖。

接口（Ark 作为同源代理，浏览器不需要直接访问 LitePan 管理端口）：

```text
GET    /api/storage/drivers
GET    /api/storage/accounts
POST   /api/storage/accounts
PUT    /api/storage/accounts/{id}
DELETE /api/storage/accounts/{id}
POST   /api/storage/accounts/{id}/toggle
POST   /api/storage/accounts/{id}/set-default
POST   /api/storage/accounts/{id}/refresh-profile
POST   /api/storage/oauth/start
GET    /api/storage/oauth/status/{id}
POST   /api/storage/oauth/confirm/{id}
POST   /api/storage/qr/start
POST   /api/storage/qr/poll
```

> 多平台账号管理复用已配置的 LitePan 登录引擎，通过 Ark 后端代理 LitePan 的
> `/api/admin/drivers`、`/api/admin/accounts`、`/api/oauth/*`、`/api/qr/*`。
> 不复制 LitePan Go 源码进入 MIT 仓库。没有配置 LitePan 管理凭据时，115 原生直连仍可用，
> 但其他多平台驱动不可用；页面会明确提示先在「存储账号 → 添加账号 → LitePan 账号登录」保存连接。

### 8. 多平台引擎设置

「存储账号 → 添加账号 → LitePan 账号登录」把 LitePan 的连接配置合并进来；引擎保活、日志、OAuth 代理和账号显示设置位于「设置 → 其他」：

```text
auth_active_refresh_enabled   智能主动认证刷新
log_level                     日志级别 debug / info / warn / error
log_retention_days            日志保留天数 1-365
oauth_server_url              OAuth 代理服务地址
account_show_profile          显示账号信息
account_show_membership       显示会员标签
```

接口：

```text
GET /api/storage/settings
PUT /api/storage/settings
```

保存后立即写入 LitePan，并同步刷新账号列表。关闭「显示账号信息」后账号卡片不再显示昵称/手机号/邮箱；
关闭「显示会员标签」后不再显示 VIP / SVIP 标签。

「网盘账号显示」两项带有 `?` 悬浮说明，和 LitePan 一致：

- 显示账号信息：在网盘账号卡片第二行显示昵称、手机号或邮箱；关闭后显示创建时间。
- 显示会员标签：在网盘账号名称后显示该网盘返回的 VIP 或 SVIP 标签。

### 9. 运行概况仪表盘

顶部导航「仪表盘」只聚合 Ark 自己的真实数据，不复制 LitePan 的 FUSE、缓存空间和日志占位：

- 存储账号接入数与在线状态、下载模式（302 / 本机代理）。
- SQLite FTS5 搜索索引条数与就绪状态。
- 演员目录数量与作品数；未扫描时显示 0，不伪造数据。
- STRM 任务总数、启用数、正常/异常数与播放文件数。
- 后台任务：STRM、待生成、Emby/飞牛媒体反代。
- 运行状态：版本、启动时间、运行时长、搜索后端、播放模式、FFmpeg 状态、状态目录可写性。
- 快捷入口：搜索媒体、待生成、STRM 任务、媒体反代，以及「管理账号」跳转。

接口：

```text
GET /api/dashboard
```

## 本地测试

Windows 一键启动（构建 + mock + 测试容器）：

```powershell
powershell -ExecutionPolicy Bypass -File scripts\native-test.ps1
```

已构建过镜像、只想重启容器：

```powershell
powershell -ExecutionPolicy Bypass -File scripts\native-test.ps1 -SkipBuild
```

下面是手动步骤。

### 1. 构建

```bash
docker build -t ark-push:native-test .
```

Dockerfile 已使用 BuildKit cargo cache；只改 Rust 代码时不会重新下载依赖。

### 2. 启动 mock（无 115 账号时）

```bash
docker run -d --name mock115 \
  -p 19090:19090 \
  -v "$PWD/tests/mock_115.mjs:/app/mock.mjs:ro" \
  node:20-alpine node /app/mock.mjs
```

### 3. 启动测试容器

```bash
docker run -d --name ark-push-native-test \
  -p 17702:5866 \
  -p 18097:18097 \
  -p 18098:18098 \
  -e STATE_DIR=/state \
-e STRM_ROOT=/app/strm \
  -e LITEPAN_URL=http://host.docker.internal:5212 \
  -e LITEPAN_USERNAME=admin \
  -e LINK_ENABLED=off \
  -e PAN115_API_BASE=http://host.docker.internal:19090 \
  -e PAN115_REFRESH_URL=http://host.docker.internal:19090/open/refreshToken \
  -e EMBY_PROXY_PORT=18097 \
  -e EMBY_URL=http://host.docker.internal:19090 \
  -e FNOS_PROXY_PORT=18098 \
  -e FNOS_URL=http://host.docker.internal:19090 \
  -v ./data/native-test/state:/state \
-v ./data/native-test/strm:/app/strm \
  ark-push:native-test
```

### 4. 写入测试令牌

```text
/state/creds/pan115.json
{"access_token":"mock-access","refresh_token":"mock-refresh","expires_at":9999999999,"updated_at":1}
```

### 5. 打开页面

```text
http://127.0.0.1:17702/
```

默认账号密码：`admin / admin`。主界面顶部「仪表盘」查看运行概况；「增强功能」用于 STRM 任务/密钥、匹配服务和反代；顶部「存储账号」用于网盘账号管理、LitePan 登录、115 原生直连、云下载、云下载记录和回收站，账号按 ID 自动路由；设置 → 其他用于 115 直连令牌、播放模式和多平台引擎保活；设置 → 索引与扫描默认只需选择一次媒体总目录并点「开始扫描」。

多平台存储账号联调时，可另外启动一个 LitePan 测试容器，把它映射到 5212，并在
「存储账号 → 添加账号 → LitePan 账号登录」中填写测试地址/账号/密码。不要把测试密码写入仓库或 compose。

### 6. 关键接口

```bash
# 登录，取 token
curl -s -X POST http://127.0.0.1:17702/api/auth/login \
  -H "Content-Type: application/json" \
  -d '{"username":"admin","password":"admin"}'

# 列目录
curl -s -X POST http://127.0.0.1:17702/api/pan115/list \
  -H "X-Auth-Token: <token>" -H "Content-Type: application/json" \
  -d '{"parent_id":"0"}'

# 生成 STRM
curl -s -X POST http://127.0.0.1:17702/api/strm/generate \
  -H "X-Auth-Token: <token>" -H "Content-Type: application/json" \
  -d '{"path":"mock","output_folder":"mock","recursive":true}'

# 播放地址应返回 302
curl -I "http://127.0.0.1:17702/api/strm/play/0/MTIz?t=<strm_token>&n=ABC-001.mp4"

# 普通秘钥播放（示例 key 从 /api/strm/keys 获取）
curl -I "http://127.0.0.1:17702/api/strm/play/0/MTIz?key=<key>&n=ABC-001.mp4"

# 原生演员目录
curl -s -X POST http://127.0.0.1:17702/api/actor/dirs \
  -H "X-Auth-Token: <token>" -H "Content-Type: application/json" \
  -d '{"names":["彩月七緒"],"root":"Zpool/movies/mov"}'

# Emby PlaybackInfo 应被改写
curl -s http://127.0.0.1:18097/Items/abc/PlaybackInfo

# 飞牛 PlaybackInfo（内部自动加 /emby）
curl -s http://127.0.0.1:18098/Items/abc/PlaybackInfo
```

## 生产配置

### 存储驱动

设置页或 `/api/settings`：

```json
{"storage_driver":"115"}
```

改回 LitePan：

```json
{"storage_driver":"litepan"}
```

原生令牌存在时默认使用 115；未连接原生 115 时自动回退 LitePan。

### 播放模式

```json
{"playback_mode":"redirect"}
```

- `redirect`：302 到 115 直链（推荐，速度最快）。
- `proxy`：Ark 本机代理，适合客户端不跟随 302 或需要隐藏直链的场景。

### STRM 公网地址

```json
{"strm_base_url":"https://你的-ark-域名"}
```

必须设置为 Emby/飞牛客户端能访问到的 Ark 地址，否则 STRM 里的播放地址不可用。

### 反代配置

```json
{
  "emby_proxy_enabled": true,
  "emby_proxy_port": "18097",
  "emby_url": "http://emby:8096",
  "emby_direct_strm_clients": "Infuse;SenPlayer",
  "fnos_proxy_enabled": true,
  "fnos_proxy_port": "18098",
  "fnos_url": "http://fnos:5666",
  "fnos_direct_strm_clients": "Infuse",
  "fnos_strm_path_maps": "/mnt/strm/litepan=/app/strm"
}
```

端口变更后需要重启容器才会重新监听。

界面保存的地址、端口、直连客户端和路径映射优先于 compose 环境变量；环境变量只作为尚未保存配置时的初始值。

## 与 LitePan 现有实现的差异（尚未完整移植）

以下能力 LitePan 有、本支线目前只做到可用的最小闭环，合并前需要确认是否继续补齐：

- 多平台驱动本身没有内嵌进 Ark，而是通过 Ark 后端代理 LitePan 管理接口；因此停掉 LitePan 后，除 115 原生直连外的多平台账号不可用。
- STRM 刮削元数据：NFO、海报、字幕文件的自动同步。
- STRM 签名：`/s/<signature>` 路径签名与密钥轮换。
- 路径型 STRM：`/api/strm/path/...`（按根目录 ID + 相对路径延迟解析）。
- ISO 文件名迁移、路径长度限制、冲突检测。
- STRM 运行历史、暂停/恢复、失败清单、删除工具。
- 飞牛管理接口：管理员登录、媒体库列表、触发扫描。
- Emby Web 播放器 `basehtmlplayer.js` 跨域补丁。
- 反代上游 HTTPS 自签证书忽略开关（目前沿用 reqwest 默认校验）。

## 合并建议

1. 在分支上继续本地验证：真实 115 授权、真实 Emby/飞牛各播放一次。
2. 确认 `strm_base_url`、反代端口、直连客户端白名单。
3. 需要元数据/签名/路径型 STRM 时，再按上面清单逐项补。
4. 验证通过后再合并 `main`；LitePan 回退路径保留，不做破坏性删除。
