param(
    [switch]$SkipBuild
)

$ErrorActionPreference = "Stop"
$root = Split-Path -Parent $PSScriptRoot
Set-Location $root

if (-not $SkipBuild) {
    docker build -t ark-push:native-test .
}

try {
    docker rm -f mock115 ark-push-native-test 2>$null | Out-Null
} catch {
}

$stateDir = Join-Path $root "data\native-test\state"
$strmDir = Join-Path $root "data\native-test\strm"
$credDir = Join-Path $stateDir "creds"
$cacheDir = Join-Path $stateDir "cache"
New-Item -ItemType Directory -Force -Path $credDir, $strmDir, $cacheDir | Out-Null

$movieIndexFixture = @{
    actors = @{
        "彩月七緒" = @{
            codes = @("ABC-001", "ABC-002")
            folders = @("Zpool/movies/mov/mov-A1/彩月七緒")
        }
        "桃園怜奈" = @{
            codes = @("XYZ-001")
            folders = @("Zpool/movies/mov/mov-A2/桃園怜奈")
        }
    }
} | ConvertTo-Json -Depth 10 -Compress
[IO.File]::WriteAllText(
    (Join-Path $cacheDir "movie_index.json"),
    $movieIndexFixture,
    (New-Object System.Text.UTF8Encoding($false))
)

# 集成测试只使用原生 115 与内置引擎；清掉上一次手工添加的多平台账号，
# 避免 localfs 测试账号触发 LitePan 的认证冷却，影响后续 STRM 测试。
$litepanDataDir = Join-Path $stateDir "litepan"
if (Test-Path -LiteralPath $litepanDataDir) {
    Get-ChildItem -LiteralPath $litepanDataDir -Force | ForEach-Object {
        $target = [System.IO.Path]::GetFullPath($_.FullName)
        if ($target.StartsWith([System.IO.Path]::GetFullPath($litepanDataDir), [System.StringComparison]::OrdinalIgnoreCase)) {
            Remove-Item -LiteralPath $target -Recurse -Force -ErrorAction SilentlyContinue
        }
    }
}
$litepanSessionFile = Join-Path $stateDir "litepan_session.json"
Remove-Item -LiteralPath $litepanSessionFile -Force -ErrorAction SilentlyContinue
@("strm_tasks.json", "strm_keys.json") | ForEach-Object {
    Remove-Item -LiteralPath (Join-Path $stateDir $_) -Force -ErrorAction SilentlyContinue
}
$arkStateFile = Join-Path $stateDir "state.json"
if (Test-Path -LiteralPath $arkStateFile) {
    $arkState = Get-Content -LiteralPath $arkStateFile -Raw | ConvertFrom-Json
    @(
        "emby_proxy_enabled", "emby_proxy_port", "emby_url", "emby_api_key",
        "emby_direct_strm_clients", "emby_proxy_configs",
        "fnos_proxy_enabled", "fnos_proxy_name", "fnos_proxy_port", "fnos_url",
        "fnos_api_key", "fnos_direct_strm_clients", "fnos_strm_path_maps",
        "local_account"
    ) | ForEach-Object {
        $arkState.settings.PSObject.Properties.Remove($_)
    }
    $arkState | ConvertTo-Json -Depth 30 -Compress | Set-Content -Encoding utf8 $arkStateFile
}

# 自动目录缓存每次测试从空库开始（容器内 5 秒内会后台同步 mock 目录树）。
Get-ChildItem -LiteralPath $stateDir -Filter "netcache.db*" -ErrorAction SilentlyContinue |
    ForEach-Object { Remove-Item -LiteralPath $_.FullName -Force -ErrorAction SilentlyContinue }
$legacyIndexDir = Join-Path $stateDir "fileindex"
if (Test-Path -LiteralPath $legacyIndexDir) {
    $resolvedLegacy = [System.IO.Path]::GetFullPath($legacyIndexDir)
    if ($resolvedLegacy.StartsWith([System.IO.Path]::GetFullPath($stateDir), [System.StringComparison]::OrdinalIgnoreCase)) {
        Remove-Item -LiteralPath $resolvedLegacy -Recurse -Force -ErrorAction SilentlyContinue
    }
}

$enginePasswordFile = Join-Path $stateDir "litepan\admin_password"
if (Test-Path -LiteralPath $enginePasswordFile) {
    $enginePassword = (Get-Content -LiteralPath $enginePasswordFile -Raw).Trim()
}

# 回归夹具：故意写入历史版本可能产生的重复/错误前缀缓存，
# 启动后应自动规整为唯一的完整路径。
$actorPathFixture = @{
    "-1:彩月七緒" = @(
        "Zpool/movies/mov/mov-A1/彩月七緒",
        "movies/mov/mov-A1/彩月七緒",
        "Zpool/Zpool/movies/mov/mov-A1/彩月七緒",
        "彩月七緒"
    )
    "-1:桃園怜奈" = @(
        "Zpool/movies/mov/mov-A2/桃園怜奈",
        "Zpool/Zpool/movies/mov/mov-A2/桃園怜奈"
    )
} | ConvertTo-Json -Depth 5 -Compress
[IO.File]::WriteAllText(
    (Join-Path $stateDir "actor_paths.json"),
    $actorPathFixture,
    (New-Object System.Text.UTF8Encoding($false))
)

$credFile = Join-Path $credDir "pan115.json"
if (-not (Test-Path $credFile)) {
    '{"access_token":"mock-access","refresh_token":"mock-refresh","expires_at":9999999999,"updated_at":1}' |
        Set-Content -Encoding ascii $credFile
}

docker run -d --name mock115 `
    -p 19090:19090 `
    -v "${root}\tests\mock_115.mjs:/app/mock.mjs:ro" `
    node:20-alpine node /app/mock.mjs | Out-Null

docker run -d --name ark-push-native-test `
    -p 17702:5866 `
    -p 18097:18097 `
    -p 18098:18098 `
    -p 15211:15211 `
    -e STATE_DIR=/state `
    -e STRM_ROOT=/app/strm `
    -e ARK_EMBEDDED_ENGINE=on `
    -e NETCACHE_AUTO_SYNC=on `
    -e ARK_LITEPAN_PORT=15211 `
    -e LITEPAN_URL=http://host.docker.internal:15211 `
    -e LINK_ENABLED=off `
    -e PAN115_API_BASE=http://host.docker.internal:19090 `
    -e PAN115_REFRESH_URL=http://host.docker.internal:19090/open/refreshToken `
    -e EMBY_PROXY_PORT=18097 `
    -e EMBY_URL=http://host.docker.internal:19090 `
    -e EMBY_API_KEY=mock-key `
    -e EMBY_DIRECT_STRM_CLIENTS=Infuse `
    -e FNOS_PROXY_PORT=18098 `
    -e FNOS_URL=http://host.docker.internal:19090 `
    -e FNOS_API_KEY=mock-key `
    -e FNOS_DIRECT_STRM_CLIENTS=Infuse `
    -v "${stateDir}:/state" `
    -v "${strmDir}:/app/strm" `
    ark-push:native-test | Out-Null

Start-Sleep -Seconds 5
docker ps --filter "name=mock115" --filter "name=ark-push-native-test" `
    --format "table {{.Names}}`t{{.Status}}`t{{.Ports}}"

Write-Host ""
Write-Host "Test page: http://127.0.0.1:17702/native"
Write-Host "Default login: admin / admin"
Write-Host "Emby proxy: http://127.0.0.1:18097"
Write-Host "FNOS proxy: http://127.0.0.1:18098"
Write-Host ""
Write-Host "Set strm_base_url on /native before testing STRM and proxy playback."
