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
New-Item -ItemType Directory -Force -Path $credDir, $strmDir | Out-Null

$enginePasswordFile = Join-Path $stateDir "litepan\admin_password"
if (Test-Path -LiteralPath $enginePasswordFile) {
    $enginePassword = (Get-Content -LiteralPath $enginePasswordFile -Raw).Trim()
    $engineSessionFile = Join-Path $stateDir "litepan_session.json"
    if ($enginePassword -and (Test-Path -LiteralPath $engineSessionFile)) {
        $engineSession = Get-Content -LiteralPath $engineSessionFile -Raw | ConvertFrom-Json
        if ($engineSession.base -eq "http://127.0.0.1:15211") {
            $engineSession.base = "http://host.docker.internal:15211"
            $engineSession | ConvertTo-Json -Depth 10 -Compress | Set-Content -Encoding utf8 $engineSessionFile
        }
    }
}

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
    -e ARK_LITEPAN_PORT=15211 `
    -e LINK_ENABLED=off `
    -e PAN115_API_BASE=http://host.docker.internal:19090 `
    -e PAN115_REFRESH_URL=http://host.docker.internal:19090/open/refreshToken `
    -e EMBY_PROXY_PORT=18097 `
    -e EMBY_URL=http://host.docker.internal:19090 `
    -e EMBY_DIRECT_STRM_CLIENTS=Infuse `
    -e FNOS_PROXY_PORT=18098 `
    -e FNOS_URL=http://host.docker.internal:19090 `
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
