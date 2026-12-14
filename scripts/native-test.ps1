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
    -e STATE_DIR=/state `
    -e STRM_ROOT=/app/strm `
    -e LITEPAN_URL=http://host.docker.internal:5212 `
    -e LITEPAN_USERNAME=admin `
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
