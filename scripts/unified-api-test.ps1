$ErrorActionPreference = "Stop"
$base = "http://127.0.0.1:17702"
$session = New-Object Microsoft.PowerShell.Commands.WebRequestSession
$script:passed = 0

function Check($condition, $message) {
    if (-not $condition) {
        Write-Host "FAIL  $message" -ForegroundColor Red
        throw "TEST FAILED: $message"
    }
    Write-Host "PASS  $message" -ForegroundColor Green
    $script:passed++
}

function Invoke-Json($method, $path, $payload) {
    $params = @{
        Uri = "$base$path"
        Method = $method
        WebSession = $session
        ContentType = "application/json; charset=utf-8"
    }
    if ($null -ne $payload) {
        $json = $payload | ConvertTo-Json -Depth 20 -Compress
        $params.Body = [System.Text.Encoding]::UTF8.GetBytes($json)
    }
    Invoke-RestMethod @params
}

$login = Invoke-Json "Post" "/api/auth/login" @{ username = "admin"; password = "admin" }

$status = Invoke-Json "Get" "/api/ark/v1/status" $null
Check ($status.ok -eq $true -and $status.api -eq "ark-v1") "统一接口 status 可用"
Check ($null -ne $status.search -and $null -ne $status.match -and $null -ne $status.push -and $null -ne $status.risk) "status 暴露缓存/风控/推送信息"

$idx = Invoke-Json "Post" "/api/ark/v1/search" @{ keyword = "ABC-001"; mode = "index"; account_id = -1 }
Check ($idx.ok -eq $true -and $idx.api -eq "ark-v1" -and $idx.mode -eq "index") "统一搜索 index 模式"
Check (@($idx.items).Count -ge 1) "统一搜索 index 命中索引"

$live = Invoke-Json "Post" "/api/ark/v1/search" @{ keyword = "ABC-001"; mode = "live"; account_id = -1 }
Check ($live.ok -eq $true -and $live.api -eq "ark-v1" -and $live.mode -eq "live") "统一搜索 live 模式"
Check (@($live.items | Where-Object { $_.name -eq "ABC-001.mp4" }).Count -ge 1) "统一搜索 live 命中原生 115 文件"
$live2 = Invoke-Json "Post" "/api/ark/v1/search" @{ keyword = "ABC-001"; mode = "live"; account_id = -1 }
Check ($live2.ok -eq $true -and $live2.cached -eq $true) "统一搜索 live 命中缓存"

$auto = Invoke-Json "Post" "/api/ark/v1/search" @{ keyword = "水戸かな"; account_id = 0 }
Check ($auto.ok -eq $true -and $auto.api -eq "ark-v1") "统一搜索 auto 模式"

$match = Invoke-Json "Post" "/api/ark/v1/match" @{ code = "JUR-919"; actors = @("彩月七緒") }
Check ($match.ok -eq $true -and $match.api -eq "ark-v1" -and $match.mode -eq "match") "统一匹配接口"
Check (@($match.items | Where-Object { $_.name -eq "JUR-919.mp4" }).Count -ge 1) "统一匹配找到演员目录文件"

$matchDir = Invoke-Json "Post" "/api/ark/v1/match-dir" @{ code = "JUR-919"; root = ""; refresh = $false }
Check ($matchDir.ok -eq $true -and $matchDir.api -eq "ark-v1") "统一 match-dir 接口"

$localCfg = Invoke-Json "Post" "/api/local/config" @{ name = "unified-local"; root_path = "/app/strm" }
Check ($localCfg.configured -eq $true) "统一测试准备本地存储"
$play = Invoke-Json "Post" "/api/ark/v1/play" @{ account_id = -2; file_id = "mock/ABC-001.strm"; name = "ABC-001.strm" }
Check ($play.ok -eq $true -and $play.api -eq "ark-v1" -and $play.kind -eq "redirect") "统一播放接口本地 STRM"

$accounts = Invoke-Json "Post" "/api/ark/v1/accounts" @{}
Check ($accounts.ok -eq $true -and $accounts.api -eq "ark-v1") "统一账号列表接口"

$dirs = Invoke-Json "Post" "/api/ark/v1/dirs" @{ account_id = -2; depth = 2; max_dirs = 100 }
Check ($dirs.ok -eq $true -and $dirs.api -eq "ark-v1") "统一目录树接口"

$list = Invoke-Json "Post" "/api/ark/v1/list" @{ account_id = -2; path = "mock" }
Check ($list.ok -eq $true -and $list.api -eq "ark-v1") "统一列目录接口"

$actorDirs = Invoke-Json "Post" "/api/ark/v1/actor/dirs" @{ names = @("彩月七緒"); root = ""; refresh = $false }
Check ($actorDirs.ok -eq $true -and $actorDirs.api -eq "ark-v1") "统一演员目录接口"

$byCode = Invoke-Json "Post" "/api/ark/v1/actor/by-code" @{ code = "ABC-001" }
Check ($byCode.ok -eq $true -and $byCode.api -eq "ark-v1") "统一番号演员接口"

$matchFolders = Invoke-Json "Post" "/api/ark/v1/match-folders" @{ prefixes = @("彩月"); limit = 10 }
Check ($matchFolders.ok -eq $true -and $matchFolders.api -eq "ark-v1") "统一文件夹匹配接口"

$dlSet = Invoke-Json "Get" "/api/ark/v1/settings/downloader" $null
Check ($dlSet.ok -eq $true -and $dlSet.api -eq "ark-v1" -and $null -ne $dlSet.match_scope) "统一 M3U8 设置读取"
$dlSetPost = Invoke-Json "Post" "/api/ark/v1/settings/m3u8" @{ concurrency = 2; max_retries = 3 }
Check ($dlSetPost.ok -eq $true -and $dlSetPost.api -eq "ark-v1") "统一 M3U8 设置写入"

$cpSet = Invoke-Json "Get" "/api/ark/v1/settings/cloud-push" $null
Check ($cpSet.ok -eq $true -and $cpSet.api -eq "ark-v1" -and $null -ne $cpSet.match_scope) "统一云推送设置读取"

$cloudPush = Invoke-Json "Post" "/api/ark/v1/push" @{
    mode = "cloud"
    urls = @("magnet:?xt=urn:btih:unifiedapitest")
    target_path = "mock"
    file_name = "UNI-001"
    organize = $false
}
Check ($cloudPush.ok -eq $true -and $cloudPush.api -eq "ark-v1" -and $cloudPush.mode -eq "cloud" -and -not [string]::IsNullOrWhiteSpace([string]$cloudPush.task_id)) "统一云推送接口"
$cloudTask = Invoke-Json "Get" ("/api/ark/v1/tasks/" + $cloudPush.task_id) $null
Check ($cloudTask.ok -eq $true -and $cloudTask.api -eq "ark-v1" -and $cloudTask.kind -eq "offline") "统一任务查询(云推送)"

$m3u8Push = Invoke-Json "Post" "/api/ark/v1/push" @{
    mode = "m3u8"
    url = "http://127.0.0.1:19090/demo.m3u8"
    title = "UNI-M3U8"
}
Check ($m3u8Push.ok -eq $true -and $m3u8Push.api -eq "ark-v1" -and $m3u8Push.mode -eq "m3u8" -and -not [string]::IsNullOrWhiteSpace([string]$m3u8Push.task_id)) "统一 M3U8 推送接口"
$m3u8Task = Invoke-Json "Get" ("/api/ark/v1/tasks/" + $m3u8Push.task_id) $null
Check ($m3u8Task.ok -eq $true -and $m3u8Task.api -eq "ark-v1" -and $m3u8Task.kind -eq "downloader") "统一任务查询(M3U8)"

$autoM3u8 = Invoke-Json "Post" "/api/ark/v1/push" @{
    url = "http://127.0.0.1:19090/demo2.m3u8"
    title = "UNI-AUTO-M3U8"
}
Check ($autoM3u8.ok -eq $true -and $autoM3u8.mode -eq "m3u8") "统一推送 auto 识别 M3U8"

$autoCloud = Invoke-Json "Post" "/api/ark/v1/push" @{
    urls = @("magnet:?xt=urn:btih:unifiedauto")
    target_path = "mock"
    file_name = "UNI-002"
    organize = $false
}
Check ($autoCloud.ok -eq $true -and $autoCloud.mode -eq "cloud") "统一推送 auto 识别云推送"

$allTasks = Invoke-Json "Get" "/api/ark/v1/tasks?kind=all" $null
Check ($allTasks.ok -eq $true -and $allTasks.api -eq "ark-v1" -and @($allTasks.tasks).Count -ge 2) "统一任务列表(全部)"
$allTasksFlat = @($allTasks.tasks | Where-Object { $_.id -eq $m3u8Push.task_id })[0]
Check ($null -ne $allTasksFlat -and $allTasksFlat.kind -eq "downloader" -and $allTasksFlat.status -eq $allTasksFlat.state -and $null -ne $allTasksFlat.task) "统一任务列表保留旧任务字段"

$cancel = Invoke-Json "Post" ("/api/ark/v1/tasks/" + $m3u8Push.task_id + "/cancel") @{}
Check ($cancel.ok -eq $true -and $cancel.api -eq "ark-v1") "统一任务取消"
$del = Invoke-Json "Delete" ("/api/ark/v1/tasks/" + $m3u8Push.task_id) $null
Check ($del.ok -eq $true -and $del.api -eq "ark-v1") "统一任务删除"
$batchDel = Invoke-Json "Post" "/api/ark/v1/tasks/delete" @{ ids = @($autoM3u8.task_id) }
Check ($batchDel.ok -eq $true -and $batchDel.api -eq "ark-v1" -and [int]$batchDel.deleted -eq 1) "统一任务批量删除"

$offlineAlias = Invoke-Json "Post" "/api/ark/v1/offline" @{
    urls = @("magnet:?xt=urn:btih:unifiedofflinealias")
    target_path = "mock"
    file_name = "UNI-003"
    organize = $false
}
Check ($offlineAlias.ok -eq $true -and $offlineAlias.mode -eq "cloud") "统一 offline 别名"

$cpCache = Invoke-RestMethod -Uri "$base/api/ark/v1/cache/settings?owner=cloud_push" -Method Get -WebSession $session
Check ($cpCache.ok -eq $true -and $cpCache.api -eq "ark-v1" -and $cpCache.owner -eq "cloud_push" -and $null -ne $cpCache.policy) "统一云推送缓存设置读取"
$m3u8Cache = Invoke-Json "Get" "/api/ark/v1/cache/settings?owner=m3u8" $null
Check ($m3u8Cache.ok -eq $true -and $m3u8Cache.api -eq "ark-v1" -and $m3u8Cache.owner -eq "m3u8" -and $null -ne $m3u8Cache.policy) "统一 M3U8 缓存设置读取"
$cacheSave = Invoke-Json "Post" "/api/ark/v1/cache/settings" @{ owner = "cloud_push"; policy = @{ enabled = $true; emby_verify = $true; ttl_hours = 24 } }
Check ($cacheSave.ok -eq $true -and $cacheSave.api -eq "ark-v1" -and $cacheSave.policy.ttl_hours -eq 24) "统一缓存设置保存"
$cacheReset = Invoke-Json "Post" "/api/ark/v1/cache/reset-stats" @{ owner = "cloud_push" }
Check ($cacheReset.ok -eq $true -and $cacheReset.api -eq "ark-v1" -and $cacheReset.owner -eq "cloud_push") "统一缓存统计重置"
$cacheClear = Invoke-Json "Post" "/api/ark/v1/cache/clear" @{ owner = "cloud_push" }
Check ($cacheClear.ok -eq $true -and $cacheClear.api -eq "ark-v1" -and $cacheClear.owner -eq "cloud_push") "统一缓存清空"

$badMode = $null
try {
    Invoke-Json "Post" "/api/ark/v1/search" @{ keyword = "ABC"; mode = "bogus" } | Out-Null
} catch {
    $badMode = $_
}
Check ($null -ne $badMode) "统一搜索拒绝非法 mode"

$unauthSession = New-Object Microsoft.PowerShell.Commands.WebRequestSession
$unauthCode = "200"
try {
    Invoke-RestMethod -Uri "$base/api/ark/v1/status" -Method Get -WebSession $unauthSession -ErrorAction Stop | Out-Null
} catch {
    $unauthCode = [string]$_.Exception.Response.StatusCode.value__
}
Check ($unauthCode -eq "401") "统一接口未登录返回 401"

Write-Host ""
Write-Host "UNIFIED API TESTS PASSED: $script:passed checks" -ForegroundColor Green
