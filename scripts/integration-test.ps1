$ErrorActionPreference = "Stop"
$base = "http://127.0.0.1:17702"
$root = Split-Path -Parent $PSScriptRoot
$session = New-Object Microsoft.PowerShell.Commands.WebRequestSession
$script:passed = 0

# 清空 STRM 测试目录，保证反代读取的是本次生成的干净文件。
$strmRoot = [System.IO.Path]::GetFullPath((Join-Path $root "data/native-test/strm"))
if (Test-Path -LiteralPath $strmRoot) {
    Get-ChildItem -LiteralPath $strmRoot -Force | ForEach-Object {
        $target = [System.IO.Path]::GetFullPath($_.FullName)
        if ($target.StartsWith($strmRoot, [System.StringComparison]::OrdinalIgnoreCase)) {
            Remove-Item -LiteralPath $target -Recurse -Force -ErrorAction SilentlyContinue
        }
    }
}

function Pass($message) {
    Write-Host "PASS  $message" -ForegroundColor Green
    $script:passed++
}

function Check($condition, $message) {
    if (-not $condition) {
        Write-Host "FAIL  $message" -ForegroundColor Red
        throw "TEST FAILED: $message"
    }
    Pass $message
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

function Post-Json($path, $payload) {
    Invoke-Json "Post" $path $payload
}

function Get-LocationHeader($headersFile) {
    $line = @(Get-Content -LiteralPath $headersFile) | Where-Object { $_ -match '(?i)^location:\s*(.+)$' } | Select-Object -First 1
    if (-not $line) { return "" }
    ([regex]::Match($line, '(?i)^location:\s*(.+)$')).Groups[1].Value.Trim()
}

function Get-Json($path) {
    Invoke-Json "Get" $path $null
}

function Get-Names($listResponse) {
    @($listResponse.items | ForEach-Object { [string]$_.name })
}

Write-Host "== Ark-push native integration test ==" -ForegroundColor Cyan

$login = Post-Json "/api/auth/login" @{ username = "admin"; password = "admin" }
Check ($login.ok -eq $true) "管理员登录"

# 不先打开目录，直接验证后台自动目录缓存已提供全局演员搜索。
$arkCacheSearch = $null
for ($i = 0; $i -lt 30; $i++) {
    $arkCacheSearch = Post-Json "/api/ark/search" @{ keyword = "彩月七緒"; account_id = 0 }
    if (@($arkCacheSearch.items | Where-Object {
        $_.is_dir -eq $true -and [string]$_.path -eq "Zpool/movies/mov/mov-A1/彩月七緒"
    }).Count -ge 1) { break }
    Start-Sleep -Milliseconds 500
}
Check (@($arkCacheSearch.items | Where-Object {
    $_.is_dir -eq $true -and [string]$_.path -eq "Zpool/movies/mov/mov-A1/彩月七緒"
}).Count -ge 1) "自动目录缓存无需先打开目录即可全局搜索演员"

$settings = Get-Json "/api/settings"
Check ($settings.storage_driver -eq "115") "存储驱动为原生 115"
Check ($settings.pan115.connected -eq $true) "原生 115 已连接"
$nativeProfile = Get-Json "/api/pan115/profile"
Check ($nativeProfile.ok -eq $true -and $nativeProfile.nickname -eq "Mock115" -and [long]$nativeProfile.used_bytes -eq 750 -and [long]$nativeProfile.total_bytes -eq 1000) "115 原生账号资料与容量"
Invoke-Json "Post" "/api/settings" @{ cleanup_accounts = @(-1, 999) } | Out-Null
$cleanupSettings = Get-Json "/api/settings"
Check (@($cleanupSettings.cleanup_accounts) -contains -1) "垃圾清理范围支持原生 115 账号"
Check (@($cleanupSettings.cleanup_accounts) -contains 999) "垃圾清理范围支持多账号"
Invoke-Json "Post" "/api/settings" @{ cleanup_accounts = @() } | Out-Null
Invoke-Json "Post" "/api/settings" @{ strm_base_url = $base } | Out-Null
$combinedAccounts = Post-Json "/api/litepan/accounts" @{}
$nativeAccount = @($combinedAccounts.accounts | Where-Object { [int]$_.id -eq -1 })
Check ($nativeAccount.Count -eq 1 -and $nativeAccount[0].native -eq $true) "浏览账号列表包含 115 原生直连"
$nativeBrowse = Post-Json "/api/litepan/list" @{ account_id = -1; path = "mock" }
Check ((Get-Names $nativeBrowse) -contains "ABC-001.mp4") "115 原生账号可按账号 ID 浏览"

$lpStatus = Get-Json "/api/litepan/status"
$staleLitePanCreds = @{
    litepan_url = "http://127.0.0.1:9"
    username = "stale-user"
    password = "stale-password"
}
$staleAccounts = Invoke-Json "Post" "/api/litepan/accounts" $staleLitePanCreds
Check (@($staleAccounts.accounts).Count -gt 0) "内置多平台引擎忽略浏览器旧 LitePan 地址"
$lpCredFile = Join-Path $root "data/native-test/state/creds/litepan.json"
if ($lpStatus.connected -and (Test-Path -LiteralPath $lpCredFile)) {
    $lpCred = Get-Content -Raw -LiteralPath $lpCredFile | ConvertFrom-Json
    $lpDeleted = Invoke-Json "Delete" "/api/litepan/creds" $null
    Check ($lpDeleted.ok -eq $true -and $lpDeleted.cleared -eq $true) "LitePan 连接可从服务端清除"
    $lpAfterDelete = Get-Json "/api/litepan/creds"
    if ($lpAfterDelete.saved -eq $true) {
        Write-Host "PASS  内置多平台引擎凭据由容器托管，清除外部连接不影响" -ForegroundColor Green
    } else {
        Check ($lpAfterDelete.saved -eq $false) "LitePan 清除后无服务端密码"
        $lpRestored = Post-Json "/api/litepan/creds" @{
            url = $lpCred.url
            username = $lpCred.username
            password = $lpCred.password
            insecure = [bool]$lpCred.insecure
        }
        Check ($lpRestored.ok -eq $true) "LitePan 连接已恢复"
        $lpBlank = Post-Json "/api/litepan/creds" @{
            url = $lpCred.url
            username = $lpCred.username
            password = ""
            insecure = [bool]$lpCred.insecure
        }
        Check ($lpBlank.ok -eq $true) "LitePan 空密码复用已保存凭据"
    }
} else {
    Write-Host "SKIP  LitePan 服务端凭据清理（测试容器未连接 LitePan）" -ForegroundColor Yellow
}

if ($lpStatus.connected) {
    $storageDrivers = Get-Json "/api/storage/drivers"
    $storageDriverItems = @($storageDrivers.data)
    Check ($storageDriverItems.Count -gt 0) "LitePan 多平台驱动列表"
    Check ((@($storageDriverItems | Where-Object { $_.name -eq "115_open" })).Count -ge 1) "LitePan 驱动包含 115 Open"
    $storageAccounts = Get-Json "/api/storage/accounts"
    Check ($storageAccounts.ok -eq $true) "LitePan 多平台账号列表"
    $storageOverview = Get-Json "/api/storage/overview"
    Check ($storageOverview.ok -eq $true) "LitePan 多平台概览"
    $engineSettings = Get-Json "/api/storage/settings"
    $engineItems = @($engineSettings.data.items)
    Check ($engineItems.Count -gt 0) "LitePan 多平台引擎设置读取"
    $authItem = @($engineItems | Where-Object { $_.key -eq "auth_active_refresh_enabled" })[0]
    $authValue = if ($null -ne $authItem.value) { [string]$authItem.value } else { [string]$authItem.default }
    Invoke-Json "Put" "/api/storage/settings" @{ auth_active_refresh_enabled = $authValue } | Out-Null
    $engineAfter = Get-Json "/api/storage/settings"
    $authAfter = @($engineAfter.data.items | Where-Object { $_.key -eq "auth_active_refresh_enabled" })[0]
    Check ([string]$authAfter.value -eq $authValue) "LitePan 多平台引擎设置保存"
} else {
    Write-Host "SKIP  LitePan 多平台驱动/账号/引擎设置（测试容器未连接 LitePan）" -ForegroundColor Yellow
}

$offlineTasks = Get-Json "/api/litepan/offline/tasks"
$offlineList = @($offlineTasks.tasks)
Check ($offlineList.Count -ge 1 -and [string]$offlineList[0].status -eq "success") "云下载记录读取与状态转换"
$offlineDeleted = Post-Json "/api/litepan/offline/tasks/delete" @{ task_ids = @("mockhash") }
Check ((@($offlineDeleted.deleted) -contains "mockhash")) "云下载记录可删除"
$offlineAfter = Get-Json "/api/litepan/offline/tasks"
Check ((@($offlineAfter.tasks)).Count -eq 0) "云下载记录删除后不再显示"

$offlineCaps = Get-Json "/api/litepan/offline/capabilities?account_id=-1"
Check ($offlineCaps.ok -eq $true -and $offlineCaps.supported -eq $true -and $offlineCaps.supports_urls -eq $true -and $offlineCaps.supports_torrent -eq $true) "原生 115 离线下载能力"

$torrentPath = Join-Path $env:TEMP "ark-offline-test.torrent"
[IO.File]::WriteAllText(
    $torrentPath,
    "d4:infod6:lengthi123e4:name8:test.mp4ee",
    (New-Object System.Text.UTF8Encoding($false))
)
$prepRaw = & curl.exe -s -H "Cookie: lps_session=$($login.token)" `
    -F "account_id=-1" -F "file=@$torrentPath;filename=test.torrent" `
    "$base/api/litepan/offline/torrent/prepare"
$torrentPrep = $prepRaw | ConvertFrom-Json
Check ($torrentPrep.ok -eq $true -and -not [string]::IsNullOrWhiteSpace([string]$torrentPrep.preparation_id) -and @($torrentPrep.files).Count -eq 1) "BT 种子上传解析与文件列表"
Check ($torrentPrep.selectable -eq $false) "原生 115 BT 种子标明整包提交"

$torrentSubmit = Post-Json "/api/litepan/offline/torrent" @{
    account_id = -1
    preparation_id = [string]$torrentPrep.preparation_id
    wanted = @(0)
    target_parent_id = "1"
    target_display_path = "mock"
}
Check ($torrentSubmit.ok -eq $true -and @($torrentSubmit.submitted).Count -ge 1) "BT 种子任务提交到原生 115"
$afterTorrentTasks = Get-Json "/api/litepan/offline/tasks?account_id=-1"
$torrentTask = @($afterTorrentTasks.tasks | Where-Object { [string]$_.name -eq "test.mp4" })
Check ($torrentTask.Count -eq 1) "BT 种子任务进入离线任务列表"
Post-Json "/api/litepan/offline/tasks/delete" @{
    account_id = -1
    task_ids = @([string]$torrentTask[0].task_id)
} | Out-Null

$urlSubmit = Post-Json "/api/litepan/offline" @{
    account_id = -1
    target_path = "mock"
    urls = @("magnet:?xt=urn:btih:urltest&dn=URL-Test.mp4")
    create_dirs = $true
}
Check ($urlSubmit.ok -eq $true -and -not [string]::IsNullOrWhiteSpace([string]$urlSubmit.id)) "云下载链接任务提交"
$urlJobState = ""
for ($i = 0; $i -lt 40; $i++) {
    Start-Sleep -Milliseconds 300
    $urlJob = Get-Json "/api/push/$($urlSubmit.id)"
    $urlJobState = [string]$urlJob.job.state
    if ($urlJobState -eq "done" -or $urlJobState -eq "error") { break }
}
Check ($urlJobState -eq "done") "云下载链接任务异步处理完成"
$afterUrlTasks = Get-Json "/api/litepan/offline/tasks?account_id=-1"
$urlTask = @($afterUrlTasks.tasks | Where-Object { [string]$_.name -eq "URL-Test.mp4" })
Check ($urlTask.Count -eq 1) "云下载链接任务进入离线任务列表"
$deleteUrlTask = Post-Json "/api/litepan/offline/tasks/delete" @{
    account_id = -1
    task_ids = @([string]$urlTask[0].task_id)
}
Check (@($deleteUrlTask.deleted).Count -eq 1) "新提交的云下载记录可删除"

$recycle = Get-Json "/api/recycle/items?account_id=0"
Check ($recycle.ok -eq $true -and $recycle.supported -eq $true) "115 原生回收站读取"
Check ((@($recycle.items)).Count -ge 1) "回收站记录存在"
$recycleDeleted = Post-Json "/api/recycle/delete" @{ account_id = 0; tids = @("rb1") }
Check ([int]$recycleDeleted.count -ge 1) "回收站记录可永久删除"
$recycleAfter = Get-Json "/api/recycle/items?account_id=0"
Check ((@($recycleAfter.items)).Count -eq 0) "回收站记录删除后不再显示"

$mock = Post-Json "/api/litepan/list" @{ path = "mock"; account_id = 0 }
Check ((Get-Names $mock) -contains "ABC-001.mp4") "网盘目录列表"

$created = Post-Json "/api/litepan/create-folder" @{ parent_id = "1"; name = "integration-temp"; account_id = 0 }
$folderId = [string]$created.result.id
Check (-not [string]::IsNullOrWhiteSpace($folderId)) "新建文件夹"

$cacheRenameFolder = Post-Json "/api/litepan/create-folder" @{ parent_id = "1"; name = "cache-rename-old"; account_id = -1 }
$cacheRenameId = [string]$cacheRenameFolder.result.id
Post-Json "/api/litepan/list" @{ path = "mock"; account_id = -1 } | Out-Null
Post-Json "/api/litepan/rename" @{ file_id = $cacheRenameId; new_name = "cache-rename-new"; account_id = -1 } | Out-Null
$oldCacheHits = Post-Json "/api/ark/search" @{ keyword = "cache-rename-old"; account_id = -1 }
$newCacheHits = Post-Json "/api/ark/search" @{ keyword = "cache-rename-new"; account_id = -1 }
Check ((@($oldCacheHits.items | Where-Object { [string]$_.path -eq "mock/cache-rename-old" })).Count -eq 0 -and
    (@($newCacheHits.items | Where-Object { [string]$_.path -eq "mock/cache-rename-new" })).Count -eq 1) "目录重命名后缓存不残留旧路径"
Post-Json "/api/litepan/delete" @{ file_ids = @($cacheRenameId); account_id = -1 } | Out-Null

Post-Json "/api/litepan/copy" @{ file_ids = @("123"); target_parent_id = $folderId; account_id = 0 } | Out-Null
$tempList = Post-Json "/api/litepan/list" @{ path = "mock/integration-temp"; account_id = 0 }
Check ((Get-Names $tempList) -contains "ABC-001.mp4") "复制文件到新文件夹"
$copied = @($tempList.items | Where-Object { $_.name -eq "ABC-001.mp4" })[0]
$copiedId = [string]$copied.id

Post-Json "/api/litepan/rename" @{ file_id = $copiedId; new_name = "TEST-001.mp4"; account_id = 0 } | Out-Null
$renamedList = Post-Json "/api/litepan/list" @{ path = "mock/integration-temp"; account_id = 0 }
Check ((Get-Names $renamedList) -contains "TEST-001.mp4") "文件重命名"

Post-Json "/api/litepan/move" @{ file_ids = @($copiedId); target_parent_id = "1"; account_id = 0 } | Out-Null
$movedList = Post-Json "/api/litepan/list" @{ path = "mock"; account_id = 0 }
Check ((Get-Names $movedList) -contains "TEST-001.mp4") "移动文件"

Post-Json "/api/litepan/delete" @{ file_ids = @($copiedId); account_id = 0 } | Out-Null
Post-Json "/api/litepan/delete" @{ file_ids = @($folderId); account_id = 0 } | Out-Null
$cleanupList = Post-Json "/api/litepan/list" @{ path = "mock"; account_id = 0 }
$cleanupNames = Get-Names $cleanupList
Check (-not ($cleanupNames -contains "TEST-001.mp4")) "删除文件"
Check (-not ($cleanupNames -contains "integration-temp")) "删除临时文件夹"

# 回归：批量删除嵌套目录时只清理目标子树，不能误删同前缀兄弟目录。
$keepFolder = Post-Json "/api/litepan/create-folder" @{ parent_id = "1"; name = "delete-boundary-keep"; account_id = -1 }
$killFolder = Post-Json "/api/litepan/create-folder" @{ parent_id = "1"; name = "delete-boundary"; account_id = -1 }
$keepId = [string]$keepFolder.result.id
$killId = [string]$killFolder.result.id
$keepChild = Post-Json "/api/litepan/create-folder" @{ parent_id = $keepId; name = "nested"; account_id = -1 }
$killChild = Post-Json "/api/litepan/create-folder" @{ parent_id = $killId; name = "nested"; account_id = -1 }
$keepChildId = [string]$keepChild.result.id
$killChildId = [string]$killChild.result.id
Post-Json "/api/litepan/list" @{ path = "mock"; account_id = -1 } | Out-Null
Post-Json "/api/litepan/delete" @{ file_ids = @($killId, $killChildId); account_id = -1 } | Out-Null
$boundaryList = Post-Json "/api/litepan/list" @{ path = "mock"; account_id = -1 }
$boundaryNames = Get-Names $boundaryList
Check ($boundaryNames -contains "delete-boundary-keep" -and -not ($boundaryNames -contains "delete-boundary")) "批量删除子树不误删同前缀目录"
$boundaryKeepList = Post-Json "/api/litepan/list" @{ path = "mock/delete-boundary-keep"; account_id = -1 }
Check ((Get-Names $boundaryKeepList) -contains "nested") "批量删除子树保留兄弟目录的子目录"
$boundarySearch = Post-Json "/api/ark/search" @{ keyword = "delete-boundary"; account_id = -1 }
Check (@($boundarySearch.items | Where-Object { [string]$_.path -eq "mock/delete-boundary-keep" }).Count -eq 1) "批量删除后索引保留同前缀目录"
Check (@($boundarySearch.items | Where-Object { [string]$_.path -eq "mock/delete-boundary" -or [string]$_.path -like "mock/delete-boundary/*" }).Count -eq 0) "批量删除后索引清理目标子树"
Post-Json "/api/litepan/delete" @{ file_ids = @($keepId, $keepChildId); account_id = -1 } | Out-Null

$renameRoot = Post-Json "/api/litepan/create-folder" @{ parent_id = "1"; name = "tree-rename-old"; account_id = -1 }
$renameRootId = [string]$renameRoot.result.id
$renameChild = Post-Json "/api/litepan/create-folder" @{ parent_id = $renameRootId; name = "tree-rename-child"; account_id = -1 }
Post-Json "/api/litepan/list" @{ path = "mock"; account_id = -1 } | Out-Null
Post-Json "/api/litepan/list" @{ path = "mock/tree-rename-old"; account_id = -1 } | Out-Null
Post-Json "/api/litepan/rename" @{ file_id = $renameRootId; new_name = "tree-rename-new"; account_id = -1 } | Out-Null
$renameList = Post-Json "/api/litepan/list" @{ path = "mock"; account_id = -1 }
Check ((Get-Names $renameList) -contains "tree-rename-new" -and -not ((Get-Names $renameList) -contains "tree-rename-old")) "目录重命名子树缓存更新"
$renameChildList = Post-Json "/api/litepan/list" @{ path = "mock/tree-rename-new"; account_id = -1 }
Check ((Get-Names $renameChildList) -contains "tree-rename-child") "目录重命名保留子目录"
$renameSearch = Post-Json "/api/ark/search" @{ keyword = "tree-rename"; account_id = -1 }
Check (@($renameSearch.items | Where-Object { [string]$_.path -eq "mock/tree-rename-new/tree-rename-child" }).Count -eq 1) "目录重命名后索引更新子目录路径"
Check (@($renameSearch.items | Where-Object { [string]$_.path -like "mock/tree-rename-old*" }).Count -eq 0) "目录重命名后索引不残留旧子树"
Post-Json "/api/litepan/delete" @{ file_ids = @($renameRootId); account_id = -1 } | Out-Null

$actorDirs = Post-Json "/api/actor/dirs" @{
    names = @("彩月七緒", "桃園怜奈")
    root = "Zpool/movies/mov"
}
$caiDirs = @($actorDirs.map."彩月七緒")
$momDirs = @($actorDirs.map."桃園怜奈")
Check ($caiDirs -contains "Zpool/movies/mov/mov-A1/彩月七緒") "演员目录匹配：彩月七緒"
Check ($momDirs -contains "Zpool/movies/mov/mov-A2/桃園怜奈") "演员目录匹配：桃園怜奈"
Check (@($caiDirs | Where-Object { $_ -like "Zpool/Zpool/*" }).Count -eq 0) "演员目录去除重复 Zpool 前缀"
Check (@($caiDirs | Where-Object { $_ -eq "movies/mov/mov-A1/彩月七緒" }).Count -eq 0) "演员目录相对路径归并为完整路径"
Check (@($caiDirs | Where-Object { $_ -eq "Zpool/movies/mov/mov-A1/彩月七緒" }).Count -eq 1) "演员目录候选自动去重"
Check (@($actorDirs.candidates | Where-Object {
    $_.name -eq "彩月七緒" -and $_.path -eq "Zpool/movies/mov/mov-A1/彩月七緒" -and
    $_.driver_label -eq "115网盘" -and [int]$_.account_id -eq -1
}).Count -eq 1) "演员目录返回驱动名称与账号"

$matchDir = Post-Json "/api/match" @{ code = "JUR-919"; root = "" }
Check ($matchDir.ok -eq $true) "番号匹配返回目录"
Check (@($matchDir.dirs | Where-Object { $_ -like "Zpool/Zpool/*" }).Count -eq 0) "番号匹配目录无重复前缀"
Check (@($matchDir.dir_items | Where-Object {
    $_.driver_label -eq "115网盘" -and [int]$_.account_id -eq -1
}).Count -ge 1) "番号匹配返回驱动名称"

# 回归：删除错误目录后，刷新匹配应只返回剩余的正确目录。
$wrongCreate = Post-Json "/api/litepan/create-folder" @{ account_id = -1; parent_id = "16"; name = "水戸かな" }
$rightCreate = Post-Json "/api/litepan/create-folder" @{ account_id = -1; parent_id = "13"; name = "水戸かな" }
Check ($wrongCreate.ok -eq $true -and $rightCreate.ok -eq $true) "创建同名演员目录回归夹具"
$wrongList = Post-Json "/api/litepan/list" @{ account_id = -1; path = "Zpool/movies/mov/mov-A2" }
$wrongFolder = @($wrongList.items | Where-Object { $_.name -eq "水戸かな" }) | Select-Object -First 1
$rightList = Post-Json "/api/litepan/list" @{ account_id = -1; path = "Zpool/movies/mov/mov-A1" }
$rightFolder = @($rightList.items | Where-Object { $_.name -eq "水戸かな" }) | Select-Object -First 1
Check ($null -ne $wrongFolder -and $null -ne $rightFolder) "同名演员回归目录可枚举"
$beforeDelete = Post-Json "/api/actor/dirs" @{ names = @("水戸かな"); root = ""; refresh = $true }
$beforePaths = @($beforeDelete.map."水戸かな")
Check (@($beforePaths | Where-Object { $_ -eq "Zpool/movies/mov/mov-A1/水戸かな" }).Count -eq 1 -and
    @($beforePaths | Where-Object { $_ -eq "Zpool/movies/mov/mov-A2/水戸かな" }).Count -eq 1) "刷新匹配可返回同名演员多个目录"
$delWrong = Post-Json "/api/litepan/delete" @{ account_id = -1; file_ids = @([string]$wrongFolder.id) }
Check ($delWrong.ok -eq $true) "删除错误的演员目录"
$afterDelete = Post-Json "/api/actor/dirs" @{ names = @("水戸かな"); root = ""; refresh = $true }
$afterPaths = @($afterDelete.map."水戸かな")
Check (@($afterPaths | Where-Object { $_ -eq "Zpool/movies/mov/mov-A2/水戸かな" }).Count -eq 0) "删除后不再返回已删目录"
Check (@($afterPaths | Where-Object { $_ -eq "Zpool/movies/mov/mov-A1/水戸かな" }).Count -eq 1) "删除错误目录后刷新仍能匹配正确目录"
$afterSearch = Post-Json "/api/litepan/search" @{ keyword = "水戸かな"; account_id = 0; parent_id = ""; path = "" }
$afterSearchPaths = @($afterSearch.items | Where-Object { $_.is_dir -eq $true } | ForEach-Object { [string]$_.path })
Check (@($afterSearchPaths | Where-Object { $_ -eq "Zpool/movies/mov/mov-A1/水戸かな" }).Count -ge 1) "删除后搜索仍能命中正确目录"
Check (@($afterSearchPaths | Where-Object { $_ -like "*mov-A2/水戸かな" }).Count -eq 0) "删除后搜索不返回已删目录"
Post-Json "/api/litepan/delete" @{ account_id = -1; file_ids = @([string]$rightFolder.id) } | Out-Null
Post-Json "/api/pan115/delete" @{ file_ids = @([string]$wrongFolder.id, [string]$rightFolder.id) } | Out-Null

$arkPlayLookup = Post-Json "/api/ark/find-by-code" @{
    code = "JUR-919"
    actors = @("彩月七緒")
}
Check (@($arkPlayLookup.items | Where-Object {
    $_.name -eq "JUR-919.mp4" -and $_.path -eq "Zpool/movies/mov/mov-A1/彩月七緒/JUR-919.mp4"
}).Count -ge 1) "Ark 播放查询可从演员目录实时找到未索引文件"

$actorBefore = Post-Json "/api/litepan/list" @{ path = "Zpool/movies/mov/mov-A1/彩月七緒"; account_id = 0 }
Check ((Get-Names $actorBefore) -contains "ABC-001") "整理前存在残留番号文件夹"
$actorResolved = Post-Json "/api/litepan/resolve" @{ path = "Zpool/movies/mov/mov-A1/彩月七緒"; account_id = 0 }
Check ($actorResolved.ok -eq $true -and [string]$actorResolved.parent_id -eq "14") "演员进入目录按完整路径解析"
$actorResolvedNative = Post-Json "/api/litepan/resolve" @{ path = "Zpool/movies/mov/mov-A1/彩月七緒"; account_id = -1 }
Check ($actorResolvedNative.ok -eq $true -and [string]$actorResolvedNative.parent_id -eq "14") "115 原生演员进入目录按完整路径解析"
$actorResolvedRelative = Post-Json "/api/litepan/resolve" @{ path = "movies/mov/mov-A1/彩月七緒"; account_id = 0 }
Check ($actorResolvedRelative.ok -eq $true -and [string]$actorResolvedRelative.parent_id -eq "14" -and [string]$actorResolvedRelative.path -like "Zpool/movies/mov/mov-A1/*") "LitePan 演员相对目录自动补全根路径"
$actorResolvedRelativeNative = Post-Json "/api/litepan/resolve" @{ path = "movies/mov/mov-A1/彩月七緒"; account_id = -1 }
Check ($actorResolvedRelativeNative.ok -eq $true -and [string]$actorResolvedRelativeNative.parent_id -eq "14" -and [string]$actorResolvedRelativeNative.path -like "Zpool/movies/mov/mov-A1/*") "115 原生演员相对目录自动补全根路径"

$strmTask = @{
    name = "integration-mock"
    path = "mock"
    output_folder = "integration-mock"
    scan_mode = "update"
    interval_min = 360
    enabled = $false
    recursive = $true
}
$strmSettings = @{
    strm_default_scan_interval = 360
    strm_task_concurrency = 3
    strm_min_file_size_mb = 0
    strm_conflict_policy = "size_desc"
    strm_default_extensions = "mp4;mkv;avi;mov;wmv;flv;ts;m2ts;mpg;mpeg;webm;m4v;iso;rmvb;mp3;flac;aac;wav;m4a"
    strm_signature_enabled = $false
    strm_iso_filename_enabled = $false
    strm_auto_detect_enabled = $true
}
Invoke-Json "Post" "/api/settings" $strmSettings | Out-Null
$strmSettingsSaved = Get-Json "/api/settings"
Check ([int]$strmSettingsSaved.strm_default_scan_interval -eq 360) "播放与调度：默认扫描间隔保存"
Check ([int]$strmSettingsSaved.strm_task_concurrency -eq 1) "播放与调度：任务并发强制串行（风控安全）"
Check ([string]$strmSettingsSaved.strm_conflict_policy -eq "size_desc") "播放与调度：冲突策略保存"
Check ([string]$strmSettingsSaved.strm_default_extensions -like "*mp4*") "播放与调度：默认文件类型保存"
Check ($strmSettingsSaved.strm_auto_detect_enabled -eq $true) "播放与调度：自动检测 STRM 变化开关保存"

$mockBefore = Post-Json "/api/litepan/list" @{ path = "mock"; account_id = -1 }
$mockItems = @($mockBefore.items | ForEach-Object {
    @{ id = [string]$_.id; name = [string]$_.name; size = [int64]$_.size; is_dir = [bool]$_.is_dir }
})
$oneOffStatus = Post-Json "/api/litepan/strm-status" @{
    account_id = -1
    parent_id = "1"
    path = "mock"
    dirs = @("mock")
    items = $mockItems
}
Check ([int]$oneOffStatus.status.pending_strm -eq 0 -and $oneOffStatus.status.one_off -eq $true) "未匹配 STRM 任务的目录不误报缺少文件"
$oneOffGenerate = Post-Json "/api/litepan/strm-generate" @{
    account_id = -1
    parent_id = "1"
    path = "mock"
    dirs = @("mock")
    items = $mockItems
}
Check ([int]$oneOffGenerate.result.created -ge 1) "STRM 当前目录可直接生成"
$oneOffAgain = Post-Json "/api/litepan/strm-status" @{
    account_id = -1
    parent_id = "1"
    path = "mock"
    dirs = @("mock")
    items = $mockItems
}
Check ([int]$oneOffAgain.status.pending_strm -eq 0) "STRM 生成后自动检测归零"
$poolStrmSearch = Post-Json "/api/litepan/search" @{ keyword = "ABC-001"; account_id = -1 }
Check (@($poolStrmSearch.items | Where-Object { $_.local_strm -eq $true }).Count -eq 0) "指定 115 存储池搜索不混入本地 STRM"
$strmRead = Post-Json "/api/strm/read" @{ path = "mock/ABC-001.strm" }
Check ($strmRead.ok -eq $true -and [string]$strmRead.url -like "http*") "本地 STRM 可解析播放地址"

$strmRun = Post-Json "/api/strm/generate" $strmTask
Check ($strmRun.ok -eq $true) "STRM 任务执行"
Check ([int]$strmRun.report.created -ge 1) "STRM 首次生成播放文件"
$createdStrmFiles = @(Get-ChildItem -LiteralPath (Join-Path $root "data/native-test/strm/integration-mock") -Filter "*.strm" -ErrorAction SilentlyContinue)
Check ($createdStrmFiles.Count -ge 1) "STRM 文件落盘"
$strmFile = @($createdStrmFiles | Where-Object { $_.Name -eq "ABC-001.strm" })[0].FullName
Check (Test-Path -LiteralPath $strmFile) "STRM 文件落盘"
Check ((Get-Content -LiteralPath $strmFile -Raw).Contains("/api/strm/play/0/")) "STRM 内容为 Ark 播放地址"
$strmLine = (Get-Content -LiteralPath $strmFile -Raw).Trim()
$strmHeadersFile = Join-Path $env:TEMP "ark-strm-play-headers.txt"
& curl.exe -s -D $strmHeadersFile -o NUL -H "User-Agent: Infuse/7.0" $strmLine
$strmHeaders = Get-Content -LiteralPath $strmHeadersFile -Raw
Check ($strmHeaders -match "302") "STRM 播放地址返回 302"
Check ($strmHeaders -match "video\.mp4") "STRM 302 指向 115 直链"
$strmQuery = ([uri]$strmLine).Query.TrimStart('?')
$strmBase = $strmLine.Split('?')[0]

$signedSettings = $strmSettings.Clone()
$signedSettings.strm_signature_enabled = $true
Invoke-Json "Post" "/api/settings" $signedSettings | Out-Null
$strmSignedRun = Post-Json "/api/strm/generate" $strmTask
Check ($strmSignedRun.ok -eq $true) "STRM 签名模式生成"
$signedLine = (Get-Content -LiteralPath $strmFile -Raw).Trim()
Check ($signedLine.Contains("&sig=")) "STRM 播放地址携带路径签名"
$signedHeadersFile = Join-Path $env:TEMP "ark-strm-signed-headers.txt"
& curl.exe -s -D $signedHeadersFile -o NUL -H "User-Agent: Infuse/7.0" $signedLine
Check ((Get-Content -LiteralPath $signedHeadersFile -Raw) -match "302") "带签名 STRM 可播放"
$signedQuery = ([uri]$signedLine).Query.TrimStart('?')
$unsignedQuery = ($signedQuery -replace '&sig=[^&]+', '')
$unsignedLine = "$($signedLine.Split('?')[0])?$unsignedQuery"
& curl.exe -s -D $signedHeadersFile -o NUL -H "User-Agent: Infuse/7.0" $unsignedLine
Check ((Get-Content -LiteralPath $signedHeadersFile -Raw) -match "403") "无签名 STRM 被拒绝"
Invoke-Json "Post" "/api/settings" $strmSettings | Out-Null
Post-Json "/api/strm/generate" $strmTask | Out-Null

$strmAgain = Post-Json "/api/strm/generate" $strmTask
Check ($strmAgain.ok -eq $true) "STRM 任务重复执行"
Check ($strmAgain.index.mode -eq "incremental" -and [int]$strmAgain.index.added -eq 0 -and [int]$strmAgain.index.changed -eq 0 -and [int]$strmAgain.index.removed -eq 0) "STRM 重复执行仅增量更新索引"
$strmCount = @(Get-ChildItem -LiteralPath (Split-Path $strmFile -Parent) -Filter "*.strm").Count
Check ($strmCount -eq 1) "STRM 重复执行不产生重复文件"
# 超长文件名（>255 字节）在 Linux 上会触发 ENAMETOOLONG：STRM 输出必须截断后仍能落盘。
$longTask = @{
    name = "integration-longname"
    path = "longnames"
    output_folder = "integration-longname"
    scan_mode = "full"
    account_id = -1
    interval_min = 360
    enabled = $false
    recursive = $true
}
$longRun = Post-Json "/api/strm/generate" $longTask
$longWritten = [int]$longRun.report.created + [int]$longRun.report.updated
Check ($longRun.ok -eq $true -and $longWritten -ge 1 -and [int]$longRun.report.error_count -eq 0) "STRM 超长文件名截断后正常生成"
$longOutDir = Join-Path $root "data/native-test/strm/integration-longname"
$longFiles = @(Get-ChildItem -LiteralPath $longOutDir -Filter "*.strm" -ErrorAction SilentlyContinue)
Check ($longFiles.Count -eq 1 -and [System.Text.Encoding]::UTF8.GetByteCount($longFiles[0].Name) -le 255) "STRM 超长文件名落盘且单段不超过 255 字节"
$strmTasks = Get-Json "/api/strm/tasks"
$strmMatches = @($strmTasks.tasks | Where-Object { $_.name -eq "integration-mock" })
Check ($strmMatches.Count -eq 1) "STRM 重复执行复用同名任务"
$secondTask = Post-Json "/api/strm/tasks" @{
    name = "integration-mock-2"
    path = "mock"
    output_folder = "integration-mock-2"
    scan_mode = "update"
    interval_min = 360
    enabled = $false
    recursive = $true
    account_id = -1
}
Check ($secondTask.ok -eq $true -and [int]$secondTask.tasks[0].id -gt 0) "STRM 可添加第二个任务"
$allStrmTasks = @((Get-Json "/api/strm/tasks").tasks | Where-Object { $_.name -like "integration-mock*" })
Check ($allStrmTasks.Count -eq 2) "STRM 任务列表同时显示多个任务"
Invoke-Json "Delete" "/api/strm/tasks/$($secondTask.tasks[0].id)" $null | Out-Null
$toggleTaskId = [int64]$strmMatches[0].id
$toggleOn = Post-Json "/api/strm/tasks/$toggleTaskId/toggle" @{}
Check ($toggleOn.ok -eq $true -and $toggleOn.enabled -eq $true) "STRM 任务启用接口"
$toggleOff = Post-Json "/api/strm/tasks/$toggleTaskId/toggle" @{}
Check ($toggleOff.ok -eq $true -and $toggleOff.enabled -eq $false) "STRM 任务停止接口"
$asyncRun = Post-Json "/api/strm/tasks/$toggleTaskId/run" @{}
Check ($asyncRun.ok -eq $true -and $asyncRun.started -eq $true) "STRM 任务立即运行接口"
Start-Sleep -Seconds 2
$taskStatus = @(Get-Json "/api/strm/tasks").tasks | Where-Object { [int]$_.id -eq [int]$toggleTaskId } | Select-Object -First 1
Check ($taskStatus.last_status -eq "ok" -or $taskStatus.last_status -eq "partial") "STRM 异步运行状态回写"
Check ([int]$taskStatus.last_report.progress -eq 100 -and [int]$taskStatus.last_report.processed -ge 1 -and [int]$taskStatus.last_report.files -ge 1) "STRM 完成后回写进度与文件数量"
$badTask = Post-Json "/api/strm/tasks" @{
    name = "integration-missing-path"
    path = "definitely/not/exists/ark-push-test"
    output_folder = "integration-missing-path"
    account_id = -1
    recursive = $false
    enabled = $false
}
$badRunStarted = Post-Json "/api/strm/tasks/$($badTask.tasks[0].id)/run" @{}
Check ($badRunStarted.started -eq $true) "STRM 失败任务立即运行接口"
Start-Sleep -Seconds 2
$badStatus = @(Get-Json "/api/strm/tasks").tasks | Where-Object { [int]$_.id -eq [int]$badTask.tasks[0].id } | Select-Object -First 1
Check ($badStatus.last_status -eq "error" -and -not [string]::IsNullOrWhiteSpace([string]$badStatus.last_error)) "STRM 失败原因回写任务列表"
Invoke-Json "Delete" "/api/strm/tasks/$($badTask.tasks[0].id)" $null | Out-Null
$keyReplace = Post-Json "/api/strm/keys/system/replace" @{}
Check ($keyReplace.ok -eq $true -and $keyReplace.replaced_files -ge 1) "STRM 密钥一键替换并重写文件"
$replacedLine = (Get-Content -LiteralPath $strmFile -Raw).Trim()
Check ($replacedLine.Contains($keyReplace.key)) "STRM 文件已使用新密钥"
Check ($replacedLine -match '/api/strm/play/[^?\s]+\?t=') "STRM 密钥替换后查询字符串使用 ?"
Check ($replacedLine -match '(&|\?)n=ABC-001\.mp4$') "STRM 密钥替换后保留源文件名"
$replacedPlay = Post-Json "/api/strm/read" @{ path = "integration-mock/ABC-001.strm" }
Check ($replacedPlay.ok -eq $true -and $replacedPlay.url -like "*t=$($keyReplace.key)*") "密钥替换后的 STRM 仍可解析播放地址"
$fullOutDir = Join-Path $root "data/native-test/strm/integration-full-replace"
$fullStaleDir = Join-Path $fullOutDir "old-folder"
New-Item -ItemType Directory -Force -Path $fullStaleDir | Out-Null
$fullStaleFile = Join-Path $fullStaleDir "OLD-001.strm"
[IO.File]::WriteAllText($fullStaleFile, "http://127.0.0.1:17702/api/strm/play/1/MTIz/t/lpk_strm_old/n/OLD-001.mp4`n", (New-Object Text.UTF8Encoding($false)))
$fullTask = Post-Json "/api/strm/generate" @{
    name = "integration-full-replace"
    path = "mock"
    output_folder = "integration-full-replace"
    scan_mode = "full"
    account_id = -1
    interval_min = 360
    enabled = $false
    recursive = $true
}
Check ($fullTask.ok -eq $true -and [int]$fullTask.report.removed -ge 1) "STRM 全量模式清理旧密钥生成的文件"
Check (-not (Test-Path -LiteralPath $fullStaleFile)) "STRM 全量模式旧文件已删除"
Check ((Get-Content -LiteralPath (Join-Path $fullOutDir "ABC-001.strm") -Raw).Contains($keyReplace.key)) "STRM 全量模式重建当前密钥文件"
$replacementBase = "http://127.0.0.1:19999"
$baseReplace = Post-Json "/api/strm/base/replace" @{ base_url = $replacementBase }
Check ($baseReplace.ok -eq $true -and $baseReplace.replaced_files -ge 1) "STRM 外部地址一键替换并重写文件"
$replacedBaseLine = (Get-Content -LiteralPath $strmFile -Raw).Trim()
Check ($replacedBaseLine.StartsWith($replacementBase)) "STRM 文件已使用新外部地址"
Check ($replacedBaseLine.Contains($keyReplace.key)) "外部地址替换后保留密钥"
Post-Json "/api/strm/base/replace" @{ base_url = $base } | Out-Null

$pending = Post-Json "/api/pending" @{
    account_id = 0
    path = "Zpool/movies/mov/mov-A1/彩月七緒"
    file_name = "ABC-001.mp4"
    url = "magnet:?xt=urn:btih:integration-test"
    organize = $true
    organize_opts = '{"cleanup":true,"rename":true,"keep_code_folder":false,"min_size":150}'
}
$pendingId = [int64]$pending.id
Check ($pendingId -gt 0) "登记待生成任务"
Post-Json "/api/pending/generate" @{ ids = @($pendingId) } | Out-Null

$pendingStatus = ""
for ($i = 0; $i -lt 60; $i++) {
    Start-Sleep -Milliseconds 500
    $pendingList = Get-Json "/api/pending"
    $row = @($pendingList.items | Where-Object { $_.id -eq $pendingId })[0]
    if ($row -and $row.status -ne "pending") {
        $pendingStatus = [string]$row.status
        break
    }
}
Check ($pendingStatus -eq "generated") "原生待生成：整理 + 改名 + 清理 + STRM 完成"

$actorAfter = Post-Json "/api/litepan/list" @{ path = "Zpool/movies/mov/mov-A1/彩月七緒"; account_id = 0 }
$afterNames = Get-Names $actorAfter
Check ($afterNames -contains "ABC-001.mp4") "番号文件已规范改名"
Check ($afterNames -contains "ABC-001-C.mp4") "C 字幕版后缀保留"
Check (-not ($afterNames -contains "ABC-001")) "残留番号文件夹已删除"
Check (-not ($afterNames -contains "最新地址.jpg")) "广告图片已清理"
Check (-not ($afterNames -contains "readme.txt")) "无关文档已清理"
Check (-not ($afterNames -contains "sample.mp4")) "过小视频已清理"

$nativeCodeSearch = Post-Json "/api/litepan/search" @{
    keyword = "ABC-001"
    account_id = 0
    parent_id = ""
    path = "Zpool/movies/mov/mov-A1/彩月七緒"
}
Check ((@($nativeCodeSearch.items | Where-Object { $_.name -eq "ABC-001.mp4" })).Count -ge 1) "原生 115 当前目录番号搜索"

$nativeActorSearch = Post-Json "/api/litepan/search" @{
    keyword = "彩月七緒"
    account_id = 0
    parent_id = ""
    path = ""
}
Check ((@($nativeActorSearch.items | Where-Object { $_.path -eq "Zpool/movies/mov/mov-A1/彩月七緒" })).Count -ge 1) "原生 115 演员目录搜索"
$caiSearchDirs = @($nativeActorSearch.items | Where-Object {
    $_.is_dir -eq $true -and [string]$_.path -like "*彩月七緒*"
})
Check (@($caiSearchDirs | Where-Object { [string]$_.path -like "Zpool/Zpool/*" }).Count -eq 0) "搜索路径去除重复 Zpool 前缀"
Check (@($caiSearchDirs | Where-Object { [string]$_.path -eq "Zpool/movies/mov/mov-A1/彩月七緒" }).Count -eq 1) "同目录搜索结果自动去重"

$actorStrmDir = Join-Path $root "data/native-test/strm/彩月七緒"
Check (Test-Path -LiteralPath (Join-Path $actorStrmDir "ABC-001.strm")) "整理后生成 ABC-001.strm"
Check (Test-Path -LiteralPath (Join-Path $actorStrmDir "ABC-001-C.strm")) "整理后生成 ABC-001-C.strm"

$search = Invoke-RestMethod -Uri "$base/api/search?q=ABC-001&limit=50" -WebSession $session
$searchHits = @($search.result.hits)
Check (($searchHits | Where-Object { [string]$_.path -like "*彩月七緒*" }).Count -ge 1) "整理后搜索可命中"

$actorsPage = Get-Json "/api/actors?limit=1&offset=0"
Check ($actorsPage.ok -eq $true -and @($actorsPage.items).Count -eq 1 -and [int]$actorsPage.limit -eq 1 -and [int]$actorsPage.offset -eq 0 -and [int]$actorsPage.total -ge 1 -and [int]$actorsPage.filtered -ge 1) "演员列表分页返回正确的元数据"
$actorsFiltered = Get-Json "/api/actors?q=%E5%BD%A9%E6%9C%88%E4%B8%83%E7%B7%92&limit=36&offset=0"
Check ($actorsFiltered.ok -eq $true -and [int]$actorsFiltered.filtered -ge 1 -and @($actorsFiltered.items | Where-Object { [string]$_.name -eq "彩月七緒" }).Count -ge 1) "演员列表支持关键词过滤"
$actorsExact = Get-Json "/api/actors?name=%E5%BD%A9%E6%9C%88%E4%B8%83%E7%B7%92&limit=1"
Check ($actorsExact.ok -eq $true -and @($actorsExact.items).Count -eq 1 -and [string]$actorsExact.items[0].name -eq "彩月七緒") "演员列表支持精确名称查询"
$actorsRefreshed = Get-Json "/api/actors?refresh=1&limit=1"
Check ($actorsRefreshed.ok -eq $true -and @($actorsRefreshed.items).Count -eq 1 -and [int]$actorsRefreshed.total -ge 1) "演员列表支持强制刷新缓存"

$matchConfig = @{
    match = @{
        service = "emby"
        enabled = $true
        svcs = @{
            emby = @{ url = "http://host.docker.internal:19090"; mode = "key"; key = "mock-key"; user = ""; pass = "" }
        }
    }
}
Post-Json "/api/match/config" $matchConfig | Out-Null
$mediaActors = Post-Json "/api/match/actors" @{ service = "emby"; names = @("彩月七緒", "不存在演员") }
Check ($mediaActors.ok -eq $true -and $mediaActors.connected -eq $true) "匹配服务演员资料批量查询连接成功"
$mediaCai = $mediaActors.items.'彩月七緒'
Check ($mediaCai.found -eq $true -and [int]$mediaCai.count -eq 4) "匹配服务返回演员作品数"
Check ([string]$mediaCai.facts -like "*Mock biography*") "匹配服务返回演员资料"
Check ([string]$mediaCai.image_url -like "data:image/png;base64,*") "匹配服务头像直接返回图片数据"
Check ([string]$mediaCai.link -like "*web/index.html#!/item?id=p-cai*") "匹配服务返回演员详情链接"
$mediaMissing = $mediaActors.items.'不存在演员'
Check ($mediaMissing.found -eq $false) "匹配服务对不存在的演员返回空结果"

$play = Post-Json "/api/litepan/play" @{ account_id = 0; file_id = "21"; name = "ABC-001.mp4" }
Check ($play.ok -eq $true -and $play.kind -eq "proxy") "原生播放地址生成"
$streamUrl = "$base$($play.url)"
$headers = @(curl.exe -s -D - -o NUL $streamUrl)
$headersText = ($headers -join "`n")
Check ($headersText -match "302") "播放 302 直连"
Check ($headersText -match "video\.mp4") "302 指向 115 直链"

Invoke-Json "Post" "/api/settings" @{ playback_mode = "proxy" } | Out-Null
$headersAfterOldMode = @(curl.exe -s -D - -o NUL $streamUrl)
$headersAfterOldModeText = ($headersAfterOldMode -join "`n")
Check ($headersAfterOldModeText -match "302") "旧播放模式设置不再影响原生 302"

$mediaProxy = Get-Json "/api/media-proxy/status"
Check ($mediaProxy.emby.enabled -eq $true) "Emby 反代开启"
Check ($mediaProxy.fnos.enabled -eq $true) "飞牛反代开启"

$embyPi = Invoke-RestMethod -Uri "http://127.0.0.1:18097/Items/123/PlaybackInfo" -Method Post `
    -ContentType "application/json" -Body "{}"
Check ([string]$embyPi.MediaSources[0].DirectStreamUrl -like "/Videos/123/stream*") "Emby PlaybackInfo 改写"
$fnosPi = Invoke-RestMethod -Uri "http://127.0.0.1:18098/emby/Items/123/PlaybackInfo" -Method Post `
    -ContentType "application/json" -Body "{}"
Check ([string]$fnosPi.MediaSources[0].DirectStreamUrl -like "/Videos/123/stream*") "飞牛 PlaybackInfo 改写"
$embyHeadersFile = Join-Path $env:TEMP "ark-emby-302-headers.txt"
$fnosHeadersFile = Join-Path $env:TEMP "ark-fnos-302-headers.txt"
$embyBodyFile = Join-Path $env:TEMP "ark-emby-302-body.bin"
$fnosBodyFile = Join-Path $env:TEMP "ark-fnos-302-body.bin"
$luckyHeaders = @(
    "-H", "X-Forwarded-For: 203.0.113.20",
    "-H", "X-Forwarded-Proto: https",
    "-H", "X-Forwarded-Host: ark.example.test",
    "-H", "User-Agent: VLC/3.0"
)
& curl.exe -s -D $embyHeadersFile -o NUL @luckyHeaders "http://127.0.0.1:18097/Videos/123/stream?MediaSourceId=mediasource_123&static=true"
& curl.exe -s -D $fnosHeadersFile -o NUL @luckyHeaders "http://127.0.0.1:18098/emby/Videos/123/stream?MediaSourceId=mediasource_123&static=true"
$embyStream = Get-Content -LiteralPath $embyHeadersFile -Raw
$fnosStream = Get-Content -LiteralPath $fnosHeadersFile -Raw
Check ($embyStream -match "302") "Emby Stream 返回 302"
Check ($fnosStream -match "302") "飞牛 Stream 返回 302"
Check ($embyStream -match "(?im)^location:\s*https?://.+$") "Emby 302 带绝对 Location"
Check ($fnosStream -match "(?im)^location:\s*https?://.+$") "飞牛 302 带绝对 Location"
Check ($embyStream -match "video\.mp4") "Emby Location 指向 115 直链"
Check ($fnosStream -match "video\.mp4") "飞牛 Location 指向 115 直链"
$embyLocation = Get-LocationHeader $embyHeadersFile
$fnosLocation = Get-LocationHeader $fnosHeadersFile
$embyLocalLocation = $embyLocation -replace 'host\.docker\.internal', '127.0.0.1'
$fnosLocalLocation = $fnosLocation -replace 'host\.docker\.internal', '127.0.0.1'
$embyCode = [string](& curl.exe -s -o $embyBodyFile -w "%{http_code}" -H "Range: bytes=0-2" @luckyHeaders $embyLocalLocation)
$fnosCode = [string](& curl.exe -s -o $fnosBodyFile -w "%{http_code}" -H "Range: bytes=0-2" @luckyHeaders $fnosLocalLocation)
$embyFinal = [System.Text.Encoding]::ASCII.GetString([System.IO.File]::ReadAllBytes($embyBodyFile))
$fnosFinal = [System.Text.Encoding]::ASCII.GetString([System.IO.File]::ReadAllBytes($fnosBodyFile))
Check ($embyCode -eq "200" -or $embyCode -eq "206") "Emby 跟随 302 后可播放"
Check ($fnosCode -eq "200" -or $fnosCode -eq "206") "飞牛跟随 302 后可播放"
Check ($embyFinal.Contains("abc")) "Emby 302 后视频内容正确"
Check ($fnosFinal.Contains("abc")) "飞牛 302 后视频内容正确"

$embyDirectHeadersFile = Join-Path $env:TEMP "ark-emby-direct-h.txt"
$fnosDirectHeadersFile = Join-Path $env:TEMP "ark-fnos-direct-h.txt"
$embyDirectBodyFile = Join-Path $env:TEMP "ark-emby-direct-b.txt"
$fnosDirectBodyFile = Join-Path $env:TEMP "ark-fnos-direct-b.txt"
$directHeaders = @(
    "-H", "X-Forwarded-Proto: https",
    "-H", "X-Forwarded-Host: ark.example.test",
    "-H", "User-Agent: Infuse/7.0"
)
& curl.exe -s -D $embyDirectHeadersFile -o $embyDirectBodyFile @directHeaders "http://127.0.0.1:18097/Videos/123/stream?MediaSourceId=mediasource_123&static=true"
& curl.exe -s -D $fnosDirectHeadersFile -o $fnosDirectBodyFile @directHeaders "http://127.0.0.1:18098/emby/Videos/123/stream?MediaSourceId=mediasource_123&static=true"
$embyDirectHdr = Get-Content -LiteralPath $embyDirectHeadersFile -Raw
$fnosDirectHdr = Get-Content -LiteralPath $fnosDirectHeadersFile -Raw
$embyDirectBody = Get-Content -LiteralPath $embyDirectBodyFile -Raw
$fnosDirectBody = Get-Content -LiteralPath $fnosDirectBodyFile -Raw
Check ($embyDirectHdr -match "200") "Emby 直读客户端返回 200 文本"
Check ($fnosDirectHdr -match "200") "飞牛直读客户端返回 200 文本"
Check ($embyDirectHdr -match "(?im)^content-type:\s*text/plain") "Emby 直读客户端 Content-Type 为 text/plain"
Check ($fnosDirectHdr -match "(?im)^content-type:\s*text/plain") "飞牛直读客户端 Content-Type 为 text/plain"
Check ($embyDirectBody -match "/api/strm/play/") "Emby 直读客户端返回 STRM 播放地址"
Check ($fnosDirectBody -match "/api/strm/play/") "飞牛直读客户端返回 STRM 播放地址"

foreach ($file in @($embyHeadersFile, $fnosHeadersFile, $embyBodyFile, $fnosBodyFile, $embyDirectHeadersFile, $fnosDirectHeadersFile, $embyDirectBodyFile, $fnosDirectBodyFile)) {
    Remove-Item -LiteralPath $file -Force -ErrorAction SilentlyContinue
}

$proxyConfigs = Get-Json "/api/media-proxy/configs"
Check ($proxyConfigs.ok -eq $true -and @($proxyConfigs.emby.items).Count -ge 1) "反代配置列表返回 Emby 配置"
$embyFirst = @($proxyConfigs.emby.items)[0]
$proxyTest = Post-Json "/api/media-proxy/test" @{ kind = "emby"; id = [string]$embyFirst.id; emby_url = "http://host.docker.internal:19090"; api_key = "mock-key" }
Check ($proxyTest.ok -eq $true) "Emby 反代测试连接"
$fnosTest = Post-Json "/api/media-proxy/test" @{ kind = "fnos"; fnos_url = "http://host.docker.internal:19090" }
Check ($fnosTest.ok -eq $true) "飞牛反代测试连接"
$proxyRefresh = Post-Json "/api/media-proxy/refresh" @{ config_id = [string]$embyFirst.id }
Check ($proxyRefresh.ok -eq $true) "Emby 反代手动刷库"
$saveItems = @(
    @{ id = [string]$embyFirst.id; name = "Emby 主库"; emby_url = "http://host.docker.internal:19090"; api_key = "mock-key"; proxy_port = "18097"; direct_strm_clients = "Infuse" },
    @{ id = ""; name = "Jellyfin 备用"; emby_url = "http://host.docker.internal:19090"; api_key = "mock-key"; proxy_port = "18099"; direct_strm_clients = "" }
)
$savedEmby = Invoke-Json "Put" "/api/media-proxy/emby" @{ enabled = $true; items = $saveItems }
Check (@($savedEmby.emby.items).Count -eq 2) "Emby 反代支持多配置保存"
$runningEmby = @($savedEmby.emby.items | Where-Object { $_.running -eq $true })
Check ($runningEmby.Count -eq 2) "Emby 反代多配置全部监听"
$dupRejected = $false
try {
    Invoke-Json "Put" "/api/media-proxy/emby" @{ enabled = $true; items = @(
        @{ id = [string]$embyFirst.id; name = "Emby 主库"; emby_url = "http://host.docker.internal:19090"; api_key = "mock-key"; proxy_port = "18099"; direct_strm_clients = "Infuse" },
        @{ id = ""; name = "Jellyfin 备用"; emby_url = "http://host.docker.internal:19090"; api_key = "mock-key"; proxy_port = "18099"; direct_strm_clients = "" }
    ) } | Out-Null
} catch {
    $dupRejected = $true
}
Check $dupRejected "Emby 反代拒绝重复端口"
$restoreEmby = Invoke-Json "Put" "/api/media-proxy/emby" @{ enabled = $true; items = @(
    @{ id = [string]$embyFirst.id; name = "Emby"; emby_url = "http://host.docker.internal:19090"; api_key = "mock-key"; proxy_port = "18097"; direct_strm_clients = "Infuse" }
) }
$restoredEmbyItems = @($restoreEmby.emby.items)
Check ($restoredEmbyItems.Count -eq 1 -and $restoredEmbyItems[0].running -eq $true) "Emby 反代删除配置后恢复单配置"
$savedFnos = Invoke-Json "Put" "/api/media-proxy/fnos" @{ enabled = $true; name = "飞牛影视"; fnos_url = "http://host.docker.internal:19090"; proxy_port = "18098"; direct_strm_clients = "Infuse"; strm_path_maps = "/mnt/strm/litepan:/app/strm" }
Check ($savedFnos.fnos.name -eq "飞牛影视" -and $savedFnos.fnos.strm_path_maps -like "/mnt/strm/litepan*" -and $savedFnos.fnos.running -eq $true) "飞牛反代配置名称/路径映射保存"
$restoreFnos = Invoke-Json "Put" "/api/media-proxy/fnos" @{ enabled = $true; name = "飞牛影视"; fnos_url = "http://host.docker.internal:19090"; proxy_port = "18098"; direct_strm_clients = "Infuse"; strm_path_maps = "" }
Check ($restoreFnos.fnos.running -eq $true) "飞牛反代配置恢复"

# 主端口路径反代：容器只暴露主端口 / Lucky 二次反代时也能用，且无需登录。
$pathInfo = Invoke-WebRequest -Uri "$base/emby-proxy/System/Info" -UseBasicParsing -TimeoutSec 10
Check ($pathInfo.StatusCode -eq 200) "Emby 主端口路径反代可匿名访问"
$pathPi = Invoke-RestMethod -Uri "$base/emby-proxy/Items/123/PlaybackInfo" -Method Post `
    -ContentType "application/json" -Body "{}" -TimeoutSec 10
Check ([string]$pathPi.MediaSources[0].DirectStreamUrl -like "/emby-proxy/Videos/123/stream*") "Emby 主端口路径 PlaybackInfo 带路径前缀"
$pathHeadersFile = Join-Path $env:TEMP "ark-path-proxy-headers.txt"
& curl.exe -s -D $pathHeadersFile -o NUL "$base$([string]$pathPi.MediaSources[0].DirectStreamUrl)"
$pathHeaders = Get-Content -LiteralPath $pathHeadersFile -Raw
Check ($pathHeaders -match "302") "Emby 主端口路径流返回 302"
Check ($pathHeaders -match "video\.mp4|/api/strm/play/") "Emby 主端口路径流指向有效播放地址"
$fnosPathInfo = Invoke-WebRequest -Uri "$base/fnos-proxy/System/Info" -UseBasicParsing -TimeoutSec 10
Check ($fnosPathInfo.StatusCode -eq 200) "飞牛主端口路径反代可匿名访问"
$fnosPathPi = Invoke-RestMethod -Uri "$base/fnos-proxy/Items/123/PlaybackInfo" -Method Post `
    -ContentType "application/json" -Body "{}" -TimeoutSec 10
Check ([string]$fnosPathPi.MediaSources[0].DirectStreamUrl -like "/fnos-proxy/Videos/123/stream*") "飞牛主端口路径 PlaybackInfo 带路径前缀"
& curl.exe -s -D $pathHeadersFile -o NUL "$base$([string]$fnosPathPi.MediaSources[0].DirectStreamUrl)"
$fnosPathHeaders = Get-Content -LiteralPath $pathHeadersFile -Raw
Check ($fnosPathHeaders -match "302") "飞牛主端口路径流返回 302"
Check ($fnosPathHeaders -match "video\.mp4|/api/strm/play/") "飞牛主端口路径流指向有效播放地址"
$proxyCfgList = Get-Json "/api/media-proxy/configs"
Check ([string]$proxyCfgList.emby.items[0].path_proxy_url -like "*/emby-proxy" -and [string]$proxyCfgList.fnos.path_proxy_url -like "*/fnos-proxy") "反代配置返回主端口路径入口"

$fourBase = Join-Path $root "data/native-test/state/strm-four-src"
$fourRoot = Join-Path $fourBase "strm-four"
if (Test-Path -LiteralPath $fourRoot) {
    $resolvedFour = [System.IO.Path]::GetFullPath($fourRoot)
    if ($resolvedFour.StartsWith([System.IO.Path]::GetFullPath((Join-Path $root "data/native-test/state")), [System.StringComparison]::OrdinalIgnoreCase)) {
        Remove-Item -LiteralPath ([System.IO.Path]::GetFullPath($fourBase)) -Recurse -Force
    }
}
New-Item -ItemType Directory -Force -Path $fourRoot | Out-Null
@("010125_100.mp4", "032124_998.mp4", "052124_100.mp4", "062924_100.mp4") | ForEach-Object {
    Set-Content -LiteralPath (Join-Path $fourRoot $_) -Value "x" -NoNewline
}
$fourConfig = Post-Json "/api/local/config" @{ name = "strm-four"; root_path = "/state/strm-four-src" }
Check ($fourConfig.configured -eq $true -and $fourConfig.exists -eq $true) "STRM 四文件本地目录可配置"
$fourList = Post-Json "/api/litepan/list" @{ account_id = -2; path = "strm-four" }
$fourItems = @($fourList.items | ForEach-Object {
    @{ id = [string]$_.id; name = [string]$_.name; size = [int64]$_.size; is_dir = [bool]$_.is_dir }
})
Check ($fourItems.Count -eq 4) "STRM 四文件目录读取完整"
$fourStatus = Post-Json "/api/litepan/strm-status" @{
    account_id = -2
    parent_id = "strm-four"
    path = "strm-four"
    items = $fourItems
}
Check ([int]$fourStatus.status.pending_strm -eq 0 -and $fourStatus.status.one_off -eq $true) "未匹配 STRM 任务的本地目录不误报待生成"
$fourGenerate = Post-Json "/api/litepan/strm-generate" @{
    account_id = -2
    parent_id = "strm-four"
    path = "strm-four"
    items = $fourItems
}
Check ([int]$fourGenerate.result.created -eq 4 -and [int]$fourGenerate.result.files -eq 4) "STRM 四文件一次生成四个"
$fourFiles = @(Get-ChildItem -LiteralPath (Join-Path $root "data/native-test/strm/strm-four") -Filter "*.strm" -ErrorAction SilentlyContinue)
Check ($fourFiles.Count -eq 4) "STRM 四文件全部落盘"
$fourStatusAfter = Post-Json "/api/litepan/strm-status" @{
    account_id = -2
    parent_id = "strm-four"
    path = "strm-four"
    items = $fourItems
}
Check ([int]$fourStatusAfter.status.pending_strm -eq 0) "STRM 四文件生成后待处理归零"

Invoke-Json "Delete" "/api/local/config" $null | Out-Null

$localSaved = Post-Json "/api/local/config" @{
    name = "integration-local"
    root_path = "/app/strm"
}
Check ($localSaved.configured -eq $true -and $localSaved.exists -eq $true) "本地存储可独立配置"
$localPoolStrmSearch = Post-Json "/api/litepan/search" @{ keyword = "ABC-001"; account_id = -2 }
Check (@($localPoolStrmSearch.items | Where-Object { $_.local_strm -eq $true -and [string]$_.path -eq "mock/ABC-001.strm" }).Count -ge 1) "本地存储池搜索可命中本地 STRM"
$globalStrmSearch = Post-Json "/api/litepan/search" @{ keyword = "ABC-001"; global = $true; account_id = 0 }
Check (@($globalStrmSearch.items | Where-Object { $_.local_strm -eq $true -and [string]$_.path -eq "mock/ABC-001.strm" }).Count -ge 1) "全局搜索包含本地 STRM"
$engineAccount = Post-Json "/api/storage/accounts" @{
    name = "integration-engine"
    driver_type = "localfs"
    config = '{"root_path":"/app/strm"}'
    is_active = $true
    is_default = $false
    sort_order = 0
}
$engineAccountId = [int64]$engineAccount.data.id
Check ($engineAccountId -gt 0) "多平台存储账号可创建"
$dashboard = Get-Json "/api/dashboard"
Check ($dashboard.ok -eq $true) "仪表盘接口"
Check (@($dashboard.accounts | Where-Object { $_.driver_type -eq "115_open" }).Count -ge 1) "仪表盘显示原生 115"
Check (@($dashboard.accounts | Where-Object { $_.driver_type -eq "localfs" }).Count -ge 1) "仪表盘显示本地存储账号"
Check (@($dashboard.accounts | Where-Object { $_.name -eq "integration-engine" }).Count -ge 1) "仪表盘显示多平台引擎账号"
Check (@($dashboard.accounts).Count -ge 3) "仪表盘显示全部已登录账号"
Invoke-Json "Delete" "/api/storage/accounts/$engineAccountId" $null | Out-Null
Check ([int]$dashboard.strm.total -ge 1) "仪表盘显示 STRM 任务"
Check ([int]$dashboard.index.numberOfDocuments -ge 1) "仪表盘显示搜索索引"
$localList = Post-Json "/api/litepan/list" @{ account_id = -2; path = "integration-mock" }
Check (@($localList.items | ForEach-Object { [string]$_.name }) -contains "ABC-001.strm") "本地存储可独立浏览"
$fsList = Invoke-Json "Get" "/api/fs/list?path=%2Fapp" $null
Check ($fsList.ok -eq $true -and (@($fsList.items | ForEach-Object { [string]$_.name }) -contains "strm")) "本地存储容器目录浏览"
$localFileUrl = "$base/api/local/file?path=" + [Uri]::EscapeDataString("integration-mock/ABC-001.strm")
$localFileBody = Join-Path $env:TEMP "ark-local-proxy-test.txt"
$localFileCode = [string](curl.exe -s -o $localFileBody -w "%{http_code}" -H "X-Auth-Token: $($login.token)" $localFileUrl)
$localFileText = if (Test-Path -LiteralPath $localFileBody) { Get-Content -LiteralPath $localFileBody -Raw } else { "" }
Remove-Item -LiteralPath $localFileBody -Force -ErrorAction SilentlyContinue
Check ($localFileCode -eq "200") "无直链驱动自动使用本机代理"
Check ($localFileText -like "*api/strm/play*") "本机代理返回播放地址"

$defaultAccount = Post-Json "/api/storage/accounts" @{
    name = "integration-offline-default"
    driver_type = "localfs"
    config = '{"root_path":"/app/strm"}'
    is_active = $true
    is_default = $true
    sort_order = 0
}
$defaultAccountId = [int64]$defaultAccount.data.id
Post-Json "/api/pan115/clear" @{} | Out-Null
$nativeCleared = Get-Json "/api/pan115/status"
Check ($nativeCleared.connected -eq $false) "原生 115 已临时断开用于默认账号推送回归"
$defaultPush = Post-Json "/api/litepan/offline" @{
    urls = @("magnet:?xt=urn:btih:defaultaccounttest")
    target_path = "mock"
}
Check ($defaultPush.ok -eq $true -and -not [string]::IsNullOrWhiteSpace([string]$defaultPush.id)) "未传 account_id 和 LitePan 密码时自动使用默认存储账号"
Invoke-Json "Delete" "/api/storage/accounts/$defaultAccountId" $null | Out-Null
$nativeRestored = Post-Json "/api/pan115/creds" @{
    access_token = "mock-access"
    refresh_token = "mock-refresh"
    storage_driver = "115"
}
Check ($nativeRestored.ok -eq $true -and $nativeRestored.status.connected -eq $true) "恢复原生 115 测试连接"

Write-Host ""
Write-Host "ALL TESTS PASSED: $script:passed checks" -ForegroundColor Green
