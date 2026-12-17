param(
    [string]$BaseUrl = "http://127.0.0.1:17702",
    [string]$Username = "admin",
    [string]$Password = "admin",
    [int]$Port = 9223
)

$ErrorActionPreference = "Stop"
$chromeModule = Join-Path $PSScriptRoot "chrome_cdp.psm1"
if (Test-Path -LiteralPath $chromeModule) { Import-Module $chromeModule -Force }
$chrome = "C:\Program Files\Google\Chrome\Application\chrome.exe"
if (-not (Test-Path $chrome)) {
    $chrome = "C:\Program Files (x86)\Google\Chrome\Application\chrome.exe"
}
$profile = Join-Path $env:TEMP ("ark-cdp-" + [guid]::NewGuid().ToString("N"))
$args = @(
    "--headless=new",
    "--disable-gpu",
    "--no-first-run",
    "--no-default-browser-check",
    "--remote-debugging-port=$Port",
    "--remote-debugging-address=127.0.0.1",
    "--user-data-dir=$profile",
    "about:blank"
)
Start-Process -FilePath $chrome -ArgumentList $args -WindowStyle Hidden

$version = $null
for ($i = 0; $i -lt 40; $i++) {
    try {
        $version = Invoke-RestMethod -Uri "http://127.0.0.1:$Port/json/version" -TimeoutSec 2
        break
    } catch {
        Start-Sleep -Milliseconds 500
    }
}
if (-not $version) { throw "headless Chrome did not start" }
$targets = Invoke-RestMethod -Uri "http://127.0.0.1:$Port/json/list" -TimeoutSec 5
$page = $targets | Where-Object { $_.type -eq "page" } | Select-Object -First 1
if (-not $page) { throw "headless Chrome has no page target" }

$login = Invoke-RestMethod -Uri "$BaseUrl/api/auth/login" -Method Post -ContentType "application/json" `
    -Body (@{ username = $Username; password = $Password } | ConvertTo-Json)

$ws = New-Object System.Net.WebSockets.ClientWebSocket
$ws.ConnectAsync([Uri]$page.webSocketDebuggerUrl, [Threading.CancellationToken]::None).GetAwaiter().GetResult() | Out-Null
$script:cdpId = 0

function Send-Cdp([string]$Method, $Params) {
    $script:cdpId++
    $id = $script:cdpId
    $payload = @{ id = $id; method = $Method; params = $Params } | ConvertTo-Json -Depth 12 -Compress
    $bytes = [Text.Encoding]::UTF8.GetBytes($payload)
    [void]$ws.SendAsync(
        [ArraySegment[byte]]::new($bytes),
        [Net.WebSockets.WebSocketMessageType]::Text,
        $true,
        [Threading.CancellationToken]::None
    ).GetAwaiter().GetResult()
    while ($true) {
        $stream = New-Object IO.MemoryStream
        do {
            $buffer = New-Object byte[] 1048576
            $result = $ws.ReceiveAsync(
                [ArraySegment[byte]]::new($buffer),
                [Threading.CancellationToken]::None
            ).GetAwaiter().GetResult()
            $stream.Write($buffer, 0, $result.Count)
        } while (-not $result.EndOfMessage)
        $obj = ([Text.Encoding]::UTF8.GetString($stream.ToArray())) | ConvertFrom-Json
        if ($obj.id -eq $id) { return $obj }
    }
}

Send-Cdp "Network.enable" @{} | Out-Null
Send-Cdp "Page.enable" @{} | Out-Null
Send-Cdp "Emulation.setDeviceMetricsOverride" @{
    width = 1440
    height = 1100
    deviceScaleFactor = 1
    mobile = $false
} | Out-Null
Send-Cdp "Network.setCookie" @{
    name = "lps_session"
    value = $login.token
    url = "$BaseUrl/"
    path = "/"
    httpOnly = $true
} | Out-Null
Send-Cdp "Page.navigate" @{ url = "$BaseUrl/" } | Out-Null
Start-Sleep -Seconds 3
Send-Cdp "Runtime.evaluate" @{ expression = "location.reload(true); 'reloaded'"; returnByValue = $true } | Out-Null
Start-Sleep -Seconds 3
$pageState = Send-Cdp "Runtime.evaluate" @{
    expression = "({ready:document.readyState,title:document.getElementById('pageTitle')?.textContent||'',enh:!!document.getElementById('enh-panel-poster')})"
    returnByValue = $true
}
Write-Output ("pageState=" + ($pageState.result.result.value | ConvertTo-Json -Compress))

$switchExpression = "switchView('enhance'); 'ok'"
Send-Cdp "Runtime.evaluate" @{ expression = $switchExpression; returnByValue = $true } | Out-Null
Start-Sleep -Seconds 2

$expression = @'
(() => {
  const txt = id => (document.getElementById(id)?.innerText || '').slice(0, 600);
  return {
    title: document.getElementById('pageTitle')?.textContent || '',
    enhanceHidden: document.getElementById('view-enhance')?.classList.contains('hidden'),
    taskRows: txt('strmTaskRows'),
    keyRows: txt('strmKeyRows'),
    keyCount: txt('strmKeyCount'),
    taskModal: !!document.getElementById('strmTaskOv'),
    keyModal: !!document.getElementById('strmKeyOv')
  };
})()
'@
$eval = Send-Cdp "Runtime.evaluate" @{
    expression = $expression
    returnByValue = $true
}
if ($eval.result -and $eval.result.result -and $eval.result.result.value) {
    $eval.result.result.value | ConvertTo-Json -Depth 8
} else {
    Write-Output ($eval | ConvertTo-Json -Depth 12 -Compress)
}

$shot = Send-Cdp "Page.captureScreenshot" @{ format = "png" }
$png = Join-Path $env:TEMP "ark-enhance.png"
if ($shot.result -and $shot.result.data) {
    [IO.File]::WriteAllBytes($png, [Convert]::FromBase64String($shot.result.data))
    Write-Output "screenshot=$png"
} else {
    Write-Output ("screenshot failed: " + ($shot | ConvertTo-Json -Depth 8 -Compress))
}

$strmUiEval = Send-Cdp "Runtime.evaluate" @{
    expression = @'
(async () => {
  const oldCache = strmTasksCache;
  strmTasksCache = [{id:991,name:'进度测试',path:'mock',output_folder:'进度测试',scan_mode:'update',schedule_mode:'always',enabled:true,last_status:'running',last_report:{phase:'running',processed:5,pending:5,total:10,progress:50,created:3,updated:1,skipped:1,files:4,written:4}}];
  renderStrmTasks();
  const row = document.querySelector('#strmTaskRows tr');
  const progress = {text:row?.innerText||'', bar:!!row?.querySelector('.task-progress > span'), width:row?.querySelector('.task-progress > span')?.style.width||''};
  strmTasksCache = oldCache; renderStrmTasks();
  const oldApi = api, oldLoad = loadStrmTasks;
  let saved = null;
  api = async (path, body) => { if (path === '/api/strm/tasks'){ saved = body; return {ok:true,tasks:[body]}; } return oldApi(path, body); };
  loadStrmTasks = () => {};
  strmTaskAccount = 0;
  openStrmTask(null);
  document.getElementById('stName').value = 'UI 任务';
  document.getElementById('stPath').value = 'Zpool/movies';
  document.getElementById('stSave').click();
  await new Promise(r => setTimeout(r, 40));
  const save = {saved};
  api = oldApi; loadStrmTasks = oldLoad; closeStrmTask();
  return {progress,save};
})()
'@
    awaitPromise = $true
    returnByValue = $true
}
$strmUiState = $strmUiEval.result.result.value
Write-Output ("strmUi=" + ($strmUiState | ConvertTo-Json -Compress))
if (-not $strmUiState.progress.bar -or [string]$strmUiState.progress.width -ne "50%" -or [string]$strmUiState.progress.text -notmatch "已处理 5 项" -or [string]$strmUiState.progress.text -notmatch "已生成 4 个") { $failures += "strm-progress-render" }
if (-not $strmUiState.save.saved -or [int]$strmUiState.save.saved.account_id -ne 0 -or [string]$strmUiState.save.saved.name -ne "UI 任务") { $failures += "strm-task-save" }

Send-Cdp "Runtime.evaluate" @{ expression = "enhShowTab('proxy'); 'ok'"; returnByValue = $true } | Out-Null
Start-Sleep -Seconds 1
$proxyEval = Send-Cdp "Runtime.evaluate" @{
    expression = "(() => { const el=id=>document.getElementById(id); const entry=el('proxyEmbyEntryUrl'); const copy=el('btnProxyEmbyCopy'); return {url:el('proxyEmbyUrl').value,port:el('proxyEmbyPort').value,fnos:el('proxyFnosUrl').value,name:el('proxyEmbyName').value,listCount:document.querySelectorAll('#proxyEmbyList .proxy-ws-item').length,hasAdd:!!el('btnProxyEmbyAdd'),hasTest:!!el('btnProxyEmbyTest'),hasRefresh:!!el('btnProxyEmbyRefresh'),hasDelete:!!el('btnProxyEmbyDelete'),hasSave:!!el('btnProxyEmbySave'),hasCopy:!!copy,entry:entry?entry.textContent:'',copyEnabled:!!copy&&!copy.disabled,fnosName:el('proxyFnosName')?el('proxyFnosName').value:'',fnosPort:el('proxyFnosPort')?el('proxyFnosPort').value:'',fnosMaps:!!el('proxyFnosMaps'),fnosDirect:!!el('proxyFnosDirect'),fnosTest:!!el('btnProxyFnosTest'),fnosSave:!!el('btnProxyFnosSave'),fnosCopy:!!el('btnProxyFnosCopy')}; })()"
    returnByValue = $true
}
$proxyState = $proxyEval.result.result.value
Write-Output ("proxy=" + ($proxyState | ConvertTo-Json -Compress))
if ([int]$proxyState.listCount -lt 1 -or -not $proxyState.hasAdd -or -not $proxyState.hasTest -or -not $proxyState.hasRefresh -or -not $proxyState.hasDelete -or -not $proxyState.hasSave -or -not $proxyState.hasCopy) { $failures += "proxy-workspace-controls" }
if ([string]::IsNullOrWhiteSpace([string]$proxyState.entry) -or [string]$proxyState.entry -like "*启动后生成*" -or -not $proxyState.copyEnabled) { $failures += "proxy-entry-url" }
if ([string]::IsNullOrWhiteSpace([string]$proxyState.fnosName) -or -not $proxyState.fnosMaps -or -not $proxyState.fnosDirect -or -not $proxyState.fnosTest -or -not $proxyState.fnosSave -or -not $proxyState.fnosCopy) { $failures += "fnos-proxy-controls" }
$proxyShot = Send-Cdp "Page.captureScreenshot" @{ format = "png" }
if ($proxyShot.result -and $proxyShot.result.data) {
    [IO.File]::WriteAllBytes((Join-Path $env:TEMP "ark-proxy.png"), [Convert]::FromBase64String($proxyShot.result.data))
}

Send-Cdp "Runtime.evaluate" @{ expression = "switchView('settings'); showSettingsGroup('native'); 'ok'"; returnByValue = $true } | Out-Null
Start-Sleep -Seconds 2
$nativeEval = Send-Cdp "Runtime.evaluate" @{
    expression = "(() => { const card=document.getElementById('native115Status')?.closest('.storage-account-card'); return {status:document.getElementById('native115Status')?.innerText||'',base:document.getElementById('strmSettingsBase')?.value||'',oauthText:!!(card&&card.innerText.includes('OAuth 授权')),cookieLabel:!!(card&&card.innerText.includes('Cookie 登录')),oauthButton:!!(card&&card.querySelector('[data-sa-native-login]')),deleteButton:!!(card&&card.querySelector('[data-sa-native-clear]')),moreMenu:!!(card&&card.querySelector('.sa-more'))}; })()"
    returnByValue = $true
}
$nativeState = $nativeEval.result.result.value
Write-Output ("native=" + ($nativeState | ConvertTo-Json -Compress))
$nativeShot = Send-Cdp "Page.captureScreenshot" @{ format = "png" }
if ($nativeShot.result -and $nativeShot.result.data) {
    [IO.File]::WriteAllBytes((Join-Path $env:TEMP "ark-native.png"), [Convert]::FromBase64String($nativeShot.result.data))
}

Send-Cdp "Runtime.evaluate" @{ expression = "switchView('enhance'); enhShowTab('strm'); openStrmTask(null); 'ok'"; returnByValue = $true } | Out-Null
Start-Sleep -Seconds 1
Send-Cdp "Runtime.evaluate" @{ expression = "strmShowSub('settings'); 'ok'"; returnByValue = $true } | Out-Null
Start-Sleep -Milliseconds 800
$strmSettingsEval = Send-Cdp "Runtime.evaluate" @{
    expression = "(() => ({tabs:[...document.querySelectorAll('#strmSubTabs [data-strm-sub]')].map(b=>b.dataset.strmSub),settingsShown:!document.getElementById('strm-sub-settings').classList.contains('hidden'),interval:document.getElementById('strmSettingsInterval').value,concurrency:document.getElementById('strmSettingsConcurrency').value,signature:!!document.getElementById('strmSettingsSignature'),autoDetect:!!document.getElementById('strmSettingsAutoDetect'),baseReplace:!!document.getElementById('btnStrmBaseReplaceAll')}))()"
    returnByValue = $true
}
Write-Output ("strmSettings=" + ($strmSettingsEval.result.result.value | ConvertTo-Json -Compress))
Send-Cdp "Runtime.evaluate" @{ expression = "strmShowSub('tasks'); 'ok'"; returnByValue = $true } | Out-Null
Start-Sleep -Milliseconds 400
$modalEval = Send-Cdp "Runtime.evaluate" @{
    expression = "({shown:document.getElementById('strmTaskOv').classList.contains('show'),title:document.getElementById('strmTaskTitle').innerText,browse:!!document.getElementById('stBrowse'),scan:document.getElementById('stScanMode').value})"
    returnByValue = $true
}
Write-Output ("taskModal=" + ($modalEval.result.result.value | ConvertTo-Json -Compress))
$modalShot = Send-Cdp "Page.captureScreenshot" @{ format = "png" }
if ($modalShot.result -and $modalShot.result.data) {
    [IO.File]::WriteAllBytes((Join-Path $env:TEMP "ark-taskmodal.png"), [Convert]::FromBase64String($modalShot.result.data))
}

Send-Cdp "Runtime.evaluate" @{ expression = "openNetdiskPicker('strm_source'); 'ok'"; returnByValue = $true } | Out-Null
Start-Sleep -Seconds 2
$pickerEval = Send-Cdp "Runtime.evaluate" @{
    expression = "(() => { const p=document.getElementById('dpickOv'), m=document.getElementById('strmTaskOv'); const pz=Number(getComputedStyle(p).zIndex)||0, mz=Number(getComputedStyle(m).zIndex)||0; return {shown:p.classList.contains('show'),title:document.getElementById('dpickTitle').innerText,pickerZ:pz,modalZ:mz,above:pz>mz,accounts:[...document.querySelectorAll('#dpickAcc option')].map(o=>o.value)}; })()"
    returnByValue = $true
}
Write-Output ("strmPicker=" + ($pickerEval.result.result.value | ConvertTo-Json -Compress))
Send-Cdp "Runtime.evaluate" @{ expression = "(() => { const sel=document.getElementById('dpickAcc'); const local=[...sel.options].find(o=>o.value==='3'); if(local){sel.value='3'; sel.dispatchEvent(new Event('change'));} return {selected:sel.value,account:dpick.accountId}; })()"; returnByValue = $true } | Out-Null
Start-Sleep -Seconds 1
$pickerAccountSwitch = Send-Cdp "Runtime.evaluate" @{
    expression = "(() => { const rows=[...document.querySelectorAll('#dpickList .dpick-item[data-id]')]; if(rows[0]) rows[0].click(); return {rows:rows.length,dpickAccount:dpick.accountId,dpickPath:dpick.path}; })()"
    returnByValue = $true
}
Write-Output ("strmPickerSwitch=" + ($pickerAccountSwitch.result.result.value | ConvertTo-Json -Compress))
Start-Sleep -Milliseconds 500
Send-Cdp "Runtime.evaluate" @{ expression = "document.getElementById('dpickOk').click(); 'ok'"; returnByValue = $true } | Out-Null
Start-Sleep -Milliseconds 800
$strmAccountEval = Send-Cdp "Runtime.evaluate" @{
    expression = "(() => { const path=document.getElementById('stPath').value; return {path:path,account:(typeof strmTaskAccount === 'undefined' ? -1 : Number(strmTaskAccount)),pickerShown:document.getElementById('dpickOv').classList.contains('show')}; })()"
    returnByValue = $true
}
Write-Output ("strmPickerAccount=" + ($strmAccountEval.result.result.value | ConvertTo-Json -Compress))
$pickerShot = Send-Cdp "Page.captureScreenshot" @{ format = "png" }
if ($pickerShot.result -and $pickerShot.result.data) {
    [IO.File]::WriteAllBytes((Join-Path $env:TEMP "ark-strm-picker.png"), [Convert]::FromBase64String($pickerShot.result.data))
}

Send-Cdp "Runtime.evaluate" @{
    expression = "['dpickOv','strmTaskOv'].forEach(id=>document.getElementById(id)?.classList.remove('show')); switchView('accounts'); 'ok'"
    returnByValue = $true
} | Out-Null
Start-Sleep -Seconds 3
$layoutEval = Send-Cdp "Runtime.evaluate" @{
    expression = @'
(() => {
  const navs = [...document.querySelectorAll('#mainTabs [data-view]')].map(b => b.dataset.view);
  const snavs = [...document.querySelectorAll('.snav')].map(b => (b.textContent || '').trim());
  const posterNav = [...document.querySelectorAll('[data-view]')].some(b => b.dataset.view === 'poster');
  const enhTabs = [...document.querySelectorAll('#enhTabs [data-enh]')].map(b => b.dataset.enh);
  const accountsNav = document.querySelector('#mainTabs [data-view="accounts"] span');
  const cleanup = document.getElementById('cleanupScopeActions');
  const cleanupBoxes = [...document.querySelectorAll('#cleanupScopeList [data-cleanup-acc]')];
  const engineSettings = document.getElementById('engAuthRefresh');
  return {
    navs,
    snavs,
    posterNav,
    enhTabs,
    accountsNav: accountsNav ? accountsNav.textContent.trim() : '',
    manualEngineSwitch: !!(document.getElementById('nativeDriver') || document.getElementById('btnStorageDriverSave')),
    engineCardGone: !document.getElementById('storageEngineCard'),
    enginePanelGone: !document.querySelector('#view-accounts .sa-engine-panel'),
    engineSettingsInModal: !!(engineSettings && engineSettings.closest('#engineOv')),
    engineSettingsInSettings: !!(engineSettings && engineSettings.closest('#view-settings')),
    legacyIndexGone: !document.getElementById('view-actcache')
      && !document.getElementById('btnQuickScan')
      && !document.querySelector('#enhTabs [data-enh="index"]')
      && !document.querySelector('[data-g="index"]'),
    cloudDownload: !!document.getElementById('btnCloudDownload'),
    cloudRecords: !!document.getElementById('cloudDlTabRecords'),
    cloudRecordsPane: !!document.getElementById('cloudDlRecordsPane'),
    cloudActive: !!document.getElementById('cloudDlTabActive') && !!document.getElementById('cloudDlActivePane'),
    recycleBin: !!document.getElementById('btnRecycleBin'),
    cleanupHidden: !!(cleanup && getComputedStyle(cleanup).display === 'none'),
    cleanupIds: cleanupBoxes.map(b => Number(b.dataset.cleanupAcc)),
    cleanupReloadGone: !document.getElementById('btnCleanupScopeReload'),
    playbackSelect: !!document.getElementById('nativePlayback'),
    playbackSave: !!document.getElementById('btnNativeSave'),
    pushNav: snavs.includes('115 离线推送'),
    version: (document.getElementById('verFoot') || {}).textContent || ''
  };
})()
'@
    returnByValue = $true
}
$layout = $layoutEval.result.result.value
Write-Output ("layout=" + ($layout | ConvertTo-Json -Depth 8 -Compress))
$failures = @()
if (-not $nativeState.cookieLabel -or -not $nativeState.oauthButton) { $failures += "native-cookie-account-card" }
if (-not $nativeState.deleteButton -or -not $nativeState.moreMenu) { $failures += "native-account-more-actions" }
if ($nativeState.status -notlike "*115*") { $failures += "native-status-card" }
$navs = @($layout.navs)
$enhIdx = [array]::IndexOf($navs, "enhance")
$accIdx = [array]::IndexOf($navs, "accounts")
$setIdx = [array]::IndexOf($navs, "settings")
if ($enhIdx -lt 0 -or $accIdx -ne ($enhIdx + 1) -or $setIdx -ne ($accIdx + 1)) { $failures += "top-nav-order" }
if (@($layout.snavs) -contains "索引与扫描") { $failures += "settings-index-tab-still-present" }
if (@($layout.snavs) -contains "存储账号") { $failures += "settings-account-duplicate" }
if ($layout.pushNav) { $failures += "forced-push-nav-still-present" }
if ($layout.playbackSelect -or $layout.playbackSave) { $failures += "manual-playback-mode-still-present" }
if ($layout.posterNav) { $failures += "poster-nav-not-moved" }
if (@($layout.enhTabs) -notcontains "poster") { $failures += "poster-enhance-tab-missing" }
if (@($layout.enhTabs) -contains "index") { $failures += "index-enhance-tab-still-present" }
if (-not $layout.legacyIndexGone) { $failures += "legacy-index-scan-ui-still-present" }
$strmTabs = @($strmSettingsEval.result.result.value.tabs)
if (@($strmTabs) -notcontains "settings" -or -not $strmSettingsEval.result.result.value.settingsShown) { $failures += "strm-submenu-settings" }
if ([string]::IsNullOrWhiteSpace([string]$strmSettingsEval.result.result.value.interval) -or [string]::IsNullOrWhiteSpace([string]$strmSettingsEval.result.result.value.concurrency)) { $failures += "strm-settings-fields" }
if (-not $strmSettingsEval.result.result.value.autoDetect -or -not $strmSettingsEval.result.result.value.baseReplace) { $failures += "strm-playback-enhancements" }
if (-not $pickerEval.result.result.value.shown -or -not $pickerEval.result.result.value.above) { $failures += "strm-picker-overlay" }
if ([string]::IsNullOrWhiteSpace([string]$strmAccountEval.result.result.value.path)) { $failures += "strm-picker-path-capture" }
if ($layout.accountsNav -ne "存储账号") { $failures += "accounts-nav-label" }
if ($layout.manualEngineSwitch) { $failures += "manual-engine-switch-still-visible" }
if (-not $layout.engineCardGone) { $failures += "duplicate-engine-card-still-visible" }
if (-not $layout.enginePanelGone) { $failures += "engine-panel-duplicate" }
if ($layout.engineSettingsInModal) { $failures += "engine-settings-still-in-modal" }
if (-not $layout.engineSettingsInSettings) { $failures += "engine-settings-not-in-settings" }
if (-not $layout.cloudDownload -or -not $layout.cloudRecords -or -not $layout.cloudRecordsPane -or -not $layout.cloudActive -or -not $layout.recycleBin) { $failures += "storage-cloud-recycle-entries" }
if ($layout.cleanupHidden) { $failures += "cleanup-actions-hidden-in-native" }
if (@($layout.cleanupIds).Count -lt 1 -or @($layout.cleanupIds) -notcontains -1) { $failures += "cleanup-scope-options-missing" }
if (-not $layout.cleanupReloadGone) { $failures += "cleanup-reload-duplicate" }
$versionMatch = [regex]::Match([string]$layout.version, 'Ark-push\s+([0-9]+\.[0-9]+\.[0-9]+)(?:\s|·|$)')
if (-not $versionMatch.Success) { $failures += "standard-version-format" }
if ($layout.version -notlike "*0.1.89*") { $failures += "version-footer" }

$actorPopEval = Send-Cdp "Runtime.evaluate" @{
    expression = "(() => { actors = [{name:'测试演员',path:'错误/目录',folders:['正确/测试演员','错误/别人','正确/测试演员'],folderItems:[{path:'Zpool/正确/测试演员',account_id:-1,driver_label:'115网盘'},{path:'正确/测试演员',account_id:7,driver_label:'本地存储'},{path:'正确/测试演员',account_id:7,driver_label:'本地存储'}]}]; openActorPop('测试演员', 200, 200); const buttons=[...document.querySelectorAll('#actorPop button[data-act=dir]')]; const result={count:buttons.length,paths:buttons.map(b=>b.dataset.path||''),accounts:buttons.map(b=>b.dataset.accountId||''),text:document.getElementById('actorPop').innerText}; closeActorPop(); actors=[]; return result; })()"
    returnByValue = $true
}
$actorPopState = $actorPopEval.result.result.value
Write-Output ("actorPopDirs=" + ($actorPopState | ConvertTo-Json -Compress))
if ([int]$actorPopState.count -ne 1 -or (@($actorPopState.paths) -notcontains 'Zpool/正确/测试演员')) { $failures += "actor-multiple-dirs-menu" }
if ([string]$actorPopState.text -notlike "*115网盘*") { $failures += "actor-dir-driver-label" }

$actorResolveEval = Send-Cdp "Runtime.evaluate" @{
    expression = "(async () => { const old=api; let called=null; api=async (p,b)=>{ if(p==='/api/litepan/resolve'){ called=b; return {ok:true,account_id:-1,parent_id:'pidactor',path:'/Zpool/movies/mov/mov-A3/彩月七緒'}; } if(p==='/api/litepan/list') return {ok:true,parent_id:'pidactor',items:[]}; return old(p,b); }; const oldLoad=loadDir; let jumped=null; loadDir=(pid,path,stack)=>{ jumped={pid,path,stack}; }; await openActorDir('彩月七緒', {path:'movies/mov/mov-A3/彩月七緒'}); await new Promise(r=>setTimeout(r,500)); api=old; loadDir=oldLoad; return {called,jumped}; })()"
    awaitPromise = $true
    returnByValue = $true
}
$actorResolveState = $actorResolveEval.result.result.value
Write-Output ("actorResolve=" + ($actorResolveState | ConvertTo-Json -Compress))
if (-not $actorResolveState.called -or $actorResolveState.called.path -ne 'movies/mov/mov-A3/彩月七緒') { $failures += "actor-dir-resolve-call" }
if (-not $actorResolveState.jumped -or $actorResolveState.jumped.pid -ne 'pidactor') { $failures += "actor-dir-resolve-jump" }
if ([string]$actorResolveState.jumped.path -notmatch 'Zpool/movies/mov/mov-A3/彩月七緒') { $failures += "actor-dir-resolved-path" }

Send-Cdp "Runtime.evaluate" @{ expression = "switchView('browse'); 'ok'"; returnByValue = $true } | Out-Null
Start-Sleep -Seconds 3
$browseEval = Send-Cdp "Runtime.evaluate" @{
    expression = "(() => { const opts=[...document.querySelectorAll('#accountSel option')].map(o=>({value:o.value,text:o.textContent})); const native=opts.find(o=>o.value==='-1'); const favBtn=document.getElementById('btnFavToggle'); const selAll=document.getElementById('selAll'); const row=document.querySelector('#rows .li'); const favBar=document.getElementById('favBar'); return {native:!!native,optionCount:opts.length,options:opts,selected:document.getElementById('accountSel').value,favOpen:!!favBar && !favBar.classList.contains('hidden'),favToggleVisible:!!favBtn && getComputedStyle(favBtn).display!=='none',selAllVisible:!!selAll && selAll.getBoundingClientRect().height>8,rowCheckVisible:!!row && !!row.querySelector('.row-check') && getComputedStyle(row.querySelector('.row-check')).display!=='none',rowDraggable:!!row && row.getAttribute('draggable')==='true',rubberBandGone:!document.querySelector('.rubber-band'),rows:(document.getElementById('rows').innerText||'').slice(0,300)}; })()"
    returnByValue = $true
}
$browseState = $browseEval.result.result.value
Write-Output ("nativeBrowse=" + ($browseState | ConvertTo-Json -Compress))
if (-not $browseState.native -or $browseState.selected -ne "-1" -or [string]::IsNullOrWhiteSpace($browseState.rows) -or $browseState.rows -like "*加载中*" -or $browseState.rows -like "*加载失败*") {
    $failures += "native-browse-115"
}
if ([int]$browseState.optionCount -lt 2 -or -not (@($browseState.options) | Where-Object { $_.text -like "integration-local*" })) {
    $failures += "browse-account-driver-options"
}
if (-not $browseState.favOpen -or -not $browseState.favToggleVisible -or -not $browseState.selAllVisible -or -not $browseState.rowCheckVisible -or -not $browseState.rowDraggable -or -not $browseState.rubberBandGone) {
    $failures += "browse-header-controls"
}
$favScopeEval = Send-Cdp "Runtime.evaluate" @{
    expression = "(() => { const oldAcc=browse.accountId; const oldFavs=favItems; favItems=[{path:'mock',name:'mock',account_id:-1},{path:'local',name:'local',account_id:-2}]; browse.accountId='-1'; renderFavorites(); const first=[...document.querySelectorAll('#favList .fav-item')].map(b=>b.innerText); browse.accountId='-2'; renderFavorites(); const second=[...document.querySelectorAll('#favList .fav-item')].map(b=>b.innerText); browse.accountId=oldAcc; favItems=oldFavs; renderFavorites(); return {first,second}; })()"
    returnByValue = $true
}
$favScope = $favScopeEval.result.result.value
Write-Output ("favorites=" + ($favScope | ConvertTo-Json -Depth 5 -Compress))
if (@($favScope.first).Count -ne 1 -or [string]$favScope.first[0] -notlike "*mock*") { $failures += "favorites-account-isolation-native" }
if (@($favScope.second).Count -ne 1 -or [string]$favScope.second[0] -notlike "*local*") { $failures += "favorites-account-isolation-local" }
Send-Cdp "Runtime.evaluate" @{ expression = "openCloudDownload(); 'ok'"; returnByValue = $true } | Out-Null
Start-Sleep -Seconds 1
Send-Cdp "Runtime.evaluate" @{ expression = "switchCloudDlTab('records'); 'ok'"; returnByValue = $true } | Out-Null
Start-Sleep -Seconds 1
$cloudRecordsEval = Send-Cdp "Runtime.evaluate" @{
    expression = "({dialog:document.getElementById('cloudDlOv').classList.contains('show'),records:!document.getElementById('cloudDlRecordsPane').classList.contains('hidden'),newPane:document.getElementById('cloudDlNewPane').classList.contains('hidden'),tab:document.getElementById('cloudDlTabRecords').classList.contains('on')})"
    returnByValue = $true
}
$cloudRecordsState = $cloudRecordsEval.result.result.value
Write-Output ("cloudRecordsTab=" + ($cloudRecordsState | ConvertTo-Json -Compress))
if (-not $cloudRecordsState.dialog -or -not $cloudRecordsState.records -or -not $cloudRecordsState.newPane -or -not $cloudRecordsState.tab) {
    $failures += "cloud-records-submenu"
}

$cloudFilterEval = Send-Cdp "Runtime.evaluate" @{
    expression = @'
(async () => {
  const old = api;
  api = async (path, body) => {
    if (String(path).startsWith('/api/litepan/offline/tasks')) {
      return {ok:true, tasks:[
        {task_id:'run1', name:'正在下载任务', status:'running', progress:42, target_display_path:'mock'},
        {task_id:'done1', name:'已完成任务', status:'success', progress:100, target_display_path:'mock'}
      ]};
    }
    return old(path, body);
  };
  await loadOfflineTasks('active');
  const activeText = document.getElementById('otaskActiveList').innerText;
  const activeCount = document.getElementById('otaskActiveCount').innerText;
  await loadOfflineTasks('records');
  const recordText = document.getElementById('otaskList').innerText;
  api = old;
  return {activeText, activeCount, recordText};
})()
'@
    awaitPromise = $true
    returnByValue = $true
}
$cloudFilterState = $cloudFilterEval.result.result.value
Write-Output ("cloudFilter=" + ($cloudFilterState | ConvertTo-Json -Compress))
if ([string]$cloudFilterState.activeText -notlike "*正在下载任务*" -or [string]$cloudFilterState.activeText -like "*已完成任务*" -or [string]$cloudFilterState.recordText -notlike "*已完成任务*") {
    $failures += "cloud-active-records-filter"
}

$cloudStructureEval = Send-Cdp "Runtime.evaluate" @{
    expression = @'
(async () => {
  switchCloudDlTab('new');
  for (let i = 0; i < 30 && !cloudDl.caps; i++) await new Promise(r => setTimeout(r, 100));
  const modal = document.getElementById('cloudDlOv');
  const title = modal.querySelector('.dpick-head b')?.textContent || '';
  const tabs = [...modal.querySelectorAll('.cloud-tab')].map(x => x.textContent.trim());
  const target = document.getElementById('cloudDlPathText')?.textContent || '';
  const cap = document.getElementById('cloudDlCapTitle')?.textContent || '';
  const result = {
    title,
    tabs,
    cap,
    activePane: !!document.getElementById('cloudDlActivePane'),
    providerTabs: !!document.getElementById('cloudDlProviderTabs'),
    modeRail: !!document.getElementById('cloudDlModeRail'),
    torrentDrop: !!document.getElementById('cloudDlTorrentDrop'),
    torrentInput: !!document.getElementById('cloudDlTorrentFile'),
    pickDir: !!document.getElementById('cloudDlPickDir'),
    target
  };
  document.getElementById('cloudDlUrls').value = 'magnet:?xt=urn:btih:one\ned2k://|file|two|1|abc|/';
  cloudDlRender();
  result.urlMeta = document.getElementById('cloudDlModeMeta').textContent || '';
  cloudDl.sourceMode = 'bt';
  cloudDlRender();
  result.btTitle = document.getElementById('cloudDlModeTitle').textContent || '';
  result.btVisible = !document.getElementById('cloudDlBtPane').classList.contains('hidden');
  cloudDl.sourceMode = 'url';
  cloudDlRender();
  return result;
})()
'@
    awaitPromise = $true
    returnByValue = $true
}
$cloudStructure = $cloudStructureEval.result.result.value
Write-Output ("cloudStructure=" + ($cloudStructure | ConvertTo-Json -Depth 6 -Compress))
if ($cloudStructure.title -ne "新建离线下载" -or @($cloudStructure.tabs).Count -ne 3 -or -not $cloudStructure.activePane -or -not $cloudStructure.providerTabs -or -not $cloudStructure.modeRail -or -not $cloudStructure.torrentDrop -or -not $cloudStructure.torrentInput -or -not $cloudStructure.pickDir) {
    $failures += "cloud-download-modal-structure"
}
if ($cloudStructure.cap -like "*不支持*" -or $cloudStructure.urlMeta -notlike "*当前 2 条*" -or $cloudStructure.btTitle -ne "BT 种子" -or -not $cloudStructure.btVisible) {
    $failures += "cloud-download-capabilities-and-modes"
}

$cloudPickerEval = Send-Cdp "Runtime.evaluate" @{
    expression = @'
(async () => {
  await openNetdiskPicker('cloud_dl');
  await new Promise(r => setTimeout(r, 900));
  const selected = document.getElementById('dpickAcc').disabled;
  const rows = [...document.querySelectorAll('#dpickList .dpick-item[data-id]')];
  const firstName = rows[0] ? rows[0].dataset.name : '';
  if (rows[0]) rows[0].click();
  await new Promise(r => setTimeout(r, 700));
  document.getElementById('dpickOk').click();
  await new Promise(r => setTimeout(r, 150));
  return {
    selected,
    shown: document.getElementById('dpickOv').classList.contains('show'),
    firstName,
    path: cloudDl.targetPath,
    parentId: cloudDl.targetParentId,
    pathText: document.getElementById('cloudDlPathText').textContent
  };
})()
'@
    awaitPromise = $true
    returnByValue = $true
}
$cloudPicker = $cloudPickerEval.result.result.value
Write-Output ("cloudPicker=" + ($cloudPicker | ConvertTo-Json -Compress))
if (-not $cloudPicker.selected -or $cloudPicker.shown -or [string]::IsNullOrWhiteSpace([string]$cloudPicker.path) -or $cloudPicker.path -ne $cloudPicker.firstName -or $cloudPicker.pathText -ne $cloudPicker.path) {
    $failures += "cloud-download-directory-picker"
}

$cloudSubmitEval = Send-Cdp "Runtime.evaluate" @{
    expression = @'
(async () => {
  switchCloudDlTab('new');
  cloudDl.sourceMode = 'url';
  cloudDl.providerKind = 'native';
  document.getElementById('cloudDlUrls').value = 'magnet:?xt=urn:btih:uicloud&dn=UI-Cloud.mp4';
  cloudDlRender();
  const startEnabled = !document.getElementById('cloudDlStart').disabled;
  document.getElementById('cloudDlStart').click();
  await new Promise(r => setTimeout(r, 2200));
  switchCloudDlTab('records');
  await new Promise(r => setTimeout(r, 900));
  const box = document.getElementById('otaskList');
  const rows = [...box.querySelectorAll('.cloud-dl-task')];
  const target = rows.find(row => (row.textContent || '').includes('UI-Cloud.mp4'));
  const found = !!target;
  const del = target ? target.querySelector('[data-otask]') : null;
  if (del) del.click();
  await new Promise(r => setTimeout(r, 900));
  const after = box.innerText || '';
  return {startEnabled, found, removed: !after.includes('UI-Cloud.mp4')};
})()
'@
    awaitPromise = $true
    returnByValue = $true
}
$cloudSubmit = $cloudSubmitEval.result.result.value
Write-Output ("cloudSubmit=" + ($cloudSubmit | ConvertTo-Json -Compress))
if (-not $cloudSubmit.startEnabled -or -not $cloudSubmit.found -or -not $cloudSubmit.removed) {
    $failures += "cloud-download-ui-submit-delete"
}
Send-Cdp "Runtime.evaluate" @{ expression = "document.getElementById('cloudDlOv').classList.remove('show'); switchView('accounts'); 'ok'"; returnByValue = $true } | Out-Null
Start-Sleep -Milliseconds 500
Send-Cdp "Runtime.evaluate" @{ expression = "switchView('accounts'); 'ok'"; returnByValue = $true } | Out-Null
Start-Sleep -Seconds 1

$accountsShot = Send-Cdp "Page.captureScreenshot" @{ format = "png" }
$accountsPng = Join-Path $env:TEMP "ark-accounts.png"
if ($accountsShot.result -and $accountsShot.result.data) {
    [IO.File]::WriteAllBytes($accountsPng, [Convert]::FromBase64String($accountsShot.result.data))
    Write-Output "accountsScreenshot=$accountsPng"
}
$dedupeEval = Send-Cdp "Runtime.evaluate" @{
    expression = "(() => { const cards=[...document.querySelectorAll('#storageAccountList .storage-account-card')]; const native=cards.find(c=>c.dataset.saNative==='1'); const p115=cards.filter(c=>c.dataset.saDriver==='115_open'); const widths=cards.map(c=>Math.round(c.getBoundingClientRect().width)); return {cards:cards.length,native:!!native,pan115Cards:p115.length,widths:widths,hint:document.getElementById('storageAccountHint').innerText}; })()"
    returnByValue = $true
}
$dedupeState = $dedupeEval.result.result.value
Write-Output ("storageDedup=" + ($dedupeState | ConvertTo-Json -Compress))
if (-not $dedupeState.native -or [int]$dedupeState.pan115Cards -lt 1 -or @($dedupeState.widths | Where-Object { $_ -gt 340 }).Count -gt 0) { $failures += "missing-native-or-stretched-115-account-card" }
Send-Cdp "Runtime.evaluate" @{
    expression = "(() => { const d=document.querySelector('#storageAccountList details.sa-more'); if(!d) return false; d.open=true; return true; })()"
    returnByValue = $true
} | Out-Null
Start-Sleep -Milliseconds 200
$menuLayerEval = Send-Cdp "Runtime.evaluate" @{
    expression = @'
(() => {
  const details = document.querySelector('#storageAccountList details.sa-more');
  if (!details) return {open:false};
  const card = details.closest('.settings-card');
  const buttons = [...details.querySelectorAll('.sa-menu button')];
  const last = buttons[buttons.length - 1];
  const rect = last ? last.getBoundingClientRect() : {left:0, top:0, width:0, height:0};
  const hit = last ? document.elementFromPoint(rect.left + rect.width / 2, rect.top + rect.height / 2) : null;
  return {
    open: details.open,
    menuOpenClass: !!card && card.classList.contains('menu-open'),
    zIndex: card ? getComputedStyle(card).zIndex : '',
    buttons: buttons.length,
    lastText: last ? last.textContent.trim() : '',
    lastVisible: !!hit && (hit === last || last.contains(hit))
  };
})()
'@
    returnByValue = $true
}
$menuLayer = $menuLayerEval.result.result.value
Write-Output ("accountMenuLayer=" + ($menuLayer | ConvertTo-Json -Compress))
if (-not $menuLayer.open -or -not $menuLayer.menuOpenClass -or [int]$menuLayer.buttons -lt 2 -or $menuLayer.lastText -notlike "*删除*" -or -not $menuLayer.lastVisible) { $failures += "account-menu-layer" }
Send-Cdp "Runtime.evaluate" @{
    expression = "document.querySelectorAll('#storageAccountList details.sa-more[open]').forEach(d=>d.open=false); 'ok'"
    returnByValue = $true
} | Out-Null
$multiAccountEval = Send-Cdp "Runtime.evaluate" @{
    expression = @'
(() => {
  const old = storageAccountsCache;
  storageAccountsCache = [
    {id: 71, name: "115-A", driver_type: "115_open", is_active: true, auth_status: "active", profile_nickname: "A"},
    {id: 72, name: "115-B", driver_type: "115_open", is_active: false, auth_status: "active", profile_nickname: "B"},
    {id: 73, name: "Quark-A", driver_type: "quark", is_active: true, auth_status: "active"},
    {id: 74, name: "Quark-B", driver_type: "quark", is_active: true, auth_status: "active"}
  ];
  renderStorageAccounts();
  const cards = [...document.querySelectorAll('#storageAccountList .storage-account-card')];
  const out = {
    cards: cards.length,
    names: cards.map(c => c.querySelector('.sa-name')?.textContent.trim() || ''),
    p115: cards.filter(c => c.dataset.saDriver === '115_open').length,
    quark: cards.filter(c => c.dataset.saDriver === 'quark').length
  };
  storageAccountsCache = old;
  renderStorageAccounts();
  return out;
})()
'@
    returnByValue = $true
}
$multiAccountState = $multiAccountEval.result.result.value
Write-Output ("multiAccountCards=" + ($multiAccountState | ConvertTo-Json -Compress))
if ([int]$multiAccountState.cards -ne 4 -or [int]$multiAccountState.p115 -ne 2 -or [int]$multiAccountState.quark -ne 2) { $failures += "multiple-accounts-same-driver" }
$negativeIdEval = Send-Cdp "Runtime.evaluate" @{
    expression = @'
(() => {
  const old = storageAccountsCache;
  storageAccountsCache = [
    { id: "native115", native: true, name: "115 网页 Cookie", driver_type: "115_open" },
    { id: -2, native_local: true, name: "本地硬盘", driver_type: "localfs", config: '{"root_path":"/mnt"}' }
  ];
  const local = storageAccountOf("-2");
  const native = storageAccountOf("-1");
  const out = { localId: local ? String(local.id) : "", localName: local ? local.name : "", nativeId: native ? String(native.id) : "" };
  storageAccountsCache = old;
  return out;
})()
'@
    returnByValue = $true
}
$negativeId = $negativeIdEval.result.result.value
Write-Output ("negativeIdLookup=" + ($negativeId | ConvertTo-Json -Compress))
if ($negativeId.localId -ne "-2" -or $negativeId.localName -ne "本地硬盘" -or $negativeId.nativeId -ne "native115") { $failures += "negative-account-id-collision" }
$waterEval = Send-Cdp "Runtime.evaluate" @{
    expression = @'
(() => {
  const old = storageAccountsCache;
  const sample = (pct) => {
    storageAccountsCache = [{
      id: 9001, name: "water-test", driver_type: "115_open", is_active: true,
      auth_status: "active", profile_used_bytes: pct, profile_total_bytes: 100
    }];
    renderStorageAccounts();
    const cap = document.querySelector('#storageAccountList .sa-capacity');
    const water = cap && cap.querySelector('.sa-water');
    return {
      level: cap ? cap.dataset.saLevel : '',
      bg: water ? getComputedStyle(water).backgroundImage : '',
      width: cap ? Math.round(cap.closest('.storage-account-card').getBoundingClientRect().width) : 0
    };
  };
  const out = {safe: sample(22), warn: sample(75), high: sample(90), full: sample(100)};
  storageAccountsCache = old;
  renderStorageAccounts();
  return out;
})()
'@
    returnByValue = $true
}
$waterState = $waterEval.result.result.value
Write-Output ("waterGauge=" + ($waterState | ConvertTo-Json -Depth 6 -Compress))
if ($waterState.safe.level -ne "safe" -or $waterState.warn.level -ne "warn" -or $waterState.high.level -ne "high" -or $waterState.full.level -ne "full" -or $waterState.full.bg -notlike "*220, 38, 38*" -or [int]$waterState.full.width -gt 340) {
    $failures += "water-gauge-levels"
}
$localCardEval = Send-Cdp "Runtime.evaluate" @{
    expression = @'
(() => {
  const old = storageAccountsCache;
  storageAccountsCache = [{
    id: 9010, name: "本地存储", driver_type: "localfs", is_active: true,
    auth_status: "active", config: '{"root_path":"/app/strm"}'
  }];
  renderStorageAccounts();
  const card = document.querySelector('#storageAccountList .storage-account-card');
  const out = {
    local: !!card && card.classList.contains('sa-local-card'),
    path: (card && card.querySelector('.sa-local-path code')?.textContent || ''),
    emptyGauge: !!(card && card.querySelector('.sa-capacity.empty')),
    height: card ? Math.round(card.getBoundingClientRect().height) : 0
  };
  storageAccountsCache = old;
  renderStorageAccounts();
  return out;
})()
'@
    returnByValue = $true
}
$localCardState = $localCardEval.result.result.value
Write-Output ("localCard=" + ($localCardState | ConvertTo-Json -Compress))
if (-not $localCardState.local -or $localCardState.path -ne "/app/strm" -or $localCardState.emptyGauge) {
    $failures += "local-storage-card-layout"
}

$engineConnectEval = Send-Cdp "Runtime.evaluate" @{
    expression = "({modal:!!document.getElementById('engineOv'), connectText:document.documentElement.innerText.indexOf('连接 LitePan')})"
    returnByValue = $true
}
$engineConnect = $engineConnectEval.result.result.value
Write-Output ("engineConnect=" + ($engineConnect | ConvertTo-Json -Compress))
if ($engineConnect.modal -or [int]$engineConnect.connectText -ge 0) { $failures += "engine-connect-modal" }
Send-Cdp "Runtime.evaluate" @{ expression = "switchView('settings'); showSettingsGroup('extra'); 'ok'"; returnByValue = $true } | Out-Null
Start-Sleep -Seconds 1
$engineSettingsEval = Send-Cdp "Runtime.evaluate" @{
    expression = "({settings:!!document.getElementById('engAuthRefresh')?.closest('#view-settings'),log:!!document.getElementById('engLogLevel'),save:!!document.getElementById('btnEngineSave'),modal:!!document.getElementById('engAuthRefresh')?.closest('#engineOv'),authOn:document.getElementById('engAuthRefresh')?.classList.contains('on'),profileOn:document.getElementById('engShowProfile')?.classList.contains('on'),memberOn:document.getElementById('engShowMembership')?.classList.contains('on')})"
    returnByValue = $true
}
$engineSettings = $engineSettingsEval.result.result.value
Write-Output ("engineSettings=" + ($engineSettings | ConvertTo-Json -Compress))
if (-not $engineSettings.settings -or -not $engineSettings.log -or -not $engineSettings.save -or $engineSettings.modal) { $failures += "engine-settings-location" }
if (-not $engineSettings.authOn -or -not $engineSettings.profileOn -or -not $engineSettings.memberOn) { $failures += "engine-default-toggles" }
$engineSettingsShot = Send-Cdp "Page.captureScreenshot" @{ format = "png" }
if ($engineSettingsShot.result -and $engineSettingsShot.result.data) {
    [IO.File]::WriteAllBytes((Join-Path $env:TEMP "ark-engine-settings.png"), [Convert]::FromBase64String($engineSettingsShot.result.data))
}
Send-Cdp "Runtime.evaluate" @{ expression = "document.getElementById('btnEngineSave').click(); 'ok'"; returnByValue = $true } | Out-Null
Start-Sleep -Seconds 3
$engineSaveSettingsEval = Send-Cdp "Runtime.evaluate" @{
    expression = "document.getElementById('engineHint').innerText"
    returnByValue = $true
}
$engineSaveSettingsText = [string]$engineSaveSettingsEval.result.result.value
Write-Output ("engineSettingsSave=" + $engineSaveSettingsText)
if ($engineSaveSettingsText -like "*失败*") { $failures += "engine-settings-save" }
Send-Cdp "Runtime.evaluate" @{ expression = "switchView('accounts'); 'ok'"; returnByValue = $true } | Out-Null
Start-Sleep -Milliseconds 500
Send-Cdp "Runtime.evaluate" @{ expression = "document.getElementById('btnStorageAdd').click(); 'ok'"; returnByValue = $true } | Out-Null
Start-Sleep -Seconds 1
$accountAddEval = Send-Cdp "Runtime.evaluate" @{
    expression = "({shown:document.getElementById('storageAcctOv').classList.contains('show'),title:document.getElementById('storageAcctTitle').innerText,drivers:document.querySelectorAll('#storageDriverGrid [data-driver]').length,driverNames:[...document.querySelectorAll('#storageDriverGrid [data-driver]')].map(x=>x.dataset.driver),specials:[...document.querySelectorAll('#storageDriverGrid [data-special]')].map(x=>x.dataset.special),nativeText:(document.querySelector('#storageDriverGrid [data-special=native115]')?.innerText||'')})"
    returnByValue = $true
}
$accountAdd = $accountAddEval.result.result.value
Write-Output ("accountAdd=" + ($accountAdd | ConvertTo-Json -Compress))
if (-not $accountAdd.shown -or $accountAdd.title -notlike "*添加存储账号*" -or [int]$accountAdd.drivers -lt 2 -or @($accountAdd.driverNames) -notcontains "115_open" -or @($accountAdd.driverNames) -notcontains "123_open" -or @($accountAdd.specials) -contains "litepan" -or @($accountAdd.specials) -notcontains "native115" -or $accountAdd.nativeText -notlike "*Cookie*") { $failures += "storage-account-add-modal" }
$profileGuardEval = Send-Cdp "Runtime.evaluate" @{
    expression = "({bad:nativeProfileReady({ok:false}),empty:nativeProfileReady({ok:true,nickname:''}),good:nativeProfileReady({ok:true,nickname:'Mock115'})})"
    returnByValue = $true
}
$profileGuard = $profileGuardEval.result.result.value
Write-Output ("nativeProfileGuard=" + ($profileGuard | ConvertTo-Json -Compress))
if ($profileGuard.bad -or $profileGuard.empty -or -not $profileGuard.good) { $failures += "native-profile-status-guard" }
$cloudDriverClickEval = Send-Cdp "Runtime.evaluate" @{
    expression = @'
(() => {
  const card = document.querySelector('#storageDriverGrid [data-driver="115_open"]');
  if (!card) return { card: false };
  card.click();
  return {
    card: true,
    lpStep: !!document.getElementById('storageLpStep'),
    form: !document.getElementById('storageFormStep').classList.contains('hidden'),
    pending: storagePendingDriver,
    selected: storageCurrentDriver ? storageCurrentDriver.name : ''
  };
})()
'@
    returnByValue = $true
}
$cloudDriverClick = $cloudDriverClickEval.result.result.value
Write-Output ("cloudDriverClick=" + ($cloudDriverClick | ConvertTo-Json -Compress))
$cloudGateOk = $cloudDriverClick.card -and $cloudDriverClick.form -and $cloudDriverClick.selected -eq "115_open" -and -not $cloudDriverClick.lpStep
if (-not $cloudGateOk) { $failures += "cloud-driver-direct-login" }
Send-Cdp "Runtime.evaluate" @{ expression = "closeStorageAcct(); 'ok'"; returnByValue = $true } | Out-Null
$localPickerStartEval = Send-Cdp "Runtime.evaluate" @{
    expression = @'
(() => {
  window.__cdirOld = {
    drivers: storageDriversCache,
    driver: storageCurrentDriver,
    base: storageBaseConfig,
    editing: storageEditingAccount
  };
  storageDriversCache = [{
    name: "localfs", display_name: "本地存储",
    fields: [
      {name: "root_path", label: "本地根目录", type: "local_dir", required: true},
      {name: "cache_ttl", label: "缓存时间（分钟）", type: "number", default: "0"}
    ]
  }];
  storageCurrentDriver = storageDriversCache[0];
  storageBaseConfig = {};
  storageEditingAccount = null;
  storageShowForm();
  document.getElementById('storageAcctOv').classList.add('show');
  const btn = document.querySelector('#storageFields [data-local-dir-browse]');
  if (btn) btn.click();
  return { button: !!btn, modal: document.getElementById('storageAcctOv').classList.contains('show') };
})()
'@
    returnByValue = $true
}
$localPickerStart = $localPickerStartEval.result.result.value
Start-Sleep -Seconds 1
$localPickerEval = Send-Cdp "Runtime.evaluate" @{
    expression = @'
(() => {
  const shown = document.getElementById('cdirOv').classList.contains('show');
  const path = document.getElementById('cdirCur').textContent || '';
  const rows = document.querySelectorAll('#cdirList .dpick-item').length;
  document.getElementById('cdirOk').click();
  const input = document.querySelector('#storageFields [data-stf="root_path"]');
  const picked = input ? input.value : '';
  const hiddenAfter = !document.getElementById('cdirOv').classList.contains('show');
  const old = window.__cdirOld || {};
  if (old.drivers) storageDriversCache = old.drivers;
  storageCurrentDriver = old.driver || null;
  storageBaseConfig = old.base || {};
  storageEditingAccount = old.editing || null;
  closeStorageAcct();
  delete window.__cdirOld;
  return {shown, path, rows, picked, hiddenAfter};
})()
'@
    returnByValue = $true
}
$localPicker = $localPickerEval.result.result.value
Write-Output ("localPicker=" + ($localPicker | ConvertTo-Json -Compress))
if (-not $localPickerStart.button -or -not $localPicker.shown -or $localPicker.path -notlike "*app/strm*" -or [int]$localPicker.rows -lt 1 -or $localPicker.picked -notlike "/app/strm*" -or -not $localPicker.hiddenAfter) {
    $failures += "local-storage-directory-picker"
}
Send-Cdp "Runtime.evaluate" @{ expression = "closeStorageAcct(); 'ok'"; returnByValue = $true } | Out-Null
Send-Cdp "Runtime.evaluate" @{ expression = "switchView('enhance'); enhShowTab('poster'); 'ok'"; returnByValue = $true } | Out-Null
Start-Sleep -Milliseconds 700
$posterPanelEval = Send-Cdp "Runtime.evaluate" @{
    expression = "({panel:!document.getElementById('enh-panel-poster').classList.contains('hidden'),sec:!!document.getElementById('posterSec'),tasks:!!document.getElementById('posterTasks'),rows:!!document.getElementById('posterRows')})"
    returnByValue = $true
}
$posterPanel = $posterPanelEval.result.result.value
Write-Output ("posterPanel=" + ($posterPanel | ConvertTo-Json -Compress))
if (-not $posterPanel.panel -or -not $posterPanel.sec -or -not $posterPanel.tasks -or -not $posterPanel.rows) { $failures += "poster-enhance-panel" }
Send-Cdp "Runtime.evaluate" @{ expression = "switchView('accounts'); 'ok'"; returnByValue = $true } | Out-Null
Send-Cdp "Runtime.evaluate" @{ expression = "document.getElementById('btnStorageAdd').click(); 'ok'"; returnByValue = $true } | Out-Null
Start-Sleep -Seconds 1
$specialEval = Send-Cdp "Runtime.evaluate" @{
    expression = "(() => { const list=[...document.querySelectorAll('#storageDriverGrid [data-special]')].map(x=>x.dataset.special); const cards=[...document.querySelectorAll('#storageDriverGrid .driver-card')]; const last=cards.slice(-2).map(x=>x.dataset.special||'driver'); return {shown:document.getElementById('storageAcctOv').classList.contains('show'),specials:list,last:last}; })()"
    returnByValue = $true
}
$specialState = $specialEval.result.result.value
Write-Output ("storageSpecials=" + ($specialState | ConvertTo-Json -Compress))
if (-not $specialState.shown -or @($specialState.specials) -contains "litepan" -or @($specialState.specials) -notcontains "native115" -or @($specialState.last) -notcontains "native115") { $failures += "storage-special-login-cards" }
$lpRemovedEval = Send-Cdp "Runtime.evaluate" @{
    expression = "({step:document.getElementById('storageLpStep'), card:!!document.querySelector('[data-special=litepan]'), text:document.getElementById('storageDriverGrid').innerText.indexOf('LitePan 账号登录')})"
    returnByValue = $true
}
$lpRemoved = $lpRemovedEval.result.result.value
Write-Output ("litePanRemoved=" + ($lpRemoved | ConvertTo-Json -Compress))
if ($lpRemoved.step -or $lpRemoved.card -or [int]$lpRemoved.text -ge 0) { $failures += "litepan-login-entry-removed" }
Send-Cdp "Runtime.evaluate" @{ expression = "closeStorageAcct(); 'ok'"; returnByValue = $true } | Out-Null

$credEval = Send-Cdp "Runtime.evaluate" @{
    expression = @'
(() => {
  const oldSettings = settings, oldServer = serverCredsSaved;
  const oldDriver = currentStorageDriver, oldNative = native115Online;
  serverCredsSaved = false;
  settings = { url:"", user:"", pass:"" };
  currentStorageDriver = "115";
  native115Online = true;
  const nativeOnly = hasCreds();
  currentStorageDriver = "litepan";
  native115Online = false;
  const litepanWithoutCreds = hasCreds();
  settings = oldSettings;
  serverCredsSaved = oldServer;
  currentStorageDriver = oldDriver;
  native115Online = oldNative;
  return { nativeOnly, litepanWithoutCreds };
})()
'@
    returnByValue = $true
}
$credState = $credEval.result.result.value
Write-Output ("credential=" + ($credState | ConvertTo-Json -Compress))
if (-not $credState.nativeOnly -or $credState.litepanWithoutCreds) { $failures += "native-only-credential-gate" }

Send-Cdp "Runtime.evaluate" @{ expression = "switchView('enhance'); enhShowTab('strm'); 'ok'"; returnByValue = $true } | Out-Null
Start-Sleep -Seconds 1
$indexRemovedEval = Send-Cdp "Runtime.evaluate" @{
    expression = "({viewVisible:!document.getElementById('view-enhance').classList.contains('hidden'),indexTab:!!document.querySelector('#enhTabs [data-enh=index]'),indexPanel:!!document.getElementById('enh-panel-index'),viewCache:!!document.getElementById('view-actcache'),quickScan:!!document.getElementById('btnQuickScan'),title:document.getElementById('pageTitle').textContent})"
    returnByValue = $true
}
$indexRemoved = $indexRemovedEval.result.result.value
Write-Output ("legacyIndexRemoved=" + ($indexRemoved | ConvertTo-Json -Compress))
if (-not $indexRemoved.viewVisible -or $indexRemoved.indexTab -or $indexRemoved.indexPanel -or $indexRemoved.viewCache -or $indexRemoved.quickScan -or $indexRemoved.title -notlike "*增强功能*") { $failures += "legacy-index-module-not-removed" }
$strmBaseEval = Send-Cdp "Runtime.evaluate" @{
    expression = "({task:!!document.getElementById('nativeStrmBase'),playback:!!document.getElementById('strmSettingsBase'),taskButton:!!document.getElementById('btnStrmBaseSave'),playbackButton:!!document.getElementById('btnStrmSettingsSave')})"
    returnByValue = $true
}
$strmBaseState = $strmBaseEval.result.result.value
Write-Output ("strmBaseFields=" + ($strmBaseState | ConvertTo-Json -Compress))
if ($strmBaseState.task -or $strmBaseState.taskButton -or -not $strmBaseState.playback -or -not $strmBaseState.playbackButton) { $failures += "duplicate-strm-base-field" }
Send-Cdp "Runtime.evaluate" @{ expression = "switchView('dashboard'); 'ok'"; returnByValue = $true } | Out-Null
Start-Sleep -Seconds 2
$jumpEval = Send-Cdp "Runtime.evaluate" @{
    expression = "(() => { const b=[...document.querySelectorAll('#view-dashboard button')].find(x=>(x.textContent||'').includes('存储账号')); if(b) b.click(); return !!b; })()"
    returnByValue = $true
}
Start-Sleep -Seconds 2
$jumpTitleEval = Send-Cdp "Runtime.evaluate" @{
    expression = "document.getElementById('pageTitle').textContent"
    returnByValue = $true
}
Write-Output ("dashboardJump=" + $jumpEval.result.result.value + " title=" + $jumpTitleEval.result.result.value)
if (-not $jumpEval.result.result.value -or $jumpTitleEval.result.result.value -ne "存储账号") { $failures += "dashboard-manage-jump" }

$svcDotEval = Send-Cdp "Runtime.evaluate" @{
    expression = @'
(() => {
  const old = settings.match;
  settings.match = { service:"emby", enabled:true, svcs:{
    emby:{ ok:true, status:"已连接" }, jellyfin:{ ok:false, status:"失败" }, fn:{ ok:true, status:"已连接" }
  } };
  syncSvcDots();
  const embyDot = document.querySelector('#svcPills .svc-pill[data-svc="emby"] .dot');
  const jellyDot = document.querySelector('#svcPills .svc-pill[data-svc="jellyfin"] .dot');
  const result = {
    ok: !!embyDot && embyDot.classList.contains("ok"),
    err: !!jellyDot && jellyDot.classList.contains("err"),
    color: embyDot ? getComputedStyle(embyDot).backgroundColor : ""
  };
  settings.match = old;
  syncSvcDots();
  return result;
})()
'@
    returnByValue = $true
}
$svcDotState = $svcDotEval.result.result.value
Write-Output ("svcDots=" + ($svcDotState | ConvertTo-Json -Compress))
if (-not $svcDotState.ok -or -not $svcDotState.err -or [string]$svcDotState.color -ne "rgb(61, 220, 151)") { $failures += "match-service-status-dots" }

$actorUiEval = Send-Cdp "Runtime.evaluate" @{
    expression = @'
(async () => {
  const oldApi = api, oldActors = actors, oldFilter = actorFilter;
  const oldMatch = settings.match ? JSON.parse(JSON.stringify(settings.match)) : null;
  const oldOpen = window.open;
  const calls = [];
  const signals = [];
  let opened = "";
  let mediaCalls = 0;
  window.open = (url) => { opened = String(url || ""); return null; };
  const makeItems = (start, count) => Array.from({length: count}, (_, i) => ({
    name: "演员" + (start + i), count: 2, works: 2, downloads: 0, pushes: 0, scanned: true,
    folders: ["Zpool/movies/mov/mov-A1/演员" + (start + i)],
    path: "Zpool/movies/mov/mov-A1/演员" + (start + i), facts: "", avatar_url: ""
  }));
  const pixel = "data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAusB9Y9ZQmcAAAAASUVORK5CYII=";
  api = async (path, body, signal) => {
    calls.push({path, body: body || null});
    if (path.startsWith("/api/actors?")) {
      const params = new URL(path, location.origin).searchParams;
      const limit = Number(params.get("limit") || 36), offset = Number(params.get("offset") || 0);
      await new Promise(r => setTimeout(r, 25));
      const n = Math.max(0, Math.min(limit, 80 - offset));
      return {ok:true, total:80, scanned:80, filtered:80, offset, limit, items: makeItems(offset, n)};
    }
    if (path === "/api/match/actors") {
      const items = {};
      for (const name of (body.names || [])) {
        items[name] = {found:true, id:"id-"+name, name, facts:"资料-"+name, overview:"资料-"+name, count:7,
          image_url: pixel, link:"http://emby.test/web/index.html#!/item?id=id-"+encodeURIComponent(name)};
      }
      return {ok:true, connected:true, service:"emby", label:"Emby", items};
    }
    return {ok:true};
  };
  settings.match = { service:"emby", enabled:true, svcs:{ emby:{ url:"http://emby.test", mode:"key", key:"k", user:"", pass:"" } } };
  actors = []; actorLoadedQuery = ""; actorTotal = 0; actorHasMore = false; actorFilter = "";
  document.getElementById("actorFilter").value = "";
  switchView("actors");
  await new Promise(r => setTimeout(r, 140));
  const firstCards = document.querySelectorAll("#actorGrid .actor-tile").length;
  const more1 = document.getElementById("btnActorsMore");
  const moreText1 = more1 ? more1.textContent : "";
  const listCall = calls.find(c => c.path.startsWith("/api/actors?"));
  const firstImg = !!document.querySelector("#actorGrid .picwrap img.pic");
  const firstFacts = (document.querySelector("#actorGrid [data-facts]") || {}).textContent || "";
  const firstCount = (document.querySelector("#actorGrid [data-emby]") || {}).textContent || "";
  const firstTile = document.querySelector("#actorGrid .actor-tile");
  const pic = firstTile ? firstTile.querySelector(".picwrap") : null;
  if (pic) pic.click();
  const openedFromPic = opened;
  if (more1) more1.click();
  await new Promise(r => setTimeout(r, 140));
  const secondCards = document.querySelectorAll("#actorGrid .actor-tile").length;
  const more2 = document.getElementById("btnActorsMore");
  if (more2) more2.click();
  await new Promise(r => setTimeout(r, 140));
  const thirdCards = document.querySelectorAll("#actorGrid .actor-tile").length;
  const more3 = document.getElementById("btnActorsMore");
  api = async (path, body, signal) => {
    if (path === "/api/match/actors") {
      mediaCalls++;
      signals.push(signal);
      return await new Promise((resolve, reject) => {
        if (signal) signal.addEventListener("abort", () => reject(new DOMException("Aborted", "AbortError")));
        setTimeout(() => resolve({ok:true, connected:true, items:{}}), 800);
      });
    }
    return oldApi(path, body, signal);
  };
  actors.forEach(a => { a.avatar_url = ""; });
  const beforeMedia = mediaCalls;
  renderActors();
  await new Promise(r => setTimeout(r, 25));
  const pendingSignals = signals.slice();
  const t0 = performance.now();
  switchView("dashboard");
  const switchMs = performance.now() - t0;
  await new Promise(r => setTimeout(r, 30));
  const aborted = pendingSignals.length > 0 && pendingSignals.every(s => s.aborted);
  const mediaCallsAfterSwitch = mediaCalls;
  await new Promise(r => setTimeout(r, 900));
  const extraMediaCalls = mediaCalls - mediaCallsAfterSwitch;
  const dashboardVisible = !document.getElementById("view-dashboard").classList.contains("hidden");
  const dashRows = document.querySelectorAll("#dashAccountsList .dash-account-row").length;
  api = oldApi; actors = oldActors; actorFilter = oldFilter;
  settings.match = oldMatch || { service:"emby", enabled:true, svcs:{} };
  window.open = oldOpen;
  switchView("dashboard");
  return { firstCards, secondCards, thirdCards, moreText1, moreGone: !more3, listQuery: listCall ? listCall.path : "",
    firstImg, firstFacts, firstCount, openedFromPic, pendingCount: pendingSignals.length, aborted, switchMs,
    extraMediaCalls, dashboardVisible, dashRows };
})()
'@
    awaitPromise = $true
    returnByValue = $true
}
$actorUiState = $actorUiEval.result.result.value
Write-Output ("actorUi=" + ($actorUiState | ConvertTo-Json -Compress))
if ([int]$actorUiState.firstCards -ne 36 -or [int]$actorUiState.secondCards -ne 72 -or [int]$actorUiState.thirdCards -ne 80 -or -not $actorUiState.moreGone) { $failures += "actor-list-pagination" }
if ([string]$actorUiState.listQuery -notmatch "limit=36" -or [string]$actorUiState.listQuery -notmatch "offset=0") { $failures += "actor-list-page-request" }
if (-not $actorUiState.firstImg -or [string]$actorUiState.firstFacts -notlike "资料-*" -or [string]$actorUiState.firstCount -notmatch "7") { $failures += "actor-media-hydration" }
if ([string]$actorUiState.openedFromPic -notlike "*item?id=*") { $failures += "actor-avatar-link" }
if (-not $actorUiState.aborted -or [int]$actorUiState.extraMediaCalls -ne 0 -or [double]$actorUiState.switchMs -gt 250 -or -not $actorUiState.dashboardVisible) { $failures += "actor-switch-nonblocking" }
if ([int]$actorUiState.dashRows -lt 1) { $failures += "dashboard-accounts-render" }

if ($failures.Count -gt 0) {
    throw ("UI LAYOUT FAILED: " + ($failures -join ", "))
}
Write-Output "UI LAYOUT OK"

Send-Cdp "Browser.close" @{} | Out-Null
