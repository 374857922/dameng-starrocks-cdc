param([ValidateSet('start','background','status','install','uninstall','stop','restart')][string]$Action='start')
$ErrorActionPreference='Stop'
$homeDir=$PSScriptRoot
Set-Location -LiteralPath $homeDir
$java=Join-Path $homeDir 'jre\bin\java.exe'
$data=Join-Path $homeDir 'data'
$logs=Join-Path $homeDir 'logs'
$port=18080
$heap='4g'
$bind='127.0.0.1'
$settings=Join-Path $homeDir 'windows-settings.json'
if (Test-Path -LiteralPath $settings) {
    $cfg=Get-Content -Raw -LiteralPath $settings | ConvertFrom-Json
    if ($cfg.port) {$port=[int]$cfg.port}
    if ($cfg.heap) {$heap=[string]$cfg.heap}
    if ($cfg.bind) {$bind=[string]$cfg.bind}
}
if ($port -lt 1 -or $port -gt 65535 -or $heap -notmatch '^[1-9][0-9]*[mg]$') {throw 'Invalid port or heap'}
if ($bind -notin @('127.0.0.1','0.0.0.0')) {throw 'Invalid bind address'}
$task='DataSyncPilot-Windows-'+([BitConverter]::ToString([Security.Cryptography.SHA256]::Create().ComputeHash([Text.Encoding]::UTF8.GetBytes($homeDir.ToLowerInvariant()))).Replace('-','').Substring(0,12))
$main='com.dm8.cdc.app.DamengToStarRocksApp'
$cp='target\flink-cdc-pipeline-connector-dameng-3.7.0-SNAPSHOT.jar;target\runtime-libs\flink-cdc-flink2-compat-3.7.0-2.2.jar;target\runtime-libs\flink-cdc-runtime-3.7.0-2.2.jar;target\runtime-libs\*'
function Get-OwnJava {
    @(Get-CimInstance Win32_Process -Filter "Name='java.exe'" | Where-Object {
        $_.ExecutablePath -eq $java -and $_.CommandLine -like "*$main*"
    })
}
function Stop-OwnTask {
    $t=Get-ScheduledTask -TaskName $task -ErrorAction SilentlyContinue
    if ($t) {Disable-ScheduledTask -TaskName $task | Out-Null; Stop-ScheduledTask -TaskName $task}
    foreach ($proc in (Get-OwnJava)) {
        $current=Get-CimInstance Win32_Process -Filter "ProcessId=$($proc.ProcessId)"
        if ($current -and $current.ExecutablePath -eq $java -and $current.CommandLine -like "*$main*" -and $current.CreationDate -eq $proc.CreationDate) {
            Stop-Process -Id $proc.ProcessId -Force
        }
    }
}
if ($Action -eq 'status') {
    Get-OwnJava | Select-Object ProcessId,ExecutablePath
    try {Invoke-RestMethod -Uri "http://127.0.0.1:$port/api/health" -TimeoutSec 3 | ConvertTo-Json -Depth 5}
    catch {Write-Host 'Health endpoint unavailable';exit 1}
    exit 0
}
if ($Action -in @('stop','restart','uninstall')) {
    Write-Warning 'Stop all sync jobs in the console and verify checkpoints first. Task termination may be abrupt.'
    if ((Read-Host 'Type STOP to continue') -cne 'STOP') {exit 1}
    Stop-OwnTask
    if ($Action -eq 'uninstall') {
        Unregister-ScheduledTask -TaskName $task -Confirm:$false -ErrorAction SilentlyContinue
    } elseif ($Action -eq 'restart') {
        if (Get-ScheduledTask -TaskName $task -ErrorAction SilentlyContinue) {
            Enable-ScheduledTask -TaskName $task | Out-Null
            Start-ScheduledTask -TaskName $task
        } else {& $PSCommandPath -Action start}
    }
    exit 0
}
if ($Action -eq 'install') {
    if (!(Test-Path -LiteralPath (Join-Path $data 'platform-store.json'))) {throw 'Run start.bat and initialize admin first'}
    if (Get-OwnJava) {throw 'Stop the foreground instance first'}
    Write-Warning 'SYSTEM runs this installation: restrict write access to the entire install directory to trusted administrators and SYSTEM before continuing.'
    if ((Read-Host 'Type INSTALL after verifying directory ACLs') -cne 'INSTALL') {exit 1}
    $exe=Join-Path $PSHOME 'powershell.exe'
    $a=New-ScheduledTaskAction -Execute $exe -Argument ('-NoProfile -File "'+$PSCommandPath+'" -Action background') -WorkingDirectory $homeDir
    $s=New-ScheduledTaskSettingsSet -ExecutionTimeLimit ([TimeSpan]::Zero) -RestartCount 3 -RestartInterval (New-TimeSpan -Minutes 1) -MultipleInstances IgnoreNew -StartWhenAvailable
    $tr=New-ScheduledTaskTrigger -AtStartup
    Register-ScheduledTask -TaskName $task -Action $a -Trigger $tr -Settings $s -User SYSTEM -RunLevel Highest -Force | Out-Null
    Start-ScheduledTask -TaskName $task
    Write-Host "Registered scheduled startup task: $task"
    exit 0
}
if (!(Test-Path -LiteralPath $java)) {throw 'Bundled Java missing'}
if (Get-OwnJava) {throw 'This installation is already running'}
New-Item -ItemType Directory -Force -Path $data,$logs | Out-Null
$env:CDC_WEB_BIND=$bind
$env:CDC_AUTO_RESUME_ON_BOOT='true'
if (!(Test-Path -LiteralPath (Join-Path $data 'platform-store.json')) -and !$env:CDC_ADMIN_INITIAL_PASSWORD) {
    if ($Action -eq 'background') {throw 'Initialize admin interactively first'}
    $secret=Read-Host 'Initial admin password (at least 12 characters)' -AsSecureString
    $env:CDC_ADMIN_INITIAL_PASSWORD=[System.Net.NetworkCredential]::new('', $secret).Password
    if ($env:CDC_ADMIN_INITIAL_PASSWORD.Length -lt 12) {throw 'Password too short'}
}
try {
    $jargs=@("-Xmx$heap",'-Dfile.encoding=UTF-8','-cp',$cp,$main,'--web','--port',"$port",'--data-dir','data')
    if ($Action -eq 'background') {
        & $java @jargs >> (Join-Path $logs 'stdout.log') 2>> (Join-Path $logs 'stderr.log')
    } else {
        Write-Host "Open http://127.0.0.1:$port ; Ctrl+C to stop"
        & $java @jargs
    }
    exit $LASTEXITCODE
} finally {
    Remove-Item Env:CDC_ADMIN_INITIAL_PASSWORD -ErrorAction SilentlyContinue
}
