# Windows Server 守护看门狗脚本：进程异常退出自动 10 秒后拉起（配合开机自启与断点自动恢复）
param(
    [int]$Port = 18080,
    [string]$DataDir = "",
    [string]$Xmx = "4g"
)

$ErrorActionPreference = "Continue"
$AppHome = Split-Path -Parent $PSScriptRoot
Set-Location $AppHome

if ([string]::IsNullOrWhiteSpace($DataDir)) {
    $DataDir = Join-Path $AppHome "data"
}
$LogDir = Join-Path $AppHome "logs"
New-Item -ItemType Directory -Force -Path $DataDir, $LogDir | Out-Null

$MainJar = Join-Path $AppHome "target\flink-cdc-pipeline-connector-dameng-3.7.0-SNAPSHOT.jar"
$RuntimeJar = Join-Path $AppHome "target\runtime-libs\flink-cdc-runtime-3.7.0-2.2.jar"
$Cp = "$MainJar;$RuntimeJar;$AppHome\target\runtime-libs\*"
$WatchdogLog = Join-Path $LogDir "watchdog.log"

$env:CDC_AUTO_RESUME_ON_BOOT = "true"

while ($true) {
    $ts = Get-Date -Format "yyyy-MM-dd HH:mm:ss"
    Add-Content -Path $WatchdogLog -Value "[$ts] Starting DataSyncPilot (port=$Port, dataDir=$DataDir, Xmx=$Xmx)"
    $proc = Start-Process -FilePath "java" -ArgumentList @(
        "-Xmx$Xmx",
        "-XX:+UseG1GC",
        "-Dfile.encoding=UTF-8",
        "-Duser.timezone=Asia/Shanghai",
        "-cp", $Cp,
        "com.dm8.cdc.app.DamengToStarRocksApp",
        "--web", "--port", "$Port", "--data-dir", $DataDir
    ) -NoNewWindow -PassThru -RedirectStandardOutput (Join-Path $LogDir "stdout.log") -RedirectStandardError (Join-Path $LogDir "stderr.log")
    $proc.WaitForExit()
    $code = $proc.ExitCode
    $ts2 = Get-Date -Format "yyyy-MM-dd HH:mm:ss"
    Add-Content -Path $WatchdogLog -Value "[$ts2] DataSyncPilot exited with code $code; restarting in 10 seconds..."
    Start-Sleep -Seconds 10
}
