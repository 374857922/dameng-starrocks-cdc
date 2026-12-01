@echo off
chcp 65001 >nul
setlocal
cd /d "%~dp0.."
set APP_HOME=%cd%
set TASK_NAME=DataSyncPilot-AutoStart
set PORT=18080
if not "%1"=="" set PORT=%1

if /I "%1"=="--uninstall" (
    schtasks /Delete /TN "%TASK_NAME%" /F
    echo [OK] 已移除 Windows 开机自启任务 %TASK_NAME%
    exit /b 0
)

echo [INFO] 正在注册 Windows 开机自启守护任务 %TASK_NAME% (端口: %PORT%)...
schtasks /Create /TN "%TASK_NAME%" /SC ONSTART /RU SYSTEM /RL HIGHEST /F ^
  /TR "powershell.exe -NoProfile -ExecutionPolicy Bypass -WindowStyle Hidden -File \"%APP_HOME%\deploy\run-service-watchdog.ps1\" -Port %PORT%"
if errorlevel 1 (
    echo [ERROR] 注册失败，请右键「以管理员身份运行」此脚本。
    exit /b 1
)

echo [OK] 注册成功！服务器重启后将自动后台拉起平台并从 Checkpoint 恢复运行中的同步任务。
echo [INFO] 立即启动任务：schtasks /Run /TN "%TASK_NAME%"
echo [INFO] 卸载自启任务：deploy\install-windows-service.bat --uninstall
endlocal
