@echo off
cd /d "%~dp0"
powershell.exe -NoProfile -File "%~dp0manage.ps1" -Action uninstall
pause
