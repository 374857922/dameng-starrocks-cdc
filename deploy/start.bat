@echo off
setlocal
chcp 65001 >nul
cd /d "%~dp0.."
set "FLAG=--web"
set "PORT=18080"
set "DATA=data"
if /i "%~1"=="worker" (
  set "FLAG=--worker"
  set "PORT=18081"
  set "DATA=worker-data"
) else if not "%~1"=="" if /i not "%~1"=="master" if /i not "%~1"=="standalone" (
  echo Usage: start.bat [standalone^|master^|worker] [port] [data-dir]
  exit /b 2
)
if not "%~2"=="" set "PORT=%~2"
if not "%~3"=="" set "DATA=%~3"
if not defined CDC_JVM_HEAP set "CDC_JVM_HEAP=2g"
if not exist "target\runtime-libs" (
  echo Deploy the complete Maven-built runtime bundle first.
  exit /b 1
)
java -Xmx%CDC_JVM_HEAP% -cp "target\flink-cdc-pipeline-connector-dameng-3.7.0-SNAPSHOT.jar;target\runtime-libs\flink-cdc-flink2-compat-3.7.0-2.2.jar;target\runtime-libs\flink-cdc-runtime-3.7.0-2.2.jar;target\runtime-libs\*" com.dm8.cdc.app.DamengToStarRocksApp %FLAG% --port "%PORT%" --data-dir "%DATA%"
exit /b %errorlevel%
