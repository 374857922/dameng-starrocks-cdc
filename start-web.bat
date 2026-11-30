@echo off
chcp 65001 >nul
cd /d "%~dp0"
set PORT=18080
if not "%1"=="" set PORT=%1
if not exist "target\runtime-libs" (
    echo [INFO] 首次启动，正在准备依赖包...
    where mvn >nul 2>&1
    if errorlevel 1 (
        echo [ERROR] Maven not found. Build with mvn -B -ntp verify or deploy a prebuilt package.
        exit /b 1
    )
    call mvn -B -ntp verify
    if errorlevel 1 exit /b 1
)
echo [INFO] 启动 DataSyncPilot 多源异构实时数据同步平台 (http://localhost:%PORT%)...
java -Xmx2g -cp "target\flink-cdc-pipeline-connector-dameng-3.7.0-SNAPSHOT.jar;target\runtime-libs\flink-cdc-flink2-compat-3.7.0-2.2.jar;target\runtime-libs\flink-cdc-runtime-3.7.0-2.2.jar;target\runtime-libs\*" com.dm8.cdc.app.DamengToStarRocksApp --web --port %PORT%
