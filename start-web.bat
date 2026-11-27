@echo off
chcp 65001 >nul
cd /d "%~dp0"
set PORT=18080
if not "%1"=="" set PORT=%1
if not exist "target\runtime-libs" (
    echo [INFO] 首次启动，正在准备依赖包...
    call "C:\Users\lichao\.m2\wrapper\dists\apache-maven-3.9.16\56ba1f9f\bin\mvn.cmd" -s maven-settings.xml package -DskipTests
)
echo [INFO] 启动 Flink CDC 3.7.0 达梦8 -^> StarRocks 可视化同步平台 (http://localhost:%PORT%)...
java -Xmx2g -cp "target\flink-cdc-pipeline-connector-dameng-3.7.0-SNAPSHOT.jar;target\runtime-libs\flink-cdc-runtime-3.7.0-2.2.jar;target\runtime-libs\*" com.dm8.cdc.app.DamengToStarRocksApp --web --port %PORT%
