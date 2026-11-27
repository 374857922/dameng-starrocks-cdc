@echo off
chcp 65001 >nul
cd /d "%~dp0"
set YAML=config\dameng-to-starrocks.yaml
if not "%1"=="" set YAML=%1
echo [INFO] 以命令行 YAML 模式启动 Flink CDC 3.7.0 Pipeline: %YAML%
java -Xmx2g -cp "target\flink-cdc-pipeline-connector-dameng-3.7.0-SNAPSHOT.jar;target\runtime-libs\flink-cdc-runtime-3.7.0-2.2.jar;target\runtime-libs\*" com.dm8.cdc.app.DamengToStarRocksApp --yaml "%YAML%"
