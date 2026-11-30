@echo off
chcp 65001 >nul
cd /d "%~dp0"
set YAML=config\dameng-to-starrocks.yaml
if not "%~1"=="" set YAML=%~1
for %%F in ("%YAML%") do set CHECKPOINT_DIR=data\cli-checkpoints\%%~nF
if not "%~2"=="" set CHECKPOINT_DIR=%~2
echo [INFO] 以命令行 YAML 模式启动 Flink CDC 3.7.0 Pipeline: %YAML%
echo [INFO] 检查点目录: %CHECKPOINT_DIR%（存在完成的检查点时从中恢复；修改源、表或路由后请换目录或删除该目录）
java -Xmx2g -cp "target\flink-cdc-pipeline-connector-dameng-3.7.0-SNAPSHOT.jar;target\runtime-libs\flink-cdc-flink2-compat-3.7.0-2.2.jar;target\runtime-libs\flink-cdc-runtime-3.7.0-2.2.jar;target\runtime-libs\*" com.dm8.cdc.app.DamengToStarRocksApp --yaml "%YAML%" --checkpoint-dir "%CHECKPOINT_DIR%"
