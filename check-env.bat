@echo off
chcp 65001 >nul
cd /d "%~dp0"
java -cp "target\classes;target\runtime-libs\*" com.dm8.cdc.app.DamengToStarRocksApp --check %*
