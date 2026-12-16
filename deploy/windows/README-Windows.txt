DataSyncPilot Windows x64 离线部署

1. 解压到独立 NTFS 目录（例如 D:\datasyncpilot）。
2. 双击 start.bat，输入至少 12 位的独立管理员密码。浏览器访问 http://127.0.0.1:18080，admin 登录。
3. JDK 17 已内置，无需安装 Java、Maven、Python 或 Docker。数据源、目标数据库须可达。
4. 完整授权包包含达梦和金仓 CDC 两个原始连接器，均校验 Git blob 哈希。公开基础包不含受限连接器；授权用户可放入 target\vendor。
5. windows-settings.json 可调整内存、端口、监听地址。默认仅本机访问；远程管理建议 HTTPS 反代和防火墙限制。
6. 日常停止先在 Web 界面停止同步任务并确认检查点，再用 Ctrl+C 停止前台；后台 stop.bat/restart.bat 需要输入 STOP，属于可能非优雅的进程终止。
7. 可选管理员运行 install-service.bat 注册系统启动计划任务（不是 SCM 服务）；先完成管理员初始化并停止前台，限制安装目录写权限为受信管理员和 SYSTEM。日志在 logs。stop.bat 禁用计划任务，restart.bat 重新启用，uninstall-service.bat 移除计划任务。遵守 PowerShell 执行策略，必要时由管理员审核并解除下载文件阻止。
8. 备份整个 data 及外置检查点，升级前停止平台并验证恢复兼容性。不要让多实例共享一个 data 目录。
9. 构建授权内网完整包：mvn -B -ntp clean verify；python deploy/package-windows.py --jdk "D:\Java\jdk-17" --include-vendor。请勿向未获授权的第三方分发厂商连接器。
