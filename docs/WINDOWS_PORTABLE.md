# Windows x64 绿色部署包

构建机：JDK 17（Windows x64）、Maven 3.8+、Python 3。

```cmd
mvn -B -ntp clean verify
python deploy\package-windows.py --jdk "%JAVA_HOME%" --include-vendor
```

完整授权包：target/dist/datasyncpilot-windows-x64-full.zip 和 SHA256 文件。
达梦及金仓的两个原版 JAR 取自 target/vendor，并校验原始 Git blob 哈希；缺少任意一个即拒绝构建。依据 vendor/README.md，只用于授权内网分发，公开 Release 不附带受限 JAR。基础包去掉 --include-vendor 参数即可。

部署时校验 SHA256、解压、双击 start.bat，按 README-Windows.txt 初始化 admin。部署不需要联网或预装 Java。默认本机访问，内存 4g。可选计划任务自启，不是真正的 SCM 服务；停止前先停止任务并完成检查点。未完成生产级 CDC 实库验收前视为 beta。发布工作流在 Windows 构建、验证解压包健康接口后创建预发布 tag。
