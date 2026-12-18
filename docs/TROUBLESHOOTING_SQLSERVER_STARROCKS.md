# SQL Server 2012 → StarRocks 与离线 Docker 部署踩坑记录

本文档汇总实际政务内网（离线 Docker 部署、SQL Server 2012 中英文环境、StarRocks 集群）联调与上线验证过程中遇到的典型故障、根因定位与标准化解决步骤。

---

## 1. SQL Server 2012 启动同步报 `SQL Server Agent is not running`

### 现象
源库 `SQL Server Agent` 实际处于运行中，但启动 CDC 同步任务时抛出：
```text
ValidationException: SQL Server Agent is not running. Please start SQL Server Agent before creating the SQL Server pipeline.
```
实库查询 `SELECT servicename, startup_type_desc, status_desc FROM sys.dm_server_services` 返回中英文混合结果：
```text
SQL Server (SQL2012)                            Automatic  Running
SQL Server 代理 (SQL2012)                       Automatic  Running
SQL Full-text Filter Daemon Launcher (SQL2012)  Manual     Running
```

### 根因
Apache Flink CDC 3.7.0（`flink-cdc-pipeline-connector-sqlserver`）内置 `SqlServerSchemaUtils.validateSqlServerAgentRunning` 写死了英文条件：
- `WHERE servicename LIKE 'SQL Server Agent (%'`（无法匹配中文 `SQL Server 代理 (...)`）；
- `!"Running".equalsIgnoreCase(status_desc)`（无法匹配中文状态文本 `正在运行`）。

### 解决方案
- 平台已在 `org.apache.flink.cdc.connectors.sqlserver.utils.SqlServerSchemaUtils` 中覆写 `validateSqlServerAgentRunning`，统一改为查询 `servicename, filename, status, status_desc`：
  - 同时识别 `SQL Server Agent`、`SQL Server 代理`、`SQL Server 代理程式`、`SQLSERVERAGENT` 以及 Windows `filename` 中的 `SQLAGENT.EXE`（兼容带 `-i <INSTANCE>` 启动参数）；
  - 优先按 Windows SCM 全语言通用数值 `status == 4` 判定运行态，并兜底兼容 `Running` / `正在运行` / `執行中`。
- 升级至包含提交 `0f963a1` 及之后的镜像或替换主 JAR 即可。

---

## 2. Java 21 连接老 SQL Server 2012 报 SSL `unexpected_message`

### 现象
即使数据源已配置 `encrypt=false;trustServerCertificate=true`，测试连接仍报错：
```text
The driver could not establish a secure connection to SQL Server by using Secure Sockets Layer (SSL) encryption.
Error: "(unexpected_message) SQL Server did not return a response. The connection has been closed."
```

### 根因
1. SQL Server 在登录握手阶段默认仍会通过 TLS 加密传输登录凭据；
2. 老版本 **SQL Server 2012**（如 `11.00.7001`）通常仅支持 **TLS 1.0** 及 `TLS_RSA_*` + SHA-1 自签证书；
3. 容器运行环境为 **JDK 21**，默认同时存在两处限制：
   - 客户端默认发起 **TLS 1.3** ClientHello，老 SQL Server 2012 的 SChannel 无法解析扩展会直接断开连接；
   - `java.security` 中 `jdk.tls.disabledAlgorithms` 禁用了 `TLSv1`、`TLSv1.1`、`3DES_EDE_CBC`、`TLS_RSA_*` 和 `rsa_pkcs1_sha1 usage HandshakeSignature`。

### 解决方案（镜像已内置，一键开启，仅限内网老库）
最新镜像已内置 `/opt/datasyncpilot/deploy/legacy.security`，只需在 `master.env`（或 `docker-compose.yaml`）中开启一个环境变量即可，无需手工挂载文件或配置 `JAVA_TOOL_OPTIONS`：
```env
CDC_ALLOW_LEGACY_TLS=true
```
（默认 `false`，保持 JDK 21 默认安全策略不受影响。）

若使用旧版镜像且暂不升级，也可在宿主机创建 `/opt/datasyncpilot/legacy.security`（权限 `644`），**禁用 `TLSv1.3`** 并放开 `TLSv1` / `TLS_RSA_*` / `rsa_pkcs1_sha1`（保留 `TLSv1.2` 供现代库使用）：
```properties
jdk.tls.disabledAlgorithms=SSLv3, TLSv1.3, DTLSv1.0, RC4, DES, \
    MD5withRSA, DH keySize < 1024, EC keySize < 224, anon, NULL, \
    ECDH, ecdsa_sha1 usage HandshakeSignature, dsa_sha1 usage HandshakeSignature
```
在 Docker Compose 中挂载并通过 `JAVA_TOOL_OPTIONS` 生效：
```yaml
environment:
  JAVA_TOOL_OPTIONS: "-Djava.security.properties=/tmp/legacy.security"
volumes:
  - /opt/datasyncpilot/legacy.security:/tmp/legacy.security:ro
```
> 注意：`JAVA_TOOL_OPTIONS` 中不要把 `TLSv1.3` 加进 `-Djdk.tls.client.protocols`，否则仍会优先发 TLS 1.3 握手包触发断连。

---

## 3. 离线 `core` 精简版容器热替换主 JAR 报 `ClassNotFoundException`

### 现象
在离线服务器上直接用完整版编译出的 `flink-cdc-pipeline-connector-dameng-3.7.0-SNAPSHOT.jar` 覆盖 `core` 精简版容器内主 JAR 后，启动任务报错：
```text
ClassNotFoundException: org.apache.flink.cdc.connectors.tidb.TiKVSnapshotEventDeserializationSchema
```

### 根因
- `core` 精简版镜像移除了 TiDB / Db2 / Vitess 等非核心连接器 JAR，构建镜像时由 `deploy/prepare-image-variant.py` 裁剪主 JAR 内 `META-INF/services/org.apache.flink.cdc.common.factories.Factory` 中对应的 4 个 SPI 注册项；
- 直接覆盖未裁剪的完整版 JAR 会重新引入 `TiDbCdcSourceFactory` 注册，导致 Flink CDC SPI 扫描实例化时缺类。

### 解决方案
1. 离线热替换 `core` 镜像主 JAR 前，必须剔除 `META-INF/services/org.apache.flink.cdc.common.factories.Factory` 中的以下 4 行：
   - `com.dm8.cdc.flinksource.Db2CdcSourceFactory`
   - `com.dm8.cdc.flinksource.TiDbCdcSourceFactory`
   - `com.dm8.cdc.flinksource.VitessCdcSourceFactory`
   - `com.dm8.cdc.tidb.TiDbPipelineSourceFactory`
2. 宿主机传上去的 JAR 务必执行 `chmod 644`，因为容器以非 root 用户 `UID 10001` 运行，若文件权限为 `0700` 会导致容器无法读取 JAR。

---

## 4. StarRocks 写入报 `Connect to <BE_IP>:8040 failed: Connection refused`

### 现象
源库校验与数据抓取均正常，但任务反复重启并最终达到自动重启上限（10 次），日志显示：
```text
com.starrocks.streamload.shade.org.apache.http.conn.HttpHostConnectException:
Connect to <BE_IP>:8040 failed: Connection refused
  at com.starrocks.data.load.stream.DefaultStreamLoader.sendToSR(...)
```

### 根因
StarRocks Stream Load 写入流程为：客户端连接 **FE HTTP 端口（`8030`）** → FE 返回 HTTP 307 重定向到集群中的 **BE HTTP 端口（`8040`）**。以下任一情况都会导致 `Connection refused`：
- FE 元数据中残留了已宕机/未使用的 BE 节点（如 FE 所在机器曾顺带注册过 BE 后已停止）；
- StarRocks BE 容器未映射 `8040:8040` 端口或防火墙未放行 `8040`。

### 解决方案
1. 平台数据源 `loadUrl` **保持填写 FE 地址**（如 `http://<FE_IP>:8030`，多 FE 用 `;` 分隔），不要直填 BE；
2. 连 StarRocks FE（`9030`）执行 `SHOW BACKENDS\G`，检查所有 BE 的 `Alive` 状态和 `HttpPort`：
   - 需要继续使用该节点：拉起对应 BE 服务，并确认 `curl http://<BE_IP>:8040/api/health` 可通；
   - 不再使用该异常 BE：确认其余 BE 副本健康后执行 `ALTER SYSTEM DROP BACKEND "<BE_IP>:9050";`（有单副本数据时先 `DECOMMISSION`）。

---

## 5. 目标表已存在但缺字段是否会自动补充？

- **启动前已存在的目标表缺少字段**：**不会**自动 `ALTER TABLE ADD COLUMN`。实时 CDC 建表走 `CREATE TABLE IF NOT EXISTS`（表已存在直接跳过），无日志批同步也会在预检阶段报错拦截。需在启动前手动补齐缺失列，或删除空表交由平台自动建表。
- **同步运行期间源库新增列**：开启任务「Schema 演化」（`schema.change.behavior: evolve`）后，捕获到 `AddColumnEvent` 会自动在 StarRocks / JDBC 目标表执行加列。

---

## 6. 1500 万级大表实时同步与老 Flink 2.0 平滑迁移建议

1. **检查点数量看起来很多是否正常**：
   - 默认每 10 秒触发一次 `EXACTLY_ONCE` 检查点（`CDC_CHECKPOINT_INTERVAL_MS` 可配 `1000` ~ `300000`），但磁盘仅保留最近 **3 个**已完成检查点（`MAX_RETAINED_CHECKPOINTS = 3`），不会撑爆磁盘；
   - 写 StarRocks 或大表场景建议将 `CDC_CHECKPOINT_INTERVAL_MS` 调至 `30000` ~ `60000`（30~60 秒），并将容器 `CDC_JVM_HEAP` 从默认 `2g` 调至 `4g`，降低 StarRocks Compaction 压力并防止全量分片期 OOM。
2. **老 Flink 2.0 集群与新平台能否共用检查点 / 双读 CDC 日志**：
   - **不要**复用老 Flink 2.0 的 Checkpoint 目录或把本平台（Flink 2.2.0）作业提交到老 Flink 2.0 集群；
   - **可以安全双跑**：SQL Server CDC 的 `cdc.*_CT` 变更表与 MySQL Binlog 均支持多个独立下游只读消费（PostgreSQL 需使用不同 `slot.name`，测试完及时删槽）；
   - 生产大表推荐**业务低峰期 + 并行度 1~2 + 写入 StarRocks 影子表**连续双跑 7~14 天，结合 `docker stats`、`/metrics` 与平台「数据对账」确认零重启、内存平稳、数据 100% 一致后再切换下线老任务。
