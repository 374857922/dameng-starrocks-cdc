# Apache Flink CDC 3.7.0 多源异构实时数据同步平台

基于最新 **Apache Flink CDC 3.7.0 (`3.7.0-2.2`)** + **Apache Flink 2.2.0** 构建的多源异构实时同步平台，支持 **达梦 8 (DM8)、MySQL、PostgreSQL、SQL Server、人大金仓 KingbaseES (V8/V9)** 互为源库与目标库，以及 **StarRocks** 实时数仓写入，兼具 **标准 SPI 连接器复用性** 与 **可视化 Web 控制台易用性**。

---

## 数据库支持矩阵

| 数据库 | 作为源库 (Source) | 作为目标库 (Sink) | CDC / 写入机制 |
|---|---|---|---|
| **达梦 8 (DM8)** | ✅ `type: dameng`（自研标准 SPI） | ✅ `type: jdbc` (`dialect: dameng`) | `DBMS_LOGMNR` + `V$ARCHIVED_LOG` / `MERGE INTO` |
| **MySQL** | ✅ `type: mysql`（Flink CDC 3.7.0 官方） | ✅ `type: jdbc` (`dialect: mysql`) | Binlog ROW / `ON DUPLICATE KEY UPDATE` |
| **PostgreSQL** | ✅ `type: postgres`（Flink CDC 3.7.0 官方） | ✅ `type: jdbc` (`dialect: postgres`) | Logical Replication (`pgoutput`) / `ON CONFLICT DO UPDATE` |
| **SQL Server** | ✅ `type: sqlserver`（Flink CDC 3.7.0 官方） | ✅ `type: jdbc` (`dialect: sqlserver`) | `sp_cdc_enable_db` / `MERGE INTO` |
| **人大金仓 KingbaseES** | ✅ `type: kingbase`（自研标准 SPI） | ✅ `type: jdbc` (`dialect: kingbase`) | 逻辑复制槽 `test_decoding` / `ON CONFLICT DO UPDATE` |
| **StarRocks** | — | ✅ `type: starrocks`（Flink CDC 3.7.0 官方） | 自动建主键表 + Stream Load 实时写入 |

---

## 核心功能

1. **多源异构全量 + 实时增量 + DDL Schema 演进**：
   - 全量一致快照、实时 `INSERT` / `UPDATE` / `DELETE`、自动建表、DDL 加删改列同步与 Checkpoint 断点续传。
   - 打包产物 `target/flink-cdc-pipeline-connector-dameng-3.7.0-SNAPSHOT-connector.jar` 注册了 `dameng`、`kingbase`、`jdbc` 三个标准 Flink CDC 3.7.0 SPI 工厂，可直接投入官方 `flink-cdc-3.7.0/lib/` 集群复用。
2. **可视化 Web 管理控制台（`http://localhost:18080`）**：
   - **用户认证与安全**：PBKDF2 加盐密码哈希 + Bearer Token 鉴权、修改密码、多用户角色管理（默认管理员：`admin` / `Admin@2026`）。
   - **全库种 CDC/Binlog 参数体检**：一键体检达梦 `ARCH_MODE`/`RLOG_APPEND_LOGIC`/`DBMS_LOGMNR`、MySQL `log_bin`/`binlog_format=ROW`、PostgreSQL & 人大金仓 `wal_level=logical`/`max_replication_slots`、SQL Server `is_cdc_enabled`/Agent、StarRocks FE/BE 及 `8030 -> 127.0.0.1` 重定向陷阱，并给出精确修复 SQL。
   - **动态选表 & 任意源→目标配置**：在线拉取源库表与主键信息、自由选择目标库与 Schema、实时预览/导出标准 Flink CDC 3.7.0 YAML、一键启停与目标表实时数据核验。

---

## 快速启动

```powershell
# 1. 复制并填写示例连接配置，再编译打包
if (!(Test-Path config\dameng-to-starrocks.yaml)) { Copy-Item config\dameng-to-starrocks.example.yaml config\dameng-to-starrocks.yaml }
mvn -DskipTests package

# 2. 启动可视化 Web 管理控制台（默认 http://localhost:18080）
.\start-web.bat

# 3. 命令行 YAML 模式启动
.\run-yaml.bat config\dameng-to-starrocks.yaml
```

本仓库忽略本机连接配置、Maven 私服设置、运行数据和构建输出。首次运行前请复制示例 YAML 并填写源库与目标库连接信息。

## 对账、死信与配置运维

- **对账与补数**：在任务卡片点「对账」，选择源表后可用同步字段限定时间范围。对账报告包含范围内行数、每 10,000 个主键的 SHA-256 校验和和前 500 个差异主键。管理员可对缺失或内容不同的主键局部补数。补数前会重读记录，仅执行插入或更新。目标独有记录会保留。当前支持一对一路由、单列数值主键和显式字段映射。通过其他平台或节点运行的作业需要人工协调停写，在运行中对账时差异也可能由同步延迟造成。
- **字段映射与合并路由**：在任务编辑器选择源表并加载字段。取消勾选可剔除字段，填写目标字段名可重命名。源主键必须保留。把多张分表的目标表设为同一个名称即可生成合并路由。汇聚前应保证各分表的目标字段兼容、目标主键全局唯一。
- **JDBC 死信**：在任务中打开死信选项，或在 JDBC Sink 的 YAML 中设置 `sink.dlq-enabled: true`。确认批次回滚后，写入器会逐条隔离 SQLSTATE 22 数据异常。TaskManager 将记录写到 `CDC_DLQ_DIR` 指定的目录，默认 `data/dlq`。死信保留前后镜像和驱动报错，目录由部署人员控制访问。人工核对目标现状及后续事件后可修正 JSON，用原 JDBC 任务配置重放单条死信。重放要求主键，支持基础标量和二进制字段类型。
- **操作审计**：管理员在系统设置按操作人和时间查询或导出 JSON。日志写入平台数据目录下的 `audit.jsonl`，记录请求时间、操作人、直连 IP、操作对象和 HTTP 结果。部署时可由集中日志服务归档和管理保留期。
- **配置迁移**：管理员在系统设置导出脱敏配置或导入为新配置。文件包含数据源模板和任务，导入时为两者分配新 ID 并保留相互引用。迁移后重新填写目标环境的数据源密码，再启动任务。
- **JDBC Sink 交付语义**：通用 JDBC Sink 直接提交目标库事务，没有参与 Flink checkpoint 的两阶段提交。带主键的 UPSERT 在相同事件顺序下可幂等重放；无主键表在故障恢复后可能出现重复行。Flink checkpoint 的 `EXACTLY_ONCE` 设置本身不等于 JDBC 端到端 exactly-once。

### PowerShell 死信重放示例

先执行 Maven 打包。

```powershell
java -cp "target/classes;target/runtime-libs/flink-core-api-2.2.0.jar;target/runtime-libs/flink-cdc-runtime-3.7.0-2.2.jar;target/runtime-libs/*" com.dm8.cdc.app.DamengToStarRocksApp --replay-dlq corrected.json --yaml config/jdbc-pipeline.yaml
```
