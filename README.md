# DataSyncPilot · 多源异构实时数据同步平台

基于最新 **Apache Flink CDC 3.7.0 (`3.7.0-2.2`)** + **Apache Flink 2.2.0** 构建的多源异构实时同步平台，支持 **达梦 8 (DM8)、MySQL、PostgreSQL、SQL Server、人大金仓 KingbaseES (V8/V9)** 互为源库与目标库，以及 **StarRocks** 实时数仓写入，兼具 **标准 SPI 连接器复用性** 与 **可视化 Web 控制台易用性**。

---

## 近期新增功能

[TiDB 同集群跨库增量同步](docs/TIDB_SQL_INCREMENTAL_SYNC.md) · 单控制器下使用 SQL 账号和专用 `sync_update_time` 列，在已建物理表之间按 Excel 映射同步。无需 PD 或 TiKV 访问权限。物理删除默认只报告。

[TiDB 多表同步架构、开发与使用指南](docs/TIDB_MULTI_TABLE.md) · 一个 Flink 作业采集同库 1～100 张表，按数据中心规范批量改名，支持 Excel 复核和逐表检查点恢复。请使用完整版镜像。

| 功能 | 使用方式与能力 |
|---|---|
| 任务上线与批量启停 | 任务列表支持批量启停、全量启动排队和逐表进度；「更多操作」提供上线体检、启动预检与目标路由冲突检查，任务编辑时可预览配置变更。 |
| 表覆盖与批量配置 | 「表覆盖检查」可找出未同步和重复覆盖的表，预览新表独立接入；任务编辑器可批量配置目标库、表名前缀与主键。 |
| 按表分组与大表隔离 | 基于源库行数估计给出分组建议，可让大表独立运行。每组单独启停和管理采集状态，达梦与金仓直连采集支持快照批次间隔。 |
| 定时对账与单表修复 | 按全表、主键范围或业务时间比对；支持历史报告、选中差异直接补数、单表重同步和已验证批次续跑。StarRocks 支持可选的 Stream Load 批量补数。 |
| 写入死信与结构变化 | 在任务诊断中检索 JDBC 写入死信，对符合条件的记录按源表当前值重放；表结构历史可查看列增删、类型和主键变化。 |
| 同步监控与 SLA | 观察复制槽、WAL、源端日志保留风险、探针延迟与同步趋势；按目标写入新鲜度、对账时效和探针延迟配置关键表 SLA。 |
| API 拉取 | 支持接口认证、字段识别与建表、手动和定时执行、凭据轮换、时间增量与历史补拉、队列管理及脱敏模板迁移。 |
| CSV / Excel 文件接入 | 支持 UTF-8 CSV、XLS 和 XLSX，可选工作表、预览字段映射、后台校验、分批插入或按目标物理主键更新。失败后可下载确认未写入的记录。 |
| Flink 运行诊断 | 在任务详情查看算子吞吐、反压和检查点历史，以及平台可确认的恢复候选。 |
| 运维历史保留 | 可设置对账报告、已处理死信、已完成重同步和趋势数据的保留期限，并手动清理符合条件的历史记录。 |

具体页面入口、适用范围和恢复步骤见[近期新增功能操作手册](docs/CONSOLE_OPERATIONS_MANUAL.md)。

## 数据库支持矩阵

| 数据库 | 作为源库 (Source) | 作为目标库 (Sink) | CDC / 写入机制 |
|---|---|---|---|
| **达梦 8 (DM8)** | ✅ `type: dameng-debezium`（Debezium DM 连接器，隔离进程适配） | ✅ `type: jdbc` (`dialect: dameng`) | Debezium（底层 `DBMS_LOGMNR`）/ `MERGE INTO` |
| **MySQL** | ✅ `type: mysql`（Flink CDC 3.7.0 官方） | ✅ `type: jdbc` (`dialect: mysql`) | Binlog ROW / `ON DUPLICATE KEY UPDATE` |
| **PostgreSQL** | ✅ `type: postgres`（Flink CDC 3.7.0 官方） | ✅ `type: jdbc` (`dialect: postgres`) | Logical Replication (`pgoutput`) / `ON CONFLICT DO UPDATE` |
| **SQL Server** | ✅ `type: sqlserver`（Flink CDC 3.7.0 官方） | ✅ `type: jdbc` (`dialect: sqlserver`) | `sp_cdc_enable_db` / `MERGE INTO` |
| **人大金仓 KingbaseES** | 🧪 `type: kingbase-debezium`（Debezium 金仓连接器，已验证 V8R6） | ✅ `type: jdbc` (`dialect: kingbase`) | 逻辑复制槽 `syslogical_output` / `ON CONFLICT DO UPDATE` |
| **StarRocks** | — | ✅ `type: starrocks`（Flink CDC 3.7.0 官方） | 自动建主键表 + Stream Load 实时写入 |
| **OceanBase（MySQL 租户）** | 联调：MySQL CDC / Binlog Service | ✅ `type: oceanbase`（Flink CDC 3.7.0 官方） | MySQL 协议写入 |
| **TiDB** | ✅ `type: tidb-cdc`（Flink CDC 3.7.0 官方，TiKV 直连）；或 TiCDC + Kafka 全量交接 | ✅ `type: jdbc` (`dialect: tidb`) | TiKV 快照 + 变更流 / MySQL 协议写入 |
| **MariaDB 10.x** | ✅ `type: mysql` | ✅ `type: jdbc` (`dialect: mariadb`) | Binlog ROW / MySQL 协议写入 |
| **IBM Db2** | ✅ `type: db2-cdc`（Flink CDC 3.7.0 官方 Db2 Source） | — | Db2 SQL Replication（ASN 捕获表） |
| **Vitess** | ✅ `type: vitess-cdc`（Flink CDC 3.7.0 官方 Vitess Source） | — | VTGate VStream |
| **Apache Doris** | — | 联调：`type: doris` | Flink CDC Pipeline Sink / Unique Key 表 |
| **Oracle** | ✅ `type: oracle` | — | Flink CDC Oracle / LogMiner |
| **Kafka** | — | ✅ `type: kafka` | CDC 事件发布为 Debezium JSON |
| **Apache Paimon** | — | ✅ `type: paimon`（Flink CDC 3.7.0 官方） | 文件系统或 Hive Metastore Catalog |
| **Apache Iceberg** | — | ✅ `type: iceberg`（Flink CDC 3.7.0 官方） | Hadoop 或 Hive Catalog |
| **Apache Hudi** | — | ✅ `type: hudi`（Flink CDC 3.7.0 官方） | MERGE_ON_READ 表 |
| **Apache Fluss** | — | ✅ `type: fluss`（Flink CDC 3.7.0 官方） | Fluss 主键表 |
| **Elasticsearch 6/7/8** | — | ✅ `type: elasticsearch`（Flink CDC 3.7.0 官方） | 每张表写入一个索引 |
| **阿里云 MaxCompute** | — | ✅ `type: maxcompute`（Flink CDC 3.7.0 官方） | Tunnel 写入 |

Doris 联调环境需设置 `CDC_ENABLE_DORIS=true` 后启动控制台，配置 FE HTTP 地址（如 `127.0.0.1:8030`）与查询端口（默认 9030），并准备 Unique Key 目标表。目标库与 StarRocks 一样通过 MySQL 协议在 FE 上列出和创建（`CREATE DATABASE IF NOT EXISTS`）。远程 Flink 集群需安装对应版本的 Doris Pipeline 连接器。

在控制台新增 Oracle 源时填写 Oracle 服务名（JDBC Service Name）、账号和端口（默认 1521），然后按 Schema 选表。连接测试检查 JDBC 可用性，LogMiner 仍需相应权限和补充日志。

新增 Kafka 目标时填写一个 bootstrap broker 的主机、端口和 Topic。当前控制台支持 PLAINTEXT 连接。任务将选中表的事件发到该 Topic，消息头携带表标识。Kafka 任务使用数据源配置的 Topic，跳过关系库目标表路由和 JDBC 死信配置。端口测试只检查 TCP 可达性。数据库对账暂不覆盖 Oracle 或 Kafka。远程 Flink 集群需部署对应版本的连接器。

### 官方 Flink CDC 源与目标

项目已内置 Flink CDC 3.7.0 文档列出的 Pipeline 连接器和 Flink Source。OceanBase CDC Source 在 3.7.0 中只是 MySQL CDC 之上的 SQL 表工厂，控制台的 OceanBase 源已通过 Binlog Service 使用同一套 MySQL CDC，因此不再单独接入。

| 类型 | 控制台字段 | 限制 |
|---|---|---|
| Db2 源 | 主机、端口（默认 50000）、数据库名、账号密码 | 源表须启用 ASN 捕获，并有主键。启动模式为 `initial` 或 `latest-offset`。不同步 DDL。 |
| Vitess 源 | VTGate MySQL 主机和端口（用于选表）、Keyspace、VTGate gRPC 地址 | 只支持 `latest-offset`，并行度 1，表须属于该 Keyspace 并有主键。不同步 DDL。 |
| TiDB 源（采集方式选「官方 TiDB CDC」） | SQL 主机和端口（用于选表）、PD 地址（多个用逗号分隔） | 每个任务支持同库 1–100 张有主键的表，使用 `initial` 或 `latest-offset`。不同步 DDL。TiDB 目标可[批量生成和导入数据中心映射](docs/CONSOLE_OPERATIONS_MANUAL.md#tidb-直连与数据中心映射)。 |
| Paimon / Iceberg 目标 | 仓库路径；Hive Metastore 主机和端口可留空 | 主机留空时 Paimon 使用 `filesystem`，Iceberg 使用 `hadoop` Catalog；填写后使用 Hive Metastore。 |
| Hudi 目标 | 表根路径 | 写入 MERGE_ON_READ 表。 |
| Fluss 目标 | 主机和端口（默认 9123） | 填写账号后使用 SASL/PLAIN。 |
| Elasticsearch 目标 | 主机和端口（默认 9200）、主版本 6/7/8 | 当前生成 `http://` 地址。 |
| MaxCompute 目标 | Endpoint、项目名、AccessKey ID / Secret | AccessKey Secret 按数据源密码加密存储，导出的 YAML 中脱敏。 |
| OceanBase 目标 | 主机、端口、租户数据库名、账号密码 | 使用官方 OceanBase Sink，不支持 JDBC 死信文件。 |

湖仓、搜索和 MaxCompute 目标没有 JDBC 命名空间：任务的目标库下拉固定为 `ods`（MaxCompute 为 `default`），由连接器自动建库建表。这些目标与 Db2、Vitess、TiDB CDC 源暂不支持数据库对账、补数和目标表预览。连接测试检查 SQL、PD、VTGate gRPC 或服务端口的可达性，认证、权限和仓库写入在作业运行时验证。对象存储凭据请通过 Hadoop/Hive 配置或运行环境提供，控制台不单独保存。

---

## 核心功能

1. **多源异构全量 + 实时增量 + DDL Schema 演进**：
   - 全量一致快照、实时 `INSERT` / `UPDATE` / `DELETE`、自动建表、DDL 加删改列同步与 Checkpoint 断点续传。
   - 打包产物 `target/flink-cdc-pipeline-connector-dameng-3.7.0-SNAPSHOT-connector.jar` 注册了 `dameng-debezium`、`kingbase-debezium`、`jdbc` 等标准 Flink CDC 3.7.0 SPI 工厂。`dameng` 标识仅为旧配置返回作废报错。
2. **可视化 Web 管理控制台（`http://localhost:18080`）**：
   - **用户认证与安全**：PBKDF2 加盐密码哈希 + Bearer Token 鉴权、修改密码、多用户角色管理（管理员 `admin`，首次启动必须设置 `CDC_ADMIN_INITIAL_PASSWORD`，至少 12 位）。
   - **登录防护**：同一账号在同一来源 IP 5 分钟内连续失败 5 次，锁定该账号在该 IP 的登录 5 分钟，其他 IP 仍可登录；同一 IP 5 分钟内累计失败 20 次（不区分账号）锁定该 IP 5 分钟。验证码按 IP 限制为每分钟 30 个、同时有效 5 个，全局有效验证码达到 2000 个时拒绝新请求，不会作废他人的验证码。被限流时接口返回 HTTP 429。来源 IP 取 TCP 直连地址，经反向代理部署时所有请求共用代理 IP 的配额。
   - **全库种 CDC/Binlog 参数体检**：一键体检达梦 `ARCH_MODE`/`RLOG_APPEND_LOGIC`/`DBMS_LOGMNR`、MySQL `log_bin`/`binlog_format=ROW`、PostgreSQL & 人大金仓 `wal_level=logical`/`max_replication_slots`、SQL Server `is_cdc_enabled`/Agent、StarRocks FE/BE 及 `8030 -> 127.0.0.1` 重定向陷阱，并给出精确修复 SQL。
   - **动态选表 & 任意源→目标配置**：在线拉取源库表与主键信息、自由选择目标库与 Schema、实时预览/导出标准 Flink CDC 3.7.0 YAML、一键启停与目标表实时数据核验。

---

## 快速启动

控制台和 Worker 启动无需单独部署元数据库。首次启动需要初始化管理员密码，并提供可写的数据目录。同步任务运行、测试连接、读取表结构和对账时会连接相应的源库或目标库。达梦 → StarRocks 等链路无需额外部署 PostgreSQL。只有在 PostgreSQL 目标任务上启用可选的 `postgresFencing` 时，才需要在该目标库预建租约表。

```powershell
# 1. 复制并填写示例连接配置，再编译打包
if (!(Test-Path config\dameng-to-starrocks.yaml)) { Copy-Item config\dameng-to-starrocks.example.yaml config\dameng-to-starrocks.yaml }
mvn -B -ntp clean verify

# 2. 首次初始化：安全地提供独立强密码（不要将密码提交到 Git）
$env:CDC_ADMIN_INITIAL_PASSWORD = [System.Net.NetworkCredential]::new('', (Read-Host '初始管理员密码' -AsSecureString)).Password
.\start-web.bat
# 启动后可从父 shell 清除初始化环境变量
Remove-Item Env:CDC_ADMIN_INITIAL_PASSWORD -ErrorAction SilentlyContinue

# 3. 命令行 YAML 模式启动（第二个参数可选，为检查点目录，默认 data\cli-checkpoints\<YAML 文件名>）
.\run-yaml.bat config\dameng-to-starrocks.yaml
```

本仓库忽略本机连接配置、Maven 私服设置、运行数据和构建输出。首次运行前请复制示例 YAML 并填写源库与目标库连接信息。

## V0.2 部署与兼容性说明

- 产品名为 DataSyncPilot；为兼容既有脚本与 Flink SPI，暂时保留 Maven artifactId、Java 包名和 connector type。
- 新数据目录拒绝使用固定默认密码；已有用户及数据源凭据不重置。旧版默认密码仍在使用时，必须先通过本机控制台修改，再开放网络监听；反向代理也必须在密码修改后启用。
- 默认监听 127.0.0.1。需要跨主机访问时显式设置 `CDC_WEB_BIND`，并在可信反向代理配置 HTTPS、访问控制及请求限制。
- `CDC_CAPTURE_WORKER_HEAP_MB` 默认 1024，允许 256–32768；按 Worker 数量配置机器容量。Debezium 队列额外配置 64 MiB 字节预算，不能替代整进程 RSS 限制或大字段真实压测。
- 保留检查点不因保存任务配置而删除；启动发现不兼容时拒绝恢复，用户必须还原配置，或由管理员明确重置位点。旧作业文件也不自动移除；监控磁盘容量，确认不再被任何恢复状态引用后再做离线清理。
- JDBC 仍是至少一次/同序幂等语义；默认禁止无主键表。新增 LOB SCN 实验模式、死信隔离停止及禁止无序历史重放。逐事件历史一致性和自动有序死信补偿仍需专项验收。
- CI 使用公开 Maven 依赖运行 Java 17 构建和单元测试；不把 厂商连接器 JAR、数据库密码、私服配置上传为构建产物。真实 DM8/Kingbase 等数据库联调仍需授权测试环境。

## OceanBase 源联调

控制台中使用租户 SQL 地址发现表，再填写该租户的 Binlog 接入地址（`host:port`）。首次联调请启用 `CDC_ENABLE_OCEANBASE=true`，只选择带主键的表。启动模式支持 `initial` 和 `latest-offset`。

任务使用 Flink CDC MySQL Pipeline Source。填入的 Binlog 接入地址必须按部署方式同时提供租户 JDBC 快照访问和 MySQL 复制协议。只有复制端口而无法读取快照的地址不适用于此配置。控制台检查 SQL 登录和接入端口可达性，真实联调仍需验证复制权限、快照及 checkpoint 恢复。仅支持 MySQL 兼容租户。

## TiDB 全量交接与增量联调

在控制台创建 TiDB 源任务草稿并选择有主键的表，另外配置专用 Kafka Topic 数据源。交接 API 仅管理员可调用：

1. 启动 TiCDC 前，调用 `POST /api/tasks/{id}/tidb-handoff/prepare`，提交 `{"tso":"<十进制 TSO>","kafkaDataSourceId":"<数据源 ID>"}`。平台检查 Topic 为全新单分区 Topic，并记录集群 ID、Topic ID 和起始 offset。
2. 用同一 TSO 创建 TiCDC Open Protocol 变更流并启动写入，再使用该 TSO 运行 Dumpling 一致性导出。手工将全量导入已映射的目标表后，调用 `POST /api/tasks/{id}/tidb-handoff/confirm`，提交 `{"tso":"<同一 TSO>"}`。平台再次检查 Topic 身份和起始 offset 的保留情况。确认是运维声明，平台尚不核验导入内容或 TiCDC 配置。
3. 修改任务或导入备份后需要重新准备交接。确认后可在联调环境设置 `CDC_ENABLE_TIDB=true` 启动任务。当前支持单分区 Topic、并行度 1，目标可选 StarRocks 或 MySQL。真实全量与恢复验收仍待完成。

TiCDC Open Protocol 中 TINYTEXT/TEXT/MEDIUMTEXT/LONGTEXT（类型码 249–252）的值是 Base64 编码的原始字节，读取器解码后按 UTF-8 写入目标；无效 Base64 或 UTF-8 会让任务报错。BLOB、BINARY、VARBINARY 列尚不支持。同一事务的多条变更共用提交 TSO，读取器只跳过比已交付版本更早的事件，因此同一行在一个事务内的删除再插入、主键互换都会完整交付；恢复后重放同一 TSO 的事务会再次写入，对主键 upsert 目标幂等。

TiDB Source 指标可在 Flink 作业的 Source 子任务中查看：

| 指标 | 含义 |
|---|---|
| `tidbNextOffset` | 下一条待交付的 Kafka offset。整条消息交付后才更新。 |
| `tidbCompletedCheckpointId` / `tidbCompletedCheckpointOffset` | 当前读取器收到完成通知的最近 checkpoint 编号和其中保存的 offset。首次收到通知前为 `-1`。 |
| `tidbDeliveryLag` | Kafka 最近观测到的末尾 offset 与已交付进度之差，包含已拉取但仍在读取器里的消息。未获取位点时为 `-1`。 |
| `tidbResolvedTso` | 已交付的 Resolved TSO。使用字符串保留无符号 64 位精度。 |

## MongoDB 源联调

在控制台选择 MongoDB 数据源并填写副本集成员的地址、端口和数据库名。需要认证时，控制台使用 `admin` 认证库。连接检查确认入口是否为副本集成员，任务编辑器列出该库中可选的普通集合。联调环境在启动控制台前设置 `CDC_ENABLE_MONGODB=true`，任务并行度设为 1。

也可通过 Pipeline YAML 试用。请使用副本集、列出明确的集合名称，并先使用 `pipeline.parallelism: 1` 联调。将以下片段与已有的目标和 Pipeline 配置组合：

```yaml
source:
  type: mongodb
  hosts: "127.0.0.1:27017"
  tables: "app.orders,app.customers"
  scan.startup.mode: initial
```

需要认证时，在实际运行配置中填写 `username`、`password`，并按需配置 `connection.options`，例如 `replicaSet=rs0&authSource=admin`。目标结构为 `_id` 和 `document_json`，其中主键用不同前缀区分字符串和 ObjectId。更新使用回查得到的完整文档后镜像；回查时文档已被删除的更新会跳过并记录 INFO 日志，随后的删除事件会删除目标行。快照与增量恢复状态由官方 MongoDB Source 管理。真实副本集的读写和断点恢复仍需验收。

## 达梦采集方式

- **自研 LogMiner 采集已作废。** 它在实例参数 `LOGMNR_PARSE_LOB=0` 时会把行外 CLOB 的实时增量写成 `OUT_CLOB`，同步状态仍显示成功。`source.type: dameng`、采集方式为 LogMiner 或未填写采集方式的达梦源，在生成 YAML 和启动任务时都会报错。请在控制台编辑数据源并保存为 Debezium，或把自带 YAML 改为 `dameng-debezium`。代码暂时保留，Debezium 链路验收通过后再删除。
- Debezium 模式生成 `source.type: dameng-debezium`。采集在平台启动的独立 JVM 进程中运行，部署时不需要 Bash、JDK 编译器或 Maven。按下方「部署达梦与金仓 Debezium 连接器」放好 JAR 后，设置 `CDC_ENABLE_DM_DEBEZIUM=true` 启动控制台。任务使用内置 Flink、并行度 1，选带主键的源表，目标可选 StarRocks 或 JDBC。
- 达梦连接器 `debezium-connector-dm-1.9.7.Final.jar` 包含 `DMConnector`、LogMiner 流式采集和快照实现。它和 Debezium 1.9.7、Kafka Connect 3.2 依赖只加载在采集进程里，不进入 Flink 的类路径。
- 从 LogMiner 切到 Debezium 前应停止旧任务，并单独验证 Debezium 的起始位置、全量交接和对账。旧 LogMiner checkpoint 不会被 Debezium 沿用。

### 部署达梦与金仓 Debezium 连接器

`mvn package` 同时构建采集进程 `capture-worker/`（独立 Maven 工程，Debezium 1.9.7），输出到平台 JAR 旁的 `target/capture-worker/`（`capture-worker.jar` 和 `lib/`）。Maven 将项目 `vendor/` 中已有的达梦和金仓连接器复制到 `target/vendor/`，由独立采集进程加载。部署时从授权发行包取得所需 JAR，放在平台 JAR 旁的 `vendor/`。`mvn clean` 保留 `target/vendor/`：

| 连接器 | 文件 | Git blob 哈希 |
|---|---|---|
| 达梦 | `debezium-connector-dm-1.9.7.Final.jar` | `8badea63fbe9cfd184e03f6b6ec7f83e16501422` |
| 金仓 | `debezium-connector-kingbase-1.9.7.Final.jar` | `9d2c1dd7f6b6b86ce25dca926212bca3fa97d801` |

任务启动时校验哈希（与 `git hash-object` 相同），不一致或缺失时报错，并给出期望路径。采集进程把 连接器的 `DMConnectorTask`/`KBConnectorTask` 在内存中修补后，从连接器 JAR 优先加载，磁盘上不生成修补后的文件。目录可用环境变量（或同名 Java 系统属性）覆盖：`CDC_CAPTURE_WORKER_DIR`（`-Dcdc.capture.worker.dir`）、`CDC_CONNECTOR_DIR`（`-Dcdc.connector.dir`）。采集进程使用与平台相同的 `java` 可执行文件；`CDC_DM_DEBEZIUM_LOG_LEVEL` 设置达梦连接器日志级别（默认 `info`）。

### Debezium 行外 CLOB / TEXT

达梦或金仓 Debezium → StarRocks 任务默认启用「截断超过 1 MiB 的非主键文本」，可在任务设置中关闭。关闭后遇到超限值会报错。开启后按 UTF-8 字符边界截短目标副本，主键保持原值。对账和补数按同一规则处理源端非主键文本，对账单独显示源端超限行数和按截断规则一致的行数。如果必须完整保存正文，请使用可容纳原文的目标或另存正文并同步引用。

达梦 LogMiner 可能在行变更中返回 `OUT_CLOB` 或 `OUT_BLOB`。只改普通列的 UPDATE 不带未变化的 LOB 正文，达梦 Debezium 连接器会在后镜像中填入 Debezium 占位符 `__debezium_unavailable_value`。采集进程按列类型识别这三种占位符。占位符只出现在前镜像中时（如 DELETE），采集进程去掉这些列，保留主键，不需要回查。后镜像中出现 CLOB/TEXT/BLOB 占位符时，采集默认报错，失败批次不会推进位点。普通字符串列中的同名文本保持原值。

`scan.startup.mode: initial` 的全量快照由连接器执行 `SELECT ... AS OF SCN` 闪回查询，需要实例开启 `ENABLE_FLASHBACK=1`。该参数是动态系统参数，DBA 可在线执行 `SP_SET_PARA_VALUE(1, 'ENABLE_FLASHBACK', 1)`（同时写入内存和 `dm.ini`），无需重启；闪回只覆盖开启之后的版本，回溯窗口由 `UNDO_RETENTION` 决定。未开启时快照失败并反复重启；`latest-offset` 只采集表结构，不受影响。

达梦 Debezium 的 `latest-offset` 检查点只有在包含连接器返回的采集位点时才能恢复。如果停止前尚未记录位点，恢复会报错，不会自动从最新位点开始。请使用包含位点的检查点恢复，或在确认可接受跳过未采集变更后，手动重置同步位点。

全量快照通过 JDBC 读取 CLOB。达梦 Debezium 连接器在 `lob.enabled=false` 时只返回达梦驱动对象内部已加载的部分，行外 CLOB 会被写成空串且不报错。采集进程在内存中修补连接器的 `DMValueConverters`，让快照中的 CLOB 总是完整读取；增量仍保持 `lob.enabled=false`，行外 CLOB 走上文的占位符与回查逻辑。

设置 `CDC_DM_DEBEZIUM_LOB_POLICY` 选择策略：`STRICT`（默认）拒绝不完整后镜像；`SCN_LOOKUP`（实验）要求事件 `source.commit_scn` 为正整数，按 `AS OF SCN` 读取事务提交时的 CLOB，查询失败、位点缺失或行不存在时停止，绝不回退至最新值。须实测 达梦增量事件的提交 SCN 语义、闪回保留窗口、同一事务多次修改以及跨 DDL；不能用于逐版本审计。`LATEST_LOOKUP` 仅读取最新状态；未指定新策略时，旧开关 `CDC_DM_DEBEZIUM_LOB_LOOKUP=true` 仍选择此模式。采集进程使用源连接和主键回查 CLOB/TEXT 正文，每条事件最多回查 4,194,304 个 Java 字符单元。前镜像中缺失的 LOB 正文不会回查，主键保留。回查时源行已不存在，说明流中后面还有它的 DELETE：插入事件直接丢弃，更新事件改为按前镜像删除目标行，采集日志以 WARN 记录表名和主键。超过回查上限或遇到二进制 LOB 后镜像占位符时，任务报错并保留失败批次的位点。

回查只能读取查询时可见的正文。并发更新和重放时，它可能读到更新版本，与同一事件中的其他字段属于不同提交。逐版本审计应保持回查关闭。达梦的实例级 `LOGMNR_PARSE_LOB` 可让 LogMiner 挖掘行外大字段逻辑日志，仍需采集器按事务组装日志片段。参见[达梦 DBMS_LOGMNR 文档](https://eco.dameng.com/document/dm/zh-cn/pm/dbms_logmnr-package)。

StarRocks 自动建表使用的 `VARCHAR(1048576)` 按 UTF-8 字节计量。控制台为 Debezium → StarRocks 任务生成严格导入配置，并在 `source` 中设置 `debezium.string-max-bytes: 1048576`：超过该字节数的字符串值在进入 StarRocks 前报错，错误信息给出表名、列名和主键值，不含正文。该选项默认 `0`，表示不检查；只检查插入和更新后的新值。自带 YAML 时，在 `sink` 中设置 `sink.properties.strict_mode: true` 和 `sink.properties.max_filter_ratio: 0`，并在 `source` 中设置上述选项。参见 [StarRocks VARCHAR 文档](https://docs.starrocks.io/docs/sql-reference/data-types/string-type/VARCHAR/)和 [Stream Load 文档](https://docs.starrocks.io/docs/sql-reference/sql-statements/loading_unloading/STREAM_LOAD/)。

### Debezium 采集进程

- 达梦采集进程连续输出批次，不等待检查点。每个检查点保存屏障之前最后一个完整批次的位点，恢复后从该位点重放，语义为至少一次。管道和读取队列（512 帧、16 MiB）满时采集进程阻塞；采集 JVM 堆限制与 Debezium 队列字节限制独立生效。金仓增量批次使用有界待确认窗口，可在窗口容量内继续采集。Flink 完成检查点后才累计确认已包含的批次，窗口满时等待确认。每批最多 4096 条（`max.batch.size`）。
- 采集进程读入 `connector.properties`（含数据库密码）和 `restore.json` 后立即删除这两个文件。控制台 JVM 退出时控制管道随之关闭，采集进程立即结束并断开源库连接。采集失败时进程以退出码 1 结束。停止任务时，平台结束采集进程及其子进程。读取器启动时，删除临时目录中存在超过 1 小时、且所属 JVM 已退出的 `dm8-capture-*` 目录。
- 表结构历史随每个检查点保存。每张表只保留最新的结构记录，重新快照产生的重复记录会被去掉。历史按检查点中实际占用的 UTF-8 字节计量，默认上限 2 MiB（2097152 字节），可用环境变量 `CDC_DM_DEBEZIUM_SCHEMA_HISTORY_MAX_BYTES` 调整，取值应低于 Flink 检查点存储的状态上限（JobManager 存储默认 5 MiB）。超过上限时任务报错，错误信息给出实际字节数和上限。
- `CDC_DM_DEBEZIUM_ENABLE_LOB`（`lob.enabled`）开关已删除。
- 检查点分片格式升级为第 2 版。旧版本的达梦、金仓 Debezium 检查点无法恢复，需要不带旧检查点重新启动任务。

### Debezium 列类型与表结构变更

- 时间类型按 Debezium 逻辑类型转换：`DATE` 支持按天（`io.debezium.time.Date`）和按毫秒、微秒、纳秒计的时间戳，带时分秒的值会报错；`TIME` 支持 `Time`、`MicroTime` 和 `NanoTime`；`TIMESTAMP`/`DATETIME` 保持本地时间。`TIME WITH TIME ZONE` 映射为字符串，保留原始偏移量（尚未在实例上实测）。
- **不支持 `TIMESTAMP/DATETIME WITH TIME ZONE` 和 `TIMESTAMP WITH LOCAL TIME ZONE`**，含这类列的表在启动任务时直接报错。在 DM8 上实测：`WITH TIME ZONE` 在增量阶段被 达梦 Debezium 连接器当作不带偏移量的 `io.debezium.time.Timestamp` 发送，遇到负偏移量（如 `-05:00`）还会解析失败，Debezium 只记错误日志并把该列置为 `NULL`；`WITH LOCAL TIME ZONE` 被当作 UTC 时刻发送，实际却是数据库时区的本地时间，在 Asia/Shanghai 下整体偏移 8 小时。
- **已知精度损失**（实测）：`TIME(n)` 的小数秒在增量阶段被 达梦 Debezium 连接器丢弃（LogMiner 日志里有完整值），写入后为 `.000000`。平台打包的 StarRocks Sink 会在目标字段支持时保留 `DATETIME`/`TIMESTAMP` 的六位微秒，对账和补数也按该精度处理。采集侧已丢失的小数秒无法通过目标端恢复。
- 启动任务时，若所选表含 `INTERVAL`、`BFILE`、`ROWID` 等 Debezium 链路无法转换的列类型，任务直接报错并列出表名和列名，不会等到第一条数据才失败。
- 达梦 Debezium 连接器在增量阶段遇到 DDL 时只刷新自己的表元数据，**不发送 Debezium 表结构变更事件**（DM8 上 `ALTER TABLE ... ADD COLUMN` 实测）。因此采集进程开启 `column.propagate.source.type`，每条行数据的 schema 都带有各列的源类型、长度和精度；投影层把它和当前表结构比对，生成 Flink CDC 的 `AddColumnEvent`、`DropColumnEvent` 和 `AlterColumnTypeEvent`，并在该行数据之前下发。目标端是否执行由管道的 `schema.change.behavior` 决定。改类型只和已见过的列结构比较，任务启动后的第一条行数据只作为比较基准。`TRUNCATE` 生成 `TruncateTableEvent`。
- 表结构变化只有在 DDL 之后有行数据写入时才同步：只做 DDL、尚无数据变化时，目标端暂不变化。只改注释不产生事件；未采集表的 DDL 被忽略。列改名表现为删列加列，新列只含改名之后写入的值。删除主键列或新增不支持类型的列会报错，错误中带表名，需要手工处理目标端后从新快照重建任务。行数据不带主键信息，主键变更无法从行数据识别，变更主键前请停止任务并重建。删表不会产生行数据，因此不会报错，后续该表也不再有数据。
- 行数据缺少当前表结构中的可空列时，该列写为 `NULL`；缺少主键或非空列时任务报错并给出列名。行数据 schema 不带源类型参数时无法推导新列，带有表结构中不存在的列会报错。
- 当前表结构随检查点保存，恢复后按检查点时的结构继续解析。检查点只校验连接目标和所选表，表注释、列注释或表结构变化不会使检查点失效。金仓 Debezium 同样按行数据 schema 推导表结构变化，尚未在金仓实例上实测。

### Web 任务运行状态

任务卡片展示 Flink 作业状态。达梦和金仓 Debezium 任务另外显示连接源库、全量快照或增量采集阶段。已确认位点的检查点编号在 Flink 完成含采集位点的检查点后更新，金仓还要等采集进程收到该批次的确认。任务正在恢复时，卡片以 Flink 的恢复状态为准，恢复后的采集阶段由新的读取器上报。没有变更的增量任务也可以显示正在采集，检查点编号在有位点可确认时才出现。

### 同步位点保存与恢复

内置 Flink 任务的检查点写入数据目录下的 `checkpoints/<任务ID>`，每个作业保留最近 3 个；历史作业目录不自动清理。停止任务时，平台取消 Flink 作业。作业失败或控制台退出后，已完成的检查点不会删除。下次启动按元数据完成时间优先（同时间按编号）选择已完成检查点恢复，即 `chk-N/_metadata` 存在且非空的目录。进程被杀时残留的未完成目录会被跳过。恢复后连接器从检查点里的位点继续，启动模式不再生效。任务卡片显示下次启动从哪个检查点恢复及其完成时间，没有检查点时显示按哪种启动模式全新开始。

修改以下配置后，旧位点保留；下次启动时若指纹不匹配则拒绝恢复，须还原配置或由管理员明确重置：源或目标数据源的连接地址、库名、类型，同步表，目标库、表名前缀与映射，字段与行过滤转换，主键，来源标识，启动模式，并行度，DDL 演进开关。删除任务也会一并删除位点。修改刷新间隔、批量大小或限速等调优参数时保留位点。管理员可以在已停止任务的卡片上点「重置同步位点」，确认后删除全部检查点，下次启动按启动模式重新开始。重置后，`initial` 会重新做全量快照，`latest-offset` 会跳过停止期间的变更。

作业采用指数退避重启，间隔从 2 秒增至最长 1 分钟，最多重启 10 次。作业稳定运行 1 小时后重启计数清零。超过次数后任务进入「失败」，卡片显示异常链最底层的根因。排除问题后再次启动，任务从最近完成的检查点重放失败批次。

远程 Flink 集群地址须为 `host:port`，只有管理员可以设置、修改，或启动配置了该地址的任务。远程集群会收到含明文密码的执行 YAML。控制台不管理远程集群的检查点保留和恢复，停止后再次启动按启动模式重新开始，需要恢复时在该集群上配置 savepoint 或外部化检查点。命令行 `--yaml` 模式可加 `--checkpoint-dir <目录>`，保留与恢复规则同上，但不检查配置是否变化。修改源、表或路由后，请换用新目录或清空原目录。该参数不能与 `--remote` 同时使用。

## KingbaseES Debezium 与 TiDB 版本选择

金仓控制台任务生成 `source.type: kingbase-debezium`。按「部署达梦与金仓 Debezium 连接器」放好 `debezium-connector-kingbase-1.9.7.Final.jar` 即可，不需要单独制备或探测。

金仓使用逻辑复制槽和独立的 Debezium 1.9.7 采集进程，目标可选 StarRocks 或 JDBC。平台生成新的 `dbz_kb_` 槽名。请为每个正在运行的任务使用独立槽，开启逻辑复制并给连接账号授权。平台默认使用 `syslogical_output`。非超级用户部署时可以由管理员预先创建包含源表的 `dbz_publication`，并为大文本表启用 `REPLICA IDENTITY FULL` 以保留更新时未修改列的正文。首次用 `initial`，之后从 Debezium 任务 checkpoint 恢复。当前限制为内置 Flink、并行度 1、有主键的表和固定表结构，前镜像只投影主键。遇到缺失的 TOAST 正文时任务会报错。已在 Linux ARM64 容器上的 KingbaseES V008R006C009B0014 联调 StarRocks，验证全量、增量、1 MiB 正文、主键更新、删除和中断后的 checkpoint 恢复。其他金仓版本需分别验收。

TiDB 的旧版厂商连接器 `debezium-connector-tidb-1.9.7.Final.jar`，本平台未接入。它提供 TiCDC changefeed 的创建、查询、暂停、恢复和删除接口，增量读取继续使用已配置的 TiCDC → Kafka 交接。官方 TiDB Debezium 从 3.7 引入，同样从 Kafka 消费，官方兼容矩阵是 TiDB 8.0+。迁移时需单独核对 changefeed 协议、起始 TSO、Topic offset 和目标存量交接。

Kingbase/DM 的厂商 1.9.7 插件与同版本运行库一起隔离。官方 3.7.x 的连接器按单独运行时评估，不混用旧版插件的依赖或 checkpoint。[Debezium 3.7 兼容矩阵](https://debezium.io/releases/) · [TiDB 连接器发布说明](https://debezium.io/blog/2026/09/29/debezium-3-7-final-released/)

金仓默认使用嵌套 JSON 采集帧，并通过批次数、记录数和估算字节数限制待确认窗口。默认上限为 16 批、32,768 条和估算 128 MiB，字节数用于流量控制，实际 JVM 堆用量需单独观测。压测配置覆盖持续写入、千万行初始快照和中断恢复，压测配置与验收结果分别记录。见 [金仓性能与压测](docs/KINGBASE_PERFORMANCE_PHASE3.md) 和 [有界压力测试](docs/KINGBASE_BOUNDED_STRESS.md)。

金仓任务停机后保留原复制槽，供同一任务从匹配的检查点续跑。废弃任务的槽目前需人工核查。合成心跳仅用于唤醒待确认批次处理，非采集表持续写入时仍可能出现 WAL 积压，可通过 [压测监控脚本](deploy/kingbase-stress-monitor.py) 观测槽状态与位点。

## 达梦 CDC 位点观测

- `damengScannedScn`：读取线程已扫描到的日志位置。
- `damengDeliveredScn`：Flink 读取线程已处理的安全位点，可供下一次 checkpoint 保存。它可能受跨批次未提交事务限制。
- `damengQueuedEntries`：读取线程与 Flink 之间的队列积压，包含数据、Schema 事件和进度标记。

日志位点、全量分片游标和快照完成状态通过同一个队列按顺序交付。恢复时，尚未写入成功 checkpoint 的进度可能重放。初始快照目前使用普通查询，记录它的起始 SCN 供增量接续；普通查询并未绑定到该 SCN 的统一读视图。

## 对账、死信与配置运维

- **对账与补数**：支持一对一路由、显式字段映射、1–4 列数值/字符串物理主键；按统一数值/UTF-8 二进制顺序流式比对，每 10,000 个主键生成 SHA-256 分段校验和，报告缺失、多余、内容差异及前 500 个主键。CLOB/TEXT/BLOB/二进制使用流式字段哈希。MySQL/PostgreSQL 显式二进制字符串排序；其他数据库若实际排序与统一顺序不一致会拒绝，不产生错误报告。管理员确认停写后，提交预览凭据，补数前逐项验证源/目标内容及配置未变化，插入或更新后重读验证；不删除目标多余行。事务型 JDBC 目标在锁定目标记录后重新核对预览凭据，再在同一事务中写入并验证。跨库读视图不保证同一时刻，StarRocks 补数可能部分提交，须在独立停写窗口验证。详见 [对账与补数](docs/RECONCILIATION.md)。
- **数据质量中心 V0.3.1**：在对账窗口设置 15 分钟至 7 天的定时只读检查，可选择全表或按业务时间字段滚动回看窗口。历史摘要持久化至 `data/quality.json`，默认最多 100 条。管理员可在对账后确认停写，直接对差异记录执行补数。系统保留执行记录。详情见 [QUALITY_CENTER.md](docs/QUALITY_CENTER.md)。
- **字段映射与合并路由**：在任务编辑器选择源表并加载字段。取消勾选可剔除字段，填写目标字段名可重命名。源主键必须保留。把多张分表的目标表设为同一个名称即可生成合并路由。汇聚前应保证各分表的目标字段兼容、目标主键全局唯一。
- **JDBC 死信隔离**：启用 `sink.dlq-enabled: true` 后，确认批次回滚才逐条定位 SQLSTATE 22 数据异常。首个失败事件写入 `CDC_DLQ_DIR`（默认 `data/dlq`）并使作业失败，不跳过该事件。新版 JSON v2 保存事故编号、目标及表结构指纹、主键和前后镜像（敏感数据，应保护目录）；不再保存驱动原始报错。修复数据/目标结构后从有效 checkpoint 恢复；仅改源库当前值未必能修复历史事件，无法恢复时需制定受控重新初始化与对账方案。控制台可对符合条件的 v2 记录按当前源行重放并读回验证。旧版 v1 已跳过的事件需由管理员核对，先停掉相关写入任务，使用当前源数据对账补数；现有补数支持一对一路由的数值/字符串联合主键且不删除目标多余行，其他情况人工核验。
- **操作审计**：管理员在系统设置按操作人和时间查询或导出 JSON。日志写入平台数据目录下的 `audit.jsonl`，记录请求时间、操作人、直连 IP、操作对象和 HTTP 结果。查询和导出会跳过无法解析的行（例如进程中断留下的半行），跳过行数写在响应头 `X-Audit-Skipped-Lines` 并记入控制台日志。部署时可由集中日志服务归档和管理保留期。
- **配置迁移**：管理员在系统设置导出脱敏配置或导入为新配置。文件包含数据源模板和任务，导入时为两者分配新 ID 并保留相互引用。迁移后重新填写目标环境的数据源密码，再启动任务。仍使用已作废 LogMiner 采集（或未填写采集方式）的达梦数据源照常导入，其任务不生成 YAML，启动时提示改用 Debezium；导入结果中的 `deprecatedDataSources` 为这类数据源的个数。TiCDC 全量交接任务导入后需重新准备交接，`tidb-cdc` 直连任务导入后直接生成 YAML。
- **平台配置与主密钥文件**：`data/platform-store.json` 存在但无法解析时，控制台拒绝启动并保留原文件，请从备份恢复后重启。配置写入先同步到临时文件再原子替换；文件系统不支持原子改名时保存会报错，不会退化为直接覆盖。`data/.master.key` 不是 32 字节的 Base64 密钥时同样拒绝启动且不替换该文件，否则已加密的数据源密码将无法解密。
- **JDBC Sink 交付语义**：通用 JDBC Sink 直接提交目标库事务，没有参与 Flink checkpoint 的两阶段提交。带主键的 UPSERT 在相同事件顺序下可幂等重放；无主键表的 UPDATE 在同一事务内先按前镜像全部列删除旧行（`NULL` 列按 `IS NULL` 匹配）再插入后镜像，完全相同的重复行会被一并删除；无主键表在故障恢复后可能出现重复行。默认拒绝无主键 schema；只有手动启用任务选项或 YAML `sink.allow-keyless: true` 才接受风险。对于声明了主键的表，元数据执行器同时检查目标物理主键列是否完全匹配；目标表必须可查询元数据。国产驱动实际兼容性仍须验证。Flink checkpoint 的 `EXACTLY_ONCE` 设置本身不等于 JDBC 端到端 exactly-once。

### PowerShell 死信只读检查示例

先执行 Maven 打包。

```powershell
java -cp "target/classes;target/runtime-libs/flink-core-api-2.2.0.jar;target/runtime-libs/flink-cdc-runtime-3.7.0-2.2.jar;target/runtime-libs/*" com.dm8.cdc.app.DamengToStarRocksApp --inspect-dlq incident.json
```

## 多模式部署（V0.4）

默认仍为单机内置 Flink；也可在同一服务器启动多个独立 Worker JVM，或由中心管理多台服务器上的 Worker，按容量首次分配并固定检查点归属。保留直接远程 Flink 模式。Linux/Windows 启动脚本、systemd 示例、HTTPS 反向代理、离线部署及故障处理见 [部署说明](docs/DEPLOYMENT.md)。未知状态不自动迁移。

多节点采用单 Master 管理多个独立 Worker。Master 从 `CDC_WORKER_NODES_FILE` 读取节点 ID 和地址，Worker 通过 `CDC_WORKER_ID` 声明身份。节点在线状态、运行任务数和资源指标由 Master 探测 Worker 健康接口并缓存在内存，Master 重启后重新探测。

| 数据 | 持久化位置或来源 |
|---|---|
| 平台配置、数据源和同步任务 | Master 数据目录的 `platform-store.json` |
| 任务归属、执行尝试 ID 和维护状态 | Master 数据目录的 `worker-assignments.json` |
| Worker 执行记录 | 各 Worker 数据目录的 `worker-executions.json` |
| 任务运行状态与恢复进度 | 向实际执行节点或远程 Flink 查询状态，通过本地或可选共享 checkpoint 恢复 |

`CDC_SHARED_CHECKPOINT_ID` 用来校验执行节点访问的共享 checkpoint 存储身份。Master 失联时，独立 Worker 上已启动的作业可以继续运行。恢复管理需要保留 Master 的数据目录和节点清单。

V0.4.1 支持 Docker Compose 单机、多 Worker、跨服务器 Worker 部署模板；周期节点探测及 JVM/CPU/内存/磁盘指标，管理员可切换维护模式阻止新任务和重启，现有任务须手工停机排空。详见 [容器部署](docs/DOCKER_DEPLOYMENT.md)。

V0.4.2 新增可选共享检查点 URI 和可信节点文件热重载。默认本地存储不变；MinIO/HDFS 需要匹配 Flink 文件系统插件及真实环境验收，不允许自动跨节点迁移。详见 [共享检查点配置](docs/SHARED_CHECKPOINTS.md)。

V0.4.4 实验性 PostgreSQL 事务写入隔离：管理员可对预建主键表、关闭 DDL、并行度 1 的任务启用租约，执行 JVM 自动续租，失效请求取消；自研 JDBC Sink 每次写入事务检查 epoch。详见 [共享存储与租约](docs/SHARED_CHECKPOINTS.md)，暂不提供跨节点自动迁移。

V0.4.5 实验性受控任务迁移：仅限已停止的 PostgreSQL 隔离任务、AUTO Worker、同一共享存储。双端预检、源端封存、目标校验与持久化归属切换，失败只能重试原目标。见 [迁移说明](docs/WORKER_MIGRATION.md)。

V0.4.6 大数据量稳定性：JDBC 按行数/字节数/时间多重刷写、单事件上限、写入指标；实库并发压力、宽字段、断线恢复、持续更新测试及可配置百万/千万级验收。见 [压力测试与容量规划](docs/STRESS_TESTING.md)。

Docker 镜像发布、容器部署和从源码运行见 [部署手册](docs/DOCKER_QUICKSTART.md)。
