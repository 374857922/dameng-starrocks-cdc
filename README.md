# Apache Flink CDC 3.7.0 多源异构实时数据同步平台

基于最新 **Apache Flink CDC 3.7.0 (`3.7.0-2.2`)** + **Apache Flink 2.2.0** 构建的多源异构实时同步平台，支持 **达梦 8 (DM8)、MySQL、PostgreSQL、SQL Server、人大金仓 KingbaseES (V8/V9)** 互为源库与目标库，以及 **StarRocks** 实时数仓写入，兼具 **标准 SPI 连接器复用性** 与 **可视化 Web 控制台易用性**。

---

## 数据库支持矩阵

| 数据库 | 作为源库 (Source) | 作为目标库 (Sink) | CDC / 写入机制 |
|---|---|---|---|
| **达梦 8 (DM8)** | ✅ `type: dameng-debezium`（Debezium DM 连接器，隔离进程适配） | ✅ `type: jdbc` (`dialect: dameng`) | Debezium（底层 `DBMS_LOGMNR`）/ `MERGE INTO` |
| **MySQL** | ✅ `type: mysql`（Flink CDC 3.7.0 官方） | ✅ `type: jdbc` (`dialect: mysql`) | Binlog ROW / `ON DUPLICATE KEY UPDATE` |
| **PostgreSQL** | ✅ `type: postgres`（Flink CDC 3.7.0 官方） | ✅ `type: jdbc` (`dialect: postgres`) | Logical Replication (`pgoutput`) / `ON CONFLICT DO UPDATE` |
| **SQL Server** | ✅ `type: sqlserver`（Flink CDC 3.7.0 官方） | ✅ `type: jdbc` (`dialect: sqlserver`) | `sp_cdc_enable_db` / `MERGE INTO` |
| **人大金仓 KingbaseES** | 🧪 `type: kingbase-debezium`（RestCloud 连接器，已验证 V8R6） | ✅ `type: jdbc` (`dialect: kingbase`) | 逻辑复制槽 `syslogical_output` / `ON CONFLICT DO UPDATE` |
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

Doris 联调环境需设置 `CDC_ENABLE_DORIS=true` 后启动控制台，配置 FE HTTP 地址（如 `127.0.0.1:8030`）与查询端口（默认 9030），并准备 Unique Key 目标表。远程 Flink 集群需安装对应版本的 Doris Pipeline 连接器。

在控制台新增 Oracle 源时填写 Oracle 服务名（JDBC Service Name）、账号和端口（默认 1521），然后按 Schema 选表。连接测试检查 JDBC 可用性，LogMiner 仍需相应权限和补充日志。

新增 Kafka 目标时填写一个 bootstrap broker 的主机、端口和 Topic。当前控制台支持 PLAINTEXT 连接。任务将选中表的事件发到该 Topic，消息头携带表标识。Kafka 任务使用数据源配置的 Topic，跳过关系库目标表路由和 JDBC 死信配置。端口测试只检查 TCP 可达性。数据库对账暂不覆盖 Oracle 或 Kafka。远程 Flink 集群需部署对应版本的连接器。

### 官方 Flink CDC 源与目标

项目已内置 Flink CDC 3.7.0 文档列出的 Pipeline 连接器和 Flink Source。OceanBase CDC Source 在 3.7.0 中只是 MySQL CDC 之上的 SQL 表工厂，控制台的 OceanBase 源已通过 Binlog Service 使用同一套 MySQL CDC，因此不再单独接入。

| 类型 | 控制台字段 | 限制 |
|---|---|---|
| Db2 源 | 主机、端口（默认 50000）、数据库名、账号密码 | 源表须启用 ASN 捕获，并有主键。启动模式为 `initial` 或 `latest-offset`。不同步 DDL。 |
| Vitess 源 | VTGate MySQL 主机和端口（用于选表）、Keyspace、VTGate gRPC 地址 | 只支持 `latest-offset`，并行度 1，表须属于该 Keyspace 并有主键。不同步 DDL。 |
| TiDB 源（采集方式选「官方 TiDB CDC」） | SQL 主机和端口（用于选表）、PD 地址（多个用逗号分隔） | 每个任务一张表，启动模式为 `initial` 或 `latest-offset`，表须有主键。不同步 DDL。 |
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

## OceanBase 源联调

控制台中使用租户 SQL 地址发现表，再填写该租户的 Binlog 接入地址（`host:port`）。首次联调请启用 `CDC_ENABLE_OCEANBASE=true`，只选择带主键的表。启动模式支持 `initial` 和 `latest-offset`。

任务使用 Flink CDC MySQL Pipeline Source。填入的 Binlog 接入地址必须按部署方式同时提供租户 JDBC 快照访问和 MySQL 复制协议。只有复制端口而无法读取快照的地址不适用于此配置。控制台检查 SQL 登录和接入端口可达性，真实联调仍需验证复制权限、快照及 checkpoint 恢复。仅支持 MySQL 兼容租户。

## TiDB 全量交接与增量联调

在控制台创建 TiDB 源任务草稿并选择有主键的表，另外配置专用 Kafka Topic 数据源。交接 API 仅管理员可调用：

1. 启动 TiCDC 前，调用 `POST /api/tasks/{id}/tidb-handoff/prepare`，提交 `{"tso":"<十进制 TSO>","kafkaDataSourceId":"<数据源 ID>"}`。平台检查 Topic 为全新单分区 Topic，并记录集群 ID、Topic ID 和起始 offset。
2. 用同一 TSO 创建 TiCDC Open Protocol 变更流并启动写入，再使用该 TSO 运行 Dumpling 一致性导出。手工将全量导入已映射的目标表后，调用 `POST /api/tasks/{id}/tidb-handoff/confirm`，提交 `{"tso":"<同一 TSO>"}`。平台再次检查 Topic 身份和起始 offset 的保留情况。确认是运维声明，平台尚不核验导入内容或 TiCDC 配置。
3. 修改任务或导入备份后需要重新准备交接。确认后可在联调环境设置 `CDC_ENABLE_TIDB=true` 启动任务。当前支持单分区 Topic、并行度 1，目标可选 StarRocks 或 MySQL。真实全量与恢复验收仍待完成。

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

需要认证时，在实际运行配置中填写 `username`、`password`，并按需配置 `connection.options`，例如 `replicaSet=rs0&authSource=admin`。目标结构为 `_id` 和 `document_json`，其中主键用不同前缀区分字符串和 ObjectId。更新需要完整文档后镜像。快照与增量恢复状态由官方 MongoDB Source 管理。真实副本集的读写和断点恢复仍需验收。

## 达梦采集方式

- **自研 LogMiner 采集已作废。** 它在实例参数 `LOGMNR_PARSE_LOB=0` 时会把行外 CLOB 的实时增量写成 `OUT_CLOB`，同步状态仍显示成功。`source.type: dameng`、采集方式为 LogMiner 或未填写采集方式的达梦源，在生成 YAML 和启动任务时都会报错。请在控制台编辑数据源并保存为 Debezium，或把自带 YAML 改为 `dameng-debezium`。代码暂时保留，Debezium 链路验收通过后再删除。
- Debezium 模式生成 `source.type: dameng-debezium`。本项目内置本地进程适配器。先运行下方的下载及探测脚本，再从项目目录设置 `CDC_ENABLE_DM_DEBEZIUM=true` 启动控制台。任务使用内置 Flink、并行度 1，选带主键的源表，目标可选 StarRocks 或 JDBC。当前启动脚本需要 Bash、JDK 和 Maven，真实达梦与目标库联调尚未验收。
- RestCloud 的 `restcloud-cdc/lib/debezium-connector-dm-1.9.7.Final.jar` 包含 `DMConnector`、LogMiner 流式采集和快照实现。已获仓库访问权限时，可运行 `bash scripts/fetch-restcloud-dm-connector.sh`，按 Git blob 哈希校验后下载到 `target/vendor/dm-debezium/`。这个 JAR 提供 Kafka Connect 源连接器类。接入现有 Flink Source 仍需要独立适配层；请避免把它及其传递依赖直接放到当前 Flink 的共享类路径。
- 运行 `bash scripts/probe-restcloud-dm-connector.sh` 可用隔离类路径检查连接器加载。已验证 `DMConnector 1.9.7.Final` 能实例化，返回 `DMConnectorTask` 并识别 `database.connection.adapter` 与 `snapshot.mode` 等配置。探测不连接达梦，也不验证任务运行时才使用的依赖或数据库权限。
- 从 LogMiner 切到 Debezium 前应停止旧任务，并单独验证 Debezium 的起始位置、全量交接和对账。旧 LogMiner checkpoint 不会被 Debezium 沿用。

### Debezium 行外 CLOB / TEXT

达梦 LogMiner 可能在行变更中返回 `OUT_CLOB` 或 `OUT_BLOB`。遇到实际 LOB 列的占位符时，采集默认报错，失败批次不会推进位点。普通字符串列中的同名文本保持原值。

如目标只需要同步最新状态，可在启动控制台或同步应用时设置 `CDC_DM_DEBEZIUM_LOB_LOOKUP=true`。采集进程使用源连接和主键回查 CLOB/TEXT 正文，每条事件最多回查 4,194,304 个 Java 字符单元。前镜像中缺失的 LOB 正文不会回查，主键保留。源行已删除、超过回查上限或遇到二进制 LOB 后镜像占位符时，任务报错并保留失败批次的位点。

回查只能读取查询时可见的正文。并发更新和重放时，它可能读到更新版本，与同一事件中的其他字段属于不同提交。逐版本审计应保持回查关闭。达梦的实例级 `LOGMNR_PARSE_LOB` 可让 LogMiner 挖掘行外大字段逻辑日志，仍需采集器按事务组装日志片段。参见[达梦 DBMS_LOGMNR 文档](https://eco.dameng.com/document/dm/zh-cn/pm/dbms_logmnr-package)。

StarRocks 自动建表使用的 `VARCHAR(1048576)` 按 UTF-8 字节计量。控制台为 Debezium → StarRocks 任务生成严格导入配置，超宽值会导致写入失败。自带 YAML 时，在 `sink` 中设置 `sink.properties.strict_mode: true` 和 `sink.properties.max_filter_ratio: 0`。参见 [StarRocks VARCHAR 文档](https://docs.starrocks.io/docs/sql-reference/data-types/string-type/VARCHAR/)和 [Stream Load 文档](https://docs.starrocks.io/docs/sql-reference/sql-statements/loading_unloading/STREAM_LOAD/)。

### Web 任务运行状态

任务卡片展示 Flink 作业状态。达梦和金仓 Debezium 任务另外显示连接源库、全量快照或增量采集阶段。已确认位点的检查点编号只在 Flink 完成检查点且采集进程收到该批次的确认后更新。任务正在恢复时，卡片以 Flink 的恢复状态为准，恢复后的采集阶段由新的读取器上报。没有变更的增量任务也可以显示正在采集，检查点编号在有位点可确认时才出现。

## KingbaseES Debezium 与 TiDB 版本选择

金仓控制台任务生成 `source.type: kingbase-debezium`。运行以下命令下载校验过的 RestCloud 插件、准备隔离依赖并探测连接器：

```bash
mvn -DskipTests package
mvn -q -f tools/dm-debezium/pom.xml org.apache.maven.plugins:maven-dependency-plugin:3.8.1:copy-dependencies -DincludeScope=runtime "-DoutputDirectory=$PWD/target/vendor/dm-debezium/dependencies"
bash scripts/prepare-restcloud-kingbase-connector.sh
bash scripts/run-direct-kingbase-capture-worker.sh --probe
```

制备脚本会校验原始 JAR，生成仅替换 `KBConnectorTask.class` 的 `-restcloud-compat.jar`。金仓 worker 启动时直接加载该 JAR。金仓使用逻辑复制槽和独立的 Debezium 1.9.7 worker，目标可选 StarRocks 或 JDBC。平台生成新的 `dbz_kb_` 槽名。请为每个正在运行的任务使用独立槽，开启逻辑复制并给连接账号授权。平台默认使用 `syslogical_output`。非超级用户部署时可以由管理员预先创建包含源表的 `dbz_publication`，并为大文本表启用 `REPLICA IDENTITY FULL` 以保留更新时未修改列的正文。首次用 `initial`，之后从 Debezium 任务 checkpoint 恢复。当前限制为内置 Flink、并行度 1、有主键的表和固定表结构，前镜像只投影主键。遇到缺失的 TOAST 正文时任务会报错。已在 Linux ARM64 容器上的 KingbaseES V008R006C009B0014 联调 StarRocks，验证全量、增量、1 MiB 正文、主键更新、删除和中断后的 checkpoint 恢复。其他金仓版本需分别验收。

TiDB 旧包可用 `bash scripts/fetch-restcloud-cdc-connectors.sh tidb` 下载核验。它提供 TiCDC changefeed 的创建、查询、暂停、恢复和删除接口，增量读取继续使用已配置的 TiCDC → Kafka 交接。官方 TiDB Debezium 从 3.7 引入，同样从 Kafka 消费，官方兼容矩阵是 TiDB 8.0+。迁移时需单独核对 changefeed 协议、起始 TSO、Topic offset 和目标存量交接。

Kingbase/DM 的厂商 1.9.7 插件与同版本运行库一起隔离。官方 3.7.x 的连接器按单独运行时评估，不混用旧版插件的依赖或 checkpoint。[Debezium 3.7 兼容矩阵](https://debezium.io/releases/) · [TiDB 连接器发布说明](https://debezium.io/blog/2026/09/29/debezium-3-7-final-released/)

## 达梦 CDC 位点观测

- `damengScannedScn`：读取线程已扫描到的日志位置。
- `damengDeliveredScn`：Flink 读取线程已处理的安全位点，可供下一次 checkpoint 保存。它可能受跨批次未提交事务限制。
- `damengQueuedEntries`：读取线程与 Flink 之间的队列积压，包含数据、Schema 事件和进度标记。

日志位点、全量分片游标和快照完成状态通过同一个队列按顺序交付。恢复时，尚未写入成功 checkpoint 的进度可能重放。初始快照目前使用普通查询，记录它的起始 SCN 供增量接续；普通查询并未绑定到该 SCN 的统一读视图。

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
