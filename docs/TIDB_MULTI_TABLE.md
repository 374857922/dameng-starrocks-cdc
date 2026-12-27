# TiDB 多表实时同步与数据中心命名映射

适用于 DataSyncPilot v0.6.0 的 TiKV 直连采集。一个任务选择同一源库的 1～100 张表，在一个 Flink 作业里完成采集、字段投影、表路由和写入。本文以 TiDB 写入另一 TiDB 库为例。首次接入可直接从[配置任务](#配置任务)开始。

## 接入条件

| 位置 | 需要确认的条件 |
| --- | --- |
| 部署 | 使用完整版。`-core` 镜像裁剪了 TiDB CDC 连接器。Master 和 Worker 使用相同版本。 |
| 源 TiDB SQL | 控制台能连接 SQL 地址，通常为 4000 端口。账号能读取选定表和 `information_schema` 中的表、列、主键信息。 |
| PD 和 TiKV | 作业执行节点能访问 PD 地址和 PD 公布的全部 TiKV 地址，常用端口分别为 2379 和 20160。多个 PD 地址用逗号分隔。请由集群管理方授权并核对访问范围。 |
| 源表 | 同一个库内的基表，每张都有主键。直连使用整数行句柄，不支持分区表、非整数或联合聚簇主键。当前不跟踪 DDL。 |
| 目标 TiDB | 使用独立的目标表。账号需要元数据查询和写入、更新、删除权限。启用自动建表还需要相应 DDL 权限。已有表的物理主键应与改名后的主键一致。 |
| 历史版本 | 与集群管理方确认 GC 安全点和历史保留窗口，覆盖全量耗时、停机和追赶时间。检查点只保存进度，无法恢复已被 TiKV 回收的版本。 |

TiKV 直连使用 TiKV 的变更流，不需要部署独立 TiCDC 服务或 Kafka。仅有 SQL 账号无法启动直连采集。SQL 权限不能替代 TiKV 层的隔离与授权。外部供应商仅开放 SQL 时，先确认能否提供受控的作业执行环境。

## 架构

```mermaid
flowchart TB
    UI[任务编辑器和 XLSX] --> M[读取 SQL 元数据并校验命名]
    M --> D[预览并应用到草稿]
    D --> P[保存任务并生成 Pipeline YAML]
    P --> F[TiDB Source 工厂]
    PD[PD 与 TiKV] --> S1
    PD --> SN
    subgraph Job[一个 Flink 作业]
        F --> S1[表 A 快照和增量]
        F --> SN[表 N 快照和增量]
        S1 --> U[Union]
        SN --> U
        U --> T[逐表投影与主键改名]
        T --> R[目标表路由]
        R --> W[JDBC Sink]
        S1 -.-> CP[同一检查点内独立的表状态]
        SN -.-> CP
    end
    W --> O[(目标 TiDB)]
```

### 数据与状态

1. 选表和命名预览通过 JDBC 批量读取元数据。保存后的任务包含明确的表路由、源主键顺序、保留字段到目标字段的映射以及命名限制。运行中不会反复解析 Excel。
2. 每张表对应一个独立 Source 算子。多表算子 UID 包含 `库名.表名`，选表顺序不决定状态归属。单表沿用单源入口。同一 TaskManager 内同一作业复用 TiKV 会话，每个算子维护自己的订阅。
3. `initial` 在固定时间戳扫描快照，然后订阅该时间戳之后的变更。`latest-offset` 从启动时间戳开始，跳过存量。恢复时优先使用检查点保存的时间戳及未完成的快照游标。
4. 增量按事务起始时间戳和行键匹配预写、提交及回滚，按提交时间排序。所有相关 Region 的最小已解析时间戳决定可发送范围。事件在检查点锁内同步交给 Flink，再推进位点。
5. 每张表首次发出行事件前先发送表结构。投影保留主键并使用目标列名。JDBC 按主键写入或删除，非聚簇行的主键变化转换为删除旧键和插入新键。空源表启用自动建表时，目标表会在首条行事件到达时创建。

**交付边界**　各表独立获取快照时间戳，跨表事务在目标端可能分批可见。JDBC 提交未参与 Flink 两阶段提交，失败后可能重放。按物理主键设计幂等写入，并检查目标额外唯一索引和触发器。一张表失败可能重启整个作业。需要故障隔离的业务可按库、更新频率或业务域拆分任务。

## 配置任务

### 1. 启动完整版

```bash
docker pull ghcr.io/374857922/dameng-starrocks-cdc:v0.6.0
```

按 [Docker 部署手册](DOCKER_QUICKSTART.md) 建立数据卷和管理员账号，将 `runtime/docker.env` 的 `DSP_IMAGE` 设为上面的镜像。升级前先备份数据目录、密钥、配置和检查点。生产环境可固定已验证的镜像 digest。

```bash
docker compose -p dsp --env-file ./runtime/docker.env -f deploy/compose.standalone.yaml up -d
curl --fail http://127.0.0.1:18080/api/health
```

确认健康响应中 `status` 为 `UP`，`edition` 为 `full`。容器中的 `127.0.0.1` 指向容器自身，请使用容器能访问的数据库和 PD 地址。

### 2. 生成映射

1. 新建 TiDB 源，采集方式选择「官方 TiDB CDC（TiKV 直连，多表）」，填写 SQL 地址、数据库、账号和 PD 地址。另建 TiDB 目标数据源。
2. 新建同步任务，选择上述源、目标和目标库 `ods`。先选两张有主键的测试表，确认启动模式和是否允许自动建表。
3. 打开「TiDB 批量命名与 Excel 映射」，按下表填写示例规则。正式上线前用数据中心批准的字典和规则替换示例。

| 设置 | 示例 |
| --- | --- |
| 去掉源表名前缀 | `T_` |
| 加上目标表名前缀 | `dc_` |
| 大小写和驼峰 | 转小写并勾选驼峰转下划线 |
| 通用字段改名字典 | 每行一项，分别输入 `ID=record_id` 和 `XM=full_name` |
| 目标表名规则 | `^dc_[a-z][a-z0-9_]{0,59}$` |
| 目标字段名规则 | `^[a-z][a-z0-9_]{0,63}$` |

点「按规则预览」，展开每张表核对字段。以上配置将 `business.T_UserInfo` 映射为 `ods.dc_user_info`，`ID`、`XM`、`CreatedAt` 分别变为 `record_id`、`full_name`、`created_at`。主键仍由源列 `ID` 标识，目标物理主键为 `record_id`。

表名生成顺序为去掉精确前缀、转换驼峰和大小写、添加目标前缀。通用字段字典精确匹配源字段，命中后直接使用指定值。勾选保留已有映射时，显式路由和已筛选的字段优先。需要按新规则重算时，先导出备份并取消勾选。

映射工具的源库名、源表名及目标标识符使用英文字母、数字和下划线，长度 1～64，首字符不能是数字。表名规则匹配表名部分，字段规则匹配最终列名。规则支持字符范围、锚点和单项重复次数，不支持分组、分支或反向引用。重名校验忽略大小写。不要将两张表指向同一目标，也不要回写本任务的源表。

### 3. 使用 Excel 复核

选择「按规则导出 Excel」。工作簿只包含映射元数据，交给数据中心复核时仍应按内部规范保护库表及字段信息。

| 工作表 | 保持原样 | 可以编辑 |
| --- | --- | --- |
| 表映射 | 源表 | 目标表，填写完整的 `库名.表名` |
| 字段映射 | 源表、源字段、主键序号 | 是否同步、目标字段。非主键可填「否」 |

保留所有行和表头，不使用公式。导出最多 100000 条字段映射，导入 `.xlsx` 文件上限 8 MiB。选择「导入 Excel 并预览」后，平台重新读取源端元数据，校验所选表、字段和主键顺序，直接采用表内填写的目标名称。遇到元数据变化时重新导出，按新模板复核。导入不会直接修改运行任务。

### 4. 保存、启动和验收

1. 处理预览问题，确认需要覆盖的已有映射，点击「应用到草稿」，再点击「保存同步任务」。检查生成的 YAML 中的 `tables`、`transform` 和 `route`。
2. 首次复制存量使用 `initial`。只接收启动后的写入使用 `latest-offset`。启动预检显示恢复时先确认所用检查点，切换启动模式不会清除原位点。
3. 待快照、首次建表和检查点完成后，在测试源表执行插入、更新、删除，按改名后的主键逐行核对目标。测量从源事务提交到所有目标读回预期值的时间。分别记录首次初始化耗时和稳态延迟。
4. 正常停止任务，记录最后成功的检查点。停机期间再提交一组包含删除的事务，从原检查点恢复，确认旧键消失、新值正确，再测一次实时增量。
5. 扩至百表前，用代表性宽表和真实写入速率验证 CPU、堆内外内存、线程数、连接数、检查点耗时和端到端延迟。5 秒是验收目标，快照阶段、目标写入批次及网络条件都会影响结果。

## 开发与调试

在仓库根目录使用 JDK 21、Maven 和 Node.js。发布工作流使用 JDK 21。日常修改可先运行定向检查。

```bash
node --check src/main/resources/static/app.js
mvn -B -ntp -Dinvoker.skip=true \
  -Dtest=OfficialConnectorFactoriesTest,OfficialConnectorsYamlTest,TiDbMappingTest,TiDbEventDeserializerTest,WebMetricsAndStaticSecurityTest test
```

从干净源码完整构建并在 Bash 中启动独立开发实例。首次启动输入独立管理员密码，已存在的数据目录沿用原账户。

```bash
mvn -B -ntp clean verify
read -r -s -p '输入开发实例初始管理员密码 ' CDC_ADMIN_INITIAL_PASSWORD
printf '\n'
export CDC_ADMIN_INITIAL_PASSWORD
bash deploy/start.sh standalone 18080 data-tidb-dev
```

使用平台提交入口和配套运行库。多表合流依赖本仓库的 Flink CDC 3.7 适配，直接用上游未扩展的 CLI 运行相同 YAML 无法创建这组 Source。若从 IDE 启动，保留项目的 Flink 兼容层和 POI 依赖顺序，避免连接器内嵌旧版 Commons IO 覆盖项目版本。

### 修改入口

| 范围 | 入口与维护约束 |
| --- | --- |
| 任务编辑器 | [`app.js`](../src/main/resources/static/app.js) 中的 `requestTiDbMapping`、`applyTiDbMapping`。改变选表或规则后应使旧预览失效。 |
| 映射服务 | [`TiDbMappingService`](../src/main/java/com/dm8/cdc/platform/service/TiDbMappingService.java) 读取元数据并检查路由。[`TiDbMapping`](../src/main/java/com/dm8/cdc/platform/service/TiDbMapping.java) 生成命名、处理 XLSX 和逐表问题。 |
| 任务定义 | [`PipelineYamlBuilder`](../src/main/java/com/dm8/cdc/platform/service/PipelineYamlBuilder.java) 从 `customMappings`、`tableColumns`、`tablePrimaryKeys`、`tiDbTablePattern`、`tiDbColumnPattern` 生成并校验最终配置。 |
| 作业图 | [`TiDbCdcSourceFactory`](../src/main/java/com/dm8/cdc/flinksource/TiDbCdcSourceFactory.java) 与 [`DataSourceTranslator`](../src/main/java/org/apache/flink/cdc/composer/flink/translator/DataSourceTranslator.java) 创建独立算子并合流。升级 Flink CDC 时检查上游接口、单表兼容和多表 UID。 |
| 采集和恢复 | [`TiKvTableSource`](../src/main/java/com/dm8/cdc/flinksource/TiKvTableSource.java) 管理 `resolvedTsState`、`snapshotKey` 和检查点锁。[`TiKvChanges`](../src/main/java/com/dm8/cdc/flinksource/TiKvChanges.java) 排序事务事件。解码异常须让任务失败，避免越过未发送的数据。 |
| 客户端兼容 | [`TiKvJobSession`](../src/main/java/com/dm8/cdc/flinksource/TiKvJobSession.java) 管理会话引用和请求边界。客户端本地过滤使用原始键，发给 TiKV 的 CDC 范围使用有序字节编码。升级客户端时检查上游是否已编码，避免重复编码。 |

### 映射 HTTP 接口

沿用控制台已认证会话和任务管理权限。请求使用 JSON，`draft` 是当前任务草稿，至少应包含真实源、目标数据源 ID、所选表和目标库等任务配置。接口调用不保存草稿。

| POST 路径 | 用途 | 返回内容 |
| --- | --- | --- |
| `/api/tasks/tidb-mapping/preview` | 按规则生成并检查 | `valid` 和 `rows`。每行含 `table`、`target`、`keys`、`columns`、`issues` |
| `/api/tasks/tidb-mapping/export` | 按规则导出 | `workbook` 是 Base64 编码的 XLSX |
| `/api/tasks/tidb-mapping/import` | 传入 `workbook` 并按当前元数据检查 | 与预览相同 |

示例预览请求使用示意数据源 ID，调用前替换为本环境的实际 ID。

```json
{
  "draft": {
    "name": "数据中心用户与机构",
    "sourceId": "ds-business",
    "sinkId": "ds-ods",
    "tables": ["business.T_UserInfo", "business.T_Org"],
    "targetDatabase": "ods",
    "startupMode": "initial",
    "parallelism": 1,
    "autoCreateTable": true
  },
  "stripPrefix": "T_",
  "prefix": "dc_",
  "letterCase": "lower",
  "snakeCase": true,
  "renames": {"ID": "record_id", "XM": "full_name"},
  "preserveExisting": true,
  "tablePattern": "^dc_[a-z][a-z0-9_]{0,59}$",
  "columnPattern": "^[a-z][a-z0-9_]{0,63}$"
}
```

错误可能以 `valid=false` 和逐表 `issues` 返回，也可能直接返回 HTTP 错误。预检并发已满时返回 429。只有当前草稿和规则仍与请求一致且校验通过时，才能使用返回的映射。

## 排障与变更

| 现象 | 检查和处理 |
| --- | --- |
| SQL 可选表，作业无法启动 | 在实际执行节点核对 PD 与 TiKV 公布地址、网络策略、完整版镜像、主键及表类型。 |
| 目标命名与规则不一致 | 检查已有映射优先级、字典大小写和 Excel 中的最终名称。修改规则后重新预览。 |
| 个别表无增量 | 逐表核对源端写入与目标主键，检查 Region 订阅报错和 GC 安全点。作业显示 RUNNING 或检查点成功均不能代替数据核对。 |
| 需要调整表集合、并行度、映射或源端 DDL | 先停任务并备份。保持原表集合和并行度恢复，涉及拓扑变化时用独立目标重新验证和回填。不要在未经验证的情况下沿用旧检查点。 |
| 源历史已回收或发现旧版本漏删 | 停止相关写入，保存现场，核对目标多余行，在独立目标执行受控全量重建后切换。直接重跑 UPSERT 无法清除源端已经删除的行。 |

更多操作见[控制台手册](CONSOLE_OPERATIONS_MANUAL.md#tidb-直连与数据中心映射)、[共享检查点](SHARED_CHECKPOINTS.md)和[生产旁路试跑](PRODUCTION_PILOT.md)。
