# P0/P1 source and worker reliability

- PostgreSQL source compatibility overlay is based on Apache Flink CDC release-3.7.0 PostgresSchemaUtils (Apache-2.0 header retained). Resolve the exact table ID first, then only the same schema/table with the configured database catalog present/absent. Do not fabricate missing schemas. Do not share authenticated dialect objects by JDBC URL alone. Packaged runtime uses application jar first and parent-first classloading. Remote Flink deployments require the corresponding patch to be installed and verified on the cluster; do not assume the upstream connector alone contains it.
- Generated PostgreSQL event IDs now include database explicitly. Existing managed PostgreSQL checkpoints have a new fingerprint and must not be blindly restored after the upgrade. Reconcile target data and plan a controlled baseline/reset before changing positions.
- Kingbase producer sends the explicit checkpoint ACK requirement. Legacy batches use strict boolean matching. The vendor-specific assumption about initial snapshot LSN flush suppression still needs actual Kingbase slot and checkpoint verification. Upgrade all workers together.
- Worker start intent retains predecessor, stop resolves the exact pending attempt through CAS, never unpins or blindly starts elsewhere. Old UNKNOWN attempts created before this upgrade do not have a predecessor record; do not fabricate one. Slow operations run on a bounded separate control queue; 503/timeout means UNKNOWN, not proof of failure. Shared checkpoint display is asynchronously sampled, not used as recovery evidence. Authenticated local/proxied access remains required.
- Embedded admission defaults to four active tasks, 512 MiB reserved per two requested parallelism slots (rounded up), leaving 25% heap when admitting additional jobs. CDC_EMBEDDED_MAX_TASKS and CDC_EMBEDDED_TASK_RESERVE_MIB override. This is a conservative admission estimate, not hard per-job resource isolation. For strict isolation deploy separate Worker JVMs with CDC_WORKER_CAPACITY=1 and appropriately sized container/JVM memory (including capture child processes and native memory).
- StarRocks strict mode and zero filtered-row ratio apply to every source; configurable new-table bucket count 1–128 (default 4); existing table bucket layout unchanged. Per-task label prefixes plus a fresh execution nonce in unmasked generated YAML reduce cross-task and restart collision risk. Retries within a running execution retain the connector's own retry identity. Static exported YAML must use an appropriate unique prefix when separately submitted. This does not guarantee exactly-once or resolve all lost-response cases. Direct BE at-least-once mode stays unchanged. Real StarRocks 4.1.4 CI uses isolated containers and synthetic rows, checks duplicate label rejection, then full snapshot/change/rollback/kill/restore with content digest. Connector-specific lost-response injection and local 4.1.6 acceptance still required.
- First source CI run 46224504478: PostgreSQL to MySQL 1,003 rows (8.27 s snapshot) and 100,003 rows (17.64 s) both passed full forced recovery; MySQL to PostgreSQL failed with child process exit during snapshot, root cause not available in the first run. New CI prints synthetic private fixture log tails on failure and uploads redacted logs. Do not mark MySQL source fixed before it passes.

CI #4 root causes: MySQL source used hardcoded Asia/Shanghai against UTC container; StarRocks preflight omitted Expect: 100-continue. Data sources now carry validated serverTimeZone (legacy default Asia/Shanghai); MySQL-protocol JDBC URLs encode it, source YAML uses it, nondefault zone changes position fingerprints. MySQL diagnostics compare current server offset, PostgreSQL diagnostics display session TimeZone without treating a different display zone as a replication failure. CI uses explicit UTC endpoints and the required Expect header; all six real E2E cases are rerun. Pipeline local-time-zone remains Asia/Shanghai, independent of source server timezone. Actual results must be checked before declaring the fixes verified.

## 控制台批量启停和表级进度

任务列表支持每批最多 25 个任务。批量启动进入控制台队列，全量类启动受 `CDC_MAX_INITIAL_PER_SOURCE` 和 `CDC_MAX_INITIAL_PER_TARGET` 限制，默认分别为 1 和 2。两个配额按数据源 ID 或主机与端口匹配。队列可跳过暂时缺少配额的任务，让有空闲配额的任务先启动。排队可取消，队列保存在当前控制台进程内。

任务进入增量或结束后释放全量配额。缺少采集阶段的连接器需由管理员在外部核实全量确已结束，再在任务的更多操作中确认完成。任务列表的表级进度显示已观测的采集阶段和目标提交时间。汇聚到同一物理目标的源表共享该目标表的提交信号。

保存和克隆任务时检查可解析的目标表。单任务的多表汇聚要求显式指定每张源表的映射。跨任务共享目标要求显式启用共享，并核对目标主键是否重叠。通配符路由、DNS 别名和外部写入需在部署时核对。


## 配置变更预检和运行诊断

编辑现有任务时，控制台会先展示草稿的源和目标、受影响表、目标路由、字段与主键映射变化，以及现有检查点能否继续使用。预检查询最多 25 张受影响表的元数据，可使用「上线体检」继续分页检查。切换到显式字段映射时，预检也会利用可读源表结构列出被剔除的列。保存确认会核对预检时的任务及数据源版本。预检不会改写表数据或检查点。

点击启动时，控制台会提示全量快照、指定位置或执行节点托管位点。运行任务卡片与任务诊断展示最近采集、目标提交和检查点时间。诊断基于已观察到的信号，可区分目标提交滞后、写入缓冲积压、检查点连续中止或长时间未完成，以及近期未观察到源变更。没有相应信号的连接器仍显示可用数据。

## 表结构变更记录

从「任务诊断」打开「表结构变更」。管理员可以手动采样，每页五张表。运行任务也会由控制台分批轮询。第一次成功读取建立基线，后续差异记录表缺失或恢复、增删字段、字段类型或精度变化、主键变化，以及采样发现的映射失效。记录保存在数据目录的 schema-history 下，每项任务保留最近 200 条。缺失字段、主键变化和其他风险会提示管理员核查，可用「上线体检」进一步确认修复结果。

这是元数据差异记录，采样之间发生并回滚的 DDL 可能未被观察到。源库或目标库的元数据权限、控制台网络可达性和连接器支持情况会影响覆盖范围。记录不会自动执行 DDL、改写数据或暂停同步；管理员可结合结果决定何时停任务、修复并恢复。


## 按表分组与大表识别

启动方式为内置 Flink 的多表任务，停稳后可从「更多操作」打开「按表分组」。可以手动分配 2 至 8 组，也可以点「识别大表」，按阈值从库端行数统计生成建议。默认阈值为 100 万行，每张达标大表优先单独一组。统计为空或超出组数时，相关表会保留在其余组，供管理员调整。统计是估算，控制台不会遍历业务表做行数统计。

确认后原任务归档，保留原检查点。每组首次启动独立执行全量快照，之后沿用自己的检查点。各组可以单独启停、从本组检查点恢复和对账，也可以从表组总览统一启停。首次全量沿用现有端点并发配额。MySQL 和 MariaDB 的分组使用独立的复制客户端编号区间，同一平台分配的区间不重叠。PostgreSQL 和金仓的组使用各自的逻辑复制槽和发布，源用户需要相应权限及可用槽配额。原槽如已存在将继续保留，控制台会显示它的名字。

首版支持 MySQL、MariaDB、PostgreSQL、金仓和使用 Debezium 的达梦源。要求明确的源表和主键以及互不重叠的 JDBC 或 StarRocks 目标表。分组后表的归属、源和目标数据源保持固定。现有配置备份会将分组成员导出为独立任务配置，导入后可分别运行。自动拆分正在运行的任务、迁移原任务检查点以及自动清理原复制槽不在此流程中。

本地小样本回归覆盖了三条链路。MySQL 自动识别达标表后启动两组，目标拒绝其中一组的超长值时，健康组继续写入并完成检查点，修复后故障组从自己的检查点补齐。PostgreSQL 两组同时使用独立的槽和发布，均完成快照。金仓 Oracle 兼容模式验证了每组仅有一条历史记录时，两组分别完成快照，随后各自收到一条增量。


## 全量限流与增量优先

在任务编辑的性能设置中，可为达梦和金仓的直连 Debezium 快照设置 0–5000 毫秒的批次间隔。采集端在完成一个快照批次后稍作等待，使用已有的有界队列向上游施加背压，增量批次沿用原执行节奏。这个间隔随快照批次大小影响实际速度，不代表固定的行/秒速率。

使用既有的全量并发配额。能观察到直连源处于增量阶段、且已报告目标写入积压、目标提交滞后或检查点压力时，共享该源或目标端点的待启动全量任务会暂缓。任务卡片显示等待补数、全量并发配额、同端点增量压力或队列调度。压力解除后按现有队列自动调度，已开始的全量不会被主动中断。外部执行节点或缺少实时增量阶段信号的连接器继续使用并发配额。

## 复制槽与 WAL

从金仓或 PostgreSQL 任务的「更多操作 → 复制槽与 WAL」打开。表组显示本组、同任务其他组以及归档前原任务的槽。每次读取显示活跃状态、保留起点、已确认位点以及数据库可返回的 WAL 字节数。刷新时会与本次打开面板后的上次读数比较。槽不存在或目录访问受限时显示对应状态。一个数据库的多个槽可能保留同一区间，单槽数字用于定位占用，不能直接相加估算磁盘使用。看板查询不改变复制槽状态。

## 批量配置所选表

在任务编辑中勾选源表，打开「批量配置所选表」。可统一设置目标库或 Schema、表名前缀和大小写规则，选择是否刷新实际主键以及覆盖已有自定义路由。预览最多 200 张表，逐表检查重名、目标冲突与缺主键，并尝试检查前 25 张表的源目标结构。通过后只应用到当前草稿，仍需通过任务保存流程提交。


本地金仓 Oracle 兼容模式用两张单行表验证了上述流程。持有目标行锁时，增量写入报告积压，第二组的全量请求按增量压力排队。释放锁后增量提交，随后第二组完成快照。复制槽面板读到了两组各自的槽和 WAL 字节数，归档原任务单独显示。批量预览通过正常路由，并在两张表指向同一目标时提示冲突。

## 端到端探针和趋势

从「任务诊断 → 探针与趋势」查看。配置探针前，管理员在两端创建独立的专用表，并将源表加入任务。表名为 `dsp_cdc_probe`，仅包含数值主键 `id` 和能够保存 36 个字符的字符串列 `token`。普通 JDBC 数据库可用下列结构，StarRocks 须按主键表模型创建。自动启停由管理员在任务面板设置。

```sql
CREATE TABLE dsp_cdc_probe (id BIGINT PRIMARY KEY, token VARCHAR(64));
```

启用后，只有任务运行时控制台才会在源端更新 `id=1` 的记录，目标侧只读，发送间隔最低 60 秒。探针使用一对一原字段映射。源和目标的实际数据与轮询间隔都会影响观测延迟，面板显示从源提交到控制台首次在目标查询到记录的时间。禁用只清除配置，不删除两端的表或记录。

趋势按分钟为内置作业保留最近 24 小时的样本。采集速率取自支持的直连源计数，提交速率取自 JDBC 成功提交，检查点时长取自内置作业的完成事件。面板还展示最早未提交事件的等待时长、可读的 WAL 保留量和探针延迟。暂缺的指标保留空档。

## 表组重分配

停稳一个包含多张表的组后，在「更多操作 → 划出独立表组」选择待移动表并预览。应用后，原组和它的位点归档，所选表与剩余表分别成为新组。两个新组都从独立全量开始，继续遵守全量并发配额。其他组保留自己的作业和检查点。连接器缺少快照完成信号时，可在核对快照结束后使用现有的「确认全量完成」释放配额。旧槽可在 WAL 面板查看。若需要探针，由管理员在新的所属组重新启用。

本地小样本验证覆盖了 MySQL、达梦和金仓 Oracle 兼容模式的真实 CDC 探针。MySQL 用目标行锁模拟延迟，解锁后同一探针最终可查，并验证重启读回 JDBC 提交速率及检查点样本。将两表组拆成两个新组后，移动表的增量由新组接收，其他组继续运行。


## 覆盖检查与新增表接入

任务页的「表覆盖检查」按源库和可选 Schema 比较数据库目录与控制台当前任务。可查看未纳管、配置表在目录未找到、重复采集和已覆盖。查询权限可能影响数据库目录结果，因此目录未找到需要复核权限和表名。发现表达式选表的旧任务时，把无法确定的目录项标为待核对，暂停一键接入。

管理员可选最多 25 张未纳管表并选择模板任务。预览校验源主键、目标路由冲突和可访问的目标结构。确认后创建独立作业或同一任务下的新表组，原任务和检查点保持原样。新组首次启动从全量开始，应用操作不会提交启动请求。

## 日志保留与关键表 SLA

任务诊断的「关键表与日志保留」显示检查点年龄。MySQL 同时展示配置保留周期和最早可见的 binlog；超过配置的 75% 即提示风险，不能仅凭年龄确认检查点文件是否存在。PostgreSQL 检查逻辑槽状态及可读的槽保留上限，达到上限的 80% 也提示风险。金仓展示可读取的槽与 WAL 起点。启动前若检测到风险，页面要求核对后确认。

关键表可设置最近目标提交的新鲜度、对账有效期和组探针延迟上限。0 表示关闭该阈值。页面保留最近对账的范围；探针表示整组链路观测，提交新鲜度反映该表最后一次收到的写入确认。

## 历史保留策略

管理员可从任务页管理已结束的对账报告、已核验的本地死信、已完成的重同步记录和趋势样本。前三项默认为 0，沿用原有规则；设置天数后按小时检查到期记录。趋势保留 1 至 24 小时。还存在各模块原有的容量上限。使用量是当前控制台可读目录的估算。正在运行的报告、待处理死信、可续跑重同步、任务配置、复制槽和检查点都不在清理范围内。
