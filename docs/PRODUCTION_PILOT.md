# 生产旁路试跑

## 固定候选制品

从干净的候选提交构建，记录 JDK、Flink、源库和目标库版本。将实际发布的应用、运行库和已授权的厂商 JAR 放进制品目录，生成 SHA-256 清单并保存在制品目录外。清单记录当前 checkout 和文件哈希。构建流水线需保证这些文件来自同一次候选构建。容器部署同时记录镜像摘要，预验收与试跑使用相同摘要。

```bash
bash deploy/verify-release-bundle.sh /path/to/staged-runtime > /path/to/release.sha256
```

## 隔离与恢复

- 在目标库预建独立测试表，确认主键、字符集、宽字段和 StarRocks 分桶。目标账号的写权限仅覆盖测试范围。提交前检查生成的 YAML，确认目标路由和表名，关闭自动建表和 DDL 同步。首轮不执行补数。
- 先跑单任务并固定到一个 Worker。等到快照完成且产生可用 checkpoint，再检查增量插入、更新、删除和事务回滚。记录任务 ID、Worker ID 和 checkpoint。
- 分别演练 Worker 进程中断、目标连接中断和 Master 重启。Worker 恢复时核对原节点和 checkpoint，Master 恢复时确认任务归属和执行 ID 一致。状态为 UNKNOWN 时先恢复与原执行节点的联系。
- 最终按主键复核行数和内容摘要，同时记录峰值积压、恢复耗时和追平耗时。一次只扩大表规模或任务并发中的一项。

## 日志保留与停止条件

- 源库日志保留要覆盖最长预期中断、人工响应和增量追平时间。按真实业务峰值的 WAL、归档或 binlog 生产速率计算所需空间。
- 试跑前配置磁盘余量、同步延迟、目标写入失败和最近成功 checkpoint 时间的告警，并验证通知能到达值班人员。
- 金仓额外记录复制槽归属、active、restart_lsn 和 confirmed_flush_lsn。比较 WAL 保留量与磁盘余量，观察非采集表持续写入时的增长速率。
- 目标发生写入错误、checkpoint 超过约定时限未成功、磁盘余量触发停止阈值或最终对账出现差异时，停止扩量并保留日志与恢复位置。由值班人员确认源端日志余量，再决定暂停任务或恢复。停机的复制槽仍可能留住 WAL。

本地 `cdc-e2e` 会在隔离库创建并删除测试表。该测试覆盖快照、增量、事务回滚、强杀 CDC 进程、恢复和最终对账。Master 重启、真实 Worker 恢复和平台告警需要按部署拓扑独立验收。

## 本地复测记录（2026-11-29）

当前工作区从 `beabf65` 构建后，使用本地 Docker PostgreSQL 16 → MySQL 8.0。目标表由测试预建，未使用生产库。100,003 行快照通过内容校验，约 22.6 秒。随后通过增删改和事务回滚检查，强杀采集 JVM 后从 checkpoint 2 恢复，离线变更和恢复后的增量均通过对账，新作业完成 checkpoint 3。Failsafe 结果为 1 项通过，0 跳过。未复现 PostgreSQL 快照 schema 空值异常。

该轮验证的是当前工作区和 PostgreSQL → MySQL 链路。正式制品以提交后重新构建的清单为准。StarRocks、Master 重启、独立 Worker 恢复、生产磁盘阈值和告警投递留待对应部署环境验收。

同日补测了 Worker 分配、真实 HTTP 迁移、Worker API 和对账相关用例，共 13 项通过。控制端重建用例验证了原任务归属和待处理迁移的持久化。另在本地 PostgreSQL 主动终止目标 JDBC 会话，验证写入端重连并核对 1,001 行，通过。该断连用例只覆盖 PostgreSQL JDBC Sink，StarRocks Stream Load 断连仍需单独验收。

独立进程冒烟补测通过。使用当前已打包的 JAR、临时数据目录和本机端口分别启动 Master 与 Worker。停止并重启 Master 时，原 Worker 健康接口持续可用。停止并重启 Worker 时，原 Master 健康接口持续可用，Worker 使用原数据目录和节点 ID 恢复健康响应。该轮未运行 CDC 作业，验证范围为进程生命周期与健康接口。测试进程及临时目录已清理。

随后补测双 Worker 的认证、重启和隔离冒烟，通过。使用本地 PostgreSQL → 内网 StarRocks 独立临时库完成端到端回归，1,003 行快照约 13.6 秒并通过内容校验。增量和回滚验证通过，强杀采集 JVM 后从 checkpoint 2 恢复并完成 checkpoint 4，测试临时库及复制槽已清理。这次未单独切断 Stream Load 网络，也未在独立 Worker 上挂载 CDC 作业重启。告警投递按本轮范围跳过。

精简版运行包回归补测：裁剪对应的 Flink SPI 注册，并在启动类路径中优先加载 Flink 2 兼容层，避免 MongoDB 内嵌 API 抢占 StarRocks 写入器所需的接口。使用本地 PostgreSQL 和 DM8 容器与内网 StarRocks 的独立临时库分别运行同一端到端用例。两条链路各 1,003 行快照通过内容校验，耗时约 14.7 秒和 16.5 秒。增量、事务回滚、强杀 JVM、离线变更及恢复后对账全部通过，PostgreSQL 从 checkpoint 3 恢复到 4，DM8 从 checkpoint 4 恢复到 7。测试完成后清理临时库、fixture 及 PostgreSQL 测试复制槽。该轮未覆盖其他源端的实库链路或千万行规模。
