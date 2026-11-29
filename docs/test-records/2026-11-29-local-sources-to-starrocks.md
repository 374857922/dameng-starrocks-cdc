# 本机 MySQL、达梦、PostgreSQL 到 StarRocks 测试记录

日期：2026-11-29

## 环境

- 目标端：`192.168.10.140` StarRocks 4.1.6，单 BE。
- 本机到目标网段的永久路由：`192.168.10.0/24 via 192.168.33.118`；测试结束时查询路由仍经 `192.168.33.118`。
- 源端：本机 Docker MySQL 8、DM8、PostgreSQL。MySQL 使用隔离的测试容器；原有 `hn-mobile-jdbc-smoke` 容器未修改。
- 100,000 行测试目标表使用 4 个 bucket。1,000,000 行 MySQL 观测使用 1 个 bucket。
- 端到端测试在隔离副本 `feature/datasyncpilot-stability-ci`（基础提交 `2b51184`）上执行；该副本当时包含未提交的工作区改动及临时测试器调整。以下结果是本机验收记录，不能作为当前 `main` 代码通过同样端到端测试的证明。

## 结果

| 源库 | 数据规模 | 结果 | 记录 |
|---|---:|---|---|
| MySQL | 100,000 行 | 通过 | 首次快照行数和 SHA-256 摘要一致，耗时约 43.1 秒。在线增删改、事务回滚、强制停止后的离线增删改及 checkpoint 恢复均通过；首轮在 checkpoint #7 后停止，恢复作业完成 checkpoint #9，最终摘要一致。 |
| 达梦 | 100,000 行 | 通过 | Debezium 快照得到 100,003 行（含 3 条边界记录），行数和 SHA-256 摘要一致，耗时约 77.4 秒。强制停止后从 checkpoint 恢复，恢复作业完成 checkpoint #12，离线和在线变更校验通过。 |
| MySQL | 1,000,000 行 | 部分通过 | 目标端观测到 1,000,003 行，约 10 分钟。完整摘要比对和恢复阶段未完成，因此不记为端到端通过。此轮目标表只有 1 个 bucket；过程中出现一次 Stream Load 标签冲突和一次目标写入连接波动，作业恢复后继续写入。 |
| PostgreSQL | 100,000 行 | 失败 | 将源表选择格式修正为 `database.schema.table` 后，作业仍在快照期间失败。Flink CDC 3.7.0 Postgres connector 在 `PostgresSchemaUtils.toSchema` 中对空表结构调用 `columns()`，抛出 `NullPointerException`。目标端未完成数据装载。 |
| PostgreSQL | 1,000 行 | 失败 | 单分片规模也复现相同的 `PostgresSchemaUtils.toSchema` 空表结构异常，确认与百万级行数或多分片数量无关。测试创建的复制槽和测试表随后清理。 |

MySQL 和达梦的 100,000 行用例覆盖了主键、文本字段、DECIMAL、增删改、回滚以及 checkpoint 中断恢复。达梦测试还覆盖了大文本列。PostgreSQL 的失败发生在源端快照 schema 读取阶段，尚未进入一致性校验。

## 当前代码单元测试

当前 `main` 上的 Kingbase 快照确认逻辑带有 `snapshot` 标记：快照批次可继续流动，增量批次仍等待包含该位点的 checkpoint 确认。

- `DirectCaptureProtocolTest`：12 项通过。
- `DirectCaptureWorkerTest`：5 项通过。

本次数据库端到端测试没有覆盖 Kingbase。

## PostgreSQL 后续项

应继续核对并修复 Flink CDC 3.7.0 Postgres emitter 的 schema 缓存/表结构解析路径，再重跑 1,000 行与 100,000 行恢复用例。Apache 上游有一个涉及 PostgreSQL `generateCreateTableEvent` 缓存结果的相关讨论：[flink-cdc PR #4490](https://github.com/apache/flink-cdc/pull/4490)；它与本次失败路径相关，尚未确认就是同一根因。

## 清理

- 清理了本轮生成的 StarRocks 测试表和 PostgreSQL 测试复制槽。
- 停止了本轮测试用的 MySQL、达梦、PostgreSQL 和 Kingbase 容器；保留原有 `hn-mobile-jdbc-smoke` 容器。
- 删除了本轮临时测试运行器、私有 YAML、含连接日志的临时目录和 MySQL 测试环境文件。
