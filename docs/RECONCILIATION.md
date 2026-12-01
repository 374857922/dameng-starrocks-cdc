# DataSyncPilot V0.3 reconciliation

## Contract

The read-only check uses two ordered JDBC cursors, merges canonical keys and hashes each field independently (typed null/text/binary/scalar framing and SHA-256), then aggregates 10,000 distinct keys per segment. Counts cover the whole scan; at most the first 500 differences and 10,000 segment records are returned, also bounded by aggregate key-text budgets (32,768 and 262,144 UTF-16 code units respectively). The console exports a read-only JSON report without repair proofs; it may contain sensitive business keys. It streams CLOB/VARCHAR and BLOB/bytes through 8 KiB buffers where the driver supports streaming; a driver can still buffer data internally. This is a complete scan, not an indexed incremental/hash pushdown engine. DB query timeout 120 seconds per statement; use a maintenance window for large tables.

- 1–4 key columns: exact decimal/integer and ordinary strings. Single numeric tokens remain decimal strings; string/composite tokens are JSON arrays of strings (including numeric components). Both sides must have exactly the mapped physical PK. MySQL uses CAST AS BINARY and PostgreSQL convert_to UTF8 for text order. Other dialects use native order; non-monotonic or duplicate keys fail closed. Case/space-insensitive point lookups that resolve a different canonical key fail.
- Null differs from empty, text differs from binary, decimal scale is normalized, CLOB equals identical VARCHAR, BLOB equals identical VARBINARY. Timestamp precision, time zones, padding/collation and floating-point mappings need domain-specific verification. No JSON/complex-type equivalence guarantee.
- Explicit single-table routing and column mapping only. No multi-source aggregation/filter/projection.
- Read-only comparison while CDC runs may show lag; source/target snapshots are not a synchronized distributed snapshot.

Manual scans in the console run in a bounded background queue. The dialog reports rows read from each side and elapsed time. A cancelled scan releases its execution slot after the current JDBC call returns. In-memory job results are retained for up to 15 minutes, subject to queue capacity. Completed scan summaries are recorded in quality history. Field detail, key recheck and repair use separate concurrency limits.

Administrators can expand a content difference to query that primary key against the current preview. The response lists up to 50 differing fields with source and target types and values. Text previews are limited to 120 UTF-16 code units, and long or binary values include a length and a comparison hash. Binary contents are omitted. Field values are excluded from the exported reconciliation report. A changed row or expired preview requires a fresh comparison.

## Repair safety

Check first. The returned difference entries include a content/configuration proof for source-present rows. The direct repair API accepts `previewId`, selected `keys`, and `confirmQuiesced: true`. The server uses its own preview scope and expected hashes. Admin only; all external writers and relevant jobs must be stopped by the operator. The server preflights all entries then rechecks each immediately before write. Proofs are content guards, not signed approval tokens. Target-only entries are never removed. JDBC target writes run in one transaction and each row is read back before commit; StarRocks writes one row at a time and may partially commit on error. When a repair reports a partial result or an unconfirmed write, the operator can recheck only the previously unverified keys and obtain fresh proofs for differences that remain. Every retry requires a fresh preview and another confirmation that writes have stopped.

Repair materializes one row at a time (4 MiB binary or 4M UTF-16 code units per field, 16 MiB aggregate text/binary budget). Oversize repair fails rather than truncates. Execution history includes inserted, updated and verified counts and each key’s outcome, including rolled-back, unconfirmed and unattempted rows. For critical deployments, perform independent backup and verification before resuming sync.

## 定时增量对账

在任务的「定时对账与历史报告」中选择源表，每张表可以分别配置时间字段、执行间隔、回看窗口和延迟。增量窗口按北京时间计算，上界为计划执行时间减延迟，下界为上界减回看窗口。回看窗口至少覆盖一个执行间隔。回看与延迟均设为零时执行整表对账。定时执行只读，可以在 CDC 运行时使用。应按实际同步延迟设置缓冲时间。

计划、报告和执行状态保存在控制台数据目录。增量计划在控制台重新启动后根据原计划时间依次追查遗漏窗口。已持久化完成的窗口不会重复扫描。执行失败会保留该窗口和状态，可在历史记录里按原范围重新对账。任务或数据源配置发生变化后，相关计划会停用，重新保存该表设置即可启用。点击差异报告的「按此范围重新对账」会生成新的对账结果，之后可选择记录并按现有停写要求补数。

## 单表重同步

管理员从任务的对账窗口选择源表，然后点击「单表重同步」。单列数值主键可以沿用对账的范围，包含下界、排除上界，两端留空时扫描整表。也可以先对指定业务时间字段及时间范围运行对账，从结果发起按业务时间补数。时间窗口包含起点、排除终点，以源端时间为准；目标已有同主键但时间错误的行可修复。提交前须停止相关任务和源、目标表的外部写入，保持停写直到复核结束。共享目标表和启用 PostgreSQL 写入围栏的任务不支持重同步。

后台先扫描指定范围，再批量补入缺失记录、更新差异记录，最后复核同一范围。StarRocks 每批最多处理 500 个主键，批量读取、写入和回读，并按需要拆分大批次以限制单条 SQL 的体积。其他 JDBC 目标每批最多 100 个主键。页面展示已验证批次及扫描、写入和复核耗时。仅目标存在的行和原任务的检查点会保留，任务由管理员手动恢复。

控制台在数据目录下保留最近 32 个作业及对应的续跑信息。同一控制台一次执行一个作业。差异凭据每个作业最多暂存 512 MiB，超过上限时在写入前停止。取消会在当前操作或批次结束后生效。已有完整扫描凭据的作业，可在控制台重启后重新确认停写，从最近一次已验证批次继续。配置变化、数据凭据不匹配或暂存文件丢失时需重新扫描。数据库已提交但进度未保存时，续跑会把当前已一致的行计为已核验。最终复核覆盖整个选定范围，包括已处理的批次。

### StarRocks Stream Load

StarRocks 作业可在重同步窗口选择 Stream Load。JDBC 为默认方式。Stream Load 使用数据源配置的加载地址，单列主键每批最多 3,000 条，复合主键最多 500 条，同时受载荷大小约束。每批严格校验导入回执及目标回读，两个步骤均通过才更新进度。导入未确认时会显示该次标签，核实导入状态后再续跑。数据源的加载地址可配置为直连 BE，外部主机重定向会被拒绝。涉及二进制字段时使用 JDBC。续跑沿用原作业的写入方式。[StarRocks Stream Load 文档](https://docs.starrocks.io/docs/sql-reference/sql-statements/loading_unloading/STREAM_LOAD/)

### 容器故障恢复演练

在独立 Docker 控制台和 MySQL 临时表中，先阻塞目标写入，待扫描结束后临时将作业目录置为只读，再放开写入。数据库提交首批 100 行且控制台仍保存旧进度时，强制终止控制台。恢复目录写权限并启动同一容器后，控制台识别到作业中断，续跑确认首批 100 行一致，实际只新增剩余 130 行，最终复核 230 行一致。

### 回归结果

金仓 Oracle 兼容模式到 StarRocks 使用临时表测试。两组均保留六位时间微秒和仅目标存在的行，复跑写入零行。

| 差异行数 | 批次 | 扫描 | 写入和批次验证 | 最终复核 | 总耗时 |
|---:|---:|---:|---:|---:|---:|
| 10,000 | 20 | 3.76 秒 | 14.10 秒 | 3.07 秒 | 20.97 秒 |
| 100,000 | 200 | 2.86 秒 | 174.23 秒 | 13.16 秒 | 190.84 秒 |

同规格数据使用 Stream Load 时，1 万条差异共 4 批、耗时 11.78 秒，对照 JDBC 为 19.57 秒。10 万条差异共 34 批、耗时 46.46 秒。另一次 JDBC 对照在约 6.1 万行处遇到数据库连接中断，表中的 190.84 秒来自此前完成的同规格 JDBC 回归。Stream Load 路径还验证了字段超长时整批拒绝，调整目标列宽后从原进度续跑，8 条记录全部通过回读。

达梦到 StarRocks 验证了新增、更新、六位微秒和复跑零写入。MySQL 验证了主键范围、取消后重载作业并续跑、保留范围外记录和检查点，以及一条死信重放成功、一条缺少源行的死信留待人工处置。

## Remaining gates

Test DM8/Kingbase/StarRocks collation, LOB drivers, physical PK metadata and write conversion in licensed environments. Add durable read-only parity reports, scheduled incremental comparison, metrics/alerts, external writer coordination and timestamp/SCN-aligned consistency boundaries. No automatic target-only deletion.

Administrators can execute direct repair from a fresh manual preview. See [QUALITY_CENTER.md](QUALITY_CENTER.md) for the request and execution history.

## 任务诊断和死信处置

任务诊断展示可核验的采集、目标提交和检查点信号，以及最近对账结果。JDBC 写入时间来自事务提交回执，StarRocks 的提交时间来自可关联到本次作业的事务确认事件。远程或缺少对应信号的连接器会显示可用信息。

平台托管的 JDBC 死信按照任务保存到执行节点的数据目录（可使用 `CDC_DLQ_DIR` 指定根目录）。控制台只读取限长脱敏摘要，管理员可以按目标表、脱敏主键或 SQLSTATE 筛选，打开对应源表对账，或者在修正原因后从已有检查点恢复。标记已核验记录操作员和时间。旧死信文件仍可使用本地 `--inspect-dlq` 检查。没有可用检查点时，死信恢复入口不会重新全量。


管理员可在「死信处置」按目标表或 SQLSTATE 筛选并选择最多 25 条待处置记录。确认停写后，重放使用死信中保存的主键读取源表当前数据，逐条写入并复核，复核成功的条目标记为已核验。历史事件里的字段内容不会重新写入。源行已不存在、删除事件、主键变更、共享目标、远程执行和无法确认映射的记录仍需人工处置。控制台不会返回原始死信内容。
