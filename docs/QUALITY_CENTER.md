# V0.3.1 Data quality center

- One schedule per sync task, at most 50 schedules/controller. Admin sets the table, interval (15–10080 min), lookback (0 = full scan, otherwise interval to 43200 min), lag (0–1440 min, rolling only). The next run is persisted before checking; one daemon worker, shared two-slot semaphore with manual checks and repairs. A busy controller defers due work. No backfill storm after downtime.
- Rolling window is [now - lag - lookback, now - lag), calculated in Asia/Shanghai local time. Choose a source time column that tracks modifications and is indexed on both sides. This is a bounded business-time scan, **not** CDC log offset incrementality; missed windows, late updates, hard deletes and changes to the time column outside the window require full reconciliation. Full scan remains necessary.
- Runs and summary counts (MATCH/DIFFERENCES/FAILED/INTERRUPTED) persist across restart; up to 100 global reports, oldest completed removed. No row bodies, credentials, proofs or full segment history in report summaries. Manual check can still export detail JSON. Configuration identity/version changes disable the schedule until explicitly saved again. No auto repair.
- 管理员在手动对账后确认停写，可直接调用 `POST /api/tasks/{id}/heal`。请求包含 `previewId`、`keys` 和 `confirmQuiesced: true`。服务端从预览恢复对账范围和校验凭据，校验使用者、任务及配置，并一次性消费预览。预览有效期 15 分钟，最多保留 32 个，服务重启后失效。
- 写入前持久化执行记录 `EXECUTING`，通过回读校验后标记 `COMPLETED`。失败或重启中断标记 `UNKNOWN`，需要重新对账。只插入缺失行或更新差异行。StarRocks 多行补数可能部分提交。
- `GET/PUT quality-schedule` 用于查询和设置计划，`GET quality-reports` 查询历史报告，`GET repair-plans` 查看补数执行记录。旧审批 API 保留供已有计划继续处理。管理员权限和操作审计继续生效。备份 `quality.json` 时注意执行记录里的主键可能属于敏感数据。
- Remaining: durable detailed report artifacts and scheduled alert delivery, true log-based incremental reconciliation, distributed leases, independent multi-DB snapshot, actual licensed DB validation. This release is not an automatically self-healing data quality system.

手动对账可为单列数值主键指定半开区间 `[下界, 上界)`，两端使用同一范围，也可与业务时间范围组合。源表或范围变化后需重新对账。管理员按差异类型筛选并勾选要修复的主键，服务端从当前预览还原范围和凭据，并逐条回读验证。联合主键和字符串主键仍可全表或按时间对账。
