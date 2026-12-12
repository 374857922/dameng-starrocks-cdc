package com.dm8.cdc.platform.service;

import java.io.IOException;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * 非 CDC 定时同步统一调度与编排中心。
 *
 * <p>聚合平台内所有非实时日志类的定时同步任务（{@link JdbcBatchSyncService} 无日志数据库批同步 +
 * {@link ApiPullService} 外部 HTTP API 定时拉取），提供：
 * <ul>
 *   <li>统一总览视图（任务总数、启用数、运行中、异常数、最近下次触发时间）；
 *   <li>标准 5 段 UTC Cron 表达式校验与未来 N 次触发时间预览（同时换算北京时间便于运维核对）；
 *   <li>一键多表批量创建无日志定时同步任务（支持前缀、小写化、自动建表、Stream Load 与创建即启用）；
 *   <li>维护窗口全局一键暂停 / 恢复（{@code pause-all} / {@code resume-all}）。
 * </ul>
 */
public final class NonCdcScheduleCenter {

    private static final int MAX_BATCH_TABLES = 32;
    private static final DateTimeFormatter DISPLAY_FMT = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");

    public record ScheduledItem(
            String kind,
            String id,
            String name,
            String route,
            String schedule,
            boolean enabled,
            String status,
            long nextAt,
            long lastFinished,
            long lastRows,
            String error) {}

    public record Overview(
            int total, int enabled, int running, int failed, Long nextFireAt, List<ScheduledItem> items) {}

    public record CronPreview(
            String expression,
            String timezone,
            List<Long> nextEpochMillis,
            List<String> nextUtcTimes,
            List<String> nextLocalTimes) {}

    public record BatchCreateRequest(
            String namePrefix,
            String sourceId,
            String targetId,
            List<String> sourceTables,
            String targetPrefix,
            boolean lowerCaseTableName,
            String targetNamespace,
            String mode,
            String timeColumn,
            int intervalMinutes,
            String cron,
            int batchSize,
            int lookbackMinutes,
            boolean autoCreate,
            boolean starStreamLoad,
            int maxRetries,
            int pageDelayMs,
            boolean startEnabled) {}

    public record BatchCreateResult(int created, List<JdbcBatchSyncService.Job> jobs) {}

    public record BulkActionResult(String action, int affected, int skipped) {}

    private final JdbcBatchSyncService jdbcBatch;
    private final ApiPullService apiPull;

    public NonCdcScheduleCenter(JdbcBatchSyncService jdbcBatch, ApiPullService apiPull) {
        this.jdbcBatch = jdbcBatch;
        this.apiPull = apiPull;
    }

    /** 汇总全部非 CDC 定时同步任务状态与下次触发时间。 */
    public Overview overview() throws IOException {
        List<ScheduledItem> items = new ArrayList<>();
        for (JdbcBatchSyncService.Job job : jdbcBatch.list()) {
            var cfg = job.config();
            String sched = cfg.cron() != null
                    ? "CRON " + cfg.cron()
                    : cfg.intervalMinutes() > 0 ? "每 " + cfg.intervalMinutes() + " 分钟" : "手动触发";
            items.add(new ScheduledItem(
                    "JDBC_BATCH",
                    job.id(),
                    cfg.name(),
                    cfg.sourceTable() + " -> " + cfg.targetTable(),
                    sched,
                    job.enabled(),
                    job.status(),
                    job.nextAt(),
                    job.lastFinished(),
                    job.lastRows(),
                    job.error()));
        }
        if (apiPull != null) {
            for (ApiPullService.View v : apiPull.list()) {
                String sched = v.cron() != null
                        ? "CRON " + v.cron()
                        : v.intervalMinutes() > 0 ? "每 " + v.intervalMinutes() + " 分钟" : "手动触发";
                String status = v.running()
                        ? "RUNNING"
                        : v.paused()
                                ? "PAUSED"
                                : (v.history() != null && !v.history().isEmpty()
                                        ? v.history()
                                                .get(v.history().size() - 1)
                                                .status()
                                        : "IDLE");
                long lastFinished = (v.history() != null && !v.history().isEmpty())
                        ? v.history().get(v.history().size() - 1).time()
                        : 0L;
                long lastRows = (v.history() != null && !v.history().isEmpty())
                        ? v.history().get(v.history().size() - 1).written()
                        : 0L;
                String err = v.pauseReason() != null
                        ? v.pauseReason()
                        : (v.history() != null && !v.history().isEmpty()
                                ? v.history().get(v.history().size() - 1).message()
                                : null);
                items.add(new ScheduledItem(
                        "API_PULL",
                        v.id(),
                        v.name(),
                        v.endpoint() + " -> " + v.target().table(),
                        sched,
                        (v.intervalMinutes() > 0 || v.cron() != null) && !v.paused(),
                        status,
                        v.nextAt(),
                        lastFinished,
                        lastRows,
                        err));
            }
        }
        items.sort(Comparator.comparing(ScheduledItem::kind).thenComparing(ScheduledItem::name));
        int enabled = 0;
        int running = 0;
        int failed = 0;
        Long nextFire = null;
        for (ScheduledItem item : items) {
            if (item.enabled()) enabled++;
            if ("RUNNING".equals(item.status())) running++;
            if ("FAILED".equals(item.status()) || "INTERRUPTED".equals(item.status())) failed++;
            if (item.enabled() && item.nextAt() > 0 && (nextFire == null || item.nextAt() < nextFire)) {
                nextFire = item.nextAt();
            }
        }
        return new Overview(items.size(), enabled, running, failed, nextFire, List.copyOf(items));
    }

    /** 校验 5 段 UTC Cron 表达式并计算未来 count 次（默认 5 次）触发时间。 */
    public static CronPreview previewCron(String expression, int count, long nowMs, ZoneId localZone) {
        int n = Math.max(1, Math.min(10, count <= 0 ? 5 : count));
        ZoneId zone = localZone == null ? ZoneId.of("Asia/Shanghai") : localZone;
        List<Long> millis = new ArrayList<>(n);
        List<String> utcTimes = new ArrayList<>(n);
        List<String> localTimes = new ArrayList<>(n);
        long cursor = nowMs;
        for (int i = 0; i < n; i++) {
            long next = JdbcBatchSchedule.next(expression, cursor);
            millis.add(next);
            Instant inst = Instant.ofEpochMilli(next);
            utcTimes.add(DISPLAY_FMT.format(inst.atZone(ZoneOffset.UTC)) + " UTC");
            localTimes.add(DISPLAY_FMT.format(inst.atZone(zone)) + " (" + zone.getId() + ")");
            cursor = next;
        }
        return new CronPreview(
                expression.trim(), zone.getId(), List.copyOf(millis), List.copyOf(utcTimes), List.copyOf(localTimes));
    }

    /** 批量为多张源表创建同一调度周期的无日志 JDBC 定时同步任务。 */
    public BatchCreateResult batchCreateJdbcJobs(BatchCreateRequest req) {
        if (req == null || req.sourceTables() == null || req.sourceTables().isEmpty()) {
            throw new IllegalArgumentException("请至少填写一张源表");
        }
        List<String> tables = req.sourceTables().stream()
                .filter(s -> s != null && !s.isBlank())
                .map(String::trim)
                .toList();
        if (tables.isEmpty() || tables.size() > MAX_BATCH_TABLES) {
            throw new IllegalArgumentException("单次批量创建支持 1 至 " + MAX_BATCH_TABLES + " 张源表");
        }
        Set<String> dedup = new HashSet<>();
        String namePrefix = (req.namePrefix() == null || req.namePrefix().isBlank())
                ? "定时同步"
                : req.namePrefix().trim();
        String tablePrefix =
                req.targetPrefix() == null ? "" : req.targetPrefix().trim();
        int batchSize = req.batchSize() <= 0 ? 500 : req.batchSize();
        String mode = (req.mode() == null || req.mode().isBlank())
                ? "FULL"
                : req.mode().trim();

        // Pre-validate every table input before mutating ledger
        List<JdbcBatchSyncService.Input> inputs = new ArrayList<>(tables.size());
        for (String srcTable : tables) {
            if (!dedup.add(srcTable.toLowerCase(Locale.ROOT))) {
                throw new IllegalArgumentException("批量源表列表包含重复表: " + srcTable);
            }
            String leaf = srcTable.contains(".") ? srcTable.substring(srcTable.indexOf('.') + 1) : srcTable;
            String targetTable = tablePrefix + (req.lowerCaseTableName() ? leaf.toLowerCase(Locale.ROOT) : leaf);
            String jobName = namePrefix + " - " + leaf;
            if (jobName.length() > 128) {
                jobName = jobName.substring(0, 128);
            }
            var input = new JdbcBatchSyncService.Input(
                    jobName,
                    req.sourceId(),
                    req.targetId(),
                    srcTable,
                    targetTable,
                    mode,
                    req.timeColumn(),
                    req.cron() != null && !req.cron().isBlank() ? 0 : req.intervalMinutes(),
                    batchSize,
                    req.lookbackMinutes(),
                    req.targetNamespace(),
                    Map.of(),
                    req.cron(),
                    req.autoCreate(),
                    null,
                    req.starStreamLoad(),
                    req.maxRetries(),
                    req.pageDelayMs());
            JdbcBatchSyncService.validate(input);
            inputs.add(input);
        }

        List<JdbcBatchSyncService.Job> created = new ArrayList<>(inputs.size());
        boolean hasSchedule =
                req.intervalMinutes() > 0 || (req.cron() != null && !req.cron().isBlank());
        for (var input : inputs) {
            var job = jdbcBatch.add(input);
            if (req.startEnabled() && hasSchedule) {
                job = jdbcBatch.action(job.id(), "resume");
            }
            created.add(job);
        }
        return new BatchCreateResult(created.size(), List.copyOf(created));
    }

    /** 维护窗口一键全部暂停或恢复非 CDC 定时同步任务。 */
    public BulkActionResult bulkAction(String action) throws IOException {
        if (!"pause-all".equals(action) && !"resume-all".equals(action)) {
            throw new IllegalArgumentException("仅支持 pause-all 或 resume-all");
        }
        boolean pause = "pause-all".equals(action);
        int affected = 0;
        int skipped = 0;
        for (JdbcBatchSyncService.Job job : jdbcBatch.list()) {
            if ("RUNNING".equals(job.status())) {
                skipped++;
                continue;
            }
            boolean hasSchedule =
                    job.config().intervalMinutes() > 0 || job.config().cron() != null;
            if (pause && job.enabled()) {
                jdbcBatch.action(job.id(), "pause");
                affected++;
            } else if (!pause
                    && !job.enabled()
                    && hasSchedule
                    && !"FAILED".equals(job.status())
                    && !"INTERRUPTED".equals(job.status())) {
                jdbcBatch.action(job.id(), "resume");
                affected++;
            } else {
                skipped++;
            }
        }
        if (apiPull != null) {
            for (ApiPullService.View v : apiPull.list()) {
                if (v.running() || (v.intervalMinutes() <= 0 && v.cron() == null)) {
                    skipped++;
                    continue;
                }
                if (pause && !v.paused()) {
                    apiPull.pause(v.id(), true);
                    affected++;
                } else if (!pause && v.paused() && v.pauseReason() == null) {
                    apiPull.pause(v.id(), false);
                    affected++;
                } else {
                    skipped++;
                }
            }
        }
        return new BulkActionResult(action, affected, skipped);
    }
}
