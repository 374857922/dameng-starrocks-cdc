package com.dm8.cdc.platform.service;

import com.dm8.cdc.platform.model.PlatformModels.DataSourceConfig;
import com.dm8.cdc.platform.store.PlatformStore;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.math.BigDecimal;
import java.nio.channels.FileChannel;
import java.nio.file.*;
import java.sql.*;
import java.time.*;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.concurrent.*;

/**
 * Experimental MySQL polling, without replication permissions.
 * A run freezes a source read view, commits bounded target pages, and advances
 * the durable watermark after confirmed pages for append-only ID mode; FULL/TIME replay the round on failure.
 */
public final class JdbcBatchSyncService implements AutoCloseable {
    public record Input(
            String name,
            String sourceId,
            String targetId,
            String sourceTable,
            String targetTable,
            String mode,
            String timeColumn,
            int intervalMinutes,
            int batchSize,
            int lookbackMinutes,
            String targetNamespace,
            Map<String, String> columnMapping,
            String cron,
            boolean autoCreate,
            String sourceQuery,
            boolean starStreamLoad,
            int maxRetries,
            int pageDelayMs) {
        public Input(
                String name,
                String sourceId,
                String targetId,
                String sourceTable,
                String targetTable,
                String mode,
                String timeColumn,
                int intervalMinutes,
                int batchSize,
                int lookbackMinutes) {
            this(
                    name,
                    sourceId,
                    targetId,
                    sourceTable,
                    targetTable,
                    mode,
                    timeColumn,
                    intervalMinutes,
                    batchSize,
                    lookbackMinutes,
                    null,
                    null,
                    null,
                    false,
                    null,
                    false,
                    0,
                    0);
        }

        public Input(
                String name,
                String sourceId,
                String targetId,
                String sourceTable,
                String targetTable,
                String mode,
                String timeColumn,
                int intervalMinutes,
                int batchSize,
                int lookbackMinutes,
                String targetNamespace,
                Map<String, String> columnMapping,
                String cron) {
            this(
                    name,
                    sourceId,
                    targetId,
                    sourceTable,
                    targetTable,
                    mode,
                    timeColumn,
                    intervalMinutes,
                    batchSize,
                    lookbackMinutes,
                    targetNamespace,
                    columnMapping,
                    cron,
                    false,
                    null,
                    false,
                    0,
                    0);
        }

        public Input(
                String name,
                String sourceId,
                String targetId,
                String sourceTable,
                String targetTable,
                String mode,
                String timeColumn,
                int intervalMinutes,
                int batchSize,
                int lookbackMinutes,
                String targetNamespace,
                Map<String, String> columnMapping,
                String cron,
                boolean autoCreate) {
            this(
                    name,
                    sourceId,
                    targetId,
                    sourceTable,
                    targetTable,
                    mode,
                    timeColumn,
                    intervalMinutes,
                    batchSize,
                    lookbackMinutes,
                    targetNamespace,
                    columnMapping,
                    cron,
                    autoCreate,
                    null,
                    false,
                    0,
                    0);
        }

        public Input(
                String name,
                String sourceId,
                String targetId,
                String sourceTable,
                String targetTable,
                String mode,
                String timeColumn,
                int intervalMinutes,
                int batchSize,
                int lookbackMinutes,
                String targetNamespace,
                Map<String, String> columnMapping,
                String cron,
                boolean autoCreate,
                String sourceQuery) {
            this(
                    name,
                    sourceId,
                    targetId,
                    sourceTable,
                    targetTable,
                    mode,
                    timeColumn,
                    intervalMinutes,
                    batchSize,
                    lookbackMinutes,
                    targetNamespace,
                    columnMapping,
                    cron,
                    autoCreate,
                    sourceQuery,
                    false,
                    0,
                    0);
        }

        public Input {
            sourceQuery = sourceQuery == null || sourceQuery.isBlank() ? null : sourceQuery.trim();
            cron = cron == null || cron.isBlank() ? null : cron.trim();
            columnMapping = columnMapping == null ? Map.of() : Map.copyOf(columnMapping);
        }
    }

    public record Job(
            String id,
            Input config,
            String fingerprint,
            boolean enabled,
            boolean requested,
            long nextAt,
            String status,
            String watermark,
            long lastRows,
            long lastStarted,
            long lastFinished,
            String error,
            List<Run> history,
            int retryAttempt) {
        public Job {
            history = history == null ? List.of() : List.copyOf(history);
        }
    }

    public record Run(long started, long finished, String status, long committedRows, String watermark, String error) {}

    @FunctionalInterface
    interface PageObserver {
        void committed(long rows, String idWatermark);
    }

    public record Ledger(List<Job> jobs) {}

    record Column(String type, String definition, String nullable, String extra, String collation) {}

    record Result(String watermark, long rows) {}

    public record PreviewColumn(
            String sourceName,
            String targetName,
            String normalizedType,
            String definition,
            boolean primaryKey,
            boolean nullable) {}

    public record PreviewResult(
            String sourceType,
            String sourceTable,
            String targetType,
            String targetTable,
            List<String> primaryKeys,
            List<PreviewColumn> columns,
            String autoCreateDdl,
            List<String> warnings) {}

    private static final org.slf4j.Logger LOG = org.slf4j.LoggerFactory.getLogger(JdbcBatchSyncService.class);
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final DateTimeFormatter TIME =
            DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSSSSS", Locale.ROOT);
    private static final Set<String> NUMERIC_KEYS = Set.of("tinyint", "smallint", "mediumint", "int", "bigint");
    private static final Set<String> TYPES = Set.of(
            "tinyint",
            "smallint",
            "mediumint",
            "int",
            "bigint",
            "decimal",
            "float",
            "double",
            "char",
            "varchar",
            "binary",
            "varbinary",
            "tinytext",
            "text",
            "mediumtext",
            "longtext",
            "tinyblob",
            "blob",
            "mediumblob",
            "longblob",
            "date",
            "datetime",
            "timestamp",
            "time",
            "year",
            "bit");
    private final PlatformStore store;
    private final TaskRunnerService runner;
    private final Path file;
    private final Map<String, Job> jobs = new LinkedHashMap<>();
    private final Set<String> activeTargets = new HashSet<>();
    private final int maxConcurrentJobs = EmbeddedAdmission.setting("CDC_JDBC_BATCH_WORKERS", 2, 1, 8);
    private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "jdbc-batch-scheduler");
        t.setDaemon(true);
        return t;
    });
    private final ExecutorService workers = Executors.newFixedThreadPool(maxConcurrentJobs, r -> {
        Thread t = new Thread(r, "jdbc-batch-worker");
        t.setDaemon(true);
        return t;
    });
    private boolean closed;
    private boolean started;

    public JdbcBatchSyncService(Path data, PlatformStore store, TaskRunnerService runner) throws IOException {
        this.store = store;
        this.runner = runner;
        this.file = data.resolve("jdbc-batch-sync.json");
        if (Files.exists(file)) {
            Ledger ledger = JSON.readValue(file.toFile(), Ledger.class);
            if (ledger.jobs() == null || ledger.jobs().size() > 64) throw new IOException("Invalid JDBC batch ledger");
            for (Job j : ledger.jobs()) {
                validate(j.config());
                if (j.id() == null || jobs.containsKey(j.id())) throw new IOException("Invalid JDBC batch job ID");
                if ("RUNNING".equals(j.status())) {
                    j = new Job(
                            j.id(),
                            j.config(),
                            j.fingerprint(),
                            false,
                            false,
                            j.nextAt(),
                            "INTERRUPTED",
                            j.watermark(),
                            j.lastRows(),
                            j.lastStarted(),
                            System.currentTimeMillis(),
                            "上次执行中断，请核对目标后恢复",
                            appendHistory(
                                    j, "INTERRUPTED", System.currentTimeMillis(), j.lastRows(), j.watermark(), "执行中断"),
                            0);
                }
                jobs.put(j.id(), j);
            }
            persist(jobs);
        }
    }

    public synchronized void start() {
        if (closed || started) return;
        started = true;
        scheduler.scheduleWithFixedDelay(this::tickSafe, 0, 5, TimeUnit.SECONDS);
    }

    public synchronized List<Job> list() {
        return List.copyOf(jobs.values());
    }

    /** 创建前只读预检（Dry-Run）：校验源表主键/字段兼容性，并在开启自动建表时生成目标 DDL 预览。 */
    public PreviewResult preview(Input c) throws SQLException {
        validate(c);
        DataSourceConfig s;
        DataSourceConfig t;
        synchronized (this) {
            if (closed) throw new IllegalStateException("服务已关闭");
            s = endpoint(c.sourceId(), true);
            t = endpoint(c.targetId(), false);
        }
        var sourceDialect = JdbcBatchSourceDialect.of(s.type);
        var srcRef = sourceDialect.resolveTable(s, c.sourceTable());
        if (c.sourceQuery() != null && !sourceDialect.isMysql()) {
            throw new IllegalArgumentException("自定义 SQL 仅支持 MySQL 源库");
        }
        try (Connection read = connect(s)) {
            sourceDialect.initReadSession(read);
            Map<String, Column> cols = sourceDialect.isMysql()
                    ? columns(read, srcRef.schema(), srcRef.table())
                    : sourceDialect.loadColumns(read, srcRef);
            List<String> keys = sourceDialect.isMysql()
                    ? keys(read, srcRef.schema(), srcRef.table(), false)
                    : sourceDialect.loadPrimaryKeys(read, srcRef);
            return previewFromMetadata(c, s, t, sourceDialect, srcRef, cols, keys);
        }
    }

    static PreviewResult previewFromMetadata(
            Input c,
            DataSourceConfig s,
            DataSourceConfig t,
            JdbcBatchSourceDialect sourceDialect,
            JdbcBatchSourceDialect.SourceTableRef srcRef,
            Map<String, Column> cols,
            List<String> keys) {
        validate(c);
        if (TaskRunnerService.sameEndpoint(s, t)) {
            throw new IllegalArgumentException("首版不允许同一数据库实例作为源和目标");
        }
        String ns = namespace(c, t);
        if (c.starStreamLoad() && !"starrocks".equalsIgnoreCase(t.type)) {
            throw new IllegalArgumentException("Stream Load 仅适用于 StarRocks");
        }
        if (c.autoCreate() && !Set.of("mysql", "tidb", "postgres", "starrocks").contains(t.type.toLowerCase(Locale.ROOT))) {
            throw new IllegalArgumentException("自动建表目前仅支持 MySQL/TiDB/PostgreSQL/StarRocks");
        }
        if (keys == null || keys.isEmpty()) {
            throw new IllegalArgumentException("源表缺少物理主键");
        }
        List<String> names = new ArrayList<>(cols.keySet());
        Map<String, String> map = mapping(c, names);
        List<String> warnings = new ArrayList<>();
        for (String k : keys) {
            Column col = cols.get(k);
            if (col == null) throw new IllegalArgumentException("主键列不存在: " + k);
            boolean stringKey = Set.of("varchar", "char").contains(col.type());
            if (!NUMERIC_KEYS.contains(col.type()) && !stringKey) {
                throw new IllegalArgumentException("主键必须为整数或 VARCHAR/CHAR: " + k);
            }
            if (stringKey && sourceDialect.isMysql()
                    && (col.collation() == null || !col.collation().endsWith("_bin"))) {
                warnings.add("主键列 " + k + " 使用非二进制排序规则（" + col.collation() + "），分页游标按数据库默认排序推进。");
            }
        }
        String key = keys.get(0);
        if ("ID".equals(c.mode())
                && (keys.size() != 1
                        || !NUMERIC_KEYS.contains(cols.get(key).type())
                        || (sourceDialect.isMysql() && !cols.get(key).extra().contains("auto_increment")))) {
            throw new IllegalArgumentException("ID 增量要求单列整数自增主键");
        }
        if ("TIME".equals(c.mode())) {
            Column timeCol = cols.get(c.timeColumn());
            if (timeCol == null
                    || !Set.of("datetime", "timestamp").contains(timeCol.type())
                    || !"NO".equals(timeCol.nullable())) {
                throw new IllegalArgumentException("时间字段必须为非空 DATETIME/TIMESTAMP");
            }
        }
        boolean sameMysql = sourceDialect.isMysql() && "mysql".equalsIgnoreCase(t.type);
        if (!sameMysql && cols.values().stream().anyMatch(col -> "timestamp".equals(col.type()))) {
            throw new IllegalArgumentException("跨库暂不支持带时区 TIMESTAMP 语义，请使用 DATETIME / TIMESTAMP WITHOUT TIME ZONE");
        }
        String ddl = null;
        if (c.autoCreate()) {
            String targetType = t.type.toLowerCase(Locale.ROOT);
            if ("mysql".equals(targetType)) {
                if (!sameMysql) {
                    throw new IllegalArgumentException("此跨库目标暂不支持自动建表");
                }
                ddl = createMysqlSql(table(ns, c.targetTable()), cols, keys, map);
            } else if ("postgres".equals(targetType)) {
                ddl = JdbcBatchTarget.postgresCreateSql(ns, c.targetTable(), cols, keys, map);
            } else if ("starrocks".equals(targetType)) {
                int buckets = EmbeddedAdmission.setting("CDC_BATCH_STARROCKS_BUCKETS", 4, 1, 1024);
                int replication = EmbeddedAdmission.setting("CDC_BATCH_STARROCKS_REPLICATION_NUM", 1, 1, 5);
                ddl = JdbcBatchTarget.starRocksCreateSql(ns, c.targetTable(), cols, keys, map, buckets, replication);
                warnings.add("StarRocks 自动建表已对 VARCHAR 字段按 UTF-8 3 倍字节安全放大，主键列自动前置。");
            }
        }
        if (c.starStreamLoad() && names.stream().map(map::get).anyMatch("__op"::equalsIgnoreCase)) {
            throw new IllegalArgumentException("禁止 Stream Load __op 保留列");
        }
        List<PreviewColumn> previewCols = new ArrayList<>(names.size());
        for (String name : names) {
            Column col = cols.get(name);
            previewCols.add(new PreviewColumn(
                    name,
                    map.get(name),
                    col.type(),
                    col.definition(),
                    keys.contains(name),
                    !"NO".equals(col.nullable())));
        }
        return new PreviewResult(
                sourceDialect.type(),
                srcRef.schema() + "." + srcRef.table(),
                t.type.toLowerCase(Locale.ROOT),
                ns + "." + c.targetTable(),
                List.copyOf(keys),
                List.copyOf(previewCols),
                ddl,
                List.copyOf(warnings));
    }

    public synchronized Job add(Input c) {
        validate(c);
        if (closed || jobs.size() >= 64) throw new IllegalStateException("任务数量已达上限或服务已关闭");
        DataSourceConfig s = endpoint(c.sourceId(), true), t = endpoint(c.targetId(), false);
        var sourceDialect = JdbcBatchSourceDialect.of(s.type);
        sourceDialect.resolveTable(s, c.sourceTable());
        namespace(c, t);
        if (c.starStreamLoad() && !"starrocks".equalsIgnoreCase(t.type))
            throw new IllegalArgumentException("Stream Load 仅适用于 StarRocks");
        if (c.sourceQuery() != null) {
            if (!sourceDialect.isMysql()) throw new IllegalArgumentException("自定义 SQL 仅支持 MySQL 源库");
            JdbcBatchQuery.parse(c.sourceQuery(), s.databaseName, c.sourceTable());
        }
        if (c.autoCreate() && !Set.of("mysql", "tidb", "postgres", "starrocks").contains(t.type.toLowerCase(Locale.ROOT)))
            throw new IllegalArgumentException("自动建表目前仅支持 MySQL/TiDB/PostgreSQL/StarRocks");
        if (TaskRunnerService.sameEndpoint(s, t)) throw new IllegalArgumentException("首版不允许同一数据库实例作为源和目标");
        for (Job j : jobs.values()) {
            DataSourceConfig other = store.findDataSource(j.config().targetId());
            if (TaskRunnerService.sameEndpoint(other, t)
                    && j.config().targetTable().equalsIgnoreCase(c.targetTable()))
                throw new IllegalArgumentException("已有任务使用相同目标表");
        }
        Job j = new Job(
                UUID.randomUUID().toString(),
                c,
                fingerprint(s, t),
                false,
                false,
                0,
                "IDLE",
                null,
                0,
                0,
                0,
                null,
                List.of(),
                0);
        save(j);
        return j;
    }

    /** 在线更新已停止的批同步任务配置；当源/目标表或模式变化时自动重置旧水位。 */
    public synchronized Job update(String id, Input c) {
        Job existing = jobs.get(id);
        if (closed || existing == null) throw new IllegalArgumentException("任务不存在或服务已关闭");
        if ("RUNNING".equals(existing.status())) throw new IllegalStateException("任务执行中，请等待本轮结束后再编辑");
        validate(c);
        DataSourceConfig s = endpoint(c.sourceId(), true), t = endpoint(c.targetId(), false);
        var sourceDialect = JdbcBatchSourceDialect.of(s.type);
        sourceDialect.resolveTable(s, c.sourceTable());
        namespace(c, t);
        if (c.starStreamLoad() && !"starrocks".equalsIgnoreCase(t.type))
            throw new IllegalArgumentException("Stream Load 仅适用于 StarRocks");
        if (c.sourceQuery() != null) {
            if (!sourceDialect.isMysql()) throw new IllegalArgumentException("自定义 SQL 仅支持 MySQL/TiDB 源库");
            JdbcBatchQuery.parse(c.sourceQuery(), s.databaseName, c.sourceTable());
        }
        if (c.autoCreate() && !Set.of("mysql", "tidb", "postgres", "starrocks").contains(t.type.toLowerCase(Locale.ROOT)))
            throw new IllegalArgumentException("自动建表目前仅支持 MySQL/TiDB/PostgreSQL/StarRocks");
        if (TaskRunnerService.sameEndpoint(s, t)) throw new IllegalArgumentException("不允许同一数据库实例作为源和目标");
        for (Job otherJob : jobs.values()) {
            if (otherJob.id().equals(id)) continue;
            DataSourceConfig other = store.findDataSource(otherJob.config().targetId());
            if (TaskRunnerService.sameEndpoint(other, t)
                    && otherJob.config().targetTable().equalsIgnoreCase(c.targetTable()))
                throw new IllegalArgumentException("已有其他任务使用相同目标表: " + c.targetTable());
        }
        boolean keepWatermark = Objects.equals(existing.config().sourceId(), c.sourceId())
                && Objects.equals(existing.config().targetId(), c.targetId())
                && Objects.equals(existing.config().sourceTable(), c.sourceTable())
                && Objects.equals(existing.config().targetTable(), c.targetTable())
                && Objects.equals(existing.config().mode(), c.mode())
                && Objects.equals(existing.config().timeColumn(), c.timeColumn());
        boolean hasSchedule = c.intervalMinutes() > 0 || c.cron() != null;
        boolean enabled = existing.enabled() && hasSchedule;
        long now = System.currentTimeMillis();
        long nextAt = enabled ? nextAt(c, now) : 0;
        Job updated = new Job(
                id,
                c,
                fingerprint(s, t),
                enabled,
                false,
                nextAt,
                "IDLE",
                keepWatermark ? existing.watermark() : null,
                existing.lastRows(),
                existing.lastStarted(),
                existing.lastFinished(),
                null,
                existing.history(),
                0);
        save(updated);
        return updated;
    }

    /** 重置或回退任务增量水位（传空字符串表示清空水位，下次执行从头开始）。 */
    public synchronized Job resetWatermark(String id, String rawWatermark) {
        Job existing = jobs.get(id);
        if (closed || existing == null) throw new IllegalArgumentException("任务不存在或服务已关闭");
        if ("RUNNING".equals(existing.status())) throw new IllegalStateException("任务执行中，请等待本轮结束后再重置水位");
        String normalized = rawWatermark == null || rawWatermark.isBlank() ? null : rawWatermark.trim();
        if (normalized != null) {
            String mode = existing.config().mode();
            if ("ID".equals(mode)) {
                try {
                    new BigDecimal(normalized);
                } catch (NumberFormatException e) {
                    throw new IllegalArgumentException("ID 增量水位必须为有效整数");
                }
            } else if ("TIME".equals(mode)) {
                try {
                    LocalDateTime parsed = LocalDateTime.parse(normalized.replace(' ', 'T'));
                    normalized = parsed.format(TIME);
                } catch (Exception e) {
                    throw new IllegalArgumentException("时间增量水位格式无效，请使用 YYYY-MM-DD HH:mm:ss");
                }
            } else {
                normalized = null;
            }
        }
        Job reset = new Job(
                id,
                existing.config(),
                existing.fingerprint(),
                existing.enabled(),
                false,
                existing.nextAt(),
                "IDLE",
                normalized,
                existing.lastRows(),
                existing.lastStarted(),
                existing.lastFinished(),
                null,
                existing.history(),
                0);
        save(reset);
        return reset;
    }

    public synchronized Job action(String id, String action) {
        Job j = jobs.get(id);
        if (closed || j == null) throw new IllegalArgumentException("任务不存在或服务已关闭");
        if ("RUNNING".equals(j.status())) throw new IllegalStateException("任务执行中，请等待本轮结束");
        long now = System.currentTimeMillis();
        switch (action) {
            case "resume" -> {
                if (j.config().intervalMinutes() == 0 && j.config().cron() == null)
                    throw new IllegalArgumentException("手动任务没有定时周期");
                j = new Job(
                        id,
                        j.config(),
                        j.fingerprint(),
                        true,
                        false,
                        j.config().cron() == null ? now : nextAt(j.config(), now),
                        "IDLE",
                        j.watermark(),
                        j.lastRows(),
                        j.lastStarted(),
                        j.lastFinished(),
                        null,
                        j.history(),
                        0);
            }
            case "pause" -> j = new Job(
                    id,
                    j.config(),
                    j.fingerprint(),
                    false,
                    false,
                    j.nextAt(),
                    "IDLE",
                    j.watermark(),
                    j.lastRows(),
                    j.lastStarted(),
                    j.lastFinished(),
                    null,
                    j.history(),
                    0);
            case "run" -> j = new Job(
                    id,
                    j.config(),
                    j.fingerprint(),
                    j.enabled(),
                    true,
                    now,
                    "QUEUED",
                    j.watermark(),
                    j.lastRows(),
                    j.lastStarted(),
                    j.lastFinished(),
                    null,
                    j.history(),
                    0);
            case "delete" -> {
                Map<String, Job> next = new LinkedHashMap<>(jobs);
                next.remove(id);
                replace(next);
                return j;
            }
            default -> throw new IllegalArgumentException("未知任务操作");
        }
        save(j);
        return j;
    }

    private void tickSafe() {
        try {
            tick();
        } catch (Exception e) {
            LOG.error("JDBC batch scheduler error: {}", e.getClass().getSimpleName());
        }
    }

    private void tick() {
        List<Job> dispatch = new ArrayList<>();
        synchronized (this) {
            if (closed) return;
            long now = System.currentTimeMillis();
            int available = maxConcurrentJobs - activeTargets.size();
            if (available <= 0) return;
            List<Job> candidates = jobs.values().stream()
                    .filter(x -> !"RUNNING".equals(x.status()) && (x.requested() || x.enabled()) && x.nextAt() <= now)
                    .sorted(Comparator.comparingLong(Job::nextAt))
                    .toList();
            for (Job candidate : candidates) {
                if (dispatch.size() >= available) break;
                String targetKey = targetLockKey(candidate.config());
                if (!activeTargets.add(targetKey)) continue;
                Job running = new Job(
                        candidate.id(),
                        candidate.config(),
                        candidate.fingerprint(),
                        candidate.enabled(),
                        false,
                        candidate.nextAt(),
                        "RUNNING",
                        candidate.watermark(),
                        0,
                        now,
                        0,
                        null,
                        candidate.history(),
                        candidate.retryAttempt());
                try {
                    save(running);
                    dispatch.add(running);
                } catch (RuntimeException e) {
                    activeTargets.remove(targetKey);
                    throw e;
                }
            }
        }
        for (Job job : dispatch) {
            workers.submit(() -> runJob(job));
        }
    }

    private static String targetLockKey(Input c) {
        String ns = c.targetNamespace() == null ? "" : c.targetNamespace().toLowerCase(Locale.ROOT);
        return c.targetId() + ":" + ns + "." + c.targetTable().toLowerCase(Locale.ROOT);
    }

    private void runJob(Job j) {
        Result result = null;
        String error = null;
        boolean retryable = false;
        try {
            Input c = j.config();
            DataSourceConfig s, t;
            TaskRunnerService.RepairLease lease;
            synchronized (runner) {
                s = endpoint(c.sourceId(), true);
                t = endpoint(c.targetId(), false);
                if (!fingerprint(s, t).equals(j.fingerprint())) throw new IllegalStateException("数据源连接配置已变化");
                lease = runner.reserveRepair(s, t);
            }
            try (lease) {
                String jobId = j.id();
                result = execute(c, s, t, j.watermark(), (rows, mark) -> progress(jobId, rows, mark));
            }
        } catch (Exception e) {
            retryable =
                    e instanceof ConfirmedRollback && !Thread.currentThread().isInterrupted();
            error = sanitizeError(e);
            LOG.warn("JDBC batch {} failed: {}", j.id(), error);
        }
        synchronized (this) {
            activeTargets.remove(targetLockKey(j.config()));
            long now = System.currentTimeMillis();
            // Fail closed: any ambiguous commit or partial run requires operator review.
            Job progress = jobs.get(j.id());
            boolean retry = !closed
                    && error != null
                    && retryable
                    && j.retryAttempt() < j.config().maxRetries();
            String status = error == null ? "SUCCESS" : retry ? "RETRY_WAIT" : "FAILED";
            String mark = result == null ? progress.watermark() : result.watermark();
            long rows = result == null ? progress.lastRows() : result.rows();
            Job end = new Job(
                    j.id(),
                    j.config(),
                    j.fingerprint(),
                    (error == null || retry) && j.enabled(),
                    retry,
                    error == null ? nextAt(j.config(), now) : retry ? now + retryDelayMs(j.retryAttempt()) : now,
                    status,
                    mark,
                    rows,
                    j.lastStarted(),
                    now,
                    error,
                    appendHistory(progress, status, now, rows, mark, error),
                    retry ? j.retryAttempt() + 1 : 0);
            try {
                save(end);
            } catch (RuntimeException e) {
                // Keep RUNNING in memory and on disk; never dispatch again after a ledger failure.
                LOG.error("JDBC batch {} cannot persist final result; restart and reconcile", j.id());
            }
        }
    }

    static long retryDelayMs(int attempt) {
        return 30000L << Math.min(4, Math.max(0, attempt));
    }

    static boolean transientRollback(SQLException e) {
        return "40001".equals(e.getSQLState()) || "40P01".equals(e.getSQLState()) || e.getErrorCode() == 1205;
    }

    private static final class ConfirmedRollback extends SQLException {
        ConfirmedRollback(SQLException e) {
            super("Target transaction rolled back", e.getSQLState(), e.getErrorCode(), e);
        }
    }

    public static String sanitizeError(Throwable e) {
        if (e == null) return "未知执行错误";
        if (e instanceof StarRocksResyncLoad.LoadFailure load) {
            return "Stream Load 未确认，核对导入标签 " + load.label();
        }
        String raw = e.getMessage() == null ? "" : e.getMessage().replaceAll("[\\r\\n]+", " ").trim();
        raw = raw.replaceAll("(?i)(password|passwd|secret|token|apikey|api_key)\\s*[:=]\\s*[^\\s,;\"'&]+", "$1=******");
        if (raw.length() > 240) raw = raw.substring(0, 240) + "...";
        if (e instanceof SQLException sql) {
            String state = sql.getSQLState() == null ? "-" : sql.getSQLState();
            return raw.isEmpty() ? "数据库执行失败，SQLSTATE=" + state : "数据库执行失败（SQLSTATE=" + state + "）：" + raw;
        }
        if (e instanceof IllegalArgumentException || e instanceof IllegalStateException) {
            return raw.isEmpty() ? "配置校验失败：" + e.getClass().getSimpleName() : raw;
        }
        return raw.isEmpty() ? "执行失败：" + e.getClass().getSimpleName() : e.getClass().getSimpleName() + "：" + raw;
    }

    private static List<Run> appendHistory(Job j, String status, long finished, long rows, String mark, String error) {
        List<Run> h = new ArrayList<>(j.history());
        h.add(new Run(j.lastStarted(), finished, status, rows, mark, error));
        return List.copyOf(h.subList(Math.max(0, h.size() - 32), h.size()));
    }

    private static long nextAt(Input c, long now) {
        return c.cron() == null
                ? now + TimeUnit.MINUTES.toMillis(c.intervalMinutes())
                : JdbcBatchSchedule.next(c.cron(), now);
    }

    private synchronized void progress(String id, long rows, String idWatermark) {
        Job j = jobs.get(id);
        if (j == null || !"RUNNING".equals(j.status())) throw new IllegalStateException("任务状态已改变");
        save(new Job(
                j.id(),
                j.config(),
                j.fingerprint(),
                j.enabled(),
                false,
                j.nextAt(),
                j.status(),
                idWatermark == null ? j.watermark() : idWatermark,
                rows,
                j.lastStarted(),
                0,
                null,
                j.history(),
                j.retryAttempt()));
    }

    private DataSourceConfig endpoint(String id, boolean source) {
        DataSourceConfig ds = store.findDataSource(id);
        if (ds == null
                || ds.type == null
                || !(source
                                ? JdbcBatchSourceDialect.SUPPORTED_SOURCES
                                : Set.of("mysql", "tidb", "postgres", "kingbase", "dameng", "starrocks"))
                        .contains(ds.type.toLowerCase(Locale.ROOT)))
            throw new IllegalArgumentException("不支持的 JDBC 源或目标类型");
        String norm = ds.type.toLowerCase(Locale.ROOT);
        if (source && ("mysql".equals(norm) || "tidb".equals(norm))) identifier(ds.databaseName);
        return ds;
    }

    static String namespace(Input c, DataSourceConfig dst) {
        String ns =
                c.targetNamespace() == null || c.targetNamespace().isBlank() ? dst.databaseName : c.targetNamespace();
        identifier(ns);
        String dstType = dst.type == null ? "" : dst.type.toLowerCase(Locale.ROOT);
        if (Set.of("mysql", "tidb", "starrocks").contains(dstType) && !Objects.equals(ns, dst.databaseName))
            throw new IllegalArgumentException("MySQL/TiDB/StarRocks 目标库必须与数据源配置一致");
        if (Set.of("postgres", "kingbase", "dameng").contains(dstType)
                && (c.targetNamespace() == null || c.targetNamespace().isBlank()))
            throw new IllegalArgumentException("跨库目标必须明确指定 Schema");
        return ns;
    }

    static Map<String, String> mapping(Input c, List<String> names) {
        if (!names.containsAll(c.columnMapping().keySet())) throw new IllegalArgumentException("字段映射源列不存在");
        Map<String, String> out = new LinkedHashMap<>();
        Set<String> unique = new HashSet<>();
        for (String n : names) {
            String to = c.columnMapping().getOrDefault(n, n);
            identifier(to);
            if (!unique.add(to.toLowerCase(Locale.ROOT))) throw new IllegalArgumentException("重复目标列");
            out.put(n, to);
        }
        return out;
    }

    private static String fingerprint(DataSourceConfig a, DataSourceConfig b) {
        try {
            var digest = java.security.MessageDigest.getInstance("SHA-256");
            for (DataSourceConfig d : List.of(a, b)) {
                var identity = Arrays.asList(
                        d.id,
                        d.type,
                        d.host,
                        d.port,
                        d.databaseName,
                        d.username,
                        d.serverTimeZone,
                        d.jdbcParameters == null ? Map.of() : new TreeMap<>(d.jdbcParameters));
                digest.update(JSON.writeValueAsBytes(identity));
                if ("starrocks".equalsIgnoreCase(d.type) && d.loadUrl != null && !d.loadUrl.isBlank())
                    digest.update(JSON.writeValueAsBytes(d.loadUrl));
            }
            return HexFormat.of().formatHex(digest.digest());
        } catch (Exception e) {
            throw new IllegalStateException("Cannot fingerprint endpoints", e);
        }
    }

    static void validate(Input c) {
        if (c == null
                || c.name() == null
                || c.name().isBlank()
                || c.name().length() > 128
                || c.sourceId() == null
                || c.targetId() == null
                || c.sourceId().equals(c.targetId())
                || c.intervalMinutes() < 0
                || c.intervalMinutes() > 1440
                || c.maxRetries() < 0
                || c.maxRetries() > 5
                || c.pageDelayMs() < 0
                || c.pageDelayMs() > 60000
                || c.batchSize() < 1
                || c.batchSize() > (c.starStreamLoad() ? 10000 : 1000)
                || c.lookbackMinutes() < 0
                || c.lookbackMinutes() > 1440
                || c.mode() == null
                || !Set.of("FULL", "ID", "TIME").contains(c.mode())) throw new IllegalArgumentException("无效 JDBC 同步配置");
        if (c.cron() != null) {
            if (c.intervalMinutes() != 0) throw new IllegalArgumentException("Cron 与固定间隔互斥");
            JdbcBatchSchedule.next(c.cron(), System.currentTimeMillis());
        }
        validateSourceTableName(c.sourceTable());
        identifier(c.targetTable());
        if (c.sourceQuery() != null
                && (!"FULL".equals(c.mode()) || c.sourceQuery().length() > 8192))
            throw new IllegalArgumentException("自定义 SQL 仅支持全量 UPSERT，最长8192字符");
        if (c.targetNamespace() != null && !c.targetNamespace().isBlank()) identifier(c.targetNamespace());
        if (c.columnMapping().size() > 128) throw new IllegalArgumentException("字段映射数量过多");
        c.columnMapping().forEach((a, b) -> {
            identifier(a);
            identifier(b);
        });
        if ("TIME".equals(c.mode())) {
            identifier(c.timeColumn());
            if (c.lookbackMinutes() < 1) throw new IllegalArgumentException("时间增量需要回看窗口");
        }
    }

    static void validateSourceTableName(String s) {
        if (s == null || s.isBlank()) throw new IllegalArgumentException("首版仅支持简单 ASCII SQL 标识符");
        int dot = s.indexOf('.');
        if (dot < 0) {
            identifier(s);
            return;
        }
        if (s.indexOf('.', dot + 1) >= 0) throw new IllegalArgumentException("源表名最多允许两段格式 schema.table");
        identifier(s.substring(0, dot));
        identifier(s.substring(dot + 1));
    }

    static String identifier(String s) {
        if (s == null || !s.matches("[A-Za-z_][A-Za-z0-9_]{0,63}"))
            throw new IllegalArgumentException("首版仅支持简单 ASCII SQL 标识符");
        return "`" + s + "`";
    }

    static String table(String db, String name) {
        return identifier(db) + "." + identifier(name);
    }

    private static boolean tableExists(Connection c, String db, String name) throws SQLException {
        try (PreparedStatement p = c.prepareStatement(
                "SELECT 1 FROM information_schema.TABLES WHERE BINARY TABLE_SCHEMA=BINARY ? AND BINARY TABLE_NAME=BINARY ?")) {
            p.setQueryTimeout(30);
            p.setString(1, db);
            p.setString(2, name);
            try (ResultSet r = p.executeQuery()) {
                return r.next();
            }
        }
    }

    static String createMysqlSql(String to, Map<String, Column> cols, List<String> keys, Map<String, String> mapping) {
        List<String> defs = new ArrayList<>();
        for (var entry : cols.entrySet()) {
            Column col = entry.getValue();
            String type = col.definition();
            if (type == null || !type.matches("(?i)[a-z]+(?:\\([0-9]+(?:,[0-9]+)?\\))?(?: unsigned)?"))
                throw new IllegalArgumentException("字段定义不支持自动建表");
            if (!Set.of("", "auto_increment").contains(col.extra()))
                throw new IllegalArgumentException("自动建表暂不支持默认表达式及特殊字段属性");
            String charset = "";
            if (col.collation() != null) {
                String coll = col.collation();
                if (!coll.matches("[a-zA-Z0-9_]+") || !coll.contains("_")) throw new IllegalArgumentException("非法排序规则");
                charset = " CHARACTER SET " + identifier(coll.substring(0, coll.indexOf('_'))) + " COLLATE "
                        + identifier(coll);
            }
            defs.add(identifier(mapping.get(entry.getKey())) + " " + type + charset
                    + ("NO".equals(col.nullable()) ? " NOT NULL" : " NULL")
                    + ("auto_increment".equals(col.extra()) ? " AUTO_INCREMENT" : ""));
        }
        defs.add("PRIMARY KEY ("
                + String.join(
                        ",",
                        keys.stream()
                                .map(mapping::get)
                                .map(JdbcBatchSyncService::identifier)
                                .toList()) + ")");
        return "CREATE TABLE " + to + " (" + String.join(",", defs) + ") ENGINE=InnoDB";
    }

    private static void requireInnoDb(Connection c, String db, String name) throws SQLException {
        try (PreparedStatement p = c.prepareStatement(
                "SELECT ENGINE,TABLE_TYPE FROM information_schema.TABLES WHERE BINARY TABLE_SCHEMA=BINARY ? AND BINARY TABLE_NAME=BINARY ?")) {
            p.setQueryTimeout(60);
            p.setString(1, db);
            p.setString(2, name);
            try (ResultSet r = p.executeQuery()) {
                if (!r.next() || !"InnoDB".equalsIgnoreCase(r.getString(1)) || !"BASE TABLE".equals(r.getString(2)))
                    throw new IllegalArgumentException("只支持预建 InnoDB 基表");
            }
        }
    }

    private static Map<String, Column> columns(Connection c, String db, String name) throws SQLException {
        requireInnoDb(c, db, name);
        Map<String, Column> result = new LinkedHashMap<>();
        try (PreparedStatement p = c.prepareStatement(
                "SELECT COLUMN_NAME,DATA_TYPE,COLUMN_TYPE,IS_NULLABLE,EXTRA,COLLATION_NAME FROM information_schema.COLUMNS WHERE BINARY TABLE_SCHEMA=BINARY ? AND BINARY TABLE_NAME=BINARY ? ORDER BY ORDINAL_POSITION")) {
            p.setQueryTimeout(60);
            p.setString(1, db);
            p.setString(2, name);
            try (ResultSet r = p.executeQuery()) {
                while (r.next()) {
                    String n = r.getString(1), type = r.getString(2), extra = r.getString(5);
                    identifier(n);
                    if (!TYPES.contains(type)
                            || (extra.toUpperCase(Locale.ROOT).contains("VIRTUAL GENERATED")
                                    || extra.toUpperCase(Locale.ROOT).contains("STORED GENERATED")))
                        throw new IllegalArgumentException("存在未支持字段类型或生成列");
                    result.put(n, new Column(type, r.getString(3), r.getString(4), extra, r.getString(6)));
                }
            }
        }
        if (result.isEmpty() || result.size() > 128) throw new IllegalArgumentException("表字段数量不受支持");
        return result;
    }

    private static List<String> keys(Connection c, String db, String name, boolean target) throws SQLException {
        List<String> pk = new ArrayList<>();
        try (PreparedStatement p = c.prepareStatement(
                "SELECT INDEX_NAME,COLUMN_NAME FROM information_schema.STATISTICS WHERE BINARY TABLE_SCHEMA=BINARY ? AND BINARY TABLE_NAME=BINARY ? AND NON_UNIQUE=0 ORDER BY INDEX_NAME,SEQ_IN_INDEX")) {
            p.setQueryTimeout(60);
            p.setString(1, db);
            p.setString(2, name);
            try (ResultSet r = p.executeQuery()) {
                while (r.next()) {
                    if ("PRIMARY".equals(r.getString(1))) pk.add(r.getString(2));
                    else if (target) throw new IllegalArgumentException("目标表存在额外唯一索引，拒绝不安全 UPSERT");
                }
            }
        }
        if (pk.isEmpty() || pk.size() > 4) throw new IllegalArgumentException("要求 1–4 列物理主键");
        return List.copyOf(pk);
    }

    static String upsert(String table, List<String> columns, String key) {
        return upsert(table, columns, List.of(key));
    }

    static String upsert(String table, List<String> columns, List<String> keys) {
        List<String> names =
                columns.stream().map(JdbcBatchSyncService::identifier).toList();
        var updates = columns.stream()
                .filter(n -> !keys.contains(n))
                .map(n -> identifier(n) + "=VALUES(" + identifier(n) + ")")
                .toList();
        if (updates.isEmpty()) updates = List.of(identifier(keys.get(0)) + "=" + identifier(keys.get(0)));
        return "INSERT INTO " + table + " (" + String.join(",", names) + ") VALUES ("
                + String.join(",", Collections.nCopies(names.size(), "?")) + ") ON DUPLICATE KEY UPDATE "
                + String.join(",", updates);
    }
    // Only suppress MySQL's VALUES() deprecation warning, not conversion/truncation warnings.
    static void checkWarnings(SQLWarning warning) throws SQLException {
        for (SQLWarning w = warning; w != null; w = w.getNextWarning()) {
            String msg = w.getMessage();
            if (w.getErrorCode() != 1287
                    || msg == null
                    || !msg.toLowerCase(Locale.ROOT).contains("values function"))
                throw new SQLException("Target write warning", w.getSQLState(), w.getErrorCode());
        }
    }

    static String after(List<String> columns, List<Object> values, List<Object> params) {
        if (columns.isEmpty() || columns.size() != values.size()) throw new IllegalArgumentException("Invalid cursor");
        List<String> terms = new ArrayList<>();
        for (int i = 0; i < columns.size(); i++) {
            List<String> term = new ArrayList<>();
            for (int j = 0; j < i; j++) {
                term.add(identifier(columns.get(j)) + " = ?");
                params.add(values.get(j));
            }
            term.add(identifier(columns.get(i)) + " > ?");
            params.add(values.get(i));
            terms.add("(" + String.join(" AND ", term) + ")");
        }
        return "(" + String.join(" OR ", terms) + ")";
    }

    private static long valueBytes(Object v) {
        if (v == null) return 8;
        if (v instanceof byte[] bytes) return bytes.length + 32L;
        if (v instanceof String s) return s.length() * 6L + 32;
        return 64;
    }

    private static Connection connect(DataSourceConfig ds) throws SQLException {
        String url = DiagnosticService.buildJdbcUrl(ds);
        var props = new Properties();
        props.setProperty("user", ds.username);
        props.setProperty("password", ds.password == null ? "" : ds.password);
        if (Set.of("mysql", "tidb", "starrocks").contains(ds.type.toLowerCase(Locale.ROOT))) {
            props.setProperty("connectTimeout", "15000");
            props.setProperty("socketTimeout", "120000");
        } else if (Set.of("postgres", "kingbase").contains(ds.type.toLowerCase(Locale.ROOT))) {
            props.setProperty("connectTimeout", "15");
            props.setProperty("socketTimeout", "120");
        }
        return DriverManager.getConnection(url, props);
    }

    private static void utc(Connection c, boolean target) throws SQLException {
        try (Statement s = c.createStatement()) {
            s.setQueryTimeout(60);
            s.execute("SET time_zone = '+00:00'");
            if (target)
                try (ResultSet r = s.executeQuery("SELECT @@SESSION.sql_mode")) {
                    if (!r.next()
                            || Arrays.stream(r.getString(1).split(","))
                                    .noneMatch(m -> m.equals("STRICT_ALL_TABLES") || m.equals("STRICT_TRANS_TABLES")))
                        throw new IllegalArgumentException("目标连接必须开启严格 SQL 模式");
                }
        }
    }

    static Result execute(Input c, DataSourceConfig src, DataSourceConfig dst, String watermark) throws SQLException {
        return execute(c, src, dst, watermark, (rows, mark) -> {});
    }

    static Result execute(Input c, DataSourceConfig src, DataSourceConfig dst, String watermark, PageObserver observer)
            throws SQLException {
        validate(c);
        var sourceDialect = JdbcBatchSourceDialect.of(src.type);
        var srcRef = sourceDialect.resolveTable(src, c.sourceTable());
        if (c.sourceQuery() != null && !sourceDialect.isMysql()) {
            throw new IllegalArgumentException("自定义 SQL 仅支持 MySQL 源库");
        }
        try (Connection read = connect(src);
                Connection write = connect(dst)) {
            sourceDialect.initReadSession(read);
            boolean sameMysql = sourceDialect.isMysql() && "mysql".equalsIgnoreCase(dst.type);
            boolean cross = !sameMysql;
            String ns = namespace(c, dst);
            var cols = sourceDialect.isMysql()
                    ? columns(read, srcRef.schema(), srcRef.table())
                    : sourceDialect.loadColumns(read, srcRef);
            List<String> keys = sourceDialect.isMysql()
                    ? keys(read, srcRef.schema(), srcRef.table(), false)
                    : sourceDialect.loadPrimaryKeys(read, srcRef);
            List<String> names = new ArrayList<>(cols.keySet());
            Map<String, String> map = mapping(c, names);
            List<String> targetNames = names.stream().map(map::get).toList(),
                    targetKeys = keys.stream().map(map::get).toList();
            String from = sourceDialect.qualifyTable(srcRef);
            JdbcBatchQuery.Plan queryPlan = null;
            if (c.sourceQuery() != null) {
                queryPlan = JdbcBatchQuery.parse(c.sourceQuery(), src.databaseName, c.sourceTable());
                for (String relation : queryPlan.relations()) requireInnoDb(read, src.databaseName, relation);
                if (!queryPlan.preservesKeys(keys)) throw new IllegalArgumentException("自定义 SQL 必须直接输出源表物理主键");
            }
            for (String k : keys) {
                Column col = cols.get(k);
                boolean stringKey = Set.of("varchar", "char").contains(col.type());
                if (!NUMERIC_KEYS.contains(col.type()) && !stringKey)
                    throw new IllegalArgumentException("主键必须为整数或 VARCHAR/CHAR: " + k);
            }
            String key = keys.get(0);
            if ("ID".equals(c.mode())
                    && (keys.size() != 1
                            || !NUMERIC_KEYS.contains(cols.get(key).type())
                            || (sourceDialect.isMysql()
                                    && !cols.get(key).extra().contains("auto_increment"))))
                throw new IllegalArgumentException("ID 增量要求单列整数自增主键");
            boolean time = "TIME".equals(c.mode());
            if (time) {
                Column t = cols.get(c.timeColumn());
                if (t == null || !Set.of("datetime", "timestamp").contains(t.type()) || !"NO".equals(t.nullable()))
                    throw new IllegalArgumentException("时间字段必须为非空 DATETIME/TIMESTAMP");
            }
            sourceDialect.beginReadSnapshot(read);
            if (queryPlan != null) verifyQuery(read, from, queryPlan, names, keys);
            JdbcBatchTarget.Layout layout;
            if (!cross) {
                utc(write, true);
                if (c.autoCreate() && !tableExists(write, ns, c.targetTable())) {
                    try (Statement ddl = write.createStatement()) {
                        ddl.setQueryTimeout(60);
                        ddl.execute(createMysqlSql(table(ns, c.targetTable()), cols, keys, map));
                    }
                }
                var target = columns(write, ns, c.targetTable());
                Map<String, Column> mapped = new LinkedHashMap<>();
                cols.forEach((n, col) -> mapped.put(map.get(n), col));
                if (!mapped.equals(target) || !targetKeys.equals(keys(write, ns, c.targetTable(), true)))
                    throw new IllegalArgumentException("MySQL 目标字段定义或主键不一致");
                layout = new JdbcBatchTarget.Layout(
                        upsert(table(ns, c.targetTable()), targetNames, targetKeys), false, false);
            } else {
                if ("mysql".equalsIgnoreCase(dst.type)) {
                    utc(write, true);
                }
                if (c.autoCreate() && !Set.of("postgres", "starrocks").contains(dst.type))
                    throw new IllegalArgumentException("此跨库目标暂不支持自动建表");
                if (cols.values().stream().anyMatch(col -> "timestamp".equals(col.type())))
                    throw new IllegalArgumentException(
                            "跨库暂不支持带时区 TIMESTAMP 语义，请使用 DATETIME / TIMESTAMP WITHOUT TIME ZONE");
                if (c.autoCreate()) {
                    if ("postgres".equals(dst.type)) {
                        JdbcBatchTarget.createPostgresIfMissing(write, ns, c.targetTable(), cols, keys, map);
                    } else if ("starrocks".equals(dst.type)) {
                        JdbcBatchTarget.createStarRocksIfMissing(write, ns, c.targetTable(), cols, keys, map);
                    }
                }
                layout = JdbcBatchTarget.prepare(write, dst, ns, c.targetTable(), read, from, names, keys, map);
            }
            if (c.starStreamLoad() && !layout.star()) throw new IllegalArgumentException("Stream Load 仅适用于 StarRocks");
            StarRocksResyncLoad loader =
                    c.starStreamLoad() ? new StarRocksResyncLoad(dst, ns + "." + c.targetTable()) : null;
            if (loader != null && targetNames.stream().anyMatch("__op"::equalsIgnoreCase))
                throw new IllegalArgumentException("禁止 Stream Load __op 保留列");
            write.setAutoCommit(layout.star());
            if (queryPlan != null) from = "(" + queryPlan.sql() + ") AS batch_source";
            String pk = sourceDialect.quoteIdentifier(key),
                    tc = time ? sourceDialect.quoteIdentifier(c.timeColumn()) : null;
            String fields = String.join(
                    ",", names.stream().map(sourceDialect::quoteIdentifier).toList());
            boolean id = "ID".equals(c.mode());
            List<String> order = new ArrayList<>(keys);
            if (time) {
                order.remove(c.timeColumn());
                order.add(0, c.timeColumn());
            }
            List<Object> cursor = id && watermark != null ? List.of(new BigDecimal(watermark)) : null;
            BigDecimal upper = null;
            String lower = null, end = null;
            try (Statement p = read.createStatement()) {
                p.setQueryTimeout(60);
                if (time) {
                    try (ResultSet r = p.executeQuery(sourceDialect.utcClockSql())) {
                        r.next();
                        LocalDateTime clock = LocalDateTime.parse(r.getString(1).replace(' ', 'T'));
                        if ("datetime".equals(cols.get(c.timeColumn()).type()))
                            clock = clock.atZone(ZoneOffset.UTC)
                                    .withZoneSameInstant(
                                            ZoneId.of(src.serverTimeZone == null ? "UTC" : src.serverTimeZone))
                                    .toLocalDateTime();
                        clock = clock.minusSeconds(60);
                        end = clock.format(TIME);
                        if (watermark != null) {
                            LocalDateTime previous = LocalDateTime.parse(watermark.replace(' ', 'T'));
                            if (!clock.isAfter(previous)) return new Result(watermark, 0);
                            lower = previous.minusMinutes(c.lookbackMinutes()).format(TIME);
                        }
                    }
                } else if (id)
                    try (ResultSet r = p.executeQuery("SELECT MAX(" + pk + ") FROM " + from)) {
                        r.next();
                        upper = r.getBigDecimal(1);
                        if (upper == null || cursor != null && upper.compareTo((BigDecimal) cursor.get(0)) <= 0)
                            return new Result(watermark, 0);
                    }
            }
            long rows = 0;
            String sqlWrite = layout.sql();
            while (true) {
                if (Thread.currentThread().isInterrupted()) throw new SQLException("Interrupted", "57014");
                List<Object> params = new ArrayList<>();
                if (queryPlan != null) params.addAll(queryPlan.parameters());
                StringBuilder query = new StringBuilder("SELECT " + fields + " FROM " + from + " WHERE 1=1");
                if (time) {
                    query.append(" AND ").append(tc).append(" < ?");
                    params.add(end);
                    if (lower != null) {
                        query.append(" AND ").append(tc).append(" >= ?");
                        params.add(lower);
                    }
                } else if (id) {
                    query.append(" AND ").append(pk).append(" <= ?");
                    params.add(upper);
                }
                if (cursor != null) query.append(" AND ").append(sourceDialect.afterCursorSql(order, cursor, params));
                query.append(" ORDER BY ")
                        .append(String.join(
                                ",",
                                order.stream()
                                        .map(sourceDialect::quoteIdentifier)
                                        .toList()));
                query.append(sourceDialect.limitClause());
                params.add(c.batchSize());
                int count = 0;
                boolean commitAttempted = false;
                try (PreparedStatement q = read.prepareStatement(
                                query.toString(), ResultSet.TYPE_FORWARD_ONLY, ResultSet.CONCUR_READ_ONLY);
                        PreparedStatement out = loader == null ? write.prepareStatement(sqlWrite) : null) {
                    q.setQueryTimeout(60);
                    q.setFetchSize(sourceDialect.fetchSize(c.batchSize()));
                    if (out != null) out.setQueryTimeout(60);
                    for (int i = 0; i < params.size(); i++) q.setObject(i + 1, params.get(i));
                    long pendingBytes = 0;
                    int pending = 0;
                    List<Map<String, Object>> payload = new ArrayList<>();
                    try (ResultSet r = q.executeQuery()) {
                        while (r.next()) {
                            if (Thread.currentThread().isInterrupted()) throw new SQLException("Interrupted", "57014");
                            List<Object> values = new ArrayList<>();
                            long bytes = 0;
                            for (int i = 0; i < names.size(); i++) {
                                String type = cols.get(names.get(i)).type();
                                Object v = Set.of("date", "datetime", "timestamp", "time")
                                                .contains(type)
                                        ? r.getString(i + 1)
                                        : r.getObject(i + 1);
                                values.add(v);
                                bytes += valueBytes(v);
                                if (bytes > 8L * 1024 * 1024)
                                    throw new SQLException("Row exceeds batch memory limit", "22000");
                            }
                            if (pending > 0 && pendingBytes + bytes > 8L * 1024 * 1024) {
                                if (loader != null) {
                                    loader.write(payload);
                                    payload.clear();
                                } else flush(out, pending);
                                pending = 0;
                                pendingBytes = 0;
                            }
                            if (loader != null) {
                                Map<String, Object> row = new LinkedHashMap<>();
                                for (int i = 0; i < values.size(); i++)
                                    row.put(targetNames.get(i), StarRocksResyncLoad.value(values.get(i)));
                                payload.add(row);
                                pending++;
                                pendingBytes += bytes;
                            } else {
                                for (int i = 0; i < values.size(); i++)
                                    JdbcBatchTarget.bind(
                                            out,
                                            i + 1,
                                            values.get(i),
                                            cols.get(names.get(i)).type(),
                                            cross);
                                if (layout.perRow()) {
                                    int changed = out.executeUpdate();
                                    if (layout.star() && changed != 1)
                                        throw new SQLException("StarRocks write not confirmed");
                                    checkWarnings(out.getWarnings());
                                    out.clearWarnings();
                                } else {
                                    out.addBatch();
                                    pending++;
                                    pendingBytes += bytes;
                                }
                            }
                            cursor = new ArrayList<>();
                            for (String k : order) {
                                String type = cols.get(k).type();
                                cursor.add(NUMERIC_KEYS.contains(type) ? r.getBigDecimal(k) : r.getString(k));
                            }
                            count++;
                        }
                    }
                    if (pending > 0) {
                        if (loader != null) loader.write(payload);
                        else flush(out, pending);
                    }
                    if (!layout.star()) {
                        commitAttempted = true;
                        write.commit();
                    }
                } catch (SQLException | RuntimeException e) {
                    if (!layout.star()) {
                        try {
                            write.rollback();
                        } catch (SQLException failed) {
                            e.addSuppressed(failed);
                            throw e;
                        }
                        if (!commitAttempted && e instanceof SQLException sql && transientRollback(sql))
                            throw new ConfirmedRollback(sql);
                    }
                    throw e;
                }
                rows += count;
                // Only append-only ID jobs can resume across source snapshots at a page boundary.
                // FULL/TIME jobs replay the window to avoid skipping rows changed before the old cursor.
                if (count > 0) observer.committed(rows, id ? ((BigDecimal) cursor.get(0)).toPlainString() : null);
                if (count < c.batchSize()) break;
                if (c.pageDelayMs() > 0)
                    try {
                        Thread.sleep(c.pageDelayMs());
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new SQLException("Interrupted", "57014", e);
                    }
            }
            read.rollback();
            return new Result(time ? end : ("ID".equals(c.mode()) ? upper.toPlainString() : null), rows);
        }
    }

    private static void verifyQuery(
            Connection read, String base, JdbcBatchQuery.Plan plan, List<String> names, List<String> keys)
            throws SQLException {
        String derived = "(" + plan.sql() + ") AS batch_source";
        try (Statement a = read.createStatement();
                PreparedStatement b = read.prepareStatement("SELECT * FROM " + derived + " WHERE 1=0")) {
            a.setQueryTimeout(60);
            b.setQueryTimeout(60);
            bindParams(b, plan.parameters());
            try (ResultSet expected = a.executeQuery("SELECT * FROM " + base + " WHERE 1=0");
                    ResultSet actual = b.executeQuery()) {
                var x = expected.getMetaData();
                var y = actual.getMetaData();
                Map<String, Integer> index = new HashMap<>();
                for (int i = 1; i <= y.getColumnCount(); i++)
                    if (index.put(y.getColumnLabel(i), i) != null)
                        throw new IllegalArgumentException("自定义 SQL 输出存在重复列");
                if (!index.keySet().equals(new HashSet<>(names)))
                    throw new IllegalArgumentException("自定义 SQL 必须输出与源表一致的列名");
                for (int i = 1; i <= x.getColumnCount(); i++) {
                    int j = index.get(x.getColumnName(i));
                    if (x.getColumnType(i) != y.getColumnType(j)
                            || x.getPrecision(i) != y.getPrecision(j)
                            || x.getScale(i) != y.getScale(j)
                            || x.isSigned(i) != y.isSigned(j))
                        throw new IllegalArgumentException("自定义 SQL 输出类型与源表不一致：" + x.getColumnName(i));
                }
            }
        }
        String pk = String.join(
                ",", keys.stream().map(JdbcBatchSyncService::identifier).toList());
        // All pages use the same repeatable-read view. Reject join fan-out before any target write.
        try (PreparedStatement p =
                read.prepareStatement("SELECT 1 FROM " + derived + " GROUP BY " + pk + " HAVING COUNT(*)>1 LIMIT 1")) {
            p.setQueryTimeout(60);
            bindParams(p, plan.parameters());
            try (ResultSet r = p.executeQuery()) {
                if (r.next()) throw new IllegalArgumentException("自定义 SQL 产生重复主键");
            }
        }
    }

    private static void bindParams(PreparedStatement p, List<Object> values) throws SQLException {
        for (int i = 0; i < values.size(); i++) p.setObject(i + 1, values.get(i));
    }

    static void flush(PreparedStatement out, int expected) throws SQLException {
        int[] counts = out.executeBatch();
        if (counts.length != expected || Arrays.stream(counts).anyMatch(n -> n == Statement.EXECUTE_FAILED))
            throw new SQLException("Incomplete JDBC batch");
        checkWarnings(out.getWarnings());
        out.clearWarnings();
        out.clearBatch();
    }

    private void save(Job j) {
        Map<String, Job> next = new LinkedHashMap<>(jobs);
        next.put(j.id(), j);
        replace(next);
    }

    private void replace(Map<String, Job> next) {
        try {
            persist(next);
        } catch (IOException e) {
            throw new IllegalStateException("无法持久化 JDBC 任务状态", e);
        }
        jobs.clear();
        jobs.putAll(next);
    }

    private void persist(Map<String, Job> next) throws IOException {
        Files.createDirectories(file.getParent());
        Path tmp = Files.createTempFile(file.getParent(), "jdbc-batch-", ".tmp");
        try {
            JSON.writeValue(tmp.toFile(), new Ledger(List.copyOf(next.values())));
            try (FileChannel ch = FileChannel.open(tmp, StandardOpenOption.WRITE)) {
                ch.force(true);
            }
            Files.move(tmp, file, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } finally {
            Files.deleteIfExists(tmp);
        }
    }

    @Override
    public synchronized void close() {
        closed = true;
        scheduler.shutdownNow();
        workers.shutdownNow();
    }
}
