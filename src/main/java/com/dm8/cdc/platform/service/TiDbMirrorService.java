package com.dm8.cdc.platform.service;

import static com.dm8.cdc.platform.service.TiDbMirrorSql.*;

import com.dm8.cdc.platform.model.PlatformModels.*;
import com.dm8.cdc.platform.store.PlatformStore;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.*;
import java.nio.channels.FileChannel;
import java.nio.file.*;
import java.sql.*;
import java.time.LocalDateTime;
import java.util.*;
import java.util.concurrent.*;
import java.util.stream.Collectors;

/** Standalone controller: one durable cursor and one writer per physical table. */
public final class TiDbMirrorService implements AutoCloseable {
    public record Input(
            String sourceId,
            String targetDatabase,
            List<String> tables,
            int intervalSeconds,
            int pageSize,
            int delaySeconds,
            int lookbackSeconds,
            String deleteMode,
            String workbook,
            Map<String, Map<String, String>> constants) {}

    public record Config(
            String sourceId,
            long sourceVersion,
            int intervalSeconds,
            int pageSize,
            int delaySeconds,
            int lookbackSeconds,
            String deleteMode) {}

    public static class Job {
        public String id, status = "PAUSED", error = "", watermark, baseline;
        public Config config;
        public TiDbMapping.Row row;
        public boolean enabled;
        public long scanned, affected, missing, finished, nextRun, nextCheck, deleted, drift = -1;
        public int failures;
        public long nextAudit;
        public Map<String, String> constants = Map.of();
        public List<Run> history = new ArrayList<>();
        public List<String> cursor;

        @JsonProperty(access = JsonProperty.Access.WRITE_ONLY)
        public List<List<String>> transientKeys;
    }

    public record Run(
            String operation, long finished, String status, long scanned, long affected, long deleted, String error) {}

    public record UpdateInput(
            int intervalSeconds,
            int pageSize,
            int delaySeconds,
            int lookbackSeconds,
            String deleteMode,
            Map<String, String> constants) {}

    public record BulkRequest(List<String> ids, String action) {}

    private record Saved(Job job, List<List<String>> keys) {}

    private final Map<String, Job> jobs = new LinkedHashMap<>();
    private final Set<String> busy = new HashSet<>();
    private final PlatformStore store;
    private final Path dir;
    private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();
    private final ExecutorService workers = Executors.newFixedThreadPool(4);
    private final ObjectMapper json = new ObjectMapper();
    private boolean closed;

    public TiDbMirrorService(Path root, PlatformStore store) throws IOException {
        this.store = store;
        dir = root.resolve("tidb-mirror");
        Files.createDirectories(dir);
        try (var paths = Files.newDirectoryStream(dir, "*.json")) {
            for (Path p : paths) {
                var saved = json.readValue(p.toFile(), Saved.class);
                Job j = saved.job;
                j.transientKeys = saved.keys;
                if ("RUNNING".equals(j.status)) j.status = "INTERRUPTED";
                jobs.put(j.id, j);
            }
        }
    }

    private void save(Job j) {
        try {
            Path tmp = Files.createTempFile(dir, "job-", ".tmp");
            try {
                json.writeValue(tmp.toFile(), new Saved(j, j.transientKeys));
                try (var ch = FileChannel.open(tmp, StandardOpenOption.WRITE)) {
                    ch.force(true);
                }
                Files.move(
                        tmp,
                        dir.resolve(j.id + ".json"),
                        StandardCopyOption.REPLACE_EXISTING,
                        StandardCopyOption.ATOMIC_MOVE);
            } finally {
                Files.deleteIfExists(tmp);
            }
        } catch (IOException e) {
            j.enabled = false;
            throw new UncheckedIOException(e);
        }
    }

    private DataSourceConfig source(String id) {
        var ds = store.findDataSource(id);
        check(ds != null && "tidb".equalsIgnoreCase(ds.type), "请选择 TiDB 数据源");
        id(ds.databaseName);
        DiagnosticService.validateConnectionSettings(ds);
        return ds;
    }

    static Connection connect(DataSourceConfig ds) throws SQLException {
        var props = new Properties();
        props.setProperty("user", ds.username);
        props.setProperty("password", Objects.toString(ds.password, ""));
        props.setProperty("connectTimeout", "15000");
        props.setProperty("socketTimeout", "120000");
        var c = DriverManager.getConnection(DiagnosticService.buildJdbcUrl(ds), props);
        try (var s = c.createStatement();
                var r = s.executeQuery("SELECT VERSION(),@@sql_mode")) {
            check(
                    r.next()
                            && r.getString(1).toLowerCase(Locale.ROOT).contains("tidb")
                            && r.getString(2).contains("STRICT_"),
                    "需要严格模式的 TiDB 集群");
            return c;
        } catch (SQLException | RuntimeException e) {
            c.close();
            throw e;
        }
    }

    public Object configure(String action, Input in) throws SQLException {
        check(in != null && in.tables != null && !in.tables.isEmpty() && in.tables.size() <= 100, "每次选择 1–100 张表");
        var ds = source(in.sourceId);
        var draft = new SyncTaskConfig();
        draft.targetDatabase = in.targetDatabase;
        var metadata = new ArrayList<Meta>();
        try (var c = connect(ds)) {
            for (String t : in.tables) {
                id(t);
                String name = ds.databaseName + "." + t;
                draft.tables.add(name);
                metadata.add(meta(c, name));
            }
            if ("ddl".equals(action))
                return Map.of("sql", metadata.stream().map(Meta::ddl).collect(Collectors.joining("\n")));
            id(in.targetDatabase);
            var sources = metadata.stream().map(Meta::source).toList();
            var mapping = new TiDbMapping.Input(draft, "", "", "keep", false, Map.of(), false, "", "", in.workbook);
            if ("export".equals(action)) return Map.of("workbook", TiDbMapping.export(mapping, sources));
            check(
                    in.intervalSeconds >= 5
                            && in.intervalSeconds <= 86400
                            && in.pageSize >= 1
                            && in.pageSize <= 10000
                            && in.delaySeconds >= 0
                            && in.delaySeconds <= 3600
                            && in.lookbackSeconds > 0
                            && in.lookbackSeconds <= 86400,
                    "周期、分页大小或窗口设置超出范围");
            check("REPORT".equals(in.deleteMode) || "DELETE".equals(in.deleteMode), "删除策略无效");
            var plan = TiDbMapping.plan(mapping, sources, in.workbook != null && !in.workbook.isBlank());
            var constants = in.constants == null ? Map.<String, Map<String, String>>of() : in.constants;
            check(in.tables.containsAll(constants.keySet()), "固定值的源表不在选表范围内");
            var preview = new ArrayList<Map<String, Object>>();
            for (var row : plan.rows()) {
                check(row.issues().isEmpty(), row.table() + ": " + row.issues());
                check(row.target().startsWith(in.targetDatabase + "."), "工作簿目标库不匹配");
                var sql = new TiDbMirrorSql(
                        c, row, constants.getOrDefault(row.table().split("\\.")[1], Map.of()));
                var end = Collections.nCopies(row.keys().size() + 1, "?");
                preview.add(Map.of(
                        "table",
                        row.table(),
                        "target",
                        row.target(),
                        "columns",
                        row.columns(),
                        "sql",
                        sql.query("?", "?", null, end, in.pageSize).sql()));
            }
            if ("preview".equals(action)) return preview;
            check("tasks".equals(action), "未知操作");
            return register(
                    plan.rows(),
                    constants,
                    new Config(
                            ds.id,
                            ds.updatedAt,
                            in.intervalSeconds,
                            in.pageSize,
                            in.delaySeconds,
                            in.lookbackSeconds,
                            in.deleteMode));
        }
    }

    private synchronized List<Job> register(
            List<TiDbMapping.Row> rows, Map<String, Map<String, String>> constants, Config cfg) {
        var targets = new TreeSet<String>(String.CASE_INSENSITIVE_ORDER);
        var sources = new TreeSet<String>(String.CASE_INSENSITIVE_ORDER);
        for (var j : jobs.values()) {
            targets.add(j.row.target());
            sources.add(j.row.table());
        }
        for (var row : rows) {
            check(!sources.contains(row.target()) && !targets.contains(row.table()), "源表和其他任务的目标表不能交叉使用");
            check(targets.add(row.target()), "目标表已有任务 " + row.target());
        }
        var added = new ArrayList<Job>();
        for (var row : rows) {
            var j = new Job();
            j.id = UUID.randomUUID().toString();
            j.config = cfg;
            j.row = row;
            j.constants = Map.copyOf(constants.getOrDefault(row.table().split("\\.")[1], Map.of()));
            j.nextAudit = nextNight(j.id);
            j.transientKeys = List.of();
            save(j);
            jobs.put(j.id, j);
            added.add(j);
        }
        return added;
    }

    private static long nextNight(String id) {
        var zone = java.time.ZoneId.of("Asia/Shanghai");
        return java.time.LocalDate.now(zone)
                .plusDays(1)
                .atStartOfDay(zone)
                .plusMinutes(60 + Math.floorMod(id.hashCode(), 180))
                .toInstant()
                .toEpochMilli();
    }

    public synchronized void requireIdle(String sourceId) {
        for (var job : jobs.values()) {
            if (job.config.sourceId.equals(sourceId) && (job.enabled || busy.contains(job.id)))
                throw new IllegalStateException("请先暂停 TiDB 跨库任务并等待当前轮次结束");
        }
    }

    public synchronized List<Job> snapshotJobs() {
        return List.copyOf(jobs.values());
    }

    public synchronized Object list() {
        return json.valueToTree(jobs.values());
    }

    public synchronized Object update(String id, UpdateInput in) {
        Job j = jobs.get(id);
        check(j != null, "任务不存在");
        check(!busy.contains(id), "任务正在执行，请等待本轮完成后再编辑");
        check(
                in != null
                        && in.intervalSeconds() >= 5
                        && in.intervalSeconds() <= 86400
                        && in.pageSize() >= 1
                        && in.pageSize() <= 10000
                        && in.delaySeconds() >= 0
                        && in.delaySeconds() <= 3600
                        && in.lookbackSeconds() >= 1
                        && in.lookbackSeconds() <= 86400
                        && ("REPORT".equals(in.deleteMode()) || "DELETE".equals(in.deleteMode())),
                "无效同步参数");
        j.config = new Config(
                j.config.sourceId(),
                j.config.sourceVersion(),
                in.intervalSeconds(),
                in.pageSize(),
                in.delaySeconds(),
                in.lookbackSeconds(),
                in.deleteMode());
        if (in.constants() != null) {
            j.constants = Map.copyOf(in.constants());
        }
        if (j.enabled) {
            j.nextRun = System.currentTimeMillis() + in.intervalSeconds() * 1000L;
        }
        save(j);
        return json.valueToTree(j);
    }

    public synchronized Object bulkAction(BulkRequest req) {
        check(req != null && req.ids() != null && !req.ids().isEmpty(), "请选择至少一个任务");
        check(Set.of("resume", "pause", "audit", "run").contains(req.action()), "不支持的批量操作");
        List<Map<String, Object>> results = new ArrayList<>();
        int okCount = 0;
        for (String id : req.ids()) {
            try {
                action(id, req.action());
                okCount++;
                results.add(Map.of("id", id, "ok", true));
            } catch (Exception e) {
                results.add(Map.of("id", id, "ok", false, "error", Objects.toString(e.getMessage(), "操作失败")));
            }
        }
        return Map.of("action", req.action(), "succeeded", okCount, "total", req.ids().size(), "results", results);
    }

    public void start() {
        scheduler.scheduleWithFixedDelay(
                () -> {
                    synchronized (this) {
                        for (Job j : jobs.values().stream()
                                .sorted(Comparator.comparingLong(x -> x.nextRun))
                                .toList())
                            if (j.enabled
                                    && j.nextRun <= System.currentTimeMillis()
                                    && !busy.contains(j.id)
                                    && busy.size() < 4) {
                                try {
                                    launch(j, "run");
                                } catch (RuntimeException e) {
                                    j.enabled = false;
                                    j.error = "调度失败";
                                }
                            }
                    }
                },
                1,
                1,
                TimeUnit.SECONDS);
    }

    public synchronized Object action(String id, String op) throws IOException {
        Job j = jobs.get(id);
        check(j != null, "任务不存在");
        if ("pause".equals(op)) {
            j.enabled = false;
            if (!busy.contains(id)) {
                j.status = "PAUSED";
                j.transientKeys = List.of();
            }
            save(j);
            return Map.of("ok", true);
        }
        check(!busy.contains(id), "任务正在执行");
        switch (op) {
            case "delete" -> {
                check(!j.enabled, "请先暂停");
                Files.deleteIfExists(dir.resolve(id + ".json"));
                jobs.remove(id);
            }
            case "resume" -> {
                j.enabled = true;
                j.nextRun = System.currentTimeMillis();
                j.status = "WAITING";
                save(j);
            }
            case "audit", "repair", "run" -> launch(j, op);
            default -> throw new IllegalArgumentException("未知操作");
        }
        return Map.of("ok", true);
    }

    private void launch(Job j, String op) {
        check(!closed && busy.size() < 4, "同步并发已满");
        j.status = "RUNNING";
        j.scanned = 0;
        j.affected = 0;
        j.deleted = 0;
        j.error = "";
        if ("repair".equals(op)) {
            j.cursor = null;
            j.baseline = null;
            j.watermark = null;
            j.transientKeys = List.of();
        }
        save(j);
        busy.add(j.id);
        workers.execute(() -> execute(j, op));
    }

    private static LocalDateTime clock(Connection c) throws SQLException {
        try (var s = c.createStatement();
                var r = s.executeQuery("SELECT NOW(6)")) {
            r.next();
            return r.getObject(1, LocalDateTime.class);
        }
    }

    private static String timestamp(LocalDateTime t) {
        return Timestamp.valueOf(t).toString();
    }

    private void execute(Job j, String op) {
        Config cfg = j.config;
        String error = "";
        boolean retry = false, blocked = false;
        try {
            var ds = source(cfg.sourceId);
            check(ds.updatedAt == cfg.sourceVersion, "数据源已更改，请复核并重新创建任务");
            try (var c = connect(ds)) {
                var sql = new TiDbMirrorSql(c, j.row, j.constants);
                if ("audit".equals(op)) {
                    long drift = sql.drift(c);
                    var result = sql.reconcile(c, List.of(), false);
                    synchronized (this) {
                        j.drift = drift;
                        j.missing = result.missing();
                    }
                } else {
                    if (j.watermark == null) {
                        var initial = clock(c);
                        synchronized (this) {
                            if (j.baseline == null) {
                                j.baseline = timestamp(initial);
                                save(j);
                            }
                        }
                        pages(c, j, sql, null, null);
                        synchronized (this) {
                            j.watermark = j.baseline;
                            j.cursor = null;
                            save(j);
                        }
                    }
                    var high = clock(c).minusSeconds(cfg.delaySeconds);
                    var prev = Timestamp.valueOf(j.watermark).toLocalDateTime();
                    if (high.isAfter(prev)) {
                        pages(c, j, sql, timestamp(prev.minusSeconds(cfg.lookbackSeconds)), timestamp(high));
                        synchronized (this) {
                            j.watermark = timestamp(high);
                            save(j);
                        }
                    }
                    if (System.currentTimeMillis() >= j.nextAudit) {
                        long drift = sql.drift(c);
                        synchronized (this) {
                            j.drift = drift;
                            j.nextAudit = nextNight(j.id);
                        }
                    }
                    if (System.currentTimeMillis() >= j.nextCheck && !"repair".equals(op)) {
                        var r = sql.reconcile(c, j.transientKeys, "DELETE".equals(cfg.deleteMode));
                        synchronized (this) {
                            j.missing = r.missing();
                            j.transientKeys = r.candidates();
                            j.deleted = r.deleted();
                            j.nextCheck = System.currentTimeMillis() + 300000;
                        }
                        blocked = r.blocked();
                    }
                }
            }
        } catch (SQLException e) {
            error = "SQLSTATE " + e.getSQLState() + " / " + e.getErrorCode();
            retry = e instanceof SQLTransientException
                    || Objects.toString(e.getSQLState(), "").startsWith("08");
        } catch (IllegalArgumentException e) {
            error = e.getMessage();
        } catch (Exception e) {
            error = "执行中断 " + e.getClass().getSimpleName();
        } finally {
            synchronized (this) {
                busy.remove(j.id);
                j.finished = System.currentTimeMillis();
                if (blocked) {
                    error = "触发删除保护，已暂停";
                }
                j.error = Objects.toString(error, "执行失败");
                if (j.error.isEmpty()) {
                    j.failures = 0;
                    j.status = "SUCCESS";
                    j.nextRun = j.finished + cfg.intervalSeconds * 1000L;
                } else {
                    j.failures++;
                    j.status = "FAILED";
                    j.transientKeys = List.of();
                    if (!retry || j.failures > 3) j.enabled = false;
                    j.nextRun = j.finished + 1000L * (1L << Math.min(6, j.failures));
                }
                j.history.add(0, new Run(op, j.finished, j.status, j.scanned, j.affected, j.deleted, j.error));
                if (j.history.size() > 20) j.history.remove(j.history.size() - 1);
                save(j);
            }
        }
    }

    private void pages(Connection c, Job j, TiDbMirrorSql sql, String low, String high)
            throws SQLException, InterruptedException {
        List<String> cursor = low == null ? j.cursor : null;
        while (true) {
            if (Thread.currentThread().isInterrupted()) throw new InterruptedException();
            var p = sql.page(c, low, high, cursor, j.config.pageSize);
            synchronized (this) {
                j.scanned += p.count();
                j.affected += p.affected();
                if (low == null && p.end() != null) {
                    j.cursor = p.end();
                    save(j);
                }
            }
            if (p.count() < j.config.pageSize) return;
            cursor = p.end();
        }
    }

    @Override
    public synchronized void close() {
        closed = true;
        scheduler.shutdownNow();
        workers.shutdownNow();
    }
}
