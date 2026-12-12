package com.dm8.cdc.platform.service;

import com.dm8.cdc.platform.store.PlatformStore;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.TreeSet;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public final class TaskSchemaHistory implements AutoCloseable {
    private static final int PAGE_SIZE = 5;
    private static final int HISTORY_LIMIT = 200;
    private static final int MAX_STATE_BYTES = 32 * 1024 * 1024;
    private static final Logger LOG = LoggerFactory.getLogger(TaskSchemaHistory.class);
    private final ObjectMapper json = new ObjectMapper();
    private final PlatformStore store;
    private final TaskRunnerService runner;
    private final Path directory;
    private final ReentrantLock sampling = new ReentrantLock();
    private final java.util.concurrent.ScheduledExecutorService executor =
            Executors.newSingleThreadScheduledExecutor(runnable -> {
                var thread = new Thread(runnable, "schema-history");
                thread.setDaemon(true);
                return thread;
            });
    private int cursor;
    private int offset;

    public record Change(
            long observedAt,
            String sourceTable,
            String table,
            String side,
            String kind,
            String field,
            String before,
            String after,
            boolean reviewRequired) {}

    public record View(
            List<Change> changes,
            long observedAt,
            Integer nextOffset,
            List<TaskLaunchInspection.TableReport> findings) {}

    record Baseline(String endpoint, String table, TaskLaunchInspection.Shape shape) {}

    record State(Map<String, Baseline> baselines, List<Change> changes, long observedAt) {}

    public TaskSchemaHistory(Path directory, PlatformStore store, TaskRunnerService runner) {
        this.directory = directory;
        this.store = store;
        this.runner = runner;
    }

    public void start() {
        executor.scheduleWithFixedDelay(
                () -> {
                    try {
                        var tasks = runner.schemaSamplingTasks();
                        if (tasks.isEmpty()) return;
                        cursor %= tasks.size();
                        var id = tasks.get(cursor);
                        var task = store.findTask(id);
                        if (task == null
                                || task.tables == null
                                || task.tables.isEmpty()
                                || runner.workerPinned(id)
                                        && !"RUNNING"
                                                .equals(runner.getRuntimeStatus(id)
                                                        .get("status"))) {
                            cursor++;
                            offset = 0;
                            return;
                        }
                        var view = sample(id, offset < task.tables.size() ? offset : 0);
                        if (view.nextOffset() == null) {
                            cursor++;
                            offset = 0;
                        } else offset = view.nextOffset();
                    } catch (IOException | RuntimeException e) {
                        cursor++;
                        offset = 0;
                        LOG.debug(
                                "Schema observation deferred: {}", e.getClass().getSimpleName());
                    }
                },
                45,
                60,
                TimeUnit.SECONDS);
    }

    public View history(String taskId) throws IOException {
        var saved = read(taskId);
        return new View(saved.changes(), saved.observedAt(), null, List.of());
    }

    public View sample(String taskId, int offset) throws IOException {
        if (!sampling.tryLock()) throw new IllegalStateException("正在读取其他任务的表结构，请稍后重试");
        try {
            var task = store.findTask(taskId);
            if (task == null || task.tables == null || offset < 0 || offset > task.tables.size())
                throw new IllegalArgumentException("任务或结构检查分页无效");
            var source = store.findDataSource(task.sourceId);
            var target = store.findDataSource(task.sinkId);
            if (source == null || target == null) throw new IllegalArgumentException("任务缺少数据源");
            String sourceType = source.type.trim().toLowerCase(Locale.ROOT);
            String targetType = target.type.trim().toLowerCase(Locale.ROOT);
            var saved = read(taskId);
            var baselines = new LinkedHashMap<>(saved.baselines());
            baselines.keySet().removeIf(key -> !task.tables.contains(key.substring(2)));
            var additions = new ArrayList<Change>();
            var tableReports = new ArrayList<TaskLaunchInspection.TableReport>();
            long now = System.currentTimeMillis();
            int end = Math.min(task.tables.size(), offset + PAGE_SIZE);
            var connectionFindings = new ArrayList<TaskLaunchInspection.Finding>();
            try (var left = TaskLaunchInspection.JDBC_SOURCES.contains(sourceType)
                            ? TaskLaunchInspection.open(source, connectionFindings, "源库")
                            : null;
                    var right = ConnectorTypes.hasJdbcTarget(targetType)
                            ? TaskLaunchInspection.open(target, connectionFindings, "目标库")
                            : null) {
                for (String table : task.tables.subList(offset, end)) {
                    String route = PipelineYamlBuilder.resolveTargetTable(task, target.type, table);
                    var findings = new ArrayList<>(connectionFindings);
                    var sourceFindings = new ArrayList<TaskLaunchInspection.Finding>();
                    var targetFindings = new ArrayList<TaskLaunchInspection.Finding>();
                    var leftShape = TaskLaunchInspection.shape(left, sourceType, table, sourceFindings, false, false);
                    var rightShape = TaskLaunchInspection.shape(
                            right, targetType, route, targetFindings, true, task.autoCreateTable);
                    int previousChanges = additions.size();
                    record(
                            baselines,
                            additions,
                            table,
                            "SOURCE",
                            table,
                            source.id + ":" + source.updatedAt,
                            leftShape,
                            sourceFindings,
                            now);
                    record(
                            baselines,
                            additions,
                            table,
                            "TARGET",
                            route,
                            target.id + ":" + target.updatedAt,
                            rightShape,
                            targetFindings,
                            now);
                    findings.addAll(sourceFindings);
                    findings.addAll(targetFindings);
                    if (leftShape != null && rightShape != null) {
                        var mapping = new ArrayList<TaskLaunchInspection.Finding>();
                        TaskLaunchInspection.compare(task, table, leftShape, rightShape, targetType, false, mapping);
                        findings.addAll(mapping);
                        if (additions.size() > previousChanges) {
                            for (var issue : mapping) {
                                if (issue.severity() == TaskLaunchInspection.Severity.BLOCKING)
                                    additions.add(new Change(
                                            now,
                                            table,
                                            route,
                                            "ROUTE",
                                            "MAPPING_INVALID",
                                            issue.field(),
                                            null,
                                            issue.message(),
                                            true));
                            }
                        }
                    }
                    tableReports.add(new TaskLaunchInspection.TableReport(table, route, findings));
                }
            } catch (SQLException e) {
                throw new IOException("表结构连接中断", e);
            }
            if (!store.matchesConfiguration(task, source, target)) throw new IllegalStateException("采样期间配置已变化，请重新读取");
            additions.addAll(saved.changes());
            var changes = List.copyOf(additions.subList(0, Math.min(additions.size(), HISTORY_LIMIT)));
            if (!baselines.equals(saved.baselines()) || !changes.equals(saved.changes()) || offset == 0)
                save(taskId, new State(baselines, changes, now));
            return new View(changes, now, end < task.tables.size() ? end : null, tableReports);
        } finally {
            sampling.unlock();
        }
    }

    private static void record(
            Map<String, Baseline> baselines,
            List<Change> events,
            String sourceTable,
            String side,
            String table,
            String endpoint,
            TaskLaunchInspection.Shape shape,
            List<TaskLaunchInspection.Finding> findings,
            long at) {
        boolean missing = findings.stream().anyMatch(finding -> "TABLE_NOT_FOUND".equals(finding.code()));
        if (shape == null && !missing) return;
        String key = (side.equals("SOURCE") ? "S:" : "T:") + sourceTable;
        var value = new Baseline(endpoint, table, shape);
        var previous = baselines.put(key, value);
        if (previous == null
                || !previous.endpoint().equals(endpoint)
                || !previous.table().equals(table)) return;
        var before = previous.shape();
        if (Objects.equals(before, shape)) return;
        if (before == null || shape == null) {
            events.add(new Change(
                    at,
                    sourceTable,
                    table,
                    side,
                    shape == null ? "TABLE_MISSING" : "TABLE_PRESENT",
                    null,
                    null,
                    null,
                    shape == null));
            return;
        }
        var names = new TreeSet<>(before.columns().keySet());
        names.addAll(shape.columns().keySet());
        for (var name : names) {
            var oldColumn = before.columns().get(name);
            var newColumn = shape.columns().get(name);
            if (!Objects.equals(oldColumn, newColumn))
                events.add(new Change(
                        at,
                        sourceTable,
                        table,
                        side,
                        oldColumn == null
                                ? "COLUMN_ADDED"
                                : newColumn == null ? "COLUMN_REMOVED" : "COLUMN_TYPE_CHANGED",
                        name,
                        type(oldColumn),
                        type(newColumn),
                        oldColumn != null));
        }
        if (before.primaryKey() != null
                && shape.primaryKey() != null
                && !before.primaryKey().equals(shape.primaryKey()))
            events.add(new Change(
                    at,
                    sourceTable,
                    table,
                    side,
                    "PRIMARY_KEY_CHANGED",
                    null,
                    before.primaryKey().toString(),
                    shape.primaryKey().toString(),
                    true));
    }

    private static String type(TaskLaunchInspection.Column column) {
        return column == null ? null : column.typeName() + " (" + column.precision() + ", " + column.scale() + ")";
    }

    private Path path(String taskId) {
        if (taskId == null || !taskId.matches("[A-Za-z0-9_-]{1,128}")) throw new IllegalArgumentException("任务编号无效");
        return directory.resolve(taskId + ".json");
    }

    private State read(String taskId) throws IOException {
        Path path = path(taskId);
        if (!Files.exists(path)) return new State(Map.of(), List.of(), 0);
        if (Files.size(path) > MAX_STATE_BYTES) throw new IOException("表结构历史超过大小上限");
        return json.readValue(path.toFile(), State.class);
    }

    private void save(String taskId, State state) throws IOException {
        byte[] bytes = json.writeValueAsBytes(state);
        if (bytes.length > MAX_STATE_BYTES) throw new IOException("表结构历史超过大小上限");
        Files.createDirectories(directory);
        Path temp = Files.createTempFile(directory, "schema-", ".tmp");
        try {
            try (var out = new java.io.FileOutputStream(temp.toFile())) {
                out.write(bytes);
                out.getFD().sync();
            }
            Files.move(temp, path(taskId), StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } finally {
            Files.deleteIfExists(temp);
        }
    }

    @Override
    public void close() {
        executor.shutdownNow();
    }
}
