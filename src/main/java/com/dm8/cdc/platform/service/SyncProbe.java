package com.dm8.cdc.platform.service;

import com.dm8.cdc.platform.model.PlatformModels.DataSourceConfig;
import com.dm8.cdc.platform.model.PlatformModels.SyncTaskConfig;
import com.dm8.cdc.platform.store.PlatformStore;
import com.dm8.cdc.sink.jdbc.JdbcDialect;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Types;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

public final class SyncProbe implements AutoCloseable {
    private static final Set<String> SOURCES = Set.of("dameng", "kingbase", "mysql", "mariadb");
    private static final Set<String> TARGETS =
            Set.of("dameng", "kingbase", "mysql", "mariadb", "postgres", "postgresql", "starrocks");
    private static final ObjectMapper JSON = new ObjectMapper();
    private final PlatformStore store;
    private final TaskRunnerService runner;
    private final Path directory;
    private final java.util.concurrent.ScheduledExecutorService executor =
            Executors.newSingleThreadScheduledExecutor(runnable -> {
                var thread = new Thread(runnable, "sync-probe");
                thread.setDaemon(true);
                return thread;
            });
    private final Map<String, Saved> probes = new java.util.LinkedHashMap<>();
    private int cursor;

    public record Input(boolean enabled, String table, int intervalSeconds, int alertAfterSeconds) {}

    public record View(
            Input settings, String state, long sourceCommittedAt, long targetObservedAt, Long latencyMs, long nextAt) {}

    record Saved(
            Input input,
            String fingerprint,
            String token,
            String state,
            long committedAt,
            long observedAt,
            Long latency,
            long nextAt,
            long pendingSince) {
        View view() {
            return new View(input, state, committedAt, observedAt, latency, nextAt);
        }
    }

    private record Route(
            SyncTaskConfig task,
            DataSourceConfig source,
            DataSourceConfig target,
            String table,
            String targetTable,
            String fingerprint) {}

    private record Columns(String table, String id, String token) {}

    public SyncProbe(Path directory, PlatformStore store, TaskRunnerService runner) throws IOException {
        this.directory = directory;
        this.store = store;
        this.runner = runner;
        if (Files.isDirectory(directory)) {
            try (var files = Files.list(directory)) {
                for (var file : files.filter(
                                path -> path.getFileName().toString().matches("task-[A-Za-z0-9_-]+\\.json"))
                        .limit(128)
                        .toList()) {
                    try {
                        if (Files.size(file) < 32768) {
                            var saved = JSON.readValue(file.toFile(), Saved.class);
                            if (saved != null
                                    && saved.input() != null
                                    && saved.input().enabled())
                                probes.put(file.getFileName().toString().replaceFirst("\\.json$", ""), saved);
                        }
                    } catch (IOException ignored) {
                    }
                }
            }
        }
    }

    public synchronized View view(String id) {
        var saved = probes.get(id);
        return saved == null ? new View(null, "DISABLED", 0, 0, null, 0) : saved.view();
    }

    public synchronized View configure(String id, Input input) throws IOException {
        if (input == null) throw new IllegalArgumentException("缺少探针设置");
        if (!input.enabled()) {
            delete(id);
            return view(id);
        }
        if (input.intervalSeconds() < 60
                || input.intervalSeconds() > 3600
                || input.alertAfterSeconds() < 15
                || input.alertAfterSeconds() > 1800)
            throw new IllegalArgumentException("探针间隔须为 60–3600 秒，延迟阈值须为 15–1800 秒");
        var route = route(id, input.table());
        if (!probes.containsKey(id) && probes.size() >= 32) throw new IllegalStateException("探针数量已达上限");
        for (var other : probes.entrySet()) {
            if (other.getKey().equals(id)) continue;
            var task = store.findTask(other.getKey());
            if (task != null
                    && TaskRunnerService.sameEndpoint(route.source, store.findDataSource(task.sourceId))
                    && input.table().equalsIgnoreCase(other.getValue().input.table()))
                throw new IllegalArgumentException("此源端探针表已绑定另一个任务");
        }
        try (var source = open(route.source);
                var target = open(route.target)) {
            inspect(source, route.source, route.table, false);
            inspect(target, route.target, route.targetTable, true);
        } catch (SQLException e) {
            throw new IllegalArgumentException("无法核验专用探针表，请检查两端表结构、连接和权限");
        }
        var previous = probes.get(id);
        var saved = previous != null
                        && route.fingerprint.equals(previous.fingerprint)
                        && input.table().equals(previous.input.table())
                ? new Saved(
                        input,
                        route.fingerprint,
                        previous.token,
                        previous.state,
                        previous.committedAt,
                        previous.observedAt,
                        previous.latency,
                        previous.nextAt,
                        previous.pendingSince)
                : new Saved(input, route.fingerprint, null, "WAITING", 0, 0, null, 0, 0);
        put(id, saved);
        return saved.view();
    }

    public synchronized void delete(String id) throws IOException {
        if (probes.containsKey(id)) {
            Files.deleteIfExists(file(id));
            probes.remove(id);
        }
    }

    public void start() {
        executor.scheduleWithFixedDelay(this::tick, 5, 5, TimeUnit.SECONDS);
    }

    void tick() {
        String id;
        synchronized (this) {
            var ids = List.copyOf(probes.keySet());
            if (ids.isEmpty()) return;
            cursor = Math.floorMod(cursor, ids.size());
            id = ids.get(cursor++);
        }
        try {
            sample(id, System.currentTimeMillis());
        } catch (IOException | RuntimeException e) {
            org.slf4j.LoggerFactory.getLogger(SyncProbe.class).debug("Probe sample deferred for {}", id);
        }
    }

    synchronized void sample(String id, long now) throws IOException {
        var saved = probes.get(id);
        if (saved == null) return;
        if (store.findTask(id) == null) {
            delete(id);
            return;
        }
        Route route;
        try {
            route = route(id, saved.input.table());
        } catch (IllegalArgumentException e) {
            setState(id, saved, "CONFIGURATION_CHANGED");
            return;
        }
        if (!saved.fingerprint.equals(route.fingerprint)) {
            setState(id, saved, "CONFIGURATION_CHANGED");
            return;
        }
        if (!"RUNNING".equals(runner.getRuntimeStatus(id).get("status"))) {
            setState(id, saved, "TASK_STOPPED");
            return;
        }
        if (saved.token == null) {
            if (now < saved.nextAt) return;
            long next = now + saved.input.intervalSeconds() * 1000L;
            var token = UUID.randomUUID().toString();
            try (var lease = runner.reserveProbeWrite(route.source, route.target);
                    var left = open(route.source);
                    var right = open(route.target)) {
                inspect(right, route.target, route.targetTable, true);
                var columns = inspect(left, route.source, route.table, false);
                if (!store.matchesConfiguration(route.task, route.source, route.target))
                    throw new IllegalStateException("Probe configuration changed");
                put(
                        id,
                        new Saved(
                                saved.input,
                                saved.fingerprint,
                                token,
                                "SOURCE_COMMIT_UNKNOWN",
                                0,
                                saved.observedAt,
                                saved.latency,
                                next,
                                now));
                write(left, columns, token);
                long committed = System.currentTimeMillis();
                put(
                        id,
                        new Saved(
                                saved.input,
                                saved.fingerprint,
                                token,
                                "AWAITING_TARGET",
                                committed,
                                saved.observedAt,
                                saved.latency,
                                next,
                                now));
            } catch (SQLException e) {
                var current = probes.get(id);
                if (current.token != null) setState(id, current, "SOURCE_COMMIT_UNKNOWN");
                else
                    put(
                            id,
                            new Saved(
                                    saved.input,
                                    saved.fingerprint,
                                    null,
                                    "SOURCE_ERROR",
                                    saved.committedAt,
                                    saved.observedAt,
                                    saved.latency,
                                    next,
                                    0));
            } catch (IllegalStateException e) {
                setState(id, saved, "DEFERRED");
            }
            return;
        }
        try (var right = open(route.target)) {
            var sql = inspect(right, route.target, route.targetTable, true);
            try (var statement =
                    right.prepareStatement("SELECT " + sql.token + " FROM " + sql.table + " WHERE " + sql.id + "=1")) {
                statement.setQueryTimeout(5);
                try (var rows = statement.executeQuery()) {
                    if (rows.next() && saved.token.equals(rows.getString(1))) {
                        if (rows.next()) throw new SQLException("Duplicate probe key");
                        long observed = System.currentTimeMillis();
                        put(
                                id,
                                new Saved(
                                        saved.input,
                                        saved.fingerprint,
                                        null,
                                        "DELIVERED",
                                        saved.committedAt,
                                        observed,
                                        saved.committedAt > 0 ? Math.max(0, observed - saved.committedAt) : null,
                                        saved.nextAt,
                                        0));
                        return;
                    }
                }
            }
            long since = saved.committedAt > 0 ? saved.committedAt : saved.pendingSince;
            if (now - since >= Math.max(600_000L, 3_000L * saved.input.alertAfterSeconds()))
                put(
                        id,
                        new Saved(
                                saved.input,
                                saved.fingerprint,
                                null,
                                "DELAYED",
                                saved.committedAt,
                                saved.observedAt,
                                saved.latency,
                                now,
                                0));
            else
                setState(
                        id,
                        saved,
                        now - since >= 1000L * saved.input.alertAfterSeconds() ? "DELAYED" : "AWAITING_TARGET");
        } catch (SQLException e) {
            setState(id, saved, "TARGET_ERROR");
        }
    }

    private Route route(String id, String table) {
        var task = store.findTask(id);
        if (task == null
                || task.tables == null
                || !task.tables.contains(table)
                || !probeName(table)
                || task.postgresFencing
                || task.allowSharedTarget
                || TaskRunnerService.remoteCluster(task) != null
                || task.workerNode != null && !task.workerNode.isBlank()
                || task.rowFilter != null && !task.rowFilter.isBlank()
                || task.customProjection != null && !task.customProjection.isBlank()
                || task.cityTagColumn != null && !task.cityTagColumn.isBlank()
                || task.cityNameColumn != null && !task.cityNameColumn.isBlank())
            throw new IllegalArgumentException("请选择任务内的专用探针表 dsp_cdc_probe，任务须使用本地直接映射");
        var source = store.findDataSource(task.sourceId);
        var target = store.findDataSource(task.sinkId);
        if (source == null
                || target == null
                || !SOURCES.contains(type(source))
                || !TARGETS.contains(type(target))
                || ConnectorTypes.isDeprecatedDamengSource(source))
            throw new IllegalArgumentException("探针源支持达梦、金仓和 MySQL 系，目标须为受支持的 JDBC 或 StarRocks 数据库");
        var mapped = PipelineYamlBuilder.resolveTargetTable(task, target.type, table);
        var manual = task.tableColumns == null ? null : task.tableColumns.get(table);
        if (!probeName(mapped)
                || TaskRunnerService.sameEndpoint(source, target) && samePhysicalProbe(table, mapped, source, target)
                || manual != null && !manual.isEmpty()
                || task.tables.stream()
                                .filter(candidate -> PipelineYamlBuilder.resolveTargetTable(
                                                task, target.type, candidate)
                                        .equalsIgnoreCase(mapped))
                                .count()
                        != 1
                || TargetRouteConflicts.check(store, task).stream()
                        .anyMatch(row -> mapped.equalsIgnoreCase(row.targetTable())))
            throw new IllegalArgumentException("探针须一对一写入独立目标 dsp_cdc_probe 且保留原字段");
        return new Route(
                task,
                source,
                target,
                table,
                mapped,
                TaskRunnerService.positionFingerprint(task, source, target) + ":" + source.updatedAt + ":"
                        + target.updatedAt);
    }

    private static boolean samePhysicalProbe(
            String table, String mapped, DataSourceConfig source, DataSourceConfig target) {
        if ("kingbase".equals(type(source))
                && "kingbase".equals(type(target))
                && source.databaseName != null
                && !source.databaseName.isBlank()
                && target.databaseName != null
                && !target.databaseName.isBlank()
                && !source.databaseName.equalsIgnoreCase(target.databaseName)) return false;
        if (table.equalsIgnoreCase(mapped)) return true;
        String left = table.substring(table.indexOf('.') == table.lastIndexOf('.') ? 0 : table.indexOf('.') + 1);
        String right = mapped.substring(mapped.indexOf('.') == mapped.lastIndexOf('.') ? 0 : mapped.indexOf('.') + 1);
        return left.equalsIgnoreCase(right)
                && (source.databaseName == null
                        || target.databaseName == null
                        || source.databaseName.equalsIgnoreCase(target.databaseName));
    }

    private static boolean probeName(String table) {
        return table != null && table.matches("(?i)[a-z_][a-z0-9_]*(\\.[a-z_][a-z0-9_]*)?\\.dsp_cdc_probe");
    }

    private static String type(DataSourceConfig source) {
        return source.type.toLowerCase(Locale.ROOT);
    }

    static Connection open(DataSourceConfig source) throws SQLException {
        var options = new java.util.Properties();
        if (source.username != null) options.setProperty("user", source.username);
        if (source.password != null) options.setProperty("password", source.password);
        boolean seconds = Set.of("kingbase", "postgres", "postgresql").contains(type(source));
        options.setProperty("connectTimeout", seconds ? "5" : "5000");
        options.setProperty("socketTimeout", seconds ? "8" : "8000");
        return DriverManager.getConnection(DiagnosticService.buildJdbcUrl(source), options);
    }

    private static Columns inspect(Connection connection, DataSourceConfig endpoint, String table, boolean target)
            throws SQLException {
        var shape = TaskLaunchInspection.shape(connection, type(endpoint), table, new ArrayList<>(), target, false);
        if (shape == null
                || shape.columns().size() != 2
                || shape.primaryKey() == null
                || shape.primaryKey().size() != 1
                || !shape.primaryKey().get(0).equalsIgnoreCase("id")) throw new SQLException("Invalid probe schema");
        var id = shape.columns().values().stream()
                .filter(column -> column.name().equalsIgnoreCase("id"))
                .findFirst()
                .orElseThrow(() -> new SQLException("Missing id"));
        var token = shape.columns().values().stream()
                .filter(column -> column.name().equalsIgnoreCase("token"))
                .findFirst()
                .orElseThrow(() -> new SQLException("Missing token"));
        if (!Set.of(Types.INTEGER, Types.BIGINT, Types.DECIMAL, Types.NUMERIC).contains(id.type())
                || !Set.of(Types.VARCHAR, Types.NVARCHAR).contains(token.type())
                || token.precision() < 36) throw new SQLException("Invalid probe field types");
        return columns(endpoint, table, id.name(), token.name());
    }

    private static Columns columns(DataSourceConfig endpoint, String table, String id, String token) {
        String dialect =
                switch (type(endpoint)) {
                    case "starrocks", "mariadb" -> "mysql";
                    case "postgresql" -> "postgres";
                    default -> type(endpoint);
                };
        var quoting = JdbcDialect.of(dialect);
        String qualified = java.util.Arrays.stream(table.split("\\."))
                .map(quoting::quoteIdentifier)
                .collect(java.util.stream.Collectors.joining("."));
        return new Columns(qualified, quoting.quoteIdentifier(id), quoting.quoteIdentifier(token));
    }

    private static void write(Connection connection, Columns sql, String value) throws SQLException {
        connection.setAutoCommit(false);
        try (var update = connection.prepareStatement(
                "UPDATE " + sql.table + " SET " + sql.token + "=? WHERE " + sql.id + "=1")) {
            update.setQueryTimeout(5);
            update.setString(1, value);
            if (update.executeUpdate() == 0) {
                try (var insert = connection.prepareStatement(
                        "INSERT INTO " + sql.table + " (" + sql.id + "," + sql.token + ") VALUES (1,?)")) {
                    insert.setQueryTimeout(5);
                    insert.setString(1, value);
                    insert.executeUpdate();
                }
            }
            connection.commit();
        } catch (SQLException e) {
            connection.rollback();
            throw e;
        }
    }

    private void setState(String id, Saved prior, String state) throws IOException {
        if (!state.equals(prior.state))
            put(
                    id,
                    new Saved(
                            prior.input,
                            prior.fingerprint,
                            prior.token,
                            state,
                            prior.committedAt,
                            prior.observedAt,
                            prior.latency,
                            prior.nextAt,
                            prior.pendingSince));
    }

    private Path file(String id) {
        if (id == null || !id.matches("task-[A-Za-z0-9_-]{1,120}")) throw new IllegalArgumentException("任务编号无效");
        return directory.resolve(id + ".json");
    }

    private void put(String id, Saved saved) throws IOException {
        Files.createDirectories(directory);
        var temp = Files.createTempFile(directory, "probe-", ".tmp");
        try {
            try (var out = new java.io.FileOutputStream(temp.toFile())) {
                out.write(JSON.writeValueAsBytes(saved));
                out.getFD().sync();
            }
            Files.move(temp, file(id), StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            probes.put(id, saved);
        } finally {
            Files.deleteIfExists(temp);
        }
    }

    @Override
    public void close() {
        executor.shutdownNow();
    }
}
