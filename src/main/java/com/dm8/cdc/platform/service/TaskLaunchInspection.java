package com.dm8.cdc.platform.service;

import com.dm8.cdc.platform.model.PlatformModels.DataSourceConfig;
import com.dm8.cdc.platform.model.PlatformModels.SyncTaskConfig;
import com.dm8.cdc.platform.store.PlatformStore;
import com.dm8.cdc.sink.jdbc.JdbcDialect;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Types;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.regex.Pattern;

/** Table-scoped, read-only preflight. A finding never changes the task or database. */
public final class TaskLaunchInspection {
    private static final int PAGE_SIZE = 25;
    private static final int TIMEOUT_SECONDS = 5;
    static final Set<String> JDBC_SOURCES = Set.of(
            "dameng",
            "kingbase",
            "mysql",
            "mariadb",
            "postgres",
            "postgresql",
            "sqlserver",
            "oracle",
            "db2",
            "tidb",
            "oceanbase",
            "vitess");
    private static final Pattern PRIMARY = Pattern.compile("(?i)\\bPRIMARY\\s+KEY\\s*\\(([^)]*)\\)");
    private static final Pattern IDENTIFIER = Pattern.compile("[\\p{L}_][\\p{L}\\p{N}_$-]{0,127}");
    private final PlatformStore store;
    private final TaskRunnerService runner;

    public enum Severity {
        BLOCKING,
        WARNING,
        VERIFY
    }

    public record Finding(Severity severity, String code, String field, String message) {}

    public record TableReport(
            String sourceTable, String targetTable, List<Finding> findings, List<String> sourceFields) {
        public TableReport(String sourceTable, String targetTable, List<Finding> findings) {
            this(sourceTable, targetTable, findings, List.of());
        }
    }

    public record Report(
            TaskRunnerService.StartPreflight startup,
            List<Finding> findings,
            List<TableReport> tables,
            int offset,
            int totalTables,
            Integer nextOffset) {}

    record Column(String name, int type, String typeName, int precision, int scale) {}

    record Shape(Map<String, Column> columns, List<String> primaryKey) {}

    public TaskLaunchInspection(PlatformStore store, TaskRunnerService runner) {
        this.store = store;
        this.runner = runner;
    }

    public Report check(String id, int offset) {
        var task = store.findTask(id);
        if (task == null) throw new IllegalArgumentException("任务不存在");
        var source = store.findDataSource(task.sourceId);
        var target = store.findDataSource(task.sinkId);
        var tables = task.tables == null ? List.<String>of() : task.tables;
        if (offset < 0 || (offset > 0 && offset >= tables.size())) throw new IllegalArgumentException("体检分页超出范围");
        var startup = runner.startPreflight(id);
        var global = new ArrayList<Finding>();
        if (startup.blocked()) {
            global.add(finding(Severity.BLOCKING, "STARTUP_BLOCKED", null, startup.message()));
        } else if (!"READY".equals(startup.sourceReadiness())) {
            global.add(finding(Severity.VERIFY, "SOURCE_READINESS", null, "执行节点到源库的连接、权限或日志位点仍需核实"));
        }
        if (source == null || target == null)
            return new Report(startup, global, List.of(), offset, tables.size(), null);
        for (var conflict : TargetRouteConflicts.check(store, task)) {
            boolean allowed = task.allowSharedTarget && "SHARED_TARGET".equals(conflict.kind());
            global.add(finding(
                    allowed ? Severity.WARNING : Severity.BLOCKING,
                    conflict.kind(),
                    conflict.targetTable(),
                    allowed ? "目标表与其他任务共享，请单独核对主键范围" : "目标表存在未明确允许的共享写入，请检查表路由"));
        }
        if (PipelineYamlBuilder.usesJdbcSink(type(target)) && task.schemaChangeEnabled && !task.ignoreDropColumn) {
            global.add(finding(
                    Severity.BLOCKING,
                    "DROP_COLUMN_UNSAFE",
                    null,
                    "JDBC 目标开启自动演进时必须开启 ignore-drop-column，否则删列后检查点重放会失败"));
        }
        var reports = inspectTables(task, source, target, tables, offset, global);
        int end = offset + reports.size();
        if (!store.matchesConfiguration(task, source, target)) throw new IllegalStateException("体检期间配置已变化，请重新检查");
        return new Report(startup, global, reports, offset, tables.size(), end < tables.size() ? end : null);
    }

    private static String type(DataSourceConfig config) {
        return config.type == null ? "" : config.type.strip().toLowerCase(Locale.ROOT);
    }

    public record FieldChange(String sourceField, String previousTarget, String proposedTarget) {}

    public record TableChange(
            String table,
            String kind,
            String previousTarget,
            String proposedTarget,
            List<String> previousKeys,
            List<String> proposedKeys,
            List<FieldChange> changedFields) {}

    public record ChangePreview(
            String revision,
            TaskRunnerService.StartPreflight startup,
            List<String> changedSettings,
            List<TableChange> changes,
            List<Finding> findings,
            List<TableReport> inspected,
            int totalTablesToInspect) {}

    public ChangePreview preview(String id, SyncTaskConfig draft) {
        var saved = store.findTask(id);
        if (saved == null) throw new IllegalArgumentException("任务不存在");
        draft.id = id;
        draft.tiDbHandoff = null; // saveTask clears the previous handoff.
        var source = store.findDataSource(draft.sourceId);
        var target = store.findDataSource(draft.sinkId);
        if (source == null || target == null || draft.tables == null || draft.tables.isEmpty())
            throw new IllegalArgumentException("请选择源、目标及同步表");
        var oldSource = store.findDataSource(saved.sourceId);
        var oldTarget = store.findDataSource(saved.sinkId);
        var settings = new ArrayList<String>();
        boolean endpoints = !java.util.Objects.equals(draft.sourceId, saved.sourceId)
                || !java.util.Objects.equals(draft.sinkId, saved.sinkId);
        if (!java.util.Objects.equals(draft.sourceId, saved.sourceId))
            settings.add("源数据源 " + (oldSource == null ? saved.sourceId : oldSource.name) + " → " + source.name);
        if (!java.util.Objects.equals(draft.sinkId, saved.sinkId))
            settings.add("目标数据源 " + (oldTarget == null ? saved.sinkId : oldTarget.name) + " → " + target.name);
        if (!java.util.Objects.equals(draft.workerNode, saved.workerNode)
                || !java.util.Objects.equals(draft.remoteFlinkCluster, saved.remoteFlinkCluster)) settings.add("执行节点");
        if (!java.util.Objects.equals(draft.startupMode, saved.startupMode) || draft.specificScn != saved.specificScn)
            settings.add("启动模式或指定位置");
        boolean projections = !java.util.Objects.equals(saved.customProjection, draft.customProjection)
                || !java.util.Objects.equals(saved.rowFilter, draft.rowFilter)
                || !java.util.Objects.equals(saved.cityTagColumn, draft.cityTagColumn)
                || !java.util.Objects.equals(saved.cityTagValue, draft.cityTagValue)
                || !java.util.Objects.equals(saved.cityNameColumn, draft.cityNameColumn)
                || !java.util.Objects.equals(saved.cityNameValue, draft.cityNameValue)
                || saved.appendCityTagToPrimaryKey != draft.appendCityTagToPrimaryKey;
        if (projections) settings.add("投影、过滤或附加字段");
        if (saved.schemaChangeEnabled != draft.schemaChangeEnabled || saved.ignoreDropColumn != draft.ignoreDropColumn)
            settings.add("结构演进策略");
        var previous = saved.tables == null ? List.<String>of() : saved.tables;
        var all = new java.util.LinkedHashSet<>(previous);
        all.addAll(draft.tables);
        var changes = new ArrayList<TableChange>();
        var inspect = new ArrayList<String>();
        for (String table : all) {
            boolean existed = previous.contains(table), remains = draft.tables.contains(table);
            String oldRoute = existed && oldTarget != null
                    ? PipelineYamlBuilder.resolveTargetTable(saved, oldTarget.type, table)
                    : null;
            String newRoute = remains ? PipelineYamlBuilder.resolveTargetTable(draft, target.type, table) : null;
            var beforeKeys = mapping(saved.tablePrimaryKeys, table, List.<String>of());
            var afterKeys = mapping(draft.tablePrimaryKeys, table, List.<String>of());
            var before = mapping(saved.tableColumns, table, Map.<String, String>of());
            var after = mapping(draft.tableColumns, table, Map.<String, String>of());
            boolean changed = endpoints
                    || projections
                    || !java.util.Objects.equals(oldRoute, newRoute)
                    || !beforeKeys.equals(afterKeys)
                    || !before.equals(after);
            if (existed && remains && !changed) continue;
            if (remains) inspect.add(table);
            changes.add(new TableChange(
                    table,
                    !existed ? "ADDED" : !remains ? "REMOVED" : "CHANGED",
                    oldRoute,
                    newRoute,
                    beforeKeys,
                    afterKeys,
                    fieldChanges(before, after, List.of())));
        }
        var findings = new ArrayList<Finding>();
        for (var conflict : TargetRouteConflicts.check(store, draft)) {
            boolean allowed = draft.allowSharedTarget && "SHARED_TARGET".equals(conflict.kind());
            findings.add(finding(
                    allowed ? Severity.WARNING : Severity.BLOCKING,
                    conflict.kind(),
                    conflict.targetTable(),
                    allowed ? "目标表由多个任务共享" : "目标表路由冲突"));
        }
        if (PipelineYamlBuilder.usesJdbcSink(type(target)) && draft.schemaChangeEnabled && !draft.ignoreDropColumn) {
            findings.add(finding(
                    Severity.BLOCKING,
                    "DROP_COLUMN_UNSAFE",
                    null,
                    "JDBC 目标开启自动演进时必须开启 ignore-drop-column，否则删列后检查点重放会失败"));
        }
        var startup = runner.previewPosition(saved, draft);
        var reports = inspectTables(draft, source, target, inspect, 0, findings);
        var sourceFields = new LinkedHashMap<String, List<String>>();
        for (var report : reports) sourceFields.put(report.sourceTable(), report.sourceFields());
        changes.replaceAll(change -> {
            if (!"CHANGED".equals(change.kind())) return change;
            var before = mapping(saved.tableColumns, change.table(), Map.<String, String>of());
            var after = mapping(draft.tableColumns, change.table(), Map.<String, String>of());
            if (before.isEmpty() == after.isEmpty()) return change;
            return new TableChange(
                    change.table(),
                    change.kind(),
                    change.previousTarget(),
                    change.proposedTarget(),
                    change.previousKeys(),
                    change.proposedKeys(),
                    fieldChanges(before, after, sourceFields.getOrDefault(change.table(), List.of())));
        });
        var current = store.findTask(id);
        if (current == null
                || current.updatedAt != saved.updatedAt
                || !sameRevision(oldSource, store.findDataSource(saved.sourceId))
                || !sameRevision(oldTarget, store.findDataSource(saved.sinkId))
                || !sameRevision(source, store.findDataSource(source.id))
                || !sameRevision(target, store.findDataSource(target.id)))
            throw new IllegalStateException("预检期间配置已变化，请重新检查");
        return new ChangePreview(
                revision(saved, source, target), startup, settings, changes, findings, reports, inspect.size());
    }

    private static List<FieldChange> fieldChanges(
            Map<String, String> before, Map<String, String> after, List<String> physicalFields) {
        var names = new java.util.TreeSet<>(before.keySet());
        names.addAll(after.keySet());
        names.addAll(physicalFields);
        return names.stream()
                .map(name -> new FieldChange(
                        name, before.isEmpty() ? name : before.get(name), after.isEmpty() ? name : after.get(name)))
                .filter(change -> !java.util.Objects.equals(change.previousTarget(), change.proposedTarget()))
                .toList();
    }

    public static String revision(SyncTaskConfig current, DataSourceConfig source, DataSourceConfig target) {
        return current == null || source == null || target == null
                ? ""
                : current.updatedAt + ":" + source.updatedAt + ":" + target.updatedAt;
    }

    private static boolean sameRevision(DataSourceConfig expected, DataSourceConfig current) {
        return expected == null ? current == null : current != null && expected.updatedAt == current.updatedAt;
    }

    private static <T> T mapping(Map<String, T> map, String table, T fallback) {
        return map == null || map.get(table) == null ? fallback : map.get(table);
    }

    static List<TableReport> inspectTables(
            SyncTaskConfig task,
            DataSourceConfig source,
            DataSourceConfig target,
            List<String> tables,
            int offset,
            List<Finding> global) {
        String st = type(source), tt = type(target);
        boolean sourceJdbc = JDBC_SOURCES.contains(st), targetJdbc = ConnectorTypes.hasJdbcTarget(tt);
        if (!sourceJdbc || !targetJdbc)
            global.add(finding(Severity.VERIFY, "METADATA_UNAVAILABLE", null, "部分连接器缺少可核验的 JDBC 表结构"));
        var reports = new ArrayList<TableReport>();
        int end = Math.min(tables.size(), offset + PAGE_SIZE);
        if (offset < end) {
            try (Connection left = sourceJdbc ? open(source, global, "源库") : null;
                    Connection right = targetJdbc ? open(target, global, "目标库") : null) {
                boolean starRocksMicros = "starrocks".equals(tt) && right != null && starRocksMicros(right);
                for (String table : tables.subList(offset, end)) {
                    String route = PipelineYamlBuilder.resolveTargetTable(task, tt, table);
                    var findings = new ArrayList<Finding>();
                    Shape input = shape(left, st, table, findings, false, false);
                    Shape output = shape(right, tt, route, findings, true, task.autoCreateTable);
                    if (input != null) {
                        checkSourceKey(task, table, input, findings);
                        if ("kingbase".equals(st)) kingbase(left, task, table, input, findings);
                        if ("sqlserver".equals(st) && "starrocks".equals(tt))
                            checkSqlServerStarRocksTypes(input, findings);
                        if (output != null) compare(task, table, input, output, tt, starRocksMicros, findings);
                    }
                    reports.add(new TableReport(
                            table,
                            route,
                            findings,
                            input == null
                                    ? List.of()
                                    : List.copyOf(input.columns().keySet())));
                }
            } catch (SQLException e) {
                global.add(finding(Severity.VERIFY, "METADATA_INTERRUPTED", null, "元数据连接中断，请刷新体检"));
            }
        }
        return reports;
    }

    static Connection open(DataSourceConfig config, List<Finding> findings, String endpoint) {
        try {
            return DriverManager.getConnection(
                    DiagnosticService.buildJdbcUrl(config), config.username, config.password);
        } catch (SQLException | IllegalArgumentException e) {
            findings.add(finding(Severity.VERIFY, "JDBC_UNAVAILABLE", endpoint, "控制台无法连接以读取元数据，请核对网络、凭据及执行节点的连通性"));
            return null;
        }
    }

    private static Finding finding(Severity severity, String code, String field, String message) {
        return new Finding(severity, code, field, message);
    }

    static Shape shape(
            Connection connection,
            String type,
            String table,
            List<Finding> findings,
            boolean target,
            boolean autoCreate) {
        if (connection == null) return null;
        String[] path = table.split("\\.", -1);
        if (path.length > 3
                || Arrays.stream(path)
                        .anyMatch(part -> !IDENTIFIER.matcher(part).matches())) {
            findings.add(finding(Severity.VERIFY, "ROUTE_UNRESOLVED", table, "需要在实际执行前核对动态或特殊标识符路由"));
            return null;
        }
        String dialectName =
                switch (type) {
                    case "starrocks", "mariadb", "tidb", "oceanbase", "doris", "vitess" -> "mysql";
                    case "postgresql" -> "postgres";
                    case "oracle", "db2" -> "dameng"; // ANSI identifier quoting for these metadata queries.
                    default -> type;
                };
        String qualified;
        try {
            var dialect = JdbcDialect.of(dialectName);
            qualified = Arrays.stream(path)
                    .map(dialect::quoteIdentifier)
                    .reduce((a, b) -> a + "." + b)
                    .orElseThrow();
        } catch (IllegalArgumentException e) {
            findings.add(finding(Severity.VERIFY, "METADATA_UNAVAILABLE", table, "该连接器暂无表级元数据检查"));
            return null;
        }
        var columns = new LinkedHashMap<String, Column>();
        String catalog;
        String schema;
        String name;
        try (var statement = connection.createStatement()) {
            statement.setQueryTimeout(TIMEOUT_SECONDS);
            try (var rows = statement.executeQuery("SELECT * FROM " + qualified + " WHERE 1=0")) {
                var meta = rows.getMetaData();
                for (int i = 1; i <= meta.getColumnCount(); i++) {
                    String column = meta.getColumnName(i);
                    columns.put(
                            column,
                            new Column(
                                    column,
                                    meta.getColumnType(i),
                                    meta.getColumnTypeName(i),
                                    meta.getPrecision(i),
                                    meta.getScale(i)));
                }
                catalog = meta.getCatalogName(1);
                schema = meta.getSchemaName(1);
                name = meta.getTableName(1);
            }
        } catch (SQLException e) {
            String sqlState = e.getSQLState();
            boolean missing = "42P01".equals(sqlState)
                    || "42S02".equals(sqlState)
                    || ("dameng".equals(type) && e.getErrorCode() == -2106);
            findings.add(finding(
                    missing && (!target || !autoCreate) ? Severity.BLOCKING : Severity.VERIFY,
                    missing ? "TABLE_NOT_FOUND" : "TABLE_UNREADABLE",
                    table,
                    target && autoCreate ? "无法读取目标表；若尚未建表，需验证任务的自动建表结果" : "无法读取表结构，请核对表是否存在及读取权限"));
            return null;
        }

        try {
            List<String> pk;
            if ("starrocks".equals(type)) {
                try (var statement = connection.createStatement()) {
                    statement.setQueryTimeout(TIMEOUT_SECONDS);
                    try (var rows = statement.executeQuery("SHOW CREATE TABLE " + qualified)) {
                        var matcher = PRIMARY.matcher(rows.next() ? rows.getString(2) : "");
                        pk = matcher.find()
                                ? Arrays.stream(matcher.group(1).split(","))
                                        .map(v -> v.trim().replace("`", ""))
                                        .toList()
                                : List.of();
                    }
                }
            } else {
                boolean mysql = "mysql".equals(dialectName);
                if (name == null || name.isBlank()) name = path[path.length - 1];
                if (schema == null || schema.isBlank())
                    schema = path.length > 1 && !mysql ? path[path.length - 2] : null;
                if (catalog == null || catalog.isBlank())
                    catalog = path.length == 3 || path.length == 2 && mysql ? path[0] : connection.getCatalog();
                if (!mysql && (schema == null || schema.isBlank())) schema = connection.getSchema();
                if (mysql ? catalog == null || catalog.isBlank() : schema == null || schema.isBlank())
                    throw new SQLException("Missing table namespace");
                var keys = new TreeMap<Integer, String>();
                try (var rows = connection.getMetaData().getPrimaryKeys(catalog, schema, name)) {
                    while (rows.next()) {
                        if (!name.equals(rows.getString("TABLE_NAME"))
                                || keys.put(rows.getInt("KEY_SEQ"), rows.getString("COLUMN_NAME")) != null)
                            throw new SQLException("Ambiguous key metadata");
                    }
                }
                pk = List.copyOf(keys.values());
            }
            return new Shape(columns, pk);
        } catch (SQLException e) {
            findings.add(finding(Severity.VERIFY, "KEY_METADATA_UNAVAILABLE", table, "无法确认物理主键，请在执行库核对"));
            return new Shape(columns, null);
        }
    }

    static void checkSqlServerStarRocksTypes(Shape source, List<Finding> findings) {
        if (source.primaryKey != null) {
            for (String key : source.primaryKey) {
                Column field = column(source, key);
                if (field == null) continue;
                switch (field.type) {
                    case Types.BINARY,
                            Types.VARBINARY,
                            Types.LONGVARBINARY,
                            Types.BLOB,
                            Types.REAL,
                            Types.FLOAT,
                            Types.DOUBLE -> findings.add(
                            finding(Severity.BLOCKING, "STARROCKS_KEY_TYPE", key, "StarRocks 主键不支持此字段类型，需使用可兼容的主键"));
                    default -> {
                        if ((text(field) && field.precision > 128) || source.primaryKey.size() > 1 && text(field))
                            findings.add(finding(
                                    Severity.VERIFY,
                                    "STARROCKS_KEY_BYTES",
                                    key,
                                    "请核对实际主键编码字节数与 StarRocks 主键长度上限，默认上限 128 字节"));
                    }
                }
            }
        }
        for (Column field : source.columns.values()) {
            if (isTimestamp(field) && field.scale > 6) {
                boolean key =
                        source.primaryKey != null && source.primaryKey.stream().anyMatch(field.name::equalsIgnoreCase);
                findings.add(finding(
                        key ? Severity.BLOCKING : Severity.WARNING,
                        key ? "STARROCKS_KEY_TIMESTAMP_SCALE" : "STARROCKS_TIMESTAMP_SCALE",
                        field.name,
                        key
                                ? "时间主键精度超过 StarRocks DATETIME 的 6 位小数秒，必须使用无损主键映射"
                                : "StarRocks DATETIME 最多保留 6 位小数秒，源字段精度更高"));
            }
            if (text(field) && (field.precision <= 0 || field.precision > 262144))
                findings.add(finding(
                        Severity.VERIFY,
                        "STARROCKS_TEXT_BYTES",
                        field.name,
                        "请核对 UTF-8 文本容量。SQL Server CDC 超限文本可能写入失败"));
        }
    }

    private static void checkSourceKey(SyncTaskConfig task, String table, Shape source, List<Finding> findings) {
        if (source.primaryKey == null) return;
        if (source.primaryKey.isEmpty())
            findings.add(finding(
                    task.allowKeyless ? Severity.WARNING : Severity.BLOCKING,
                    "SOURCE_KEY_MISSING",
                    null,
                    "源表没有物理主键。故障重放可能重复写入，更新和删除需单独验证"));
        var configured = configuredKeys(task, table);
        if (!configured.isEmpty() && !sameKeys(configured, source.primaryKey))
            findings.add(finding(Severity.BLOCKING, "SOURCE_KEY_MISMATCH", null, "任务保存的主键与源表物理主键不同，请重新选表保存"));
    }

    private static List<String> configuredKeys(SyncTaskConfig task, String table) {
        return task.tablePrimaryKeys == null ? List.of() : task.tablePrimaryKeys.getOrDefault(table, List.of());
    }

    private static boolean sameKeys(List<String> left, List<String> right) {
        return left.size() == right.size()
                && left.stream().allMatch(name -> right.stream().anyMatch(name::equalsIgnoreCase));
    }

    static void compare(
            SyncTaskConfig task,
            String table,
            Shape source,
            Shape target,
            String targetType,
            boolean starRocksMicros,
            List<Finding> findings) {
        var mapping = task.tableColumns == null ? null : task.tableColumns.get(table);
        boolean explicit = mapping != null && !mapping.isEmpty();
        if (task.customProjection != null && !task.customProjection.isBlank()) {
            findings.add(finding(Severity.VERIFY, "CUSTOM_PROJECTION", null, "自定义投影的输出字段与类型需用实际同步样本核对"));
            return;
        }
        var columns = explicit ? mapping : new LinkedHashMap<String, String>();
        if (!explicit) source.columns.keySet().forEach(name -> columns.put(name, name));
        for (var route : columns.entrySet()) {
            Column left = column(source, route.getKey()), right = column(target, route.getValue());
            if (left == null || right == null) {
                findings.add(finding(
                        Severity.BLOCKING,
                        "COLUMN_MISSING",
                        route.getValue(),
                        left == null ? "映射引用的源字段不存在或不明确" : "目标字段不存在或不明确"));
            } else if (isTimestamp(left) && isTimestamp(right)) {
                if ("starrocks".equals(targetType) && left.scale > 0 && !starRocksMicros) {
                    findings.add(finding(
                            Severity.VERIFY,
                            "TIMESTAMP_PRECISION_UNVERIFIED",
                            route.getValue(),
                            "无法确认 StarRocks 对小数秒的存储能力，请用 Stream Load 样本核对"));
                    continue;
                }
                int targetScale = "starrocks".equals(targetType) ? 6 : right.scale;
                if (left.scale > targetScale)
                    findings.add(finding(
                            Severity.WARNING,
                            "TIMESTAMP_PRECISION",
                            route.getValue(),
                            "源列有 " + left.scale + " 位小数秒，目标按 " + targetScale + " 位核查，可能丢失精度"));
            } else if (isTimestamp(left) || isTimestamp(right)) {
                findings.add(finding(Severity.VERIFY, "TIMESTAMP_TYPE", route.getValue(), "两端时间字段类型不同，请核对转换结果"));
            } else if (text(left) && text(right) && left.precision > right.precision && right.precision > 0) {
                findings.add(
                        finding(Severity.WARNING, "TEXT_CAPACITY", route.getValue(), "目标文本字段容量小于源字段，请检查截断或写入失败风险"));
            } else if (Set.of(Types.DECIMAL, Types.NUMERIC).contains(left.type)
                    && Set.of(Types.DECIMAL, Types.NUMERIC).contains(right.type)
                    && left.precision > 0
                    && right.precision > 0
                    && (left.scale > right.scale || left.precision - left.scale > right.precision - right.scale)) {
                findings.add(finding(Severity.WARNING, "NUMERIC_PRECISION", route.getValue(), "目标小数位或整数位容量小于源列"));
            }
        }
        var sourcePk = configuredKeys(task, table);
        if (sourcePk.isEmpty()) sourcePk = source.primaryKey;
        if (sourcePk == null || sourcePk.isEmpty() || target.primaryKey == null) return;
        var expected = new ArrayList<String>();
        for (String key : sourcePk) {
            String mapped = columns.entrySet().stream()
                    .filter(e -> key.equalsIgnoreCase(e.getKey()))
                    .map(Map.Entry::getValue)
                    .findFirst()
                    .orElse(key);
            expected.add(mapped);
        }
        if (task.appendCityTagToPrimaryKey && task.cityTagColumn != null && !task.cityTagColumn.isBlank())
            expected.add(task.cityTagColumn.strip());
        if (!sameKeys(expected, target.primaryKey))
            findings.add(finding(
                    Severity.BLOCKING,
                    "TARGET_KEY_MISMATCH",
                    null,
                    "目标物理主键为 " + target.primaryKey + "，任务写入主键为 " + expected));
    }

    private static boolean text(Column column) {
        return switch (column.type) {
            case Types.CHAR,
                    Types.VARCHAR,
                    Types.LONGVARCHAR,
                    Types.NCHAR,
                    Types.NVARCHAR,
                    Types.LONGNVARCHAR,
                    Types.CLOB,
                    Types.NCLOB -> true;
            default -> false;
        };
    }

    private static Column column(Shape shape, String name) {
        var exact = shape.columns.get(name);
        if (exact != null) return exact;
        var matches = shape.columns.values().stream()
                .filter(c -> c.name.equalsIgnoreCase(name))
                .limit(2)
                .toList();
        return matches.size() == 1 ? matches.get(0) : null;
    }

    private static boolean isTimestamp(Column column) {
        return column.type == Types.TIMESTAMP
                || column.type == Types.TIMESTAMP_WITH_TIMEZONE
                || "DATETIME".equalsIgnoreCase(column.typeName)
                || "DATETIME2".equalsIgnoreCase(column.typeName)
                || "DATETIMEOFFSET".equalsIgnoreCase(column.typeName);
    }

    private static boolean starRocksMicros(Connection connection) {
        try (var statement = connection.createStatement()) {
            statement.setQueryTimeout(TIMEOUT_SECONDS);
            try (var rows = statement.executeQuery(
                    "SELECT date_format(CAST('2026-01-01 00:00:00.123456' AS DATETIME), '%f')")) {
                return rows.next() && "123456".equals(rows.getString(1));
            }
        } catch (SQLException e) {
            return false;
        }
    }

    private static void kingbase(
            Connection source, SyncTaskConfig task, String table, Shape shape, List<Finding> findings) {
        String[] path = table.split("\\.");
        if (path.length < 2) return;
        String schema = path[path.length - 2], name = path[path.length - 1];
        var large = shape.columns.values().stream()
                .filter(c -> Set.of(
                                        Types.CLOB,
                                        Types.NCLOB,
                                        Types.BLOB,
                                        Types.LONGVARCHAR,
                                        Types.LONGNVARCHAR,
                                        Types.LONGVARBINARY)
                                .contains(c.type)
                        || Set.of("TEXT", "BYTEA", "CLOB", "BLOB")
                                .contains(String.valueOf(c.typeName).toUpperCase(Locale.ROOT)))
                .map(Column::name)
                .toList();
        try (var statement = source.prepareStatement("SELECT c.relreplident FROM sys_class c "
                + "JOIN sys_namespace n ON n.oid = c.relnamespace WHERE n.nspname = ? AND c.relname = ?")) {
            statement.setQueryTimeout(TIMEOUT_SECONDS);
            statement.setString(1, schema);
            statement.setString(2, name);
            try (var rows = statement.executeQuery()) {
                if (!rows.next()) {
                    findings.add(finding(Severity.VERIFY, "KINGBASE_IDENTITY_UNVERIFIED", null, "未识别表的复制标识"));
                } else if (!large.isEmpty() && !"f".equals(rows.getString(1))) {
                    for (String field : large)
                        findings.add(finding(
                                Severity.WARNING,
                                "KINGBASE_LOB_IDENTITY",
                                field,
                                "表未使用 REPLICA IDENTITY FULL；请验证只更新其他字段时大字段正文能否完整采集"));
                }
            }
        } catch (SQLException e) {
            findings.add(finding(Severity.VERIFY, "KINGBASE_IDENTITY_UNVERIFIED", null, "无法读取表的复制标识"));
        }
        String publication = task.groupParentId == null
                ? "dbz_publication"
                : TaskGroups.publication(PipelineYamlBuilder.replicationSlotName("kingbase", task.id));
        try (var statement = source.prepareStatement(
                "SELECT 1 FROM sys_publication_tables " + "WHERE pubname = ? AND schemaname = ? AND tablename = ?")) {
            statement.setQueryTimeout(TIMEOUT_SECONDS);
            statement.setString(1, publication);
            statement.setString(2, schema);
            statement.setString(3, name);
            try (var rows = statement.executeQuery()) {
                if (!rows.next())
                    findings.add(finding(
                            Severity.VERIFY,
                            "KINGBASE_PUBLICATION",
                            null,
                            "未在 " + publication + " 中发现该表，请核对发布覆盖或创建权限"));
            }
        } catch (SQLException e) {
            findings.add(finding(Severity.VERIFY, "KINGBASE_PUBLICATION_UNVERIFIED", null, "无法确认发布是否包含该表"));
        }
    }
}
