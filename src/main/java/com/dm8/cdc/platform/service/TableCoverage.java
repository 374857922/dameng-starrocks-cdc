package com.dm8.cdc.platform.service;

import com.dm8.cdc.platform.model.PlatformModels.DataSourceConfig;
import com.dm8.cdc.platform.model.PlatformModels.SyncTaskConfig;
import com.dm8.cdc.platform.store.PlatformStore;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

public final class TableCoverage {
    private TableCoverage() {}

    public record Row(String table, String state, List<String> tasks, List<String> keys) {}

    public record Onboard(String templateId, String name, List<String> tables, long revision, boolean confirm) {}

    public record OnboardPreview(
            List<TaskLaunchInspection.TableReport> tables,
            List<String> problems,
            Map<String, String> routes,
            Map<String, List<String>> keys) {}

    public record Prepared(
            SyncTaskConfig template,
            DataSourceConfig source,
            DataSourceConfig target,
            Onboard input,
            OnboardPreview preview) {}

    public static List<Row> scan(PlatformStore store, DiagnosticService diagnostic, String sourceId, String schema)
            throws SQLException {
        var source = store.findDataSource(sourceId);
        if (source == null) throw new IllegalArgumentException("请选择源数据源");
        return scan(store, source, diagnostic.listTables(source), schema);
    }

    static List<Row> scan(
            PlatformStore store, DataSourceConfig source, List<Map<String, Object>> metadata, String schema) {
        var actual = new LinkedHashMap<String, List<String>>();
        for (var table : metadata) {
            if (table.get("fullName") instanceof String full
                    && (schema == null
                            || schema.isBlank()
                            || schema.equalsIgnoreCase(String.valueOf(table.get("schema")))))
                actual.put(full, keys(table));
        }
        var configured = new LinkedHashMap<String, List<String>>();
        var unresolved = new java.util.LinkedHashSet<String>();
        for (var task : store.listTasks()) {
            var endpoint = store.findDataSource(task.sourceId);
            if (endpoint == null || !TaskRunnerService.sameEndpoint(source, endpoint) || task.tables == null) continue;
            boolean sameDatabase =
                    Objects.equals(source.databaseName, endpoint.databaseName) || source.id.equals(endpoint.id);
            for (String table : task.tables) {
                if (table == null) continue;
                if (!explicit(table)) {
                    if (sameDatabase) unresolved.add(task.name);
                    continue;
                }
                if (!inSchema(table, schema) || !sameDatabase && !actual.containsKey(table)) continue;
                configured.computeIfAbsent(table, key -> new ArrayList<>()).add(task.name);
            }
        }
        var names = new java.util.TreeSet<>(actual.keySet());
        names.addAll(configured.keySet());
        var result = new ArrayList<Row>();
        for (String table : names) {
            var tasks = configured.getOrDefault(table, List.of());
            String state = !actual.containsKey(table)
                    ? "MISSING"
                    : tasks.size() > 1
                            ? "DUPLICATE"
                            : !unresolved.isEmpty() ? "UNVERIFIED" : tasks.isEmpty() ? "UNMANAGED" : "COVERED";
            var owners = new ArrayList<>(tasks);
            if ("UNVERIFIED".equals(state)) owners.addAll(unresolved);
            result.add(new Row(table, state, List.copyOf(owners), actual.getOrDefault(table, List.of())));
        }
        return List.copyOf(result);
    }

    public static boolean explicit(String table) {
        return table != null && table.matches("[\\p{L}_][\\p{L}\\p{N}_$-]*(\\.[\\p{L}_][\\p{L}\\p{N}_$-]*){1,2}");
    }

    private static boolean inSchema(String table, String schema) {
        if (schema == null || schema.isBlank()) return true;
        var path = table.split("\\.");
        return path.length >= 2 && schema.equalsIgnoreCase(path[path.length - 2]);
    }

    private static List<String> keys(Map<String, Object> table) {
        return table.get("primaryKeys") instanceof List<?> values
                ? values.stream().map(String.class::cast).toList()
                : List.of();
    }

    public static Prepared prepare(PlatformStore store, DiagnosticService diagnostics, Onboard input)
            throws SQLException {
        if (input == null
                || input.templateId() == null
                || input.name() == null
                || input.name().isBlank()
                || input.name().length() > 100
                || input.tables() == null
                || input.tables().isEmpty()
                || input.tables().size() > 25
                || input.tables().stream().anyMatch(Objects::isNull)
                || new java.util.HashSet<>(input.tables()).size()
                        != input.tables().size()) throw new IllegalArgumentException("请填写新组名并选择 1 至 25 张不同的源表");
        var template = store.findTask(input.templateId());
        if (template == null || template.updatedAt != input.revision())
            throw new IllegalArgumentException("模板任务已变化，请刷新");
        var source = store.findDataSource(template.sourceId);
        var target = store.findDataSource(template.sinkId);
        if (source == null || target == null) throw new IllegalArgumentException("模板缺少源或目标数据源");
        var draft = store.findTask(template.id);
        draft.id = null;
        draft.name = input.name().strip();
        draft.tables = List.copyOf(input.tables());
        draft.customMappings = Map.of();
        draft.tableColumns = Map.of();
        draft.startupMode = "initial";
        draft.specificScn = -1;
        var problems = new ArrayList<String>();
        var available = scan(store, source, diagnostics.listTables(source), null).stream()
                .collect(java.util.stream.Collectors.toMap(Row::table, row -> row));
        var pks = new LinkedHashMap<String, List<String>>();
        for (String table : input.tables()) {
            var row = available.get(table);
            if (row != null && "UNVERIFIED".equals(row.state())) problems.add(table + " 可能被现有表达式选中，请先核对");
            else if (row == null || !"UNMANAGED".equals(row.state())) problems.add(table + " 已纳管或目录未找到");
            else if (row.keys().isEmpty()) problems.add(table + " 缺少物理主键");
            else pks.put(table, row.keys());
        }
        draft.tablePrimaryKeys = pks;
        var routes = new LinkedHashMap<String, String>();
        for (String table : draft.tables)
            routes.put(table, PipelineYamlBuilder.resolveTargetTable(draft, target.type, table));
        var findings = new ArrayList<TaskLaunchInspection.Finding>();
        List<TaskLaunchInspection.TableReport> tables = List.of();
        if (problems.isEmpty()) {
            TaskGroups.validateExecution(draft, source, target);
            TargetRouteConflicts.requireSafe(store, draft);
            tables = TaskLaunchInspection.inspectTables(draft, source, target, draft.tables, 0, findings);
            for (var report : tables)
                for (var finding : report.findings()) {
                    if (finding.severity() == TaskLaunchInspection.Severity.BLOCKING)
                        problems.add(report.sourceTable() + " · " + finding.message());
                }
        }
        return new Prepared(
                template,
                source,
                target,
                input,
                new OnboardPreview(tables, List.copyOf(problems), Map.copyOf(routes), Map.copyOf(pks)));
    }
}
