package com.dm8.cdc.platform.service;

import com.dm8.cdc.platform.model.PlatformModels.SyncTaskConfig;
import com.dm8.cdc.platform.store.PlatformStore;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

public final class BatchTableConfiguration {
    private BatchTableConfiguration() {}

    public record Input(
            SyncTaskConfig draft,
            String prefix,
            String targetDatabase,
            boolean lowerCase,
            boolean replaceCustomRoutes,
            boolean refreshKeys) {}

    public record Row(String table, String target, List<String> keys, List<String> issues, List<String> warnings) {}

    public record Preview(
            List<Row> rows,
            Map<String, String> routes,
            Map<String, List<String>> keys,
            boolean valid,
            int inspectedTables,
            List<String> warnings) {}

    public static Preview preview(PlatformStore store, DiagnosticService diagnostics, Input input)
            throws java.sql.SQLException {
        if (input == null
                || input.draft == null
                || input.draft.tables == null
                || input.draft.tables.isEmpty()
                || input.draft.tables.size() > 200
                || input.draft.tables.stream().anyMatch(java.util.Objects::isNull)
                || new HashSet<>(input.draft.tables).size() != input.draft.tables.size())
            throw new IllegalArgumentException("请选择 1 至 200 张不同的源表");
        var task = input.draft;
        var target = store.findDataSource(task.sinkId);
        if (target == null || !ConnectorTypes.hasJdbcTarget(target.type))
            throw new IllegalArgumentException("请先选择 JDBC 或 StarRocks 目标");
        String prefix = input.prefix == null ? "" : input.prefix.strip();
        if (!prefix.matches("[\\p{L}\\p{N}_$-]{0,64}")) throw new IllegalArgumentException("表名前缀格式无效");
        String database = input.targetDatabase == null ? "" : input.targetDatabase.strip();
        if (!database.isEmpty()) DiagnosticService.validateDatabaseName(database);
        var source = store.findDataSource(task.sourceId);
        if (source == null) throw new IllegalArgumentException("请选择源库");
        var available = new HashMap<String, List<String>>();
        if (input.refreshKeys) {
            for (var row : diagnostics.listTables(source)) {
                if (row.get("fullName") instanceof String name && row.get("primaryKeys") instanceof List<?> keys)
                    available.put(name, keys.stream().map(String.class::cast).toList());
            }
        }
        var oldRoutes = task.customMappings == null ? Map.<String, String>of() : task.customMappings;
        var oldKeys = task.tablePrimaryKeys == null ? Map.<String, List<String>>of() : task.tablePrimaryKeys;
        task.targetDatabase = database;
        task.tablePrefix = prefix;
        task.lowerCaseTableName = input.lowerCase;
        task.customMappings = new LinkedHashMap<>();
        var proposed = new LinkedHashMap<String, String>();
        var keys = new LinkedHashMap<String, List<String>>();
        var counts = new HashMap<String, Integer>();
        for (String table : task.tables) {
            var manual = oldRoutes.get(table);
            String route = !input.replaceCustomRoutes && manual != null && !manual.isBlank()
                    ? manual
                    : PipelineYamlBuilder.resolveTargetTable(task, target.type, table);
            proposed.put(table, route);
            counts.merge(route.toLowerCase(Locale.ROOT), 1, Integer::sum);
            var pk = input.refreshKeys ? available.get(table) : oldKeys.get(table);
            if (pk != null && !pk.isEmpty()) keys.put(table, List.copyOf(pk));
        }
        task.customMappings = proposed;
        task.tablePrimaryKeys = keys;
        var metadataWarnings = new ArrayList<TaskLaunchInspection.Finding>();
        var metadata = TaskLaunchInspection.inspectTables(task, source, target, task.tables, 0, metadataWarnings);
        var inspected = new LinkedHashMap<String, List<TaskLaunchInspection.Finding>>();
        for (var report : metadata) inspected.put(report.sourceTable(), report.findings());
        var conflicts = TargetRouteConflicts.check(store, task);
        var rows = new ArrayList<Row>();
        for (String table : task.tables) {
            String route = proposed.get(table);
            var issues = new ArrayList<String>();
            if (!route.matches("[\\p{L}_][\\p{L}\\p{N}_$-]*(\\.[\\p{L}_][\\p{L}\\p{N}_$-]*){0,2}"))
                issues.add("目标路由格式无效");
            if (counts.get(route.toLowerCase(Locale.ROOT)) > 1) issues.add("同一草稿有多张表写入此目标");
            if (conflicts.stream().anyMatch(conflict -> conflict.targetTable().equalsIgnoreCase(route)))
                issues.add("此目标已由其他任务写入");
            var pk = keys.getOrDefault(table, List.of());
            if (pk.isEmpty()) issues.add("未识别到主键");
            var warnings = new ArrayList<String>();
            for (var finding : inspected.getOrDefault(table, List.of())) {
                String message = (finding.field() == null ? "" : finding.field() + " · ") + finding.message();
                if (finding.severity() == TaskLaunchInspection.Severity.BLOCKING) issues.add(message);
                else warnings.add(message);
            }
            rows.add(new Row(table, route, pk, List.copyOf(issues), List.copyOf(warnings)));
        }
        return new Preview(
                List.copyOf(rows),
                Map.copyOf(proposed),
                Map.copyOf(keys),
                rows.stream().allMatch(row -> row.issues.isEmpty()),
                metadata.size(),
                metadataWarnings.stream()
                        .map(TaskLaunchInspection.Finding::message)
                        .toList());
    }
}
