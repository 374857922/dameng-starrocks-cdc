package com.dm8.cdc.platform.service;

import com.dm8.cdc.flinksource.TiDbSelection;
import com.dm8.cdc.platform.model.PlatformModels.DataSourceConfig;
import com.dm8.cdc.platform.model.PlatformModels.SyncTaskConfig;
import com.dm8.cdc.platform.store.PlatformStore;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/** Reads the complete selected schema for every preview, including Excel re-imports. Never mutates a stored task. */
public final class TiDbMappingService {
    private TiDbMappingService() {}

    public static Object prepare(PlatformStore store, TiDbMapping.Input input, String action) throws SQLException {
        if (input == null || input.draft() == null || !Set.of("preview", "export", "import").contains(action))
            throw new IllegalArgumentException("缺少 TiDB 映射草稿或操作无效");
        var draft = input.draft();
        var src = store.findDataSource(draft.sourceId);
        var sink = store.findDataSource(draft.sinkId);
        if (src == null || !ConnectorTypes.isTiDbCdc(src) || sink == null || !"tidb".equalsIgnoreCase(sink.type))
            throw new IllegalArgumentException("请选择官方 TiDB CDC（TiKV 直连）源和 TiDB 目标库");
        var schema = load(src, draft.tables);
        if (action.equals("export")) return Map.of("workbook", TiDbMapping.export(input, schema));
        var plan = TiDbMapping.plan(input, schema, action.equals("import"));
        if (!plan.valid()) return plan;
        draft.customMappings = new LinkedHashMap<>();
        draft.tablePrimaryKeys = new LinkedHashMap<>();
        draft.tableColumns = new LinkedHashMap<>();
        draft.tiDbTablePattern = input.tablePattern();
        draft.tiDbColumnPattern = input.columnPattern();
        for (var row : plan.rows()) {
            draft.customMappings.put(row.table(), row.target());
            draft.tablePrimaryKeys.put(row.table(), row.keys());
            draft.tableColumns.put(row.table(), row.columns());
        }
        TargetRouteConflicts.requireSafe(store, draft);
        PipelineYamlBuilder.buildYaml(src, sink, draft);
        return plan;
    }

    static void validateTargets(DataSourceConfig src, DataSourceConfig sink, SyncTaskConfig task) {
        var tableRule = TiDbMapping.namingRule(task.tiDbTablePattern);
        var columnRule = TiDbMapping.namingRule(task.tiDbColumnPattern);
        boolean strictColumns = task.tiDbColumnPattern != null && !task.tiDbColumnPattern.isBlank();
        boolean local = TaskRunnerService.sameEndpoint(src, sink);
        var inputs = new HashSet<String>();
        if (local) task.tables.forEach(name -> inputs.add(name.toLowerCase(Locale.ROOT)));
        var targets = new HashSet<String>();
        for (var table : task.tables) {
            String route = PipelineYamlBuilder.resolveTargetTable(task, sink.type, table);
            String target = route.toLowerCase(Locale.ROOT);
            if (inputs.contains(target)) throw new IllegalArgumentException("目标表不能写回正在采集的源表: " + route);
            if (!targets.add(target)) throw new IllegalArgumentException("TiDB 目标表重名: " + route);
            String leaf = route.substring(route.lastIndexOf('.') + 1);
            if (!tableRule.test(leaf)) throw new IllegalArgumentException("目标表名不符合命名规范: " + route);
            var columns = task.tableColumns == null ? null : task.tableColumns.get(table);
            if (strictColumns && (columns == null || columns.isEmpty()))
                throw new IllegalArgumentException("已启用字段命名规范，请为每张表生成显式映射: " + table);
            if (columns != null && !columns.isEmpty()) {
                if (task.customProjection != null && !task.customProjection.isBlank())
                    throw new IllegalArgumentException("TiDB 显式字段映射不能同时使用自定义投影: " + table);
                for (String name : columns.values()) {
                    if (name == null || !columnRule.test(name))
                        throw new IllegalArgumentException("目标字段名不符合命名规范: " + route + "." + name);
                }
            }
        }
        for (String tag : new String[] {task.cityTagColumn, task.cityNameColumn}) {
            if (tag != null && !tag.isBlank() && !columnRule.test(tag.trim()))
                throw new IllegalArgumentException("附加字段名不符合命名规范: " + tag);
        }
    }

    private static List<TiDbMapping.Source> load(DataSourceConfig src, List<String> tables) throws SQLException {
        String db = TiDbSelection.database(tables);
        if (src.databaseName != null && !src.databaseName.isBlank() && !db.equalsIgnoreCase(src.databaseName.trim()))
            throw new IllegalArgumentException("选表超出源数据源配置的数据库");
        var columns = new HashMap<String, List<String>>();
        var primary = new HashMap<String, TreeMap<Integer, String>>();
        String sql = """
                SELECT c.TABLE_NAME, c.COLUMN_NAME, k.ORDINAL_POSITION, t.TIDB_PK_TYPE, c.DATA_TYPE
                FROM information_schema.COLUMNS c
                JOIN information_schema.TABLES t ON t.TABLE_SCHEMA=c.TABLE_SCHEMA AND t.TABLE_NAME=c.TABLE_NAME
                LEFT JOIN information_schema.KEY_COLUMN_USAGE k ON k.TABLE_SCHEMA=c.TABLE_SCHEMA
                    AND k.TABLE_NAME=c.TABLE_NAME AND k.COLUMN_NAME=c.COLUMN_NAME AND k.CONSTRAINT_NAME='PRIMARY'
                WHERE t.TABLE_TYPE='BASE TABLE' AND c.TABLE_SCHEMA=? AND c.TABLE_NAME IN (%s)
                ORDER BY c.TABLE_NAME, c.ORDINAL_POSITION
                """.formatted(String.join(",", Collections.nCopies(tables.size(), "?")));
        try (var conn = DriverManager.getConnection(DiagnosticService.buildJdbcUrl(src), src.username, src.password);
                var statement = conn.prepareStatement(sql)) {
            statement.setQueryTimeout(30);
            statement.setString(1, db);
            for (int i = 0; i < tables.size(); i++) statement.setString(i + 2, tables.get(i).substring(db.length() + 1));
            try (var result = statement.executeQuery()) {
                while (result.next()) {
                    String table = db + "." + result.getString(1);
                    String column = result.getString(2);
                    columns.computeIfAbsent(table, ignored -> new ArrayList<>()).add(column);
                    int sequence = result.getInt(3);
                    if (sequence > 0) {
                        if ("CLUSTERED".equalsIgnoreCase(result.getString(4))
                                && (sequence > 1 || !Set.of("tinyint", "smallint", "mediumint", "int", "bigint")
                                        .contains(result.getString(5).toLowerCase(Locale.ROOT))))
                            throw new IllegalArgumentException("TiKV 直连暂不支持非整数或联合聚簇主键: " + table);
                        primary.computeIfAbsent(table, ignored -> new TreeMap<>()).put(sequence, column);
                    }
                }
            }
        }
        var sources = new ArrayList<TiDbMapping.Source>(tables.size());
        for (String table : tables) {
            if (!columns.containsKey(table)) throw new IllegalArgumentException("表不存在、大小写不符或没有读取权限: " + table);
            var keys = primary.get(table);
            sources.add(new TiDbMapping.Source(table, columns.get(table), keys == null ? List.of() : List.copyOf(keys.values())));
        }
        return sources;
    }
}
