package com.dm8.cdc.platform.service;

import com.dm8.cdc.platform.model.PlatformModels.DataSourceConfig;
import com.dm8.cdc.platform.model.PlatformModels.SyncTaskConfig;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

public final class TaskGroups {
    public static final int MAX_GROUPS = 8;
    public static final int FIRST_SERVER_ID = 1_000_000;
    public static final int SERVER_IDS_PER_GROUP = 64;
    private static final Set<String> SOURCES =
            Set.of("mysql", "mariadb", "postgres", "postgresql", "kingbase", "dameng");

    private TaskGroups() {}

    public record Group(String name, List<String> tables) {}

    public record Split(List<Group> groups, boolean confirmFreshSnapshots, long revision) {}

    public record Rebalance(List<String> tables, String name, long revision, boolean confirm) {}

    public record RebalancePreview(
            String previousGroup,
            List<String> moved,
            List<String> remaining,
            String previousSlot,
            List<String> unaffectedGroups,
            long revision) {}

    public static List<Group> rebalanceGroups(SyncTaskConfig task, Rebalance input) {
        if (task == null
                || task.groupParentId == null
                || task.groupContainer
                || input == null
                || input.revision() != task.updatedAt
                || input.tables() == null
                || input.tables().isEmpty()) throw new IllegalArgumentException("请选择有效表组和待拆分表，配置变化时需刷新");
        var moving = new HashSet<>(input.tables());
        if (moving.size() != input.tables().size()
                || !task.tables.containsAll(moving)
                || moving.size() == task.tables.size()) throw new IllegalArgumentException("请选择原组中部分不同的表，且至少保留一张表");
        if (input.name() == null
                || input.name().isBlank()
                || input.name().strip().length() > 60
                || input.name().strip().equals("保留表"))
            throw new IllegalArgumentException("新组名称须为 1 至 60 个字符，且不能与保留表组同名");
        return List.of(
                new Group(
                        "保留表",
                        task.tables.stream()
                                .filter(table -> !moving.contains(table))
                                .toList()),
                new Group(
                        input.name().strip(),
                        task.tables.stream().filter(moving::contains).toList()));
    }

    public record Estimate(String table, Long estimatedRows) {}

    public record Proposal(List<Group> groups, List<Estimate> estimates, boolean capped) {}

    public static void validate(SyncTaskConfig task, DataSourceConfig source, DataSourceConfig target) {
        if (task.groupParentId != null || task.groupContainer || task.tables == null || task.tables.size() < 2)
            throw new IllegalArgumentException("请选择至少包含两张表的未分组任务");
        validateExecution(task, source, target);
    }

    public static void validateExecution(SyncTaskConfig task, DataSourceConfig source, DataSourceConfig target) {
        if (source == null
                || target == null
                || source.type == null
                || !SOURCES.contains(source.type.strip().toLowerCase(Locale.ROOT))
                || ConnectorTypes.isDeprecatedDamengSource(source)
                || !ConnectorTypes.hasJdbcTarget(target.type)
                || task.postgresFencing
                || task.allowSharedTarget
                || TaskRunnerService.remoteCluster(task) != null
                || task.workerNode != null && !task.workerNode.isBlank())
            throw new IllegalArgumentException("分组支持指定 JDBC 源、JDBC 或 StarRocks 目标及内置执行；共享写入、围栏和外部执行暂不支持");
        if (task.parallelism > SERVER_IDS_PER_GROUP) throw new IllegalArgumentException("分组任务并行度不能超过 64");
        validateRoutes(task, target);
    }

    public static void validateRoutes(SyncTaskConfig task, DataSourceConfig target) {
        if (target == null || !ConnectorTypes.hasJdbcTarget(target.type))
            throw new IllegalArgumentException("分组任务需要 JDBC 或 StarRocks 目标");
        var routes = new HashSet<String>();
        for (String table : task.tables) {
            var keys = task.tablePrimaryKeys == null ? null : task.tablePrimaryKeys.get(table);
            if (table == null
                    || !table.matches("[\\p{L}_][\\p{L}\\p{N}_$-]*(\\.[\\p{L}_][\\p{L}\\p{N}_$-]*){1,2}")
                    || keys == null
                    || keys.isEmpty()) throw new IllegalArgumentException("分组要求明确的表名和主键，请在选表器中重新选择");
            String route = PipelineYamlBuilder.resolveTargetTable(task, target.type, table);
            if (!route.matches("[\\p{L}_][\\p{L}\\p{N}_$-]*(\\.[\\p{L}_][\\p{L}\\p{N}_$-]*){0,2}")
                    || !routes.add(route.toLowerCase(Locale.ROOT)))
                throw new IllegalArgumentException("各表必须映射到不同的具体目标表");
        }
    }

    public static void validateSplit(SyncTaskConfig task, Split split) {
        if (split == null || !split.confirmFreshSnapshots() || split.revision() != task.updatedAt)
            throw new IllegalArgumentException("请刷新任务并确认分组后每组独立执行首次全量");
        var groups = split.groups();
        if (groups == null || groups.size() < 2 || groups.size() > MAX_GROUPS)
            throw new IllegalArgumentException("请配置 2 至 8 组");
        var names = new HashSet<String>();
        var tables = new HashSet<String>();
        for (var group : groups) {
            if (group == null
                    || group.name() == null
                    || group.name().isBlank()
                    || group.name().strip().length() > 60
                    || !names.add(group.name().strip().toLowerCase(Locale.ROOT))
                    || group.tables() == null
                    || group.tables().isEmpty()) throw new IllegalArgumentException("分组名称须唯一，每组至少一张表");
            for (String table : group.tables())
                if (table == null || !tables.add(table) || !task.tables.contains(table))
                    throw new IllegalArgumentException("每张任务表只能归入一个组");
        }
        if (!tables.equals(Set.copyOf(task.tables))) throw new IllegalArgumentException("请给所有表分配组");
    }

    public static Proposal propose(
            SyncTaskConfig task, DataSourceConfig source, DiagnosticService diagnostics, long threshold)
            throws SQLException {
        if (threshold < 1 || threshold > 10_000_000_000L) throw new IllegalArgumentException("大表阈值须为 1 至 100 亿行");
        var rows = new LinkedHashMap<String, Long>();
        for (var table : diagnostics.listTables(source)) {
            if (table.get("fullName") instanceof String name
                    && table.get("rowCount") instanceof Number estimate
                    && estimate.longValue() >= 0) rows.put(name, estimate.longValue());
        }
        return propose(task.tables, rows, threshold);
    }

    static Proposal propose(List<String> tables, Map<String, Long> estimates, long threshold) {
        var known = tables.stream()
                .filter(table -> estimates.getOrDefault(table, -1L) >= threshold)
                .sorted(java.util.Comparator.<String>comparingLong(estimates::get)
                        .reversed())
                .toList();
        int standalone = Math.min(known.size(), MAX_GROUPS - 1);
        if (known.size() == tables.size() && tables.size() <= MAX_GROUPS) standalone = known.size();
        var groups = new ArrayList<Group>();
        for (int i = 0; i < standalone; i++) groups.add(new Group("大表 " + (i + 1), List.of(known.get(i))));
        var assigned = new HashSet<>(known.subList(0, standalone));
        var remaining =
                tables.stream().filter(table -> !assigned.contains(table)).toList();
        if (!remaining.isEmpty()) groups.add(new Group("其余表", remaining));
        return new Proposal(
                groups,
                tables.stream()
                        .map(table -> new Estimate(table, estimates.get(table)))
                        .toList(),
                standalone < known.size());
    }

    static String publication(String slot) {
        return "dsp_pub_" + slot;
    }

    public static String replicationSlot(DataSourceConfig source, SyncTaskConfig task) {
        if (source == null || source.type == null) return null;
        return switch (source.type.strip().toLowerCase(Locale.ROOT)) {
            case "kingbase" -> PipelineYamlBuilder.replicationSlotName("kingbase", task.id);
            case "postgres", "postgresql" -> PipelineYamlBuilder.replicationSlotName("postgres", task.id);
            default -> null;
        };
    }
}
