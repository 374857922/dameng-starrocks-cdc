package com.dm8.cdc.platform.service;

import com.dm8.cdc.platform.model.PlatformModels;
import com.dm8.cdc.platform.store.PlatformStore;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

public final class TargetRouteConflicts {
    public record Conflict(String targetTable, String otherTaskId, String otherTask, String kind) {}

    private TargetRouteConflicts() {}

    public static List<Conflict> check(PlatformStore store, PlatformModels.SyncTaskConfig task) {
        var target = store.findDataSource(task.sinkId);
        if (target == null || !ConnectorTypes.hasJdbcTarget(target.type) || task.tables == null) return List.of();
        var conflicts = new ArrayList<Conflict>();
        var proposed = routes(task, target);
        proposed.forEach((table, inputs) -> {
            if (inputs.size() > 1
                    && inputs.stream()
                            .anyMatch(input -> task.customMappings == null
                                    || !task.customMappings.containsKey(input)
                                    || task.customMappings.get(input) == null
                                    || task.customMappings.get(input).isBlank()))
                conflicts.add(new Conflict(table, task.id, task.name, "IMPLICIT_MERGE"));
        });
        for (var other : store.listTasks()) {
            if (other.id.equals(task.id)) continue;
            var otherTarget = store.findDataSource(other.sinkId);
            if (!TaskRunnerService.sameEndpoint(target, otherTarget)
                    || !ConnectorTypes.hasJdbcTarget(otherTarget.type)
                    || other.tables == null) continue;
            for (String table : routes(other, otherTarget).keySet()) {
                if (proposed.containsKey(table))
                    conflicts.add(new Conflict(table, other.id, other.name, "SHARED_TARGET"));
                if (conflicts.size() >= 100) return List.copyOf(conflicts);
            }
        }
        return List.copyOf(conflicts);
    }

    private static Map<String, List<String>> routes(
            PlatformModels.SyncTaskConfig task, PlatformModels.DataSourceConfig target) {
        var result = new LinkedHashMap<String, List<String>>();
        for (String input : task.tables) {
            if (input == null || input.isBlank()) continue;
            String route = PipelineYamlBuilder.resolveTargetTable(task, target.type, input);
            if (route.contains("<>")) continue; // Concrete sink names are unavailable for pattern routes.
            result.computeIfAbsent(route.toLowerCase(Locale.ROOT), ignored -> new ArrayList<>())
                    .add(input);
        }
        return result;
    }

    static void requireGroupIsolation(PlatformStore store, PlatformModels.SyncTaskConfig task) {
        var target = store.findDataSource(task.sinkId);
        if (target == null || !ConnectorTypes.hasJdbcTarget(target.type) || task.tables == null) return;
        var proposed = routes(task, target);
        for (var other : store.listTasks()) {
            if (other.id.equals(task.id)
                    || task.groupParentId == null && other.groupParentId == null
                    || other.tables == null) continue;
            var otherTarget = store.findDataSource(other.sinkId);
            if (!TaskRunnerService.sameEndpoint(target, otherTarget)) continue;
            for (String table : routes(other, otherTarget).keySet()) {
                if (proposed.containsKey(table)) throw new IllegalArgumentException("独立表组的目标表 " + table + " 不能与其他任务共享");
            }
        }
    }

    public static void requireSafe(PlatformStore store, PlatformModels.SyncTaskConfig task) {
        requireGroupIsolation(store, task);
        for (var conflict : check(store, task)) {
            if ("IMPLICIT_MERGE".equals(conflict.kind)) {
                throw new IllegalArgumentException("多张源表映射到 " + conflict.targetTable + "，请为参与汇聚的每张源表显式填写目标映射");
            }
            if (!task.allowSharedTarget) {
                throw new IllegalArgumentException("目标表 " + conflict.targetTable + " 已由任务「"
                        + (conflict.otherTask == null ? conflict.otherTaskId : conflict.otherTask)
                        + "」写入。如为有意共享，请核对主键后勾选允许共享目标表");
            }
        }
    }
}
