package com.dm8.cdc.platform.service;

import static org.junit.jupiter.api.Assertions.*;

import com.dm8.cdc.platform.model.PlatformModels.DataSourceConfig;
import com.dm8.cdc.platform.model.PlatformModels.SyncTaskConfig;
import com.dm8.cdc.platform.store.PlatformStore;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class TaskGroupsTest {
    @Test
    void archiveAndGroupsArePersistentWithStableDistinctReplicationSlots(@TempDir Path directory) {
        var store = new PlatformStore(directory.toFile(), "FixturePassword@2026");
        var source = store.saveDataSource(dataSource("kingbase", 54321));
        var target = store.saveDataSource(dataSource("mysql", 3306));
        var input = new SyncTaskConfig();
        input.name = "orders";
        input.sourceId = source.id;
        input.sinkId = target.id;
        input.targetDatabase = "sink_data";
        input.tables = List.of("public.daily", "public.archive", "public.additional");
        input.tablePrimaryKeys = Map.of(
                "public.daily", List.of("id"), "public.archive", List.of("id"), "public.additional", List.of("id"));
        var parent = store.saveTask(input);
        var invalid = new TaskGroups.Group("duplicate", parent.tables);
        assertThrows(
                IllegalArgumentException.class,
                () -> store.splitTask(
                        parent.id, new TaskGroups.Split(List.of(invalid, invalid), true, parent.updatedAt)));
        assertNotNull(store.findTask(parent.id));

        var proposal = TaskGroups.propose(parent.tables, Map.of("public.archive", 10_000_000L), 1_000_000L);
        assertEquals(List.of("public.archive"), proposal.groups().get(0).tables());
        assertNull(proposal.estimates().get(0).estimatedRows());
        var family = store.splitTask(parent.id, new TaskGroups.Split(proposal.groups(), true, parent.updatedAt));
        assertNull(store.findTask(parent.id));
        assertThrows(IllegalArgumentException.class, () -> store.saveTask(parent));
        var reloaded = new PlatformStore(directory.toFile(), "FixturePassword@2026");
        assertEquals(family, reloaded.taskFamily(parent.id));
        var left = reloaded.findTask(family.members().get(0));
        var right = reloaded.findTask(family.members().get(1));
        String firstSlot = TaskGroups.replicationSlot(source, left);
        assertNotEquals(firstSlot, TaskGroups.replicationSlot(source, right));
        assertTrue(left.generatedYaml.contains(firstSlot));
        assertTrue(left.generatedYaml.contains(TaskGroups.publication(firstSlot)));
        assertNotEquals(family.archivedSlot(), firstSlot);
        left.groupParentId = null;
        assertEquals(parent.id, reloaded.saveTask(left).groupParentId);
        left.tables = right.tables;
        assertThrows(IllegalArgumentException.class, () -> reloaded.saveTask(left));
        assertThrows(IllegalArgumentException.class, () -> reloaded.deleteTask(right.id));
        var rebalance = new TaskGroups.Rebalance(List.of("public.additional"), "独立", right.updatedAt, true);
        var preview = reloaded.previewRebalance(right.id, rebalance);
        assertEquals(List.of("public.daily"), preview.remaining());
        assertEquals(List.of(left.name), preview.unaffectedGroups());
        var replaced = reloaded.rebalanceTask(right.id, rebalance);
        assertEquals(3, replaced.members().size());
        assertTrue(replaced.members().contains(left.id));
        assertNull(reloaded.findTask(right.id));
        assertTrue(reloaded.archivedGroups(parent.id).stream()
                .anyMatch(group -> group.slot().equals(TaskGroups.replicationSlot(source, right))));
        assertTrue(reloaded.exportConfig().tasks().stream()
                .noneMatch(task -> task.id.equals(parent.id) || task.groupContainer || task.groupParentId != null));
    }

    private static DataSourceConfig dataSource(String type, int port) {
        var config = new DataSourceConfig();
        config.type = type;
        config.name = type;
        config.host = "localhost";
        config.port = port;
        config.databaseName = "app";
        config.username = "fixture";
        config.password = "fixture-password";
        return config;
    }
}
