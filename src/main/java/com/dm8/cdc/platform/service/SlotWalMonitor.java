package com.dm8.cdc.platform.service;

import com.dm8.cdc.platform.model.PlatformModels.SyncTaskConfig;
import com.dm8.cdc.platform.store.PlatformStore;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

public final class SlotWalMonitor {
    private SlotWalMonitor() {}

    public record Slot(
            String name,
            String taskName,
            boolean archived,
            String state,
            String restartLsn,
            String confirmedLsn,
            String retainedBytes,
            String unconfirmedBytes) {}

    public record View(long observedAt, boolean byteMetrics, List<Slot> slots) {}

    private record Owner(String taskName, boolean archived) {}

    public static View read(PlatformStore store, SyncTaskConfig task) {
        var source = store.findDataSource(task.sourceId);
        String slot = TaskGroups.replicationSlot(source, task);
        if (slot == null) throw new IllegalArgumentException("仅金仓和 PostgreSQL 提供逻辑复制槽监控");
        Map<String, Owner> owners = new LinkedHashMap<>();
        var family = task.groupParentId == null ? null : store.taskFamily(task.groupParentId);
        if (family == null) owners.put(slot, new Owner(task.name, false));
        else {
            for (String id : family.members()) {
                var member = store.findTask(id);
                if (member != null)
                    owners.put(TaskGroups.replicationSlot(source, member), new Owner(member.name, false));
            }
            for (var archived : store.archivedGroups(family.id()))
                owners.put(archived.slot(), new Owner(archived.name(), true));
        }
        long now = System.currentTimeMillis();
        try (var connection = SyncProbe.open(source)) {
            boolean kingbase = "kingbase".equalsIgnoreCase(source.type);
            List<String> catalogs = kingbase
                    ? List.of("sys_replication_slots", "pg_replication_slots")
                    : List.of("pg_replication_slots");
            List<String> namespaces = kingbase ? List.of("sys", "pg") : List.of("pg");
            for (String catalog : catalogs) {
                for (String namespace : namespaces) {
                    String wal = namespace + "_current_wal_lsn()";
                    String diff = namespace + "_wal_lsn_diff";
                    var result = query(
                            connection,
                            catalog,
                            owners,
                            ", " + diff + "(" + wal + ",restart_lsn), " + diff + "(" + wal + ",confirmed_flush_lsn)");
                    if (result != null) return new View(now, true, result);
                }
                var result = query(connection, catalog, owners, ", NULL, NULL");
                if (result != null) return new View(now, false, result);
            }
        } catch (SQLException ignored) {
            // Preserve the list and distinguish an unavailable observation from missing slots.
        }
        return new View(
                now,
                false,
                owners.entrySet().stream()
                        .map(entry -> absent(entry.getKey(), entry.getValue(), "UNAVAILABLE"))
                        .toList());
    }

    private static List<Slot> query(
            java.sql.Connection connection, String catalog, Map<String, Owner> owners, String metrics) {
        String binds = String.join(",", Collections.nCopies(owners.size(), "?"));
        String sql = "SELECT slot_name,active,database=current_database(),restart_lsn,confirmed_flush_lsn" + metrics
                + " FROM " + catalog + " WHERE slot_name IN (" + binds + ")";
        Map<String, Slot> found = new LinkedHashMap<>();
        try (var statement = connection.prepareStatement(sql)) {
            statement.setQueryTimeout(5);
            int index = 1;
            for (String slot : owners.keySet()) statement.setString(index++, slot);
            try (var rows = statement.executeQuery()) {
                while (rows.next()) {
                    String name = rows.getString(1);
                    var owner = owners.get(name);
                    if (!rows.getBoolean(3)) {
                        found.put(name, absent(name, owner, "OTHER_DATABASE"));
                        continue;
                    }
                    String restart = rows.getString(4);
                    found.put(
                            name,
                            new Slot(
                                    name,
                                    owner.taskName,
                                    owner.archived,
                                    restart == null ? "NO_RESTART_LSN" : rows.getBoolean(2) ? "ACTIVE" : "INACTIVE",
                                    restart,
                                    rows.getString(5),
                                    rows.getString(6),
                                    rows.getString(7)));
                }
            }
        } catch (SQLException ignored) {
            return null;
        }
        var ordered = new ArrayList<Slot>();
        owners.forEach((name, owner) -> ordered.add(found.getOrDefault(name, absent(name, owner, "MISSING"))));
        return ordered;
    }

    private static Slot absent(String name, Owner owner, String state) {
        return new Slot(name, owner.taskName, owner.archived, state, null, null, null, null);
    }
}
