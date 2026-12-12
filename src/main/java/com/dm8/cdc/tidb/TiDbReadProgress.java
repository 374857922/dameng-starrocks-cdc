package com.dm8.cdc.tidb;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;

/** Reader-thread state. Persist only the result of snapshot(), after output delivery. */
final class TiDbReadProgress {
    record Table(String schema, String name) {}

    record RowKey(Table table, String canonicalPrimaryKey) {}

    record Snapshot(long nextOffset, BigInteger resolved, Map<RowKey, BigInteger> latest) {
        Snapshot {
            latest = Map.copyOf(latest);
        }
    }

    private final BigInteger snapshotTso;
    private final Set<Table> tables;
    private final Map<RowKey, BigInteger> latest;
    private long nextOffset;
    private BigInteger resolved;
    private Batch pending;

    TiDbReadProgress(BigInteger snapshotTso, Set<Table> tables, Snapshot state) {
        this.snapshotTso = snapshotTso;
        this.tables = Set.copyOf(tables);
        this.nextOffset = state.nextOffset();
        this.resolved = state.resolved();
        this.latest = new HashMap<>(state.latest());
    }

    Snapshot snapshot() {
        return new Snapshot(nextOffset, resolved, latest);
    }

    record Batch(
            long nextOffset, BigInteger resolved, Map<RowKey, BigInteger> updates, List<TiCdcOpenProtocol.Row> rows) {}

    /**
     * Validate and stage a whole Kafka record. The key resolver must return all identities
     * touched by each row, including both old and new keys for a primary key change.
     */
    Batch stage(long offset, List<TiCdcOpenProtocol.Event> events, Function<TiCdcOpenProtocol.Row, List<RowKey>> keys) {
        if (pending != null || offset < nextOffset) {
            throw new IllegalStateException("Unexpected TiDB record offset " + offset);
        }
        var updates = new HashMap<RowKey, BigInteger>();
        var rows = new ArrayList<TiCdcOpenProtocol.Row>();
        BigInteger watermark = resolved;
        for (var event : events) {
            if (event instanceof TiCdcOpenProtocol.Resolved marker) {
                watermark = watermark.max(marker.tso());
                continue;
            }
            if (event.tso().compareTo(snapshotTso) <= 0) continue;
            if (event instanceof TiCdcOpenProtocol.Ddl ddl) {
                boolean affectsSelection = tables.stream()
                        .anyMatch(
                                table -> (ddl.schema().isEmpty() || ddl.schema().equals(table.schema()))
                                        && (ddl.table().isEmpty() || ddl.table().equals(table.name())));
                if (affectsSelection) {
                    throw new IllegalStateException("Unsupported TiDB DDL at offset " + offset);
                }
                continue;
            }
            var row = (TiCdcOpenProtocol.Row) event;
            if (!tables.contains(new Table(row.schema(), row.table()))
                    || row.tso().compareTo(watermark) < 0) {
                continue;
            }
            List<RowKey> identities = keys.apply(row).stream().distinct().toList();
            if (identities.isEmpty()) throw new IllegalStateException("TiDB row has no identity at offset " + offset);
            // One transaction shares one commit TSO and may touch a key several times (DELETE a +
            // INSERT a, split PK swaps). Only strictly older events are superseded; a same-TSO replay
            // re-emits the whole transaction, which is idempotent for upsert targets.
            long alreadyDelivered = identities.stream()
                    .filter(key -> {
                        BigInteger previous = updates.getOrDefault(key, latest.get(key));
                        return previous != null && row.tso().compareTo(previous) < 0;
                    })
                    .count();
            if (alreadyDelivered == identities.size()) continue;
            if (alreadyDelivered != 0) {
                throw new IllegalStateException("Partially superseded TiDB primary key change at offset " + offset);
            }
            identities.forEach(key -> updates.put(key, row.tso()));
            rows.add(row);
        }
        pending = new Batch(Math.incrementExact(offset), watermark, Map.copyOf(updates), List.copyOf(rows));
        return pending;
    }

    void markDelivered(Batch batch) {
        if (batch == null || batch != pending) throw new IllegalArgumentException("Unknown TiDB batch");
        latest.putAll(batch.updates());
        if (batch.resolved().compareTo(resolved) > 0) {
            resolved = batch.resolved();
            latest.values().removeIf(tso -> tso.compareTo(resolved) < 0);
        }
        nextOffset = batch.nextOffset();
        pending = null;
    }
}
