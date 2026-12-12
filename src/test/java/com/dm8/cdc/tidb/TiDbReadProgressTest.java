package com.dm8.cdc.tidb;

import static org.junit.jupiter.api.Assertions.*;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.flink.cdc.common.event.DataChangeEvent;
import org.apache.flink.cdc.common.event.OperationType;
import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.common.schema.Schema;
import org.apache.flink.cdc.common.types.DataTypes;
import org.junit.jupiter.api.Test;

class TiDbReadProgressTest {
    private static final TiDbReadProgress.Table TABLE = new TiDbReadProgress.Table("app", "orders");
    private static final TiDbReadProgress.RowKey KEY = new TiDbReadProgress.RowKey(TABLE, "1");
    private static final TiDbRowProjection PROJECTION = new TiDbRowProjection(Map.of(
            TableId.tableId("app", "orders"),
            Schema.newBuilder()
                    .physicalColumn("id", DataTypes.INT().notNull())
                    .physicalColumn("val", DataTypes.STRING())
                    .primaryKey("id")
                    .build()));

    @Test
    void sameTsoReplayIsReemittedAndOlderThanWatermarkIsSkipped() {
        var initial = new TiDbReadProgress.Snapshot(0, BigInteger.ZERO, Map.of());
        var progress = new TiDbReadProgress(BigInteger.TEN, Set.of(TABLE), initial);
        var row = row(11);
        var staged = progress.stage(0, List.of(row), ignored -> List.of(KEY));
        assertEquals(initial, progress.snapshot());
        progress.markDelivered(staged);

        var restored = new TiDbReadProgress(BigInteger.TEN, Set.of(TABLE), progress.snapshot());
        assertEquals(1, restored.snapshot().nextOffset());
        var repeated = restored.stage(
                1, List.of(row, new TiCdcOpenProtocol.Resolved(BigInteger.valueOf(12))), ignored -> List.of(KEY));
        assertEquals(List.of(row), repeated.rows());
        restored.markDelivered(repeated);
        assertTrue(restored.snapshot().latest().isEmpty());
        assertTrue(
                restored.stage(2, List.of(row), ignored -> List.of(KEY)).rows().isEmpty());
    }

    @Test
    void eventOlderThanDeliveredVersionOfSameKeyIsSkipped() {
        var state = new TiDbReadProgress.Snapshot(3, BigInteger.ZERO, Map.of(KEY, BigInteger.valueOf(15)));
        var progress = new TiDbReadProgress(BigInteger.TEN, Set.of(TABLE), state);
        assertTrue(progress.stage(3, List.of(row(13)), ignored -> List.of(KEY))
                .rows()
                .isEmpty());
    }

    @Test
    void deleteAndInsertOfSameKeyInOneTransactionAreBothEmitted() throws IOException {
        var events = TiCdcOpenProtocol.decode(
                keys(20, 20),
                values(
                        "{\"d\":{\"id\":{\"t\":3,\"h\":true,\"f\":11,\"v\":1}}}",
                        "{\"u\":{\"id\":{\"t\":3,\"h\":true,\"f\":11,\"v\":1},\"val\":{\"t\":15,\"f\":64,\"v\":\"new\"}}}"));
        var progress = new TiDbReadProgress(
                BigInteger.TEN, Set.of(TABLE), new TiDbReadProgress.Snapshot(0, BigInteger.ZERO, Map.of()));

        var batch = progress.stage(0, events, PROJECTION::keys);

        assertEquals(2, batch.rows().size());
        var converted = batch.rows().stream()
                .flatMap(row -> PROJECTION.convert(row).stream())
                .map(DataChangeEvent.class::cast)
                .toList();
        assertEquals(
                List.of(OperationType.DELETE, OperationType.INSERT),
                converted.stream().map(DataChangeEvent::op).toList());
        assertEquals("new", converted.get(1).after().getString(1).toString());
    }

    @Test
    void splitPrimaryKeySwapInOneTransactionKeepsEveryEvent() throws IOException {
        // UPDATE orders SET id = 3 - id WHERE id IN (1, 2): TiCDC splits key changes into DELETEs before INSERTs.
        var events = TiCdcOpenProtocol.decode(
                keys(30, 30, 30, 30),
                values(
                        "{\"d\":{\"id\":{\"t\":3,\"h\":true,\"f\":11,\"v\":1}}}",
                        "{\"d\":{\"id\":{\"t\":3,\"h\":true,\"f\":11,\"v\":2}}}",
                        "{\"u\":{\"id\":{\"t\":3,\"h\":true,\"f\":11,\"v\":2},\"val\":{\"t\":15,\"f\":64,\"v\":\"was1\"}}}",
                        "{\"u\":{\"id\":{\"t\":3,\"h\":true,\"f\":11,\"v\":1},\"val\":{\"t\":15,\"f\":64,\"v\":\"was2\"}}}"));
        var progress = new TiDbReadProgress(
                BigInteger.TEN, Set.of(TABLE), new TiDbReadProgress.Snapshot(0, BigInteger.ZERO, Map.of()));

        var batch = progress.stage(0, events, PROJECTION::keys);
        assertEquals(4, batch.rows().size());
        progress.markDelivered(batch);

        // A replay of the same transaction (same TSO) is re-emitted whole, not partially superseded.
        assertEquals(4, progress.stage(1, events, PROJECTION::keys).rows().size());
    }

    @Test
    void selectedDdlCannotAdvanceOffset() {
        var initial = new TiDbReadProgress.Snapshot(4, BigInteger.ZERO, Map.of());
        var progress = new TiDbReadProgress(BigInteger.TEN, Set.of(TABLE), initial);
        var ddl = new TiCdcOpenProtocol.Ddl(BigInteger.valueOf(12), "app", "orders", "ALTER TABLE ...");
        assertThrows(IllegalStateException.class, () -> progress.stage(4, List.of(ddl), ignored -> List.of(KEY)));
        assertEquals(initial, progress.snapshot());
    }

    private static TiCdcOpenProtocol.Row row(long tso) {
        return new TiCdcOpenProtocol.Row(
                BigInteger.valueOf(tso), "app", "orders", TiCdcOpenProtocol.Operation.INSERT, Map.of(), Map.of());
    }

    private static byte[] keys(long... tsos) throws IOException {
        var frames = new String[tsos.length];
        for (int i = 0; i < tsos.length; i++) {
            frames[i] = "{\"ts\":" + tsos[i] + ",\"scm\":\"app\",\"tbl\":\"orders\",\"t\":1}";
        }
        return framed(true, frames);
    }

    private static byte[] values(String... frames) throws IOException {
        return framed(false, frames);
    }

    private static byte[] framed(boolean key, String... frames) throws IOException {
        var bytes = new ByteArrayOutputStream();
        try (var writer = new DataOutputStream(bytes)) {
            if (key) writer.writeLong(1);
            for (String frame : frames) {
                byte[] body = frame.getBytes(StandardCharsets.UTF_8);
                writer.writeLong(body.length);
                writer.write(body);
            }
        }
        return bytes.toByteArray();
    }
}
