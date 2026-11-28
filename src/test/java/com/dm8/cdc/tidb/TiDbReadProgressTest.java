package com.dm8.cdc.tidb;

import org.junit.jupiter.api.Test;

import java.math.BigInteger;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;

class TiDbReadProgressTest {
    private static final TiDbReadProgress.Table TABLE = new TiDbReadProgress.Table("app", "orders");
    private static final TiDbReadProgress.RowKey KEY = new TiDbReadProgress.RowKey(TABLE, "1");

    @Test
    void undeliveredBatchIsAbsentFromCheckpointAndCanReplay() {
        var initial = new TiDbReadProgress.Snapshot(0, BigInteger.ZERO, Map.of());
        var progress = new TiDbReadProgress(BigInteger.TEN, Set.of(TABLE), initial);
        var row = row(11);
        var staged = progress.stage(0, List.of(row), ignored -> List.of(KEY));
        assertEquals(initial, progress.snapshot());
        progress.markDelivered(staged);

        var restored = new TiDbReadProgress(BigInteger.TEN, Set.of(TABLE), progress.snapshot());
        assertEquals(1, restored.snapshot().nextOffset());
        var repeated = restored.stage(1, List.of(row, new TiCdcOpenProtocol.Resolved(BigInteger.valueOf(12))),
                ignored -> List.of(KEY));
        assertTrue(repeated.rows().isEmpty());
        restored.markDelivered(repeated);
        assertTrue(restored.snapshot().latest().isEmpty());
        assertTrue(restored.stage(2, List.of(row), ignored -> List.of(KEY)).rows().isEmpty());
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
        return new TiCdcOpenProtocol.Row(BigInteger.valueOf(tso), "app", "orders",
                TiCdcOpenProtocol.Operation.INSERT, Map.of(), Map.of());
    }
}
