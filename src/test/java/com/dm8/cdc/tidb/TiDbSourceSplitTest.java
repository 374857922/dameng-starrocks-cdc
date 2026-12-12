package com.dm8.cdc.tidb;

import static org.junit.jupiter.api.Assertions.*;

import java.io.IOException;
import java.math.BigInteger;
import java.util.Arrays;
import java.util.Map;
import org.junit.jupiter.api.Test;

class TiDbSourceSplitTest {
    @Test
    void roundTripsOffsetUnsignedTsoAndLongUnicodeKey() throws IOException {
        var serializer = new TiDbSourceSplit.Serializer();
        var table = new TiDbReadProgress.Table("app", "orders");
        var key = new TiDbReadProgress.RowKey(table, "订单".repeat(12000));
        var tso = new BigInteger("18446744073709551615");
        var split = new TiDbSourceSplit(
                "cluster/topic/handoff",
                new TiDbReadProgress.Snapshot(123, tso.subtract(BigInteger.ONE), Map.of(key, tso)));
        byte[] bytes = serializer.serialize(split);

        assertEquals(split, serializer.deserialize(serializer.getVersion(), bytes));
        assertThrows(IOException.class, () -> serializer.deserialize(2, bytes));
        assertThrows(IOException.class, () -> serializer.deserialize(1, Arrays.copyOf(bytes, bytes.length - 1)));
    }
}
