package com.dm8.cdc.worker;

import static org.junit.jupiter.api.Assertions.*;

import java.io.IOException;
import java.util.List;
import org.junit.jupiter.api.Test;

class CheckpointWindowTest {
    @Test
    void validatesCapacityAndReportsPendingUsage() throws Exception {
        assertEquals(16, CheckpointWindow.setting(null, 16, 1, 128, "window"));
        assertEquals(64, CheckpointWindow.setting(" 64 ", 16, 1, 128, "window"));
        for (String bad : List.of("0", "129", "abc", "999999999999"))
            assertThrows(IllegalArgumentException.class, () -> CheckpointWindow.setting(bad, 16, 1, 128, "window"));
        var w = new CheckpointWindow<String>(64, 65536, 192L * 1024 * 1024);
        for (int n = 1; n <= 32; n++) w.add(n, List.of("a", "b"), 1000);
        assertEquals(32, w.batches());
        assertEquals(64, w.records());
        assertEquals(32000, w.bytes());
        w.acknowledge("checkpoint 20");
        assertEquals(12, w.batches());
        assertEquals(24, w.records());
        assertEquals(12000, w.bytes());
        w.acknowledge("checkpoint 32");
        assertEquals(0, w.records());
        assertEquals(0, w.bytes());
    }

    @Test
    void cumulativeAckReleasesOnlyConfirmedPrefix() throws Exception {
        var w = new CheckpointWindow<String>(3, 10, 100);
        w.add(2, List.of("a"), 30);
        w.add(3, List.of("b"), 30);
        w.add(4, List.of("c"), 30);
        assertTrue(w.full());
        assertThrows(IOException.class, () -> w.acknowledge("checkpoint 5"));
        assertThrows(IOException.class, () -> w.acknowledge("checkpoint 1"));
        assertEquals(
                List.of(2L, 3L),
                w.acknowledge("checkpoint 3").stream()
                        .map(CheckpointWindow.Batch::id)
                        .toList());
        assertFalse(w.full());
        assertThrows(IOException.class, () -> w.acknowledge("checkpoint 3"));
        assertEquals(List.of("c"), w.acknowledge("checkpoint 4").get(0).records());
        assertTrue(w.isEmpty());
    }

    @Test
    void enforcesRecordAndByteLimitsButAllowsOneLargeBatch() throws Exception {
        var w = new CheckpointWindow<Integer>(16, 3, 100);
        w.add(1, List.of(1, 2), 70);
        assertFalse(w.fits(2, 10));
        assertFalse(w.fits(1, 31));
        assertThrows(IOException.class, () -> w.add(2, List.of(3, 4), 10));
        w.acknowledge("checkpoint 1");
        w.add(2, List.of(3), 150);
        assertTrue(w.full());
        assertFalse(w.fits(1, 1));
        w.acknowledge("checkpoint 2");
        assertTrue(w.isEmpty());
        assertThrows(IOException.class, () -> w.add(2, List.of(3), 1));
    }
}
