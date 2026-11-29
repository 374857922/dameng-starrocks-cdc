package com.dm8.cdc.worker;

import org.junit.jupiter.api.Test;
import java.io.IOException;
import java.util.List;
import static org.junit.jupiter.api.Assertions.*;

class CheckpointWindowTest {
    @Test void cumulativeAckReleasesOnlyConfirmedPrefix() throws Exception {
        var w = new CheckpointWindow<String>(3, 10, 100);
        w.add(2, List.of("a"), 30);
        w.add(3, List.of("b"), 30);
        w.add(4, List.of("c"), 30);
        assertTrue(w.full());
        assertThrows(IOException.class, () -> w.acknowledge("checkpoint 5"));
        assertThrows(IOException.class, () -> w.acknowledge("checkpoint 1"));
        assertEquals(List.of(2L,3L), w.acknowledge("checkpoint 3").stream().map(CheckpointWindow.Batch::id).toList());
        assertFalse(w.full());
        assertThrows(IOException.class, () -> w.acknowledge("checkpoint 3"));
        assertEquals(List.of("c"), w.acknowledge("checkpoint 4").get(0).records());
        assertTrue(w.isEmpty());
    }
    @Test void enforcesRecordAndByteLimitsButAllowsOneLargeBatch() throws Exception {
        var w = new CheckpointWindow<Integer>(16, 3, 100);
        w.add(1, List.of(1,2), 70);
        assertFalse(w.fits(2, 10)); assertFalse(w.fits(1, 31));
        assertThrows(IOException.class, () -> w.add(2,List.of(3,4),10));
        w.acknowledge("checkpoint 1");
        w.add(2,List.of(3),150);
        assertTrue(w.full()); assertFalse(w.fits(1,1));
        w.acknowledge("checkpoint 2");
        assertTrue(w.isEmpty());
        assertThrows(IOException.class, () -> w.add(2,List.of(3),1));
    }
}
