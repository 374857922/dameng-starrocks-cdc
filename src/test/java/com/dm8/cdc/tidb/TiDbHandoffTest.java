package com.dm8.cdc.tidb;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;

class TiDbHandoffTest {
    @Test
    void tsoValidationPreservesFullUnsignedPrecision() {
        assertEquals("18446744073709551615", TiDbHandoff.validTso("18446744073709551615"));
        assertThrows(IllegalArgumentException.class, () -> TiDbHandoff.validTso("18446744073709551616"));
        assertThrows(IllegalArgumentException.class, () -> TiDbHandoff.validTso("0"));
    }

    @Test
    void rejectsExpiredOffsetOrRecreatedTopic() {
        var state = new TiDbHandoff.State("123", "kafka", "cluster", "cdc", "old", 0, 1, 0, java.util.List.of());
        assertDoesNotThrow(
                () -> TiDbHandoff.verifyRetained(state, new TiDbHandoff.TopicState("cluster", "cdc", "old", 0, 5)));
        assertThrows(
                IllegalStateException.class,
                () -> TiDbHandoff.verifyRetained(state, new TiDbHandoff.TopicState("cluster", "cdc", "old", 1, 5)));
        assertThrows(
                IllegalStateException.class,
                () -> TiDbHandoff.verifyRetained(state, new TiDbHandoff.TopicState("cluster", "cdc", "new", 0, 5)));
    }
}
