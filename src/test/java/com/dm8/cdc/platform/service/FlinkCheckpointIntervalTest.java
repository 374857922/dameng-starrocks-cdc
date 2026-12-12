package com.dm8.cdc.platform.service;

import static org.junit.jupiter.api.Assertions.*;

import java.time.Duration;
import org.junit.jupiter.api.Test;

class FlinkCheckpointIntervalTest {
    @Test
    void defaultsAndValidatesEmbeddedCheckpointInterval() {
        assertEquals(Duration.ofSeconds(10), FlinkRecovery.checkpointInterval(null));
        assertEquals(Duration.ofSeconds(10), FlinkRecovery.checkpointInterval(" "));
        assertEquals(Duration.ofSeconds(3), FlinkRecovery.checkpointInterval(" 3000 "));
        assertEquals(Duration.ofSeconds(1), FlinkRecovery.checkpointInterval("1000"));
        assertEquals(Duration.ofMinutes(5), FlinkRecovery.checkpointInterval("300000"));
        for (String invalid : new String[] {"0", "-1", "999", "300001", "abc", "999999999999999999999999"})
            assertThrows(IllegalArgumentException.class, () -> FlinkRecovery.checkpointInterval(invalid));
    }
}
