package com.dm8.cdc.sink.jdbc;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class JdbcDeadLetterReplayTest {
    @TempDir
    Path work;

    @Test
    void rawReplayIsBlockedBeforeConnectingEvenForLegacyFiles() {
        assertThrows(IllegalStateException.class, () -> JdbcDeadLetterReplay.replay(work.resolve("old.json"), null));
    }

    @Test
    void inspectionOnlyReportsKeysAndRecoveryPolicy() throws Exception {
        Path file = Files.writeString(
                work.resolve("incident.json"),
                """
                {"version":2,"incidentId":"test","table":"ods.t","operation":"UPDATE","primaryKeys":["id"],
                 "before":{"id":1,"secret":"not-for-report"},"after":{"id":2,"secret":"not-for-report"},
                 "reason":"not-for-report"}
                """);
        var report = JdbcDeadLetterReplay.inspect(file);
        assertEquals("FIX_AND_RESUME_CHECKPOINT", report.get("recoveryPolicy"));
        assertTrue(report.get("keys").toString().contains("id=1"));
        assertTrue(report.get("keys").toString().contains("id=2"));
        assertFalse(report.toString().contains("not-for-report"));
        Files.writeString(file, "{\"version\":1,\"primaryKeys\":[]}");
        assertEquals(
                "RECONCILE_FROM_CURRENT_SOURCE",
                JdbcDeadLetterReplay.inspect(file).get("recoveryPolicy"));
        Files.writeString(file, "{\"version\":99}");
        assertThrows(java.io.IOException.class, () -> JdbcDeadLetterReplay.inspect(file));
    }
}
