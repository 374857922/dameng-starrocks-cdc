package com.dm8.cdc.platform.service;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class TableResyncJobsTest {
    @Test
    void restartRestoresOwnerScopeAndOnlyOffersResumeForExistingProofs(@TempDir Path directory) throws Exception {
        String id = UUID.randomUUID().toString();
        var view = new TableResyncJobs.View(
                id,
                "task",
                "src.orders",
                "dst.orders",
                "APPLYING",
                1000,
                0,
                500,
                0,
                500,
                1200,
                null,
                null,
                "1",
                "1001",
                false,
                1,
                350,
                800,
                350,
                0,
                100,
                "JDBC",
                "ts",
                "2026-12-01T08:00",
                "2026-12-01T10:00");
        var journal = new TableResyncJobs.Saved(view, "operator", "test-config", 65, 100);
        new ObjectMapper().writeValue(directory.resolve(id + ".json").toFile(), journal);
        Path proof = Files.createFile(directory.resolve(id + ".proof"));

        try (var jobs = new TableResyncJobs(directory, null, null, null)) {
            var restored = jobs.history("task", "operator").get(0);
            assertEquals("INTERRUPTED", restored.state());
            assertEquals("1", restored.keyFrom());
            assertEquals("1001", restored.keyTo());
            assertEquals("ts", restored.timeColumn());
            assertEquals("2026-12-01T10:00", restored.to());
            assertEquals(500, restored.verified());
            assertEquals(1, restored.batches());
            assertTrue(restored.resumable());
            assertTrue(jobs.history("task", "other").isEmpty());
            assertThrows(IllegalArgumentException.class, () -> jobs.status("other-task", "operator", id));
            Files.delete(proof);
            assertFalse(jobs.status("task", "operator", id).resumable());
        }
    }
}
