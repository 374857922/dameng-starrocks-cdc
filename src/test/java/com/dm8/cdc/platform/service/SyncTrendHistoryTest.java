package com.dm8.cdc.platform.service;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class SyncTrendHistoryTest {
    @Test
    void reloadReturnsOnlyThePast24HoursAndPreservesUnavailableMetrics(@TempDir Path directory) throws Exception {
        long hour = 3_600_000L;
        long now = 1_000 * hour + 120_000L;
        long boundary = now - 24 * hour;
        var taskDirectory = Files.createDirectory(directory.resolve("task-fixture"));
        var mapper = new ObjectMapper();
        var old = new SyncTrendHistory.Point(boundary - 1, 10L, null, 30L, null, null, null);
        var recent = new SyncTrendHistory.Point(boundary, 12L, null, 31L, null, "42949672960", null);
        var filename = taskDirectory.resolve(boundary / hour + ".jsonl");
        Files.writeString(
                filename,
                mapper.writeValueAsString(old) + "\ninvalid partial line\n" + mapper.writeValueAsString(recent) + "\n");

        try (var history = new SyncTrendHistory(directory, null, null, null)) {
            var points = history.history("task-fixture", now);
            assertEquals(1, points.size());
            assertEquals(recent, points.get(0));
            assertNull(points.get(0).committedPerMinute());
            assertThrows(IllegalArgumentException.class, () -> history.history("../task-fixture", now));
        }
    }
}
