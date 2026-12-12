package com.dm8.cdc.platform.service;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class DirectoryWatchImportServiceTest {

    @Test
    void scansImportsDeduplicatesAndArchivesFilesSafely(@TempDir Path dir) throws Exception {
        Path inbox = dir.resolve("inbox");
        Path ledger = dir.resolve("inbox-watch.json");
        AtomicInteger importCount = new AtomicInteger();

        DirectoryWatchImportService.FileImporter mockImporter = (cfg, file) -> {
            String content = Files.readString(file, StandardCharsets.UTF_8);
            if (content.contains("BAD_ROW")) {
                throw new IllegalArgumentException("模拟字段解析失败");
            }
            importCount.incrementAndGet();
        };

        try (var svc = new DirectoryWatchImportService(inbox, ledger, mockImporter)) {
            // Path traversal rejected fail-closed
            assertThrows(
                    IllegalArgumentException.class,
                    () -> svc.add(new DirectoryWatchImportService.Input(
                            "越界任务", "../etc", "ds-1", "ods", "t1", List.of(), "INSERT", 5, null)));

            var job = svc.add(new DirectoryWatchImportService.Input(
                    "政务日报自动入库", "daily_reports", "ds-1", "ods_gov", "t_report", List.of(), "INSERT", 0, "0 18 * * *"));
            assertTrue(job.enabled());
            assertTrue(job.nextAt() > 0);

            Path subDir = inbox.resolve("daily_reports");
            Files.createDirectories(subDir);
            Files.writeString(subDir.resolve("report_01.csv"), "id,name\n1,事项A\n", StandardCharsets.UTF_8);
            Files.writeString(subDir.resolve("report_bad.csv"), "id,name\n2,BAD_ROW\n", StandardCharsets.UTF_8);

            var scanned = svc.scanJobNow(job.id());
            assertEquals(1, importCount.get());
            assertEquals(1, scanned.processedCount());
            assertEquals(1, scanned.failedCount());
            assertTrue(Files.exists(subDir.resolve("processed/report_01.csv")));
            assertTrue(Files.exists(subDir.resolve("failed/report_bad.csv")));

            // Dropping an identical file content must be deduplicated by SHA-256
            Files.writeString(subDir.resolve("report_01_dup.csv"), "id,name\n1,事项A\n", StandardCharsets.UTF_8);
            var scannedDup = svc.scanJobNow(job.id());
            assertEquals(1, importCount.get());
            assertTrue(Files.exists(subDir.resolve("processed/report_01_dup.csv")));
            assertTrue(scannedDup.recentFiles().stream().anyMatch(f -> "SKIPPED_DUPLICATE".equals(f.status())));
        }
    }
}
