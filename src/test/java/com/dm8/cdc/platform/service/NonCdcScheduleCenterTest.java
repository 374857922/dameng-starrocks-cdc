package com.dm8.cdc.platform.service;

import static org.junit.jupiter.api.Assertions.*;

import com.dm8.cdc.platform.model.PlatformModels.DataSourceConfig;
import com.dm8.cdc.platform.store.PlatformStore;
import java.nio.file.Path;
import java.time.Instant;
import java.time.ZoneId;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class NonCdcScheduleCenterTest {

    @Test
    void previewsCronNextFireTimesInUtcAndBeijing() {
        long base = Instant.parse("2026-12-12T00:00:00Z").toEpochMilli();
        var preview = NonCdcScheduleCenter.previewCron("0 18 * * *", 5, base, ZoneId.of("Asia/Shanghai"));
        assertEquals("0 18 * * *", preview.expression());
        assertEquals(5, preview.nextEpochMillis().size());
        assertEquals("2026-12-12 18:00:00 UTC", preview.nextUtcTimes().get(0));
        assertTrue(preview.nextLocalTimes().get(0).startsWith("2026-12-13 02:00:00"));
        for (int i = 1; i < preview.nextEpochMillis().size(); i++) {
            assertTrue(
                    preview.nextEpochMillis().get(i) > preview.nextEpochMillis().get(i - 1));
        }

        assertThrows(
                IllegalArgumentException.class,
                () -> NonCdcScheduleCenter.previewCron("invalid cron", 5, base, ZoneId.of("Asia/Shanghai")));
    }

    @Test
    void batchCreatesScheduledJobsAndSupportsMaintenanceBulkPauseResume(@TempDir Path dir) throws Exception {
        PlatformStore store = new PlatformStore(dir.toFile(), "StrongGovPass@2026");
        TaskRunnerService runner = new TaskRunnerService(store, new DiagnosticService(), dir.resolve("checkpoints"));

        DataSourceConfig dm = new DataSourceConfig();
        dm.id = "src-dm";
        dm.name = "达梦源";
        dm.type = "dameng";
        dm.host = "10.0.1.10";
        dm.port = 5236;
        dm.username = "CDC_USER";
        dm.password = "Pass@2026";
        store.saveDataSource(dm);

        DataSourceConfig sr = new DataSourceConfig();
        sr.id = "dst-sr";
        sr.name = "StarRocks目标";
        sr.type = "starrocks";
        sr.host = "10.0.1.20";
        sr.port = 9030;
        sr.loadUrl = "10.0.1.20:8040";
        sr.databaseName = "ods_gov";
        sr.username = "root";
        sr.password = "Pass@2026";
        store.saveDataSource(sr);

        try (JdbcBatchSyncService jdbcBatch = new JdbcBatchSyncService(dir, store, runner)) {
            NonCdcScheduleCenter center = new NonCdcScheduleCenter(jdbcBatch, null);

            // Duplicate tables rejected atomically before persisting any job
            var dupReq = new NonCdcScheduleCenter.BatchCreateRequest(
                    "夜间同步",
                    dm.id,
                    sr.id,
                    List.of("CDC_USER.T_ORDER", "CDC_USER.T_ORDER"),
                    "ods_",
                    true,
                    "ods_gov",
                    "FULL",
                    null,
                    0,
                    "0 18 * * *",
                    500,
                    0,
                    true,
                    true,
                    2,
                    50,
                    true);
            assertThrows(IllegalArgumentException.class, () -> center.batchCreateJdbcJobs(dupReq));
            assertEquals(0, jdbcBatch.list().size());

            // Valid multi-table batch create with startEnabled=true
            var req = new NonCdcScheduleCenter.BatchCreateRequest(
                    "夜间同步",
                    dm.id,
                    sr.id,
                    List.of("CDC_USER.T_ORDER", "CDC_USER.T_USER"),
                    "ods_",
                    true,
                    "ods_gov",
                    "FULL",
                    null,
                    0,
                    "0 18 * * *",
                    500,
                    0,
                    true,
                    true,
                    2,
                    50,
                    true);
            var created = center.batchCreateJdbcJobs(req);
            assertEquals(2, created.created());
            assertEquals("ods_t_order", created.jobs().get(0).config().targetTable());
            assertEquals("ods_t_user", created.jobs().get(1).config().targetTable());

            var ov1 = center.overview();
            assertEquals(2, ov1.total());
            assertEquals(2, ov1.enabled());
            assertNotNull(ov1.nextFireAt());

            // Maintenance window pause-all
            var paused = center.bulkAction("pause-all");
            assertEquals(2, paused.affected());
            assertEquals(0, center.overview().enabled());

            // Maintenance window resume-all
            var resumed = center.bulkAction("resume-all");
            assertEquals(2, resumed.affected());
            assertEquals(2, center.overview().enabled());
        }
    }
}
