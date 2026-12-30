package com.dm8.cdc.platform.service;

import static org.junit.jupiter.api.Assertions.*;

import com.dm8.cdc.platform.model.PlatformModels.DataSourceConfig;
import com.dm8.cdc.platform.store.PlatformStore;
import java.nio.file.Path;
import java.sql.SQLException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class JdbcBatchEnhancementsTest {

    @Test
    void supportsTiDbDialectAndExpandedAutoCreateTypesWithStringPrimaryKey() {
        var tidbDialect = JdbcBatchSourceDialect.of("tidb");
        assertTrue(tidbDialect.isMysql());
        assertEquals("tidb", tidbDialect.type());

        DataSourceConfig src = new DataSourceConfig();
        src.id = "src-tidb";
        src.type = "tidb";
        src.host = "10.0.0.1";
        src.port = 4000;
        src.databaseName = "erp";
        var ref = tidbDialect.resolveTable(src, "orders");
        assertEquals("erp", ref.schema());
        assertEquals("orders", ref.table());

        Map<String, JdbcBatchSyncService.Column> cols = new LinkedHashMap<>();
        cols.put("order_no", new JdbcBatchSyncService.Column("varchar", "varchar(64)", "NO", "", "utf8mb4_general_ci"));
        cols.put("seq_num", new JdbcBatchSyncService.Column("int", "int unsigned", "NO", "", null));
        cols.put("amount", new JdbcBatchSyncService.Column("double", "double", "YES", "", null));
        cols.put("is_paid", new JdbcBatchSyncService.Column("bit", "bit(1)", "NO", "", null));
        cols.put("remark", new JdbcBatchSyncService.Column("text", "text", "YES", "", null));
        cols.put("updated_at", new JdbcBatchSyncService.Column("datetime", "datetime", "NO", "DEFAULT_GENERATED on update CURRENT_TIMESTAMP", null));
        Map<String, String> mapping = Map.of(
                "order_no", "order_no",
                "seq_num", "seq_num",
                "amount", "amount",
                "is_paid", "is_paid",
                "remark", "remark",
                "updated_at", "updated_at");

        String pgDdl = JdbcBatchTarget.postgresCreateSql("public", "ods_orders", cols, List.of("order_no"), mapping);
        assertTrue(pgDdl.contains("\"order_no\" VARCHAR(64) NOT NULL"));
        assertTrue(pgDdl.contains("\"seq_num\" BIGINT NOT NULL"));
        assertTrue(pgDdl.contains("\"amount\" DOUBLE PRECISION"));
        assertTrue(pgDdl.contains("\"is_paid\" BOOLEAN NOT NULL"));
        assertTrue(pgDdl.contains("\"remark\" TEXT"));
        assertTrue(pgDdl.contains("PRIMARY KEY (\"order_no\")"));

        String srDdl = JdbcBatchTarget.starRocksCreateSql("ods", "ods_orders", cols, List.of("order_no"), mapping, 4, 1);
        assertTrue(srDdl.contains("`order_no` VARCHAR(192) NOT NULL"));
        assertTrue(srDdl.contains("`seq_num` BIGINT NOT NULL"));
        assertTrue(srDdl.contains("`amount` DOUBLE NULL"));
        assertTrue(srDdl.contains("`is_paid` BOOLEAN NOT NULL"));
        assertTrue(srDdl.contains("`remark` STRING NULL"));
        assertTrue(srDdl.contains("PRIMARY KEY (`order_no`)"));

        // Stream Load allows batchSize up to 10000; standard JDBC keeps 1000 cap
        var srFast = new JdbcBatchSyncService.Input(
                "sr-fast", "s1", "t1", "orders", "ods_orders", "FULL", null, 0, 5000, 0, "ods", null, "0 2 * * *", true, null, true, 2, 0);
        assertDoesNotThrow(() -> JdbcBatchSyncService.validate(srFast));
    }

    @Test
    void onlineUpdateAndResetWatermarkWorkSafely(@TempDir Path tempDir) throws Exception {
        PlatformStore store = new PlatformStore(tempDir.toFile(), "InitAdminPass!2026");
        DataSourceConfig src = new DataSourceConfig();
        src.name = "SrcTiDB";
        src.type = "tidb";
        src.host = "10.0.1.10";
        src.port = 4000;
        src.databaseName = "app";
        src.username = "root";
        src.password = "pwd1";
        src = store.saveDataSource(src);

        DataSourceConfig dst = new DataSourceConfig();
        dst.name = "DstPG";
        dst.type = "postgres";
        dst.host = "10.0.1.20";
        dst.port = 5432;
        dst.databaseName = "ods";
        dst.username = "postgres";
        dst.password = "pwd2";
        dst = store.saveDataSource(dst);

        try (JdbcBatchSyncService svc = new JdbcBatchSyncService(tempDir, store, null)) {
            var created = svc.add(new JdbcBatchSyncService.Input(
                    "orders-sync", src.id, dst.id, "orders", "ods_orders", "TIME", "updated_at", 30, 500, 5, "public", null, null, true, null, false, 2, 0));
            assertEquals("IDLE", created.status());

            // Set custom TIME watermark
            var withWm = svc.resetWatermark(created.id(), "2026-12-01 08:00:00");
            assertEquals("2026-12-01 08:00:00.000000", withWm.watermark());

            // Reject invalid TIME watermark
            assertThrows(IllegalArgumentException.class, () -> svc.resetWatermark(created.id(), "not-a-date"));

            // Online update keeping same table/mode preserves watermark
            var updatedSame = svc.update(created.id(), new JdbcBatchSyncService.Input(
                    "orders-sync-v2", src.id, dst.id, "orders", "ods_orders", "TIME", "updated_at", 0, 800, 10, "public", null, "0 2 * * *", true, null, false, 3, 50));
            assertEquals("orders-sync-v2", updatedSame.config().name());
            assertEquals("0 2 * * *", updatedSame.config().cron());
            assertEquals(800, updatedSame.config().batchSize());
            assertEquals("2026-12-01 08:00:00.000000", updatedSame.watermark());

            // Online update changing mode clears old watermark
            var updatedMode = svc.update(created.id(), new JdbcBatchSyncService.Input(
                    "orders-sync-full", src.id, dst.id, "orders", "ods_orders", "FULL", null, 60, 500, 0, "public", null, null, true, null, false, 2, 0));
            assertNull(updatedMode.watermark());

            // Clear watermark explicitly
            var cleared = svc.resetWatermark(created.id(), "");
            assertNull(cleared.watermark());
        }
    }

    @Test
    void sanitizeErrorPreservesCauseAndRedactsSecrets() {
        String msg = JdbcBatchSyncService.sanitizeError(
                new SQLException("Access denied password=TopSecret999 for table orders", "28000"));
        assertTrue(msg.contains("SQLSTATE=28000"));
        assertTrue(msg.contains("orders"));
        assertFalse(msg.contains("TopSecret999"));
        assertTrue(msg.contains("password=******"));

        String biz = JdbcBatchSyncService.sanitizeError(new IllegalArgumentException("目标主键及顺序不匹配"));
        assertEquals("目标主键及顺序不匹配", biz);
    }
}
