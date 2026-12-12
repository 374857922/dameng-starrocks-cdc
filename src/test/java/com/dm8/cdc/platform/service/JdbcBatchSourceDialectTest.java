package com.dm8.cdc.platform.service;

import static org.junit.jupiter.api.Assertions.*;

import com.dm8.cdc.platform.model.PlatformModels.DataSourceConfig;
import com.dm8.cdc.platform.store.PlatformStore;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class JdbcBatchSourceDialectTest {

    @Test
    void resolvesTableAndQuotesPerDialect() {
        DataSourceConfig pg = new DataSourceConfig();
        pg.type = "postgres";
        pg.databaseName = "gov_db";
        var pgDialect = JdbcBatchSourceDialect.of("postgres");
        var pgDefault = pgDialect.resolveTable(pg, "orders");
        assertEquals("public", pgDefault.schema());
        assertEquals("orders", pgDefault.table());
        assertEquals("\"public\".\"orders\"", pgDialect.qualifyTable(pgDefault));

        var pgExplicit = pgDialect.resolveTable(pg, "ods.orders");
        assertEquals("ods", pgExplicit.schema());
        assertEquals("orders", pgExplicit.table());

        DataSourceConfig dm = new DataSourceConfig();
        dm.type = "dameng";
        dm.username = "cdc_user";
        dm.databaseName = "DAMENG";
        var dmDialect = JdbcBatchSourceDialect.of("dameng");
        var dmDefault = dmDialect.resolveTable(dm, "DM_PROD_ORDER");
        assertEquals("CDC_USER", dmDefault.schema());
        assertEquals("DM_PROD_ORDER", dmDefault.table());
        assertEquals("\"CDC_USER\".\"DM_PROD_ORDER\"", dmDialect.qualifyTable(dmDefault));

        var dmExplicit = dmDialect.resolveTable(dm, "BIZ_SCHEMA.T_ORDER");
        assertEquals("BIZ_SCHEMA", dmExplicit.schema());
        assertEquals("T_ORDER", dmExplicit.table());

        DataSourceConfig mysql = new DataSourceConfig();
        mysql.type = "mysql";
        mysql.databaseName = "app";
        var myDialect = JdbcBatchSourceDialect.of("mysql");
        assertEquals("`app`.`orders`", myDialect.qualifyTable(myDialect.resolveTable(mysql, "orders")));
        assertThrows(IllegalArgumentException.class, () -> myDialect.resolveTable(mysql, "app.orders"));
        assertThrows(IllegalArgumentException.class, () -> dmDialect.resolveTable(dm, "A.B.C"));
        assertThrows(IllegalArgumentException.class, () -> pgDialect.resolveTable(pg, "bad;sql"));
    }

    @Test
    void buildsDialectSpecificCursorClockAndFetchSize() {
        var dm = JdbcBatchSourceDialect.of("dameng");
        List<Object> params = new ArrayList<>();
        String cursorSql = dm.afterCursorSql(List.of("UPDATED_AT", "ID"), List.of("2026-12-12 10:00:00", 99L), params);
        assertEquals("((\"UPDATED_AT\" > ?) OR (\"UPDATED_AT\" = ? AND \"ID\" > ?))", cursorSql);
        assertEquals(List.of("2026-12-12 10:00:00", "2026-12-12 10:00:00", 99L), params);
        assertTrue(dm.utcClockSql().contains("SYS_EXTRACT_UTC"));
        assertEquals(500, dm.fetchSize(500));

        var kb = JdbcBatchSourceDialect.of("kingbase");
        assertTrue(kb.utcClockSql().contains("AT TIME ZONE 'UTC'"));
        assertEquals(1000, kb.fetchSize(5000));

        var my = JdbcBatchSourceDialect.of("mysql");
        assertEquals(Integer.MIN_VALUE, my.fetchSize(500));
    }

    @Test
    void normalizesDamengAndPostgresColumnsConservatively() {
        var dmInt = JdbcBatchSourceDialect.normalizeDamengColumn("NUMBER", null, 8, 0, "NO");
        assertEquals("int", dmInt.type());
        var dmBig = JdbcBatchSourceDialect.normalizeDamengColumn("NUMBER", null, 18, 0, "NO");
        assertEquals("bigint", dmBig.type());
        var dmDec = JdbcBatchSourceDialect.normalizeDamengColumn("NUMBER", null, 18, 4, "YES");
        assertEquals("decimal", dmDec.type());
        assertEquals("decimal(18,4)", dmDec.definition());
        var dmVc = JdbcBatchSourceDialect.normalizeDamengColumn("VARCHAR2", 120, null, null, "YES");
        assertEquals("varchar(120)", dmVc.definition());
        var dmTs = JdbcBatchSourceDialect.normalizeDamengColumn("TIMESTAMP(6)", null, null, null, "NO");
        assertEquals("datetime", dmTs.type());

        var pgId = JdbcBatchSourceDialect.normalizePostgresColumn("bigint", null, null, null, "NO", true);
        assertEquals("bigint", pgId.type());
        assertEquals("auto_increment", pgId.extra());
        var pgVc = JdbcBatchSourceDialect.normalizePostgresColumn("character varying", 64, null, null, "YES", false);
        assertEquals("varchar(64)", pgVc.definition());

        assertThrows(
                IllegalArgumentException.class,
                () -> JdbcBatchSourceDialect.normalizeDamengColumn("SDO_GEOMETRY", null, null, null, "YES"));
        assertThrows(
                IllegalArgumentException.class,
                () -> JdbcBatchSourceDialect.normalizePostgresColumn("jsonb", null, null, null, "YES", false));
    }

    @Test
    void serviceAcceptsDomesticSourcesTargetingStarRocksWithAutoCreate(@TempDir Path dir) throws Exception {
        PlatformStore store = new PlatformStore(dir.toFile(), "StrongGovPass@2026");
        TaskRunnerService runner = new TaskRunnerService(store, new DiagnosticService(), dir.resolve("checkpoints"));

        DataSourceConfig dm = new DataSourceConfig();
        dm.id = "ds-dm8-batch";
        dm.name = "达梦8源库";
        dm.type = "dameng";
        dm.host = "10.10.1.10";
        dm.port = 5236;
        dm.databaseName = "DAMENG";
        dm.username = "CDC_USER";
        dm.password = "DmPass@2026";
        store.saveDataSource(dm);

        DataSourceConfig sr = new DataSourceConfig();
        sr.id = "ds-sr-batch";
        sr.name = "StarRocks目标";
        sr.type = "starrocks";
        sr.host = "10.10.1.20";
        sr.port = 9030;
        sr.loadUrl = "10.10.1.20:8040";
        sr.databaseName = "ods_gov";
        sr.username = "root";
        sr.password = "SrPass@2026";
        store.saveDataSource(sr);

        try (JdbcBatchSyncService service = new JdbcBatchSyncService(dir, store, runner)) {
            var input = new JdbcBatchSyncService.Input(
                    "达梦无日志批同步至StarRocks",
                    dm.id,
                    sr.id,
                    "CDC_USER.DM_PROD_ORDER",
                    "dm_prod_order",
                    "FULL",
                    null,
                    15,
                    500,
                    0,
                    "ods_gov",
                    Map.of(),
                    null,
                    true,
                    null,
                    true,
                    2,
                    50);
            var job = service.add(input);
            assertNotNull(job.id());
            assertEquals("IDLE", job.status());
            assertEquals(1, service.list().size());

            // Non-MySQL source rejects MySQL-only custom sourceQuery
            var badQuery = new JdbcBatchSyncService.Input(
                    "达梦自定义SQL",
                    dm.id,
                    sr.id,
                    "CDC_USER.DM_PROD_ORDER",
                    "dm_prod_order_2",
                    "FULL",
                    null,
                    15,
                    500,
                    0,
                    "ods_gov",
                    Map.of(),
                    null,
                    false,
                    "SELECT * FROM DM_PROD_ORDER",
                    false,
                    0,
                    0);
            assertThrows(IllegalArgumentException.class, () -> service.add(badQuery));
        }
    }
}
