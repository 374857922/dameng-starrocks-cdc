package com.dm8.cdc.platform.service;

import static org.junit.jupiter.api.Assertions.*;

import com.dm8.cdc.platform.model.PlatformModels.DataSourceConfig;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class JdbcBatchPreviewAndSqlServerOracleTest {

    @Test
    void supportsSqlServerAndOracleDialects() {
        DataSourceConfig mssql = new DataSourceConfig();
        mssql.type = "sqlserver";
        mssql.databaseName = "gov_biz";
        var ms = JdbcBatchSourceDialect.of("sqlserver");
        var msRef = ms.resolveTable(mssql, "Orders");
        assertEquals("dbo", msRef.schema());
        assertEquals("[dbo].[Orders]", ms.qualifyTable(msRef));
        assertEquals(" OFFSET 0 ROWS FETCH NEXT ? ROWS ONLY", ms.limitClause());
        assertTrue(ms.utcClockSql().contains("SYSUTCDATETIME"));
        List<Object> params = new ArrayList<>();
        assertEquals("(([Id] > ?))", ms.afterCursorSql(List.of("Id"), List.of(10L), params));

        assertEquals(
                "varchar(100)",
                JdbcBatchSourceDialect.normalizeSqlServerColumn("nvarchar", 100, null, null, "YES")
                        .definition());
        assertEquals(
                "text",
                JdbcBatchSourceDialect.normalizeSqlServerColumn("nvarchar", -1, null, null, "YES")
                        .type());
        assertEquals(
                "decimal(19,4)",
                JdbcBatchSourceDialect.normalizeSqlServerColumn("money", null, null, null, "NO")
                        .definition());
        assertEquals(
                "datetime",
                JdbcBatchSourceDialect.normalizeSqlServerColumn("datetime2", null, null, null, "NO")
                        .type());
        assertThrows(
                IllegalArgumentException.class,
                () -> JdbcBatchSourceDialect.normalizeSqlServerColumn("hierarchyid", null, null, null, "YES"));

        DataSourceConfig ora = new DataSourceConfig();
        ora.type = "oracle";
        ora.username = "hr";
        var or = JdbcBatchSourceDialect.of("oracle");
        var orRef = or.resolveTable(ora, "EMPLOYEES");
        assertEquals("HR", orRef.schema());
        assertEquals("\"HR\".\"EMPLOYEES\"", or.qualifyTable(orRef));
        assertEquals(" FETCH FIRST ? ROWS ONLY", or.limitClause());
        assertTrue(or.utcClockSql().contains("SYS_EXTRACT_UTC"));

        assertEquals(
                "int",
                JdbcBatchSourceDialect.normalizeOracleColumn("NUMBER", null, 8, 0, "NO")
                        .type());
        assertEquals(
                "bigint",
                JdbcBatchSourceDialect.normalizeOracleColumn("NUMBER", null, 18, 0, "NO")
                        .type());
        assertEquals(
                "decimal(16,2)",
                JdbcBatchSourceDialect.normalizeOracleColumn("NUMBER", null, 16, 2, "YES")
                        .definition());
        assertEquals(
                "varchar(80)",
                JdbcBatchSourceDialect.normalizeOracleColumn("VARCHAR2", 80, null, null, "YES")
                        .definition());
        assertEquals(
                "datetime",
                JdbcBatchSourceDialect.normalizeOracleColumn("TIMESTAMP(6)", null, null, null, "NO")
                        .type());
        assertThrows(
                IllegalArgumentException.class,
                () -> JdbcBatchSourceDialect.normalizeOracleColumn("XMLTYPE", null, null, null, "YES"));
    }

    @Test
    void previewsStarRocksAndPostgresAutoCreateDdlWithoutTouchingTarget() {
        DataSourceConfig dm = new DataSourceConfig();
        dm.id = "src-dm";
        dm.type = "dameng";
        dm.host = "10.0.0.10";
        dm.port = 5236;
        dm.username = "CDC_USER";

        DataSourceConfig sr = new DataSourceConfig();
        sr.id = "dst-sr";
        sr.type = "starrocks";
        sr.host = "10.0.0.20";
        sr.port = 9030;
        sr.databaseName = "ods_gov";

        Map<String, JdbcBatchSyncService.Column> cols = new LinkedHashMap<>();
        cols.put("ID", new JdbcBatchSyncService.Column("bigint", "bigint", "NO", "", null));
        cols.put("TITLE", new JdbcBatchSyncService.Column("varchar", "varchar(60)", "YES", "", null));
        cols.put("UPDATED_AT", new JdbcBatchSyncService.Column("datetime", "datetime", "NO", "", null));

        var input = new JdbcBatchSyncService.Input(
                "达梦预检至StarRocks",
                dm.id,
                sr.id,
                "CDC_USER.T_ORDER",
                "t_order",
                "TIME",
                "UPDATED_AT",
                10,
                500,
                5,
                "ods_gov",
                Map.of("ID", "id", "TITLE", "title", "UPDATED_AT", "updated_at"),
                null,
                true,
                null,
                true,
                1,
                0);

        var dmDialect = JdbcBatchSourceDialect.of("dameng");
        var preview = JdbcBatchSyncService.previewFromMetadata(
                input, dm, sr, dmDialect, dmDialect.resolveTable(dm, input.sourceTable()), cols, List.of("ID"));

        assertEquals("dameng", preview.sourceType());
        assertEquals("CDC_USER.T_ORDER", preview.sourceTable());
        assertEquals("ods_gov.t_order", preview.targetTable());
        assertEquals(List.of("ID"), preview.primaryKeys());
        assertEquals(3, preview.columns().size());
        assertNotNull(preview.autoCreateDdl());
        assertTrue(preview.autoCreateDdl().contains("PRIMARY KEY (`id`)"));
        assertTrue(preview.autoCreateDdl().contains("`title` VARCHAR(180) NULL"));
        assertFalse(preview.warnings().isEmpty());

        // SQL Server -> PostgreSQL DDL preview
        DataSourceConfig mssql = new DataSourceConfig();
        mssql.id = "src-ms";
        mssql.type = "sqlserver";
        mssql.host = "10.0.0.11";
        mssql.port = 1433;
        DataSourceConfig pg = new DataSourceConfig();
        pg.id = "dst-pg";
        pg.type = "postgres";
        pg.host = "10.0.0.21";
        pg.port = 5432;
        pg.databaseName = "gov_pg";

        var pgInput = new JdbcBatchSyncService.Input(
                "SQLServer预检至PG",
                mssql.id,
                pg.id,
                "dbo.Orders",
                "orders",
                "FULL",
                null,
                15,
                500,
                0,
                "public",
                Map.of("ID", "id", "TITLE", "title", "UPDATED_AT", "updated_at"),
                null,
                true,
                null,
                false,
                0,
                0);
        var msDialect = JdbcBatchSourceDialect.of("sqlserver");
        var pgPreview = JdbcBatchSyncService.previewFromMetadata(
                pgInput,
                mssql,
                pg,
                msDialect,
                msDialect.resolveTable(mssql, pgInput.sourceTable()),
                cols,
                List.of("ID"));
        assertNotNull(pgPreview.autoCreateDdl());
        assertTrue(pgPreview.autoCreateDdl().startsWith("CREATE TABLE \"public\".\"orders\""));
    }

    @Test
    void rejectsInvalidTimeColumnInPreview() {
        DataSourceConfig dm = new DataSourceConfig();
        dm.id = "src-dm";
        dm.type = "dameng";
        dm.host = "10.0.0.10";
        dm.port = 5236;
        dm.username = "CDC_USER";

        DataSourceConfig sr = new DataSourceConfig();
        sr.id = "dst-sr";
        sr.type = "starrocks";
        sr.host = "10.0.0.20";
        sr.port = 9030;
        sr.databaseName = "ods_gov";

        Map<String, JdbcBatchSyncService.Column> cols = Map.of(
                "ID", new JdbcBatchSyncService.Column("bigint", "bigint", "NO", "", null),
                "UPDATED_AT", new JdbcBatchSyncService.Column("datetime", "datetime", "YES", "", null));
        var badTime = new JdbcBatchSyncService.Input(
                "可空时间列",
                dm.id,
                sr.id,
                "CDC_USER.T_ORDER",
                "t_order",
                "TIME",
                "UPDATED_AT",
                10,
                500,
                5,
                "ods_gov",
                Map.of(),
                null,
                false,
                null,
                false,
                0,
                0);
        var dmDialect = JdbcBatchSourceDialect.of("dameng");
        assertThrows(
                IllegalArgumentException.class,
                () -> JdbcBatchSyncService.previewFromMetadata(
                        badTime,
                        dm,
                        sr,
                        dmDialect,
                        dmDialect.resolveTable(dm, badTime.sourceTable()),
                        cols,
                        List.of("ID")));
    }
}
