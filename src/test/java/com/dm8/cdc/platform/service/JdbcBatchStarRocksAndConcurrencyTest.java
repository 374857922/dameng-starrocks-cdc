package com.dm8.cdc.platform.service;

import static org.junit.jupiter.api.Assertions.*;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class JdbcBatchStarRocksAndConcurrencyTest {

    @Test
    void generatesConservativeStarRocksPrimaryKeyDdlWithUtf8Scaling() {
        Map<String, JdbcBatchSyncService.Column> cols = new LinkedHashMap<>();
        cols.put("name", new JdbcBatchSyncService.Column("varchar", "varchar(100)", "YES", "", "utf8mb4_0900_ai_ci"));
        cols.put("id", new JdbcBatchSyncService.Column("bigint", "bigint", "NO", "auto_increment", null));
        cols.put("amount", new JdbcBatchSyncService.Column("decimal", "decimal(18,4)", "NO", "", null));
        cols.put("created_at", new JdbcBatchSyncService.Column("datetime", "datetime(3)", "YES", "", null));
        cols.put("biz_date", new JdbcBatchSyncService.Column("date", "date", "YES", "", null));

        Map<String, String> mapping = Map.of(
                "id", "id",
                "name", "user_name",
                "amount", "amount",
                "created_at", "created_at",
                "biz_date", "biz_date");

        String sql = JdbcBatchTarget.starRocksCreateSql("ods_gov", "t_orders", cols, List.of("id"), mapping, 8, 3);

        // Primary key column must be placed first in StarRocks Primary Key tables
        assertTrue(sql.startsWith("CREATE TABLE `ods_gov`.`t_orders` (`id` BIGINT NOT NULL,"));
        assertTrue(sql.contains("`user_name` VARCHAR(300) NULL"));
        assertTrue(sql.contains("`amount` DECIMAL(18,4) NOT NULL"));
        assertTrue(sql.contains("`created_at` DATETIME NULL"));
        assertTrue(sql.contains("`biz_date` DATE NULL"));
        assertTrue(sql.endsWith(
                ") PRIMARY KEY (`id`) DISTRIBUTED BY HASH(`id`) BUCKETS 8 PROPERTIES (\"replication_num\" = \"3\")"));
    }

    @Test
    void rejectsUnsafeStarRocksDdlDefinitions() {
        Map<String, JdbcBatchSyncService.Column> unsignedCols =
                Map.of("id", new JdbcBatchSyncService.Column("bigint", "bigint unsigned", "NO", "", null));
        assertThrows(
                IllegalArgumentException.class,
                () -> JdbcBatchTarget.starRocksCreateSql(
                        "ods", "t", unsignedCols, List.of("id"), Map.of("id", "id"), 4, 1));

        Map<String, JdbcBatchSyncService.Column> wideDecimal = Map.of(
                "id", new JdbcBatchSyncService.Column("bigint", "bigint", "NO", "", null),
                "v", new JdbcBatchSyncService.Column("decimal", "decimal(40,2)", "YES", "", null));
        assertThrows(
                IllegalArgumentException.class,
                () -> JdbcBatchTarget.starRocksCreateSql(
                        "ods", "t", wideDecimal, List.of("id"), Map.of("id", "id", "v", "v"), 4, 1));

        Map<String, JdbcBatchSyncService.Column> valid =
                Map.of("id", new JdbcBatchSyncService.Column("bigint", "bigint", "NO", "", null));
        assertThrows(
                IllegalArgumentException.class,
                () -> JdbcBatchTarget.starRocksCreateSql("ods", "t", valid, List.of("id"), Map.of("id", "id"), 0, 1));
        assertThrows(
                IllegalArgumentException.class,
                () -> JdbcBatchTarget.starRocksCreateSql("ods", "t", valid, List.of("id"), Map.of("id", "id"), 4, 6));
    }
}
