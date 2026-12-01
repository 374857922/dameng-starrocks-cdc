package com.dm8.cdc.platform.service;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class JdbcTargetWritesTest {
    @Test
    void readsOrderedKeysFromStarRocksTableModel() {
        assertEquals(List.of("city", "id,external", "key`part"), JdbcTargetWrites.starRocksKeys("""
                CREATE TABLE `orders` (
                    `city` bigint NOT NULL,
                    `id,external` varchar(128) NOT NULL,
                    `key``part` bigint NOT NULL
                ) ENGINE=OLAP
                PRIMARY KEY(`city`, `id,external`, `key``part`)
                DISTRIBUTED BY HASH(`city`)
                """));
    }

    @Test
    void rejectsOtherStarRocksTableModels() {
        assertThrows(IllegalArgumentException.class, () -> JdbcTargetWrites.starRocksKeys("""
                CREATE TABLE `orders` (`city` bigint NOT NULL) ENGINE=OLAP
                UNIQUE KEY(`city`)
                DISTRIBUTED BY HASH(`city`)
                """));
    }
}
