package com.dm8.cdc.kingbase;

import static org.junit.jupiter.api.Assertions.*;

import java.util.Map;
import org.apache.flink.cdc.common.configuration.Configuration;
import org.junit.jupiter.api.Test;

class KingbaseMetadataAccessorTest {
    @Test
    void matchesLiteralAndRegexTablesWithExclusions() {
        var accessor = new KingbaseMetadataAccessor(Configuration.fromMap(Map.of(
                "hostname",
                "kb",
                "username",
                "u",
                "password",
                "p",
                "database-name",
                "shop",
                "tables",
                "public.t_order, public.log_.*",
                "tables.exclude",
                "public.log_tmp")));

        assertTrue(accessor.matchesTable("public", "t_order"));
        assertFalse(accessor.matchesTable("public", "t_orderx"), "literal names must not act as regex prefixes");
        assertTrue(accessor.matchesTable("public", "log_2026"));
        assertFalse(accessor.matchesTable("public", "log_tmp"));
        assertFalse(accessor.matchesTable("other", "t_order"));
        assertEquals(java.util.List.of("shop"), accessor.listNamespaces());
    }
}
