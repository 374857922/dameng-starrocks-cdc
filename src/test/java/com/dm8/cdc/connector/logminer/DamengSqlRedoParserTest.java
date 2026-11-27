package com.dm8.cdc.connector.logminer;

import org.junit.jupiter.api.Test;

import java.math.BigDecimal;

import static org.junit.jupiter.api.Assertions.*;

class DamengSqlRedoParserTest {

    @Test
    void testParseInsertWithEscapedQuotesChineseAndTemporal() {
        String sql =
                "INSERT INTO \"SYSDBA\".\"_TMP_LM_PROBE\"(\"ID\", \"NAME\", \"AMT\", \"DT\", \"TS\", \"NOTE\") "
                        + "VALUES(1, 'Alice''s 测试', 123.45, DATE'2026-11-27', TIMESTAMP'2026-11-27 15:30:00.123456', NULL)";
        DamengSqlRedoParser.ParsedDml dml = DamengSqlRedoParser.parseInsert(sql);

        assertEquals(new BigDecimal("1"), dml.getAfterValues().get("ID"));
        assertEquals("Alice's 测试", dml.getAfterValues().get("NAME"));
        assertEquals(new BigDecimal("123.45"), dml.getAfterValues().get("AMT"));
        assertEquals("2026-11-27", dml.getAfterValues().get("DT"));
        assertEquals("2026-11-27 15:30:00.123456", dml.getAfterValues().get("TS"));
        assertNull(dml.getAfterValues().get("NOTE"));
    }

    @Test
    void testParseUpdateBuildsFullBeforeAndAfterImages() {
        String sql =
                "UPDATE \"SYSDBA\".\"_TMP_LM_PROBE\" "
                        + "SET \"NAME\" = 'Bob', \"AMT\" = 999.99, \"NOTE\" = 'updated' "
                        + "WHERE \"ID\" = 1 AND \"NAME\" = 'Alice''s 测试' AND \"AMT\" = 123.45 "
                        + "AND \"DT\" = DATE'2026-11-27' AND \"TS\" = TIMESTAMP'2026-11-27 15:30:00.123456' AND \"NOTE\" IS NULL";
        DamengSqlRedoParser.ParsedDml dml = DamengSqlRedoParser.parseUpdate(sql);

        assertEquals("Alice's 测试", dml.getBeforeValues().get("NAME"));
        assertEquals(new BigDecimal("123.45"), dml.getBeforeValues().get("AMT"));
        assertNull(dml.getBeforeValues().get("NOTE"));

        assertEquals(new BigDecimal("1"), dml.getAfterValues().get("ID"));
        assertEquals("Bob", dml.getAfterValues().get("NAME"));
        assertEquals(new BigDecimal("999.99"), dml.getAfterValues().get("AMT"));
        assertEquals("updated", dml.getAfterValues().get("NOTE"));
        assertEquals("2026-11-27", dml.getAfterValues().get("DT"));
    }

    @Test
    void testParseDelete() {
        String sql =
                "DELETE FROM \"SYSDBA\".\"_TMP_LM_PROBE\" "
                        + "WHERE \"ID\" = 1 AND \"NAME\" = 'Bob' AND \"AMT\" = 999.99 AND \"NOTE\" = 'updated'";
        DamengSqlRedoParser.ParsedDml dml = DamengSqlRedoParser.parseDelete(sql);

        assertEquals(new BigDecimal("1"), dml.getBeforeValues().get("ID"));
        assertEquals("Bob", dml.getBeforeValues().get("NAME"));
        assertEquals("updated", dml.getBeforeValues().get("NOTE"));
        assertTrue(dml.getAfterValues().isEmpty());
    }
}
