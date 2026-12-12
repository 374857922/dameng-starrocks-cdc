package com.dm8.cdc.sink.jdbc;

import static org.junit.jupiter.api.Assertions.*;

import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.common.schema.PhysicalColumn;
import org.apache.flink.cdc.common.schema.Schema;
import org.apache.flink.cdc.common.types.DataTypes;
import org.junit.jupiter.api.Test;

class JdbcDialectTest {

    private Schema sampleSchema() {
        return Schema.newBuilder()
                .physicalColumn("id", DataTypes.BIGINT().notNull())
                .physicalColumn("name", DataTypes.VARCHAR(100))
                .physicalColumn("amount", DataTypes.DECIMAL(12, 2))
                .primaryKey("id")
                .build();
    }

    @Test
    void testMySqlDialectSql() {
        JdbcDialect d = JdbcDialect.of("mysql");
        TableId tid = TableId.tableId("ods_db", "orders");
        String upsert = d.buildUpsertSql(tid, sampleSchema());
        assertTrue(upsert.contains("INSERT INTO `ods_db`.`orders`"));
        assertTrue(upsert.contains("ON DUPLICATE KEY UPDATE `name` = VALUES(`name`), `amount` = VALUES(`amount`)"));
        assertEquals("DELETE FROM `ods_db`.`orders` WHERE `id` = ?", d.buildDeleteSql(tid, sampleSchema()));
    }

    @Test
    void mysqlUnboundedTextDoesNotUseThe64KiBTextType() {
        var dialect = JdbcDialect.of("mysql");
        assertEquals("LONGTEXT", dialect.toSqlType(DataTypes.STRING()));
        assertEquals("LONGTEXT", dialect.toSqlType(DataTypes.VARCHAR(100000)));
        assertEquals("VARCHAR(100)", dialect.toSqlType(DataTypes.VARCHAR(100)));
    }

    @Test
    void testPostgresAndKingbaseDialectSql() {
        for (String name : new String[] {"postgres", "kingbase"}) {
            JdbcDialect d = JdbcDialect.of(name);
            TableId tid = TableId.tableId("public", "orders");
            String upsert = d.buildUpsertSql(tid, sampleSchema());
            assertTrue(upsert.contains("INSERT INTO \"public\".\"orders\""));
            assertTrue(upsert.contains("ON CONFLICT (\"id\") DO UPDATE SET \"name\" = EXCLUDED.\"name\""));
            String addCol = d.buildAddColumnSql(tid, PhysicalColumn.physicalColumn("remark", DataTypes.VARCHAR(50)));
            assertTrue(addCol.contains("ADD COLUMN IF NOT EXISTS \"remark\" VARCHAR(50)"));
        }
    }

    @Test
    void testSqlServerDialectSql() {
        JdbcDialect d = JdbcDialect.of("sqlserver");
        TableId tid = TableId.tableId("dbo", "orders");
        String upsert = d.buildUpsertSql(tid, sampleSchema());
        assertTrue(upsert.contains("MERGE INTO [dbo].[orders] AS t"));
        assertTrue(upsert.contains("ON (t.[id] = s.[id])"));
        assertTrue(upsert.contains("WHEN MATCHED THEN UPDATE SET t.[name] = s.[name]"));
        assertTrue(upsert.endsWith(";"));
    }

    @Test
    void testDamengDialectSql() {
        JdbcDialect d = JdbcDialect.of("dameng");
        TableId tid = TableId.tableId("SYSDBA", "ORDERS");
        String upsert = d.buildUpsertSql(tid, sampleSchema());
        assertTrue(upsert.contains("MERGE INTO \"SYSDBA\".\"ORDERS\" t"));
        assertTrue(upsert.contains("FROM DUAL) s ON (t.\"id\" = s.\"id\")"));
        assertEquals("DELETE FROM \"SYSDBA\".\"ORDERS\" WHERE \"id\" = ?", d.buildDeleteSql(tid, sampleSchema()));
    }
}
