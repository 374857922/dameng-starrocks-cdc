package com.dm8.cdc.platform.service;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Types;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class CsvImportServiceTest {
    @TempDir
    Path directory;

    @Test
    void buildsUpsertsWithMappedColumnsAndCompositeKeys() {
        var table = org.apache.flink.cdc.common.event.TableId.tableId("ods", "orders");
        var columns = List.of("amount", "city", "id");
        var keys = List.of("city", "id");
        var mysql = CsvImportService.upsertSql(com.dm8.cdc.sink.jdbc.JdbcDialect.of("mysql"), table, columns, keys);
        assertTrue(mysql.contains("ON DUPLICATE KEY UPDATE `amount` = VALUES(`amount`)"));
        var kingbase =
                CsvImportService.upsertSql(com.dm8.cdc.sink.jdbc.JdbcDialect.of("kingbase"), table, columns, keys);
        assertTrue(kingbase.contains("ON CONFLICT (\"city\", \"id\")"));
        var dm = CsvImportService.upsertSql(com.dm8.cdc.sink.jdbc.JdbcDialect.of("dameng"), table, columns, keys);
        assertTrue(dm.contains("t.\"city\" = s.\"city\" AND t.\"id\" = s.\"id\""));
        assertFalse(dm.contains("UPDATE SET t.\"city\""));
    }

    @Test
    void parsesBomQuotedSeparatorsAndMultilineFields() throws Exception {
        var file = Files.writeString(
                directory.resolve("data.csv"), "\ufeffid,description\r\n1,\"a, \"\"b\"\"\nc\"\r\n2,\r\n");
        try (var csv = CsvImportService.parse(file)) {
            var rows = csv.iterator();
            assertEquals(List.of("id", "description"), CsvImportService.headers(rows));
            var first = rows.next();
            assertEquals(2, first.getRecordNumber());
            assertEquals("a, \"b\"\nc", first.get(1));
            assertEquals("", rows.next().get(1));
            assertFalse(rows.hasNext());
        }
    }

    @Test
    void recordsAnInterruptedBatchWithoutResumingWrites() throws Exception {
        var id = java.util.UUID.randomUUID().toString();
        var batch = new CsvImportService.Batch(
                id,
                new CsvImportService.Target("target", "db", "orders"),
                "admin",
                1,
                "IMPORTING",
                230,
                200,
                202L,
                231L,
                null);
        var csv = Files.writeString(directory.resolve(id + ".csv"), "id\n1\n");
        new com.fasterxml.jackson.databind.ObjectMapper()
                .writeValue(directory.resolve(id + ".json").toFile(), batch);
        try (var service = new CsvImportService(directory, null, null, null)) {
            var recovered = service.history().get(0);
            assertEquals("INTERRUPTED", recovered.status());
            assertEquals(200, recovered.committedRows());
            assertEquals(202L, recovered.fromRecord());
            assertFalse(Files.exists(csv));
        }
    }

    @Test
    void keepsNullDistinctFromEmptyTextAndRejectsSilentDecimalRounding() {
        var text = new CsvImportService.Column("name", Types.VARCHAR, "VARCHAR", 20, 0, false);
        var amount = new CsvImportService.Column("amount", Types.DECIMAL, "DECIMAL", 8, 2, false);
        assertEquals("", CsvImportService.value("", text));
        assertNull(CsvImportService.value("\\N", text));
        assertThrows(ArithmeticException.class, () -> CsvImportService.value("1.123", amount));
    }
}
