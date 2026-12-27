package com.dm8.cdc.platform.service;

import static org.junit.jupiter.api.Assertions.*;

import com.dm8.cdc.platform.model.PlatformModels.SyncTaskConfig;
import com.dm8.cdc.platform.service.TiDbMapping.Input;
import com.dm8.cdc.platform.service.TiDbMapping.Source;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import org.apache.poi.xssf.usermodel.XSSFWorkbook;
import org.junit.jupiter.api.Test;

class TiDbMappingTest {
    private static final Source ORDERS = new Source(
            "sales.T_HTTPOrder", List.of("OrderID", "regionID", "HTTPStatusCode", "Memo"), List.of("regionID", "OrderID"));
    private static final Source USERS = new Source("sales.T_User", List.of("ID", "Memo"), List.of("ID"));
    private static final List<Source> SOURCES = List.of(ORDERS, USERS);
    private final SyncTaskConfig draft = new SyncTaskConfig();

    TiDbMappingTest() {
        draft.tables = List.of(ORDERS.table(), USERS.table());
        draft.targetDatabase = "warehouse";
    }

    private Input input(boolean preserve, String workbook) {
        return new Input(draft, "T_", "ODS_", "lower", true, Map.of("Memo", "Notes"), preserve,
                "^ODS_[a-z][a-z0-9_]{0,59}$", "[A-Za-z][a-zA-Z0-9_]*", workbook);
    }

    @Test
    void appliesLiteralTablePrefixAfterCaseConversionAndExactColumnOverrides() {
        var preview = TiDbMapping.plan(input(false, null), SOURCES, false);
        assertTrue(preview.valid());
        var orders = preview.rows().get(0);
        assertEquals("warehouse.ODS_http_order", orders.target());
        assertEquals(ORDERS.keys(), orders.keys());
        assertEquals(ORDERS.columns(), List.copyOf(orders.columns().keySet()));
        assertEquals(Map.of("OrderID", "order_id", "regionID", "region_id", "HTTPStatusCode", "http_status_code",
                "Memo", "Notes"), orders.columns());
        assertEquals("warehouse.ODS_user", preview.rows().get(1).target());
        assertEquals("Notes", preview.rows().get(1).columns().get("Memo"));
        assertTrue(draft.customMappings.isEmpty());
        assertTrue(draft.tableColumns.isEmpty());
    }

    @Test
    void preservesExistingRoutesAndExplicitProjectionOnlyWhenRequested() {
        draft.customMappings = Map.of(ORDERS.table(), "ODS_override", USERS.table(), "archive.ODS_users");
        var projection = Map.of("regionID", "region", "OrderID", "key_id");
        draft.tableColumns = Map.of(ORDERS.table(), projection);
        var preview = TiDbMapping.plan(input(true, null), SOURCES, false);
        assertTrue(preview.valid());
        assertEquals("warehouse.ODS_override", preview.rows().get(0).target());
        assertEquals("archive.ODS_users", preview.rows().get(1).target());
        assertEquals(projection, preview.rows().get(0).columns());
        assertEquals("Notes", preview.rows().get(1).columns().get("Memo"));
        var replaced = TiDbMapping.plan(input(false, null), SOURCES, false);
        assertEquals("warehouse.ODS_http_order", replaced.rows().get(0).target());
        assertEquals("Notes", replaced.rows().get(0).columns().get("Memo"));
        assertEquals(projection, draft.tableColumns.get(ORDERS.table()));
    }

    @Test
    void marksBothSidesOfCollisionsAndProtectsInjectedColumnsAndCompositeKeys() {
        draft.customMappings = Map.of(ORDERS.table(), "ODS_copy", USERS.table(), "WAREHOUSE.ODS_copy");
        draft.tableColumns = Map.of(ORDERS.table(), Map.of("regionID", "Id", "Memo", "ID"));
        draft.cityTagColumn = "notes";
        var preview = TiDbMapping.plan(input(true, null), SOURCES, false);
        assertFalse(preview.valid());
        for (var row : preview.rows()) {
            assertTrue(row.issues().stream().anyMatch(issue -> issue.contains("同一目标表")));
            assertTrue(row.issues().stream().anyMatch(issue -> issue.contains("目标字段重复")));
        }
        assertTrue(preview.rows().get(0).issues().stream().anyMatch(issue -> issue.contains("OrderID")));
    }

    @Test
    void enforcesPipelineIdentifiersAndWholeMatchesEvenOnExistingMappings() {
        String name = "x".repeat(64);
        draft.tableColumns.put(USERS.table(), Map.of("ID", name));
        assertTrue(TiDbMapping.plan(input(true, null), SOURCES, false).valid());
        for (String invalid : List.of("", "1bad", "a-b", "_id", "a`b", name + "x")) {
            draft.tableColumns.put(USERS.table(), Map.of("ID", invalid));
            assertFalse(TiDbMapping.plan(input(true, null), SOURCES, false).valid(), invalid);
        }
        draft.tableColumns.clear();
        for (String invalid : List.of("a.b.c", "ODS_", "ODS_validX", "ODS_" + name, "bad-db.ODS_valid")) {
            draft.customMappings.put(USERS.table(), invalid);
            assertFalse(TiDbMapping.plan(input(true, null), SOURCES, false).valid(), invalid);
        }
    }

    @Test
    void restrictsRegexSyntaxAndMatchesAmbiguousRepetitionsWithoutBacktracking() {
        assertTrue(TiDbMapping.namingRule(null).test("any"));
        assertTrue(TiDbMapping.namingRule("").test("any"));
        var pattern = TiDbMapping.namingRule("^ods_[a-z][a-z0-9_]{0,59}$");
        assertTrue(pattern.test("ods_" + "x".repeat(60)));
        assertFalse(pattern.test("pre_ods_a"));
        assertFalse(pattern.test("ods_aB"));
        var numbers = TiDbMapping.namingRule("a?\\d{2}_+\\w{1,}.");
        assertTrue(numbers.test("a00__A9"));
        assertTrue(numbers.test("27_x1"));
        assertFalse(numbers.test("a0___a"));
        assertFalse(numbers.test("12_a"));
        assertFalse(TiDbMapping.namingRule("a*".repeat(120) + "b").test("a".repeat(64)));
        assertTrue(TiDbMapping.namingRule("a*a{1,2}a?").test("a".repeat(64)));
        for (var invalid : List.of("(a+)+", "a|b", "(?=a)", "a++", "*a", "[^a]", "[z-a]", "[a-z", "a{5,1}",
                "a{65}", "a{2,90}", "a$z", "a".repeat(257))) {
            assertThrows(IllegalArgumentException.class, () -> TiDbMapping.namingRule(invalid), invalid);
        }
    }

    @Test
    void detectsMissingOrAmbiguousSourceMetadataAndStaleDraft() {
        var config = input(true, null);
        assertThrows(IllegalArgumentException.class, () -> TiDbMapping.plan(config, List.of(ORDERS), false));
        assertThrows(IllegalArgumentException.class, () -> TiDbMapping.plan(config, List.of(ORDERS, ORDERS), false));
        for (var source : List.of(new Source(USERS.table(), List.of("id", "ID"), List.of("ID")),
                new Source(USERS.table(), USERS.columns(), List.of("old_id")),
                new Source(USERS.table(), USERS.columns(), List.of("ID", "ID")))) {
            assertThrows(IllegalArgumentException.class, () -> TiDbMapping.plan(config, List.of(ORDERS, source), false));
        }
        var keyless = new Source(USERS.table(), USERS.columns(), List.of());
        assertFalse(TiDbMapping.plan(config, List.of(ORDERS, keyless), false).valid());
        draft.tableColumns.put(USERS.table(), Map.of("ID", "id", "missing", "missing"));
        assertFalse(TiDbMapping.plan(config, SOURCES, false).valid());
        draft.tableColumns.clear();
        draft.tablePrimaryKeys.put(USERS.table(), List.of("Memo"));
        assertFalse(TiDbMapping.plan(config, SOURCES, false).valid());
        assertTrue(TiDbMapping.plan(input(false, null), SOURCES, false).valid());
    }

    @Test
    void roundTripsAllFieldsAndAppliesWorkbookEditsWithoutRegeneratingNames() throws IOException {
        draft.tableColumns.put(ORDERS.table(), Map.of("OrderID", "oid", "regionID", "rid"));
        String workbook = TiDbMapping.export(input(true, null), SOURCES);
        assertEquals(TiDbMapping.plan(input(true, null), SOURCES, false),
                TiDbMapping.plan(input(true, workbook), SOURCES, true));
        var edited = edit(workbook, book -> {
            book.getSheet("表映射").getRow(1).getCell(1).setCellValue("archive.ODS_new");
            var fields = book.getSheet("字段映射");
            assertEquals("2", fields.getRow(1).getCell(2).getStringCellValue());
            assertEquals("否", fields.getRow(4).getCell(3).getStringCellValue());
            fields.getRow(4).getCell(3).setCellValue("是");
            fields.getRow(4).getCell(4).setCellValue("ExactMemo");
            fields.getRow(6).getCell(3).setCellValue("否");
        });
        var preview = TiDbMapping.plan(input(false, edited), SOURCES, true);
        assertTrue(preview.valid());
        assertEquals("archive.ODS_new", preview.rows().get(0).target());
        assertEquals(Map.of("OrderID", "oid", "regionID", "rid", "Memo", "ExactMemo"), preview.rows().get(0).columns());
        assertEquals(Map.of("ID", "id"), preview.rows().get(1).columns());
    }

    @Test
    void permitsFixingInvalidNamesButCannotImportRuleViolationsOrDropKeys() throws IOException {
        draft.customMappings.put(USERS.table(), "bad");
        draft.tableColumns.put(USERS.table(), Map.of("ID", "bad name"));
        var workbook = TiDbMapping.export(input(true, null), SOURCES);
        assertFalse(TiDbMapping.plan(input(true, workbook), SOURCES, true).valid());
        var corrected = edit(workbook, book -> {
            book.getSheet("表映射").getRow(2).getCell(1).setCellValue("archive.ODS_corrected");
            book.getSheet("字段映射").getRow(5).getCell(4).setCellValue("new_key");
        });
        assertTrue(TiDbMapping.plan(input(true, corrected), SOURCES, true).valid());
        var dropped = edit(corrected, book -> book.getSheet("字段映射").getRow(2).getCell(3).setCellValue("否"));
        assertFalse(TiDbMapping.plan(input(true, dropped), SOURCES, true).valid());
    }

    @Test
    void rejectsWorkbookSourceDriftDuplicateOrMissingRowsAndFormulas() throws IOException {
        String workbook = TiDbMapping.export(input(false, null), SOURCES);
        var reversed = new Source(ORDERS.table(), ORDERS.columns(), List.of("OrderID", "regionID"));
        var added = new Source(USERS.table(), List.of("ID", "Memo", "New"), USERS.keys());
        assertThrows(IllegalArgumentException.class,
                () -> TiDbMapping.plan(input(false, workbook), List.of(reversed, USERS), true));
        assertThrows(IllegalArgumentException.class,
                () -> TiDbMapping.plan(input(false, workbook), List.of(ORDERS, added), true));
        for (var change : List.<Consumer<XSSFWorkbook>>of(
                book -> book.getSheet("表映射").removeRow(book.getSheet("表映射").getRow(1)),
                book -> book.getSheet("表映射").getRow(2).getCell(0).setCellValue(ORDERS.table()),
                book -> book.getSheet("字段映射").removeRow(book.getSheet("字段映射").getRow(4)),
                book -> book.getSheet("字段映射").getRow(4).getCell(1).setCellValue("HTTPStatusCode"),
                book -> book.getSheet("字段映射").getRow(4).getCell(1).setCellValue("gone"),
                book -> book.getSheet("字段映射").getRow(4).getCell(3).setBlank(),
                book -> book.getSheet("字段映射").getRow(4).getCell(4).setCellFormula("1+1"),
                book -> book.setSheetHidden(1, true))) {
            var corrupt = edit(workbook, change);
            assertThrows(IllegalArgumentException.class, () -> TiDbMapping.plan(input(false, corrupt), SOURCES, true));
        }
        for (String invalid : List.of("", "*", "Zm9v")) {
            assertThrows(IllegalArgumentException.class, () -> TiDbMapping.plan(input(false, invalid), SOURCES, true));
        }
    }

    private static String edit(String workbook, Consumer<XSSFWorkbook> edit) throws IOException {
        var bytes = Base64.getDecoder().decode(workbook);
        try (var book = new XSSFWorkbook(new ByteArrayInputStream(bytes)); var out = new ByteArrayOutputStream()) {
            edit.accept(book);
            book.write(out);
            return Base64.getEncoder().encodeToString(out.toByteArray());
        }
    }
}
