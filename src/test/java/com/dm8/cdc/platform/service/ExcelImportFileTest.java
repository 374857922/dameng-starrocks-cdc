package com.dm8.cdc.platform.service;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDateTime;
import java.util.List;
import org.apache.poi.hssf.usermodel.HSSFWorkbook;
import org.apache.poi.ss.usermodel.Workbook;
import org.apache.poi.xssf.usermodel.XSSFWorkbook;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ExcelImportFileTest {
    @TempDir
    Path directory;

    @Test
    void readsBinaryAndXmlWorkbooksAndConvertsOnlySelectedSheets() throws Exception {
        checkWorkbook(new HSSFWorkbook(), "xls");
        checkWorkbook(new XSSFWorkbook(), "xlsx");
    }

    private void checkWorkbook(Workbook workbook, String format) throws Exception {
        var file = directory.resolve("book." + format);
        var csv = directory.resolve("sheet-" + format + ".csv");
        try (workbook;
                var out = Files.newOutputStream(file)) {
            var first = workbook.createSheet("说明");
            first.createRow(0).createCell(0).setCellFormula("1+1");
            var data = workbook.createSheet("订单");
            workbook.createSheet("隐藏");
            workbook.setSheetHidden(2, true);

            var header = data.createRow(0);
            for (String name : List.of("id", "name", "created_at", "note"))
                header.createCell(header.getLastCellNum() < 0 ? 0 : header.getLastCellNum())
                        .setCellValue(name);
            var row = data.createRow(1);
            row.createCell(0).setCellValue(42);
            row.createCell(1).setCellValue("中文, \"文本\"\n换行");
            var date = row.createCell(2);
            date.setCellValue(LocalDateTime.of(2026, 12, 1, 12, 30));
            var dateStyle = workbook.createCellStyle();
            dateStyle.setDataFormat(workbook.createDataFormat().getFormat("yyyy-mm-dd hh:mm:ss"));
            date.setCellStyle(dateStyle);
            workbook.write(out);
        }
        assertEquals(List.of("说明", "订单"), ExcelImportFile.convert(file, csv, format, null));
        assertFalse(Files.exists(csv));
        ExcelImportFile.convert(file, csv, format, "订单");
        try (var parser = CsvImportService.parse(csv)) {
            var rows = parser.iterator();
            assertEquals(List.of("id", "name", "created_at", "note"), CsvImportService.headers(rows));
            assertEquals(
                    List.of("42", "中文, \"文本\"\n换行", "2026-12-01T12:30", "\\N"),
                    rows.next().toList());
        }
        var wrongFormat = "xls".equals(format) ? "xlsx" : "xls";
        assertThrows(IllegalArgumentException.class, () -> ExcelImportFile.convert(file, csv, wrongFormat, null));
        assertThrows(IllegalArgumentException.class, () -> ExcelImportFile.convert(file, csv, format, "隐藏"));
    }

    @Test
    void retryFileExcludesTheAlreadyCommittedRecords() throws Exception {
        var input = Files.writeString(
                directory.resolve("failed.csv"), "id,note\r\n1,done\r\n2,\"line\nbreak\"\r\n3,\\N\r\n");
        var retry = directory.resolve("retry.csv");
        CsvImportService.writeRetry(input, retry, 1);
        try (var parser = CsvImportService.parse(retry)) {
            var rows = parser.iterator();
            assertEquals(List.of("id", "note"), CsvImportService.headers(rows));
            assertEquals(List.of("2", "line\nbreak"), rows.next().toList());
            assertEquals(List.of("3", "\\N"), rows.next().toList());
            assertFalse(rows.hasNext());
        }
    }
}
