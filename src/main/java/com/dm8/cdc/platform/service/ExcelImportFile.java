package com.dm8.cdc.platform.service;

import java.io.FilterOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.io.OutputStreamWriter;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.List;
import java.util.zip.ZipFile;
import org.apache.commons.csv.CSVFormat;
import org.apache.commons.csv.CSVPrinter;
import org.apache.poi.hssf.usermodel.HSSFWorkbook;
import org.apache.poi.ss.usermodel.Cell;
import org.apache.poi.ss.usermodel.CellType;
import org.apache.poi.ss.usermodel.DateUtil;
import org.apache.poi.ss.usermodel.Row;
import org.apache.poi.ss.usermodel.WorkbookFactory;
import org.apache.poi.ss.util.NumberToTextConverter;
import org.apache.poi.xssf.usermodel.XSSFWorkbook;

/** Converts a single Excel worksheet to the same bounded row format used by CSV imports. */
final class ExcelImportFile {
    static final long MAX_UPLOAD_BYTES = 8L * 1024 * 1024;
    private static final int MAX_ROWS = 100_000;
    private static final int MAX_COLUMNS = 256;
    private static final int MAX_SHEETS = 64;
    private static final long MAX_EXPANDED_BYTES = 24L * 1024 * 1024;

    private ExcelImportFile() {}

    static List<String> convert(Path input, Path csv, String format, String selected) {
        try {
            if ("xlsx".equals(format)) checkArchive(input);
            try (var workbook = WorkbookFactory.create(input.toFile(), null, true)) {
                if (("xlsx".equals(format) && !(workbook instanceof XSSFWorkbook))
                        || ("xls".equals(format) && !(workbook instanceof HSSFWorkbook)))
                    throw new InvalidSheet("文件内容与 Excel 扩展名不一致");
                if (workbook.getNumberOfSheets() > MAX_SHEETS) throw new InvalidSheet("工作簿最多支持 64 张工作表");
                var sheets = new ArrayList<String>();
                for (int index = 0; index < workbook.getNumberOfSheets(); index++) {
                    if (!workbook.isSheetHidden(index) && !workbook.isSheetVeryHidden(index))
                        sheets.add(workbook.getSheetName(index));
                }
                if (sheets.isEmpty()) throw new InvalidSheet("工作簿没有可导入的工作表");
                if (selected == null) return List.copyOf(sheets);
                if (!sheets.contains(selected)) throw new InvalidSheet("请选择可见的工作表");
                var sheet = workbook.getSheet(selected);
                if (sheet.getLastRowNum() >= MAX_ROWS + 1) throw new InvalidSheet("工作表最多支持 100000 条数据");
                var header = sheet.getRow(0);
                if (header == null || header.getLastCellNum() <= 0 || header.getLastCellNum() > MAX_COLUMNS)
                    throw new InvalidSheet("第 1 行须为表头，最多支持 256 列");
                int width = header.getLastCellNum();
                try (var out = new LimitedOutput(Files.newOutputStream(csv));
                        var writer = new OutputStreamWriter(out, StandardCharsets.UTF_8);
                        var printer = new CSVPrinter(writer, CSVFormat.RFC4180)) {
                    var names = new ArrayList<String>(width);
                    for (int i = 0; i < width; i++) {
                        var cell = header.getCell(i);
                        if (cell == null || cell.getCellType() != CellType.STRING)
                            throw new InvalidSheet("Excel 表头须为非空文本");
                        names.add(cell.getStringCellValue());
                    }
                    printer.printRecord(names);
                    for (int index = 1; index <= sheet.getLastRowNum(); index++) {
                        Row row = sheet.getRow(index);
                        if (row == null) continue;
                        var fields = new ArrayList<String>(width);
                        boolean present = false;
                        for (Cell cell : row) {
                            if (cell.getCellType() == CellType.BLANK) continue;
                            if (cell.getColumnIndex() >= width)
                                throw new InvalidSheet("Excel 第 " + (index + 1) + " 行的数据超出表头范围");
                            present = true;
                        }
                        if (!present) continue;
                        for (int column = 0; column < width; column++) fields.add(value(row.getCell(column)));
                        printer.printRecord(fields);
                    }
                }
                return List.copyOf(sheets);
            }
        } catch (InvalidSheet e) {
            throw e;
        } catch (IOException | RuntimeException e) {
            throw new IllegalArgumentException("Excel 文件无效、已加密或超过解压限制");
        }
    }

    private static String value(Cell cell) {
        if (cell == null || cell.getCellType() == CellType.BLANK) return "\\N";
        return switch (cell.getCellType()) {
            case STRING -> {
                String text = cell.getStringCellValue();
                if ("\\N".equals(text))
                    throw new InvalidSheet("Excel 第 " + (cell.getRowIndex() + 1) + " 行存在保留值 \\N，请使用空单元格表示 NULL");
                yield text;
            }
            case BOOLEAN -> Boolean.toString(cell.getBooleanCellValue());
            case NUMERIC -> {
                if (DateUtil.isCellDateFormatted(cell)) {
                    var date = cell.getLocalDateTimeCellValue();
                    if (cell.getNumericCellValue() >= 0 && cell.getNumericCellValue() < 1)
                        yield date.toLocalTime().toString();
                    yield date.toLocalTime().equals(LocalTime.MIDNIGHT)
                            ? date.toLocalDate().toString()
                            : date.toString();
                }
                yield new BigDecimal(NumberToTextConverter.toText(cell.getNumericCellValue())).toPlainString();
            }
            default -> throw new InvalidSheet("Excel 第 " + (cell.getRowIndex() + 1) + " 行含公式或错误单元格，请先粘贴为值");
        };
    }

    private static void checkArchive(Path file) throws IOException {
        try (var zip = new ZipFile(file.toFile())) {
            if (zip.size() > 256) throw new IOException("Too many XLSX parts");
            long remaining = MAX_EXPANDED_BYTES;
            byte[] buffer = new byte[16384];
            for (var entries = zip.entries(); entries.hasMoreElements(); ) {
                var entry = entries.nextElement();
                if (entry.getSize() > remaining) throw new IOException("XLSX exceeds expanded size limit");
                try (var in = zip.getInputStream(entry)) {
                    for (int n; (n = in.read(buffer)) != -1; ) {
                        remaining -= n;
                        if (remaining < 0) throw new IOException("XLSX exceeds expanded size limit");
                    }
                }
            }
        }
    }

    private static final class InvalidSheet extends IllegalArgumentException {
        InvalidSheet(String message) {
            super(message);
        }
    }

    private static final class LimitedOutput extends FilterOutputStream {
        private long written;

        LimitedOutput(OutputStream destination) {
            super(destination);
        }

        @Override
        public void write(int value) throws IOException {
            if (++written > CsvImportService.MAX_UPLOAD_BYTES)
                throw new IOException("Excel converted output too large");
            out.write(value);
        }

        @Override
        public void write(byte[] values, int start, int length) throws IOException {
            written += length;
            if (written > CsvImportService.MAX_UPLOAD_BYTES) throw new IOException("Excel converted output too large");
            out.write(values, start, length);
        }
    }
}
