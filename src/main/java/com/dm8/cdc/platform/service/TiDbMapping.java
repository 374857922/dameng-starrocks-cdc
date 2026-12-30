package com.dm8.cdc.platform.service;

import com.dm8.cdc.platform.model.PlatformModels.SyncTaskConfig;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;
import java.util.zip.ZipFile;
import org.apache.commons.csv.CSVRecord;
import org.apache.poi.ss.usermodel.FillPatternType;
import org.apache.poi.ss.usermodel.IndexedColors;
import org.apache.poi.ss.usermodel.Sheet;
import org.apache.poi.ss.usermodel.Workbook;
import org.apache.poi.xssf.streaming.SXSSFWorkbook;

/** Plans TiDB projections against live metadata. Only explicit inclusion can retain a workbook field. */
public final class TiDbMapping {
    private TiDbMapping() {}

    public record Input(
            SyncTaskConfig draft,
            String stripPrefix,
            String prefix,
            String letterCase,
            boolean snakeCase,
            Map<String, String> renames,
            boolean preserveExisting,
            String tablePattern,
            String columnPattern,
            String workbook) {}

    public record Source(String table, List<String> columns, List<String> keys) {}

    public record Row(String table, String target, List<String> keys, Map<String, String> columns, List<String> issues) {}

    public record Preview(List<Row> rows, boolean valid) {}

    private static final Pattern IDENTIFIER = Pattern.compile("[A-Za-z_][A-Za-z0-9_]{0,63}");
    private static final Pattern WORD_BREAK = Pattern.compile("(?<=[a-z0-9])(?=[A-Z])|(?<=[A-Z])(?=[A-Z][a-z])");
    private static final String TABLES = "表映射";
    private static final String FIELDS = "字段映射";
    private static final List<String> TABLE_HEADERS = List.of("源表", "目标表");
    private static final List<String> FIELD_HEADERS = List.of("源表", "源字段", "主键序号", "是否同步", "目标字段");

    public static Preview plan(Input input, List<Source> sources, boolean importing) {
        if (input == null || input.draft == null || input.draft.tables == null || input.draft.tables.isEmpty())
            throw new IllegalArgumentException("请选择源表");
        var draft = input.draft;
        var metadata = metadata(draft.tables, sources);
        var tableRule = namingRule(input.tablePattern);
        var columnRule = namingRule(input.columnPattern);
        var edits = importing ? readWorkbook(input.workbook, metadata) : Map.<String, EditedTable>of();
        var rows = new ArrayList<Row>(sources.size());
        var targetCounts = new HashMap<String, Integer>();
        for (var source : sources) {
            String table = source.table;
            var issues = new ArrayList<String>();
            var edit = edits.get(table);
            String target = importing ? edit.target : targetTable(input, table);
            if (!qualified(target)) issues.add("目标表须为 库名.表名，各部分限 1 至 64 位英文字母、数字或下划线，不能以数字开头");
            else if (!tableRule.test(leaf(target))) issues.add("目标表名不符合命名规则");
            targetCounts.merge(target.toLowerCase(Locale.ROOT), 1, Integer::sum);

            boolean preserve = !importing && input.preserveExisting;
            var existing = preserve && draft.tableColumns != null ? draft.tableColumns.get(table) : null;
            boolean explicit = existing != null && !existing.isEmpty();
            if (explicit && !metadata.get(table).keySet().containsAll(existing.keySet()))
                issues.add("已有映射包含不存在的源字段，请重新生成映射");
            if (preserve && draft.tablePrimaryKeys != null && draft.tablePrimaryKeys.containsKey(table)
                    && !source.keys.equals(draft.tablePrimaryKeys.get(table)))
                issues.add("源主键与草稿不一致，请重新生成映射");

            var columns = new LinkedHashMap<String, String>();
            var names = new HashSet<String>();
            String cityTag = text(draft.cityTagColumn).trim();
            String cityName = text(draft.cityNameColumn).trim();
            if (!cityTag.isEmpty()) checkColumn(cityTag, names, columnRule, issues);
            if (!cityName.isEmpty()) checkColumn(cityName, names, columnRule, issues);
            for (String field : source.columns) {
                String name;
                if (importing) {
                    name = edit.fields.get(field);
                    if (name == null) continue;
                } else if (explicit) {
                    if (!existing.containsKey(field)) continue;
                    name = text(existing.get(field));
                } else {
                    name = targetColumn(input, field);
                }
                if (!IDENTIFIER.matcher(field).matches()) issues.add("源字段不支持投影映射：" + field);
                checkColumn(name, names, columnRule, issues);
                columns.put(field, name);
            }
            if (source.keys.isEmpty()) issues.add("未识别到源主键");
            for (var key : source.keys) {
                if (!columns.containsKey(key)) issues.add("必须保留源主键字段：" + key);
                if (key.equalsIgnoreCase(cityTag) && draft.appendCityTagToPrimaryKey)
                    issues.add("地市编码列名与源主键重复：" + key);
            }
            rows.add(new Row(table, target, source.keys, columns, issues));
        }
        for (var row : rows) {
            if (targetCounts.get(row.target.toLowerCase(Locale.ROOT)) > 1) row.issues.add("多张源表映射到同一目标表");
        }
        return new Preview(rows, rows.stream().allMatch(row -> row.issues.isEmpty()));
    }

    private static void checkColumn(String name, Set<String> names, Predicate<String> rule, List<String> issues) {
        if (!IDENTIFIER.matcher(name).matches()) issues.add("目标字段限 1 至 64 位英文字母、数字或下划线，不能以数字开头：" + name);
        else if (!rule.test(name)) issues.add("目标字段不符合命名规则：" + name);
        if (!names.add(name.toLowerCase(Locale.ROOT))) issues.add("目标字段重复：" + name);
    }

    // A key ordinal of zero identifies a non-key. Keep all columns here, including omitted ones.
    private static Map<String, Map<String, String>> metadata(List<String> tables, List<Source> sources) {
        var selected = new HashSet<>(tables);
        if (selected.size() != tables.size() || sources == null || sources.size() != tables.size())
            throw new IllegalArgumentException("选表重复或源表元数据不完整");
        var result = new HashMap<String, Map<String, String>>();
        var seen = new HashSet<String>();
        for (var source : sources) {
            if (source == null || !qualified(source.table) || !selected.contains(source.table)
                    || !seen.add(source.table.toLowerCase(Locale.ROOT)))
                throw new IllegalArgumentException("源表须为所选的不同 库名.表名，限英文字母、数字和下划线");
            if (source.columns == null || source.columns.isEmpty() || source.keys == null)
                throw new IllegalArgumentException("源表元数据不完整：" + source.table);
            var ordinals = new HashMap<String, String>();
            var fields = new HashSet<String>();
            for (String column : source.columns) {
                if (column == null || column.isBlank() || !fields.add(column.toLowerCase(Locale.ROOT)))
                    throw new IllegalArgumentException("源字段为空或重复：" + source.table);
                ordinals.put(column, "0");
            }
            int ordinal = 0;
            for (String key : source.keys) {
                if (!ordinals.replace(key, "0", Integer.toString(++ordinal)))
                    throw new IllegalArgumentException("源主键字段不存在或重复：" + source.table);
            }
            result.put(source.table, ordinals);
        }
        return result;
    }

    private static String text(String value) {
        return value == null ? "" : value;
    }

    private static String leaf(String table) {
        return table.substring(table.indexOf('.') + 1);
    }

    private static boolean qualified(String table) {
        return table != null && table.indexOf('.') > 0
                && IDENTIFIER.matcher(table.substring(0, table.indexOf('.'))).matches()
                && IDENTIFIER.matcher(leaf(table)).matches();
    }

    private static String targetTable(Input input, String table) {
        var draft = input.draft;
        String database = text(draft.targetDatabase).trim();
        if (input.preserveExisting && draft.customMappings != null) {
            String override = text(draft.customMappings.get(table)).trim();
            if (!override.isEmpty()) return override.contains(".") ? override : database + "." + override;
        }
        String name = leaf(table);
        String strip = text(input.stripPrefix);
        if (name.startsWith(strip)) name = name.substring(strip.length());
        return database + "." + text(input.prefix) + convert(input, name);
    }

    private static String targetColumn(Input input, String field) {
        if (input.renames != null && input.renames.containsKey(field)) return text(input.renames.get(field));
        return convert(input, field);
    }

    private static String convert(Input input, String name) {
        if (input.snakeCase) name = WORD_BREAK.matcher(name).replaceAll("_");
        return switch (text(input.letterCase)) {
            case "", "keep" -> name;
            case "lower" -> name.toLowerCase(Locale.ROOT);
            case "upper" -> name.toUpperCase(Locale.ROOT);
            default -> throw new IllegalArgumentException("大小写规则须为 keep、lower 或 upper");
        };
    }

    // Parse one atom at a time. Never pass user-supplied repetitions to the backtracking regex engine.
    private static final Pattern TOKEN = Pattern.compile(
            "([a-zA-Z0-9_.]|\\\\[dw]|\\[(?:[a-zA-Z0-9_](?:-[a-zA-Z0-9_])?)++\\])"
                    + "(?:([*+?])|\\{([0-9]{1,2})(?:,([0-9]{0,2}))?\\})?");
    private static final String ALPHABET = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789_";

    private record Atom(boolean[] allowed, int min, int max) {}

    static Predicate<String> namingRule(String pattern) {
        if (pattern == null || pattern.isBlank()) return name -> true;
        if (pattern.length() > 256) throw new IllegalArgumentException("命名规则不能超过 256 个字符");
        int start = pattern.startsWith("^") ? 1 : 0;
        int end = pattern.endsWith("$") ? pattern.length() - 1 : pattern.length();
        var token = TOKEN.matcher(pattern).region(start, end);
        var atoms = new ArrayList<Atom>();
        while (token.lookingAt()) {
            var allowed = new boolean[128];
            try {
                var chars = Pattern.compile(token.group(1)).matcher(ALPHABET);
                while (chars.find()) allowed[ALPHABET.charAt(chars.start())] = true;
            } catch (PatternSyntaxException e) {
                throw new IllegalArgumentException("命名规则的字符范围无效");
            }
            int min = 1, max = 1;
            if (token.group(2) != null) {
                if (!token.group(2).equals("+")) min = 0;
                if (!token.group(2).equals("?")) max = 64;
            } else if (token.group(3) != null) {
                min = Integer.parseInt(token.group(3));
                String upper = token.group(4);
                max = upper == null ? min : upper.isEmpty() ? 64 : Integer.parseInt(upper);
                if (min > max || max > 64) throw new IllegalArgumentException("命名规则重复次数须在 0 至 64 之间且下限不大于上限");
            }
            atoms.add(new Atom(allowed, min, max));
            start = token.end();
            token.region(start, end);
        }
        if (atoms.isEmpty() || start != end)
            throw new IllegalArgumentException("命名规则仅支持英文字母、数字、下划线、字符范围、.、\\d、\\w、首尾锚点及单项重复次数");
        return name -> matches(atoms, name);
    }

    // Each step tracks reachable prefix lengths. The latest possible start suffices for a contiguous run.
    private static boolean matches(List<Atom> atoms, String name) {
        if (name.length() > 64) return false;
        boolean[] previous = new boolean[name.length() + 1], next = new boolean[name.length() + 1];
        previous[0] = true;
        for (var atom : atoms) {
            int latest = -1, run = 0;
            for (int end = 0; end <= name.length(); end++) {
                if (end > 0) {
                    char ch = name.charAt(end - 1);
                    if (ch >= atom.allowed.length || !atom.allowed[ch]) run = end;
                }
                if (end >= atom.min && previous[end - atom.min]) latest = end - atom.min;
                next[end] = latest >= run && end - latest <= atom.max;
            }
            var swap = previous;
            previous = next;
            next = swap;
        }
        return previous[name.length()];
    }

    public static String export(Input input, List<Source> sources) {
        var preview = plan(input, sources, false);
        if (sources.stream().mapToLong(source -> source.columns.size()).sum() > 100_000)
            throw new IllegalArgumentException("字段映射超过 100000 行，请分批选表");
        try (var book = new SXSSFWorkbook()) {
            var tables = sheet(book, TABLES, TABLE_HEADERS, 1);
            var fields = sheet(book, FIELDS, FIELD_HEADERS, 3);
            int index = 1;
            for (int i = 0; i < sources.size(); i++) {
                var row = preview.rows.get(i);
                writeRow(tables, i + 1, row.table, row.target);
                for (String field : sources.get(i).columns) {
                    boolean included = row.columns.containsKey(field);
                    writeRow(fields, index++, row.table, field, Integer.toString(row.keys.indexOf(field) + 1),
                            included ? "是" : "否", included ? row.columns.get(field) : targetColumn(input, field));
                }
            }
            Path file = Files.createTempFile("tidb-mapping-", ".xlsx");
            try {
                try (var out = Files.newOutputStream(file)) {
                    book.write(out);
                }
                // A highly compressible export must also fit ExcelImportFile's expanded archive limit.
                try (var zip = new ZipFile(file.toFile())) {
                    if (Files.size(file) > ExcelImportFile.MAX_UPLOAD_BYTES
                            || zip.stream().mapToLong(entry -> entry.getSize()).sum() > 24L * 1024 * 1024)
                        throw new IllegalArgumentException("映射工作簿过大，请分批选表");
                }
                return Base64.getEncoder().encodeToString(Files.readAllBytes(file));
            } finally {
                Files.deleteIfExists(file);
            }
        } catch (IOException e) {
            throw new IllegalStateException("无法写入映射工作簿", e);
        }
    }

    private static Sheet sheet(Workbook book, String name, List<String> headers, int editable) {
        var sheet = book.createSheet(name);
        sheet.createFreezePane(1, 1);
        var style = book.createCellStyle();
        style.setDataFormat(book.createDataFormat().getFormat("@"));
        style.setFillForegroundColor(IndexedColors.LIGHT_YELLOW.getIndex());
        style.setFillPattern(FillPatternType.SOLID_FOREGROUND);
        for (int i = 0; i < headers.size(); i++) {
            sheet.setColumnWidth(i, (i == 2 || i == 3 ? 14 : 36) * 256);
            if (i >= editable) sheet.setDefaultColumnStyle(i, style);
        }
        writeRow(sheet, 0, headers.toArray(String[]::new));
        return sheet;
    }

    private static void writeRow(Sheet sheet, int index, String... values) {
        var row = sheet.createRow(index);
        for (int i = 0; i < values.length; i++) {
            if (values[i].length() > 32767) throw new IllegalArgumentException("映射名称超过 Excel 单元格长度上限");
            row.createCell(i).setCellValue(values[i]);
        }
    }

    // A null value means an explicit 否. An empty target on a retained field is a correctable naming error.
    private record EditedTable(String target, Map<String, String> fields) {}

    public record WorkbookSummary(
            String sourceDatabase,
            String targetDatabase,
            List<String> tables,
            List<Map<String, String>> mappings) {}

    /** 只读解析映射工作簿的「表映射」工作表，便于前端上传已有 Excel 时自动反填源表列表与目标库名。 */
    public static WorkbookSummary inspectWorkbook(String workbook) {
        if (workbook == null || workbook.isEmpty()) throw new IllegalArgumentException("请选择 XLSX 映射工作簿");
        long limit = ExcelImportFile.MAX_UPLOAD_BYTES;
        if (workbook.length() > (limit + 2) / 3 * 4) throw new IllegalArgumentException("工作簿不能超过 8 MiB");
        byte[] bytes;
        try {
            bytes = Base64.getDecoder().decode(workbook);
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("工作簿 Base64 编码无效");
        }
        if (bytes.length > limit) throw new IllegalArgumentException("工作簿不能超过 8 MiB");
        var tables = new ArrayList<String>();
        var mappings = new ArrayList<Map<String, String>>();
        var srcDbs = new java.util.LinkedHashSet<String>();
        var tgtDbs = new java.util.LinkedHashSet<String>();
        var seen = new HashSet<String>();
        try {
            Path file = Files.createTempFile("tidb-inspect-", ".xlsx");
            try {
                Files.write(file, bytes);
                readSheet(file, TABLES, TABLE_HEADERS, row -> {
                    String src = value(row, 0).trim();
                    String tgt = value(row, 1).trim();
                    if (src.isEmpty()) return;
                    if (!seen.add(src)) throw new IllegalArgumentException("表映射包含重复源表：" + src);
                    int sDot = src.indexOf('.');
                    String bare = sDot >= 0 ? src.substring(sDot + 1).trim() : src;
                    if (sDot > 0) srcDbs.add(src.substring(0, sDot).trim());
                    int tDot = tgt.indexOf('.');
                    if (tDot > 0) tgtDbs.add(tgt.substring(0, tDot).trim());
                    if (!bare.isEmpty()) tables.add(bare);
                    mappings.add(Map.of("source", src, "target", tgt));
                });
            } finally {
                Files.deleteIfExists(file);
            }
        } catch (IOException e) {
            throw new IllegalStateException("无法读取映射工作簿", e);
        }
        if (tables.isEmpty()) throw new IllegalArgumentException("表映射工作表中未找到任何源表行");
        if (tables.size() > 100) throw new IllegalArgumentException("单次最多导入 100 张表（当前 " + tables.size() + " 张）");
        String srcDb = srcDbs.size() == 1 ? srcDbs.iterator().next() : "";
        String tgtDb = tgtDbs.size() == 1 ? tgtDbs.iterator().next() : "";
        return new WorkbookSummary(srcDb, tgtDb, List.copyOf(tables), List.copyOf(mappings));
    }

    private static Map<String, EditedTable> readWorkbook(String workbook, Map<String, Map<String, String>> metadata) {
        if (workbook == null || workbook.isEmpty()) throw new IllegalArgumentException("请选择 XLSX 映射工作簿");
        long limit = ExcelImportFile.MAX_UPLOAD_BYTES;
        if (workbook.length() > (limit + 2) / 3 * 4) throw new IllegalArgumentException("工作簿不能超过 8 MiB");
        byte[] bytes;
        try {
            bytes = Base64.getDecoder().decode(workbook);
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("工作簿 Base64 编码无效");
        }
        if (bytes.length > limit) throw new IllegalArgumentException("工作簿不能超过 8 MiB");
        var edits = new HashMap<String, EditedTable>();
        try {
            Path file = Files.createTempFile("tidb-mapping-", ".xlsx");
            try {
                Files.write(file, bytes);
                readSheet(file, TABLES, TABLE_HEADERS, row -> {
                    String table = row.get(0);
                    if (!metadata.containsKey(table) || edits.containsKey(table))
                        throw new IllegalArgumentException("表映射包含未知或重复源表：" + table);
                    edits.put(table, new EditedTable(value(row, 1), new HashMap<>()));
                });
                if (edits.size() != metadata.size()) throw new IllegalArgumentException("表映射缺少源表，请重新导出");
                readSheet(file, FIELDS, FIELD_HEADERS, row -> {
                    String table = row.get(0), field = row.get(1);
                    var edit = edits.get(table);
                    if (edit == null || !metadata.get(table).containsKey(field) || edit.fields.containsKey(field))
                        throw new IllegalArgumentException("字段映射包含未知或重复源字段：" + table + "." + field);
                    if (!row.get(2).equals(metadata.get(table).get(field)))
                        throw new IllegalArgumentException("源主键已变化或主键序号被修改，请重新导出：" + table);
                    edit.fields.put(field, switch (row.get(3)) {
                        case "是" -> value(row, 4);
                        case "否" -> null;
                        default -> throw new IllegalArgumentException("是否同步须为 是 或 否：" + table + "." + field);
                    });
                });
                edits.forEach((table, edit) -> {
                    if (edit.fields.size() != metadata.get(table).size())
                        throw new IllegalArgumentException("字段映射缺少源字段，请重新导出：" + table);
                });
                return edits;
            } finally {
                Files.deleteIfExists(file);
            }
        } catch (IOException e) {
            throw new IllegalStateException("无法读取映射工作簿", e);
        }
    }

    private static String value(CSVRecord row, int column) {
        String value = row.get(column);
        return "\\N".equals(value) ? "" : value;
    }

    private static void readSheet(Path file, String sheet, List<String> headers, Consumer<CSVRecord> read)
            throws IOException {
        Path csv = Files.createTempFile("tidb-mapping-", ".csv");
        try {
            var sheets = ExcelImportFile.convert(file, csv, "xlsx", sheet);
            if (sheets.size() != 2 || !sheets.contains(TABLES) || !sheets.contains(FIELDS))
                throw new IllegalArgumentException("请使用导出的表映射和字段映射工作表");
            try (var parser = CsvImportService.parse(csv)) {
                var rows = parser.iterator();
                if (!rows.hasNext() || !headers.equals(rows.next().toList()))
                    throw new IllegalArgumentException(sheet + "表头不符，请使用导出的模板");
                rows.forEachRemaining(read);
            }
        } finally {
            Files.deleteIfExists(csv);
        }
    }
}
