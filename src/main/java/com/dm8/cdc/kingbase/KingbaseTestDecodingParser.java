package com.dm8.cdc.kingbase;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * 人大金仓 KingbaseES / PostgreSQL {@code test_decoding} 逻辑解码输出文本解析器。
 *
 * <p>
 * 负责将 {@code sys_logical_slot_get_changes} 返回的单行文本解析为结构化的
 * {@link DecodedChange}：
 * <ul>
 * <li>支持带双引号的大小写敏感 Schema/表名/列名（如 {@code "MySchema"."T_ORDER"}）
 * <li>支持单引号字符串内部的 {@code ''} 转义与中文字符
 * <li>支持 {@code UPDATE} 带 {@code old-key: ... new-tuple: ...}（需表开启
 * {@code REPLICA IDENTITY FULL} 以获取完整前镜像）
 * <li>自动将 {@code null} 与 {@code unchanged-toast-datum} 规范化处理
 * </ul>
 */
public final class KingbaseTestDecodingParser {

    private KingbaseTestDecodingParser() {
    }

    public static final class DecodedChange {
        public final String schema;
        public final String table;
        public final String op; // INSERT, UPDATE, DELETE
        public final Map<String, Object> before;
        public final Map<String, Object> after;

        public DecodedChange(
                String schema,
                String table,
                String op,
                Map<String, Object> before,
                Map<String, Object> after) {
            this.schema = schema;
            this.table = table;
            this.op = op;
            this.before = before;
            this.after = after;
        }
    }

    public static DecodedChange parseLine(String line) {
        if (line == null || !line.startsWith("table ")) {
            return null;
        }
        int firstColon = findUnquotedColon(line, 6);
        if (firstColon < 0)
            return null;

        String tableRef = line.substring(6, firstColon).trim();
        String[] schemaTable = splitSchemaTable(tableRef);
        if (schemaTable == null)
            return null;

        String rest = line.substring(firstColon + 1).trim();
        int opColon = rest.indexOf(':');
        if (opColon < 0)
            return null;
        String op = rest.substring(0, opColon).trim().toUpperCase();
        String body = rest.substring(opColon + 1).trim();

        switch (op) {
            case "INSERT":
                return new DecodedChange(
                        schemaTable[0], schemaTable[1], "INSERT", Collections.emptyMap(), parseColumns(body));
            case "DELETE":
                return new DecodedChange(
                        schemaTable[0], schemaTable[1], "DELETE", parseColumns(body), Collections.emptyMap());
            case "UPDATE":
                int oldKeyIdx = body.indexOf("old-key:");
                int newTupleIdx = body.indexOf("new-tuple:");
                if (oldKeyIdx >= 0 && newTupleIdx > oldKeyIdx) {
                    String oldPart = body.substring(oldKeyIdx + 8, newTupleIdx).trim();
                    String newPart = body.substring(newTupleIdx + 10).trim();
                    Map<String, Object> before = parseColumns(oldPart);
                    Map<String, Object> after = parseColumns(newPart);
                    return new DecodedChange(schemaTable[0], schemaTable[1], "UPDATE", before, after);
                } else {
                    Map<String, Object> after = parseColumns(body);
                    return new DecodedChange(schemaTable[0], schemaTable[1], "UPDATE", after, after);
                }
            default:
                return null;
        }
    }

    /** Parses space-delimited {@code colName[sql type]:value} tokens. */
    public static Map<String, Object> parseColumns(String text) {
        Map<String, Object> result = new LinkedHashMap<>();
        if (text == null || text.isBlank()) {
            return result;
        }
        int i = 0;
        int n = text.length();
        while (i < n) {
            while (i < n && Character.isWhitespace(text.charAt(i)))
                i++;
            if (i >= n)
                break;

            // Read column name (possibly double-quoted)
            String colName;
            if (text.charAt(i) == '"') {
                StringBuilder sb = new StringBuilder();
                i++;
                while (i < n) {
                    char c = text.charAt(i);
                    if (c == '"' && i + 1 < n && text.charAt(i + 1) == '"') {
                        sb.append('"');
                        i += 2;
                    } else if (c == '"') {
                        i++;
                        break;
                    } else {
                        sb.append(c);
                        i++;
                    }
                }
                colName = sb.toString();
            } else {
                int start = i;
                while (i < n && text.charAt(i) != '[')
                    i++;
                colName = text.substring(start, i).trim();
            }

            // Skip [type]:
            if (i < n && text.charAt(i) == '[') {
                int depth = 0;
                while (i < n) {
                    char c = text.charAt(i++);
                    if (c == '[')
                        depth++;
                    else if (c == ']') {
                        depth--;
                        if (depth == 0)
                            break;
                    }
                }
            }
            if (i < n && text.charAt(i) == ':') {
                i++;
            }

            // Read value (single-quoted string or unquoted token)
            if (i >= n) {
                result.put(colName, null);
                break;
            }
            Object value;
            if (text.charAt(i) == '\'') {
                StringBuilder sb = new StringBuilder();
                i++;
                while (i < n) {
                    char c = text.charAt(i);
                    if (c == '\'' && i + 1 < n && text.charAt(i + 1) == '\'') {
                        sb.append('\'');
                        i += 2;
                    } else if (c == '\'') {
                        i++;
                        break;
                    } else {
                        sb.append(c);
                        i++;
                    }
                }
                value = sb.toString();
            } else {
                int start = i;
                while (i < n && !Character.isWhitespace(text.charAt(i)))
                    i++;
                String token = text.substring(start, i);
                if ("null".equalsIgnoreCase(token) || "unchanged-toast-datum".equals(token)) {
                    value = null;
                } else {
                    value = token;
                }
            }
            result.put(colName, value);
        }
        return result;
    }

    private static int findUnquotedColon(String s, int from) {
        boolean inDouble = false;
        for (int i = from; i < s.length(); i++) {
            char c = s.charAt(i);
            if (c == '"')
                inDouble = !inDouble;
            else if (c == ':' && !inDouble)
                return i;
        }
        return -1;
    }

    private static String[] splitSchemaTable(String ref) {
        boolean inDouble = false;
        int dot = -1;
        for (int i = 0; i < ref.length(); i++) {
            char c = ref.charAt(i);
            if (c == '"')
                inDouble = !inDouble;
            else if (c == '.' && !inDouble) {
                dot = i;
                break;
            }
        }
        if (dot < 0)
            return new String[] { "public", unquote(ref) };
        return new String[] { unquote(ref.substring(0, dot)), unquote(ref.substring(dot + 1)) };
    }

    private static String unquote(String s) {
        String t = s.trim();
        if (t.startsWith("\"") && t.endsWith("\"") && t.length() >= 2) {
            return t.substring(1, t.length() - 1).replace("\"\"", "\"");
        }
        return t;
    }
}
