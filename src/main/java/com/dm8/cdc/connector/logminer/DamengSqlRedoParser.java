package com.dm8.cdc.connector.logminer;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * 达梦 8 LogMiner {@code SQL_REDO} 词法与结构解析器（支持 INSERT / UPDATE / DELETE）。
 *
 * <p>【解析规则说明（需达梦开启 {@code RLOG_APPEND_LOGIC = 2}）】
 * <ul>
 *   <li><b>INSERT</b>：{@code INSERT INTO "OWNER"."TABLE"("C1","C2") VALUES(1, 'Alice''s', DATE'2026-11-27', TIMESTAMP'...', NULL)}
 *       -> 解析列名列表与值列表一一对应，生成 {@code afterValues}。
 *   <li><b>UPDATE</b>：{@code UPDATE "OWNER"."TABLE" SET "C2"='Bob' WHERE "C1"=1 AND "C2"='Alice''s' AND "C3" IS NULL}
 *       -> {@code WHERE} 子句包含完整前镜像 {@code beforeValues}，在其基础上叠加 {@code SET} 子句得到完整后镜像 {@code afterValues}。
 *   <li><b>DELETE</b>：{@code DELETE FROM "OWNER"."TABLE" WHERE "C1"=1 AND ...}
 *       -> {@code WHERE} 子句生成前镜像 {@code beforeValues}，供下游主键删除。
 * </ul>
 * <p>支持单引号转义 {@code ''}、中文 UTF-8、{@code NULL}/{@code IS NULL}、{@code DATE'...'}、{@code TIMESTAMP'...'}、
 * {@code TO_DATE}/{@code TO_TIMESTAMP}、{@code HEXTORAW}/{@code 0x...} 及 {@code EMPTY_CLOB/BLOB}。
 */
@Deprecated
public final class DamengSqlRedoParser {

    private DamengSqlRedoParser() {}

    public static final class ParsedDml {
        private final Map<String, Object> beforeValues;
        private final Map<String, Object> afterValues;

        public ParsedDml(Map<String, Object> beforeValues, Map<String, Object> afterValues) {
            this.beforeValues = beforeValues;
            this.afterValues = afterValues;
        }

        public Map<String, Object> getBeforeValues() {
            return beforeValues;
        }

        public Map<String, Object> getAfterValues() {
            return afterValues;
        }
    }

    public static ParsedDml parseInsert(String sql) {
        if (sql == null || sql.isBlank()) {
            throw new IllegalArgumentException("Empty INSERT SQL_REDO");
        }
        String trimmed = stripTrailingSemicolon(sql.trim());
        int openCols = findUnquotedChar(trimmed, '(', 0);
        if (openCols < 0) {
            throw new IllegalArgumentException("Cannot find column list in INSERT: " + sql);
        }
        int closeCols = findMatchingParen(trimmed, openCols);
        String colsPart = trimmed.substring(openCols + 1, closeCols);
        List<String> columns = parseIdentifierList(colsPart);

        int valuesIdx = findKeywordIgnoreCase(trimmed, "VALUES", closeCols + 1);
        if (valuesIdx < 0) {
            throw new IllegalArgumentException("Cannot find VALUES clause in INSERT: " + sql);
        }
        int openVals = findUnquotedChar(trimmed, '(', valuesIdx + 6);
        int closeVals = findMatchingParen(trimmed, openVals);
        String valsPart = trimmed.substring(openVals + 1, closeVals);
        List<Object> values = parseValueList(valsPart);

        if (columns.size() != values.size()) {
            throw new IllegalArgumentException(
                    String.format(
                            "Column count (%d) != value count (%d) in INSERT: %s",
                            columns.size(), values.size(), sql));
        }

        Map<String, Object> after = new LinkedHashMap<>();
        for (int i = 0; i < columns.size(); i++) {
            after.put(columns.get(i), values.get(i));
        }
        return new ParsedDml(Collections.emptyMap(), after);
    }

    public static ParsedDml parseUpdate(String sql) {
        if (sql == null || sql.isBlank()) {
            throw new IllegalArgumentException("Empty UPDATE SQL_REDO");
        }
        String trimmed = stripTrailingSemicolon(sql.trim());
        int setIdx = findKeywordIgnoreCase(trimmed, "SET", 0);
        if (setIdx < 0) {
            throw new IllegalArgumentException("Cannot find SET clause in UPDATE: " + sql);
        }
        int whereIdx = findKeywordIgnoreCase(trimmed, "WHERE", setIdx + 3);
        String setClause =
                whereIdx >= 0
                        ? trimmed.substring(setIdx + 3, whereIdx).trim()
                        : trimmed.substring(setIdx + 3).trim();
        String whereClause = whereIdx >= 0 ? trimmed.substring(whereIdx + 5).trim() : "";

        Map<String, Object> before =
                whereClause.isEmpty() ? new LinkedHashMap<>() : parseWhereAssignments(whereClause);
        Map<String, Object> setValues = parseSetAssignments(setClause);

        Map<String, Object> after = new LinkedHashMap<>(before);
        after.putAll(setValues);
        return new ParsedDml(before, after);
    }

    public static ParsedDml parseDelete(String sql) {
        if (sql == null || sql.isBlank()) {
            throw new IllegalArgumentException("Empty DELETE SQL_REDO");
        }
        String trimmed = stripTrailingSemicolon(sql.trim());
        int whereIdx = findKeywordIgnoreCase(trimmed, "WHERE", 0);
        if (whereIdx < 0) {
            return new ParsedDml(Collections.emptyMap(), Collections.emptyMap());
        }
        String whereClause = trimmed.substring(whereIdx + 5).trim();
        Map<String, Object> before = parseWhereAssignments(whereClause);
        return new ParsedDml(before, Collections.emptyMap());
    }

    private static List<String> parseIdentifierList(String colsPart) {
        List<String> parts = splitTopLevelByComma(colsPart);
        List<String> cols = new ArrayList<>(parts.size());
        for (String p : parts) {
            cols.add(unquoteIdentifier(p.trim()));
        }
        return cols;
    }

    private static List<Object> parseValueList(String valsPart) {
        List<String> parts = splitTopLevelByComma(valsPart);
        List<Object> vals = new ArrayList<>(parts.size());
        for (String p : parts) {
            vals.add(parseLiteralExpression(p.trim()));
        }
        return vals;
    }

    private static Map<String, Object> parseSetAssignments(String setClause) {
        Map<String, Object> map = new LinkedHashMap<>();
        List<String> parts = splitTopLevelByComma(setClause);
        for (String part : parts) {
            parseSingleEquality(part.trim(), map);
        }
        return map;
    }

    private static Map<String, Object> parseWhereAssignments(String whereClause) {
        Map<String, Object> map = new LinkedHashMap<>();
        List<String> parts = splitTopLevelByAnd(whereClause);
        for (String part : parts) {
            String p = part.trim();
            if (p.isEmpty()) {
                continue;
            }
            // Strip wrapping parentheses if any
            while (p.startsWith("(") && p.endsWith(")") && findMatchingParen(p, 0) == p.length() - 1) {
                p = p.substring(1, p.length() - 1).trim();
            }
            parseSingleEquality(p, map);
        }
        return map;
    }

    private static void parseSingleEquality(String expr, Map<String, Object> target) {
        if (expr.isEmpty()) {
            return;
        }
        int eqIdx = findUnquotedChar(expr, '=', 0);
        if (eqIdx > 0) {
            String colName = unquoteIdentifier(expr.substring(0, eqIdx).trim());
            String valExpr = expr.substring(eqIdx + 1).trim();
            target.put(colName, parseLiteralExpression(valExpr));
            return;
        }
        // Handle: "COL" IS NULL
        int isIdx = findKeywordIgnoreCase(expr, "IS", 0);
        if (isIdx > 0) {
            String colName = unquoteIdentifier(expr.substring(0, isIdx).trim());
            String rest = expr.substring(isIdx + 2).trim().toUpperCase(Locale.ROOT);
            if ("NULL".equals(rest)) {
                target.put(colName, null);
            }
        }
    }

    /** Parses a Dameng 8 SQL_REDO literal expression into a Java value. */
    public static Object parseLiteralExpression(String raw) {
        if (raw == null) {
            return null;
        }
        String s = raw.trim();
        if (s.isEmpty() || "NULL".equalsIgnoreCase(s)) {
            return null;
        }
        // Single-quoted string: 'Alice''s'
        if (s.startsWith("'") && s.endsWith("'") && s.length() >= 2) {
            return unquoteSqlString(s);
        }
        // Typed temporal literals from DM8 LogMiner:
        // DATE'2026-11-27', TIME'12:30:00', TIMESTAMP'2026-11-27 15:30:00.123456'
        String upper = s.toUpperCase(Locale.ROOT);
        if (upper.startsWith("TIMESTAMP")) {
            String inner = extractQuotedOrParenString(s.substring("TIMESTAMP".length()).trim());
            if (inner != null) {
                return inner;
            }
        }
        if (upper.startsWith("DATETIME")) {
            String inner = extractQuotedOrParenString(s.substring("DATETIME".length()).trim());
            if (inner != null) {
                return inner;
            }
        }
        if (upper.startsWith("DATE")) {
            String inner = extractQuotedOrParenString(s.substring("DATE".length()).trim());
            if (inner != null) {
                return inner;
            }
        }
        if (upper.startsWith("TIME")) {
            String inner = extractQuotedOrParenString(s.substring("TIME".length()).trim());
            if (inner != null) {
                return inner;
            }
        }
        // TO_TIMESTAMP('...', '...') / TO_DATE('...', '...')
        if (upper.startsWith("TO_TIMESTAMP(") || upper.startsWith("TO_DATE(")) {
            int open = s.indexOf('(');
            int close = findMatchingParen(s, open);
            List<String> args = splitTopLevelByComma(s.substring(open + 1, close));
            if (!args.isEmpty()) {
                return parseLiteralExpression(args.get(0));
            }
        }
        // HEXTORAW('ABCD') or 0xABCD
        if (upper.startsWith("HEXTORAW(") && s.endsWith(")")) {
            String inner = s.substring(9, s.length() - 1).trim();
            Object v = parseLiteralExpression(inner);
            return v == null ? null : hexToBytes(v.toString());
        }
        if (upper.startsWith("0X")) {
            return hexToBytes(s.substring(2));
        }
        if (upper.startsWith("EMPTY_CLOB(")) {
            return "";
        }
        if (upper.startsWith("EMPTY_BLOB(")) {
            return new byte[0];
        }
        if ("TRUE".equals(upper)) {
            return Boolean.TRUE;
        }
        if ("FALSE".equals(upper)) {
            return Boolean.FALSE;
        }
        // Numeric literal
        try {
            return new BigDecimal(s);
        } catch (NumberFormatException ignored) {
            return s;
        }
    }

    private static String extractQuotedOrParenString(String rest) {
        if (rest.startsWith("'") && rest.endsWith("'") && rest.length() >= 2) {
            return unquoteSqlString(rest);
        }
        if (rest.startsWith("(") && rest.endsWith(")")) {
            String inner = rest.substring(1, rest.length() - 1).trim();
            if (inner.startsWith("'") && inner.endsWith("'") && inner.length() >= 2) {
                return unquoteSqlString(inner);
            }
        }
        return null;
    }

    private static String unquoteSqlString(String quoted) {
        String inner = quoted.substring(1, quoted.length() - 1);
        return inner.replace("''", "'");
    }

    private static String unquoteIdentifier(String ident) {
        String s = ident.trim();
        if (s.startsWith("\"") && s.endsWith("\"") && s.length() >= 2) {
            return s.substring(1, s.length() - 1).replace("\"\"", "\"");
        }
        return s;
    }

    private static String stripTrailingSemicolon(String s) {
        if (s.endsWith(";")) {
            return s.substring(0, s.length() - 1).trim();
        }
        return s;
    }

    private static byte[] hexToBytes(String hex) {
        String clean = hex.trim();
        if (clean.length() % 2 != 0) {
            clean = "0" + clean;
        }
        byte[] out = new byte[clean.length() / 2];
        for (int i = 0; i < out.length; i++) {
            out[i] = (byte) Integer.parseInt(clean.substring(2 * i, 2 * i + 2), 16);
        }
        return out;
    }

    private static List<String> splitTopLevelByComma(String s) {
        List<String> parts = new ArrayList<>();
        boolean inSingle = false;
        boolean inDouble = false;
        int depth = 0;
        int start = 0;
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            if (c == '\'' && !inDouble) {
                if (inSingle && i + 1 < s.length() && s.charAt(i + 1) == '\'') {
                    i++;
                } else {
                    inSingle = !inSingle;
                }
            } else if (c == '"' && !inSingle) {
                if (inDouble && i + 1 < s.length() && s.charAt(i + 1) == '"') {
                    i++;
                } else {
                    inDouble = !inDouble;
                }
            } else if (!inSingle && !inDouble) {
                if (c == '(') {
                    depth++;
                } else if (c == ')') {
                    depth--;
                } else if (c == ',' && depth == 0) {
                    parts.add(s.substring(start, i));
                    start = i + 1;
                }
            }
        }
        parts.add(s.substring(start));
        return parts;
    }

    private static List<String> splitTopLevelByAnd(String s) {
        List<String> parts = new ArrayList<>();
        boolean inSingle = false;
        boolean inDouble = false;
        int depth = 0;
        int start = 0;
        int len = s.length();
        for (int i = 0; i < len; i++) {
            char c = s.charAt(i);
            if (c == '\'' && !inDouble) {
                if (inSingle && i + 1 < len && s.charAt(i + 1) == '\'') {
                    i++;
                } else {
                    inSingle = !inSingle;
                }
            } else if (c == '"' && !inSingle) {
                if (inDouble && i + 1 < len && s.charAt(i + 1) == '"') {
                    i++;
                } else {
                    inDouble = !inDouble;
                }
            } else if (!inSingle && !inDouble) {
                if (c == '(') {
                    depth++;
                } else if (c == ')') {
                    depth--;
                } else if (depth == 0 && matchesWordAt(s, i, "AND")) {
                    parts.add(s.substring(start, i));
                    i += 2;
                    start = i + 1;
                }
            }
        }
        parts.add(s.substring(start));
        return parts;
    }

    private static int findUnquotedChar(String s, char target, int fromIdx) {
        boolean inSingle = false;
        boolean inDouble = false;
        int depth = 0;
        for (int i = fromIdx; i < s.length(); i++) {
            char c = s.charAt(i);
            if (c == '\'' && !inDouble) {
                if (inSingle && i + 1 < s.length() && s.charAt(i + 1) == '\'') {
                    i++;
                } else {
                    inSingle = !inSingle;
                }
            } else if (c == '"' && !inSingle) {
                if (inDouble && i + 1 < s.length() && s.charAt(i + 1) == '"') {
                    i++;
                } else {
                    inDouble = !inDouble;
                }
            } else if (!inSingle && !inDouble) {
                if (c == target && depth == 0) {
                    return i;
                }
                if (c == '(') {
                    depth++;
                } else if (c == ')') {
                    depth--;
                }
            }
        }
        return -1;
    }

    private static int findMatchingParen(String s, int openIdx) {
        boolean inSingle = false;
        boolean inDouble = false;
        int depth = 0;
        for (int i = openIdx; i < s.length(); i++) {
            char c = s.charAt(i);
            if (c == '\'' && !inDouble) {
                if (inSingle && i + 1 < s.length() && s.charAt(i + 1) == '\'') {
                    i++;
                } else {
                    inSingle = !inSingle;
                }
            } else if (c == '"' && !inSingle) {
                if (inDouble && i + 1 < s.length() && s.charAt(i + 1) == '"') {
                    i++;
                } else {
                    inDouble = !inDouble;
                }
            } else if (!inSingle && !inDouble) {
                if (c == '(') {
                    depth++;
                } else if (c == ')') {
                    depth--;
                    if (depth == 0) {
                        return i;
                    }
                }
            }
        }
        throw new IllegalArgumentException("Unmatched '(' at index " + openIdx + " in: " + s);
    }

    private static int findKeywordIgnoreCase(String s, String keyword, int fromIdx) {
        boolean inSingle = false;
        boolean inDouble = false;
        int depth = 0;
        for (int i = fromIdx; i < s.length(); i++) {
            char c = s.charAt(i);
            if (c == '\'' && !inDouble) {
                if (inSingle && i + 1 < s.length() && s.charAt(i + 1) == '\'') {
                    i++;
                } else {
                    inSingle = !inSingle;
                }
            } else if (c == '"' && !inSingle) {
                if (inDouble && i + 1 < s.length() && s.charAt(i + 1) == '"') {
                    i++;
                } else {
                    inDouble = !inDouble;
                }
            } else if (!inSingle && !inDouble) {
                if (c == '(') {
                    depth++;
                } else if (c == ')') {
                    depth--;
                } else if (depth == 0 && matchesWordAt(s, i, keyword)) {
                    return i;
                }
            }
        }
        return -1;
    }

    private static boolean matchesWordAt(String s, int idx, String keyword) {
        int kwLen = keyword.length();
        if (idx + kwLen > s.length()) {
            return false;
        }
        if (!s.regionMatches(true, idx, keyword, 0, kwLen)) {
            return false;
        }
        boolean beforeOk = idx == 0 || !isIdentChar(s.charAt(idx - 1));
        boolean afterOk = idx + kwLen == s.length() || !isIdentChar(s.charAt(idx + kwLen));
        return beforeOk && afterOk;
    }

    private static boolean isIdentChar(char c) {
        return Character.isLetterOrDigit(c) || c == '_' || c == '$';
    }
}
