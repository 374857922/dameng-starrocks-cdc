package com.dm8.cdc.platform.service;

import java.sql.*;
import java.util.*;
import java.util.stream.Collectors;

/** Generate SQL only from validated identifiers and bound values. Never execute source DDL. */
final class TiDbMirrorSql {
    static final String TIME = "sync_update_time";

    static String id(String n) {
        if (n == null || !n.matches("[A-Za-z_][A-Za-z_0-9]{0,63}")) throw new IllegalArgumentException("非法标识符: " + n);
        return "`" + n + "`";
    }

    static String table(String n) {
        var p = n.split("\\.", -1);
        if (p.length != 2) throw new IllegalArgumentException("请指定 库名.表名");
        return id(p[0]) + "." + id(p[1]);
    }

    static String cols(Collection<String> names) {
        return names.stream().map(TiDbMirrorSql::id).collect(Collectors.joining(","));
    }

    static void check(boolean ok, String message) {
        if (!ok) throw new IllegalArgumentException(message);
    }

    record Column(String type, String collation, boolean nullable, String defaultValue, String extra) {}

    record Meta(String name, Map<String, Column> fields, List<String> keys, boolean indexed, boolean unique) {
        TiDbMapping.Source source() {
            return new TiDbMapping.Source(
                    name,
                    fields.keySet().stream()
                            .filter(k -> !TIME.equalsIgnoreCase(k))
                            .toList(),
                    keys);
        }

        String ddl() {
            String sql = "ALTER TABLE " + table(name) + " ADD ";
            String result = "";
            if (!fields.containsKey(TIME))
                result = sql
                        + "COLUMN sync_update_time DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6);\n";
            else if (!validTime()) return "-- " + name + " 已有同名列但定义不符，请 DBA 核实";
            if (!indexed) result += sql + "INDEX idx_dsp_sync_time (sync_update_time," + cols(keys) + ");";
            return result;
        }

        boolean validTime() {
            Column t = fields.get(TIME);
            return t != null
                    && !t.nullable
                    && "datetime(6)".equalsIgnoreCase(t.type)
                    && "current_timestamp(6)".equalsIgnoreCase(t.defaultValue)
                    && t.extra.toLowerCase(Locale.ROOT).contains("on update current_timestamp(6)");
        }
    }

    static Meta meta(Connection c, String name) throws SQLException {
        String ref = table(name);
        Map<String, Column> fields = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        Map<String, TreeMap<Integer, String>> indexes = new HashMap<>();
        boolean unique = false;
        try (var s = c.createStatement()) {
            try (var r = s.executeQuery("SHOW CREATE TABLE " + ref)) {
                check(r.next() && r.getString(2).startsWith("CREATE TABLE"), name + " 必须为物理基表");
            }
            try (var r = s.executeQuery("SHOW FULL COLUMNS FROM " + ref)) {
                while (r.next())
                    fields.put(
                            r.getString(1),
                            new Column(
                                    r.getString(2),
                                    r.getString(3),
                                    "YES".equals(r.getString(4)),
                                    r.getString(6),
                                    r.getString(7)));
            }
            try (var r = s.executeQuery("SHOW INDEX FROM " + ref)) {
                while (r.next()) {
                    String key = r.getString(3);
                    if (r.getInt(2) == 0 && !"PRIMARY".equals(key)) unique = true;
                    if ("NO".equalsIgnoreCase(r.getString("Visible"))
                            || r.getString(8) != null
                            || r.getString(5) == null) continue;
                    indexes.computeIfAbsent(key, k -> new TreeMap<>()).put(r.getInt(4), r.getString(5));
                }
            }
        }
        var keys = List.copyOf(indexes.getOrDefault("PRIMARY", new TreeMap<>()).values());
        check(!keys.isEmpty() && !keys.stream().anyMatch(TIME::equalsIgnoreCase), name + " 需要稳定主键");
        var expected = new ArrayList<>(List.of(TIME));
        expected.addAll(keys);
        boolean indexed = indexes.values().stream()
                .anyMatch(m -> m.size() >= expected.size()
                        && new ArrayList<>(m.values())
                                .subList(0, expected.size())
                                .equals(expected));
        return new Meta(name, fields, keys, indexed, unique);
    }

    final TiDbMapping.Row row;
    final String src, dst, join;
    final List<String> targetKeys;
    final Set<String> numericKeys = new HashSet<>();
    final Map<String, String> constants;

    TiDbMirrorSql(Connection c, TiDbMapping.Row row) throws SQLException {
        this(c, row, Map.of());
    }

    TiDbMirrorSql(Connection c, TiDbMapping.Row row, Map<String, String> constants) throws SQLException {
        this.constants = new TreeMap<>(constants);
        this.row = row;
        src = table(row.table());
        dst = table(row.target());
        check(!row.table().split("\\.")[0].equalsIgnoreCase(row.target().split("\\.")[0]), "源库和目标库须不同");
        Meta a = meta(c, row.table());
        check(a.validTime() && a.indexed, a.name + " 缺少自动更新时间列或时间+主键索引");
        Meta b = meta(c, row.target());
        check(!b.unique, b.name + " 存在非主键唯一索引，禁止 UPSERT");
        targetKeys = a.keys.stream().map(row.columns()::get).toList();
        check(a.keys.equals(row.keys()) && targetKeys.equals(b.keys), "主键映射或顺序不一致");
        var mapped = new TreeSet<String>(String.CASE_INSENSITIVE_ORDER);
        var on = new ArrayList<String>();
        for (var k : a.keys) {
            var col = a.fields.get(k);
            check(
                    col.type.matches(
                            "(?i)(tinyint|smallint|mediumint|int|bigint|char|varchar)(\\(\\d+\\))?( unsigned)?"),
                    "主键仅支持整数、字符类型");
            if (col.collation == null) numericKeys.add(k);
            on.add("s." + id(k) + "=t." + id(row.columns().get(k)));
        }
        join = String.join(" AND ", on);
        for (var e : row.columns().entrySet()) {
            String x = e.getKey(), y = e.getValue();
            id(x);
            id(y);
            Column from = a.fields.get(x), to = b.fields.get(y);
            check(!TIME.equalsIgnoreCase(x) && mapped.add(y) && from != null && to != null, "字段无效或重复 " + x + " → " + y);
            check(
                    compatible(from, to)
                            && (!from.nullable || to.nullable)
                            && !to.extra.toLowerCase(Locale.ROOT).contains(" generated"),
                    "字段类型、排序规则或非空约束不兼容 " + x + " → " + y);
        }
        for (var e : constants.entrySet()) {
            var f = b.fields.get(e.getKey());
            id(e.getKey());
            check(
                    mapped.add(e.getKey())
                            && f != null
                            && f.type.startsWith("varchar(")
                            && e.getValue() != null
                            && e.getValue().length() <= width(f.type)
                            && !f.extra.toLowerCase(Locale.ROOT).contains(" generated"),
                    "固定值需要独立的 VARCHAR 目标列 " + e.getKey());
        }
        for (var e : b.fields.entrySet()) {
            var f = e.getValue();
            check(
                    mapped.contains(e.getKey())
                            || f.nullable
                            || f.defaultValue != null
                            || f.extra.contains("GENERATED")
                            || f.extra.contains("auto_increment"),
                    "未映射必填字段 " + e.getKey());
        }
    }

    private static boolean compatible(Column a, Column b) {
        if (!Objects.equals(a.collation, b.collation)) return false;
        if (a.type.equalsIgnoreCase(b.type)) return true;
        if (a.type.startsWith("varchar(") && b.type.startsWith("varchar(")) return width(a.type) <= width(b.type);
        return false;
    }

    private static int width(String t) {
        return Integer.parseInt(t.substring(t.indexOf('(') + 1, t.indexOf(')')));
    }

    record Query(String sql, List<Object> params) {
        PreparedStatement bind(Connection c) throws SQLException {
            var p = c.prepareStatement(sql);
            for (int i = 0; i < params.size(); i++) p.setObject(i + 1, params.get(i));
            return p;
        }
    }
    // Lexicographic bounds expanded for TiDB composite range scans.
    static String bound(List<String> keys, List<?> values, boolean upper, List<Object> args) {
        var terms = new ArrayList<String>();
        for (int i = 0; i < keys.size(); i++) {
            var parts = new ArrayList<String>();
            for (int j = 0; j < i; j++) {
                parts.add(id(keys.get(j)) + "=?");
                args.add(values.get(j));
            }
            parts.add(id(keys.get(i)) + (upper ? (i == keys.size() - 1 ? "<=?" : "<?") : ">?"));
            args.add(values.get(i));
            terms.add("(" + String.join(" AND ", parts) + ")");
        }
        return "(" + String.join(" OR ", terms) + ")";
    }

    List<String> order(boolean full) {
        var k = new ArrayList<String>();
        if (!full) k.add(TIME);
        k.addAll(row.keys());
        return k;
    }

    private List<Object> typed(List<String> keys, List<String> values) {
        var result = new ArrayList<Object>();
        for (int i = 0; i < keys.size(); i++) {
            String v = values.get(i);
            result.add(numericKeys.contains(keys.get(i)) && !v.equals("?") ? new java.math.BigDecimal(v) : v);
        }
        return result;
    }

    Query query(String lower, String upper, List<String> after, List<String> end, int size) {
        var keys = order(lower == null);
        var args = new ArrayList<Object>();
        String where = " WHERE 1=1";
        if (lower != null) {
            where += " AND sync_update_time>=? AND sync_update_time<?";
            args.add(lower);
            args.add(upper);
        }
        if (after != null) where += " AND " + bound(keys, typed(keys, after), false, args);
        if (end != null) where += " AND " + bound(keys, typed(keys, end), true, args);
        if (end == null)
            return new Query(
                    "SELECT " + cols(keys) + " FROM " + src + where + " ORDER BY " + cols(keys) + " LIMIT " + size,
                    args);
        var m = row.columns();
        var targets = new ArrayList<>(m.values());
        targets.addAll(constants.keySet());
        args.addAll(0, constants.values());
        String updates = targets.stream()
                .filter(k -> !targetKeys.contains(k))
                .map(k -> id(k) + "=VALUES(" + id(k) + ")")
                .collect(Collectors.joining(","));
        if (updates.isEmpty()) updates = id(targetKeys.get(0)) + "=VALUES(" + id(targetKeys.get(0)) + ")";
        return new Query(
                "INSERT INTO " + dst + " (" + cols(targets) + ") SELECT " + cols(m.keySet())
                        + ",?".repeat(constants.size()) + " FROM " + src + where + " ON DUPLICATE KEY UPDATE "
                        + updates,
                args);
    }

    record Page(List<String> end, int count, int affected) {}

    Page page(Connection c, String low, String high, List<String> cursor, int size) throws SQLException {
        c.setAutoCommit(false);
        try {
            List<String> end = null;
            int count = 0, affected = 0;
            int keyCount = order(low == null).size();
            try (var p = query(low, high, cursor, null, size).bind(c);
                    var r = p.executeQuery()) {
                while (r.next()) {
                    count++;
                    end = new ArrayList<>();
                    for (int i = 1; i <= keyCount; i++) end.add(r.getString(i));
                }
            }
            if (end != null)
                try (var p = query(low, high, cursor, end, size).bind(c)) {
                    affected = p.executeUpdate();
                }
            c.commit();
            return new Page(end, count, affected);
        } catch (SQLException | RuntimeException ex) {
            c.rollback();
            throw ex;
        } finally {
            c.setAutoCommit(true);
        }
    }

    long scalar(Connection c, String sql) throws SQLException {
        try (var s = c.createStatement();
                var r = s.executeQuery(sql)) {
            r.next();
            return r.getLong(1);
        }
    }

    // Bound each comparison by the next 10,000 primary keys. Only boundary and mismatch keys
    // cross the wire. Never apply the deletion threshold until the whole scan has succeeded.
    private long compare(Connection c, boolean reversed, List<List<String>> candidates) throws SQLException {
        String base = reversed ? dst : src;
        List<String> keys = reversed ? targetKeys : row.keys();
        String alias = reversed ? "t" : "s";
        String mismatch;
        if (reversed) {
            mismatch = "NOT EXISTS (SELECT 1 FROM " + src + " s WHERE " + join + ")";
        } else {
            var predicates = new ArrayList<String>();
            predicates.add("t." + id(targetKeys.get(0)) + " IS NULL");
            row.columns().forEach((x, y) -> predicates.add("NOT (BINARY s." + id(x) + " <=> BINARY t." + id(y) + ")"));
            constants.keySet().forEach(k -> predicates.add("NOT (BINARY t." + id(k) + " <=> BINARY ?)"));
            mismatch = String.join(" OR ", predicates);
        }
        List<String> after = null;
        long differences = 0;
        do {
            if (Thread.currentThread().isInterrupted()) throw new SQLException("interrupted");
            var args = new ArrayList<Object>();
            String range = after == null ? "1=1" : bound(keys, typed(row.keys(), after), false, args);
            String boundary = "SELECT " + cols(keys) + " FROM " + base + " WHERE " + range + " ORDER BY " + cols(keys)
                    + " LIMIT 9999,1";
            List<String> last = null;
            try (var p = new Query(boundary, args).bind(c);
                    var rs = p.executeQuery()) {
                if (rs.next()) {
                    last = new ArrayList<>();
                    for (int i = 1; i <= keys.size(); i++) last.add(rs.getString(i));
                }
            }
            if (last != null) range += " AND " + bound(keys, typed(row.keys(), last), true, args);
            String columns = reversed ? cols(keys) : cols(row.columns().keySet());
            String from = " FROM (SELECT " + columns + " FROM " + base + " WHERE " + range + ") " + alias;
            if (!reversed) {
                from += " LEFT JOIN " + dst + " t ON " + join;
                args.addAll(constants.values());
            }
            boolean collect = reversed && candidates != null;
            String q = "SELECT " + (collect ? cols(keys) : "COUNT(*)") + from + " WHERE " + mismatch;
            try (var p = new Query(q, args).bind(c);
                    var rs = p.executeQuery()) {
                while (rs.next()) {
                    if (collect) {
                        differences++;
                        if (candidates.size() < 1000) {
                            var key = new ArrayList<String>();
                            for (int i = 1; i <= keys.size(); i++) key.add(rs.getString(i));
                            candidates.add(key);
                        }
                    } else differences += rs.getLong(1);
                }
            }
            after = last;
        } while (after != null);
        return differences;
    }

    long drift(Connection c) throws SQLException {
        return compare(c, false, null);
    }

    record Reconciliation(long missing, int deleted, List<List<String>> candidates, boolean blocked) {}

    Reconciliation reconcile(Connection c, List<List<String>> previous, boolean delete) throws SQLException {
        String absent = " NOT EXISTS (SELECT 1 FROM " + src + " s WHERE " + join + ")";
        var candidates = new ArrayList<List<String>>();
        long missing = compare(c, true, delete ? candidates : null);
        if (!delete || missing == 0) return new Reconciliation(missing, 0, List.of(), false);
        long total = scalar(c, "SELECT COUNT(*) FROM " + dst);
        if (missing > 1000 || missing > total / 10 || scalar(c, "SELECT EXISTS(SELECT 1 FROM " + src + ")") == 0)
            return new Reconciliation(missing, 0, List.of(), true);
        var confirmed = new HashSet<>(previous);
        int deleted = 0;
        String filter = targetKeys.stream().map(k -> "t." + id(k) + "=?").collect(Collectors.joining(" AND "));
        c.setAutoCommit(false);
        try (var p = c.prepareStatement("DELETE t FROM " + dst + " t WHERE " + filter + " AND" + absent
                + " AND EXISTS (SELECT 1 FROM " + src + ")")) {
            for (var key : candidates)
                if (confirmed.contains(key)) {
                    var typedKey = typed(row.keys(), key);
                    for (int i = 0; i < key.size(); i++) p.setObject(i + 1, typedKey.get(i));
                    deleted += p.executeUpdate();
                }
            c.commit();
        } catch (SQLException | RuntimeException e) {
            c.rollback();
            throw e;
        } finally {
            c.setAutoCommit(true);
        }
        candidates.removeIf(confirmed::contains);
        return new Reconciliation(missing, deleted, candidates, false);
    }
}
