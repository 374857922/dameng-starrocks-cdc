package com.dm8.cdc.platform.service;

import java.math.BigDecimal;
import java.util.*;
import java.util.regex.*;

/**
 * Deliberately small SELECT grammar. No raw SQL is passed through: identifiers are quoted,
 * literals become bind parameters, and functions, comments, subqueries, locking and DML
 * are outside the grammar. The result must match the configured base table layout.
 */
final class JdbcBatchQuery {
    record Plan(String sql, List<Object> parameters, Set<String> baseColumns, boolean baseStar, Set<String> relations) {
        boolean preservesKeys(List<String> keys) {
            return baseStar || baseColumns.containsAll(keys);
        }
    }

    private record Ref(String qualifier, String column) {
        String sql() {
            return qualifier == null ? quote(column) : quote(qualifier) + "." + quote(column);
        }
    }

    private record Projection(Ref ref, String alias, boolean star) {
        String sql() {
            return star
                    ? (ref.qualifier() == null ? "*" : quote(ref.qualifier()) + ".*")
                    : ref.sql() + (alias == null ? "" : " AS " + quote(alias));
        }
    }

    private record Relation(String database, String table, String alias) {
        String qualifier() {
            return alias == null ? table : alias;
        }

        String sql() {
            return quote(database) + "." + quote(table) + (alias == null ? "" : " AS " + quote(alias));
        }
    }

    private static final Pattern TOKEN = Pattern.compile(
            "\\s+|[A-Za-z_][A-Za-z0-9_]*|`[A-Za-z_][A-Za-z0-9_]*`|-?[0-9]+(?:\\.[0-9]+)?|'(?:[^'\\\\\\r\\n]|'')*'|<=|>=|<>|!=|[.,*=<>]");
    private static final Pattern IDENT = Pattern.compile("[A-Za-z_][A-Za-z0-9_]{0,63}");
    private final List<String> tokens = new ArrayList<>();
    private final List<Object> params = new ArrayList<>();
    private final String database, table;
    private final Set<String> aliases = new HashSet<>();
    private final Set<String> relations = new HashSet<>();
    private int pos;

    private JdbcBatchQuery(String sql, String database, String table) {
        if (sql == null || sql.isBlank() || sql.length() > 8192) throw bad();
        this.database = database;
        this.table = table;
        var matcher = TOKEN.matcher(sql);
        int at = 0;
        while (at < sql.length()) {
            matcher.region(at, sql.length());
            if (!matcher.lookingAt()) throw bad();
            String token = matcher.group();
            if (!token.isBlank()) tokens.add(token);
            if (tokens.size() > 512) throw bad();
            at = matcher.end();
        }
    }

    static Plan parse(String sql, String database, String table) {
        return new JdbcBatchQuery(sql, database, table).parse();
    }

    private Plan parse() {
        expect("SELECT");
        List<Projection> projections = new ArrayList<>();
        do {
            if (take("*")) projections.add(new Projection(new Ref(null, null), null, true));
            else {
                String first = name();
                if (take(".")) {
                    if (take("*")) projections.add(new Projection(new Ref(first, null), null, true));
                    else projections.add(new Projection(new Ref(first, name()), take("AS") ? name() : null, false));
                } else projections.add(new Projection(new Ref(null, first), take("AS") ? name() : null, false));
            }
        } while (take(","));
        if (projections.size() > 128) throw bad();
        expect("FROM");
        Relation base = relation();
        if (!table.equals(base.table())) throw new IllegalArgumentException("自定义 SQL 首张表必须为配置源表");
        StringBuilder from = new StringBuilder(base.sql());
        int joins = 0;
        while (peek("JOIN") || peek("INNER") || peek("LEFT")) {
            if (++joins > 4) throw bad();
            String type = take("LEFT") ? " LEFT JOIN " : take("INNER") ? " INNER JOIN " : " INNER JOIN ";
            expect("JOIN");
            from.append(type).append(relation().sql());
            expect("ON");
            from.append(" ON ").append(predicates(true));
        }
        String where = take("WHERE") ? " WHERE " + predicates(false) : "";
        if (pos != tokens.size()) throw bad();
        Set<String> baseColumns = new HashSet<>();
        boolean star = false;
        for (Projection p : projections) {
            Ref ref = p.ref();
            if (ref.qualifier() != null && !aliases.contains(ref.qualifier())) throw bad();
            if (joins > 0 && ref.qualifier() == null) throw new IllegalArgumentException("JOIN 查询的投影必须限定表别名");
            boolean fromBase = ref.qualifier() == null || base.qualifier().equals(ref.qualifier());
            if (p.star()) {
                if (!fromBase || projections.size() != 1) throw bad();
                star = true;
            } else if (fromBase && (p.alias() == null || p.alias().equals(ref.column()))) baseColumns.add(ref.column());
        }
        String sql = "SELECT "
                + String.join(",", projections.stream().map(Projection::sql).toList()) + " FROM " + from + where;
        return new Plan(sql, List.copyOf(params), Set.copyOf(baseColumns), star, Set.copyOf(relations));
    }

    private Relation relation() {
        String first = name(), db = database, t = first;
        if (take(".")) {
            db = first;
            t = name();
        }
        if (!database.equals(db)) throw new IllegalArgumentException("自定义 SQL 仅允许当前数据源数据库");
        String alias = take("AS") ? name() : null;
        var relation = new Relation(db, t, alias);
        if (!aliases.add(relation.qualifier())) throw bad();
        relations.add(t);
        return relation;
    }

    private String predicates(boolean join) {
        List<String> terms = new ArrayList<>();
        do {
            if (terms.size() >= 32) throw bad();
            Ref left = ref();
            if (take("IS")) {
                if (join) throw bad();
                boolean not = take("NOT");
                expect("NULL");
                terms.add(left.sql() + (not ? " IS NOT NULL" : " IS NULL"));
            } else {
                String op = next();
                if (!Set.of("=", "<>", "!=", "<", ">", "<=", ">=").contains(op)) throw bad();
                if (join && !op.equals("=")) throw bad();
                String right;
                String token = current();
                if (!join && token != null && token.startsWith("'")) {
                    next();
                    params.add(token.substring(1, token.length() - 1).replace("''", "'"));
                    right = "?";
                } else if (!join && token != null && token.matches("-?[0-9]+(?:\\.[0-9]+)?")) {
                    next();
                    if (token.length() > 64) throw bad();
                    params.add(new BigDecimal(token));
                    right = "?";
                } else right = ref().sql();
                terms.add(left.sql() + " " + op + " " + right);
            }
        } while (take("AND"));
        return String.join(" AND ", terms);
    }

    private Ref ref() {
        String first = name();
        if (take(".")) {
            if (!aliases.contains(first)) throw bad();
            return new Ref(first, name());
        }
        if (aliases.size() > 1) throw new IllegalArgumentException("JOIN 条件必须限定表别名");
        return new Ref(null, first);
    }

    private String name() {
        String token = next();
        if (token.startsWith("`")) token = token.substring(1, token.length() - 1);
        if (!IDENT.matcher(token).matches()) throw bad();
        return token;
    }

    private String current() {
        return pos < tokens.size() ? tokens.get(pos) : null;
    }

    private boolean peek(String value) {
        return value.equalsIgnoreCase(current());
    }

    private boolean take(String value) {
        if (!peek(value)) return false;
        pos++;
        return true;
    }

    private String next() {
        String t = current();
        if (t == null) throw bad();
        pos++;
        return t;
    }

    private void expect(String value) {
        if (!take(value)) throw bad();
    }

    private static String quote(String id) {
        return JdbcBatchSyncService.identifier(id);
    }

    private static IllegalArgumentException bad() {
        return new IllegalArgumentException("仅支持受限 SELECT、显式 AS、INNER/LEFT JOIN、AND 比较及 IS NULL；禁止函数、子查询和多语句");
    }
}
