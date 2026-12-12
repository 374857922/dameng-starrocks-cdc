package com.dm8.cdc.platform.service;

import com.dm8.cdc.sink.jdbc.JdbcDialect;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.TreeMap;
import java.util.regex.Pattern;
import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.common.schema.Schema;

final class JdbcTargetWrites {
    private static final Set<String> CATALOG_DATABASES = Set.of("mysql", "mariadb", "tidb");
    private static final String STARROCKS_IDENTIFIER = "(?:`(?:``|[^`])+`|[A-Za-z_][A-Za-z0-9_$]*)";
    private static final Pattern STARROCKS_KEYS = Pattern.compile("(?im)^\\h*PRIMARY\\h+KEY\\h*\\(\\s*("
            + STARROCKS_IDENTIFIER + "(?:\\s*,\\s*" + STARROCKS_IDENTIFIER + ")*)\\s*\\)");
    private static final Pattern STARROCKS_KEY_NAME = Pattern.compile(STARROCKS_IDENTIFIER);

    private JdbcTargetWrites() {}

    static List<String> primaryKeys(Connection conn, String type, TableId table) throws SQLException {
        if ("starrocks".equals(type)) {
            var dialect = JdbcDialect.of("mysql");
            try (var query = conn.createStatement()) {
                query.setQueryTimeout(15);
                try (var rows = query.executeQuery("SHOW CREATE TABLE " + dialect.qualifyTable(table))) {
                    if (!rows.next()) throw new IllegalArgumentException("无法读取 StarRocks 目标表定义");
                    return starRocksKeys(rows.getString(2));
                }
            }
        }
        boolean catalog = CATALOG_DATABASES.contains(type);
        var keys = new TreeMap<Short, String>();
        try (var rows = conn.getMetaData()
                .getPrimaryKeys(
                        catalog ? table.getSchemaName() : "dameng".equals(type) ? null : conn.getCatalog(),
                        catalog ? null : table.getSchemaName(),
                        table.getTableName())) {
            while (rows.next()) keys.put(rows.getShort("KEY_SEQ"), rows.getString("COLUMN_NAME"));
        }
        return List.copyOf(new ArrayList<>(keys.values()));
    }

    static void requireNoSecondaryUniqueKeys(Connection conn, TableId table) throws SQLException {
        try (var rows =
                conn.getMetaData().getIndexInfo(table.getSchemaName(), null, table.getTableName(), true, false)) {
            while (rows.next()) {
                String index = rows.getString("INDEX_NAME");
                if (index != null && !"PRIMARY".equalsIgnoreCase(index))
                    throw new IllegalArgumentException("目标表含额外唯一索引，无法保证仅按物理主键更新");
            }
        }
    }

    static List<String> starRocksKeys(String ddl) {
        // StarRocks exposes the OLAP model and ordered key columns in SHOW CREATE TABLE.
        // Connector/J getPrimaryKeys() can return an empty result even for a PRIMARY KEY table.
        if (ddl == null) throw new IllegalArgumentException("无法读取 StarRocks 目标表定义");
        var model = STARROCKS_KEYS.matcher(ddl);
        if (!model.find()) throw new IllegalArgumentException("StarRocks UPSERT 需要使用 PRIMARY KEY 表");
        var keys = new ArrayList<String>();
        var names = STARROCKS_KEY_NAME.matcher(model.group(1));
        while (names.find()) {
            String name = names.group();
            keys.add(name.startsWith("`") ? name.substring(1, name.length() - 1).replace("``", "`") : name);
        }
        if (keys.size() != new java.util.HashSet<>(keys).size() || model.find())
            throw new IllegalArgumentException("StarRocks 主键定义不明确");
        return List.copyOf(keys);
    }

    static String upsert(JdbcDialect dialect, TableId table, Schema schema) {
        String sql = dialect.buildUpsertSql(table, schema);
        if (dialect instanceof JdbcDialect.SqlServerDialect
                && !schema.primaryKeys().isEmpty()) {
            String head = "MERGE INTO " + dialect.qualifyTable(table);
            return head + " WITH (HOLDLOCK)" + sql.substring(head.length());
        }
        return sql;
    }
}
