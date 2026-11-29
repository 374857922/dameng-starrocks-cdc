package com.dm8.cdc.sink.jdbc;

import org.apache.flink.cdc.common.event.TableId;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/** A logical key in a CDC schema is not proof of a physical uniqueness constraint in the target. */
final class JdbcPrimaryKeyGuard {
    private JdbcPrimaryKeyGuard() {}

    static void verify(Connection conn, JdbcDialect dialect, TableId table, List<String> keys)
            throws SQLException {
        String columns = String.join(", ", keys.stream().map(dialect::quoteIdentifier).toList());
        String sql = "SELECT " + columns + " FROM " + dialect.qualifyTable(table) + " WHERE 1=0";
        try (var statement = conn.createStatement()) {
            statement.setQueryTimeout(30);
            try (var result = statement.executeQuery(sql)) {
                var meta = result.getMetaData();
                Set<String> expected = new HashSet<>();
                for (int i = 1; i <= keys.size(); i++) expected.add(meta.getColumnName(i));
                String name = fallback(meta.getTableName(1), table.getTableName());
                String catalog = meta.getCatalogName(1);
                String schema = meta.getSchemaName(1);
                if (dialect instanceof JdbcDialect.MySqlDialect) {
                    catalog = fallback(catalog, table.getSchemaName());
                    if (blank(catalog)) catalog = conn.getCatalog();
                    // MySQL's default databaseTerm is CATALOG.
                    if (blank(catalog) && blank(schema)) {
                        throw new SQLException("Cannot resolve target database for primary-key verification");
                    }
                } else {
                    schema = fallback(schema, table.getSchemaName());
                    if (blank(schema)) schema = conn.getSchema();
                    if (blank(schema)) throw new SQLException("Cannot resolve target schema for primary-key verification");
                    if (blank(catalog)) catalog = conn.getCatalog();
                }
                Set<String> physical = new HashSet<>();
                try (var rows = conn.getMetaData().getPrimaryKeys(
                        blank(catalog) ? null : catalog, blank(schema) ? null : schema, name)) {
                    while (rows.next()) {
                        String rowName = rows.getString("TABLE_NAME");
                        if (!name.equals(rowName) || !physical.add(rows.getString("COLUMN_NAME"))) {
                            throw new SQLException("Ambiguous target primary-key metadata for " + table.identifier());
                        }
                    }
                }
                requireMatch(expected, physical, keys.size());
            }
        }
    }

    static void requireMatch(Set<String> expected, Set<String> physical, int keyCount) throws SQLException {
        if (expected.size() != keyCount || expected.stream().anyMatch(java.util.Objects::isNull) || !expected.equals(physical)) {
            throw new SQLException("Target physical primary key does not match CDC schema; refusing unsafe JDBC writes");
        }
    }

    private static boolean blank(String s) {
        return s == null || s.isBlank();
    }

    private static String fallback(String first, String second) {
        return blank(first) ? second : first;
    }
}
