package com.dm8.cdc.sink.jdbc;

import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import org.apache.flink.cdc.common.event.TableId;

/** A logical key in a CDC schema is not proof of a physical uniqueness constraint in the target. */
final class JdbcPrimaryKeyGuard {
    private JdbcPrimaryKeyGuard() {}

    static void verify(Connection conn, JdbcDialect dialect, TableId table, List<String> keys) throws SQLException {
        String columns =
                String.join(", ", keys.stream().map(dialect::quoteIdentifier).toList());
        String sql = "SELECT " + columns + " FROM " + dialect.qualifyTable(table) + " WHERE 1=0";
        try (var statement = conn.createStatement()) {
            statement.setQueryTimeout(30);
            try (var result = statement.executeQuery(sql)) {
                var meta = result.getMetaData();
                Set<String> expected = new HashSet<>();
                for (int i = 1; i <= keys.size(); i++) expected.add(meta.getColumnName(i));
                var target = resolveTable(conn, dialect, table, meta);
                String catalog = target.catalog();
                String schema = target.schema();
                String name = target.name();
                var metadata = conn.getMetaData();
                Set<String> physical = new HashSet<>();
                String primaryIndex = null;
                try (var rows = metadata.getPrimaryKeys(catalog, schema, name)) {
                    if (rows == null)
                        throw new SQLException("Target primary-key metadata is unavailable for " + table.identifier());
                    while (rows.next()) {
                        requireTable(rows, catalog, schema, name, table);
                        String pkName = rows.getString("PK_NAME");
                        if (blank(pkName)
                                || (primaryIndex != null && !primaryIndex.equals(pkName))
                                || !physical.add(rows.getString("COLUMN_NAME"))) {
                            throw new SQLException("Ambiguous target primary-key metadata for " + table.identifier());
                        }
                        primaryIndex = pkName;
                    }
                }
                requireMatch(expected, physical, keys.size());
                if (dialect instanceof JdbcDialect.DamengDialect) {
                    requireDamengUniqueIndex(conn, schema, name, table);
                } else if (dialect instanceof JdbcDialect.MySqlDialect) {
                    requireMySqlUniqueIndex(conn, dialect, table, physical);
                } else {
                    try (var rows = metadata.getIndexInfo(catalog, schema, name, true, false)) {
                        requireUniqueIndexesSafe(rows, catalog, schema, name, table, primaryIndex, physical);
                    }
                }
            }
        }
    }

    record TargetTable(String catalog, String schema, String name) {}

    static TargetTable resolveTable(Connection conn, JdbcDialect dialect, TableId table, ResultSetMetaData meta)
            throws SQLException {
        String name = fallback(meta.getTableName(1), table.getTableName());
        String catalog = meta.getCatalogName(1);
        String schema = meta.getSchemaName(1);
        if (dialect instanceof JdbcDialect.MySqlDialect) {
            // Connector/J can expose the database as either TABLE_CAT or TABLE_SCHEM.
            if (blank(catalog) && blank(schema)) {
                catalog = conn.getCatalog();
                if (!blank(catalog)) catalog = fallback(table.getSchemaName(), catalog);
                else schema = fallback(table.getSchemaName(), conn.getSchema());
            }
            if (blank(catalog) && blank(schema)) {
                throw new SQLException("Cannot resolve target database for JDBC metadata verification");
            }
        } else {
            schema = fallback(schema, table.getSchemaName());
            if (blank(schema)) schema = conn.getSchema();
            if (blank(schema)) throw new SQLException("Cannot resolve target schema for JDBC metadata verification");
            if (blank(catalog)) catalog = conn.getCatalog();
        }
        return new TargetTable(blank(catalog) ? null : catalog, blank(schema) ? null : schema, name);
    }

    static void requireMatch(Set<String> expected, Set<String> physical, int keyCount) throws SQLException {
        if (expected.size() != keyCount
                || expected.stream().anyMatch(java.util.Objects::isNull)
                || !expected.equals(physical)) {
            throw new SQLException(
                    "Target physical primary key does not match CDC schema; refusing unsafe JDBC writes");
        }
    }

    static void requireTable(ResultSet rows, String catalog, String schema, String name, TableId table)
            throws SQLException {
        String rowCatalog = rows.getString("TABLE_CAT");
        if (!name.equals(rows.getString("TABLE_NAME"))
                || (schema != null && !schema.equals(rows.getString("TABLE_SCHEM")))
                || (catalog != null && (!blank(rowCatalog) || schema == null) && !catalog.equals(rowCatalog))) {
            throw new SQLException("Ambiguous target table metadata for " + table.identifier());
        }
    }

    static void requireUniqueIndexesSafe(
            ResultSet rows,
            String catalog,
            String schema,
            String name,
            TableId table,
            String primaryIndex,
            Set<String> physical)
            throws SQLException {
        Set<String> indexColumns = new HashSet<>();
        if (rows == null)
            throw new SQLException("Target unique-index metadata is unavailable for " + table.identifier());
        while (rows.next()) {
            short type = rows.getShort("TYPE");
            if (rows.wasNull()) throw new SQLException("Unverified target index type for " + table.identifier());
            if (type == DatabaseMetaData.tableIndexStatistic) continue;
            boolean nonUnique = rows.getBoolean("NON_UNIQUE");
            if (rows.wasNull()) throw new SQLException("Unverified target index uniqueness for " + table.identifier());
            if (nonUnique) continue;
            requireTable(rows, catalog, schema, name, table);
            String index = rows.getString("INDEX_NAME");
            if (!primaryIndex.equals(index)) throw secondaryIndex(table, index);
            String column = rows.getString("COLUMN_NAME");
            if (blank(column) || !blank(rows.getString("FILTER_CONDITION")) || !indexColumns.add(column)) {
                throw new SQLException("Unverified or conditional target primary index for " + table.identifier());
            }
        }
        if (!physical.equals(indexColumns)) {
            throw new SQLException("Incomplete target primary-index metadata for " + table.identifier());
        }
    }

    private static SQLException secondaryIndex(TableId table, String index) {
        return new SQLException("Target table " + table.identifier() + " has a secondary or unverified unique index ("
                + index + "); JDBC upsert recovery requires the primary key as the sole uniqueness constraint");
    }

    private static void requireMySqlUniqueIndex(
            Connection conn, JdbcDialect dialect, TableId table, Set<String> physical) throws SQLException {
        // JDBC metadata omits Sub_part; native SHOW also exposes functional indexes with NULL column names.
        Set<String> columns = new HashSet<>();
        try (var statement = conn.createStatement()) {
            statement.setQueryTimeout(30);
            try (var rows = statement.executeQuery(
                    "SHOW INDEX FROM " + dialect.qualifyTable(table) + " WHERE Non_unique = 0")) {
                while (rows.next()) {
                    String index = rows.getString("Key_name");
                    if (!"PRIMARY".equals(index)) throw secondaryIndex(table, index);
                    if (rows.getString("Sub_part") != null) {
                        throw new SQLException("Target primary key uses a column prefix for " + table.identifier());
                    }
                    if (!columns.add(rows.getString("Column_name"))) {
                        throw new SQLException("Ambiguous target primary-index metadata for " + table.identifier());
                    }
                }
            }
        }
        if (!physical.equals(columns)) {
            throw new SQLException("Incomplete target primary-index metadata for " + table.identifier());
        }
    }

    private static void requireDamengUniqueIndex(Connection conn, String schema, String name, TableId table)
            throws SQLException {
        // DM JDBC getIndexInfo joins indexes to table columns and can omit expression-only indexes.
        // PK_NAME may also name the constraint rather than its backing index.
        String sql =
                """
                SELECT idx.NAME, CASE WHEN pk.INDEXID IS NULL THEN 0 ELSE 1 END
                FROM SYS.SYSOBJECTS tab
                JOIN SYS.SYSOBJECTS sch ON sch.ID = tab.SCHID
                JOIN SYS.SYSOBJECTS idx ON idx.PID = tab.ID AND idx.SUBTYPE$ = 'INDEX'
                JOIN SYS.SYSINDEXES i ON i.ID = idx.ID
                LEFT JOIN SYS.SYSCONS pk ON pk.INDEXID = idx.ID AND pk.TABLEID = tab.ID AND pk.TYPE$ = 'P'
                WHERE sch.NAME = ? AND tab.NAME = ? AND i.ISUNIQUE = 'Y'
                """;
        try (var statement = conn.prepareStatement(sql)) {
            statement.setQueryTimeout(30);
            statement.setString(1, schema);
            statement.setString(2, name);
            try (var rows = statement.executeQuery()) {
                boolean primary = false;
                while (rows.next()) {
                    if (rows.getInt(2) != 1 || primary) throw secondaryIndex(table, rows.getString(1));
                    primary = true;
                }
                if (!primary)
                    throw new SQLException("Target primary-index metadata is unavailable for " + table.identifier());
            }
        }
    }

    private static boolean blank(String s) {
        return s == null || s.isBlank();
    }

    private static String fallback(String first, String second) {
        return blank(first) ? second : first;
    }
}
