package com.dm8.cdc.sink.jdbc;

import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.common.schema.Column;
import org.apache.flink.cdc.common.schema.Schema;
import org.apache.flink.cdc.common.types.CharType;
import org.apache.flink.cdc.common.types.DataType;
import org.apache.flink.cdc.common.types.DecimalType;
import org.apache.flink.cdc.common.types.VarCharType;

import java.io.Serializable;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.stream.Collectors;

/**
 * 通用 JDBC Sink 多数据库 SQL 方言抽象层。
 *
 * <p>
 * 【各数据库核心差异与运维参考】
 * <ul>
 * <li><b>MySQL ({@code mysql})</b>：反引号转义，{@code CREATE DATABASE IF NOT EXISTS}，
 * 幂等写入使用 {@code INSERT ... ON DUPLICATE KEY UPDATE}。
 * <li><b>PostgreSQL / 人大金仓 ({@code postgres}/{@code kingbase})</b>：双引号转义，
 * {@code CREATE SCHEMA IF NOT EXISTS}，幂等写入使用
 * {@code INSERT ... ON CONFLICT (pk) DO UPDATE SET ...}。
 * <li><b>SQL Server ({@code sqlserver})</b>：方括号 {@code [...]} 转义，使用
 * {@code IF OBJECT_ID(...) IS NULL CREATE TABLE}，
 * 幂等写入使用 {@code MERGE INTO ... USING (SELECT ? ...) AS s ON ...;}（注意分号结尾为 MSSQL
 * MERGE 语法必需）。
 * <li><b>达梦 8 ({@code dameng})</b>：双引号转义，幂等写入使用
 * {@code MERGE INTO ... USING (SELECT ? ... FROM DUAL) s ON ...}。
 * </ul>
 * <p>
 * 若后续需扩展 Oracle / TiDB / GaussDB 等目标库，仅需新增一个 {@link AbstractDialect} 子类并在
 * {@link #of(String)} 注册即可。
 */
public interface JdbcDialect extends Serializable {

    String name();

    String driverClassName();

    String quoteIdentifier(String ident);

    default String qualifyTable(TableId tableId) {
        String schema = tableId.getSchemaName();
        String table = tableId.getTableName();
        if (schema != null && !schema.isBlank()) {
            return quoteIdentifier(schema) + "." + quoteIdentifier(table);
        }
        return quoteIdentifier(table);
    }

    String toSqlType(DataType dataType);

    void ensureNamespaceExists(Connection conn, String namespace) throws SQLException;

    void createTableIfNotExists(Connection conn, TableId tableId, Schema schema) throws SQLException;

    String buildAddColumnSql(TableId tableId, Column column);

    String buildDropColumnSql(TableId tableId, String columnName);

    String buildAlterColumnTypeSql(TableId tableId, String columnName, DataType newType);

    /**
     * Builds an idempotent UPSERT SQL statement. Parameters are bound in the order
     * of {@code
     * schema.getColumns()}.
     */
    String buildUpsertSql(TableId tableId, Schema schema);

    /**
     * Builds a DELETE SQL statement. If primary keys exist, binds PK columns in
     * order; otherwise
     * binds all columns using equality/null-safe checks.
     */
    String buildDeleteSql(TableId tableId, Schema schema);

    static JdbcDialect of(String dialect) {
        if (dialect == null || dialect.isBlank()) {
            throw new IllegalArgumentException("JDBC sink dialect is required");
        }
        switch (dialect.trim().toLowerCase(Locale.ROOT)) {
            case "oceanbase":
            case "tidb":
            case "mariadb":
            case "mysql":
                return new MySqlDialect();
            case "postgres":
            case "postgresql":
            case "pgsql":
                return new PostgresDialect();
            case "kingbase":
            case "kingbase8":
            case "kingbasees":
                return new KingbaseDialect();
            case "sqlserver":
            case "mssql":
                return new SqlServerDialect();
            case "dameng":
            case "dm":
            case "dm8":
                return new DamengDialect();
            default:
                throw new IllegalArgumentException("Unsupported JDBC sink dialect: " + dialect);
        }
    }

    // -------------------------------------------------------------------------
    // Shared helpers
    // -------------------------------------------------------------------------

    abstract class AbstractDialect implements JdbcDialect {
        private static final long serialVersionUID = 1L;

        protected String columnDef(Column col) {
            return columnDef(col, false);
        }

        /**
         * 主键列 SQL 类型适配：Flink CDC transform 注入的常量字符串列（如 '440100' AS CITY_CODE）
         * 会被推导为无界 VARCHAR(MAX)，在达梦 / MySQL / SQL Server 中不能直接对 TEXT/CLOB/NVARCHAR(MAX)
         * 建立主键索引，因此主键列上的无界字符串统一收窄为可索引的 VARCHAR(255) / NVARCHAR(255) 并强制 NOT NULL。
         */
        protected String toPrimaryKeySqlType(DataType dt) {
            String base = toSqlType(dt);
            if ("TEXT".equalsIgnoreCase(base) || "CLOB".equalsIgnoreCase(base)) {
                return "VARCHAR(255)";
            }
            if ("NVARCHAR(MAX)".equalsIgnoreCase(base)) {
                return "NVARCHAR(255)";
            }
            return base;
        }

        protected String columnDef(Column col, boolean isPrimaryKey) {
            String nullability = (isPrimaryKey || !col.getType().isNullable()) ? " NOT NULL" : " NULL";
            String sqlType = isPrimaryKey ? toPrimaryKeySqlType(col.getType()) : toSqlType(col.getType());
            return quoteIdentifier(col.getName()) + " " + sqlType + nullability;
        }

        public String buildCreateTableBody(Schema schema) {
            List<String> defs = new ArrayList<>();
            for (Column c : schema.getColumns()) {
                boolean isPk = schema.primaryKeys().contains(c.getName());
                defs.add(columnDef(c, isPk));
            }
            if (!schema.primaryKeys().isEmpty()) {
                String pks = schema.primaryKeys().stream()
                        .map(this::quoteIdentifier)
                        .collect(Collectors.joining(", "));
                defs.add("PRIMARY KEY (" + pks + ")");
            }
            return String.join(", ", defs);
        }

        protected String buildPlainInsertSql(TableId tableId, Schema schema) {
            String cols = schema.getColumns().stream()
                    .map(c -> quoteIdentifier(c.getName()))
                    .collect(Collectors.joining(", "));
            String placeholders = schema.getColumns().stream().map(c -> "?").collect(Collectors.joining(", "));
            return "INSERT INTO " + qualifyTable(tableId) + " (" + cols + ") VALUES (" + placeholders + ")";
        }

        @Override
        public String buildDeleteSql(TableId tableId, Schema schema) {
            List<String> keyCols = schema.primaryKeys().isEmpty() ? schema.getColumnNames() : schema.primaryKeys();
            String where = keyCols.stream()
                    .map(c -> quoteIdentifier(c) + " = ?")
                    .collect(Collectors.joining(" AND "));
            return "DELETE FROM " + qualifyTable(tableId) + " WHERE " + where;
        }
    }

    // -------------------------------------------------------------------------
    // 1. MySQL Dialect
    // -------------------------------------------------------------------------

    class MySqlDialect extends AbstractDialect {
        private static final long serialVersionUID = 1L;

        @Override
        public String name() {
            return "mysql";
        }

        @Override
        public String driverClassName() {
            return "com.mysql.cj.jdbc.Driver";
        }

        @Override
        public String quoteIdentifier(String ident) {
            return "`" + ident.replace("`", "``") + "`";
        }

        @Override
        public String toSqlType(DataType dt) {
            switch (dt.getTypeRoot()) {
                case BOOLEAN:
                    return "TINYINT(1)";
                case TINYINT:
                    return "TINYINT";
                case SMALLINT:
                    return "SMALLINT";
                case INTEGER:
                    return "INT";
                case BIGINT:
                    return "BIGINT";
                case FLOAT:
                    return "FLOAT";
                case DOUBLE:
                    return "DOUBLE";
                case DECIMAL:
                    DecimalType d = (DecimalType) dt;
                    return "DECIMAL(" + Math.min(d.getPrecision(), 65) + "," + d.getScale() + ")";
                case CHAR:
                    int cl = Math.min(((CharType) dt).getLength(), 255);
                    return "CHAR(" + Math.max(1, cl) + ")";
                case VARCHAR:
                    int vl = ((VarCharType) dt).getLength();
                    // TEXT has a 65,535-byte limit, not a character limit. CDC STRING/CLOB may exceed it.
                    return (vl <= 0 || vl > 4000) ? "LONGTEXT" : "VARCHAR(" + vl + ")";
                case DATE:
                    return "DATE";
                case TIME_WITHOUT_TIME_ZONE:
                    return "TIME";
                case TIMESTAMP_WITHOUT_TIME_ZONE:
                case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
                case TIMESTAMP_WITH_TIME_ZONE:
                    return "DATETIME(6)";
                case BINARY:
                case VARBINARY:
                    return "LONGBLOB";
                default:
                    return "TEXT";
            }
        }

        @Override
        public void ensureNamespaceExists(Connection conn, String namespace) throws SQLException {
            if (namespace == null || namespace.isBlank())
                return;
            try (Statement st = conn.createStatement()) {
                st.execute("CREATE DATABASE IF NOT EXISTS " + quoteIdentifier(namespace) + " DEFAULT CHARSET utf8mb4");
            }
        }

        @Override
        public void createTableIfNotExists(Connection conn, TableId tableId, Schema schema)
                throws SQLException {
            ensureNamespaceExists(conn, tableId.getSchemaName());
            String sql = "CREATE TABLE IF NOT EXISTS "
                    + qualifyTable(tableId)
                    + " ("
                    + buildCreateTableBody(schema)
                    + ") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4";
            try (Statement st = conn.createStatement()) {
                st.execute(sql);
            }
        }

        @Override
        public String buildAddColumnSql(TableId tableId, Column column) {
            return "ALTER TABLE " + qualifyTable(tableId) + " ADD COLUMN " + columnDef(column);
        }

        @Override
        public String buildDropColumnSql(TableId tableId, String columnName) {
            return "ALTER TABLE " + qualifyTable(tableId) + " DROP COLUMN " + quoteIdentifier(columnName);
        }

        @Override
        public String buildAlterColumnTypeSql(TableId tableId, String columnName, DataType newType) {
            String nullability = newType.isNullable() ? " NULL" : " NOT NULL";
            return "ALTER TABLE "
                    + qualifyTable(tableId)
                    + " MODIFY COLUMN "
                    + quoteIdentifier(columnName)
                    + " "
                    + toSqlType(newType)
                    + nullability;
        }

        @Override
        public String buildUpsertSql(TableId tableId, Schema schema) {
            String base = buildPlainInsertSql(tableId, schema);
            if (schema.primaryKeys().isEmpty()) {
                return base;
            }
            List<String> nonPkCols = schema.getColumnNames().stream()
                    .filter(c -> !schema.primaryKeys().contains(c))
                    .collect(Collectors.toList());
            if (nonPkCols.isEmpty()) {
                String pk = quoteIdentifier(schema.primaryKeys().get(0));
                return base + " ON DUPLICATE KEY UPDATE " + pk + " = VALUES(" + pk + ")";
            }
            String updates = nonPkCols.stream()
                    .map(c -> quoteIdentifier(c) + " = VALUES(" + quoteIdentifier(c) + ")")
                    .collect(Collectors.joining(", "));
            return base + " ON DUPLICATE KEY UPDATE " + updates;
        }
    }

    // -------------------------------------------------------------------------
    // 2. PostgreSQL Dialect
    // -------------------------------------------------------------------------

    class PostgresDialect extends AbstractDialect {
        private static final long serialVersionUID = 1L;

        @Override
        public String name() {
            return "postgres";
        }

        @Override
        public String driverClassName() {
            return "org.postgresql.Driver";
        }

        @Override
        public String quoteIdentifier(String ident) {
            return "\"" + ident.replace("\"", "\"\"") + "\"";
        }

        @Override
        public String toSqlType(DataType dt) {
            switch (dt.getTypeRoot()) {
                case BOOLEAN:
                    return "BOOLEAN";
                case TINYINT:
                case SMALLINT:
                    return "SMALLINT";
                case INTEGER:
                    return "INTEGER";
                case BIGINT:
                    return "BIGINT";
                case FLOAT:
                    return "REAL";
                case DOUBLE:
                    return "DOUBLE PRECISION";
                case DECIMAL:
                    DecimalType d = (DecimalType) dt;
                    return "NUMERIC(" + d.getPrecision() + "," + d.getScale() + ")";
                case CHAR:
                    return "CHAR(" + Math.max(1, ((CharType) dt).getLength()) + ")";
                case VARCHAR:
                    int vl = ((VarCharType) dt).getLength();
                    return (vl <= 0 || vl > 10000) ? "TEXT" : "VARCHAR(" + vl + ")";
                case DATE:
                    return "DATE";
                case TIME_WITHOUT_TIME_ZONE:
                    return "TIME";
                case TIMESTAMP_WITHOUT_TIME_ZONE:
                case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
                case TIMESTAMP_WITH_TIME_ZONE:
                    return "TIMESTAMP(6)";
                case BINARY:
                case VARBINARY:
                    return "BYTEA";
                default:
                    return "TEXT";
            }
        }

        @Override
        public void ensureNamespaceExists(Connection conn, String namespace) throws SQLException {
            if (namespace == null || namespace.isBlank() || "public".equalsIgnoreCase(namespace)) {
                return;
            }
            try (Statement st = conn.createStatement()) {
                st.execute("CREATE SCHEMA IF NOT EXISTS " + quoteIdentifier(namespace));
            }
        }

        @Override
        public void createTableIfNotExists(Connection conn, TableId tableId, Schema schema)
                throws SQLException {
            ensureNamespaceExists(conn, tableId.getSchemaName());
            String sql = "CREATE TABLE IF NOT EXISTS "
                    + qualifyTable(tableId)
                    + " ("
                    + buildCreateTableBody(schema)
                    + ")";
            try (Statement st = conn.createStatement()) {
                st.execute(sql);
            }
        }

        @Override
        public String buildAddColumnSql(TableId tableId, Column column) {
            return "ALTER TABLE " + qualifyTable(tableId) + " ADD COLUMN IF NOT EXISTS " + columnDef(column);
        }

        @Override
        public String buildDropColumnSql(TableId tableId, String columnName) {
            return "ALTER TABLE "
                    + qualifyTable(tableId)
                    + " DROP COLUMN IF EXISTS "
                    + quoteIdentifier(columnName);
        }

        @Override
        public String buildAlterColumnTypeSql(TableId tableId, String columnName, DataType newType) {
            return "ALTER TABLE "
                    + qualifyTable(tableId)
                    + " ALTER COLUMN "
                    + quoteIdentifier(columnName)
                    + " TYPE "
                    + toSqlType(newType);
        }

        @Override
        public String buildUpsertSql(TableId tableId, Schema schema) {
            String base = buildPlainInsertSql(tableId, schema);
            if (schema.primaryKeys().isEmpty()) {
                return base;
            }
            String pkCols = schema.primaryKeys().stream()
                    .map(this::quoteIdentifier)
                    .collect(Collectors.joining(", "));
            List<String> nonPkCols = schema.getColumnNames().stream()
                    .filter(c -> !schema.primaryKeys().contains(c))
                    .collect(Collectors.toList());
            if (nonPkCols.isEmpty()) {
                return base + " ON CONFLICT (" + pkCols + ") DO NOTHING";
            }
            String updates = nonPkCols.stream()
                    .map(c -> quoteIdentifier(c) + " = EXCLUDED." + quoteIdentifier(c))
                    .collect(Collectors.joining(", "));
            return base + " ON CONFLICT (" + pkCols + ") DO UPDATE SET " + updates;
        }
    }

    // -------------------------------------------------------------------------
    // 3. KingbaseES (人大金仓 V8/V9) Dialect
    // -------------------------------------------------------------------------

    class KingbaseDialect extends PostgresDialect {
        private static final long serialVersionUID = 1L;

        @Override
        public String name() {
            return "kingbase";
        }

        @Override
        public String driverClassName() {
            return "com.kingbase8.Driver";
        }
    }

    // -------------------------------------------------------------------------
    // 4. SQL Server Dialect
    // -------------------------------------------------------------------------

    class SqlServerDialect extends AbstractDialect {
        private static final long serialVersionUID = 1L;

        @Override
        public String name() {
            return "sqlserver";
        }

        @Override
        public String driverClassName() {
            return "com.microsoft.sqlserver.jdbc.SQLServerDriver";
        }

        @Override
        public String quoteIdentifier(String ident) {
            return "[" + ident.replace("]", "]]") + "]";
        }

        @Override
        public String toSqlType(DataType dt) {
            switch (dt.getTypeRoot()) {
                case BOOLEAN:
                    return "BIT";
                case TINYINT:
                case SMALLINT:
                    return "SMALLINT";
                case INTEGER:
                    return "INT";
                case BIGINT:
                    return "BIGINT";
                case FLOAT:
                    return "REAL";
                case DOUBLE:
                    return "FLOAT";
                case DECIMAL:
                    DecimalType d = (DecimalType) dt;
                    return "DECIMAL(" + Math.min(d.getPrecision(), 38) + "," + d.getScale() + ")";
                case CHAR:
                    return "NCHAR(" + Math.max(1, Math.min(((CharType) dt).getLength(), 4000)) + ")";
                case VARCHAR:
                    int vl = ((VarCharType) dt).getLength();
                    return (vl <= 0 || vl > 4000) ? "NVARCHAR(MAX)" : "NVARCHAR(" + vl + ")";
                case DATE:
                    return "DATE";
                case TIME_WITHOUT_TIME_ZONE:
                    return "TIME";
                case TIMESTAMP_WITHOUT_TIME_ZONE:
                case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
                case TIMESTAMP_WITH_TIME_ZONE:
                    return "DATETIME2(6)";
                case BINARY:
                case VARBINARY:
                    return "VARBINARY(MAX)";
                default:
                    return "NVARCHAR(MAX)";
            }
        }

        @Override
        public void ensureNamespaceExists(Connection conn, String namespace) throws SQLException {
            if (namespace == null || namespace.isBlank() || "dbo".equalsIgnoreCase(namespace)) {
                return;
            }
            String safe = namespace.replace("'", "''");
            String sql = "IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = N'"
                    + safe
                    + "') EXEC('CREATE SCHEMA "
                    + quoteIdentifier(namespace)
                    + "')";
            try (Statement st = conn.createStatement()) {
                st.execute(sql);
            }
        }

        @Override
        public void createTableIfNotExists(Connection conn, TableId tableId, Schema schema)
                throws SQLException {
            ensureNamespaceExists(conn, tableId.getSchemaName());
            String qualified = qualifyTable(tableId);
            String sql = "IF OBJECT_ID(N'"
                    + qualified.replace("'", "''")
                    + "', N'U') IS NULL CREATE TABLE "
                    + qualified
                    + " ("
                    + buildCreateTableBody(schema)
                    + ")";
            try (Statement st = conn.createStatement()) {
                st.execute(sql);
            }
        }

        @Override
        public String buildAddColumnSql(TableId tableId, Column column) {
            return "ALTER TABLE " + qualifyTable(tableId) + " ADD " + columnDef(column);
        }

        @Override
        public String buildDropColumnSql(TableId tableId, String columnName) {
            return "ALTER TABLE " + qualifyTable(tableId) + " DROP COLUMN " + quoteIdentifier(columnName);
        }

        @Override
        public String buildAlterColumnTypeSql(TableId tableId, String columnName, DataType newType) {
            String nullability = newType.isNullable() ? " NULL" : " NOT NULL";
            return "ALTER TABLE "
                    + qualifyTable(tableId)
                    + " ALTER COLUMN "
                    + quoteIdentifier(columnName)
                    + " "
                    + toSqlType(newType)
                    + nullability;
        }

        @Override
        public String buildUpsertSql(TableId tableId, Schema schema) {
            if (schema.primaryKeys().isEmpty()) {
                return buildPlainInsertSql(tableId, schema);
            }
            String selectSrc = schema.getColumns().stream()
                    .map(c -> "? AS " + quoteIdentifier(c.getName()))
                    .collect(Collectors.joining(", "));
            String onClause = schema.primaryKeys().stream()
                    .map(pk -> "t." + quoteIdentifier(pk) + " = s." + quoteIdentifier(pk))
                    .collect(Collectors.joining(" AND "));
            List<String> nonPkCols = schema.getColumnNames().stream()
                    .filter(c -> !schema.primaryKeys().contains(c))
                    .collect(Collectors.toList());
            String insertCols = schema.getColumnNames().stream()
                    .map(this::quoteIdentifier)
                    .collect(Collectors.joining(", "));
            String insertVals = schema.getColumnNames().stream()
                    .map(c -> "s." + quoteIdentifier(c))
                    .collect(Collectors.joining(", "));

            StringBuilder sb = new StringBuilder();
            sb.append("MERGE INTO ").append(qualifyTable(tableId)).append(" AS t ");
            sb.append("USING (SELECT ").append(selectSrc).append(") AS s ON (").append(onClause).append(") ");
            if (!nonPkCols.isEmpty()) {
                String updates = nonPkCols.stream()
                        .map(c -> "t." + quoteIdentifier(c) + " = s." + quoteIdentifier(c))
                        .collect(Collectors.joining(", "));
                sb.append("WHEN MATCHED THEN UPDATE SET ").append(updates).append(" ");
            }
            sb.append("WHEN NOT MATCHED THEN INSERT (").append(insertCols).append(") VALUES (").append(insertVals)
                    .append(");");
            return sb.toString();
        }
    }

    // -------------------------------------------------------------------------
    // 5. Dameng 8 (达梦 8) Dialect
    // -------------------------------------------------------------------------

    class DamengDialect extends AbstractDialect {
        private static final long serialVersionUID = 1L;

        @Override
        public String name() {
            return "dameng";
        }

        @Override
        public String driverClassName() {
            return "dm.jdbc.driver.DmDriver";
        }

        @Override
        public String quoteIdentifier(String ident) {
            return "\"" + ident.replace("\"", "\"\"") + "\"";
        }

        @Override
        public String toSqlType(DataType dt) {
            switch (dt.getTypeRoot()) {
                case BOOLEAN:
                    return "BIT";
                case TINYINT:
                    return "TINYINT";
                case SMALLINT:
                    return "SMALLINT";
                case INTEGER:
                    return "INT";
                case BIGINT:
                    return "BIGINT";
                case FLOAT:
                    return "FLOAT";
                case DOUBLE:
                    return "DOUBLE";
                case DECIMAL:
                    DecimalType d = (DecimalType) dt;
                    return "DECIMAL(" + Math.min(d.getPrecision(), 38) + "," + d.getScale() + ")";
                case CHAR:
                    return "CHAR(" + Math.max(1, ((CharType) dt).getLength()) + ")";
                case VARCHAR:
                    int vl = ((VarCharType) dt).getLength();
                    return (vl <= 0 || vl > 8188) ? "TEXT" : "VARCHAR(" + vl + ")";
                case DATE:
                    return "DATE";
                case TIME_WITHOUT_TIME_ZONE:
                    return "TIME";
                case TIMESTAMP_WITHOUT_TIME_ZONE:
                case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
                case TIMESTAMP_WITH_TIME_ZONE:
                    return "TIMESTAMP(6)";
                case BINARY:
                case VARBINARY:
                    return "BLOB";
                default:
                    return "TEXT";
            }
        }

        @Override
        public void ensureNamespaceExists(Connection conn, String namespace) throws SQLException {
            if (namespace == null || namespace.isBlank())
                return;
            try (Statement st = conn.createStatement()) {
                st.execute("CREATE SCHEMA IF NOT EXISTS " + quoteIdentifier(namespace));
            } catch (SQLException ignored) {
                // Schema may already exist as user schema (e.g. SYSDBA)
            }
        }

        @Override
        public void createTableIfNotExists(Connection conn, TableId tableId, Schema schema)
                throws SQLException {
            ensureNamespaceExists(conn, tableId.getSchemaName());
            String sql = "CREATE TABLE IF NOT EXISTS "
                    + qualifyTable(tableId)
                    + " ("
                    + buildCreateTableBody(schema)
                    + ")";
            try (Statement st = conn.createStatement()) {
                st.execute(sql);
            }
        }

        @Override
        public String buildAddColumnSql(TableId tableId, Column column) {
            return "ALTER TABLE " + qualifyTable(tableId) + " ADD COLUMN " + columnDef(column);
        }

        @Override
        public String buildDropColumnSql(TableId tableId, String columnName) {
            return "ALTER TABLE " + qualifyTable(tableId) + " DROP COLUMN " + quoteIdentifier(columnName);
        }

        @Override
        public String buildAlterColumnTypeSql(TableId tableId, String columnName, DataType newType) {
            return "ALTER TABLE "
                    + qualifyTable(tableId)
                    + " MODIFY "
                    + quoteIdentifier(columnName)
                    + " "
                    + toSqlType(newType);
        }

        @Override
        public String buildUpsertSql(TableId tableId, Schema schema) {
            if (schema.primaryKeys().isEmpty()) {
                return buildPlainInsertSql(tableId, schema);
            }
            String selectSrc = schema.getColumns().stream()
                    .map(c -> "? AS " + quoteIdentifier(c.getName()))
                    .collect(Collectors.joining(", "));
            String onClause = schema.primaryKeys().stream()
                    .map(pk -> "t." + quoteIdentifier(pk) + " = s." + quoteIdentifier(pk))
                    .collect(Collectors.joining(" AND "));
            List<String> nonPkCols = schema.getColumnNames().stream()
                    .filter(c -> !schema.primaryKeys().contains(c))
                    .collect(Collectors.toList());
            String insertCols = schema.getColumnNames().stream()
                    .map(this::quoteIdentifier)
                    .collect(Collectors.joining(", "));
            String insertVals = schema.getColumnNames().stream()
                    .map(c -> "s." + quoteIdentifier(c))
                    .collect(Collectors.joining(", "));

            StringBuilder sb = new StringBuilder();
            sb.append("MERGE INTO ").append(qualifyTable(tableId)).append(" t ");
            sb.append("USING (SELECT ").append(selectSrc).append(" FROM DUAL) s ON (").append(onClause).append(") ");
            if (!nonPkCols.isEmpty()) {
                String updates = nonPkCols.stream()
                        .map(c -> "t." + quoteIdentifier(c) + " = s." + quoteIdentifier(c))
                        .collect(Collectors.joining(", "));
                sb.append("WHEN MATCHED THEN UPDATE SET ").append(updates).append(" ");
            }
            sb.append("WHEN NOT MATCHED THEN INSERT (").append(insertCols).append(") VALUES (").append(insertVals)
                    .append(")");
            return sb.toString();
        }
    }
}
