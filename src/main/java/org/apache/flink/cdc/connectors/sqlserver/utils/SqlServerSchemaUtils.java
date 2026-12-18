/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.cdc.connectors.sqlserver.utils;

import io.debezium.connector.sqlserver.SqlServerConnection;
import io.debezium.jdbc.JdbcConnection;
import io.debezium.relational.Table;
import io.debezium.relational.history.TableChanges;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.stream.Collectors;
import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.common.schema.Column;
import org.apache.flink.cdc.common.schema.Schema;
import org.apache.flink.cdc.connectors.sqlserver.source.config.SqlServerSourceConfig;
import org.apache.flink.cdc.connectors.sqlserver.source.dialect.SqlServerDialect;
import org.apache.flink.cdc.connectors.sqlserver.source.utils.SqlServerConnectionUtils;
import org.apache.flink.table.api.ValidationException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Override of Apache Flink CDC 3.7.0 {@code SqlServerSchemaUtils}.
 *
 * <p>Fixes {@link #validateSqlServerAgentRunning(SqlServerSourceConfig)} for localized (Chinese /
 * mixed Chinese-English) SQL Server 2012+ installations where {@code sys.dm_server_services}
 * reports localized {@code servicename} (e.g. {@code SQL Server 代理 (MSSQLSERVER)}) and localized
 * {@code status_desc} (e.g. {@code 正在运行}) instead of English {@code SQL Server Agent (...)} and
 * {@code Running}.
 */
public class SqlServerSchemaUtils {

    private static final Logger LOG = LoggerFactory.getLogger(SqlServerSchemaUtils.class);

    private static final String SQL_SERVER_AGENT_STATUS_QUERY =
            "SELECT servicename, filename, status, status_desc FROM sys.dm_server_services";

    public static List<String> listSchemas(SqlServerSourceConfig sourceConfig, String dbName) {
        try (JdbcConnection jdbc = getSqlServerDialect(sourceConfig).openJdbcConnection(sourceConfig)) {
            return listSchemas(jdbc, dbName);
        } catch (SQLException e) {
            throw new RuntimeException("Error to list schemas: " + e.getMessage(), e);
        }
    }

    public static List<String> listNamespaces(SqlServerSourceConfig sourceConfig) {
        try (JdbcConnection jdbc = getSqlServerDialect(sourceConfig).openJdbcConnection(sourceConfig)) {
            return listNamespaces(jdbc);
        } catch (SQLException e) {
            throw new RuntimeException("Error to list namespaces: " + e.getMessage(), e);
        }
    }

    public static void validateSqlServerAgentRunning(SqlServerSourceConfig sourceConfig) {
        try (JdbcConnection jdbc = getSqlServerDialect(sourceConfig).openJdbcConnection(sourceConfig)) {
            Boolean running = jdbc.queryAndMap(SQL_SERVER_AGENT_STATUS_QUERY, SqlServerSchemaUtils::isAgentRowRunning);
            if (!Boolean.TRUE.equals(running)) {
                throw new ValidationException(
                        "SQL Server Agent is not running. Please start SQL Server Agent before creating the SQL Server pipeline.");
            }
        } catch (SQLException e) {
            throw new ValidationException(
                    "Failed to validate SQL Server Agent status from sys.dm_server_services.", e);
        }
    }

    private static boolean isAgentRowRunning(ResultSet rs) throws SQLException {
        while (rs.next()) {
            String serviceName = rs.getString(1);
            String fileName = rs.getString(2);
            if (!isSqlServerAgentService(serviceName, fileName)) {
                continue;
            }
            int status = rs.getInt(3);
            boolean statusWasNull = rs.wasNull();
            String statusDesc = rs.getString(4);
            if (isSqlServerAgentRunningStatus(statusWasNull ? null : status, statusDesc)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Recognizes SQL Server Agent rows across English, Simplified/Traditional Chinese, and mixed
     * installations (including Windows {@code filename} values carrying {@code -i INSTANCE} args).
     */
    public static boolean isSqlServerAgentService(String serviceName, String fileName) {
        if (fileName != null && !fileName.isBlank()) {
            String trimmed = fileName.strip();
            String binaryPath;
            if (trimmed.startsWith("\"")) {
                int endQuote = trimmed.indexOf('"', 1);
                binaryPath = endQuote > 1 ? trimmed.substring(1, endQuote) : trimmed.substring(1);
            } else {
                int exeIdx = trimmed.toLowerCase(Locale.ROOT).indexOf(".exe");
                if (exeIdx > 0) {
                    binaryPath = trimmed.substring(0, exeIdx + 4);
                } else {
                    int spaceIdx = trimmed.indexOf(' ');
                    binaryPath = spaceIdx > 0 ? trimmed.substring(0, spaceIdx) : trimmed;
                }
            }
            String normalized = binaryPath.replace('\\', '/').strip();
            String executable = normalized.substring(normalized.lastIndexOf('/') + 1);
            if ("sqlagent.exe".equalsIgnoreCase(executable) || "sqlagent".equalsIgnoreCase(executable)) {
                return true;
            }
        }
        if (serviceName == null || serviceName.isBlank()) {
            return false;
        }
        String base = serviceName.split("[(（]", 2)[0].strip().replaceAll("\\s+", " ").toLowerCase(Locale.ROOT);
        return switch (base) {
            case "sql server agent", "sql server 代理", "sql server 代理程式", "sqlserveragent" -> true;
            default -> false;
        };
    }

    /**
     * Language-independent status check: Windows SCM {@code status = 4} means Running, with text
     * fallback for English/Chinese {@code status_desc}.
     */
    public static boolean isSqlServerAgentRunningStatus(Integer status, String statusDesc) {
        if (status != null) {
            return status == 4;
        }
        if (statusDesc == null) {
            return false;
        }
        String desc = statusDesc.strip();
        return "Running".equalsIgnoreCase(desc) || desc.contains("正在运行") || desc.contains("執行中");
    }

    public static List<TableId> listTables(
            SqlServerSourceConfig sourceConfig, String dbName, String schemaName) {
        try (JdbcConnection jdbc = getSqlServerDialect(sourceConfig).openJdbcConnection(sourceConfig)) {
            List<String> databases =
                    dbName != null ? Collections.singletonList(dbName) : sourceConfig.getDatabaseList();
            List<io.debezium.relational.TableId> tableIds =
                    SqlServerConnectionUtils.listTables(jdbc, sourceConfig.getTableFilters(), databases);
            return tableIds.stream()
                    .filter(tableId -> schemaName == null || schemaName.equalsIgnoreCase(tableId.schema()))
                    .map(SqlServerSchemaUtils::toCdcTableId)
                    .collect(Collectors.toList());
        } catch (SQLException e) {
            throw new RuntimeException("Error to list tables: " + e.getMessage(), e);
        }
    }

    public static Schema getTableSchema(SqlServerSourceConfig sourceConfig, TableId tableId) {
        SqlServerDialect dialect = getSqlServerDialect(sourceConfig);
        try (JdbcConnection jdbc = dialect.openJdbcConnection(sourceConfig)) {
            return getTableSchema(tableId, (SqlServerConnection) jdbc, dialect);
        } catch (SQLException e) {
            throw new RuntimeException("Error to get table schema: " + e.getMessage(), e);
        }
    }

    public static SqlServerDialect getSqlServerDialect(SqlServerSourceConfig sourceConfig) {
        return new SqlServerDialect(sourceConfig);
    }

    public static List<String> listSchemas(JdbcConnection jdbc, String dbName) throws SQLException {
        LOG.info("Read list of available schemas");
        final List<String> schemaNames = new ArrayList<>();
        String query = String.format("SELECT SCHEMA_NAME FROM %s.INFORMATION_SCHEMA.SCHEMATA", quote(dbName));
        jdbc.query(
                query,
                rs -> {
                    while (rs.next()) {
                        schemaNames.add(rs.getString(1));
                    }
                });
        LOG.info("\t list of available schemas are: {}", schemaNames);
        return schemaNames;
    }

    public static List<String> listNamespaces(JdbcConnection jdbc) throws SQLException {
        LOG.info("Read list of available namespaces (databases)");
        final List<String> databaseNames = new ArrayList<>();
        jdbc.query(
                "SELECT name FROM sys.databases",
                rs -> {
                    while (rs.next()) {
                        databaseNames.add(rs.getString(1));
                    }
                });
        LOG.info("\t list of available namespaces are: {}", databaseNames);
        return databaseNames;
    }

    public static String quote(String dbOrTableName) {
        return "[" + dbOrTableName.replace("]", "]]") + "]";
    }

    public static Schema getTableSchema(
            TableId tableId, SqlServerConnection jdbc, SqlServerDialect dialect) {
        io.debezium.relational.TableId dbzTableId = toDbzTableId(tableId);
        return getTableSchema(dbzTableId, jdbc, dialect);
    }

    public static Schema getTableSchema(
            io.debezium.relational.TableId tableId, SqlServerConnection jdbc, SqlServerDialect dialect) {
        try {
            TableChanges.TableChange tableSchema = dialect.queryTableSchema(jdbc, tableId);
            if (tableSchema == null || tableSchema.getTable() == null) {
                throw new RuntimeException("Failed to query table schema for table: " + tableId);
            }
            return toSchema(tableSchema.getTable());
        } catch (Exception e) {
            throw new RuntimeException("Failed to get table schema for table: " + tableId, e);
        }
    }

    public static Schema toSchema(Table table) {
        List<Column> columns =
                table.columns().stream().map(SqlServerSchemaUtils::toColumn).collect(Collectors.toList());
        return Schema.newBuilder()
                .setColumns(columns)
                .primaryKey(table.primaryKeyColumnNames())
                .comment(table.comment())
                .build();
    }

    public static Column toColumn(io.debezium.relational.Column column) {
        if (column.defaultValueExpression().isPresent()) {
            String defaultValue = normalizeDefaultValueExpression(column.defaultValueExpression().get());
            return Column.physicalColumn(
                    column.name(), SqlServerTypeUtils.fromDbzColumn(column), column.comment(), defaultValue);
        }
        return Column.physicalColumn(
                column.name(), SqlServerTypeUtils.fromDbzColumn(column), column.comment());
    }

    private static String normalizeDefaultValueExpression(String defaultValueExpression) {
        if (defaultValueExpression == null) {
            return null;
        }
        String trimmed = defaultValueExpression.trim();
        if (trimmed.isEmpty()) {
            return trimmed;
        }
        String unwrapped = stripOuterParentheses(trimmed);
        return unquoteSqlServerStringLiteral(unwrapped);
    }

    private static String stripOuterParentheses(String expr) {
        String current = expr;
        while (isWrappedByParentheses(current)) {
            current = current.substring(1, current.length() - 1).trim();
        }
        return current;
    }

    private static boolean isWrappedByParentheses(String expr) {
        if (expr.length() < 2 || expr.charAt(0) != '(' || expr.charAt(expr.length() - 1) != ')') {
            return false;
        }
        int depth = 0;
        boolean inSingleQuote = false;
        for (int i = 0; i < expr.length(); i++) {
            char c = expr.charAt(i);
            if (c == '\'') {
                if (inSingleQuote && i + 1 < expr.length() && expr.charAt(i + 1) == '\'') {
                    i++;
                } else {
                    inSingleQuote = !inSingleQuote;
                }
            } else if (!inSingleQuote) {
                if (c == '(') {
                    depth++;
                } else if (c == ')') {
                    depth--;
                    if (depth == 0 && i < expr.length() - 1) {
                        return false;
                    }
                }
            }
        }
        return depth == 0 && !inSingleQuote;
    }

    private static String unquoteSqlServerStringLiteral(String expr) {
        String trimmed = expr.trim();
        if (trimmed.isEmpty()) {
            return trimmed;
        }
        int quoteStart = -1;
        if (trimmed.startsWith("N'") || trimmed.startsWith("n'")) {
            quoteStart = 1;
        } else if (trimmed.charAt(0) == '\'') {
            quoteStart = 0;
        }
        if (quoteStart < 0 || trimmed.charAt(quoteStart) != '\'') {
            return expr;
        }
        StringBuilder sb = new StringBuilder();
        for (int i = quoteStart + 1; i < trimmed.length(); i++) {
            char c = trimmed.charAt(i);
            if (c == '\'') {
                if (i + 1 < trimmed.length() && trimmed.charAt(i + 1) == '\'') {
                    sb.append('\'');
                    i++;
                } else if (i == trimmed.length() - 1) {
                    return sb.toString();
                } else {
                    return expr;
                }
            } else {
                sb.append(c);
            }
        }
        return expr;
    }

    public static io.debezium.relational.TableId toDbzTableId(TableId tableId) {
        return new io.debezium.relational.TableId(
                tableId.getNamespace(), tableId.getSchemaName(), tableId.getTableName());
    }

    public static TableId toCdcTableId(io.debezium.relational.TableId tableId) {
        String catalog = tableId.catalog();
        String schema = tableId.schema();
        String table = tableId.table();
        LOG.debug("Converting Debezium TableId to CDC TableId - catalog: {}, schema: {}, table: {}", catalog, schema, table);
        return TableId.tableId(catalog, schema, table);
    }
}
