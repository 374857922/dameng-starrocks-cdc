package com.dm8.cdc.sink.jdbc;

import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.EnumSet;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import org.apache.flink.cdc.common.event.AddColumnEvent;
import org.apache.flink.cdc.common.event.AlterColumnTypeEvent;
import org.apache.flink.cdc.common.event.CreateTableEvent;
import org.apache.flink.cdc.common.event.DropColumnEvent;
import org.apache.flink.cdc.common.event.SchemaChangeEvent;
import org.apache.flink.cdc.common.event.SchemaChangeEventType;
import org.apache.flink.cdc.common.exceptions.SchemaEvolveException;
import org.apache.flink.cdc.common.sink.MetadataApplier;
import org.apache.flink.cdc.common.types.DataType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 通用 JDBC 目标端元数据执行器（负责 DDL 自动建表与 Schema 演进）。
 *
 * <p>
 * 运维说明：
 * <ul>
 * <li>收到 {@link CreateTableEvent} 时可在已有的目标库/Schema 中建表（受 {@code auto-create-table} 控制）。
 * <li>加列和修改列类型按目标方言演进；{@link DropColumnEvent} 只允许忽略，不执行物理删列。
 * <li>对加列操作做了幂等兜底：若目标列已存在（重复重放或人工提前加列），会记录日志并自动跳过而不中断作业。
 * </ul>
 */
public class JdbcMetadataApplier implements MetadataApplier {
    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(JdbcMetadataApplier.class);

    private final JdbcSinkConfig config;
    private final JdbcDialect dialect;
    private Set<SchemaChangeEventType> enabledTypes = EnumSet.of(
            SchemaChangeEventType.CREATE_TABLE,
            SchemaChangeEventType.ADD_COLUMN,
            SchemaChangeEventType.DROP_COLUMN,
            SchemaChangeEventType.ALTER_COLUMN_TYPE);

    public JdbcMetadataApplier(JdbcSinkConfig config) {
        this.config = config;
        this.dialect = JdbcDialect.of(config.getDialect());
    }

    @Override
    public MetadataApplier setAcceptedSchemaEvolutionTypes(Set<SchemaChangeEventType> schemaEvolutionTypes) {
        this.enabledTypes = schemaEvolutionTypes;
        return this;
    }

    @Override
    public boolean acceptsSchemaEvolutionType(SchemaChangeEventType schemaChangeEventType) {
        return enabledTypes.contains(schemaChangeEventType);
    }

    @Override
    public Set<SchemaChangeEventType> getSupportedSchemaEvolutionTypes() {
        return EnumSet.of(
                SchemaChangeEventType.CREATE_TABLE,
                SchemaChangeEventType.ADD_COLUMN,
                SchemaChangeEventType.DROP_COLUMN,
                SchemaChangeEventType.ALTER_COLUMN_TYPE);
    }

    @Override
    public void applySchemaChange(SchemaChangeEvent event) throws SchemaEvolveException {
        if (event instanceof DropColumnEvent drop) {
            if (config.getFence() != null) {
                throw new SchemaEvolveException(
                        event,
                        "Fenced mode requires precreated schema; DDL evolution disabled",
                        new IllegalStateException("Fenced mode prohibits schema evolution"));
            }
            if (!config.isIgnoreDropColumn()) {
                String message = "Automatic DROP COLUMN is disabled on JDBC sink (" + drop.tableId()
                        + " columns " + drop.getDroppedColumnNames()
                        + "): checkpoint recovery needs the original columns; enable ignore-drop-column=true or perform a controlled manual migration";
                throw new SchemaEvolveException(event, message, new IllegalStateException(message));
            }
        }
        try {
            if (event instanceof CreateTableEvent create) config.requireWritableSchema(create.getSchema());
            Class.forName(dialect.driverClassName());
        } catch (ClassNotFoundException e) {
            throw new SchemaEvolveException(event, "JDBC driver not found: " + dialect.driverClassName(), e);
        } catch (IllegalArgumentException e) {
            throw new SchemaEvolveException(event, e.getMessage(), e);
        }

        try (Connection conn =
                DriverManager.getConnection(config.getUrl(), config.getUsername(), config.getPassword())) {
            if (config.getFence() != null) {
                // Fenced mode deliberately permits no DDL, even a retry of an existing schema change.
                if (!(event instanceof CreateTableEvent cte))
                    throw new IllegalStateException("Fenced mode requires precreated schema; DDL evolution disabled");
                if (config.getFence().table().equalsIgnoreCase(cte.tableId().getTableName()))
                    throw new IllegalStateException("Lease table is reserved");
                conn.setTransactionIsolation(Connection.TRANSACTION_READ_COMMITTED);
                conn.setAutoCommit(false);
                try {
                    config.fenceTransaction(conn);
                    JdbcPrimaryKeyGuard.verify(
                            conn, dialect, cte.tableId(), cte.getSchema().primaryKeys());
                    conn.commit();
                } catch (Exception e) {
                    conn.rollback();
                    throw e;
                }
                return;
            }
            conn.setAutoCommit(true);
            if (event instanceof CreateTableEvent) {
                CreateTableEvent cte = (CreateTableEvent) event;
                if (config.isAutoCreateTable()) {
                    dialect.createTableIfNotExists(conn, cte.tableId(), cte.getSchema());
                }
                // CREATE IF NOT EXISTS cannot establish that a pre-existing table actually has the intended key.
                if (!cte.getSchema().primaryKeys().isEmpty()) {
                    JdbcPrimaryKeyGuard.verify(
                            conn, dialect, cte.tableId(), cte.getSchema().primaryKeys());
                }
                LOG.info("[JDBC Sink:{}] Verified target table {}", dialect.name(), cte.tableId());
            } else if (event instanceof AddColumnEvent) {
                AddColumnEvent ace = (AddColumnEvent) event;
                try (Statement st = conn.createStatement()) {
                    for (AddColumnEvent.ColumnWithPosition cwp : ace.getAddedColumns()) {
                        String sql = dialect.buildAddColumnSql(ace.tableId(), cwp.getAddColumn());
                        LOG.info("[JDBC Sink:{}] Applying DDL: {}", dialect.name(), sql);
                        try {
                            st.execute(sql);
                        } catch (SQLException ex) {
                            String msg = ex.getMessage() == null
                                    ? ""
                                    : ex.getMessage().toLowerCase();
                            if (msg.contains("duplicate") || msg.contains("already exists") || msg.contains("已存在")) {
                                LOG.info(
                                        "Column already exists in {}, skipping: {}",
                                        ace.tableId(),
                                        cwp.getAddColumn().getName());
                            } else {
                                throw ex;
                            }
                        }
                    }
                }
            } else if (event instanceof DropColumnEvent drop) {
                verifyRetainedColumns(conn, drop);
                LOG.warn(
                        "[JDBC Sink:{}] Skipped DROP COLUMN {} on {} (ignore-drop-column=true)",
                        dialect.name(),
                        drop.getDroppedColumnNames(),
                        drop.tableId());
            } else if (event instanceof AlterColumnTypeEvent) {
                AlterColumnTypeEvent alte = (AlterColumnTypeEvent) event;
                try (Statement st = conn.createStatement()) {
                    for (Map.Entry<String, DataType> e : alte.getTypeMapping().entrySet()) {
                        String sql = dialect.buildAlterColumnTypeSql(alte.tableId(), e.getKey(), e.getValue());
                        LOG.info("[JDBC Sink:{}] Applying DDL: {}", dialect.name(), sql);
                        st.execute(sql);
                    }
                }
            }
        } catch (Exception e) {
            throw new SchemaEvolveException(
                    event, "Failed to apply DDL on " + dialect.name() + " target: " + e.getMessage(), e);
        }
    }

    private void verifyRetainedColumns(Connection conn, DropColumnEvent drop) throws SQLException {
        var table = drop.tableId();
        var retained = new HashSet<String>();
        JdbcPrimaryKeyGuard.TargetTable target;
        boolean caseInsensitive =
                dialect instanceof JdbcDialect.MySqlDialect || dialect instanceof JdbcDialect.SqlServerDialect;
        try (Statement statement = conn.createStatement()) {
            statement.setQueryTimeout(30);
            try (var rows = statement.executeQuery("SELECT * FROM " + dialect.qualifyTable(table) + " WHERE 1=0")) {
                var columns = rows.getMetaData();
                target = JdbcPrimaryKeyGuard.resolveTable(conn, dialect, table, columns);
                for (int index = 1; index <= columns.getColumnCount(); index++) {
                    String column = columns.getColumnName(index);
                    if (matchesDroppedColumn(drop, column, caseInsensitive)) {
                        retained.add(column);
                    }
                }
            }
        }

        var metadata = conn.getMetaData();
        String escape = metadata.getSearchStringEscape();
        try (var rows = metadata.getColumns(
                target.catalog(),
                metadataPattern(target.schema(), escape),
                metadataPattern(target.name(), escape),
                "%")) {
            if (rows == null) throw new SQLException("Target column metadata is unavailable for " + table);
            while (rows.next()) {
                String column = rows.getString("COLUMN_NAME");
                if (!matchesDroppedColumn(drop, column, caseInsensitive)) continue;
                JdbcPrimaryKeyGuard.requireTable(rows, target.catalog(), target.schema(), target.name(), table);
                String defaultValue = rows.getString("COLUMN_DEF");
                boolean hasDefault = defaultValue != null
                        && !defaultValue.isBlank()
                        && !defaultValue
                                .replace("(", "")
                                .replace(")", "")
                                .strip()
                                .equalsIgnoreCase("NULL");
                if (rows.getInt("NULLABLE") != DatabaseMetaData.columnNullable
                        && !hasDefault
                        && !"YES".equalsIgnoreCase(rows.getString("IS_AUTOINCREMENT"))
                        && !"YES".equalsIgnoreCase(rows.getString("IS_GENERATEDCOLUMN"))) {
                    throw new SQLException("Cannot retain target column " + table + "." + column
                            + " after source DROP COLUMN: new rows omit it. Make the target column nullable"
                            + " or give it a usable default before resuming from the checkpoint");
                }
                retained.remove(column);
            }
        }
        if (!retained.isEmpty()) {
            throw new SQLException(
                    "Cannot verify that new rows can omit retained columns " + retained + " on " + table);
        }
    }

    private static boolean matchesDroppedColumn(DropColumnEvent drop, String column, boolean caseInsensitive) {
        return drop.getDroppedColumnNames().stream()
                .anyMatch(dropped -> caseInsensitive ? dropped.equalsIgnoreCase(column) : dropped.equals(column));
    }

    private static String metadataPattern(String name, String escape) throws SQLException {
        if (name == null) return null;
        if (escape == null || escape.isEmpty()) {
            if (name.contains("_") || name.contains("%")) {
                throw new SQLException("JDBC driver cannot escape the target metadata pattern for " + name);
            }
            return name;
        }
        return name.replace(escape, escape + escape).replace("_", escape + "_").replace("%", escape + "%");
    }
}
