package com.dm8.cdc.connector.schema;

import com.dm8.cdc.connector.config.DamengSourceConfig;
import org.apache.flink.cdc.common.event.AddColumnEvent;
import org.apache.flink.cdc.common.event.AlterColumnTypeEvent;
import org.apache.flink.cdc.common.event.DropColumnEvent;
import org.apache.flink.cdc.common.event.SchemaChangeEvent;
import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.common.schema.Column;
import org.apache.flink.cdc.common.schema.PhysicalColumn;
import org.apache.flink.cdc.common.schema.Schema;
import org.apache.flink.cdc.common.types.DataType;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * 达梦 8 表元数据读取与 DDL Schema 差异比对器。
 *
 * <p>
 * 职责：
 * <ul>
 * <li>从
 * {@code ALL_TABLES}、{@code ALL_TAB_COLUMNS}、{@code ALL_CONSTRAINTS}、{@code ALL_CONS_COLUMNS}
 * 及注释视图加载完整表结构与主键。
 * <li>当 LogMiner 捕获到 DDL（如 {@code ALTER TABLE}）时，通过 {@link #diffSchemas}
 * 对比新旧结构，
 * 自动生成 Flink CDC 3.x 标准
 * {@link AddColumnEvent}、{@link DropColumnEvent}、{@link AlterColumnTypeEvent}
 * 实现下游自动演进。
 * </ul>
 */
public class DamengSchemaResolver {

    static {
        try {
            Class.forName("dm.jdbc.driver.DmDriver");
        } catch (ClassNotFoundException e) {
            throw new IllegalStateException("Dameng JDBC driver (dm.jdbc.driver.DmDriver) not found", e);
        }
    }

    private final DamengSourceConfig config;

    public DamengSchemaResolver(DamengSourceConfig config) {
        this.config = config;
    }

    public Connection openConnection() throws SQLException {
        return DriverManager.getConnection(
                config.getJdbcUrl(), config.getUsername(), config.getPassword());
    }

    public List<String> listSchemas(Connection conn) throws SQLException {
        List<String> schemas = new ArrayList<>();
        String sql = "SELECT DISTINCT OWNER FROM ALL_TABLES "
                + "WHERE OWNER NOT IN ('SYS','SYSAUDITOR','SYSSSO','CTISYS') "
                + "ORDER BY OWNER";
        try (Statement st = conn.createStatement();
                ResultSet rs = st.executeQuery(sql)) {
            while (rs.next()) {
                schemas.add(rs.getString(1));
            }
        }
        return schemas;
    }

    public List<TableId> listMatchedTables(Connection conn) throws SQLException {
        List<TableId> tables = new ArrayList<>();
        String sql = "SELECT OWNER, TABLE_NAME FROM ALL_TABLES "
                + "WHERE OWNER NOT IN ('SYS','SYSAUDITOR','SYSSSO','CTISYS') "
                + "AND TABLE_NAME NOT LIKE '##%' "
                + "ORDER BY OWNER, TABLE_NAME";
        try (Statement st = conn.createStatement();
                ResultSet rs = st.executeQuery(sql)) {
            while (rs.next()) {
                String owner = rs.getString(1);
                String tableName = rs.getString(2);
                if (config.matchesTable(owner, tableName)) {
                    tables.add(TableId.tableId(owner, tableName));
                }
            }
        }
        return tables;
    }

    public Schema loadTableSchema(Connection conn, TableId tableId) throws SQLException {
        String owner = tableId.getSchemaName();
        String tableName = tableId.getTableName();

        List<String> primaryKeys = loadPrimaryKeys(conn, owner, tableName);
        Set<String> pkSet = new HashSet<>(primaryKeys);
        Map<String, String> colComments = loadColumnComments(conn, owner, tableName);
        String tableComment = loadTableComment(conn, owner, tableName);

        Schema.Builder builder = Schema.newBuilder();
        String colSql = "SELECT COLUMN_NAME, DATA_TYPE, DATA_LENGTH, DATA_PRECISION, DATA_SCALE, NULLABLE "
                + "FROM ALL_TAB_COLUMNS "
                + "WHERE OWNER = ? AND TABLE_NAME = ? "
                + "ORDER BY COLUMN_ID ASC";
        int colCount = 0;
        try (PreparedStatement ps = conn.prepareStatement(colSql)) {
            ps.setString(1, owner);
            ps.setString(2, tableName);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    String colName = rs.getString("COLUMN_NAME");
                    String dataType = rs.getString("DATA_TYPE");
                    Integer dataLength = getNullableInt(rs, "DATA_LENGTH");
                    Integer dataPrecision = getNullableInt(rs, "DATA_PRECISION");
                    Integer dataScale = getNullableInt(rs, "DATA_SCALE");
                    boolean nullable = !"N".equalsIgnoreCase(rs.getString("NULLABLE")) && !pkSet.contains(colName);

                    DataType flinkType = DamengTypeMapper.toFlinkDataType(
                            dataType, dataLength, dataPrecision, dataScale, nullable);
                    String comment = colComments.get(colName);
                    if (comment != null && !comment.isEmpty()) {
                        builder.physicalColumn(colName, flinkType, comment);
                    } else {
                        builder.physicalColumn(colName, flinkType);
                    }
                    colCount++;
                }
            }
        }
        if (colCount == 0) {
            throw new SQLException("Table not found or has no columns in Dameng 8: " + tableId);
        }
        if (!primaryKeys.isEmpty()) {
            builder.primaryKey(primaryKeys);
        }
        if (tableComment != null && !tableComment.isEmpty()) {
            builder.comment(tableComment);
        }
        return builder.build();
    }

    /** Returns COLUMN_NAME → DM8 DATA_TYPE in column order, used to reject unsupported Debezium types. */
    public Map<String, String> loadColumnTypes(Connection conn, TableId tableId) throws SQLException {
        Map<String, String> types = new LinkedHashMap<>();
        String sql = "SELECT COLUMN_NAME, DATA_TYPE FROM ALL_TAB_COLUMNS "
                + "WHERE OWNER = ? AND TABLE_NAME = ? ORDER BY COLUMN_ID ASC";
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, tableId.getSchemaName());
            ps.setString(2, tableId.getTableName());
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    types.put(rs.getString(1), rs.getString(2));
                }
            }
        }
        return types;
    }

    private List<String> loadPrimaryKeys(Connection conn, String owner, String tableName)
            throws SQLException {
        List<String> pks = new ArrayList<>();
        String sql = "SELECT cc.COLUMN_NAME "
                + "FROM ALL_CONSTRAINTS c "
                + "JOIN ALL_CONS_COLUMNS cc "
                + "  ON c.OWNER = cc.OWNER AND c.CONSTRAINT_NAME = cc.CONSTRAINT_NAME "
                + "WHERE c.OWNER = ? AND c.TABLE_NAME = ? AND c.CONSTRAINT_TYPE = 'P' "
                + "ORDER BY cc.POSITION ASC";
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, owner);
            ps.setString(2, tableName);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    pks.add(rs.getString(1));
                }
            }
        }
        return pks;
    }

    private Map<String, String> loadColumnComments(Connection conn, String owner, String tableName) {
        Map<String, String> comments = new HashMap<>();
        String sql = "SELECT COLUMN_NAME, COMMENTS FROM ALL_COL_COMMENTS WHERE OWNER = ? AND TABLE_NAME = ?";
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, owner);
            ps.setString(2, tableName);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    String c = rs.getString(2);
                    if (c != null && !c.isEmpty()) {
                        comments.put(rs.getString(1), c);
                    }
                }
            }
        } catch (SQLException ignored) {
            // Comments are optional metadata
        }
        return comments;
    }

    private String loadTableComment(Connection conn, String owner, String tableName) {
        String sql = "SELECT COMMENTS FROM ALL_TAB_COMMENTS WHERE OWNER = ? AND TABLE_NAME = ?";
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, owner);
            ps.setString(2, tableName);
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next()) {
                    return rs.getString(1);
                }
            }
        } catch (SQLException ignored) {
            // Optional metadata
        }
        return null;
    }

    private static Integer getNullableInt(ResultSet rs, String col) throws SQLException {
        Object o = rs.getObject(col);
        if (o == null) {
            return null;
        }
        return ((Number) o).intValue();
    }

    /**
     * Computes Flink CDC 3.x {@link SchemaChangeEvent}s (ADD/DROP/ALTER COLUMN)
     * between an old
     * cached schema and a freshly loaded schema after a DDL event.
     */
    public static List<SchemaChangeEvent> diffSchemas(
            TableId tableId, Schema oldSchema, Schema newSchema) {
        List<SchemaChangeEvent> events = new ArrayList<>();

        Map<String, Column> oldCols = new LinkedHashMap<>();
        for (Column c : oldSchema.getColumns()) {
            oldCols.put(c.getName(), c);
        }
        Map<String, Column> newCols = new LinkedHashMap<>();
        for (Column c : newSchema.getColumns()) {
            newCols.put(c.getName(), c);
        }

        // 1. Added columns
        List<AddColumnEvent.ColumnWithPosition> added = new ArrayList<>();
        for (Column newCol : newSchema.getColumns()) {
            if (!oldCols.containsKey(newCol.getName())) {
                Column colToAdd = PhysicalColumn.physicalColumn(
                        newCol.getName(),
                        newCol.getType(),
                        newCol.getComment(),
                        newCol.getDefaultValueExpression());
                added.add(AddColumnEvent.last(colToAdd));
            }
        }
        if (!added.isEmpty()) {
            events.add(new AddColumnEvent(tableId, added));
        }

        // 2. Dropped columns
        List<String> dropped = new ArrayList<>();
        for (Column oldCol : oldSchema.getColumns()) {
            if (!newCols.containsKey(oldCol.getName())) {
                dropped.add(oldCol.getName());
            }
        }
        if (!dropped.isEmpty()) {
            events.add(new DropColumnEvent(tableId, dropped));
        }

        // 3. Altered column types
        Map<String, DataType> alteredTypes = new LinkedHashMap<>();
        Map<String, DataType> oldTypes = new LinkedHashMap<>();
        for (Column newCol : newSchema.getColumns()) {
            Column oldCol = oldCols.get(newCol.getName());
            if (oldCol != null && !oldCol.getType().equals(newCol.getType())) {
                alteredTypes.put(newCol.getName(), newCol.getType());
                oldTypes.put(newCol.getName(), oldCol.getType());
            }
        }
        if (!alteredTypes.isEmpty()) {
            events.add(new AlterColumnTypeEvent(tableId, alteredTypes, oldTypes));
        }

        return events;
    }
}
