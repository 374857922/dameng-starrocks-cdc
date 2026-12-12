package com.dm8.cdc.kingbase;

import com.dm8.cdc.connector.config.DamengSourceConfig;
import com.dm8.cdc.connector.schema.DamengTypeMapper;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.regex.Pattern;
import org.apache.flink.cdc.common.configuration.ConfigOption;
import org.apache.flink.cdc.common.configuration.Configuration;
import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.common.schema.Schema;
import org.apache.flink.cdc.common.source.MetadataAccessor;

/**
 * 人大金仓 KingbaseES (V8/V9) 表清单与表结构读取，供 {@code kingbase-debezium} 数据源使用。
 * 选项集合与 {@code kingbase-debezium} 的 YAML 选项一致。
 */
public final class KingbaseMetadataAccessor implements MetadataAccessor {
    private final String jdbcUrl;
    private final String username;
    private final String password;
    private final String databaseName;
    private final List<Pattern> includes;
    private final List<Pattern> excludes;

    public KingbaseMetadataAccessor(Configuration config) {
        this.databaseName = config.get(KingbaseDataSourceOptions.DATABASE_NAME);
        this.jdbcUrl = String.format(
                "jdbc:kingbase8://%s:%d/%s",
                config.get(KingbaseDataSourceOptions.HOSTNAME),
                config.get(KingbaseDataSourceOptions.PORT),
                databaseName);
        this.username = config.get(KingbaseDataSourceOptions.USERNAME);
        this.password = config.get(KingbaseDataSourceOptions.PASSWORD);
        this.includes = compileAll(DamengSourceConfig.splitPatterns(config.get(KingbaseDataSourceOptions.TABLES)));
        this.excludes =
                compileAll(DamengSourceConfig.splitPatterns(config.get(KingbaseDataSourceOptions.TABLES_EXCLUDE)));
    }

    public static Set<ConfigOption<?>> requiredOptions() {
        return Set.of(
                KingbaseDataSourceOptions.HOSTNAME,
                KingbaseDataSourceOptions.USERNAME,
                KingbaseDataSourceOptions.PASSWORD,
                KingbaseDataSourceOptions.TABLES);
    }

    public static Set<ConfigOption<?>> optionalOptions() {
        return Set.of(
                KingbaseDataSourceOptions.PORT,
                KingbaseDataSourceOptions.DATABASE_NAME,
                KingbaseDataSourceOptions.TABLES_EXCLUDE,
                KingbaseDataSourceOptions.SLOT_NAME,
                KingbaseDataSourceOptions.DECODING_PLUGIN_NAME,
                KingbaseDataSourceOptions.SCAN_STARTUP_MODE,
                KingbaseDataSourceOptions.POLL_INTERVAL_MS,
                KingbaseDataSourceOptions.SNAPSHOT_FETCH_SIZE,
                KingbaseDataSourceOptions.SCHEMA_CHANGE_ENABLED,
                KingbaseDataSourceOptions.SERVER_TIME_ZONE);
    }

    @Override
    public List<String> listNamespaces() {
        return List.of(databaseName);
    }

    @Override
    public List<String> listSchemas(String namespace) {
        return List.of("public");
    }

    @Override
    public List<TableId> listTables(String namespace, String schemaName) {
        try (Connection conn = openConnection()) {
            List<TableId> all = listMatchedTables(conn);
            if (schemaName == null || schemaName.isBlank()) return all;
            return all.stream()
                    .filter(t -> schemaName.equals(t.getSchemaName()))
                    .toList();
        } catch (SQLException e) {
            throw new RuntimeException("Failed to list KingbaseES tables", e);
        }
    }

    @Override
    public Schema getTableSchema(TableId tableId) {
        try (Connection conn = openConnection()) {
            return loadTableSchema(conn, tableId);
        } catch (SQLException e) {
            throw new RuntimeException("Failed to get KingbaseES schema for " + tableId, e);
        }
    }

    private Connection openConnection() throws SQLException {
        try {
            Class.forName("com.kingbase8.Driver");
        } catch (ClassNotFoundException e) {
            throw new SQLException("KingbaseES JDBC driver (com.kingbase8.Driver) not found", e);
        }
        return DriverManager.getConnection(jdbcUrl, username, password);
    }

    private List<TableId> listMatchedTables(Connection conn) throws SQLException {
        List<TableId> list = new ArrayList<>();
        String sql = "SELECT table_schema, table_name FROM information_schema.tables "
                + "WHERE table_type = 'BASE TABLE' "
                + "  AND table_schema NOT IN ('pg_catalog','information_schema','sys','sysmac','sysaudit','anon') "
                + "ORDER BY table_schema, table_name";
        try (Statement st = conn.createStatement();
                ResultSet rs = st.executeQuery(sql)) {
            while (rs.next()) {
                String schema = rs.getString(1);
                String table = rs.getString(2);
                if (matchesTable(schema, table)) {
                    list.add(TableId.tableId(schema, table));
                }
            }
        }
        return list;
    }

    boolean matchesTable(String schema, String table) {
        if (schema == null || table == null) return false;
        String full = schema + "." + table;
        String fullWithDb = databaseName + "." + schema + "." + table;
        boolean included = includes.stream()
                .anyMatch(
                        p -> p.matcher(full).matches() || p.matcher(fullWithDb).matches());
        return included
                && excludes.stream()
                        .noneMatch(p -> p.matcher(full).matches()
                                || p.matcher(fullWithDb).matches());
    }

    private static List<Pattern> compileAll(List<String> rawList) {
        List<Pattern> list = new ArrayList<>();
        for (String raw : rawList) {
            String t = raw.trim();
            if (!t.contains("*") && !t.contains("[") && !t.contains("(") && !t.contains("\\")) {
                list.add(Pattern.compile("^" + Pattern.quote(t) + "$"));
            } else {
                list.add(Pattern.compile("^" + t + "$"));
            }
        }
        return List.copyOf(list);
    }

    private static Schema loadTableSchema(Connection conn, TableId tableId) throws SQLException {
        String schemaName = tableId.getSchemaName();
        String tableName = tableId.getTableName();

        List<String> pks = new ArrayList<>();
        String pkSql = "SELECT kcu.column_name "
                + "FROM information_schema.table_constraints tc "
                + "JOIN information_schema.key_column_usage kcu "
                + "  ON tc.constraint_name = kcu.constraint_name "
                + "  AND tc.table_schema = kcu.table_schema "
                + "WHERE tc.constraint_type = 'PRIMARY KEY' "
                + "  AND tc.table_schema = ? AND tc.table_name = ? "
                + "ORDER BY kcu.ordinal_position";
        try (PreparedStatement ps = conn.prepareStatement(pkSql)) {
            ps.setString(1, schemaName);
            ps.setString(2, tableName);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) pks.add(rs.getString(1));
            }
        }
        Set<String> pkSet = new HashSet<>(pks);

        Schema.Builder builder = Schema.newBuilder();
        String colSql =
                "SELECT column_name, data_type, character_maximum_length, numeric_precision, numeric_scale, is_nullable "
                        + "FROM information_schema.columns "
                        + "WHERE table_schema = ? AND table_name = ? "
                        + "ORDER BY ordinal_position";
        try (PreparedStatement ps = conn.prepareStatement(colSql)) {
            ps.setString(1, schemaName);
            ps.setString(2, tableName);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    String colName = rs.getString("column_name");
                    String rawType = mapKingbaseTypeName(rs.getString("data_type"));
                    Integer len = getNullableInt(rs, "character_maximum_length");
                    Integer prec = getNullableInt(rs, "numeric_precision");
                    Integer scale = getNullableInt(rs, "numeric_scale");
                    boolean nullable = !"NO".equalsIgnoreCase(rs.getString("is_nullable")) && !pkSet.contains(colName);
                    builder.physicalColumn(
                            colName, DamengTypeMapper.toFlinkDataType(rawType, len, prec, scale, nullable));
                }
            }
        }
        if (!pks.isEmpty()) {
            builder.primaryKey(pks);
        }
        return builder.build();
    }

    private static String mapKingbaseTypeName(String pgType) {
        if (pgType == null) return "VARCHAR";
        String lower = pgType.toLowerCase();
        if (lower.contains("character varying") || lower.equals("varchar")) return "VARCHAR";
        if (lower.equals("character") || lower.equals("bpchar")) return "CHAR";
        if (lower.startsWith("timestamp")) return "TIMESTAMP";
        if (lower.startsWith("time")) return "TIME";
        if (lower.equals("bytea")) return "VARBINARY";
        if (lower.equals("double precision")) return "DOUBLE";
        if (lower.equals("real")) return "FLOAT";
        if (lower.equals("numeric")) return "DECIMAL";
        return pgType.toUpperCase();
    }

    private static Integer getNullableInt(ResultSet rs, String col) throws SQLException {
        Object o = rs.getObject(col);
        return o == null ? null : ((Number) o).intValue();
    }
}
