package com.dm8.cdc.flinksource;

import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import java.util.TreeMap;
import org.apache.flink.cdc.common.configuration.ConfigOption;
import org.apache.flink.cdc.common.configuration.ConfigOptions;
import org.apache.flink.cdc.common.event.Event;
import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.common.factories.DataSourceFactory;
import org.apache.flink.cdc.common.factories.FactoryHelper;
import org.apache.flink.cdc.common.schema.Schema;
import org.apache.flink.cdc.common.source.DataSource;
import org.apache.flink.cdc.common.source.FlinkSourceProvider;
import org.apache.flink.cdc.common.source.MetadataAccessor;
import org.apache.flink.cdc.common.types.DataType;
import org.apache.flink.cdc.common.types.DataTypes;
import org.apache.flink.cdc.connectors.base.options.StartupOptions;
import org.apache.flink.cdc.connectors.db2.source.Db2SourceBuilder;

/**
 * {@code db2-cdc}: adapts the official Flink CDC Db2 incremental (FLIP-27) source to the pipeline API.
 *
 * <p>Startup modes {@code initial} (parallel chunked snapshot, then the ASN capture tables) and
 * {@code latest-offset}. The source is parallel. Every table needs a primary key and must be enabled for SQL
 * replication (ASN capture); events are converted by {@link DebeziumPipelineDeserializer}. DDL is not propagated:
 * Db2 schema changes are ignored, and the capture tables must be re-initialised by the DBA after a DDL anyway.
 */
public final class Db2CdcSourceFactory implements DataSourceFactory {
    static final String IDENTIFIER = "db2-cdc";

    private static final ConfigOption<String> HOSTNAME =
            ConfigOptions.key("hostname").stringType().noDefaultValue();
    private static final ConfigOption<Integer> PORT =
            ConfigOptions.key("port").intType().defaultValue(50000);
    private static final ConfigOption<String> USERNAME =
            ConfigOptions.key("username").stringType().noDefaultValue();
    private static final ConfigOption<String> PASSWORD =
            ConfigOptions.key("password").stringType().noDefaultValue();
    private static final ConfigOption<String> DATABASE =
            ConfigOptions.key("database-name").stringType().noDefaultValue();
    private static final ConfigOption<String> TABLES =
            ConfigOptions.key("tables").stringType().noDefaultValue();
    private static final ConfigOption<String> STARTUP =
            ConfigOptions.key("scan.startup.mode").stringType().defaultValue("initial");
    private static final ConfigOption<String> TIME_ZONE =
            ConfigOptions.key("server-time-zone").stringType().defaultValue("Asia/Shanghai");

    @Override
    public String identifier() {
        return IDENTIFIER;
    }

    @Override
    public Set<ConfigOption<?>> requiredOptions() {
        return Set.of(HOSTNAME, USERNAME, PASSWORD, DATABASE, TABLES);
    }

    @Override
    public Set<ConfigOption<?>> optionalOptions() {
        return Set.of(PORT, STARTUP, TIME_ZONE);
    }

    @Override
    public DataSource createDataSource(Context context) {
        FactoryHelper.createFactoryHelper(this, context).validate();
        var cfg = context.getFactoryConfiguration();
        List<TableId> tables = SourceTables.parse(IDENTIFIER, cfg.get(TABLES));
        StartupOptions startup =
                switch (cfg.get(STARTUP)) {
                    case "initial" -> StartupOptions.initial();
                    case "latest-offset" -> StartupOptions.latest();
                    default -> throw new IllegalArgumentException(
                            "db2-cdc supports scan.startup.mode initial or latest-offset, got " + cfg.get(STARTUP));
                };
        String host = cfg.get(HOSTNAME);
        int port = cfg.get(PORT);
        String database = cfg.get(DATABASE);
        String user = cfg.get(USERNAME);
        String password = cfg.get(PASSWORD);
        var source = new Db2SourceBuilder<Event>()
                .hostname(host)
                .port(port)
                .databaseList(database)
                .tableList(tables.stream().map(SourceTables::includePattern).toArray(String[]::new))
                .username(user)
                .password(password)
                .serverTimeZone(cfg.get(TIME_ZONE))
                .startupOptions(startup)
                .includeSchemaChanges(false)
                .deserializer(new DebeziumPipelineDeserializer("schema"))
                .build();
        String url = "jdbc:db2://" + host + ":" + port + "/" + database;
        return new DataSource() {
            @Override
            public FlinkSourceProvider getEventSourceProvider() {
                return FlinkSourceProvider.of(source);
            }

            @Override
            public MetadataAccessor getMetadataAccessor() {
                return SourceTables.accessor(tables, table -> readSchema(url, user, password, table));
            }
        };
    }

    /** Reads a table definition through the Db2 JDBC catalog; types follow Debezium's default Db2 mapping. */
    static Schema readSchema(String url, String user, String password, TableId table) {
        var properties = new Properties();
        properties.setProperty("user", user);
        properties.setProperty("password", password);
        try (Connection connection = DriverManager.getConnection(url, properties)) {
            DatabaseMetaData meta = connection.getMetaData();
            Schema.Builder schema = Schema.newBuilder();
            boolean any = false;
            try (ResultSet columns = meta.getColumns(null, table.getSchemaName(), table.getTableName(), "%")) {
                while (columns.next()) {
                    any = true;
                    DataType type = mapType(
                            columns.getInt("DATA_TYPE"),
                            columns.getInt("COLUMN_SIZE"),
                            columns.getInt("DECIMAL_DIGITS"));
                    schema.physicalColumn(
                            columns.getString("COLUMN_NAME"),
                            columns.getInt("NULLABLE") == DatabaseMetaData.columnNoNulls ? type.notNull() : type);
                }
            }
            if (!any) {
                throw new IllegalArgumentException("Db2 table not found: " + table);
            }
            var primaryKey = new TreeMap<Short, String>();
            try (ResultSet keys = meta.getPrimaryKeys(null, table.getSchemaName(), table.getTableName())) {
                while (keys.next()) {
                    primaryKey.put(keys.getShort("KEY_SEQ"), keys.getString("COLUMN_NAME"));
                }
            }
            if (primaryKey.isEmpty()) {
                throw new IllegalStateException("Db2 table " + table + " has no primary key; db2-cdc requires one");
            }
            return schema.primaryKey(new ArrayList<>(primaryKey.values())).build();
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot read Db2 table definition of " + table, e);
        }
    }

    static DataType mapType(int jdbcType, int size, int scale) {
        return switch (jdbcType) {
            case Types.BOOLEAN, Types.BIT -> DataTypes.BOOLEAN();
            case Types.SMALLINT, Types.TINYINT -> DataTypes.SMALLINT();
            case Types.INTEGER -> DataTypes.INT();
            case Types.BIGINT -> DataTypes.BIGINT();
            case Types.REAL -> DataTypes.FLOAT();
            case Types.FLOAT, Types.DOUBLE -> DataTypes.DOUBLE();
            case Types.DECIMAL, Types.NUMERIC -> size > 0 && size <= 38
                    ? DataTypes.DECIMAL(size, Math.max(scale, 0))
                    : DataTypes.STRING();
            case Types.DATE -> DataTypes.DATE();
            case Types.TIME -> DataTypes.TIME();
            case Types.TIMESTAMP -> DataTypes.TIMESTAMP(Math.min(Math.max(scale, 0), 9));
            case Types.BINARY, Types.VARBINARY, Types.LONGVARBINARY, Types.BLOB -> DataTypes.BYTES();
            default -> DataTypes.STRING();
        };
    }
}
