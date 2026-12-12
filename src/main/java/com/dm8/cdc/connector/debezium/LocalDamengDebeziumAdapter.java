package com.dm8.cdc.connector.debezium;

import static com.dm8.cdc.connector.config.DamengDataSourceOptions.*;

import com.dm8.cdc.connector.factory.DamengDataSourceFactory;
import com.dm8.cdc.connector.schema.DamengSchemaResolver;
import com.dm8.cdc.connector.schema.DamengTypeMapper;
import com.dm8.cdc.connector.source.DamengMetadataAccessor;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.flink.cdc.common.configuration.ConfigOption;
import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.common.schema.Schema;
import org.apache.flink.cdc.common.source.DataSource;
import org.apache.flink.cdc.common.source.FlinkSourceProvider;
import org.apache.flink.cdc.common.source.MetadataAccessor;

public final class LocalDamengDebeziumAdapter implements DamengDebeziumAdapter {
    private final DamengDataSourceFactory standard = new DamengDataSourceFactory();

    @Override
    public String identifier() {
        return "dameng-debezium-provider";
    }

    @Override
    public Set<ConfigOption<?>> requiredOptions() {
        return standard.requiredOptions();
    }

    @Override
    public Set<ConfigOption<?>> optionalOptions() {
        return standard.optionalOptions();
    }

    /** The enabled DM8 capture worker with its verified RestCloud connector. */
    static CaptureWorker worker() {
        if (!"true".equalsIgnoreCase(System.getenv("CDC_ENABLE_DM_DEBEZIUM"))) {
            throw new IllegalStateException("DM8 Debezium 仍处于联调阶段，请设置 CDC_ENABLE_DM_DEBEZIUM=true");
        }
        return CaptureWorker.locate(CaptureWorker.Connector.DAMENG);
    }

    static String capturePattern(TableId table) {
        return portableIdentifier(table.getSchemaName()) + "\\." + portableIdentifier(table.getTableName());
    }

    private static String portableIdentifier(String identifier) {
        if (identifier == null || !identifier.matches("[A-Za-z0-9_$#]+")) {
            throw new IllegalArgumentException("DM8 Debezium does not support this table or schema identifier");
        }
        // The vendor sends this regex to DM REGEXP_LIKE as well as Java Pattern.
        return identifier.replace("$", "[$]");
    }

    @Override
    public DataSource createDataSource(Context context) {
        CaptureWorker worker = worker();
        var config = context.getFactoryConfiguration();
        String mode =
                switch (config.get(SCAN_STARTUP_MODE)) {
                    case "initial" -> "initial";
                    case "latest-offset" -> "schema_only";
                    default -> throw new IllegalArgumentException("DM8 Debezium 只支持 initial 或 latest-offset");
                };
        long stringMaxBytes = config.get(DEBEZIUM_STRING_MAX_BYTES);
        if (stringMaxBytes < 0) throw new IllegalArgumentException("debezium.string-max-bytes 不能为负数");
        var sourceConfig = standard.sourceConfig(context);
        var metadata = new DamengMetadataAccessor(sourceConfig);
        var resolver = new DamengSchemaResolver(sourceConfig);
        var schemas = new LinkedHashMap<TableId, Schema>();
        try (var connection = resolver.openConnection()) {
            for (var table : resolver.listMatchedTables(connection)) {
                var schema = resolver.loadTableSchema(connection, table);
                if (schema.primaryKeys().isEmpty()) throw new IllegalArgumentException("请选择带主键的 DM8 表: " + table);
                var unsupported = new ArrayList<String>();
                resolver.loadColumnTypes(connection, table).forEach((column, type) -> {
                    if (!DamengTypeMapper.isDebeziumSupported(type)) unsupported.add(column + "（" + type + "）");
                });
                if (!unsupported.isEmpty()) {
                    throw new IllegalArgumentException(
                            "DM8 Debezium 不支持表 " + table + " 的列类型: " + String.join(", ", unsupported) + "。请取消选择该表");
                }
                DamengDebeziumProjection.requireSupported(table, schema);
                schemas.put(table, schema);
            }
        } catch (SQLException e) {
            throw new IllegalStateException("无法读取 DM8 源表结构", e);
        }
        if (schemas.isEmpty()) throw new IllegalArgumentException("DM8 Debezium 未匹配到源表");

        var settings = new LinkedHashMap<String, String>();
        settings.put("name", "dm8-flink");
        settings.put("database.server.name", "dm8-flink");
        settings.put("database.hostname", config.get(HOSTNAME));
        settings.put("database.port", String.valueOf(config.get(PORT)));
        settings.put("database.user", config.get(USERNAME));
        settings.put("database.password", config.get(PASSWORD));
        settings.put("database.dbname", config.get(DATABASE_NAME));
        // The vendor default URL treats database.dbname as a DM schema.
        settings.put("database.url", "jdbc:dm://" + config.get(HOSTNAME) + ":" + config.get(PORT));
        settings.put("snapshot.mode", mode);
        if (config.contains(SNAPSHOT_FETCH_SIZE)) {
            int fetchSize = config.get(SNAPSHOT_FETCH_SIZE);
            if (fetchSize < 1 || fetchSize > 50_000) {
                throw new IllegalArgumentException("DM8 snapshot.fetch-size 必须为 1–50000");
            }
            settings.put("snapshot.fetch.size", String.valueOf(fetchSize));
        }
        settings.put(
                "table.include.list",
                schemas.keySet().stream()
                        .map(LocalDamengDebeziumAdapter::capturePattern)
                        .collect(Collectors.joining(",")));
        settings.put("database.history.store.only.captured.tables.ddl", "true");
        var source = new DirectDamengSource(
                settings,
                schemas,
                worker,
                stringMaxBytes,
                config.get(DEBEZIUM_TRUNCATE_OVERSIZED_STRINGS),
                config.get(SNAPSHOT_BATCH_DELAY_MS));
        return new DataSource() {
            @Override
            public FlinkSourceProvider getEventSourceProvider() {
                return FlinkSourceProvider.of(source);
            }

            @Override
            public MetadataAccessor getMetadataAccessor() {
                return metadata;
            }

            @Override
            public boolean isParallelMetadataSource() {
                return false;
            }
        };
    }
}
