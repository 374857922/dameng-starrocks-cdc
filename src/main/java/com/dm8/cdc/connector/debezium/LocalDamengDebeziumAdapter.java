package com.dm8.cdc.connector.debezium;

import com.dm8.cdc.connector.factory.DamengDataSourceFactory;
import org.apache.flink.cdc.common.configuration.ConfigOption;
import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.common.schema.Schema;
import org.apache.flink.cdc.common.source.DataSource;
import org.apache.flink.cdc.common.source.FlinkSourceProvider;
import org.apache.flink.cdc.common.source.MetadataAccessor;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Set;
import java.util.stream.Collectors;

import static com.dm8.cdc.connector.config.DamengDataSourceOptions.*;

public final class LocalDamengDebeziumAdapter implements DamengDebeziumAdapter {
    private final DamengDataSourceFactory standard = new DamengDataSourceFactory();

    @Override public String identifier() { return "dameng-debezium-provider"; }
    @Override public Set<ConfigOption<?>> requiredOptions() { return standard.requiredOptions(); }
    @Override public Set<ConfigOption<?>> optionalOptions() { return standard.optionalOptions(); }

    static Path launcher() {
        if (!"true".equalsIgnoreCase(System.getenv("CDC_ENABLE_DM_DEBEZIUM"))) {
            throw new IllegalStateException("DM8 Debezium 仍处于联调阶段，请设置 CDC_ENABLE_DM_DEBEZIUM=true");
        }
        var path = Path.of("scripts/run-direct-dm-capture-worker.sh").toAbsolutePath().normalize();
        if (!Files.isRegularFile(path)) throw new IllegalStateException("找不到本地 DM8 Debezium 启动脚本");
        return path;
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
        Path worker = launcher();
        var config = context.getFactoryConfiguration();
        String mode = switch (config.get(SCAN_STARTUP_MODE)) {
            case "initial" -> "initial";
            case "latest-offset" -> "schema_only";
            default -> throw new IllegalArgumentException("DM8 Debezium 只支持 initial 或 latest-offset");
        };
        var metadata = standard.openMetadataSource(context).getMetadataAccessor();
        var schemas = new LinkedHashMap<TableId, Schema>();
        for (var table : metadata.listTables(config.get(DATABASE_NAME), null)) {
            var schema = metadata.getTableSchema(table);
            if (schema.primaryKeys().isEmpty()) throw new IllegalArgumentException("请选择带主键的 DM8 表: " + table);
            schemas.put(table, schema);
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
        settings.put("table.include.list", schemas.keySet().stream().map(LocalDamengDebeziumAdapter::capturePattern).collect(Collectors.joining(",")));
        settings.put("database.history.store.only.captured.tables.ddl", "true");
        var source = new DirectDamengSource(settings, schemas, worker.toString());
        return new DataSource() {
            @Override public FlinkSourceProvider getEventSourceProvider() { return FlinkSourceProvider.of(source); }
            @Override public MetadataAccessor getMetadataAccessor() { return metadata; }
            @Override public boolean isParallelMetadataSource() { return false; }
        };
    }
}
