package com.dm8.cdc.connector.debezium;

import static com.dm8.cdc.connector.config.DamengDataSourceOptions.DEBEZIUM_STRING_MAX_BYTES;
import static com.dm8.cdc.connector.config.DamengDataSourceOptions.DEBEZIUM_TRUNCATE_OVERSIZED_STRINGS;
import static com.dm8.cdc.connector.config.DamengDataSourceOptions.SNAPSHOT_BATCH_DELAY_MS;
import static com.dm8.cdc.kingbase.KingbaseDataSourceOptions.*;

import com.dm8.cdc.kingbase.KingbaseMetadataAccessor;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import org.apache.flink.cdc.common.configuration.ConfigOption;
import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.common.factories.DataSourceFactory;
import org.apache.flink.cdc.common.factories.FactoryHelper;
import org.apache.flink.cdc.common.schema.Schema;
import org.apache.flink.cdc.common.source.DataSource;
import org.apache.flink.cdc.common.source.FlinkSourceProvider;
import org.apache.flink.cdc.common.source.MetadataAccessor;

public final class KingbaseDebeziumSourceFactory implements DataSourceFactory {
    public static final String IDENTIFIER = "kingbase-debezium";

    @Override
    public String identifier() {
        return IDENTIFIER;
    }

    @Override
    public Set<ConfigOption<?>> requiredOptions() {
        return KingbaseMetadataAccessor.requiredOptions();
    }

    @Override
    public Set<ConfigOption<?>> optionalOptions() {
        Set<ConfigOption<?>> options = new HashSet<>(KingbaseMetadataAccessor.optionalOptions());
        options.add(PUBLICATION_NAME);
        options.add(DEBEZIUM_STRING_MAX_BYTES);
        options.add(SNAPSHOT_BATCH_DELAY_MS);
        options.add(DEBEZIUM_TRUNCATE_OVERSIZED_STRINGS);
        return options;
    }

    public static void requireInstalled() {
        CaptureWorker.locate(CaptureWorker.Connector.KINGBASE);
    }

    @Override
    public DataSource createDataSource(Context context) {
        FactoryHelper.createFactoryHelper(this, context).validate();
        var worker = CaptureWorker.locate(CaptureWorker.Connector.KINGBASE);
        var config = context.getFactoryConfiguration();
        if (!"initial".equals(config.get(SCAN_STARTUP_MODE))) {
            throw new IllegalArgumentException("Kingbase Debezium 首次接入仅支持 initial，后续通过 checkpoint 恢复");
        }
        String slot = config.get(SLOT_NAME);
        if (!slot.matches("[a-z0-9_]{1,63}")) {
            throw new IllegalArgumentException("Kingbase Debezium slot.name 只能使用小写字母、数字和下划线，长度 1–63");
        }
        String plugin = config.get(DECODING_PLUGIN_NAME);
        if (!Set.of("test_decoding", "syslogical_output", "decoderbufs").contains(plugin)) {
            throw new IllegalArgumentException("Kingbase Debezium 不支持此逻辑复制插件");
        }
        long stringMaxBytes = config.get(DEBEZIUM_STRING_MAX_BYTES);
        if (stringMaxBytes < 0) throw new IllegalArgumentException("debezium.string-max-bytes 不能为负数");

        String database = config.get(DATABASE_NAME);
        var metadata = new KingbaseMetadataAccessor(config);
        var schemas = new LinkedHashMap<TableId, Schema>();
        for (var table : metadata.listTables(database, null)) {
            var schema = metadata.getTableSchema(table);
            if (schema.primaryKeys().isEmpty()) throw new IllegalArgumentException("请选择带主键的 Kingbase 表: " + table);
            DamengDebeziumProjection.requireSupported(table, schema);
            schemas.put(table, schema);
        }
        if (schemas.isEmpty()) throw new IllegalArgumentException("Kingbase Debezium 未匹配到源表");

        var settings = new LinkedHashMap<String, String>();
        settings.put("capture.connector", "kingbase");
        settings.put("name", "kingbase-" + slot);
        settings.put("database.server.name", "kingbase-" + slot);
        settings.put("database.hostname", config.get(HOSTNAME));
        settings.put("database.port", String.valueOf(config.get(PORT)));
        settings.put("database.user", config.get(USERNAME));
        settings.put("database.password", config.get(PASSWORD));
        settings.put("database.dbname", database);
        settings.put("snapshot.mode", "initial");
        settings.put("snapshot.fetch.size", String.valueOf(config.get(SNAPSHOT_FETCH_SIZE)));
        settings.put("poll.interval.ms", String.valueOf(config.get(POLL_INTERVAL_MS)));
        settings.put("slot.name", slot);
        String publication = config.get(PUBLICATION_NAME);
        if (!publication.isBlank()) {
            if (!publication.matches("[a-z0-9_]{1,63}"))
                throw new IllegalArgumentException("Kingbase publication.name 格式无效");
            settings.put("publication.name", publication);
            settings.put("publication.autocreate.mode", "filtered");
        }
        settings.put("slot.drop.on.stop", "false");
        settings.put("plugin.name", plugin);
        settings.put(
                "table.include.list",
                schemas.keySet().stream()
                        .map(table -> Pattern.quote(table.getSchemaName() + "." + table.getTableName()))
                        .collect(Collectors.joining(",")));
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
