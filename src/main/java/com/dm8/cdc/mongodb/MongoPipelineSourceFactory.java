package com.dm8.cdc.mongodb;

import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.regex.Pattern;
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
import org.apache.flink.cdc.connectors.base.options.StartupOptions;
import org.apache.flink.cdc.connectors.mongodb.source.MongoDBSourceBuilder;

/** Adapts the official MongoDB source without implementing a separate offset store. */
public final class MongoPipelineSourceFactory implements DataSourceFactory {
    private static final ConfigOption<String> HOSTS =
            ConfigOptions.key("hosts").stringType().noDefaultValue();
    private static final ConfigOption<String> TABLES =
            ConfigOptions.key("tables").stringType().noDefaultValue();
    private static final ConfigOption<String> USER =
            ConfigOptions.key("username").stringType().defaultValue("");
    private static final ConfigOption<String> PASSWORD =
            ConfigOptions.key("password").stringType().defaultValue("");
    private static final ConfigOption<String> OPTIONS =
            ConfigOptions.key("connection.options").stringType().defaultValue("");
    private static final ConfigOption<String> STARTUP =
            ConfigOptions.key("scan.startup.mode").stringType().defaultValue("initial");

    @Override
    public String identifier() {
        return "mongodb";
    }

    @Override
    public Set<ConfigOption<?>> requiredOptions() {
        return Set.of(HOSTS, TABLES);
    }

    @Override
    public Set<ConfigOption<?>> optionalOptions() {
        return Set.of(USER, PASSWORD, OPTIONS, STARTUP);
    }

    @Override
    public DataSource createDataSource(Context context) {
        FactoryHelper.createFactoryHelper(this, context).validate();
        var cfg = context.getFactoryConfiguration();
        var tables = Arrays.stream(cfg.get(TABLES).split(",", -1))
                .map(String::trim)
                .map(MongoPipelineSourceFactory::parseTable)
                .distinct()
                .toList();
        var databases = tables.stream().map(TableId::getSchemaName).distinct().toList();
        var startup =
                switch (cfg.get(STARTUP)) {
                    case "initial" -> StartupOptions.initial();
                    case "latest-offset" -> StartupOptions.latest();
                    default -> throw new IllegalArgumentException(
                            "MongoDB supports initial and latest-offset startup modes");
                };
        var builder = new MongoDBSourceBuilder<Event>()
                .hosts(cfg.get(HOSTS))
                .databaseList(databases.stream().map(Pattern::quote).toArray(String[]::new))
                .collectionList(tables.stream()
                        .map(TableId::identifier)
                        .map(Pattern::quote)
                        .toArray(String[]::new))
                .startupOptions(startup)
                .heartbeatIntervalMillis(10_000)
                .deserializer(new MongoPipelineDeserializer());
        if (!cfg.get(USER).isBlank()) {
            builder.username(cfg.get(USER)).password(cfg.get(PASSWORD));
        }
        if (!cfg.get(OPTIONS).isBlank()) {
            builder.connectionOptions(cfg.get(OPTIONS));
        }
        var source = builder.build();
        return new DataSource() {
            @Override
            public FlinkSourceProvider getEventSourceProvider() {
                return FlinkSourceProvider.of(source);
            }

            @Override
            public MetadataAccessor getMetadataAccessor() {
                return new MetadataAccessor() {
                    @Override
                    public List<String> listNamespaces() {
                        return List.of();
                    }

                    @Override
                    public List<String> listSchemas(String namespace) {
                        return databases;
                    }

                    @Override
                    public List<TableId> listTables(String namespace, String schemaName) {
                        return tables.stream()
                                .filter(table -> schemaName == null || schemaName.equals(table.getSchemaName()))
                                .toList();
                    }

                    @Override
                    public Schema getTableSchema(TableId tableId) {
                        if (!tables.contains(tableId)) {
                            throw new IllegalArgumentException("Collection is not selected: " + tableId);
                        }
                        return MongoPipelineDeserializer.SCHEMA;
                    }
                };
            }
        };
    }

    private static TableId parseTable(String value) {
        int dot = value.indexOf('.');
        if (dot < 1 || dot == value.length() - 1) {
            throw new IllegalArgumentException("MongoDB tables must be explicit database.collection names");
        }
        return TableId.tableId(value.substring(0, dot), value.substring(dot + 1));
    }
}
