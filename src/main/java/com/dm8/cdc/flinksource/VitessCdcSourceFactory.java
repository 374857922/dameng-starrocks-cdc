package com.dm8.cdc.flinksource;

import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import org.apache.flink.cdc.common.configuration.ConfigOption;
import org.apache.flink.cdc.common.configuration.ConfigOptions;
import org.apache.flink.cdc.common.event.Event;
import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.common.factories.DataSourceFactory;
import org.apache.flink.cdc.common.factories.FactoryHelper;
import org.apache.flink.cdc.common.pipeline.PipelineOptions;
import org.apache.flink.cdc.common.source.DataSource;
import org.apache.flink.cdc.common.source.FlinkSourceFunctionProvider;
import org.apache.flink.cdc.common.source.MetadataAccessor;
import org.apache.flink.cdc.connectors.vitess.VitessSource;
import org.apache.flink.cdc.connectors.vitess.config.TabletType;

/**
 * {@code vitess-cdc}: adapts the official Flink CDC Vitess source (Debezium Vitess connector over the VTGate gRPC
 * VStream API) to the pipeline API.
 *
 * <p>The official connector cannot snapshot existing rows: it starts streaming at the current VGTID, so only
 * {@code scan.startup.mode: latest-offset} is accepted. It is a single, non-parallel {@code SourceFunction}; the
 * pipeline must run with {@code parallelism: 1}. Every table needs a primary key; events are converted by
 * {@link DebeziumPipelineDeserializer}. DDL (VStream schema changes) is ignored. The accessor cannot describe tables
 * because VTGate gRPC exposes no catalog; schemas are announced from the stream itself.
 */
public final class VitessCdcSourceFactory implements DataSourceFactory {
    static final String IDENTIFIER = "vitess-cdc";

    private static final ConfigOption<String> HOSTNAME =
            ConfigOptions.key("hostname").stringType().noDefaultValue();
    private static final ConfigOption<Integer> PORT =
            ConfigOptions.key("port").intType().defaultValue(15991);
    private static final ConfigOption<String> KEYSPACE =
            ConfigOptions.key("keyspace").stringType().noDefaultValue();
    private static final ConfigOption<String> TABLES =
            ConfigOptions.key("tables").stringType().noDefaultValue();
    private static final ConfigOption<String> USERNAME =
            ConfigOptions.key("username").stringType().defaultValue("");
    private static final ConfigOption<String> PASSWORD =
            ConfigOptions.key("password").stringType().defaultValue("");
    private static final ConfigOption<String> TABLET_TYPE =
            ConfigOptions.key("tablet-type").stringType().noDefaultValue();
    private static final ConfigOption<String> STARTUP =
            ConfigOptions.key("scan.startup.mode").stringType().defaultValue("latest-offset");

    @Override
    public String identifier() {
        return IDENTIFIER;
    }

    @Override
    public Set<ConfigOption<?>> requiredOptions() {
        return Set.of(HOSTNAME, KEYSPACE, TABLES);
    }

    @Override
    public Set<ConfigOption<?>> optionalOptions() {
        return Set.of(PORT, USERNAME, PASSWORD, TABLET_TYPE, STARTUP);
    }

    @Override
    public DataSource createDataSource(Context context) {
        FactoryHelper.createFactoryHelper(this, context).validate();
        var cfg = context.getFactoryConfiguration();
        if (!"latest-offset".equals(cfg.get(STARTUP))) {
            throw new IllegalArgumentException("vitess-cdc supports only scan.startup.mode latest-offset: the official "
                    + "Vitess connector streams from the current VGTID and cannot snapshot existing rows (got "
                    + cfg.get(STARTUP) + ")");
        }
        var pipeline = context.getPipelineConfiguration();
        if (pipeline != null && pipeline.get(PipelineOptions.PIPELINE_PARALLELISM) != 1) {
            throw new IllegalArgumentException(
                    "vitess-cdc is a non-parallel source; set pipeline parallelism to 1 (got "
                            + pipeline.get(PipelineOptions.PIPELINE_PARALLELISM) + ")");
        }
        String keyspace = cfg.get(KEYSPACE);
        List<TableId> tables = SourceTables.parse(IDENTIFIER, cfg.get(TABLES));
        for (TableId table : tables) {
            if (!keyspace.equals(table.getSchemaName())) {
                throw new IllegalArgumentException(
                        "vitess-cdc table " + table.identifier() + " is not in keyspace " + keyspace);
            }
        }
        var builder = VitessSource.<Event>builder()
                .hostname(cfg.get(HOSTNAME))
                .port(cfg.get(PORT))
                .keyspace(keyspace)
                .tableIncludeList(
                        tables.stream().map(SourceTables::includePattern).toArray(String[]::new))
                .deserializer(new DebeziumPipelineDeserializer("keyspace"));
        cfg.getOptional(TABLET_TYPE).map(VitessCdcSourceFactory::tabletType).ifPresent(builder::tabletType);
        if (!cfg.get(USERNAME).isBlank()) {
            builder.username(cfg.get(USERNAME)).password(cfg.get(PASSWORD));
        }
        var source = builder.build();
        return new DataSource() {
            @Override
            public FlinkSourceFunctionProvider getEventSourceProvider() {
                return FlinkSourceFunctionProvider.of(source);
            }

            @Override
            public MetadataAccessor getMetadataAccessor() {
                return SourceTables.accessor(tables, table -> {
                    throw new UnsupportedOperationException("vitess-cdc cannot read table definitions over VTGate "
                            + "gRPC; the schema of " + table + " is announced from the change stream");
                });
            }
        };
    }

    static TabletType tabletType(String value) {
        try {
            return TabletType.valueOf(value.trim().toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException(
                    "vitess-cdc tablet-type must be one of " + Arrays.toString(TabletType.values()) + ", got " + value,
                    e);
        }
    }
}
