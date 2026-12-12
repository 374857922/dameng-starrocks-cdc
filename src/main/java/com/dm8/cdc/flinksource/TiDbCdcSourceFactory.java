package com.dm8.cdc.flinksource;

import java.util.HashMap;
import java.util.List;
import java.util.Set;
import org.apache.flink.cdc.common.configuration.ConfigOption;
import org.apache.flink.cdc.common.configuration.ConfigOptions;
import org.apache.flink.cdc.common.event.Event;
import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.common.factories.DataSourceFactory;
import org.apache.flink.cdc.common.factories.FactoryHelper;
import org.apache.flink.cdc.common.source.DataSource;
import org.apache.flink.cdc.common.source.FlinkSourceFunctionProvider;
import org.apache.flink.cdc.common.source.MetadataAccessor;
import org.apache.flink.cdc.connectors.tidb.TDBSourceOptions;
import org.apache.flink.cdc.connectors.tidb.TiDBSource;
import org.apache.flink.cdc.connectors.tidb.table.StartupOptions;
import org.tikv.common.TiConfiguration;

/**
 * {@code tidb-cdc}: adapts the official Flink CDC TiDB source (direct TiKV snapshot scan + TiKV CDC change log, no
 * TiCDC/Kafka) to the pipeline API.
 *
 * <p>Startup modes {@code initial} and {@code latest-offset}. The official source captures exactly one table, so
 * {@code tables} must name one {@code database.table} in {@code database-name}. It is a parallel
 * {@code SourceFunction}. The table needs a primary key; rows are converted by {@link TiDbEventDeserializer}. DDL is
 * not supported.
 */
public final class TiDbCdcSourceFactory implements DataSourceFactory {
    static final String IDENTIFIER = "tidb-cdc";

    private static final ConfigOption<String> PD_ADDRESSES =
            ConfigOptions.key("pd-addresses").stringType().noDefaultValue();
    private static final ConfigOption<String> DATABASE =
            ConfigOptions.key("database-name").stringType().noDefaultValue();
    private static final ConfigOption<String> TABLES =
            ConfigOptions.key("tables").stringType().noDefaultValue();
    private static final ConfigOption<String> STARTUP =
            ConfigOptions.key("scan.startup.mode").stringType().defaultValue("initial");

    @Override
    public String identifier() {
        return IDENTIFIER;
    }

    @Override
    public Set<ConfigOption<?>> requiredOptions() {
        return Set.of(PD_ADDRESSES, DATABASE, TABLES);
    }

    @Override
    public Set<ConfigOption<?>> optionalOptions() {
        return Set.of(STARTUP);
    }

    @Override
    public DataSource createDataSource(Context context) {
        FactoryHelper.createFactoryHelper(this, context).validate();
        var cfg = context.getFactoryConfiguration();
        String database = cfg.get(DATABASE);
        List<TableId> tables = SourceTables.parse(IDENTIFIER, cfg.get(TABLES));
        if (tables.size() != 1) {
            throw new IllegalArgumentException("tidb-cdc captures exactly one table per source (the official TiDB "
                    + "source reads a single table); got " + tables.size() + ": " + cfg.get(TABLES));
        }
        TableId table = tables.get(0);
        if (!database.equals(table.getSchemaName())) {
            throw new IllegalArgumentException(
                    "tidb-cdc table " + table.identifier() + " is not in database-name " + database);
        }
        StartupOptions startup =
                switch (cfg.get(STARTUP)) {
                    case "initial" -> StartupOptions.initial();
                    case "latest-offset" -> StartupOptions.latest();
                    default -> throw new IllegalArgumentException(
                            "tidb-cdc supports scan.startup.mode initial or latest-offset, got " + cfg.get(STARTUP));
                };
        TiConfiguration tiConf = TDBSourceOptions.getTiConfiguration(cfg.get(PD_ADDRESSES), null, new HashMap<>());
        var deserializer = new TiDbEventDeserializer(tiConf, table);
        var source = TiDBSource.<Event>builder()
                .database(database)
                .tableName(table.getTableName())
                .tiConf(tiConf)
                .startupOptions(startup)
                .snapshotEventDeserializer(deserializer)
                .changeEventDeserializer(deserializer)
                .build();
        return new DataSource() {
            @Override
            public FlinkSourceFunctionProvider getEventSourceProvider() {
                return FlinkSourceFunctionProvider.of(source);
            }

            @Override
            public MetadataAccessor getMetadataAccessor() {
                return SourceTables.accessor(
                        tables, id -> new TiDbTableConverter(id, TiDbEventDeserializer.readTable(tiConf, id)).schema());
            }
        };
    }
}
