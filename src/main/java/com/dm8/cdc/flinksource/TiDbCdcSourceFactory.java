package com.dm8.cdc.flinksource;

import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Set;
import org.apache.flink.cdc.common.configuration.ConfigOption;
import org.apache.flink.cdc.common.configuration.ConfigOptions;
import org.apache.flink.cdc.common.event.Event;
import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.common.factories.DataSourceFactory;
import org.apache.flink.cdc.common.factories.FactoryHelper;
import org.apache.flink.cdc.common.source.DataSource;
import org.apache.flink.cdc.common.source.EventSourceProvider;
import org.apache.flink.cdc.common.source.FlinkSourceFunctionProvider;
import org.apache.flink.cdc.common.source.MetadataAccessor;
import org.apache.flink.cdc.composer.flink.translator.DataSourceTranslator.TableSources;
import org.apache.flink.cdc.connectors.tidb.TDBSourceOptions;
import org.tikv.common.TiConfiguration;

/**
 * {@code tidb-cdc}: direct TiKV snapshots and change streams using the Flink CDC TiDB connector's client.
 *
 * <p>Each exact database.table has its own source, state and schema announcement. The platform
 * composer unions them before transform and route. Every table needs a primary key. DDL is not supported.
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
        var names = Arrays.stream(cfg.get(TABLES).split(",", -1)).map(String::trim).toList();
        if (!database.equals(TiDbSelection.database(names))) {
            throw new IllegalArgumentException("tidb-cdc tables must belong to database-name " + database);
        }
        var tables = names.stream().map(TableId::parse).toList();
        boolean initial =
                switch (cfg.get(STARTUP)) {
                    case "initial" -> true;
                    case "latest-offset" -> false;
                    default -> throw new IllegalArgumentException(
                            "tidb-cdc supports scan.startup.mode initial or latest-offset, got " + cfg.get(STARTUP));
                };
        TiConfiguration tiConf = TDBSourceOptions.getTiConfiguration(cfg.get(PD_ADDRESSES), null, new HashMap<>());
        var functions = new LinkedHashMap<String, FlinkSourceFunctionProvider>();
        for (var table : tables) {
            functions.put(table.identifier(), FlinkSourceFunctionProvider.of(new TiKvTableSource(tiConf, table, initial)));
        }
        return new DataSource() {
            @Override
            public EventSourceProvider getEventSourceProvider() {
                return functions.size() == 1 ? functions.values().iterator().next() : new TableSources(functions);
            }

            @Override
            public MetadataAccessor getMetadataAccessor() {
                return SourceTables.accessor(
                        tables, id -> new TiDbTableConverter(id, TiDbEventDeserializer.readTable(tiConf, id)).schema());
            }
        };
    }
}
