package com.dm8.cdc.connector.debezium;

import com.dm8.cdc.connector.factory.DamengDataSourceFactory;
import java.util.ServiceLoader;
import java.util.Set;
import org.apache.flink.cdc.common.configuration.ConfigOption;
import org.apache.flink.cdc.common.factories.DataSourceFactory;
import org.apache.flink.cdc.common.source.DataSource;

/** Stable pipeline identifier for an independently installed DM8 Debezium adapter. */
public final class DamengDebeziumSourceFactory implements DataSourceFactory {
    public static final String IDENTIFIER = "dameng-debezium";
    private static final String ADAPTER = "dameng-debezium-provider";
    private final DamengDataSourceFactory options = new DamengDataSourceFactory();

    @Override
    public String identifier() {
        return IDENTIFIER;
    }

    @Override
    public Set<ConfigOption<?>> requiredOptions() {
        return options.requiredOptions();
    }

    @Override
    public Set<ConfigOption<?>> optionalOptions() {
        return options.optionalOptions();
    }

    @Override
    public DataSource createDataSource(Context context) {
        return adapter(context.getClassLoader()).createDataSource(context);
    }

    public static void requireInstalled(ClassLoader loader) {
        if (adapter(loader) instanceof LocalDamengDebeziumAdapter) {
            LocalDamengDebeziumAdapter.worker();
        }
    }

    private static DataSourceFactory adapter(ClassLoader loader) {
        var providers = ServiceLoader.load(DamengDebeziumAdapter.class, loader).stream()
                .map(ServiceLoader.Provider::get)
                .toList();
        if (providers.isEmpty()) {
            throw new IllegalStateException("未安装 DM8 Debezium 适配器，请先安装兼容的适配器");
        }
        if (providers.size() != 1 || !ADAPTER.equals(providers.get(0).identifier())) {
            throw new IllegalStateException("DM8 Debezium 适配器必须唯一，标识须为 " + ADAPTER);
        }
        return providers.get(0);
    }
}
