package com.dm8.cdc.connector.factory;

import com.dm8.cdc.connector.config.DamengDataSourceOptions;
import com.dm8.cdc.connector.config.DamengSourceConfig;
import com.dm8.cdc.connector.source.DamengDataSource;
import org.apache.flink.cdc.common.configuration.ConfigOption;
import org.apache.flink.cdc.common.configuration.Configuration;
import org.apache.flink.cdc.common.factories.DataSourceFactory;
import org.apache.flink.cdc.common.factories.FactoryHelper;
import org.apache.flink.cdc.common.source.DataSource;

import java.util.HashSet;
import java.util.Set;

/**
 * 达梦 8 (DM8) Flink CDC 3.7.0 Pipeline 数据源 SPI 工厂类。
 *
 * <p>
 * 运维说明：
 * <ul>
 * <li>通过
 * {@code META-INF/services/org.apache.flink.cdc.common.factories.Factory} 自动注册。
 * <li>在 Flink CDC 3.x YAML 配置中通过 {@code source.type: dameng} 触发加载。
 * <li>若需将连接器单独部署到外部 Flink 集群，只需将打包产物 {@code *-connector.jar} 放入
 * {@code flink-cdc/lib/}。
 * </ul>
 */
public class DamengDataSourceFactory implements DataSourceFactory {

    /** YAML 中 source.type 对应的唯一连接器标识 */
    public static final String IDENTIFIER = "dameng";

    @Override
    public String identifier() {
        return IDENTIFIER;
    }

    @Override
    public Set<ConfigOption<?>> requiredOptions() {
        Set<ConfigOption<?>> required = new HashSet<>();
        required.add(DamengDataSourceOptions.HOSTNAME);
        required.add(DamengDataSourceOptions.USERNAME);
        required.add(DamengDataSourceOptions.PASSWORD);
        required.add(DamengDataSourceOptions.TABLES);
        return required;
    }

    @Override
    public Set<ConfigOption<?>> optionalOptions() {
        Set<ConfigOption<?>> optional = new HashSet<>();
        optional.add(DamengDataSourceOptions.PORT);
        optional.add(DamengDataSourceOptions.DATABASE_NAME);
        optional.add(DamengDataSourceOptions.TABLES_EXCLUDE);
        optional.add(DamengDataSourceOptions.SCAN_STARTUP_MODE);
        optional.add(DamengDataSourceOptions.SCAN_STARTUP_SPECIFIC_OFFSET_SCN);
        optional.add(DamengDataSourceOptions.LOGMINER_POLL_INTERVAL_MS);
        optional.add(DamengDataSourceOptions.LOGMINER_SCN_BATCH_SIZE);
        optional.add(DamengDataSourceOptions.SNAPSHOT_FETCH_SIZE);
        optional.add(DamengDataSourceOptions.SNAPSHOT_CHUNK_SIZE);
        optional.add(DamengDataSourceOptions.SNAPSHOT_CHUNK_SLEEP_MS);
        optional.add(DamengDataSourceOptions.SCHEMA_CHANGE_ENABLED);
        optional.add(DamengDataSourceOptions.SERVER_TIME_ZONE);
        return optional;
    }

    @Override
    public DataSource createDataSource(Context context) {
        FactoryHelper.createFactoryHelper(this, context).validate();
        Configuration cfg = context.getFactoryConfiguration();

        DamengSourceConfig sourceConfig = new DamengSourceConfig(
                cfg.get(DamengDataSourceOptions.HOSTNAME),
                cfg.get(DamengDataSourceOptions.PORT),
                cfg.get(DamengDataSourceOptions.USERNAME),
                cfg.get(DamengDataSourceOptions.PASSWORD),
                cfg.get(DamengDataSourceOptions.DATABASE_NAME),
                DamengSourceConfig.splitPatterns(cfg.get(DamengDataSourceOptions.TABLES)),
                DamengSourceConfig.splitPatterns(
                        cfg.get(DamengDataSourceOptions.TABLES_EXCLUDE)),
                DamengSourceConfig.StartupMode.fromString(
                        cfg.get(DamengDataSourceOptions.SCAN_STARTUP_MODE)),
                cfg.get(DamengDataSourceOptions.SCAN_STARTUP_SPECIFIC_OFFSET_SCN),
                cfg.get(DamengDataSourceOptions.LOGMINER_POLL_INTERVAL_MS),
                cfg.get(DamengDataSourceOptions.LOGMINER_SCN_BATCH_SIZE),
                cfg.get(DamengDataSourceOptions.SNAPSHOT_FETCH_SIZE),
                cfg.get(DamengDataSourceOptions.SNAPSHOT_CHUNK_SIZE),
                cfg.get(DamengDataSourceOptions.SNAPSHOT_CHUNK_SLEEP_MS),
                cfg.get(DamengDataSourceOptions.SCHEMA_CHANGE_ENABLED),
                cfg.get(DamengDataSourceOptions.SERVER_TIME_ZONE));

        return new DamengDataSource(sourceConfig);
    }
}
