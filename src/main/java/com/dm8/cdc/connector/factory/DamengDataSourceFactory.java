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
 * 达梦 8 (DM8) 连接选项与 JDBC 元数据入口；LogMiner 采集已作废。
 *
 * <p>
 * {@code source.type: dameng} 仍通过 SPI 注册，只为给旧配置返回明确的作废报错：该链路在
 * {@code LOGMNR_PARSE_LOB=0} 时会把行外 CLOB 增量写成 {@code OUT_CLOB}，且不报错。
 * 请改用 {@code source.type: dameng-debezium}。Debezium 适配器复用这里的选项定义与
 * {@link #openMetadataSource(Context)}。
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
        optional.add(DamengDataSourceOptions.DEBEZIUM_STRING_MAX_BYTES);
        optional.add(DamengDataSourceOptions.SNAPSHOT_BATCH_DELAY_MS);
        optional.add(DamengDataSourceOptions.DEBEZIUM_TRUNCATE_OVERSIZED_STRINGS);
        return optional;
    }

    @Override
    public DataSource createDataSource(Context context) {
        throw new IllegalStateException(DEPRECATION_MESSAGE);
    }

    public static final String DEPRECATION_MESSAGE =
            "达梦 LogMiner 采集（source.type: dameng）已作废：实时增量会把行外 CLOB 写成 OUT_CLOB。"
                    + "请改用 source.type: dameng-debezium";

    /** Builds the JDBC-backed source used only for table discovery and schemas. */
    public DamengDataSource openMetadataSource(Context context) {
        return new DamengDataSource(sourceConfig(context));
    }

    /** Validates the options and returns the JDBC connection settings. */
    public DamengSourceConfig sourceConfig(Context context) {
        FactoryHelper.createFactoryHelper(this, context).validate();
        Configuration cfg = context.getFactoryConfiguration();

        return new DamengSourceConfig(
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
    }
}
