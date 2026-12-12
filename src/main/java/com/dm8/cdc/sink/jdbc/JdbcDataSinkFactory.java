package com.dm8.cdc.sink.jdbc;

import java.util.HashSet;
import java.util.Set;
import org.apache.flink.cdc.common.configuration.ConfigOption;
import org.apache.flink.cdc.common.configuration.Configuration;
import org.apache.flink.cdc.common.factories.DataSinkFactory;
import org.apache.flink.cdc.common.factories.FactoryHelper;
import org.apache.flink.cdc.common.sink.DataSink;

/**
 * 通用多方言关系型数据库 JDBC Pipeline Sink SPI 工厂（YAML 中 {@code sink.type: jdbc}）。
 *
 * <p>
 * 支持的目标库方言（通过 {@code dialect} 指定）：
 * {@code mysql} / {@code postgres} / {@code sqlserver} / {@code dameng} /
 * {@code kingbase}。
 */
public class JdbcDataSinkFactory implements DataSinkFactory {

    public static final String IDENTIFIER = "jdbc";

    @Override
    public String identifier() {
        return IDENTIFIER;
    }

    @Override
    public Set<ConfigOption<?>> requiredOptions() {
        Set<ConfigOption<?>> required = new HashSet<>();
        required.add(JdbcDataSinkOptions.DIALECT);
        required.add(JdbcDataSinkOptions.URL);
        required.add(JdbcDataSinkOptions.USERNAME);
        required.add(JdbcDataSinkOptions.PASSWORD);
        return required;
    }

    @Override
    public Set<ConfigOption<?>> optionalOptions() {
        Set<ConfigOption<?>> optional = new HashSet<>();
        optional.add(JdbcDataSinkOptions.BATCH_SIZE);
        optional.add(JdbcDataSinkOptions.FLUSH_INTERVAL_MS);
        optional.add(JdbcDataSinkOptions.AUTO_CREATE_TABLE);
        optional.add(JdbcDataSinkOptions.IGNORE_DROP_COLUMN);
        optional.add(JdbcDataSinkOptions.DLQ_ENABLED);
        optional.add(JdbcDataSinkOptions.DLQ_TASK);
        optional.add(JdbcDataSinkOptions.DLQ_PATH);
        optional.add(JdbcDataSinkOptions.ALLOW_KEYLESS);
        optional.add(JdbcDataSinkOptions.FENCE);
        optional.add(JdbcDataSinkOptions.BATCH_BYTES);
        optional.add(JdbcDataSinkOptions.EVENT_BYTES);
        return optional;
    }

    @Override
    public DataSink createDataSink(Context context) {
        FactoryHelper.createFactoryHelper(this, context).validate();
        Configuration cfg = context.getFactoryConfiguration();
        JdbcSinkConfig sinkConfig = new JdbcSinkConfig(
                cfg.get(JdbcDataSinkOptions.DIALECT),
                cfg.get(JdbcDataSinkOptions.URL),
                cfg.get(JdbcDataSinkOptions.USERNAME),
                cfg.get(JdbcDataSinkOptions.PASSWORD),
                cfg.get(JdbcDataSinkOptions.BATCH_SIZE),
                cfg.get(JdbcDataSinkOptions.FLUSH_INTERVAL_MS),
                cfg.get(JdbcDataSinkOptions.AUTO_CREATE_TABLE),
                cfg.get(JdbcDataSinkOptions.IGNORE_DROP_COLUMN),
                cfg.get(JdbcDataSinkOptions.DLQ_ENABLED),
                cfg.get(JdbcDataSinkOptions.ALLOW_KEYLESS),
                JdbcFence.parse(cfg.get(JdbcDataSinkOptions.FENCE)),
                cfg.get(JdbcDataSinkOptions.BATCH_BYTES),
                cfg.get(JdbcDataSinkOptions.EVENT_BYTES),
                cfg.get(JdbcDataSinkOptions.DLQ_TASK),
                cfg.get(JdbcDataSinkOptions.DLQ_PATH));
        return new JdbcDataSink(sinkConfig);
    }
}
