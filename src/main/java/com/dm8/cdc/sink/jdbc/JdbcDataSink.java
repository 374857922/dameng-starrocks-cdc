package com.dm8.cdc.sink.jdbc;

import org.apache.flink.cdc.common.sink.DataSink;
import org.apache.flink.cdc.common.sink.EventSinkProvider;
import org.apache.flink.cdc.common.sink.FlinkSinkProvider;
import org.apache.flink.cdc.common.sink.MetadataApplier;

/** Flink CDC 3.7.0 {@link DataSink} for MySQL, PostgreSQL, KingbaseES, SQL Server, and Dameng 8. */
public class JdbcDataSink implements DataSink {

    private final JdbcSinkConfig config;

    public JdbcDataSink(JdbcSinkConfig config) {
        this.config = config;
    }

    @Override
    public EventSinkProvider getEventSinkProvider() {
        return FlinkSinkProvider.of(new JdbcFlinkSink(config));
    }

    @Override
    public MetadataApplier getMetadataApplier() {
        return new JdbcMetadataApplier(config);
    }
}
