package com.dm8.cdc.connector.source;

import com.dm8.cdc.connector.config.DamengSourceConfig;
import org.apache.flink.cdc.common.source.DataSource;
import org.apache.flink.cdc.common.source.EventSourceProvider;
import org.apache.flink.cdc.common.source.FlinkSourceProvider;
import org.apache.flink.cdc.common.source.MetadataAccessor;

/** Flink CDC 3.x {@link DataSource} for Dameng 8 (DM8). */
public class DamengDataSource implements DataSource {

    private final DamengSourceConfig config;

    public DamengDataSource(DamengSourceConfig config) {
        this.config = config;
    }

    @Override
    public EventSourceProvider getEventSourceProvider() {
        return FlinkSourceProvider.of(new DamengSource(config));
    }

    @Override
    public MetadataAccessor getMetadataAccessor() {
        return new DamengMetadataAccessor(config);
    }

    @Override
    public boolean isParallelMetadataSource() {
        return false;
    }
}
