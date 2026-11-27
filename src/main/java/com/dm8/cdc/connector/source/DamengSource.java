package com.dm8.cdc.connector.source;

import com.dm8.cdc.connector.config.DamengSourceConfig;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.connector.source.Boundedness;
import org.apache.flink.api.connector.source.Source;
import org.apache.flink.api.connector.source.SourceReader;
import org.apache.flink.api.connector.source.SourceReaderContext;
import org.apache.flink.api.connector.source.SplitEnumerator;
import org.apache.flink.api.connector.source.SplitEnumeratorContext;
import org.apache.flink.api.java.typeutils.ResultTypeQueryable;
import org.apache.flink.cdc.common.event.Event;
import org.apache.flink.cdc.runtime.typeutils.EventTypeInfo;
import org.apache.flink.core.io.SimpleVersionedSerializer;

/**
 * 达梦 8 FLIP-27 无界流 {@link Source} 入口，向 Flink CDC 3.7.0 Pipeline 输出标准
 * {@link Event} 流。
 * 实现 {@link ResultTypeQueryable} 以向 Flink 运行时显式声明 {@link EventTypeInfo} 序列化器。
 */
public class DamengSource
        implements Source<Event, DamengSplit, DamengCheckpointState>, ResultTypeQueryable<Event> {

    private static final long serialVersionUID = 1L;

    private final DamengSourceConfig config;

    public DamengSource(DamengSourceConfig config) {
        this.config = config;
    }

    @Override
    public Boundedness getBoundedness() {
        return Boundedness.CONTINUOUS_UNBOUNDED;
    }

    @Override
    public SplitEnumerator<DamengSplit, DamengCheckpointState> createEnumerator(
            SplitEnumeratorContext<DamengSplit> enumContext) {
        return new DamengSplitEnumerator(enumContext, null);
    }

    @Override
    public SplitEnumerator<DamengSplit, DamengCheckpointState> restoreEnumerator(
            SplitEnumeratorContext<DamengSplit> enumContext, DamengCheckpointState checkpoint) {
        return new DamengSplitEnumerator(enumContext, checkpoint);
    }

    @Override
    public SimpleVersionedSerializer<DamengSplit> getSplitSerializer() {
        return new DamengSplitSerializer();
    }

    @Override
    public SimpleVersionedSerializer<DamengCheckpointState> getEnumeratorCheckpointSerializer() {
        return new DamengCheckpointStateSerializer();
    }

    @Override
    public SourceReader<Event, DamengSplit> createReader(SourceReaderContext readerContext) {
        return new DamengSourceReader(config, readerContext);
    }

    @Override
    public TypeInformation<Event> getProducedType() {
        return new EventTypeInfo();
    }
}
