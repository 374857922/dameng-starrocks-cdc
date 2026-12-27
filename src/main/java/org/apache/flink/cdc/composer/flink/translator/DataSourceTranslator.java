package org.apache.flink.cdc.composer.flink.translator;

import java.util.Map;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.cdc.common.configuration.Configuration;
import org.apache.flink.cdc.common.event.Event;
import org.apache.flink.cdc.common.factories.DataSourceFactory;
import org.apache.flink.cdc.common.factories.FactoryHelper;
import org.apache.flink.cdc.common.source.DataSource;
import org.apache.flink.cdc.common.source.EventSourceProvider;
import org.apache.flink.cdc.common.source.FlinkSourceFunctionProvider;
import org.apache.flink.cdc.common.source.FlinkSourceProvider;
import org.apache.flink.cdc.composer.definition.SourceDef;
import org.apache.flink.cdc.composer.flink.FlinkEnvironmentUtils;
import org.apache.flink.cdc.composer.utils.FactoryDiscoveryUtils;
import org.apache.flink.cdc.runtime.typeutils.EventTypeInfo;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

/**
 * Flink CDC 3.7 composer compatibility overlay. The composer constructs this translator directly
 * and has no provider SPI for a union. Keep the two public entry points and single-source UIDs
 * compatible with 3.7, including the legacy SourceFunction bridge used by TiKV and Vitess.
 */
public class DataSourceTranslator {
    public record TableSources(Map<String, FlinkSourceFunctionProvider> functions) implements EventSourceProvider {}

    public DataSource createDataSource(SourceDef def, Configuration pipeline, StreamExecutionEnvironment env) {
        var factory = FactoryDiscoveryUtils.getFactoryByIdentifier(def.getType(), DataSourceFactory.class);
        FactoryDiscoveryUtils.getJarPathByIdentifier(factory).ifPresent(url -> FlinkEnvironmentUtils.addJar(env, url));
        return factory.createDataSource(new FactoryHelper.DefaultContext(
                def.getConfig(), pipeline, Thread.currentThread().getContextClassLoader(), env.getConfiguration()));
    }

    public DataStream<Event> translate(SourceDef def, DataSource source, StreamExecutionEnvironment env,
            int parallelism, OperatorUidGenerator uids) {
        var provider = source.getEventSourceProvider();
        String name = def.getName().orElse("Flink CDC Event Source: " + def.getType());
        var type = new EventTypeInfo();
        if (provider instanceof TableSources tables) {
            // Each table needs its own resolvedTsState and snapshot cursor, independent of selection order.
            var streams = tables.functions().entrySet().stream().map(entry -> {
                String suffix = "source-" + entry.getKey();
                String uid = uids.generateUid(suffix);
                return env.addSource(entry.getValue().getSourceFunction(), type)
                        .setParallelism(parallelism)
                        .name(name + " / " + entry.getKey())
                        .uid(uid == null ? suffix : uid);
            }).toList();
            return union(streams);
        }
        DataStreamSource<Event> stream;
        if (provider instanceof FlinkSourceProvider modern) {
            stream = env.fromSource(modern.getSource(), WatermarkStrategy.noWatermarks(), name, type);
        } else if (provider instanceof FlinkSourceFunctionProvider legacy) {
            stream = env.addSource(legacy.getSourceFunction(), type);
            def.getName().ifPresent(stream::name);
        } else {
            throw new IllegalStateException("Unsupported EventSourceProvider type " + provider.getClass().getName());
        }
        return stream.setParallelism(parallelism).uid(uids.generateUid("source"));
    }

    @SuppressWarnings("unchecked")
    private static DataStream<Event> union(java.util.List<? extends DataStream<Event>> streams) {
        return streams.get(0).union(streams.subList(1, streams.size()).toArray(DataStream[]::new));
    }
}
