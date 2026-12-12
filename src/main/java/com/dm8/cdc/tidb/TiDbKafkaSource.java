package com.dm8.cdc.tidb;

import java.io.IOException;
import java.math.BigInteger;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.connector.source.Boundedness;
import org.apache.flink.api.connector.source.Source;
import org.apache.flink.api.connector.source.SourceReaderContext;
import org.apache.flink.api.connector.source.SplitEnumerator;
import org.apache.flink.api.connector.source.SplitEnumeratorContext;
import org.apache.flink.api.java.typeutils.ResultTypeQueryable;
import org.apache.flink.cdc.common.event.Event;
import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.common.schema.Schema;
import org.apache.flink.cdc.runtime.typeutils.EventTypeInfo;
import org.apache.flink.core.io.SimpleVersionedSerializer;
import org.apache.flink.kafka.shaded.org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.flink.kafka.shaded.org.apache.kafka.common.serialization.ByteArrayDeserializer;

/** One dedicated Kafka partition per TiDB handoff. */
final class TiDbKafkaSource
        implements Source<Event, TiDbSourceSplit, TiDbKafkaSource.Assignment>, ResultTypeQueryable<Event> {
    private static final long serialVersionUID = 1L;
    private final String brokers;
    private final String topic;
    private final String handoffId;
    private final long firstOffset;
    private final BigInteger snapshotTso;
    private final Map<TableId, Schema> schemas;

    TiDbKafkaSource(
            String brokers,
            String topic,
            String handoffId,
            long firstOffset,
            BigInteger snapshotTso,
            Map<TableId, Schema> schemas) {
        this.brokers = brokers;
        this.topic = topic;
        this.handoffId = handoffId;
        this.firstOffset = firstOffset;
        this.snapshotTso = snapshotTso;
        this.schemas = Map.copyOf(schemas);
    }

    @Override
    public Boundedness getBoundedness() {
        return Boundedness.CONTINUOUS_UNBOUNDED;
    }

    @Override
    public TiDbKafkaReader createReader(SourceReaderContext context) {
        if (context.getIndexOfSubtask() != 0) throw new IllegalStateException("TiDB source parallelism must be 1");
        var tables = schemas.keySet().stream()
                .map(id -> new TiDbReadProgress.Table(id.getSchemaName(), id.getTableName()))
                .collect(Collectors.toUnmodifiableSet());
        var reader = new TiDbKafkaReader(
                handoffId,
                topic,
                snapshotTso,
                tables,
                () -> new KafkaConsumer<>(
                        Map.of(
                                "bootstrap.servers",
                                brokers,
                                "enable.auto.commit",
                                false,
                                "auto.offset.reset",
                                "none",
                                "max.poll.records",
                                100,
                                "allow.auto.create.topics",
                                false),
                        new ByteArrayDeserializer(),
                        new ByteArrayDeserializer()),
                new TiDbRowProjection(schemas),
                offset -> TiDbHandoff.verifyReaderTopic(brokers, topic, handoffId, offset));
        context.metricGroup().gauge("tidbNextOffset", reader::nextOffset);
        context.metricGroup().gauge("tidbResolvedTso", reader::resolvedTso);
        context.metricGroup().gauge("tidbCompletedCheckpointId", reader::completedCheckpointId);
        context.metricGroup().gauge("tidbCompletedCheckpointOffset", reader::completedCheckpointOffset);
        context.metricGroup().gauge("tidbDeliveryLag", reader::deliveryLag);
        return reader;
    }

    @Override
    public SplitEnumerator<TiDbSourceSplit, Assignment> createEnumerator(
            SplitEnumeratorContext<TiDbSourceSplit> context) {
        var initial = new TiDbReadProgress.Snapshot(firstOffset, BigInteger.ZERO, Map.of());
        return restoreEnumerator(context, new Assignment(new TiDbSourceSplit(handoffId, initial)));
    }

    @Override
    public SplitEnumerator<TiDbSourceSplit, Assignment> restoreEnumerator(
            SplitEnumeratorContext<TiDbSourceSplit> context, Assignment checkpoint) {
        return new SplitEnumerator<>() {
            private TiDbSourceSplit pending = checkpoint.pending();

            @Override
            public void start() {
                if (context.currentParallelism() != 1)
                    throw new IllegalStateException("TiDB source parallelism must be 1");
            }

            @Override
            public void handleSplitRequest(int subtaskId, String requesterHostname) {
                addReader(subtaskId);
            }

            @Override
            public void addReader(int subtaskId) {
                if (pending != null && subtaskId == 0) {
                    context.assignSplit(pending, subtaskId);
                    pending = null;
                }
            }

            @Override
            public void addSplitsBack(List<TiDbSourceSplit> splits, int subtaskId) {
                if (splits.isEmpty()) return;
                if (subtaskId != 0 || splits.size() != 1 || pending != null) {
                    throw new IllegalStateException("Unexpected TiDB split reassignment");
                }
                pending = splits.get(0);
            }

            @Override
            public Assignment snapshotState(long checkpointId) {
                return new Assignment(pending);
            }

            @Override
            public void close() {}
        };
    }

    @Override
    public SimpleVersionedSerializer<TiDbSourceSplit> getSplitSerializer() {
        return new TiDbSourceSplit.Serializer();
    }

    record Assignment(TiDbSourceSplit pending) {}

    @Override
    public SimpleVersionedSerializer<Assignment> getEnumeratorCheckpointSerializer() {
        var splits = getSplitSerializer();
        return new SimpleVersionedSerializer<>() {
            @Override
            public int getVersion() {
                return splits.getVersion();
            }

            @Override
            public byte[] serialize(Assignment state) throws IOException {
                return state.pending() == null ? new byte[0] : splits.serialize(state.pending());
            }

            @Override
            public Assignment deserialize(int version, byte[] bytes) throws IOException {
                if (version != getVersion())
                    throw new IOException("Unsupported TiDB assignment checkpoint version: " + version);
                return new Assignment(bytes.length == 0 ? null : splits.deserialize(version, bytes));
            }
        };
    }

    @Override
    public TypeInformation<Event> getProducedType() {
        return new EventTypeInfo();
    }
}
