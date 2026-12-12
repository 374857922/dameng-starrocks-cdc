package com.dm8.cdc.tidb;

import static org.junit.jupiter.api.Assertions.*;

import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import org.apache.flink.api.common.eventtime.Watermark;
import org.apache.flink.api.connector.source.ReaderOutput;
import org.apache.flink.api.connector.source.SourceOutput;
import org.apache.flink.cdc.common.event.CreateTableEvent;
import org.apache.flink.cdc.common.event.DataChangeEvent;
import org.apache.flink.cdc.common.event.Event;
import org.apache.flink.cdc.common.event.OperationType;
import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.common.schema.Schema;
import org.apache.flink.cdc.common.types.DataTypes;
import org.apache.flink.kafka.shaded.org.apache.kafka.clients.admin.Admin;
import org.apache.flink.kafka.shaded.org.apache.kafka.clients.admin.NewTopic;
import org.apache.flink.kafka.shaded.org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.flink.kafka.shaded.org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.flink.kafka.shaded.org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.flink.kafka.shaded.org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.flink.kafka.shaded.org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.flink.kafka.shaded.org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.flink.kafka.shaded.org.apache.kafka.common.Node;
import org.apache.flink.kafka.shaded.org.apache.kafka.common.PartitionInfo;
import org.apache.flink.kafka.shaded.org.apache.kafka.common.TopicPartition;
import org.apache.flink.kafka.shaded.org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.flink.kafka.shaded.org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

class TiDbKafkaReaderTest {
    private static final String TOPIC = "handoff";
    private static final TopicPartition PARTITION = new TopicPartition(TOPIC, 0);
    private static final String ID = "cluster/topic/1/2";

    @Test
    void restoresOriginalRecordWhenInterruptedBetweenOldKeyDeleteAndNewKeyInsert() throws Exception {
        var initial = new TiDbSourceSplit(ID, new TiDbReadProgress.Snapshot(0, BigInteger.ZERO, Map.of()));
        var first = reader(initial);
        var firstOutput = new Output();
        TiDbSourceSplit checkpoint;
        try (first) {
            first.pollNext(firstOutput); // schema
            first.pollNext(firstOutput); // old key delete
            assertEquals(OperationType.DELETE, change(firstOutput.events.get(1)).op());
            checkpoint = first.snapshotState(1).get(0);
            assertEquals(initial, checkpoint);
        }

        var serializer = new TiDbSourceSplit.Serializer();
        var restored = reader(serializer.deserialize(serializer.getVersion(), serializer.serialize(checkpoint)));
        try (restored) {
            var output = new Output();
            restored.pollNext(output);
            restored.pollNext(output);
            assertEquals(0, restored.snapshotState(2).get(0).progress().nextOffset());
            restored.pollNext(output);
            assertInstanceOf(CreateTableEvent.class, output.events.get(0));
            assertEquals(OperationType.DELETE, change(output.events.get(1)).op());
            assertEquals(OperationType.INSERT, change(output.events.get(2)).op());
            assertEquals(1, restored.snapshotState(3).get(0).progress().nextOffset());
            assertEquals(-1, restored.completedCheckpointOffset());
            restored.notifyCheckpointComplete(2);
            assertEquals(0, restored.completedCheckpointOffset());
            restored.notifyCheckpointComplete(3);
            restored.notifyCheckpointComplete(2);
            assertEquals(3, restored.completedCheckpointId());
            assertEquals(1, restored.completedCheckpointOffset());
            assertEquals(0, restored.deliveryLag());
        }
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "CDC_TEST_KAFKA", matches = ".+")
    void readsAndResumesFromCheckpointAgainstRealKafka() throws Exception {
        String brokers = System.getenv("CDC_TEST_KAFKA");
        String topic = "cdc-reader-test-" + java.util.UUID.randomUUID();
        var options = Map.<String, Object>of(
                "bootstrap.servers", brokers, "request.timeout.ms", 5000, "default.api.timeout.ms", 5000);
        try (var admin = Admin.create(options)) {
            admin.createTopics(List.of(new NewTopic(topic, 1, (short) 1))).all().get(10, TimeUnit.SECONDS);
            try {
                String clusterId = admin.describeCluster().clusterId().get(5, TimeUnit.SECONDS);
                String topicId = admin.describeTopics(List.of(topic))
                        .allTopicNames()
                        .get(5, TimeUnit.SECONDS)
                        .get(topic)
                        .topicId()
                        .toString();
                String identity = clusterId + "/" + topicId + "/1/2";
                try (var producer =
                        new KafkaProducer<>(options, new ByteArraySerializer(), new ByteArraySerializer())) {
                    for (int id = 1; id <= 2; id++) {
                        producer.send(new ProducerRecord<>(
                                        topic,
                                        frame(
                                                true,
                                                "{\"ts\":" + (id + 1) + ",\"scm\":\"app\",\"tbl\":\"orders\",\"t\":1}"),
                                        frame(false, "{\"u\":{\"id\":{\"t\":3,\"v\":" + id + "}}}")))
                                .get(10, TimeUnit.SECONDS);
                    }
                }
                var initial =
                        new TiDbSourceSplit(identity, new TiDbReadProgress.Snapshot(0, BigInteger.ZERO, Map.of()));
                TiDbSourceSplit checkpoint;
                try (var reader = liveReader(brokers, topic, initial)) {
                    var out = new Output();
                    awaitEvents(reader, out, 2);
                    checkpoint = reader.snapshotState(1).get(0);
                    assertEquals(1, checkpoint.progress().nextOffset());
                }
                var serializer = new TiDbSourceSplit.Serializer();
                try (var reader = liveReader(
                        brokers,
                        topic,
                        serializer.deserialize(serializer.getVersion(), serializer.serialize(checkpoint)))) {
                    var out = new Output();
                    awaitEvents(reader, out, 2);
                    assertEquals(2, change(out.events.get(1)).after().getInt(0));
                    assertEquals(2, reader.snapshotState(2).get(0).progress().nextOffset());
                }
            } finally {
                admin.deleteTopics(List.of(topic)).all().get(10, TimeUnit.SECONDS);
            }
        }
    }

    private static TiDbKafkaReader liveReader(String brokers, String topic, TiDbSourceSplit split) {
        var schema = Schema.newBuilder()
                .physicalColumn("id", DataTypes.INT().notNull())
                .primaryKey("id")
                .build();
        var reader = new TiDbKafkaReader(
                split.handoffId(),
                topic,
                BigInteger.ONE,
                Set.of(new TiDbReadProgress.Table("app", "orders")),
                () -> new KafkaConsumer<>(
                        Map.of("bootstrap.servers", brokers, "enable.auto.commit", false, "auto.offset.reset", "none"),
                        new ByteArrayDeserializer(),
                        new ByteArrayDeserializer()),
                new TiDbRowProjection(Map.of(TableId.tableId("app", "orders"), schema)),
                offset -> TiDbHandoff.verifyReaderTopic(brokers, topic, split.handoffId(), offset));
        reader.addSplits(List.of(split));
        return reader;
    }

    private static void awaitEvents(TiDbKafkaReader reader, Output out, int count) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (out.events.size() < count && System.nanoTime() < deadline) {
            reader.pollNext(out);
            if (out.events.size() < count) reader.isAvailable().get(1, TimeUnit.SECONDS);
        }
        assertEquals(count, out.events.size());
    }

    private static DataChangeEvent change(Event event) {
        return assertInstanceOf(DataChangeEvent.class, event);
    }

    private static TiDbKafkaReader reader(TiDbSourceSplit split) {
        var consumer = new MockConsumer<byte[], byte[]>(OffsetResetStrategy.NONE);
        consumer.updatePartitions(TOPIC, List.of(new PartitionInfo(TOPIC, 0, Node.noNode(), new Node[0], new Node[0])));
        consumer.updateBeginningOffsets(Map.of(PARTITION, 0L));
        consumer.updateEndOffsets(Map.of(PARTITION, 1L));
        consumer.schedulePollTask(() -> consumer.addRecord(new ConsumerRecord<>(
                TOPIC,
                0,
                0,
                frame(true, "{\"ts\":2,\"scm\":\"app\",\"tbl\":\"orders\",\"t\":1}"),
                frame(false, "{\"p\":{\"id\":{\"t\":3,\"v\":1}},\"u\":{\"id\":{\"t\":3,\"v\":2}}}"))));
        var schema = Schema.newBuilder()
                .physicalColumn("id", DataTypes.INT().notNull())
                .primaryKey("id")
                .build();
        var projection = new TiDbRowProjection(Map.of(TableId.tableId("app", "orders"), schema));
        var reader = new TiDbKafkaReader(
                ID,
                TOPIC,
                BigInteger.ONE,
                Set.of(new TiDbReadProgress.Table("app", "orders")),
                () -> consumer,
                projection,
                offset -> assertEquals(split.progress().nextOffset(), offset));
        reader.addSplits(List.of(split));
        return reader;
    }

    private static byte[] frame(boolean key, String json) {
        byte[] data = json.getBytes(StandardCharsets.UTF_8);
        var buffer = ByteBuffer.allocate(data.length + (key ? 16 : 8));
        if (key) buffer.putLong(1);
        return buffer.putLong(data.length).put(data).array();
    }

    private static final class Output implements ReaderOutput<Event> {
        private final List<Event> events = new ArrayList<>();

        @Override
        public void collect(Event event) {
            events.add(event);
        }

        @Override
        public void collect(Event event, long timestamp) {
            collect(event);
        }

        @Override
        public void emitWatermark(Watermark watermark) {}

        @Override
        public void markIdle() {}

        @Override
        public void markActive() {}

        @Override
        public SourceOutput<Event> createOutputForSplit(String split) {
            return this;
        }

        @Override
        public void releaseOutputForSplit(String split) {}
    }
}
