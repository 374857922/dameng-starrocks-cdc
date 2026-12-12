package com.dm8.cdc.tidb;

import java.io.IOException;
import java.math.BigInteger;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.NavigableMap;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.LongConsumer;
import java.util.function.Supplier;
import org.apache.flink.api.connector.source.ReaderOutput;
import org.apache.flink.api.connector.source.SourceReader;
import org.apache.flink.cdc.common.event.Event;
import org.apache.flink.core.io.InputStatus;
import org.apache.flink.kafka.shaded.org.apache.kafka.clients.consumer.Consumer;
import org.apache.flink.kafka.shaded.org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.flink.kafka.shaded.org.apache.kafka.common.TopicPartition;

/** Reads the dedicated partition without using consumer group offsets as recovery state. */
final class TiDbKafkaReader implements SourceReader<Event, TiDbSourceSplit> {
    interface Projection {
        List<Event> schemas();

        List<TiDbReadProgress.RowKey> keys(TiCdcOpenProtocol.Row row);

        List<Event> convert(TiCdcOpenProtocol.Row row);
    }

    private final String handoffId;
    private final TopicPartition partition;
    private final BigInteger snapshotTso;
    private final Set<TiDbReadProgress.Table> tables;
    private final Supplier<Consumer<byte[], byte[]>> consumerFactory;
    private final Projection projection;
    private final LongConsumer verifyTopic;
    private final ArrayDeque<ConsumerRecord<byte[], byte[]>> records = new ArrayDeque<>();
    private final ArrayDeque<Event> outputEvents = new ArrayDeque<>();
    private CompletableFuture<Void> available = new CompletableFuture<>();
    private TiDbReadProgress progress;
    private final NavigableMap<Long, Long> checkpointOffsets = new TreeMap<>();
    private volatile long deliveredNextOffset = -1;
    private volatile long completedCheckpointId = -1;
    private volatile long completedCheckpointOffset = -1;
    private volatile long observedEndOffset = -1;
    private volatile String deliveredResolvedTso = "0";
    private TiDbReadProgress.Batch pending;
    private Consumer<byte[], byte[]> consumer;

    TiDbKafkaReader(
            String handoffId,
            String topic,
            BigInteger snapshotTso,
            Set<TiDbReadProgress.Table> tables,
            Supplier<Consumer<byte[], byte[]>> consumerFactory,
            Projection projection,
            LongConsumer verifyTopic) {
        this.handoffId = handoffId;
        this.partition = new TopicPartition(topic, 0);
        this.snapshotTso = snapshotTso;
        this.tables = Set.copyOf(tables);
        this.consumerFactory = consumerFactory;
        this.projection = projection;
        this.verifyTopic = verifyTopic;
    }

    @Override
    public void start() {}

    @Override
    public void addSplits(List<TiDbSourceSplit> splits) {
        if (splits.size() != 1
                || progress != null
                || !handoffId.equals(splits.get(0).handoffId())) {
            throw new IllegalStateException("TiDB checkpoint does not match the dedicated Kafka handoff");
        }
        var state = splits.get(0).progress();
        progress = new TiDbReadProgress(snapshotTso, tables, state);
        deliveredNextOffset = state.nextOffset();
        deliveredResolvedTso = state.resolved().toString();
        outputEvents.addAll(projection.schemas());
        available.complete(null);
    }

    @Override
    public InputStatus pollNext(ReaderOutput<Event> output) throws IOException {
        if (progress == null) return InputStatus.NOTHING_AVAILABLE;
        if (consumer == null) openAtCheckpoint();
        if (!outputEvents.isEmpty()) {
            deliverOne(output);
            return InputStatus.MORE_AVAILABLE;
        }
        if (records.isEmpty()) {
            consumer.poll(Duration.ZERO).records(partition).forEach(records::addLast);
            // Kafka's lag is measured from its fetch position, which can lead Flink delivery.
            var lag = consumer.currentLag(partition);
            if (lag.isPresent()) {
                long position = consumer.position(partition, Duration.ZERO);
                observedEndOffset =
                        position > Long.MAX_VALUE - lag.getAsLong() ? Long.MAX_VALUE : position + lag.getAsLong();
            }
        }
        var record = records.pollFirst();
        if (record == null) {
            available =
                    CompletableFuture.runAsync(() -> {}, CompletableFuture.delayedExecutor(50, TimeUnit.MILLISECONDS));
            return InputStatus.NOTHING_AVAILABLE;
        }
        try {
            pending = progress.stage(
                    record.offset(), TiCdcOpenProtocol.decode(record.key(), record.value()), projection::keys);
            List<Event> batch = new ArrayList<>();
            for (var row : pending.rows()) batch.addAll(projection.convert(row));
            outputEvents.addAll(batch);
        } catch (IOException | RuntimeException e) {
            throw new IOException("TiDB CDC failed at " + partition + " offset " + record.offset(), e);
        }
        if (outputEvents.isEmpty()) {
            finishBatch();
        } else {
            deliverOne(output);
        }
        return InputStatus.MORE_AVAILABLE;
    }

    private void deliverOne(ReaderOutput<Event> output) {
        output.collect(outputEvents.getFirst());
        outputEvents.removeFirst();
        if (outputEvents.isEmpty() && pending != null) finishBatch();
    }

    private void finishBatch() {
        progress.markDelivered(pending);
        deliveredNextOffset = pending.nextOffset();
        deliveredResolvedTso = pending.resolved().toString();
        pending = null;
    }

    private void openAtCheckpoint() throws IOException {
        long offset = deliveredNextOffset;
        verifyTopic.accept(offset);
        consumer = consumerFactory.get();
        var partitions = consumer.partitionsFor(partition.topic(), Duration.ofSeconds(5));
        if (partitions.size() != 1 || partitions.get(0).partition() != 0) {
            throw new IOException("TiDB requires the original single partition topic");
        }
        var assigned = List.of(partition);
        long first = consumer.beginningOffsets(assigned, Duration.ofSeconds(5)).get(partition);
        long end = consumer.endOffsets(assigned, Duration.ofSeconds(5)).get(partition);
        if (offset < first || offset > end) {
            throw new IOException("TiDB checkpoint offset " + offset + " is not retained for " + partition);
        }
        observedEndOffset = end;
        consumer.assign(assigned);
        consumer.seek(partition, offset);
    }

    long nextOffset() {
        return deliveredNextOffset;
    }

    String resolvedTso() {
        return deliveredResolvedTso;
    }

    @Override
    public List<TiDbSourceSplit> snapshotState(long checkpointId) {
        if (progress == null) return List.of();
        var snapshot = progress.snapshot();
        checkpointOffsets.put(checkpointId, snapshot.nextOffset());
        return List.of(new TiDbSourceSplit(handoffId, snapshot));
    }

    @Override
    public void notifyCheckpointComplete(long checkpointId) {
        Long offset = checkpointOffsets.get(checkpointId);
        checkpointOffsets.headMap(checkpointId, true).clear();
        if (offset != null && checkpointId > completedCheckpointId) {
            completedCheckpointOffset = offset;
            completedCheckpointId = checkpointId;
        }
    }

    @Override
    public void notifyCheckpointAborted(long checkpointId) {
        checkpointOffsets.remove(checkpointId);
    }

    long completedCheckpointId() {
        return completedCheckpointId;
    }

    long completedCheckpointOffset() {
        return completedCheckpointOffset;
    }

    long deliveryLag() {
        long end = observedEndOffset;
        long delivered = deliveredNextOffset;
        return end < 0 || delivered < 0 ? -1 : Math.max(0, end - delivered);
    }

    @Override
    public CompletableFuture<Void> isAvailable() {
        return available;
    }

    @Override
    public void notifyNoMoreSplits() {}

    @Override
    public void close() {
        available.complete(null);
        if (consumer != null) consumer.close(Duration.ofSeconds(5));
    }
}
