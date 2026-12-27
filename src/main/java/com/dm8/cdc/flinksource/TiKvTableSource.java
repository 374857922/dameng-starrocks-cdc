package com.dm8.cdc.flinksource;

import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.typeutils.base.LongSerializer;
import org.apache.flink.api.common.typeutils.base.array.BytePrimitiveArraySerializer;
import org.apache.flink.cdc.common.event.Event;
import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.connectors.tidb.metrics.TiDBSourceMetrics;
import org.apache.flink.cdc.connectors.tidb.table.utils.TableKeyRangeUtils;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.functions.source.RichParallelSourceFunction;
import org.apache.flink.streaming.api.functions.source.SourceFunction;
import org.apache.flink.util.Collector;
import org.tikv.cdc.CDCClient;
import org.tikv.common.TiConfiguration;
import org.tikv.common.key.Key;
import org.tikv.common.meta.TiTimestamp;
import org.tikv.common.operation.iterator.ConcreteScanIterator;
import org.tikv.kvproto.Coprocessor;
import org.tikv.shade.com.google.protobuf.ByteString;

/**
 * Uses the official connector's TiKV client directly. In 3.7 the bundled source resets the restored
 * timestamp in open/run and checkpoints rows still queued for asynchronous decoding. Here progress
 * advances only after synchronous emission, under Flink's checkpoint lock.
 */
final class TiKvTableSource extends RichParallelSourceFunction<Event> implements CheckpointedFunction {
    private static final long serialVersionUID = 1L;
    private final TiConfiguration config;
    private final TableId table;
    private final boolean initial;
    private volatile boolean cancelled;
    private transient TiKvJobSession session;
    private transient ListState<Long> offsets;
    private transient ListState<byte[]> cursors;
    private transient long resolvedTs;
    private transient ByteString lastSnapshotKey;

    TiKvTableSource(TiConfiguration config, TableId table, boolean initial) {
        this.config = config;
        this.table = table;
        this.initial = initial;
    }

    @Override
    public void initializeState(FunctionInitializationContext context) throws Exception {
        var store = context.getOperatorStateStore();
        offsets = store.getListState(new ListStateDescriptor<>("resolvedTsState", LongSerializer.INSTANCE));
        cursors = store.getListState(new ListStateDescriptor<>("snapshotKey", BytePrimitiveArraySerializer.INSTANCE));
        if (context.isRestored()) {
            var saved = offsets.get().iterator();
            if (!saved.hasNext() || (resolvedTs = saved.next()) <= 0 || saved.hasNext()) {
                throw new IllegalStateException("Invalid TiKV checkpoint or changed source parallelism: " + table);
            }
            for (byte[] key : cursors.get()) lastSnapshotKey = ByteString.copyFrom(key);
        }
    }

    // Flink can checkpoint as soon as open returns, before the legacy source thread starts.
    @Override
    public void open(org.apache.flink.configuration.Configuration parameters) throws Exception {
        session = TiKvJobSession.acquire(getRuntimeContext().getJobInfo().getJobId(), config);
        try {
            if (resolvedTs == 0) {
                resolvedTs = session.getTimestamp().getVersion();
                if (initial) lastSnapshotKey = ByteString.EMPTY;
            }
        } catch (RuntimeException failure) {
            close();
            throw failure;
        }
    }

    @Override
    public void close() throws Exception {
        if (session != null) {
            var current = session;
            session = null;
            current.close();
        }
    }

    @Override
    public void snapshotState(FunctionSnapshotContext context) throws Exception {
        offsets.clear();
        offsets.add(resolvedTs);
        cursors.clear();
        if (lastSnapshotKey != null) cursors.add(lastSnapshotKey.toByteArray());
    }

    @Override
    public void run(SourceFunction.SourceContext<Event> context) throws Exception {
        var task = getRuntimeContext().getTaskInfo();
        var metrics = new TiDBSourceMetrics(getRuntimeContext().getMetricGroup());
        metrics.registerMetrics();
        try {
            var info = session.getCatalog().getTable(table.getSchemaName(), table.getTableName());
            if (info == null) throw new IllegalArgumentException("TiDB table not found: " + table);
            if (info.isPartitionEnabled()) throw new IllegalArgumentException("Unsupported partitioned TiDB table: " + table);
            var range = TableKeyRangeUtils.getTableKeyRange(
                    info.getId(), task.getNumberOfParallelSubtasks(), task.getIndexOfThisSubtask());
            var decoder = new TiDbEventDeserializer(table, info);
            Collector<Event> out = new Collector<>() {
                @Override
                public void collect(Event event) {
                    context.collect(event);
                }

                @Override
                public void close() {
                    context.close();
                }
            };
            Object lock = context.getCheckpointLock();
            if (lastSnapshotKey != null) scan(range, decoder, out, lock);
            if (cancelled) return;
            try (var client = new CDCClient(session, range)) {
                client.start(resolvedTs);
                var changes = new TiKvChanges();
                while (!cancelled) {
                    var row = client.get();
                    if (row != null) {
                        if (TableKeyRangeUtils.isRecordKey(row.getKey().toByteArray())) changes.accept(row, resolvedTs);
                        continue;
                    }
                    // get() also consumes region progress. A fast region cannot advance another region's checkpoint.
                    long next = client.getMinResolvedTs();
                    if (next <= resolvedTs) {
                        Thread.sleep(10);
                        continue;
                    }
                    long lastCommit;
                    synchronized (lock) {
                        lastCommit = changes.emitThrough(next, decoder, out);
                        resolvedTs = next;
                    }
                    if (lastCommit > 0) {
                        long now = System.currentTimeMillis();
                        metrics.recordProcessTime(now);
                        metrics.recordEmitDelay(now - TiTimestamp.extractPhysical(lastCommit));
                    }
                }
            }
        } finally {
            close();
        }
    }

    private void scan(Coprocessor.KeyRange range, TiDbEventDeserializer decoder,
            Collector<Event> out, Object lock) throws Exception {
        var start = lastSnapshotKey.isEmpty() ? range.getStart() : Key.toRawKey(lastSnapshotKey).next().toByteString();
        var rows = new ConcreteScanIterator(
                session.getConf(), session.getRegionStoreClientBuilder(), start, range.getEnd(), resolvedTs);
        while (!cancelled && rows.hasNext()) {
            var row = rows.next();
            if (!TableKeyRangeUtils.isRecordKey(row.getKey().toByteArray())) continue;
            synchronized (lock) {
                decoder.deserialize(row, out);
                lastSnapshotKey = row.getKey();
            }
        }
        synchronized (lock) {
            if (!cancelled) lastSnapshotKey = null;
        }
    }

    @Override
    public void cancel() {
        cancelled = true;
    }
}
