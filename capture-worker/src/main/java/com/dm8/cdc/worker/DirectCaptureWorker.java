package com.dm8.cdc.worker;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.debezium.config.Configuration;
import io.debezium.document.DocumentReader;
import io.debezium.document.DocumentWriter;
import io.debezium.embedded.Connect;
import io.debezium.engine.DebeziumEngine;
import io.debezium.engine.RecordChangeEvent;
import io.debezium.engine.format.ChangeEventFormat;
import io.debezium.relational.history.AbstractDatabaseHistory;
import io.debezium.relational.history.DatabaseHistoryException;
import io.debezium.relational.history.DatabaseHistoryListener;
import io.debezium.relational.history.HistoryRecord;
import io.debezium.relational.history.HistoryRecordComparator;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.PrintStream;
import java.lang.management.ManagementFactory;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import javax.management.JMException;
import javax.management.ObjectName;
import org.apache.kafka.connect.json.JsonConverter;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.storage.MemoryOffsetBackingStore;

/**
 * Brokerless Debezium worker. stdout is reserved for the batch protocol; stdin is the control pipe.
 *
 * <p>The worker deletes {@code connector.properties} (database password) and the restore bundle as soon as
 * it has loaded them. It stops when the control pipe reaches EOF, so a dead parent JVM never leaves an
 * orphan holding the database session.
 */
public class DirectCaptureWorker {
    /** Exit code used when the parent closed the control pipe. */
    static final int PEER_GONE = 3;

    public static void main(String[] args) {
        int status;
        try {
            run(args);
            System.err.println("Direct Debezium capture engine stopped");
            status = 0;
        } catch (Throwable e) {
            System.err.println("Direct Debezium capture worker failed");
            e.printStackTrace(System.err);
            status = 1;
        }
        exit(status);
    }

    private static void run(String[] args) throws Exception {
        if (args.length != 1) throw new IllegalArgumentException("Usage: DirectCaptureWorker <connector.properties>");
        var properties = new Properties();
        Path config = Path.of(args[0]);
        try (var reader = Files.newBufferedReader(config)) {
            properties.load(reader);
        }
        // The file holds the database password; nothing reads it again.
        Files.delete(config);
        require(properties, "name");
        require(properties, "database.history.file.filename");
        require(properties, "capture.connector.jar");
        Path connectorJar = Path.of((String) properties.remove("capture.connector.jar"));
        String connector = properties.getProperty("capture.connector", "dameng");
        boolean dameng =
                switch (connector) {
                    case "dameng" -> true;
                    case "kingbase" -> false;
                    default -> throw new IllegalArgumentException("Unsupported direct Debezium connector");
                };
        properties.setProperty(
                "connector.class",
                dameng ? "io.debezium.connector.dm.DMConnector" : "io.debezium.connector.kingbase.KBConnector");
        if (dameng) properties.setProperty("database.connection.adapter", "logminer");
        SeededOffsetStore.initialize(properties);
        properties.setProperty("offset.storage", SeededOffsetStore.class.getName());
        properties.setProperty("internal.key.converter", JsonConverter.class.getName());
        properties.setProperty("internal.key.converter.schemas.enable", "false");
        properties.setProperty("internal.value.converter", JsonConverter.class.getName());
        if (dameng) {
            properties.setProperty("database.history", CheckpointHistory.class.getName());
            // SchemaHistoryState de-duplicates by tableChanges, which recovery only uses when DDL is not preferred.
            properties.setProperty("database.history.prefer.ddl", "false");
        }
        properties.setProperty("offset.flush.interval.ms", "0");
        properties.setProperty("tombstones.on.delete", "false");
        properties.setProperty("decimal.handling.mode", "string");
        // Bounded Debezium input queue and independent checkpoint window apply backpressure.
        if (!dameng) properties.setProperty("heartbeat.interval.ms", "1000");
        properties.setProperty("max.batch.size", "4096");
        properties.setProperty("max.queue.size", "8192");
        // Debezium queue byte accounting is an additional guard, not a hard JVM RSS bound.
        properties.setProperty("max.queue.size.in.bytes", "67108864");
        properties.setProperty("include.schema.changes", Boolean.toString(dameng));
        // Every row schema carries each column's source type/length/scale. The RestCloud DM connector emits no
        // schema change record for streaming DDL, so the Flink-side projection derives schema evolution from these.
        properties.setProperty("column.propagate.source.type", ".*");

        // The RestCloud connector loads child-first from its own JAR with the task patched in memory.
        var connectorLoader =
                RestCloudConnectorLoader.open(connectorJar, connector, DirectCaptureWorker.class.getClassLoader());
        Thread.currentThread().setContextClassLoader(connectorLoader);
        PrintStream protocol = new PrintStream(
                new java.io.BufferedOutputStream(new java.io.FileOutputStream(java.io.FileDescriptor.out), 64 * 1024),
                false,
                StandardCharsets.UTF_8);
        System.setOut(System.err);
        // Only Kingbase receives cumulative ACKs. The engine thread alone marks offsets processed.
        BlockingQueue<String> replies = dameng ? null : new ArrayBlockingQueue<>(64);
        int maxBatches = dameng
                ? 16
                : CheckpointWindow.setting(
                        System.getenv("CDC_KB_ACK_MAX_BATCHES"), 16, 1, 128, "CDC_KB_ACK_MAX_BATCHES");
        int maxRecords = dameng
                ? 32768
                : CheckpointWindow.setting(
                        System.getenv("CDC_KB_ACK_MAX_RECORDS"), 32768, 4096, 131072, "CDC_KB_ACK_MAX_RECORDS");
        int maxMiB = dameng
                ? 128
                : CheckpointWindow.setting(System.getenv("CDC_KB_ACK_MAX_MIB"), 128, 16, 512, "CDC_KB_ACK_MAX_MIB");
        var window =
                new CheckpointWindow<RecordChangeEvent<SourceRecord>>(maxBatches, maxRecords, maxMiB * 1024L * 1024);
        // Kingbase uses nested JSON instead of JSON-escaped JSON strings; DM keeps its LOB path.
        boolean rawJson = !dameng && !"false".equalsIgnoreCase(System.getenv("CDC_KB_RAW_JSON"));
        var windowStats = new WindowStats();
        if (!dameng)
            System.err.println("Kingbase window config batches=" + maxBatches + " records=" + maxRecords
                    + " estimatedMiB=" + maxMiB + " rawJson=" + rawJson);
        var peer = new Thread(
                () -> {
                    String reason = drainControl(
                            new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8)), replies);
                    System.err.println("Direct Debezium capture worker stopping: " + reason);
                    Runtime.getRuntime().halt(PEER_GONE);
                },
                "capture-peer");
        peer.setDaemon(true);
        peer.start();

        var json = new ObjectMapper();
        var converter = new JsonConverter();
        converter.configure(Map.of("schemas.enable", true), false);
        var lob = new DamengLobLookup(properties, json);
        var nextBatch = new AtomicLong();
        var sentHistory = new AtomicReference<String>();
        var failure = new AtomicReference<Throwable>();
        DebeziumEngine.ChangeConsumer<RecordChangeEvent<SourceRecord>> capture = (polled, committer) -> {
            if (polled.isEmpty()) return;
            // RestCloud Kingbase 1.9.7 may resume incorrectly from a synthetic heartbeat's
            // commit-only LSN. Heartbeats wake the engine to drain ACKs, but do not participate
            // in BatchEnd, markProcessed or slot confirmation. The last real record is the
            // recovery boundary (including when a poll contains rows followed by a heartbeat).
            var events = dameng ? polled : kingbaseDataEvents(polled);
            long id = 0;
            try {
                if (events.isEmpty()) {
                    drainAcknowledgements(replies, window, committer);
                    while (!window.isEmpty()) commitAcknowledgement(replies.take(), window, committer);
                    return;
                }
                id = nextBatch.incrementAndGet();
                var offset = events.get(events.size() - 1).record().sourceOffset();
                boolean requiresAck = !dameng && (offset == null || !Boolean.TRUE.equals(offset.get("snapshot")));
                if (!dameng) drainAcknowledgements(replies, window, committer);
                // Never let a snapshot-marked batch commit past a pending streaming batch.
                if (!requiresAck && !dameng) {
                    while (!window.isEmpty()) commitAcknowledgement(replies.take(), window, committer);
                }
                if (requiresAck) {
                    // Reserve the window BEFORE publishing BatchEnd, so an immediate checkpoint reply
                    // cannot race registration. The size estimate is conservative for the wire format,
                    // not a JVM object-size guarantee. A single oversized batch is allowed alone.
                    long estimatedBytes = estimateBatchBytes(events);
                    while (!window.fits(events.size(), estimatedBytes)) {
                        awaitWindowAck(replies, window, committer, windowStats);
                    }
                    window.add(id, events, estimatedBytes);
                    windowStats.observe(window);
                    writeBatch(protocol, json, converter, null, id, events, sentHistory, true, rawJson);
                    drainAcknowledgements(replies, window, committer);
                    windowStats.report();
                    // A short batch is not evidence that capture is idle: continue polling until
                    // the bounded window fills. Heartbeat-only polls still drain the idle prefix.
                    while (!window.isEmpty() && window.full()) {
                        awaitWindowAck(replies, window, committer, windowStats);
                    }
                } else {
                    writeBatch(protocol, json, converter, dameng ? lob : null, id, events, sentHistory, false, rawJson);
                    for (var event : events) committer.markProcessed(event);
                    committer.markBatchFinished();
                }
            } catch (IOException e) {
                failure.compareAndSet(null, e);
                throw new InterruptedException("Capture peer disconnected or rejected batch " + id);
            }
        };
        var metricsPoller = Executors.newSingleThreadScheduledExecutor(runnable -> {
            var thread = new Thread(runnable, "debezium-capture-phase");
            thread.setDaemon(true);
            return thread;
        });
        var lastPhase = new AtomicReference<>("CONNECTING");
        try (lob;
                connectorLoader;
                var engine = DebeziumEngine.create(ChangeEventFormat.of(Connect.class))
                        .using(properties)
                        .using(connectorLoader)
                        .notifying(capture)
                        .using((success, message, error) -> {
                            if (!success)
                                failure.compareAndSet(null, error == null ? new IllegalStateException(message) : error);
                        })
                        .build()) {
            metricsPoller.scheduleWithFixedDelay(
                    () -> publishPhase(protocol, lastPhase), 0, 500, TimeUnit.MILLISECONDS);
            engine.run();
        } finally {
            metricsPoller.shutdownNow();
        }
        if (failure.get() != null) throw new IOException(connector + " Debezium capture failed", failure.get());
    }

    static boolean isHeartbeat(SourceRecord record) {
        return record.valueSchema() != null
                && "io.debezium.connector.common.Heartbeat"
                        .equals(record.valueSchema().name());
    }

    static List<RecordChangeEvent<SourceRecord>> kingbaseDataEvents(List<RecordChangeEvent<SourceRecord>> events) {
        if (events.stream().noneMatch(event -> isHeartbeat(event.record()))) return events;
        return events.stream().filter(event -> !isHeartbeat(event.record())).toList();
    }

    /**
     * Conservative estimate for retained event payloads without serializing twice. Include value and key
     * text, bytes, nested Struct fields and maps; schemas are shared. Limit by count as well as bytes.
     */
    private static long estimateBatchBytes(List<RecordChangeEvent<SourceRecord>> events) {
        long total = 0;
        for (var event : events) {
            var record = event.record();
            total += 1024 + estimateValue(record.key(), 0) + estimateValue(record.value(), 0);
        }
        return total;
    }

    private static long estimateValue(Object value, int depth) {
        if (value == null) return 16;
        if (depth > 32) return 128L * 1024 * 1024;
        if (value instanceof CharSequence chars) return 64L + 3L * chars.length();
        if (value instanceof byte[] bytes) return 64L + bytes.length;
        if (value instanceof ByteBuffer bytes) return 64L + bytes.remaining();
        long total = 64;
        if (value instanceof org.apache.kafka.connect.data.Struct struct) {
            for (var field : struct.schema().fields()) total += estimateValue(struct.get(field), depth + 1);
        } else if (value instanceof Map<?, ?> map) {
            for (var entry : map.entrySet())
                total += estimateValue(entry.getKey(), depth + 1) + estimateValue(entry.getValue(), depth + 1);
        } else if (value instanceof Iterable<?> values) {
            for (var item : values) total += estimateValue(item, depth + 1);
        }
        return total;
    }

    /** Engine-thread-only window counters. Never expose row values or credentials. */
    private static final class WindowStats {
        long waits, waitNanos, peakRecords, peakBytes, peakBatches, lastLog;

        void observe(CheckpointWindow<?> window) {
            peakRecords = Math.max(peakRecords, window.records());
            peakBytes = Math.max(peakBytes, window.bytes());
            peakBatches = Math.max(peakBatches, window.batches());
        }

        void report() {
            long now = System.nanoTime();
            if (lastLog != 0 && now - lastLog < TimeUnit.SECONDS.toNanos(5)) return;
            lastLog = now;
            System.err.println("KINGBASE_WINDOW waits=" + waits + " waitMs=" + TimeUnit.NANOSECONDS.toMillis(waitNanos)
                    + " peakBatches=" + peakBatches + " peakRecords=" + peakRecords + " peakEstimatedBytes="
                    + peakBytes);
        }
    }

    private static void awaitWindowAck(
            BlockingQueue<String> replies,
            CheckpointWindow<RecordChangeEvent<SourceRecord>> window,
            DebeziumEngine.RecordCommitter<RecordChangeEvent<SourceRecord>> committer,
            WindowStats stats)
            throws IOException, InterruptedException {
        long start = System.nanoTime();
        String reply = replies.take();
        stats.waits++;
        stats.waitNanos += System.nanoTime() - start;
        commitAcknowledgement(reply, window, committer);
        stats.report();
    }

    private static void drainAcknowledgements(
            BlockingQueue<String> replies,
            CheckpointWindow<RecordChangeEvent<SourceRecord>> window,
            DebeziumEngine.RecordCommitter<RecordChangeEvent<SourceRecord>> committer)
            throws IOException, InterruptedException {
        String reply;
        while ((reply = replies.poll()) != null) commitAcknowledgement(reply, window, committer);
    }

    private static void commitAcknowledgement(
            String reply,
            CheckpointWindow<RecordChangeEvent<SourceRecord>> window,
            DebeziumEngine.RecordCommitter<RecordChangeEvent<SourceRecord>> committer)
            throws IOException, InterruptedException {
        var batches = window.acknowledge(reply);
        long records = 0;
        for (var batch : batches) {
            for (var event : batch.records()) committer.markProcessed(event);
            records += batch.records().size();
        }
        // Upstream 1.9.7 calls SourceTask.commit only after offset flush. No unacknowledged
        // record is marked processed, including on the engine's final flush during shutdown.
        committer.markBatchFinished();
        System.err.println("Kingbase checkpoint ACK batch="
                + batches.get(batches.size() - 1).id() + " batches=" + batches.size() + " records=" + records);
    }

    /**
     * Reads the control pipe until the peer is gone and returns why. Replies are queued for the blocked
     * Kingbase consumer; DM receives none, so any input there is a protocol violation.
     */
    static String drainControl(BufferedReader input, BlockingQueue<String> replies) {
        try {
            String line;
            while ((line = input.readLine()) != null) {
                if (replies == null) return "unexpected input on the control pipe";
                if (!replies.offer(line)) return "too many unconsumed checkpoint replies";
            }
            return "the capture peer closed the control pipe";
        } catch (IOException e) {
            return "the control pipe failed";
        }
    }

    /** System.exit can block on vendor shutdown hooks; the watchdog guarantees the process ends. */
    private static void exit(int status) {
        var watchdog = new Thread(
                () -> {
                    try {
                        Thread.sleep(10_000);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                    Runtime.getRuntime().halt(status);
                },
                "capture-exit-watchdog");
        watchdog.setDaemon(true);
        watchdog.start();
        System.exit(status);
    }

    private static void publishPhase(PrintStream protocol, AtomicReference<String> lastPhase) {
        var server = ManagementFactory.getPlatformMBeanServer();
        try {
            String phase = null;
            for (var name : server.queryNames(new ObjectName("*:type=connector-metrics,*"), null)) {
                String context = name.getKeyProperty("context");
                if ("streaming".equals(context) && Boolean.TRUE.equals(server.getAttribute(name, "Connected"))) {
                    phase = "STREAMING";
                    break;
                }
                if ("snapshot".equals(context)) {
                    if (Boolean.TRUE.equals(server.getAttribute(name, "SnapshotRunning"))) {
                        phase = "SNAPSHOTTING";
                    } else if (Boolean.TRUE.equals(server.getAttribute(name, "SnapshotCompleted"))) {
                        phase = "SNAPSHOT_COMPLETE";
                    }
                }
            }
            // Lifecycle frames are informational and never participate in offset acknowledgement.
            if (phase != null && !phase.equals(lastPhase.getAndSet(phase))) {
                protocol.println("{\"type\":\"phase\",\"phase\":\"" + phase + "\"}");
                protocol.flush();
            }
        } catch (JMException e) {
            // An MBean may disappear between the query and attribute read during shutdown.
        }
    }

    /**
     * Writes the batch's events and its BatchEnd. Events dropped by the LOB lookup are omitted, so a batch
     * may end without events; its BatchEnd still advances the position. The schema history is included only
     * when it differs from the one last sent, and the consumer reuses the previous copy otherwise.
     */
    private static void writeBatch(
            PrintStream stream,
            ObjectMapper json,
            JsonConverter converter,
            DamengLobLookup lob,
            long id,
            List<RecordChangeEvent<SourceRecord>> events,
            AtomicReference<String> sentHistory,
            boolean requiresAck,
            boolean rawJson)
            throws IOException {
        SourceRecord last = events.get(events.size() - 1).record();
        if (last.sourcePartition() == null
                || last.sourcePartition().isEmpty()
                || last.sourceOffset() == null
                || last.sourceOffset().isEmpty()) {
            throw new IOException("DM8 capture batch has no recoverable offset");
        }
        for (var event : events) {
            SourceRecord record = event.record();
            if (!last.sourcePartition().equals(record.sourcePartition())) {
                throw new IOException("DM8 capture batch contains multiple source partitions");
            }
            if (lob == null && isHeartbeat(record))
                throw new IOException("Kingbase heartbeat escaped the wakeup-only filter");
            String value = asJson(converter, record.topic(), record.valueSchema(), record.value());
            if (value != null && lob != null) {
                value = lob.resolve(record, value);
                if (value == null) continue;
            }
            var row = new LinkedHashMap<String, Object>();
            row.put("type", rawJson ? "event-json" : "event");
            row.put("batch", id);
            row.put("destination", record.topic());
            String key = asJson(converter, record.topic(), record.keySchema(), record.key());
            // JsonConverter generates compact, valid JSON. RawValue embeds it without an extra
            // escaping pass; user strings remain escaped by JsonConverter.
            row.put("key", rawJson && key != null ? new com.fasterxml.jackson.databind.util.RawValue(key) : key);
            row.put(
                    "value",
                    rawJson && value != null ? new com.fasterxml.jackson.databind.util.RawValue(value) : value);
            stream.println(json.writeValueAsString(row));
        }
        String history = lob == null ? "no-schema-history" : CheckpointHistory.snapshot(last);
        var end = new LinkedHashMap<String, Object>();
        end.put("type", "batch-end");
        end.put("batch", id);
        end.put("sourcePartition", last.sourcePartition());
        end.put("sourceOffset", last.sourceOffset());
        end.put("requiresCheckpointAck", requiresAck);
        if (!history.equals(sentHistory.get())) end.put("schemaHistory", history);
        stream.println(json.writeValueAsString(end));
        if (stream.checkError()) throw new IOException("DM8 capture output is unavailable");
        sentHistory.set(history);
    }

    private static String asJson(
            JsonConverter converter, String topic, org.apache.kafka.connect.data.Schema schema, Object value) {
        if (value == null) return null;
        return new String(converter.fromConnectData(topic, schema, value), StandardCharsets.UTF_8);
    }

    /**
     * Uses the same ordering comparator supplied by the DM connector at recovery. Records superseded by a
     * later structure record of the same table are pruned, and the checkpoint copy is bounded in bytes.
     */
    public static final class CheckpointHistory extends AbstractDatabaseHistory {
        private static final ObjectMapper JSON = new ObjectMapper();
        private static volatile CheckpointHistory active;
        private final java.util.ArrayList<Stored> records = new java.util.ArrayList<>();
        private HistoryRecordComparator ordering;
        private long limit;
        private List<SchemaHistoryState.Entry> lastKept = List.of();
        private String lastRendered;

        private record Stored(HistoryRecord record, SchemaHistoryState.Entry entry) {}

        @Override
        public void configure(
                Configuration configuration,
                HistoryRecordComparator comparator,
                DatabaseHistoryListener listener,
                boolean useCatalogBeforeSchema) {
            super.configure(configuration, comparator, listener, useCatalogBeforeSchema);
            ordering = comparator;
            limit = SchemaHistoryState.limit(System.getenv(SchemaHistoryState.LIMIT_ENV));
            var path = Path.of(configuration.getString("database.history.file.filename"));
            if (Files.isRegularFile(path)) {
                try (var input = Files.newBufferedReader(path)) {
                    String line;
                    while ((line = input.readLine()) != null) {
                        var record =
                                new HistoryRecord(DocumentReader.defaultReader().read(line));
                        if (!record.isValid()) throw new IOException("Invalid DM8 schema history entry");
                        records.add(new Stored(record, SchemaHistoryState.entry(JSON, line)));
                    }
                } catch (IOException e) {
                    throw new IllegalStateException("Cannot restore DM8 schema history", e);
                }
            }
            active = this;
        }

        @Override
        protected synchronized void storeRecord(HistoryRecord record) {
            try {
                String line = DocumentWriter.defaultWriter().write(record.document());
                records.add(new Stored(record, SchemaHistoryState.entry(JSON, line)));
            } catch (IOException e) {
                throw new DatabaseHistoryException("Cannot serialize DM8 schema history record", e);
            }
        }

        @Override
        protected synchronized void recoverRecords(java.util.function.Consumer<HistoryRecord> consumer) {
            records.forEach(stored -> consumer.accept(stored.record()));
        }

        @Override
        public synchronized boolean exists() {
            return !records.isEmpty();
        }

        @Override
        public boolean storageExists() {
            return true;
        }

        static String snapshot(SourceRecord offset) throws IOException {
            CheckpointHistory history = active;
            if (history == null) throw new IOException("DM8 schema history has not initialized");
            return history.snapshotAt(
                    new HistoryRecord(offset.sourcePartition(), offset.sourceOffset(), null, null, null, null));
        }

        synchronized String snapshotAt(HistoryRecord boundary) throws IOException {
            var included = new java.util.ArrayList<SchemaHistoryState.Entry>();
            for (var stored : records) {
                if (ordering.isAtOrBefore(stored.record(), boundary)) included.add(stored.entry());
            }
            if (included.isEmpty()) throw new IOException("No DM8 schema history at capture offset");
            var kept = SchemaHistoryState.compact(included);
            if (kept.size() != included.size()) {
                // Batch boundaries only move forward, so a superseded record is never needed again.
                var superseded = SchemaHistoryState.superseded(included, kept);
                records.removeIf(stored -> superseded.contains(stored.entry()));
            }
            if (!sameEntries(kept, lastKept)) {
                lastRendered = SchemaHistoryState.render(kept, limit);
                lastKept = kept;
            }
            return lastRendered;
        }

        private static boolean sameEntries(List<SchemaHistoryState.Entry> left, List<SchemaHistoryState.Entry> right) {
            if (left.size() != right.size()) return false;
            for (int i = 0; i < left.size(); i++) {
                if (left.get(i) != right.get(i)) return false;
            }
            return true;
        }
    }

    /** Per-process store. Only an explicit checkpoint bundle can seed a new worker. */
    public static final class SeededOffsetStore extends MemoryOffsetBackingStore {
        private static Map<ByteBuffer, ByteBuffer> bootstrap = Map.of();

        static void initialize(Properties properties) throws Exception {
            Path history = Path.of(properties.getProperty("database.history.file.filename"));
            String restore = properties.getProperty("dm8.restore.position.file", "");
            if (restore.isBlank()) {
                if (Files.exists(history) && Files.size(history) > 0) {
                    throw new IOException("Fresh DM8 capture requires a new schema history file");
                }
                bootstrap = Map.of();
                return;
            }
            var json = new ObjectMapper();
            Path restoreFile = Path.of(restore);
            var position = json.readTree(Files.readString(restoreFile));
            Files.delete(restoreFile);
            String name = properties.getProperty("name");
            if (position == null
                    || !name.equals(position.path("name").asText())
                    || !position.path("sourcePartition").isObject()
                    || position.path("sourcePartition").isEmpty()
                    || !position.path("sourceOffset").isObject()
                    || position.path("sourceOffset").isEmpty()
                    || !Files.isRegularFile(history)) {
                throw new IOException("Invalid DM8 checkpoint restore bundle");
            }
            var digest = MessageDigest.getInstance("SHA-256");
            try (var input = new java.security.DigestInputStream(Files.newInputStream(history), digest)) {
                input.transferTo(java.io.OutputStream.nullOutputStream());
            }
            if (!HexFormat.of()
                    .formatHex(digest.digest())
                    .equals(position.path("historySha256").asText())) {
                throw new IOException("DM8 checkpoint schema history digest mismatch");
            }
            var converter = new JsonConverter();
            converter.configure(Map.of("schemas.enable", false), false);
            byte[] key = converter.fromConnectData(
                    name, null, List.of(name, json.convertValue(position.get("sourcePartition"), Map.class)));
            byte[] value =
                    converter.fromConnectData(name, null, json.convertValue(position.get("sourceOffset"), Map.class));
            bootstrap = Map.of(ByteBuffer.wrap(key), ByteBuffer.wrap(value));
        }

        @Override
        public void start() {
            data.putAll(bootstrap);
            super.start();
        }
    }

    static void requireCheckpointReply(BlockingQueue<String> replies, long id)
            throws IOException, InterruptedException {
        String reply = replies.take();
        if (!("checkpoint " + id).equals(reply)) throw new IOException("Invalid checkpoint acknowledgement");
    }

    private static void require(Properties properties, String key) {
        if (properties.getProperty(key, "").isBlank()) throw new IllegalArgumentException("Missing " + key);
    }
}
