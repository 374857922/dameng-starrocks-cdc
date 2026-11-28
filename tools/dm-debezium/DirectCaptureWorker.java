import com.fasterxml.jackson.databind.ObjectMapper;
import io.debezium.engine.RecordChangeEvent;
import io.debezium.embedded.Connect;
import io.debezium.config.Configuration;
import io.debezium.document.DocumentReader;
import io.debezium.document.DocumentWriter;
import io.debezium.relational.history.AbstractDatabaseHistory;
import io.debezium.relational.history.DatabaseHistoryListener;
import io.debezium.relational.history.HistoryRecord;
import io.debezium.relational.history.HistoryRecordComparator;
import io.debezium.engine.format.ChangeEventFormat;
import org.apache.kafka.connect.json.JsonConverter;
import org.apache.kafka.connect.source.SourceRecord;
import io.debezium.engine.DebeziumEngine;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.lang.management.ManagementFactory;
import javax.management.JMException;
import javax.management.ObjectName;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.nio.ByteBuffer;
import java.security.MessageDigest;
import java.util.HexFormat;
import org.apache.kafka.connect.storage.MemoryOffsetBackingStore;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/** Brokerless Debezium worker. stdout is reserved for the batch protocol. */
public class DirectCaptureWorker {
    public static void main(String[] args) throws Exception {
        if (args.length != 1) throw new IllegalArgumentException("Usage: DirectCaptureWorker <connector.properties>");
        var properties = new Properties();
        try (var reader = Files.newBufferedReader(Path.of(args[0]))) {
            properties.load(reader);
        }
        require(properties, "name");
        require(properties, "database.history.file.filename");
        String connector = properties.getProperty("capture.connector", "dameng");
        boolean dameng = switch (connector) {
            case "dameng" -> true;
            case "kingbase" -> false;
            default -> throw new IllegalArgumentException("Unsupported direct Debezium connector");
        };
        properties.setProperty("connector.class", dameng
                ? "io.debezium.connector.dm.DMConnector" : "io.debezium.connector.kingbase.KBConnector");
        if (dameng) properties.setProperty("database.connection.adapter", "logminer");
        SeededOffsetStore.initialize(properties);
        properties.setProperty("offset.storage", SeededOffsetStore.class.getName());
        properties.setProperty("internal.key.converter", JsonConverter.class.getName());
        properties.setProperty("internal.key.converter.schemas.enable", "false");
        properties.setProperty("internal.value.converter", JsonConverter.class.getName());
        if (dameng) properties.setProperty("database.history", CheckpointHistory.class.getName());
        properties.setProperty("offset.flush.interval.ms", "0");
        properties.setProperty("tombstones.on.delete", "false");
        properties.setProperty("decimal.handling.mode", "string");
        if (dameng && "true".equalsIgnoreCase(System.getenv("CDC_DM_DEBEZIUM_ENABLE_LOB"))) {
            properties.setProperty("lob.enabled", "true");
        }
        properties.setProperty("include.schema.changes", Boolean.toString(dameng));

        PrintStream protocol = new PrintStream(new java.io.FileOutputStream(java.io.FileDescriptor.out), false, StandardCharsets.UTF_8);
        System.setOut(System.err);
        var replies = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
        var json = new ObjectMapper();
        var converter = new JsonConverter();
        converter.configure(Map.of("schemas.enable", true), false);
        var lob = new DamengLobLookup(properties, json);
        var nextBatch = new AtomicLong();
        var failure = new AtomicReference<Throwable>();
        DebeziumEngine.ChangeConsumer<RecordChangeEvent<SourceRecord>> capture = (events, committer) -> {
            if (events.isEmpty()) return;
            long id = nextBatch.incrementAndGet();
            try {
                writeBatch(protocol, json, converter, dameng ? lob : null, id, events);
                requireCheckpointReply(replies, id);
            } catch (IOException e) {
                failure.compareAndSet(null, e);
                throw new InterruptedException("Capture peer disconnected or rejected batch " + id);
            }
            for (var event : events) committer.markProcessed(event);
            committer.markBatchFinished();
        };
        var metricsPoller = Executors.newSingleThreadScheduledExecutor(runnable -> {
            var thread = new Thread(runnable, "debezium-capture-phase");
            thread.setDaemon(true);
            return thread;
        });
        var lastPhase = new AtomicReference<>("CONNECTING");
        try (lob; var engine = DebeziumEngine.create(ChangeEventFormat.of(Connect.class)).using(properties)
                .using(DirectCaptureWorker.class.getClassLoader())
                .notifying(capture)
                .using((success, message, error) -> {
                    if (!success) failure.compareAndSet(null,
                            error == null ? new IllegalStateException(message) : error);
                }).build()) {
            metricsPoller.scheduleWithFixedDelay(() -> publishPhase(protocol, lastPhase), 0, 500, TimeUnit.MILLISECONDS);
            engine.run();
        } finally {
            metricsPoller.shutdownNow();
        }
        if (failure.get() != null) throw new IOException(connector + " Debezium capture failed", failure.get());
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
            }
        } catch (JMException e) {
            // An MBean may disappear between the query and attribute read during shutdown.
        }
    }

    private static void writeBatch(PrintStream stream, ObjectMapper json, JsonConverter converter,
                                   DamengLobLookup lob, long id, List<RecordChangeEvent<SourceRecord>> events) throws IOException {
        SourceRecord last = events.get(events.size() - 1).record();
        if (last.sourcePartition() == null || last.sourcePartition().isEmpty()
                || last.sourceOffset() == null || last.sourceOffset().isEmpty()) {
            throw new IOException("DM8 capture batch has no recoverable offset");
        }
        for (var event : events) {
            SourceRecord record = event.record();
            if (!last.sourcePartition().equals(record.sourcePartition())) {
                throw new IOException("DM8 capture batch contains multiple source partitions");
            }
            var row = new java.util.LinkedHashMap<String, Object>();
            row.put("type", "event");
            row.put("batch", id);
            row.put("destination", record.topic());
            row.put("key", asJson(converter, record.topic(), record.keySchema(), record.key()));
            String value = asJson(converter, record.topic(), record.valueSchema(), record.value());
            row.put("value", lob == null ? value : lob.resolve(record, value));
            stream.println(json.writeValueAsString(row));
        }
        String history = lob == null ? "no-schema-history" : CheckpointHistory.snapshot(last);
        stream.println(json.writeValueAsString(Map.of("type", "batch-end", "batch", id,
                "sourcePartition", last.sourcePartition(), "sourceOffset", last.sourceOffset(),
                "schemaHistory", history)));
        if (stream.checkError()) throw new IOException("DM8 capture output is unavailable");
    }

    private static String asJson(JsonConverter converter, String topic,
                                 org.apache.kafka.connect.data.Schema schema, Object value) {
        if (value == null) return null;
        return new String(converter.fromConnectData(topic, schema, value), StandardCharsets.UTF_8);
    }

    /** Uses the same ordering comparator supplied by the DM connector at recovery. */
    public static final class CheckpointHistory extends AbstractDatabaseHistory {
        private static volatile CheckpointHistory active;
        private final java.util.ArrayList<HistoryRecord> records = new java.util.ArrayList<>();
        private HistoryRecordComparator ordering;

        @Override
        public void configure(Configuration configuration, HistoryRecordComparator comparator,
                              DatabaseHistoryListener listener, boolean useCatalogBeforeSchema) {
            super.configure(configuration, comparator, listener, useCatalogBeforeSchema);
            ordering = comparator;
            var path = Path.of(configuration.getString("database.history.file.filename"));
            if (Files.isRegularFile(path)) {
                try (var input = Files.newBufferedReader(path)) {
                    String line;
                    while ((line = input.readLine()) != null) {
                        var record = new HistoryRecord(DocumentReader.defaultReader().read(line));
                        if (!record.isValid()) throw new IOException("Invalid DM8 schema history entry");
                        records.add(record);
                    }
                } catch (IOException e) {
                    throw new IllegalStateException("Cannot restore DM8 schema history", e);
                }
            }
            active = this;
        }

        @Override
        protected synchronized void storeRecord(HistoryRecord record) {
            records.add(record);
        }

        @Override
        protected synchronized void recoverRecords(java.util.function.Consumer<HistoryRecord> consumer) {
            records.forEach(consumer);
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
            return history.snapshotAt(new HistoryRecord(offset.sourcePartition(), offset.sourceOffset(),
                    null, null, null, null));
        }

        synchronized String snapshotAt(HistoryRecord boundary) throws IOException {
            var state = new StringBuilder();
            for (var record : records) {
                if (!ordering.isAtOrBefore(record, boundary)) continue;
                state.append(DocumentWriter.defaultWriter().write(record.document())).append('\n');
                if (state.length() > 4 * 1024 * 1024) throw new IOException("DM8 schema history exceeds checkpoint limit");
            }
            if (state.isEmpty()) throw new IOException("No DM8 schema history at capture offset");
            return state.toString();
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
            var position = json.readTree(Files.readString(Path.of(restore)));
            String name = properties.getProperty("name");
            if (position == null || !name.equals(position.path("name").asText())
                    || !position.path("sourcePartition").isObject() || position.path("sourcePartition").isEmpty()
                    || !position.path("sourceOffset").isObject() || position.path("sourceOffset").isEmpty()
                    || !Files.isRegularFile(history)) {
                throw new IOException("Invalid DM8 checkpoint restore bundle");
            }
            var digest = MessageDigest.getInstance("SHA-256");
            try (var input = new java.security.DigestInputStream(Files.newInputStream(history), digest)) {
                input.transferTo(java.io.OutputStream.nullOutputStream());
            }
            if (!HexFormat.of().formatHex(digest.digest()).equals(position.path("historySha256").asText())) {
                throw new IOException("DM8 checkpoint schema history digest mismatch");
            }
            var converter = new JsonConverter();
            converter.configure(Map.of("schemas.enable", false), false);
            byte[] key = converter.fromConnectData(name, null,
                    List.of(name, json.convertValue(position.get("sourcePartition"), Map.class)));
            byte[] value = converter.fromConnectData(name, null,
                    json.convertValue(position.get("sourceOffset"), Map.class));
            bootstrap = Map.of(ByteBuffer.wrap(key), ByteBuffer.wrap(value));
        }

        @Override
        public void start() {
            data.putAll(bootstrap);
            super.start();
        }
    }

    static void requireCheckpointReply(BufferedReader replies, long id) throws IOException {
        String reply = replies.readLine();
        if (!("checkpoint " + id).equals(reply)) throw new IOException("Invalid checkpoint acknowledgement");
    }

    private static void require(Properties properties, String key) {
        if (properties.getProperty(key, "").isBlank()) throw new IllegalArgumentException("Missing " + key);
    }
}
