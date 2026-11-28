package com.dm8.cdc.connector.debezium;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.connector.source.*;
import org.apache.flink.api.java.typeutils.ResultTypeQueryable;
import org.apache.flink.cdc.common.event.Event;
import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.common.schema.Schema;
import org.apache.flink.cdc.runtime.typeutils.EventTypeInfo;
import org.apache.flink.core.io.InputStatus;
import org.apache.flink.core.io.SimpleVersionedSerializer;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.MessageDigest;
import java.util.ArrayDeque;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CompletableFuture;

/** Local Flink source. The checkpoint owns the worker offset and schema history bytes. */
final class DirectDamengSource implements Source<Event, DirectDamengSource.Split, DirectDamengSource.Assignment>,
        ResultTypeQueryable<Event> {
    private static final long serialVersionUID = 1L;
    private static final ObjectMapper JSON = new ObjectMapper();
    private final Map<String, String> settings;
    private final Map<TableId, Schema> schemas;
    private final String launcher;
    private final String identity;

    DirectDamengSource(Map<String, String> settings, Map<TableId, Schema> schemas, String launcher) {
        this.settings = Map.copyOf(settings);
        this.schemas = Map.copyOf(schemas);
        this.launcher = launcher;
        var fingerprint = new java.util.TreeMap<>(settings);
        fingerprint.remove("database.password");
        for (var entry : schemas.entrySet()) {
            fingerprint.put("schema:" + entry.getKey().identifier(), entry.getValue().toString());
        }
        this.identity = sha256(fingerprint.toString().getBytes(StandardCharsets.UTF_8));
    }

    record Split(String splitId, DirectCaptureProtocol.Position position) implements SourceSplit {}
    record Assignment(Split pending) {}

    @Override public Boundedness getBoundedness() { return Boundedness.CONTINUOUS_UNBOUNDED; }
    @Override public TypeInformation<Event> getProducedType() { return new EventTypeInfo(); }

    @Override
    public SourceReader<Event, Split> createReader(SourceReaderContext context) {
        var reader = new Reader(context.metricGroup().getAllVariables().get("<job_id>"));
        context.metricGroup().gauge("dmDebeziumQueuedBytes", reader::queuedBytes);
        return reader;
    }

    @Override
    public SplitEnumerator<Split, Assignment> createEnumerator(SplitEnumeratorContext<Split> context) {
        return restoreEnumerator(context, new Assignment(new Split(identity, null)));
    }

    @Override
    public SplitEnumerator<Split, Assignment> restoreEnumerator(SplitEnumeratorContext<Split> context, Assignment state) {
        return new SplitEnumerator<>() {
            private Split pending = state.pending();
            @Override public void start() {
                if (context.currentParallelism() != 1) throw new IllegalStateException("DM8 Debezium requires parallelism 1");
            }
            @Override public void handleSplitRequest(int subtask, String host) { addReader(subtask); }
            @Override public void addReader(int subtask) {
                if (subtask == 0 && pending != null) {
                    context.assignSplit(pending, subtask);
                    pending = null;
                }
            }
            @Override public void addSplitsBack(List<Split> splits, int subtask) {
                if (splits.isEmpty()) return;
                if (pending != null || splits.size() != 1 || subtask != 0) {
                    throw new IllegalStateException("Unexpected DM8 Debezium split assignment");
                }
                pending = splits.get(0);
            }
            @Override public Assignment snapshotState(long id) { return new Assignment(pending); }
            @Override public void close() {}
        };
    }

    @Override public SimpleVersionedSerializer<Split> getSplitSerializer() {
        return new SimpleVersionedSerializer<>() {
            @Override public int getVersion() { return 1; }
            @Override public byte[] serialize(Split split) throws IOException { return JSON.writeValueAsBytes(split); }
            @Override public Split deserialize(int version, byte[] bytes) throws IOException {
                if (version != 1) throw new IOException("Unsupported DM8 Debezium split version");
                return JSON.readValue(bytes, Split.class);
            }
        };
    }

    @Override public SimpleVersionedSerializer<Assignment> getEnumeratorCheckpointSerializer() {
        var splits = getSplitSerializer();
        return new SimpleVersionedSerializer<>() {
            @Override public int getVersion() { return splits.getVersion(); }
            @Override public byte[] serialize(Assignment assignment) throws IOException {
                return assignment.pending() == null ? new byte[0] : splits.serialize(assignment.pending());
            }
            @Override public Assignment deserialize(int version, byte[] bytes) throws IOException {
                if (version != getVersion()) throw new IOException("Unsupported DM8 Debezium assignment version");
                return new Assignment(bytes.length == 0 ? null : splits.deserialize(version, bytes));
            }
        };
    }

    private final class Reader implements SourceReader<Event, Split> {
        private final CompletableFuture<Void> assigned = new CompletableFuture<>();
        private final DamengDebeziumProjection projection = new DamengDebeziumProjection(
                schemas, "kingbase".equals(settings.get("capture.connector")));
        private final ArrayDeque<Event> initialSchemas = new ArrayDeque<>(projection.schemas());
        private Split split;
        private volatile DirectCaptureSession session;
        private Path scratch;
        private final CaptureProgress progress;

        Reader(String jobId) {
            this.progress = new CaptureProgress(jobId);
        }

        @Override public void start() {
            progress.started();
        }

        @Override public void addSplits(List<Split> splits) {
            if (split != null || splits.size() != 1 || !identity.equals(splits.get(0).splitId())) {
                throw new IllegalStateException("DM8 Debezium checkpoint does not match source configuration");
            }
            split = splits.get(0);
            assigned.complete(null);
        }

        @Override public InputStatus pollNext(ReaderOutput<Event> output) throws IOException {
            if (split == null) return InputStatus.NOTHING_AVAILABLE;
            if (session == null) open();
            if (!initialSchemas.isEmpty()) {
                output.collect(initialSchemas.removeFirst());
                return InputStatus.MORE_AVAILABLE;
            }
            var frame = session.poll();
            if (frame == null) return InputStatus.NOTHING_AVAILABLE;
            if (frame instanceof DirectCaptureProtocol.Change change) {
                for (Event event : projection.convert(change)) output.collect(event);
            } else if (frame instanceof DirectCaptureProtocol.Phase phase) {
                progress.phase(phase.phase());
            }
            session.markDelivered(frame);
            return InputStatus.MORE_AVAILABLE;
        }

        private void open() throws IOException {
            scratch = Files.createTempDirectory("dm8-capture-", PosixFilePermissions.asFileAttribute(
                    PosixFilePermissions.fromString("rwx------")));
            Path history = scratch.resolve("schema-history.jsonl");
            var properties = new Properties();
            settings.forEach(properties::setProperty);
            properties.setProperty("database.history.file.filename", history.toString());
            if (split.position() != null) {
                var position = split.position();
                byte[] historyBytes = position.schemaHistory().getBytes(StandardCharsets.UTF_8);
                Files.write(history, historyBytes);
                Path seed = scratch.resolve("restore.json");
                JSON.writeValue(seed.toFile(), Map.of(
                        "name", settings.get("name"),
                        "sourcePartition", JSON.readTree(position.partitionJson()),
                        "sourceOffset", JSON.readTree(position.offsetJson()),
                        "historySha256", sha256(historyBytes)));
                properties.setProperty("dm8.restore.position.file", seed.toString());
            }
            Path config = scratch.resolve("connector.properties");
            try (var writer = Files.newBufferedWriter(config, StandardCharsets.UTF_8)) {
                properties.store(writer, null);
            }
            Process worker = new ProcessBuilder("bash", launcher, config.toString())
                    .redirectError(ProcessBuilder.Redirect.INHERIT).start();
            session = new DirectCaptureSession(worker, 512, 16 * 1024 * 1024);
        }

        @Override public List<Split> snapshotState(long id) {
            if (split == null) return List.of();
            var position = session == null ? null : session.snapshot(id);
            if (position != null) split = new Split(identity, position);
            return List.of(split);
        }

        @Override public void notifyCheckpointComplete(long id) throws IOException {
            if (session != null && session.notifyCompleted(id)) progress.checkpoint(id);
        }

        @Override public void notifyCheckpointAborted(long id) {
            if (session != null) session.notifyAborted(id);
        }

        @Override public CompletableFuture<Void> isAvailable() {
            return session == null ? assigned : session.isAvailable();
        }

        @Override public void notifyNoMoreSplits() {}

        int queuedBytes() {
            var current = session;
            return current == null ? 0 : current.queuedBytes();
        }

        @Override public void close() throws Exception {
            progress.closed();
            try {
                if (session != null) session.close();
            } finally {
                if (scratch != null) {
                    try (var files = Files.walk(scratch)) {
                        for (var file : files.sorted(Comparator.reverseOrder()).toList()) Files.deleteIfExists(file);
                    }
                }
            }
        }
    }

    private static String sha256(byte[] bytes) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
        } catch (java.security.NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}
