package com.dm8.cdc.connector.debezium;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CompletableFuture;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.connector.source.*;
import org.apache.flink.api.java.typeutils.ResultTypeQueryable;
import org.apache.flink.cdc.common.event.Event;
import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.common.schema.Schema;
import org.apache.flink.cdc.runtime.typeutils.EventTypeInfo;
import org.apache.flink.core.io.InputStatus;
import org.apache.flink.core.io.SimpleVersionedSerializer;

/** Local Flink source. The checkpoint owns the worker offset and schema history bytes. */
final class DirectDamengSource
        implements Source<Event, DirectDamengSource.Split, DirectDamengSource.Assignment>, ResultTypeQueryable<Event> {
    private static final long serialVersionUID = 1L;
    private static final org.slf4j.Logger LOG = org.slf4j.LoggerFactory.getLogger(DirectDamengSource.class);
    private static final ObjectMapper JSON = new ObjectMapper();
    private final Map<String, String> settings;
    private final Map<TableId, Schema> schemas;
    private final CaptureWorker worker;
    private final String identity;
    private final long stringMaxBytes;
    private final boolean truncateOversizedStrings;
    private final long snapshotBatchDelayMs;

    /** Settings that name the capture target; a checkpoint is valid only for the same values. */
    private static final List<String> TARGET_SETTINGS = List.of(
            "capture.connector",
            "name",
            "database.server.name",
            "database.hostname",
            "database.port",
            "database.dbname",
            "database.url",
            "slot.name",
            "plugin.name",
            "publication.name",
            "publication.autocreate.mode");

    DirectDamengSource(Map<String, String> settings, Map<TableId, Schema> schemas, CaptureWorker worker) {
        this(settings, schemas, worker, 0, false);
    }

    DirectDamengSource(
            Map<String, String> settings,
            Map<TableId, Schema> schemas,
            CaptureWorker worker,
            long stringMaxBytes,
            boolean truncateOversizedStrings) {
        this(settings, schemas, worker, stringMaxBytes, truncateOversizedStrings, 0);
    }

    DirectDamengSource(
            Map<String, String> settings,
            Map<TableId, Schema> schemas,
            CaptureWorker worker,
            long stringMaxBytes,
            boolean truncateOversizedStrings,
            long snapshotBatchDelayMs) {
        if (snapshotBatchDelayMs < 0 || snapshotBatchDelayMs > 5000)
            throw new IllegalArgumentException("快照批次间隔须为 0–5000 毫秒");
        this.snapshotBatchDelayMs = snapshotBatchDelayMs;
        if (stringMaxBytes < 0) throw new IllegalArgumentException("debezium.string-max-bytes must not be negative");
        this.settings = Map.copyOf(settings);
        this.schemas = Map.copyOf(schemas);
        this.worker = worker;
        this.stringMaxBytes = stringMaxBytes;
        this.truncateOversizedStrings = truncateOversizedStrings;
        // Identity = connector + connection target + captured tables. Column structure is not part of
        // it: the checkpointed projection state and Debezium history carry it, so comments or DDL do
        // not invalidate a restored checkpoint.
        var fingerprint = new java.util.TreeMap<String, String>();
        for (String key : TARGET_SETTINGS) {
            if (settings.containsKey(key)) fingerprint.put(key, settings.get(key));
        }
        fingerprint.put(
                "tables",
                schemas.keySet().stream()
                        .map(TableId::identifier)
                        .sorted()
                        .toList()
                        .toString());
        this.identity = sha256(fingerprint.toString().getBytes(StandardCharsets.UTF_8));
    }

    String identity() {
        return identity;
    }

    /** A fresh projection from the catalog schemas, or the one checkpointed with the position. */
    DamengDebeziumProjection newProjection(String state) {
        boolean kingbase = "kingbase".equals(settings.get("capture.connector"));
        if (state == null)
            return new DamengDebeziumProjection(schemas, kingbase, stringMaxBytes, truncateOversizedStrings);
        DamengDebeziumProjection projection;
        try {
            projection = DamengDebeziumProjection.restore(state, kingbase, stringMaxBytes, truncateOversizedStrings);
        } catch (IOException e) {
            throw new IllegalStateException("Cannot restore DM8 Debezium projection state from checkpoint", e);
        }
        if (!projection.tableIds().equals(schemas.keySet())) {
            throw new IllegalStateException("DM8 Debezium checkpoint tables do not match source configuration");
        }
        return projection;
    }

    /** {@code projection} is the projection state captured at the same BatchEnd as {@code position}. */
    record Split(String splitId, DirectCaptureProtocol.Position position, String projection, boolean unpositioned)
            implements SourceSplit {
        Split(String splitId, DirectCaptureProtocol.Position position, String projection) {
            this(splitId, position, projection, false);
        }
    }

    record Assignment(Split pending) {}

    private static final String MISSING_POSITION = "DM8 latest-offset checkpoint has no source position; "
            + "restore a checkpoint with a source position or explicitly reset the sync position before restarting";

    private Split checkpointSplit(Split split) {
        // The only authoritative position is a connector batch offset, not schema history or phase metrics.
        if (split != null && split.position() == null && !split.unpositioned() && latestOffset()) {
            return new Split(split.splitId(), null, null, true);
        }
        return split;
    }

    private boolean latestOffset() {
        return "schema_only".equals(settings.get("snapshot.mode"));
    }

    @Override
    public Boundedness getBoundedness() {
        return Boundedness.CONTINUOUS_UNBOUNDED;
    }

    @Override
    public TypeInformation<Event> getProducedType() {
        return new EventTypeInfo();
    }

    @Override
    public SourceReader<Event, Split> createReader(SourceReaderContext context) {
        var reader = new Reader(context.metricGroup().getAllVariables().get("<job_id>"));
        context.metricGroup().gauge("dmDebeziumQueuedBytes", reader::queuedBytes);
        return reader;
    }

    @Override
    public SplitEnumerator<Split, Assignment> createEnumerator(SplitEnumeratorContext<Split> context) {
        return restoreEnumerator(context, new Assignment(new Split(identity, null, null)));
    }

    @Override
    public SplitEnumerator<Split, Assignment> restoreEnumerator(
            SplitEnumeratorContext<Split> context, Assignment state) {
        return new SplitEnumerator<>() {
            private Split pending = state.pending();

            @Override
            public void start() {
                if (context.currentParallelism() != 1)
                    throw new IllegalStateException("DM8 Debezium requires parallelism 1");
            }

            @Override
            public void handleSplitRequest(int subtask, String host) {
                addReader(subtask);
            }

            @Override
            public void addReader(int subtask) {
                if (subtask == 0 && pending != null) {
                    context.assignSplit(pending, subtask);
                    pending = null;
                }
            }

            @Override
            public void addSplitsBack(List<Split> splits, int subtask) {
                if (splits.isEmpty()) return;
                if (pending != null || splits.size() != 1 || subtask != 0) {
                    throw new IllegalStateException("Unexpected DM8 Debezium split assignment");
                }
                pending = splits.get(0);
            }

            @Override
            public Assignment snapshotState(long id) {
                return new Assignment(checkpointSplit(pending));
            }

            @Override
            public void close() {}
        };
    }

    @Override
    public SimpleVersionedSerializer<Split> getSplitSerializer() {
        return new SimpleVersionedSerializer<>() {
            // Version 3 records whether a latest-offset checkpoint completed without any source position.
            // Version 2 added projection state; version 1 splits predate the current identity.
            @Override
            public int getVersion() {
                return 3;
            }

            @Override
            public byte[] serialize(Split split) throws IOException {
                return JSON.writeValueAsBytes(split);
            }

            @Override
            public Split deserialize(int version, byte[] bytes) throws IOException {
                if (version != 2 && version != 3)
                    throw new IOException("Unsupported DM8 Debezium split version " + version
                            + "; restart the task without its old checkpoint");
                Split split = JSON.readValue(bytes, Split.class);
                if (split.position() == null && (split.unpositioned() || version == 2 && latestOffset())) {
                    throw new IOException(MISSING_POSITION);
                }
                return split;
            }
        };
    }

    @Override
    public SimpleVersionedSerializer<Assignment> getEnumeratorCheckpointSerializer() {
        var splits = getSplitSerializer();
        return new SimpleVersionedSerializer<>() {
            @Override
            public int getVersion() {
                return splits.getVersion();
            }

            @Override
            public byte[] serialize(Assignment assignment) throws IOException {
                return assignment.pending() == null ? new byte[0] : splits.serialize(assignment.pending());
            }

            @Override
            public Assignment deserialize(int version, byte[] bytes) throws IOException {
                if (version != 2 && version != getVersion())
                    throw new IOException("Unsupported DM8 Debezium assignment version");
                return new Assignment(bytes.length == 0 ? null : splits.deserialize(version, bytes));
            }
        };
    }

    private final class Reader implements SourceReader<Event, Split> {
        private final CompletableFuture<Void> assigned = new CompletableFuture<>();
        private CompletableFuture<Void> snapshotPause = CompletableFuture.completedFuture(null);
        private final boolean kingbase = "kingbase".equals(settings.get("capture.connector"));
        private DamengDebeziumProjection projection;
        private final ArrayDeque<Event> initialSchemas = new ArrayDeque<>();
        /** Projection state at the last delivered BatchEnd, checkpointed with that BatchEnd's position. */
        private String projectionAtBatchEnd;

        private Split split;
        private volatile DirectCaptureSession session;
        private Path scratch;
        private final CaptureProgress progress;

        Reader(String jobId) {
            this.progress = new CaptureProgress(jobId);
        }

        @Override
        public void start() {
            progress.started();
        }

        @Override
        public void addSplits(List<Split> splits) {
            if (split != null
                    || splits.size() != 1
                    || !identity.equals(splits.get(0).splitId())) {
                throw new IllegalStateException("DM8 Debezium checkpoint does not match source configuration");
            }
            Split assignedSplit = splits.get(0);
            if (assignedSplit.position() == null && assignedSplit.unpositioned()) {
                throw new IllegalStateException(MISSING_POSITION);
            }
            split = assignedSplit;
            projection = newProjection(split.projection());
            initialSchemas.addAll(projection.schemas());
            assigned.complete(null);
        }

        @Override
        public InputStatus pollNext(ReaderOutput<Event> output) throws IOException {
            if (split == null || !snapshotPause.isDone()) return InputStatus.NOTHING_AVAILABLE;
            if (session == null) open();
            if (!initialSchemas.isEmpty()) {
                output.collect(initialSchemas.removeFirst());
                return InputStatus.MORE_AVAILABLE;
            }
            var frame = session.poll();
            if (frame == null) return InputStatus.NOTHING_AVAILABLE;
            if (frame instanceof DirectCaptureProtocol.Change change) {
                for (Event event : projection.convert(change)) {
                    output.collect(event);
                    if (event instanceof org.apache.flink.cdc.common.event.DataChangeEvent data) {
                        progress.record(data.tableId().identifier());
                    }
                }
            } else if (frame instanceof DirectCaptureProtocol.Phase phase) {
                progress.phase(phase.phase());
            }
            session.markDelivered(frame);
            if (frame instanceof DirectCaptureProtocol.BatchEnd end) {
                projectionAtBatchEnd = projection.snapshotState();
                if (end.snapshot() && snapshotBatchDelayMs > 0) {
                    snapshotPause = CompletableFuture.runAsync(
                            () -> {},
                            CompletableFuture.delayedExecutor(
                                    snapshotBatchDelayMs, java.util.concurrent.TimeUnit.MILLISECONDS));
                    return InputStatus.NOTHING_AVAILABLE;
                }
            }
            return InputStatus.MORE_AVAILABLE;
        }

        private void open() throws IOException {
            Path root = Path.of(System.getProperty("java.io.tmpdir"));
            removeStaleScratch(root);
            // The scratch directory holds connector.properties with the database password until the worker
            // has loaded it and deleted it. POSIX file systems get an owner-only mode; on Windows the per-user
            // %TEMP% ACL already restricts it. The name carries this JVM's pid for stale-directory cleanup.
            String prefix = SCRATCH_PREFIX + ProcessHandle.current().pid() + "-";
            scratch = FileSystems.getDefault().supportedFileAttributeViews().contains("posix")
                    ? Files.createTempDirectory(
                            root,
                            prefix,
                            PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rwx------")))
                    : Files.createTempDirectory(root, prefix);
            Path history = scratch.resolve("schema-history.jsonl");
            var properties = new Properties();
            settings.forEach(properties::setProperty);
            properties.setProperty("database.history.file.filename", history.toString());
            properties.setProperty("capture.connector.jar", worker.connectorJar());
            var position = split.position();
            if (position != null) {
                byte[] historyBytes = position.schemaHistory().getBytes(StandardCharsets.UTF_8);
                Files.write(history, historyBytes);
                Path seed = scratch.resolve("restore.json");
                JSON.writeValue(
                        seed.toFile(),
                        Map.of(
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
            var builder = new ProcessBuilder(worker.command(config)).redirectError(ProcessBuilder.Redirect.INHERIT);
            // Bootstrap and platform encryption secrets are not needed by this child process.
            builder.environment().remove("CDC_ADMIN_INITIAL_PASSWORD");
            builder.environment().remove("CDC_MASTER_KEY");
            Process process = builder.start();
            session = new DirectCaptureSession(process, kingbase, 512, 16 * 1024 * 1024);
        }

        @Override
        public List<Split> snapshotState(long id) {
            if (split == null) return List.of();
            var position = session == null ? null : session.snapshot(id);
            if (position != null) split = new Split(identity, position, projectionAtBatchEnd);
            return List.of(checkpointSplit(split));
        }

        @Override
        public void notifyCheckpointComplete(long id) throws IOException {
            progress.completed(id);
            if (session != null && session.notifyCompleted(id)) progress.checkpoint(id);
        }

        @Override
        public void notifyCheckpointAborted(long id) {
            progress.aborted(id);
            if (session != null) session.notifyAborted(id);
        }

        @Override
        public CompletableFuture<Void> isAvailable() {
            return session == null ? assigned : snapshotPause.thenCompose(ignored -> session.isAvailable());
        }

        @Override
        public void notifyNoMoreSplits() {}

        int queuedBytes() {
            var current = session;
            return current == null ? 0 : current.queuedBytes();
        }

        @Override
        public void close() throws Exception {
            progress.closed();
            try {
                if (session != null) session.close();
            } finally {
                if (scratch != null) deleteTree(scratch);
            }
        }
    }

    static final String SCRATCH_PREFIX = "dm8-capture-";
    static final Duration STALE_SCRATCH_AGE = Duration.ofHours(1);

    /**
     * Removes scratch directories left by a killed JVM. A directory is stale when it is older than
     * {@link #STALE_SCRATCH_AGE} and its owning JVM (pid in the name) is gone or unknown (older layout).
     */
    static void removeStaleScratch(Path root) throws IOException {
        if (!Files.isDirectory(root)) return;
        var cutoff = java.time.Instant.now().minus(STALE_SCRATCH_AGE);
        try (var entries = Files.newDirectoryStream(root, SCRATCH_PREFIX + "*")) {
            for (Path entry : entries) {
                if (!Files.isDirectory(entry, java.nio.file.LinkOption.NOFOLLOW_LINKS)) continue;
                if (!Files.getLastModifiedTime(entry).toInstant().isBefore(cutoff)) continue;
                if (ownerAlive(entry.getFileName().toString())) continue;
                try {
                    deleteTree(entry);
                } catch (IOException e) {
                    // Another process may still hold a file open; the next reader start retries.
                    LOG.warn("Cannot remove stale DM8 capture scratch directory {}", entry, e);
                }
            }
        }
    }

    private static boolean ownerAlive(String name) {
        String rest = name.substring(SCRATCH_PREFIX.length());
        int dash = rest.indexOf('-');
        if (dash <= 0) return false;
        try {
            long pid = Long.parseLong(rest.substring(0, dash));
            return ProcessHandle.of(pid).map(ProcessHandle::isAlive).orElse(false);
        } catch (NumberFormatException e) {
            return false;
        }
    }

    private static void deleteTree(Path directory) throws IOException {
        if (!Files.exists(directory, java.nio.file.LinkOption.NOFOLLOW_LINKS)) return;
        try (var files = Files.walk(directory)) {
            for (var file : files.sorted(Comparator.reverseOrder()).toList()) Files.deleteIfExists(file);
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
