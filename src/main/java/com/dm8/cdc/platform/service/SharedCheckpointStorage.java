package com.dm8.cdc.platform.service;

import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.StandardCopyOption;
import java.util.*;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.ExternalizedCheckpointRetention;
import org.apache.flink.configuration.StateRecoveryOptions;
import org.apache.flink.core.fs.FileSystem;
import org.apache.flink.core.fs.Path;
import org.apache.flink.core.plugin.PluginUtils;

/** Optional shared checkpoint store. No fallback, no recursive deletion, no cross-node ownership transfer. */
final class SharedCheckpointStorage {
    static final String ROOT_MARKER = ".datasyncpilot-store-id";
    static final String BINDING = "shared-position.binding";
    static final String FINGERPRINT = "position.fingerprint";
    private static final String TRANSFER_FLOOR = "transfer-floor.json";

    public record TransferProof(
            String storage,
            String fingerprint,
            String directory,
            long completedAt,
            long checkpointId,
            String metadataSha256) {}

    private static final com.fasterxml.jackson.databind.ObjectMapper JSON =
            new com.fasterxml.jackson.databind.ObjectMapper();
    private final Path root;
    private final String storeId;
    private final Configuration fsOptions;

    record Checkpoint(long id, String directory, long completedAt) {}

    private static final int MAX_DIRECTORIES = 10000;

    static SharedCheckpointStorage fromEnvironment() {
        String uri = System.getenv("CDC_SHARED_CHECKPOINT_URI");
        if (uri == null || uri.isBlank()) return null;
        String id = System.getenv("CDC_SHARED_CHECKPOINT_ID");
        Configuration cfg = new Configuration();
        String properties = System.getenv("CDC_CHECKPOINT_FS_PROPERTIES");
        if (properties != null && !properties.isBlank()) {
            try {
                var path = java.nio.file.Path.of(properties);
                if (Files.size(path) > 65536) throw new IOException("Checkpoint filesystem options too large");
                var p = new Properties();
                try (var in = Files.newInputStream(path)) {
                    p.load(in);
                }
                for (String k : p.stringPropertyNames()) {
                    // Avoid arbitrary Flink options or credentials persisted in a job configuration.
                    if (!Set.of(
                                    "s3.endpoint",
                                    "s3.path.style.access",
                                    "s3.connection.ssl.enabled",
                                    "s3.region",
                                    "fs.hdfs.hadoopconf")
                            .contains(k))
                        throw new IllegalArgumentException("Unsupported checkpoint filesystem option: " + k);
                    cfg.setString(k, p.getProperty(k));
                }
            } catch (IOException e) {
                throw new IllegalStateException("Cannot load checkpoint filesystem options", e);
            }
        }
        FileSystem.initialize(cfg, PluginUtils.createPluginManagerFromRootFolder(cfg));
        return new SharedCheckpointStorage(uri, id, cfg);
    }

    SharedCheckpointStorage(String uri, String id, Configuration options) {
        URI u = URI.create(uri);
        if (!Set.of("file", "hdfs", "s3", "s3a", "s3p").contains(u.getScheme())
                || u.getUserInfo() != null
                || u.getQuery() != null
                || u.getFragment() != null
                || u.getPath() == null
                || !u.getPath().startsWith("/")
                || u.getPath().equals("/")
                || !u.normalize().equals(u)
                || (!"file".equals(u.getScheme())
                        && (u.getAuthority() == null || u.getAuthority().isBlank()))
                || ("file".equals(u.getScheme()) && u.getAuthority() != null))
            throw new IllegalArgumentException(
                    "Shared checkpoint URI must identify a dedicated absolute file/hdfs/s3 prefix");
        if (id == null || !id.matches("[A-Za-z0-9_-]{16,128}"))
            throw new IllegalArgumentException("Set a unique CDC_SHARED_CHECKPOINT_ID");
        root = new Path(uri.endsWith("/") ? uri.substring(0, uri.length() - 1) : uri);
        storeId = id;
        fsOptions = new Configuration(options);
    }

    private FileSystem verified() throws IOException {
        FileSystem fs = root.getFileSystem();
        if (!storeId.equals(readSmall(fs, new Path(root, ROOT_MARKER))))
            throw new IOException("Shared checkpoint store identity missing or mismatched; no local fallback");
        return fs;
    }

    private static String readSmall(FileSystem fs, Path p) throws IOException {
        try (var in = fs.open(p)) {
            byte[] bytes = in.readNBytes(4097);
            if (bytes.length > 4096) throw new IOException("Invalid checkpoint marker");
            return new String(bytes, StandardCharsets.UTF_8).trim();
        }
    }

    private static void writeNew(FileSystem fs, Path p, String value) throws IOException {
        try (var out = fs.create(p, FileSystem.WriteMode.NO_OVERWRITE)) {
            out.write(value.getBytes(StandardCharsets.UTF_8));
        }
    }

    private String binding() {
        return storeId + "\n" + root.toString();
    }

    String identity() {
        try {
            return HexFormat.of()
                    .formatHex(java.security.MessageDigest.getInstance("SHA-256")
                            .digest(binding().getBytes(StandardCharsets.UTF_8)));
        } catch (java.security.NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    private Path taskPath(String taskId) {
        if (taskId == null || !taskId.matches("[A-Za-z0-9_-][A-Za-z0-9._-]{0,127}"))
            throw new IllegalArgumentException("Invalid task ID");
        return new Path(new Path(root, storeId), taskId);
    }

    private void verifyBinding(java.nio.file.Path local) throws IOException {
        var p = local.resolve(BINDING);
        if (Files.exists(p) && !binding().equals(Files.readString(p, StandardCharsets.UTF_8)))
            throw new IOException("Shared checkpoint backend changed; restore original configuration");
    }

    static void requireLocal(java.nio.file.Path local) throws IOException {
        if (Files.exists(local.resolve(BINDING)))
            throw new IOException("Task is bound to shared storage; configure original shared backend");
    }

    private void persistBinding(java.nio.file.Path local) throws IOException {
        Files.createDirectories(local);
        var p = local.resolve(BINDING);
        if (Files.exists(p)) {
            verifyBinding(local);
            return;
        }
        var tmp = Files.createTempFile(local, "binding-", ".tmp");
        try {
            Files.writeString(tmp, binding(), StandardCharsets.UTF_8);
            try (var ch = java.nio.channels.FileChannel.open(tmp, java.nio.file.StandardOpenOption.WRITE)) {
                ch.force(true);
            }
            Files.move(tmp, p, StandardCopyOption.ATOMIC_MOVE);
        } finally {
            Files.deleteIfExists(tmp);
        }
    }

    TransferProof exportTransfer(String taskId, java.nio.file.Path local, String fingerprint) throws IOException {
        var cp = inspect(taskId, local, fingerprint).orElseThrow(() -> new IOException("No shared checkpoint binding"));
        return proof(verified(), cp, fingerprint);
    }

    private TransferProof proof(FileSystem fs, Checkpoint cp, String fingerprint) throws IOException {
        try (var in = fs.open(new Path(new Path(cp.directory), "_metadata"))) {
            var digest = java.security.MessageDigest.getInstance("SHA-256");
            byte[] buf = new byte[65536];
            long total = 0;
            int n;
            while ((n = in.read(buf)) != -1) {
                total += n;
                if (total > 64L * 1024 * 1024)
                    throw new IOException("Checkpoint metadata exceeds transfer verification budget");
                digest.update(buf, 0, n);
            }
            if (total == 0) throw new IOException("Empty checkpoint metadata");
            return new TransferProof(
                    binding(),
                    fingerprint,
                    cp.directory,
                    cp.completedAt,
                    cp.id,
                    HexFormat.of().formatHex(digest.digest()));
        } catch (java.security.NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
    /** Called only after a durable destination reservation, never creates a new remote namespace. */
    void verifyTransfer(String taskId, java.nio.file.Path local, String fingerprint, TransferProof expected)
            throws IOException {
        if (expected == null || !binding().equals(expected.storage) || !fingerprint.equals(expected.fingerprint))
            throw new IOException("Transfer storage or task fingerprint differs");
        verifyBinding(local);
        if (Files.exists(local.resolve(FINGERPRINT))
                || FlinkRecovery.newestComplete(local).isPresent())
            throw new IOException("Destination has local checkpoint history");
        var fs = verified();
        var dir = taskPath(taskId);
        if (!fingerprint.equals(readSmall(fs, new Path(dir, FINGERPRINT))))
            throw new IOException("Shared fingerprint mismatch");
        var cp = scan(fs, dir).orElseThrow(() -> new IOException("No completed shared checkpoint"));
        if (!expected.equals(proof(fs, cp, fingerprint))) throw new IOException("Destination checkpoint proof differs");
    }

    void adoptTransfer(String taskId, java.nio.file.Path local, String fingerprint, TransferProof expected)
            throws IOException {
        verifyTransfer(taskId, local, fingerprint, expected);
        persistBinding(local);
        var floor = local.resolve(TRANSFER_FLOOR);
        if (Files.exists(floor)) {
            if (!expected.equals(JSON.readValue(floor.toFile(), TransferProof.class)))
                throw new IOException("Transfer floor differs");
        } else {
            var tmp = Files.createTempFile(local, "transfer-floor-", ".tmp");
            try {
                JSON.writeValue(tmp.toFile(), expected);
                try (var ch = java.nio.channels.FileChannel.open(tmp, java.nio.file.StandardOpenOption.WRITE)) {
                    ch.force(true);
                }
                Files.move(tmp, floor, StandardCopyOption.ATOMIC_MOVE);
            } finally {
                Files.deleteIfExists(tmp);
            }
        }
    }

    private void requireTransferFloor(
            FileSystem fs, java.nio.file.Path local, Optional<Checkpoint> newest, String fingerprint)
            throws IOException {
        var file = local.resolve(TRANSFER_FLOOR);
        if (!Files.exists(file)) return;
        if (Files.size(file) > 65536) throw new IOException("Invalid transfer floor");
        var floor = JSON.readValue(file.toFile(), TransferProof.class);
        var cp = newest.orElseThrow(() -> new IOException("Transferred checkpoint unavailable"));
        if (!binding().equals(floor.storage)
                || !fingerprint.equals(floor.fingerprint)
                || cp.completedAt < floor.completedAt
                || cp.completedAt == floor.completedAt && !floor.equals(proof(fs, cp, fingerprint)))
            throw new IOException("Checkpoint precedes or differs from transferred state; refusing rollback");
    }

    Optional<Checkpoint> prepare(Configuration cfg, String taskId, java.nio.file.Path local, String fingerprint)
            throws IOException {
        verifyBinding(local);
        if (Files.exists(local.resolve(FINGERPRINT))
                || FlinkRecovery.newestComplete(local).isPresent())
            throw new IOException("Local checkpoint history exists; migration requires a controlled rebaseline");
        FileSystem fs = verified();
        Path dir = taskPath(taskId), marker = new Path(dir, FINGERPRINT);
        boolean previouslyBound = Files.exists(local.resolve(BINDING));
        if (fs.exists(marker)) {
            if (!previouslyBound)
                throw new IOException(
                        "Shared task already exists without local ownership binding; manual recovery required");
            if (!fingerprint.equals(readSmall(fs, marker)))
                throw new IOException("Shared checkpoint fingerprint differs");
        } else {
            if (previouslyBound || fs.exists(dir))
                throw new IOException("Shared checkpoint marker missing or unexpected directory; no fresh start");
            persistBinding(local);
            fs.mkdirs(dir);
            writeNew(fs, marker, fingerprint);
        }
        var newest = scan(fs, dir);
        requireTransferFloor(fs, local, newest, fingerprint);
        if (previouslyBound && newest.isEmpty())
            throw new IOException(
                    "No completed shared checkpoint found for existing assignment; manual recovery required");
        cfg.addAll(fsOptions);
        cfg.set(CheckpointingOptions.CHECKPOINT_STORAGE, "filesystem");
        cfg.set(CheckpointingOptions.CHECKPOINTS_DIRECTORY, dir.toString());
        cfg.set(
                CheckpointingOptions.EXTERNALIZED_CHECKPOINT_RETENTION,
                ExternalizedCheckpointRetention.RETAIN_ON_CANCELLATION);
        cfg.set(CheckpointingOptions.MAX_RETAINED_CHECKPOINTS, FlinkRecovery.RETAINED_CHECKPOINTS);
        newest.ifPresent(c -> cfg.set(StateRecoveryOptions.SAVEPOINT_PATH, c.directory));
        return newest;
    }

    Optional<Checkpoint> inspect(String taskId, java.nio.file.Path local, String fingerprint) throws IOException {
        verifyBinding(local);
        if (!Files.exists(local.resolve(BINDING))) return Optional.empty();
        FileSystem fs = verified();
        Path dir = taskPath(taskId);
        if (!fingerprint.equals(readSmall(fs, new Path(dir, FINGERPRINT))))
            throw new IOException("Shared checkpoint fingerprint differs");
        var result = scan(fs, dir);
        requireTransferFloor(fs, local, result, fingerprint);
        if (result.isEmpty()) throw new IOException("No completed shared checkpoint; cannot safely resume");
        return result;
    }

    private static Optional<Checkpoint> scan(FileSystem fs, Path dir) throws IOException {
        Checkpoint best = null;
        int count = 0;
        var jobs = fs.listStatus(dir);
        if (jobs == null) throw new IOException("Cannot list shared checkpoint directory");
        for (var job : jobs) {
            if (++count > MAX_DIRECTORIES) throw new IOException("Checkpoint scan budget exceeded");
            if (!job.isDir() || !job.getPath().getName().matches("[0-9a-f]{32}")) continue;
            var children = fs.listStatus(job.getPath());
            if (children == null) throw new IOException("Cannot list shared job checkpoints");
            for (var child : children) {
                if (++count > MAX_DIRECTORIES) throw new IOException("Checkpoint scan budget exceeded");
                String name = child.getPath().getName();
                if (!child.isDir() || !name.matches("chk-[0-9]{1,18}")) continue;
                try {
                    var meta = fs.getFileStatus(new Path(child.getPath(), "_metadata"));
                    if (meta.isDir() || meta.getLen() <= 0) continue;
                    var candidate = new Checkpoint(
                            Long.parseLong(name.substring(4)), child.getPath().toString(), meta.getModificationTime());
                    if (best == null
                            || candidate.completedAt > best.completedAt
                            || candidate.completedAt == best.completedAt && candidate.id > best.id) best = candidate;
                } catch (java.io.FileNotFoundException missing) {
                    /* Incomplete checkpoint. */
                }
            }
        }
        return Optional.ofNullable(best);
    }
}
