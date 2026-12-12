package com.dm8.cdc.sink.jdbc;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/** The console reads only bounded, redacted sidecars. Raw incidents remain available to the local operator. */
public final class JdbcIncidentStore {
    private static final int MAX_LIST = 100;
    private static final int MAX_SCAN = 10_000;
    private static final int MAX_SUMMARY_BYTES = 16 * 1024;
    private static final String SUMMARY_SUFFIX = ".summary.json";
    private static final ObjectMapper JSON = new ObjectMapper();
    private final Path root;

    public record Handling(String actor, long handledAt) {}

    public record Incident(
            String id,
            long timestamp,
            String table,
            String operation,
            String sqlState,
            int vendorCode,
            String jobId,
            String targetFingerprint,
            Map<String, String> keys) {}

    public record Entry(Incident incident, Handling handling) {}

    public record Page(List<Entry> entries, boolean truncated) {}

    public JdbcIncidentStore(Path root) {
        this.root = root.toAbsolutePath().normalize();
    }

    public static Path defaultRoot(Path dataDirectory) {
        String override = System.getenv("CDC_DLQ_DIR");
        return override == null || override.isBlank() ? dataDirectory.resolve("dlq") : Path.of(override);
    }

    public static Path directory(Path root, String task) {
        if (task == null || !task.matches("[A-Za-z0-9_-][A-Za-z0-9._-]{0,127}"))
            throw new IllegalArgumentException("非法死信任务 ID");
        return root.resolve(task);
    }

    public Page list(String task) throws IOException {
        Path dir = directory(root, task);
        if (!Files.isDirectory(dir, LinkOption.NOFOLLOW_LINKS)) return new Page(List.of(), false);
        record Candidate(Path path, long time) {}
        var candidates = new ArrayList<Candidate>();
        boolean limited;
        try (var files = Files.list(dir)) {
            var iterator = files.iterator();
            int scanned = 0;
            while (iterator.hasNext() && scanned++ < MAX_SCAN) {
                Path path = iterator.next();
                if (path.getFileName().toString().endsWith(SUMMARY_SUFFIX)
                        && Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS)) {
                    candidates.add(new Candidate(
                            path,
                            Files.getLastModifiedTime(path, LinkOption.NOFOLLOW_LINKS)
                                    .toMillis()));
                }
            }
            limited = iterator.hasNext() || candidates.size() > MAX_LIST;
        }
        var entries = new ArrayList<Entry>();
        for (var file : candidates.stream()
                .sorted(Comparator.comparingLong(Candidate::time).reversed())
                .limit(MAX_LIST)
                .toList()) {
            try {
                var incident = read(file.path(), Incident.class);
                String id = validateId(incident.id());
                if (!file.path().getFileName().toString().equals(id + SUMMARY_SUFFIX)) continue;
                entries.add(new Entry(incident, handling(dir, id)));
            } catch (IOException | IllegalArgumentException ignored) {
                // An invalid sidecar must never make the remaining incidents unreadable.
            }
        }
        return new Page(List.copyOf(entries), limited);
    }

    public synchronized Handling markVerified(String task, String id, String actor) throws IOException {
        Path dir = directory(root, task);
        id = validateId(id);
        if (!Files.isDirectory(dir, LinkOption.NOFOLLOW_LINKS)
                || !Files.isRegularFile(dir.resolve(id + SUMMARY_SUFFIX), LinkOption.NOFOLLOW_LINKS))
            throw new IllegalArgumentException("该任务下未找到死信记录");
        var previous = handling(dir, id);
        if (previous != null) return previous;
        var current = new Handling(actor, System.currentTimeMillis());
        writeAtomic(dir.resolve(id + ".handled.json"), current);
        return current;
    }

    public Map<String, String> replayKeys(String task, Incident incident) throws IOException {
        Path dir = directory(root, task);
        if (!Files.isDirectory(dir, LinkOption.NOFOLLOW_LINKS)) throw new IOException("Missing incident directory");
        Path file = dir.resolve(validateId(incident.id()) + ".json");
        if (!Files.isRegularFile(file, LinkOption.NOFOLLOW_LINKS)) throw new IOException("Missing incident payload");
        try (var input = Files.newInputStream(file, LinkOption.NOFOLLOW_LINKS)) {
            int limit = 24 * 1024 * 1024;
            byte[] bytes = input.readNBytes(limit + 1);
            if (bytes.length > limit) throw new IllegalArgumentException("死信原始数据超过安全读取上限");
            var payload = JSON.readTree(bytes);
            if (payload == null
                    || payload.path("version").asInt() != 2
                    || !incident.id().equals(payload.path("incidentId").asText())
                    || !incident.table().equals(payload.path("table").asText())
                    || !incident.targetFingerprint()
                            .equals(payload.path("targetFingerprint").asText())
                    || !incident.operation().equals(payload.path("operation").asText()))
                throw new IllegalArgumentException("死信原始数据与摘要不匹配");
            var after = payload.path("after");
            var before = payload.path("before");
            var primaryKeys = payload.path("primaryKeys");
            if (!after.isObject() || !primaryKeys.isArray() || primaryKeys.isEmpty() || primaryKeys.size() > 4)
                throw new IllegalArgumentException("该死信需要人工处置");
            var keys = new LinkedHashMap<String, String>();
            for (var item : primaryKeys) {
                String column = item.asText();
                var value = after.path(column);
                if ((!value.isTextual() && !value.isIntegralNumber() && !value.isBigDecimal())
                        || (before.isObject() && !value.equals(before.path(column)))
                        || keys.put(column.toLowerCase(java.util.Locale.ROOT), value.asText()) != null)
                    throw new IllegalArgumentException("死信主键不受支持或发生过修改");
            }
            return Map.copyOf(keys);
        }
    }

    private static Handling handling(Path dir, String id) throws IOException {
        Path file = dir.resolve(id + ".handled.json");
        return Files.isRegularFile(file, LinkOption.NOFOLLOW_LINKS) ? read(file, Handling.class) : null;
    }

    private static String validateId(String id) {
        if (id == null || !UUID.fromString(id).toString().equals(id)) throw new IllegalArgumentException("非法死信编号");
        return id;
    }

    private static <T> T read(Path file, Class<T> type) throws IOException {
        try (var input = Files.newInputStream(file, LinkOption.NOFOLLOW_LINKS)) {
            byte[] bytes = input.readNBytes(MAX_SUMMARY_BYTES + 1);
            if (bytes.length > MAX_SUMMARY_BYTES) throw new IOException("Invalid incident summary size");
            var value = JSON.readValue(bytes, type);
            if (value == null) throw new IOException("Empty incident summary");
            return value;
        }
    }

    static void writeSummary(Path dir, Incident summary) throws IOException {
        writeAtomic(dir.resolve(validateId(summary.id()) + SUMMARY_SUFFIX), summary);
    }

    static Map<String, String> maskedKeys(List<String> columns, Map<String, Object> image) {
        var keys = new LinkedHashMap<String, String>();
        if (image == null) return keys;
        for (String column : columns.stream().limit(12).toList()) {
            if (!image.containsKey(column)) continue;
            Object value = image.get(column);
            String text = value == null ? "" : String.valueOf(value);
            keys.put(
                    column,
                    text.length() < 5 ? "••••" : text.substring(0, 2) + "••••" + text.substring(text.length() - 2));
        }
        return keys;
    }

    private static void writeAtomic(Path target, Object value) throws IOException {
        Path temporary = Files.createTempFile(target.getParent(), ".incident-", ".tmp");
        try {
            try (var output = new java.io.FileOutputStream(temporary.toFile())) {
                output.write(JSON.writeValueAsBytes(value));
                output.getFD().sync();
            }
            Files.move(temporary, target, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } finally {
            Files.deleteIfExists(temporary);
        }
    }
}
