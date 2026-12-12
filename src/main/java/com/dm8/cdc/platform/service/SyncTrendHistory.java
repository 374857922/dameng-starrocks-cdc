package com.dm8.cdc.platform.service;

import com.dm8.cdc.platform.store.PlatformStore;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

public final class SyncTrendHistory implements AutoCloseable {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final long HOUR = 3_600_000L;
    private volatile int retentionHours = 24;
    private final Path directory;
    private final PlatformStore store;
    private final TaskRunnerService runner;
    private final SyncProbe probes;
    private final Map<String, Previous> previous = new HashMap<>();
    private int walCursor;
    private long lastPurge;
    private final java.util.concurrent.ScheduledExecutorService executor =
            Executors.newSingleThreadScheduledExecutor(runnable -> {
                var thread = new Thread(runnable, "sync-trends");
                thread.setDaemon(true);
                return thread;
            });

    public record Point(
            long observedAt,
            Long capturePerMinute,
            Double committedPerMinute,
            Long checkpointDurationMs,
            Long bufferedAgeMs,
            String retainedWalBytes,
            Long probeLatencyMs) {}

    private record Previous(String job, long at, long commits) {}

    public SyncTrendHistory(Path directory, PlatformStore store, TaskRunnerService runner, SyncProbe probes) {
        this.directory = directory;
        this.store = store;
        this.runner = runner;
        this.probes = probes;
    }

    void retentionHours(int value) {
        retentionHours = value;
    }

    public void start() {
        executor.scheduleWithFixedDelay(this::tick, 10, 60, TimeUnit.SECONDS);
    }

    void tick() {
        try {
            sample(System.currentTimeMillis());
        } catch (IOException | RuntimeException e) {
            org.slf4j.LoggerFactory.getLogger(SyncTrendHistory.class)
                    .debug("Trend sampling deferred: {}", e.getClass().getSimpleName());
        }
    }

    void sample(long now) throws IOException {
        var ids = runner.schemaSamplingTasks();
        previous.keySet().retainAll(ids);
        Map<String, SlotWalMonitor.View> wal = new HashMap<>();
        if (!ids.isEmpty()) {
            int offset = Math.floorMod(walCursor, ids.size());
            int queryBudget = 4;
            for (int i = 0; i < ids.size(); i++) {
                String id = ids.get((offset + i) % ids.size());
                var signal = runner.trendSignal(id, now);
                if (signal == null) continue;
                var task = store.findTask(id);
                if (task == null) continue;
                String slot = TaskGroups.replicationSlot(store.findDataSource(task.sourceId), task);
                String family = task.groupParentId == null ? id : task.groupParentId;
                String retained = null;
                if (slot != null) {
                    if (!wal.containsKey(family) && queryBudget > 0) {
                        queryBudget--;
                        wal.put(family, SlotWalMonitor.read(store, task));
                    }
                    var sample = wal.get(family);
                    if (sample != null)
                        retained = sample.slots().stream()
                                .filter(row -> slot.equals(row.name()))
                                .map(SlotWalMonitor.Slot::retainedBytes)
                                .filter(java.util.Objects::nonNull)
                                .findFirst()
                                .orElse(null);
                }
                Double commit = null;
                if (signal.commitCount() != null) {
                    var prior = previous.put(id, new Previous(signal.job(), now, signal.commitCount()));
                    if (prior != null
                            && signal.job().equals(prior.job)
                            && signal.commitCount() >= prior.commits
                            && now > prior.at
                            && now - prior.at <= 180_000)
                        commit = (signal.commitCount() - prior.commits) * 60_000d / (now - prior.at);
                }
                var probe = probes.view(id);
                Long latency = probe.targetObservedAt() > 0 && probe.targetObservedAt() >= now - 120_000
                        ? probe.latencyMs()
                        : null;
                append(
                        id,
                        new Point(
                                now,
                                signal.captureEventsPerMinute(),
                                commit,
                                signal.checkpointDurationMs(),
                                signal.bufferedAgeMs(),
                                retained,
                                latency));
            }
            walCursor = offset + 4;
        }
        if (now - lastPurge >= HOUR) {
            purge(now);
            lastPurge = now;
        }
    }

    public List<Point> history(String id, long now) throws IOException {
        Path root = taskDirectory(id);
        if (!Files.isDirectory(root)) return List.of();
        var output = new ArrayList<Point>();
        long hour = now / HOUR;
        int hours = retentionHours;
        for (long bucket = hour - hours; bucket <= hour; bucket++) {
            var path = root.resolve(bucket + ".jsonl");
            if (!Files.isRegularFile(path) || Files.size(path) > 262_144) continue;
            try (var lines = Files.lines(path)) {
                lines.limit(200).forEach(line -> {
                    try {
                        var point = JSON.readValue(line, Point.class);
                        if (point.observedAt() >= now - hours * HOUR && point.observedAt() <= now) output.add(point);
                    } catch (IOException ignored) {
                    }
                });
            } catch (java.nio.file.NoSuchFileException ignored) {
            }
        }
        return List.copyOf(output);
    }

    private void append(String id, Point point) throws IOException {
        var root = taskDirectory(id);
        Files.createDirectories(root);
        var path = root.resolve(point.observedAt() / HOUR + ".jsonl");
        Files.writeString(
                path, JSON.writeValueAsString(point) + "\n", StandardOpenOption.CREATE, StandardOpenOption.APPEND);
    }

    private Path taskDirectory(String id) {
        if (id == null || !id.matches("task-[A-Za-z0-9_-]{1,120}")) throw new IllegalArgumentException("任务编号无效");
        return directory.resolve(id);
    }

    private void purge(long now) throws IOException {
        if (!Files.isDirectory(directory)) return;
        try (var parents = Files.list(directory)) {
            for (var root : parents.filter(path -> path.getFileName().toString().matches("task-[A-Za-z0-9_-]+"))
                    .toList()) {
                if (!Files.isDirectory(root)) continue;
                try (var files = Files.list(root)) {
                    for (var path : files.toList()) {
                        var name = path.getFileName().toString();
                        if (name.matches("[0-9]{1,12}\\.jsonl")
                                && Long.parseLong(name.replace(".jsonl", "")) < now / HOUR - retentionHours)
                            Files.deleteIfExists(path);
                    }
                }
            }
        }
    }

    @Override
    public void close() {
        executor.shutdownNow();
    }
}
