package com.dm8.cdc.platform.service;

import com.dm8.cdc.sink.jdbc.JdbcIncidentStore;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

public final class HistoryRetention implements AutoCloseable {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final long DAY = 86_400_000L;
    private final Path root;
    private final Path file;
    private final Path dlq;
    private final QualityCenter quality;
    private final TableResyncJobs resync;
    private final SyncTrendHistory trends;
    private final java.util.concurrent.ScheduledExecutorService executor =
            Executors.newSingleThreadScheduledExecutor(r -> {
                var thread = new Thread(r, "history-retention");
                thread.setDaemon(true);
                return thread;
            });
    private volatile Policy policy;
    private volatile Result last = new Result(0, 0, 0, 0, null);

    public record Policy(int reportDays, int handledIncidentDays, int completedResyncDays, int trendHours) {}

    public record Result(long ranAt, int reports, int incidents, int resync, String error) {}

    public record View(Policy policy, Result last, int reportCount, long dlqBytes, long trendBytes, long resyncBytes) {}

    public HistoryRetention(Path root, QualityCenter quality, TableResyncJobs resync, SyncTrendHistory trends)
            throws IOException {
        this.root = root;
        this.quality = quality;
        this.resync = resync;
        this.trends = trends;
        file = root.resolve("history-retention.json");
        dlq = JdbcIncidentStore.defaultRoot(root);
        var saved = Files.isRegularFile(file) ? JSON.readValue(file.toFile(), Policy.class) : new Policy(0, 0, 0, 24);
        validate(saved);
        policy = saved;
        trends.retentionHours(saved.trendHours());
    }

    public void start() {
        executor.scheduleWithFixedDelay(this::sweep, 5, 60, TimeUnit.MINUTES);
    }

    public synchronized void configure(Policy next) throws IOException {
        validate(next);
        Files.createDirectories(root);
        var temp = Files.createTempFile(root, "retention-", ".tmp");
        try {
            JSON.writeValue(temp.toFile(), next);
            Files.move(temp, file, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } finally {
            Files.deleteIfExists(temp);
        }
        policy = next;
        trends.retentionHours(next.trendHours());
    }

    public View view() {
        return new View(
                policy,
                last,
                quality.reportCount(),
                size(dlq),
                size(root.resolve("sync-trends")),
                size(root.resolve("table-resync")));
    }

    private static void validate(Policy p) {
        if (p == null
                || p.reportDays() < 0
                || p.reportDays() > 365
                || p.handledIncidentDays() < 0
                || p.handledIncidentDays() > 365
                || p.completedResyncDays() < 0
                || p.completedResyncDays() > 365
                || p.trendHours() < 1
                || p.trendHours() > 24) throw new IllegalArgumentException("历史保留天数须为 0–365，趋势为 1–24 小时");
    }

    public synchronized Result sweep() {
        var settings = policy;
        long now = System.currentTimeMillis();
        int reports = 0, incidents = 0, jobs = 0;
        try {
            if (settings.reportDays() > 0) reports = quality.purgeReportsBefore(now - settings.reportDays() * DAY);
            if (settings.completedResyncDays() > 0)
                jobs = resync.purgeCompletedBefore(now - settings.completedResyncDays() * DAY);
            if (settings.handledIncidentDays() > 0)
                incidents = purgeHandled(now - settings.handledIncidentDays() * DAY);
            last = new Result(now, reports, incidents, jobs, null);
        } catch (IOException | RuntimeException e) {
            last = new Result(now, reports, incidents, jobs, "部分历史清理失败，请检查数据目录权限");
        }
        return last;
    }

    private static long size(Path directory) {
        if (!Files.isDirectory(directory, LinkOption.NOFOLLOW_LINKS)) return 0;
        try (var paths = Files.walk(directory, 2)) {
            return paths.filter(path -> Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS))
                    .limit(20_000)
                    .mapToLong(path -> {
                        try {
                            return Files.size(path);
                        } catch (IOException e) {
                            return 0;
                        }
                    })
                    .sum();
        } catch (IOException e) {
            return 0;
        }
    }

    private int purgeHandled(long cutoff) throws IOException {
        if (!Files.isDirectory(dlq, LinkOption.NOFOLLOW_LINKS)) return 0;
        int removed = 0;
        try (var paths = Files.walk(dlq, 2)) {
            for (var marker : paths.filter(path -> dlq.relativize(path).getNameCount() == 2
                            && path.getFileName().toString().matches("[0-9a-f-]{36}\\.handled\\.json")
                            && Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS))
                    .limit(20_000)
                    .toList()) {
                if (Files.size(marker) > 4096) continue;
                JdbcIncidentStore.Handling handling;
                try {
                    handling = JSON.readValue(marker.toFile(), JdbcIncidentStore.Handling.class);
                } catch (IOException e) {
                    continue;
                }
                if (handling == null || handling.handledAt() <= 0 || handling.handledAt() >= cutoff) continue;
                String id = marker.getFileName().toString().substring(0, 36);
                var parent = marker.getParent();
                removeRegularFile(parent.resolve(id + ".json"));
                removeRegularFile(parent.resolve(id + ".summary.json"));
                Files.deleteIfExists(marker);
                removed++;
            }
        }
        return removed;
    }

    private static void removeRegularFile(Path path) throws IOException {
        if (Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS)) Files.deleteIfExists(path);
    }

    @Override
    public void close() {
        executor.shutdownNow();
    }
}
