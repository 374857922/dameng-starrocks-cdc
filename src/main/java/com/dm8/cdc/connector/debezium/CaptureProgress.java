package com.dm8.cdc.connector.debezium;

import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;

/** Live source-reader progress for the Web console's in-process Flink MiniCluster. */
public final class CaptureProgress {
    public enum Phase {
        CONNECTING,
        SNAPSHOTTING,
        SNAPSHOT_COMPLETE,
        STREAMING
    }

    public record Status(Phase phase, Long lastCheckpointId) {}

    public record Activity(
            long lastEventAt,
            Long completedCheckpointId,
            long completedCheckpointAt,
            int consecutiveAborts,
            long lastAbortAt) {}

    private static final ConcurrentHashMap<String, CaptureProgress> ACTIVE = new ConcurrentHashMap<>();
    private final String jobId;
    private final Map<String, Long> eventsByTable = new TreeMap<>();
    private final Map<String, TableActivity> tableActivity = new TreeMap<>();
    private static final Map<String, Map<String, TableActivity>> RECENT_TABLES = new java.util.LinkedHashMap<>();

    public record TableActivity(long lastEventAt, Phase lastEventPhase) {}

    public static Map<String, TableActivity> tablesForJob(String jobId) {
        var progress = jobId == null ? null : ACTIVE.get(jobId);
        if (progress == null) {
            synchronized (RECENT_TABLES) {
                return RECENT_TABLES.getOrDefault(jobId, Map.of());
            }
        }
        synchronized (progress) {
            return Map.copyOf(progress.tableActivity);
        }
    }

    private final long[] seconds = new long[60];
    private final long[] counts = new long[60];
    private long lastEventSecond = Long.MIN_VALUE;
    private long lastEventAt, completedCheckpointAt, lastAbortAt;
    private Long completedCheckpointId;
    private long lastAbortedCheckpoint = -1;
    private int consecutiveAborts;
    private volatile Status status = new Status(Phase.CONNECTING, null);

    CaptureProgress(String jobId) {
        this.jobId = jobId;
    }

    void started() {
        if (jobId != null) ACTIVE.put(jobId, this);
    }

    void phase(Phase phase) {
        status = new Status(phase, status.lastCheckpointId());
    }

    void checkpoint(long id) {
        status = new Status(status.phase(), id);
    }

    synchronized void completed(long id) {
        if (completedCheckpointId != null && id <= completedCheckpointId) return;
        completedCheckpointId = id;
        completedCheckpointAt = System.currentTimeMillis();
        if (id > lastAbortedCheckpoint) consecutiveAborts = 0;
    }

    synchronized void aborted(long id) {
        if ((completedCheckpointId != null && id <= completedCheckpointId) || id <= lastAbortedCheckpoint) return;
        lastAbortedCheckpoint = id;
        consecutiveAborts++;
        lastAbortAt = System.currentTimeMillis();
    }

    private synchronized Activity activity() {
        return new Activity(lastEventAt, completedCheckpointId, completedCheckpointAt, consecutiveAborts, lastAbortAt);
    }

    public static Activity activityForJob(String jobId) {
        var reader = jobId == null ? null : ACTIVE.get(jobId);
        return reader == null ? null : reader.activity();
    }

    synchronized void record(String table) {
        if (eventsByTable.size() < 1000 || eventsByTable.containsKey(table)) {
            eventsByTable.merge(table, 1L, Long::sum);
        }
        long now = System.nanoTime() / 1_000_000_000;
        if (now != lastEventSecond) {
            lastEventSecond = now;
            lastEventAt = System.currentTimeMillis();
        }
        if (eventsByTable.containsKey(table)) {
            var old = tableActivity.get(table);
            if (old == null || old.lastEventAt() != lastEventAt || old.lastEventPhase() != status.phase())
                tableActivity.put(table, new TableActivity(lastEventAt, status.phase()));
        }
        int bucket = Math.floorMod(now, seconds.length);
        if (seconds[bucket] != now) {
            seconds[bucket] = now;
            counts[bucket] = 0;
        }
        counts[bucket]++;
    }

    public record Counters(Map<String, Long> eventsByTable, long lastMinuteEvents) {}

    private synchronized Counters counters() {
        long now = System.nanoTime() / 1_000_000_000;
        long total = 0;
        for (int index = 0; index < seconds.length; index++) {
            if (now - seconds[index] < seconds.length) total += counts[index];
        }
        return new Counters(Map.copyOf(eventsByTable), total);
    }

    public static Counters countersForJob(String jobId) {
        CaptureProgress reader = jobId == null ? null : ACTIVE.get(jobId);
        return reader == null ? null : reader.counters();
    }

    synchronized void closed() {
        if (jobId == null || ACTIVE.get(jobId) != this) return;
        synchronized (RECENT_TABLES) {
            RECENT_TABLES.put(jobId, Map.copyOf(tableActivity));
            if (RECENT_TABLES.size() > 64)
                RECENT_TABLES.remove(RECENT_TABLES.keySet().iterator().next());
        }
        ACTIVE.remove(jobId, this);
    }

    public static Status forJob(String jobId) {
        CaptureProgress reader = jobId == null ? null : ACTIVE.get(jobId);
        return reader == null ? null : reader.status;
    }
}
