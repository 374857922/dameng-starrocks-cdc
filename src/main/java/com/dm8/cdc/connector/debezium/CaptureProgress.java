package com.dm8.cdc.connector.debezium;

import java.util.concurrent.ConcurrentHashMap;
import java.util.Map;
import java.util.TreeMap;

/** Live source-reader progress for the Web console's in-process Flink MiniCluster. */
public final class CaptureProgress {
    public enum Phase { CONNECTING, SNAPSHOTTING, SNAPSHOT_COMPLETE, STREAMING }

    public record Status(Phase phase, Long lastCheckpointId) {}

    private static final ConcurrentHashMap<String, CaptureProgress> ACTIVE = new ConcurrentHashMap<>();
    private final String jobId;
    private final Map<String, Long> eventsByTable = new TreeMap<>();
    private final long[] seconds = new long[60];
    private final long[] counts = new long[60];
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

    synchronized void record(String table) {
        if (eventsByTable.size() < 1000 || eventsByTable.containsKey(table)) {
            eventsByTable.merge(table, 1L, Long::sum);
        }
        long now = System.nanoTime() / 1_000_000_000;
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

    void closed() {
        if (jobId != null) ACTIVE.remove(jobId, this);
    }

    public static Status forJob(String jobId) {
        CaptureProgress reader = jobId == null ? null : ACTIVE.get(jobId);
        return reader == null ? null : reader.status;
    }
}
