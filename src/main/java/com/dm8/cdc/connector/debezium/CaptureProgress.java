package com.dm8.cdc.connector.debezium;

import java.util.concurrent.ConcurrentHashMap;

/** Live source-reader progress for the Web console's in-process Flink MiniCluster. */
public final class CaptureProgress {
    public enum Phase { CONNECTING, SNAPSHOTTING, SNAPSHOT_COMPLETE, STREAMING }

    public record Status(Phase phase, Long lastCheckpointId) {}

    private static final ConcurrentHashMap<String, CaptureProgress> ACTIVE = new ConcurrentHashMap<>();
    private final String jobId;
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

    void closed() {
        if (jobId != null) ACTIVE.remove(jobId, this);
    }

    public static Status forJob(String jobId) {
        CaptureProgress reader = jobId == null ? null : ACTIVE.get(jobId);
        return reader == null ? null : reader.status;
    }
}
