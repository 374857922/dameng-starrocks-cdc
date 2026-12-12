package com.dm8.cdc.sink.jdbc;

import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;

/** In-process signals from commit acknowledgements, not from the count received by a writer. */
public final class JdbcSinkObservations {
    public record Snapshot(
            long lastCommitAt,
            long oldestBufferedAt,
            long lastWriteFailureAt,
            int activeWriters,
            long committedEvents) {}

    private static final int MAX_FINISHED_JOBS = 128;
    private static final LinkedHashMap<String, Job> JOBS = new LinkedHashMap<>();

    private JdbcSinkObservations() {}

    static synchronized void opened(String id, JdbcEventSinkWriter writer) {
        if (id == null) return;
        JOBS.computeIfAbsent(id, key -> new Job()).writers.add(writer);
    }

    static synchronized void closed(String id, JdbcEventSinkWriter writer) {
        if (id == null) return;
        Job job = JOBS.get(id);
        if (job == null) return;
        job.lastCommitAt = Math.max(job.lastCommitAt, writer.lastCommitAt());
        job.lastFailureAt = Math.max(job.lastFailureAt, writer.lastWriteFailureAt());
        mergeTableCommits(job.tableCommits, writer.tableCommits());
        if (job.writers.remove(writer))
            job.committedEvents += writer.statistics().committedEvents();
        int finished = 0;
        for (Job value : JOBS.values()) if (value.writers.isEmpty()) finished++;
        var entries = JOBS.values().iterator();
        while (finished > MAX_FINISHED_JOBS && entries.hasNext()) {
            if (entries.next().writers.isEmpty()) {
                entries.remove();
                finished--;
            }
        }
    }

    public static synchronized Snapshot snapshot(String id) {
        Job job = JOBS.get(id);
        if (job == null) return null;
        long commit = job.lastCommitAt, failure = job.lastFailureAt, pending = 0, events = job.committedEvents;
        for (var writer : job.writers) {
            events += writer.statistics().committedEvents();
            commit = Math.max(commit, writer.lastCommitAt());
            failure = Math.max(failure, writer.lastWriteFailureAt());
            long since = writer.oldestBufferedAt();
            if (since > 0 && (pending == 0 || since < pending)) pending = since;
        }
        return new Snapshot(commit, pending, failure, job.writers.size(), events);
    }

    public static synchronized Map<String, Long> tableCommits(String id) {
        Job job = JOBS.get(id);
        if (job == null) return Map.of();
        var observed = new LinkedHashMap<>(job.tableCommits);
        for (var writer : job.writers) mergeTableCommits(observed, writer.tableCommits());
        return Map.copyOf(observed);
    }

    private static void mergeTableCommits(Map<String, Long> target, Map<String, Long> source) {
        source.forEach((table, at) -> {
            if (target.size() < 1000 || target.containsKey(table)) target.merge(table, at, Math::max);
        });
    }

    private static final class Job {
        final Map<String, Long> tableCommits = new LinkedHashMap<>();
        final Set<JdbcEventSinkWriter> writers = Collections.newSetFromMap(new IdentityHashMap<>());
        long lastCommitAt;
        long lastFailureAt;
        long committedEvents;
    }
}
