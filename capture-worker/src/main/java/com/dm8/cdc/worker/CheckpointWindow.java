package com.dm8.cdc.worker;

import java.io.IOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;

/**
 * Engine-thread-owned FIFO. A cumulative ACK may release only a prefix ending at a
 * batch actually sent to Flink. Nothing in this class advances a connector offset.
 */
final class CheckpointWindow<T> {
    record Batch<T>(long id, List<T> records, long bytes) {}

    private final int maxBatches, maxRecords;
    private final long maxBytes;
    private final ArrayDeque<Batch<T>> pending = new ArrayDeque<>();
    private long lastSent, bytes, records;

    CheckpointWindow(int maxBatches, int maxRecords, long maxBytes) {
        if (maxBatches < 1 || maxRecords < 1 || maxBytes < 1) throw new IllegalArgumentException("Invalid ACK window");
        this.maxBatches = maxBatches;
        this.maxRecords = maxRecords;
        this.maxBytes = maxBytes;
    }

    static int setting(String value, int fallback, int min, int max, String name) {
        if (value == null || value.isBlank()) return fallback;
        try {
            int parsed = Integer.parseInt(value.trim());
            if (parsed >= min && parsed <= max) return parsed;
        } catch (NumberFormatException ignored) {
        }
        throw new IllegalArgumentException(name + " must be between " + min + " and " + max);
    }

    int batches() {
        return pending.size();
    }

    long records() {
        return records;
    }

    long bytes() {
        return bytes;
    }

    boolean isEmpty() {
        return pending.isEmpty();
    }

    boolean full() {
        return pending.size() >= maxBatches || records >= maxRecords || bytes >= maxBytes;
    }

    boolean fits(int count, long size) {
        // Allow one batch larger than the window to make progress by itself.
        return isEmpty() || (!full() && count <= maxRecords - records && size <= maxBytes - bytes);
    }

    void add(long id, List<T> events, long size) throws IOException {
        if (id <= lastSent || events.isEmpty() || size <= 0 || !fits(events.size(), size))
            throw new IOException("Invalid or oversized pending checkpoint window");
        pending.addLast(new Batch<>(id, List.copyOf(events), size));
        lastSent = id;
        records += events.size();
        bytes += size;
    }

    List<Batch<T>> acknowledge(String reply) throws IOException {
        long id;
        try {
            if (reply == null || !reply.startsWith("checkpoint ")) throw new NumberFormatException();
            id = Long.parseLong(reply.substring("checkpoint ".length()));
        } catch (NumberFormatException e) {
            throw new IOException("Invalid checkpoint acknowledgement");
        }
        // Validate before mutating; never release records for a future or duplicate ACK.
        if (pending.stream().noneMatch(b -> b.id() == id))
            throw new IOException("Checkpoint acknowledgement does not match a pending batch");
        List<Batch<T>> confirmed = new ArrayList<>();
        while (!pending.isEmpty() && pending.peekFirst().id() <= id) {
            var batch = pending.removeFirst();
            confirmed.add(batch);
            records -= batch.records().size();
            bytes -= batch.bytes();
        }
        return confirmed;
    }
}
