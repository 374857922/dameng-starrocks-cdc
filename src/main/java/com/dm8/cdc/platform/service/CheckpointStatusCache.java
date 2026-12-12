package com.dm8.cdc.platform.service;

import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;

/** Display-only cache. Never consulted by restore, migration, or reset validation. */
final class CheckpointStatusCache implements AutoCloseable {
    private static final long REFRESH = 10000, MAX_AGE = 30000;
    private final ConcurrentHashMap<String, Sample> entries = new ConcurrentHashMap<>();
    private final ExecutorService probes = new ThreadPoolExecutor(
            2,
            2,
            0L,
            TimeUnit.MILLISECONDS,
            new ArrayBlockingQueue<>(64),
            r -> {
                var t = new Thread(r, "checkpoint-status");
                t.setDaemon(true);
                return t;
            },
            new ThreadPoolExecutor.AbortPolicy());

    private static final class Sample {
        volatile Map<String, Object> value;
        volatile long updated;
        final AtomicBoolean active = new AtomicBoolean();
    }

    Map<String, Object> get(String id, Supplier<Map<String, Object>> loader) {
        if (entries.size() >= 10000 && !entries.containsKey(id)) return pending();
        Sample s = entries.computeIfAbsent(id, k -> new Sample());
        long now = System.currentTimeMillis();
        if (now - s.updated >= REFRESH && s.active.compareAndSet(false, true)) {
            try {
                probes.execute(() -> {
                    try {
                        s.value = Collections.unmodifiableMap(new LinkedHashMap<>(loader.get()));
                    } catch (RuntimeException e) {
                        s.value = Map.of("positionManaged", true, "positionError", "Checkpoint status unavailable");
                    } finally {
                        s.updated = System.currentTimeMillis();
                        s.active.set(false);
                    }
                });
            } catch (RejectedExecutionException rejected) {
                s.active.set(false);
            }
        }
        var value = s.value;
        if (value == null || now - s.updated > MAX_AGE) return pending();
        return value;
    }

    private static Map<String, Object> pending() {
        return Map.of("positionManaged", true, "positionError", "Checkpoint status refreshing or unavailable");
    }

    @Override
    public void close() {
        probes.shutdownNow();
        entries.clear();
    }
}
