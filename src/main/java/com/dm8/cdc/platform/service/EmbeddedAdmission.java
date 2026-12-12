package com.dm8.cdc.platform.service;

import java.util.Collection;

/** Conservative admission budget; not a per-task JVM heap quota. */
final class EmbeddedAdmission {
    private EmbeddedAdmission() {}

    static int setting(String key, int fallback, int min, int max) {
        int value = Integer.parseInt(System.getenv().getOrDefault(key, Integer.toString(fallback)));
        if (value < min || value > max) throw new IllegalArgumentException(key + " outside " + min + ".." + max);
        return value;
    }

    static void require(int parallelism, Collection<Integer> active, long maxHeapBytes, int maxTasks, int reserveMiB) {
        if (parallelism < 1 || parallelism > 32)
            throw new IllegalArgumentException("Embedded parallelism must be 1..32");
        if (active.size() >= maxTasks) throw new IllegalStateException("Embedded task admission limit reached");
        long units = (parallelism + 1L) / 2;
        for (int p : active) units += (Math.max(p, 1) + 1L) / 2;
        long reserved = units * reserveMiB * 1048576L;
        long budget = active.isEmpty() ? maxHeapBytes : maxHeapBytes - maxHeapBytes / 4;
        if (reserved > budget)
            throw new IllegalStateException(
                    "Embedded heap admission budget exceeded; add a Worker JVM or increase its configured heap");
    }
}
