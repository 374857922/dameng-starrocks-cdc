package com.dm8.cdc.platform.service;

import java.lang.management.ManagementFactory;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;

/** Advisory metrics: unsupported counters are omitted, never reported as zero. */
final class WorkerMetrics {
    private static final long DISK_REFRESH_MILLIS = 30_000;
    private static final Map<Path, DiskUsage> DISK_USAGE = new ConcurrentHashMap<>();

    private static final class DiskUsage {
        volatile long total = -1, usable = -1, updatedAt, lastSuccessAt;
        final AtomicBoolean probing = new AtomicBoolean();
    }

    static Map<String, Object> snapshot(Path dataDir) {
        var out = new LinkedHashMap<String, Object>();
        var runtime = Runtime.getRuntime();
        var heap = ManagementFactory.getMemoryMXBean().getHeapMemoryUsage();
        out.put("processors", runtime.availableProcessors());
        out.put("heapUsed", heap.getUsed());
        if (heap.getMax() > 0) out.put("heapMax", heap.getMax());
        out.put("uptimeMs", ManagementFactory.getRuntimeMXBean().getUptime());
        try {
            if (ManagementFactory.getOperatingSystemMXBean() instanceof com.sun.management.OperatingSystemMXBean os) {
                double cpu = os.getCpuLoad(), process = os.getProcessCpuLoad();
                if (Double.isFinite(cpu) && cpu >= 0 && cpu <= 1) out.put("cpuLoad", cpu);
                if (Double.isFinite(process) && process >= 0 && process <= 1) out.put("processCpuLoad", process);
                if (os.getTotalMemorySize() > 0) out.put("memoryTotal", os.getTotalMemorySize());
                if (os.getFreeMemorySize() >= 0) out.put("memoryFree", os.getFreeMemorySize());
            }
        } catch (RuntimeException ignored) {
        }
        addDiskUsage(dataDir, out);
        return out;
    }

    private static void addDiskUsage(Path dataDir, Map<String, Object> out) {
        Path key = dataDir.toAbsolutePath().normalize();
        DiskUsage usage = DISK_USAGE.computeIfAbsent(key, ignored -> new DiskUsage());
        long now = System.currentTimeMillis();
        if (now - usage.updatedAt >= DISK_REFRESH_MILLIS && usage.probing.compareAndSet(false, true)) {
            Thread probe = new Thread(
                    () -> {
                        try {
                            var fs = Files.getFileStore(key);
                            long total = fs.getTotalSpace(), usable = fs.getUsableSpace();
                            usage.total = total;
                            usage.usable = usable;
                            usage.lastSuccessAt = System.currentTimeMillis();
                        } catch (java.io.IOException | RuntimeException ignored) {
                        } finally {
                            usage.updatedAt = System.currentTimeMillis();
                            usage.probing.set(false);
                        }
                    },
                    "worker-disk-metrics");
            probe.setDaemon(true);
            probe.start();
        }
        boolean fresh = usage.lastSuccessAt > 0 && now - usage.lastSuccessAt <= 90000;
        if (usage.lastSuccessAt > 0) out.put("diskLastSuccessAt", usage.lastSuccessAt);
        if (fresh && usage.total >= 0) out.put("diskTotal", usage.total);
        if (fresh && usage.usable >= 0) out.put("diskUsable", usage.usable);
    }
}
