package com.dm8.cdc.platform.service;

import static org.junit.jupiter.api.Assertions.*;

import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

class CheckpointStatusCacheTest {
    @Test
    void blockedStorageProbeDoesNotBlockCaller() throws Exception {
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        try (var cache = new CheckpointStatusCache()) {
            assertTimeout(
                    java.time.Duration.ofSeconds(1),
                    () -> assertTrue(cache.get("task", () -> {
                                entered.countDown();
                                try {
                                    release.await(10, TimeUnit.SECONDS);
                                } catch (InterruptedException e) {
                                    Thread.currentThread().interrupt();
                                }
                                return Map.of("resumeCheckpointId", 7);
                            })
                            .containsKey("positionError")));
            assertTrue(entered.await(2, TimeUnit.SECONDS));
            assertTimeout(
                    java.time.Duration.ofSeconds(1),
                    () -> assertTrue(cache.get("task", () -> Map.of()).containsKey("positionError")));
            release.countDown();
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
            while (System.nanoTime() < deadline) {
                if (Integer.valueOf(7).equals(cache.get("task", () -> Map.of()).get("resumeCheckpointId"))) return;
                Thread.sleep(20);
            }
            fail("Probe result never visible");
        } finally {
            release.countDown();
        }
    }
}
