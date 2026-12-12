package com.dm8.cdc.platform.service;

import static org.junit.jupiter.api.Assertions.*;

import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class ControllerLeaderElectionTest {

    /** Deterministic in-memory lease backend with controllable clock and fault injection. */
    private static final class InMemoryLeaseBackend implements ControllerLeaderElection.LeaseBackend {
        private Instant now = Instant.parse("2026-12-12T06:00:00Z");
        private PostgresTaskLease.Grant current;
        private boolean failRenew;

        synchronized void advance(Duration delta) {
            now = now.plus(delta);
        }

        synchronized void setFailRenew(boolean fail) {
            this.failRenew = fail;
        }

        @Override
        public synchronized Optional<PostgresTaskLease.Grant> acquire(String key, UUID owner, Duration ttl) {
            if (current == null || !current.expiresAt().isAfter(now)) {
                long nextEpoch = current == null ? 1L : current.epoch() + 1L;
                current = new PostgresTaskLease.Grant(key, owner, nextEpoch, now.plus(ttl));
                return Optional.of(current);
            }
            return Optional.empty();
        }

        @Override
        public synchronized Optional<PostgresTaskLease.Grant> renew(PostgresTaskLease.Grant existing, Duration ttl)
                throws SQLException {
            if (failRenew) {
                throw new SQLException("Simulated network partition");
            }
            if (current != null
                    && current.owner().equals(existing.owner())
                    && current.epoch() == existing.epoch()
                    && current.expiresAt().isAfter(now)) {
                current = new PostgresTaskLease.Grant(
                        existing.taskKey(), existing.owner(), existing.epoch(), now.plus(ttl));
                return Optional.of(current);
            }
            return Optional.empty();
        }

        @Override
        public synchronized boolean release(PostgresTaskLease.Grant existing) {
            if (current != null
                    && current.owner().equals(existing.owner())
                    && current.epoch() == existing.epoch()
                    && current.expiresAt().isAfter(now)) {
                current = new PostgresTaskLease.Grant(existing.taskKey(), existing.owner(), existing.epoch(), now);
                return true;
            }
            return false;
        }
    }

    @Test
    void singleLeaderElectedAndFailoverIncrementsEpoch() {
        InMemoryLeaseBackend backend = new InMemoryLeaseBackend();
        AtomicInteger aUp = new AtomicInteger();
        AtomicInteger aDown = new AtomicInteger();
        AtomicInteger bUp = new AtomicInteger();
        AtomicInteger bDown = new AtomicInteger();

        try (var ctrlA = new ControllerLeaderElection(
                        true, "ctrl-a", Duration.ofSeconds(20), backend, aUp::incrementAndGet, aDown::incrementAndGet);
                var ctrlB = new ControllerLeaderElection(
                        true,
                        "ctrl-b",
                        Duration.ofSeconds(20),
                        backend,
                        bUp::incrementAndGet,
                        bDown::incrementAndGet)) {

            ctrlA.tickOnce();
            ctrlB.tickOnce();

            assertTrue(ctrlA.isLeader());
            assertEquals(1L, ctrlA.status().epoch());
            assertEquals(1, aUp.get());
            assertFalse(ctrlB.isLeader());
            assertEquals("STANDBY", ctrlB.status().role());
            assertEquals(0, bUp.get());

            // Steady renewal keeps ctrlA as leader without re-invoking onBecomeLeader
            backend.advance(Duration.ofSeconds(5));
            ctrlA.tickOnce();
            ctrlB.tickOnce();
            assertTrue(ctrlA.isLeader());
            assertEquals(1, aUp.get());
            assertFalse(ctrlB.isLeader());

            // Partition ctrlA: renewal fails -> ctrlA steps down immediately
            backend.setFailRenew(true);
            ctrlA.tickOnce();
            assertFalse(ctrlA.isLeader());
            assertEquals(1, aDown.get());

            // Before TTL expires, ctrlB still cannot take over
            backend.setFailRenew(false);
            ctrlB.tickOnce();
            assertFalse(ctrlB.isLeader());

            // After TTL expires, ctrlB acquires leadership with strictly higher epoch=2
            backend.advance(Duration.ofSeconds(21));
            ctrlB.tickOnce();
            assertTrue(ctrlB.isLeader());
            assertEquals(2L, ctrlB.status().epoch());
            assertEquals(1, bUp.get());
        }
        assertEquals(1, bDown.get());
    }

    @Test
    void standaloneControllerIsAlwaysLeader() {
        try (var standalone = ControllerLeaderElection.standalone("node-1")) {
            assertFalse(standalone.haEnabled());
            assertTrue(standalone.isLeader());
            assertEquals("LEADER", standalone.status().role());
            assertEquals(1L, standalone.status().epoch());
        }
    }
}
