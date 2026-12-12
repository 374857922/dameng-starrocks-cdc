package com.dm8.cdc.platform.service;

import static org.junit.jupiter.api.Assertions.*;

import com.dm8.cdc.platform.model.PlatformModels.DataSourceConfig;
import com.dm8.cdc.platform.model.PlatformModels.SyncTaskConfig;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class WorkerDispatchTest {
    @TempDir
    Path dir;

    static final String TOKEN = "a".repeat(48);
    static final ObjectMapper JSON = new ObjectMapper();

    static final class FakeWorker implements AutoCloseable {
        final HttpServer server;
        final String id;
        int active;
        boolean failStart, failAdopt, dropBeforeStart;
        boolean sealed;
        final String fingerprint = "f".repeat(64);
        String attempt;
        String status = "STOPPED";
        AtomicInteger starts = new AtomicInteger();
        AtomicInteger checkpointStarts = new AtomicInteger();

        FakeWorker(String id, int active) throws Exception {
            this.id = id;
            this.active = active;
            server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            server.createContext("/worker/", ex -> {
                try {
                    if (!("Bearer " + TOKEN).equals(ex.getRequestHeaders().getFirst("Authorization"))) {
                        ex.sendResponseHeaders(401, -1);
                        return;
                    }
                    var body = JSON.readTree(ex.getRequestBody());
                    String action = ex.getRequestURI().getPath();
                    Map<String, Object> response;
                    if (action.endsWith("/health"))
                        response = Map.of(
                                "nodeId",
                                id,
                                "active",
                                this.active,
                                "capacity",
                                2,
                                "transferProtocol",
                                1,
                                "sharedStorageIdentity",
                                "a".repeat(64));
                    else if (action.endsWith("/transfer-preview") || action.endsWith("/seal")) {
                        if (!"STOPPED".equals(status)
                                || !Objects.equals(attempt, body.get("attempt").asText())) {
                            ex.sendResponseHeaders(409, -1);
                            return;
                        }
                        if (action.endsWith("/seal")) sealed = true;
                        response = Map.of(
                                "nodeId",
                                id,
                                "sealed",
                                sealed,
                                "proof",
                                new SharedCheckpointStorage.TransferProof(
                                        "shared", fingerprint, "file:///checkpoint", 1, 1, "b".repeat(64)));
                    } else if (action.endsWith("/transfer-ready")) response = Map.of("nodeId", id, "ready", true);
                    else if (action.endsWith("/adopt")) {
                        attempt = body.get("attempt").asText();
                        status = "STOPPED";
                        if (failAdopt) {
                            ex.sendResponseHeaders(503, -1);
                            return;
                        }
                        response = Map.of("nodeId", id, "adopted", true);
                    } else if (action.endsWith("/cancel-start")) {
                        String next = body.get("attempt").asText();
                        if (!Objects.equals(attempt, next)
                                && !Objects.equals(
                                        attempt,
                                        body.path("previousAttempt").isNull()
                                                ? null
                                                : body.path("previousAttempt").asText())) {
                            ex.sendResponseHeaders(409, -1);
                            return;
                        }
                        attempt = next;
                        status = "STOPPED";
                        response = Map.of("nodeId", id, "status", status);
                    } else if (action.endsWith("/start-from-checkpoint")) {
                        checkpointStarts.incrementAndGet();
                        attempt = body.get("attempt").asText();
                        status = "RUNNING";
                        response = Map.of("nodeId", id, "status", status);
                    } else if (action.endsWith("/start")) {
                        if (dropBeforeStart) {
                            ex.sendResponseHeaders(503, -1);
                            return;
                        }
                        if (sealed) {
                            ex.sendResponseHeaders(409, -1);
                            return;
                        }
                        starts.incrementAndGet();
                        attempt = body.get("attempt").asText();
                        status = "RUNNING";
                        if (failStart) {
                            ex.sendResponseHeaders(503, -1);
                            return;
                        }
                        response = Map.of("nodeId", id, "status", status);
                    } else {
                        if (attempt == null
                                || !attempt.equals(body.get("attempt").asText())) {
                            ex.sendResponseHeaders(409, -1);
                            return;
                        }
                        if (action.endsWith("/stop") || action.endsWith("/cancel-start")) status = "STOPPED";
                        response = Map.of("nodeId", id, "status", status);
                    }
                    byte[] bytes = JSON.writeValueAsBytes(response);
                    ex.sendResponseHeaders(200, bytes.length);
                    ex.getResponseBody().write(bytes);
                } finally {
                    ex.close();
                }
            });
            server.start();
        }

        WorkerDispatch.NodeConfig config() {
            return new WorkerDispatch.NodeConfig(
                    id, "http://127.0.0.1:" + server.getAddress().getPort(), "TEST_TOKEN", 2);
        }

        @Override
        public void close() {
            server.stop(0);
        }
    }

    WorkerDispatch dispatch(Path config) throws Exception {
        return new WorkerDispatch(dir.resolve("master.json"), config, ignored -> TOKEN);
    }

    private static SyncTaskConfig task() {
        var t = new SyncTaskConfig();
        t.id = "task-123";
        t.workerNode = "AUTO";
        return t;
    }

    @Test
    void incidentResumeSelectsCheckpointOnlyWorkerEndpoint() throws Exception {
        try (var worker = new FakeWorker("a", 0)) {
            Path config = dir.resolve("nodes.json");
            JSON.writeValue(config.toFile(), List.of(worker.config()));
            try (var dispatch = dispatch(config)) {
                var task = task();
                var source = new DataSourceConfig();
                var sink = new DataSourceConfig();
                assertThrows(IllegalStateException.class, () -> dispatch.start(task, source, sink, true));
                assertEquals("RUNNING", dispatch.start(task, source, sink).get("status"));
                assertEquals("STOPPED", dispatch.stop(task.id).get("status"));
                assertEquals("RUNNING", dispatch.start(task, source, sink, true).get("status"));
                assertEquals(1, worker.starts.get());
                assertEquals(1, worker.checkpointStarts.get());
            }
        }
    }

    @Test
    void durablePinSurvivesAmbiguousStartAndRestart() throws Exception {
        try (var a = new FakeWorker("a", 1);
                var b = new FakeWorker("b", 0)) {
            Path config = dir.resolve("nodes.json");
            JSON.writeValue(config.toFile(), List.of(a.config(), b.config()));
            var t = task();
            var source = new DataSourceConfig();
            var sink = new DataSourceConfig();
            b.failStart = true;
            try (var d = dispatch(config)) {
                assertEquals("UNKNOWN", d.start(t, source, sink).get("status"));
                assertEquals("b", d.pinnedNode(t.id));
                assertEquals(1, b.starts.get());
                assertEquals(0, a.starts.get());
                assertThrows(IllegalStateException.class, () -> d.start(t, source, sink));
            }
            try (var d = dispatch(config)) {
                assertEquals("RUNNING", d.status(t.id).get("status"));
                assertEquals("STOPPED", d.stop(t.id).get("status"));
                t.workerNode = "a";
                assertThrows(IllegalStateException.class, () -> d.start(t, source, sink));
                t.workerNode = "AUTO";
                b.failStart = false;
                assertEquals("RUNNING", d.start(t, source, sink).get("status"));
                assertEquals(2, b.starts.get());
                assertEquals(0, a.starts.get());
                b.close();
                assertEquals("UNKNOWN", d.status(t.id).get("status"));
                assertThrows(IllegalStateException.class, () -> d.start(t, source, sink));
                assertEquals(0, a.starts.get());
            }
        }
    }

    @Test
    void lostBeforeDeliveryCanBeCancelledAfterMasterRestart() throws Exception {
        try (var a = new FakeWorker("a", 0)) {
            Path config = dir.resolve("nodes.json");
            JSON.writeValue(config.toFile(), List.of(a.config()));
            var t = task();
            var src = new DataSourceConfig();
            var dst = new DataSourceConfig();
            a.dropBeforeStart = true;
            try (var d = dispatch(config)) {
                assertEquals("UNKNOWN", d.start(t, src, dst).get("status"));
                assertEquals(0, a.starts.get());
            }
            try (var d = dispatch(config)) {
                assertEquals("UNKNOWN", d.status(t.id).get("status"));
                assertEquals("STOPPED", d.stop(t.id).get("status"));
                a.dropBeforeStart = false;
                assertEquals("RUNNING", d.start(t, src, dst).get("status"));
                assertEquals(1, a.starts.get());
            }
        }
    }

    @Test
    void pendingMigrationSurvivesLostAdoptionResponseAndMasterRestart() throws Exception {
        try (var a = new FakeWorker("a", 0);
                var b = new FakeWorker("b", 1)) {
            Path config = dir.resolve("nodes.json");
            JSON.writeValue(config.toFile(), List.of(a.config(), b.config()));
            var t = task();
            var src = new DataSourceConfig();
            var dst = new DataSourceConfig();
            try (var d = dispatch(config)) {
                d.start(t, src, dst);
                d.stop(t.id);
                b.failAdopt = true;
                assertEquals("PENDING", d.migrate(t.id, "b", a.fingerprint).get("migrationState"));
                assertTrue(a.sealed);
                assertEquals("a", d.pinnedNode(t.id));
                assertThrows(IllegalStateException.class, () -> d.start(t, src, dst));
                assertThrows(IllegalStateException.class, () -> d.reset(t.id));
            }
            try (var d = dispatch(config)) {
                assertEquals("PENDING", d.status(t.id).get("migrationState"));
                assertEquals("b", d.status(t.id).get("migrationTarget"));
                String reserved = b.attempt;
                b.failAdopt = false;
                assertEquals("STOPPED", d.migrate(t.id, "b", a.fingerprint).get("status"));
                assertEquals(reserved, b.attempt);
                assertEquals("b", d.pinnedNode(t.id));
                assertEquals("RUNNING", d.start(t, src, dst).get("status"));
                assertEquals(1, a.starts.get());
                assertEquals(1, b.starts.get());
            }
        }
    }

    @Test
    void drainingNodeIsExcludedAndMaintenanceSurvivesRestart() throws Exception {
        try (var a = new FakeWorker("a", 1);
                var b = new FakeWorker("b", 0)) {
            Path config = dir.resolve("nodes.json");
            JSON.writeValue(config.toFile(), List.of(a.config(), b.config()));
            var t = task();
            var source = new DataSourceConfig();
            var sink = new DataSourceConfig();
            try (var d = dispatch(config)) {
                assertEquals("UNKNOWN", d.cachedNodes().get(0).status());
                d.list();
                assertTrue(d.cachedNodes().stream().allMatch(v -> "ONLINE".equals(v.status()) && v.lastSeenAt() > 0));
                d.setMaintenance("b", true);
                assertTrue(d.cachedNodes().stream()
                        .filter(v -> v.id().equals("b"))
                        .findFirst()
                        .orElseThrow()
                        .maintenance());
                assertEquals("RUNNING", d.start(t, source, sink).get("status"));
                assertEquals("a", d.pinnedNode(t.id));
                assertEquals(0, b.starts.get());
                d.setMaintenance("a", true);
                assertEquals("STOPPED", d.stop(t.id).get("status"));
                assertThrows(IllegalStateException.class, () -> d.start(t, source, sink));
            }
            try (var d = dispatch(config)) {
                assertTrue(d.maintenance("a"));
                assertTrue(d.maintenance("b"));
                assertThrows(IllegalStateException.class, () -> d.start(t, source, sink));
                d.setMaintenance("a", false);
                assertEquals("RUNNING", d.start(t, source, sink).get("status"));
                assertEquals("a", d.pinnedNode(t.id));
            }
        }
    }

    @Test
    void trustedRegistryReloadDoesNotMoveExistingIdentity() throws Exception {
        try (var a = new FakeWorker("a", 0);
                var b = new FakeWorker("b", 0)) {
            Path config = dir.resolve("nodes.json");
            JSON.writeValue(config.toFile(), List.of(a.config()));
            try (var d = dispatch(config)) {
                JSON.writeValue(config.toFile(), List.of(a.config(), b.config()));
                assertEquals(2, d.reload());
                var t = task();
                t.workerNode = "a";
                assertEquals(
                        "RUNNING",
                        d.start(t, new DataSourceConfig(), new DataSourceConfig())
                                .get("status"));
                JSON.writeValue(config.toFile(), List.of(b.config()));
                assertThrows(IllegalStateException.class, d::reload);
                assertEquals(2, d.cachedNodes().size());
                JSON.writeValue(
                        config.toFile(),
                        List.of(new WorkerDispatch.NodeConfig("a", b.config().url(), "TEST_TOKEN", 2)));
                assertThrows(IllegalStateException.class, d::reload);
                JSON.writeValue(config.toFile(), List.of(a.config(), b.config()));
            }
            try (var d = dispatch(config)) {
                assertEquals("a", d.pinnedNode("task-123"));
            }
        }
    }

    @Test
    void remoteGuardAndExclusiveDirectoryPersist() throws Exception {
        try (var d = dispatch(null)) {
            d.guardRemote("task-x", "flink:8081", "PENDING");
            d.guardRemote("task-x", "flink:8081", "job-id");
            assertThrows(Exception.class, () -> dispatch(null));
            assertFalse(d.clearRemoteIfJob("task-x", "wrong-job"));
        }
        try (var d = dispatch(null)) {
            assertTrue(d.remoteGuarded("task-x"));
            assertEquals("job-id", d.remoteEntry("task-x").attempt());
            assertTrue(d.clearRemoteIfJob("task-x", "job-id"));
            assertFalse(d.remoteGuarded("task-x"));
        }
    }

    @Test
    void endpointAndRoleValidation() {
        assertThrows(IllegalArgumentException.class, () -> WorkerDispatch.validateUri("http://10.0.0.2:8081"));
        assertThrows(
                IllegalArgumentException.class, () -> WorkerDispatch.validateUri("https://user:pass@worker.local"));
        assertDoesNotThrow(() -> WorkerDispatch.validateUri("https://worker.local:18443"));
        var t = task();
        assertThrows(SecurityException.class, () -> TaskRunnerService.authorizeRemoteCluster("OPERATOR", t, null));
        t.remoteFlinkCluster = "flink:8081";
        assertThrows(IllegalArgumentException.class, () -> TaskRunnerService.authorizeRemoteCluster("ADMIN", t, null));
        assertTrue(TaskRunnerService.isActive("UNKNOWN"));
    }
}
