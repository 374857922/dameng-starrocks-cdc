package com.dm8.cdc.platform.service;

import static org.junit.jupiter.api.Assertions.*;

import com.dm8.cdc.platform.model.PlatformModels.*;
import com.dm8.cdc.platform.store.PlatformStore;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.file.*;
import java.util.*;
import org.apache.flink.configuration.Configuration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class WorkerMigrationTest {
    @TempDir
    Path dir;

    private static final String TOKEN = "a".repeat(48);
    private static final String ID = "shared-fixture-001";

    private static DataSourceConfig endpoint(String id) {
        var d = new DataSourceConfig();
        d.id = id;
        d.name = id;
        d.type = "postgres";
        d.host = "127.0.0.1";
        d.port = 5432;
        d.databaseName = "fixture";
        d.username = "fixture";
        d.password = "fixture";
        return d;
    }

    @Test
    void actualHttpTransferSealsOldWorkerAndProtectsCheckpointFloor() throws Exception {
        var root = Files.createDirectory(dir.resolve("shared"));
        Files.writeString(root.resolve(SharedCheckpointStorage.ROOT_MARKER), ID);
        var storage = new SharedCheckpointStorage(root.toUri().toString(), ID, new Configuration());
        var sourceDir = dir.resolve("a");
        var targetDir = dir.resolve("b");
        var store = new PlatformStore(sourceDir.toFile(), "fixture-admin-password");
        var src = endpoint("source");
        var sink = endpoint("sink");
        store.saveDataSource(src);
        store.saveDataSource(sink);
        var task = new SyncTaskConfig();
        task.id = "task-transfer";
        task.name = "fixture";
        task.sourceId = src.id;
        task.sinkId = sink.id;
        task.tables = List.of("public.fixture");
        task.targetDatabase = "public";
        task.postgresFencing = true;
        task.schemaChangeEnabled = false;
        task.autoCreateTable = false;
        store.saveTask(task);
        String fingerprint = TaskRunnerService.positionFingerprint(task, src, sink);
        Path sourcePosition = sourceDir.resolve("checkpoints").resolve(task.id);
        storage.prepare(new Configuration(), task.id, sourcePosition, fingerprint);
        Path job = Files.createDirectories(root.resolve(ID).resolve(task.id).resolve("a".repeat(32)));
        var old = Files.createDirectories(job.resolve("chk-1")).resolve("_metadata");
        Files.writeString(old, "old");
        Files.setLastModifiedTime(old, java.nio.file.attribute.FileTime.fromMillis(1000));
        var latest = Files.createDirectories(job.resolve("chk-2")).resolve("_metadata");
        Files.writeString(latest, "latest");
        Files.setLastModifiedTime(latest, java.nio.file.attribute.FileTime.fromMillis(2000));
        String attempt = UUID.randomUUID().toString();
        try (var ledger = new NodeLedger(sourceDir.resolve("worker-executions.json"))) {
            ledger.put(task.id, new NodeLedger.Entry("a", attempt));
        }
        var masterFile = dir.resolve("master.json");
        var config = dir.resolve("nodes.json");
        try (var ledger = new NodeLedger(masterFile)) {
            ledger.put(task.id, new NodeLedger.Entry("a", attempt));
        }
        try (var a = new WorkerServer(sourceDir, 0, "a", TOKEN, 2, storage);
                var b = new WorkerServer(targetDir, 0, "b", TOKEN, 2, storage)) {
            a.start();
            b.start();
            new ObjectMapper()
                    .writeValue(
                            config.toFile(),
                            List.of(
                                    new WorkerDispatch.NodeConfig("a", "http://127.0.0.1:" + a.port(), "TOKEN", 2),
                                    new WorkerDispatch.NodeConfig("b", "http://127.0.0.1:" + b.port(), "TOKEN", 2)));
            try (var master = new WorkerDispatch(masterFile, config, k -> TOKEN)) {
                assertEquals(
                        "STOPPED", master.migrate(task.id, "b", fingerprint).get("status"));
                assertEquals("b", master.pinnedNode(task.id));
                assertEquals("STOPPED", master.status(task.id).get("status"));
                assertThrows(java.io.IOException.class, () -> master.migrate(task.id, "a", fingerprint));
                assertEquals("STOPPED", master.status(task.id).get("status"));
            }
            var request =
                    new WorkerDispatch.StartRequest(task.id, UUID.randomUUID().toString(), null, null, null, attempt);
            var http = java.net.http.HttpClient.newHttpClient();
            var req = java.net.http.HttpRequest.newBuilder(
                            java.net.URI.create("http://127.0.0.1:" + a.port() + "/worker/start"))
                    .header("Authorization", "Bearer " + TOKEN)
                    .header("Content-Type", "application/json")
                    .POST(java.net.http.HttpRequest.BodyPublishers.ofString(
                            new ObjectMapper().writeValueAsString(request)))
                    .build();
            assertEquals(
                    409,
                    http.send(req, java.net.http.HttpResponse.BodyHandlers.discarding())
                            .statusCode());
            var targetPosition = targetDir.resolve("checkpoints").resolve(task.id);
            assertEquals(
                    2,
                    storage.prepare(new Configuration(), task.id, targetPosition, fingerprint)
                            .orElseThrow()
                            .id());
            Files.delete(latest);
            assertThrows(
                    java.io.IOException.class,
                    () -> storage.prepare(new Configuration(), task.id, targetPosition, fingerprint));
        }
        try (var ledger = new NodeLedger(sourceDir.resolve("worker-executions.json"))) {
            assertNotNull(ledger.get("sealed:" + task.id));
        }
        try (var master = new NodeLedger(masterFile)) {
            assertEquals("b", master.get(task.id).node());
        }
    }
}
