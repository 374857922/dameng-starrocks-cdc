package com.dm8.cdc.platform.service;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.net.URI;
import java.net.http.*;
import java.nio.file.Path;
import java.time.Duration;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class WorkerServerTest {
    @TempDir
    Path dir;

    private static final String TOKEN = "a".repeat(48);
    private static final ObjectMapper JSON = new ObjectMapper();

    HttpResponse<String> post(WorkerServer server, String path, String token, Object body) throws Exception {
        var req = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + server.port() + "/worker/" + path))
                .timeout(Duration.ofSeconds(10))
                .header("Authorization", "Bearer " + token)
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(JSON.writeValueAsString(body)))
                .build();
        return HttpClient.newHttpClient().send(req, HttpResponse.BodyHandlers.ofString());
    }

    @Test
    void blockedControlBodyDoesNotBlockHealth() throws Exception {
        try (var server = new WorkerServer(dir, 0, "test", TOKEN, 2);
                var socket = new java.net.Socket()) {
            server.start();
            socket.connect(new java.net.InetSocketAddress("127.0.0.1", server.port()));
            var out = socket.getOutputStream();
            out.write(("POST /worker/start HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer " + TOKEN
                            + "\r\nContent-Type: application/json\r\nContent-Length: 100\r\n\r\n{")
                    .getBytes(java.nio.charset.StandardCharsets.US_ASCII));
            out.flush();
            Thread.sleep(100);
            assertTimeout(java.time.Duration.ofSeconds(3), () -> {
                assertEquals(
                        200, post(server, "health", TOKEN, java.util.Map.of()).statusCode());
            });
        }
    }

    @Test
    void cancelLostStartConsumesAttemptAndRejectsDelayedPredecessor() throws Exception {
        String attempt = UUID.randomUUID().toString(), next = UUID.randomUUID().toString();
        try (var server = new WorkerServer(dir, 0, "test", TOKEN, 2)) {
            server.start();
            var cancel = new WorkerDispatch.CancelStartRequest("lost", attempt, null);
            assertEquals(200, post(server, "cancel-start", TOKEN, cancel).statusCode());
            var delayed =
                    post(server, "start", TOKEN, new WorkerDispatch.StartRequest("lost", attempt, null, null, null));
            assertEquals(200, delayed.statusCode());
            assertEquals("STOPPED", JSON.readTree(delayed.body()).get("status").asText());
            assertEquals(
                    200,
                    post(
                                    server,
                                    "start",
                                    TOKEN,
                                    new WorkerDispatch.StartRequest("lost", next, null, null, null, attempt))
                            .statusCode());
            assertEquals(409, post(server, "cancel-start", TOKEN, cancel).statusCode());
            assertEquals(
                    409,
                    post(server, "start", TOKEN, new WorkerDispatch.StartRequest("lost", attempt, null, null, null))
                            .statusCode());
        }
    }

    @Test
    void actualWorkerEndpointRequiresTokenAndPersistsAttempt() throws Exception {
        String attempt = UUID.randomUUID().toString();
        var req = new WorkerDispatch.StartRequest("task-1", attempt, null, null, null);
        try (var server = new WorkerServer(dir, 0, "test", TOKEN, 2)) {
            server.start();
            assertEquals(
                    401, post(server, "health", "wrong", java.util.Map.of()).statusCode());
            var health = post(server, "health", TOKEN, java.util.Map.of());
            assertEquals(200, health.statusCode());
            assertEquals("test", JSON.readTree(health.body()).get("nodeId").asText());
            var metrics = JSON.readTree(health.body()).get("metrics");
            assertTrue(metrics.get("processors").asInt() > 0);
            assertTrue(metrics.get("heapUsed").asLong() >= 0);
            if (metrics.has("diskTotal")) assertTrue(metrics.get("diskTotal").asLong() > 0);
            var started = post(server, "start", TOKEN, req);
            assertEquals(200, started.statusCode());
            assertEquals("FAILED", JSON.readTree(started.body()).get("status").asText());
            assertEquals(
                    409,
                    post(
                                    server,
                                    "status",
                                    TOKEN,
                                    new WorkerDispatch.TaskRequest(
                                            "task-1", UUID.randomUUID().toString()))
                            .statusCode());
        }
        try (var server = new WorkerServer(dir, 0, "test", TOKEN, 2)) {
            server.start();
            var status = post(server, "status", TOKEN, new WorkerDispatch.TaskRequest("task-1", attempt));
            assertEquals(200, status.statusCode());
            assertEquals("STOPPED", JSON.readTree(status.body()).get("status").asText());
            String next = UUID.randomUUID().toString();
            assertEquals(
                    409,
                    post(server, "start", TOKEN, new WorkerDispatch.StartRequest("task-1", next, null, null, null))
                            .statusCode());
            assertEquals(
                    200,
                    post(
                                    server,
                                    "start",
                                    TOKEN,
                                    new WorkerDispatch.StartRequest("task-1", next, null, null, null, attempt))
                            .statusCode());
            assertEquals(409, post(server, "start", TOKEN, req).statusCode());
        }
    }
}
