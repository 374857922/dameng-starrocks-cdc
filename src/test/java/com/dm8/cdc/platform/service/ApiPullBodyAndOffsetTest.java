package com.dm8.cdc.platform.service;

import static org.junit.jupiter.api.Assertions.*;

import com.dm8.cdc.platform.store.PlatformStore;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ApiPullBodyAndOffsetTest {

    @Test
    void injectsPaginationAndIncrementalParamsIntoPostJsonBody() throws Exception {
        Map<String, Object> injected = new LinkedHashMap<>();
        injected.put("offset", 100);
        injected.put("startTime", "2026-12-01T00:00:00Z");
        injected.put("endTime", "2026-12-02T00:00:00Z");

        String out = ApiPullService.buildPostBodyWithParams("{\"dept\":\"gov\",\"pageSize\":100}", injected);
        var node = new ObjectMapper().readTree(out);
        assertEquals("gov", node.path("dept").asText());
        assertEquals(100, node.path("pageSize").asInt());
        assertEquals(100, node.path("offset").asInt());
        assertEquals("2026-12-01T00:00:00Z", node.path("startTime").asText());
        assertEquals("2026-12-02T00:00:00Z", node.path("endTime").asText());

        assertThrows(IllegalArgumentException.class, () -> ApiPullService.buildPostBodyWithParams("[1,2,3]", injected));
    }

    @Test
    void previewSupportsPostBodyOffsetAndRetriesTransient503(@TempDir Path dir) throws Exception {
        AtomicInteger calls = new AtomicInteger();
        AtomicReference<String> receivedBody = new AtomicReference<>();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/gov/records", ex -> {
            byte[] req = ex.getRequestBody().readAllBytes();
            receivedBody.set(new String(req, StandardCharsets.UTF_8));
            if (calls.incrementAndGet() == 1) {
                ex.sendResponseHeaders(503, -1);
                ex.close();
                return;
            }
            byte[] resp = "{\"data\":{\"items\":[{\"id\":101,\"name\":\"政务事项A\"}]}}".getBytes(StandardCharsets.UTF_8);
            ex.getResponseHeaders().set("Content-Type", "application/json");
            ex.sendResponseHeaders(200, resp.length);
            ex.getResponseBody().write(resp);
            ex.close();
        });
        server.start();
        try {
            int port = server.getAddress().getPort();
            String origin = "http://127.0.0.1:" + port;
            PlatformStore store = new PlatformStore(dir.toFile(), "StrongGovPass@2026");
            TaskRunnerService runner =
                    new TaskRunnerService(store, new DiagnosticService(), dir.resolve("checkpoints"));
            try (ApiPullService svc = new ApiPullService(dir, store, runner, origin)) {
                var src = new ApiPullService.Source(
                        origin + "/gov/records",
                        "POST",
                        "{\"dept\":\"gov\"}",
                        "NONE",
                        null,
                        null,
                        null,
                        null,
                        null,
                        "/data/items",
                        "OFFSET",
                        "offset",
                        null,
                        "BODY");
                var preview = svc.preview(src);
                assertEquals(2, calls.get());
                assertEquals(1, preview.count());
                var bodyJson = new ObjectMapper().readTree(receivedBody.get());
                assertEquals("gov", bodyJson.path("dept").asText());
                assertEquals(0, bodyJson.path("offset").asInt());

                // GET + BODY must be rejected
                var invalidGet = new ApiPullService.Source(
                        origin + "/gov/records",
                        "GET",
                        null,
                        "NONE",
                        null,
                        null,
                        null,
                        null,
                        null,
                        "/data/items",
                        "OFFSET",
                        "offset",
                        null,
                        "BODY");
                assertThrows(IllegalArgumentException.class, () -> svc.preview(invalidGet));
            }
        } finally {
            server.stop(0);
        }
    }
}
