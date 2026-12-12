package com.dm8.cdc.platform.service;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.net.URI;
import java.sql.SQLException;
import java.sql.Timestamp;
import org.junit.jupiter.api.Test;

class StarRocksResyncLoadTest {
    @Test
    void confirmsOnlyCompleteSuccessfulReceiptAndPreservesMicroseconds() throws Exception {
        var mapper = new ObjectMapper();
        var receipt = mapper.createObjectNode()
                .put("Status", "Success")
                .put("NumberTotalRows", 7)
                .put("NumberLoadedRows", 7)
                .put("NumberFilteredRows", 0)
                .put("NumberUnselectedRows", 0);
        assertTrue(StarRocksResyncLoad.confirmed(receipt, 7));
        assertFalse(StarRocksResyncLoad.confirmed(receipt, 8));
        receipt.put("NumberFilteredRows", 1);
        assertFalse(StarRocksResyncLoad.confirmed(receipt, 7));
        receipt.put("NumberFilteredRows", 0).put("Status", "Publish Timeout");
        assertFalse(StarRocksResyncLoad.confirmed(receipt, 7));
        assertEquals(
                "2026-11-30 12:00:00.123456",
                StarRocksResyncLoad.value(Timestamp.valueOf("2026-11-30 12:00:00.123456")));
        assertThrows(IllegalArgumentException.class, () -> StarRocksResyncLoad.value(new byte[] {1}));
    }

    @Test
    void realHttpReceiptRejectsPartialLoadAndReturnsLabel() throws Exception {
        var server = com.sun.net.httpserver.HttpServer.create(new java.net.InetSocketAddress("127.0.0.1", 0), 0);
        var rows = new java.util.concurrent.atomic.AtomicInteger();
        var partial = new java.util.concurrent.atomic.AtomicBoolean(false);
        var label = new java.util.concurrent.atomic.AtomicReference<String>();
        server.createContext("/api/batch_test/orders/_stream_load", exchange -> {
            try {
                var body = new ObjectMapper().readTree(exchange.getRequestBody());
                rows.set(body.size());
                label.set(exchange.getRequestHeaders().getFirst("label"));
                byte[] receipt = new ObjectMapper()
                        .createObjectNode()
                        .put("Status", "Success")
                        .put("NumberTotalRows", rows.get())
                        .put("NumberLoadedRows", partial.get() ? rows.get() - 1 : rows.get())
                        .put("NumberFilteredRows", partial.get() ? 1 : 0)
                        .put("NumberUnselectedRows", 0)
                        .toString()
                        .getBytes(java.nio.charset.StandardCharsets.UTF_8);
                exchange.sendResponseHeaders(200, receipt.length);
                try (var out = exchange.getResponseBody()) {
                    out.write(receipt);
                }
            } finally {
                exchange.close();
            }
        });
        server.start();
        try {
            var ds = new com.dm8.cdc.platform.model.PlatformModels.DataSourceConfig();
            ds.host = "127.0.0.1";
            ds.loadUrl = "http://127.0.0.1:" + server.getAddress().getPort();
            ds.username = "tester";
            ds.password = "test-only";
            var loader = new StarRocksResyncLoad(ds, "batch_test.orders");
            java.util.List<java.util.Map<String, Object>> payload =
                    java.util.List.of(java.util.Map.of("id", 1), java.util.Map.of("id", 2));
            loader.write(payload);
            assertEquals(2, rows.get());
            partial.set(true);
            var error = assertThrows(StarRocksResyncLoad.LoadFailure.class, () -> loader.write(payload));
            assertEquals(label.get(), error.label());
            assertTrue(error.label().matches("dsp_resync_[0-9a-f]{32}"));
        } finally {
            server.stop(0);
        }
    }

    @Test
    void neverForwardsCredentialsToDifferentHostSchemeOrApiPath() throws Exception {
        var endpoint = URI.create("https://fe.example:8030/api/db/orders/_stream_load");
        var redirect = "https://fe.example:8040/api/db/orders/_stream_load";
        assertEquals(URI.create(redirect), StarRocksResyncLoad.safeRedirect(endpoint, redirect));
        assertThrows(
                SQLException.class,
                () -> StarRocksResyncLoad.safeRedirect(endpoint, redirect.replace("fe.example", "other.example")));
        assertThrows(
                SQLException.class,
                () -> StarRocksResyncLoad.safeRedirect(endpoint, redirect.replace("https", "http")));
        assertThrows(
                SQLException.class,
                () -> StarRocksResyncLoad.safeRedirect(endpoint, redirect.replace("/orders/", "/products/")));
    }
}
