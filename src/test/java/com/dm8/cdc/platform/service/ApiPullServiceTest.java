package com.dm8.cdc.platform.service;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.List;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;

class ApiPullServiceTest {
    @org.junit.jupiter.api.io.TempDir
    java.nio.file.Path directory;

    @Test
    void protectsVersionsInDamengAndSqlServerMergeUpdateClauses() {
        var layout = org.apache.flink.cdc.common.schema.Schema.newBuilder()
                .physicalColumn("id", org.apache.flink.cdc.common.types.DataTypes.BIGINT())
                .physicalColumn("ts", org.apache.flink.cdc.common.types.DataTypes.TIMESTAMP(6))
                .primaryKey(List.of("id"))
                .build();
        var target = new ApiPullService.Target("ds", "ODS", "ORDERS", List.of(), List.of("id"));
        var dm = ApiPullService.versionedUpsert(target, com.dm8.cdc.sink.jdbc.JdbcDialect.of("dameng"), layout, "ts");
        assertTrue(dm.contains("FROM DUAL"));
        assertTrue(dm.contains("WHERE s.\"ts\" > t.\"ts\" WHEN NOT MATCHED"));
        var ms =
                ApiPullService.versionedUpsert(target, com.dm8.cdc.sink.jdbc.JdbcDialect.of("sqlserver"), layout, "ts");
        assertTrue(ms.contains("WITH (HOLDLOCK) AS t"));
        assertTrue(ms.contains("WHEN MATCHED AND s.[ts] > t.[ts] THEN UPDATE SET"));
        assertTrue(ms.endsWith(";"));
    }

    @Test
    void validatesHalfOpenIncrementalWindowAndMicrosecondPrecision() throws Exception {
        var mapper = new ObjectMapper();
        var mode = new ApiPullService.Incremental("/updated", "from", "to", "2026-12-01T00:00:00Z", 10);
        var window = new ApiPullService.Range("2026-12-01T00:00:00Z", "2026-12-01T01:00:00Z");
        ApiPullService.validateWindow(
                mode,
                window,
                List.of(mapper.readTree(
                        """
                {"updated":"2026-12-01T08:00:00+08:00"}
                """)));
        var upper = mapper.readTree("""
                {"updated":"2026-12-01T01:00:00Z"}
                """);
        var tooPrecise =
                mapper.readTree("""
                {"updated":"2026-12-01T00:00:00.123456789Z"}
                """);
        assertThrows(IllegalArgumentException.class, () -> ApiPullService.validateWindow(mode, window, List.of(upper)));
        assertThrows(
                IllegalArgumentException.class, () -> ApiPullService.validateWindow(mode, window, List.of(tooPrecise)));
    }

    @Test
    void honorsBothRetryAfterFormats() {
        var now = java.time.Instant.parse("2026-12-01T00:00:00Z");
        assertEquals(now.plusSeconds(13).toEpochMilli(), ApiPullService.retryAfter("13", now));
        assertEquals(
                now.plusSeconds(30).toEpochMilli(), ApiPullService.retryAfter("Tue, 1 Dec 2026 00:00:30 GMT", now));
        assertEquals(now.plusSeconds(60).toEpochMilli(), ApiPullService.retryAfter("unknown", now));
    }

    @Test
    void protectsTextKeysFromNumericCoercion() throws Exception {
        var mapper = new ObjectMapper();
        var field = new ApiPullService.Field("/id", "id", "TEXT", false);
        assertEquals("001", ApiPullService.bindValue(mapper.readTree("\"001\""), field, true));
        assertThrows(IllegalArgumentException.class, () -> ApiPullService.bindValue(mapper.readTree("1"), field, true));
    }

    @Test
    void persistsSeparatePoolAndConcurrencyLimits() throws Exception {
        var store = new com.dm8.cdc.platform.store.PlatformStore(directory.toFile(), "test-bootstrap-strong-pass");
        try (var pulls = new ApiPullService(directory, store, null)) {
            assertThrows(IllegalArgumentException.class, () -> pulls.updateLimits(new ApiPullService.Limits(2, 3)));
            assertThrows(IllegalArgumentException.class, () -> pulls.updateLimits(new ApiPullService.Limits(9, 2)));
            assertEquals(
                    new ApiPullService.Limits(4, 2),
                    pulls.updateLimits(new ApiPullService.Limits(4, 2)).limits());
        }
        try (var pulls = new ApiPullService(directory, store, null)) {
            assertEquals(new ApiPullService.Limits(4, 2), pulls.poolStatus().limits());
            assertEquals(50, pulls.poolStatus().queueCapacity());
        }
    }

    @Test
    void recognizesLocalhostAndItsIpAsTheSameWriteEndpoint() {
        var named = new com.dm8.cdc.platform.model.PlatformModels.DataSourceConfig();
        named.host = "localhost";
        named.port = 3306;
        var literal = new com.dm8.cdc.platform.model.PlatformModels.DataSourceConfig();
        literal.host = "127.0.0.1";
        literal.port = 3306;
        assertTrue(TaskRunnerService.sameEndpoint(named, literal));
        literal.port = 3307;
        assertFalse(TaskRunnerService.sameEndpoint(named, literal));
    }

    @Test
    void infersAcrossRowsAndKeepsTextIdsAndNullOnlyFields() throws Exception {
        var mapper = new ObjectMapper();
        var one = mapper.readTree(
                """
                {"order_id":"0007","amount":1,"date":"2026-12-01","when":"2026-12-01T01:02:03Z","missing":null}
                """);
        var two = mapper.readTree(
                """
                {"order_id":"0008","amount":1.25,"date":"2026-12-02","detail":{"id":1},"a/b~c":true}
                """);
        var fields = ApiPullService.infer(List.<JsonNode>of(one, two)).stream()
                .collect(Collectors.toMap(ApiPullService.Field::path, Function.identity()));
        assertEquals("TEXT", fields.get("/order_id").kind());
        assertEquals("DECIMAL", fields.get("/amount").kind());
        assertEquals("DATE", fields.get("/date").kind());
        assertEquals("DATETIME", fields.get("/when").kind());
        assertTrue(fields.get("/when").nullable());
        assertEquals("UNKNOWN", fields.get("/missing").kind());
        assertEquals("JSON", fields.get("/detail").kind());
        assertEquals("BOOLEAN", fields.get("/a~1b~0c").kind());
    }
}
