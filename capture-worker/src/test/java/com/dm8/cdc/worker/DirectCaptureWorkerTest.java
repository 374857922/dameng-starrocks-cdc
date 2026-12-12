package com.dm8.cdc.worker;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.BufferedReader;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.StringReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class DirectCaptureWorkerTest {
    @TempDir
    Path work;

    private static String record(String table, String type, String previous) {
        String change = type == null
                ? ""
                : ",\"tableChanges\":[{\"type\":\"" + type + "\",\"id\":\"\\\"DB\\\".\\\"APP\\\".\\\""
                        + table + "\\\"\""
                        + (previous == null
                                ? ""
                                : ",\"previousId\":\"\\\"DB\\\".\\\"APP\\\".\\\"" + previous + "\\\"\"")
                        + ",\"table\":{\"comment\":\"订单 \\\"" + table + "\\\"\"}}]";
        return "{\"source\":{\"server\":\"dm\"},\"position\":{\"scn\":1},\"ddl\":\"" + table + "\"" + change + "}";
    }

    @Test
    void historyKeepsOnlyTheLatestStructureRecordPerTable() throws IOException {
        String a1 = record("A", "CREATE", null);
        String b1 = record("B", "CREATE", null);
        String ddlOnly = record("C", null, null);
        String a2 = record("A", "ALTER", null);
        // A re-snapshot after a mid-snapshot restore appends a full duplicate set.
        String a3 = record("A", "CREATE", null);
        String b2 = record("B", "CREATE", null);
        String history = String.join("\n", a1, b1, ddlOnly, a2, a3, b2) + "\n";
        assertEquals(String.join("\n", ddlOnly, a3, b2) + "\n", SchemaHistoryState.compactLines(history, 1L << 20));
    }

    @Test
    void historyKeepsARenameUntilBothOfItsTablesAreRedefined() throws IOException {
        String created = record("OLD", "CREATE", null);
        String renamed = record("NEW", "ALTER", "OLD");
        String recreated = record("OLD", "CREATE", null);
        assertEquals(
                renamed + "\n" + recreated + "\n",
                SchemaHistoryState.compactLines(String.join("\n", created, renamed, recreated), 1L << 20));
        String dropped = record("NEW", "DROP", null);
        assertEquals(
                recreated + "\n" + dropped + "\n",
                SchemaHistoryState.compactLines(String.join("\n", created, renamed, recreated, dropped), 1L << 20));
    }

    @Test
    void historyLimitCountsEscapedUtf8BytesAsStoredInTheSplit() throws IOException {
        String history = record("A", "CREATE", null) + "\n" + record("B", "CREATE", null) + "\n";
        long stored = new ObjectMapper().writeValueAsBytes(history).length;
        assertEquals(history, SchemaHistoryState.compactLines(history, stored));
        var error = assertThrows(IOException.class, () -> SchemaHistoryState.compactLines(history, stored - 1));
        assertTrue(error.getMessage().contains(String.valueOf(stored - 1)), error.getMessage());
        assertTrue(error.getMessage().contains("CDC_DM_DEBEZIUM_SCHEMA_HISTORY_MAX_BYTES"), error.getMessage());

        assertEquals(2L * 1024 * 1024, SchemaHistoryState.limit(null));
        assertEquals(4096L, SchemaHistoryState.limit(" 4096 "));
        assertThrows(IllegalArgumentException.class, () -> SchemaHistoryState.limit("0"));
        assertThrows(IllegalArgumentException.class, () -> SchemaHistoryState.limit("2MiB"));
    }

    @Test
    void controlPipeEndsTheWorkerOnEofAndQueuesOnlyKingbaseReplies() {
        assertTrue(DirectCaptureWorker.drainControl(reader(""), null).contains("closed"));
        assertTrue(
                DirectCaptureWorker.drainControl(reader("checkpoint 1\n"), null).contains("unexpected"));

        BlockingQueue<String> replies = new ArrayBlockingQueue<>(16);
        assertTrue(DirectCaptureWorker.drainControl(reader("checkpoint 1\ncheckpoint 2\n"), replies)
                .contains("closed"));
        assertEquals(List.of("checkpoint 1", "checkpoint 2"), new ArrayList<>(replies));
        assertTrue(DirectCaptureWorker.drainControl(reader("x\n".repeat(17)), new ArrayBlockingQueue<>(16))
                .contains("too many"));
    }

    @Test
    void kingbaseHeartbeatCannotReplaceRealRecoveryOffsetOrEnterCommitWindow() {
        var partition = java.util.Map.of("server", "kb");
        var heartbeatSchema = org.apache.kafka.connect.data.SchemaBuilder.struct()
                .name("io.debezium.connector.common.Heartbeat")
                .field("ts_ms", org.apache.kafka.connect.data.Schema.INT64_SCHEMA)
                .build();
        var heartbeat = new org.apache.kafka.connect.source.SourceRecord(
                partition,
                java.util.Map.of("lsn", 200L, "lsn_commit", 200L),
                "__debezium-heartbeat.kb",
                heartbeatSchema,
                new org.apache.kafka.connect.data.Struct(heartbeatSchema).put("ts_ms", 1L));
        var real = new org.apache.kafka.connect.source.SourceRecord(
                partition,
                java.util.Map.of("lsn", 100L),
                "kb.public.orders",
                org.apache.kafka.connect.data.Schema.STRING_SCHEMA,
                "row");
        io.debezium.engine.RecordChangeEvent<org.apache.kafka.connect.source.SourceRecord> h = () -> heartbeat;
        io.debezium.engine.RecordChangeEvent<org.apache.kafka.connect.source.SourceRecord> r = () -> real;
        assertEquals(List.of(), DirectCaptureWorker.kingbaseDataEvents(List.of(h, h)));
        assertEquals(List.of(r), DirectCaptureWorker.kingbaseDataEvents(List.of(h, r, h)));
        assertEquals(
                100L,
                DirectCaptureWorker.kingbaseDataEvents(List.of(r, h))
                        .get(0)
                        .record()
                        .sourceOffset()
                        .get("lsn"));
        var unchanged = List.of(r);
        assertSame(unchanged, DirectCaptureWorker.kingbaseDataEvents(unchanged));
    }

    @Test
    void failedWorkerExitsAndDeletesItsCredentials() throws Exception {
        Path config = Files.writeString(
                work.resolve("connector.properties"),
                """
                name=test
                database.password=secret
                database.history.file.filename=%s
                capture.connector.jar=%s
                capture.connector=unsupported
                """
                        .formatted(slashes(work.resolve("history.jsonl")), slashes(work.resolve("missing.jar"))));
        String java = ProcessHandle.current().info().command().orElseThrow();
        Process worker = new ProcessBuilder(
                        java,
                        "-cp",
                        System.getProperty("java.class.path"),
                        DirectCaptureWorker.class.getName(),
                        config.toString())
                .redirectErrorStream(true)
                .start();
        var output = new ByteArrayOutputStream();
        worker.getInputStream().transferTo(output);
        assertTrue(worker.waitFor(60, TimeUnit.SECONDS), "worker must not linger after a failure");
        assertEquals(1, worker.exitValue(), output.toString(StandardCharsets.UTF_8));
        assertTrue(output.toString(StandardCharsets.UTF_8).contains("Unsupported direct Debezium connector"));
        assertFalse(Files.exists(config), "the password file is deleted once loaded");
    }

    private static BufferedReader reader(String text) {
        return new BufferedReader(new StringReader(text));
    }

    private static String slashes(Path path) {
        return path.toString().replace("\\", "/");
    }
}
