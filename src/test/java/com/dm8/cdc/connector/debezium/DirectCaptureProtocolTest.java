package com.dm8.cdc.connector.debezium;

import static org.junit.jupiter.api.Assertions.*;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.StringReader;
import java.io.StringWriter;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.time.Instant;
import java.util.Map;
import org.apache.flink.api.connector.source.SourceReaderContext;
import org.apache.flink.metrics.groups.SourceReaderMetricGroup;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class DirectCaptureProtocolTest {
    private static final String EVENTS =
            """
            {"type":"event","batch":1,"destination":"dm.APP.ORDERS","key":null,"value":"{}"}
            {"type":"batch-end","batch":1,"sourcePartition":{"server":"dm"},"sourceOffset":{"scn":9223372036854775808},"schemaHistory":"history-record"}
            """;

    @Test
    void diagnosticCheckpointAbortsAreDeduplicatedAndResetBySuccess() {
        var progress = new CaptureProgress("diagnostic-fixture");
        progress.started();
        try {
            progress.aborted(4);
            progress.aborted(4);
            progress.aborted(5);
            assertEquals(2, CaptureProgress.activityForJob("diagnostic-fixture").consecutiveAborts());
            progress.completed(6);
            progress.aborted(5);
            var state = CaptureProgress.activityForJob("diagnostic-fixture");
            assertEquals(6L, state.completedCheckpointId());
            assertTrue(state.completedCheckpointAt() > 0);
            assertEquals(0, state.consecutiveAborts());
            assertEquals(0, state.lastEventAt());
            progress.record("app.orders");
            assertTrue(CaptureProgress.activityForJob("diagnostic-fixture").lastEventAt() > 0);
            progress.phase(CaptureProgress.Phase.STREAMING);
            progress.record("app.customers");
            var table = CaptureProgress.tablesForJob("diagnostic-fixture").get("app.customers");
            assertTrue(table.lastEventAt() > 0);
            assertEquals(CaptureProgress.Phase.STREAMING, table.lastEventPhase());
        } finally {
            progress.closed();
        }
    }

    private static String batch(long id, long scn, boolean withEvent, String history) {
        String event = withEvent
                ? "{\"type\":\"event\",\"batch\":" + id
                        + ",\"destination\":\"dm.APP.ORDERS\",\"key\":null,\"value\":\"{}\"}\n"
                : "";
        return event + "{\"type\":\"batch-end\",\"batch\":" + id
                + ",\"sourcePartition\":{\"server\":\"dm\"},\"sourceOffset\":{\"scn\":" + scn + "}"
                + (history == null ? "" : ",\"schemaHistory\":\"" + history + "\"") + "}\n";
    }

    private static String snapshotBatch(long id, long scn, String history) {
        return batch(id, scn, true, history).replace("\"scn\":" + scn, "\"scn\":" + scn + ",\"snapshot\":true");
    }

    private static DirectCaptureProtocol protocol(String input, StringWriter replies, boolean acknowledge) {
        return new DirectCaptureProtocol(new BufferedReader(new StringReader(input)), replies, acknowledge);
    }

    @Test
    void splitRoundTripsOffsetHistoryAndProjectionTogether() throws IOException {
        var source = new DirectDamengSource(java.util.Map.of("name", "test"), java.util.Map.of(), null);
        var split = new DirectDamengSource.Split(
                "identity",
                new DirectCaptureProtocol.Position("{\"server\":\"test\"}", "{\"scn\":123}", "schema history\n"),
                "{\"version\":1}");
        var serializer = source.getSplitSerializer();
        assertEquals(split, serializer.deserialize(serializer.getVersion(), serializer.serialize(split)));
        var fresh = new DirectDamengSource.Split("identity", null, null);
        assertEquals(fresh, serializer.deserialize(serializer.getVersion(), serializer.serialize(fresh)));
        assertThrows(IOException.class, () -> serializer.deserialize(1, serializer.serialize(split)));
    }

    @Test
    void legacyPositionedCheckpointRestoresSplitProjectionAndAssignedEnumerator() throws IOException {
        var source = new DirectDamengSource(Map.of("snapshot.mode", "schema_only"), Map.of(), null);
        var bytes =
                """
                {"splitId":"identity","position":{"partitionJson":"{\\"server\\":\\"test\\"}",
                  "offsetJson":"{\\"scn\\":123}","schemaHistory":"schema history"},"projection":"projection state"}
                """
                        .getBytes(StandardCharsets.UTF_8);
        var split = new DirectDamengSource.Split(
                "identity",
                new DirectCaptureProtocol.Position("{\"server\":\"test\"}", "{\"scn\":123}", "schema history"),
                "projection state");
        assertEquals(split, source.getSplitSerializer().deserialize(2, bytes));
        var assignments = source.getEnumeratorCheckpointSerializer();
        assertEquals(new DirectDamengSource.Assignment(split), assignments.deserialize(2, bytes));
        assertNull(assignments.deserialize(2, new byte[0]).pending());
    }

    @Test
    void legacyOffsetlessCheckpointRestoresOnlyForInitialMode() throws IOException {
        var bytes = """
                {"splitId":"identity","position":null,"projection":null}
                """
                .getBytes(StandardCharsets.UTF_8);
        var initial = new DirectDamengSource(Map.of("snapshot.mode", "initial"), Map.of(), null);
        var latest = new DirectDamengSource(Map.of("snapshot.mode", "schema_only"), Map.of(), null);
        var split = new DirectDamengSource.Split("identity", null, null);
        assertEquals(split, initial.getSplitSerializer().deserialize(2, bytes));
        assertEquals(
                new DirectDamengSource.Assignment(split),
                initial.getEnumeratorCheckpointSerializer().deserialize(2, bytes));
        assertTrue(assertThrows(
                        IOException.class, () -> latest.getSplitSerializer().deserialize(2, bytes))
                .getMessage()
                .contains("no source position"));
        assertThrows(IOException.class, () -> latest.getEnumeratorCheckpointSerializer()
                .deserialize(2, bytes));
    }

    @Test
    void latestOffsetFreshAssignmentIsUsableButOffsetlessEnumeratorCheckpointCannotRestore() throws Exception {
        var latest = new DirectDamengSource(Map.of("snapshot.mode", "schema_only"), Map.of(), null);
        var fresh = new DirectDamengSource.Split(latest.identity(), null, null);
        var splits = latest.getSplitSerializer();
        assertEquals(fresh, splits.deserialize(splits.getVersion(), splits.serialize(fresh)));

        var enumerator = latest.createEnumerator(null);
        var assignments = latest.getEnumeratorCheckpointSerializer();
        byte[] bytes = assignments.serialize(enumerator.snapshotState(1));
        assertTrue(assertThrows(IOException.class, () -> assignments.deserialize(assignments.getVersion(), bytes))
                .getMessage()
                .contains("no source position"));
        var initial = new DirectDamengSource(Map.of("snapshot.mode", "initial"), Map.of(), null);
        var initialAssignments = initial.getEnumeratorCheckpointSerializer();
        assertThrows(IOException.class, () -> initialAssignments.deserialize(assignments.getVersion(), bytes));
    }

    @Test
    void latestOffsetReaderCheckpointWithoutConnectorPositionCannotRestore() throws Exception {
        var source = new DirectDamengSource(Map.of("snapshot.mode", "schema_only"), Map.of(), null);
        var metrics = (SourceReaderMetricGroup) Proxy.newProxyInstance(
                getClass().getClassLoader(),
                new Class<?>[] {SourceReaderMetricGroup.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "getAllVariables" -> Map.of();
                    case "gauge" -> args[1];
                    default -> throw new UnsupportedOperationException(method.getName());
                });
        var context = (SourceReaderContext) Proxy.newProxyInstance(
                getClass().getClassLoader(), new Class<?>[] {SourceReaderContext.class}, (proxy, method, args) -> {
                    if (method.getName().equals("metricGroup")) return metrics;
                    throw new UnsupportedOperationException(method.getName());
                });
        try (var reader = source.createReader(context)) {
            reader.addSplits(java.util.List.of(new DirectDamengSource.Split(source.identity(), null, null)));
            var split = reader.snapshotState(1).get(0);
            var serializer = source.getSplitSerializer();
            byte[] bytes = serializer.serialize(split);
            assertThrows(IOException.class, () -> serializer.deserialize(serializer.getVersion(), bytes));
            try (var restored = source.createReader(context)) {
                assertThrows(IllegalStateException.class, () -> restored.addSplits(java.util.List.of(split)));
            }
        }
    }

    @Test
    void rejectsOversizedOrUnterminatedFrameBeforeDelivery() {
        var oversized = protocol(EVENTS, new StringWriter(), true);
        assertThrows(IOException.class, () -> oversized.read(10));
        String partial = EVENTS.substring(0, EVENTS.indexOf('\n'));
        var truncated = protocol(partial, new StringWriter(), true);
        assertThrows(IOException.class, truncated::read);
    }

    @Test
    void rawJsonFramesPreserveExactDecimalsUnicodeAndRejectMissingOrDuplicateFields() throws IOException {
        String input =
                """
                {"type":"event-json","batch":1,"destination":"kb.public.t","key":{"payload":{"id":1}},"value":{"payload":{"n":1234567890.123456789,"s":"中文"}}}
                """;
        var p = protocol(input, new StringWriter(), true);
        var c = assertInstanceOf(DirectCaptureProtocol.Change.class, p.read());
        assertNull(c.value());
        assertEquals(1, c.keyJson().path("payload").path("id").asInt());
        assertEquals(
                new java.math.BigDecimal("1234567890.123456789"),
                c.valueJson().path("payload").path("n").decimalValue());
        assertEquals("中文", c.valueJson().path("payload").path("s").asText());
        assertThrows(IOException.class, () -> protocol(
                        input.replace(",\"key\":{\"payload\":{\"id\":1}}", ""), new StringWriter(), true)
                .read());
        assertThrows(IOException.class, () -> protocol(
                        input.replace("\"id\":1", "\"id\":1,\"id\":2"), new StringWriter(), true)
                .read());
        p.markDelivered(c);
        assertNull(p.snapshot(1));
    }

    @Test
    void bufferedFramesPreserveBoundariesUtf8AndRejectTruncatedLargeFrame() throws IOException {
        String big = "{\"type\":\"event\",\"batch\":1,\"destination\":\"test\",\"key\":null,\"value\":\""
                + "中😀".repeat(5000) + "\"}";
        String end = batch(1, 10, false, "h");
        var p = protocol(big + "\n" + end, new StringWriter(), false);
        var wire = p.read(big.length());
        assertEquals(big.getBytes(java.nio.charset.StandardCharsets.UTF_8).length + 1, wire.bytes());
        assertEquals("中😀".repeat(5000), ((DirectCaptureProtocol.Change) wire.frame()).value());
        assertInstanceOf(DirectCaptureProtocol.BatchEnd.class, p.read());
        assertThrows(IOException.class, p::read);
        assertThrows(IOException.class, () -> protocol(big + "\n", new StringWriter(), false)
                .read(big.length() - 1));
        assertThrows(IOException.class, () -> protocol(big, new StringWriter(), false)
                .read(big.length()));
    }

    @Test
    void kingbaseAcknowledgesOnlyTheCompletedCheckpointContainingBatchEnd() throws IOException {
        var replies = new StringWriter();
        var protocol = protocol(EVENTS, replies, true);
        protocol.markDelivered(protocol.read());
        assertNull(protocol.snapshot(1));
        protocol.markDelivered(protocol.read());
        protocol.notifyCompleted(1);
        assertEquals("", replies.toString());

        protocol.snapshot(2);
        protocol.notifyAborted(2);
        protocol.notifyCompleted(2);
        assertEquals("", replies.toString());

        assertEquals("{\"scn\":9223372036854775808}", protocol.snapshot(3).offsetJson());
        assertEquals("history-record", protocol.snapshot(4).schemaHistory());
        protocol.notifyCompleted(3);
        protocol.notifyCompleted(4);
        assertEquals("checkpoint 1\n", replies.toString());
    }

    @Test
    void kingbasePipelinesBatchesAndAcknowledgesOnlyTheCheckpointPrefix() throws IOException {
        var replies = new StringWriter();
        var p = protocol(batch(1, 10, true, "h") + batch(2, 20, true, null) + batch(3, 30, true, null), replies, true);
        p.markDelivered(p.read());
        p.markDelivered(p.read());
        p.snapshot(7);
        p.markDelivered(p.read());
        p.markDelivered(p.read());
        p.snapshot(8);
        p.markDelivered(p.read()); // batch 3 still open
        p.snapshot(9);
        assertTrue(p.notifyCompleted(7));
        assertEquals("checkpoint 1\n", replies.toString());
        p.notifyAborted(8);
        assertTrue(p.notifyCompleted(9));
        assertEquals("checkpoint 1\ncheckpoint 2\n", replies.toString());
        assertFalse(p.notifyCompleted(8));
        p.markDelivered(p.read());
        p.snapshot(10);
        p.snapshot(11);
        assertTrue(p.notifyCompleted(11));
        assertFalse(p.notifyCompleted(10));
        assertEquals("checkpoint 1\ncheckpoint 2\ncheckpoint 3\n", replies.toString());
    }

    @Test
    void kingbaseSnapshotBatchesFlowFreelyAndStreamingUsesCumulativeAck() throws IOException {
        var replies = new StringWriter();
        var p = protocol(
                snapshotBatch(1, 10, "h1")
                        + snapshotBatch(2, 20, null)
                        + batch(3, 30, true, null)
                        + batch(4, 40, true, null),
                replies,
                true);
        p.markDelivered(p.read());
        p.markDelivered(p.read());
        p.snapshot(1);
        p.markDelivered(p.read());
        p.markDelivered(p.read());
        p.snapshot(2);
        assertTrue(p.notifyCompleted(2));
        assertEquals("", replies.toString());
        p.markDelivered(p.read());
        p.markDelivered(p.read());
        p.snapshot(3);
        p.markDelivered(p.read());
        p.markDelivered(p.read());
        p.snapshot(4);
        assertTrue(p.notifyCompleted(4));
        assertEquals("checkpoint 4\n", replies.toString());
    }

    @Test
    void producerAckFlagIsAuthoritativeAndLegacyStringDoesNotBypassGate() throws IOException {
        var replies = new StringWriter();
        String old = snapshotBatch(1, 10, "h").replace("\"snapshot\":true", "\"snapshot\":\"true\"");
        var p = protocol(old, replies, true);
        p.markDelivered(p.read());
        p.markDelivered(p.read());
        p.snapshot(1);
        assertTrue(p.notifyCompleted(1));
        assertEquals("checkpoint 1\n", replies.toString());
        var out = new StringWriter();
        String explicit = snapshotBatch(1, 10, "h")
                .replace("\"snapshot\":true}", "\"snapshot\":true},\"requiresCheckpointAck\":true");
        var q = protocol(explicit, out, true);
        q.markDelivered(q.read());
        q.markDelivered(q.read());
        q.snapshot(1);
        assertTrue(q.notifyCompleted(1));
        assertEquals("checkpoint 1\n", out.toString());
    }

    @Test
    void damengStreamsWithoutAcknowledgementAndCheckpointsTheLastDeliveredBatchEnd() throws IOException {
        var replies = new StringWriter();
        // Batch 2 carries no events (all dropped by the worker); batch 4 is still open at the barrier.
        var input = batch(1, 10, true, "h1") + batch(2, 20, false, null) + batch(3, 30, true, "h3")
                + "{\"type\":\"event\",\"batch\":4,\"destination\":\"dm.APP.ORDERS\",\"key\":null,\"value\":\"{}\"}\n";
        var protocol = protocol(input, replies, false);
        protocol.markDelivered(protocol.read());
        assertNull(protocol.snapshot(1));
        protocol.markDelivered(protocol.read());
        assertEquals(
                new DirectCaptureProtocol.Position("{\"server\":\"dm\"}", "{\"scn\":10}", "h1"), protocol.snapshot(2));

        var skipped = protocol.read();
        assertInstanceOf(DirectCaptureProtocol.BatchEnd.class, skipped);
        protocol.markDelivered(skipped);
        var afterSkip = protocol.snapshot(3);
        assertEquals("{\"scn\":20}", afterSkip.offsetJson());
        assertEquals("h1", afterSkip.schemaHistory(), "an omitted history reuses the last one sent");
        protocol.notifyAborted(3);

        protocol.markDelivered(protocol.read());
        protocol.markDelivered(protocol.read());
        protocol.markDelivered(protocol.read());
        var atBarrier = protocol.snapshot(4);
        assertEquals("{\"scn\":30}", atBarrier.offsetJson(), "the open batch 4 is not part of the checkpoint");
        assertEquals("h3", atBarrier.schemaHistory());

        assertFalse(protocol.notifyCompleted(1));
        assertTrue(protocol.notifyCompleted(4));
        assertFalse(protocol.notifyCompleted(3), "aborted and subsumed checkpoints hold nothing");
        assertEquals("", replies.toString(), "DM never writes to the worker");
    }

    @Test
    void damengRejectsReplayedOrInterleavedBatches() throws IOException {
        var replayed = protocol(batch(2, 20, true, "h") + batch(1, 10, true, null), new StringWriter(), false);
        replayed.markDelivered(replayed.read());
        replayed.markDelivered(replayed.read());
        var old = replayed.read();
        assertThrows(IOException.class, () -> replayed.markDelivered(old));

        var interleaved = protocol(
                batch(1, 10, true, "h")
                        .replace("\n{\"type\":\"batch-end\",\"batch\":1", "\n{\"type\":\"batch-end\",\"batch\":2"),
                new StringWriter(),
                false);
        interleaved.markDelivered(interleaved.read());
        var foreign = interleaved.read();
        assertThrows(IOException.class, () -> interleaved.markDelivered(foreign));
    }

    @Test
    void firstBatchEndMustCarryTheSchemaHistory() throws IOException {
        var protocol = protocol(batch(1, 10, true, null), new StringWriter(), false);
        assertInstanceOf(DirectCaptureProtocol.Change.class, protocol.read());
        assertThrows(IOException.class, protocol::read);
    }

    @Test
    void phaseFramesDoNotAdvanceOffsetsOrInterfereWithCheckpointAcknowledgements() throws IOException {
        var replies = new StringWriter();
        var input = EVENTS.replace(
                "{\"type\":\"batch-end\"",
                """
                {"type":"phase","phase":"STREAMING"}
                {"type":"batch-end"
                """
                        .stripTrailing());
        var protocol = protocol(input, replies, true);
        protocol.markDelivered(protocol.read());
        var phase = assertInstanceOf(DirectCaptureProtocol.Phase.class, protocol.read());
        assertEquals(CaptureProgress.Phase.STREAMING, phase.phase());
        protocol.markDelivered(phase);
        assertNull(protocol.snapshot(1));
        assertFalse(protocol.notifyCompleted(1));
        protocol.markDelivered(protocol.read());
        assertNotNull(protocol.snapshot(2));
        assertTrue(protocol.notifyCompleted(2));
        assertEquals("checkpoint 1\n", replies.toString());
    }

    @Test
    void restartedReaderOwnsProgressEvenIfOldReaderClosesLater() {
        var oldReader = new CaptureProgress("job");
        var newReader = new CaptureProgress("job");
        try {
            oldReader.started();
            oldReader.phase(CaptureProgress.Phase.STREAMING);
            oldReader.checkpoint(5);
            newReader.started();
            oldReader.closed();
            assertEquals(
                    CaptureProgress.Phase.CONNECTING,
                    CaptureProgress.forJob("job").phase());
            assertNull(CaptureProgress.forJob("job").lastCheckpointId());
        } finally {
            oldReader.closed();
            newReader.closed();
        }
        assertNull(CaptureProgress.forJob("job"));
    }

    @Test
    void truncatedBatchFailsWithoutAcknowledging() throws IOException {
        var replies = new StringWriter();
        var input = EVENTS.substring(0, EVENTS.indexOf('\n') + 1);
        var protocol = protocol(input, replies, true);
        protocol.markDelivered(protocol.read());
        assertThrows(IOException.class, protocol::read);
        protocol.snapshot(1);
        protocol.notifyCompleted(1);
        assertEquals("", replies.toString());
    }

    @Test
    void removesOnlyStaleScratchDirectoriesOfDeadOwners(@TempDir Path root) throws IOException {
        var old = FileTime.from(
                Instant.now().minus(DirectDamengSource.STALE_SCRATCH_AGE).minusSeconds(60));
        Path legacy = Files.createDirectory(root.resolve("dm8-capture-123456789"));
        Files.writeString(legacy.resolve("connector.properties"), "database.password=secret");
        Files.setLastModifiedTime(legacy, old);
        long deadPid = ProcessHandle.current().pid() + 1_000_000_000L;
        Path dead = Files.createDirectory(root.resolve("dm8-capture-" + deadPid + "-42"));
        Files.setLastModifiedTime(dead, old);
        Path live = Files.createDirectory(
                root.resolve("dm8-capture-" + ProcessHandle.current().pid() + "-42"));
        Files.setLastModifiedTime(live, old);
        Path recent = Files.createDirectory(root.resolve("dm8-capture-987654321"));
        Path unrelated = Files.createDirectory(root.resolve("other-dir"));
        Files.setLastModifiedTime(unrelated, old);

        DirectDamengSource.removeStaleScratch(root);

        assertFalse(Files.exists(legacy));
        assertFalse(Files.exists(dead));
        assertTrue(Files.exists(live), "a running JVM still owns its directory");
        assertTrue(Files.exists(recent));
        assertTrue(Files.exists(unrelated));
    }
}
