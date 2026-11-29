package com.dm8.cdc.connector.debezium;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.StringReader;
import java.io.StringWriter;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.time.Instant;

import static org.junit.jupiter.api.Assertions.*;

class DirectCaptureProtocolTest {
    private static final String EVENTS = """
            {"type":"event","batch":1,"destination":"dm.APP.ORDERS","key":null,"value":"{}"}
            {"type":"batch-end","batch":1,"sourcePartition":{"server":"dm"},"sourceOffset":{"scn":9223372036854775808},"schemaHistory":"history-record"}
            """;

    private static String batch(long id, long scn, boolean withEvent, String history) {
        String event = withEvent ? "{\"type\":\"event\",\"batch\":" + id
                + ",\"destination\":\"dm.APP.ORDERS\",\"key\":null,\"value\":\"{}\"}\n" : "";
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
        var split = new DirectDamengSource.Split("identity",
                new DirectCaptureProtocol.Position("{\"server\":\"test\"}", "{\"scn\":123}", "schema history\n"),
                "{\"version\":1}");
        var serializer = source.getSplitSerializer();
        assertEquals(split, serializer.deserialize(serializer.getVersion(), serializer.serialize(split)));
        var fresh = new DirectDamengSource.Split("identity", null, null);
        assertEquals(fresh, serializer.deserialize(serializer.getVersion(), serializer.serialize(fresh)));
        assertThrows(IOException.class, () -> serializer.deserialize(1, serializer.serialize(split)));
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
    void kingbaseRejectsTheNextBatchUntilItsCheckpointCompletes() throws IOException {
        var replies = new StringWriter();
        var protocol = protocol(batch(1, 10, true, "h") + batch(2, 20, true, null) + batch(3, 30, true, null), replies, true);
        protocol.markDelivered(protocol.read());
        protocol.markDelivered(protocol.read());
        var early = protocol.read();
        assertThrows(IOException.class, () -> protocol.markDelivered(early));

        var waiting = protocol(batch(1, 10, true, "h") + batch(2, 20, true, null), replies, true);
        waiting.markDelivered(waiting.read());
        waiting.markDelivered(waiting.read());
        waiting.snapshot(7);
        assertTrue(waiting.notifyCompleted(7));
        assertEquals("checkpoint 1\n", replies.toString());
        waiting.markDelivered(waiting.read());
        waiting.markDelivered(waiting.read());
        assertEquals("{\"scn\":20}", waiting.snapshot(8).offsetJson());
    }

    @Test
    void kingbaseSnapshotBatchesFlowFreelyButStreamingStillWaitsForCheckpoint() throws IOException {
        var replies = new StringWriter();
        var protocol = protocol(snapshotBatch(1, 10, "h1") + snapshotBatch(2, 20, null)
                + batch(3, 30, true, null) + batch(4, 40, true, null), replies, true);

        protocol.markDelivered(protocol.read());
        protocol.markDelivered(protocol.read());
        protocol.snapshot(1);
        assertTrue(protocol.notifyCompleted(1));
        assertEquals("", replies.toString(), "snapshot checkpoints must not wait for a slot acknowledgement");

        protocol.markDelivered(protocol.read());
        protocol.markDelivered(protocol.read());
        protocol.snapshot(2);
        assertTrue(protocol.notifyCompleted(2));
        assertEquals("", replies.toString());

        protocol.markDelivered(protocol.read());
        protocol.markDelivered(protocol.read());
        protocol.snapshot(3);
        var nextStreamingBatch = protocol.read();
        assertThrows(IOException.class, () -> protocol.markDelivered(nextStreamingBatch));

        assertTrue(protocol.notifyCompleted(3));
        assertEquals("checkpoint 3\n", replies.toString());
        protocol.markDelivered(nextStreamingBatch);
    }

    @Test
    void producerAckFlagIsAuthoritativeAndLegacyStringDoesNotBypassGate()throws IOException{
        var replies=new StringWriter();
        String old=snapshotBatch(1,10,"h").replace("\"snapshot\":true","\"snapshot\":\"true\"");
        var p=protocol(old,replies,true);
        p.markDelivered(p.read());p.markDelivered(p.read());p.snapshot(1);
        assertTrue(p.notifyCompleted(1));assertEquals("checkpoint 1\n",replies.toString());
        var out=new StringWriter();
        String explicit=snapshotBatch(1,10,"h").replace("\"snapshot\":true}","\"snapshot\":true},\"requiresCheckpointAck\":true");
        var q=protocol(explicit,out,true);
        q.markDelivered(q.read());q.markDelivered(q.read());q.snapshot(1);
        assertTrue(q.notifyCompleted(1));assertEquals("checkpoint 1\n",out.toString());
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
        assertEquals(new DirectCaptureProtocol.Position("{\"server\":\"dm\"}", "{\"scn\":10}", "h1"), protocol.snapshot(2));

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

        var interleaved = protocol(batch(1, 10, true, "h").replace("\n{\"type\":\"batch-end\",\"batch\":1",
                "\n{\"type\":\"batch-end\",\"batch\":2"), new StringWriter(), false);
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
        var input = EVENTS.replace("{\"type\":\"batch-end\"", """
                {"type":"phase","phase":"STREAMING"}
                {"type":"batch-end"
                """.stripTrailing());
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
            assertEquals(CaptureProgress.Phase.CONNECTING, CaptureProgress.forJob("job").phase());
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
        var old = FileTime.from(Instant.now().minus(DirectDamengSource.STALE_SCRATCH_AGE).minusSeconds(60));
        Path legacy = Files.createDirectory(root.resolve("dm8-capture-123456789"));
        Files.writeString(legacy.resolve("connector.properties"), "database.password=secret");
        Files.setLastModifiedTime(legacy, old);
        long deadPid = ProcessHandle.current().pid() + 1_000_000_000L;
        Path dead = Files.createDirectory(root.resolve("dm8-capture-" + deadPid + "-42"));
        Files.setLastModifiedTime(dead, old);
        Path live = Files.createDirectory(root.resolve("dm8-capture-" + ProcessHandle.current().pid() + "-42"));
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
