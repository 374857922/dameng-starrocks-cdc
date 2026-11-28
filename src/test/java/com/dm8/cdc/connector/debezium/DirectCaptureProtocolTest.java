package com.dm8.cdc.connector.debezium;

import org.junit.jupiter.api.Test;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.StringReader;
import java.io.StringWriter;

import static org.junit.jupiter.api.Assertions.*;

class DirectCaptureProtocolTest {
    private static final String EVENTS = """
            {"type":"event","batch":1,"destination":"dm.APP.ORDERS","key":null,"value":"{}"}
            {"type":"batch-end","batch":1,"sourcePartition":{"server":"dm"},"sourceOffset":{"scn":9223372036854775808},"schemaHistory":"history-record"}
            """;

    @Test
    void splitRoundTripsOffsetAndHistoryTogether() throws IOException {
        var source = new DirectDamengSource(java.util.Map.of("name", "test"), java.util.Map.of(), "worker.sh");
        var split = new DirectDamengSource.Split("identity",
                new DirectCaptureProtocol.Position("{\"server\":\"test\"}", "{\"scn\":123}", "schema history\n"));
        var serializer = source.getSplitSerializer();
        assertEquals(split, serializer.deserialize(serializer.getVersion(), serializer.serialize(split)));
        assertThrows(IOException.class, () -> serializer.deserialize(2, serializer.serialize(split)));
    }

    @Test
    void rejectsOversizedOrUnterminatedFrameBeforeDelivery() {
        var oversized = new DirectCaptureProtocol(new BufferedReader(new StringReader(EVENTS)), new StringWriter());
        assertThrows(IOException.class, () -> oversized.read(10));
        String partial = EVENTS.substring(0, EVENTS.indexOf('\n'));
        var truncated = new DirectCaptureProtocol(new BufferedReader(new StringReader(partial)), new StringWriter());
        assertThrows(IOException.class, truncated::read);
    }

    @Test
    void onlyCompletedCheckpointContainingBatchEndAcknowledgesWorker() throws IOException {
        var replies = new StringWriter();
        var protocol = new DirectCaptureProtocol(new BufferedReader(new StringReader(EVENTS)), replies);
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
    void phaseFramesDoNotAdvanceOffsetsOrInterfereWithCheckpointAcknowledgements() throws IOException {
        var replies = new StringWriter();
        var input = EVENTS.replace("{\"type\":\"batch-end\"", """
                {"type":"phase","phase":"STREAMING"}
                {"type":"batch-end"
                """.stripTrailing());
        var protocol = new DirectCaptureProtocol(new BufferedReader(new StringReader(input)), replies);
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
        var protocol = new DirectCaptureProtocol(new BufferedReader(new StringReader(input)), replies);
        protocol.markDelivered(protocol.read());
        assertThrows(IOException.class, protocol::read);
        protocol.snapshot(1);
        protocol.notifyCompleted(1);
        assertEquals("", replies.toString());
    }
}
