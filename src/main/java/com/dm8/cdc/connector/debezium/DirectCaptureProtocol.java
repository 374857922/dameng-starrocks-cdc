package com.dm8.cdc.connector.debezium;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.Writer;
import java.util.NavigableMap;
import java.util.TreeMap;

/**
 * Consumer side of the local capture protocol.
 *
 * <p>Every checkpoint stores the position of the last BatchEnd delivered before its barrier, so recovery
 * replays at least everything after it. DM does not wait for checkpoints: its worker keeps offsets only
 * in memory and always restarts from the Flink checkpoint. Kingbase snapshot batches can flow without
 * waiting because its connector suppresses replication-slot LSN flushes until snapshot catch-up completes.
 * Streaming batches may be in flight concurrently. A completed checkpoint sends a cumulative
 * {@code checkpoint <batch>} ACK for its last fully delivered batch, never for a later open batch.
 */
final class DirectCaptureProtocol {
    private static final ObjectMapper JSON = new ObjectMapper()
            .enable(
                    DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS,
                    DeserializationFeature.FAIL_ON_TRAILING_TOKENS,
                    DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY);

    sealed interface Frame permits Change, BatchEnd, Phase {
        default long batch() {
            return 0;
        }
    }

    record Phase(CaptureProgress.Phase phase) implements Frame {}

    record Change(long batch, String destination, String key, String value, JsonNode keyJson, JsonNode valueJson)
            implements Frame {
        Change(long batch, String destination, String key, String value) {
            this(batch, destination, key, value, null, null);
        }
    }

    record Position(String partitionJson, String offsetJson, String schemaHistory) {}

    record BatchEnd(long batch, Position position, boolean snapshot) implements Frame {}

    private record CheckpointPosition(long batch, boolean snapshot) {}

    private final BufferedReader workerOutput;
    private final Writer workerInput;
    // Reader-thread-owned buffer: one bulk read instead of a synchronized read() per character.
    private final char[] readBuffer = new char[8192];
    private int cursor, buffered;
    private final boolean acknowledgeCheckpoints;
    private final NavigableMap<Long, CheckpointPosition> snapshots = new TreeMap<>();
    /** Reader thread only: the worker sends the history only when it changed. */
    private String lastHistory;

    private long lastBatch;
    private long openBatch;
    private long lastAcknowledgedBatch;
    private boolean lastBatchSnapshot;
    private Position deliveredPosition;

    DirectCaptureProtocol(BufferedReader workerOutput, Writer workerInput, boolean acknowledgeCheckpoints) {
        this.workerOutput = workerOutput;
        this.workerInput = workerInput;
        this.acknowledgeCheckpoints = acknowledgeCheckpoints;
    }

    /**
     * Called in wire order. The caller delivers every preceding Change before
     * taking a BatchEnd. Reading can block and must run off the Flink mailbox.
     */
    Frame read() throws IOException {
        return read(16 * 1024 * 1024).frame();
    }

    record WireFrame(Frame frame, int bytes) {}

    WireFrame read(int maxChars) throws IOException {
        // Limit the raw line before parsing, so the first oversized event cannot bypass backpressure.
        if (maxChars <= 0) throw new IllegalArgumentException("Frame limit must be positive");
        StringBuilder line = null;
        while (true) {
            if (cursor == buffered) {
                buffered = workerOutput.read(readBuffer, 0, readBuffer.length);
                cursor = 0;
                if (buffered < 0) throw new IOException("DM8 capture worker closed the event pipe");
                if (buffered == 0) continue;
            }
            int start = cursor;
            while (cursor < buffered && readBuffer[cursor] != '\n') cursor++;
            int length = cursor - start;
            if (length > maxChars - (line == null ? 0 : line.length()))
                throw new IOException("DM8 capture frame exceeds its size limit");
            if (cursor < buffered) {
                String text = line == null
                        ? new String(readBuffer, start, length)
                        : line.append(readBuffer, start, length).toString();
                cursor++;
                int bytes = text.getBytes(java.nio.charset.StandardCharsets.UTF_8).length + 1;
                return new WireFrame(parse(text), bytes);
            }
            if (line == null) line = new StringBuilder(Math.min(maxChars, readBuffer.length));
            line.append(readBuffer, start, length);
        }
    }

    private Frame parse(String line) throws IOException {
        try {
            var node = JSON.readTree(line);
            if (node != null
                    && node.isObject()
                    && "phase".equals(node.path("type").asText())) {
                try {
                    return new Phase(CaptureProgress.Phase.valueOf(text(node, "phase", false)));
                } catch (IllegalArgumentException e) {
                    throw new IOException("Invalid Debezium capture phase");
                }
            }
            if (node == null
                    || !node.isObject()
                    || !node.path("batch").isIntegralNumber()
                    || !node.path("batch").canConvertToLong()
                    || node.path("batch").longValue() <= 0) {
                throw new IOException("Invalid DM8 capture frame");
            }
            long id = node.get("batch").longValue();
            return switch (node.path("type").asText()) {
                case "event" -> new Change(
                        id, text(node, "destination", false), text(node, "key", true), text(node, "value", true));
                case "event-json" -> new Change(
                        id,
                        text(node, "destination", false),
                        null,
                        null,
                        jsonField(node, "key"),
                        jsonField(node, "value"));
                case "batch-end" -> {
                    if (node.has("schemaHistory")) {
                        lastHistory = text(node, "schemaHistory", false);
                    } else if (lastHistory == null) {
                        throw new IOException("First DM8 capture batch has no schema history");
                    }
                    // The producer owns the ACK decision. For old workers, match the old
                    // Java Boolean.TRUE comparison exactly (never coerce strings).
                    var ack = node.get("requiresCheckpointAck");
                    if (ack != null && !ack.isBoolean()) throw new IOException("Invalid checkpoint ACK flag");
                    boolean snapshot = ack == null
                            ? node.path("sourceOffset").path("snapshot").isBoolean()
                                    && node.path("sourceOffset")
                                            .path("snapshot")
                                            .booleanValue()
                            : !ack.booleanValue();
                    if (!acknowledgeCheckpoints && ack != null && ack.booleanValue())
                        throw new IOException("Unexpected capture ACK requirement");
                    yield new BatchEnd(
                            id,
                            new Position(
                                    objectJson(node, "sourcePartition"), objectJson(node, "sourceOffset"), lastHistory),
                            snapshot);
                }
                default -> throw new IOException("Unknown DM8 capture frame type");
            };
        } catch (com.fasterxml.jackson.core.JsonProcessingException e) {
            // Event payloads can contain sensitive row values.
            throw new IOException("Invalid JSON from DM8 capture worker");
        }
    }

    private static JsonNode jsonField(JsonNode node, String field) throws IOException {
        JsonNode value = node.get(field);
        if (value == null) throw new IOException("Missing JSON capture field: " + field);
        return value.isNull() ? null : value;
    }

    private static String objectJson(JsonNode node, String field) throws IOException {
        JsonNode object = node.path(field);
        if (!object.isObject() || object.isEmpty()) {
            throw new IOException("Missing DM8 recovery field: " + field);
        }
        return object.toString();
    }

    private static String text(JsonNode node, String field, boolean nullable) throws IOException {
        JsonNode value = node.get(field);
        if (nullable && value != null && value.isNull()) return null;
        if (value == null
                || !value.isTextual()
                || (!nullable && value.textValue().isBlank())) {
            throw new IOException("Invalid field in DM8 capture frame: " + field);
        }
        return value.textValue();
    }

    /**
     * Called by the mailbox after successfully handing this frame's events to Flink. A batch may end
     * without events when the worker dropped all of them; its BatchEnd still advances the position.
     */
    void markDelivered(Frame frame) throws IOException {
        if (frame instanceof Phase) return;
        long batch = frame.batch();
        boolean expected = openBatch != 0 ? batch == openBatch : batch > lastBatch;
        if (!expected) throw new IOException("Unexpected DM8 capture batch " + batch);
        if (frame instanceof Change) {
            openBatch = batch;
        } else {
            var batchEnd = (BatchEnd) frame;
            openBatch = 0;
            lastBatch = batch;
            deliveredPosition = batchEnd.position();
            lastBatchSnapshot = batchEnd.snapshot();
        }
    }

    /** The position of the last BatchEnd delivered before this checkpoint's barrier. */
    Position snapshot(long checkpointId) {
        if (deliveredPosition != null) {
            snapshots.put(checkpointId, new CheckpointPosition(lastBatch, lastBatchSnapshot));
        }
        return deliveredPosition;
    }

    void notifyAborted(long checkpointId) {
        snapshots.remove(checkpointId);
    }

    /** Returns whether the completed checkpoint holds a capture position. */
    boolean notifyCompleted(long checkpointId) throws IOException {
        CheckpointPosition checkpoint = snapshots.get(checkpointId);
        snapshots.headMap(checkpointId, true).clear();
        if (checkpoint == null) return false;
        if (!acknowledgeCheckpoints || checkpoint.snapshot()) return true;
        if (checkpoint.batch() <= lastAcknowledgedBatch) return true;
        workerInput.write("checkpoint " + checkpoint.batch() + "\n");
        workerInput.flush();
        lastAcknowledgedBatch = checkpoint.batch();
        return true;
    }
}
