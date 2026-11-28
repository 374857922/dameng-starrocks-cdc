package com.dm8.cdc.connector.debezium;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.Writer;
import java.util.NavigableMap;
import java.util.TreeMap;

/** Consumer side of the local, single-batch capture protocol. */
final class DirectCaptureProtocol {
    private static final ObjectMapper JSON = new ObjectMapper().enable(
            DeserializationFeature.FAIL_ON_TRAILING_TOKENS,
            DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY);

    sealed interface Frame permits Change, BatchEnd, Phase {
        default long batch() { return 0; }
    }

    record Phase(CaptureProgress.Phase phase) implements Frame {}
    record Change(long batch, String destination, String key, String value) implements Frame {}
    record Position(String partitionJson, String offsetJson, String schemaHistory) {}
    record BatchEnd(long batch, Position position) implements Frame {}

    private final BufferedReader workerOutput;
    private final Writer workerInput;
    private final NavigableMap<Long, Long> snapshots = new TreeMap<>();
    private long previousBatch;
    private long openBatch;
    private long deliveredBatch;
    private Position deliveredPosition;

    DirectCaptureProtocol(BufferedReader workerOutput, Writer workerInput) {
        this.workerOutput = workerOutput;
        this.workerInput = workerInput;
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
        var line = new StringBuilder();
        int ch;
        while ((ch = workerOutput.read()) != -1 && ch != '\n') {
            if (line.length() == maxChars) throw new IOException("DM8 capture frame exceeds its size limit");
            line.append((char) ch);
        }
        if (ch == -1) throw new IOException("DM8 capture worker closed the event pipe");
        String text = line.toString();
        int bytes = text.getBytes(java.nio.charset.StandardCharsets.UTF_8).length + 1;
        return new WireFrame(parse(text), bytes);
    }

    private static Frame parse(String line) throws IOException {
        try {
            var node = JSON.readTree(line);
            if (node != null && node.isObject() && "phase".equals(node.path("type").asText())) {
                try {
                    return new Phase(CaptureProgress.Phase.valueOf(text(node, "phase", false)));
                } catch (IllegalArgumentException e) {
                    throw new IOException("Invalid Debezium capture phase");
                }
            }
            if (node == null || !node.isObject() || !node.path("batch").isIntegralNumber()
                    || !node.path("batch").canConvertToLong() || node.path("batch").longValue() <= 0) {
                throw new IOException("Invalid DM8 capture frame");
            }
            long id = node.get("batch").longValue();
            return switch (node.path("type").asText()) {
                case "event" -> new Change(id, text(node, "destination", false),
                        text(node, "key", true), text(node, "value", true));
                case "batch-end" -> new BatchEnd(id, new Position(
                        objectJson(node, "sourcePartition"), objectJson(node, "sourceOffset"), text(node, "schemaHistory", false)));
                default -> throw new IOException("Unknown DM8 capture frame type");
            };
        } catch (com.fasterxml.jackson.core.JsonProcessingException e) {
            // Event payloads can contain sensitive row values.
            throw new IOException("Invalid JSON from DM8 capture worker");
        }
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
        if (value == null || !value.isTextual() || (!nullable && value.textValue().isBlank())) {
            throw new IOException("Invalid field in DM8 capture frame: " + field);
        }
        return value.textValue();
    }

    /** Called by the mailbox after successfully handing this frame's events to Flink. */
    void markDelivered(Frame frame) throws IOException {
        if (frame instanceof Phase) return;
        if (deliveredBatch != 0 || frame.batch() <= previousBatch
                || (openBatch != 0 && frame.batch() != openBatch)) {
            throw new IOException("Unexpected DM8 capture batch " + frame.batch());
        }
        if (frame instanceof Change) {
            openBatch = frame.batch();
        } else if (openBatch == 0) {
            throw new IOException("DM8 capture batch ended before its first event");
        } else {
            deliveredBatch = openBatch;
            deliveredPosition = ((BatchEnd) frame).position();
            openBatch = 0;
        }
    }

    Position snapshot(long checkpointId) {
        if (deliveredBatch != 0) snapshots.put(checkpointId, deliveredBatch);
        return deliveredPosition;
    }

    void notifyAborted(long checkpointId) {
        snapshots.remove(checkpointId);
    }

    boolean notifyCompleted(long checkpointId) throws IOException {
        Long batch = snapshots.get(checkpointId);
        snapshots.headMap(checkpointId, true).clear();
        if (batch == null || batch != deliveredBatch) return false;
        workerInput.write("checkpoint " + batch + "\n");
        workerInput.flush();
        previousBatch = batch;
        deliveredBatch = 0;
        snapshots.values().removeIf(value -> value.equals(batch));
        return true;
    }
}
