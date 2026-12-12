package com.dm8.cdc.tidb;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Decodes an entire Kafka record before making any of its events available to callers. */
public final class TiCdcOpenProtocol {
    private static final ObjectMapper JSON = new ObjectMapper()
            .enable(
                    DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS,
                    DeserializationFeature.FAIL_ON_TRAILING_TOKENS,
                    DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY);

    private TiCdcOpenProtocol() {}

    public sealed interface Event permits Row, Ddl, Resolved {
        BigInteger tso();
    }

    public enum Operation {
        INSERT,
        UPDATE,
        DELETE
    }

    public record Column(int type, boolean handle, BigInteger flags, JsonNode value) {}

    public record Row(
            BigInteger tso,
            String schema,
            String table,
            Operation operation,
            Map<String, Column> before,
            Map<String, Column> after)
            implements Event {}

    public record Ddl(BigInteger tso, String schema, String table, String statement) implements Event {}

    public record Resolved(BigInteger tso) implements Event {}

    public static List<Event> decode(byte[] key, byte[] value) throws IOException {
        if (key == null || key.length < Long.BYTES || value == null) {
            throw invalid("missing key or value");
        }
        var keys = ByteBuffer.wrap(key);
        var values = ByteBuffer.wrap(value);
        if (keys.getLong() != 1) {
            throw invalid("unsupported version");
        }
        List<Event> events = new ArrayList<>();
        while (keys.hasRemaining()) {
            JsonNode header = object(frame(keys), "event key");
            JsonNode tsoNode = header.path("ts");
            if (!tsoNode.isIntegralNumber()
                    || tsoNode.bigIntegerValue().signum() <= 0
                    || tsoNode.bigIntegerValue().bitLength() > 64) {
                throw invalid("invalid transaction timestamp");
            }
            BigInteger tso = tsoNode.bigIntegerValue();
            byte[] payload = frame(values);
            switch (integer(header, "t")) {
                case 1 -> events.add(row(tso, text(header, "scm"), text(header, "tbl"), object(payload, "row")));
                case 2 -> {
                    JsonNode ddl = object(payload, "DDL");
                    events.add(new Ddl(tso, optionalText(header, "scm"), optionalText(header, "tbl"), text(ddl, "q")));
                }
                case 3 -> {
                    if (payload.length != 0) throw invalid("resolved event has a payload");
                    events.add(new Resolved(tso));
                }
                default -> throw invalid("unknown event type");
            }
        }
        if (events.isEmpty() || values.hasRemaining()) throw invalid("mismatched or empty event batch");
        return List.copyOf(events);
    }

    private static Row row(BigInteger tso, String schema, String table, JsonNode payload) throws IOException {
        boolean deleted = payload.has("d");
        boolean current = payload.has("u");
        boolean previous = payload.has("p");
        if (deleted && !current && !previous) {
            return new Row(tso, schema, table, Operation.DELETE, columns(payload.get("d")), Map.of());
        }
        if (!deleted && current) {
            return new Row(
                    tso,
                    schema,
                    table,
                    previous ? Operation.UPDATE : Operation.INSERT,
                    previous ? columns(payload.get("p")) : Map.of(),
                    columns(payload.get("u")));
        }
        throw invalid("unsupported row image");
    }

    private static Map<String, Column> columns(JsonNode node) throws IOException {
        if (!node.isObject() || node.isEmpty()) throw invalid("row image has no columns");
        var columns = new LinkedHashMap<String, Column>();
        var fields = node.fields();
        while (fields.hasNext()) {
            var field = fields.next();
            var column = field.getValue();
            var handle = column.path("h");
            var flags = column.path("f");
            if (!column.isObject()
                    || !column.has("v")
                    || (!handle.isMissingNode() && !handle.isBoolean())
                    || (!flags.isMissingNode()
                            && (!flags.isIntegralNumber()
                                    || flags.bigIntegerValue().signum() < 0
                                    || flags.bigIntegerValue().bitLength() > 64))) {
                throw invalid("invalid column metadata");
            }
            columns.put(
                    field.getKey(),
                    new Column(
                            integer(column, "t"),
                            handle.asBoolean(),
                            flags.isMissingNode() ? BigInteger.ZERO : flags.bigIntegerValue(),
                            column.get("v")));
        }
        return Collections.unmodifiableMap(columns);
    }

    private static byte[] frame(ByteBuffer input) throws IOException {
        if (input.remaining() < Long.BYTES) throw invalid("incomplete frame header");
        long length = input.getLong();
        if (length < 0 || length > input.remaining()) throw invalid("invalid frame length");
        byte[] bytes = new byte[(int) length];
        input.get(bytes);
        return bytes;
    }

    private static JsonNode object(byte[] bytes, String label) throws IOException {
        try {
            JsonNode node = JSON.readTree(bytes);
            if (node != null && node.isObject()) return node;
        } catch (com.fasterxml.jackson.core.JsonProcessingException e) {
            throw invalid("invalid " + label + " JSON");
        }
        throw invalid("missing " + label + " object");
    }

    private static int integer(JsonNode node, String field) throws IOException {
        var value = node.path(field);
        if (!value.isIntegralNumber() || !value.canConvertToInt()) throw invalid("invalid integer " + field);
        return value.intValue();
    }

    private static String text(JsonNode node, String field) throws IOException {
        String value = optionalText(node, field);
        if (value.isBlank()) throw invalid("missing text " + field);
        return value;
    }

    private static String optionalText(JsonNode node, String field) throws IOException {
        var value = node.path(field);
        if (value.isMissingNode() || value.isNull()) return "";
        if (!value.isTextual()) throw invalid("invalid text " + field);
        return value.textValue();
    }

    private static IOException invalid(String detail) {
        return new IOException("Invalid TiCDC Open Protocol v1 record: " + detail);
    }
}
