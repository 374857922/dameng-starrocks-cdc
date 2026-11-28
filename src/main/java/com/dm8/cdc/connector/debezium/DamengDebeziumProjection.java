package com.dm8.cdc.connector.debezium;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.cdc.common.data.DecimalData;
import org.apache.flink.cdc.common.data.binary.BinaryStringData;
import org.apache.flink.cdc.common.event.CreateTableEvent;
import org.apache.flink.cdc.common.event.DataChangeEvent;
import org.apache.flink.cdc.common.event.Event;
import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.common.schema.Column;
import org.apache.flink.cdc.common.schema.Schema;
import org.apache.flink.cdc.common.types.DecimalType;
import org.apache.flink.cdc.common.types.RowType;
import org.apache.flink.cdc.runtime.typeutils.BinaryRecordDataGenerator;

import java.io.IOException;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.Objects;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Converts Debezium envelopes independently of the destination connector. */
final class DamengDebeziumProjection {
    private static final ObjectMapper JSON = new ObjectMapper().enable(
            DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS,
            DeserializationFeature.FAIL_ON_TRAILING_TOKENS,
            DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY);

    private record Table(Schema schema, BinaryRecordDataGenerator generator) {}
    private final Map<TableId, Table> tables = new LinkedHashMap<>();

    private final boolean kingbase;

    DamengDebeziumProjection(Map<TableId, Schema> schemas) {
        this(schemas, false);
    }

    DamengDebeziumProjection(Map<TableId, Schema> schemas, boolean kingbase) {
        this.kingbase = kingbase;
        schemas.forEach((id, schema) -> {
            if (schema.primaryKeys().isEmpty()) {
                throw new IllegalArgumentException("Debezium requires a primary key for " + id);
            }
            tables.put(id, new Table(schema, new BinaryRecordDataGenerator((RowType) schema.toRowDataType())));
        });
    }

    List<Event> schemas() {
        return tables.entrySet().stream()
                .<Event>map(entry -> new CreateTableEvent(entry.getKey(), entry.getValue().schema()))
                .toList();
    }

    List<Event> convert(DirectCaptureProtocol.Change frame) throws IOException {
        if (frame.value() == null) return List.of(); // Tombstone following delete.
        JsonNode value;
        try {
            value = JSON.readTree(frame.value());
        } catch (com.fasterxml.jackson.core.JsonProcessingException e) {
            throw new IOException("Invalid Debezium envelope in batch " + frame.batch());
        }
        JsonNode envelopeSchema = value == null ? null : value.get("schema");
        if (value != null && value.has("payload")) value = value.get("payload");
        if (value == null || !value.isObject()) throw new IOException("Invalid Debezium payload");
        JsonNode source = value.path("source");
        String owner = source.path("schema").asText("");
        String name = source.path("table").asText("");
        String op = value.path("op").asText("");
        if (op.isEmpty() && value.has("tableChanges")
                && java.util.Set.of("true", "last").contains(source.path("snapshot").asText())) {
            // Snapshot bootstrap schema is already emitted from the fixed JDBC schema.
            return List.of();
        }
        if (op.isEmpty()) {
            throw new IOException("Unsupported Debezium non-row event in batch " + frame.batch());
        }
        if (owner.isBlank() || name.isBlank()) throw new IOException("Missing Debezium source table in batch " + frame.batch());
        TableId id = TableId.tableId(owner, name);
        Table table = tables.get(id);
        if (table == null) throw new IOException("Unregistered Debezium source table " + id);
        try {
            if (kingbase && value.path("after").isObject()) {
                for (JsonNode field : value.path("after")) {
                    if ("__debezium_unavailable_value".equals(field.textValue())) {
                        throw new IOException("Kingbase Debezium returned unavailable column data for " + id
                                + " in batch " + frame.batch());
                    }
                }
            }
            return switch (op) {
                case "r", "c" -> List.of(DataChangeEvent.insertEvent(id,
                        table.generator().generate(image(table, value.path("after"), false, logicalTypes(envelopeSchema, "after")))));
                case "d" -> List.of(DataChangeEvent.deleteEvent(id,
                        table.generator().generate(beforeImage(table, value, envelopeSchema, frame, true))));
                case "u" -> {
                    Object[] before = beforeImage(table, value, envelopeSchema, frame,
                            value.path("dm8LobBeforeUnavailable").asBoolean());
                    Object[] after = image(table, value.path("after"), false, logicalTypes(envelopeSchema, "after"));
                    if (keyChanged(table, before, after)) {
                        yield List.of(DataChangeEvent.deleteEvent(id, table.generator().generate(before)),
                                DataChangeEvent.insertEvent(id, table.generator().generate(after)));
                    }
                    yield List.of(DataChangeEvent.updateEvent(id, table.generator().generate(before),
                            table.generator().generate(after)));
                }
                default -> throw new IllegalArgumentException("Unsupported row operation");
            };
        } catch (IllegalArgumentException | ArithmeticException e) {
            // Do not log the raw after or before image.
            throw new IOException("Invalid or unsupported Debezium row for " + id + " in batch " + frame.batch());
        }
    }

    private Object[] beforeImage(Table table, JsonNode value, JsonNode envelopeSchema,
                                 DirectCaptureProtocol.Change frame, boolean keyOnlyAllowed) throws IOException {
        JsonNode before = value.path("before");
        if (!kingbase) return image(table, before, keyOnlyAllowed, logicalTypes(envelopeSchema, "before"));

        JsonNode recordKey = frame.key() == null ? null : JSON.readTree(frame.key());
        if (recordKey != null && recordKey.has("payload")) recordKey = recordKey.get("payload");
        var keys = JSON.createObjectNode();
        for (String key : table.schema().primaryKeys()) {
            JsonNode field = before.get(key);
            if (field == null || field.isNull()) field = recordKey == null ? null : recordKey.get(key);
            if (field == null || field.isNull()) throw new IllegalArgumentException("Missing Kingbase primary key");
            keys.set(key, field);
        }
        return image(table, keys, true, logicalTypes(envelopeSchema, "before"));
    }

    private static boolean keyChanged(Table table, Object[] before, Object[] after) {
        for (int i = 0; i < before.length; i++) {
            String name = table.schema().getColumns().get(i).getName();
            if (table.schema().primaryKeys().contains(name)
                    && !Objects.deepEquals(before[i], after[i])) {
                return true;
            }
        }
        return false;
    }

    private static Object[] image(Table table, JsonNode node, boolean keyOnlyAllowed, Map<String, String> logicalTypes) {
        if (!node.isObject()) throw new IllegalArgumentException("Missing row image");
        for (var names = node.fieldNames(); names.hasNext();) {
            if (table.schema().getColumn(names.next()).isEmpty()) {
                throw new IllegalArgumentException("Unexpected column");
            }
        }
        var cols = table.schema().getColumns();
        var row = new Object[cols.size()];
        for (int i = 0; i < cols.size(); i++) {
            Column column = cols.get(i);
            boolean key = table.schema().primaryKeys().contains(column.getName());
            JsonNode value = node.get(column.getName());
            if (value == null && keyOnlyAllowed && !key) continue;
            if (value == null || (value.isNull() && (key || !column.getType().isNullable()))) {
                throw new IllegalArgumentException("Missing required value");
            }
            if (!value.isNull()) row[i] = convertValue(column, value, logicalTypes.get(column.getName()));
        }
        return row;
    }

    private static Map<String, String> logicalTypes(JsonNode schema, String image) {
        if (schema == null) return Map.of();
        var result = new java.util.HashMap<String, String>();
        for (var field : schema.path("fields")) {
            if (!image.equals(field.path("field").asText())) continue;
            for (var column : field.path("fields")) {
                result.put(column.path("field").asText(), column.path("name").asText());
            }
        }
        return result;
    }

    private static Object convertValue(Column column, JsonNode value, String logicalType) {
        return switch (column.getType().getTypeRoot()) {
            case TINYINT -> number(value).byteValueExact();
            case SMALLINT -> number(value).shortValueExact();
            case INTEGER -> number(value).intValueExact();
            case BIGINT -> number(value).longValueExact();
            case DECIMAL -> {
                var type = (DecimalType) column.getType();
                var result = DecimalData.fromBigDecimal(number(value).setScale(type.getScale(), RoundingMode.UNNECESSARY),
                        type.getPrecision(), type.getScale());
                if (result == null) throw new IllegalArgumentException("Decimal overflow");
                yield result;
            }
            case CHAR, VARCHAR -> {
                if (!value.isTextual()) throw new IllegalArgumentException("Expected text");
                yield BinaryStringData.fromString(value.textValue());
            }
            case DATE -> number(value).intValueExact();
            case FLOAT -> {
                float result = number(value).floatValue();
                if (!Float.isFinite(result)) throw new IllegalArgumentException("FLOAT overflow");
                yield result;
            }
            case DOUBLE -> {
                double result = number(value).doubleValue();
                if (!Double.isFinite(result)) throw new IllegalArgumentException("DOUBLE overflow");
                yield result;
            }
            case BINARY, VARBINARY -> {
                if (!value.isTextual()) throw new IllegalArgumentException("Expected base64 data");
                yield java.util.Base64.getDecoder().decode(value.textValue());
            }
            case TIMESTAMP_WITHOUT_TIME_ZONE -> {
                String type = logicalType == null ? "" : logicalType;
                long units = switch (type) {
                    case "io.debezium.time.Timestamp", "org.apache.kafka.connect.data.Timestamp" -> 1_000L;
                    case "io.debezium.time.MicroTimestamp" -> 1_000_000L;
                    case "io.debezium.time.NanoTimestamp" -> 1_000_000_000L;
                    default -> throw new IllegalArgumentException("Unknown timestamp representation");
                };
                long ticks = number(value).longValueExact();
                var timestamp = java.time.LocalDateTime.ofEpochSecond(Math.floorDiv(ticks, units),
                        (int) (Math.floorMod(ticks, units) * (1_000_000_000L / units)), java.time.ZoneOffset.UTC);
                yield org.apache.flink.cdc.common.data.TimestampData.fromLocalDateTime(timestamp);
            }
            case BOOLEAN -> {
                if (!value.isBoolean()) throw new IllegalArgumentException("Expected boolean");
                yield value.booleanValue();
            }
            default -> throw new IllegalArgumentException("Unsupported Debezium column type");
        };
    }

    private static BigDecimal number(JsonNode value) {
        if (value.isNumber()) return value.decimalValue();
        if (value.isTextual()) return new BigDecimal(value.textValue());
        throw new IllegalArgumentException("Expected number");
    }
}
