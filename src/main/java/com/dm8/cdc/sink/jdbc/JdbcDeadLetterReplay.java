package com.dm8.cdc.sink.jdbc;

import com.dm8.cdc.connector.schema.DamengTypeMapper;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.cdc.common.data.RecordData;
import org.apache.flink.cdc.common.event.CreateTableEvent;
import org.apache.flink.cdc.common.event.DataChangeEvent;
import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.common.schema.Schema;
import org.apache.flink.cdc.common.types.DataType;
import org.apache.flink.cdc.common.types.DataTypes;
import org.apache.flink.cdc.common.types.RowType;
import org.apache.flink.cdc.composer.definition.SinkDef;
import org.apache.flink.cdc.runtime.typeutils.BinaryRecordDataGenerator;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

/** Replays a manually corrected single-event JSON file into its original JDBC target. */
public final class JdbcDeadLetterReplay {
    private JdbcDeadLetterReplay() {}

    public static void replay(Path file, SinkDef sink) throws IOException {
        if (!"jdbc".equals(sink.getType())) {
            throw new IllegalArgumentException("Replay requires the original JDBC pipeline YAML");
        }
        var config = sink.getConfig();
        JsonNode entry = new ObjectMapper().readTree(file.toFile());
        if (entry.path("version").asInt() != 1
                || !JdbcEventSinkWriter.targetFingerprint(config.get(JdbcDataSinkOptions.URL)).equals(entry.path("targetFingerprint").asText())) {
            throw new IllegalArgumentException("Dead letter version or target URL does not match");
        }
        TableId table = TableId.parse(entry.required("table").asText());
        List<String> keys = new ArrayList<>();
        entry.required("primaryKeys").forEach(key -> keys.add(key.asText()));
        if (keys.isEmpty()) {
            throw new IllegalArgumentException("Replay requires a primary key for idempotent writes");
        }

        var schemaBuilder = Schema.newBuilder();
        for (JsonNode column : entry.required("columns")) {
            String name = column.required("name").asText();
            DataType type = columnType(column);
            schemaBuilder.physicalColumn(name, keys.contains(name) ? type.notNull() : type);
        }
        Schema schema = schemaBuilder.primaryKey(keys).build();
        RecordData before = record(schema, entry.required("before"));
        RecordData after = record(schema, entry.required("after"));
        String operation = entry.required("operation").asText();
        var event = switch (operation) {
            case "INSERT", "REPLACE" -> DataChangeEvent.insertEvent(table, requireRow(after, "after"));
            case "UPDATE" -> DataChangeEvent.updateEvent(table, requireRow(before, "before"), requireRow(after, "after"));
            case "DELETE" -> DataChangeEvent.deleteEvent(table, requireRow(before, "before"));
            default -> throw new IllegalArgumentException("Unknown dead letter operation: " + operation);
        };
        var jdbc = new JdbcSinkConfig(
                config.get(JdbcDataSinkOptions.DIALECT), config.get(JdbcDataSinkOptions.URL),
                config.get(JdbcDataSinkOptions.USERNAME), config.get(JdbcDataSinkOptions.PASSWORD),
                1, 1000, false, false);
        try (var writer = new JdbcEventSinkWriter(jdbc)) {
            writer.write(new CreateTableEvent(table, schema), null);
            writer.write(event, null);
        } catch (IOException e) {
            throw e;
        } catch (Exception e) {
            throw new IOException("Could not replay JDBC dead letter", e);
        }
    }

    private static RecordData requireRow(RecordData row, String name) {
        if (row == null) {
            throw new IllegalArgumentException("Missing row image: " + name);
        }
        return row;
    }

    private static RecordData record(Schema schema, JsonNode image) throws IOException {
        if (image.isNull()) {
            return null;
        }
        var columns = schema.getColumns();
        Object[] values = new Object[columns.size()];
        for (int index = 0; index < columns.size(); index++) {
            var column = columns.get(index);
            var value = image.required(column.getName());
            if (value.isNull()) {
                if (schema.primaryKeys().contains(column.getName())) {
                    throw new IllegalArgumentException("Null primary key: " + column.getName());
                }
                continue;
            }
            Object raw = switch (column.getType().getTypeRoot()) {
                case BINARY, VARBINARY -> value.binaryValue();
                default -> value.asText();
            };
            values[index] = DamengTypeMapper.convertValue(raw, column.getType());
        }
        return new BinaryRecordDataGenerator((RowType) schema.toRowDataType()).generate(values);
    }

    private static DataType columnType(JsonNode column) {
        String type = column.required("type").asText();
        int precision = column.path("precision").asInt();
        return switch (type) {
            case "BOOLEAN" -> DataTypes.BOOLEAN();
            case "TINYINT" -> DataTypes.TINYINT();
            case "SMALLINT" -> DataTypes.SMALLINT();
            case "INTEGER" -> DataTypes.INT();
            case "BIGINT" -> DataTypes.BIGINT();
            case "FLOAT" -> DataTypes.FLOAT();
            case "DOUBLE" -> DataTypes.DOUBLE();
            case "DECIMAL" -> DataTypes.DECIMAL(precision, column.path("scale").asInt());
            case "CHAR", "VARCHAR" -> DataTypes.STRING();
            case "BINARY", "VARBINARY" -> DataTypes.BYTES();
            case "DATE" -> DataTypes.DATE();
            case "TIME_WITHOUT_TIME_ZONE" -> DataTypes.TIME(precision);
            case "TIMESTAMP_WITHOUT_TIME_ZONE" -> DataTypes.TIMESTAMP(precision);
            default -> throw new IllegalArgumentException("Unsupported column type for replay: " + type);
        };
    }
}
