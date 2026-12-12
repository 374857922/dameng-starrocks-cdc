package com.dm8.cdc.flinksource;

import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.flink.cdc.common.event.CreateTableEvent;
import org.apache.flink.cdc.common.event.DataChangeEvent;
import org.apache.flink.cdc.common.event.Event;
import org.apache.flink.cdc.common.event.SchemaChangeEvent;
import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.common.schema.Schema;
import org.apache.flink.cdc.common.types.DataField;
import org.apache.flink.cdc.common.types.RowType;
import org.apache.flink.cdc.connectors.shaded.org.apache.kafka.connect.data.Field;
import org.apache.flink.cdc.connectors.shaded.org.apache.kafka.connect.data.Struct;
import org.apache.flink.cdc.connectors.shaded.org.apache.kafka.connect.source.SourceRecord;
import org.apache.flink.cdc.debezium.event.DebeziumEventDeserializationSchema;
import org.apache.flink.cdc.debezium.event.DebeziumSchemaDataTypeInference;
import org.apache.flink.cdc.debezium.table.DebeziumChangelogMode;
import org.apache.flink.util.Collector;

/**
 * Converts Debezium change records (op {@code c}/{@code r}/{@code u}/{@code d}) of the official Db2 and Vitess
 * sources into pipeline events. Value conversion is Flink CDC's own {@link DebeziumEventDeserializationSchema}; the
 * table schema is inferred from the record's row struct and its primary key from the record key schema. A
 * {@link CreateTableEvent} is emitted before the first change of every table seen by this (per-subtask) instance.
 *
 * <p>Tables without a primary key (no record key) fail. Schema-change (DDL), truncate, heartbeat and transaction
 * records are ignored: schema evolution is not supported by these adapters, so a DDL on a captured table requires a
 * pipeline restart.
 */
final class DebeziumPipelineDeserializer extends DebeziumEventDeserializationSchema {
    private static final long serialVersionUID = 1L;

    private final String namespaceField;
    private transient Set<TableId> announced;

    /**
     * @param namespaceField field of the Debezium {@code source} struct holding the table namespace:
     *                       {@code schema} for Db2, {@code keyspace} for Vitess
     */
    DebeziumPipelineDeserializer(String namespaceField) {
        super(new DebeziumSchemaDataTypeInference(), DebeziumChangelogMode.ALL);
        this.namespaceField = namespaceField;
    }

    @Override
    public void deserialize(SourceRecord record, Collector<Event> out) throws Exception {
        if (!isDataChangeRecord(record)) {
            return;
        }
        TableId table = getTableId(record);
        if (announced == null) {
            announced = new HashSet<>();
        }
        if (!announced.contains(table)) {
            out.collect(new CreateTableEvent(table, inferSchema(table, record)));
            announced.add(table);
        }
        for (DataChangeEvent event : deserializeDataChangeRecord(record)) {
            out.collect(event);
        }
    }

    Schema inferSchema(TableId table, SourceRecord record) {
        Struct value = (Struct) record.value();
        Struct row = value.getStruct("after") != null ? value.getStruct("after") : value.getStruct("before");
        if (row == null) {
            throw new IllegalStateException(
                    "Change record for " + table + " carries neither a before nor an after image");
        }
        if (record.keySchema() == null || record.keySchema().fields().isEmpty()) {
            throw new IllegalStateException("Table " + table + " has no primary key; Flink CDC pipeline sources "
                    + "require a primary key on every captured table");
        }
        List<String> primaryKey =
                record.keySchema().fields().stream().map(Field::name).toList();
        RowType rowType = (RowType) schemaDataTypeInference.infer(row, row.schema());
        Schema.Builder schema = Schema.newBuilder();
        for (DataField field : rowType.getFields()) {
            schema.physicalColumn(field.getName(), field.getType());
        }
        for (String column : primaryKey) {
            if (!rowType.getFieldNames().contains(column)) {
                throw new IllegalStateException(
                        "Primary key column " + column + " of " + table + " is missing from the change record");
            }
        }
        return schema.primaryKey(primaryKey).build();
    }

    @Override
    protected boolean isDataChangeRecord(SourceRecord record) {
        if (!(record.value() instanceof Struct value)
                || record.valueSchema() == null
                || record.valueSchema().field("op") == null
                || record.valueSchema().field("source") == null) {
            return false;
        }
        String op = value.getString("op");
        return "c".equals(op) || "r".equals(op) || "u".equals(op) || "d".equals(op);
    }

    @Override
    protected boolean isSchemaChangeRecord(SourceRecord record) {
        return false;
    }

    @Override
    protected List<SchemaChangeEvent> deserializeSchemaChangeRecord(SourceRecord record) {
        return List.of();
    }

    @Override
    protected TableId getTableId(SourceRecord record) {
        Struct source = ((Struct) record.value()).getStruct("source");
        String namespace = source.getString(namespaceField);
        String table = source.getString("table");
        if (namespace == null || table == null) {
            throw new IllegalStateException("Debezium source info lacks " + namespaceField + "/table: " + source);
        }
        return TableId.tableId(namespace, table);
    }

    @Override
    protected Map<String, String> getMetadata(SourceRecord record) {
        return Map.of();
    }
}
