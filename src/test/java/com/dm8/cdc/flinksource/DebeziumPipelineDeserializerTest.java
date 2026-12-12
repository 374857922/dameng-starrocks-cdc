package com.dm8.cdc.flinksource;

import static org.junit.jupiter.api.Assertions.*;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.flink.cdc.common.event.CreateTableEvent;
import org.apache.flink.cdc.common.event.DataChangeEvent;
import org.apache.flink.cdc.common.event.Event;
import org.apache.flink.cdc.common.event.OperationType;
import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.connectors.shaded.org.apache.kafka.connect.data.Decimal;
import org.apache.flink.cdc.connectors.shaded.org.apache.kafka.connect.data.Schema;
import org.apache.flink.cdc.connectors.shaded.org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.flink.cdc.connectors.shaded.org.apache.kafka.connect.data.Struct;
import org.apache.flink.cdc.connectors.shaded.org.apache.kafka.connect.source.SourceRecord;
import org.apache.flink.util.Collector;
import org.junit.jupiter.api.Test;

class DebeziumPipelineDeserializerTest {
    private static final Schema ROW = SchemaBuilder.struct()
            .name("db2.DB2INST1.ORDERS.Value")
            .field("ID", Schema.INT64_SCHEMA)
            .field("NAME", Schema.OPTIONAL_STRING_SCHEMA)
            .field(
                    "AMOUNT",
                    Decimal.builder(2)
                            .parameter("connect.decimal.precision", "10")
                            .optional()
                            .build())
            .optional()
            .build();
    private static final Schema KEY =
            SchemaBuilder.struct().field("ID", Schema.INT64_SCHEMA).build();

    @Test
    void announcesSchemaOnceThenConvertsSnapshotInsertUpdateDelete() throws Exception {
        var decoder = new DebeziumPipelineDeserializer("schema");
        List<Event> events = new ArrayList<>();
        Collector<Event> out = collector(events);

        decoder.deserialize(record("schema", "DB2INST1", "r", null, row(1, "a", "1.50"), true), out);
        decoder.deserialize(record("schema", "DB2INST1", "c", null, row(2, "b", "2.00"), true), out);
        decoder.deserialize(record("schema", "DB2INST1", "u", row(2, "b", "2.00"), row(2, "c", "3.25"), true), out);
        decoder.deserialize(record("schema", "DB2INST1", "d", row(1, "a", "1.50"), null, true), out);

        assertEquals(5, events.size());
        var create = assertInstanceOf(CreateTableEvent.class, events.get(0));
        assertEquals(TableId.tableId("DB2INST1", "ORDERS"), create.tableId());
        assertEquals(List.of("ID", "NAME", "AMOUNT"), create.getSchema().getColumnNames());
        assertEquals(List.of("ID"), create.getSchema().primaryKeys());
        assertFalse(create.getSchema().getColumns().get(0).getType().isNullable());

        var snapshot = (DataChangeEvent) events.get(1);
        assertEquals(OperationType.INSERT, snapshot.op());
        assertEquals(1L, snapshot.after().getLong(0));
        assertEquals("a", snapshot.after().getString(1).toString());
        assertEquals(
                new BigDecimal("1.50"), snapshot.after().getDecimal(2, 10, 2).toBigDecimal());

        assertEquals(OperationType.INSERT, ((DataChangeEvent) events.get(2)).op());

        var update = (DataChangeEvent) events.get(3);
        assertEquals(OperationType.UPDATE, update.op());
        assertEquals("b", update.before().getString(1).toString());
        assertEquals("c", update.after().getString(1).toString());
        assertEquals(new BigDecimal("3.25"), update.after().getDecimal(2, 10, 2).toBigDecimal());

        var delete = (DataChangeEvent) events.get(4);
        assertEquals(OperationType.DELETE, delete.op());
        assertEquals(1L, delete.before().getLong(0));
    }

    @Test
    void usesVitessKeyspaceAsNamespaceAndIgnoresNonDataRecords() throws Exception {
        var decoder = new DebeziumPipelineDeserializer("keyspace");
        List<Event> events = new ArrayList<>();
        Collector<Event> out = collector(events);

        Schema heartbeat =
                SchemaBuilder.struct().field("ts_ms", Schema.INT64_SCHEMA).build();
        decoder.deserialize(
                new SourceRecord(Map.of(), Map.of(), "heartbeat", heartbeat, new Struct(heartbeat).put("ts_ms", 1L)),
                out);
        decoder.deserialize(
                new SourceRecord(Map.of(), Map.of(), "tombstone", KEY, new Struct(KEY).put("ID", 1L), null, null), out);
        decoder.deserialize(record("keyspace", "commerce", "c", null, row(1, "a", "1.00"), true), out);

        assertEquals(2, events.size());
        assertEquals(TableId.tableId("commerce", "ORDERS"), ((CreateTableEvent) events.get(0)).tableId());
        assertEquals(TableId.tableId("commerce", "ORDERS"), ((DataChangeEvent) events.get(1)).tableId());
    }

    @Test
    void rejectsTablesWithoutPrimaryKey() {
        var decoder = new DebeziumPipelineDeserializer("schema");
        List<Event> events = new ArrayList<>();
        var error = assertThrows(
                IllegalStateException.class,
                () -> decoder.deserialize(
                        record("schema", "DB2INST1", "c", null, row(1, "a", "1.00"), false), collector(events)));
        assertTrue(error.getMessage().contains("no primary key"), error.getMessage());
        assertTrue(events.isEmpty());
    }

    private static Struct row(long id, String name, String amount) {
        return new Struct(ROW).put("ID", id).put("NAME", name).put("AMOUNT", new BigDecimal(amount));
    }

    private static SourceRecord record(
            String namespaceField, String namespace, String op, Struct before, Struct after, boolean withKey) {
        Schema source = SchemaBuilder.struct()
                .field(namespaceField, Schema.STRING_SCHEMA)
                .field("table", Schema.STRING_SCHEMA)
                .build();
        Schema envelope = SchemaBuilder.struct()
                .name("db2.DB2INST1.ORDERS.Envelope")
                .field("before", ROW)
                .field("after", ROW)
                .field("source", source)
                .field("op", Schema.STRING_SCHEMA)
                .field("ts_ms", Schema.OPTIONAL_INT64_SCHEMA)
                .build();
        Struct value = new Struct(envelope)
                .put("before", before)
                .put("after", after)
                .put("source", new Struct(source).put(namespaceField, namespace).put("table", "ORDERS"))
                .put("op", op)
                .put("ts_ms", 0L);
        Struct image = after != null ? after : before;
        return withKey
                ? new SourceRecord(
                        Map.of(),
                        Map.of(),
                        "orders",
                        KEY,
                        new Struct(KEY).put("ID", image.getInt64("ID")),
                        envelope,
                        value)
                : new SourceRecord(Map.of(), Map.of(), "orders", null, null, envelope, value);
    }

    private static Collector<Event> collector(List<Event> events) {
        return new Collector<>() {
            @Override
            public void collect(Event event) {
                events.add(event);
            }

            @Override
            public void close() {}
        };
    }
}
