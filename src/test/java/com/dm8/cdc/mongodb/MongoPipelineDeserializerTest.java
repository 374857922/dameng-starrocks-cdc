package com.dm8.cdc.mongodb;

import static org.apache.flink.cdc.connectors.mongodb.internal.MongoDBEnvelope.SOURCE_RECORD_VALUE_SCHEMA;
import static org.junit.jupiter.api.Assertions.*;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.flink.cdc.common.event.CreateTableEvent;
import org.apache.flink.cdc.common.event.DataChangeEvent;
import org.apache.flink.cdc.common.event.Event;
import org.apache.flink.cdc.common.event.OperationType;
import org.apache.flink.cdc.connectors.shaded.org.apache.kafka.connect.data.Struct;
import org.apache.flink.cdc.connectors.shaded.org.apache.kafka.connect.source.SourceRecord;
import org.apache.flink.util.Collector;
import org.junit.jupiter.api.Test;

class MongoPipelineDeserializerTest {
    @Test
    void emitsSchemaAndChangesAndRejectsMissingAfterImage() {
        var decoder = new MongoPipelineDeserializer();
        List<Event> events = new ArrayList<>();
        Collector<Event> output = collector(events);

        decoder.deserialize(record("insert", "{\"_id\":\"row\",\"nested\":{\"n\":1}}"), output);
        decoder.deserialize(record("update", "{\"_id\":\"row\",\"nested\":{\"n\":2}}"), output);
        decoder.deserialize(record("delete", null), output);

        assertInstanceOf(CreateTableEvent.class, events.get(0));
        assertEquals(OperationType.INSERT, ((DataChangeEvent) events.get(1)).op());
        assertEquals(OperationType.REPLACE, ((DataChangeEvent) events.get(2)).op());
        assertEquals(OperationType.DELETE, ((DataChangeEvent) events.get(3)).op());
        assertThrows(IllegalStateException.class, () -> decoder.deserialize(record("replace", null), output));
        assertThrows(IllegalStateException.class, () -> decoder.deserialize(record("insert", null), output));
        assertEquals(4, events.size());
    }

    @Test
    void updateWhoseDocumentWasDeletedBeforeLookupIsSkippedAndDeleteConverges() {
        var decoder = new MongoPipelineDeserializer();
        List<Event> events = new ArrayList<>();
        Collector<Event> output = collector(events);

        decoder.deserialize(record("insert", "{\"_id\":\"row\",\"n\":1}"), output);
        decoder.deserialize(record("update", null), output);
        decoder.deserialize(record("update", " "), output);
        decoder.deserialize(record("delete", null), output);

        assertEquals(3, events.size());
        assertInstanceOf(CreateTableEvent.class, events.get(0));
        assertEquals(OperationType.INSERT, ((DataChangeEvent) events.get(1)).op());
        assertEquals(OperationType.DELETE, ((DataChangeEvent) events.get(2)).op());
    }

    private static Collector<Event> collector(List<Event> events) {
        return new Collector<>() {
            public void collect(Event event) {
                events.add(event);
            }

            public void close() {}
        };
    }

    private static SourceRecord record(String operation, String document) {
        var schema = SOURCE_RECORD_VALUE_SCHEMA;
        var namespace = new Struct(schema.field("ns").schema()).put("db", "app").put("coll", "items");
        var payload = new Struct(schema)
                .put("ns", namespace)
                .put("operationType", operation)
                .put("fullDocument", document)
                .put("documentKey", "{\"_id\":\"row\"}");
        return new SourceRecord(Map.of(), Map.of(), "app.items", schema, payload);
    }
}
