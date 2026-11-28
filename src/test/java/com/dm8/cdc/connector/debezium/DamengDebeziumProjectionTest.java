package com.dm8.cdc.connector.debezium;

import org.apache.flink.cdc.common.event.DataChangeEvent;
import org.apache.flink.cdc.common.event.OperationType;
import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.common.schema.Schema;
import org.apache.flink.cdc.common.types.DataTypes;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.math.BigDecimal;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class DamengDebeziumProjectionTest {
    private final DamengDebeziumProjection projection = new DamengDebeziumProjection(Map.of(
            TableId.tableId("APP", "ORDERS"), Schema.newBuilder()
                    .physicalColumn("ID", DataTypes.BIGINT().notNull())
                    .physicalColumn("AMOUNT", DataTypes.DECIMAL(20, 2))
                    .primaryKey("ID").build()));

    @Test
    void changedKeyDeletesOldRowBeforeWritingNewRow() throws IOException {
        var events = projection.convert(change("""
                "op":"u","before":{"ID":1,"AMOUNT":"12.00"},
                "after":{"ID":2,"AMOUNT":"9007199254740993.01"}
                """));
        var delete = assertInstanceOf(DataChangeEvent.class, events.get(0));
        var insert = assertInstanceOf(DataChangeEvent.class, events.get(1));
        assertEquals(OperationType.DELETE, delete.op());
        assertEquals(1, delete.before().getLong(0));
        assertEquals(OperationType.INSERT, insert.op());
        assertEquals(2, insert.after().getLong(0));
        assertEquals(new BigDecimal("9007199254740993.01"),
                insert.after().getDecimal(1, 20, 2).toBigDecimal());
    }

    @Test
    void permitsUnavailableBeforeLobOnlyWithKeyAndWorkerFlag() throws IOException {
        var events = projection.convert(change("""
                "op":"u","dm8LobBeforeUnavailable":true,"before":{"ID":1},
                "after":{"ID":1,"AMOUNT":"12.00"}
                """));
        var update = assertInstanceOf(DataChangeEvent.class, events.get(0));
        assertEquals(OperationType.UPDATE, update.op());
        assertEquals(1, update.before().getLong(0));
        assertTrue(update.before().isNullAt(1));

        assertThrows(IOException.class, () -> projection.convert(change("""
                "op":"u","before":{"ID":1},"after":{"ID":1,"AMOUNT":"12.00"}
                """)));
        assertThrows(IOException.class, () -> projection.convert(change("""
                "op":"u","dm8LobBeforeUnavailable":true,"before":{},
                "after":{"ID":1,"AMOUNT":"12.00"}
                """)));
    }

    @Test
    void rejectsMissingDeleteKeyAndValuesThatWouldRound() {
        assertThrows(IOException.class, () -> projection.convert(change("""
                "op":"d","before":{"AMOUNT":"12.00"}
                """)));
        assertThrows(IOException.class, () -> projection.convert(change("""
                "op":"c","after":{"ID":1,"AMOUNT":"12.001"}
                """)));
    }

    @Test
    void kingbaseUsesRecordKeyForMissingBeforeAndRejectsUnavailableAfter() throws IOException {
        var kingbase = new DamengDebeziumProjection(Map.of(
                TableId.tableId("APP", "ORDERS"), Schema.newBuilder()
                        .physicalColumn("ID", DataTypes.BIGINT().notNull())
                        .physicalColumn("BODY", DataTypes.STRING().notNull())
                        .primaryKey("ID").build()), true);
        String key = "{\"payload\":{\"ID\":1}}";
        var frame = change("""
                "op":"u","before":null,"after":{"ID":1,"BODY":"replacement"}
                """);
        var update = assertInstanceOf(DataChangeEvent.class, kingbase.convert(
                new DirectCaptureProtocol.Change(1, frame.destination(), key, frame.value())).get(0));
        assertEquals(OperationType.UPDATE, update.op());
        assertEquals(1, update.before().getLong(0));
        assertEquals("replacement", update.after().getString(1).toString());
        assertThrows(IOException.class, () -> kingbase.convert(change("""
                "op":"u","before":{"ID":1},"after":{"ID":1,"BODY":"__debezium_unavailable_value"}
                """)));
    }

    private static DirectCaptureProtocol.Change change(String fields) {
        return new DirectCaptureProtocol.Change(1, "dm.APP.ORDERS", null,
                "{\"payload\":{\"source\":{\"schema\":\"APP\",\"table\":\"ORDERS\"}," + fields + "}}");
    }
}
