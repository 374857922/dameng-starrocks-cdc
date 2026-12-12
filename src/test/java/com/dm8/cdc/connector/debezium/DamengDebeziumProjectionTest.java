package com.dm8.cdc.connector.debezium;

import static org.junit.jupiter.api.Assertions.*;

import java.io.IOException;
import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.flink.cdc.common.event.AddColumnEvent;
import org.apache.flink.cdc.common.event.AlterColumnTypeEvent;
import org.apache.flink.cdc.common.event.CreateTableEvent;
import org.apache.flink.cdc.common.event.DataChangeEvent;
import org.apache.flink.cdc.common.event.DropColumnEvent;
import org.apache.flink.cdc.common.event.OperationType;
import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.common.event.TruncateTableEvent;
import org.apache.flink.cdc.common.schema.Schema;
import org.apache.flink.cdc.common.types.DataTypes;
import org.junit.jupiter.api.Test;

class DamengDebeziumProjectionTest {
    private static final TableId ORDERS = TableId.tableId("APP", "ORDERS");
    private static final Schema ORDERS_SCHEMA = Schema.newBuilder()
            .physicalColumn("ID", DataTypes.BIGINT().notNull())
            .physicalColumn("AMOUNT", DataTypes.DECIMAL(20, 2))
            .primaryKey("ID")
            .build();

    private final DamengDebeziumProjection projection = new DamengDebeziumProjection(Map.of(ORDERS, ORDERS_SCHEMA));

    @Test
    void changedKeyDeletesOldRowBeforeWritingNewRow() throws IOException {
        var events = projection.convert(
                change(
                        """
                "op":"u","before":{"ID":1,"AMOUNT":"12.00"},
                "after":{"ID":2,"AMOUNT":"9007199254740993.01"}
                """));
        var delete = assertInstanceOf(DataChangeEvent.class, events.get(0));
        var insert = assertInstanceOf(DataChangeEvent.class, events.get(1));
        assertEquals(OperationType.DELETE, delete.op());
        assertEquals(1, delete.before().getLong(0));
        assertEquals(OperationType.INSERT, insert.op());
        assertEquals(2, insert.after().getLong(0));
        assertEquals(
                new BigDecimal("9007199254740993.01"),
                insert.after().getDecimal(1, 20, 2).toBigDecimal());
    }

    @Test
    void missingNullableColumnsBecomeNullButKeysStayRequired() throws IOException {
        var events = projection.convert(
                change(
                        """
                "op":"u","dm8LobBeforeUnavailable":true,"before":{"ID":1},
                "after":{"ID":1,"AMOUNT":"12.00"}
                """));
        var update = assertInstanceOf(DataChangeEvent.class, events.get(0));
        assertEquals(OperationType.UPDATE, update.op());
        assertEquals(1, update.before().getLong(0));
        assertTrue(update.before().isNullAt(1));

        var insert = assertInstanceOf(
                DataChangeEvent.class,
                projection
                        .convert(change("""
                "op":"c","after":{"ID":3}
                """))
                        .get(0));
        assertTrue(insert.after().isNullAt(1));

        var missingKey = assertThrows(
                IOException.class,
                () -> projection.convert(
                        change(
                                """
                "op":"u","dm8LobBeforeUnavailable":true,"before":{},
                "after":{"ID":1,"AMOUNT":"12.00"}
                """)));
        assertTrue(missingKey.getMessage().contains("ID"), missingKey.getMessage());
    }

    @Test
    void rejectsMissingDeleteKeyAndValuesThatWouldRound() {
        assertThrows(
                IOException.class,
                () -> projection.convert(
                        change("""
                "op":"d","before":{"AMOUNT":"12.00"}
                """)));
        var rounding = assertThrows(
                IOException.class,
                () -> projection.convert(
                        change("""
                "op":"c","after":{"ID":1,"AMOUNT":"12.001"}
                """)));
        assertTrue(rounding.getMessage().contains("AMOUNT"), rounding.getMessage());
        assertFalse(rounding.getMessage().contains("12.001"), "row values must not be logged");
    }

    @Test
    void unknownColumnBeforeAnySchemaChangeFailsWithItsName() {
        var error = assertThrows(
                IOException.class,
                () -> projection.convert(change(
                        """
                "op":"c","after":{"ID":1,"AMOUNT":"1.00","NOTE":"x"}
                """)));
        assertTrue(error.getMessage().contains("[NOTE]"), error.getMessage());
        assertTrue(error.getMessage().contains("APP.ORDERS"), error.getMessage());
    }

    @Test
    void kingbaseUsesRecordKeyForMissingBeforeAndRejectsUnavailableAfter() throws IOException {
        var kingbase = new DamengDebeziumProjection(
                Map.of(
                        ORDERS,
                        Schema.newBuilder()
                                .physicalColumn("ID", DataTypes.BIGINT().notNull())
                                .physicalColumn("BODY", DataTypes.STRING().notNull())
                                .primaryKey("ID")
                                .build()),
                true,
                0);
        String key = "{\"payload\":{\"ID\":1}}";
        var frame = change(
                """
                "op":"u","before":null,"after":{"ID":1,"BODY":"replacement"}
                """);
        var update = assertInstanceOf(
                DataChangeEvent.class,
                kingbase.convert(new DirectCaptureProtocol.Change(1, frame.destination(), key, frame.value()))
                        .get(0));
        assertEquals(OperationType.UPDATE, update.op());
        assertEquals(1, update.before().getLong(0));
        assertEquals("replacement", update.after().getString(1).toString());
        assertThrows(
                IOException.class,
                () -> kingbase.convert(
                        change(
                                """
                "op":"u","before":{"ID":1},"after":{"ID":1,"BODY":"__debezium_unavailable_value"}
                """)));
    }

    @Test
    void convertsDebeziumTemporalRepresentations() throws IOException {
        var temporal = temporalProjection();
        var row = assertInstanceOf(
                        DataChangeEvent.class,
                        temporal.convert(
                                        envelope(
                                                "EVENTS",
                                                """
                {"field":"ID","type":"int64"},{"field":"D","type":"int32","name":"io.debezium.time.Date"},
                {"field":"T","type":"int32","name":"io.debezium.time.Time"},
                {"field":"TS","type":"int64","name":"io.debezium.time.MicroTimestamp"},
                {"field":"LTZ","type":"string","name":"io.debezium.time.ZonedTimestamp"}
                """,
                                                """
                "op":"c","after":{"ID":1,"D":19723,"T":3723004,"TS":1704164645123456,
                "LTZ":"2024-01-02T03:04:05.123456+08:00"}
                """))
                                .get(0))
                .after();
        assertEquals(LocalDate.of(2024, 1, 1), row.getDate(1).toLocalDate());
        assertEquals(LocalTime.of(1, 2, 3, 4_000_000), row.getTime(2).toLocalTime());
        assertEquals(
                LocalDateTime.of(2024, 1, 2, 3, 4, 5, 123_456_000),
                row.getTimestamp(3, 6).toLocalDateTime());
        assertEquals(
                Instant.parse("2024-01-01T19:04:05.123456Z"),
                row.getLocalZonedTimestampData(4, 6).toInstant());

        // Oracle-style DATE as epoch millis and TIME as micros or nanos of day.
        row = assertInstanceOf(
                        DataChangeEvent.class,
                        temporal.convert(
                                        envelope(
                                                "EVENTS",
                                                """
                {"field":"ID","type":"int64"},{"field":"D","type":"int64","name":"io.debezium.time.Timestamp"},
                {"field":"T","type":"int64","name":"io.debezium.time.MicroTime"}
                """,
                                                """
                "op":"c","after":{"ID":2,"D":1704067200000,"T":3723004000}
                """))
                                .get(0))
                .after();
        assertEquals(LocalDate.of(2024, 1, 1), row.getDate(1).toLocalDate());
        assertEquals(LocalTime.of(1, 2, 3, 4_000_000), row.getTime(2).toLocalTime());
        row = assertInstanceOf(
                        DataChangeEvent.class,
                        temporal.convert(
                                        envelope(
                                                "EVENTS",
                                                """
                {"field":"ID","type":"int64"},{"field":"T","type":"int64","name":"io.debezium.time.NanoTime"}
                """,
                                                """
                "op":"c","after":{"ID":3,"T":3723004000000}
                """))
                                .get(0))
                .after();
        assertEquals(LocalTime.of(1, 2, 3, 4_000_000), row.getTime(2).toLocalTime());
    }

    @Test
    void rejectsAmbiguousOrLossyTemporalValues() {
        var temporal = temporalProjection();
        var timeOfDay = assertThrows(
                IOException.class,
                () -> temporal.convert(envelope(
                        "EVENTS",
                        """
                {"field":"ID","type":"int64"},{"field":"D","type":"int64","name":"io.debezium.time.Timestamp"}
                """,
                        """
                "op":"c","after":{"ID":1,"D":1704067201000}
                """)));
        assertTrue(timeOfDay.getMessage().contains("column D"), timeOfDay.getMessage());
        var noRepresentation = assertThrows(
                IOException.class,
                () -> temporal.convert(envelope(
                        "EVENTS",
                        "{\"field\":\"ID\",\"type\":\"int64\"}",
                        """
                "op":"c","after":{"ID":1,"D":19723}
                """)));
        assertTrue(noRepresentation.getMessage().contains("representation"), noRepresentation.getMessage());
        assertThrows(
                IOException.class,
                () -> temporal.convert(envelope(
                        "EVENTS",
                        """
                {"field":"ID","type":"int64"},{"field":"LTZ","type":"int64","name":"io.debezium.time.Timestamp"}
                """,
                        """
                "op":"c","after":{"ID":1,"LTZ":1704067200000}
                """)));
    }

    @Test
    void streamingDdlBecomesSchemaChangeEventsAndUpdatesTheSchema() throws IOException {
        assertEquals(
                List.of(),
                projection.convert(schemaChange(
                        "APP",
                        "ORDERS",
                        true,
                        "ALTER",
                        true,
                        column("ID", "BIGINT", 19, null, false, 1, null),
                        column("AMOUNT", "DECIMAL", 20, 2, true, 2, null))));

        var add = assertInstanceOf(
                AddColumnEvent.class,
                single(projection.convert(schemaChange(
                        "APP",
                        "ORDERS",
                        false,
                        "ALTER",
                        true,
                        column("ID", "BIGINT", 19, null, false, 1, null),
                        column("AMOUNT", "DECIMAL", 20, 2, true, 2, null),
                        column("NOTE", "VARCHAR", 100, null, true, 3, "free text")))));
        assertEquals(ORDERS, add.tableId());
        assertEquals("NOTE", add.getAddedColumns().get(0).getAddColumn().getName());
        assertEquals(
                DataTypes.VARCHAR(100),
                add.getAddedColumns().get(0).getAddColumn().getType());
        assertEquals(
                AddColumnEvent.ColumnPosition.LAST, add.getAddedColumns().get(0).getPosition());

        var withNote = assertInstanceOf(
                DataChangeEvent.class,
                projection
                        .convert(
                                change(
                                        """
                "op":"c","after":{"ID":5,"AMOUNT":"1.00","NOTE":"hello"}
                """))
                        .get(0));
        assertEquals("hello", withNote.after().getString(2).toString());
        var withoutNote = assertInstanceOf(
                DataChangeEvent.class,
                projection
                        .convert(change(
                                """
                "op":"c","after":{"ID":6,"AMOUNT":"1.00"}
                """))
                        .get(0));
        assertTrue(withoutNote.after().isNullAt(2));

        // Only the comment changed: no event.
        assertEquals(
                List.of(),
                projection.convert(schemaChange(
                        "APP",
                        "ORDERS",
                        false,
                        "ALTER",
                        true,
                        column("ID", "BIGINT", 19, null, false, 1, "key"),
                        column("AMOUNT", "DECIMAL", 20, 2, true, 2, "money"),
                        column("NOTE", "VARCHAR", 100, null, true, 3, "other text"))));

        var alter = assertInstanceOf(
                AlterColumnTypeEvent.class,
                single(projection.convert(schemaChange(
                        "APP",
                        "ORDERS",
                        false,
                        "ALTER",
                        true,
                        column("ID", "BIGINT", 19, null, false, 1, null),
                        column("AMOUNT", "DECIMAL", 22, 2, true, 2, null),
                        column("NOTE", "VARCHAR", 100, null, true, 3, null)))));
        assertEquals(Map.of("AMOUNT", DataTypes.DECIMAL(22, 2)), alter.getTypeMapping());
        assertEquals(Map.of("AMOUNT", DataTypes.DECIMAL(20, 2)), alter.getOldTypeMapping());

        var drop = assertInstanceOf(
                DropColumnEvent.class,
                single(projection.convert(schemaChange(
                        "APP",
                        "ORDERS",
                        false,
                        "ALTER",
                        true,
                        column("ID", "BIGINT", 19, null, false, 1, null),
                        column("AMOUNT", "DECIMAL", 22, 2, true, 2, null)))));
        assertEquals(List.of("NOTE"), drop.getDroppedColumnNames());
        var afterDrop = assertInstanceOf(
                DataChangeEvent.class,
                projection
                        .convert(
                                change(
                                        """
                "op":"c","after":{"ID":7,"AMOUNT":"12345678901234567890.12"}
                """))
                        .get(0));
        assertEquals(2, afterDrop.after().getArity());
        assertEquals(
                new BigDecimal("12345678901234567890.12"),
                afterDrop.after().getDecimal(1, 22, 2).toBigDecimal());
        var droppedColumn = assertThrows(
                IOException.class,
                () -> projection.convert(
                        change(
                                """
                "op":"c","after":{"ID":8,"AMOUNT":"1.00","NOTE":"late"}
                """)));
        assertTrue(droppedColumn.getMessage().contains("[NOTE]"), droppedColumn.getMessage());

        var schemas = projection.schemas();
        assertEquals(
                List.of("ID", "AMOUNT"),
                ((CreateTableEvent) schemas.get(0)).getSchema().getColumnNames());
    }

    /** Observed live: the RestCloud DM connector emits no schema change record for streaming DDL. */
    @Test
    void rawJsonProjectionMatchesLegacyAndStillDetectsDdl() throws IOException {
        var mapper = new com.fasterxml.jackson.databind.ObjectMapper()
                .enable(com.fasterxml.jackson.databind.DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS);
        String id = sourceField("ID", "int64", "BIGINT", 19, 0, false);
        String amount = sourceField("AMOUNT", "string", "DECIMAL", 20, 2, true);
        String note = sourceField("NOTE", "string", "VARCHAR", 50, null, true);
        var legacy = envelope("ORDERS", id + "," + amount, "\"op\":\"c\",\"after\":{\"ID\":1,\"AMOUNT\":\"1.23\"}");
        var raw = new DirectCaptureProtocol.Change(
                legacy.batch(), legacy.destination(), null, null, null, mapper.readTree(legacy.value()));
        var a = assertInstanceOf(DataChangeEvent.class, single(projection.convert(legacy)));
        var b = assertInstanceOf(DataChangeEvent.class, single(projection.convert(raw)));
        assertEquals(a.after().getLong(0), b.after().getLong(0));
        assertEquals(a.after().getDecimal(1, 20, 2), b.after().getDecimal(1, 20, 2));
        var changed = envelope(
                "ORDERS",
                id + "," + amount + "," + note,
                "\"op\":\"c\",\"after\":{\"ID\":2,\"AMOUNT\":\"2.00\",\"NOTE\":\"中文\"}");
        var events = projection.convert(new DirectCaptureProtocol.Change(
                1, changed.destination(), null, null, null, mapper.readTree(changed.value())));
        assertInstanceOf(AddColumnEvent.class, events.get(0));
        assertEquals(
                "中文",
                assertInstanceOf(DataChangeEvent.class, events.get(1))
                        .after()
                        .getString(2)
                        .toString());
    }

    @Test
    void rowSchemaWithSourceTypesDrivesSchemaEvolution() throws IOException {
        String id = sourceField("ID", "int64", "BIGINT", 19, 0, false);
        String amount20 = sourceField("AMOUNT", "string", "DECIMAL", 20, 2, true);
        String note = sourceField("NOTE", "string", "VARCHAR", 50, null, true);

        // The first row only sets the baseline, even though its description differs from the catalog.
        var first = projection.convert(
                envelope("ORDERS", id + "," + amount20, "\"op\":\"c\",\"after\":{\"ID\":1,\"AMOUNT\":\"1.00\"}"));
        assertInstanceOf(DataChangeEvent.class, single(first));

        var added = projection.convert(envelope(
                "ORDERS",
                id + "," + amount20 + "," + note,
                "\"op\":\"c\",\"after\":{\"ID\":2,\"AMOUNT\":\"2.00\",\"NOTE\":\"hello\"}"));
        assertEquals(2, added.size(), added.toString());
        var add = assertInstanceOf(AddColumnEvent.class, added.get(0));
        assertEquals("NOTE", add.getAddedColumns().get(0).getAddColumn().getName());
        assertEquals(
                DataTypes.VARCHAR(50),
                add.getAddedColumns().get(0).getAddColumn().getType());
        assertEquals(
                "hello",
                assertInstanceOf(DataChangeEvent.class, added.get(1))
                        .after()
                        .getString(2)
                        .toString());

        var retyped = projection.convert(envelope(
                "ORDERS",
                id + "," + sourceField("AMOUNT", "string", "DECIMAL", 22, 2, true) + "," + note,
                "\"op\":\"u\",\"before\":{\"ID\":2},\"after\":{\"ID\":2,\"AMOUNT\":\"3.00\",\"NOTE\":null}"));
        var alter = assertInstanceOf(AlterColumnTypeEvent.class, retyped.get(0));
        assertEquals(Map.of("AMOUNT", DataTypes.DECIMAL(22, 2)), alter.getTypeMapping());

        var dropped = projection.convert(envelope(
                "ORDERS",
                id + "," + sourceField("AMOUNT", "string", "DECIMAL", 22, 2, true),
                "\"op\":\"c\",\"after\":{\"ID\":3,\"AMOUNT\":\"4.00\"}"));
        assertEquals(
                List.of("NOTE"),
                assertInstanceOf(DropColumnEvent.class, dropped.get(0)).getDroppedColumnNames());
        assertEquals(
                2,
                assertInstanceOf(DataChangeEvent.class, dropped.get(1)).after().getArity());

        var noKey = assertThrows(
                IOException.class,
                () -> projection.convert(envelope(
                        "ORDERS",
                        sourceField("AMOUNT", "string", "DECIMAL", 22, 2, true),
                        "\"op\":\"c\",\"after\":{\"AMOUNT\":\"5.00\"}")));
        assertTrue(noKey.getMessage().contains("drop of primary key column ID"), noKey.getMessage());
    }

    @Test
    void ignoresUncapturedTablesAndRejectsUnsupportedDdlOnce() throws IOException {
        assertEquals(List.of(), projection.convert(schemaChange("APP", "OTHER", false, "DROP", true)));
        var dropTable = assertThrows(
                IOException.class, () -> projection.convert(schemaChange("APP", "ORDERS", false, "DROP", true)));
        assertTrue(dropTable.getMessage().contains("DROP TABLE"), dropTable.getMessage());
        assertTrue(dropTable.getMessage().contains("APP.ORDERS"), dropTable.getMessage());
        var dropKey = assertThrows(
                IOException.class,
                () -> projection.convert(schemaChange(
                        "APP", "ORDERS", false, "ALTER", false, column("AMOUNT", "DECIMAL", 20, 2, true, 1, null))));
        assertTrue(dropKey.getMessage().contains("primary key"), dropKey.getMessage());
        var interval = assertThrows(
                IOException.class,
                () -> projection.convert(schemaChange(
                        "APP",
                        "ORDERS",
                        false,
                        "ALTER",
                        true,
                        column("ID", "BIGINT", 19, null, false, 1, null),
                        column("AMOUNT", "DECIMAL", 20, 2, true, 2, null),
                        column("SPAN", "INTERVAL DAY TO SECOND", 2, 6, true, 3, null))));
        assertTrue(interval.getMessage().contains("SPAN"), interval.getMessage());
        // A rejected DDL leaves the schema untouched.
        assertEquals(
                List.of("ID", "AMOUNT"),
                ((CreateTableEvent) projection.schemas().get(0)).getSchema().getColumnNames());
    }

    @Test
    void truncateBecomesTruncateTableEvent() throws IOException {
        var truncate = assertInstanceOf(
                TruncateTableEvent.class,
                single(projection.convert(
                        change("""
                "op":"t","before":null,"after":null
                """))));
        assertEquals(ORDERS, truncate.tableId());
    }

    @Test
    void checkpointStateRestoresSchemaAfterDdl() throws IOException {
        String initial = projection.snapshotState();
        projection.convert(change("""
                "op":"c","after":{"ID":4,"AMOUNT":"1.00"}
                """));
        assertSame(initial, projection.snapshotState(), "rows must not re-serialize the state");
        projection.convert(schemaChange(
                "APP",
                "ORDERS",
                false,
                "ALTER",
                true,
                column("ID", "BIGINT", 19, null, false, 1, null),
                column("AMOUNT", "DECIMAL", 20, 2, true, 2, null),
                column("NOTE", "VARCHAR", 100, null, true, 3, null)));
        assertNotEquals(initial, projection.snapshotState());
        assertSame(projection.snapshotState(), projection.snapshotState());
        var restored = DamengDebeziumProjection.restore(projection.snapshotState(), false, 0);
        assertEquals(
                List.of("ID", "AMOUNT", "NOTE"),
                ((CreateTableEvent) restored.schemas().get(0)).getSchema().getColumnNames());
        var row = assertInstanceOf(
                DataChangeEvent.class,
                restored.convert(
                                change(
                                        """
                "op":"c","after":{"ID":5,"AMOUNT":"1.00","NOTE":"hello"}
                """))
                        .get(0));
        assertEquals("hello", row.after().getString(2).toString());
        // The Debezium structure survives too: an unchanged structure emits nothing.
        assertEquals(
                List.of(),
                restored.convert(schemaChange(
                        "APP",
                        "ORDERS",
                        false,
                        "ALTER",
                        true,
                        column("ID", "BIGINT", 19, null, false, 1, null),
                        column("AMOUNT", "DECIMAL", 20, 2, true, 2, null),
                        column("NOTE", "VARCHAR", 100, null, true, 3, null))));
    }

    @Test
    void rejectsStringsAboveTheUtf8ByteLimitWithTableColumnAndKey() throws IOException {
        var limited = new DamengDebeziumProjection(
                Map.of(
                        ORDERS,
                        Schema.newBuilder()
                                .physicalColumn("ID", DataTypes.BIGINT().notNull())
                                .physicalColumn("BODY", DataTypes.STRING())
                                .primaryKey("ID")
                                .build()),
                false,
                10);
        assertInstanceOf(
                DataChangeEvent.class,
                limited.convert(change("""
                "op":"c","after":{"ID":7,"BODY":"中文中"}
                """))
                        .get(0));
        var error = assertThrows(
                IOException.class,
                () -> limited.convert(
                        change("""
                "op":"c","after":{"ID":7,"BODY":"中文中文"}
                """)));
        assertTrue(error.getMessage().contains("APP.ORDERS"), error.getMessage());
        assertTrue(error.getMessage().contains("column BODY is 12 UTF-8 bytes"), error.getMessage());
        assertTrue(error.getMessage().contains("ID=7"), error.getMessage());
        assertFalse(error.getMessage().contains("中文"), "row values must not be logged");
        // A DELETE only needs the key; the old oversized value in a before image is not checked.
        assertInstanceOf(
                DataChangeEvent.class,
                limited.convert(change(
                                """
                "op":"d","before":{"ID":7,"BODY":"中文中文"}
                """))
                        .get(0));
        assertEquals(4, DamengDebeziumProjection.utf8Length("😀", 1));
    }

    @Test
    void rejectsUnsupportedColumnTypesBeforeStart() {
        var error = assertThrows(
                IllegalArgumentException.class,
                () -> DamengDebeziumProjection.requireSupported(
                        ORDERS,
                        Schema.newBuilder()
                                .physicalColumn("ID", DataTypes.BIGINT().notNull())
                                .physicalColumn("TAGS", DataTypes.ARRAY(DataTypes.INT()))
                                .primaryKey("ID")
                                .build()));
        assertTrue(error.getMessage().contains("APP.ORDERS"), error.getMessage());
        assertTrue(error.getMessage().contains("TAGS"), error.getMessage());
    }

    @Test
    void splitIdentityIgnoresCommentsButNotTables() {
        var settings = Map.of(
                "name",
                "dm8-flink",
                "database.hostname",
                "db",
                "database.port",
                "5236",
                "database.password",
                "secret",
                "snapshot.mode",
                "initial");
        var commented = Schema.newBuilder()
                .physicalColumn("ID", DataTypes.BIGINT().notNull(), "old comment")
                .physicalColumn("AMOUNT", DataTypes.DECIMAL(20, 2))
                .primaryKey("ID")
                .comment("orders")
                .build();
        var recommented = Schema.newBuilder()
                .physicalColumn("ID", DataTypes.BIGINT().notNull(), "new comment")
                .physicalColumn("AMOUNT", DataTypes.DECIMAL(22, 2), "added comment")
                .primaryKey("ID")
                .comment("orders table")
                .build();
        String identity = new DirectDamengSource(settings, Map.of(ORDERS, commented), null).identity();
        assertEquals(identity, new DirectDamengSource(settings, Map.of(ORDERS, recommented), null).identity());
        var otherPassword = new LinkedHashMap<>(settings);
        otherPassword.put("database.password", "rotated");
        otherPassword.put("snapshot.mode", "schema_only");
        assertEquals(identity, new DirectDamengSource(otherPassword, Map.of(ORDERS, commented), null).identity());
        assertNotEquals(
                identity,
                new DirectDamengSource(
                                settings, Map.of(ORDERS, commented, TableId.tableId("APP", "ITEMS"), commented), null)
                        .identity());
        var otherHost = new LinkedHashMap<>(settings);
        otherHost.put("database.hostname", "db2");
        assertNotEquals(identity, new DirectDamengSource(otherHost, Map.of(ORDERS, commented), null).identity());
    }

    private static DamengDebeziumProjection temporalProjection() {
        return new DamengDebeziumProjection(Map.of(
                TableId.tableId("APP", "EVENTS"),
                Schema.newBuilder()
                        .physicalColumn("ID", DataTypes.BIGINT().notNull())
                        .physicalColumn("D", DataTypes.DATE())
                        .physicalColumn("T", DataTypes.TIME(3))
                        .physicalColumn("TS", DataTypes.TIMESTAMP(6))
                        .physicalColumn("LTZ", DataTypes.TIMESTAMP_LTZ(6))
                        .primaryKey("ID")
                        .build()));
    }

    private static <T> T single(List<T> values) {
        assertEquals(1, values.size(), values.toString());
        return values.get(0);
    }

    private static DirectCaptureProtocol.Change change(String fields) {
        return new DirectCaptureProtocol.Change(
                1,
                "dm.APP.ORDERS",
                null,
                "{\"payload\":{\"source\":{\"schema\":\"APP\",\"table\":\"ORDERS\"}," + fields + "}}");
    }

    private static DirectCaptureProtocol.Change envelope(String table, String afterFields, String payload) {
        return new DirectCaptureProtocol.Change(
                1,
                "dm.APP." + table,
                null,
                "{\"schema\":{\"type\":\"struct\",\"fields\":[{\"type\":\"struct\",\"field\":\"after\",\"fields\":["
                        + afterFields + "]}]},\"payload\":{\"source\":{\"schema\":\"APP\",\"table\":\"" + table + "\"},"
                        + payload + "}}");
    }

    /** A JsonConverter row field with the parameters added by {@code column.propagate.source.type}. */
    private static String sourceField(
            String name, String connectType, String sourceType, Integer length, Integer scale, boolean optional) {
        return "{\"type\":\"" + connectType + "\",\"optional\":" + optional + ",\"field\":\"" + name
                + "\",\"parameters\":{\"__debezium.source.column.type\":\"" + sourceType + "\""
                + (length == null ? "" : ",\"__debezium.source.column.length\":\"" + length + "\"")
                + (scale == null ? "" : ",\"__debezium.source.column.scale\":\"" + scale + "\"") + "}}";
    }

    private static String column(
            String name, String type, Integer length, Integer scale, boolean optional, int position, String comment) {
        return "{\"name\":\"" + name + "\",\"jdbcType\":0,\"typeName\":\"" + type + "\""
                + (length == null ? "" : ",\"length\":" + length)
                + (scale == null ? "" : ",\"scale\":" + scale)
                + ",\"position\":" + position + ",\"optional\":" + optional
                + (comment == null ? ",\"comment\":null" : ",\"comment\":\"" + comment + "\"") + "}";
    }

    private static DirectCaptureProtocol.Change schemaChange(
            String schema, String table, boolean snapshot, String type, boolean withKey, String... columns) {
        String id = "\\\"DAMENG\\\".\\\"" + schema + "\\\".\\\"" + table + "\\\"";
        return new DirectCaptureProtocol.Change(
                1,
                "dm8-flink",
                null,
                "{\"payload\":{\"source\":{\"schema\":\"" + schema + "\",\"table\":\"" + table + "\",\"snapshot\":\""
                        + snapshot + "\"},\"databaseName\":\"DAMENG\",\"schemaName\":\"" + schema
                        + "\",\"ddl\":\"ALTER TABLE " + schema + "." + table + " ...\",\"tableChanges\":[{\"type\":\""
                        + type + "\",\"id\":\"" + id + "\",\"table\":{\"primaryKeyColumnNames\":["
                        + (withKey ? "\"ID\"" : "") + "],\"columns\":[" + String.join(",", columns) + "]}}]}}");
    }
}
