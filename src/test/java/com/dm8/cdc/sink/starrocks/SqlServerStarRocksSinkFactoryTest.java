package com.dm8.cdc.sink.starrocks;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.apache.flink.cdc.common.event.AddColumnEvent;
import org.apache.flink.cdc.common.event.CreateTableEvent;
import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.common.exceptions.SchemaEvolveException;
import org.apache.flink.cdc.common.schema.Column;
import org.apache.flink.cdc.common.schema.Schema;
import org.apache.flink.cdc.common.types.DataTypes;
import org.junit.jupiter.api.Test;

class SqlServerStarRocksSinkFactoryTest {
    @Test
    void targetCreateDropsSourceClockDefaultButKeepsColumnAndLiteralDefaults() throws Exception {
        var table = TableId.tableId("DB_TEST", "cdcsample");
        var schema = Schema.newBuilder()
                .physicalColumn("Id", DataTypes.INT().notNull())
                .physicalColumn("Name", DataTypes.VARCHAR(100).notNull(), null, "sysutcdatetime()")
                .physicalColumn("UpdatedAt", DataTypes.TIMESTAMP(3).notNull(), "source UTC", "sysutcdatetime()")
                .physicalColumn("FixedDate", DataTypes.TIMESTAMP(3), null, "2024-01-01 00:00:00")
                .primaryKey("Id")
                .build();

        var result = SqlServerStarRocksSinkFactory.targetCreateEvent(new CreateTableEvent(table, schema));
        var updated = result.getSchema().getColumn("UpdatedAt").orElseThrow();

        assertEquals(table, result.tableId());
        assertEquals(schema.primaryKeys(), result.getSchema().primaryKeys());
        assertEquals(schema.getColumnDataTypes(), result.getSchema().getColumnDataTypes());
        assertFalse(updated.getType().isNullable());
        assertEquals("source UTC", updated.getComment());
        assertNull(updated.getDefaultValueExpression());
        assertEquals(schema.getColumn("Name"), result.getSchema().getColumn("Name"));
        assertEquals(schema.getColumn("FixedDate"), result.getSchema().getColumn("FixedDate"));
        assertEquals(
                "sysutcdatetime()", schema.getColumn("UpdatedAt").orElseThrow().getDefaultValueExpression());
    }

    @Test
    void preservesFunctionLikeTextDefaultsAndWidensDecimalKey() throws Exception {
        var table = TableId.tableId("DB_TEST", "cdcsample");
        var schema = Schema.newBuilder()
                .physicalColumn("Id", DataTypes.DECIMAL(3, 3).notNull())
                .physicalColumn("Guid", DataTypes.STRING(), null, "NEWSEQUENTIALID()")
                .physicalColumn("UpdatedAt", DataTypes.TIMESTAMP(3), null, "CONVERT(datetime, getdate())")
                .physicalColumn("Required", DataTypes.BOOLEAN(), null, "1")
                .primaryKey("Id")
                .build();
        var result = SqlServerStarRocksSinkFactory.targetCreateEvent(new CreateTableEvent(table, schema))
                .getSchema();
        assertEquals(
                DataTypes.VARCHAR(6).notNull(),
                result.getColumn("Id").orElseThrow().getType());
        assertEquals("NEWSEQUENTIALID()", result.getColumn("Guid").orElseThrow().getDefaultValueExpression());
        assertNull(result.getColumn("UpdatedAt").orElseThrow().getDefaultValueExpression());
        assertEquals("1", result.getColumn("Required").orElseThrow().getDefaultValueExpression());
    }

    @Test
    void rejectsBinaryKeyAndRequiresBackfillForNewNotNullColumn() throws Exception {
        var table = TableId.tableId("DB_TEST", "cdcsample");
        var binaryKey = Schema.newBuilder()
                .physicalColumn("Id", DataTypes.BYTES().notNull())
                .primaryKey("Id")
                .build();
        assertThrows(
                SchemaEvolveException.class,
                () -> SqlServerStarRocksSinkFactory.targetCreateEvent(new CreateTableEvent(table, binaryKey)));
        var nullable = Column.physicalColumn("UpdatedAt", DataTypes.TIMESTAMP(3), null, "sysutcdatetime()");
        var add = new AddColumnEvent(table, java.util.List.of(AddColumnEvent.after(nullable, "Id")));
        var result = SqlServerStarRocksSinkFactory.targetAddEvent(add)
                .getAddedColumns()
                .get(0);
        assertEquals(add.getAddedColumns().get(0).getPosition(), result.getPosition());
        assertEquals("Id", result.getExistedColumnName());
        assertNull(result.getAddColumn().getDefaultValueExpression());

        var required = new AddColumnEvent(
                table,
                java.util.List.of(
                        AddColumnEvent.last(nullable.copy(nullable.getType().notNull()))));
        assertThrows(SchemaEvolveException.class, () -> SqlServerStarRocksSinkFactory.targetAddEvent(required));
    }

    @Test
    void blocksTimestampKeysWhosePrecisionWouldCollide() throws Exception {
        var table = TableId.tableId("DB_TEST", "cdcsample");
        for (var type : java.util.List.of(DataTypes.TIMESTAMP(7), DataTypes.TIMESTAMP_LTZ(7))) {
            var schema = Schema.newBuilder()
                    .physicalColumn("Id", type.notNull())
                    .primaryKey("Id")
                    .build();
            assertThrows(
                    SchemaEvolveException.class,
                    () -> SqlServerStarRocksSinkFactory.targetCreateEvent(new CreateTableEvent(table, schema)));
        }

        var safe = Schema.newBuilder()
                .physicalColumn("Id", DataTypes.TIMESTAMP(6).notNull())
                .primaryKey("Id")
                .build();
        assertEquals(
                safe,
                SqlServerStarRocksSinkFactory.targetCreateEvent(new CreateTableEvent(table, safe))
                        .getSchema());
    }
}
