package com.dm8.cdc.flinksource;

import static org.junit.jupiter.api.Assertions.*;

import java.math.BigDecimal;
import java.sql.Timestamp;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import org.apache.flink.cdc.common.event.CreateTableEvent;
import org.apache.flink.cdc.common.event.DataChangeEvent;
import org.apache.flink.cdc.common.event.Event;
import org.apache.flink.cdc.common.event.OperationType;
import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.common.types.DataTypes;
import org.apache.flink.util.Collector;
import org.junit.jupiter.api.Test;
import org.tikv.common.codec.Codec;
import org.tikv.common.codec.CodecDataInput;
import org.tikv.common.codec.TableCodec;
import org.tikv.common.key.RowKey;
import org.tikv.common.meta.CIStr;
import org.tikv.common.meta.TiColumnInfo;
import org.tikv.common.meta.TiIndexColumn;
import org.tikv.common.meta.TiIndexInfo;
import org.tikv.common.meta.TiTableInfo;
import org.tikv.common.types.DataType;
import org.tikv.common.types.DataTypeFactory;
import org.tikv.common.types.MySQLType;
import org.tikv.kvproto.Cdcpb;
import org.tikv.kvproto.Kvrpcpb;
import org.tikv.shade.com.google.protobuf.ByteString;

class TiDbEventDeserializerTest {
    private static final long TABLE_ID = 42;
    private static final TableId ORDERS = TableId.tableId("app", "orders");
    private static final List<TiColumnInfo> COLUMNS = List.of(
            new TiColumnInfo(1, "id", 0, type(MySQLType.TypeLonglong, 3, 20, 0, ""), true),
            new TiColumnInfo(2, "name", 1, type(MySQLType.TypeVarchar, 0, 64, 0, "utf8mb4"), false),
            new TiColumnInfo(3, "price", 2, type(MySQLType.TypeNewDecimal, 0, 10, 2, ""), false),
            new TiColumnInfo(4, "created", 3, type(MySQLType.TypeDatetime, 0, 26, 3, ""), false));

    @Test
    void convertsSnapshotAndChangeRowsAfterAnnouncingSchema() throws Exception {
        var decoder = new TiDbEventDeserializer(ORDERS, table(true, COLUMNS));
        List<Event> events = new ArrayList<>();
        Collector<Event> out = collector(events);

        decoder.deserialize(
                Kvrpcpb.KvPair.newBuilder()
                        .setKey(key(7))
                        .setValue(value(7, "alice", "12.34"))
                        .build(),
                out);
        decoder.deserialize(change(Cdcpb.Event.Row.OpType.PUT, 8, value(8, "bob", "1.00"), null), out);
        decoder.deserialize(
                change(Cdcpb.Event.Row.OpType.PUT, 7, value(7, "carol", "13.00"), value(7, "alice", "12.34")), out);
        decoder.deserialize(change(Cdcpb.Event.Row.OpType.DELETE, 8, null, value(8, "bob", "1.00")), out);

        assertEquals(5, events.size());
        var create = assertInstanceOf(CreateTableEvent.class, events.get(0));
        assertEquals(ORDERS, create.tableId());
        assertEquals(List.of("id"), create.getSchema().primaryKeys());
        assertEquals(
                List.of(
                        DataTypes.BIGINT().notNull(),
                        DataTypes.STRING(),
                        DataTypes.DECIMAL(10, 2),
                        DataTypes.TIMESTAMP(3)),
                create.getSchema().getColumnDataTypes());

        var snapshot = (DataChangeEvent) events.get(1);
        assertEquals(OperationType.INSERT, snapshot.op());
        assertEquals(7L, snapshot.after().getLong(0));
        assertEquals("alice", snapshot.after().getString(1).toString());
        assertEquals(
                new BigDecimal("12.34"), snapshot.after().getDecimal(2, 10, 2).toBigDecimal());
        assertEquals(
                LocalDateTime.of(2026, 1, 2, 3, 4, 5, 678_000_000),
                snapshot.after().getTimestamp(3, 3).toLocalDateTime());

        var insert = (DataChangeEvent) events.get(2);
        assertEquals(OperationType.INSERT, insert.op());
        assertEquals("bob", insert.after().getString(1).toString());

        var update = (DataChangeEvent) events.get(3);
        assertEquals(OperationType.UPDATE, update.op());
        assertEquals("alice", update.before().getString(1).toString());
        assertEquals("carol", update.after().getString(1).toString());

        var delete = (DataChangeEvent) events.get(4);
        assertEquals(OperationType.DELETE, delete.op());
        assertEquals(8L, delete.before().getLong(0));
    }

    @Test
    void wireBoundsPreserveTableIdsWhoseLowByteLooksLikeAPaddingMarker() {
        for (long tableId : new long[] {248, 250, 252, 254, 256}) {
            var range = org.apache.flink.cdc.connectors.tidb.table.utils.TableKeyRangeUtils.getTableKeyRange(tableId);
            for (var raw : List.of(range.getStart(), range.getEnd())) {
                var input = new CodecDataInput(TiKvJobSession.encodeBound(raw));
                assertArrayEquals(raw.toByteArray(), Codec.BytesCodec.readBytes(input));
            }
        }
    }

    @Test
    void checkpointsOnlyResolvedTransactionsAndReplaysDeletesOnce() throws Exception {
        var decoder = new TiDbEventDeserializer(ORDERS, table(true, COLUMNS));
        var changes = new TiKvChanges();
        List<Event> events = new ArrayList<>();
        var out = collector(events);
        var put = change(Cdcpb.Event.Row.OpType.PUT, 7, value(7, "alice", "12.34"), null)
                .toBuilder().setType(Cdcpb.Event.LogType.PREWRITE).setStartTs(5).build();
        var delete = change(Cdcpb.Event.Row.OpType.DELETE, 8, null, value(8, "bob", "1.00"))
                .toBuilder().setType(Cdcpb.Event.LogType.COMMITTED).setStartTs(5).setCommitTs(10).build();
        changes.accept(delete, 4);
        changes.accept(put, 4);
        changes.accept(put.toBuilder().setType(Cdcpb.Event.LogType.COMMIT).setCommitTs(10).clearValue().build(), 4);
        changes.emitThrough(9, decoder, out);
        assertTrue(events.isEmpty());
        changes.emitThrough(10, decoder, out);
        changes.accept(delete, 10);
        changes.emitThrough(11, decoder, out);
        assertEquals(List.of(OperationType.INSERT, OperationType.DELETE), events.stream()
                .filter(DataChangeEvent.class::isInstance).map(e -> ((DataChangeEvent) e).op()).toList());
        assertEquals(8L, ((DataChangeEvent) events.get(2)).before().getLong(0));
        changes.accept(put.toBuilder().setStartTs(12).build(), 11);
        changes.accept(put.toBuilder().setStartTs(12).setType(Cdcpb.Event.LogType.ROLLBACK).build(), 11);
        changes.emitThrough(15, decoder, out);
        assertEquals(3, events.size());
    }

    @Test
    void primaryKeyChangeOnNonClusteredRowBecomesDeleteAndInsert() throws Exception {
        var primary = new TiIndexInfo(
                1,
                CIStr.newCIStr("PRIMARY"),
                CIStr.newCIStr("orders"),
                List.of(new TiIndexColumn(CIStr.newCIStr("id"), 0, -1)),
                true,
                true,
                5,
                "",
                1,
                false);
        var decoder = new TiDbEventDeserializer(ORDERS, table(false, COLUMNS, List.of(primary)));
        List<Event> events = new ArrayList<>();
        Collector<Event> out = collector(events);

        long rowId = 100;
        decoder.deserialize(
                change(Cdcpb.Event.Row.OpType.PUT, rowId, rowValue(9, "alice", "12.34"), rowValue(7, "alice", "12.34")),
                out);
        decoder.deserialize(
                change(Cdcpb.Event.Row.OpType.PUT, rowId, rowValue(9, "bob", "12.34"), rowValue(9, "alice", "12.34")),
                out);

        assertEquals(4, events.size());
        assertInstanceOf(CreateTableEvent.class, events.get(0));
        var delete = (DataChangeEvent) events.get(1);
        assertEquals(OperationType.DELETE, delete.op());
        assertEquals(7L, delete.before().getLong(0));
        var insert = (DataChangeEvent) events.get(2);
        assertEquals(OperationType.INSERT, insert.op());
        assertEquals(9L, insert.after().getLong(0));
        assertEquals("alice", insert.after().getString(1).toString());
        var update = (DataChangeEvent) events.get(3);
        assertEquals(OperationType.UPDATE, update.op());
        assertEquals("bob", update.after().getString(1).toString());
    }

    @Test
    void rejectsTablesWithoutPrimaryKey() {
        List<TiColumnInfo> columns = List.of(
                new TiColumnInfo(1, "id", 0, type(MySQLType.TypeLonglong, 1, 20, 0, ""), false),
                new TiColumnInfo(2, "name", 1, type(MySQLType.TypeVarchar, 0, 64, 0, "utf8mb4"), false));
        var error = assertThrows(
                IllegalStateException.class, () -> new TiDbEventDeserializer(ORDERS, table(false, columns)));
        assertTrue(error.getMessage().contains("no primary key"), error.getMessage());
    }

    private static DataType type(MySQLType type, int flag, long length, int decimal, String charset) {
        return DataTypeFactory.of(
                new TiColumnInfo.InternalTypeHolder(type.getTypeCode(), flag, length, decimal, charset, "", List.of()));
    }

    private static TiTableInfo table(boolean pkIsHandle, List<TiColumnInfo> columns) {
        return table(pkIsHandle, columns, List.of());
    }

    private static TiTableInfo table(boolean pkIsHandle, List<TiColumnInfo> columns, List<TiIndexInfo> indices) {
        return new TiTableInfo(
                TABLE_ID,
                CIStr.newCIStr("orders"),
                "utf8mb4",
                "utf8mb4_bin",
                pkIsHandle,
                columns,
                indices,
                "",
                0,
                columns.size(),
                0,
                0,
                null,
                null,
                null,
                0,
                0,
                0,
                null);
    }

    private static ByteString key(long handle) {
        return ByteString.copyFrom(RowKey.toRowKey(TABLE_ID, handle).getBytes());
    }

    private static ByteString value(long id, String name, String price) throws Exception {
        return ByteString.copyFrom(TableCodec.encodeRow(
                COLUMNS,
                new Object[] {id, name, new BigDecimal(price), Timestamp.valueOf("2026-01-02 03:04:05.678")},
                true,
                true));
    }

    /** Row value of a non-clustered table: the primary key is stored in the value, the key holds _tidb_rowid. */
    private static ByteString rowValue(long id, String name, String price) throws Exception {
        return ByteString.copyFrom(TableCodec.encodeRow(
                COLUMNS,
                new Object[] {id, name, new BigDecimal(price), Timestamp.valueOf("2026-01-02 03:04:05.678")},
                false,
                true));
    }

    private static Cdcpb.Event.Row change(
            Cdcpb.Event.Row.OpType op, long handle, ByteString value, ByteString oldValue) {
        var row = Cdcpb.Event.Row.newBuilder().setOpType(op).setKey(key(handle));
        if (value != null) {
            row.setValue(value);
        }
        if (oldValue != null) {
            row.setOldValue(oldValue);
        }
        return row.build();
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
