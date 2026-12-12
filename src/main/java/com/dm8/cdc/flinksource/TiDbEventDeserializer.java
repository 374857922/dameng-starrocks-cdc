package com.dm8.cdc.flinksource;

import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.cdc.common.data.RecordData;
import org.apache.flink.cdc.common.event.CreateTableEvent;
import org.apache.flink.cdc.common.event.DataChangeEvent;
import org.apache.flink.cdc.common.event.Event;
import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.connectors.tidb.TiKVChangeEventDeserializationSchema;
import org.apache.flink.cdc.connectors.tidb.TiKVSnapshotEventDeserializationSchema;
import org.apache.flink.cdc.runtime.typeutils.EventTypeInfo;
import org.apache.flink.util.Collector;
import org.tikv.common.TiConfiguration;
import org.tikv.common.TiSession;
import org.tikv.common.codec.TableCodec;
import org.tikv.common.key.RowKey;
import org.tikv.common.meta.TiTableInfo;
import org.tikv.kvproto.Cdcpb;
import org.tikv.kvproto.Kvrpcpb;
import org.tikv.shade.com.google.protobuf.ByteString;

/**
 * Converts the official TiDB source's raw TiKV snapshot pairs and change-log rows of one table into pipeline events,
 * announcing a {@link CreateTableEvent} (with primary key) before the first row. The table definition is read once
 * from the TiDB catalog through PD.
 *
 * <p>Snapshot pairs become inserts; change rows become deletes (old value), updates (put with old value) or inserts
 * (put without old value). A put whose old value carries a different primary key becomes a delete of the old key
 * followed by an insert. Rows are located by integer handle, as in the official connector, so clustered tables
 * with a non-integer primary key are not supported. DDL is not observed: the cached table definition is used until
 * the job restarts.
 */
final class TiDbEventDeserializer
        implements TiKVSnapshotEventDeserializationSchema<Event>, TiKVChangeEventDeserializationSchema<Event> {
    private static final long serialVersionUID = 1L;

    private final TiConfiguration tiConf;
    private final TableId tableId;
    private transient TiDbTableConverter converter;
    private transient boolean announced;

    TiDbEventDeserializer(TiConfiguration tiConf, TableId tableId) {
        this.tiConf = tiConf;
        this.tableId = tableId;
    }

    /** Uses an already known table definition instead of reading it from PD. */
    TiDbEventDeserializer(TableId tableId, TiTableInfo table) {
        this(null, tableId);
        this.converter = new TiDbTableConverter(tableId, table);
    }

    @Override
    public void deserialize(Kvrpcpb.KvPair pair, Collector<Event> out) throws Exception {
        emit(DataChangeEvent.insertEvent(tableId, decode(pair.getKey(), pair.getValue())), out);
    }

    @Override
    public void deserialize(Cdcpb.Event.Row row, Collector<Event> out) throws Exception {
        boolean hasOldValue = row.getOldValue() != null && !row.getOldValue().isEmpty();
        switch (row.getOpType()) {
            case DELETE -> {
                if (!hasOldValue) {
                    throw new IllegalStateException("TiKV delete of " + tableId + " carries no old value");
                }
                emit(DataChangeEvent.deleteEvent(tableId, decode(row.getKey(), row.getOldValue())), out);
            }
            case PUT -> {
                RecordData after = decode(row.getKey(), row.getValue());
                if (!hasOldValue) {
                    emit(DataChangeEvent.insertEvent(tableId, after), out);
                    return;
                }
                RecordData before = decode(row.getKey(), row.getOldValue());
                if (converter().samePrimaryKey(before, after)) {
                    emit(DataChangeEvent.updateEvent(tableId, before, after), out);
                } else {
                    // Same row handle, new primary key (non-clustered table): upsert sinks write only after().
                    emit(DataChangeEvent.deleteEvent(tableId, before), out);
                    emit(DataChangeEvent.insertEvent(tableId, after), out);
                }
            }
            default -> throw new IllegalStateException(
                    "Unsupported TiKV row operation " + row.getOpType() + " for " + tableId);
        }
    }

    private RecordData decode(ByteString key, ByteString value) throws Exception {
        TiDbTableConverter table = converter();
        long handle = RowKey.decode(key.toByteArray()).getHandle();
        return table.toRecord(TableCodec.decodeObjects(value.toByteArray(), handle, table.tableInfo()));
    }

    private void emit(DataChangeEvent event, Collector<Event> out) {
        if (!announced) {
            out.collect(new CreateTableEvent(tableId, converter().schema()));
            announced = true;
        }
        out.collect(event);
    }

    private TiDbTableConverter converter() {
        if (converter == null) {
            converter = new TiDbTableConverter(tableId, readTable(tiConf, tableId));
        }
        return converter;
    }

    static TiTableInfo readTable(TiConfiguration tiConf, TableId tableId) {
        try (TiSession session = TiSession.create(tiConf)) {
            TiTableInfo table = session.getCatalog().getTable(tableId.getSchemaName(), tableId.getTableName());
            if (table == null) {
                throw new IllegalArgumentException("TiDB table not found: " + tableId);
            }
            return table;
        } catch (IllegalArgumentException e) {
            throw e;
        } catch (Exception e) {
            throw new IllegalStateException("Cannot read TiDB table definition of " + tableId, e);
        }
    }

    @Override
    public TypeInformation<Event> getProducedType() {
        return new EventTypeInfo();
    }
}
