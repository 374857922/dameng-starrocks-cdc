package com.dm8.cdc.sink.jdbc;

import java.io.IOException;
import org.apache.flink.cdc.common.data.*;
import org.apache.flink.cdc.common.data.binary.BinaryRecordData;
import org.apache.flink.cdc.common.event.DataChangeEvent;

/** Conservative encoded-payload estimate, not an exact JVM heap or driver-memory measurement. */
final class JdbcEventBudget {
    private JdbcEventBudget() {}

    static long estimate(DataChangeEvent event, RecordData.FieldGetter[] fields, long limit) throws IOException {
        long total = 256 + 2L * event.tableId().identifier().length();
        total = add(total, row(event.before(), fields, limit), limit);
        total = add(total, row(event.after(), fields, limit), limit);
        if (event.meta() != null)
            for (var e : event.meta().entrySet())
                total = add(
                        total,
                        64
                                + 2L * (e.getKey() == null ? 0 : e.getKey().length())
                                + 2L * (e.getValue() == null ? 0 : e.getValue().length()),
                        limit);
        return total;
    }

    private static long row(RecordData row, RecordData.FieldGetter[] fields, long limit) throws IOException {
        if (row == null) return 0;
        if (row instanceof BinaryRecordData binary) return 64L + binary.getSizeInBytes();
        long total = 64;
        for (var getter : fields) {
            Object v = getter.getFieldOrNull(row);
            long size;
            if (v == null) size = 8;
            else if (v instanceof StringData str) size = 64L + str.toBytes().length;
            else if (v instanceof byte[] bytes) size = 64L + bytes.length;
            else if (v instanceof CharSequence str) size = 64L + 2L * str.length();
            else if (v instanceof Number
                    || v instanceof Boolean
                    || v instanceof DecimalData
                    || v instanceof DateData
                    || v instanceof TimeData
                    || v instanceof TimestampData) size = 128;
            else throw new IOException("Cannot bound JDBC event field type");
            total = add(total, size, limit);
        }
        return total;
    }

    private static long add(long a, long b, long limit) throws IOException {
        if (a < 0 || b < 0 || b > limit - a)
            throw new IOException(
                    "JDBC event exceeds configured byte limit; recover from checkpoint after adjusting capacity");
        return a + b;
    }
}
