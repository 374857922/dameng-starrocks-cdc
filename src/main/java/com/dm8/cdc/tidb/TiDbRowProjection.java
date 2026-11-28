package com.dm8.cdc.tidb;

import org.apache.flink.cdc.common.data.DecimalData;
import org.apache.flink.cdc.common.data.RecordData;
import org.apache.flink.cdc.common.data.binary.BinaryStringData;
import org.apache.flink.cdc.common.event.CreateTableEvent;
import org.apache.flink.cdc.common.event.DataChangeEvent;
import org.apache.flink.cdc.common.event.Event;
import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.common.schema.Schema;
import org.apache.flink.cdc.common.types.DataType;
import org.apache.flink.cdc.common.types.DecimalType;
import org.apache.flink.cdc.common.types.RowType;
import org.apache.flink.cdc.runtime.typeutils.BinaryRecordDataGenerator;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Projects Open Protocol row images into the fixed schemas captured at handoff. */
final class TiDbRowProjection implements TiDbKafkaReader.Projection {
    private record Table(Schema schema, BinaryRecordDataGenerator rows) {}
    private final Map<TableId, Table> tables = new LinkedHashMap<>();

    TiDbRowProjection(Map<TableId, Schema> schemas) {
        schemas.forEach((id, schema) -> {
            if (schema.primaryKeys().isEmpty()) throw new IllegalArgumentException("TiDB table has no primary key: " + id);
            tables.put(id, new Table(schema, new BinaryRecordDataGenerator((RowType) schema.toRowDataType())));
        });
    }

    @Override
    public List<Event> schemas() {
        return tables.entrySet().stream()
                .<Event>map(entry -> new CreateTableEvent(entry.getKey(), entry.getValue().schema()))
                .toList();
    }

    @Override
    public List<TiDbReadProgress.RowKey> keys(TiCdcOpenProtocol.Row row) {
        var schema = table(row).schema();
        var id = new TiDbReadProgress.Table(row.schema(), row.table());
        var keys = new ArrayList<TiDbReadProgress.RowKey>(2);
        if (row.operation() != TiCdcOpenProtocol.Operation.INSERT) {
            keys.add(new TiDbReadProgress.RowKey(id, key(schema, before(row))));
        }
        if (row.operation() != TiCdcOpenProtocol.Operation.DELETE) {
            keys.add(new TiDbReadProgress.RowKey(id, key(schema, row.after())));
        }
        return keys;
    }

    @Override
    public List<Event> convert(TiCdcOpenProtocol.Row row) {
        var id = TableId.tableId(row.schema(), row.table());
        var table = table(row);
        return switch (row.operation()) {
            case INSERT -> List.of(DataChangeEvent.insertEvent(id, record(table, row.after(), false)));
            case DELETE -> List.of(DataChangeEvent.deleteEvent(id, record(table, row.before(), true)));
            case UPDATE -> {
                var old = before(row);
                var after = record(table, row.after(), false);
                if (!key(table.schema(), old).equals(key(table.schema(), row.after()))) {
                    yield List.of(DataChangeEvent.deleteEvent(id, record(table, old, true)),
                            DataChangeEvent.insertEvent(id, after));
                }
                yield List.of(DataChangeEvent.updateEvent(id, record(table, old, false), after));
            }
        };
    }

    private static Map<String, TiCdcOpenProtocol.Column> before(TiCdcOpenProtocol.Row row) {
        if (row.operation() != TiCdcOpenProtocol.Operation.UPDATE) return row.before();
        // TiCDC can send only changed columns in the preimage.
        var image = new LinkedHashMap<>(row.after());
        image.putAll(row.before());
        return image;
    }

    private Table table(TiCdcOpenProtocol.Row row) {
        var id = TableId.tableId(row.schema(), row.table());
        var table = tables.get(id);
        if (table == null) throw new IllegalArgumentException("TiDB schema is absent for " + id);
        return table;
    }

    private static String key(Schema schema, Map<String, TiCdcOpenProtocol.Column> image) {
        var key = new StringBuilder();
        for (String name : schema.primaryKeys()) {
            var column = image.get(name);
            if (column == null || column.value().isNull()) {
                throw new IllegalArgumentException("Missing TiDB primary key column " + name);
            }
            DataType type = schema.getColumn(name).orElseThrow().getType();
            String value = switch (type.getTypeRoot()) {
                case CHAR, VARCHAR -> string(column);
                case TINYINT, SMALLINT, INTEGER, BIGINT, DECIMAL -> number(column).stripTrailingZeros().toPlainString();
                default -> throw new IllegalArgumentException("Unsupported TiDB primary key type " + type);
            };
            key.append(value.length()).append(':').append(value);
        }
        return key.toString();
    }

    private static RecordData record(Table table, Map<String, TiCdcOpenProtocol.Column> image, boolean delete) {
        for (String name : image.keySet()) {
            if (table.schema().getColumn(name).isEmpty()) {
                throw new IllegalArgumentException("Unexpected TiDB column " + name);
            }
        }
        var columns = table.schema().getColumns();
        var values = new Object[columns.size()];
        for (int i = 0; i < columns.size(); i++) {
            var column = columns.get(i);
            var value = image.get(column.getName());
            if (value == null) {
                if (delete && !table.schema().primaryKeys().contains(column.getName())) continue;
                throw new IllegalArgumentException("Missing TiDB column " + column.getName());
            }
            if (value.value().isNull()) {
                if (!column.getType().isNullable() || table.schema().primaryKeys().contains(column.getName())) {
                    throw new IllegalArgumentException("NULL in required TiDB column " + column.getName());
                }
                continue;
            }
            try {
                values[i] = convert(value, column.getType());
            } catch (IllegalArgumentException | ArithmeticException e) {
                throw new IllegalArgumentException("Invalid TiDB value for column " + column.getName(), e);
            }
        }
        return table.rows().generate(values);
    }

    private static Object convert(TiCdcOpenProtocol.Column column, DataType type) {
        return switch (type.getTypeRoot()) {
            case CHAR, VARCHAR -> BinaryStringData.fromString(string(column));
            case TINYINT -> number(column).byteValueExact();
            case SMALLINT -> number(column).shortValueExact();
            case INTEGER -> number(column).intValueExact();
            case BIGINT -> number(column).longValueExact();
            case DECIMAL -> {
                var decimal = (DecimalType) type;
                var value = number(column).setScale(decimal.getScale(), java.math.RoundingMode.UNNECESSARY);
                var result = DecimalData.fromBigDecimal(value, decimal.getPrecision(), decimal.getScale());
                if (result == null) throw new IllegalArgumentException("Decimal precision overflow");
                yield result;
            }
            case BOOLEAN -> {
                if (column.value().isBoolean()) yield column.value().booleanValue();
                int flag = number(column).intValueExact();
                if (flag != 0 && flag != 1) throw new IllegalArgumentException("Invalid boolean");
                yield flag == 1;
            }
            default -> throw new IllegalArgumentException("Unsupported TiDB type " + type);
        };
    }

    private static String string(TiCdcOpenProtocol.Column column) {
        if (!column.value().isTextual()) throw new IllegalArgumentException("Expected a string");
        return column.value().textValue();
    }

    private static BigDecimal number(TiCdcOpenProtocol.Column column) {
        if (column.value().isNumber()) return column.value().decimalValue();
        return new BigDecimal(string(column));
    }
}
