package com.dm8.cdc.flinksource;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import org.apache.flink.cdc.common.data.DateData;
import org.apache.flink.cdc.common.data.DecimalData;
import org.apache.flink.cdc.common.data.LocalZonedTimestampData;
import org.apache.flink.cdc.common.data.RecordData;
import org.apache.flink.cdc.common.data.TimeData;
import org.apache.flink.cdc.common.data.TimestampData;
import org.apache.flink.cdc.common.data.binary.BinaryStringData;
import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.common.schema.Schema;
import org.apache.flink.cdc.common.types.DataType;
import org.apache.flink.cdc.common.types.DataTypes;
import org.apache.flink.cdc.connectors.tidb.table.RowDataTiKVEventDeserializationSchemaBase;
import org.apache.flink.cdc.connectors.tidb.table.TiKVDeserializationRuntimeConverter;
import org.apache.flink.cdc.runtime.typeutils.BinaryRecordDataGenerator;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.BooleanType;
import org.apache.flink.table.types.logical.DateType;
import org.apache.flink.table.types.logical.DecimalType;
import org.apache.flink.table.types.logical.DoubleType;
import org.apache.flink.table.types.logical.FloatType;
import org.apache.flink.table.types.logical.IntType;
import org.apache.flink.table.types.logical.LocalZonedTimestampType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.SmallIntType;
import org.apache.flink.table.types.logical.TimeType;
import org.apache.flink.table.types.logical.TimestampType;
import org.apache.flink.table.types.logical.TinyIntType;
import org.apache.flink.table.types.logical.VarBinaryType;
import org.apache.flink.table.types.logical.VarCharType;
import org.tikv.common.meta.TiColumnInfo;
import org.tikv.common.meta.TiIndexColumn;
import org.tikv.common.meta.TiIndexInfo;
import org.tikv.common.meta.TiTableInfo;

/**
 * Pipeline schema and row conversion for one TiDB table. Decoded TiKV values are converted with the official
 * connector's {@link RowDataTiKVEventDeserializationSchemaBase} converters (unsigned handling, temporal decoding) and
 * then copied into pipeline record data.
 */
final class TiDbTableConverter {
    private final TiTableInfo table;
    private final Schema schema;
    private final List<LogicalType> flinkTypes = new ArrayList<>();
    private final List<DataType> types = new ArrayList<>();
    private final TiKVDeserializationRuntimeConverter converter;
    private final BinaryRecordDataGenerator generator;
    private final List<RecordData.FieldGetter> primaryKeyGetters;

    TiDbTableConverter(TableId id, TiTableInfo table) {
        this.table = table;
        List<RowType.RowField> fields = new ArrayList<>();
        Schema.Builder builder = Schema.newBuilder();
        List<String> primaryKey = primaryKey(id, table);
        for (TiColumnInfo column : table.getColumns()) {
            org.tikv.common.types.DataType tiType = column.getType();
            LogicalType flinkType = flinkType(id, column);
            DataType type = cdcType(flinkType);
            if (tiType.isNotNull() || primaryKey.contains(column.getName())) {
                type = type.notNull();
            }
            fields.add(new RowType.RowField(column.getName(), flinkType));
            flinkTypes.add(flinkType);
            types.add(type);
            builder.physicalColumn(column.getName(), type);
        }
        this.schema = builder.primaryKey(primaryKey).build();
        this.converter = RowDataTiKVEventDeserializationSchemaBase.createNotNullConverter(new RowType(fields));
        this.generator = new BinaryRecordDataGenerator(types.toArray(DataType[]::new));
        List<String> names = schema.getColumnNames();
        this.primaryKeyGetters = primaryKey.stream()
                .map(name -> {
                    int position = names.indexOf(name);
                    return RecordData.createFieldGetter(types.get(position), position);
                })
                .toList();
    }

    Schema schema() {
        return schema;
    }

    TiTableInfo tableInfo() {
        return table;
    }

    /** True when both records carry the same primary key values; a PUT may rewrite the key of a non-clustered row. */
    boolean samePrimaryKey(RecordData left, RecordData right) {
        for (RecordData.FieldGetter getter : primaryKeyGetters) {
            if (!Objects.deepEquals(getter.getFieldOrNull(left), getter.getFieldOrNull(right))) return false;
        }
        return true;
    }

    /** Converts the values produced by {@code TableCodec.decodeObjects} (column offset order). */
    RecordData toRecord(Object[] decoded) throws Exception {
        GenericRowData row = (GenericRowData) converter.convert(decoded, table, null);
        Object[] values = new Object[flinkTypes.size()];
        for (int i = 0; i < values.length; i++) {
            values[i] = toPipelineValue(row.getField(i), flinkTypes.get(i));
        }
        return generator.generate(values);
    }

    private static List<String> primaryKey(TableId id, TiTableInfo table) {
        if (table.isPkHandle() && table.getPKIsHandleColumn() != null) {
            return List.of(table.getPKIsHandleColumn().getName());
        }
        for (TiIndexInfo index : table.getIndices()) {
            if (index.isPrimary()) {
                return index.getIndexColumns().stream()
                        .map(TiIndexColumn::getName)
                        .toList();
            }
        }
        throw new IllegalStateException("TiDB table " + id + " has no primary key; tidb-cdc requires one");
    }

    static LogicalType flinkType(TableId id, TiColumnInfo column) {
        org.tikv.common.types.DataType type = column.getType();
        boolean unsigned = type.isUnsigned();
        return switch (type.getType()) {
            case TypeTiny -> type.getLength() == 1 && !unsigned
                    ? new BooleanType()
                    : unsigned ? new SmallIntType() : new TinyIntType();
            case TypeShort -> unsigned ? new IntType() : new SmallIntType();
            case TypeInt24, TypeYear -> new IntType();
            case TypeLong -> unsigned ? new BigIntType() : new IntType();
            case TypeLonglong -> unsigned ? new DecimalType(20, 0) : new BigIntType();
            case TypeFloat -> new FloatType();
            case TypeDouble -> new DoubleType();
            case TypeDecimal, TypeNewDecimal -> {
                int precision = type.getLength() > 0 ? (int) type.getLength() : 10;
                int scale = Math.max(type.getDecimal(), 0);
                yield precision <= DecimalType.MAX_PRECISION
                        ? new DecimalType(precision, Math.min(scale, precision))
                        : new VarCharType(VarCharType.MAX_LENGTH);
            }
            case TypeDate, TypeNewDate -> new DateType();
                // the official converter yields milliseconds of day
            case TypeDuration -> new TimeType(Math.min(fsp(type), 3));
            case TypeDatetime -> new TimestampType(fsp(type));
            case TypeTimestamp -> new LocalZonedTimestampType(fsp(type));
            case TypeVarchar,
                    TypeVarString,
                    TypeString,
                    TypeTinyBlob,
                    TypeMediumBlob,
                    TypeLongBlob,
                    TypeBlob -> "binary".equalsIgnoreCase(type.getCharset())
                    ? new VarBinaryType(VarBinaryType.MAX_LENGTH)
                    : new VarCharType(VarCharType.MAX_LENGTH);
            case TypeJSON, TypeEnum, TypeSet -> new VarCharType(VarCharType.MAX_LENGTH);
            case TypeBit -> type.getLength() == 1 ? new BooleanType() : new BigIntType();
            default -> throw new IllegalArgumentException("tidb-cdc does not support column " + column.getName()
                    + " of " + id + " with type " + type.getType());
        };
    }

    private static int fsp(org.tikv.common.types.DataType type) {
        return Math.min(Math.max(type.getDecimal(), 0), 6);
    }

    private static DataType cdcType(LogicalType type) {
        return switch (type.getTypeRoot()) {
            case BOOLEAN -> DataTypes.BOOLEAN();
            case TINYINT -> DataTypes.TINYINT();
            case SMALLINT -> DataTypes.SMALLINT();
            case INTEGER -> DataTypes.INT();
            case BIGINT -> DataTypes.BIGINT();
            case FLOAT -> DataTypes.FLOAT();
            case DOUBLE -> DataTypes.DOUBLE();
            case DECIMAL -> DataTypes.DECIMAL(((DecimalType) type).getPrecision(), ((DecimalType) type).getScale());
            case DATE -> DataTypes.DATE();
            case TIME_WITHOUT_TIME_ZONE -> DataTypes.TIME(((TimeType) type).getPrecision());
            case TIMESTAMP_WITHOUT_TIME_ZONE -> DataTypes.TIMESTAMP(((TimestampType) type).getPrecision());
            case TIMESTAMP_WITH_LOCAL_TIME_ZONE -> DataTypes.TIMESTAMP_LTZ(
                    ((LocalZonedTimestampType) type).getPrecision());
            case VARBINARY -> DataTypes.BYTES();
            case VARCHAR -> DataTypes.STRING();
            default -> throw new IllegalStateException("Unmapped TiDB logical type " + type);
        };
    }

    private static Object toPipelineValue(Object value, LogicalType type) {
        if (value == null) {
            return null;
        }
        return switch (type.getTypeRoot()) {
            case VARCHAR -> BinaryStringData.fromString(value.toString());
            case DECIMAL -> DecimalData.fromBigDecimal(
                    ((org.apache.flink.table.data.DecimalData) value).toBigDecimal(),
                    ((DecimalType) type).getPrecision(),
                    ((DecimalType) type).getScale());
            case DATE -> DateData.fromEpochDay((Integer) value);
            case TIME_WITHOUT_TIME_ZONE -> TimeData.fromMillisOfDay((Integer) value);
            case TIMESTAMP_WITHOUT_TIME_ZONE -> {
                var timestamp = (org.apache.flink.table.data.TimestampData) value;
                yield TimestampData.fromMillis(timestamp.getMillisecond(), timestamp.getNanoOfMillisecond());
            }
            case TIMESTAMP_WITH_LOCAL_TIME_ZONE -> {
                var timestamp = (org.apache.flink.table.data.TimestampData) value;
                yield LocalZonedTimestampData.fromEpochMillis(
                        timestamp.getMillisecond(), timestamp.getNanoOfMillisecond());
            }
            default -> value;
        };
    }
}
