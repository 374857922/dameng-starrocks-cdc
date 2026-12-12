package com.dm8.cdc.connector.schema;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.nio.charset.StandardCharsets;
import java.sql.Blob;
import java.sql.Clob;
import java.sql.Date;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Time;
import java.sql.Timestamp;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.temporal.ChronoField;
import java.util.Locale;
import org.apache.flink.cdc.common.data.DateData;
import org.apache.flink.cdc.common.data.DecimalData;
import org.apache.flink.cdc.common.data.LocalZonedTimestampData;
import org.apache.flink.cdc.common.data.TimeData;
import org.apache.flink.cdc.common.data.TimestampData;
import org.apache.flink.cdc.common.data.binary.BinaryStringData;
import org.apache.flink.cdc.common.types.DataType;
import org.apache.flink.cdc.common.types.DataTypes;
import org.apache.flink.cdc.common.types.DecimalType;
import org.apache.flink.cdc.common.types.TimestampType;

/**
 * 达梦 8 (DM8) 与 Flink CDC 3.x 内部数据类型双向映射与值转换器。
 *
 * <p>
 * 运维排障注意事项：
 * <ul>
 * <li>达梦未指定精度的 {@code NUMBER} 类型统一映射为 {@code DECIMAL(38, 10)}（若 scale=0 映射为
 * {@code BIGINT}），避免下游 StarRocks 建表报错。
 * <li>超长 {@code VARCHAR(>65533)}、{@code CLOB}、{@code TEXT}、{@code JSON} 统一映射为
 * {@code STRING}。
 * <li>时间类型自动兼容 JDBC 对象（Date/Time/Timestamp/LocalDateTime）和 LogMiner 解析出的文本字面量。
 * </ul>
 */
public final class DamengTypeMapper {

    private static final DateTimeFormatter FLEXIBLE_TS_FORMATTER = new DateTimeFormatterBuilder()
            .appendPattern("yyyy-MM-dd")
            .optionalStart()
            .appendLiteral(' ')
            .appendPattern("HH:mm:ss")
            .optionalStart()
            .appendFraction(ChronoField.NANO_OF_SECOND, 1, 9, true)
            .optionalEnd()
            .optionalEnd()
            .toFormatter();

    private static final DateTimeFormatter FLEXIBLE_TS_ISO_FORMATTER = new DateTimeFormatterBuilder()
            .appendPattern("yyyy-MM-dd")
            .optionalStart()
            .appendLiteral('T')
            .appendPattern("HH:mm:ss")
            .optionalStart()
            .appendFraction(ChronoField.NANO_OF_SECOND, 1, 9, true)
            .optionalEnd()
            .optionalEnd()
            .toFormatter();

    private DamengTypeMapper() {}

    /**
     * Converts a DM8 column definition from ALL_TAB_COLUMNS into a Flink CDC
     * DataType.
     */
    public static DataType toFlinkDataType(
            String dmTypeName, Integer dataLength, Integer dataPrecision, Integer dataScale, boolean nullable) {
        String upper = dmTypeName == null ? "VARCHAR" : dmTypeName.trim().toUpperCase(Locale.ROOT);
        // Strip precision suffix if returned like TIMESTAMP(6)
        int parenIdx = upper.indexOf('(');
        String baseType = parenIdx > 0 ? upper.substring(0, parenIdx).trim() : upper;

        DataType dt;
        switch (baseType) {
            case "BIT":
            case "BOOL":
            case "BOOLEAN":
                dt = DataTypes.BOOLEAN();
                break;
            case "TINYINT":
            case "BYTE":
                dt = DataTypes.TINYINT();
                break;
            case "SMALLINT":
                dt = DataTypes.SMALLINT();
                break;
            case "INT":
            case "INTEGER":
            case "PLS_INTEGER":
                dt = DataTypes.INT();
                break;
            case "BIGINT":
                dt = DataTypes.BIGINT();
                break;
            case "REAL":
            case "FLOAT":
                dt = (dataPrecision != null && dataPrecision > 24) ? DataTypes.DOUBLE() : DataTypes.FLOAT();
                break;
            case "DOUBLE":
            case "DOUBLE PRECISION":
            case "BINARY_DOUBLE":
                dt = DataTypes.DOUBLE();
                break;
            case "BINARY_FLOAT":
                dt = DataTypes.FLOAT();
                break;
            case "DECIMAL":
            case "DEC":
            case "NUMERIC":
            case "NUMBER":
                dt = mapNumericType(dataPrecision, dataScale);
                break;
            case "DATE":
                dt = DataTypes.DATE();
                break;
            case "TIME":
                int timeScale = clampScale(dataScale, 0, 6, 0);
                dt = DataTypes.TIME(timeScale);
                break;
            case "TIME WITH TIME ZONE":
                // Flink CDC has no TIME WITH TIME ZONE; keep the ISO-8601 text and its offset.
                dt = DataTypes.STRING();
                break;
            case "TIMESTAMP":
            case "DATETIME":
                int tsScale = clampScale(dataScale, 0, 6, 6);
                dt = DataTypes.TIMESTAMP(tsScale);
                break;
            case "TIMESTAMP WITH TIME ZONE":
            case "TIMESTAMP WITH LOCAL TIME ZONE":
            case "DATETIME WITH TIME ZONE":
                // Debezium sends these as io.debezium.time.ZonedTimestamp, an absolute instant.
                int ltzScale = clampScale(dataScale, 0, 6, 6);
                dt = DataTypes.TIMESTAMP_LTZ(ltzScale);
                break;
            case "CHAR":
            case "CHARACTER":
            case "NCHAR":
                int charLen = (dataLength == null || dataLength <= 0) ? 1 : Math.min(dataLength, 255);
                dt = DataTypes.CHAR(charLen);
                break;
            case "VARCHAR":
            case "VARCHAR2":
            case "NVARCHAR":
            case "NVARCHAR2":
                if (dataLength == null || dataLength <= 0 || dataLength > 65533) {
                    dt = DataTypes.STRING();
                } else {
                    dt = DataTypes.VARCHAR(dataLength);
                }
                break;
            case "TEXT":
            case "LONGVARCHAR":
            case "CLOB":
            case "NCLOB":
            case "JSON":
            case "JSONB":
            case "XML":
                dt = DataTypes.STRING();
                break;
            case "BINARY":
            case "VARBINARY":
            case "RAW":
            case "BLOB":
            case "IMAGE":
            case "LONGVARBINARY":
            case "BFILE":
                dt = DataTypes.BYTES();
                break;
            default:
                dt = DataTypes.STRING();
                break;
        }
        return nullable ? dt.nullable() : dt.notNull();
    }

    /**
     * DM8 column types whose RestCloud Debezium representation the Debezium projection converts.
     * Other types (INTERVAL, BFILE, ROWID, object types) map to STRING for metadata only and are
     * rejected before a Debezium task starts.
     *
     * <p>TIMESTAMP/DATETIME WITH (LOCAL) TIME ZONE is excluded, verified on DM8: the connector streams
     * WITH TIME ZONE as {@code io.debezium.time.Timestamp} without the offset and fails to parse
     * negative offsets (Debezium then logs the error and emits NULL); WITH LOCAL TIME ZONE arrives as the
     * database-local wall time labelled UTC, so the instant is shifted by the server offset.
     */
    private static final java.util.Set<String> DEBEZIUM_TYPES = java.util.Set.of(
            "BIT",
            "BOOL",
            "BOOLEAN",
            "TINYINT",
            "BYTE",
            "SMALLINT",
            "INT",
            "INTEGER",
            "PLS_INTEGER",
            "BIGINT",
            "REAL",
            "FLOAT",
            "DOUBLE",
            "DOUBLE PRECISION",
            "BINARY_DOUBLE",
            "BINARY_FLOAT",
            "DECIMAL",
            "DEC",
            "NUMERIC",
            "NUMBER",
            "DATE",
            "TIME",
            "TIME WITH TIME ZONE",
            "TIMESTAMP",
            "DATETIME",
            "CHAR",
            "CHARACTER",
            "NCHAR",
            "VARCHAR",
            "VARCHAR2",
            "NVARCHAR",
            "NVARCHAR2",
            "TEXT",
            "LONGVARCHAR",
            "CLOB",
            "NCLOB",
            "BINARY",
            "VARBINARY",
            "RAW",
            "BLOB",
            "IMAGE",
            "LONGVARBINARY");

    /** Whether a DM8 type name (with or without precision suffixes) is supported by the Debezium chain. */
    public static boolean isDebeziumSupported(String dmTypeName) {
        if (dmTypeName == null) {
            return false;
        }
        // Drop every precision group: "TIMESTAMP(6) WITH TIME ZONE" must not be read as plain TIMESTAMP.
        String baseType = dmTypeName
                .toUpperCase(Locale.ROOT)
                .replaceAll("\\([^)]*\\)", " ")
                .trim()
                .replaceAll("\\s+", " ");
        return DEBEZIUM_TYPES.contains(baseType);
    }

    private static DataType mapNumericType(Integer precision, Integer scale) {
        if (precision == null || precision <= 0) {
            if (scale != null && scale == 0) {
                return DataTypes.BIGINT();
            }
            // Unbounded NUMBER -> safe StarRocks-compatible DECIMAL(38, 10)
            return DataTypes.DECIMAL(38, 10);
        }
        int p = Math.min(precision, 38);
        int s = (scale == null || scale < 0) ? 0 : Math.min(scale, p);
        if (s == 0) {
            if (p <= 9) {
                return DataTypes.INT();
            } else if (p <= 18) {
                return DataTypes.BIGINT();
            }
        }
        return DataTypes.DECIMAL(p, s);
    }

    private static int clampScale(Integer scale, int min, int max, int defaultVal) {
        if (scale == null) {
            return defaultVal;
        }
        return Math.max(min, Math.min(max, scale));
    }

    /**
     * Reads a column value from a JDBC ResultSet and converts it to Flink CDC
     * internal value.
     */
    public static Object readFromResultSet(ResultSet rs, int jdbcIndex, DataType targetType) throws SQLException {
        Object raw = rs.getObject(jdbcIndex);
        if (raw == null) {
            return null;
        }
        if (raw instanceof Clob) {
            Clob clob = (Clob) raw;
            raw = clob.getSubString(1, (int) clob.length());
        } else if (raw instanceof Blob) {
            Blob blob = (Blob) raw;
            raw = blob.getBytes(1, (int) blob.length());
        }
        return convertValue(raw, targetType);
    }

    /**
     * Converts either a JDBC Java object or a parsed LogMiner literal object to
     * Flink CDC internal value.
     */
    public static Object convertValue(Object raw, DataType targetType) {
        if (raw == null) {
            return null;
        }
        switch (targetType.getTypeRoot()) {
            case BOOLEAN:
                if (raw instanceof Boolean) {
                    return raw;
                }
                if (raw instanceof Number) {
                    return ((Number) raw).intValue() != 0;
                }
                String bs = raw.toString().trim().toLowerCase(Locale.ROOT);
                return "1".equals(bs) || "true".equals(bs) || "y".equals(bs) || "t".equals(bs);

            case TINYINT:
                return toBigDecimal(raw).byteValue();

            case SMALLINT:
                return toBigDecimal(raw).shortValue();

            case INTEGER:
                return toBigDecimal(raw).intValue();

            case BIGINT:
                return toBigDecimal(raw).longValue();

            case FLOAT:
                return toBigDecimal(raw).floatValue();

            case DOUBLE:
                return toBigDecimal(raw).doubleValue();

            case DECIMAL:
                DecimalType decType = (DecimalType) targetType;
                BigDecimal bd = toBigDecimal(raw);
                if (bd.scale() > decType.getScale()) {
                    bd = bd.setScale(decType.getScale(), RoundingMode.HALF_UP);
                }
                return DecimalData.fromBigDecimal(bd, decType.getPrecision(), decType.getScale());

            case CHAR:
            case VARCHAR:
                return BinaryStringData.fromString(raw.toString());

            case DATE:
                return DateData.fromLocalDate(toLocalDate(raw));

            case TIME_WITHOUT_TIME_ZONE:
                return TimeData.fromLocalTime(toLocalTime(raw));

            case TIMESTAMP_WITHOUT_TIME_ZONE:
                LocalDateTime ldt = toLocalDateTime(raw);
                if (targetType instanceof TimestampType) {
                    int p = ((TimestampType) targetType).getPrecision();
                    if (p < 9) {
                        int factor = (int) Math.pow(10, 9 - p);
                        int truncatedNano = (ldt.getNano() / factor) * factor;
                        ldt = ldt.withNano(truncatedNano);
                    }
                }
                return TimestampData.fromLocalDateTime(ldt);

            case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
                return LocalZonedTimestampData.fromInstant(toInstant(raw));

            case TIMESTAMP_WITH_TIME_ZONE:
                throw new IllegalArgumentException("TIMESTAMP WITH TIME ZONE values are mapped to TIMESTAMP_LTZ");

            case BINARY:
            case VARBINARY:
                if (raw instanceof byte[]) {
                    return raw;
                }
                return raw.toString().getBytes(StandardCharsets.UTF_8);

            default:
                return BinaryStringData.fromString(raw.toString());
        }
    }

    private static BigDecimal toBigDecimal(Object raw) {
        if (raw instanceof BigDecimal) {
            return (BigDecimal) raw;
        }
        if (raw instanceof Long || raw instanceof Integer || raw instanceof Short || raw instanceof Byte) {
            return BigDecimal.valueOf(((Number) raw).longValue());
        }
        if (raw instanceof Double || raw instanceof Float) {
            return BigDecimal.valueOf(((Number) raw).doubleValue());
        }
        if (raw instanceof Boolean) {
            return ((Boolean) raw) ? BigDecimal.ONE : BigDecimal.ZERO;
        }
        return new BigDecimal(raw.toString().trim());
    }

    private static LocalDate toLocalDate(Object raw) {
        if (raw instanceof LocalDate) {
            return (LocalDate) raw;
        }
        if (raw instanceof Date) {
            return ((Date) raw).toLocalDate();
        }
        if (raw instanceof Timestamp) {
            return ((Timestamp) raw).toLocalDateTime().toLocalDate();
        }
        if (raw instanceof LocalDateTime) {
            return ((LocalDateTime) raw).toLocalDate();
        }
        String s = raw.toString().trim();
        if (s.length() >= 10) {
            return LocalDate.parse(s.substring(0, 10));
        }
        return LocalDate.parse(s);
    }

    private static LocalTime toLocalTime(Object raw) {
        if (raw instanceof LocalTime) {
            return (LocalTime) raw;
        }
        if (raw instanceof Time) {
            return ((Time) raw).toLocalTime();
        }
        if (raw instanceof Timestamp) {
            return ((Timestamp) raw).toLocalDateTime().toLocalTime();
        }
        String s = raw.toString().trim();
        int space = s.indexOf(' ');
        if (space > 0) {
            s = s.substring(space + 1);
        }
        return LocalTime.parse(s);
    }

    private static LocalDateTime toLocalDateTime(Object raw) {
        if (raw instanceof LocalDateTime) {
            return (LocalDateTime) raw;
        }
        if (raw instanceof Timestamp) {
            return ((Timestamp) raw).toLocalDateTime();
        }
        if (raw instanceof Date) {
            return ((Date) raw).toLocalDate().atStartOfDay();
        }
        if (raw instanceof LocalDate) {
            return ((LocalDate) raw).atStartOfDay();
        }
        String s = raw.toString().trim();
        if (s.length() == 10) {
            return LocalDate.parse(s).atStartOfDay();
        }
        if (s.contains("T")) {
            return LocalDateTime.parse(s, FLEXIBLE_TS_ISO_FORMATTER);
        }
        return LocalDateTime.parse(s, FLEXIBLE_TS_FORMATTER);
    }

    /** Instants need an explicit offset; zone-less text is ambiguous for TIMESTAMP_LTZ. */
    private static java.time.Instant toInstant(Object raw) {
        if (raw instanceof java.time.Instant) {
            return (java.time.Instant) raw;
        }
        if (raw instanceof OffsetDateTime) {
            return ((OffsetDateTime) raw).toInstant();
        }
        if (raw instanceof ZonedDateTime) {
            return ((ZonedDateTime) raw).toInstant();
        }
        if (raw instanceof Timestamp) {
            return ((Timestamp) raw).toInstant();
        }
        return OffsetDateTime.parse(raw.toString().trim(), DateTimeFormatter.ISO_OFFSET_DATE_TIME)
                .toInstant();
    }
}
