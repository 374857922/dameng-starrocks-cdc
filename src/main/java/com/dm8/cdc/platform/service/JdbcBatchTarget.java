package com.dm8.cdc.platform.service;

import com.dm8.cdc.platform.model.PlatformModels.DataSourceConfig;
import com.dm8.cdc.sink.jdbc.JdbcDialect;
import java.sql.*;
import java.util.*;
import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.common.schema.Schema;
import org.apache.flink.cdc.common.types.DataTypes;

/** Conservative cross-database adapter: prebuilt targets only; no schema mutation. */
final class JdbcBatchTarget {
    record Layout(String sql, boolean star, boolean perRow) {}

    private record Meta(int type, int precision, int scale, int nullable, boolean signed, boolean generated) {}

    private JdbcBatchTarget() {}

    static Layout prepare(
            Connection conn,
            DataSourceConfig target,
            String namespace,
            String table,
            Connection source,
            String sourceTable,
            List<String> names,
            List<String> keys,
            Map<String, String> mapping)
            throws SQLException {
        String type = target.type.toLowerCase(Locale.ROOT);
        boolean star = "starrocks".equals(type);
        var dialect = JdbcDialect.of(star ? "mysql" : type);
        var id = TableId.tableId(namespace, table);
        var targetKeys = keys.stream().map(mapping::get).toList();
        if (!JdbcTargetWrites.primaryKeys(conn, type, id).equals(targetKeys))
            throw new IllegalArgumentException("目标主键及顺序不匹配");
        if (star) {
            try (Statement s = conn.createStatement()) {
                s.setQueryTimeout(30);
                s.execute("SET enable_insert_strict=true");
            }
        } else verifyBaseTable(conn, type, namespace, table, targetKeys);
        var sm = metadata(source, sourceTable);
        var tm = metadata(conn, dialect.qualifyTable(id));
        if (tm.size() != names.size() || !tm.keySet().equals(new HashSet<>(mapping.values())))
            throw new IllegalArgumentException("跨库写入必须映射全部预建目标列");
        var builder = Schema.newBuilder();
        for (String name : names) {
            String to = mapping.get(name);
            Meta a = sm.get(name), b = tm.get(to);
            if (a == null || b == null || b.generated() || !compatible(a, b, keys.contains(name)))
                throw new IllegalArgumentException("跨库目标字段类型、精度或主键语义不兼容：" + name);
            // The dialect uses names and keys for DML; these types are not used for DDL.
            builder.physicalColumn(to, keys.contains(name) ? DataTypes.STRING().notNull() : DataTypes.STRING());
        }
        var schema = builder.primaryKey(targetKeys).build();
        String sql = star
                ? "INSERT INTO " + dialect.qualifyTable(id) + " ("
                        + String.join(
                                ",",
                                schema.getColumnNames().stream()
                                        .map(dialect::quoteIdentifier)
                                        .toList()) + ") VALUES ("
                        + String.join(",", Collections.nCopies(names.size(), "?")) + ")"
                : JdbcTargetWrites.upsert(dialect, id, schema);
        return new Layout(sql, star, "dameng".equals(type) || star);
    }
    static boolean isSupportedAutoCreateExtra(String extra) {
        String norm = extra == null ? "" : extra.trim().toLowerCase(Locale.ROOT).replaceAll("\\s+", " ");
        return norm.isEmpty()
                || norm.equals("auto_increment")
                || norm.equals("default_generated")
                || norm.equals("on update current_timestamp")
                || norm.equals("default_generated on update current_timestamp");
    }

    /** Only create PostgreSQL tables for types whose source semantics can be preserved. */
    static String postgresCreateSql(
            String namespace,
            String table,
            Map<String, JdbcBatchSyncService.Column> columns,
            List<String> keys,
            Map<String, String> mapping) {
        var dialect = JdbcDialect.of("postgres");
        List<String> definitions = new ArrayList<>();
        for (var entry : columns.entrySet()) {
            String name = entry.getKey();
            var col = entry.getValue();
            String type = col.type().toLowerCase(Locale.ROOT);
            String definition = col.definition().toLowerCase(Locale.ROOT);
            boolean unsigned = definition.contains("unsigned");
            if (!isSupportedAutoCreateExtra(col.extra()))
                throw new IllegalArgumentException("不支持该字段属性的跨库自动建表: " + name + " (" + col.extra() + ")");
            String sql =
                    switch (type) {
                        case "tinyint" -> "SMALLINT";
                        case "smallint" -> unsigned ? "INTEGER" : "SMALLINT";
                        case "mediumint" -> "INTEGER";
                        case "int" -> unsigned ? "BIGINT" : "INTEGER";
                        case "bigint" -> unsigned ? "NUMERIC(20,0)" : "BIGINT";
                        case "float" -> "REAL";
                        case "double" -> "DOUBLE PRECISION";
                        case "bit", "boolean", "bool" -> "BOOLEAN";
                        case "char" -> "CHAR(" + Math.max(1, length(definition, "char")) + ")";
                        case "varchar" -> "VARCHAR(" + Math.max(1, length(definition, "varchar")) + ")";
                        case "tinytext", "text", "mediumtext", "longtext", "clob" -> "TEXT";
                        case "decimal" -> {
                            var m = java.util.regex.Pattern.compile("decimal\\(([0-9]+),([0-9]+)\\)")
                                    .matcher(definition.replace(" unsigned", ""));
                            if (!m.matches()) throw new IllegalArgumentException("非法 DECIMAL 定义: " + definition);
                            int precision = Integer.parseInt(m.group(1)), scale = Integer.parseInt(m.group(2));
                            if (precision < 1 || precision > 65 || scale < 0 || scale > precision)
                                throw new IllegalArgumentException("不支持的 DECIMAL 精度: " + definition);
                            yield "NUMERIC(" + precision + "," + scale + ")";
                        }
                        case "date" -> "DATE";
                        case "time" -> "TIME";
                        case "year" -> "SMALLINT";
                        case "datetime" -> {
                            int scale = definition.equals("datetime") ? 0 : length(definition, "datetime");
                            if (scale < 0 || scale > 6) throw new IllegalArgumentException("不支持的时间精度");
                            yield "TIMESTAMP(" + scale + ") WITHOUT TIME ZONE";
                        }
                        default -> throw new IllegalArgumentException("跨库自动建表暂不支持字段 " + name + " 的类型 " + type);
                    };
            if (keys.contains(name)
                    && !Set.of("tinyint", "smallint", "mediumint", "int", "bigint", "varchar", "char")
                            .contains(type)) {
                throw new IllegalArgumentException("跨库自动建表主键仅支持整数或 VARCHAR/CHAR: " + name);
            }
            definitions.add(dialect.quoteIdentifier(mapping.get(name)) + " " + sql
                    + ((keys.contains(name) || "NO".equals(col.nullable())) ? " NOT NULL" : ""));
        }
        definitions.add("PRIMARY KEY ("
                + String.join(
                        ",",
                        keys.stream()
                                .map(mapping::get)
                                .map(dialect::quoteIdentifier)
                                .toList()) + ")");
        return "CREATE TABLE " + dialect.qualifyTable(TableId.tableId(namespace, table)) + " ("
                + String.join(",", definitions) + ")";
    }

    private static int length(String definition, String type) {
        var m = java.util.regex.Pattern.compile(type + "\\(([0-9]+)\\)").matcher(definition);
        if (!m.matches()) throw new IllegalArgumentException("非法字段长度");
        int n = Integer.parseInt(m.group(1));
        if (n < 0 || n > 65535) throw new IllegalArgumentException("字段长度超限");
        return n;
    }

    static void createPostgresIfMissing(
            Connection conn,
            String namespace,
            String table,
            Map<String, JdbcBatchSyncService.Column> columns,
            List<String> keys,
            Map<String, String> mapping)
            throws SQLException {
        boolean exists = false;
        try (ResultSet r = conn.getMetaData().getTables(conn.getCatalog(), namespace, table, null)) {
            while (r.next())
                if (namespace.equals(r.getString("TABLE_SCHEM")) && table.equals(r.getString("TABLE_NAME")))
                    exists = true;
        }
        if (exists) return;
        try (Statement s = conn.createStatement()) {
            s.setQueryTimeout(60);
            s.execute(postgresCreateSql(namespace, table, columns, keys, mapping));
        }
    }

    /** Conservative StarRocks Primary Key table DDL from MySQL column metadata (UTF-8 safe VARCHAR scaling). */
    static String starRocksCreateSql(
            String namespace,
            String table,
            Map<String, JdbcBatchSyncService.Column> columns,
            List<String> keys,
            Map<String, String> mapping,
            int buckets,
            int replicationNum) {
        if (buckets < 1 || buckets > 1024) {
            throw new IllegalArgumentException("StarRocks 分桶数必须在 1~1024 之间");
        }
        if (replicationNum < 1 || replicationNum > 5) {
            throw new IllegalArgumentException("StarRocks 副本数必须在 1~5 之间");
        }
        if (keys == null || keys.isEmpty()) {
            throw new IllegalArgumentException("StarRocks 主键模型自动建表必须提供主键列");
        }
        var dialect = JdbcDialect.of("mysql");
        List<String> definitions = new ArrayList<>();
        // StarRocks Primary Key columns must appear first and be NOT NULL.
        List<String> orderedColumns = new ArrayList<>(keys);
        for (String colName : columns.keySet()) {
            if (!keys.contains(colName)) {
                orderedColumns.add(colName);
            }
        }
        for (String name : orderedColumns) {
            var col = columns.get(name);
            if (col == null) {
                throw new IllegalArgumentException("缺少列元数据: " + name);
            }
            String type = col.type().toLowerCase(Locale.ROOT);
            String definition = col.definition().toLowerCase(Locale.ROOT);
            boolean unsigned = definition.contains("unsigned");
            if (!isSupportedAutoCreateExtra(col.extra())) {
                throw new IllegalArgumentException("不支持该字段属性的 StarRocks 自动建表: " + name + " (" + col.extra() + ")");
            }
            if (keys.contains(name)
                    && (!Set.of("tinyint", "smallint", "mediumint", "int", "bigint", "varchar", "char")
                                    .contains(type)
                            || (unsigned && "bigint".equals(type)))) {
                throw new IllegalArgumentException("StarRocks 自动建表主键不支持 BIGINT UNSIGNED 或非整数/字符串类型: " + name);
            }
            String sql =
                    switch (type) {
                        case "tinyint" -> unsigned ? "SMALLINT" : "TINYINT";
                        case "smallint" -> unsigned ? "INT" : "SMALLINT";
                        case "mediumint" -> "INT";
                        case "int" -> unsigned ? "BIGINT" : "INT";
                        case "bigint" -> unsigned ? "DECIMAL(20,0)" : "BIGINT";
                        case "float" -> "FLOAT";
                        case "double" -> "DOUBLE";
                        case "bit", "boolean", "bool" -> "BOOLEAN";
                        case "char" -> {
                            int charLen = length(definition, "char");
                            int byteLen = (int) Math.min(65533L, Math.max(1L, charLen * 3L));
                            yield "VARCHAR(" + byteLen + ")";
                        }
                        case "varchar" -> {
                            int charLen = length(definition, "varchar");
                            int byteLen = (int) Math.min(65533L, Math.max(1L, charLen * 3L));
                            yield "VARCHAR(" + byteLen + ")";
                        }
                        case "tinytext", "text", "mediumtext", "longtext", "clob" -> "STRING";
                        case "decimal" -> {
                            var m = java.util.regex.Pattern.compile("decimal\\(([0-9]+),([0-9]+)\\)")
                                    .matcher(definition.replace(" unsigned", ""));
                            if (!m.matches()) throw new IllegalArgumentException("非法 DECIMAL 定义: " + definition);
                            int precision = Integer.parseInt(m.group(1));
                            int scale = Integer.parseInt(m.group(2));
                            if (precision < 1 || precision > 38 || scale < 0 || scale > precision) {
                                throw new IllegalArgumentException("StarRocks 不支持的 DECIMAL 精度: " + definition);
                            }
                            yield "DECIMAL(" + precision + "," + scale + ")";
                        }
                        case "date" -> "DATE";
                        case "time" -> "VARCHAR(32)";
                        case "year" -> "SMALLINT";
                        case "datetime" -> "DATETIME";
                        default -> throw new IllegalArgumentException("StarRocks 自动建表暂不支持字段 " + name + " 的类型 " + type);
                    };
            String nullability = (keys.contains(name) || "NO".equals(col.nullable())) ? " NOT NULL" : " NULL";
            definitions.add(dialect.quoteIdentifier(mapping.get(name)) + " " + sql + nullability);
        }
        String pkCols = String.join(
                ",",
                keys.stream().map(mapping::get).map(dialect::quoteIdentifier).toList());
        return "CREATE TABLE " + dialect.qualifyTable(TableId.tableId(namespace, table)) + " ("
                + String.join(",", definitions) + ") PRIMARY KEY (" + pkCols + ") DISTRIBUTED BY HASH(" + pkCols
                + ") BUCKETS " + buckets + " PROPERTIES (\"replication_num\" = \"" + replicationNum + "\")";
    }

    static void createStarRocksIfMissing(
            Connection conn,
            String namespace,
            String table,
            Map<String, JdbcBatchSyncService.Column> columns,
            List<String> keys,
            Map<String, String> mapping)
            throws SQLException {
        boolean exists = false;
        try (ResultSet r = conn.getMetaData().getTables(namespace, null, table, null)) {
            while (r.next()) {
                if (table.equalsIgnoreCase(r.getString("TABLE_NAME"))) {
                    exists = true;
                }
            }
        }
        if (exists) return;
        int buckets = EmbeddedAdmission.setting("CDC_BATCH_STARROCKS_BUCKETS", 4, 1, 1024);
        int replication = EmbeddedAdmission.setting("CDC_BATCH_STARROCKS_REPLICATION_NUM", 1, 1, 5);
        try (Statement s = conn.createStatement()) {
            s.setQueryTimeout(60);
            s.execute(starRocksCreateSql(namespace, table, columns, keys, mapping, buckets, replication));
        }
    }

    private static Map<String, Meta> metadata(Connection conn, String table) throws SQLException {
        Map<String, Meta> out = new LinkedHashMap<>();
        try (Statement s = conn.createStatement()) {
            s.setQueryTimeout(30);
            try (ResultSet r = s.executeQuery("SELECT * FROM " + table + " WHERE 1=0")) {
                var m = r.getMetaData();
                for (int i = 1; i <= m.getColumnCount(); i++) {
                    out.put(
                            m.getColumnName(i),
                            new Meta(
                                    m.getColumnType(i),
                                    m.getPrecision(i),
                                    m.getScale(i),
                                    m.isNullable(i),
                                    m.isSigned(i),
                                    m.isAutoIncrement(i)));
                }
            }
        }
        return out;
    }

    private static void verifyBaseTable(Connection c, String type, String schema, String table, List<String> keys)
            throws SQLException {
        var meta = c.getMetaData();
        String catalog = "dameng".equals(type) ? null : c.getCatalog();
        boolean found = false;
        try (ResultSet r = meta.getTables(catalog, schema, table, new String[] {"TABLE"})) {
            while (r.next())
                if (schema.equals(r.getString("TABLE_SCHEM")) && table.equals(r.getString("TABLE_NAME"))) found = true;
        }
        if (!found) throw new IllegalArgumentException("跨库目标必须是预建基表");
        Map<String, TreeMap<Short, String>> indexes = new HashMap<>();
        try (ResultSet r = meta.getIndexInfo(catalog, schema, table, true, false)) {
            while (r.next()) {
                String index = r.getString("INDEX_NAME"), col = r.getString("COLUMN_NAME");
                if (index == null) continue;
                if (col == null) throw new IllegalArgumentException("不支持表达式唯一索引");
                indexes.computeIfAbsent(index, k -> new TreeMap<>()).put(r.getShort("ORDINAL_POSITION"), col);
            }
        }
        for (var ix : indexes.values())
            if (!new ArrayList<>(ix.values()).equals(keys)) throw new IllegalArgumentException("目标存在不同于主键的唯一约束");
    }

    private static boolean compatible(Meta a, Meta b, boolean key) {
        if (a.nullable() != ResultSetMetaData.columnNoNulls && b.nullable() == ResultSetMetaData.columnNoNulls)
            return false;
        int at = a.type(), bt = b.type();
        int ar = integerRank(at), br = integerRank(bt);
        if (ar > 0) {
            if (br > 0) {
                if (a.signed() && b.signed()) return br >= ar;
                if (!a.signed() && b.signed()) return br > ar;
                if (!a.signed() && !b.signed()) return br >= ar;
            }
            if (!a.signed() && ar == 4 && (bt == Types.DECIMAL || bt == Types.NUMERIC) && b.precision() >= 20) {
                return true;
            }
            return false;
        }
        if (isCharType(at)) {
            if (isCharType(bt)) {
                return b.precision() <= 0 || a.precision() <= 0 || b.precision() >= a.precision();
            }
            return !key && isTextType(bt);
        }
        if (key) return false;
        if (isTextType(at)) return isTextType(bt) || isCharType(bt);
        if (at == Types.DECIMAL || at == Types.NUMERIC)
            return (bt == Types.DECIMAL || bt == Types.NUMERIC)
                    && b.scale() >= a.scale()
                    && b.precision() - b.scale() >= a.precision() - a.scale();
        if (at == Types.FLOAT || at == Types.REAL || at == Types.DOUBLE)
            return bt == Types.FLOAT || bt == Types.REAL || bt == Types.DOUBLE || bt == Types.DECIMAL || bt == Types.NUMERIC;
        if (at == Types.BIT || at == Types.BOOLEAN)
            return bt == Types.BIT || bt == Types.BOOLEAN || integerRank(bt) > 0;
        if (at == Types.DATE) return bt == Types.DATE;
        if (at == Types.TIME) return bt == Types.TIME || isCharType(bt);
        if (at == Types.TIMESTAMP) return bt == Types.TIMESTAMP && (b.scale() >= a.scale() || b.scale() == 0);
        return false;
    }

    private static boolean isCharType(int type) {
        return type == Types.VARCHAR || type == Types.CHAR || type == Types.NVARCHAR || type == Types.NCHAR;
    }

    private static boolean isTextType(int type) {
        return type == Types.LONGVARCHAR || type == Types.LONGNVARCHAR || type == Types.CLOB || type == Types.NCLOB;
    }

    private static int integerRank(int type) {
        return switch (type) {
            case Types.TINYINT -> 1;
            case Types.SMALLINT -> 2;
            case Types.INTEGER -> 3;
            case Types.BIGINT -> 4;
            default -> 0;
        };
    }

    static void bind(PreparedStatement out, int index, Object value, String sourceType, boolean cross)
            throws SQLException {
        if (cross && value instanceof String s) {
            if ("datetime".equals(sourceType)) {
                out.setObject(index, java.time.LocalDateTime.parse(s.replace(' ', 'T')));
                return;
            }
            if ("date".equals(sourceType)) {
                out.setObject(index, java.time.LocalDate.parse(s));
                return;
            }
        }
        out.setObject(index, value);
    }
}
