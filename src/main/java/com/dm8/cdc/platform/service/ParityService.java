package com.dm8.cdc.platform.service;

import com.dm8.cdc.platform.model.PlatformModels.DataSourceConfig;
import com.dm8.cdc.platform.model.PlatformModels.SyncTaskConfig;
import com.dm8.cdc.sink.jdbc.JdbcDialect;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.sql.*;
import java.time.LocalDateTime;
import java.util.*;

public final class ParityService {
    private static final int SEGMENT_SIZE = 10000;
    private static final int MAX_DIFFERENCES = 500;

    public record Request(String table, String timeColumn, String from, String to, List<String> keys) {}
    public record Difference(String key, String state) {}
    public record Segment(String firstKey, String lastKey, long sourceRows, long targetRows,
            String sourceChecksum, String targetChecksum) {}
    public record Result(long sourceRows, long targetRows, long differences, List<Difference> keys,
            List<Segment> segments) {}
    public record RepairResult(int inserted, int updated, int unchangedOrMissing) {}

    public List<String> columns(DataSourceConfig source, String name) throws SQLException {
        if ("mongodb".equalsIgnoreCase(source.type)) {
            String prefix = source.databaseName == null ? "" : source.databaseName.trim() + ".";
            if (prefix.isEmpty() || !name.startsWith(prefix) || !name.substring(prefix.length()).matches("[A-Za-z0-9_-]+")) {
                throw new IllegalArgumentException("集合不属于配置中的 MongoDB 数据库");
            }
            return List.of("_id", "document_json");
        }
        try (var table = new Table(source, name)) {
            return table.columns();
        }
    }

    public Result check(DataSourceConfig source, DataSourceConfig target, SyncTaskConfig task, Request request)
            throws SQLException {
        try (var pair = new Tables(source, target, task, request);
                var left = pair.scan(true);
                var right = pair.scan(false)) {
            List<Difference> differences = new ArrayList<>();
            List<Segment> segments = new ArrayList<>();
            long sourceRows = 0;
            long targetRows = 0;
            long failures = 0;
            for (Row src = left.next(), dst = right.next(); src != null || dst != null;) {
                MessageDigest srcDigest = digest();
                MessageDigest dstDigest = digest();
                long srcCount = 0;
                long dstCount = 0;
                String firstKey = minimum(src, dst).toPlainString();
                String lastKey = firstKey;
                for (int index = 0; index < SEGMENT_SIZE && (src != null || dst != null); index++) {
                    BigDecimal key = minimum(src, dst);
                    lastKey = key.toPlainString();
                    boolean hasSrc = src != null && src.key.compareTo(key) == 0;
                    boolean hasDst = dst != null && dst.key.compareTo(key) == 0;
                    boolean differs = !hasSrc || !hasDst || !Arrays.equals(src.hash, dst.hash);
                    if (differs) {
                        failures++;
                        if (differences.size() < MAX_DIFFERENCES) {
                            differences.add(new Difference(lastKey,
                                    !hasSrc ? "TARGET_ONLY" : !hasDst ? "MISSING_TARGET" : "DIFFERENT"));
                        }
                    }
                    if (hasSrc) {
                        srcCount++;
                        srcDigest.update(src.hash);
                        src = left.next();
                    }
                    if (hasDst) {
                        dstCount++;
                        dstDigest.update(dst.hash);
                        dst = right.next();
                    }
                }
                sourceRows += srcCount;
                targetRows += dstCount;
                segments.add(new Segment(firstKey, lastKey, srcCount, dstCount,
                        HexFormat.of().formatHex(srcDigest.digest()), HexFormat.of().formatHex(dstDigest.digest())));
            }
            return new Result(sourceRows, targetRows, failures, differences, segments);
        }
    }

    public RepairResult repair(DataSourceConfig source, DataSourceConfig target, SyncTaskConfig task, Request request)
            throws SQLException {
        if (request.keys == null || request.keys.isEmpty() || request.keys.size() > MAX_DIFFERENCES) {
            throw new IllegalArgumentException("请选择 1 至 500 个待修复主键");
        }
        Set<BigDecimal> keys = new TreeSet<>();
        for (String key : request.keys) {
            if (key == null || !key.matches("-?[0-9]{1,80}(\\.[0-9]{1,80})?")) {
                throw new IllegalArgumentException("补数主键必须是有效的十进制数值");
            }
            keys.add(new BigDecimal(key));
        }
        try (var pair = new Tables(source, target, task, request)) {
            boolean starrocks = "starrocks".equals(pair.target.type);
            if (starrocks && pair.targetColumns.size() != pair.target.columns().size()) {
                throw new IllegalArgumentException("StarRocks 补数要求任务覆盖目标表全部字段");
            }
            if (!starrocks) pair.target.connection.setAutoCommit(false);
            var starrocksRows = new ArrayList<Row>();
            int inserted = 0;
            int updated = 0;
            try {
                for (BigDecimal key : keys) {
                    Row src = pair.find(true, key);
                    if (src == null) {
                        continue;
                    }
                    Row dst = pair.find(false, key);
                    if (dst == null) {
                        if (starrocks) starrocksRows.add(src);
                        else pair.insert(List.of(src));
                        inserted++;
                    } else if (!Arrays.equals(src.hash, dst.hash)) {
                        if (starrocks) starrocksRows.add(src);
                        else pair.update(src);
                        updated++;
                    }
                }
                if (starrocks) pair.insert(starrocksRows);
                else pair.target.connection.commit();
            } catch (SQLException | RuntimeException e) {
                try {
                    if (!starrocks) pair.target.connection.rollback();
                } catch (SQLException rollback) {
                    e.addSuppressed(rollback);
                }
                throw e;
            }
            return new RepairResult(inserted, updated, keys.size() - inserted - updated);
        }
    }

    private static BigDecimal minimum(Row a, Row b) {
        return a == null ? b.key : b == null || a.key.compareTo(b.key) <= 0 ? a.key : b.key;
    }

    private record Row(BigDecimal key, byte[] hash, Object[] values) {}

    private static MessageDigest digest() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    private static Object readValue(ResultSet rows, int index) throws SQLException {
        Object value = rows.getObject(index);
        if (value instanceof Clob || value instanceof Blob || value instanceof SQLXML || value instanceof java.sql.Array) {
            throw new IllegalArgumentException("对账字段包含不支持的大对象或复合类型，请通过字段映射排除");
        }
        return value;
    }

    private static void hashValue(MessageDigest md, Object value) {
        if (value == null) {
            md.update(ByteBuffer.allocate(4).putInt(-1).array());
            return;
        }
        String normalized = value instanceof Boolean bool ? (bool ? "1" : "0")
                : value instanceof Double d && !Double.isFinite(d) ? d.toString()
                : value instanceof Float f && !Float.isFinite(f) ? f.toString()
                : value instanceof Number ? new BigDecimal(value.toString()).stripTrailingZeros().toPlainString()
                : value instanceof Timestamp time ? time.toLocalDateTime().toString() : value.toString();
        byte[] bytes = value instanceof byte[] binary ? binary : normalized.getBytes(StandardCharsets.UTF_8);
        md.update(ByteBuffer.allocate(4).putInt(bytes.length).array());
        md.update(bytes);
    }

    private static final class Cursor implements AutoCloseable {
        private final PreparedStatement statement;
        private final ResultSet rows;
        private BigDecimal previous;
        private final int columnCount;

        Cursor(PreparedStatement statement) throws SQLException {
            this.statement = statement;
            try {
                this.rows = statement.executeQuery();
                this.columnCount = rows.getMetaData().getColumnCount();
            } catch (SQLException e) {
                statement.close();
                throw e;
            }
        }

        Row next() throws SQLException {
            if (!rows.next()) {
                return null;
            }
            BigDecimal key = rows.getBigDecimal(1);
            if (key == null || (previous != null && previous.compareTo(key) >= 0)) {
                throw new IllegalArgumentException("对账要求唯一、非空且按数值升序的单列主键");
            }
            previous = key;
            Object[] values = new Object[columnCount];
            values[0] = key;
            var md = digest();
            hashValue(md, key);
            for (int i = 1; i < values.length; i++) {
                values[i] = readValue(rows, i + 1);
                hashValue(md, values[i]);
            }
            return new Row(key, md.digest(), values);
        }

        @Override
        public void close() throws SQLException {
            statement.close();
        }
    }

    private static final class Table implements AutoCloseable {
        private final Connection connection;
        private final JdbcDialect dialect;
        private final String type;
        private final String name;
        private final String[] tablePath;

        Table(DataSourceConfig config, String table) throws SQLException {
            type = config.type.trim().toLowerCase(Locale.ROOT);
            dialect = JdbcDialect.of("starrocks".equals(type) ? "mysql" : type);
            tablePath = table.split("\\.", -1);
            name = Arrays.stream(tablePath).map(this::quote)
                    .reduce((left, right) -> left + "." + right).orElseThrow();
            connection = DriverManager.getConnection(DiagnosticService.buildJdbcUrl(config),
                    config.username, config.password);
        }

        String quote(String identifier) {
            if (identifier == null || !identifier.matches("[\\p{L}_][\\p{L}\\p{N}_$-]{0,127}")) {
                throw new IllegalArgumentException("对账要求明确的表和字段名: " + identifier);
            }
            return dialect.quoteIdentifier(identifier);
        }

        List<String> columns() throws SQLException {
            try (Statement statement = connection.createStatement();
                    ResultSet rows = statement.executeQuery("SELECT * FROM " + name + " WHERE 1=0")) {
                ResultSetMetaData metadata = rows.getMetaData();
                List<String> columns = new ArrayList<>();
                for (int index = 1; index <= metadata.getColumnCount(); index++) {
                    columns.add(metadata.getColumnName(index));
                }
                return columns;
            }
        }

        void beginRead() throws SQLException {
            if (!"starrocks".equals(type)) {
                connection.setAutoCommit(false);
            }
        }

        @Override
        public void close() throws SQLException {
            connection.close();
        }
    }

    private static final class Tables implements AutoCloseable {
        private final Table source;
        private final Table target;
        private final List<String> sourceColumns = new ArrayList<>();
        private final List<String> targetColumns = new ArrayList<>();
        private final String timeColumn;
        private final Timestamp from;
        private final Timestamp to;

        Tables(DataSourceConfig src, DataSourceConfig dst, SyncTaskConfig task, Request request) throws SQLException {
            if (ConnectorTypes.PARITY_UNSUPPORTED_SOURCES.contains(src.type) || ConnectorTypes.isTiDbCdc(src)) {
                throw new IllegalArgumentException("该源连接器暂不支持数据库对账或补数");
            }
            if ("doris".equalsIgnoreCase(dst.type) || ConnectorTypes.NON_JDBC_SINKS.contains(dst.type)) {
                throw new IllegalArgumentException("该目标连接器暂不支持数据库对账或补数");
            }
            String table = request.table;
            if (table == null || task.tables == null || !task.tables.contains(table)) {
                throw new IllegalArgumentException("请选择任务中明确配置的源表");
            }
            String targetName = PipelineYamlBuilder.resolveTargetTable(task, dst.type, table);
            if (task.tables.stream().filter(t -> PipelineYamlBuilder.resolveTargetTable(task, dst.type, t)
                    .equalsIgnoreCase(targetName)).count() != 1
                    || hasText(task.cityTagColumn) || hasText(task.cityNameColumn)
                    || hasText(task.customProjection) || hasText(task.rowFilter)) {
                throw new IllegalArgumentException("当前对账支持一对一路由及显式字段映射");
            }
            var keys = task.tablePrimaryKeys == null ? List.<String>of()
                    : task.tablePrimaryKeys.getOrDefault(table, List.of());
            if (keys.size() != 1) {
                throw new IllegalArgumentException("对账要求任务已保存单列数值主键，请通过源表选择器更新任务");
            }
            timeColumn = hasText(request.timeColumn) ? request.timeColumn : null;
            from = timestamp(request.from);
            to = timestamp(request.to);
            if ((from != null || to != null) && timeColumn == null || from != null && to != null && !from.before(to)) {
                throw new IllegalArgumentException("请填写有效的时间字段和范围");
            }
            source = new Table(src, table);
            try {
                target = new Table(dst, targetName);
            } catch (SQLException | RuntimeException e) {
                source.close();
                throw e;
            }
            try {
                var sourceNames = source.columns();
                var targetNames = target.columns();
                Map<String, String> mapped = task.tableColumns == null ? null : task.tableColumns.get(table);
                if (mapped == null || mapped.isEmpty()) {
                    sourceColumns.addAll(sourceNames);
                } else {
                    for (String column : mapped.keySet()) {
                        sourceColumns.add(findColumn(sourceNames, column));
                    }
                }
                String pk = findColumn(sourceColumns, keys.get(0));
                sourceColumns.remove(pk);
                sourceColumns.add(0, pk);
                for (String column : sourceColumns) {
                    findColumn(sourceNames, column);
                    String destination = mapped == null || mapped.isEmpty() ? column
                            : mapped.get(findColumn(new ArrayList<>(mapped.keySet()), column));
                    targetColumns.add(findColumn(targetNames, destination));
                }
                verifyKey(source, sourceColumns.get(0));
                verifyKey(target, targetColumns.get(0));
                if (timeColumn != null) {
                    findColumn(sourceColumns, timeColumn);
                }
            } catch (SQLException | RuntimeException e) {
                close();
                throw e;
            }
        }

        private static void verifyKey(Table table, String expected) throws SQLException {
            String sql = "SELECT " + table.quote(expected) + " FROM " + table.name + " WHERE 1=0";
            String[] path = table.tablePath;
            try (Statement statement = table.connection.createStatement(); ResultSet rows = statement.executeQuery(sql)) {
                if (switch (rows.getMetaData().getColumnType(1)) {
                    case Types.TINYINT, Types.SMALLINT, Types.INTEGER, Types.BIGINT, Types.NUMERIC, Types.DECIMAL -> false;
                    default -> true;
                }) {
                    throw new IllegalArgumentException("对账主键必须为数值类型");
                }
            }
            if ("starrocks".equals(table.type)) {
                try (Statement statement = table.connection.createStatement();
                        ResultSet rows = statement.executeQuery("SHOW CREATE TABLE " + table.name)) {
                    String ddl = rows.next() ? rows.getString(2) : "";
                    String key = java.util.regex.Pattern.quote(expected);
                    var primary = java.util.regex.Pattern.compile("(?i)\\bPRIMARY\\s+KEY\\s*\\(\\s*`?" + key + "`?\\s*\\)");
                    if (!primary.matcher(ddl).find()) {
                        throw new IllegalArgumentException("目标 StarRocks 表须使用对应的单列主键模型");
                    }
                }
            } else {
                try (Statement statement = table.connection.createStatement();
                        ResultSet rows = statement.executeQuery(sql)) {
                    var meta = rows.getMetaData();
                    String catalog = meta.getCatalogName(1);
                    String schema = meta.getSchemaName(1);
                    String name = meta.getTableName(1);
                    if (name == null || name.isBlank()) name = path[path.length - 1];
                    if ((schema == null || schema.isBlank()) && path.length > 1 && !"mysql".equals(table.type)) {
                        schema = path[path.length - 2];
                    }
                    if ((catalog == null || catalog.isBlank())
                            && (path.length == 3 || path.length == 2 && "mysql".equals(table.type))) {
                        catalog = path[0];
                    }
                    try (ResultSet keys = table.connection.getMetaData().getPrimaryKeys(
                            catalog == null || catalog.isBlank() ? table.connection.getCatalog() : catalog,
                            schema == null || schema.isBlank() ? null : schema, name)) {
                        if (!keys.next() || !expected.equalsIgnoreCase(keys.getString("COLUMN_NAME")) || keys.next()) {
                            throw new IllegalArgumentException("源表及目标表必须使用映射后的单列主键");
                        }
                    }
                }
            }
        }

        private static String findColumn(List<String> columns, String name) {
            if (columns.contains(name)) {
                return name;
            }
            var matches = columns.stream().filter(c -> c.equalsIgnoreCase(name)).toList();
            if (matches.size() != 1) {
                throw new IllegalArgumentException("缺失或存在歧义的对账字段: " + name);
            }
            return matches.get(0);
        }

        Cursor scan(boolean left) throws SQLException {
            Table table = left ? source : target;
            table.beginRead();
            return query(left, null);
        }

        Row find(boolean left, BigDecimal key) throws SQLException {
            try (Cursor cursor = query(left, key)) {
                Row row = cursor.next();
                if (row != null && cursor.next() != null) {
                    throw new IllegalArgumentException("主键查询返回多行");
                }
                return row;
            }
        }

        Cursor query(boolean left, BigDecimal key) throws SQLException {
            Table table = left ? source : target;
            List<String> columns = left ? sourceColumns : targetColumns;
            String keySql = table.quote(columns.get(0));
            String sql = "SELECT " + columnSql(table, columns) + " FROM " + table.name;
            List<String> conditions = new ArrayList<>();
            if (key != null) {
                conditions.add(keySql + " = ?");
            }
            // Apply the scope to source repairs only, so an existing out-of-scope target row can be updated.
            boolean scoped = timeColumn != null && (key == null || left);
            if (scoped) {
                String timeSql = table.quote(columns.get(sourceColumns.indexOf(findColumn(sourceColumns, timeColumn))));
                if (from != null) conditions.add(timeSql + " >= ?");
                if (to != null) conditions.add(timeSql + " < ?");
            }
            if (!conditions.isEmpty()) sql += " WHERE " + String.join(" AND ", conditions);
            sql += " ORDER BY " + keySql;
            var statement = table.connection.prepareStatement(sql);
            try {
                statement.setQueryTimeout(120);
                if (key == null) {
                    boolean mysqlStreaming = table.connection.getClass().getName().startsWith("com.mysql.cj.jdbc.");
                    statement.setFetchSize(mysqlStreaming ? Integer.MIN_VALUE : 1000);
                }
                int param = 1;
                if (key != null) statement.setBigDecimal(param++, key);
                if (scoped && from != null) statement.setTimestamp(param++, from);
                if (scoped && to != null) statement.setTimestamp(param, to);
                return new Cursor(statement);
            } catch (SQLException | RuntimeException e) {
                statement.close();
                throw e;
            }
        }

        void insert(List<Row> rows) throws SQLException {
            if (rows.isEmpty()) return;
            String names = columnSql(target, targetColumns);
            String tuple = "(" + String.join(",", Collections.nCopies(targetColumns.size(), "?")) + ")";
            String values = String.join(",", Collections.nCopies(rows.size(), tuple));
            try (var statement = target.connection.prepareStatement(
                    "INSERT INTO " + target.name + " (" + names + ") VALUES " + values)) {
                statement.setQueryTimeout(120);
                int index = 1;
                for (Row row : rows) {
                    for (Object value : row.values) statement.setObject(index++, value);
                }
                statement.executeUpdate();
            }
        }

        void update(Row row) throws SQLException {
            if (targetColumns.size() == 1) {
                return;
            }
            var assignments = targetColumns.subList(1, targetColumns.size()).stream()
                    .map(c -> target.quote(c) + " = ?").toList();
            try (var statement = target.connection.prepareStatement("UPDATE " + target.name + " SET "
                    + String.join(", ", assignments) + " WHERE " + target.quote(targetColumns.get(0)) + " = ?")) {
                statement.setQueryTimeout(120);
                for (int i = 1; i < row.values.length; i++) statement.setObject(i, row.values[i]);
                statement.setBigDecimal(row.values.length, row.key);
                if (statement.executeUpdate() != 1) {
                    throw new SQLException("目标记录已发生并发变化");
                }
            }
        }

        private static String columnSql(Table table, List<String> columns) {
            return String.join(", ", columns.stream().map(table::quote).toList());
        }

        @Override
        public void close() throws SQLException {
            try {
                target.close();
            } finally {
                source.close();
            }
        }
    }

    private static Timestamp timestamp(String value) {
        if (!hasText(value)) return null;
        try {
            return Timestamp.valueOf(LocalDateTime.parse(value));
        } catch (java.time.format.DateTimeParseException e) {
            throw new IllegalArgumentException("时间格式应为 yyyy-MM-ddTHH:mm[:ss]", e);
        }
    }

    private static boolean hasText(String value) {
        return value != null && !value.isBlank();
    }
}
