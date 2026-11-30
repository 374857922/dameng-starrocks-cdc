package com.dm8.cdc.platform.service;

import com.dm8.cdc.util.Utf8TextLimit;

import com.dm8.cdc.platform.model.PlatformModels.DataSourceConfig;
import com.dm8.cdc.platform.model.PlatformModels.SyncTaskConfig;
import com.dm8.cdc.sink.jdbc.JdbcDialect;
import java.math.BigDecimal;
import java.io.*;
import java.security.DigestOutputStream;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.sql.*;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.*;

public final class ParityService {
    private static final int SEGMENT_SIZE = 10000;
    private static final int MAX_DIFFERENCES = 500;
    private static final int MAX_SEGMENTS = 10000;
    // Bound returned key text independently of count; repair also repeats each key in the proof map.
    private static final int MAX_DIFFERENCE_KEY_CHARS = 32768;
    private static final int MAX_SEGMENT_KEY_CHARS = 262144;
    private static final int MAX_REPAIR_LOB = 4 * 1024 * 1024;
    private static final int MAX_REPAIR_ROW = 16 * 1024 * 1024;
    private static final ObjectMapper JSON = new ObjectMapper();

    public record Request(String table, String timeColumn, String from, String to, List<String> keys,
            Map<String, String> expected, boolean confirmQuiesced, String keyFrom, String keyTo) {
        public Request(String table, String timeColumn, String from, String to, List<String> keys,
                       Map<String, String> expected, boolean confirmQuiesced) {
            this(table, timeColumn, from, to, keys, expected, confirmQuiesced, null, null);
        }

        Request withRepair(List<String> keys, Map<String, String> expected, boolean confirmed) {
            return new Request(table, timeColumn, from, to, keys, expected, confirmed, keyFrom, keyTo);
        }

        public Request(String table, String timeColumn, String from, String to, List<String> keys) {
            this(table, timeColumn, from, to, keys, null, false);
        }
    }
    public record Difference(String key, String state, String expected) {}
    public record Segment(String firstKey, String lastKey, long sourceRows, long targetRows,
            String sourceChecksum, String targetChecksum) {}
    public record Result(long sourceRows, long targetRows, long differences, List<Difference> keys,
            List<Segment> segments, long missingTarget, long targetOnly, long changed, boolean segmentsTruncated,
            boolean truncationEnabled, long truncatedSourceRows, long matchedAfterTruncation) {}
    public record RepairResult(int inserted, int updated, int unchangedOrMissing, int verified) {}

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
            long failures = 0, missing = 0, extra = 0, changed = 0;
            long truncatedRows = 0, matchedAfterTruncation = 0;
            boolean truncated = false, differencesTruncated = false;
            int differenceKeyChars = 0, segmentKeyChars = 0;
            for (Row src = left.next(), dst = right.next(); src != null || dst != null;) {
                MessageDigest srcDigest = digest();
                MessageDigest dstDigest = digest();
                long srcCount = 0;
                long dstCount = 0;
                String firstKey = minimum(src, dst).token();
                String lastKey = firstKey;
                for (int index = 0; index < SEGMENT_SIZE && (src != null || dst != null); index++) {
                    Key key = minimum(src, dst);
                    lastKey = key.token();
                    boolean hasSrc = src != null && src.key.compareTo(key) == 0;
                    boolean hasDst = dst != null && dst.key.compareTo(key) == 0;
                    boolean differs = !hasSrc || !hasDst || !Arrays.equals(src.hash, dst.hash);
                    if (differs) {
                        failures++;
                        if (!hasSrc) extra++;
                        else if (!hasDst) missing++;
                        else changed++;
                        if (!differencesTruncated && differences.size() < MAX_DIFFERENCES
                                && differenceKeyChars + lastKey.length() <= MAX_DIFFERENCE_KEY_CHARS) {
                            differenceKeyChars += lastKey.length();
                            differences.add(new Difference(lastKey,
                                    !hasSrc ? "TARGET_ONLY" : !hasDst ? "MISSING_TARGET" : "DIFFERENT",
                                    hasSrc ? pair.proof(key, src, hasDst ? dst : null) : null));
                        } else differencesTruncated = true;
                    }
                    if (hasSrc) {
                        if (src.truncated) {
                            truncatedRows++;
                            if (!differs) matchedAfterTruncation++;
                        }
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
                if (!truncated && segments.size() < MAX_SEGMENTS
                        && segmentKeyChars + firstKey.length() + lastKey.length() <= MAX_SEGMENT_KEY_CHARS) {
                    segmentKeyChars += firstKey.length() + lastKey.length();
                    segments.add(new Segment(firstKey, lastKey, srcCount, dstCount,
                            HexFormat.of().formatHex(srcDigest.digest()), HexFormat.of().formatHex(dstDigest.digest())));
                } else truncated = true;
            }
            return new Result(sourceRows, targetRows, failures, differences, segments, missing, extra, changed, truncated,
                    pair.truncateSourceText, truncatedRows, matchedAfterTruncation);
        }
    }

    public RepairResult repair(DataSourceConfig source, DataSourceConfig target, SyncTaskConfig task, Request request)
            throws SQLException {
        if (!request.confirmQuiesced || request.keys == null || request.keys.isEmpty()
                || request.keys.size() > MAX_DIFFERENCES || request.expected == null
                || request.expected.size() != request.keys.size()) {
            throw new IllegalArgumentException("补数要求确认源/目标停写，并提交最近对账预览中的 1 至 500 个主键及校验凭据");
        }
        try (var pair = new Tables(source, target, task, request)) {
            boolean starrocks = "starrocks".equals(pair.target.type);
            if (starrocks && pair.targetColumns.size() != pair.target.columns().size()) {
                throw new IllegalArgumentException("StarRocks 补数要求任务覆盖目标表全部字段");
            }
            Set<Key> keys = new TreeSet<>();
            for (String token : request.keys) {
                Key key = Key.parse(token, pair.keyKinds);
                if (!key.token().equals(token) || !keys.add(key) || !request.expected.containsKey(token)) {
                    throw new IllegalArgumentException("重复或非法主键，请重新对账");
                }
            }
            if (!starrocks) pair.target.connection.setAutoCommit(false);
            int inserted = 0, updated = 0, verified = 0;
            try {
                // Preflight the entire preview before the first write. Do not accumulate LOB payloads.
                for (Key key : keys) pair.requirePreview(key, request.expected.get(key.token()), false);
                for (Key key : keys) {
                    Row dst = pair.find(false, key, false, !starrocks);
                    Row src = pair.find(true, key, true);
                    if (src == null || !pair.proof(key, src, dst).equals(request.expected.get(key.token())))
                        throw new IllegalStateException("补数前源或目标数据已变化，请重新对账");
                    if (dst == null) {
                        pair.insert(List.of(src)); inserted++;
                    } else if (!Arrays.equals(src.hash, dst.hash)) {
                        if (starrocks) pair.insert(List.of(src));
                        else pair.update(src);
                        updated++;
                    }
                    Row actual = pair.find(false, key, false, !starrocks);
                    if (actual == null || !Arrays.equals(src.hash, actual.hash)) {
                        throw new SQLException("补数后校验失败，请重新对账");
                    }
                    verified++;
                }
                if (!starrocks) pair.target.connection.commit();
            } catch (SQLException | RuntimeException e) {
                if (!starrocks) {
                    try { pair.target.connection.rollback(); } catch (SQLException rollback) { e.addSuppressed(rollback); }
                } else {
                    throw new SQLException("StarRocks 不支持本次多行补数的原子回滚，可能已部分写入；请重新对账", e);
                }
                throw e;
            }
            return new RepairResult(inserted, updated, keys.size() - inserted - updated, verified);
        }
    }

    private static Key minimum(Row a, Row b) {
        return a == null ? b.key : b == null || a.key.compareTo(b.key) <= 0 ? a.key : b.key;
    }

    enum KeyKind { NUMBER, TEXT }

    /** Numeric single keys retain their old decimal API format; other keys use JSON arrays of strings. */
    record Key(List<Object> parts) implements Comparable<Key> {
        Key { parts = List.copyOf(parts); }
        @Override public int compareTo(Key other) {
            for (int i = 0; i < parts.size(); i++) {
                Object a = parts.get(i), b = other.parts.get(i);
                int cmp = a instanceof BigDecimal n ? n.compareTo((BigDecimal)b)
                        : Arrays.compareUnsigned(((String)a).getBytes(StandardCharsets.UTF_8),
                                ((String)b).getBytes(StandardCharsets.UTF_8));
                if (cmp != 0) return cmp;
            }
            return 0;
        }
        String token() {
            if (parts.size() == 1 && parts.get(0) instanceof BigDecimal n) return decimal(n);
            try {
                return JSON.writeValueAsString(parts.stream().map(v -> v instanceof BigDecimal n ? decimal(n) : v).toList());
            } catch (IOException e) { throw new IllegalStateException(e); }
        }
        static Key parse(String token, List<KeyKind> kinds) {
            if (token == null || token.length() > 32768) throw new IllegalArgumentException("非法对账主键");
            try {
                List<String> values = new ArrayList<>();
                if (kinds.size() == 1 && kinds.get(0) == KeyKind.NUMBER) values.add(token);
                else {
                    var array = JSON.readTree(token);
                    if (array == null || !array.isArray()) throw new IllegalArgumentException("主键必须为 JSON 数组");
                    for (var item : array) {
                        if (!item.isTextual()) throw new IllegalArgumentException("主键分量必须为字符串");
                        values.add(item.asText());
                    }
                }
                if (values.size() != kinds.size()) throw new IllegalArgumentException("主键列数不匹配");
                List<Object> parts = new ArrayList<>();
                for (int i=0;i<kinds.size();i++) {
                    String value = values.get(i);
                    if (kinds.get(i) == KeyKind.NUMBER) {
                        if (!value.matches("-?[0-9]{1,80}(\\.[0-9]{1,80})?")) throw new IllegalArgumentException("非法数值主键");
                        parts.add(new BigDecimal(value).stripTrailingZeros());
                    } else {
                        if (value.length() > 4096) throw new IllegalArgumentException("字符串主键过长");
                        parts.add(value);
                    }
                }
                return new Key(parts);
            } catch (IOException e) { throw new IllegalArgumentException("主键格式错误", e); }
        }
        static String decimal(BigDecimal value) { return value.stripTrailingZeros().toPlainString(); }
    }

    private record Row(Key key, byte[] hash, Object[] values, boolean truncated) {}

    private static MessageDigest digest() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    private static KeyKind keyKind(int type) {
        return switch (type) {
            case Types.TINYINT, Types.SMALLINT, Types.INTEGER, Types.BIGINT, Types.NUMERIC, Types.DECIMAL -> KeyKind.NUMBER;
            case Types.CHAR, Types.VARCHAR, Types.NCHAR, Types.NVARCHAR -> KeyKind.TEXT;
            default -> throw new IllegalArgumentException("对账主键仅支持精确数值和普通字符串类型");
        };
    }

    static byte[] fieldHash(Object value) throws SQLException {
        var md = digest();
        if (value == null) { md.update((byte)0); return md.digest(); }
        if (value instanceof byte[] binary) { md.update((byte)2); md.update(binary); }
        else if (value instanceof Blob blob) {
            try (var in = blob.getBinaryStream()) { binaryHash(md, in, false, null); }
            catch (IOException e) { throw new SQLException("BLOB 读取失败", e); }
            finally { blob.free(); }
        } else if (value instanceof Clob clob) {
            try (var reader = clob.getCharacterStream()) { textHash(md, reader, false, null); }
            catch (IOException e) { throw new SQLException("CLOB 读取失败", e); }
            finally { clob.free(); }
        } else if (value instanceof CharSequence text) {
            md.update((byte)1); md.update(text.toString().getBytes(StandardCharsets.UTF_8));
        } else {
            if (!(value instanceof Number || value instanceof Boolean || value instanceof java.util.Date
                    || value instanceof java.time.temporal.TemporalAccessor || value instanceof UUID))
                throw new IllegalArgumentException("不支持的对账字段类型: " + value.getClass().getSimpleName());
            md.update((byte)3);
            String normalized = value instanceof Boolean bool ? (bool ? "1" : "0")
                    : value instanceof Double d && !Double.isFinite(d) ? d.toString()
                    : value instanceof Float f && !Float.isFinite(f) ? f.toString()
                    : value instanceof Number ? new BigDecimal(value.toString()).stripTrailingZeros().toPlainString()
                    : value instanceof Timestamp time ? time.toLocalDateTime().toString() : value.toString();
            md.update(normalized.getBytes(StandardCharsets.UTF_8));
        }
        return md.digest();
    }

    /** A streaming field digest with identical framing for CLOB and VARCHAR / BLOB and byte[]. */
    private static Object textHash(MessageDigest md, Reader reader, boolean retain, int[] budget) throws IOException {
        if (reader == null) { md.update((byte)0); return null; }
        md.update((byte)1);
        StringBuilder value = retain ? new StringBuilder() : null;
        try (var writer = new OutputStreamWriter(new DigestOutputStream(OutputStream.nullOutputStream(), md), StandardCharsets.UTF_8)) {
            char[] buf = new char[8192];
            int n, total = 0;
            while ((n = reader.read(buf)) != -1) {
                writer.write(buf, 0, n);
                if (retain) {
                    total += n;
                    consumeBudget(total, n * 2, budget);
                    value.append(buf, 0, n);
                }
            }
        }
        return retain ? value.toString() : null;
    }

    private static Object reconciliationText(MessageDigest field, Reader reader, boolean retain,
                                              int[] budget, boolean truncate, boolean[] truncatedRow)
            throws IOException {
        if (!truncate || reader == null) return textHash(field, reader, retain, budget);
        var prefix = Utf8TextLimit.prefix(reader, Utf8TextLimit.STARROCKS_MAX_BYTES);
        truncatedRow[0] |= prefix.truncated();
        field.update((byte) 1);
        field.update(prefix.text().getBytes(StandardCharsets.UTF_8));
        if (!retain) return null;
        consumeBudget(prefix.text().length(), prefix.text().length() * 2, budget);
        return prefix.text();
    }

    private static Object binaryHash(MessageDigest md, InputStream in, boolean retain, int[] budget) throws IOException {
        if (in == null) { md.update((byte)0); return null; }
        md.update((byte)2);
        ByteArrayOutputStream value = retain ? new ByteArrayOutputStream() : null;
        byte[] buf = new byte[8192]; int n, total = 0;
        while ((n = in.read(buf)) != -1) {
            md.update(buf, 0, n);
            if (retain) {
                total += n; consumeBudget(total, n, budget); value.write(buf, 0, n);
            }
        }
        return retain ? value.toByteArray() : null;
    }

    private static void consumeBudget(int field, int bytes, int[] budget) throws IOException {
        if (field > MAX_REPAIR_LOB || (budget[0] -= bytes) < 0) throw new IOException("补数大字段超过单字段/单行内存预算");
    }

    private static final class Cursor implements AutoCloseable {
        private final PreparedStatement statement;
        private final ResultSet rows;
        private Key previous;
        private final List<KeyKind> keyKinds;
        private final int[] types;
        private final boolean retain;
        private final boolean truncateText;

        Cursor(PreparedStatement statement, List<KeyKind> keyKinds, boolean retain, boolean truncateText) throws SQLException {
            this.statement = statement;
            this.keyKinds = keyKinds;
            this.retain = retain;
            this.truncateText = truncateText;
            try {
                this.rows = statement.executeQuery();
                var meta = rows.getMetaData();
                this.types = new int[meta.getColumnCount()];
                for (int i=0;i<types.length;i++) types[i]=meta.getColumnType(i+1);
            } catch (SQLException e) {
                statement.close();
                throw e;
            }
        }

        Row next() throws SQLException {
            if (!rows.next()) return null;
            List<Object> parts = new ArrayList<>();
            for (int i=0;i<keyKinds.size();i++) {
                Object key = keyKinds.get(i)==KeyKind.NUMBER ? rows.getBigDecimal(i+1) : rows.getString(i+1);
                if (key == null || (key instanceof String str && str.length()>4096)) throw new IllegalArgumentException("主键为空或过长");
                parts.add(key instanceof BigDecimal n ? n.stripTrailingZeros() : key);
            }
            Key key = new Key(parts);
            if (key.token().length()>32768) throw new IllegalArgumentException("主键编码超出预算");
            if (previous != null && previous.compareTo(key) >= 0) {
                throw new IllegalArgumentException("数据库主键排序与统一数值/UTF-8 二进制排序不一致或主键重复；拒绝生成不可靠对账结果");
            }
            previous = key;
            Object[] values = retain ? new Object[types.length] : null;
            int[] budget = { MAX_REPAIR_ROW };
            boolean[] truncatedRow = {false};
            var md = digest();
            for (int i=0;i<types.length;i++) {
                if (i < parts.size()) {
                    md.update(fieldHash(parts.get(i)));
                    if (retain) values[i] = parts.get(i);
                    continue;
                }
                var field = digest();
                Object value;
                try {
                    switch (types[i]) {
                        case Types.CHAR, Types.VARCHAR, Types.LONGVARCHAR, Types.NCHAR, Types.NVARCHAR,
                                Types.LONGNVARCHAR, Types.CLOB, Types.NCLOB -> {
                            try (var reader = rows.getCharacterStream(i+1)) { value=reconciliationText(field,reader,retain,budget,truncateText,truncatedRow); }
                        }
                        case Types.BINARY, Types.VARBINARY, Types.LONGVARBINARY, Types.BLOB -> {
                            try (var in=rows.getBinaryStream(i+1)) { value=binaryHash(field,in,retain,budget); }
                        }
                        default -> {
                            value=rows.getObject(i+1);
                            if (value instanceof Clob clob) {
                                try (var reader=clob.getCharacterStream()) { value=reconciliationText(field,reader,retain,budget,truncateText,truncatedRow); }
                                finally { clob.free(); }
                            } else if (value instanceof Blob blob) {
                                try (var in=blob.getBinaryStream()) { value=binaryHash(field,in,retain,budget); }
                                finally { blob.free(); }
                            } else {
                                md.update(fieldHash(value));
                                if (retain) values[i]=value;
                                continue;
                            }
                        }
                    }
                } catch (IOException e) { throw new SQLException("大字段读取/补数预算失败",e); }
                md.update(field.digest());
                if (retain) values[i]=value;
            }
            return new Row(key, md.digest(), values, truncatedRow[0]);
        }

        @Override public void close() throws SQLException { statement.close(); }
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
        private final List<KeyKind> keyKinds;
        private final String proofScope;
        private final boolean truncateSourceText;
        private final String timeColumn;
        private final Timestamp from;
        private final Timestamp to;
        private final BigDecimal keyFrom;
        private final BigDecimal keyTo;

        Tables(DataSourceConfig src, DataSourceConfig dst, SyncTaskConfig task, Request request) throws SQLException {
            if (ConnectorTypes.PARITY_UNSUPPORTED_SOURCES.contains(src.type) || ConnectorTypes.isTiDbCdc(src)) {
                throw new IllegalArgumentException("该源连接器暂不支持数据库对账或补数");
            }
            if ("doris".equalsIgnoreCase(dst.type) || ConnectorTypes.NON_JDBC_SINKS.contains(dst.type)) {
                throw new IllegalArgumentException("该目标连接器暂不支持数据库对账或补数");
            }
            String captureType = "kingbase".equalsIgnoreCase(src.type) ? "kingbase-debezium"
                    : "dameng".equalsIgnoreCase(src.type) && "debezium".equals(src.captureEngine) ? "dameng-debezium" : "";
            truncateSourceText = PipelineYamlBuilder.truncateStarRocksText(task, captureType, dst.type);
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
            if (keys.isEmpty() || keys.size() > 4) {
                throw new IllegalArgumentException("对账要求任务保存 1 至 4 列物理主键，请通过源表选择器更新任务");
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
                List<String> pks = keys.stream().map(k -> findColumn(sourceColumns, k)).toList();
                if (new HashSet<>(pks).size() != pks.size()) throw new IllegalArgumentException("重复主键列");
                sourceColumns.removeAll(pks);
                sourceColumns.addAll(0, pks);
                for (String column : sourceColumns) {
                    findColumn(sourceNames, column);
                    String destination = mapped == null || mapped.isEmpty() ? column
                            : mapped.get(findColumn(new ArrayList<>(mapped.keySet()), column));
                    targetColumns.add(findColumn(targetNames, destination));
                }
                if (new HashSet<>(targetColumns).size()!=targetColumns.size()) throw new IllegalArgumentException("目标字段映射重复");
                keyKinds = verifyKey(source, sourceColumns.subList(0, keys.size()));
                if (!keyKinds.equals(verifyKey(target, targetColumns.subList(0, keys.size()))))
                    throw new IllegalArgumentException("源与目标主键类型不兼容");
                keyFrom = numericBoundary(request.keyFrom);
                keyTo = numericBoundary(request.keyTo);
                if ((keyFrom != null || keyTo != null) && !keyKinds.equals(List.of(KeyKind.NUMBER))) {
                    throw new IllegalArgumentException("主键范围仅支持单列数值主键");
                }
                if (keyFrom != null && keyTo != null && keyFrom.compareTo(keyTo) >= 0) {
                    throw new IllegalArgumentException("主键上界必须大于下界");
                }
                proofScope = TaskRunnerService.positionFingerprint(task,src,dst) + (truncateSourceText ? "|utf8-prefix-v1" : "") + "|" + table
                        + "|" + Objects.toString(request.timeColumn,"") + "|" + Objects.toString(request.from,"")
                        + "|" + Objects.toString(request.to,"") + "|" + sourceColumns + "|" + targetColumns
                        + (keyFrom == null && keyTo == null ? "" : "|" + keyFrom + "|" + keyTo);
                if (timeColumn != null) {
                    findColumn(sourceColumns, timeColumn);
                }
            } catch (SQLException | RuntimeException e) {
                close();
                throw e;
            }
        }

        private static List<KeyKind> verifyKey(Table table, List<String> expected) throws SQLException {
            String sql = "SELECT " + columnSql(table, expected) + " FROM " + table.name + " WHERE 1=0";
            String[] path = table.tablePath;
            try (Statement statement = table.connection.createStatement(); ResultSet rows = statement.executeQuery(sql)) {
                var meta = rows.getMetaData();
                List<KeyKind> kinds = new ArrayList<>();
                for (int i=1;i<=expected.size();i++) kinds.add(keyKind(meta.getColumnType(i)));
                if ("starrocks".equals(table.type)) {
                    try (Statement st = table.connection.createStatement(); ResultSet ddlRows = st.executeQuery("SHOW CREATE TABLE " + table.name)) {
                        String ddl = ddlRows.next() ? ddlRows.getString(2) : "";
                        var pattern = java.util.regex.Pattern.compile("(?i)\\bPRIMARY\\s+KEY\\s*\\(([^)]*)\\)");
                        var match = pattern.matcher(ddl);
                        if (!match.find()) throw new IllegalArgumentException("StarRocks 必须使用主键模型");
                        var actual = Arrays.stream(match.group(1).split(",")).map(v->v.trim().replace("`","")).toList();
                        if (!new HashSet<>(actual).equals(new HashSet<>(expected)) || actual.size()!=expected.size())
                            throw new IllegalArgumentException("StarRocks 物理主键不匹配");
                    }
                } else {
                    String catalog=meta.getCatalogName(1), schema=meta.getSchemaName(1), name=meta.getTableName(1);
                    if (name==null || name.isBlank()) name=path[path.length-1];
                    boolean mysql=table.dialect instanceof JdbcDialect.MySqlDialect;
                    if (schema==null || schema.isBlank()) schema=path.length>1 && !mysql ? path[path.length-2] : null;
                    if (catalog==null || catalog.isBlank()) catalog=path.length==3 || path.length==2 && mysql ? path[0] : table.connection.getCatalog();
                    if (!mysql && (schema==null || schema.isBlank())) schema=table.connection.getSchema();
                    if (mysql ? catalog==null || catalog.isBlank() : schema==null || schema.isBlank())
                        throw new SQLException("无法确定主键元数据的命名空间");
                    Set<String> physical=new HashSet<>();
                    try (ResultSet keys=table.connection.getMetaData().getPrimaryKeys(catalog,schema,name)) {
                        while(keys.next()) {
                            if (!name.equals(keys.getString("TABLE_NAME")) || !physical.add(keys.getString("COLUMN_NAME")))
                                throw new SQLException("主键元数据不明确");
                        }
                    }
                    if (!physical.equals(new HashSet<>(expected))) throw new IllegalArgumentException("源/目标物理主键不匹配");
                }
                return List.copyOf(kinds);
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

        private static BigDecimal numericBoundary(String value) {
            if (value == null || value.isBlank()) return null;
            String trimmed = value.strip();
            if (!trimmed.matches("-?[0-9]{1,38}(\\.[0-9]{1,38})?")) {
                throw new IllegalArgumentException("主键边界须为普通十进制数");
            }
            return new BigDecimal(trimmed).stripTrailingZeros();
        }

        String proof(Key key, Row src, Row dst) throws SQLException {
            var md=digest();
            md.update(fieldHash(proofScope));
            md.update(fieldHash(key.token()));
            md.update(src.hash);
            md.update((byte)(dst==null ? 0 : 1));
            if (dst!=null) md.update(dst.hash);
            return HexFormat.of().formatHex(md.digest());
        }

        Row requirePreview(Key key, String expected, boolean retain) throws SQLException {
            Row src=find(true,key,retain), dst=find(false,key,false);
            if (src==null || expected==null || !proof(key,src,dst).equals(expected))
                throw new IllegalStateException("对账预览已失效，数据或配置发生变化，请重新对账");
            return src;
        }

        Cursor scan(boolean left) throws SQLException {
            Table table=left ? source : target;
            table.beginRead();
            return query(left, null, false, false);
        }

        Row find(boolean left, Key key, boolean retain) throws SQLException {
            return find(left, key, retain, false);
        }

        Row find(boolean left, Key key, boolean retain, boolean lock) throws SQLException {
            try (Cursor cursor=query(left,key,retain,lock)) {
                Row row=cursor.next();
                if (row!=null && (row.key.compareTo(key)!=0 || cursor.next()!=null))
                    throw new IllegalArgumentException("主键查询结果不精确（可能存在排序规则或大小写差异）");
                return row;
            }
        }

        Cursor query(boolean left, Key key, boolean retain, boolean lock) throws SQLException {
            Table table=left ? source : target;
            List<String> columns=left ? sourceColumns : targetColumns;
            List<String> pk=columns.subList(0,keyKinds.size());
            String sql="SELECT "+columnSql(table,columns)+" FROM "+table.name;
            boolean sqlServerLock = lock && table.dialect instanceof JdbcDialect.SqlServerDialect;
            if (sqlServerLock) sql += " WITH (UPDLOCK, HOLDLOCK)";
            List<String> conditions=new ArrayList<>();
            if(key!=null) for(String col:pk) conditions.add(table.quote(col)+" = ?");
            if (keyFrom != null) conditions.add(table.quote(pk.get(0)) + " >= ?");
            if (keyTo != null) conditions.add(table.quote(pk.get(0)) + " < ?");
            boolean scoped=timeColumn!=null && (key==null || left);
            if(scoped) {
                String timeSql=table.quote(columns.get(sourceColumns.indexOf(findColumn(sourceColumns,timeColumn))));
                if(from!=null) conditions.add(timeSql+" >= ?");
                if(to!=null) conditions.add(timeSql+" < ?");
            }
            if(!conditions.isEmpty()) sql+=" WHERE "+String.join(" AND ",conditions);
            List<String> order=new ArrayList<>();
            for(int i=0;i<pk.size();i++) {
                String col=table.quote(pk.get(i));
                if(keyKinds.get(i)==KeyKind.TEXT) {
                    if(table.dialect instanceof JdbcDialect.MySqlDialect && !"starrocks".equals(table.type))
                        col="CAST("+col+" AS BINARY)";
                    else if("postgres".equals(table.type)) col="convert_to("+col+", 'UTF8')";
                }
                order.add(col);
            }
            sql+=" ORDER BY "+String.join(", ",order);
            if (lock && !sqlServerLock) sql += " FOR UPDATE";
            var statement=table.connection.prepareStatement(sql);
            try {
                statement.setQueryTimeout(120);
                if(key==null) {
                    boolean mysqlStreaming=table.connection.getClass().getName().startsWith("com.mysql.cj.jdbc.");
                    statement.setFetchSize(mysqlStreaming ? Integer.MIN_VALUE : 1000);
                }
                int param=1;
                if(key!=null) for(Object value:key.parts) statement.setObject(param++,value);
                if (keyFrom != null) statement.setBigDecimal(param++, keyFrom);
                if (keyTo != null) statement.setBigDecimal(param++, keyTo);
                if(scoped && from!=null) statement.setTimestamp(param++,from);
                if(scoped && to!=null) statement.setTimestamp(param,to);
                return new Cursor(statement,keyKinds,retain,left && truncateSourceText);
            } catch(SQLException|RuntimeException e) {
                statement.close(); throw e;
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
                    for (Object value : row.values) {
                        // Connector/J can omit fractional seconds when the destination uses the MySQL protocol.
                        if ("starrocks".equals(target.type) && value instanceof Timestamp timestamp) {
                            statement.setString(index++, starRocksDateTime(timestamp.toLocalDateTime()));
                        } else if ("starrocks".equals(target.type) && value instanceof LocalDateTime timestamp) {
                            statement.setString(index++, starRocksDateTime(timestamp));
                        } else {
                            statement.setObject(index++, value);
                        }
                    }
                }
                statement.executeUpdate();
            }
        }

        void update(Row row) throws SQLException {
            int keyCount=keyKinds.size();
            if(targetColumns.size()==keyCount) return;
            var assignments=targetColumns.subList(keyCount,targetColumns.size()).stream().map(c->target.quote(c)+" = ?").toList();
            var predicate=targetColumns.subList(0,keyCount).stream().map(c->target.quote(c)+" = ?").toList();
            try(var statement=target.connection.prepareStatement("UPDATE "+target.name+" SET "
                    +String.join(", ",assignments)+" WHERE "+String.join(" AND ",predicate))) {
                statement.setQueryTimeout(120);
                int param=1;
                for(int i=keyCount;i<row.values.length;i++) statement.setObject(param++,row.values[i]);
                for(Object value:row.key.parts) statement.setObject(param++,value);
                if(statement.executeUpdate()!=1) throw new SQLException("目标记录已发生并发变化");
            }
        }

        private static String starRocksDateTime(LocalDateTime timestamp) {
            return timestamp.format(DateTimeFormatter.ISO_LOCAL_DATE_TIME).replace('T', ' ');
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
