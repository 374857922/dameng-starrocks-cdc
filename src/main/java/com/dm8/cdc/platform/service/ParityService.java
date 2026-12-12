package com.dm8.cdc.platform.service;

import com.dm8.cdc.platform.model.PlatformModels.DataSourceConfig;
import com.dm8.cdc.platform.model.PlatformModels.SyncTaskConfig;
import com.dm8.cdc.sink.jdbc.JdbcDialect;
import com.dm8.cdc.util.Utf8TextLimit;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.*;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.security.DigestOutputStream;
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

    public record Request(
            String table,
            String timeColumn,
            String from,
            String to,
            List<String> keys,
            Map<String, String> expected,
            boolean confirmQuiesced,
            String keyFrom,
            String keyTo) {
        public Request(
                String table,
                String timeColumn,
                String from,
                String to,
                List<String> keys,
                Map<String, String> expected,
                boolean confirmQuiesced) {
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

    public record Segment(
            String firstKey,
            String lastKey,
            long sourceRows,
            long targetRows,
            String sourceChecksum,
            String targetChecksum) {}

    public record Result(
            long sourceRows,
            long targetRows,
            long differences,
            List<Difference> keys,
            List<Segment> segments,
            long missingTarget,
            long targetOnly,
            long changed,
            boolean segmentsTruncated,
            boolean truncationEnabled,
            long truncatedSourceRows,
            long matchedAfterTruncation) {}

    public enum RepairState {
        COMPLETED,
        PARTIAL,
        FAILED,
        UNKNOWN
    }

    public enum RowState {
        INSERTED,
        UPDATED,
        UNCHANGED,
        FAILED,
        ROLLED_BACK,
        UNKNOWN,
        NOT_ATTEMPTED;

        boolean verified() {
            return this == INSERTED || this == UPDATED || this == UNCHANGED;
        }
    }

    public record RepairRow(String key, RowState state, String message) {}

    public record RepairResult(
            int inserted, int updated, int unchangedOrMissing, int verified, RepairState state, List<RepairRow> rows) {
        public RepairResult {
            state = state == null ? RepairState.COMPLETED : state;
            rows = rows == null ? List.of() : List.copyOf(rows);
        }
    }

    public record FieldValue(
            String type,
            boolean nullValue,
            String preview,
            long length,
            String unit,
            boolean previewTruncated,
            String checksum) {}

    public record FieldDifference(String sourceColumn, String targetColumn, FieldValue source, FieldValue target) {}

    public record DifferenceDetail(
            String key, List<FieldDifference> fields, int differingColumns, boolean sourceTextTruncated) {}

    private static final int MAX_DETAIL_COLUMNS = 50;
    private static final int MAX_FIELD_PREVIEW = 120;

    DifferenceDetail detail(
            DataSourceConfig source,
            DataSourceConfig target,
            SyncTaskConfig task,
            Request request,
            String token,
            String expected)
            throws SQLException {
        try (var pair = new Tables(source, target, task, request)) {
            Key key = Key.parse(token, pair.keyKinds);
            if (!key.token().equals(token)) throw new IllegalArgumentException("非法主键");
            Row src = pair.find(true, key, false, false, true);
            Row dst = pair.find(false, key, false, false, true);
            if (src == null || dst == null || !pair.proof(key, src, dst).equals(expected))
                throw new IllegalStateException("对账预览已失效，数据或配置发生变化，请重新对账");
            var fields = new ArrayList<FieldDifference>();
            int differingColumns = 0;
            for (int i = key.parts.size(); i < pair.sourceColumns.size(); i++) {
                FieldValue left = src.details[i], right = dst.details[i];
                if (left.checksum().equals(right.checksum())) continue;
                differingColumns++;
                if (fields.size() < MAX_DETAIL_COLUMNS) {
                    fields.add(new FieldDifference(pair.sourceColumns.get(i), pair.targetColumns.get(i), left, right));
                }
            }
            return new DifferenceDetail(token, fields, differingColumns, src.truncated);
        }
    }

    public List<String> columns(DataSourceConfig source, String name) throws SQLException {
        if ("mongodb".equalsIgnoreCase(source.type)) {
            String prefix = source.databaseName == null ? "" : source.databaseName.trim() + ".";
            if (prefix.isEmpty()
                    || !name.startsWith(prefix)
                    || !name.substring(prefix.length()).matches("[A-Za-z0-9_-]+")) {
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
        return check(source, target, task, request, (left, right) -> {});
    }

    Result check(
            DataSourceConfig source,
            DataSourceConfig target,
            SyncTaskConfig task,
            Request request,
            java.util.function.BiConsumer<Long, Long> progress)
            throws SQLException {
        return check(source, target, task, request, progress, null);
    }

    @FunctionalInterface
    private interface DifferenceConsumer {
        void accept(Difference difference) throws SQLException;
    }

    private Result check(
            DataSourceConfig source,
            DataSourceConfig target,
            SyncTaskConfig task,
            Request request,
            java.util.function.BiConsumer<Long, Long> progress,
            DifferenceConsumer observer)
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
            for (Row src = left.next(), dst = right.next(); src != null || dst != null; ) {
                MessageDigest srcDigest = digest();
                MessageDigest dstDigest = digest();
                long srcCount = 0;
                long dstCount = 0;
                String firstKey = minimum(src, dst).token();
                String lastKey = firstKey;
                for (int index = 0; index < SEGMENT_SIZE && (src != null || dst != null); index++) {
                    if ((index & 1023) == 0) {
                        if (Thread.currentThread().isInterrupted())
                            throw new java.util.concurrent.CancellationException();
                        progress.accept(sourceRows + srcCount, targetRows + dstCount);
                    }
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
                        boolean reportable = !differencesTruncated
                                && differences.size() < MAX_DIFFERENCES
                                && differenceKeyChars + lastKey.length() <= MAX_DIFFERENCE_KEY_CHARS;
                        if (reportable || observer != null && hasSrc) {
                            var difference = new Difference(
                                    lastKey,
                                    !hasSrc ? "TARGET_ONLY" : !hasDst ? "MISSING_TARGET" : "DIFFERENT",
                                    hasSrc ? pair.proof(key, src, hasDst ? dst : null) : null);
                            if (reportable) {
                                differenceKeyChars += lastKey.length();
                                differences.add(difference);
                            }
                            if (observer != null && hasSrc) observer.accept(difference);
                        }
                        if (!reportable) differencesTruncated = true;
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
                if (!truncated
                        && segments.size() < MAX_SEGMENTS
                        && segmentKeyChars + firstKey.length() + lastKey.length() <= MAX_SEGMENT_KEY_CHARS) {
                    segmentKeyChars += firstKey.length() + lastKey.length();
                    segments.add(new Segment(
                            firstKey,
                            lastKey,
                            srcCount,
                            dstCount,
                            HexFormat.of().formatHex(srcDigest.digest()),
                            HexFormat.of().formatHex(dstDigest.digest())));
                } else truncated = true;
            }
            if (Thread.currentThread().isInterrupted()) throw new java.util.concurrent.CancellationException();
            progress.accept(sourceRows, targetRows);
            return new Result(
                    sourceRows,
                    targetRows,
                    failures,
                    differences,
                    segments,
                    missing,
                    extra,
                    changed,
                    truncated,
                    pair.truncateSourceText,
                    truncatedRows,
                    matchedAfterTruncation);
        }
    }

    Result recheck(
            DataSourceConfig source, DataSourceConfig target, SyncTaskConfig task, Request scope, List<String> tokens)
            throws SQLException {
        try (var pair = new Tables(source, target, task, scope)) {
            long sourceRows = 0, targetRows = 0, missing = 0, extra = 0, changed = 0;
            long truncated = 0, matchedAfterTruncation = 0;
            var differences = new ArrayList<Difference>();
            for (String token : tokens) {
                Key key = Key.parse(token, pair.keyKinds);
                Row src = pair.find(true, key, false);
                Row dst = pair.find(false, key, false);
                if (src != null) sourceRows++;
                if (dst != null) targetRows++;
                boolean same = src != null && dst != null && Arrays.equals(src.hash, dst.hash);
                if (src != null && src.truncated) {
                    truncated++;
                    if (same) matchedAfterTruncation++;
                }
                if (same || (src == null && dst == null)) continue;
                String state;
                if (src == null) {
                    extra++;
                    state = "TARGET_ONLY";
                } else if (dst == null) {
                    missing++;
                    state = "MISSING_TARGET";
                } else {
                    changed++;
                    state = "DIFFERENT";
                }
                differences.add(new Difference(token, state, src == null ? null : pair.proof(key, src, dst)));
            }
            return new Result(
                    sourceRows,
                    targetRows,
                    differences.size(),
                    differences,
                    List.of(),
                    missing,
                    extra,
                    changed,
                    false,
                    pair.truncateSourceText,
                    truncated,
                    matchedAfterTruncation);
        }
    }

    public RepairResult repair(DataSourceConfig source, DataSourceConfig target, SyncTaskConfig task, Request request)
            throws SQLException {
        if (!request.confirmQuiesced
                || request.keys == null
                || request.keys.isEmpty()
                || request.keys.size() > MAX_DIFFERENCES
                || request.expected == null
                || request.expected.size() != request.keys.size()) {
            throw new IllegalArgumentException("补数要求确认源/目标停写，并提交最近对账预览中的 1 至 500 个主键及校验凭据");
        }
        try (var pair = new Tables(source, target, task, request)) {
            if ("starrocks".equals(pair.target.type)
                    && pair.targetColumns.size() != pair.target.columns().size())
                throw new IllegalArgumentException("StarRocks 补数要求任务覆盖目标表全部字段");
            return repair(pair, request);
        }
    }

    private RepairResult repair(Tables pair, Request request) throws SQLException {
        boolean starrocks = "starrocks".equals(pair.target.type);
        Set<Key> keys = new TreeSet<>();
        for (String token : request.keys) {
            Key key = Key.parse(token, pair.keyKinds);
            if (!key.token().equals(token) || !keys.add(key) || !request.expected.containsKey(token)) {
                throw new IllegalArgumentException("重复或非法主键，请重新对账");
            }
        }
        if (!starrocks) pair.target.connection.setAutoCommit(false);
        var rows = new ArrayList<RepairRow>();
        Key current = null;
        boolean writeAttempted = false;
        boolean committing = false;
        String step = "补数前复核失败，请重新对账";
        try {
            // Preflight the entire preview before the first write.
            for (Key key : keys) {
                current = key;
                pair.requirePreview(key, request.expected.get(key.token()), false);
            }
            for (Key key : keys) {
                current = key;
                writeAttempted = false;
                step = "补数前复核失败，请重新对账";
                Row dst = pair.find(false, key, false, !starrocks);
                Row src = pair.find(true, key, true);
                if (src == null || !pair.proof(key, src, dst).equals(request.expected.get(key.token())))
                    throw new IllegalStateException(step);
                RowState state = dst == null
                        ? RowState.INSERTED
                        : Arrays.equals(src.hash, dst.hash) ? RowState.UNCHANGED : RowState.UPDATED;
                if (state != RowState.UNCHANGED) {
                    step = "写入结果未确认，请重新对账";
                    writeAttempted = true;
                    if (starrocks || state == RowState.INSERTED) pair.insert(List.of(src));
                    else pair.update(src);
                }
                step = "补数后复核失败，请重新对账";
                Row actual = pair.find(false, key, false, !starrocks);
                if (actual == null || !Arrays.equals(src.hash, actual.hash)) throw new SQLException(step);
                rows.add(new RepairRow(key.token(), state, null));
            }
            if (!starrocks) {
                committing = true;
                pair.target.connection.commit();
            }
        } catch (SQLException | RuntimeException e) {
            boolean rollbackConfirmed = false;
            if (!starrocks) {
                try {
                    pair.target.connection.rollback();
                    rollbackConfirmed = !committing;
                } catch (SQLException rollback) {
                    e.addSuppressed(rollback);
                }
                RowState writeState = rollbackConfirmed ? RowState.ROLLED_BACK : RowState.UNKNOWN;
                rows.replaceAll(row -> row.state == RowState.UNCHANGED
                        ? row
                        : new RepairRow(row.key, writeState, rollbackConfirmedMessage(writeState)));
            }
            if (!committing && current != null) {
                RowState state =
                        !writeAttempted ? RowState.FAILED : rollbackConfirmed ? RowState.ROLLED_BACK : RowState.UNKNOWN;
                rows.add(new RepairRow(current.token(), state, step));
            }
            Set<String> processed = new HashSet<>();
            for (RepairRow row : rows) processed.add(row.key);
            for (Key key : keys) {
                if (!processed.contains(key.token()))
                    rows.add(new RepairRow(key.token(), RowState.NOT_ATTEMPTED, null));
            }
            return repairResult(rows, false);
        }
        return repairResult(rows, true);
    }

    RepairResult replayCurrentRow(
            DataSourceConfig source,
            DataSourceConfig target,
            SyncTaskConfig task,
            String table,
            Map<String, String> keyValues)
            throws SQLException {
        var scope = new Request(table, null, null, null, null);
        try (var pair = new Tables(source, target, task, scope)) {
            if ("starrocks".equals(pair.target.type)
                    && pair.targetColumns.size() != pair.target.columns().size())
                throw new IllegalArgumentException("StarRocks 重放要求任务覆盖目标表全部字段");
            List<String> parts = new ArrayList<>();
            for (String column : pair.targetColumns.subList(0, pair.keyKinds.size())) {
                String value = keyValues.get(column.toLowerCase(Locale.ROOT));
                if (value == null) throw new IllegalArgumentException("死信主键与当前映射不匹配");
                parts.add(value);
            }
            if (parts.size() != keyValues.size()) throw new IllegalArgumentException("死信主键已变更");
            String keyToken = parts.size() == 1 && pair.keyKinds.get(0) == KeyKind.NUMBER
                    ? parts.get(0)
                    : JSON.valueToTree(parts).toString();
            Key key = Key.parse(keyToken, pair.keyKinds);
            Row current = pair.find(true, key, false);
            if (current == null) throw new IllegalArgumentException("源记录已不存在，需人工核验");
            var destination = pair.find(false, key, false);
            String token = key.token();
            return repair(
                    pair, scope.withRepair(List.of(token), Map.of(token, pair.proof(key, current, destination)), true));
        }
    }

    interface ResyncListener {
        void checkCancelled();

        void scanning(long sourceRows, long targetRows);

        void applying() throws IOException;

        void applied(RepairResult batch, long offset, long elapsedMs) throws IOException;

        void verifying();
    }

    public record ResyncResult(
            long sourceRows,
            long targetRows,
            long missingTarget,
            long contentDifferences,
            long targetOnly,
            long sourceRowsTruncated) {}

    ResyncResult resync(
            DataSourceConfig source,
            DataSourceConfig target,
            SyncTaskConfig task,
            Request scope,
            java.nio.file.Path spool,
            long offset,
            String writeMode,
            ResyncListener listener)
            throws SQLException, IOException {
        listener.checkCancelled();
        try (var writer = new Tables(source, target, task, scope)) {
            if ("starrocks".equals(writer.target.type)
                    && writer.targetColumns.size() != writer.target.columns().size())
                throw new IllegalArgumentException("StarRocks 重同步要求任务覆盖目标表全部字段");
            var streamLoad = "STREAM_LOAD".equals(writeMode)
                    ? new StarRocksResyncLoad(target, String.join(".", writer.target.tablePath))
                    : null;
            if (streamLoad != null && writer.targetColumns.stream().anyMatch("__op"::equalsIgnoreCase))
                throw new IllegalArgumentException("Stream Load 重同步不支持 __op 保留字段");
            if (offset < 0) {
                // Finish the read scan before writing, so a streaming cursor never holds target read locks across a
                // batch.
                try (var out =
                        new DataOutputStream(new BufferedOutputStream(java.nio.file.Files.newOutputStream(spool)))) {
                    long[] bytes = {0};
                    check(
                            source,
                            target,
                            task,
                            scope,
                            (left, right) -> {
                                listener.checkCancelled();
                                listener.scanning(left, right);
                            },
                            difference -> {
                                byte[] key = difference.key().getBytes(StandardCharsets.UTF_8);
                                bytes[0] += Integer.BYTES + key.length + 64;
                                if (bytes[0] > 512L * 1024 * 1024)
                                    throw new IllegalStateException("差异主键超过重同步暂存上限，尚未写入。请使用主键范围对账");
                                try {
                                    out.writeInt(key.length);
                                    out.write(key);
                                    out.write(difference.expected().getBytes(StandardCharsets.US_ASCII));
                                } catch (IOException e) {
                                    throw new java.io.UncheckedIOException(e);
                                }
                            });
                    out.writeInt(-1);
                }
                listener.checkCancelled();
                listener.applying();
            } else {
                listener.applying();
            }
            long position = Math.max(0, offset);
            var batch = new LinkedHashMap<String, String>();
            int batchSize = streamLoad != null && writer.keyKinds.size() == 1
                    ? 3000
                    : "starrocks".equals(writer.target.type) ? 500 : 100;
            try (var input = new DataInputStream(new BufferedInputStream(java.nio.file.Files.newInputStream(spool)))) {
                input.skipNBytes(position);
                for (int length = input.readInt(); length != -1; length = input.readInt()) {
                    if (length < 1 || length > 98_304) throw new IOException("重同步暂存记录损坏");
                    byte[] key = new byte[length], expected = new byte[64];
                    input.readFully(key);
                    input.readFully(expected);
                    batch.put(new String(key, StandardCharsets.UTF_8), new String(expected, StandardCharsets.US_ASCII));
                    position += Integer.BYTES + length + 64;
                    if (batch.size() == batchSize)
                        applyResyncBatch(writer, scope, batch, position, offset >= 0, streamLoad, listener);
                }
            }
            if (!batch.isEmpty()) applyResyncBatch(writer, scope, batch, position, offset >= 0, streamLoad, listener);
        }
        listener.checkCancelled();
        listener.verifying();
        var verified = check(source, target, task, scope, (left, right) -> listener.checkCancelled());
        return new ResyncResult(
                verified.sourceRows(),
                verified.targetRows(),
                verified.missingTarget(),
                verified.changed(),
                verified.targetOnly(),
                verified.truncatedSourceRows());
    }

    private void applyResyncBatch(
            Tables writer,
            Request scope,
            Map<String, String> batch,
            long offset,
            boolean resumed,
            StarRocksResyncLoad streamLoad,
            ResyncListener listener)
            throws SQLException, IOException {
        listener.checkCancelled();
        long started = System.nanoTime();
        RepairResult result;
        if ("starrocks".equals(writer.target.type)) {
            result = starRocksBatch(writer, batch, streamLoad);
        } else {
            if (resumed || hasText(scope.timeColumn)) {
                for (var entry : batch.entrySet()) {
                    var key = Key.parse(entry.getKey(), writer.keyKinds);
                    var source = writer.find(true, key, false);
                    var target = writer.find(false, key, false);
                    if (source != null
                            && target != null
                            && ((resumed && Arrays.equals(source.hash, target.hash))
                                    || (hasText(scope.timeColumn)
                                            && writer.proof(key, source, null).equals(entry.getValue()))))
                        entry.setValue(writer.proof(key, source, target));
                }
            }
            result = repair(writer, scope.withRepair(List.copyOf(batch.keySet()), Map.copyOf(batch), true));
        }
        if (result.state() != RepairState.COMPLETED) throw new IllegalStateException("批次未全部验证成功。已确认的批次保留，可确认停写后续跑");
        listener.applied(
                result, offset, java.util.concurrent.TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started));
        batch.clear();
    }

    private RepairResult starRocksBatch(Tables pair, Map<String, String> expected, StarRocksResyncLoad streamLoad)
            throws SQLException {
        var keys = expected.keySet().stream()
                .map(token -> Key.parse(token, pair.keyKinds))
                .toList();
        var destination = pair.findGroup(false, keys);
        var results = new ArrayList<RepairRow>();
        var pending = new ArrayList<Row>();
        long bytes = 0;
        var wanted = new HashSet<>(keys);
        try (var cursor = pair.queryKeys(true, keys, true, false, false)) {
            for (Row source; (source = cursor.next()) != null; ) {
                Key key = source.key;
                if (!wanted.remove(key)) throw new IllegalStateException("源主键查询返回额外或重复记录");
                Row target = destination.get(key);
                if (target != null && Arrays.equals(source.hash, target.hash)) {
                    results.add(new RepairRow(key.token(), RowState.UNCHANGED, null));
                    continue;
                }
                if (!pair.proof(key, source, target).equals(expected.get(key.token()))
                        && !(pair.timeColumn != null
                                && pair.proof(key, source, null).equals(expected.get(key.token()))))
                    throw new IllegalStateException("对账数据已变化，请重新扫描");
                long size = 64;
                for (Object value : source.values) {
                    size += value instanceof byte[] binary
                            ? 3L * binary.length
                            : value instanceof String text ? 8L * text.length() : 64L;
                }
                if (!pending.isEmpty()
                        && (bytes + size > 16L * 1024 * 1024
                                || (streamLoad == null
                                        && (long) (pending.size() + 1) * pair.targetColumns.size() > 10_000))) {
                    verifyStarRocksWrite(pair, destination, pending, results, streamLoad);
                    bytes = 0;
                }
                pending.add(source);
                bytes += size;
            }
        }
        if (!wanted.isEmpty()) throw new IllegalStateException("源主键已变化，请重新扫描");
        verifyStarRocksWrite(pair, destination, pending, results, streamLoad);
        return repairResult(results, true);
    }

    private void verifyStarRocksWrite(
            Tables pair,
            Map<Key, Row> previous,
            List<Row> rows,
            List<RepairRow> outcome,
            StarRocksResyncLoad streamLoad)
            throws SQLException {
        if (rows.isEmpty()) return;
        if (streamLoad == null) pair.insert(rows);
        else {
            var payload = new ArrayList<Map<String, Object>>(rows.size());
            for (var row : rows) {
                var values = new LinkedHashMap<String, Object>();
                for (int i = 0; i < pair.targetColumns.size(); i++) {
                    values.put(pair.targetColumns.get(i), StarRocksResyncLoad.value(row.values[i]));
                }
                payload.add(values);
            }
            streamLoad.write(payload);
        }
        var actual = pair.findGroup(false, rows.stream().map(Row::key).toList());
        for (var row : rows) {
            var readback = actual.get(row.key);
            if (readback == null || !Arrays.equals(row.hash, readback.hash))
                throw new SQLException("StarRocks 批次写入结果未确认");
            outcome.add(new RepairRow(
                    row.key.token(), previous.containsKey(row.key) ? RowState.UPDATED : RowState.INSERTED, null));
        }
        rows.clear();
    }

    private static String rollbackConfirmedMessage(RowState state) {
        return state == RowState.ROLLED_BACK ? "事务已回滚" : "事务结果未确认，请重新对账";
    }

    private static RepairResult repairResult(List<RepairRow> rows, boolean completed) {
        int inserted = 0, updated = 0, unchanged = 0;
        boolean unknown = false;
        for (RepairRow row : rows) {
            switch (row.state) {
                case INSERTED -> inserted++;
                case UPDATED -> updated++;
                case UNCHANGED -> unchanged++;
                case UNKNOWN -> unknown = true;
                default -> {}
            }
        }
        RepairState state = completed
                ? RepairState.COMPLETED
                : inserted + updated > 0 ? RepairState.PARTIAL : unknown ? RepairState.UNKNOWN : RepairState.FAILED;
        return new RepairResult(inserted, updated, unchanged, inserted + updated + unchanged, state, rows);
    }

    private static Key minimum(Row a, Row b) {
        return a == null ? b.key : b == null || a.key.compareTo(b.key) <= 0 ? a.key : b.key;
    }

    enum KeyKind {
        NUMBER,
        TEXT
    }

    /** Numeric single keys retain their old decimal API format; other keys use JSON arrays of strings. */
    record Key(List<Object> parts) implements Comparable<Key> {
        Key {
            parts = List.copyOf(parts);
        }

        @Override
        public int compareTo(Key other) {
            for (int i = 0; i < parts.size(); i++) {
                Object a = parts.get(i), b = other.parts.get(i);
                int cmp = a instanceof BigDecimal n
                        ? n.compareTo((BigDecimal) b)
                        : Arrays.compareUnsigned(
                                ((String) a).getBytes(StandardCharsets.UTF_8),
                                ((String) b).getBytes(StandardCharsets.UTF_8));
                if (cmp != 0) return cmp;
            }
            return 0;
        }

        String token() {
            if (parts.size() == 1 && parts.get(0) instanceof BigDecimal n) return decimal(n);
            try {
                return JSON.writeValueAsString(parts.stream()
                        .map(v -> v instanceof BigDecimal n ? decimal(n) : v)
                        .toList());
            } catch (IOException e) {
                throw new IllegalStateException(e);
            }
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
                for (int i = 0; i < kinds.size(); i++) {
                    String value = values.get(i);
                    if (kinds.get(i) == KeyKind.NUMBER) {
                        if (!value.matches("-?[0-9]{1,80}(\\.[0-9]{1,80})?"))
                            throw new IllegalArgumentException("非法数值主键");
                        parts.add(new BigDecimal(value).stripTrailingZeros());
                    } else {
                        if (value.length() > 4096) throw new IllegalArgumentException("字符串主键过长");
                        parts.add(value);
                    }
                }
                return new Key(parts);
            } catch (IOException e) {
                throw new IllegalArgumentException("主键格式错误", e);
            }
        }

        static String decimal(BigDecimal value) {
            return value.stripTrailingZeros().toPlainString();
        }
    }

    private record Row(Key key, byte[] hash, Object[] values, boolean truncated, FieldValue[] details) {}

    private static MessageDigest digest() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    private static KeyKind keyKind(int type) {
        return switch (type) {
            case Types.TINYINT, Types.SMALLINT, Types.INTEGER, Types.BIGINT, Types.NUMERIC, Types.DECIMAL -> KeyKind
                    .NUMBER;
            case Types.CHAR, Types.VARCHAR, Types.NCHAR, Types.NVARCHAR -> KeyKind.TEXT;
            default -> throw new IllegalArgumentException("对账主键仅支持精确数值和普通字符串类型");
        };
    }

    static byte[] fieldHash(Object value) throws SQLException {
        var md = digest();
        if (value == null) {
            md.update((byte) 0);
            return md.digest();
        }
        if (value instanceof byte[] binary) {
            md.update((byte) 2);
            md.update(binary);
        } else if (value instanceof Blob blob) {
            try (var in = blob.getBinaryStream()) {
                binaryHash(md, in, false, null, null);
            } catch (IOException e) {
                throw new SQLException("BLOB 读取失败", e);
            } finally {
                blob.free();
            }
        } else if (value instanceof Clob clob) {
            try (var reader = clob.getCharacterStream()) {
                textHash(md, reader, false, null, null);
            } catch (IOException e) {
                throw new SQLException("CLOB 读取失败", e);
            } finally {
                clob.free();
            }
        } else if (value instanceof CharSequence text) {
            md.update((byte) 1);
            md.update(text.toString().getBytes(StandardCharsets.UTF_8));
        } else {
            if (!(value instanceof Number
                    || value instanceof Boolean
                    || value instanceof java.util.Date
                    || value instanceof java.time.temporal.TemporalAccessor
                    || value instanceof UUID))
                throw new IllegalArgumentException(
                        "不支持的对账字段类型: " + value.getClass().getSimpleName());
            md.update((byte) 3);
            md.update(scalarText(value).getBytes(StandardCharsets.UTF_8));
        }
        return md.digest();
    }

    private static String scalarText(Object value) {
        return value instanceof Boolean bool
                ? (bool ? "1" : "0")
                : value instanceof Double d && !Double.isFinite(d)
                        ? d.toString()
                        : value instanceof Float f && !Float.isFinite(f)
                                ? f.toString()
                                : value instanceof Number
                                        ? new BigDecimal(value.toString())
                                                .stripTrailingZeros()
                                                .toPlainString()
                                        : value instanceof Timestamp time
                                                ? time.toLocalDateTime().toString()
                                                : value.toString();
    }

    private static final class Sample {
        private final StringBuilder prefix = new StringBuilder();
        private long length;
        private String unit = "字符";
        private boolean nullValue = true;

        void text(CharSequence chars, int count) {
            nullValue = false;
            length += count;
            prefix.append(chars, 0, Math.min(count, MAX_FIELD_PREVIEW - prefix.length()));
        }

        void bytes(int count) {
            nullValue = false;
            unit = "字节";
            length += count;
        }

        FieldValue value(String type, byte[] hash) {
            boolean limited = "字符".equals(unit) && length > prefix.length();
            if (limited && !prefix.isEmpty() && Character.isHighSurrogate(prefix.charAt(prefix.length() - 1)))
                prefix.setLength(prefix.length() - 1);
            return new FieldValue(
                    type,
                    nullValue,
                    nullValue || "字节".equals(unit) ? null : prefix.toString(),
                    length,
                    unit,
                    limited,
                    HexFormat.of().formatHex(hash));
        }
    }

    /** A streaming field digest with identical framing for CLOB and VARCHAR / BLOB and byte[]. */
    private static Object textHash(MessageDigest md, Reader reader, boolean retain, int[] budget, Sample sample)
            throws IOException {
        if (reader == null) {
            md.update((byte) 0);
            return null;
        }
        md.update((byte) 1);
        if (sample != null) sample.text("", 0);
        StringBuilder value = retain ? new StringBuilder() : null;
        try (var writer = new OutputStreamWriter(
                new DigestOutputStream(OutputStream.nullOutputStream(), md), StandardCharsets.UTF_8)) {
            char[] buf = new char[8192];
            int n, total = 0;
            while ((n = reader.read(buf)) != -1) {
                writer.write(buf, 0, n);
                if (sample != null) sample.text(java.nio.CharBuffer.wrap(buf, 0, n), n);
                if (retain) {
                    total += n;
                    consumeBudget(total, n * 2, budget);
                    value.append(buf, 0, n);
                }
            }
        }
        return retain ? value.toString() : null;
    }

    private static Object reconciliationText(
            MessageDigest field,
            Reader reader,
            boolean retain,
            int[] budget,
            boolean truncate,
            boolean[] truncatedRow,
            Sample sample)
            throws IOException {
        if (!truncate || reader == null) return textHash(field, reader, retain, budget, sample);
        var prefix = Utf8TextLimit.prefix(reader, Utf8TextLimit.STARROCKS_MAX_BYTES);
        truncatedRow[0] |= prefix.truncated();
        if (sample != null) sample.text(prefix.text(), prefix.text().length());
        field.update((byte) 1);
        field.update(prefix.text().getBytes(StandardCharsets.UTF_8));
        if (!retain) return null;
        consumeBudget(prefix.text().length(), prefix.text().length() * 2, budget);
        return prefix.text();
    }

    private static Object binaryHash(MessageDigest md, InputStream in, boolean retain, int[] budget, Sample sample)
            throws IOException {
        if (in == null) {
            md.update((byte) 0);
            return null;
        }
        md.update((byte) 2);
        if (sample != null) sample.bytes(0);
        ByteArrayOutputStream value = retain ? new ByteArrayOutputStream() : null;
        byte[] buf = new byte[8192];
        int n, total = 0;
        while ((n = in.read(buf)) != -1) {
            md.update(buf, 0, n);
            if (sample != null) sample.bytes(n);
            if (retain) {
                total += n;
                consumeBudget(total, n, budget);
                value.write(buf, 0, n);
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
        private final String[] typeNames;

        Cursor(
                PreparedStatement statement,
                List<KeyKind> keyKinds,
                boolean retain,
                boolean truncateText,
                boolean detail)
                throws SQLException {
            this.statement = statement;
            this.keyKinds = keyKinds;
            this.retain = retain;
            this.truncateText = truncateText;
            try {
                this.rows = statement.executeQuery();
                var meta = rows.getMetaData();
                this.types = new int[meta.getColumnCount()];
                this.typeNames = detail ? new String[types.length] : null;
                for (int i = 0; i < types.length; i++) {
                    types[i] = meta.getColumnType(i + 1);
                    if (detail) typeNames[i] = meta.getColumnTypeName(i + 1);
                }
            } catch (SQLException e) {
                statement.close();
                throw e;
            }
        }

        Row next() throws SQLException {
            if (!rows.next()) return null;
            List<Object> parts = new ArrayList<>();
            for (int i = 0; i < keyKinds.size(); i++) {
                Object key = keyKinds.get(i) == KeyKind.NUMBER ? rows.getBigDecimal(i + 1) : rows.getString(i + 1);
                if (key == null || (key instanceof String str && str.length() > 4096))
                    throw new IllegalArgumentException("主键为空或过长");
                parts.add(key instanceof BigDecimal n ? n.stripTrailingZeros() : key);
            }
            Key key = new Key(parts);
            if (key.token().length() > 32768) throw new IllegalArgumentException("主键编码超出预算");
            if (previous != null && previous.compareTo(key) >= 0) {
                throw new IllegalArgumentException("数据库主键排序与统一数值/UTF-8 二进制排序不一致或主键重复；拒绝生成不可靠对账结果");
            }
            previous = key;
            Object[] values = retain ? new Object[types.length] : null;
            FieldValue[] details = typeNames == null ? null : new FieldValue[types.length];
            int[] budget = {MAX_REPAIR_ROW};
            boolean[] truncatedRow = {false};
            var md = digest();
            for (int i = 0; i < types.length; i++) {
                if (i < parts.size()) {
                    md.update(fieldHash(parts.get(i)));
                    if (retain) values[i] = parts.get(i);
                    continue;
                }
                var field = digest();
                Sample sample = details == null ? null : new Sample();
                Object value;
                try {
                    switch (types[i]) {
                        case Types.CHAR,
                                Types.VARCHAR,
                                Types.LONGVARCHAR,
                                Types.NCHAR,
                                Types.NVARCHAR,
                                Types.LONGNVARCHAR,
                                Types.CLOB,
                                Types.NCLOB -> {
                            try (var reader = rows.getCharacterStream(i + 1)) {
                                value = reconciliationText(
                                        field, reader, retain, budget, truncateText, truncatedRow, sample);
                            }
                        }
                        case Types.BINARY, Types.VARBINARY, Types.LONGVARBINARY, Types.BLOB -> {
                            try (var in = rows.getBinaryStream(i + 1)) {
                                value = binaryHash(field, in, retain, budget, sample);
                            }
                        }
                        default -> {
                            value = rows.getObject(i + 1);
                            if (value instanceof Clob clob) {
                                try (var reader = clob.getCharacterStream()) {
                                    value = reconciliationText(
                                            field, reader, retain, budget, truncateText, truncatedRow, sample);
                                } finally {
                                    clob.free();
                                }
                            } else if (value instanceof Blob blob) {
                                try (var in = blob.getBinaryStream()) {
                                    value = binaryHash(field, in, retain, budget, sample);
                                } finally {
                                    blob.free();
                                }
                            } else {
                                byte[] hash = fieldHash(value);
                                md.update(hash);
                                if (sample != null) {
                                    if (value instanceof byte[] binary) sample.bytes(binary.length);
                                    else if (value != null) {
                                        String text = scalarText(value);
                                        sample.text(text, text.length());
                                    }
                                    details[i] = sample.value(typeNames[i], hash);
                                }
                                if (retain) values[i] = value;
                                continue;
                            }
                        }
                    }
                } catch (IOException e) {
                    throw new SQLException("大字段读取/补数预算失败", e);
                }
                byte[] hash = field.digest();
                md.update(hash);
                if (sample != null) details[i] = sample.value(typeNames[i], hash);
                if (retain) values[i] = value;
            }
            return new Row(key, md.digest(), values, truncatedRow[0], details);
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
            name = Arrays.stream(tablePath)
                    .map(this::quote)
                    .reduce((left, right) -> left + "." + right)
                    .orElseThrow();
            connection = DriverManager.getConnection(
                    DiagnosticService.buildJdbcUrl(config), config.username, config.password);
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
        private final LocalDateTime from;
        private final LocalDateTime to;
        private final BigDecimal keyFrom;
        private final BigDecimal keyTo;

        Tables(DataSourceConfig src, DataSourceConfig dst, SyncTaskConfig task, Request request) throws SQLException {
            if (ConnectorTypes.PARITY_UNSUPPORTED_SOURCES.contains(src.type) || ConnectorTypes.isTiDbCdc(src)) {
                throw new IllegalArgumentException("该源连接器暂不支持数据库对账或补数");
            }
            if ("doris".equalsIgnoreCase(dst.type) || ConnectorTypes.NON_JDBC_SINKS.contains(dst.type)) {
                throw new IllegalArgumentException("该目标连接器暂不支持数据库对账或补数");
            }
            String captureType = "kingbase".equalsIgnoreCase(src.type)
                    ? "kingbase-debezium"
                    : "dameng".equalsIgnoreCase(src.type) && "debezium".equals(src.captureEngine)
                            ? "dameng-debezium"
                            : "";
            truncateSourceText = PipelineYamlBuilder.truncateStarRocksText(task, captureType, dst.type);
            String table = request.table;
            if (table == null || task.tables == null || !task.tables.contains(table)) {
                throw new IllegalArgumentException("请选择任务中明确配置的源表");
            }
            String targetName = PipelineYamlBuilder.resolveTargetTable(task, dst.type, table);
            if (task.tables.stream()
                                    .filter(t -> PipelineYamlBuilder.resolveTargetTable(task, dst.type, t)
                                            .equalsIgnoreCase(targetName))
                                    .count()
                            != 1
                    || hasText(task.cityTagColumn)
                    || hasText(task.cityNameColumn)
                    || hasText(task.customProjection)
                    || hasText(task.rowFilter)) {
                throw new IllegalArgumentException("当前对账支持一对一路由及显式字段映射");
            }
            var keys = task.tablePrimaryKeys == null
                    ? List.<String>of()
                    : task.tablePrimaryKeys.getOrDefault(table, List.of());
            if (keys.isEmpty() || keys.size() > 4) {
                throw new IllegalArgumentException("对账要求任务保存 1 至 4 列物理主键，请通过源表选择器更新任务");
            }
            timeColumn = hasText(request.timeColumn) ? request.timeColumn : null;
            from = timestamp(request.from);
            to = timestamp(request.to);
            if ((from != null || to != null) && timeColumn == null
                    || from != null && to != null && !from.isBefore(to)) {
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
                List<String> pks =
                        keys.stream().map(k -> findColumn(sourceColumns, k)).toList();
                if (new HashSet<>(pks).size() != pks.size()) throw new IllegalArgumentException("重复主键列");
                sourceColumns.removeAll(pks);
                sourceColumns.addAll(0, pks);
                for (String column : sourceColumns) {
                    findColumn(sourceNames, column);
                    String destination = mapped == null || mapped.isEmpty()
                            ? column
                            : mapped.get(findColumn(new ArrayList<>(mapped.keySet()), column));
                    targetColumns.add(findColumn(targetNames, destination));
                }
                if (new HashSet<>(targetColumns).size() != targetColumns.size())
                    throw new IllegalArgumentException("目标字段映射重复");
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
                proofScope = TaskRunnerService.positionFingerprint(task, src, dst)
                        + (truncateSourceText ? "|utf8-prefix-v1" : "") + "|" + table
                        + "|" + Objects.toString(request.timeColumn, "") + "|" + Objects.toString(request.from, "")
                        + "|" + Objects.toString(request.to, "") + "|" + sourceColumns + "|" + targetColumns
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
            try (Statement statement = table.connection.createStatement();
                    ResultSet rows = statement.executeQuery(sql)) {
                var meta = rows.getMetaData();
                List<KeyKind> kinds = new ArrayList<>();
                for (int i = 1; i <= expected.size(); i++) kinds.add(keyKind(meta.getColumnType(i)));
                if ("starrocks".equals(table.type)) {
                    try (Statement st = table.connection.createStatement();
                            ResultSet ddlRows = st.executeQuery("SHOW CREATE TABLE " + table.name)) {
                        String ddl = ddlRows.next() ? ddlRows.getString(2) : "";
                        var pattern = java.util.regex.Pattern.compile("(?i)\\bPRIMARY\\s+KEY\\s*\\(([^)]*)\\)");
                        var match = pattern.matcher(ddl);
                        if (!match.find()) throw new IllegalArgumentException("StarRocks 必须使用主键模型");
                        var actual = Arrays.stream(match.group(1).split(","))
                                .map(v -> v.trim().replace("`", ""))
                                .toList();
                        if (!new HashSet<>(actual).equals(new HashSet<>(expected)) || actual.size() != expected.size())
                            throw new IllegalArgumentException("StarRocks 物理主键不匹配");
                    }
                } else {
                    String catalog = meta.getCatalogName(1),
                            schema = meta.getSchemaName(1),
                            name = meta.getTableName(1);
                    if (name == null || name.isBlank()) name = path[path.length - 1];
                    boolean mysql = table.dialect instanceof JdbcDialect.MySqlDialect;
                    if (schema == null || schema.isBlank())
                        schema = path.length > 1 && !mysql ? path[path.length - 2] : null;
                    if (catalog == null || catalog.isBlank())
                        catalog =
                                path.length == 3 || path.length == 2 && mysql ? path[0] : table.connection.getCatalog();
                    if (!mysql && (schema == null || schema.isBlank())) schema = table.connection.getSchema();
                    if (mysql ? catalog == null || catalog.isBlank() : schema == null || schema.isBlank())
                        throw new SQLException("无法确定主键元数据的命名空间");
                    Set<String> physical = new HashSet<>();
                    try (ResultSet keys = table.connection.getMetaData().getPrimaryKeys(catalog, schema, name)) {
                        while (keys.next()) {
                            if (!name.equals(keys.getString("TABLE_NAME"))
                                    || !physical.add(keys.getString("COLUMN_NAME"))) throw new SQLException("主键元数据不明确");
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
            var md = digest();
            md.update(fieldHash(proofScope));
            md.update(fieldHash(key.token()));
            md.update(src.hash);
            md.update((byte) (dst == null ? 0 : 1));
            if (dst != null) md.update(dst.hash);
            return HexFormat.of().formatHex(md.digest());
        }

        Row requirePreview(Key key, String expected, boolean retain) throws SQLException {
            Row src = find(true, key, retain), dst = find(false, key, false);
            if (src == null || expected == null || !proof(key, src, dst).equals(expected))
                throw new IllegalStateException("对账预览已失效，数据或配置发生变化，请重新对账");
            return src;
        }

        Cursor scan(boolean left) throws SQLException {
            Table table = left ? source : target;
            table.beginRead();
            return query(left, null, false, false, false);
        }

        Row find(boolean left, Key key, boolean retain) throws SQLException {
            return find(left, key, retain, false);
        }

        Row find(boolean left, Key key, boolean retain, boolean lock) throws SQLException {
            return find(left, key, retain, lock, false);
        }

        Row find(boolean left, Key key, boolean retain, boolean lock, boolean detail) throws SQLException {
            try (Cursor cursor = query(left, key, retain, lock, detail)) {
                Row row = cursor.next();
                if (row != null && (row.key.compareTo(key) != 0 || cursor.next() != null))
                    throw new IllegalArgumentException("主键查询结果不精确（可能存在排序规则或大小写差异）");
                return row;
            }
        }

        Cursor query(boolean left, Key key, boolean retain, boolean lock, boolean detail) throws SQLException {
            return queryKeys(left, key == null ? List.of() : List.of(key), retain, lock, detail);
        }

        Map<Key, Row> findGroup(boolean left, List<Key> keys) throws SQLException {
            var rows = new HashMap<Key, Row>();
            var allowed = new HashSet<>(keys);
            try (var cursor = queryKeys(left, keys, false, false, false)) {
                for (Row row; (row = cursor.next()) != null; ) {
                    if (!allowed.contains(row.key) || rows.put(row.key, row) != null)
                        throw new IllegalArgumentException("主键批量查询结果不精确");
                }
            }
            return rows;
        }

        Cursor queryKeys(boolean left, List<Key> lookup, boolean retain, boolean lock, boolean detail)
                throws SQLException {
            Table table = left ? source : target;
            List<String> columns = left ? sourceColumns : targetColumns;
            List<String> pk = columns.subList(0, keyKinds.size());
            String sql = "SELECT " + columnSql(table, columns) + " FROM " + table.name;
            boolean sqlServerLock = lock && table.dialect instanceof JdbcDialect.SqlServerDialect;
            if (sqlServerLock) sql += " WITH (UPDLOCK, HOLDLOCK)";
            List<String> conditions = new ArrayList<>();
            if (!lookup.isEmpty()) {
                if (pk.size() == 1 && lookup.size() > 1) {
                    conditions.add(table.quote(pk.get(0)) + " IN ("
                            + String.join(",", Collections.nCopies(lookup.size(), "?")) + ")");
                } else {
                    String tuple = "("
                            + String.join(
                                    " AND ",
                                    pk.stream()
                                            .map(col -> table.quote(col) + " = ?")
                                            .toList()) + ")";
                    conditions.add("(" + String.join(" OR ", Collections.nCopies(lookup.size(), tuple)) + ")");
                }
            }
            if (keyFrom != null) conditions.add(table.quote(pk.get(0)) + " >= ?");
            if (keyTo != null) conditions.add(table.quote(pk.get(0)) + " < ?");
            boolean scoped = timeColumn != null && (lookup.isEmpty() || left);
            if (scoped) {
                String timeSql = table.quote(columns.get(sourceColumns.indexOf(findColumn(sourceColumns, timeColumn))));
                if (from != null) conditions.add(timeSql + " >= ?");
                if (to != null) conditions.add(timeSql + " < ?");
            }
            if (!conditions.isEmpty()) sql += " WHERE " + String.join(" AND ", conditions);
            List<String> order = new ArrayList<>();
            for (int i = 0; i < pk.size(); i++) {
                String col = table.quote(pk.get(i));
                if (keyKinds.get(i) == KeyKind.TEXT) {
                    if (table.dialect instanceof JdbcDialect.MySqlDialect && !"starrocks".equals(table.type))
                        col = "CAST(" + col + " AS BINARY)";
                    else if ("postgres".equals(table.type)) col = "convert_to(" + col + ", 'UTF8')";
                }
                order.add(col);
            }
            sql += " ORDER BY " + String.join(", ", order);
            if (lock && !sqlServerLock) sql += " FOR UPDATE";
            var statement = table.connection.prepareStatement(sql);
            try {
                statement.setQueryTimeout(120);
                if (lookup.isEmpty()) {
                    boolean mysqlStreaming =
                            table.connection.getClass().getName().startsWith("com.mysql.cj.jdbc.");
                    statement.setFetchSize(mysqlStreaming ? Integer.MIN_VALUE : 1000);
                }
                int param = 1;
                for (Key key : lookup) for (Object value : key.parts) statement.setObject(param++, value);
                if (keyFrom != null) statement.setBigDecimal(param++, keyFrom);
                if (keyTo != null) statement.setBigDecimal(param++, keyTo);
                if (scoped && from != null) bindWindowBoundary(table, statement, param++, from);
                if (scoped && to != null) bindWindowBoundary(table, statement, param, to);
                return new Cursor(statement, keyKinds, retain, left && truncateSourceText, detail);
            } catch (SQLException | RuntimeException e) {
                statement.close();
                throw e;
            }
        }

        private void bindWindowBoundary(Table table, PreparedStatement statement, int index, LocalDateTime time)
                throws SQLException {
            // Connector/J treats Timestamp as an instant and can shift a wall-clock bound into the configured DB zone.
            if (table.dialect instanceof JdbcDialect.MySqlDialect) statement.setObject(index, time);
            else statement.setTimestamp(index, Timestamp.valueOf(time));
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
            int keyCount = keyKinds.size();
            if (targetColumns.size() == keyCount) return;
            var assignments = targetColumns.subList(keyCount, targetColumns.size()).stream()
                    .map(c -> target.quote(c) + " = ?")
                    .toList();
            var predicate = targetColumns.subList(0, keyCount).stream()
                    .map(c -> target.quote(c) + " = ?")
                    .toList();
            try (var statement = target.connection.prepareStatement("UPDATE " + target.name + " SET "
                    + String.join(", ", assignments) + " WHERE " + String.join(" AND ", predicate))) {
                statement.setQueryTimeout(120);
                int param = 1;
                for (int i = keyCount; i < row.values.length; i++) statement.setObject(param++, row.values[i]);
                for (Object value : row.key.parts) statement.setObject(param++, value);
                if (statement.executeUpdate() != 1) throw new SQLException("目标记录已发生并发变化");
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

    private static LocalDateTime timestamp(String value) {
        if (!hasText(value)) return null;
        try {
            return LocalDateTime.parse(value);
        } catch (java.time.format.DateTimeParseException e) {
            throw new IllegalArgumentException("时间格式应为 yyyy-MM-ddTHH:mm[:ss]", e);
        }
    }

    private static boolean hasText(String value) {
        return value != null && !value.isBlank();
    }
}
