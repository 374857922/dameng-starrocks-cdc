package com.dm8.cdc.sink.jdbc;

import java.io.IOException;
import java.sql.Connection;
import java.sql.Date;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Time;
import java.sql.Timestamp;
import java.sql.Types;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.cdc.common.data.DateData;
import org.apache.flink.cdc.common.data.DecimalData;
import org.apache.flink.cdc.common.data.RecordData;
import org.apache.flink.cdc.common.data.StringData;
import org.apache.flink.cdc.common.data.TimeData;
import org.apache.flink.cdc.common.data.TimestampData;
import org.apache.flink.cdc.common.event.CreateTableEvent;
import org.apache.flink.cdc.common.event.DataChangeEvent;
import org.apache.flink.cdc.common.event.Event;
import org.apache.flink.cdc.common.event.OperationType;
import org.apache.flink.cdc.common.event.SchemaChangeEvent;
import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.common.schema.Column;
import org.apache.flink.cdc.common.schema.Schema;
import org.apache.flink.cdc.common.types.DataType;
import org.apache.flink.cdc.common.utils.SchemaUtils;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Flink 2.2 通用关系型数据库 {@link SinkWriter} 实现。
 *
 * <p>
 * 【核心写入与运维策略】
 * <ul>
 * <li><b>微批 + 定时双触发刷写：</b>当缓冲条数达到 {@code sink.batch-size}，或
 * {@code ProcessingTimeService}
 * 定时器每 {@code sink.flush-interval-ms} 触发，或收到 DDL / Checkpoint
 * 信号时立即提交事务，兼顾高吞吐与亚秒级低延迟。
 * <li><b>事务与自动重连：</b>采用 {@code autoCommit=false}
 * 批量提交；若遇目标库网络闪断或连接超时，自动回滚、重建连接并重试一次。
 * <li><b>Schema 动态跟踪：</b>每张表独立缓存当前 {@link Schema}、{@code FieldGetter} 及预生成
 * SQL，收到 DDL 事件先刷出旧数据再切换新表结构。
 * </ul>
 */
public class JdbcEventSinkWriter implements SinkWriter<Event> {

    private static final Logger LOG = LoggerFactory.getLogger(JdbcEventSinkWriter.class);
    private static final ObjectMapper DEAD_LETTER_JSON = new ObjectMapper();

    private final JdbcSinkConfig config;
    private final JdbcDialect dialect;
    private final Map<TableId, TableWriterState> tableStates = new HashMap<>();
    private final List<DataChangeEvent> buffer = new ArrayList<>();

    private Connection connection;
    private boolean failed, closed;
    private volatile long bufferedBytes,
            peakBufferedBytes,
            committedEvents,
            committedBatches,
            retries,
            flushFailures,
            lastFlushMillis,
            maxFlushMillis;
    private volatile int bufferedEvents;
    private volatile long lastCommitAt, oldestBufferedAt, lastWriteFailureAt;
    private final java.util.concurrent.ConcurrentHashMap<String, Long> tableCommits =
            new java.util.concurrent.ConcurrentHashMap<>();

    Map<String, Long> tableCommits() {
        return Map.copyOf(tableCommits);
    }

    private void recordTableCommit(DataChangeEvent event) {
        String table = event.tableId().identifier();
        if (tableCommits.size() < 1000 || tableCommits.containsKey(table)) tableCommits.put(table, lastCommitAt);
    }

    private String jobId;

    void bindJob(String id) {
        jobId = id;
    }

    long lastCommitAt() {
        return lastCommitAt;
    }

    long oldestBufferedAt() {
        return oldestBufferedAt;
    }

    long lastWriteFailureAt() {
        return lastWriteFailureAt;
    }

    public record Statistics(
            long bufferedBytes,
            long peakBufferedBytes,
            int bufferedEvents,
            long committedEvents,
            long committedBatches,
            long retries,
            long flushFailures,
            long lastFlushMillis,
            long maxFlushMillis) {}

    public Statistics statistics() {
        return new Statistics(
                bufferedBytes,
                peakBufferedBytes,
                bufferedEvents,
                committedEvents,
                committedBatches,
                retries,
                flushFailures,
                lastFlushMillis,
                maxFlushMillis);
    }

    private void clearBuffer() {
        buffer.clear();
        bufferedBytes = 0;
        bufferedEvents = 0;
        oldestBufferedAt = 0;
    }

    private final java.nio.file.Path dlqDirectory;
    private long lastFlushTimeMs = System.currentTimeMillis();

    private static final class TableWriterState {
        final Schema schema;
        final List<Column> columns;
        final RecordData.FieldGetter[] fieldGetters;
        final String upsertSql;
        final String deleteSql;
        final int[] deleteKeyIndexes;
        Connection verifiedConnection;

        TableWriterState(TableId tableId, Schema schema, JdbcDialect dialect) {
            this.schema = schema;
            this.columns = schema.getColumns();
            this.fieldGetters = new RecordData.FieldGetter[columns.size()];
            for (int i = 0; i < columns.size(); i++) {
                this.fieldGetters[i] =
                        RecordData.createFieldGetter(columns.get(i).getType(), i);
            }
            this.upsertSql = dialect.buildUpsertSql(tableId, schema);
            this.deleteSql = dialect.buildDeleteSql(tableId, schema);

            List<String> keyCols = schema.primaryKeys().isEmpty() ? schema.getColumnNames() : schema.primaryKeys();
            this.deleteKeyIndexes = new int[keyCols.size()];
            for (int i = 0; i < keyCols.size(); i++) {
                String k = keyCols.get(i);
                int idx = schema.getColumnNames().indexOf(k);
                this.deleteKeyIndexes[i] = idx;
            }
        }
    }

    public JdbcEventSinkWriter(JdbcSinkConfig config) throws IOException {
        this(config, null);
    }

    public JdbcEventSinkWriter(
            JdbcSinkConfig config, org.apache.flink.api.common.operators.ProcessingTimeService timeService)
            throws IOException {
        this(config, timeService, config.dlqDirectory());
    }

    JdbcEventSinkWriter(
            JdbcSinkConfig config,
            org.apache.flink.api.common.operators.ProcessingTimeService timeService,
            java.nio.file.Path dlqDirectory)
            throws IOException {
        this.config = config;
        this.dlqDirectory = dlqDirectory;
        this.dialect = JdbcDialect.of(config.getDialect());
        try {
            Class.forName(dialect.driverClassName());
            openConnection();
        } catch (Exception e) {
            throw new IOException("Failed to initialize JDBC SinkWriter (" + dialect.name() + ")", e);
        }
        if (timeService != null) {
            scheduleFlushTimer(timeService);
        }
    }

    private void scheduleFlushTimer(org.apache.flink.api.common.operators.ProcessingTimeService timeService) {
        long next = timeService.getCurrentProcessingTime() + config.getFlushIntervalMs();
        timeService.registerTimer(next, ts -> {
            if (!closed && !failed) {
                flushBuffer();
                scheduleFlushTimer(timeService);
            }
        });
    }

    private void openConnection() throws SQLException {
        closeConnectionQuietly();
        // Publish a connection only after it is fully configured. A failed setAutoCommit
        // must not leave a reusable autocommit connection after a reconnect attempt.
        Connection candidate = DriverManager.getConnection(config.getUrl(), config.getUsername(), config.getPassword());
        try {
            if (config.getFence() != null) candidate.setTransactionIsolation(Connection.TRANSACTION_READ_COMMITTED);
            candidate.setAutoCommit(false);
            if (candidate.getAutoCommit()) throw new SQLException("JDBC connection did not enter transactional mode");
            this.connection = candidate;
        } catch (SQLException | RuntimeException | Error e) {
            try {
                candidate.close();
            } catch (SQLException close) {
                e.addSuppressed(close);
            }
            throw e;
        }
    }

    @Override
    public void write(Event event, Context context) throws IOException {
        if (failed || closed) throw new IOException("JDBC sink writer is closed or failed; recover from checkpoint");
        if (event instanceof SchemaChangeEvent) {
            // Flush pending DML before switching schema state
            flushBuffer();
            SchemaChangeEvent sce = (SchemaChangeEvent) event;
            TableId tableId = sce.tableId();
            if (config.getFence() != null && config.getFence().table().equalsIgnoreCase(tableId.getTableName()))
                throw new IOException("Lease table is reserved");
            if (sce instanceof CreateTableEvent) {
                Schema s = ((CreateTableEvent) sce).getSchema();
                config.requireWritableSchema(s);
                tableStates.put(tableId, new TableWriterState(tableId, s, dialect));
            } else {
                TableWriterState existing = tableStates.get(tableId);
                if (existing != null) {
                    Schema evolved = SchemaUtils.applySchemaChangeEvent(existing.schema, sce);
                    config.requireWritableSchema(evolved);
                    tableStates.put(tableId, new TableWriterState(tableId, evolved, dialect));
                }
            }
            return;
        }

        if (event instanceof DataChangeEvent) {
            DataChangeEvent change = (DataChangeEvent) event;
            TableWriterState state = tableStates.get(change.tableId());
            long bytes;
            try {
                if (state == null) throw new IOException("Received data before schema registration");
                bytes = JdbcEventBudget.estimate(change, state.fieldGetters, config.getEventBytes());
            } catch (IOException | RuntimeException e) {
                failed = true;
                flushFailures++;
                lastWriteFailureAt = System.currentTimeMillis();
                clearBuffer();
                throw e;
            }
            if (!buffer.isEmpty() && bytes > config.getBatchBytes() - bufferedBytes) flushBuffer();
            if (buffer.isEmpty()) oldestBufferedAt = System.currentTimeMillis();
            buffer.add(change);
            bufferedBytes += bytes;
            bufferedEvents = buffer.size();
            peakBufferedBytes = Math.max(peakBufferedBytes, bufferedBytes);
            long now = System.currentTimeMillis();
            if (buffer.size() >= config.getBatchSize()
                    || bufferedBytes >= config.getBatchBytes()
                    || (now - lastFlushTimeMs) >= config.getFlushIntervalMs()) {
                flushBuffer();
            }
        }
    }

    @Override
    public void flush(boolean endOfInput) throws IOException {
        flushBuffer();
    }

    private void flushBuffer() throws IOException {
        if (failed) throw new IOException("JDBC sink writer has failed; recover from checkpoint");
        boolean nonempty = !buffer.isEmpty();
        long start = System.nanoTime();
        try {
            flushBufferInternal();
        } catch (IOException | RuntimeException | Error e) {
            // Latch unexpected driver errors too. Never flush again on close after a failed write.
            failed = true;
            flushFailures++;
            lastWriteFailureAt = System.currentTimeMillis();
            clearBuffer();
            throw e;
        } finally {
            if (nonempty) {
                lastFlushMillis = java.util.concurrent.TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
                maxFlushMillis = Math.max(maxFlushMillis, lastFlushMillis);
            }
        }
    }

    private void flushBufferInternal() throws IOException {
        if (buffer.isEmpty()) {
            lastFlushTimeMs = System.currentTimeMillis();
            return;
        }
        SQLException lastErr = null;
        for (int attempt = 1; attempt <= 2; attempt++) {
            boolean executing = false;
            boolean committing = false;
            try {
                if (connection == null || connection.isClosed()) {
                    openConnection();
                }
                config.fenceTransaction(connection);
                // Restored schemas can reach the writer without going through the metadata applier.
                for (var event : buffer) {
                    var state = tableStates.get(event.tableId());
                    if (state.verifiedConnection != connection
                            && !state.schema.primaryKeys().isEmpty()) {
                        JdbcPrimaryKeyGuard.verify(connection, dialect, event.tableId(), state.schema.primaryKeys());
                        state.verifiedConnection = connection;
                    }
                }
                executing = true;
                executeBatch(buffer);
                executing = false;
                committing = true;
                connection.commit();
                committing = false;
                committedEvents += buffer.size();
                committedBatches++;
                lastCommitAt = System.currentTimeMillis();
                for (var committed : buffer) recordTableCommit(committed);
                LOG.debug(
                        "[JDBC Sink:{}] Flushed {} change events in batch successfully", dialect.name(), buffer.size());
                clearBuffer();
                lastFlushTimeMs = System.currentTimeMillis();
                return;
            } catch (SQLException e) {
                lastErr = e;
                boolean rolledBack = false;
                try {
                    if (connection != null) {
                        connection.rollback();
                        rolledBack = true;
                    }
                } catch (SQLException rollback) {
                    e.addSuppressed(rollback);
                }
                if (committing)
                    throw new IOException("JDBC commit outcome unknown; stop and recover from checkpoint", e);
                if (config.getFence() != null && "55000".equals(e.getSQLState()))
                    throw new IOException("PostgreSQL fencing rejected stale execution", e);
                if (config.isDlqEnabled() && executing && rolledBack && isRowError(e)) {
                    flushIndividually();
                    lastFlushTimeMs = System.currentTimeMillis();
                    return;
                }
                LOG.warn("[JDBC Sink:{}] Flush attempt {} failed: {}", dialect.name(), attempt, e.getMessage());
                if (attempt == 1) {
                    retries++;
                    try {
                        openConnection();
                    } catch (SQLException ignored) {
                    }
                }
            }
        }
        throw new IOException("JDBC sink flush failed after retries: " + lastErr.getMessage(), lastErr);
    }

    private static boolean isRowError(SQLException error) {
        for (Throwable cause : error) {
            if (cause instanceof SQLException sql
                    && sql.getSQLState() != null
                    && sql.getSQLState().startsWith("22")) {
                return true;
            }
        }
        return false;
    }

    private void flushIndividually() throws IOException {
        var iterator = buffer.iterator();
        while (iterator.hasNext()) {
            DataChangeEvent event = iterator.next();
            try {
                config.fenceTransaction(connection);
                executeBatch(List.of(event));
            } catch (SQLException e) {
                try {
                    connection.rollback();
                } catch (SQLException rollback) {
                    e.addSuppressed(rollback);
                    throw new IOException("Failed to roll back rejected JDBC row", e);
                }
                if (!isRowError(e)) {
                    throw new IOException("JDBC row write failed", e);
                }
                writeDeadLetter(event, e);
                // Never acknowledge a skipped event or write later events after a rejected row.
                throw new IOException("JDBC row quarantined; fix source/target and recover from checkpoint", e);
            }
            try {
                connection.commit();
                committedEvents++;
                committedBatches++;
                lastCommitAt = System.currentTimeMillis();
                recordTableCommit(event);
            } catch (SQLException e) {
                throw new IOException("Failed to commit JDBC row", e);
            }
            iterator.remove();
        }
        clearBuffer();
    }

    public static String targetFingerprint(String url) {
        try {
            byte[] digest = java.security.MessageDigest.getInstance("SHA-256")
                    .digest(url.getBytes(java.nio.charset.StandardCharsets.UTF_8));
            return java.util.HexFormat.of().formatHex(digest);
        } catch (java.security.NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    private void writeDeadLetter(DataChangeEvent event, SQLException error) throws IOException {
        var directory = dlqDirectory;
        java.nio.file.Files.createDirectories(directory);
        var entry = new java.util.LinkedHashMap<String, Object>();
        entry.put("version", 2);
        String incidentId = java.util.UUID.randomUUID().toString();
        entry.put("incidentId", incidentId);
        entry.put("recoveryPolicy", "FIX_AND_RESUME_CHECKPOINT");
        long timestamp = System.currentTimeMillis();
        entry.put("timestamp", timestamp);
        entry.put("table", event.tableId().identifier());
        entry.put("targetFingerprint", targetFingerprint(config.getUrl()));
        entry.put("operation", event.op().name());
        entry.put("sqlState", error.getSQLState());
        // Driver messages can contain credentials or row values; retain only diagnostics codes.
        entry.put("vendorCode", error.getErrorCode());
        TableWriterState state = tableStates.get(event.tableId());
        entry.put("primaryKeys", state.schema.primaryKeys());
        entry.put(
                "columns",
                state.columns.stream()
                        .map(column -> Map.of(
                                "name", column.getName(),
                                "type", column.getType().getTypeRoot().name(),
                                "precision",
                                        org.apache.flink.cdc.common.types.DataTypes.getPrecision(column.getType())
                                                .orElse(0),
                                "scale",
                                        org.apache.flink.cdc.common.types.DataTypes.getScale(column.getType())
                                                .orElse(0)))
                        .toList());
        var before = deadLetterRow(state, event.before());
        var after = deadLetterRow(state, event.after());
        entry.put("before", before);
        entry.put("after", after);
        entry.put(
                "schemaFingerprint",
                targetFingerprint(
                        DEAD_LETTER_JSON.writeValueAsString(List.of(entry.get("primaryKeys"), entry.get("columns")))));
        byte[] json = DEAD_LETTER_JSON.writeValueAsBytes(entry);
        var temporary = java.nio.file.Files.createTempFile(directory, ".dead-letter-", ".tmp");
        try {
            try (var file = new java.io.FileOutputStream(temporary.toFile())) {
                file.write(json);
                file.getFD().sync();
            }
            java.nio.file.Files.move(
                    temporary, directory.resolve(incidentId + ".json"), java.nio.file.StandardCopyOption.ATOMIC_MOVE);
            if (config.dlqTask() != null && !config.dlqTask().isBlank()) {
                JdbcIncidentStore.writeSummary(
                        directory,
                        new JdbcIncidentStore.Incident(
                                incidentId,
                                timestamp,
                                event.tableId().identifier(),
                                event.op().name(),
                                error.getSQLState(),
                                error.getErrorCode(),
                                jobId,
                                targetFingerprint(config.getUrl()),
                                JdbcIncidentStore.maskedKeys(
                                        state.schema.primaryKeys(), after == null ? before : after)));
            }
        } finally {
            java.nio.file.Files.deleteIfExists(temporary);
        }
    }

    private static Map<String, Object> deadLetterRow(TableWriterState state, RecordData row) {
        if (row == null) {
            return null;
        }
        var values = new java.util.LinkedHashMap<String, Object>();
        for (int i = 0; i < state.columns.size(); i++) {
            Object value = state.fieldGetters[i].getFieldOrNull(row);
            if (value instanceof DateData date) value = date.toLocalDate().toString();
            if (value instanceof TimeData time) value = time.toLocalTime().toString();
            if (value instanceof TimestampData stamp)
                value = stamp.toLocalDateTime().toString();
            if (value instanceof DecimalData decimal)
                value = decimal.toBigDecimal().toPlainString();
            values.put(
                    state.columns.get(i).getName(),
                    value == null || value instanceof Number || value instanceof Boolean || value instanceof byte[]
                            ? value
                            : value.toString());
        }
        return values;
    }

    /**
     * 批量刷写缓冲队列：将连续的同表、同操作（UPSERT 或非空键 DELETE）事件合并到同一个
     * {@link PreparedStatement#addBatch()} + {@link PreparedStatement#executeBatch()} 批次中提交，
     * 遇到跨表、操作切换、主键变更 UPDATE 或无主键 NULL 列 DELETE 时立即先刷出当前批次以严格保证事件因果顺序。
     */
    private void executeBatch(List<DataChangeEvent> events) throws SQLException {
        PreparedStatement batchPs = null;
        TableId batchTable = null;
        boolean batchIsDelete = false;
        int batchCount = 0;
        int maxBatch = Math.max(1, config.getBatchSize());

        try {
            for (DataChangeEvent dce : events) {
                TableWriterState state = tableStates.get(dce.tableId());
                if (state == null) {
                    throw new SQLException("Received data before schema registration for " + dce.tableId());
                }
                OperationType op = dce.op();
                if (op == OperationType.DELETE) {
                    RecordData before = dce.before();
                    if (before == null) {
                        continue;
                    }
                    Object[] keyVals = new Object[state.deleteKeyIndexes.length];
                    boolean hasNull = false;
                    for (int i = 0; i < state.deleteKeyIndexes.length; i++) {
                        keyVals[i] = state.fieldGetters[state.deleteKeyIndexes[i]].getFieldOrNull(before);
                        if (keyVals[i] == null) {
                            hasNull = true;
                        }
                    }
                    if (hasNull) {
                        // 无主键表含 NULL 列：先刷出已攒批次再执行动态 IS NULL DELETE
                        batchPs = flushAndCloseBatch(batchPs, batchCount);
                        batchTable = null;
                        batchCount = 0;
                        executeDynamicNullDelete(dce.tableId(), state, keyVals);
                    } else {
                        if (batchPs == null
                                || !batchIsDelete
                                || !dce.tableId().equals(batchTable)
                                || batchCount >= maxBatch) {
                            batchPs = flushAndCloseBatch(batchPs, batchCount);
                            batchPs = connection.prepareStatement(state.deleteSql);
                            batchTable = dce.tableId();
                            batchIsDelete = true;
                            batchCount = 0;
                        }
                        for (int i = 0; i < state.deleteKeyIndexes.length; i++) {
                            int colIdx = state.deleteKeyIndexes[i];
                            bindParameter(
                                    batchPs,
                                    i + 1,
                                    keyVals[i],
                                    state.columns.get(colIdx).getType());
                        }
                        batchPs.addBatch();
                        batchCount++;
                    }
                } else {
                    // UPDATE 修改了主键值，或目标表无主键（upsert 退化为 INSERT）时，先刷出前置批次并按
                    // before 镜像删除旧行，再写入 after，避免目标库残留旧行；同一事务内保持事件顺序
                    if (op == OperationType.UPDATE
                            && dce.before() != null
                            && dce.after() != null
                            && requiresDeleteOfBeforeImage(state, dce.before(), dce.after())) {
                        batchPs = flushAndCloseBatch(batchPs, batchCount);
                        batchTable = null;
                        batchCount = 0;
                        executeNullSafeDelete(dce.tableId(), state, dce.before());
                    }
                    RecordData after = dce.after();
                    if (after == null) {
                        continue;
                    }
                    if (batchPs == null
                            || batchIsDelete
                            || !dce.tableId().equals(batchTable)
                            || batchCount >= maxBatch) {
                        batchPs = flushAndCloseBatch(batchPs, batchCount);
                        batchPs = connection.prepareStatement(state.upsertSql);
                        batchTable = dce.tableId();
                        batchIsDelete = false;
                        batchCount = 0;
                    }
                    for (int i = 0; i < state.columns.size(); i++) {
                        bindParameter(
                                batchPs,
                                i + 1,
                                state.fieldGetters[i].getFieldOrNull(after),
                                state.columns.get(i).getType());
                    }
                    batchPs.addBatch();
                    batchCount++;
                }
            }
            batchPs = flushAndCloseBatch(batchPs, batchCount);
        } finally {
            if (batchPs != null) {
                try {
                    batchPs.close();
                } catch (SQLException ignored) {
                }
            }
        }
    }

    private boolean isDisconnectedPostgresBatch(AssertionError failure) {
        if (!"postgres".equals(dialect.name())
                || !"pgStatement.getConnection().getAutoCommit() should not throw".equals(failure.getMessage()))
            return false;
        boolean knownFrame = java.util.Arrays.stream(failure.getStackTrace())
                .anyMatch(f -> "org.postgresql.jdbc.BatchResultHandler".equals(f.getClassName())
                        && "isAutoCommit".equals(f.getMethodName()));
        if (!knownFrame || connection == null) return false;
        try {
            return connection.isClosed();
        } catch (SQLException probe) {
            failure.addSuppressed(probe);
            return false;
        }
    }

    private PreparedStatement flushAndCloseBatch(PreparedStatement ps, int count) throws SQLException {
        if (ps == null) {
            return null;
        }
        try {
            if (count > 0) {
                try {
                    ps.executeBatch();
                } catch (AssertionError e) {
                    // pgjdbc 42.7.5 BatchResultHandler can mask a disconnected socket with an
                    // AssertionError when JVM assertions are enabled. Handle only that precise
                    // failure, only for PostgreSQL, and only with a confirmed closed connection.
                    if (!isDisconnectedPostgresBatch(e)) throw e;
                    throw new SQLException("PostgreSQL connection closed during uncommitted batch", "08006", e);
                }
            }
        } finally {
            try {
                ps.close();
            } catch (SQLException ignored) {
            }
        }
        return null;
    }

    /**
     * UPDATE 是否需要先删除 before 镜像：无主键表的 upsert 只是普通 INSERT，必须删除旧行；
     * 有主键表仅在主键值（含联合主键）变化时删除。
     */
    private boolean requiresDeleteOfBeforeImage(TableWriterState state, RecordData before, RecordData after) {
        if (state.schema.primaryKeys().isEmpty()) {
            return true;
        }
        for (int colIdx : state.deleteKeyIndexes) {
            Object bVal = state.fieldGetters[colIdx].getFieldOrNull(before);
            Object aVal = state.fieldGetters[colIdx].getFieldOrNull(after);
            if (!java.util.Objects.equals(bVal, aVal)) {
                return true;
            }
        }
        return false;
    }

    /**
     * 执行 NULL 安全的 DELETE：
     * <ul>
     *   <li>若所有删除键均非空，直接复用预构建的 {@code state.deleteSql}。
     *   <li>若无主键表某些列为 NULL，动态生成 {@code col IS NULL}，避免 SQL 中 {@code col = NULL} 恒假导致删不掉数据。
     * </ul>
     */
    private void executeNullSafeDelete(TableId tableId, TableWriterState state, RecordData before) throws SQLException {
        Object[] keyVals = new Object[state.deleteKeyIndexes.length];
        boolean hasNull = false;
        for (int i = 0; i < state.deleteKeyIndexes.length; i++) {
            keyVals[i] = state.fieldGetters[state.deleteKeyIndexes[i]].getFieldOrNull(before);
            if (keyVals[i] == null) {
                hasNull = true;
            }
        }
        if (!hasNull) {
            try (PreparedStatement ps = connection.prepareStatement(state.deleteSql)) {
                for (int i = 0; i < state.deleteKeyIndexes.length; i++) {
                    int colIdx = state.deleteKeyIndexes[i];
                    bindParameter(
                            ps, i + 1, keyVals[i], state.columns.get(colIdx).getType());
                }
                ps.executeUpdate();
            }
            return;
        }
        executeDynamicNullDelete(tableId, state, keyVals);
    }

    private void executeDynamicNullDelete(TableId tableId, TableWriterState state, Object[] keyVals)
            throws SQLException {
        StringBuilder where = new StringBuilder();
        for (int i = 0; i < state.deleteKeyIndexes.length; i++) {
            if (i > 0) where.append(" AND ");
            String colName = state.columns.get(state.deleteKeyIndexes[i]).getName();
            where.append(dialect.quoteIdentifier(colName));
            if (keyVals[i] == null) {
                where.append(" IS NULL");
            } else {
                where.append(" = ?");
            }
        }
        String dynamicDelete = "DELETE FROM " + dialect.qualifyTable(tableId) + " WHERE " + where;
        try (PreparedStatement ps = connection.prepareStatement(dynamicDelete)) {
            int pIdx = 1;
            for (int i = 0; i < state.deleteKeyIndexes.length; i++) {
                if (keyVals[i] != null) {
                    int colIdx = state.deleteKeyIndexes[i];
                    bindParameter(
                            ps, pIdx++, keyVals[i], state.columns.get(colIdx).getType());
                }
            }
            ps.executeUpdate();
        }
    }

    private static void bindParameter(PreparedStatement ps, int paramIdx, Object val, DataType dataType)
            throws SQLException {
        if (val == null) {
            ps.setNull(paramIdx, sqlTypeFor(dataType));
            return;
        }
        if (val instanceof StringData) {
            ps.setString(paramIdx, val.toString());
        } else if (val instanceof DecimalData) {
            ps.setBigDecimal(paramIdx, ((DecimalData) val).toBigDecimal());
        } else if (val instanceof DateData) {
            ps.setDate(paramIdx, Date.valueOf(((DateData) val).toLocalDate()));
        } else if (val instanceof TimeData) {
            ps.setTime(paramIdx, Time.valueOf(((TimeData) val).toLocalTime()));
        } else if (val instanceof TimestampData) {
            ps.setTimestamp(paramIdx, Timestamp.valueOf(((TimestampData) val).toLocalDateTime()));
        } else if (val instanceof byte[]) {
            ps.setBytes(paramIdx, (byte[]) val);
        } else if (val instanceof Boolean) {
            ps.setBoolean(paramIdx, (Boolean) val);
        } else if (val instanceof Byte) {
            ps.setByte(paramIdx, (Byte) val);
        } else if (val instanceof Short) {
            ps.setShort(paramIdx, (Short) val);
        } else if (val instanceof Integer) {
            ps.setInt(paramIdx, (Integer) val);
        } else if (val instanceof Long) {
            ps.setLong(paramIdx, (Long) val);
        } else if (val instanceof Float) {
            ps.setFloat(paramIdx, (Float) val);
        } else if (val instanceof Double) {
            ps.setDouble(paramIdx, (Double) val);
        } else {
            ps.setObject(paramIdx, val);
        }
    }

    private static int sqlTypeFor(DataType dt) {
        switch (dt.getTypeRoot()) {
            case BOOLEAN:
                return Types.BOOLEAN;
            case TINYINT:
                return Types.TINYINT;
            case SMALLINT:
                return Types.SMALLINT;
            case INTEGER:
                return Types.INTEGER;
            case BIGINT:
                return Types.BIGINT;
            case FLOAT:
                return Types.FLOAT;
            case DOUBLE:
                return Types.DOUBLE;
            case DECIMAL:
                return Types.DECIMAL;
            case DATE:
                return Types.DATE;
            case TIME_WITHOUT_TIME_ZONE:
                return Types.TIME;
            case TIMESTAMP_WITHOUT_TIME_ZONE:
            case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
            case TIMESTAMP_WITH_TIME_ZONE:
                return Types.TIMESTAMP;
            case BINARY:
            case VARBINARY:
                return Types.VARBINARY;
            default:
                return Types.VARCHAR;
        }
    }

    @Override
    public void close() throws Exception {
        if (closed) return;
        try {
            if (!failed) flushBuffer();
        } finally {
            closed = true;
            clearBuffer();
            JdbcSinkObservations.closed(jobId, this);
            closeConnectionQuietly();
        }
    }

    private void closeConnectionQuietly() {
        if (connection != null) {
            try {
                connection.close();
            } catch (SQLException ignored) {
            }
            connection = null;
        }
    }
}
