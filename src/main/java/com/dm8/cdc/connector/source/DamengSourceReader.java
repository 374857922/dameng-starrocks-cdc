package com.dm8.cdc.connector.source;

import com.dm8.cdc.connector.config.DamengSourceConfig;
import com.dm8.cdc.connector.logminer.DamengLogMinerClient;
import com.dm8.cdc.connector.logminer.DamengSqlRedoParser;
import com.dm8.cdc.connector.schema.DamengSchemaResolver;
import com.dm8.cdc.connector.schema.DamengTypeMapper;
import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.Date;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.flink.api.connector.source.ReaderOutput;
import org.apache.flink.api.connector.source.SourceReader;
import org.apache.flink.api.connector.source.SourceReaderContext;
import org.apache.flink.cdc.common.data.DateData;
import org.apache.flink.cdc.common.data.DecimalData;
import org.apache.flink.cdc.common.data.StringData;
import org.apache.flink.cdc.common.data.TimestampData;
import org.apache.flink.cdc.common.data.binary.BinaryRecordData;
import org.apache.flink.cdc.common.event.CreateTableEvent;
import org.apache.flink.cdc.common.event.DataChangeEvent;
import org.apache.flink.cdc.common.event.Event;
import org.apache.flink.cdc.common.event.SchemaChangeEvent;
import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.common.schema.Column;
import org.apache.flink.cdc.common.schema.Schema;
import org.apache.flink.cdc.common.types.DataType;
import org.apache.flink.cdc.common.types.DataTypeRoot;
import org.apache.flink.cdc.common.types.RowType;
import org.apache.flink.cdc.runtime.typeutils.BinaryRecordDataGenerator;
import org.apache.flink.core.io.InputStatus;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 达梦 8 FLIP-27 {@link SourceReader} 核心执行引擎。
 *
 * <p>
 * 【线程模型与 Checkpoint 运维说明】
 * <ul>
 * <li><b>异步生产-消费模型：</b>后台守护线程 {@code dm8-cdc-worker} 负责执行 JDBC 全量快照和 LogMiner
 * 轮询，
 * 将事件写入有界队列 {@code eventQueue(4096)} 并唤醒 {@code availableFuture}；
 * Flink 主线程的 {@link #pollNext} 严格非阻塞，确保 Checkpoint Barrier 可以即时对齐，不发生卡顿。
 * <li><b>一致性快照衔接：</b>{@code initial} 模式下先记录 {@code V$RLOG.CUR_LSN} 作为
 * {@code snapshotStartScn}，
 * 再执行全量扫描，随后从 {@code snapshotStartScn} 无缝衔接到 LogMiner
 * 增量阶段；快照期间的并发修改通过下游主键幂等覆盖，做到零丢数。
 * <li><b>自动重连：</b>增量阶段如遇网络抖动或达梦会话断开（{@code SQLException}），自动等待 3 秒重建 JDBC
 * 连接并从上次位点继续挖掘。
 * <li><b>断点续传：</b>{@link #snapshotState} 将 {@code snapshotCompleted} 和
 * {@code checkpointScn} 持久化至 Flink 状态，重启后跳过已完成快照直接从安全 SCN 恢复。
 * </ul>
 */
public class DamengSourceReader implements SourceReader<Event, DamengSplit> {

    private static final Logger LOG = LoggerFactory.getLogger(DamengSourceReader.class);
    private static final int EVENT_QUEUE_CAPACITY = 4096;

    private final DamengSourceConfig config;
    private final SourceReaderContext readerContext;
    private final DamengSchemaResolver schemaResolver;
    private final DamengLogMinerClient logMinerClient;

    private final BlockingQueue<QueueEntry> eventQueue = new ArrayBlockingQueue<>(EVENT_QUEUE_CAPACITY);
    private final Object availabilityLock = new Object();
    private CompletableFuture<Void> availableFuture = new CompletableFuture<>();

    private final AtomicBoolean running = new AtomicBoolean(true);
    private final AtomicReference<Throwable> workerError = new AtomicReference<>();

    private volatile String activeSplitId;
    private volatile boolean snapshotCompleted;
    private volatile long checkpointScn = -1L;
    private volatile long scannedScnMetric = -1L;

    // State updates travel behind the events they cover and run on the Flink reader thread.
    private record QueueEntry(Event event, Runnable updateProgress) {
        void deliver(ReaderOutput<Event> output) {
            if (event != null) {
                output.collect(event);
            } else {
                updateProgress.run();
            }
        }
    }

    private final Set<String> completedSnapshotTables = new LinkedHashSet<>();
    private volatile String inProgressTable;
    private volatile String lastChunkPkValue;

    private final Map<TableId, TableRuntimeState> tableStates = new LinkedHashMap<>();
    private Thread workerThread;

    private static final class TableRuntimeState {
        final Schema schema;
        final List<Column> columns;
        final BinaryRecordDataGenerator recordGenerator;

        TableRuntimeState(Schema schema) {
            this.schema = schema;
            this.columns = schema.getColumns();
            this.recordGenerator = new BinaryRecordDataGenerator((RowType) schema.toRowDataType());
        }

        BinaryRecordData buildRecord(Map<String, Object> colValues) {
            Object[] row = new Object[columns.size()];
            for (int i = 0; i < columns.size(); i++) {
                Column col = columns.get(i);
                Object raw = colValues.get(col.getName());
                if (raw == null) {
                    // Fallback case-insensitive lookup if LogMiner case differs
                    for (Map.Entry<String, Object> e : colValues.entrySet()) {
                        if (e.getKey().equalsIgnoreCase(col.getName())) {
                            raw = e.getValue();
                            break;
                        }
                    }
                }
                row[i] = DamengTypeMapper.convertValue(raw, col.getType());
            }
            return recordGenerator.generate(row);
        }
    }

    public DamengSourceReader(DamengSourceConfig config, SourceReaderContext readerContext) {
        this.config = config;
        this.readerContext = readerContext;
        this.schemaResolver = new DamengSchemaResolver(config);
        this.logMinerClient = new DamengLogMinerClient(config);
    }

    @Override
    public void start() {
        var metrics = readerContext.metricGroup();
        metrics.gauge("damengScannedScn", () -> scannedScnMetric);
        metrics.gauge("damengDeliveredScn", () -> checkpointScn);
        metrics.gauge("damengQueuedEntries", eventQueue::size);
        LOG.info(
                "Starting DamengSourceReader subtask {} for {}:{}/{}",
                readerContext.getIndexOfSubtask(),
                config.getHostname(),
                config.getPort(),
                config.getDatabaseName());
    }

    @Override
    public InputStatus pollNext(ReaderOutput<Event> output) throws Exception {
        Throwable err = workerError.get();
        if (err != null) {
            if (err instanceof Exception) {
                throw (Exception) err;
            }
            throw new RuntimeException("Dameng CDC worker failed", err);
        }

        QueueEntry event = eventQueue.poll();
        if (event != null) {
            event.deliver(output);
            return InputStatus.MORE_AVAILABLE;
        }

        synchronized (availabilityLock) {
            QueueEntry retry = eventQueue.poll();
            if (retry != null) {
                retry.deliver(output);
                return InputStatus.MORE_AVAILABLE;
            }
            if (workerError.get() != null) {
                return InputStatus.MORE_AVAILABLE;
            }
            if (availableFuture.isDone()) {
                availableFuture = new CompletableFuture<>();
            }
            return InputStatus.NOTHING_AVAILABLE;
        }
    }

    @Override
    public List<DamengSplit> snapshotState(long checkpointId) {
        if (activeSplitId == null) {
            return Collections.emptyList();
        }
        DamengSplit state = new DamengSplit(
                activeSplitId,
                snapshotCompleted,
                checkpointScn,
                new LinkedHashSet<>(completedSnapshotTables),
                inProgressTable,
                lastChunkPkValue);
        LOG.debug("Checkpoint {} captured state: {}", checkpointId, state);
        return Collections.singletonList(state);
    }

    @Override
    public CompletableFuture<Void> isAvailable() {
        synchronized (availabilityLock) {
            if (!eventQueue.isEmpty() || workerError.get() != null) {
                return CompletableFuture.completedFuture(null);
            }
            return availableFuture;
        }
    }

    @Override
    public void addSplits(List<DamengSplit> splits) {
        if (splits.isEmpty()) {
            return;
        }
        DamengSplit split = splits.get(0);
        this.activeSplitId = split.splitId();
        this.snapshotCompleted = split.isSnapshotCompleted();
        this.checkpointScn = split.getLastCommittedScn();
        this.completedSnapshotTables.clear();
        this.completedSnapshotTables.addAll(split.getCompletedSnapshotTables());
        this.inProgressTable = split.getInProgressTable();
        this.lastChunkPkValue = split.getLastChunkPkValue();

        LOG.info("Assigned split {} to DamengSourceReader, launching capture worker", split);
        this.workerThread = new Thread(() -> runCaptureLoop(split), "dm8-cdc-worker-" + split.splitId());
        this.workerThread.setDaemon(true);
        this.workerThread.start();
    }

    @Override
    public void notifyNoMoreSplits() {
        // Streaming CDC source runs continuously until canceled
    }

    @Override
    public void close() throws Exception {
        running.set(false);
        if (workerThread != null) {
            workerThread.interrupt();
            workerThread.join(5000);
        }
        signalAvailable();
    }

    private void enqueue(Event event) throws InterruptedException {
        eventQueue.put(new QueueEntry(event, null));
        signalAvailable();
    }

    private void enqueueProgress(Runnable updateProgress) throws InterruptedException {
        eventQueue.put(new QueueEntry(null, updateProgress));
        signalAvailable();
    }

    private void enqueueStreamingStart(long startScn) throws InterruptedException {
        enqueueProgress(() -> {
            checkpointScn = startScn;
            snapshotCompleted = true;
        });
    }

    private void signalAvailable() {
        synchronized (availabilityLock) {
            availableFuture.complete(null);
        }
    }

    private void runCaptureLoop(DamengSplit split) {
        Connection conn = null;
        try {
            conn = schemaResolver.openConnection();
            List<TableId> matchedTables = schemaResolver.listMatchedTables(conn);
            LOG.info("Discovered {} Dameng 8 tables matching patterns: {}", matchedTables.size(), matchedTables);

            // Step 1: Load and emit CreateTableEvent for every matched table
            for (TableId tableId : matchedTables) {
                Schema schema = schemaResolver.loadTableSchema(conn, tableId);
                tableStates.put(tableId, new TableRuntimeState(schema));
                enqueue(new CreateTableEvent(tableId, schema));
                LOG.info(
                        "Emitted CreateTableEvent for {} (columns={}, pk={})",
                        tableId,
                        schema.getColumnNames(),
                        schema.primaryKeys());
            }

            // Step 2: Determine starting SCN and execute initial snapshot if required
            long scannedScn;
            if (split.isSnapshotCompleted() && split.getLastCommittedScn() >= 0) {
                scannedScn = split.getLastCommittedScn();
                enqueueStreamingStart(scannedScn);
                LOG.info("Resuming DM8 LogMiner streaming from checkpoint SCN {}", scannedScn);
            } else if (config.getStartupMode() == DamengSourceConfig.StartupMode.LATEST_OFFSET) {
                scannedScn = logMinerClient.getCurrentScn(conn);
                enqueueStreamingStart(scannedScn);
                LOG.info("Startup mode=latest-offset: skipping snapshot, starting at SCN {}", scannedScn);
            } else if (config.getStartupMode() == DamengSourceConfig.StartupMode.SPECIFIC_OFFSET) {
                scannedScn = config.getStartupSpecificScn();
                if (scannedScn < 0) {
                    throw new IllegalArgumentException(
                            "scan.startup.specific-offset.scn must be >= 0 when startup mode is specific-offset");
                }
                enqueueStreamingStart(scannedScn);
                LOG.info("Startup mode=specific-offset: starting LogMiner at SCN {}", scannedScn);
            } else {
                // 一致性快照起点：若从快照中途的 Checkpoint 恢复则复用原 snapshotStartScn，否则记录最新 CUR_LSN
                long snapshotStartScn = split.getLastCommittedScn() >= 0
                        ? split.getLastCommittedScn()
                        : logMinerClient.getCurrentScn(conn);
                enqueueProgress(() -> checkpointScn = snapshotStartScn);
                LOG.info(
                        "Starting/resuming initial snapshot for {} tables at consistent SCN {} (completed={}, chunkSize={})",
                        matchedTables.size(),
                        snapshotStartScn,
                        split.getCompletedSnapshotTables().size(),
                        config.getSnapshotChunkSize());
                for (TableId tableId : matchedTables) {
                    if (!running.get()) {
                        return;
                    }
                    String tableKey = tableId.getSchemaName() + "." + tableId.getTableName();
                    if (split.getCompletedSnapshotTables().contains(tableKey)) {
                        LOG.info("Skipping already snapshotted table {} (restored from checkpoint)", tableKey);
                        continue;
                    }
                    String resumePk = tableKey.equals(split.getInProgressTable()) ? split.getLastChunkPkValue() : null;
                    readTableSnapshot(conn, tableId, tableKey, resumePk);
                    if (running.get()) {
                        enqueueProgress(() -> {
                            completedSnapshotTables.add(tableKey);
                            inProgressTable = null;
                            lastChunkPkValue = null;
                        });
                    }
                }
                scannedScn = snapshotStartScn;
                enqueueStreamingStart(snapshotStartScn);
                LOG.info("Initial snapshot completed; transitioning to DM8 LogMiner streaming from SCN {}", scannedScn);
            }

            scannedScnMetric = scannedScn;
            // Step 3: Continuous DM8 LogMiner incremental streaming loop
            while (running.get()) {
                try {
                    if (conn == null || conn.isClosed()) {
                        conn = schemaResolver.openConnection();
                    }
                    DamengLogMinerClient.PollResult result =
                            logMinerClient.pollNextBatch(conn, scannedScn, tableStates.keySet());
                    for (DamengLogMinerClient.LogEntry entry : result.committedEntries) {
                        if (!running.get()) {
                            return;
                        }
                        processLogEntry(conn, entry);
                    }
                    boolean advanced = result.scannedEndScn > scannedScn;
                    scannedScn = result.scannedEndScn;
                    scannedScnMetric = scannedScn;
                    if (advanced || !result.committedEntries.isEmpty()) {
                        long safeScn = result.safeCheckpointScn;
                        enqueueProgress(() -> checkpointScn = safeScn);
                    }

                    if (!advanced) {
                        Thread.sleep(config.getLogMinerPollIntervalMs());
                    }
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    break;
                } catch (SQLException sqle) {
                    // Mining mutates cross-window transaction state. Restart from a Flink checkpoint
                    // so a failed result set cannot discard an earlier transaction fragment.
                    throw new SQLException("DM8 LogMiner batch failed at SCN " + scannedScn, sqle);
                }
            }
        } catch (Throwable t) {
            if (running.get()) {
                LOG.error("Fatal error in DamengSourceReader worker", t);
                workerError.compareAndSet(null, t);
                signalAvailable();
            }
        } finally {
            closeQuietly(conn);
        }
    }

    /**
     * 读取单表全量快照：
     * <ul>
     *   <li>对于单列主键大表且开启 {@code snapshot.chunk.size > 0}，自动采用主键键集分页
     *       （{@code WHERE "PK" > ? ORDER BY "PK" ASC FETCH FIRST N ROWS ONLY}）逐片拉取并持久化分片进度，
     *       避免百万级大表长时间占用回滚段（Undo）及故障后从头重扫。
     *   <li>对于联合主键或无主键表，自动降级为流式游标扫描（仍享受表级断点续传）。
     * </ul>
     */
    private void readTableSnapshot(Connection conn, TableId tableId, String tableKey, String resumePk)
            throws SQLException, InterruptedException {
        TableRuntimeState state = tableStates.get(tableId);
        List<Column> cols = state.columns;
        StringBuilder selectCols = new StringBuilder();
        for (int i = 0; i < cols.size(); i++) {
            if (i > 0) {
                selectCols.append(", ");
            }
            selectCols.append(quoteIdent(cols.get(i).getName()));
        }
        String qualifiedTable = quoteIdent(tableId.getSchemaName()) + "." + quoteIdent(tableId.getTableName());

        int chunkSize = config.getSnapshotChunkSize();
        int pkColIndex = findSingleChunkablePkIndex(state.schema, cols);
        if (chunkSize > 0 && pkColIndex >= 0) {
            readTableSnapshotChunked(
                    conn,
                    tableId,
                    tableKey,
                    state,
                    selectCols.toString(),
                    qualifiedTable,
                    pkColIndex,
                    chunkSize,
                    resumePk);
            return;
        }

        // Fallback: streaming scan for composite-PK or PK-less tables
        String sql = "SELECT " + selectCols + " FROM " + qualifiedTable;
        long count = 0;
        try (Statement st = conn.createStatement()) {
            st.setFetchSize(config.getSnapshotFetchSize());
            try (ResultSet rs = st.executeQuery(sql)) {
                while (rs.next() && running.get()) {
                    Object[] row = new Object[cols.size()];
                    for (int i = 0; i < cols.size(); i++) {
                        DataType dt = cols.get(i).getType();
                        row[i] = DamengTypeMapper.readFromResultSet(rs, i + 1, dt);
                    }
                    BinaryRecordData record = state.recordGenerator.generate(row);
                    enqueue(DataChangeEvent.insertEvent(tableId, record));
                    count++;
                }
            }
        }
        LOG.info("Snapshot finished for {}: {} rows emitted (streaming mode)", tableId, count);
    }

    private void readTableSnapshotChunked(
            Connection conn,
            TableId tableId,
            String tableKey,
            TableRuntimeState state,
            String selectCols,
            String qualifiedTable,
            int pkColIndex,
            int chunkSize,
            String resumePk)
            throws SQLException, InterruptedException {
        List<Column> cols = state.columns;
        Column pkCol = cols.get(pkColIndex);
        String quotedPk = quoteIdent(pkCol.getName());
        DataType pkType = pkCol.getType();

        String lastPkStr = resumePk;
        if (resumePk != null) {
            LOG.info("Resuming chunked snapshot for {} from PK > {}", tableKey, resumePk);
        }

        long totalRows = 0;
        int chunkNo = 0;
        while (running.get()) {
            chunkNo++;
            String sql = (lastPkStr == null)
                    ? String.format(
                            "SELECT %s FROM %s ORDER BY %s ASC FETCH FIRST %d ROWS ONLY",
                            selectCols, qualifiedTable, quotedPk, chunkSize)
                    : String.format(
                            "SELECT %s FROM %s WHERE %s > ? ORDER BY %s ASC FETCH FIRST %d ROWS ONLY",
                            selectCols, qualifiedTable, quotedPk, quotedPk, chunkSize);

            int chunkRows = 0;
            String chunkLastPk = lastPkStr;
            try (PreparedStatement ps = conn.prepareStatement(sql)) {
                ps.setFetchSize(Math.min(config.getSnapshotFetchSize(), chunkSize));
                if (lastPkStr != null) {
                    bindChunkPkParam(ps, 1, lastPkStr, pkType);
                }
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next() && running.get()) {
                        Object[] row = new Object[cols.size()];
                        for (int i = 0; i < cols.size(); i++) {
                            row[i] = DamengTypeMapper.readFromResultSet(
                                    rs, i + 1, cols.get(i).getType());
                        }
                        if (row[pkColIndex] != null) {
                            chunkLastPk = formatChunkPkValue(row[pkColIndex]);
                        }
                        BinaryRecordData record = state.recordGenerator.generate(row);
                        enqueue(DataChangeEvent.insertEvent(tableId, record));
                        chunkRows++;
                        totalRows++;
                    }
                }
            }

            if (chunkRows > 0 && chunkLastPk != null) {
                lastPkStr = chunkLastPk;
                String deliveredPk = chunkLastPk;
                enqueueProgress(() -> {
                    inProgressTable = tableKey;
                    lastChunkPkValue = deliveredPk;
                });
                LOG.info(
                        "Chunked snapshot {} chunk #{}: {} rows (total={}, lastPk={})",
                        tableKey,
                        chunkNo,
                        chunkRows,
                        totalRows,
                        lastPkStr);
            }
            if (chunkRows < chunkSize) {
                break;
            }
            // 可选全量分片限速：在白天高峰或多地市补跑全量时柔和休眠，避免把省厅目标库 IO 打满
            if (config.getSnapshotChunkSleepMs() > 0 && running.get()) {
                Thread.sleep(config.getSnapshotChunkSleepMs());
            }
        }
        LOG.info(
                "Snapshot finished for {}: {} rows emitted across {} chunk(s) (chunkSize={})",
                tableKey,
                totalRows,
                chunkNo,
                chunkSize);
    }

    private static int findSingleChunkablePkIndex(Schema schema, List<Column> cols) {
        if (schema.primaryKeys().size() != 1) {
            return -1;
        }
        String pkName = schema.primaryKeys().get(0);
        for (int i = 0; i < cols.size(); i++) {
            if (cols.get(i).getName().equals(pkName)) {
                DataTypeRoot root = cols.get(i).getType().getTypeRoot();
                switch (root) {
                    case TINYINT:
                    case SMALLINT:
                    case INTEGER:
                    case BIGINT:
                    case DECIMAL:
                    case CHAR:
                    case VARCHAR:
                    case DATE:
                    case TIMESTAMP_WITHOUT_TIME_ZONE:
                        return i;
                    default:
                        return -1;
                }
            }
        }
        return -1;
    }

    private static String formatChunkPkValue(Object val) {
        if (val instanceof DecimalData) {
            return ((DecimalData) val).toBigDecimal().toPlainString();
        }
        if (val instanceof StringData) {
            return val.toString();
        }
        if (val instanceof DateData) {
            return ((DateData) val).toLocalDate().toString();
        }
        if (val instanceof TimestampData) {
            return ((TimestampData) val).toLocalDateTime().toString();
        }
        return String.valueOf(val);
    }

    private static void bindChunkPkParam(PreparedStatement ps, int idx, String val, DataType pkType)
            throws SQLException {
        switch (pkType.getTypeRoot()) {
            case TINYINT:
                ps.setByte(idx, Byte.parseByte(val));
                break;
            case SMALLINT:
                ps.setShort(idx, Short.parseShort(val));
                break;
            case INTEGER:
                ps.setInt(idx, Integer.parseInt(val));
                break;
            case BIGINT:
                ps.setLong(idx, Long.parseLong(val));
                break;
            case DECIMAL:
                ps.setBigDecimal(idx, new BigDecimal(val));
                break;
            case DATE:
                ps.setDate(idx, Date.valueOf(LocalDate.parse(val)));
                break;
            case TIMESTAMP_WITHOUT_TIME_ZONE:
                ps.setTimestamp(idx, Timestamp.valueOf(LocalDateTime.parse(val)));
                break;
            default:
                ps.setString(idx, val);
                break;
        }
    }

    private static String quoteIdent(String ident) {
        return "\"" + ident.replace("\"", "\"\"") + "\"";
    }

    private void processLogEntry(Connection conn, DamengLogMinerClient.LogEntry entry)
            throws SQLException, InterruptedException {
        TableId tableId = TableId.tableId(entry.schemaName, entry.tableName);
        switch (entry.operationCode) {
            case DamengLogMinerClient.OP_DDL:
                handleDdl(conn, tableId, entry);
                break;
            case DamengLogMinerClient.OP_INSERT:
                handleInsert(conn, tableId, entry);
                break;
            case DamengLogMinerClient.OP_UPDATE:
                handleUpdate(conn, tableId, entry);
                break;
            case DamengLogMinerClient.OP_DELETE:
                handleDelete(conn, tableId, entry);
                break;
            default:
                break;
        }
    }

    private void handleDdl(Connection conn, TableId tableId, DamengLogMinerClient.LogEntry entry)
            throws SQLException, InterruptedException {
        String sqlUpper = entry.sqlRedo == null ? "" : entry.sqlRedo.trim().toUpperCase();
        LOG.info("Captured DM8 DDL at SCN {} for {}: {}", entry.scn, tableId, entry.sqlRedo);
        if (sqlUpper.startsWith("DROP TABLE")) {
            tableStates.remove(tableId);
            return;
        }
        Schema newSchema;
        try {
            newSchema = schemaResolver.loadTableSchema(conn, tableId);
        } catch (SQLException e) {
            LOG.warn("Could not reload schema after DDL for {}: {}", tableId, e.getMessage());
            return;
        }

        TableRuntimeState existing = tableStates.get(tableId);
        if (existing == null) {
            tableStates.put(tableId, new TableRuntimeState(newSchema));
            enqueue(new CreateTableEvent(tableId, newSchema));
            LOG.info("Emitted CreateTableEvent for newly created table {}", tableId);
            return;
        }

        List<SchemaChangeEvent> diffs = DamengSchemaResolver.diffSchemas(tableId, existing.schema, newSchema);
        if (!diffs.isEmpty()) {
            for (SchemaChangeEvent sce : diffs) {
                enqueue(sce);
                LOG.info("Emitted SchemaChangeEvent for {}: {}", tableId, sce);
            }
            tableStates.put(tableId, new TableRuntimeState(newSchema));
        }
    }

    private void handleInsert(Connection conn, TableId tableId, DamengLogMinerClient.LogEntry entry)
            throws SQLException, InterruptedException {
        TableRuntimeState state = ensureTableState(conn, tableId);
        DamengSqlRedoParser.ParsedDml parsed = DamengSqlRedoParser.parseInsert(entry.sqlRedo);
        BinaryRecordData after = state.buildRecord(parsed.getAfterValues());
        enqueue(DataChangeEvent.insertEvent(tableId, after));
    }

    private void handleUpdate(Connection conn, TableId tableId, DamengLogMinerClient.LogEntry entry)
            throws SQLException, InterruptedException {
        TableRuntimeState state = ensureTableState(conn, tableId);
        DamengSqlRedoParser.ParsedDml parsed = DamengSqlRedoParser.parseUpdate(entry.sqlRedo);
        BinaryRecordData before = state.buildRecord(parsed.getBeforeValues());
        BinaryRecordData after = state.buildRecord(parsed.getAfterValues());
        enqueue(DataChangeEvent.updateEvent(tableId, before, after));
    }

    private void handleDelete(Connection conn, TableId tableId, DamengLogMinerClient.LogEntry entry)
            throws SQLException, InterruptedException {
        TableRuntimeState state = ensureTableState(conn, tableId);
        DamengSqlRedoParser.ParsedDml parsed = DamengSqlRedoParser.parseDelete(entry.sqlRedo);
        BinaryRecordData before = state.buildRecord(parsed.getBeforeValues());
        enqueue(DataChangeEvent.deleteEvent(tableId, before));
    }

    private TableRuntimeState ensureTableState(Connection conn, TableId tableId)
            throws SQLException, InterruptedException {
        TableRuntimeState state = tableStates.get(tableId);
        if (state == null) {
            Schema schema = schemaResolver.loadTableSchema(conn, tableId);
            state = new TableRuntimeState(schema);
            tableStates.put(tableId, state);
            enqueue(new CreateTableEvent(tableId, schema));
        }
        return state;
    }

    private static void closeQuietly(Connection conn) {
        if (conn != null) {
            try {
                conn.close();
            } catch (SQLException ignored) {
                // ignore
            }
        }
    }
}
