package com.dm8.cdc.kingbase;

import com.dm8.cdc.connector.config.DamengSourceConfig;
import com.dm8.cdc.connector.schema.DamengTypeMapper;
import com.dm8.cdc.connector.source.DamengCheckpointState;
import com.dm8.cdc.connector.source.DamengCheckpointStateSerializer;
import com.dm8.cdc.connector.source.DamengSplit;
import com.dm8.cdc.connector.source.DamengSplitEnumerator;
import com.dm8.cdc.connector.source.DamengSplitSerializer;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.connector.source.Boundedness;
import org.apache.flink.api.connector.source.ReaderOutput;
import org.apache.flink.api.connector.source.Source;
import org.apache.flink.api.connector.source.SourceReader;
import org.apache.flink.api.connector.source.SourceReaderContext;
import org.apache.flink.api.connector.source.SplitEnumerator;
import org.apache.flink.api.connector.source.SplitEnumeratorContext;
import org.apache.flink.api.java.typeutils.ResultTypeQueryable;
import org.apache.flink.cdc.common.data.binary.BinaryRecordData;
import org.apache.flink.cdc.common.event.CreateTableEvent;
import org.apache.flink.cdc.common.event.DataChangeEvent;
import org.apache.flink.cdc.common.event.Event;
import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.common.schema.Column;
import org.apache.flink.cdc.common.schema.Schema;
import org.apache.flink.cdc.common.types.DataType;
import org.apache.flink.cdc.common.types.RowType;
import org.apache.flink.cdc.runtime.typeutils.BinaryRecordDataGenerator;
import org.apache.flink.cdc.runtime.typeutils.EventTypeInfo;
import org.apache.flink.core.io.InputStatus;
import org.apache.flink.core.io.SimpleVersionedSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

/**
 * 人大金仓 KingbaseES (V8/V9) FLIP-27 实时同步 {@link Source} 实现。
 *
 * <p>
 * 【核心实现与运维说明】
 * <ul>
 * <li>基于人大金仓官方 JDBC 驱动 {@code com.kingbase8.Driver} 与内置逻辑解码插件
 * {@code test_decoding}，
 * 无需在金仓服务器上额外编译安装 C 插件，开箱即用。
 * <li><b>兼容双模式函数前缀：</b>自动探测金仓系统视图前缀（Oracle 兼容模式为 {@code sys_*}，PG 兼容模式为
 * {@code pg_*}），
 * 自动复用或创建逻辑复制槽 {@code slot.name}。
 * <li><b>防丢数顺序：</b>先确保逻辑复制槽已创建（开始保留 WAL），再执行全量表快照扫描，随后持续消费复制槽增量变更。
 * <li><b>运维清理提醒：</b>若某同步任务永久下线不再使用，请在金仓中执行
 * {@code SELECT sys_drop_logical_replication_slot('槽名');}
 * 释放复制槽，防止 WAL 日志持续堆积占用磁盘空间。
 * </ul>
 */
public class KingbaseSource
        implements Source<Event, DamengSplit, DamengCheckpointState>, ResultTypeQueryable<Event> {

    private static final long serialVersionUID = 1L;
    private final KingbaseSourceConfig config;

    public KingbaseSource(KingbaseSourceConfig config) {
        this.config = config;
    }

    @Override
    public Boundedness getBoundedness() {
        return Boundedness.CONTINUOUS_UNBOUNDED;
    }

    @Override
    public SplitEnumerator<DamengSplit, DamengCheckpointState> createEnumerator(
            SplitEnumeratorContext<DamengSplit> ctx) {
        return new DamengSplitEnumerator(ctx, null);
    }

    @Override
    public SplitEnumerator<DamengSplit, DamengCheckpointState> restoreEnumerator(
            SplitEnumeratorContext<DamengSplit> ctx, DamengCheckpointState checkpoint) {
        return new DamengSplitEnumerator(ctx, checkpoint);
    }

    @Override
    public SimpleVersionedSerializer<DamengSplit> getSplitSerializer() {
        return new DamengSplitSerializer();
    }

    @Override
    public SimpleVersionedSerializer<DamengCheckpointState> getEnumeratorCheckpointSerializer() {
        return new DamengCheckpointStateSerializer();
    }

    @Override
    public SourceReader<Event, DamengSplit> createReader(SourceReaderContext ctx) {
        return new KingbaseSourceReader(config, ctx);
    }

    @Override
    public TypeInformation<Event> getProducedType() {
        return new EventTypeInfo();
    }

    // -------------------------------------------------------------------------
    // Schema & JDBC helpers shared with KingbaseMetadataAccessor
    // -------------------------------------------------------------------------

    static Connection openConnection(KingbaseSourceConfig config) throws SQLException {
        try {
            Class.forName("com.kingbase8.Driver");
        } catch (ClassNotFoundException e) {
            throw new SQLException("KingbaseES JDBC driver (com.kingbase8.Driver) not found", e);
        }
        return DriverManager.getConnection(
                config.getJdbcUrl(), config.getUsername(), config.getPassword());
    }

    static List<TableId> listMatchedTables(Connection conn, KingbaseSourceConfig config)
            throws SQLException {
        List<TableId> list = new ArrayList<>();
        String sql = "SELECT table_schema, table_name FROM information_schema.tables "
                + "WHERE table_type = 'BASE TABLE' "
                + "  AND table_schema NOT IN ('pg_catalog','information_schema','sys','sysmac','sysaudit','anon') "
                + "ORDER BY table_schema, table_name";
        try (Statement st = conn.createStatement();
                ResultSet rs = st.executeQuery(sql)) {
            while (rs.next()) {
                String schema = rs.getString(1);
                String table = rs.getString(2);
                if (config.matchesTable(schema, table)) {
                    list.add(TableId.tableId(schema, table));
                }
            }
        }
        return list;
    }

    static Schema loadTableSchema(Connection conn, TableId tableId) throws SQLException {
        String schemaName = tableId.getSchemaName();
        String tableName = tableId.getTableName();

        List<String> pks = new ArrayList<>();
        String pkSql = "SELECT kcu.column_name "
                + "FROM information_schema.table_constraints tc "
                + "JOIN information_schema.key_column_usage kcu "
                + "  ON tc.constraint_name = kcu.constraint_name "
                + "  AND tc.table_schema = kcu.table_schema "
                + "WHERE tc.constraint_type = 'PRIMARY KEY' "
                + "  AND tc.table_schema = ? AND tc.table_name = ? "
                + "ORDER BY kcu.ordinal_position";
        try (PreparedStatement ps = conn.prepareStatement(pkSql)) {
            ps.setString(1, schemaName);
            ps.setString(2, tableName);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next())
                    pks.add(rs.getString(1));
            }
        }
        Set<String> pkSet = new HashSet<>(pks);

        Schema.Builder builder = Schema.newBuilder();
        String colSql = "SELECT column_name, data_type, character_maximum_length, numeric_precision, numeric_scale, is_nullable "
                + "FROM information_schema.columns "
                + "WHERE table_schema = ? AND table_name = ? "
                + "ORDER BY ordinal_position";
        try (PreparedStatement ps = conn.prepareStatement(colSql)) {
            ps.setString(1, schemaName);
            ps.setString(2, tableName);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    String colName = rs.getString("column_name");
                    String rawType = mapKingbaseTypeName(rs.getString("data_type"));
                    Integer len = getNullableInt(rs, "character_maximum_length");
                    Integer prec = getNullableInt(rs, "numeric_precision");
                    Integer scale = getNullableInt(rs, "numeric_scale");
                    boolean nullable = !"NO".equalsIgnoreCase(rs.getString("is_nullable")) && !pkSet.contains(colName);
                    DataType dt = DamengTypeMapper.toFlinkDataType(rawType, len, prec, scale, nullable);
                    builder.physicalColumn(colName, dt);
                }
            }
        }
        if (!pks.isEmpty()) {
            builder.primaryKey(pks);
        }
        return builder.build();
    }

    private static String mapKingbaseTypeName(String pgType) {
        if (pgType == null)
            return "VARCHAR";
        String lower = pgType.toLowerCase();
        if (lower.contains("character varying") || lower.equals("varchar"))
            return "VARCHAR";
        if (lower.equals("character") || lower.equals("bpchar"))
            return "CHAR";
        if (lower.startsWith("timestamp"))
            return "TIMESTAMP";
        if (lower.startsWith("time"))
            return "TIME";
        if (lower.equals("bytea"))
            return "VARBINARY";
        if (lower.equals("double precision"))
            return "DOUBLE";
        if (lower.equals("real"))
            return "FLOAT";
        if (lower.equals("numeric"))
            return "DECIMAL";
        return pgType.toUpperCase();
    }

    private static Integer getNullableInt(ResultSet rs, String col) throws SQLException {
        Object o = rs.getObject(col);
        return o == null ? null : ((Number) o).intValue();
    }

    // -------------------------------------------------------------------------
    // SourceReader implementation
    // -------------------------------------------------------------------------

    private static final class KingbaseSourceReader implements SourceReader<Event, DamengSplit> {

        private static final Logger LOG = LoggerFactory.getLogger(KingbaseSourceReader.class);

        private final KingbaseSourceConfig config;
        private final SourceReaderContext ctx;
        private final BlockingQueue<Event> queue = new ArrayBlockingQueue<>(4096);
        private final Object availLock = new Object();
        private final Object queueDrainLock = new Object();
        private int pendingEventCount;
        private CompletableFuture<Void> availFuture = new CompletableFuture<>();
        private final AtomicBoolean running = new AtomicBoolean(true);
        private final AtomicReference<Throwable> workerError = new AtomicReference<>();

        private volatile String activeSplitId;
        private volatile boolean snapshotCompleted;
        private volatile String detectedFnPrefix = "sys";
        private volatile String lastEmittedLsn = null;
        private final Map<Long, String> checkpointedLsns = new java.util.concurrent.ConcurrentHashMap<>();
        private final Map<TableId, TableState> tableStates = new LinkedHashMap<>();
        private Thread worker;

        private static final class TableState {
            final Schema schema;
            final List<Column> columns;
            final BinaryRecordDataGenerator generator;

            TableState(Schema schema) {
                this.schema = schema;
                this.columns = schema.getColumns();
                this.generator = new BinaryRecordDataGenerator((RowType) schema.toRowDataType());
            }

            BinaryRecordData toRecord(Map<String, Object> values) {
                Object[] row = new Object[columns.size()];
                for (int i = 0; i < columns.size(); i++) {
                    Column c = columns.get(i);
                    Object v = values.get(c.getName());
                    row[i] = DamengTypeMapper.convertValue(v, c.getType());
                }
                return generator.generate(row);
            }
        }

        KingbaseSourceReader(KingbaseSourceConfig config, SourceReaderContext ctx) {
            this.config = config;
            this.ctx = ctx;
        }

        @Override
        public void start() {
            LOG.info(
                    "Starting KingbaseSourceReader subtask {} for {}:{}/{}",
                    ctx.getIndexOfSubtask(),
                    config.getHostname(),
                    config.getPort(),
                    config.getDatabaseName());
        }

        @Override
        public InputStatus pollNext(ReaderOutput<Event> output) throws Exception {
            Throwable err = workerError.get();
            if (err != null) {
                if (err instanceof Exception)
                    throw (Exception) err;
                throw new RuntimeException(err);
            }
            Event e = queue.poll();
            if (e != null) {
                output.collect(e);
                markEventDelivered();
                return InputStatus.MORE_AVAILABLE;
            }
            synchronized (availLock) {
                Event retry = queue.poll();
                if (retry != null) {
                    output.collect(retry);
                    markEventDelivered();
                    return InputStatus.MORE_AVAILABLE;
                }
                if (availFuture.isDone())
                    availFuture = new CompletableFuture<>();
                return InputStatus.NOTHING_AVAILABLE;
            }
        }

        @Override
        public List<DamengSplit> snapshotState(long checkpointId) {
            if (activeSplitId == null)
                return Collections.emptyList();
            String lsnSnapshot = lastEmittedLsn;
            if (lsnSnapshot != null) {
                checkpointedLsns.put(checkpointId, lsnSnapshot);
            }
            return Collections.singletonList(new DamengSplit(activeSplitId, snapshotCompleted, 0L));
        }

        @Override
        public void notifyCheckpointComplete(long checkpointId) {
            // 仅在 Flink Checkpoint 确认下游落盘完成后，再向金仓推进复制槽位点，保证 At-Least-Once 不丢数
            String committedLsn = checkpointedLsns.remove(checkpointId);
            checkpointedLsns.keySet().removeIf(id -> id < checkpointId);
            if (committedLsn == null || committedLsn.isBlank()) {
                return;
            }
            String advanceSql =
                    String.format(
                            "SELECT %s_replication_slot_advance(?, ?::pg_lsn)",
                            detectedFnPrefix);
            try (Connection c = openConnection(config);
                    PreparedStatement ps = c.prepareStatement(advanceSql)) {
                ps.setString(1, config.getSlotName());
                ps.setString(2, committedLsn);
                ps.execute();
                LOG.debug(
                        "Advanced KingbaseES slot '{}' to LSN {} on checkpoint {}",
                        config.getSlotName(),
                        committedLsn,
                        checkpointId);
            } catch (SQLException e) {
                LOG.warn(
                        "Failed to advance KingbaseES slot '{}' to {}: {}",
                        config.getSlotName(),
                        committedLsn,
                        e.getMessage());
            }
        }

        @Override
        public CompletableFuture<Void> isAvailable() {
            synchronized (availLock) {
                if (!queue.isEmpty() || workerError.get() != null) {
                    return CompletableFuture.completedFuture(null);
                }
                return availFuture;
            }
        }

        @Override
        public void addSplits(List<DamengSplit> splits) {
            if (splits.isEmpty())
                return;
            DamengSplit split = splits.get(0);
            this.activeSplitId = split.splitId();
            this.snapshotCompleted = split.isSnapshotCompleted();
            this.worker = new Thread(() -> runLoop(split), "kingbase-cdc-worker");
            this.worker.setDaemon(true);
            this.worker.start();
        }

        @Override
        public void notifyNoMoreSplits() {
        }

        @Override
        public void close() throws Exception {
            running.set(false);
            synchronized (queueDrainLock) {
                queueDrainLock.notifyAll();
            }
            if (worker != null) {
                worker.interrupt();
                worker.join(5000);
            }
            signalAvailable();
        }

        private void enqueue(Event e) throws InterruptedException {
            synchronized (queueDrainLock) {
                pendingEventCount++;
            }
            try {
                queue.put(e);
            } catch (InterruptedException ex) {
                markEventDelivered();
                throw ex;
            }
            signalAvailable();
        }

        private void markEventDelivered() {
            synchronized (queueDrainLock) {
                if (pendingEventCount > 0) {
                    pendingEventCount--;
                }
                queueDrainLock.notifyAll();
            }
        }

        /** Keep the replication-slot checkpoint behind all events handed to Flink. */
        private void awaitQueuedEventsDelivered() throws InterruptedException {
            synchronized (queueDrainLock) {
                while (pendingEventCount > 0 && running.get()) {
                    queueDrainLock.wait();
                }
                if (!running.get()) {
                    throw new InterruptedException("Kingbase source reader is stopping");
                }
            }
        }

        private void signalAvailable() {
            synchronized (availLock) {
                availFuture.complete(null);
            }
        }

        private void runLoop(DamengSplit split) {
            Connection conn = null;
            try {
                conn = openConnection(config);
                String fnPrefix = detectLogicalFunctionPrefix(conn);
                this.detectedFnPrefix = fnPrefix;
                ensureLogicalSlotExists(conn, fnPrefix);

                List<TableId> tables = listMatchedTables(conn, config);
                LOG.info("Discovered {} KingbaseES tables: {}", tables.size(), tables);
                for (TableId tid : tables) {
                    Schema s = loadTableSchema(conn, tid);
                    tableStates.put(tid, new TableState(s));
                    enqueue(new CreateTableEvent(tid, s));
                }

                if (!split.isSnapshotCompleted()
                        && config.getStartupMode() == DamengSourceConfig.StartupMode.INITIAL) {
                    for (TableId tid : tables) {
                        if (!running.get())
                            return;
                        readSnapshot(conn, tid);
                    }
                    awaitQueuedEventsDelivered();
                    this.snapshotCompleted = true;
                } else {
                    this.snapshotCompleted = true;
                }

                // 使用 peek_changes 仅预览不立即消费 WAL，待 Flink Checkpoint 完成后在 notifyCheckpointComplete 推进槽位
                String pollSql = String.format(
                        "SELECT lsn::text AS lsn_txt, xid, data FROM %s_logical_slot_peek_changes(?, NULL, 1000)",
                        fnPrefix);
                while (running.get()) {
                    try {
                        if (conn == null || conn.isClosed()) {
                            conn = openConnection(config);
                        }
                        int newCount = 0;
                        try (PreparedStatement ps = conn.prepareStatement(pollSql)) {
                            ps.setString(1, config.getSlotName());
                            try (ResultSet rs = ps.executeQuery()) {
                                String batchMaxLsn = lastEmittedLsn;
                                while (rs.next() && running.get()) {
                                    String lsn = rs.getString("lsn_txt");
                                    if (lastEmittedLsn != null && compareLsn(lsn, lastEmittedLsn) <= 0) {
                                        continue;
                                    }
                                    newCount++;
                                    batchMaxLsn = lsn;
                                    String data = rs.getString("data");
                                    KingbaseTestDecodingParser.DecodedChange ch = KingbaseTestDecodingParser
                                            .parseLine(data);
                                    if (ch == null || !config.matchesTable(ch.schema, ch.table)) {
                                        continue;
                                    }
                                    TableId tid = TableId.tableId(ch.schema, ch.table);
                                    TableState st = tableStates.get(tid);
                                    if (st == null) {
                                        Schema s = loadTableSchema(conn, tid);
                                        st = new TableState(s);
                                        tableStates.put(tid, st);
                                        enqueue(new CreateTableEvent(tid, s));
                                    }
                                    if ("INSERT".equals(ch.op)) {
                                        enqueue(DataChangeEvent.insertEvent(tid, st.toRecord(ch.after)));
                                    } else if ("UPDATE".equals(ch.op)) {
                                        enqueue(
                                                DataChangeEvent.updateEvent(
                                                        tid, st.toRecord(ch.before), st.toRecord(ch.after)));
                                    } else if ("DELETE".equals(ch.op)) {
                                        enqueue(DataChangeEvent.deleteEvent(tid, st.toRecord(ch.before)));
                                    }
                                }
                                // The slot can be advanced only after every corresponding
                                // event has been delivered into Flink's checkpointed flow.
                                awaitQueuedEventsDelivered();
                                if (batchMaxLsn != null) {
                                    this.lastEmittedLsn = batchMaxLsn;
                                }
                            }
                        }
                        if (newCount == 0) {
                            Thread.sleep(config.getPollIntervalMs());
                        }
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        break;
                    } catch (SQLException se) {
                        LOG.warn("KingbaseES logical polling error, retrying in 3s: {}", se.getMessage());
                        try {
                            if (conn != null)
                                conn.close();
                        } catch (SQLException ignored) {
                        }
                        conn = null;
                        Thread.sleep(3000L);
                    }
                }
            } catch (Throwable t) {
                if (running.get()) {
                    LOG.error("KingbaseSourceReader failed", t);
                    workerError.compareAndSet(null, t);
                    signalAvailable();
                }
            } finally {
                try {
                    if (conn != null)
                        conn.close();
                } catch (SQLException ignored) {
                }
            }
        }

        private static int compareLsn(String a, String b) {
            return Long.compareUnsigned(parseLsnToLong(a), parseLsnToLong(b));
        }

        private static long parseLsnToLong(String lsn) {
            if (lsn == null || !lsn.contains("/")) return 0L;
            String[] parts = lsn.trim().split("/");
            long hi = Long.parseUnsignedLong(parts[0], 16);
            long lo = Long.parseUnsignedLong(parts[1], 16);
            return (hi << 32) | (lo & 0xFFFFFFFFL);
        }

        private String detectLogicalFunctionPrefix(Connection conn) {
            try (Statement st = conn.createStatement();
                    ResultSet rs = st.executeQuery("SELECT slot_name FROM sys_replication_slots LIMIT 1")) {
                return "sys";
            } catch (SQLException e) {
                return "pg";
            }
        }

        private void ensureLogicalSlotExists(Connection conn, String fnPrefix) throws SQLException {
            String checkSql = "SELECT COUNT(*) FROM " + fnPrefix + "_replication_slots WHERE slot_name = ?";
            try (PreparedStatement ps = conn.prepareStatement(checkSql)) {
                ps.setString(1, config.getSlotName());
                try (ResultSet rs = ps.executeQuery()) {
                    if (rs.next() && rs.getInt(1) > 0) {
                        LOG.info("Reusing existing KingbaseES logical replication slot '{}'", config.getSlotName());
                        return;
                    }
                }
            }
            String createSql = String.format("SELECT * FROM %s_create_logical_replication_slot(?, ?)", fnPrefix);
            try (PreparedStatement ps = conn.prepareStatement(createSql)) {
                ps.setString(1, config.getSlotName());
                ps.setString(2, config.getDecodingPlugin());
                ps.execute();
                LOG.info(
                        "Created KingbaseES logical replication slot '{}' (plugin={})",
                        config.getSlotName(),
                        config.getDecodingPlugin());
            }
        }

        private void readSnapshot(Connection conn, TableId tid)
                throws SQLException, InterruptedException {
            TableState st = tableStates.get(tid);
            StringBuilder cols = new StringBuilder();
            for (int i = 0; i < st.columns.size(); i++) {
                if (i > 0)
                    cols.append(", ");
                cols.append('"').append(st.columns.get(i).getName()).append('"');
            }
            String sql = String.format("SELECT %s FROM \"%s\".\"%s\"", cols, tid.getSchemaName(), tid.getTableName());
            long cnt = 0;
            try (Statement stmt = conn.createStatement()) {
                stmt.setFetchSize(config.getSnapshotFetchSize());
                try (ResultSet rs = stmt.executeQuery(sql)) {
                    while (rs.next() && running.get()) {
                        Object[] row = new Object[st.columns.size()];
                        for (int i = 0; i < st.columns.size(); i++) {
                            row[i] = DamengTypeMapper.readFromResultSet(
                                    rs, i + 1, st.columns.get(i).getType());
                        }
                        enqueue(DataChangeEvent.insertEvent(tid, st.generator.generate(row)));
                        cnt++;
                    }
                }
            }
            LOG.info("KingbaseES snapshot finished for {}: {} rows emitted", tid, cnt);
        }
    }
}
