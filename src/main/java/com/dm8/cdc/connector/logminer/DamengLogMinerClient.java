package com.dm8.cdc.connector.logminer;

import com.dm8.cdc.connector.config.DamengSourceConfig;
import org.apache.flink.cdc.common.event.TableId;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.CallableStatement;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * 达梦 8 (DM8) 实时 LogMiner 日志挖掘客户端，底层基于 {@code DBMS_LOGMNR} 系统包与
 * {@code V$ARCHIVED_LOG}。
 *
 * <p>
 * 【核心运行机制与运维排障要点】
 * <ol>
 * <li><b>为什么只挖掘归档日志（V$ARCHIVED_LOG）而不加载联机日志？</b>
 * 实测达梦 8 的 {@code DBMS_LOGMNR.ADD_LOGFILE} 对联机日志会返回 {@code -4546} 错误，
 * 且达梦本地归档日志会实时追平 {@code V$RLOG.CUR_LSN}，因此按 SCN 区间加载 {@code STATUS='A'}
 * 的归档日志即可实现秒级实时增量捕获。
 * <li><b>数据库前提条件：</b>必须开启
 * {@code ARCH_MODE=Y}（归档模式）、{@code RLOG_APPEND_LOGIC=2}（逻辑附加日志记录完整前镜像）
 * 以及初始化 {@code DBMS_LOGMNR} 系统包并授予连接账号 DBA/LogMiner 权限。
 * <li><b>事务 ACID 保证：</b>按事务 ID（{@code XID}）在内存中缓存未提交的 DML/DDL，仅当挖掘到
 * {@code COMMIT(7)} 才有序下发，
 * 遇到 {@code ROLLBACK(36)} 或 {@code ROLL_BACK=1} 自动丢弃，避免脏读。
 * <li><b>安全 Checkpoint 位点：</b>当存在跨批次未提交的长事务时，安全位点 {@code safeCheckpointScn}
 * 会回退至最早活跃事务起始 SCN 之前，
 * 确保 Flink 重启后不会丢失跨窗口事务。
 * </ol>
 */
@Deprecated
public class DamengLogMinerClient {

    private static final Logger LOG = LoggerFactory.getLogger(DamengLogMinerClient.class);

    /** V$LOGMNR_CONTENTS.OPERATION_CODE 枚举常量（兼容 Oracle LogMiner 协议） */
    public static final int OP_INSERT = 1;
    public static final int OP_DELETE = 2;
    public static final int OP_UPDATE = 3;
    public static final int OP_DDL = 5;
    public static final int OP_START = 6;
    public static final int OP_COMMIT = 7;
    public static final int OP_ROLLBACK = 36;

    /**
     * 达梦 8 DBMS_LOGMNR.START_LOGMNR 的 OPTIONS 位掩码：
     * 16 (DICT_FROM_ONLINE_CATALOG 在线数据字典) + 64 (NO_SQL_DELIMITER 无分号) + 2048
     * (NO_ROWID_IN_STMT 去除 ROWID) = 2128。
     * 注意：若源表被 DROP 后再回溯历史归档，在线字典将无法解析已删除表的对象元数据。
     */
    private static final int DM_LOGMNR_OPTIONS = 2128;

    private final DamengSourceConfig config;
    private final Map<String, TxBuffer> openTransactions = new LinkedHashMap<>();

    public DamengLogMinerClient(DamengSourceConfig config) {
        this.config = config;
    }

    public static final class LogEntry {
        public final long scn;
        public final int operationCode;
        public final String operation;
        public final String schemaName;
        public final String tableName;
        public final String xid;
        public final String sqlRedo;
        public final long timestampMs;

        public LogEntry(
                long scn,
                int operationCode,
                String operation,
                String schemaName,
                String tableName,
                String xid,
                String sqlRedo,
                long timestampMs) {
            this.scn = scn;
            this.operationCode = operationCode;
            this.operation = operation;
            this.schemaName = schemaName;
            this.tableName = tableName;
            this.xid = xid;
            this.sqlRedo = sqlRedo;
            this.timestampMs = timestampMs;
        }
    }

    private static final class TxBuffer {
        final long startScn;
        final List<LogEntry> entries = new ArrayList<>();

        TxBuffer(long startScn) {
            this.startScn = startScn;
        }
    }

    public static final class PollResult {
        public final List<LogEntry> committedEntries;
        public final long scannedEndScn;
        public final long safeCheckpointScn;

        public PollResult(
                List<LogEntry> committedEntries, long scannedEndScn, long safeCheckpointScn) {
            this.committedEntries = committedEntries;
            this.scannedEndScn = scannedEndScn;
            this.safeCheckpointScn = safeCheckpointScn;
        }
    }

    /** Queries the current latest redo LSN/SCN from {@code V$RLOG}. */
    public long getCurrentScn(Connection conn) throws SQLException {
        try (Statement st = conn.createStatement();
                ResultSet rs = st.executeQuery("SELECT CUR_LSN FROM V$RLOG")) {
            if (rs.next()) {
                return rs.getLong(1);
            }
            throw new SQLException("Unable to read CUR_LSN from V$RLOG");
        }
    }

    /**
     * Mines committed changes in {@code (lastScannedScn, endScn]} where
     * {@code endScn} is capped by
     * {@code logminer.scn-batch-size} and current {@code CUR_LSN}.
     */
    public PollResult pollNextBatch(Connection conn, long lastScannedScn) throws SQLException {
        return pollNextBatch(conn, lastScannedScn, Collections.emptySet());
    }

    /**
     * 挖掘 {@code (lastScannedScn, endScn]} 区间内已提交事务变更，并将监控表的 {@code SEG_OWNER}/{@code TABLE_NAME}
     * 过滤条件直接下推至 {@code V$LOGMNR_CONTENTS} SQL 的 {@code WHERE} 子句，大幅降低高并发全库归档场景下的网络传输与解析开销。
     */
    public PollResult pollNextBatch(
            Connection conn, long lastScannedScn, Collection<TableId> trackedTables)
            throws SQLException {
        long currentScn = getCurrentScn(conn);
        if (currentScn <= lastScannedScn) {
            return new PollResult(
                    List.of(), lastScannedScn, computeSafeCheckpointScn(lastScannedScn));
        }

        long requestedEndScn = Math.min(currentScn, lastScannedScn + config.getLogMinerScnBatchSize());
        ArchiveWindow archiveWindow = findArchiveLogs(conn, lastScannedScn, requestedEndScn);
        if (archiveWindow.paths.isEmpty() || archiveWindow.maxCoveredScn <= lastScannedScn) {
            LOG.debug(
                    "No archive log covers SCN window ({}, {}], waiting for DM8 archive flush.",
                    lastScannedScn,
                    requestedEndScn);
            return new PollResult(
                    List.of(), lastScannedScn, computeSafeCheckpointScn(lastScannedScn));
        }
        // 将实际挖掘终点钳位到已落盘归档日志的最大 NEXT_CHANGE#，防止高并发瞬间跳过尚未归档的 SCN 区间
        long targetEndScn = Math.min(requestedEndScn, archiveWindow.maxCoveredScn);
        List<String> archiveLogs = archiveWindow.paths;

        List<LogEntry> committed = new ArrayList<>();
        boolean started = false;
        try {
            // Register archive logs with DBMS_LOGMNR (1 = NEW, 3 = ADDFILE)
            for (int i = 0; i < archiveLogs.size(); i++) {
                try (CallableStatement cs = conn.prepareCall("{call DBMS_LOGMNR.ADD_LOGFILE(?, ?)}")) {
                    cs.setString(1, archiveLogs.get(i));
                    cs.setInt(2, i == 0 ? 1 : 3);
                    cs.execute();
                }
            }

            // Start LogMiner over the target SCN range
            try (CallableStatement cs = conn.prepareCall(
                    "{call DBMS_LOGMNR.START_LOGMNR(STARTSCN => ?, ENDSCN => ?, OPTIONS => ?)}")) {
                cs.setLong(1, lastScannedScn + 1);
                cs.setLong(2, targetEndScn);
                cs.setInt(3, DM_LOGMNR_OPTIONS);
                cs.execute();
                started = true;
            }

            // 谓词下推：始终保留事务边界事件 (START=6, COMMIT=7, ROLLBACK=36)，
            // 对 DML/DDL 事件按精确表集合或 Schema 集合下推至数据库引擎过滤（使用绑定参数防注入，并规避 IN 列表上限）
            Set<String> pushdownSchemas = new LinkedHashSet<>();
            Set<String> pushdownTables = new LinkedHashSet<>();
            if (trackedTables != null) {
                for (TableId tid : trackedTables) {
                    if (tid.getSchemaName() != null && !tid.getSchemaName().isEmpty()) {
                        pushdownSchemas.add(tid.getSchemaName());
                    }
                    if (tid.getTableName() != null && !tid.getTableName().isEmpty()) {
                        pushdownTables.add(tid.getTableName());
                    }
                }
            }
            boolean pushSchemas = !pushdownSchemas.isEmpty() && pushdownSchemas.size() <= 100
                    && config.hasOnlyExactTablePatterns();
            boolean pushTables = pushSchemas && !pushdownTables.isEmpty() && pushdownTables.size() <= 500;

            StringBuilder queryBuilder = new StringBuilder(
                    "SELECT SCN, OPERATION, OPERATION_CODE, ROLL_BACK, SEG_OWNER, TABLE_NAME, "
                            + "XID, CSF, TIMESTAMP, SQL_REDO "
                            + "FROM V$LOGMNR_CONTENTS "
                            + "WHERE SCN > ? AND SCN <= ? ");
            if (pushSchemas) {
                queryBuilder.append("AND (OPERATION_CODE IN (6, 7, 36) OR (OPERATION_CODE IN (1, 2, 3, 5) AND SEG_OWNER IN (");
                appendPlaceholders(queryBuilder, pushdownSchemas.size());
                queryBuilder.append(")");
                if (pushTables) {
                    queryBuilder.append(" AND TABLE_NAME IN (");
                    appendPlaceholders(queryBuilder, pushdownTables.size());
                    queryBuilder.append(")");
                }
                queryBuilder.append(")) ");
            } else {
                queryBuilder.append("AND OPERATION_CODE IN (1, 2, 3, 5, 6, 7, 36) ");
            }
            queryBuilder.append("ORDER BY SCN ASC");

            try (PreparedStatement ps = conn.prepareStatement(queryBuilder.toString())) {
                ps.setFetchSize(1024);
                int pIdx = 1;
                ps.setLong(pIdx++, lastScannedScn);
                ps.setLong(pIdx++, targetEndScn);
                if (pushSchemas) {
                    for (String s : pushdownSchemas) {
                        ps.setString(pIdx++, s);
                    }
                    if (pushTables) {
                        for (String t : pushdownTables) {
                            ps.setString(pIdx++, t);
                        }
                    }
                }

                StringBuilder sqlAccumulator = new StringBuilder();
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        long scn = rs.getLong("SCN");
                        int opCode = rs.getInt("OPERATION_CODE");
                        int rollback = rs.getInt("ROLL_BACK");
                        String xid = rs.getString("XID");
                        int csf = rs.getInt("CSF");
                        String sqlChunk = rs.getString("SQL_REDO");

                        if (sqlChunk != null) {
                            sqlAccumulator.append(sqlChunk);
                        }
                        if (csf == 1) {
                            // CSF=1 表示超长 SQL_REDO 被拆分为多行，需继续拼接下一行直到 CSF=0
                            continue;
                        }
                        String fullSql = sqlAccumulator.length() > 0 ? sqlAccumulator.toString() : null;
                        sqlAccumulator.setLength(0);

                        if (rollback == 1) {
                            // 跳过已回滚标记的日志记录
                            continue;
                        }

                        switch (opCode) {
                            case OP_START:
                                if (xid != null) {
                                    openTransactions.computeIfAbsent(xid, k -> new TxBuffer(scn));
                                }
                                break;
                            case OP_ROLLBACK:
                                if (xid != null) {
                                    openTransactions.remove(xid);
                                }
                                break;
                            case OP_COMMIT:
                                if (xid != null) {
                                    TxBuffer buf = openTransactions.remove(xid);
                                    if (buf != null && !buf.entries.isEmpty()) {
                                        committed.addAll(buf.entries);
                                    }
                                }
                                break;
                            case OP_INSERT:
                            case OP_UPDATE:
                            case OP_DELETE:
                            case OP_DDL:
                                String owner = rs.getString("SEG_OWNER");
                                String table = rs.getString("TABLE_NAME");
                                if (owner == null || table == null || fullSql == null) {
                                    break;
                                }
                                if (!config.matchesTable(owner, table)) {
                                    break;
                                }
                                if (opCode == OP_DDL && !config.isSchemaChangeEnabled()) {
                                    break;
                                }
                                java.sql.Timestamp ts = rs.getTimestamp("TIMESTAMP");
                                long tsMs = ts != null ? ts.getTime() : System.currentTimeMillis();
                                LogEntry entry = new LogEntry(
                                        scn,
                                        opCode,
                                        rs.getString("OPERATION"),
                                        owner,
                                        table,
                                        xid,
                                        fullSql,
                                        tsMs);
                                if (xid == null || xid.isBlank()) {
                                    // Auto-committed / standalone entry
                                    committed.add(entry);
                                } else {
                                    openTransactions
                                            .computeIfAbsent(xid, k -> new TxBuffer(scn)).entries
                                            .add(entry);
                                }
                                break;
                            default:
                                break;
                        }
                    }
                }
            }
        } finally {
            if (started) {
                try (CallableStatement cs = conn.prepareCall("{call DBMS_LOGMNR.END_LOGMNR()}")) {
                    cs.execute();
                } catch (SQLException e) {
                    LOG.warn("Error closing DBMS_LOGMNR session: {}", e.getMessage());
                }
            }
        }

        // Prune empty stale open transactions to avoid unbounded checkpoint lag
        openTransactions.entrySet()
                .removeIf(e -> e.getValue().entries.isEmpty() && targetEndScn - e.getValue().startScn > 10000);

        return new PollResult(committed, targetEndScn, computeSafeCheckpointScn(targetEndScn));
    }

    private static void appendPlaceholders(StringBuilder sb, int count) {
        for (int i = 0; i < count; i++) {
            if (i > 0) {
                sb.append(", ");
            }
            sb.append('?');
        }
    }

    private long computeSafeCheckpointScn(long scannedEndScn) {
        long minOpenStart = Long.MAX_VALUE;
        for (TxBuffer buf : openTransactions.values()) {
            if (!buf.entries.isEmpty() && buf.startScn < minOpenStart) {
                minOpenStart = buf.startScn;
            }
        }
        return minOpenStart < Long.MAX_VALUE ? Math.max(0L, minOpenStart - 1) : scannedEndScn;
    }

    private static final class ArchiveWindow {
        final List<String> paths;
        final long maxCoveredScn;

        ArchiveWindow(List<String> paths, long maxCoveredScn) {
            this.paths = paths;
            this.maxCoveredScn = maxCoveredScn;
        }
    }

    private ArchiveWindow findArchiveLogs(Connection conn, long fromScn, long toScn)
            throws SQLException {
        List<String> paths = new ArrayList<>();
        long maxNextChange = -1L;
        String sql = "SELECT NAME, NEXT_CHANGE# FROM V$ARCHIVED_LOG "
                + "WHERE STATUS = 'A' AND NEXT_CHANGE# >= ? AND FIRST_CHANGE# <= ? "
                + "ORDER BY FIRST_CHANGE# ASC";
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setLong(1, fromScn + 1);
            ps.setLong(2, toScn);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    paths.add(rs.getString(1));
                    long nextChange = rs.getLong(2);
                    if (nextChange > maxNextChange) {
                        maxNextChange = nextChange;
                    }
                }
            }
        }
        return new ArchiveWindow(paths, maxNextChange);
    }
}
