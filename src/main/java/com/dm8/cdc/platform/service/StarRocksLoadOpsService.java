package com.dm8.cdc.platform.service;

import com.dm8.cdc.platform.model.PlatformModels.DataSourceConfig;
import com.dm8.cdc.platform.model.PlatformModels.SyncTaskConfig;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;

/**
 * StarRocks 导入回执核对与过期 Epoch 清理运维服务（管理员专属）。
 *
 * <p>配合 {@link StarRocksFencing}，在政务内网故障排查或主备/Worker 切换后，
 * 通过 StarRocks FE JDBC 执行受限、防注入的 {@code SHOW LOAD} 与 {@code CANCEL LOAD} 操作。
 */
public final class StarRocksLoadOpsService {

    private static final int MAX_RECEIPT_ROWS = 100;

    @FunctionalInterface
    public interface ConnectionOpener {
        Connection open(DataSourceConfig sink) throws SQLException;
    }

    public record LoadReceipt(
            String label,
            String state,
            String progress,
            String type,
            String errorMsg,
            String createTime,
            String finishTime,
            Long epoch,
            boolean stale) {}

    public record InspectResult(String database, String labelPrefix, String sql, List<LoadReceipt> receipts) {}

    public record CancelResult(String database, String taskId, long staleEpoch, String sql, boolean executed) {}

    private final ConnectionOpener opener;

    public StarRocksLoadOpsService() {
        this(StarRocksLoadOpsService::openJdbc);
    }

    public StarRocksLoadOpsService(ConnectionOpener opener) {
        this.opener = opener;
    }

    private static Connection openJdbc(DataSourceConfig sink) throws SQLException {
        String url = DiagnosticService.buildJdbcUrl(sink);
        Properties props = new Properties();
        props.setProperty("user", sink.username == null ? "" : sink.username);
        props.setProperty("password", sink.password == null ? "" : sink.password);
        props.setProperty("connectTimeout", "10000");
        props.setProperty("socketTimeout", "30000");
        return DriverManager.getConnection(url, props);
    }

    /** 查询指定任务在 StarRocks 中的导入回执（最多返回 100 条），并标注过期 Epoch。 */
    public InspectResult inspect(
            DataSourceConfig sink, SyncTaskConfig task, String labelPrefixOverride, Long currentEpoch)
            throws SQLException {
        String database = requireStarRocksTarget(sink, task);
        String prefix;
        String sql;
        if (labelPrefixOverride != null && !labelPrefixOverride.isBlank()) {
            prefix = labelPrefixOverride.trim();
            sql = StarRocksFencing.buildInspectLoadSql(database, prefix);
        } else {
            prefix = "dsp_" + StarRocksFencing.taskHash(task.id) + "_";
            sql = StarRocksFencing.buildInspectTaskLoadsSql(database, task.id);
        }
        List<LoadReceipt> receipts = new ArrayList<>();
        try (Connection conn = opener.open(sink);
                Statement stmt = conn.createStatement()) {
            stmt.setQueryTimeout(30);
            stmt.setMaxRows(MAX_RECEIPT_ROWS);
            try (ResultSet rs = stmt.executeQuery(sql)) {
                Map<String, Integer> cols = columnIndexMap(rs.getMetaData());
                while (rs.next() && receipts.size() < MAX_RECEIPT_ROWS) {
                    String label = readCol(rs, cols, "label");
                    Long epoch = StarRocksFencing.parseLabel(label)
                            .map(StarRocksFencing.ParsedLabel::epoch)
                            .orElse(null);
                    boolean stale = currentEpoch != null
                            && currentEpoch > 0
                            && StarRocksFencing.isStaleLabel(task.id, currentEpoch, label);
                    receipts.add(new LoadReceipt(
                            label,
                            readCol(rs, cols, "state"),
                            readCol(rs, cols, "progress"),
                            readCol(rs, cols, "type"),
                            truncateError(readCol(rs, cols, "errormsg")),
                            readCol(rs, cols, "createtime"),
                            readCol(rs, cols, "loadfinishtime"),
                            epoch,
                            stale));
                }
            }
        }
        return new InspectResult(database, prefix, sql, List.copyOf(receipts));
    }

    /** 中止指定任务在过期 Epoch 下残留的在途 StarRocks 导入作业（需显式确认已停机）。 */
    public CancelResult cancelStaleEpoch(
            DataSourceConfig sink, SyncTaskConfig task, long staleEpoch, boolean confirmStopped) throws SQLException {
        if (!confirmStopped) {
            throw new IllegalArgumentException("清理过期 Epoch 导入前必须确认旧实例已停止（confirmStopped=true）");
        }
        if (staleEpoch <= 0) {
            throw new IllegalArgumentException("staleEpoch 必须为正整数");
        }
        String database = requireStarRocksTarget(sink, task);
        String sql = StarRocksFencing.buildCancelStaleLoadSql(database, task.id, staleEpoch);
        try (Connection conn = opener.open(sink);
                Statement stmt = conn.createStatement()) {
            stmt.setQueryTimeout(30);
            stmt.execute(sql);
        }
        return new CancelResult(database, task.id, staleEpoch, sql, true);
    }

    private static String requireStarRocksTarget(DataSourceConfig sink, SyncTaskConfig task) {
        if (sink == null || !"starrocks".equalsIgnoreCase(sink.type)) {
            throw new IllegalArgumentException("当前任务的目标数据源不是 StarRocks");
        }
        String db = (task.targetDatabase != null && !task.targetDatabase.isBlank())
                ? task.targetDatabase.trim()
                : (sink.databaseName != null ? sink.databaseName.trim() : "");
        if (db.isEmpty()) {
            throw new IllegalArgumentException("任务未配置明确的 StarRocks 目标库名");
        }
        return db;
    }

    private static Map<String, Integer> columnIndexMap(ResultSetMetaData meta) throws SQLException {
        Map<String, Integer> map = new HashMap<>();
        for (int i = 1; i <= meta.getColumnCount(); i++) {
            String label = meta.getColumnLabel(i);
            if (label != null) {
                map.put(label.toLowerCase(Locale.ROOT), i);
            }
        }
        return map;
    }

    private static String readCol(ResultSet rs, Map<String, Integer> cols, String name) throws SQLException {
        Integer idx = cols.get(name);
        if (idx == null) {
            return "";
        }
        String val = rs.getString(idx);
        return val == null ? "" : val;
    }

    private static String truncateError(String raw) {
        if (raw == null || raw.length() <= 512) {
            return raw == null ? "" : raw;
        }
        return raw.substring(0, 512) + "...";
    }
}
