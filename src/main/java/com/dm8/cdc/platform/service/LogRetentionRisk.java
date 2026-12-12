package com.dm8.cdc.platform.service;

import com.dm8.cdc.platform.model.PlatformModels.SyncTaskConfig;
import com.dm8.cdc.platform.store.PlatformStore;
import java.sql.SQLException;
import java.util.Locale;

public final class LogRetentionRisk {
    private LogRetentionRisk() {}

    public record View(
            String state,
            String message,
            Long checkpointAgeMs,
            Long configuredRetentionSeconds,
            String oldestLog,
            String restartLsn,
            String retainedWalBytes,
            Long walLimitBytes) {}

    public static View read(PlatformStore store, TaskRunnerService runner, SyncTaskConfig task) {
        var source = store.findDataSource(task.sourceId);
        if (source == null) throw new IllegalArgumentException("源数据源不存在");
        var runtime = runner.getRuntimeStatus(task.id);
        Long age = runtime.get("resumeCheckpointTime") instanceof Number time
                ? Math.max(0, System.currentTimeMillis() - time.longValue())
                : null;
        if (Boolean.TRUE.equals(runtime.get("positionResetPending")) || runtime.get("positionError") != null)
            return new View("POSITION_UNVERIFIED", "现有检查点不可读或与当前配置不兼容", age, null, null, null, null, null);
        var type = source.type.toLowerCase(Locale.ROOT);
        if ("mysql".equals(type) || "mariadb".equals(type)) {
            Long retention = null;
            String oldest = null;
            try (var connection = SyncProbe.open(source);
                    var sql = connection.createStatement()) {
                sql.setQueryTimeout(5);
                try (var rows = sql.executeQuery(
                        "SHOW VARIABLES WHERE Variable_name IN ('binlog_expire_logs_seconds','expire_logs_days')")) {
                    while (rows.next()) {
                        long number = (long) Double.parseDouble(rows.getString(2));
                        if (number <= 0) continue;
                        if (rows.getString(1).equalsIgnoreCase("binlog_expire_logs_seconds")) retention = number;
                        else if (retention == null) retention = number * 86400;
                    }
                }
                try (var rows = sql.executeQuery("SHOW BINARY LOGS")) {
                    if (rows.next()) oldest = rows.getString(1);
                }
            } catch (SQLException | NumberFormatException ignored) {
            }
            boolean atRisk = age != null && retention != null && age / 1000.0 >= retention * .75;
            return new View(
                    atRisk ? "RISK" : retention == null && oldest == null ? "UNKNOWN" : "ESTIMATE",
                    atRisk ? "检查点年龄接近或超过配置的清理周期，请立即核对实际 binlog 位点" : "检查点年龄和最早 binlog 仅供估算，暂无法确认检查点引用的文件仍存在",
                    age,
                    retention,
                    oldest,
                    null,
                    null,
                    null);
        }
        String slot = TaskGroups.replicationSlot(source, task);
        if (slot != null) {
            var slots = SlotWalMonitor.read(store, task);
            var row = slots.slots().stream()
                    .filter(item -> slot.equals(item.name()))
                    .findFirst()
                    .orElse(null);
            if (row == null || "UNAVAILABLE".equals(row.state()))
                return new View("UNKNOWN", "无法核验源端复制槽", age, null, null, null, null, null);
            if (!"ACTIVE".equals(row.state()) && !"INACTIVE".equals(row.state()))
                return new View(
                        age == null ? "UNKNOWN" : "RISK",
                        "未核验到当前任务的可用 WAL 保留起点",
                        age,
                        null,
                        null,
                        row.restartLsn(),
                        row.retainedBytes(),
                        null);
            String status = null;
            try (var c = SyncProbe.open(source);
                    var sql = c.prepareStatement("SELECT wal_status FROM pg_replication_slots WHERE slot_name=?")) {
                sql.setQueryTimeout(5);
                sql.setString(1, slot);
                try (var rows = sql.executeQuery()) {
                    if (rows.next()) status = rows.getString(1);
                }
            } catch (SQLException ignored) {
            }
            Long limit = null;
            if ("postgres".equals(type) || "postgresql".equals(type)) {
                try (var c = SyncProbe.open(source);
                        var sql = c.createStatement()) {
                    sql.setQueryTimeout(5);
                    try (var rows =
                            sql.executeQuery("SELECT pg_size_bytes(current_setting('max_slot_wal_keep_size'))")) {
                        if (rows.next() && rows.getLong(1) >= 0) limit = rows.getLong(1);
                    }
                } catch (SQLException ignored) {
                }
            }
            boolean unavailable = "lost".equals(status) || "unreserved".equals(status);
            boolean near = false;
            if (limit != null && row.retainedBytes() != null) {
                try {
                    near = new java.math.BigDecimal(row.retainedBytes()).doubleValue() >= limit * .8;
                } catch (NumberFormatException ignored) {
                }
            }
            return new View(
                    unavailable || near ? "RISK" : "SLOT_REPORTED",
                    unavailable
                            ? "源端报告槽已丢失或不再保留所需 WAL"
                            : near ? "槽保留的 WAL 已接近配置上限，请核对停止时长与检查点" : "源端报告槽仍有 WAL 起点，恢复前需核对实际检查点",
                    age,
                    null,
                    null,
                    row.restartLsn(),
                    row.retainedBytes(),
                    limit);
        }
        return new View("UNKNOWN", "该源端暂无可读的日志边界信号", age, null, null, null, null, null);
    }
}
