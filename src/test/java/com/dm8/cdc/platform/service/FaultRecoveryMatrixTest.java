package com.dm8.cdc.platform.service;

import static org.junit.jupiter.api.Assertions.*;

import com.dm8.cdc.platform.model.PlatformModels;
import com.dm8.cdc.platform.store.PlatformStore;
import java.io.EOFException;
import java.io.IOException;
import java.net.ConnectException;
import java.net.NoRouteToHostException;
import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.net.UnknownHostException;
import java.net.http.HttpTimeoutException;
import java.nio.channels.ClosedChannelException;
import java.nio.file.Path;
import java.sql.SQLNonTransientConnectionException;
import java.sql.SQLRecoverableException;
import java.sql.SQLTimeoutException;
import java.sql.SQLTransientConnectionException;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import org.apache.flink.table.api.ValidationException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * 多场景异常与故障恢复矩阵测试：覆盖网络断连、目的库临时不可用、致命配置/权限/位点错误、
 * 混合异常链、退避上限与稳定运行归零、以及人工介入取消自愈等全链路行为。
 */
class FaultRecoveryMatrixTest {

    private final TaskAutoHealPolicy policy = new TaskAutoHealPolicy(true, 60_000L, 1_800_000L, 600_000L);

    static Stream<Arguments> recoverableCases() {
        return Stream.of(
                Arguments.of("TCP Connection refused", new ConnectException("Connection refused"), null),
                Arguments.of(
                        "Flink 10次重启耗尽 + Connection refused",
                        new RuntimeException(
                                "Recovery is suppressed by ExponentialDelayRestartBackoffTimeStrategy",
                                new ConnectException("Connection refused")),
                        "已达到自动重启上限（10 次），根因: ConnectException: Connection refused"),
                Arguments.of("Socket 读超时", new SocketTimeoutException("Read timed out"), null),
                Arguments.of("Socket 连接重置", new SocketException("Connection reset"), null),
                Arguments.of("Broken pipe", new SocketException("Broken pipe"), null),
                Arguments.of("DNS 临时解析失败", new UnknownHostException("starrocks-fe.internal"), null),
                Arguments.of("夜间路由不可达", new NoRouteToHostException("No route to host"), null),
                Arguments.of("对端强断 EOF", new EOFException("Unexpected end of stream"), null),
                Arguments.of("NIO 通道关闭", new ClosedChannelException(), null),
                Arguments.of("HTTP Stream Load 超时", new HttpTimeoutException("request timed out"), null),
                Arguments.of(
                        "JDBC 瞬时连接异常",
                        new SQLTransientConnectionException("Unable to acquire JDBC Connection"),
                        null),
                Arguments.of("JDBC 可恢复异常", new SQLRecoverableException("The connection has been closed"), null),
                Arguments.of(
                        "JDBC 非瞬时断连",
                        new SQLNonTransientConnectionException("Communications link failure"),
                        null),
                Arguments.of("JDBC SQL 超时", new SQLTimeoutException("Lock wait timeout exceeded"), null),
                Arguments.of(
                        "StarRocks BE 8040 不可达",
                        new IOException("Connect to 10.100.247.108:8040 failed: Connection refused"),
                        "Connect to 10.100.247.108:8040 failed: Connection refused"),
                Arguments.of("StarRocks 无存活 BE", null, "No alive backend available for Stream Load"),
                Arguments.of("网关 502", null, "HTTP 502 Bad Gateway"),
                Arguments.of("服务 503", null, "HTTP 503 Service Unavailable"),
                Arguments.of("网关 504", null, "HTTP 504 Gateway Timeout"),
                Arguments.of("目的库正在重启", null, "FATAL: the database system is starting up"),
                Arguments.of("目的库正在关闭", null, "Server is shutting down"),
                Arguments.of("连接数打满", null, "Too many connections"),
                Arguments.of("死锁临时冲突", null, "Deadlock found when trying to get lock; try restarting transaction"));
    }

    @ParameterizedTest(name = "可恢复故障[{index}]: {0}")
    @MethodSource("recoverableCases")
    void recoverableFaultsTriggerAutoHeal(String scenario, Throwable error, String message) {
        assertTrue(
                policy.isRecoverable(error, message),
                "Expected recoverable fault for scenario: " + scenario);
    }

    static Stream<Arguments> fatalCases() {
        return Stream.of(
                Arguments.of(
                        "SQL Server Agent 未启动",
                        new ValidationException("SQL Server Agent is not running"),
                        "SQL Server Agent is not running"),
                Arguments.of("参数配置非法", new IllegalArgumentException("不支持的表映射格式"), "不支持的表映射格式"),
                Arguments.of("安全校验拒绝", new SecurityException("需要管理员权限"), "需要管理员权限"),
                Arguments.of("缺少连接器类", new ClassNotFoundException("org.example.MissingDriver"), null),
                Arguments.of("内存溢出 OOM", new OutOfMemoryError("Java heap space"), "Java heap space"),
                Arguments.of("数据库密码错误 MySQL", null, "Access denied for user 'cdc'@'10.0.0.1'"),
                Arguments.of("数据库密码错误 PG", null, "FATAL: password authentication failed for user \"cdc\""),
                Arguments.of("数据库密码错误 SQLServer", null, "Login failed for user 'sa'"),
                Arguments.of("Oracle 认证失败", null, "ORA-01017: invalid username/password; logon denied"),
                Arguments.of("权限不足", null, "ERROR: permission denied for table orders"),
                Arguments.of("目标表缺列", null, "Unknown column 'new_col' in 'field list'"),
                Arguments.of("目标表不存在", null, "Table 'ods.missing_tbl' doesn't exist"),
                Arguments.of("SQL Server 对象不存在", null, "Invalid object name 'dbo.missing_tbl'"),
                Arguments.of("中文缺表提示", null, "目标表不存在，请先建表"),
                Arguments.of("缺少主键", null, "目标表缺少主键，无法执行幂等写入"),
                Arguments.of("MySQL Binlog 已过期清理", null, "Could not find first log file name; binlog has been purged"),
                Arguments.of("PG WAL 已清理", null, "requested WAL segment has already been removed"),
                Arguments.of("SQL Server LSN 过期", null, "LSN has expired and is no longer available"),
                Arguments.of("DM8 SCN 过期", null, "Archive log SCN expired"),
                Arguments.of("租约/Fencing 冲突", null, "Lease conflict detected during fencing"),
                Arguments.of(
                        "混合包装链：外层 IOException 但根因是鉴权失败",
                        new IOException("Connection refused? No", new RuntimeException("Access denied for user 'cdc'")),
                        "Access denied for user 'cdc'"),
                Arguments.of(
                        "混合包装链：外层 RuntimeException 但根因是 ValidationException",
                        new RuntimeException("Connection timed out", new ValidationException("invalid option")),
                        null));
    }

    @ParameterizedTest(name = "致命故障[{index}]: {0}")
    @MethodSource("fatalCases")
    void fatalFaultsNeverBlindlyRetry(String scenario, Throwable error, String message) {
        assertFalse(
                policy.isRecoverable(error, message),
                "Expected fatal non-recoverable fault for scenario: " + scenario);
    }

    @Test
    void disabledPolicyAndDesiredRunningFalseNeverSchedule(@TempDir Path tempDir) throws Exception {
        PlatformStore store = new PlatformStore(tempDir.toFile());
        PlatformModels.SyncTaskConfig task = new PlatformModels.SyncTaskConfig();
        task.id = "t-stopped-desired";
        task.name = "已手动停止任务";
        task.sourceId = "s1";
        task.sinkId = "k1";
        task.tables = List.of("dbo.t1");
        store.saveTask(task);
        // desiredRunning defaults to false (operator stopped)

        TaskRunnerService runner =
                new TaskRunnerService(store, new DiagnosticService(), tempDir.resolve("checkpoints"));
        try {
            TaskRunnerService.RunningTask rt = new TaskRunnerService.RunningTask(task.id);
            rt.status = "FAILED";
            rt.errorMessage = "ConnectException: Connection refused";
            rt.startedAt = System.currentTimeMillis();

            runner.maybeScheduleAutoHeal(rt, true, new ConnectException("Connection refused"));
            assertFalse(runner.isAutoHealScheduled(task.id));
            assertEquals(0, runner.autoHealAttempt(task.id));

            // Even if desiredRunning=true, non-positionManaged (remote cluster) must not schedule local auto-heal
            store.setTaskDesiredRunning(task.id, true);
            runner.maybeScheduleAutoHeal(rt, false, new ConnectException("Connection refused"));
            assertFalse(runner.isAutoHealScheduled(task.id));

            // If cancelRequested is true, must not schedule auto-heal
            rt.cancelRequested.set(true);
            runner.maybeScheduleAutoHeal(rt, true, new ConnectException("Connection refused"));
            assertFalse(runner.isAutoHealScheduled(task.id));
        } finally {
            runner.shutdownAll();
        }
    }

    @Test
    void stableRunResetsBackoffAttemptsAndDiscardPositionCancelsTimer(@TempDir Path tempDir) throws Exception {
        PlatformStore store = new PlatformStore(tempDir.toFile());
        PlatformModels.SyncTaskConfig task = new PlatformModels.SyncTaskConfig();
        task.id = "t-stable-reset";
        task.name = "稳定运行归零验证";
        task.sourceId = "s1";
        task.sinkId = "k1";
        task.tables = List.of("dbo.t1");
        store.saveTask(task);
        store.setTaskDesiredRunning(task.id, true);

        TaskRunnerService runner =
                new TaskRunnerService(store, new DiagnosticService(), tempDir.resolve("checkpoints"));
        try {
            TaskRunnerService.RunningTask rt = new TaskRunnerService.RunningTask(task.id);
            rt.status = "FAILED";
            rt.errorMessage = "ConnectException: Connection refused";
            rt.startedAt = System.currentTimeMillis();

            // 3 consecutive quick failures escalate attempts: 1 -> 2 -> 3
            runner.maybeScheduleAutoHeal(rt, true, new ConnectException("Connection refused"));
            runner.maybeScheduleAutoHeal(rt, true, new ConnectException("Connection refused"));
            runner.maybeScheduleAutoHeal(rt, true, new ConnectException("Connection refused"));
            assertEquals(3, runner.autoHealAttempt(task.id));
            assertTrue(runner.isAutoHealScheduled(task.id));

            // Simulate task having run stably for 20 minutes (> default 10m stableResetMs) before a new network glitch
            rt.startedAt = System.currentTimeMillis() - 20L * 60_000L;
            runner.maybeScheduleAutoHeal(rt, true, new SocketTimeoutException("Read timed out"));
            assertEquals(1, runner.autoHealAttempt(task.id), "Stable run should reset backoff attempt back to 1");
            assertTrue(runner.isAutoHealScheduled(task.id));

            // Resetting position must cancel any pending auto-heal timer
            runner.discardPosition(task.id);
            assertFalse(runner.isAutoHealScheduled(task.id));
            assertEquals(0, runner.autoHealAttempt(task.id));
        } finally {
            runner.shutdownAll();
        }
    }

    @Test
    void backoffPolicyNeverProducesNegativeOrZeroDelay() {
        TaskAutoHealPolicy fast = new TaskAutoHealPolicy(true, 5_000L, 60_000L, 30_000L);
        for (int attempt = 1; attempt <= 30; attempt++) {
            long delay = fast.nextDelayMs(attempt);
            assertTrue(delay >= 5_000L && delay <= 60_000L, "Out of range delay at attempt " + attempt + ": " + delay);
        }
    }
}
