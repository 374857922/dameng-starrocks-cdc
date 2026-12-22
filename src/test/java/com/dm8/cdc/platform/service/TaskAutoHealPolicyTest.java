package com.dm8.cdc.platform.service;

import static org.junit.jupiter.api.Assertions.*;

import com.dm8.cdc.platform.model.PlatformModels;
import com.dm8.cdc.platform.store.PlatformStore;
import java.net.ConnectException;
import java.net.SocketTimeoutException;
import java.nio.file.Path;
import java.sql.SQLTransientConnectionException;
import java.util.List;
import java.util.Map;
import org.apache.flink.table.api.ValidationException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class TaskAutoHealPolicyTest {

    @Test
    void exponentialBackoffCapsAtMaxDelayWithoutOverflow() {
        TaskAutoHealPolicy policy = new TaskAutoHealPolicy(true, 60_000L, 1_800_000L, 600_000L);
        assertEquals(60_000L, policy.nextDelayMs(1, 0.0));
        assertEquals(120_000L, policy.nextDelayMs(2, 0.0));
        assertEquals(240_000L, policy.nextDelayMs(3, 0.0));
        assertEquals(480_000L, policy.nextDelayMs(4, 0.0));
        assertEquals(960_000L, policy.nextDelayMs(5, 0.0));
        assertEquals(1_800_000L, policy.nextDelayMs(6, 0.0));
        assertEquals(1_800_000L, policy.nextDelayMs(50, 0.0));
        assertEquals(1_800_000L, policy.nextDelayMs(1000, 0.5));
        // 10% jitter bound on attempt 1
        assertEquals(66_000L, policy.nextDelayMs(1, 1.0));
    }

    @Test
    void classifiesTransientNetworkAndTargetErrorsAsRecoverable() {
        TaskAutoHealPolicy policy = new TaskAutoHealPolicy(true, 60_000L, 1_800_000L, 600_000L);
        RuntimeException wrappedRefused = new RuntimeException(
                "Recovery is suppressed by ExponentialDelayRestartBackoffTimeStrategy",
                new ConnectException("Connection refused"));
        assertTrue(policy.isRecoverable(wrappedRefused, "已达到自动重启上限（10 次），根因: ConnectException: Connection refused"));
        assertTrue(policy.isRecoverable(new SocketTimeoutException("Read timed out"), null));
        assertTrue(policy.isRecoverable(new SQLTransientConnectionException("Unable to acquire JDBC Connection"), null));
        assertTrue(policy.isRecoverable(
                null, "Connect to 10.100.247.108:8040 failed: Connection refused"));
        assertTrue(policy.isRecoverable(null, "HTTP 503 Service Unavailable"));
        assertTrue(policy.isRecoverable(null, "Communications link failure"));
    }

    @Test
    void rejectsFatalConfigAuthSchemaAndPositionExpiredErrors() {
        TaskAutoHealPolicy policy = new TaskAutoHealPolicy(true, 60_000L, 1_800_000L, 600_000L);
        assertFalse(policy.isRecoverable(
                new ValidationException("SQL Server Agent is not running"),
                "ValidationException: SQL Server Agent is not running"));
        assertFalse(policy.isRecoverable(new IllegalArgumentException("表不存在"), "表不存在"));
        assertFalse(policy.isRecoverable(null, "Access denied for user 'sync'@'10.0.0.1'"));
        assertFalse(policy.isRecoverable(null, "Unknown column 'extra_col' in 'field list'"));
        assertFalse(policy.isRecoverable(null, "Could not find first log file name; binlog purged"));
        assertFalse(policy.isRecoverable(new OutOfMemoryError("Java heap space"), "Java heap space"));
    }

    @Test
    void runnerSchedulesAutoHealOnRecoverableFailureAndCancelsOnStop(@TempDir Path tempDir) throws Exception {
        PlatformStore store = new PlatformStore(tempDir.toFile());
        PlatformModels.SyncTaskConfig task = new PlatformModels.SyncTaskConfig();
        task.id = "t-autoheal";
        task.name = "夜间断网自愈测试";
        task.sourceId = "src-1";
        task.sinkId = "sink-1";
        task.tables = List.of("dbo.orders");
        task.autoResumeOnBoot = true;
        store.saveTask(task);
        store.setTaskDesiredRunning(task.id, true);

        TaskRunnerService runner =
                new TaskRunnerService(store, new DiagnosticService(), tempDir.resolve("checkpoints"));
        try {
            // Simulate a failed runtime task
            TaskRunnerService.RunningTask rt = new TaskRunnerService.RunningTask(task.id);
            rt.status = "FAILED";
            rt.errorMessage = "已达到自动重启上限（10 次），根因: ConnectException: Connection refused";
            rt.startedAt = System.currentTimeMillis();

            // Fatal error should NOT schedule auto-heal
            runner.maybeScheduleAutoHeal(rt, true, new ValidationException("SQL Server Agent is not running"));
            assertFalse(runner.isAutoHealScheduled(task.id));
            assertEquals(0, runner.autoHealAttempt(task.id));

            // Recoverable network error SHOULD schedule auto-heal with escalating attempts
            runner.maybeScheduleAutoHeal(rt, true, new ConnectException("Connection refused"));
            assertTrue(runner.isAutoHealScheduled(task.id));
            assertEquals(1, runner.autoHealAttempt(task.id));

            runner.maybeScheduleAutoHeal(rt, true, new SocketTimeoutException("Read timed out"));
            assertTrue(runner.isAutoHealScheduled(task.id));
            assertEquals(2, runner.autoHealAttempt(task.id));

            // Manual stop MUST immediately cancel pending auto-heal and reset attempts
            runner.stopTask(task.id);
            assertFalse(runner.isAutoHealScheduled(task.id));
            assertEquals(0, runner.autoHealAttempt(task.id));
        } finally {
            runner.shutdownAll();
        }
    }
}
