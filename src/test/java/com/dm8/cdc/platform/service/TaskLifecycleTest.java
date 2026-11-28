package com.dm8.cdc.platform.service;

import com.dm8.cdc.platform.model.PlatformModels.DataSourceConfig;
import com.dm8.cdc.platform.model.PlatformModels.SyncTaskConfig;
import com.dm8.cdc.platform.store.PlatformStore;
import org.apache.flink.cdc.cli.parser.YamlPipelineDefinitionParser;
import org.apache.flink.cdc.common.pipeline.PipelineOptions;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.ExternalizedCheckpointRetention;
import org.apache.flink.configuration.RestartStrategyOptions;
import org.apache.flink.configuration.StateRecoveryOptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class TaskLifecycleTest {
    private static final String JOB_A = "0123456789abcdef0123456789abcdef";
    private static final String JOB_B = "fedcba9876543210fedcba9876543210";

    @TempDir
    Path directory;

    @Test
    void newestCompleteCheckpointIgnoresIncompleteDirectories() throws Exception {
        Path root = directory.resolve("checkpoints");
        Path complete = completeCheckpoint(root, JOB_A, 3);
        Files.createDirectories(root.resolve(JOB_A).resolve("chk-5"));
        Files.createDirectories(root.resolve(JOB_A).resolve("chk-4"));
        Files.createFile(root.resolve(JOB_A).resolve("chk-4").resolve("_metadata"));
        Files.createDirectories(root.resolve(JOB_A).resolve("shared"));
        Files.createDirectories(root.resolve(JOB_B).resolve("chk-9"));
        completeCheckpoint(root, "not-a-job", 12);

        var newest = FlinkRecovery.newestComplete(root).orElseThrow();

        assertEquals(3, newest.id());
        assertEquals(complete, newest.directory());
        assertTrue(FlinkRecovery.newestComplete(directory.resolve("missing")).isEmpty());
    }

    @Test
    void newestCompleteCheckpointSpansJobDirectories() throws Exception {
        Path root = directory.resolve("checkpoints");
        completeCheckpoint(root, JOB_A, 3);
        Path newer = completeCheckpoint(root, JOB_B, 4);

        assertEquals(newer, FlinkRecovery.newestComplete(root).orElseThrow().directory());
    }

    @Test
    void newerJobWithLowerCheckpointIdWins() throws Exception {
        Path root = directory.resolve("checkpoints");
        Path old = completeCheckpoint(root, JOB_A, 999);
        Path newer = completeCheckpoint(root, JOB_B, 1);
        Files.setLastModifiedTime(old.resolve("_metadata"), java.nio.file.attribute.FileTime.fromMillis(1000));
        Files.setLastModifiedTime(newer.resolve("_metadata"), java.nio.file.attribute.FileTime.fromMillis(2000));
        assertEquals(newer, FlinkRecovery.newestComplete(root).orElseThrow().directory());
    }

    @Test
    void retainedCheckpointsResumeFromNewestAndPreserveOtherJobs() throws Exception {
        Path root = directory.resolve("检查点 目录");
        Path resume = completeCheckpoint(root, JOB_A, 7);
        Files.createDirectories(root.resolve(JOB_B).resolve("chk-8"));
        Configuration cfg = FlinkRecovery.jobConfiguration();

        var selected = FlinkRecovery.enableRetainedCheckpoints(cfg, root).orElseThrow();

        assertEquals(7, selected.id());
        assertEquals("filesystem", cfg.get(CheckpointingOptions.CHECKPOINT_STORAGE));
        assertEquals(ExternalizedCheckpointRetention.RETAIN_ON_CANCELLATION,
                cfg.get(CheckpointingOptions.EXTERNALIZED_CHECKPOINT_RETENTION));
        assertEquals(FlinkRecovery.RETAINED_CHECKPOINTS, cfg.get(CheckpointingOptions.MAX_RETAINED_CHECKPOINTS));
        assertEquals(root.toAbsolutePath().toFile(), localFile(cfg.get(CheckpointingOptions.CHECKPOINTS_DIRECTORY)));
        assertEquals(resume.toAbsolutePath().toFile(), localFile(cfg.get(StateRecoveryOptions.SAVEPOINT_PATH)));
        assertTrue(Files.isDirectory(root.resolve(JOB_A)));
        assertTrue(Files.exists(root.resolve(JOB_B)));
    }

    @Test
    void freshStartHasNoRecoveryPath() throws Exception {
        Configuration cfg = FlinkRecovery.jobConfiguration();

        assertTrue(FlinkRecovery.enableRetainedCheckpoints(cfg, directory.resolve("fresh")).isEmpty());
        assertTrue(cfg.getOptional(StateRecoveryOptions.SAVEPOINT_PATH).isEmpty());
        assertTrue(Files.isDirectory(directory.resolve("fresh")));
    }

    @Test
    void jobsUseBoundedRestartsAndStableOperatorUids() throws Exception {
        Configuration cfg = FlinkRecovery.jobConfiguration();
        assertEquals("exponential-delay", cfg.get(RestartStrategyOptions.RESTART_STRATEGY));
        assertEquals(FlinkRecovery.MAX_RESTART_ATTEMPTS,
                cfg.get(RestartStrategyOptions.RESTART_STRATEGY_EXPONENTIAL_DELAY_ATTEMPTS));

        var pipeline = new YamlPipelineDefinitionParser().parse(
                "source:\n  type: values\nsink:\n  type: values\npipeline:\n  parallelism: 1\n",
                FlinkRecovery.pipelineConfiguration());
        assertEquals(FlinkRecovery.OPERATOR_UID_PREFIX,
                pipeline.getConfig().get(PipelineOptions.PIPELINE_OPERATOR_UID_PREFIX));
    }

    @Test
    void failureMessageShowsRootCauseAfterRestartsAreExhausted() {
        var root = new IllegalStateException("Unsupported Debezium column type TIME");
        var suppressed = new RuntimeException(
                "Recovery is suppressed by ExponentialDelayRestartBackoffTimeStrategy", root);
        String message = TaskRunnerService.rootCauseMessage(new RuntimeException("Job execution failed.", suppressed));

        assertTrue(message.contains("自动重启上限"), message);
        assertTrue(message.endsWith("IllegalStateException: Unsupported Debezium column type TIME"), message);
        assertEquals("IllegalArgumentException: bad", TaskRunnerService.rootCauseMessage(
                new IllegalArgumentException("bad")));
    }

    @Test
    void incompatiblePositionIsPreservedUntilExplicitReset() throws Exception {
        var store = new PlatformStore(directory.resolve("data").toFile());
        var runner = new TaskRunnerService(store, new DiagnosticService(), directory.resolve("data/checkpoints"));
        var source = store.saveDataSource(config("mysql"));
        var sink = store.saveDataSource(config("mysql"));
        var task = new SyncTaskConfig();
        task.sourceId = source.id;
        task.sinkId = sink.id;
        task.tables = List.of("app.orders");
        store.saveTask(task);
        Path dir = runner.checkpointDirectory(task.id);
        retainPosition(dir, TaskRunnerService.positionFingerprint(task, source, sink));

        task.sinkBatchSize = 5000;
        task.flushIntervalMs = 500;
        task.name = "renamed";
        store.saveTask(task);
        runner.reconcilePosition(task.id);
        assertEquals(1L, runner.getRuntimeStatus(task.id).get("resumeCheckpointId"));

        task.tables = List.of("app.orders", "app.items");
        store.saveTask(task);
        assertEquals(true, runner.getRuntimeStatus(task.id).get("positionResetPending"));
        runner.reconcilePosition(task.id);
        assertTrue(Files.exists(dir));
        assertThrows(IllegalStateException.class, () -> TaskRunnerService.requireCompatiblePosition(
                dir, TaskRunnerService.positionFingerprint(task, source, sink)));

        retainPosition(dir, TaskRunnerService.positionFingerprint(task, source, sink));
        source.host = "other-host";
        store.saveDataSource(source);
        runner.reconcilePosition(task.id);
        assertTrue(Files.exists(dir));
        assertThrows(IllegalStateException.class, () -> TaskRunnerService.requireCompatiblePosition(
                dir, TaskRunnerService.positionFingerprint(task, source, sink)));

        retainPosition(dir, TaskRunnerService.positionFingerprint(task, source, sink));
        runner.discardPosition(task.id);
        assertFalse(Files.exists(dir));
        assertNull(runner.getRuntimeStatus(task.id).get("resumeCheckpointId"));
    }

    @Test
    void fingerprintTracksSourceTablesRoutingTransformAndSink() {
        var source = config("mysql");
        source.id = "src";
        var sink = config("starrocks");
        sink.id = "sink";
        var task = new SyncTaskConfig();
        task.tables = List.of("app.a", "app.b");
        String base = TaskRunnerService.positionFingerprint(task, source, sink);

        task.tables = List.of("app.b", "app.a");
        assertEquals(base, TaskRunnerService.positionFingerprint(task, source, sink));
        task.snapshotChunkSleepMs = 300;
        task.pollIntervalMs = 5000;
        assertEquals(base, TaskRunnerService.positionFingerprint(task, source, sink));

        task.tablePrefix = "ods_";
        assertNotEquals(base, TaskRunnerService.positionFingerprint(task, source, sink));
        task.tablePrefix = "";
        task.rowFilter = "DEL_FLAG <> '1'";
        assertNotEquals(base, TaskRunnerService.positionFingerprint(task, source, sink));
        task.rowFilter = "";
        sink.id = "other-sink";
        assertNotEquals(base, TaskRunnerService.positionFingerprint(task, source, sink));
    }

    @Test
    void checkpointDirectoryRejectsPathTraversal() {
        var runner = new TaskRunnerService(new PlatformStore(directory.resolve("data").toFile()),
                new DiagnosticService(), directory.resolve("data/checkpoints"));
        assertThrows(IllegalArgumentException.class, () -> runner.checkpointDirectory("../evil"));
        assertThrows(IllegalArgumentException.class, () -> runner.checkpointDirectory(".."));
        assertEquals(directory.resolve("data/checkpoints/task-1a2b").toAbsolutePath(),
                runner.checkpointDirectory("task-1a2b"));
    }

    @Test
    void onlyAdminMaySetOrChangeRemoteCluster() {
        var incoming = new SyncTaskConfig();
        incoming.remoteFlinkCluster = "10.0.0.5:8081";
        assertThrows(SecurityException.class,
                () -> TaskRunnerService.authorizeRemoteCluster("OPERATOR", incoming, null));

        var existing = new SyncTaskConfig();
        existing.remoteFlinkCluster = "flink-jm:8081";
        assertThrows(SecurityException.class,
                () -> TaskRunnerService.authorizeRemoteCluster("OPERATOR", incoming, existing));
        incoming.remoteFlinkCluster = "";
        assertThrows(SecurityException.class,
                () -> TaskRunnerService.authorizeRemoteCluster("OPERATOR", incoming, existing));

        incoming.remoteFlinkCluster = " flink-jm:8081 ";
        TaskRunnerService.authorizeRemoteCluster("OPERATOR", incoming, existing);
        assertEquals("flink-jm:8081", incoming.remoteFlinkCluster);

        incoming.remoteFlinkCluster = "evil.example/steal:80";
        assertThrows(IllegalArgumentException.class,
                () -> TaskRunnerService.authorizeRemoteCluster("ADMIN", incoming, null));
        incoming.remoteFlinkCluster = "flink-jm";
        assertThrows(IllegalArgumentException.class,
                () -> TaskRunnerService.authorizeRemoteCluster("ADMIN", incoming, null));
        incoming.remoteFlinkCluster = "flink-jm:70000";
        assertThrows(IllegalArgumentException.class,
                () -> TaskRunnerService.authorizeRemoteCluster("ADMIN", incoming, null));
        incoming.remoteFlinkCluster = "10.0.0.5:8081";
        TaskRunnerService.authorizeRemoteCluster("ADMIN", incoming, existing);
        assertEquals("10.0.0.5", TaskRunnerService.remoteCluster(incoming).host());
        assertEquals(8081, TaskRunnerService.remoteCluster(incoming).port());
    }

    @Test
    void repairPreCheckTreatsRecoveringJobsAsActive() {
        for (String status : List.of("STARTING", "RUNNING", "RESTARTING", "FAILING", "STOPPING")) {
            assertTrue(TaskRunnerService.isActive(status), status);
        }
        for (String status : List.of("STOPPED", "FAILED", "FINISHED")) {
            assertFalse(TaskRunnerService.isActive(status), status);
        }
        assertFalse(TaskRunnerService.isActive(null));
        assertTrue(TaskRunnerService.isActive(TaskRunnerService.platformStatus(
                org.apache.flink.api.common.JobStatus.RECONCILING)));
    }

    private static void retainPosition(Path dir, String fingerprint) throws Exception {
        completeCheckpoint(dir, JOB_A, 1);
        Files.writeString(dir.resolve("position.fingerprint"), fingerprint);
    }

    private static Path completeCheckpoint(Path root, String job, long id) throws Exception {
        Path chk = root.resolve(job).resolve("chk-" + id);
        Files.createDirectories(chk);
        Files.write(chk.resolve("_metadata"), new byte[] {1, 2, 3});
        return chk;
    }

    private static File localFile(String flinkPath) {
        return new File(new org.apache.flink.core.fs.Path(flinkPath).toUri().getPath().replaceFirst("^/(?=[A-Za-z]:)", ""));
    }

    private static DataSourceConfig config(String type) {
        var dataSource = new DataSourceConfig();
        dataSource.type = type;
        dataSource.host = "localhost";
        dataSource.port = 1234;
        dataSource.username = "tester";
        dataSource.password = "secret";
        return dataSource;
    }
}
