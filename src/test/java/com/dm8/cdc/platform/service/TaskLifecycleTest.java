package com.dm8.cdc.platform.service;

import static org.junit.jupiter.api.Assertions.*;

import com.dm8.cdc.platform.model.PlatformModels.DataSourceConfig;
import com.dm8.cdc.platform.model.PlatformModels.SyncTaskConfig;
import com.dm8.cdc.platform.store.PlatformStore;
import java.io.File;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Proxy;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.flink.cdc.cli.parser.YamlPipelineDefinitionParser;
import org.apache.flink.cdc.common.pipeline.PipelineOptions;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.ExternalizedCheckpointRetention;
import org.apache.flink.configuration.RestartStrategyOptions;
import org.apache.flink.configuration.StateRecoveryOptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class TaskLifecycleTest {
    private static final String JOB_A = "0123456789abcdef0123456789abcdef";
    private static final String JOB_B = "fedcba9876543210fedcba9876543210";

    @TempDir
    Path directory;

    @Test
    void startupTargetNamespaceChecksUseOnlyUnfilteredNamespaceQueries() throws Exception {
        var starRocks = namespaceConnection("SHOW DATABASES", List.of("analytics"));
        DiagnosticService.requireTargetNamespaces(starRocks, "starrocks", Set.of("analytics"));
        assertTrue(assertThrows(
                        IllegalStateException.class,
                        () -> DiagnosticService.requireTargetNamespaces(
                                starRocks, "starrocks", Set.of("analytics", "other")))
                .getMessage()
                .endsWith("other"));

        var postgres = namespaceConnection("SELECT schema_name FROM information_schema.schemata", List.of("pgdata"));
        DiagnosticService.requireTargetNamespaces(postgres, "postgres", Set.of("pgdata"));

        var denied = new SQLException("permission denied", "42501");
        var inaccessible = namespaceConnection("SHOW DATABASES", null, denied);
        assertSame(
                denied,
                assertThrows(
                        SQLException.class,
                        () -> DiagnosticService.requireTargetNamespaces(
                                inaccessible, "starrocks", Set.of("analytics"))));
    }

    private static Connection namespaceConnection(String query, List<String> namespaces) {
        return namespaceConnection(query, namespaces, null);
    }

    private static Connection namespaceConnection(String query, List<String> namespaces, SQLException failure) {
        var statement = jdbcProxy(Statement.class, (proxy, method, args) -> {
            if (!"executeQuery".equals(method.getName())) return null;
            assertEquals(query, args[0]);
            if (failure != null) throw failure;
            var names = namespaces.iterator();
            return jdbcProxy(ResultSet.class, (rows, accessor, column) -> switch (accessor.getName()) {
                case "next" -> names.hasNext();
                case "getString" -> names.next();
                default -> null;
            });
        });
        return jdbcProxy(
                Connection.class,
                (proxy, method, args) -> "createStatement".equals(method.getName()) ? statement : null);
    }

    private static <T> T jdbcProxy(Class<T> type, InvocationHandler handler) {
        return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] {type}, handler));
    }

    @Test
    void failedStoreWritesKeepThePublishedAndDurableConfiguration() throws Exception {
        var store = new PlatformStore(directory.toFile(), "FixturePassword@2026");
        var source = store.findDataSource("ds-dm8-default");
        var task = store.findTask("task-dm8-sr-demo");
        var user = store.findUser("admin");
        var originalPasswordHash = user.passwordHash;
        source.host = "changed-host";
        task.name = "changed-task";
        user.passwordHash = "changed-hash";
        Path blocked = Files.createDirectory(directory.resolve("platform-store.json.tmp"));
        // Keep it nonempty so the store cannot remove the directory during error cleanup.
        Files.writeString(blocked.resolve("block"), "fixture");
        assertThrows(IllegalStateException.class, () -> store.saveDataSource(source));
        assertThrows(IllegalStateException.class, () -> store.saveTask(task));
        assertThrows(IllegalStateException.class, () -> store.saveUser(user));
        assertThrows(IllegalStateException.class, () -> store.deleteTask(task.id));
        assertNotEquals(source.host, store.findDataSource(source.id).host);
        assertNotEquals(task.name, store.findTask(task.id).name);
        assertEquals(originalPasswordHash, store.findUser(user.username).passwordHash);
        var reopened = new PlatformStore(directory.toFile(), "FixturePassword@2026");
        assertEquals(store.findDataSource(source.id).host, reopened.findDataSource(source.id).host);
        assertEquals(store.findTask(task.id).name, reopened.findTask(task.id).name);
        assertEquals(originalPasswordHash, reopened.findUser(user.username).passwordHash);
    }

    @Test
    void repairReservationDoesNotBlockOtherEndpointsAndGuardsAliases() throws Exception {
        var store = new PlatformStore(directory.toFile(), "FixturePassword@2026");
        var runner = new TaskRunnerService(store, new DiagnosticService(), directory.resolve("checkpoints"));
        var source = store.findDataSource("ds-dm8-default");
        var target = store.findDataSource("ds-starrocks-default");
        var alias = config("dameng");
        alias.host = source.host;
        alias.port = source.port;
        alias.id = "fixture-alias";
        var unrelated = config("mysql");
        unrelated.host = "unrelated.example";
        unrelated = store.saveDataSource(unrelated);
        var otherTask = new SyncTaskConfig();
        otherTask.sourceId = unrelated.id;
        otherTask.sinkId = unrelated.id;
        otherTask = store.saveTask(otherTask);
        String otherTaskId = otherTask.id;
        var execution = java.util.concurrent.Executors.newSingleThreadExecutor();
        try (var reservation = runner.reserveRepair(source, target)) {
            var check = execution.submit(() -> {
                assertThrows(IllegalStateException.class, () -> runner.startTask("task-dm8-sr-demo"));
                assertThrows(IllegalStateException.class, () -> runner.requireNoRepair(alias));
                var invalid = assertThrows(IllegalArgumentException.class, () -> runner.startTask(otherTaskId));
                assertTrue(invalid.getMessage().contains("请选择")
                        || invalid.getMessage().contains("选择一张"));
                assertEquals("STOPPED", runner.stopTask(otherTaskId).get("status"));
            });
            check.get(5, java.util.concurrent.TimeUnit.SECONDS);
        } finally {
            execution.shutdownNow();
            runner.shutdownAll();
        }
        assertDoesNotThrow(() -> runner.requireNoRepair(alias));
    }

    @Test
    void operatorQueueAndStopPersistIntentAndProtectReferencedEndpoints() throws Exception {
        var store = new PlatformStore(directory.toFile(), "FixturePassword@2026");
        var task = store.findTask("task-dm8-sr-demo");
        task.autoResumeOnBoot = true;
        store.saveTask(task);
        var runner = new TaskRunnerService(store, new DiagnosticService(), directory.resolve("checkpoints"));
        try (var repair = runner.reserveRepair(null, store.findDataSource(task.sinkId))) {
            assertEquals("QUEUED", runner.operatorStart(task.id, true, false).get("status"));
            assertTrue(new PlatformStore(directory.toFile()).findTask(task.id).desiredRunning);
            assertThrows(IllegalStateException.class, () -> runner.requireDataSourceIdle(task.sourceId));
            assertEquals("STOPPED", runner.operatorStop(task.id).get("status"));
            assertFalse(new PlatformStore(directory.toFile()).findTask(task.id).desiredRunning);
            runner.requireDataSourceIdle(task.sourceId);
        } finally {
            runner.shutdownAll();
        }
    }

    @Test
    void concurrentStopWinsAfterAnInFlightOperatorStart() throws Exception {
        var store = new PlatformStore(directory.toFile(), "FixturePassword@2026");
        String id = "task-dm8-sr-demo";
        var launching = new java.util.concurrent.CountDownLatch(1);
        var release = new java.util.concurrent.CountDownLatch(1);
        var runner = new TaskRunnerService(store, new DiagnosticService(), directory.resolve("checkpoints")) {
            @Override
            public synchronized Map<String, Object> requestStart(String taskId) throws Exception {
                launching.countDown();
                assertTrue(release.await(5, java.util.concurrent.TimeUnit.SECONDS));
                return super.queueStart(taskId);
            }
        };
        var pool = java.util.concurrent.Executors.newFixedThreadPool(2);
        try (var repair = runner.reserveRepair(null, store.findDataSource("ds-starrocks-default"))) {
            var start = pool.submit(() -> runner.operatorStart(id, false, false));
            assertTrue(launching.await(5, java.util.concurrent.TimeUnit.SECONDS));
            var stop = pool.submit(() -> runner.operatorStop(id));
            release.countDown();
            assertEquals(
                    "QUEUED",
                    start.get(5, java.util.concurrent.TimeUnit.SECONDS).get("status"));
            assertEquals(
                    "STOPPED",
                    stop.get(5, java.util.concurrent.TimeUnit.SECONDS).get("status"));
            assertFalse(new PlatformStore(directory.toFile()).findTask(id).desiredRunning);
        } finally {
            release.countDown();
            pool.shutdownNow();
            runner.shutdownAll();
        }
    }

    @Test
    void timelineDistinguishesActiveCaptureCheckpointStallFromIdleSourceAndTargetDelay() {
        long now = 2_000_000;
        var task = new TaskRunnerService.RunningTask("task-fixture");
        task.status = "RUNNING";
        task.startedAt = 1;
        var phase = new com.dm8.cdc.connector.debezium.CaptureProgress.Status(
                com.dm8.cdc.connector.debezium.CaptureProgress.Phase.STREAMING, null);
        task.captureActivity = new com.dm8.cdc.connector.debezium.CaptureProgress.Activity(now, null, 0, 0, 0);
        assertEquals(
                "CHECKPOINT_STALLED",
                TaskRunnerService.timeline(task, Map.of(), phase, true, now).get("state"));
        assertEquals(
                "OBSERVING",
                TaskRunnerService.timeline(task, Map.of(), phase, false, now).get("state"));
        task.starRocksRun = "fixture";
        assertEquals(
                "SINK_COMMIT_DELAY",
                TaskRunnerService.timeline(task, Map.of(), phase, true, now).get("state"));
        task.starRocksRun = null;
        task.captureActivity = new com.dm8.cdc.connector.debezium.CaptureProgress.Activity(1, 12L, now, 0, 0);
        assertEquals(
                "SOURCE_IDLE",
                TaskRunnerService.timeline(task, Map.of(), phase, true, now).get("state"));
    }

    @Test
    void preflightDistinguishesFullRestoreAndIncompatiblePosition() throws Exception {
        var store = new PlatformStore(directory.toFile(), "FixturePassword@2026");
        var diagnostic = new DiagnosticService() {
            @Override
            public DiagnosticReport checkDataSource(DataSourceConfig ds) {
                var report = new DiagnosticReport();
                report.ok = true;
                report.cdcReady = true;
                return report;
            }

            @Override
            RestoreSlotStatus restoreSlotStatus(DataSourceConfig ds, String type, String slot) {
                assertEquals("dbz_kb_task_dm8_sr_demo", slot);
                return RestoreSlotStatus.MISSING;
            }
        };
        var runner = new TaskRunnerService(store, diagnostic, directory.resolve("checkpoints"));
        var task = store.findTask("task-dm8-sr-demo");
        try {
            assertEquals("FULL", runner.startPreflight(task.id).mode());
            var src = store.findDataSource(task.sourceId);
            var sink = store.findDataSource(task.sinkId);
            retainPosition(runner.checkpointDirectory(task.id), TaskRunnerService.positionFingerprint(task, src, sink));
            var restored = runner.startPreflight(task.id);
            assertEquals("RESUME", restored.mode());
            assertEquals(1L, restored.checkpointId());
            assertEquals("READY", restored.sourceReadiness());
            src.type = "kingbase";
            store.saveDataSource(src);
            retainPosition(runner.checkpointDirectory(task.id), TaskRunnerService.positionFingerprint(task, src, sink));
            var missingSlot = runner.startPreflight(task.id);
            assertEquals("CHECK_REQUIRED", missingSlot.sourceReadiness());
            assertTrue(missingSlot.message().contains("未找到任务复制槽"));
            task.tablePrefix = "changed_";
            store.saveTask(task);
            assertTrue(runner.startPreflight(task.id).blocked());
        } finally {
            runner.shutdownAll();
        }
    }

    @Test
    void initialQueueLetsIndependentEndpointsProceedAndReleasesOnStreaming() throws Exception {
        var store = new PlatformStore(directory.toFile(), "FixturePassword@2026");
        var statuses = new java.util.HashMap<String, java.util.Map<String, Object>>();
        var runner = new TaskRunnerService(store, new DiagnosticService(), directory.resolve("checkpoints")) {
            @Override
            public synchronized java.util.Map<String, Object> startTask(String id) {
                var status = java.util.Map.<String, Object>of("status", "RUNNING", "capturePhase", "SNAPSHOTTING");
                statuses.put(id, status);
                return status;
            }

            @Override
            public java.util.Map<String, Object> getRuntimeStatus(String id) {
                return statuses.containsKey(id) ? statuses.get(id) : super.getRuntimeStatus(id);
            }
        };
        var a = config("mysql");
        a.host = "source-a";
        var b = config("mysql");
        b.host = "source-b";
        var c = config("mysql");
        c.host = "source-c";
        var target = config("mysql");
        target.host = "target-a";
        String sourceA = store.saveDataSource(a).id;
        String sourceB = store.saveDataSource(b).id;
        String sourceC = store.saveDataSource(c).id;
        String sink = store.saveDataSource(target).id;
        String first = queueFixture(store, sourceA, sink);
        String second = queueFixture(store, sourceA, sink);
        String unrelated = queueFixture(store, sourceB, sink);
        String cancelled = queueFixture(store, sourceA, sink);
        String targetLimited = queueFixture(store, sourceC, sink);
        try {
            assertEquals("RUNNING", runner.requestStart(first).get("status"));
            var limited = runner.requestStart(second);
            assertEquals("QUEUED", limited.get("status"));
            assertEquals("SNAPSHOT_CAPACITY", limited.get("queueReason"));
            assertEquals("QUEUED", runner.queueStart(unrelated).get("status"));
            assertEquals("QUEUED", runner.requestStart(cancelled).get("status"));
            assertEquals("STOPPED", runner.stopTask(cancelled).get("status"));
            runner.drainStarts();
            assertEquals("QUEUED", runner.getRuntimeStatus(second).get("status"));
            assertEquals("RUNNING", runner.getRuntimeStatus(unrelated).get("status"));
            statuses.put(first, java.util.Map.of("status", "RUNNING", "capturePhase", "STREAMING"));
            runner.drainStarts();
            assertEquals("RUNNING", runner.getRuntimeStatus(second).get("status"));
            assertEquals("STREAMING", runner.getRuntimeStatus(first).get("capturePhase"));
            assertEquals("QUEUED", runner.requestStart(targetLimited).get("status"));
            statuses.put(unrelated, java.util.Map.of("status", "RUNNING"));
            runner.confirmInitialComplete(unrelated);
            runner.drainStarts();
            assertEquals("RUNNING", runner.getRuntimeStatus(targetLimited).get("status"));
            assertFalse(statuses.containsKey(cancelled));
        } finally {
            runner.shutdownAll();
        }
    }

    @Test
    void targetConflictsFindCaseAndCrossDataSourceAliasesAndAllowExplicitRoutes() {
        var store = new PlatformStore(directory.toFile(), "FixturePassword@2026");
        var original = config("mysql");
        original.host = "target.fixture";
        var alias = config("mysql");
        alias.host = "TARGET.fixture";
        var firstTarget = store.saveDataSource(original);
        var aliasTarget = store.saveDataSource(alias);
        var first = new SyncTaskConfig();
        first.sourceId = "ds-dm8-default";
        first.sinkId = firstTarget.id;
        first.targetDatabase = "warehouse";
        first.tables = List.of("app.orders");
        store.saveTask(first);
        var proposed = new SyncTaskConfig();
        proposed.sourceId = first.sourceId;
        proposed.sinkId = aliasTarget.id;
        proposed.targetDatabase = "WAREHOUSE";
        proposed.tables = List.of("other.Orders");
        assertEquals(
                "SHARED_TARGET",
                TargetRouteConflicts.check(store, proposed).get(0).kind());
        assertThrows(IllegalArgumentException.class, () -> TargetRouteConflicts.requireSafe(store, proposed));
        proposed.allowSharedTarget = true;
        assertDoesNotThrow(() -> TargetRouteConflicts.requireSafe(store, proposed));
        proposed.tables = List.of("other.Orders", "archive.orders");
        assertThrows(IllegalArgumentException.class, () -> TargetRouteConflicts.requireSafe(store, proposed));
        proposed.customMappings =
                java.util.Map.of("other.Orders", "warehouse.orders", "archive.orders", "warehouse.orders");
        assertDoesNotThrow(() -> TargetRouteConflicts.requireSafe(store, proposed));
    }

    private static String queueFixture(PlatformStore store, String source, String sink) {
        var task = new SyncTaskConfig();
        task.sourceId = source;
        task.sinkId = sink;
        task.tables = List.of("app.orders");
        return store.saveTask(task).id;
    }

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
        assertEquals(
                ExternalizedCheckpointRetention.RETAIN_ON_CANCELLATION,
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

        assertTrue(FlinkRecovery.enableRetainedCheckpoints(cfg, directory.resolve("fresh"))
                .isEmpty());
        assertTrue(cfg.getOptional(StateRecoveryOptions.SAVEPOINT_PATH).isEmpty());
        assertTrue(Files.isDirectory(directory.resolve("fresh")));
    }

    @Test
    void jobsUseBoundedRestartsAndStableOperatorUids() throws Exception {
        Configuration cfg = FlinkRecovery.jobConfiguration();
        assertEquals("exponential-delay", cfg.get(RestartStrategyOptions.RESTART_STRATEGY));
        assertEquals(
                FlinkRecovery.MAX_RESTART_ATTEMPTS,
                cfg.get(RestartStrategyOptions.RESTART_STRATEGY_EXPONENTIAL_DELAY_ATTEMPTS));

        var pipeline = new YamlPipelineDefinitionParser()
                .parse(
                        "source:\n  type: values\nsink:\n  type: values\npipeline:\n  parallelism: 1\n",
                        FlinkRecovery.pipelineConfiguration());
        assertEquals(
                FlinkRecovery.OPERATOR_UID_PREFIX,
                pipeline.getConfig().get(PipelineOptions.PIPELINE_OPERATOR_UID_PREFIX));
    }

    @Test
    void failureMessageShowsRootCauseAfterRestartsAreExhausted() {
        var root = new IllegalStateException("Unsupported Debezium column type TIME");
        var suppressed =
                new RuntimeException("Recovery is suppressed by ExponentialDelayRestartBackoffTimeStrategy", root);
        String message = TaskRunnerService.rootCauseMessage(new RuntimeException("Job execution failed.", suppressed));

        assertTrue(message.contains("自动重启上限"), message);
        assertTrue(message.endsWith("IllegalStateException: Unsupported Debezium column type TIME"), message);
        assertEquals(
                "IllegalArgumentException: bad",
                TaskRunnerService.rootCauseMessage(new IllegalArgumentException("bad")));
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
        assertThrows(
                IllegalStateException.class,
                () -> TaskRunnerService.requireCompatiblePosition(
                        dir, TaskRunnerService.positionFingerprint(task, source, sink)));

        retainPosition(dir, TaskRunnerService.positionFingerprint(task, source, sink));
        source.host = "other-host";
        store.saveDataSource(source);
        runner.reconcilePosition(task.id);
        assertTrue(Files.exists(dir));
        assertThrows(
                IllegalStateException.class,
                () -> TaskRunnerService.requireCompatiblePosition(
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
        var runner = new TaskRunnerService(
                new PlatformStore(directory.resolve("data").toFile()),
                new DiagnosticService(),
                directory.resolve("data/checkpoints"));
        assertThrows(IllegalArgumentException.class, () -> runner.checkpointDirectory("../evil"));
        assertThrows(IllegalArgumentException.class, () -> runner.checkpointDirectory(".."));
        assertEquals(
                directory.resolve("data/checkpoints/task-1a2b").toAbsolutePath(),
                runner.checkpointDirectory("task-1a2b"));
    }

    @Test
    void onlyAdminMaySetOrChangeRemoteCluster() {
        var incoming = new SyncTaskConfig();
        incoming.remoteFlinkCluster = "10.0.0.5:8081";
        assertThrows(
                SecurityException.class, () -> TaskRunnerService.authorizeRemoteCluster("OPERATOR", incoming, null));

        var existing = new SyncTaskConfig();
        existing.remoteFlinkCluster = "flink-jm:8081";
        assertThrows(
                SecurityException.class,
                () -> TaskRunnerService.authorizeRemoteCluster("OPERATOR", incoming, existing));
        incoming.remoteFlinkCluster = "";
        assertThrows(
                SecurityException.class,
                () -> TaskRunnerService.authorizeRemoteCluster("OPERATOR", incoming, existing));

        incoming.remoteFlinkCluster = " flink-jm:8081 ";
        TaskRunnerService.authorizeRemoteCluster("OPERATOR", incoming, existing);
        assertEquals("flink-jm:8081", incoming.remoteFlinkCluster);

        incoming.remoteFlinkCluster = "evil.example/steal:80";
        assertThrows(
                IllegalArgumentException.class,
                () -> TaskRunnerService.authorizeRemoteCluster("ADMIN", incoming, null));
        incoming.remoteFlinkCluster = "flink-jm";
        assertThrows(
                IllegalArgumentException.class,
                () -> TaskRunnerService.authorizeRemoteCluster("ADMIN", incoming, null));
        incoming.remoteFlinkCluster = "flink-jm:70000";
        assertThrows(
                IllegalArgumentException.class,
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
        assertTrue(TaskRunnerService.isActive(
                TaskRunnerService.platformStatus(org.apache.flink.api.common.JobStatus.RECONCILING)));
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
        return new File(
                new org.apache.flink.core.fs.Path(flinkPath).toUri().getPath().replaceFirst("^/(?=[A-Za-z]:)", ""));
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
