package com.dm8.cdc.platform.service;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.dm8.cdc.platform.model.PlatformModels;
import com.dm8.cdc.platform.store.PlatformStore;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** 验证开机/服务重启自动恢复（Auto-Resume）、期望运行态持久化及麒麟 V10 ARM64 脚本格式。 */
class AutoResumeOnBootTest {

    @Test
    void testDesiredRunningPersistsAcrossRestartAndPreservedOnEdit(@TempDir Path tempDir) {
        PlatformStore store = new PlatformStore(tempDir.toFile(), "InitPass@2026");

        PlatformModels.DataSourceConfig src = new PlatformModels.DataSourceConfig();
        src.name = "City DM8";
        src.type = "dameng";
        src.captureEngine = "debezium";
        src.host = "192.0.2.10";
        src.port = 5236;
        src.databaseName = "DAMENG";
        src.username = "SYSDBA";
        src.password = "test-only-db-password";
        src = store.saveDataSource(src);

        PlatformModels.DataSourceConfig sink = new PlatformModels.DataSourceConfig();
        sink.name = "Provincial DM8";
        sink.type = "dameng";
        sink.host = "192.0.2.11";
        sink.port = 5236;
        sink.databaseName = "DAMENG";
        sink.username = "SYSDBA";
        sink.password = "test-only-db-password";
        sink = store.saveDataSource(sink);

        PlatformModels.SyncTaskConfig task = new PlatformModels.SyncTaskConfig();
        task.name = "核心汇聚任务";
        task.sourceId = src.id;
        task.sinkId = sink.id;
        task.tables = List.of("CDC_USER.T_ORDER");
        task.targetDatabase = "PROV_ODS";
        task.autoResumeOnBoot = true;
        task = store.saveTask(task);

        assertFalse(task.desiredRunning);
        store.setTaskDesiredRunning(task.id, true);

        // 模拟前端编辑任务提交（前端 JSON 未携带 desiredRunning），保存后应保留原 desiredRunning=true
        PlatformModels.SyncTaskConfig edit = store.findTask(task.id);
        edit.name = "核心汇聚任务-已编辑";
        edit.desiredRunning = false;
        PlatformModels.SyncTaskConfig saved = store.saveTask(edit);
        assertTrue(saved.desiredRunning);
        assertTrue(saved.autoResumeOnBoot);

        // 模拟进程重启重新加载 store
        PlatformStore reloaded = new PlatformStore(tempDir.toFile(), "InitPass@2026");
        PlatformModels.SyncTaskConfig afterReboot = reloaded.findTask(task.id);
        assertTrue(afterReboot.desiredRunning);
        assertTrue(afterReboot.autoResumeOnBoot);

        // 手动停止后置为 false
        reloaded.setTaskDesiredRunning(task.id, false);
        assertFalse(reloaded.findTask(task.id).desiredRunning);
    }

    @Test
    void testAutoResumeCandidateFilteringAndCheckpointDetection(@TempDir Path tempDir) throws Exception {
        PlatformStore store = new PlatformStore(tempDir.toFile(), "InitPass@2026");
        PlatformModels.DataSourceConfig ds = new PlatformModels.DataSourceConfig();
        ds.name = "DM8";
        ds.type = "dameng";
        ds.captureEngine = "debezium";
        ds.host = "192.0.2.10";
        ds.port = 5236;
        ds.username = "SYSDBA";
        ds.password = "test-only-db-password";
        ds = store.saveDataSource(ds);

        // 1. 符合条件的本地内置任务
        PlatformModels.SyncTaskConfig eligible = newTask(ds.id, "eligible", true, "", "");
        eligible = store.saveTask(eligible);
        store.setTaskDesiredRunning(eligible.id, true);

        // 2. 未开启自恢复开关 -> 排除
        PlatformModels.SyncTaskConfig optOut = newTask(ds.id, "opt-out", false, "", "");
        optOut = store.saveTask(optOut);
        store.setTaskDesiredRunning(optOut.id, true);

        // 3. 已手动停止（desiredRunning=false） -> 排除
        PlatformModels.SyncTaskConfig stopped = newTask(ds.id, "stopped", true, "", "");
        stopped = store.saveTask(stopped);

        // 4. 远程 Flink 集群任务（由集群自身 HA 恢复） -> 排除
        PlatformModels.SyncTaskConfig remote = newTask(ds.id, "remote", true, "192.0.2.10:8081", "");
        remote = store.saveTask(remote);
        store.setTaskDesiredRunning(remote.id, true);

        // 5. 独立 Worker 节点任务 -> 排除
        PlatformModels.SyncTaskConfig worker = newTask(ds.id, "worker", true, "", "worker-01");
        worker = store.saveTask(worker);
        store.setTaskDesiredRunning(worker.id, true);

        Path ckptRoot = tempDir.resolve("checkpoints");
        TaskRunnerService runner = new TaskRunnerService(store, new DiagnosticService(), ckptRoot, null);
        try {
            List<PlatformModels.SyncTaskConfig> candidates = runner.findAutoResumeCandidates();
            assertEquals(1, candidates.size());
            assertEquals(eligible.id, candidates.get(0).id);

            // 检查点探测：无检查点返回 false；写入完整 chk-1/_metadata 后返回 true
            assertFalse(runner.hasRetainedCheckpoint(eligible.id));
            Path meta = ckptRoot.resolve(eligible.id)
                    .resolve("0123456789abcdef0123456789abcdef")
                    .resolve("chk-1")
                    .resolve("_metadata");
            Files.createDirectories(meta.getParent());
            Files.writeString(meta, "ckpt", StandardCharsets.UTF_8);
            assertTrue(runner.hasRetainedCheckpoint(eligible.id));
        } finally {
            runner.shutdownAll();
        }
    }

    @Test
    void testKylinArm64DeployScriptsHavePureLfLineEndings() throws Exception {
        for (String name : List.of("start-kylin.sh", "install-kylin-service.sh", "datasync-pilot.service")) {
            Path p = Path.of("deploy", name);
            assertTrue(Files.exists(p), "Missing deploy script: " + p);
            String content = Files.readString(p, StandardCharsets.UTF_8);
            assertFalse(content.contains("\r"), "Linux/Kylin script must not contain CRLF: " + name);
        }
        String startScript = Files.readString(Path.of("deploy", "start-kylin.sh"), StandardCharsets.UTF_8);
        assertTrue(startScript.contains("aarch64"), "start-kylin.sh should support ARM64 (aarch64)");
        assertTrue(
                startScript.contains("flink-cdc-runtime-3.7.0-2.2.jar"),
                "start-kylin.sh must prioritize flink-cdc-runtime jar");
    }

    private static PlatformModels.SyncTaskConfig newTask(
            String dsId, String name, boolean autoResume, String remote, String worker) {
        PlatformModels.SyncTaskConfig t = new PlatformModels.SyncTaskConfig();
        t.name = name;
        t.sourceId = dsId;
        t.sinkId = dsId;
        t.tables = List.of("CDC_USER.T_ORDER");
        t.targetDatabase = "PROV_ODS";
        t.autoResumeOnBoot = autoResume;
        t.remoteFlinkCluster = remote;
        t.workerNode = worker;
        return t;
    }
}
