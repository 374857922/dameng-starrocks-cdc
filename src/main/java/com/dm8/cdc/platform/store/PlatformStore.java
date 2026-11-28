package com.dm8.cdc.platform.store;

import com.dm8.cdc.platform.model.PlatformModels;
import com.dm8.cdc.platform.service.AuthService;
import com.dm8.cdc.platform.service.CryptoUtils;
import com.dm8.cdc.platform.service.DiagnosticService;
import com.dm8.cdc.platform.service.PipelineYamlBuilder;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * 平台本地配置持久化存储（线程安全 JSON 文件存储，默认路径 {@code data/platform-store.json}）。
 *
 * <p>运维说明：
 * <ul>
 *   <li>首次启动时若数据文件不存在，自动初始化默认管理员账号（{@code admin / Admin@2026}）与预置数据源/示例任务。
 *   <li>写入采用「先写 {@code .tmp} 临时文件再原子替换」策略，防止进程异常退出导致配置文件损坏。
 *   <li>更新数据源时若前端提交脱敏占位符 {@code ******}，自动保留原存储密码，避免误覆盖。
 *   <li>跨节点迁移请使用版本化脱敏配置导入导出。
 * </ul>
 */
public class PlatformStore {

    private static final Logger LOG = LoggerFactory.getLogger(PlatformStore.class);

    private final File storeFile;
    private final CryptoUtils crypto;
    private final ObjectMapper mapper;
    private PlatformModels.PlatformState state;

    public PlatformStore(File dataDir) {
        if (!dataDir.exists() && !dataDir.mkdirs()) {
            throw new IllegalStateException("Cannot create data directory: " + dataDir);
        }
        this.storeFile = new File(dataDir, "platform-store.json");
        this.crypto = new CryptoUtils(dataDir);
        this.mapper = new ObjectMapper()
                .enable(SerializationFeature.INDENT_OUTPUT)
                .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);
        loadOrInitialize();
    }

    private synchronized void loadOrInitialize() {
        if (storeFile.exists()) {
            try {
                this.state = mapper.readValue(storeFile, PlatformModels.PlatformState.class);
                if (this.state.users == null)
                    this.state.users = new ArrayList<>();
                if (this.state.dataSources == null)
                    this.state.dataSources = new ArrayList<>();
                if (this.state.tasks == null)
                    this.state.tasks = new ArrayList<>();
                boolean migrated = false;
                for (PlatformModels.DataSourceConfig ds : this.state.dataSources) {
                    if (ds.password != null && !ds.password.isEmpty()) {
                        if (CryptoUtils.isEncrypted(ds.password)) {
                            ds.password = crypto.decrypt(ds.password);
                        } else {
                            migrated = true;
                        }
                    }
                }
                for (PlatformModels.SyncTaskConfig t : this.state.tasks) {
                    PlatformModels.DataSourceConfig src = findDataSource(t.sourceId);
                    PlatformModels.DataSourceConfig sink = findDataSource(t.sinkId);
                    if (src != null && sink != null && t.tables != null && !t.tables.isEmpty()) {
                        boolean tiDbHandoff = "tidb".equalsIgnoreCase(src.type) && !"tidb-cdc".equals(src.captureEngine);
                        try {
                            String masked = tiDbHandoff ? null : PipelineYamlBuilder.buildYaml(src, sink, t, true);
                            if (!java.util.Objects.equals(masked, t.generatedYaml)) {
                                t.generatedYaml = masked;
                                migrated = true;
                            }
                        } catch (IllegalArgumentException e) {
                            // Deprecated or invalid configurations must not block the console; starting
                            // the task reports the same error to the operator.
                            LOG.warn("Task {} keeps its stored YAML: {}", t.id, e.getMessage());
                        }
                    }
                }
                ensureDefaultAdmin();
                if (migrated) {
                    persist();
                }
                return;
            } catch (IOException e) {
                LOG.warn("Failed to read existing store file, initializing defaults: {}", e.getMessage());
            }
        }
        this.state = new PlatformModels.PlatformState();
        ensureDefaultAdmin();
        seedDefaultDataSourcesAndSampleTask();
        persist();
    }

    private void ensureDefaultAdmin() {
        boolean hasAdmin = state.users.stream().anyMatch(u -> "admin".equalsIgnoreCase(u.username));
        if (!hasAdmin) {
            PlatformModels.UserAccount admin = new PlatformModels.UserAccount();
            admin.username = "admin";
            admin.displayName = "系统管理员";
            admin.role = "ADMIN";
            admin.salt = AuthService.generateSalt();
            admin.passwordHash = AuthService.hashPassword("Admin@2026", admin.salt);
            admin.createdAt = System.currentTimeMillis();
            state.users.add(admin);
        }
    }

    private void seedDefaultDataSourcesAndSampleTask() {
        long now = System.currentTimeMillis();

        PlatformModels.DataSourceConfig dm = new PlatformModels.DataSourceConfig();
        dm.id = "ds-dm8-default";
        dm.name = "达梦8生产测试库 (127.0.0.1)";
        dm.type = "dameng";
        dm.host = "127.0.0.1";
        dm.port = 5236;
        dm.captureEngine = "debezium";
        dm.databaseName = "DAMENG";
        dm.username = "SYSDBA";
        dm.password = "CHANGE_ME";
        dm.description = "预置达梦 8 源数据库，已开启 ARCH_MODE 与 RLOG_APPEND_LOGIC=2";
        dm.updatedAt = now;
        state.dataSources.add(dm);

        PlatformModels.DataSourceConfig sr = new PlatformModels.DataSourceConfig();
        sr.id = "ds-starrocks-default";
        sr.name = "StarRocks 实时数仓 (127.0.0.1)";
        sr.type = "starrocks";
        sr.host = "127.0.0.1";
        sr.port = 9030;
        sr.loadUrl = "127.0.0.1:8040";
        sr.username = "root";
        sr.password = "CHANGE_ME";
        sr.description = "预置 StarRocks 目标集群（直连 BE 8040 避免 127.0.0.1 跳转问题）";
        sr.updatedAt = now;
        state.dataSources.add(sr);

        PlatformModels.SyncTaskConfig sample = new PlatformModels.SyncTaskConfig();
        sample.id = "task-dm8-sr-demo";
        sample.name = "达梦8订单与字典表实时同步至 StarRocks";
        sample.sourceId = dm.id;
        sample.sinkId = sr.id;
        sample.tables = new ArrayList<>(List.of("CDC_USER.DM_PROD_ORDER", "CDC_USER.T_CODE_VALUE"));
        sample.targetDatabase = "ods_test";
        sample.tablePrefix = "dm8_";
        sample.lowerCaseTableName = true;
        sample.startupMode = "initial";
        sample.pollIntervalMs = 1000L;
        sample.schemaChangeEnabled = true;
        sample.parallelism = 1;
        sample.replicationNum = 1;
        sample.flushIntervalMs = 2000L;
        sample.createdAt = now;
        sample.updatedAt = now;
        sample.generatedYaml = PipelineYamlBuilder.buildYaml(dm, sr, sample, true);
        state.tasks.add(sample);
    }

    private void persist() {
        persist(false);
    }

    private void persist(boolean atomicImport) {
        // 落盘前对副本中的数据源密码执行 AES-256-GCM 加密，内存中保持明文供运行时连接
        PlatformModels.PlatformState toSave = new PlatformModels.PlatformState();
        toSave.users = this.state.users;
        toSave.tasks = this.state.tasks;
        toSave.dataSources = new ArrayList<>(this.state.dataSources.size());
        for (PlatformModels.DataSourceConfig ds : this.state.dataSources) {
            PlatformModels.DataSourceConfig copy = new PlatformModels.DataSourceConfig();
            copy.id = ds.id;
            copy.name = ds.name;
            copy.type = ds.type;
            copy.captureEngine = ds.captureEngine;
            copy.host = ds.host;
            copy.port = ds.port;
            copy.loadUrl = ds.loadUrl;
            copy.uri = ds.uri;
            copy.databaseName = ds.databaseName;
            copy.username = ds.username;
            copy.password = crypto.encrypt(ds.password);
            copy.description = ds.description;
            copy.updatedAt = ds.updatedAt;
            toSave.dataSources.add(copy);
        }
        try {
            File tmp = new File(storeFile.getParentFile(), storeFile.getName() + ".tmp");
            mapper.writeValue(tmp, toSave);
            Files.move(
                    tmp.toPath(),
                    storeFile.toPath(),
                    StandardCopyOption.REPLACE_EXISTING,
                    StandardCopyOption.ATOMIC_MOVE);
        } catch (IOException e) {
            if (atomicImport) {
                throw new IllegalStateException("无法原子保存导入配置", e);
            }
            try {
                mapper.writeValue(storeFile, toSave);
            } catch (IOException fallback) {
                LOG.error("Failed to persist platform store", fallback);
            }
        }
    }

    public record ConfigBackup(int version, List<PlatformModels.DataSourceConfig> dataSources,
            List<PlatformModels.SyncTaskConfig> tasks) {}

    public synchronized ConfigBackup exportConfig() {
        var sources = new ArrayList<PlatformModels.DataSourceConfig>();
        for (var source : state.dataSources) {
            var copy = mapper.convertValue(source, PlatformModels.DataSourceConfig.class);
            copy.password = null;
            sources.add(copy);
        }
        var tasks = new ArrayList<PlatformModels.SyncTaskConfig>();
        for (var task : state.tasks) {
            var copy = mapper.convertValue(task, PlatformModels.SyncTaskConfig.class);
            copy.generatedYaml = null;
            copy.tiDbHandoff = null;
            tasks.add(copy);
        }
        return new ConfigBackup(1, sources, tasks);
    }

    public synchronized Map<String, Integer> importConfig(ConfigBackup backup) {
        if (backup == null || backup.version() != 1 || backup.dataSources() == null || backup.tasks() == null) {
            throw new IllegalArgumentException("不支持的配置备份格式");
        }
        var ids = new LinkedHashMap<String, PlatformModels.DataSourceConfig>();
        var importedTasks = new ArrayList<PlatformModels.SyncTaskConfig>();
        var taskIds = new HashSet<String>();
        long now = System.currentTimeMillis();
        for (var source : backup.dataSources()) {
            if (source == null || source.id == null || source.id.isBlank() || ids.containsKey(source.id)) {
                throw new IllegalArgumentException("数据源 ID 缺失或重复");
            }
            DiagnosticService.validateDataSourceConfig(source);
            String oldId = source.id;
            source.id = "ds-" + UUID.randomUUID();
            source.password = "";
            source.updatedAt = now;
            ids.put(oldId, source);
        }
        for (var task : backup.tasks()) {
            if (task == null || task.id == null || task.id.isBlank() || !taskIds.add(task.id)
                    || !ids.containsKey(task.sourceId) || !ids.containsKey(task.sinkId)) {
                throw new IllegalArgumentException("任务 ID 或数据源引用无效");
            }
            var source = ids.get(task.sourceId);
            var sink = ids.get(task.sinkId);
            task.id = "task-" + UUID.randomUUID();
            task.sourceId = source.id;
            task.sinkId = sink.id;
            task.createdAt = now;
            task.updatedAt = now;
            task.tiDbHandoff = null;
            task.generatedYaml = "tidb".equalsIgnoreCase(source.type) ? null
                    : PipelineYamlBuilder.buildYaml(source, sink, task, true);
            importedTasks.add(task);
        }
        var previous = state;
        var next = new PlatformModels.PlatformState();
        next.users = previous.users;
        next.dataSources.addAll(previous.dataSources);
        next.dataSources.addAll(ids.values());
        next.tasks.addAll(previous.tasks);
        next.tasks.addAll(importedTasks);
        state = next;
        try {
            persist(true);
        } catch (RuntimeException e) {
            state = previous;
            throw e;
        }
        return Map.of("dataSources", ids.size(), "tasks", importedTasks.size());
    }

    // ---- Users ----

    public synchronized PlatformModels.UserAccount findUser(String username) {
        return state.users.stream()
                .filter(u -> u.username.equalsIgnoreCase(username))
                .findFirst()
                .orElse(null);
    }

    public synchronized List<PlatformModels.UserAccount> listUsers() {
        return new ArrayList<>(state.users);
    }

    public synchronized void saveUser(PlatformModels.UserAccount user) {
        state.users.removeIf(u -> u.username.equalsIgnoreCase(user.username));
        state.users.add(user);
        persist();
    }

    public synchronized boolean deleteUser(String username) {
        boolean removed = state.users.removeIf(u -> u.username.equalsIgnoreCase(username));
        if (removed)
            persist();
        return removed;
    }

    // ---- DataSources ----

    public synchronized List<PlatformModels.DataSourceConfig> listDataSources() {
        return new ArrayList<>(state.dataSources);
    }

    public synchronized PlatformModels.DataSourceConfig findDataSource(String id) {
        return state.dataSources.stream()
                .filter(ds -> ds.id.equals(id))
                .findFirst()
                .orElse(null);
    }

    public synchronized PlatformModels.DataSourceConfig saveDataSource(
            PlatformModels.DataSourceConfig ds) {
        if (ds.id == null || ds.id.isBlank()) {
            ds.id = "ds-" + UUID.randomUUID().toString().substring(0, 8);
        }
        // Preserve existing password if UI submits masked placeholder
        PlatformModels.DataSourceConfig existing = findDataSource(ds.id);
        if (existing != null && (ds.password == null || ds.password.isEmpty() || "******".equals(ds.password))) {
            ds.password = existing.password;
        }
        ds.updatedAt = System.currentTimeMillis();
        state.dataSources.removeIf(x -> x.id.equals(ds.id));
        state.dataSources.add(ds);
        invalidateTiDbHandoffs(ds.id);
        persist();
        return ds;
    }

    public synchronized boolean deleteDataSource(String id) {
        boolean removed = state.dataSources.removeIf(x -> x.id.equals(id));
        if (removed) {
            invalidateTiDbHandoffs(id);
            persist();
        }
        return removed;
    }

    private void invalidateTiDbHandoffs(String dataSourceId) {
        for (var task : state.tasks) {
            var handoff = task.tiDbHandoff;
            if (handoff != null && (dataSourceId.equals(task.sourceId) || dataSourceId.equals(task.sinkId)
                    || dataSourceId.equals(handoff.kafkaDataSourceId()))) {
                task.tiDbHandoff = null;
                task.generatedYaml = null;
            }
        }
    }

    // ---- Tasks ----

    public synchronized List<PlatformModels.SyncTaskConfig> listTasks() {
        return new ArrayList<>(state.tasks);
    }

    public synchronized PlatformModels.SyncTaskConfig findTask(String id) {
        return state.tasks.stream().filter(t -> t.id.equals(id)).findFirst().orElse(null);
    }

    public synchronized PlatformModels.SyncTaskConfig saveTiDbHandoff(
            PlatformModels.SyncTaskConfig expected, com.dm8.cdc.tidb.TiDbHandoff.State previous,
            com.dm8.cdc.tidb.TiDbHandoff.State handoff,
            PlatformModels.DataSourceConfig source, PlatformModels.DataSourceConfig sink,
            PlatformModels.DataSourceConfig kafka) {
        var current = findTask(expected.id);
        if (current != expected || current.tiDbHandoff != previous
                || findDataSource(current.sourceId) != source || findDataSource(current.sinkId) != sink
                || findDataSource(handoff.kafkaDataSourceId()) != kafka) {
            throw new IllegalStateException("任务已变更，请刷新后重试");
        }
        if (state.tasks.stream().anyMatch(task -> task != current && task.tiDbHandoff != null
                && task.tiDbHandoff.clusterId().equals(handoff.clusterId())
                && task.tiDbHandoff.topicId().equals(handoff.topicId()))) {
            throw new IllegalArgumentException("该 Topic 已用于其他 TiDB 交接任务");
        }
        current.tiDbHandoff = handoff;
        try {
            persist(true);
        } catch (IllegalStateException e) {
            current.tiDbHandoff = previous;
            throw new IllegalStateException("无法保存 TiDB 全量交接状态", e);
        }
        return current;
    }

    public synchronized PlatformModels.SyncTaskConfig saveTask(PlatformModels.SyncTaskConfig task) {
        long now = System.currentTimeMillis();
        if (task.id == null || task.id.isBlank()) {
            task.id = "task-" + UUID.randomUUID().toString().substring(0, 8);
            task.createdAt = now;
        } else {
            PlatformModels.SyncTaskConfig existing = findTask(task.id);
            task.createdAt = existing != null ? existing.createdAt : now;
        }
        task.updatedAt = now;
        task.tiDbHandoff = null;

        PlatformModels.DataSourceConfig src = findDataSource(task.sourceId);
        PlatformModels.DataSourceConfig sink = findDataSource(task.sinkId);
        if (src != null && sink != null && task.tables != null && !task.tables.isEmpty()) {
            task.generatedYaml = "tidb".equalsIgnoreCase(src.type) ? null
                    : PipelineYamlBuilder.buildYaml(src, sink, task, true);
        }
        state.tasks.removeIf(x -> x.id.equals(task.id));
        state.tasks.add(task);
        persist();
        return task;
    }

    public synchronized boolean deleteTask(String id) {
        boolean removed = state.tasks.removeIf(x -> x.id.equals(id));
        if (removed)
            persist();
        return removed;
    }
}
