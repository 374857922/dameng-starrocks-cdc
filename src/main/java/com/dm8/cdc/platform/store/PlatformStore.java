package com.dm8.cdc.platform.store;

import com.dm8.cdc.platform.model.PlatformModels;
import com.dm8.cdc.platform.service.AuthService;
import com.dm8.cdc.platform.service.ConnectorTypes;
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
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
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
 *   <li>首次启动时若数据文件不存在，自动初始化默认管理员账号（通过 CDC_ADMIN_INITIAL_PASSWORD 初始化）与预置数据源/示例任务。
 *   <li>写入采用「先写并同步 {@code .tmp} 临时文件再原子替换」策略；文件系统不支持原子改名或写入失败时报错，绝不退化为直接覆盖。
 *   <li>数据文件存在但无法解析时拒绝启动且不修改该文件，避免以默认配置覆盖全部数据源、任务与用户。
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
    private final String bootstrapPassword;

    public PlatformStore(File dataDir) {
        this(dataDir, System.getenv("CDC_ADMIN_INITIAL_PASSWORD"));
    }

    /** Explicit bootstrap input for embedding and tests; existing administrators are not reset. */
    public PlatformStore(File dataDir, String bootstrapPassword) {
        this.bootstrapPassword = bootstrapPassword;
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
        if (!storeFile.exists()) {
            this.state = new PlatformModels.PlatformState();
            ensureDefaultAdmin();
            seedDefaultDataSourcesAndSampleTask();
            persist();
            return;
        }
        PlatformModels.PlatformState loaded;
        try {
            loaded = mapper.readValue(storeFile, PlatformModels.PlatformState.class);
        } catch (IOException e) {
            throw unreadableStore(e.getMessage(), e);
        }
        if (loaded == null) {
            throw unreadableStore("文件内容为 null", null);
        }
        this.state = loaded;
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
                boolean tiDbHandoff = ConnectorTypes.isTiDbHandoffSource(src);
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
        migrated |= ensureDefaultAdmin();
        if (migrated) {
            persist();
        }
    }

    /** Never fall back to defaults: persisting them would overwrite every data source, task and user. */
    private IllegalStateException unreadableStore(String reason, Exception cause) {
        return new IllegalStateException("平台配置文件无法解析，已拒绝启动且未修改该文件: " + storeFile.getAbsolutePath()
                + "（原因: " + reason + "；请从备份恢复该文件后重启）", cause);
    }

    private boolean ensureDefaultAdmin() {
        boolean hasAdmin = state.users.stream().anyMatch(u -> "admin".equalsIgnoreCase(u.username));
        if (!hasAdmin) {
            if (bootstrapPassword == null || bootstrapPassword.isBlank() || bootstrapPassword.length() < 12
                    || "Admin@2026".equals(bootstrapPassword)) {
                throw new IllegalStateException("首次初始化管理员必须设置 CDC_ADMIN_INITIAL_PASSWORD（至少 12 位，禁止旧默认密码）");
            }
            PlatformModels.UserAccount admin = new PlatformModels.UserAccount();
            admin.username = "admin";
            admin.displayName = "系统管理员";
            admin.role = "ADMIN";
            admin.salt = AuthService.generateSalt();
            admin.passwordHash = AuthService.hashPassword(bootstrapPassword, admin.salt);
            admin.createdAt = System.currentTimeMillis();
            state.users.add(admin);
            return true;
        }
        return false;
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

    /**
     * Writes the whole state to a synced temp file and atomically replaces the store file. Any failure — including
     * a file system without atomic rename — leaves the previous file intact and is reported to the caller.
     */
    private void persist() {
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
            copy.serverTimeZone = ds.serverTimeZone;
            copy.jdbcParameters = ds.jdbcParameters == null ? Map.of() : Map.copyOf(ds.jdbcParameters);
            copy.username = ds.username;
            copy.password = crypto.encrypt(ds.password);
            copy.description = ds.description;
            copy.updatedAt = ds.updatedAt;
            toSave.dataSources.add(copy);
        }
        Path tmp = new File(storeFile.getParentFile(), storeFile.getName() + ".tmp").toPath();
        try {
            ByteBuffer json = ByteBuffer.wrap(mapper.writeValueAsBytes(toSave));
            try (FileChannel channel = FileChannel.open(tmp, StandardOpenOption.CREATE,
                    StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE)) {
                while (json.hasRemaining()) {
                    channel.write(json);
                }
                channel.force(true);
            }
            Files.move(tmp, storeFile.toPath(), StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        } catch (IOException e) {
            try {
                Files.deleteIfExists(tmp);
            } catch (IOException cleanup) {
                e.addSuppressed(cleanup);
            }
            LOG.error("Failed to persist platform store {}", storeFile, e);
            throw new IllegalStateException("无法原子保存平台配置文件 " + storeFile.getName() + "：" + e.getMessage(), e);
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

    /**
     * Imports a backup as new data sources and tasks. DM sources on the deprecated LogMiner capture are kept
     * (connection settings still validated) and their tasks get no YAML, exactly as when they are loaded; starting
     * such a task reports the deprecation. {@code deprecatedDataSources} counts them.
     */
    public synchronized Map<String, Integer> importConfig(ConfigBackup backup) {
        return importConfig(backup, false);
    }

    public record ImportItem(String name, String type, boolean duplicateName, boolean needsPassword,
                             boolean needsVendorPlugin) {}
    public record ImportPreview(List<ImportItem> dataSources, List<ImportItem> tasks) {}

    public synchronized ImportPreview previewImport(ConfigBackup backup) {
        importConfig(mapper.convertValue(backup, ConfigBackup.class), true);
        var sourceNames = new HashSet<String>();
        state.dataSources.forEach(source -> sourceNames.add(importName(source.name)));
        var taskNames = new HashSet<String>();
        state.tasks.forEach(task -> taskNames.add(importName(task.name)));
        return new ImportPreview(
                backup.dataSources().stream().map(source -> new ImportItem(source.name, source.type,
                        !sourceNames.add(importName(source.name)), true,
                        "kingbase".equalsIgnoreCase(source.type) || "dameng".equalsIgnoreCase(source.type))).toList(),
                backup.tasks().stream().map(task -> new ImportItem(task.name, "task",
                        !taskNames.add(importName(task.name)), false, false)).toList());
    }

    private static String importName(String name) {
        return java.util.Objects.toString(name, "").strip().toLowerCase(java.util.Locale.ROOT);
    }

    private Map<String, Integer> importConfig(ConfigBackup backup, boolean preview) {
        if (backup == null || backup.version() != 1 || backup.dataSources() == null || backup.tasks() == null) {
            throw new IllegalArgumentException("不支持的配置备份格式");
        }
        var ids = new LinkedHashMap<String, PlatformModels.DataSourceConfig>();
        var importedTasks = new ArrayList<PlatformModels.SyncTaskConfig>();
        var taskIds = new HashSet<String>();
        long now = System.currentTimeMillis();
        int deprecated = 0;
        for (var source : backup.dataSources()) {
            if (source == null || source.id == null || source.id.isBlank() || ids.containsKey(source.id)) {
                throw new IllegalArgumentException("数据源 ID 缺失或重复");
            }
            if (ConnectorTypes.isDeprecatedDamengSource(source)) {
                DiagnosticService.validateConnectionSettings(source);
                LOG.warn("Imported data source {} uses the deprecated DM LogMiner capture; switch it to Debezium "
                        + "before starting its tasks", source.name);
                deprecated++;
            } else {
                DiagnosticService.validateDataSourceConfig(source);
            }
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
            task.generatedYaml = ConnectorTypes.isTiDbHandoffSource(source)
                    || ConnectorTypes.isDeprecatedDamengSource(source)
                    ? null : PipelineYamlBuilder.buildYaml(source, sink, task, true);
            importedTasks.add(task);
        }
        if (preview) return Map.of("dataSources", ids.size(), "tasks", importedTasks.size(),
                "deprecatedDataSources", deprecated);
        var previous = state;
        var next = new PlatformModels.PlatformState();
        next.users = previous.users;
        next.dataSources.addAll(previous.dataSources);
        next.dataSources.addAll(ids.values());
        next.tasks.addAll(previous.tasks);
        next.tasks.addAll(importedTasks);
        state = next;
        try {
            persist();
        } catch (RuntimeException e) {
            state = previous;
            throw e;
        }
        return Map.of("dataSources", ids.size(), "tasks", importedTasks.size(), "deprecatedDataSources", deprecated);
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
            persist();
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
            if(existing!=null&&existing.postgresFencing&&!task.postgresFencing)
                throw new IllegalArgumentException("Cannot downgrade an existing fenced task to unfenced execution");
            task.createdAt = existing != null ? existing.createdAt : now;
        }
        task.updatedAt = now;
        task.tiDbHandoff = null;

        PlatformModels.DataSourceConfig src = findDataSource(task.sourceId);
        PlatformModels.DataSourceConfig sink = findDataSource(task.sinkId);
        if (src != null && sink != null && task.tables != null && !task.tables.isEmpty()) {
            task.generatedYaml = ConnectorTypes.isTiDbHandoffSource(src) ? null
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
