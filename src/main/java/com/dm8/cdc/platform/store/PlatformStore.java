package com.dm8.cdc.platform.store;

import com.dm8.cdc.platform.model.PlatformModels;
import com.dm8.cdc.platform.service.AuthService;
import com.dm8.cdc.platform.service.ConnectorTypes;
import com.dm8.cdc.platform.service.CryptoUtils;
import com.dm8.cdc.platform.service.DiagnosticService;
import com.dm8.cdc.platform.service.PipelineYamlBuilder;
import com.dm8.cdc.platform.service.TargetRouteConflicts;
import com.dm8.cdc.platform.service.TaskGroups;
import com.dm8.cdc.platform.service.TaskRunnerService;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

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

    private final PlatformStateRepository repository;
    private final CryptoUtils crypto;
    private final ObjectMapper mapper;
    private PlatformModels.PlatformState state;
    private long stateVersion;
    private final String bootstrapPassword;

    public PlatformStore(File dataDir) {
        this(dataDir, System.getenv("CDC_ADMIN_INITIAL_PASSWORD"));
    }

    /** Explicit bootstrap input for embedding and tests; existing administrators are not reset. */
    public PlatformStore(File dataDir, String bootstrapPassword) {
        this(dataDir, bootstrapPassword, defaultRepository(dataDir));
    }

    /** Custom repository constructor for PostgreSQL metadata backend and unit tests. */
    public PlatformStore(File dataDir, String bootstrapPassword, PlatformStateRepository repository) {
        this.bootstrapPassword = bootstrapPassword;
        if (!dataDir.exists() && !dataDir.mkdirs()) {
            throw new IllegalStateException("Cannot create data directory: " + dataDir);
        }
        this.repository = repository == null
                ? new FilePlatformStateRepository(new File(dataDir, "platform-store.json"))
                : repository;
        this.crypto = new CryptoUtils(dataDir);
        this.mapper = new ObjectMapper()
                .enable(SerializationFeature.INDENT_OUTPUT)
                .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);
        loadOrInitialize();
    }

    private static PlatformStateRepository defaultRepository(File dataDir) {
        String metaUrl = System.getenv("CDC_META_DB_URL");
        if (metaUrl != null && !metaUrl.isBlank()) {
            String user = System.getenv("CDC_META_DB_USER");
            String password = System.getenv("CDC_META_DB_PASSWORD");
            String schema = envOrDefault("CDC_META_DB_SCHEMA", PostgresPlatformStateRepository.DEFAULT_SCHEMA);
            String table = envOrDefault("CDC_META_DB_TABLE", PostgresPlatformStateRepository.DEFAULT_TABLE);
            return new PostgresPlatformStateRepository(metaUrl.trim(), user, password, schema, table);
        }
        return new FilePlatformStateRepository(new File(dataDir, "platform-store.json"));
    }

    private static String envOrDefault(String key, String fallback) {
        String val = System.getenv(key);
        return val == null || val.isBlank() ? fallback : val.trim();
    }

    /** 多控制器主备切换获得 Leader 身份时，从共享存储重新加载最新配置与版本号。 */
    public synchronized void reloadFromRepository() {
        loadOrInitialize();
    }

    public synchronized long stateVersion() {
        return stateVersion;
    }

    public String storageDescription() {
        return repository.describe();
    }

    private synchronized void loadOrInitialize() {
        java.util.Optional<PlatformStateRepository.StoredState> stored;
        try {
            stored = repository.load();
        } catch (IOException e) {
            throw unreadableStore(e.getMessage(), e);
        }
        if (stored.isEmpty()) {
            this.stateVersion = 0L;
            this.state = new PlatformModels.PlatformState();
            ensureDefaultAdmin();
            seedDefaultDataSourcesAndSampleTask();
            persist(state);
            return;
        }
        PlatformModels.PlatformState loaded;
        try {
            loaded = mapper.readValue(stored.get().payload(), PlatformModels.PlatformState.class);
        } catch (IOException e) {
            throw unreadableStore(e.getMessage(), e);
        }
        if (loaded == null) {
            throw unreadableStore("文件内容为 null", null);
        }
        this.stateVersion = stored.get().version();
        this.state = loaded;
        if (this.state.users == null) this.state.users = new ArrayList<>();
        if (this.state.dataSources == null) this.state.dataSources = new ArrayList<>();
        if (this.state.tasks == null) this.state.tasks = new ArrayList<>();
        boolean migrated = false;
        for (PlatformModels.DataSourceConfig ds : this.state.dataSources) {
            if (ds.password != null && !ds.password.isEmpty()) {
                if (CryptoUtils.isEncrypted(ds.password)) {
                    var decrypted = crypto.decryptWithMetadata(ds.password);
                    ds.password = decrypted.plaintext();
                    if (decrypted.rotatedFromPreviousKey()) {
                        migrated = true;
                    }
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
            persist(state);
        }
    }

    /** Never fall back to defaults: persisting them would overwrite every data source, task and user. */
    private IllegalStateException unreadableStore(String reason, Exception cause) {
        return new IllegalStateException(
                "平台配置存储无法解析，已拒绝启动且未修改该存储: " + repository.describe() + "（原因: " + reason + "；请从备份恢复后重启）", cause);
    }

    private boolean ensureDefaultAdmin() {
        boolean hasAdmin = state.users.stream().anyMatch(u -> "admin".equalsIgnoreCase(u.username));
        if (!hasAdmin) {
            if (bootstrapPassword == null
                    || bootstrapPassword.isBlank()
                    || bootstrapPassword.length() < 12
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
    private void persist(PlatformModels.PlatformState candidate) {
        // 落盘前对副本中的数据源密码执行 AES-256-GCM 加密，内存中保持明文供运行时连接
        PlatformModels.PlatformState toSave = new PlatformModels.PlatformState();
        toSave.users = candidate.users;
        toSave.tasks = candidate.tasks;
        toSave.dataSources = new ArrayList<>(candidate.dataSources.size());
        for (PlatformModels.DataSourceConfig ds : candidate.dataSources) {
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
        try {
            byte[] json = mapper.writeValueAsBytes(toSave);
            this.stateVersion = repository.save(json, this.stateVersion);
        } catch (IOException e) {
            LOG.error("Failed to persist platform store {}", repository.describe(), e);
            throw new IllegalStateException("无法原子保存平台配置 " + repository.describe() + "：" + e.getMessage(), e);
        }
    }

    public record ConfigBackup(
            int version,
            List<PlatformModels.DataSourceConfig> dataSources,
            List<PlatformModels.SyncTaskConfig> tasks) {}

    private PlatformModels.PlatformState candidate() {
        var next = new PlatformModels.PlatformState();
        next.users = new ArrayList<>(state.users);
        next.dataSources = new ArrayList<>(state.dataSources);
        next.tasks = new ArrayList<>(state.tasks);
        return next;
    }

    private void publish(PlatformModels.PlatformState next) {
        persist(next);
        state = next;
    }

    public synchronized ConfigBackup exportConfig() {
        var sources = new ArrayList<PlatformModels.DataSourceConfig>();
        for (var source : state.dataSources) {
            var copy = mapper.convertValue(source, PlatformModels.DataSourceConfig.class);
            copy.password = null;
            sources.add(copy);
        }
        var tasks = new ArrayList<PlatformModels.SyncTaskConfig>();
        for (var task : state.tasks) {
            if (task.groupContainer) continue;
            var copy = mapper.convertValue(task, PlatformModels.SyncTaskConfig.class);
            copy.groupParentId = null;
            copy.groupServerId = 0;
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

    public record ImportItem(
            String name, String type, boolean duplicateName, boolean needsPassword, boolean needsVendorPlugin) {}

    public record ImportPreview(List<ImportItem> dataSources, List<ImportItem> tasks) {}

    public synchronized ImportPreview previewImport(ConfigBackup backup) {
        importConfig(mapper.convertValue(backup, ConfigBackup.class), true);
        var sourceNames = new HashSet<String>();
        state.dataSources.forEach(source -> sourceNames.add(importName(source.name)));
        var taskNames = new HashSet<String>();
        state.tasks.forEach(task -> taskNames.add(importName(task.name)));
        return new ImportPreview(
                backup.dataSources().stream()
                        .map(source -> new ImportItem(
                                source.name,
                                source.type,
                                !sourceNames.add(importName(source.name)),
                                true,
                                "kingbase".equalsIgnoreCase(source.type) || "dameng".equalsIgnoreCase(source.type)))
                        .toList(),
                backup.tasks().stream()
                        .map(task ->
                                new ImportItem(task.name, "task", !taskNames.add(importName(task.name)), false, false))
                        .toList());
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
                LOG.warn(
                        "Imported data source {} uses the deprecated DM LogMiner capture; switch it to Debezium "
                                + "before starting its tasks",
                        source.name);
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
            if (task == null
                    || task.id == null
                    || task.id.isBlank()
                    || !taskIds.add(task.id)
                    || !ids.containsKey(task.sourceId)
                    || !ids.containsKey(task.sinkId)) {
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
            task.groupParentId = null;
            task.groupContainer = false;
            task.groupServerId = 0;
            task.desiredRunning = false;
            task.generatedYaml =
                    ConnectorTypes.isTiDbHandoffSource(source) || ConnectorTypes.isDeprecatedDamengSource(source)
                            ? null
                            : PipelineYamlBuilder.buildYaml(source, sink, task, true);
            importedTasks.add(task);
        }
        if (preview)
            return Map.of(
                    "dataSources", ids.size(), "tasks", importedTasks.size(), "deprecatedDataSources", deprecated);
        var next = candidate();
        next.dataSources.addAll(ids.values());
        next.tasks.addAll(importedTasks);
        publish(next);
        return Map.of("dataSources", ids.size(), "tasks", importedTasks.size(), "deprecatedDataSources", deprecated);
    }

    // ---- Users ----

    public synchronized PlatformModels.UserAccount findUser(String username) {
        return state.users.stream()
                .filter(u -> u.username.equalsIgnoreCase(username))
                .findFirst()
                .map(user -> mapper.convertValue(user, PlatformModels.UserAccount.class))
                .orElse(null);
    }

    public synchronized List<PlatformModels.UserAccount> listUsers() {
        return state.users.stream()
                .map(user -> mapper.convertValue(user, PlatformModels.UserAccount.class))
                .toList();
    }

    public synchronized void saveUser(PlatformModels.UserAccount user) {
        var next = candidate();
        next.users.removeIf(u -> u.username.equalsIgnoreCase(user.username));
        next.users.add(mapper.convertValue(user, PlatformModels.UserAccount.class));
        publish(next);
    }

    public synchronized boolean deleteUser(String username) {
        var next = candidate();
        boolean removed = next.users.removeIf(u -> u.username.equalsIgnoreCase(username));
        if (removed) publish(next);
        return removed;
    }

    // ---- DataSources ----

    public synchronized List<PlatformModels.DataSourceConfig> listDataSources() {
        return state.dataSources.stream()
                .map(ds -> mapper.convertValue(ds, PlatformModels.DataSourceConfig.class))
                .collect(java.util.stream.Collectors.toCollection(ArrayList::new));
    }

    public synchronized PlatformModels.DataSourceConfig findDataSource(String id) {
        var source = storedDataSource(id);
        return source == null ? null : mapper.convertValue(source, PlatformModels.DataSourceConfig.class);
    }

    private PlatformModels.DataSourceConfig storedDataSource(String id) {
        return state.dataSources.stream()
                .filter(ds -> ds.id.equals(id))
                .findFirst()
                .orElse(null);
    }

    public synchronized PlatformModels.DataSourceConfig saveDataSource(PlatformModels.DataSourceConfig input) {
        var ds = mapper.convertValue(input, PlatformModels.DataSourceConfig.class);
        if (ds.id == null || ds.id.isBlank()) {
            ds.id = "ds-" + UUID.randomUUID().toString().substring(0, 8);
        }
        // Preserve existing password if UI submits masked placeholder
        PlatformModels.DataSourceConfig existing = storedDataSource(ds.id);
        if (existing != null && (ds.password == null || ds.password.isEmpty() || "******".equals(ds.password))) {
            ds.password = existing.password;
        }
        ds.updatedAt = System.currentTimeMillis();
        var next = candidate();
        next.dataSources.removeIf(x -> x.id.equals(ds.id));
        next.dataSources.add(ds);
        invalidateTiDbHandoffs(next, ds.id);
        publish(next);
        input.id = ds.id;
        input.updatedAt = ds.updatedAt;
        input.password = ds.password;
        return mapper.convertValue(ds, PlatformModels.DataSourceConfig.class);
    }

    public synchronized boolean deleteDataSource(String id) {
        var next = candidate();
        boolean removed = next.dataSources.removeIf(x -> x.id.equals(id));
        if (removed) {
            invalidateTiDbHandoffs(next, id);
            publish(next);
        }
        return removed;
    }

    private void invalidateTiDbHandoffs(PlatformModels.PlatformState next, String dataSourceId) {
        next.tasks.replaceAll(task -> {
            var handoff = task.tiDbHandoff;
            if (handoff == null
                    || (!dataSourceId.equals(task.sourceId)
                            && !dataSourceId.equals(task.sinkId)
                            && !dataSourceId.equals(handoff.kafkaDataSourceId()))) return task;
            var updated = mapper.convertValue(task, PlatformModels.SyncTaskConfig.class);
            updated.tiDbHandoff = null;
            updated.generatedYaml = null;
            return updated;
        });
    }

    // ---- Tasks ----

    public synchronized List<PlatformModels.SyncTaskConfig> listTasks() {
        return state.tasks.stream()
                .filter(task -> !task.groupContainer)
                .map(task -> mapper.convertValue(task, PlatformModels.SyncTaskConfig.class))
                .collect(java.util.stream.Collectors.toCollection(ArrayList::new));
    }

    public synchronized PlatformModels.SyncTaskConfig findTask(String id) {
        var task = storedTask(id);
        return task == null || task.groupContainer
                ? null
                : mapper.convertValue(task, PlatformModels.SyncTaskConfig.class);
    }

    private PlatformModels.SyncTaskConfig storedTask(String id) {
        return state.tasks.stream().filter(t -> t.id.equals(id)).findFirst().orElse(null);
    }

    public synchronized boolean matchesConfiguration(
            PlatformModels.SyncTaskConfig task,
            PlatformModels.DataSourceConfig source,
            PlatformModels.DataSourceConfig sink) {
        return sameSnapshot(storedTask(task.id), task)
                && sameSnapshot(storedDataSource(task.sourceId), source)
                && sameSnapshot(storedDataSource(task.sinkId), sink);
    }

    private boolean sameSnapshot(Object current, Object expected) {
        return current != null
                && expected != null
                && mapper.valueToTree(current).equals(mapper.valueToTree(expected));
    }

    public synchronized PlatformModels.SyncTaskConfig saveTiDbHandoff(
            PlatformModels.SyncTaskConfig expected,
            com.dm8.cdc.tidb.TiDbHandoff.State previous,
            com.dm8.cdc.tidb.TiDbHandoff.State handoff,
            PlatformModels.DataSourceConfig source,
            PlatformModels.DataSourceConfig sink,
            PlatformModels.DataSourceConfig kafka) {
        var current = storedTask(expected.id);
        if (!matchesConfiguration(expected, source, sink)
                || !java.util.Objects.equals(current.tiDbHandoff, previous)
                || !sameSnapshot(storedDataSource(handoff.kafkaDataSourceId()), kafka)) {
            throw new IllegalStateException("任务已变更，请刷新后重试");
        }
        if (state.tasks.stream()
                .anyMatch(task -> task != current
                        && task.tiDbHandoff != null
                        && task.tiDbHandoff.clusterId().equals(handoff.clusterId())
                        && task.tiDbHandoff.topicId().equals(handoff.topicId()))) {
            throw new IllegalArgumentException("该 Topic 已用于其他 TiDB 交接任务");
        }
        var updated = mapper.convertValue(current, PlatformModels.SyncTaskConfig.class);
        updated.tiDbHandoff = handoff;
        var next = candidate();
        next.tasks.replaceAll(task -> task == current ? updated : task);
        publish(next);
        return mapper.convertValue(updated, PlatformModels.SyncTaskConfig.class);
    }

    public record TaskFamily(String id, String name, List<String> members, String archivedSlot) {}

    public synchronized TaskFamily taskFamily(String parent) {
        var original = storedTask(parent);
        if (original == null || !original.groupContainer || original.groupParentId != null) return null;
        return new TaskFamily(
                parent,
                original.name,
                state.tasks.stream()
                        .filter(task -> !task.groupContainer && parent.equals(task.groupParentId))
                        .map(task -> task.id)
                        .toList(),
                TaskGroups.replicationSlot(findDataSource(original.sourceId), original));
    }

    public record ArchivedGroup(String name, String slot) {}

    public synchronized List<ArchivedGroup> archivedGroups(String parent) {
        return state.tasks.stream()
                .filter(task -> task.groupContainer && (task.id.equals(parent) || parent.equals(task.groupParentId)))
                .map(task ->
                        new ArchivedGroup(task.name, TaskGroups.replicationSlot(findDataSource(task.sourceId), task)))
                .filter(group -> group.slot() != null)
                .toList();
    }

    public synchronized TaskGroups.RebalancePreview previewRebalance(String id, TaskGroups.Rebalance input) {
        var task = storedTask(id);
        var groups = TaskGroups.rebalanceGroups(task, input);
        var family = taskFamily(task.groupParentId);
        if (family == null || family.members().size() >= TaskGroups.MAX_GROUPS)
            throw new IllegalArgumentException("表组数量已到上限");
        var unaffected = family.members().stream()
                .filter(member -> !member.equals(id))
                .map(member -> storedTask(member).name)
                .toList();
        return new TaskGroups.RebalancePreview(
                task.name,
                groups.get(1).tables(),
                groups.get(0).tables(),
                TaskGroups.replicationSlot(findDataSource(task.sourceId), task),
                unaffected,
                task.updatedAt);
    }

    public synchronized TaskFamily rebalanceTask(String id, TaskGroups.Rebalance input) {
        if (input == null || !input.confirm()) throw new IllegalArgumentException("请确认两个新组独立重新全量");
        previewRebalance(id, input);
        var original = storedTask(id);
        var source = findDataSource(original.sourceId);
        var target = findDataSource(original.sinkId);
        TaskGroups.validateExecution(original, source, target);
        TargetRouteConflicts.requireSafe(this, original);
        return replaceWithGroups(
                original, source, target, original.groupParentId, TaskGroups.rebalanceGroups(original, input));
    }

    public synchronized PlatformModels.SyncTaskConfig addCoverageGroup(
            com.dm8.cdc.platform.service.TableCoverage.Prepared prepared) {
        var original = prepared.template();
        var source = prepared.source();
        var target = prepared.target();
        var input = prepared.input();
        if (!input.confirm()
                || !prepared.preview().problems().isEmpty()
                || !matchesConfiguration(original, source, target))
            throw new IllegalArgumentException("请处理预览问题并确认接入，配置变化后应重新预览");
        for (var task : listTasks()) {
            var other = findDataSource(task.sourceId);
            if (other != null
                    && TaskRunnerService.sameEndpoint(source, other)
                    && task.tables != null
                    && (task.tables.stream().anyMatch(input.tables()::contains)
                            || java.util.Objects.equals(source.databaseName, other.databaseName)
                                    && task.tables.stream()
                                            .anyMatch(table ->
                                                    !com.dm8.cdc.platform.service.TableCoverage.explicit(table))))
                throw new IllegalStateException("选中表已纳管，或现有匹配规则需人工核对");
        }
        var child = mapper.convertValue(original, PlatformModels.SyncTaskConfig.class);
        child.id = "task-" + UUID.randomUUID();
        child.name = input.name().strip();
        child.tables = List.copyOf(input.tables());
        child.tableColumns = Map.of();
        child.customMappings = prepared.preview().routes();
        child.tablePrimaryKeys = prepared.preview().keys();
        child.startupMode = "initial";
        child.specificScn = -1;
        child.tiDbHandoff = null;
        child.createdAt = child.updatedAt = System.currentTimeMillis();
        var family = child.groupParentId == null ? null : taskFamily(child.groupParentId);
        if (family != null && family.members().size() >= TaskGroups.MAX_GROUPS)
            throw new IllegalStateException("该任务已达到表组上限");
        long nextServerId = (long) state.tasks.stream()
                        .mapToInt(task -> task.groupServerId)
                        .max()
                        .orElse(0)
                + TaskGroups.SERVER_IDS_PER_GROUP;
        if (nextServerId + TaskGroups.SERVER_IDS_PER_GROUP > Integer.MAX_VALUE)
            throw new IllegalStateException("服务编号已达上限");
        child.groupServerId = (int) Math.max(TaskGroups.FIRST_SERVER_ID, nextServerId);
        TaskGroups.validateExecution(child, source, target);
        TargetRouteConflicts.requireSafe(this, child);
        child.generatedYaml = PipelineYamlBuilder.buildYaml(source, target, child, true);
        var next = candidate();
        next.tasks.add(child);
        publish(next);
        return mapper.convertValue(child, PlatformModels.SyncTaskConfig.class);
    }

    public synchronized TaskFamily splitTask(String taskId, TaskGroups.Split split) {
        var original = storedTask(taskId);
        if (original == null) throw new IllegalArgumentException("任务不存在");
        var source = findDataSource(original.sourceId);
        var target = findDataSource(original.sinkId);
        TaskGroups.validate(original, source, target);
        TaskGroups.validateSplit(original, split);
        TargetRouteConflicts.requireSafe(this, original);
        return replaceWithGroups(original, source, target, original.id, split.groups());
    }

    private TaskFamily replaceWithGroups(
            PlatformModels.SyncTaskConfig original,
            PlatformModels.DataSourceConfig source,
            PlatformModels.DataSourceConfig target,
            String familyId,
            List<TaskGroups.Group> groups) {
        if (source == null) throw new IllegalArgumentException("源数据源不存在");
        long now = System.currentTimeMillis();
        long first =
                state.tasks.stream().mapToInt(task -> task.groupServerId).max().orElse(0);
        first = Math.max(TaskGroups.FIRST_SERVER_ID, first + TaskGroups.SERVER_IDS_PER_GROUP);
        if (first + (long) groups.size() * TaskGroups.SERVER_IDS_PER_GROUP > Integer.MAX_VALUE)
            throw new IllegalStateException("MySQL 服务编号已达上限");
        var archived = mapper.convertValue(original, PlatformModels.SyncTaskConfig.class);
        archived.groupContainer = true;
        archived.updatedAt = now;
        var next = candidate();
        next.tasks.replaceAll(task -> task == original ? archived : task);
        for (var group : groups) {
            var child = mapper.convertValue(original, PlatformModels.SyncTaskConfig.class);
            child.id = "task-" + UUID.randomUUID();
            child.groupParentId = familyId;
            child.groupServerId = (int) first;
            first += TaskGroups.SERVER_IDS_PER_GROUP;
            child.name = original.name + " / " + group.name().strip();
            child.tables = List.copyOf(group.tables());
            child.customMappings = groupMappings(original.customMappings, child.tables);
            child.tableColumns = groupMappings(original.tableColumns, child.tables);
            child.tablePrimaryKeys = groupMappings(original.tablePrimaryKeys, child.tables);
            child.startupMode = "initial";
            child.specificScn = -1;
            child.tiDbHandoff = null;
            child.createdAt = now;
            child.updatedAt = now;
            child.generatedYaml = PipelineYamlBuilder.buildYaml(source, target, child, true);
            next.tasks.add(child);
        }
        publish(next);
        return taskFamily(familyId);
    }

    private static <T> Map<String, T> groupMappings(Map<String, T> input, List<String> tables) {
        var scoped = new LinkedHashMap<String, T>();
        if (input != null)
            for (String table : tables) if (input.containsKey(table)) scoped.put(table, input.get(table));
        return scoped;
    }

    public synchronized PlatformModels.SyncTaskConfig saveTask(PlatformModels.SyncTaskConfig input) {
        var task = mapper.convertValue(input, PlatformModels.SyncTaskConfig.class);
        long now = System.currentTimeMillis();
        var managed = task.id == null ? null : storedTask(task.id);
        if (managed != null && managed.groupContainer) throw new IllegalArgumentException("原任务已归档，请操作其独立表组");
        task.groupContainer = false;
        task.groupParentId = managed == null ? null : managed.groupParentId;
        task.groupServerId = managed == null ? 0 : managed.groupServerId;
        if (task.groupParentId != null) {
            if (!java.util.Objects.equals(task.sourceId, managed.sourceId)
                    || !java.util.Objects.equals(task.sinkId, managed.sinkId)
                    || task.tables == null
                    || !new HashSet<>(task.tables).equals(new HashSet<>(managed.tables))
                    || task.tables.size() != managed.tables.size()
                    || task.allowSharedTarget
                    || task.postgresFencing
                    || TaskRunnerService.remoteCluster(task) != null
                    || task.workerNode != null && !task.workerNode.isBlank()
                    || !"initial".equalsIgnoreCase(task.startupMode)
                    || task.parallelism > TaskGroups.SERVER_IDS_PER_GROUP)
                throw new IllegalArgumentException("分组的表范围、数据源、内置执行和 initial 模式固定，请保留原设置");
            TaskGroups.validateRoutes(task, findDataSource(task.sinkId));
            TargetRouteConflicts.requireSafe(this, task);
        }
        if (task.id == null || task.id.isBlank()) {
            task.id = "task-" + UUID.randomUUID().toString().substring(0, 8);
            task.createdAt = now;
        } else {
            PlatformModels.SyncTaskConfig existing = storedTask(task.id);
            if (existing != null && existing.postgresFencing && !task.postgresFencing)
                throw new IllegalArgumentException("Cannot downgrade an existing fenced task to unfenced execution");
            task.createdAt = existing != null ? existing.createdAt : now;
            task.desiredRunning = existing != null && existing.desiredRunning;
        }
        task.updatedAt = now;
        task.tiDbHandoff = null;

        PlatformModels.DataSourceConfig src = findDataSource(task.sourceId);
        PlatformModels.DataSourceConfig sink = findDataSource(task.sinkId);
        if (src != null && sink != null && task.tables != null && !task.tables.isEmpty()) {
            task.generatedYaml = ConnectorTypes.isTiDbHandoffSource(src)
                    ? null
                    : PipelineYamlBuilder.buildYaml(src, sink, task, true);
        }
        var next = candidate();
        next.tasks.removeIf(x -> x.id.equals(task.id));
        next.tasks.add(task);
        publish(next);
        input.id = task.id;
        input.createdAt = task.createdAt;
        input.updatedAt = task.updatedAt;
        input.generatedYaml = task.generatedYaml;
        input.tiDbHandoff = null;
        return mapper.convertValue(task, PlatformModels.SyncTaskConfig.class);
    }

    /**
     * 原子更新任务的持久化期望运行状态（不改写 updatedAt 与 YAML）。
     * 用户显式启动置 true，显式停止或重置位点置 false；进程异常崩溃或服务器重启时保留 true 以便自动恢复。
     */
    public synchronized void setTaskDesiredRunning(String id, boolean desiredRunning) {
        var current = storedTask(id);
        if (current == null || current.groupContainer || current.desiredRunning == desiredRunning) {
            return;
        }
        var updated = mapper.convertValue(current, PlatformModels.SyncTaskConfig.class);
        updated.desiredRunning = desiredRunning;
        var next = candidate();
        next.tasks.replaceAll(task -> task == current ? updated : task);
        publish(next);
    }

    public synchronized boolean deleteTask(String id) {
        var managed = storedTask(id);
        if (managed != null && (managed.groupParentId != null || managed.groupContainer))
            throw new IllegalArgumentException("分组成员及归档原任务保留，请使用独立表组的启停操作");
        var next = candidate();
        boolean removed = next.tasks.removeIf(x -> x.id.equals(id));
        if (removed) publish(next);
        return removed;
    }
}
