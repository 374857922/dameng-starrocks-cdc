package com.dm8.cdc.platform.service;

import com.dm8.cdc.connector.debezium.CaptureProgress;
import com.dm8.cdc.platform.model.PlatformModels;
import com.dm8.cdc.platform.store.PlatformStore;
import com.dm8.cdc.sink.jdbc.JdbcIncidentStore;
import com.dm8.cdc.sink.jdbc.JdbcSinkObservations;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import java.io.IOException;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.flink.api.common.JobStatus;
import org.apache.flink.cdc.cli.parser.YamlPipelineDefinitionParser;
import org.apache.flink.cdc.composer.definition.PipelineDef;
import org.apache.flink.cdc.composer.flink.FlinkPipelineComposer;
import org.apache.flink.client.deployment.executors.LocalExecutor;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.RestOptions;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.runtime.minicluster.MiniCluster;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Property;
import org.apache.logging.log4j.core.layout.PatternLayout;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Flink CDC 3.7.0 同步作业生命周期管理与实时日志采集服务。
 *
 * <p>【核心运行机制与排障指南】
 * <ul>
 *   <li><b>异步提交与可控停止：</b>使用 {@link FlinkPipelineComposer#compose} 将动态生成的 YAML 编译为 Flink DAG，
 *       通过 {@code env.executeAsync()} 获取 {@link JobClient}，支持在 Web 界面随时查询真实 Flink 作业状态或触发 {@code cancel()}。
 *   <li><b>类加载策略：</b>MiniCluster 模式显式设置 {@code classloader.resolve-order = parent-first}，
 *       避免 ChildFirst 类加载器与父加载器重复加载 {@code org.apache.flink.cdc.*} 引发冲突。
 *   <li><b>内存环形日志采集：</b>通过 {@link #installLog4jRingBuffer()} 动态挂载 Log4j2 Appender，
 *       捕获 {@code com.dm8.cdc} / {@code org.apache.flink.cdc} / {@code com.starrocks} 核心日志（最多保留 500 条），供 Web 端实时刷新排查。
 *   <li><b>同步位点持久化：</b>内置 MiniCluster 作业把检查点写入 {@code <数据目录>/checkpoints/<任务ID>}，
 *       取消或失败后保留；下次启动从最新完成的检查点恢复。源、目标、同步表、路由或转换配置变化时保留旧位点并拒绝不兼容恢复。
 *       远程 Flink 集群的检查点与恢复不由控制台托管。
 * </ul>
 */
public class TaskRunnerService {

    private static final Logger LOG = LoggerFactory.getLogger(TaskRunnerService.class);
    private static final int MAX_GLOBAL_LOGS = 500;
    private static final int MAX_TASK_LOGS = 200;
    private static final DateTimeFormatter TS_FMT =
            DateTimeFormatter.ofPattern("HH:mm:ss.SSS").withZone(ZoneId.systemDefault());

    private static final DateTimeFormatter TIME_FMT =
            DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss").withZone(ZoneId.systemDefault());
    private static final String FINGERPRINT_FILE = "position.fingerprint";
    private static final ObjectMapper FINGERPRINT_MAPPER =
            new ObjectMapper().configure(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS, true);

    private final PlatformStore store;
    private final DiagnosticService diagnosticService;
    private final Path checkpointRoot;
    private final Path incidentRoot;
    private final JdbcIncidentStore incidents;
    private final Map<String, RunningTask> observedStarRocksRuns = new ConcurrentHashMap<>();
    private static final java.util.regex.Pattern STARROCKS_TABLE =
            java.util.regex.Pattern.compile("database='([^']+)', table='([^']+)'");
    private static final java.util.regex.Pattern STARROCKS_RUN =
            java.util.regex.Pattern.compile("label='(dsp_[0-9a-f]{32}_[0-9a-f]{16})(?:_|-|')");
    private static final java.util.regex.Pattern CHECKPOINT_DONE = java.util.regex.Pattern.compile(
            "^Completed checkpoint [0-9]+ for job ([0-9a-f]{32}).*checkpointDuration=([0-9]+) ms");
    private final SharedCheckpointStorage sharedCheckpoints;
    private final CheckpointStatusCache positionCache = new CheckpointStatusCache();
    private final int embeddedTaskLimit = EmbeddedAdmission.setting("CDC_EMBEDDED_MAX_TASKS", 4, 1, 32);
    private final int embeddedReserveMiB = EmbeddedAdmission.setting("CDC_EMBEDDED_TASK_RESERVE_MIB", 512, 128, 16384);
    private WorkerDispatch workers;
    private volatile boolean closing;
    private volatile Thread autoResumeThread;
    private final TaskAutoHealPolicy autoHealPolicy = TaskAutoHealPolicy.fromEnvironment();
    private final Map<String, AutoHealState> autoHealStates = new ConcurrentHashMap<>();
    private final java.util.concurrent.ScheduledExecutorService autoHealScheduler =
            java.util.concurrent.Executors.newSingleThreadScheduledExecutor(r -> {
                Thread t = new Thread(r, "cdc-auto-heal");
                t.setDaemon(true);
                return t;
            });
    private static final ThreadLocal<Boolean> IN_AUTO_HEAL_LAUNCH = ThreadLocal.withInitial(() -> Boolean.FALSE);

    private static final class AutoHealState {
        int attempts;
        boolean scheduled;
        long nextRetryAt;
        String reason;
        java.util.concurrent.ScheduledFuture<?> future;
    }

    /**
     * 服务启动完成后在后台异步扫描并自动恢复标记了 {@code autoResumeOnBoot=true} 且上次处于运行态
     * （{@code desiredRunning=true}）的内置同步任务：
     * <ul>
     *   <li>若本地已有完成的 Checkpoint，强制以 {@code requireCheckpoint=true} 断点续传，绝不重扫千万级大表；
     *   <li>跳过远程 Flink 集群任务（由集群自身 HA 恢复）与独立 Worker 任务；
     *   <li>若开机时源/目标数据库尚未就绪，自动按退避间隔（15s / 30s / 60s）最多重试 3 轮，期间如遇手动停止或服务关闭立即中止。
     * </ul>
     */
    public void startAutoResume() {
        if ("false".equalsIgnoreCase(System.getenv("CDC_AUTO_RESUME_ON_BOOT"))) {
            LOG.info("Auto-resume on boot disabled via CDC_AUTO_RESUME_ON_BOOT=false");
            return;
        }
        Thread t = new Thread(this::runAutoResumeLoop, "cdc-auto-resume");
        t.setDaemon(true);
        this.autoResumeThread = t;
        t.start();
    }

    private void runAutoResumeLoop() {
        long[] retryDelaysMs = {3_000L, 15_000L, 30_000L, 60_000L};
        for (int attempt = 0; attempt < retryDelaysMs.length && !closing; attempt++) {
            try {
                Thread.sleep(retryDelaysMs[attempt]);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
            if (closing) return;
            List<String> failed = autoResumeOnce();
            if (failed.isEmpty()) {
                return;
            }
            if (attempt + 1 < retryDelaysMs.length) {
                LOG.warn(
                        "Auto-resume attempt #{} left {} task(s) pending ({}); retrying in {}s",
                        attempt + 1,
                        failed.size(),
                        failed,
                        retryDelaysMs[attempt + 1] / 1000);
            }
        }
    }

    /** 执行一轮符合条件的任务自动恢复，返回本轮未能成功拉起的任务 ID 列表（供重试或单元测试调用）。 */
    List<String> autoResumeOnce() {
        List<String> failed = new ArrayList<>();
        for (PlatformModels.SyncTaskConfig task : findAutoResumeCandidates()) {
            if (closing) break;
            try {
                boolean hasCheckpoint = hasRetainedCheckpoint(task.id);
                synchronized (this) {
                    if (closing) break;
                    // Re-check latest desiredRunning in case operator explicitly stopped the task before retry
                    PlatformModels.SyncTaskConfig latest = store.findTask(task.id);
                    if (latest == null || !latest.autoResumeOnBoot || !latest.desiredRunning) {
                        continue;
                    }
                    if (isActive(String.valueOf(getRuntimeStatus(task.id).get("status")))) {
                        continue;
                    }
                    LOG.info(
                            "[AutoResume] Resuming task {} ({}) on boot (hasCheckpoint={})",
                            latest.id,
                            latest.name,
                            hasCheckpoint);
                    requestStart(latest.id, hasCheckpoint);
                }
            } catch (Exception e) {
                LOG.warn("[AutoResume] Failed to resume task {} ({}): {}", task.id, task.name, e.getMessage());
                failed.add(task.id);
            }
        }
        return failed;
    }

    /** 筛选满足安全自动恢复条件的本地内置任务（严格排除容器任务、远程 Flink 集群任务及独立 Worker 任务）。 */
    List<PlatformModels.SyncTaskConfig> findAutoResumeCandidates() {
        List<PlatformModels.SyncTaskConfig> eligible = new ArrayList<>();
        for (PlatformModels.SyncTaskConfig task : store.listTasks()) {
            if (task == null || task.groupContainer || !task.autoResumeOnBoot || !task.desiredRunning) {
                continue;
            }
            if (remoteCluster(task) != null) {
                continue;
            }
            if ((task.workerNode != null && !task.workerNode.isBlank()) || workerPinned(task.id)) {
                continue;
            }
            eligible.add(task);
        }
        return eligible;
    }

    boolean hasRetainedCheckpoint(String taskId) {
        try {
            if (sharedCheckpoints != null && sharedPositionBound(taskId)) {
                return true;
            }
            return FlinkRecovery.newestComplete(checkpointDirectory(taskId)).isPresent();
        } catch (IOException e) {
            return false;
        }
    }

    public synchronized void attachWorkers(WorkerDispatch dispatch) {
        if (workers != null) throw new IllegalStateException("Worker pool already attached");
        workers = dispatch;
    }

    public boolean workerPinned(String taskId) {
        return workers != null && workers.pinned(taskId);
    }

    String sharedStorageIdentity() {
        return sharedCheckpoints == null ? "" : sharedCheckpoints.identity();
    }

    synchronized SharedCheckpointStorage.TransferProof exportTransfer(String taskId, String fingerprint)
            throws IOException {
        if (sharedCheckpoints == null || !transferStopped(taskId))
            throw new IllegalStateException("Source must be stopped with shared checkpoints");
        var task = store.findTask(taskId);
        if (task == null || (!task.postgresFencing && !task.starRocksFencing))
            throw new IllegalStateException("Only fenced PostgreSQL or StarRocks tasks can transfer");
        var src = store.findDataSource(task.sourceId);
        var sink = store.findDataSource(task.sinkId);
        if (src == null || sink == null || !fingerprint.equals(positionFingerprint(task, src, sink)))
            throw new IllegalStateException("Task fingerprint changed");
        return sharedCheckpoints.exportTransfer(taskId, checkpointDirectory(taskId), fingerprint);
    }

    synchronized void verifyTransfer(String taskId, String fingerprint, SharedCheckpointStorage.TransferProof proof)
            throws IOException {
        if (sharedCheckpoints == null || !transferStopped(taskId) || sharedPositionBound(taskId))
            throw new IllegalStateException("Destination is not fresh");
        sharedCheckpoints.verifyTransfer(taskId, checkpointDirectory(taskId), fingerprint, proof);
    }

    synchronized void adoptTransfer(String taskId, String fingerprint, SharedCheckpointStorage.TransferProof proof)
            throws IOException {
        if (sharedCheckpoints == null || !transferStopped(taskId))
            throw new IllegalStateException("Destination must be stopped with shared storage");
        sharedCheckpoints.adoptTransfer(taskId, checkpointDirectory(taskId), fingerprint, proof);
    }

    private boolean transferStopped(String id) {
        var rt = runningTasks.get(id);
        if (rt == null) return true;
        getRuntimeStatus(id);
        return rt.launcherFinished
                && !isActive(rt.status)
                && (rt.jobClient == null || rt.flinkStatus != null && rt.flinkStatus.isGloballyTerminalState())
                && (rt.lease == null || !"HELD".equals(rt.lease.state()))
                && (rt.starRocksLease == null || !"HELD".equals(rt.starRocksLease.state()));
    }

    public synchronized void requireRebalanceStopped(PlatformModels.SyncTaskConfig task) {
        requirePlacementChangeAllowed(task);
        if (!transferStopped(task.id)) throw new IllegalStateException("请等待原作业完全终止再迁移表");
    }

    public boolean sharedPositionBound(String taskId) {
        return Files.exists(checkpointDirectory(taskId).resolve(SharedCheckpointStorage.BINDING));
    }

    public synchronized void requirePlacementChangeAllowed(PlatformModels.SyncTaskConfig task) {
        requireTaskEndpointsAvailable(task);
        if (task.id == null || task.id.isBlank()) return;
        requireTaskEndpointsAvailable(store.findTask(task.id));
        if (isActive(String.valueOf(getRuntimeStatus(task.id).get("status"))))
            throw new IllegalStateException("请先确认任务停止再编辑");
        if (workerPinned(task.id)
                && (!"AUTO".equals(task.workerNode)
                                && !workers.pinnedNode(task.id).equals(task.workerNode)
                        || remoteCluster(task) != null)) throw new IllegalStateException("任务检查点已绑定原 Worker，禁止直接迁移");
    }

    private final List<RepairLease> repairs = new ArrayList<>();
    private final List<RepairLease> probeWrites = new ArrayList<>();

    public final class RepairLease implements AutoCloseable {
        private final PlatformModels.DataSourceConfig source;
        private final PlatformModels.DataSourceConfig sink;

        private RepairLease(PlatformModels.DataSourceConfig source, PlatformModels.DataSourceConfig sink) {
            this.source = source;
            this.sink = sink;
        }

        private boolean touches(PlatformModels.DataSourceConfig ds) {
            return sameEndpoint(source, ds) || sameEndpoint(sink, ds);
        }

        @Override
        public void close() {
            synchronized (TaskRunnerService.this) {
                repairs.remove(this);
                probeWrites.remove(this);
            }
        }
    }

    public static boolean sameEndpoint(PlatformModels.DataSourceConfig a, PlatformModels.DataSourceConfig b) {
        if (a == null || b == null) return false;
        if (a.id != null && a.id.equals(b.id)) return true;
        if (a.host != null
                && !a.host.isBlank()
                && b.host != null
                && !b.host.isBlank()
                && a.port == b.port
                && (a.host.trim().equalsIgnoreCase(b.host.trim()) || EndpointAddresses.overlap(a.host, b.host)))
            return true;
        return a.uri != null && !a.uri.isBlank() && a.uri.equals(b.uri);
    }

    public synchronized void requireNoRepair(PlatformModels.DataSourceConfig... endpoints) {
        for (var endpoint : endpoints) {
            if (writesPending(endpoint, null)) throw new IllegalStateException("相关数据源正在补数、导入或提交探针，请稍后重试");
        }
    }

    private boolean writesPending(PlatformModels.DataSourceConfig left, PlatformModels.DataSourceConfig right) {
        return java.util.stream.Stream.concat(repairs.stream(), probeWrites.stream())
                .anyMatch(lease -> lease.touches(left) || lease.touches(right));
    }

    synchronized RepairLease reserveProbeWrite(
            PlatformModels.DataSourceConfig source, PlatformModels.DataSourceConfig target) {
        requireNoRepair(source, target);
        var lease = new RepairLease(source, target);
        probeWrites.add(lease);
        return lease;
    }

    private void requireTaskEndpointsAvailable(PlatformModels.SyncTaskConfig task) {
        if (task != null) requireNoRepair(store.findDataSource(task.sourceId), store.findDataSource(task.sinkId));
    }

    public synchronized RepairLease reserveRepair(
            PlatformModels.DataSourceConfig source, PlatformModels.DataSourceConfig sink) {
        requireNoRepair(source, sink);
        var lease = new RepairLease(source, sink);
        for (var candidate : store.listTasks()) {
            if (!lease.touches(store.findDataSource(candidate.sourceId))
                    && !lease.touches(store.findDataSource(candidate.sinkId))) continue;
            if (isActive(String.valueOf(getRuntimeStatus(candidate.id).get("status"))))
                throw new IllegalStateException("请先停止相关同步作业");
        }
        for (var rt : runningTasks.values()) {
            if ((!rt.launcherFinished || isActive(rt.status))
                    && (lease.touches(rt.activeSource) || lease.touches(rt.activeSink))) {
                throw new IllegalStateException("请先停止相关同步作业");
            }
        }
        repairs.add(lease);
        return lease;
    }

    /** Rejects datasource edits/deletes while any task referencing it is active or unconfirmed-stopped. */
    public synchronized void requireDataSourceIdle(String dsId) {
        if (dsId == null || dsId.isBlank()) return;
        for (var candidate : store.listTasks()) {
            boolean referenced = dsId.equals(candidate.sourceId)
                    || dsId.equals(candidate.sinkId)
                    || (candidate.tiDbHandoff != null && dsId.equals(candidate.tiDbHandoff.kafkaDataSourceId()));
            if (referenced
                    && isActive(String.valueOf(getRuntimeStatus(candidate.id).get("status")))) {
                throw new IllegalStateException("请先停止引用该数据源的同步作业");
            }
        }
        for (var rt : runningTasks.values()) {
            if ((!rt.launcherFinished || isActive(rt.status))
                    && (hasDataSourceId(rt.activeSource, dsId) || hasDataSourceId(rt.activeSink, dsId))) {
                throw new IllegalStateException("请先停止引用该数据源的同步作业");
            }
        }
    }

    private static boolean hasDataSourceId(PlatformModels.DataSourceConfig ds, String dsId) {
        return ds != null && dsId.equals(ds.id);
    }

    private static PlatformModels.DataSourceConfig copyDataSource(PlatformModels.DataSourceConfig ds) {
        if (ds == null) return null;
        var copy = new PlatformModels.DataSourceConfig();
        copy.id = ds.id;
        copy.type = ds.type;
        copy.captureEngine = ds.captureEngine;
        copy.host = ds.host;
        copy.port = ds.port;
        copy.loadUrl = ds.loadUrl;
        copy.uri = ds.uri;
        copy.databaseName = ds.databaseName;
        return copy;
    }

    private final Map<String, RunningTask> runningTasks = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, java.util.concurrent.locks.ReentrantLock> taskLocks =
            new ConcurrentHashMap<>();
    private final Deque<String> globalLogs = new ArrayDeque<>(MAX_GLOBAL_LOGS);

    private java.util.concurrent.locks.ReentrantLock taskLock(String taskId) {
        return taskLocks.computeIfAbsent(taskId, ignored -> new java.util.concurrent.locks.ReentrantLock());
    }

    public static class RunningTask {
        public final String taskId;
        public volatile String status = "STARTING";
        public volatile String flinkJobId;
        public volatile JobStatus flinkStatus;
        public volatile long startedAt;
        public volatile String errorMessage;
        public volatile String failureStage;
        public volatile long failureAt;
        public volatile long lastStarRocksCommitAt;
        volatile Long checkpointDurationMs;
        public final Map<String, Long> starRocksTableCommits = new ConcurrentHashMap<>();
        public String starRocksRun;
        public volatile CaptureProgress.Activity captureActivity;
        public long flushIntervalMs;
        public Long restoredCheckpointId;
        public Long restoredCheckpointTime;
        public volatile JobClient jobClient;
        volatile CompletableFuture<URI> diagnosticsEndpoint;
        public volatile boolean launcherFinished;
        public boolean embedded = true;
        public int requestedParallelism = 1;
        public volatile PostgresLeaseSession lease;
        public volatile StarRocksFencing.LeaseSession starRocksLease;
        volatile PlatformModels.DataSourceConfig activeSource;
        volatile PlatformModels.DataSourceConfig activeSink;
        /** 防止任务处于 STARTING 阶段被用户停止时发生启停竞态导致孤儿作业 */
        public final java.util.concurrent.atomic.AtomicBoolean cancelRequested =
                new java.util.concurrent.atomic.AtomicBoolean(false);

        public final Deque<String> logs = new ArrayDeque<>(MAX_TASK_LOGS);

        RunningTask(String taskId) {
            this.taskId = taskId;
            this.startedAt = System.currentTimeMillis();
        }

        public synchronized void appendLog(String line) {
            if (logs.size() >= MAX_TASK_LOGS) {
                logs.removeFirst();
            }
            logs.addLast(TS_FMT.format(Instant.now()) + " " + line);
        }

        public synchronized List<String> snapshotLogs() {
            return new ArrayList<>(logs);
        }
    }

    public TaskRunnerService(PlatformStore store, DiagnosticService diagnosticService, Path checkpointRoot) {
        this(store, diagnosticService, checkpointRoot, SharedCheckpointStorage.fromEnvironment());
    }

    TaskRunnerService(
            PlatformStore store,
            DiagnosticService diagnosticService,
            Path checkpointRoot,
            SharedCheckpointStorage shared) {
        this.store = store;
        this.diagnosticService = diagnosticService;
        this.checkpointRoot = checkpointRoot.toAbsolutePath().normalize();
        this.incidentRoot = JdbcIncidentStore.defaultRoot(this.checkpointRoot.getParent())
                .toAbsolutePath()
                .normalize();
        this.incidents = new JdbcIncidentStore(incidentRoot);
        this.sharedCheckpoints = shared;
        installLog4jRingBuffer();
    }

    private void installLog4jRingBuffer() {
        try {
            LoggerContext ctx = (LoggerContext) LogManager.getContext(false);
            AbstractAppender appender =
                    new AbstractAppender(
                            "WebConsoleRingBuffer",
                            null,
                            PatternLayout.createDefaultLayout(),
                            true,
                            Property.EMPTY_ARRAY) {
                        @Override
                        public void append(LogEvent event) {
                            String loggerName = event.getLoggerName();
                            if (loggerName == null) return;
                            if (loggerName.equals("org.apache.flink.runtime.checkpoint.CheckpointCoordinator")) {
                                var match = CHECKPOINT_DONE.matcher(
                                        event.getMessage().getFormattedMessage());
                                if (match.find()) {
                                    var job = match.group(1);
                                    for (var task : runningTasks.values()) {
                                        if (job.equals(task.flinkJobId))
                                            task.checkpointDurationMs = Long.parseLong(match.group(2));
                                    }
                                }
                                return;
                            }
                            if (!loggerName.startsWith("com.dm8.cdc")
                                    && !loggerName.startsWith("org.apache.flink.cdc")
                                    && !loggerName.startsWith("com.starrocks")) {
                                return;
                            }
                            String message = event.getMessage().getFormattedMessage();
                            if (loggerName.endsWith(".TransactionTableRegion")
                                    && message.startsWith("Success to commit transaction:")) {
                                var label = STARROCKS_RUN.matcher(message);
                                if (label.find()) {
                                    var run = observedStarRocksRuns.get(label.group(1));
                                    if (run != null) {
                                        run.lastStarRocksCommitAt = event.getTimeMillis();
                                        var table = STARROCKS_TABLE.matcher(message);
                                        if (table.find()) {
                                            String name = table.group(1) + "." + table.group(2);
                                            if (run.starRocksTableCommits.size() < 1000
                                                    || run.starRocksTableCommits.containsKey(name))
                                                run.starRocksTableCommits.merge(name, event.getTimeMillis(), Math::max);
                                        }
                                    }
                                }
                            }
                            String shortLogger = loggerName.contains(".")
                                    ? loggerName.substring(loggerName.lastIndexOf('.') + 1)
                                    : loggerName;
                            String formatted = String.format(
                                    "%s [%-5s] %s - %s",
                                    TS_FMT.format(Instant.ofEpochMilli(event.getTimeMillis())),
                                    event.getLevel().name(),
                                    shortLogger,
                                    message);
                            synchronized (globalLogs) {
                                if (globalLogs.size() >= MAX_GLOBAL_LOGS) {
                                    globalLogs.removeFirst();
                                }
                                globalLogs.addLast(formatted);
                            }
                        }
                    };
            appender.start();
            ctx.getConfiguration().addAppender(appender);
            ctx.getConfiguration().getRootLogger().addAppender(appender, org.apache.logging.log4j.Level.INFO, null);
            ctx.updateLoggers();
        } catch (Throwable t) {
            LOG.warn("Could not install in-memory log appender: {}", t.getMessage());
        }
    }

    public List<String> getGlobalLogs() {
        synchronized (globalLogs) {
            return new ArrayList<>(globalLogs);
        }
    }

    public Map<String, Object> migrateTask(String taskId, String destination) throws IOException {
        var lock = taskLock(taskId);
        lock.lock();
        try {
            String fingerprint;
            synchronized (this) {
                if (closing || workers == null || !workerPinned(taskId))
                    throw new IllegalStateException("Task is not on a managed worker");
                var task = store.findTask(taskId);
                if (task == null
                        || (!task.postgresFencing && !task.starRocksFencing)
                        || !"AUTO".equals(task.workerNode)
                        || remoteCluster(task) != null)
                    throw new IllegalStateException(
                            "Migration requires fenced PostgreSQL or StarRocks task with AUTO worker placement");
                var src = store.findDataSource(task.sourceId);
                var sink = store.findDataSource(task.sinkId);
                if (src == null || sink == null) throw new IllegalStateException("Missing task endpoints");
                if (task.postgresFencing && !"postgres".equalsIgnoreCase(sink.type))
                    throw new IllegalStateException("Missing PostgreSQL task endpoints");
                if (task.starRocksFencing && !"starrocks".equalsIgnoreCase(sink.type))
                    throw new IllegalStateException("Missing StarRocks task endpoints");
                requireNoRepair(src, sink);
                fingerprint = positionFingerprint(task, src, sink);
            }
            // Release global TaskRunnerService monitor before remote worker HTTP migration
            return workers.migrate(taskId, destination, fingerprint);
        } finally {
            lock.unlock();
        }
    }

    public JdbcIncidentStore.Page incidentPage(String taskId) throws IOException {
        if (workerPinned(taskId)) return workers.incidents(taskId);
        return localIncidentPage(taskId);
    }

    JdbcIncidentStore.Page localIncidentPage(String taskId) throws IOException {
        return incidents.list(taskId);
    }

    public JdbcIncidentStore.Handling verifyIncident(String taskId, String id, String actor) throws IOException {
        if (workerPinned(taskId)) return workers.verifyIncident(taskId, id, actor);
        return verifyLocalIncident(taskId, id, actor);
    }

    JdbcIncidentStore.Handling verifyLocalIncident(String taskId, String id, String actor) throws IOException {
        return incidents.markVerified(taskId, id, actor);
    }

    public record IncidentReplayInput(List<String> ids, boolean confirmQuiesced) {}

    public record IncidentReplayRow(String id, String state, String message) {}

    public record IncidentReplayResult(long verified, long failed, List<IncidentReplayRow> rows) {}

    public IncidentReplayResult replayIncidents(
            String taskId, String actor, IncidentReplayInput input, ParityService parity) throws IOException {
        if (input == null
                || !input.confirmQuiesced()
                || input.ids() == null
                || input.ids().isEmpty()
                || input.ids().size() > 25
                || input.ids().stream().anyMatch(java.util.Objects::isNull)
                || new java.util.HashSet<>(input.ids()).size() != input.ids().size())
            throw new IllegalArgumentException("请选择 1 至 25 条不同的死信，并确认相关任务和外部写入已停止");
        var task = store.findTask(taskId);
        if (task == null || task.postgresFencing || workerPinned(taskId) || remoteCluster(task) != null)
            throw new IllegalArgumentException("仅支持控制台本地运行且未启用写入围栏的任务");
        var source = store.findDataSource(task.sourceId);
        var target = store.findDataSource(task.sinkId);
        if (source == null || target == null || !ConnectorTypes.hasJdbcTarget(target.type))
            throw new IllegalArgumentException("当前任务缺少可重放的源或目标数据源");
        var fingerprint =
                com.dm8.cdc.sink.jdbc.JdbcEventSinkWriter.targetFingerprint(DiagnosticService.buildJdbcUrl(target));
        var page = incidents.list(taskId);
        var entries = page.entries().stream()
                .collect(java.util.stream.Collectors.toMap(
                        entry -> entry.incident().id(), entry -> entry));
        var result = new java.util.ArrayList<IncidentReplayRow>();
        try (var lease = reserveRepair(source, target)) {
            if (!store.matchesConfiguration(task, source, target)) throw new IllegalStateException("任务或数据源配置已变化");
            var conflicts = TargetRouteConflicts.check(store, task);
            for (String id : input.ids()) {
                var entry = entries.get(id);
                if (entry == null || !fingerprint.equals(entry.incident().targetFingerprint())) {
                    result.add(new IncidentReplayRow(id, "FAILED", "死信不存在或目标连接已变化"));
                    continue;
                }
                if (entry.handling() != null) {
                    result.add(new IncidentReplayRow(id, "VERIFIED", "此前已核验"));
                    continue;
                }
                var incident = entry.incident();
                var tables = task.tables.stream()
                        .filter(table -> PipelineYamlBuilder.resolveTargetTable(task, target.type, table)
                                .equalsIgnoreCase(incident.table()))
                        .limit(2)
                        .toList();
                if (tables.size() != 1
                        || !java.util.Set.of("INSERT", "UPDATE", "REPLACE").contains(incident.operation())
                        || conflicts.stream()
                                .anyMatch(conflict -> "SHARED_TARGET".equals(conflict.kind())
                                        && incident.table().equalsIgnoreCase(conflict.targetTable()))) {
                    result.add(new IncidentReplayRow(id, "FAILED", "删除、共享目标或映射不明确的死信需人工处置"));
                    continue;
                }
                try {
                    var keys = incidents.replayKeys(taskId, incident);
                    var repair = parity.replayCurrentRow(source, target, task, tables.get(0), keys);
                    if (repair.state() != ParityService.RepairState.COMPLETED || repair.verified() != 1)
                        throw new IllegalStateException("记录未通过写后复核");
                    incidents.markVerified(taskId, id, actor);
                    result.add(new IncidentReplayRow(id, "VERIFIED", null));
                } catch (IllegalArgumentException | IllegalStateException e) {
                    result.add(new IncidentReplayRow(id, "FAILED", e.getMessage()));
                } catch (IOException | java.sql.SQLException e) {
                    result.add(new IncidentReplayRow(id, "FAILED", "未确认重放成功，请核对数据和死信存储"));
                }
            }
        }
        long verified =
                result.stream().filter(row -> "VERIFIED".equals(row.state())).count();
        return new IncidentReplayResult(verified, result.size() - verified, List.copyOf(result));
    }

    public synchronized Map<String, Object> resumeFromIncident(String taskId, String incidentId) throws Exception {
        var task = store.findTask(taskId);
        if (task == null) throw new IllegalArgumentException("任务不存在");
        var sink = store.findDataSource(task.sinkId);
        if (sink == null) throw new IllegalStateException("目标数据源不存在");
        var entry = incidentPage(taskId).entries().stream()
                .map(JdbcIncidentStore.Entry::incident)
                .filter(item -> item.id().equals(incidentId))
                .findFirst()
                .orElseThrow(() -> new IllegalArgumentException("该任务下未找到死信记录"));
        if (!com.dm8.cdc.sink.jdbc.JdbcEventSinkWriter.targetFingerprint(DiagnosticService.buildJdbcUrl(sink))
                .equals(entry.targetFingerprint())) throw new IllegalStateException("死信目标与当前配置不同");
        var status = getRuntimeStatus(taskId);
        if (isActive(String.valueOf(status.get("status")))
                || status.get("resumeCheckpointId") == null
                || status.get("positionError") != null
                || Boolean.TRUE.equals(status.get("positionResetPending"))) {
            throw new IllegalStateException("仅可对已停止且有兼容检查点的任务执行恢复");
        }
        if (remoteCluster(task) != null) throw new IllegalStateException("远程 Flink 作业的检查点由外部集群管理");
        return requestStart(taskId, true);
    }

    private record InitialReservation(PlatformModels.DataSourceConfig source, PlatformModels.DataSourceConfig sink) {}

    private final Map<String, InitialReservation> initialRuns = Collections.synchronizedMap(new LinkedHashMap<>());

    private record QueuedStart(long requestedAt, boolean requireCheckpoint, String reason) {}

    private final Map<String, QueuedStart> queuedStarts = Collections.synchronizedMap(new LinkedHashMap<>());
    private final Map<String, String> queueFailures = Collections.synchronizedMap(new LinkedHashMap<>());
    private boolean initialPlacementsDiscovered;
    private final int sourceInitialLimit = initialLimit(System.getenv("CDC_MAX_INITIAL_PER_SOURCE"), 1);
    private final int targetInitialLimit = initialLimit(System.getenv("CDC_MAX_INITIAL_PER_TARGET"), 2);
    private final java.util.concurrent.ScheduledExecutorService startScheduler =
            java.util.concurrent.Executors.newSingleThreadScheduledExecutor(r -> {
                var thread = new Thread(r, "cdc-start-queue");
                thread.setDaemon(true);
                return thread;
            });
    private java.util.concurrent.ScheduledFuture<?> startPoll;

    static int initialLimit(String value, int fallback) {
        if (value == null || value.isBlank()) return fallback;
        try {
            int limit = Integer.parseInt(value.strip());
            if (limit >= 1 && limit <= 64) return limit;
        } catch (NumberFormatException ignored) {
        }
        throw new IllegalArgumentException("全量并发配额须为 1–64");
    }

    static boolean needsInitialCapacity(String startupMode) {
        return startupMode == null
                || startupMode.isBlank()
                || java.util.Set.of("initial", "initial-only", "snapshot")
                        .contains(startupMode.strip().toLowerCase(java.util.Locale.ROOT));
    }

    public synchronized Map<String, Object> requestStart(String id) throws Exception {
        return requestStart(id, false);
    }

    public synchronized Map<String, Object> operatorStart(String id, boolean queued, boolean reuseActive)
            throws Exception {
        var task = store.findTask(id);
        if (task == null) throw new IllegalArgumentException("任务不存在");
        if (reuseActive) {
            var state = getRuntimeStatus(id);
            if (isActive(String.valueOf(state.get("status")))) {
                store.setTaskDesiredRunning(id, true);
                return state;
            }
        }
        store.setTaskDesiredRunning(id, true);
        try {
            return queued ? queueStart(id) : requestStart(id);
        } catch (Exception e) {
            try {
                store.setTaskDesiredRunning(id, task.desiredRunning);
            } catch (RuntimeException rollback) {
                e.addSuppressed(rollback);
            }
            throw e;
        }
    }

    private Map<String, Object> requestStart(String id, boolean requireCheckpoint) throws Exception {
        if (closing) throw new IllegalStateException("Runtime is shutting down");
        var task = store.findTask(id);
        if (task == null) throw new IllegalArgumentException("任务不存在");
        if (queuedStarts.containsKey(id)) return queueStart(id, requireCheckpoint);
        queueFailures.remove(id);
        if (!needsInitialCapacity(task.startupMode)) {
            return requireCheckpoint ? startTaskFromCheckpoint(id) : startTask(id);
        }
        var reservation = initialEndpoints(task);
        requireNoRepair(reservation.source, reservation.sink);
        if (isActive(String.valueOf(getRuntimeStatus(id).get("status")))) throw new IllegalStateException("任务正在运行中");
        discoverInitialPlacements();
        releaseFinishedInitialRuns();
        if (initialWaitReason(reservation) == null && queuedStarts.isEmpty())
            return startReserved(id, reservation, requireCheckpoint);
        return queueStart(id, requireCheckpoint);
    }

    public synchronized Map<String, Object> queueStart(String id) {
        return queueStart(id, false);
    }

    public synchronized Map<String, Object> operatorStop(String id) {
        store.setTaskDesiredRunning(id, false);
        return stopTask(id);
    }

    public synchronized void operatorResetPosition(String id) throws IOException {
        if (store.findTask(id) == null) {
            throw new IllegalArgumentException("任务不存在: " + id);
        }
        if (queuedStarts.containsKey(id)) throw new IllegalStateException("请先取消启动排队再重置同步位点");
        store.setTaskDesiredRunning(id, false);
        discardPosition(id);
    }

    private Map<String, Object> queueStart(String id, boolean requireCheckpoint) {
        if (closing) throw new IllegalStateException("Runtime is shutting down");
        var task = store.findTask(id);
        if (task == null) throw new IllegalArgumentException("任务不存在");
        var previous = queuedStarts.get(id);
        if (previous != null) {
            if (requireCheckpoint && !previous.requireCheckpoint) throw new IllegalStateException("该任务已有普通启动请求，请先取消排队");
            return getRuntimeStatus(id);
        }
        var endpoints = initialEndpoints(task);
        var local = runningTasks.get(id);
        if ((local != null && isActive(local.status))
                || (workers != null && workers.remoteGuarded(id))
                || (workerPinned(id)
                        && isActive(String.valueOf(workers.status(id).get("status")))))
            throw new IllegalStateException("任务正在运行或执行状态未确认");
        queueFailures.remove(id);
        if (queuedStarts.size() >= 500) throw new IllegalStateException("启动队列已满");
        String reason = needsInitialCapacity(task.startupMode) ? initialWaitReason(endpoints) : null;
        queuedStarts.put(
                id,
                new QueuedStart(
                        System.currentTimeMillis(), requireCheckpoint, reason == null ? "WAITING_DISPATCH" : reason));
        if (startPoll == null)
            startPoll = startScheduler.scheduleWithFixedDelay(this::drainStarts, 1, 2, TimeUnit.SECONDS);
        return getRuntimeStatus(id);
    }

    private InitialReservation initialEndpoints(PlatformModels.SyncTaskConfig task) {
        var source = store.findDataSource(task.sourceId);
        var sink = store.findDataSource(task.sinkId);
        if (source == null || sink == null || task.tables == null || task.tables.isEmpty())
            throw new IllegalArgumentException("源、目标或同步表配置不完整");
        return new InitialReservation(source, sink);
    }

    private boolean hasInitialCapacity(InitialReservation requested) {
        long sameSource = 0, sameTarget = 0;
        for (var value : initialRuns.values()) {
            if (sameEndpoint(value.source, requested.source)) sameSource++;
            if (sameEndpoint(value.sink, requested.sink)) sameTarget++;
        }
        return sameSource < sourceInitialLimit && sameTarget < targetInitialLimit;
    }

    private String initialWaitReason(InitialReservation requested) {
        if (writesPending(requested.source, requested.sink)) return "REPAIR";
        if (!hasInitialCapacity(requested)) return "SNAPSHOT_CAPACITY";
        for (var active : runningTasks.values()) {
            if (!active.embedded || !"RUNNING".equals(active.status)) continue;
            var phase = CaptureProgress.forJob(active.flinkJobId);
            if (phase == null || phase.phase() != CaptureProgress.Phase.STREAMING) continue;
            var task = store.findTask(active.taskId);
            if (task == null
                    || !sameEndpoint(requested.source, store.findDataSource(task.sourceId))
                            && !sameEndpoint(requested.sink, store.findDataSource(task.sinkId))) continue;
            if (incrementalPressure(
                    String.valueOf(timeline(active, Map.of(), phase).get("state")))) return "INCREMENTAL_PRESSURE";
        }
        return null;
    }

    static boolean incrementalPressure(String state) {
        return "SINK_BACKLOG".equals(state)
                || "SINK_COMMIT_DELAY".equals(state)
                || "CHECKPOINT_FAILURES".equals(state)
                || "CHECKPOINT_STALLED".equals(state);
    }

    private void discoverInitialPlacements() {
        if (initialPlacementsDiscovered) return;
        if (workers != null) {
            for (var task : store.listTasks()) {
                if (!needsInitialCapacity(task.startupMode)
                        || (!workerPinned(task.id) && !workers.remoteGuarded(task.id))) continue;
                var status = workerPinned(task.id) ? workers.status(task.id) : getRuntimeStatus(task.id);
                if (isActive(String.valueOf(status.get("status")))
                        && !"QUEUED".equals(status.get("status"))
                        && !"STREAMING".equals(status.get("capturePhase")))
                    initialRuns.putIfAbsent(task.id, initialEndpoints(task));
            }
        }
        initialPlacementsDiscovered = true;
    }

    private void releaseFinishedInitialRuns() {
        initialRuns.keySet().removeIf(id -> {
            var status = getRuntimeStatus(id);
            return !isActive(String.valueOf(status.get("status"))) || "STREAMING".equals(status.get("capturePhase"));
        });
    }

    private Map<String, Object> startReserved(String id, InitialReservation reservation, boolean requireCheckpoint)
            throws Exception {
        initialRuns.put(id, reservation);
        try {
            var status = requireCheckpoint ? startTaskFromCheckpoint(id) : startTask(id);
            if (!isActive(String.valueOf(status.get("status")))) initialRuns.remove(id);
            return status;
        } catch (Exception e) {
            initialRuns.remove(id);
            throw e;
        }
    }

    synchronized void drainStarts() {
        if (closing) return;
        try {
            discoverInitialPlacements();
            releaseFinishedInitialRuns();
            for (String id : List.copyOf(queuedStarts.keySet())) {
                var task = store.findTask(id);
                if (task == null) {
                    queuedStarts.remove(id);
                    continue;
                }
                try {
                    var reservation = initialEndpoints(task);
                    boolean initial = needsInitialCapacity(task.startupMode);
                    String reason = initial
                            ? initialWaitReason(reservation)
                            : writesPending(reservation.source, reservation.sink) ? "REPAIR" : null;
                    if (reason != null) {
                        queuedStarts.computeIfPresent(
                                id, (key, item) -> new QueuedStart(item.requestedAt, item.requireCheckpoint, reason));
                        continue;
                    }
                    var request = queuedStarts.remove(id);
                    if (isActive(String.valueOf(getRuntimeStatus(id).get("status")))) continue;
                    var result = initial
                            ? startReserved(id, reservation, request.requireCheckpoint)
                            : request.requireCheckpoint ? startTaskFromCheckpoint(id) : startTask(id);
                    if ("FAILED".equals(result.get("status"))) rememberQueueFailure(id, "执行节点拒绝启动，请查看任务诊断");
                } catch (Exception e) {
                    queuedStarts.remove(id);
                    rememberQueueFailure(id, "队列启动失败，请检查任务配置后重试");
                    LOG.warn("Queued start failed for task {}", id, e);
                }
            }
        } catch (RuntimeException e) {
            LOG.warn("Unable to advance the CDC start queue", e);
        } finally {
            if (queuedStarts.isEmpty() && startPoll != null) {
                startPoll.cancel(false);
                startPoll = null;
            }
        }
    }

    public synchronized void confirmInitialComplete(String id) {
        discoverInitialPlacements();
        if (!initialRuns.containsKey(id)) throw new IllegalStateException("任务当前没有占用全量配额");
        var status = getRuntimeStatus(id);
        if (!"RUNNING".equals(status.get("status")) || status.get("capturePhase") != null)
            throw new IllegalStateException("仅可为正在运行且不提供采集阶段的任务确认全量完成");
        initialRuns.remove(id);
    }

    private void rememberQueueFailure(String id, String message) {
        queueFailures.put(id, message);
        if (queueFailures.size() > 500)
            queueFailures.remove(queueFailures.keySet().iterator().next());
    }

    private Map<String, Object> queuedStatus(String id) {
        var queued = queuedStarts.get(id);
        if (queued != null)
            return Map.of(
                    "status",
                    "QUEUED",
                    "queuedAt",
                    queued.requestedAt,
                    "queueReason",
                    queued.reason,
                    "logs",
                    List.of());
        String failure = queueFailures.get(id);
        return failure == null ? null : Map.of("status", "FAILED", "errorMessage", failure, "logs", List.of());
    }

    public synchronized Map<String, Object> startTask(String taskId) throws Exception {
        return startTask(taskId, false);
    }

    synchronized Map<String, Object> startTaskFromCheckpoint(String taskId) throws Exception {
        return startTask(taskId, true);
    }

    private Map<String, Object> startTask(String taskId, boolean requireCheckpoint) throws Exception {
        if (closing) throw new IllegalStateException("Runtime is shutting down");
        if (!Boolean.TRUE.equals(IN_AUTO_HEAL_LAUNCH.get())) {
            cancelAutoHeal(taskId, true);
        } else {
            cancelAutoHeal(taskId, false);
        }
        checkpointDirectory(taskId);
        PlatformModels.SyncTaskConfig task = store.findTask(taskId);
        if (task == null) {
            throw new IllegalArgumentException("任务不存在: " + taskId);
        }
        if (workers != null && workers.remoteGuarded(taskId))
            throw new IllegalStateException("远程作业尚未确认终止，禁止重复启动；请检查 Flink 集群");
        RunningTask existing = runningTasks.get(taskId);
        if (existing != null && isActive(existing.status)) {
            throw new IllegalStateException("任务正在运行中");
        }

        PlatformModels.DataSourceConfig src = store.findDataSource(task.sourceId);
        PlatformModels.DataSourceConfig sink = store.findDataSource(task.sinkId);
        if (src == null || sink == null) {
            throw new IllegalArgumentException("源或目标数据源配置不存在，请重新编辑任务");
        }
        requireNoRepair(src, sink);
        if (task.tables == null || task.tables.isEmpty()) {
            throw new IllegalArgumentException("请至少选择一张需要同步的源表");
        }

        if (task.groupParentId != null) TaskGroups.validateExecution(task, src, sink);
        TargetRouteConflicts.requireGroupIsolation(store, task);

        if (workerPinned(taskId) || task.workerNode != null && !task.workerNode.isBlank()) {
            if (workers == null || task.workerNode == null || task.workerNode.isBlank() || remoteCluster(task) != null)
                throw new IllegalStateException(
                        "Worker assignment cannot be changed to local/remote mode; retain checkpoint ownership");
            if (!workerPinned(taskId)
                    && (Files.exists(checkpointDirectory(taskId).resolve(FINGERPRINT_FILE))
                            || Files.exists(checkpointDirectory(taskId).resolve(SharedCheckpointStorage.BINDING))))
                throw new IllegalStateException(
                        "Local checkpoint history exists; migration requires explicit reset and reconciliation");
            if ("tidb".equalsIgnoreCase(src.type) && !ConnectorTypes.isTiDbCdc(src))
                throw new IllegalArgumentException("TiDB handoff is not yet supported on independent workers");
            return workers.start(task, src, sink, requireCheckpoint);
        }

        boolean tiDbSource = "tidb".equalsIgnoreCase(src.type) && !ConnectorTypes.isTiDbCdc(src);
        PlatformModels.DataSourceConfig handoffKafka = null;
        if (tiDbSource) {
            if (!"true".equalsIgnoreCase(System.getenv("CDC_ENABLE_TIDB"))) {
                throw new IllegalStateException("TiDB 尚未启用，请在联调环境设置 CDC_ENABLE_TIDB=true");
            }
            var handoff = task.tiDbHandoff;
            if (handoff == null || handoff.confirmedAt() <= 0) {
                throw new IllegalStateException("请先确认 TiDB 全量导入");
            }
            handoffKafka = store.findDataSource(handoff.kafkaDataSourceId());
            if (handoffKafka == null) throw new IllegalStateException("交接的 Kafka 数据源已删除");
            com.dm8.cdc.tidb.TiDbHandoff.verifyStart(handoff, handoffKafka);
            if (!handoff.schemas().equals(com.dm8.cdc.tidb.TiDbSchemaCapture.capture(src, task.tables))) {
                throw new IllegalStateException("TiDB 表结构已经变化，请重新准备全量交接");
            }
        }
        if ("doris".equalsIgnoreCase(sink.type) && !"true".equalsIgnoreCase(System.getenv("CDC_ENABLE_DORIS"))) {
            throw new IllegalArgumentException("Doris 尚未启用，请在联调环境设置 CDC_ENABLE_DORIS=true");
        }

        if ("mongodb".equalsIgnoreCase(src.type) && !"true".equalsIgnoreCase(System.getenv("CDC_ENABLE_MONGODB"))) {
            throw new IllegalArgumentException("MongoDB 尚未启用，请在联调环境设置 CDC_ENABLE_MONGODB=true");
        }

        if ("oceanbase".equalsIgnoreCase(src.type) && !"true".equalsIgnoreCase(System.getenv("CDC_ENABLE_OCEANBASE"))) {
            throw new IllegalArgumentException("OceanBase 源尚未启用，请在联调环境设置 CDC_ENABLE_OCEANBASE=true");
        }

        DiagnosticService.ReplicationEndpoint remote = remoteCluster(task);
        if (remote == null) {
            var active = runningTasks.values().stream()
                    .filter(rt -> rt.embedded && (!rt.launcherFinished || isActive(rt.status)))
                    .map(rt -> rt.requestedParallelism)
                    .toList();
            EmbeddedAdmission.require(
                    task.parallelism, active, Runtime.getRuntime().maxMemory(), embeddedTaskLimit, embeddedReserveMiB);
        }
        if (remote != null
                && (Files.exists(checkpointDirectory(taskId).resolve(FINGERPRINT_FILE))
                        || Files.exists(checkpointDirectory(taskId).resolve(SharedCheckpointStorage.BINDING))))
            throw new IllegalStateException(
                    "Local checkpoint history exists; remote migration requires explicit reset and reconciliation");
        if ("debezium".equals(src.captureEngine) || "kingbase".equalsIgnoreCase(src.type)) {
            if (task.parallelism != 1 || remote != null) {
                throw new IllegalArgumentException("Debezium 直连任务仅支持内置 Flink，且并行度须为 1");
            }
            if (java.util.Set.of("kafka", "doris").contains(sink.type)) {
                throw new IllegalArgumentException("Debezium 直连任务仅支持 StarRocks 或 JDBC 目标");
            }
        }
        SourceConnectorManager.validateInstalled(src);
        String rawYaml = PipelineYamlBuilder.buildYaml(src, sink, task, false, handoffKafka);

        // Persist only the masked configuration. The execution YAML stays in memory.
        if (!tiDbSource) {
            task.generatedYaml = PipelineYamlBuilder.buildYaml(src, sink, task, true);
            store.saveTask(task);
        }
        if (!tiDbSource && ConnectorTypes.hasJdbcTarget(sink.type)) {
            var namespaces = new java.util.TreeSet<String>();
            for (String table : task.tables) {
                String trimmed = table.trim();
                if (trimmed.isEmpty()) continue;
                String route = PipelineYamlBuilder.resolveTargetTable(task, sink.type, trimmed);
                namespaces.add(route.substring(0, route.lastIndexOf('.')));
            }
            diagnosticService.requireTargetNamespaces(sink, namespaces);
        }

        Configuration flinkCfg = FlinkRecovery.jobConfiguration();
        flinkCfg.setString("taskmanager.numberOfTaskSlots", String.valueOf(Math.max(4, task.parallelism * 2)));
        Optional<SharedCheckpointStorage.Checkpoint> resume = Optional.empty();
        if (remote != null) {
            flinkCfg.setString("rest.address", remote.host());
            flinkCfg.setString("rest.port", String.valueOf(remote.port()));
        } else {
            flinkCfg.set(RestOptions.ADDRESS, "127.0.0.1");
            flinkCfg.set(RestOptions.BIND_ADDRESS, "127.0.0.1");
            Path checkpointDir = checkpointDirectory(taskId);
            String fingerprint = positionFingerprint(task, src, sink);
            if (sharedCheckpoints != null) {
                resume = sharedCheckpoints.prepare(flinkCfg, taskId, checkpointDir, fingerprint);
            } else {
                SharedCheckpointStorage.requireLocal(checkpointDir);
                requireCompatiblePosition(checkpointDir, fingerprint);
                resume = FlinkRecovery.enableRetainedCheckpoints(flinkCfg, checkpointDir)
                        .map(c -> new SharedCheckpointStorage.Checkpoint(
                                c.id(), c.directory().toUri().toString(), c.completedAt()));
                Files.writeString(checkpointDir.resolve(FINGERPRINT_FILE), fingerprint, StandardCharsets.UTF_8);
            }
        }

        if (requireCheckpoint && resume.isEmpty()) throw new IllegalStateException("检查点已不可用，未启动任务");
        if (remote != null && workers != null) workers.guardRemote(taskId, task.remoteFlinkCluster, "PENDING");
        RunningTask rt = new RunningTask(taskId);
        rt.activeSource = copyDataSource(src);
        rt.activeSink = copyDataSource(sink);
        rt.embedded = remote == null;
        if (remote != null) {
            try {
                rt.diagnosticsEndpoint = CompletableFuture.completedFuture(
                        new URI("http", null, remote.host(), remote.port(), null, null, null));
            } catch (URISyntaxException invalidAddress) {
                LOG.debug("No HTTP diagnostics endpoint for remote task {}", taskId);
            }
        }
        resume.ifPresent(checkpoint -> {
            rt.restoredCheckpointId = checkpoint.id();
            rt.restoredCheckpointTime = checkpoint.completedAt();
        });
        rt.requestedParallelism = task.parallelism;
        rt.flushIntervalMs = task.flushIntervalMs;
        if (remote == null && "starrocks".equalsIgnoreCase(sink.type)) {
            var label = java.util.regex.Pattern.compile(
                            "(?m)^  sink\\.label-prefix: \"(dsp_[0-9a-f]{32}_[0-9a-f]{16})\"$")
                    .matcher(rawYaml);
            if (label.find()) rt.starRocksRun = label.group(1);
        }
        if (task.postgresFencing) {
            rt.lease = PostgresLeaseSession.open(sink, taskId, () -> {
                synchronized (rt) {
                    if (!isActive(rt.status)) return;
                    rt.cancelRequested.set(true);
                    rt.status = "STOPPING";
                    rt.errorMessage = "PostgreSQL lease lost; execution cancellation requested";
                }
                JobClient client = rt.jobClient;
                if (client != null) client.cancel();
            });
        }
        if (task.starRocksFencing) {
            if (!"starrocks".equalsIgnoreCase(sink.type)) {
                throw new IllegalArgumentException("StarRocks 写入围栏仅适用于 StarRocks 目标数据源");
            }
            String metaUrl = System.getenv("CDC_META_DB_URL");
            if (metaUrl == null || metaUrl.isBlank()) {
                throw new IllegalStateException("启用 StarRocks 写入围栏必须配置协调库 CDC_META_DB_URL");
            }
            rt.starRocksLease = new StarRocksFencing.LeaseSession(
                    metaUrl.trim(),
                    System.getenv("CDC_META_DB_USER"),
                    System.getenv("CDC_META_DB_PASSWORD"),
                    taskId,
                    () -> {
                        synchronized (rt) {
                            if (!isActive(rt.status)) return;
                            rt.cancelRequested.set(true);
                            rt.status = "STOPPING";
                            rt.errorMessage = "StarRocks fencing lease lost; execution cancellation requested";
                        }
                        JobClient client = rt.jobClient;
                        if (client != null) client.cancel();
                    });
        }
        String jobYaml = rt.lease == null
                ? rawYaml
                : rawYaml.replace(
                        "  sink.postgres-fence: MANAGED_LEASE_REQUIRED\n",
                        "  sink.postgres-fence: " + rt.lease.fence().encode() + "\n");
        if (rt.starRocksLease != null) {
            String fencedPrefix = rt.starRocksLease.fence().labelPrefix();
            jobYaml = jobYaml.replaceFirst(
                    "(?m)^  sink\\.label-prefix: .*$",
                    "  sink.label-prefix: " + PipelineYamlBuilder.yamlScalar(fencedPrefix));
            rt.starRocksRun = fencedPrefix;
        }
        if (task.dlqEnabled && remote == null) {
            jobYaml = jobYaml.replace(
                    "  sink.dlq-enabled: true\n",
                    "  sink.dlq-enabled: true\n"
                            + "  sink.dlq-task-id: " + PipelineYamlBuilder.yamlScalar(taskId) + "\n"
                            + "  sink.dlq-directory: " + PipelineYamlBuilder.yamlScalar(incidentRoot.toString())
                            + "\n");
        }
        final String executionYaml = jobYaml;
        runningTasks.put(taskId, rt);
        if (rt.starRocksRun != null) observedStarRocksRuns.put(rt.starRocksRun, rt);
        if (remote != null) {
            rt.appendLog("[WARN] 远程 Flink 集群的检查点保留与恢复不由控制台托管，停止后再次启动按启动模式 " + task.startupMode + " 重新开始");
        } else {
            rt.appendLog(resume.map(c -> "[INFO] 从检查点 #" + c.id() + "（"
                            + TIME_FMT.format(Instant.ofEpochMilli(c.completedAt())) + " 完成）恢复同步位点")
                    .orElse("[INFO] 没有可恢复的检查点，按启动模式 " + task.startupMode + " 全新启动"));
        }
        rt.appendLog("[INFO] 正在解析 Flink CDC 3.7.0 Pipeline YAML 并提交作业...");
        boolean positionManaged = remote == null;

        Thread launcher = new Thread(
                () -> {
                    try {
                        if (rt.cancelRequested.get()) {
                            clearUnsubmittedRemote(taskId, remote);
                            rt.status = "STOPPED";
                            rt.appendLog("[INFO] 作业在提交前已被用户取消");
                            return;
                        }
                        YamlPipelineDefinitionParser parser = new YamlPipelineDefinitionParser();
                        PipelineDef pipelineDef = parser.parse(executionYaml, FlinkRecovery.pipelineConfiguration());

                        FlinkPipelineComposer composer;
                        if (remote != null) {
                            composer = FlinkPipelineComposer.ofRemoteCluster(flinkCfg, Collections.emptyList());
                            rt.appendLog("[INFO] 提交至远程 Flink 集群: " + remote.host() + ":" + remote.port());
                        } else {
                            composer = FlinkPipelineComposer.ofMiniCluster(flinkCfg, Collections.emptyList());
                            rt.appendLog("[INFO] 使用内置 Flink 2.2 MiniCluster 启动 CDC 3.7.0 Pipeline...");
                        }

                        composer.compose(pipelineDef);
                        if (rt.cancelRequested.get()) {
                            clearUnsubmittedRemote(taskId, remote);
                            rt.status = "STOPPED";
                            rt.appendLog("[INFO] 作业在启动前已被用户取消");
                            return;
                        }
                        JobClient client = remote == null
                                ? submitObservedLocal(composer.getEnv(), task.name, rt)
                                : composer.getEnv().executeAsync(task.name);
                        rt.flinkJobId = client.getJobID().toHexString();
                        rt.jobClient = client;
                        if (remote != null && workers != null)
                            workers.guardRemote(taskId, task.remoteFlinkCluster, rt.flinkJobId);
                        // Register before honouring a concurrent stop so the job always reaches a terminal status.
                        client.getJobExecutionResult()
                                .whenComplete((res, err) -> recordCompletion(rt, task.name, positionManaged, err));
                        if (rt.cancelRequested.get()) {
                            rt.appendLog("[INFO] 检测到启动期间的停止请求，立即取消作业 " + rt.flinkJobId);
                            try {
                                client.cancel().get(10, TimeUnit.SECONDS);
                            } catch (Exception e) {
                                rt.appendLog("[WARN] 尚未确认作业已停止: " + e.getMessage());
                            }
                            return;
                        }
                        rt.appendLog("[INFO] 作业已提交，等待 Flink 启动。JobID = " + rt.flinkJobId);
                        LOG.info("Task {} started with Flink JobID {}", task.name, rt.flinkJobId);
                    } catch (Throwable e) {
                        boolean shouldAutoHeal = false;
                        synchronized (rt) {
                            if (remote != null && workers != null && workers.remoteGuarded(taskId)) {
                                rt.status = "UNKNOWN";
                                rt.errorMessage = "远程提交结果未知，必须确认 Flink 作业状态";
                            } else if (rt.cancelRequested.get() && rt.jobClient == null) {
                                rt.status = "STOPPED";
                                rt.appendLog("[INFO] 作业在提交过程中已被用户取消: " + e.getMessage());
                            } else {
                                rt.status = "FAILED";
                                rt.errorMessage = rootCauseMessage(e);
                                rt.failureStage = "LAUNCH";
                                rt.failureAt = System.currentTimeMillis();
                                rt.appendLog("[ERROR] 启动失败: " + rt.errorMessage);
                                shouldAutoHeal = true;
                            }
                        }
                        LOG.error("Failed to start task {}", task.name, e);
                        if (shouldAutoHeal) {
                            maybeScheduleAutoHeal(rt, positionManaged, e);
                        }
                    } finally {
                        rt.launcherFinished = true;
                        if (rt.jobClient == null && rt.starRocksRun != null)
                            observedStarRocksRuns.remove(rt.starRocksRun, rt);
                        if (rt.lease != null && (rt.jobClient == null || !isActive(rt.status))) rt.lease.close();
                        if (rt.starRocksLease != null && (rt.jobClient == null || !isActive(rt.status)))
                            rt.starRocksLease.close();
                    }
                },
                "task-launcher-" + taskId);
        launcher.setDaemon(true);
        try {
            launcher.start();
        } catch (RuntimeException | Error e) {
            if (rt.lease != null) rt.lease.close();
            if (rt.starRocksLease != null) rt.starRocksLease.close();
            rt.launcherFinished = true;
            rt.status = "FAILED";
            throw e;
        }

        return getRuntimeStatus(taskId);
    }

    private void clearUnsubmittedRemote(String taskId, DiagnosticService.ReplicationEndpoint remote)
            throws IOException {
        if (remote != null && workers != null) workers.clearRemote(taskId);
    }

    private void recordCompletion(RunningTask rt, String taskName, boolean positionManaged, Throwable error) {
        if (rt.lease != null) rt.lease.close();
        if (rt.starRocksLease != null) rt.starRocksLease.close();
        if (rt.starRocksRun != null) observedStarRocksRuns.remove(rt.starRocksRun, rt);
        synchronized (rt) {
            if (!positionManaged && workers != null && workers.remoteGuarded(rt.taskId)) {
                // A failed remote client future is not proof the remote job stopped.
                if (error == null) {
                    try {
                        if (workers.clearRemoteIfJob(rt.taskId, rt.flinkJobId)) {
                            rt.flinkStatus = JobStatus.FINISHED;
                            rt.status = "FINISHED";
                        }
                    } catch (IOException e) {
                        rt.status = "UNKNOWN";
                    }
                } else {
                    rt.status = "UNKNOWN";
                    rt.errorMessage = "远程作业结果未确认，请检查 Flink 集群";
                }
                return;
            }
            if (error == null) {
                rt.flinkStatus = JobStatus.FINISHED;
                rt.status = "FINISHED";
                rt.appendLog("[INFO] 作业运行完成");
                return;
            }
            String message = error.getCause() != null ? error.getCause().getMessage() : error.getMessage();
            if (rt.cancelRequested.get()
                    || "STOPPING".equals(rt.status)
                    || rt.flinkStatus == JobStatus.CANCELED
                    || (message != null && message.contains("CANCELED"))) {
                rt.flinkStatus = JobStatus.CANCELED;
                rt.status = "STOPPED";
                rt.appendLog(positionManaged ? "[INFO] 同步作业已停止，已保留最近完成的检查点" : "[INFO] 同步作业已停止");
                return;
            }
            rt.flinkStatus = JobStatus.FAILED;
            rt.status = "FAILED";
            rt.errorMessage = rootCauseMessage(error);
            rt.failureStage = "EXECUTION";
            rt.failureAt = System.currentTimeMillis();
            rt.appendLog("[ERROR] 作业异常终止: " + rt.errorMessage);
            LOG.error("Task {} failed", taskName, error);
        }
        maybeScheduleAutoHeal(rt, positionManaged, error);
    }

    /**
     * 当作业因临时网络或目的库故障失败（含达到 Flink 内部 10 次重启上限）后，
     * 自动按指数退避持续调度断点续传，直至故障恢复或运维显式停止任务。
     */
    void maybeScheduleAutoHeal(RunningTask rt, boolean positionManaged, Throwable error) {
        if (closing || !autoHealPolicy.enabled() || !positionManaged || rt == null || rt.cancelRequested.get()) {
            return;
        }
        PlatformModels.SyncTaskConfig latest = store.findTask(rt.taskId);
        if (latest == null || !latest.desiredRunning) {
            return;
        }
        String errMsg = rt.errorMessage;
        if (!autoHealPolicy.isRecoverable(error, errMsg)) {
            return;
        }
        scheduleAutoHealAttempt(rt.taskId, rt, errMsg, rt.startedAt);
    }

    private void scheduleAutoHealAttempt(String taskId, RunningTask rt, String reason, long lastStartedAt) {
        if (closing) return;
        AutoHealState state = autoHealStates.computeIfAbsent(taskId, k -> new AutoHealState());
        long delayMs;
        int attempt;
        long nextRetryAt;
        synchronized (state) {
            if (closing) return;
            if (state.future != null) {
                state.future.cancel(false);
                state.future = null;
            }
            long now = System.currentTimeMillis();
            if (lastStartedAt > 0 && now - lastStartedAt >= autoHealPolicy.stableResetMs()) {
                state.attempts = 0;
            }
            attempt = ++state.attempts;
            delayMs = autoHealPolicy.nextDelayMs(attempt);
            nextRetryAt = now + delayMs;
            state.scheduled = true;
            state.nextRetryAt = nextRetryAt;
            state.reason = reason;
            int scheduledAttempt = attempt;
            state.future = autoHealScheduler.schedule(
                    () -> executeAutoHeal(taskId, scheduledAttempt), delayMs, TimeUnit.MILLISECONDS);
        }
        long delaySec = Math.max(1L, (delayMs + 999L) / 1000L);
        String nextAtStr = TIME_FMT.format(Instant.ofEpochMilli(nextRetryAt));
        if (rt != null) {
            synchronized (rt) {
                rt.appendLog("[WARN] 检测到可恢复的网络/目标库故障，已进入持续自动退避恢复（第 "
                        + attempt
                        + " 次），将于 "
                        + delaySec
                        + " 秒后（"
                        + nextAtStr
                        + "）自动断点续传");
            }
        }
        LOG.warn(
                "[AutoHeal] Scheduled attempt #{} for task {} in {}s (at {}), reason={}",
                attempt,
                taskId,
                delaySec,
                nextAtStr,
                reason);
    }

    private void executeAutoHeal(String taskId, int scheduledAttempt) {
        if (closing) return;
        AutoHealState state = autoHealStates.get(taskId);
        if (state != null) {
            synchronized (state) {
                if (state.attempts != scheduledAttempt || !state.scheduled) {
                    return;
                }
                state.scheduled = false;
                state.nextRetryAt = 0L;
                state.future = null;
            }
        }
        PlatformModels.SyncTaskConfig latest = store.findTask(taskId);
        if (latest == null || !latest.desiredRunning) {
            cancelAutoHeal(taskId, true);
            return;
        }
        try {
            boolean hasCheckpoint = hasRetainedCheckpoint(taskId);
            IN_AUTO_HEAL_LAUNCH.set(Boolean.TRUE);
            try {
                synchronized (this) {
                    if (closing) return;
                    PlatformModels.SyncTaskConfig rechecked = store.findTask(taskId);
                    if (rechecked == null || !rechecked.desiredRunning) {
                        cancelAutoHeal(taskId, true);
                        return;
                    }
                    RunningTask existing = runningTasks.get(taskId);
                    if (existing != null && isActive(existing.status)) {
                        return;
                    }
                    LOG.info(
                            "[AutoHeal] Executing attempt #{} for task {} ({}, hasCheckpoint={})",
                            scheduledAttempt,
                            taskId,
                            rechecked.name,
                            hasCheckpoint);
                    requestStart(taskId, hasCheckpoint);
                }
            } finally {
                IN_AUTO_HEAL_LAUNCH.set(Boolean.FALSE);
            }
        } catch (Throwable e) {
            String msg = rootCauseMessage(e);
            LOG.warn("[AutoHeal] Attempt #{} for task {} failed synchronously: {}", scheduledAttempt, taskId, msg);
            if (autoHealPolicy.isRecoverable(e, msg)) {
                scheduleAutoHealAttempt(taskId, runningTasks.get(taskId), msg, 0L);
            }
        }
    }

    boolean isAutoHealScheduled(String taskId) {
        AutoHealState state = autoHealStates.get(taskId);
        if (state == null) return false;
        synchronized (state) {
            return state.scheduled;
        }
    }

    int autoHealAttempt(String taskId) {
        AutoHealState state = autoHealStates.get(taskId);
        if (state == null) return 0;
        synchronized (state) {
            return state.attempts;
        }
    }

    void cancelAutoHeal(String taskId, boolean resetAttempts) {
        if (taskId == null) return;
        AutoHealState state = autoHealStates.get(taskId);
        if (state == null) return;
        synchronized (state) {
            if (state.future != null) {
                state.future.cancel(false);
                state.future = null;
            }
            state.scheduled = false;
            state.nextRetryAt = 0L;
            if (resetAttempts) {
                state.attempts = 0;
                state.reason = null;
                autoHealStates.remove(taskId, state);
            }
        }
    }

    /**
     * 作业失败时展示的根因：异常链最底层的异常类与消息。重启次数耗尽时 Flink 把根因包在
     * "Recovery is suppressed by ..." 之下，此时附加重启上限说明。
     */
    static String rootCauseMessage(Throwable error) {
        boolean restartsExhausted = false;
        Throwable root = error;
        java.util.Set<Throwable> seen = Collections.newSetFromMap(new java.util.IdentityHashMap<>());
        while (seen.add(root)) {
            String message = root.getMessage();
            if (message != null && message.contains("Recovery is suppressed")) {
                restartsExhausted = true;
            }
            if (root.getCause() == null) {
                break;
            }
            root = root.getCause();
        }
        String cause = root.getMessage() == null
                ? root.getClass().getName()
                : root.getClass().getSimpleName() + ": " + root.getMessage();
        return restartsExhausted ? "已达到自动重启上限（" + FlinkRecovery.MAX_RESTART_ATTEMPTS + " 次），根因: " + cause : cause;
    }

    public synchronized Map<String, Object> stopTask(String taskId) {
        cancelAutoHeal(taskId, true);
        if (queuedStarts.remove(taskId) != null) return getRuntimeStatus(taskId);
        queueFailures.remove(taskId);
        if (workerPinned(taskId)) return workers.stop(taskId);
        RunningTask rt = runningTasks.get(taskId);
        if (rt == null && workers != null && workers.remoteGuarded(taskId)) return getRuntimeStatus(taskId);
        if (rt == null) {
            return getRuntimeStatus(taskId);
        }
        synchronized (rt) {
            if (!isActive(rt.status)) return getRuntimeStatus(taskId);
            rt.cancelRequested.set(true);
            rt.status = "STOPPING";
        }
        JobClient client = rt.jobClient;
        if (client != null) {
            rt.appendLog("[INFO] 正在发送取消信号停止 Flink CDC 作业...");
            try {
                client.cancel().get(15, TimeUnit.SECONDS);
                rt.appendLog("[INFO] Flink 已接受取消请求 (JobID=" + rt.flinkJobId + ")");
            } catch (Exception e) {
                rt.appendLog("[WARN] 尚未确认作业已停止: " + e.getMessage());
            }
        } else {
            rt.appendLog("[INFO] 作业仍在提交中，提交完成后立即取消");
        }
        return getRuntimeStatus(taskId);
    }

    /** 停止任务并从内存运行态注册表中彻底移除（任务删除时调用，避免内存泄漏）。 */
    public synchronized void removeTask(String taskId) {
        requireTaskEndpointsAvailable(store.findTask(taskId));
        String status = String.valueOf(stopTask(taskId).get("status"));
        if (isActive(status)) {
            throw new IllegalStateException("请等待作业停止后再删除任务");
        }
        runningTasks.remove(taskId);
    }

    /** 是否仍有作业在运行、恢复或停止中；对账修复与启停判断共用此定义。 */
    public static boolean isActive(String status) {
        if (status == null) {
            return false;
        }
        return switch (status) {
            case "QUEUED", "STARTING", "RUNNING", "RESTARTING", "STOPPING", "FAILING", "UNKNOWN" -> true;
            default -> false;
        };
    }

    /**
     * 解析并校验任务的远程 Flink 集群地址（host:port）；为空表示使用内置 MiniCluster。
     */
    public static DiagnosticService.ReplicationEndpoint remoteCluster(PlatformModels.SyncTaskConfig task) {
        String address = task.remoteFlinkCluster;
        if (address == null || address.isBlank()) {
            return null;
        }
        return DiagnosticService.hostPortEndpoint(address, "远程 Flink 集群地址须为 host:port（如 flink-jm:8081）");
    }

    /**
     * 远程集群会收到含明文密码的执行 YAML，因此只有管理员可以设置或修改该地址；其他角色保存任务时
     * 必须保持原值（新建或克隆任务即为空）。同时把地址规范化为去空白的 host:port 并校验。
     */
    public static void authorizeRemoteCluster(
            String role, PlatformModels.SyncTaskConfig incoming, PlatformModels.SyncTaskConfig existing) {
        String requested = incoming.remoteFlinkCluster == null ? "" : incoming.remoteFlinkCluster.trim();
        String current =
                existing == null || existing.remoteFlinkCluster == null ? "" : existing.remoteFlinkCluster.trim();
        if (!requested.equals(current) && !"ADMIN".equalsIgnoreCase(role)) {
            throw new SecurityException("仅管理员可以设置或修改远程 Flink 集群地址");
        }
        incoming.remoteFlinkCluster = requested;
        remoteCluster(incoming);
        String node = incoming.workerNode == null ? "" : incoming.workerNode.trim();
        String old = existing == null || existing.workerNode == null ? "" : existing.workerNode.trim();
        if (!node.equals(old) && !"ADMIN".equalsIgnoreCase(role)) throw new SecurityException("仅管理员可配置执行节点");
        if (!node.isEmpty() && (!node.matches("[A-Za-z0-9_-]{1,64}") || !requested.isEmpty()))
            throw new IllegalArgumentException("Worker ID 非法，或同时设置了远程 Flink");
        incoming.workerNode = node;
        boolean wasFenced = existing != null && existing.postgresFencing;
        if (incoming.postgresFencing != wasFenced && !"ADMIN".equalsIgnoreCase(role))
            throw new SecurityException("仅管理员可启用 PostgreSQL fencing");
        if (wasFenced && !incoming.postgresFencing) throw new IllegalArgumentException("已启用 fencing 的任务不能降级为无隔离执行");
        boolean wasSrFenced = existing != null && existing.starRocksFencing;
        if (incoming.starRocksFencing != wasSrFenced && !"ADMIN".equalsIgnoreCase(role))
            throw new SecurityException("仅管理员可启用 StarRocks fencing");
        if (wasSrFenced && !incoming.starRocksFencing)
            throw new IllegalArgumentException("已启用 StarRocks fencing 的任务不能降级为无隔离执行");
    }

    /** 管理员重置同步位点：删除任务的全部保留检查点，下次启动按启动模式重新开始。 */
    public void discardPosition(String taskId) throws IOException {
        cancelAutoHeal(taskId, true);
        var lock = taskLock(taskId);
        lock.lock();
        try {
            boolean pinned;
            synchronized (this) {
                if (workers != null && workers.remoteGuarded(taskId)) throw new IllegalStateException("远程作业尚未确认终止");
                pinned = workerPinned(taskId);
            }
            if (pinned) {
                // Execute remote Worker HTTP calls outside the global TaskRunnerService monitor
                if (!WorkerDispatch.terminal(workers.status(taskId)))
                    throw new IllegalStateException("Worker stop not confirmed");
                if (!WorkerDispatch.terminal(workers.reset(taskId)))
                    throw new IllegalStateException("Worker reset not confirmed");
                return;
            }
            synchronized (this) {
                RunningTask rt = runningTasks.get(taskId);
                if (rt != null && isActive(rt.status)) {
                    throw new IllegalStateException("请先停止任务再重置同步位点");
                }
                SharedCheckpointStorage.requireLocal(
                        checkpointDirectory(taskId)); // no automatic deletion of shared state
                FlinkRecovery.deleteRecursively(checkpointDirectory(taskId));
            }
        } finally {
            lock.unlock();
        }
    }

    /** Configuration saves must never mutate retained checkpoints. Compatibility is checked on start. */
    public synchronized void reconcilePosition(String taskId) throws IOException {
        checkpointDirectory(taskId);
    }

    Path checkpointDirectory(String taskId) {
        if (taskId == null || !taskId.matches("[A-Za-z0-9_-][A-Za-z0-9._-]{0,127}")) {
            throw new IllegalArgumentException("非法任务 ID: " + taskId);
        }
        return checkpointRoot.resolve(taskId);
    }

    /** Fail closed without moving checkpoint files (Flink state handles can contain absolute paths). */
    static void requireCompatiblePosition(Path checkpointDir, String fingerprint) throws IOException {
        if (Files.isDirectory(checkpointDir)
                && !fingerprint.equals(readFingerprint(checkpointDir))
                && FlinkRecovery.newestComplete(checkpointDir).isPresent()) {
            throw new IllegalStateException("同步配置与保留检查点不匹配。旧位点已保留；请还原配置，或由管理员明确重置位点后重新启动");
        }
    }

    private static String readFingerprint(Path checkpointDir) throws IOException {
        Path file = checkpointDir.resolve(FINGERPRINT_FILE);
        return Files.isRegularFile(file)
                ? Files.readString(file, StandardCharsets.UTF_8).trim()
                : null;
    }

    /**
     * 决定检查点能否继续使用的配置指纹：源与目标的连接身份、同步表、目标库/表名路由、字段与行转换、
     * 主键、启动模式、并行度和 DDL 演进方式。刷新间隔、批量大小、限速等调优参数不参与。
     */
    static String positionFingerprint(
            PlatformModels.SyncTaskConfig task,
            PlatformModels.DataSourceConfig src,
            PlatformModels.DataSourceConfig sink) {
        Map<String, Object> identity = new LinkedHashMap<>();
        if (task.postgresFencing) identity.put("postgresFencing", true);
        if (task.starRocksFencing) identity.put("starRocksFencing", true);
        identity.put("source", endpointIdentity(src));
        if ("postgres".equalsIgnoreCase(src.type) || "postgresql".equalsIgnoreCase(src.type))
            identity.put("postgresTableIdMode", "database-schema-table-v1");
        identity.put("sink", endpointIdentity(sink));
        identity.put(
                "tables",
                task.tables == null ? List.of() : task.tables.stream().sorted().toList());
        identity.put("targetDatabase", task.targetDatabase);
        identity.put("tablePrefix", task.tablePrefix);
        identity.put("lowerCaseTableName", task.lowerCaseTableName);
        identity.put("customMappings", task.customMappings);
        identity.put("tableColumns", task.tableColumns);
        identity.put("tablePrimaryKeys", task.tablePrimaryKeys);
        identity.put("startupMode", task.startupMode);
        identity.put("specificScn", task.specificScn);
        identity.put("schemaChangeEnabled", task.schemaChangeEnabled);
        identity.put("parallelism", task.parallelism);
        identity.put("cityTagColumn", task.cityTagColumn);
        identity.put("cityTagValue", task.cityTagValue);
        identity.put("cityNameColumn", task.cityNameColumn);
        identity.put("cityNameValue", task.cityNameValue);
        identity.put("appendCityTagToPrimaryKey", task.appendCityTagToPrimaryKey);
        identity.put("customProjection", task.customProjection);
        identity.put("rowFilter", task.rowFilter);
        identity.put("tiDbHandoff", task.tiDbHandoff);
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256").digest(FINGERPRINT_MAPPER.writeValueAsBytes(identity));
            return HexFormat.of().formatHex(digest);
        } catch (JsonProcessingException | NoSuchAlgorithmException e) {
            throw new IllegalStateException("无法计算同步位点指纹", e);
        }
    }

    private static Map<String, Object> endpointIdentity(PlatformModels.DataSourceConfig ds) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("id", ds.id);
        m.put("type", ds.type);
        m.put("captureEngine", ds.captureEngine);
        m.put("host", ds.host);
        m.put("port", ds.port);
        m.put("loadUrl", ds.loadUrl);
        m.put("uri", ds.uri);
        m.put("databaseName", ds.databaseName);
        if (ds.jdbcParameters != null && !ds.jdbcParameters.isEmpty())
            m.put("jdbcParameters", JdbcConnectionOptions.normalized(ds));
        String zone = DiagnosticService.serverTimeZone(ds);
        if (!"Asia/Shanghai".equals(zone)) m.put("serverTimeZone", zone);
        return m;
    }

    public record StartPreflight(
            String mode,
            Long checkpointId,
            Long checkpointTime,
            boolean blocked,
            String message,
            String sourceReadiness) {}

    StartPreflight previewPosition(PlatformModels.SyncTaskConfig current, PlatformModels.SyncTaskConfig draft) {
        var configured = readNextStartPosition(current.id);
        var oldSource = store.findDataSource(current.sourceId);
        var oldTarget = store.findDataSource(current.sinkId);
        var newSource = store.findDataSource(draft.sourceId);
        var newTarget = store.findDataSource(draft.sinkId);
        if (newSource == null || newTarget == null || draft.tables == null || draft.tables.isEmpty())
            return new StartPreflight("BLOCKED", null, null, true, "源、目标或同步表配置不完整", "NOT_CHECKED");
        if (remoteCluster(draft) != null
                || draft.workerNode != null && !draft.workerNode.isBlank()
                || !Boolean.TRUE.equals(configured.get("positionManaged")))
            return new StartPreflight("EXTERNAL", null, null, false, "位点由执行节点管理，请在启动前核对", "NOT_CHECKED");
        Long checkpoint = (Long) configured.get("resumeCheckpointId");
        Long completed = (Long) configured.get("resumeCheckpointTime");
        if (configured.get("positionError") != null || Boolean.TRUE.equals(configured.get("positionResetPending")))
            return new StartPreflight(
                    "VERIFY_POSITION", checkpoint, completed, false, "现有位点与已保存配置不匹配或不可读，请重新核对位点", "NOT_CHECKED");
        if (oldSource == null || oldTarget == null)
            return new StartPreflight("VERIFY_POSITION", null, null, false, "原数据源已缺失，替换后请核对旧位点", "NOT_CHECKED");
        boolean same = positionFingerprint(current, oldSource, oldTarget)
                .equals(positionFingerprint(draft, newSource, newTarget));
        if (checkpoint != null)
            return same
                    ? new StartPreflight(
                            "RESUME", checkpoint, completed, false, "现有检查点与草稿配置匹配，恢复时仍需验证源端位点", "NOT_CHECKED")
                    : new StartPreflight(
                            "POSITION_CHANGE",
                            checkpoint,
                            completed,
                            false,
                            "草稿与现有检查点不兼容。保存后需还原兼容配置或处理旧位点，再按草稿启动模式执行",
                            "NOT_CHECKED");
        boolean full = draft.startupMode == null
                || draft.startupMode.isBlank()
                || "initial".equalsIgnoreCase(draft.startupMode);
        return new StartPreflight(
                full ? "FULL" : "CONFIGURED",
                null,
                null,
                false,
                full ? "当前没有可恢复检查点，下次启动将执行全量快照" : "当前没有可恢复检查点，将按草稿的启动模式执行",
                "NOT_CHECKED");
    }

    /** A read-only check. Start still revalidates the checkpoint under the task lock. */
    public StartPreflight startPreflight(String taskId) {
        var task = store.findTask(taskId);
        if (task == null) throw new IllegalArgumentException("任务不存在");
        var src = store.findDataSource(task.sourceId);
        var sink = store.findDataSource(task.sinkId);
        if (src == null || sink == null || task.tables == null || task.tables.isEmpty())
            return new StartPreflight("BLOCKED", null, null, true, "源、目标或同步表配置不完整", "NOT_CHECKED");
        if (workers != null && workers.remoteGuarded(taskId))
            return new StartPreflight("BLOCKED", null, null, true, "远程作业尚未确认终止，请先核对 Flink 集群。", "NOT_CHECKED");
        var position = readNextStartPosition(taskId);
        if (position.get("positionError") != null || Boolean.TRUE.equals(position.get("positionResetPending")))
            return new StartPreflight("BLOCKED", null, null, true, "检查点不可读或与当前配置不兼容。请核对配置和检查点目录。", "NOT_CHECKED");
        Long checkpoint = (Long) position.get("resumeCheckpointId");
        Long completedAt = (Long) position.get("resumeCheckpointTime");
        boolean managed = Boolean.TRUE.equals(position.get("positionManaged"));
        String startup = task.startupMode == null || task.startupMode.isBlank() ? "initial" : task.startupMode;
        String mode = !managed
                ? "EXTERNAL"
                : checkpoint != null ? "RESUME" : "initial".equalsIgnoreCase(startup) ? "FULL" : "CONFIGURED";
        String message =
                switch (mode) {
                    case "EXTERNAL" -> "检查点由 Worker 或远程 Flink 管理，请在执行节点核对位点。";
                    case "RESUME" -> "找到配置匹配的检查点；源端是否仍保留该位点需在恢复时验证。";
                    case "FULL" -> "没有可恢复的检查点，下次启动将执行全量快照。";
                    default -> "没有可恢复的检查点，将按任务配置的启动模式 " + startup + " 执行。";
                };
        var diagnostic = diagnosticService.checkDataSource(src);
        // Source status is advisory here: a console-to-source probe may differ from the worker's network path.
        String source = !diagnostic.ok ? "UNREACHABLE" : diagnostic.cdcReady ? "READY" : "CHECK_REQUIRED";
        String type = src.type == null ? "" : src.type.strip().toLowerCase(java.util.Locale.ROOT);
        if (checkpoint != null && diagnostic.ok && ("kingbase".equals(type) || "postgres".equals(type))) {
            var slot = diagnosticService.restoreSlotStatus(
                    src, type, PipelineYamlBuilder.replicationSlotName(type, taskId));
            message += " "
                    + switch (slot) {
                        case RETAINED -> "复制槽仍存在且持有 WAL 起点。";
                        case MISSING -> "当前库未找到任务复制槽，请排查后再恢复。";
                        case ACTIVE -> "任务复制槽仍被占用，请确认原采集进程已停止。";
                        case INVALID -> "复制槽的数据库、插件或 WAL 起点异常，请排查后再恢复。";
                        case UNAVAILABLE -> "无法读取复制槽，请在源库核对。";
                    };
            if (slot != DiagnosticService.RestoreSlotStatus.RETAINED) source = "CHECK_REQUIRED";
        }
        if (!store.matchesConfiguration(task, src, sink)) throw new IllegalStateException("预检期间配置已变化，请重新预检");
        return new StartPreflight(mode, checkpoint, completedAt, false, message, source);
    }

    /** 任务卡片展示的下次启动位点：恢复的检查点编号与完成时间，或配置变化导致的待人工处理状态。 */
    private Map<String, Object> nextStartPosition(String taskId) {
        if (sharedCheckpoints == null) return readNextStartPosition(taskId);
        return positionCache.get(taskId, () -> readNextStartPosition(taskId));
    }

    private Map<String, Object> readNextStartPosition(String taskId) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("positionManaged", false);
        m.put("resumeCheckpointId", null);
        m.put("resumeCheckpointTime", null);
        m.put("positionResetPending", false);
        m.put("positionError", null);
        PlatformModels.SyncTaskConfig task = store.findTask(taskId);
        if (task == null
                || (task.remoteFlinkCluster != null && !task.remoteFlinkCluster.isBlank())
                || task.workerNode != null && !task.workerNode.isBlank()) {
            return m;
        }
        m.put("positionManaged", true);
        PlatformModels.DataSourceConfig src = store.findDataSource(task.sourceId);
        PlatformModels.DataSourceConfig sink = store.findDataSource(task.sinkId);
        if (src == null || sink == null) {
            return m;
        }
        try {
            Path dir = checkpointDirectory(taskId);
            if (sharedCheckpoints != null) {
                m.put("checkpointBackend", "SHARED");
                var cp = sharedCheckpoints.inspect(taskId, dir, positionFingerprint(task, src, sink));
                cp.ifPresent(c -> {
                    m.put("resumeCheckpointId", c.id());
                    m.put("resumeCheckpointTime", c.completedAt());
                });
                return m;
            }
            SharedCheckpointStorage.requireLocal(dir);
            m.put("checkpointBackend", "LOCAL");
            Optional<FlinkRecovery.RetainedCheckpoint> newest = FlinkRecovery.newestComplete(dir);
            if (newest.isEmpty()) {
                return m;
            }
            if (positionFingerprint(task, src, sink).equals(readFingerprint(dir))) {
                m.put("resumeCheckpointId", newest.get().id());
                m.put("resumeCheckpointTime", newest.get().completedAt());
            } else {
                m.put("positionResetPending", true);
            }
        } catch (IOException | RuntimeException e) {
            m.put("positionError", "无法读取检查点目录: " + e.getMessage());
        }
        return m;
    }

    static String platformStatus(JobStatus status) {
        return switch (status) {
            case INITIALIZING, CREATED -> "STARTING";
            case RUNNING -> "RUNNING";
            case RESTARTING, RECONCILING -> "RESTARTING";
            case FAILING -> "FAILING";
            case CANCELLING -> "STOPPING";
            case CANCELED, SUSPENDED -> "STOPPED";
            case FAILED -> "FAILED";
            case FINISHED -> "FINISHED";
        };
    }

    public synchronized void confirmRemoteStopped(String taskId, boolean confirmed) throws IOException {
        if (!confirmed || workers == null || !workers.remoteGuarded(taskId))
            throw new IllegalStateException("请明确确认远程 Flink 作业已终止");
        var rt = runningTasks.get(taskId);
        if (rt != null
                && (!rt.launcherFinished
                        || !"UNKNOWN".equals(getRuntimeStatus(taskId).get("status"))))
            throw new IllegalStateException("远程提交尚未结束或作业仍可查询，请正常停止");
        workers.clearRemote(taskId);
        runningTasks.remove(taskId);
    }

    List<String> schemaSamplingTasks() {
        var candidates = new java.util.TreeSet<String>();
        runningTasks.values().stream()
                .filter(task -> "RUNNING".equals(task.status))
                .forEach(task -> candidates.add(task.taskId));
        if (workers != null) {
            store.listTasks().stream()
                    .map(task -> task.id)
                    .filter(this::workerPinned)
                    .forEach(candidates::add);
        }
        return List.copyOf(candidates);
    }

    public Map<String, Object> getRuntimeStatus(String taskId) {
        var queued = queuedStatus(taskId);
        if (queued != null) return queued;
        if (workerPinned(taskId)) {
            var workerStatus = new LinkedHashMap<>(workers.status(taskId));
            workerStatus.put("initialSlotHeld", initialRuns.containsKey(taskId));
            return workerStatus;
        }
        RunningTask rt = runningTasks.get(taskId);
        Map<String, Object> m = new LinkedHashMap<>();
        if (rt == null) {
            if (workers != null && workers.remoteGuarded(taskId)) {
                var entry = workers.remoteEntry(taskId);
                if (entry != null) {
                    m.put("status", "UNKNOWN");
                    m.put("flinkJobId", "PENDING".equals(entry.attempt()) ? null : entry.attempt());
                    m.put("positionManaged", false);
                    m.put("logs", List.of());
                    m.put("errorMessage", "控制台重启前的远程 Flink 作业尚未确认终止");
                    m.put("remoteGuarded", true);
                    return m;
                }
            }
            m.put("status", "STOPPED");
            m.put("flinkJobId", null);
            m.put("flinkStatus", null);
            m.put("capturePhase", null);
            m.put("captureCheckpointId", null);
            m.put("startedAt", null);
            m.put("errorMessage", null);
            m.put("logs", List.of());
            m.putAll(nextStartPosition(taskId));
            return m;
        }
        boolean guarded = workers != null && workers.remoteGuarded(taskId);
        if ((isActive(rt.status) || guarded) && rt.jobClient != null) {
            try {
                JobStatus status = rt.jobClient.getJobStatus().get(2, TimeUnit.SECONDS);
                synchronized (rt) {
                    if (isActive(rt.status) || guarded) {
                        rt.flinkStatus = status;
                        String next = platformStatus(status);
                        if (guarded) {
                            if (status == JobStatus.CANCELED
                                    || status == JobStatus.FAILED
                                    || status == JobStatus.FINISHED) {
                                if (workers.clearRemoteIfJob(taskId, rt.flinkJobId)) rt.status = next;
                            } else if (status == JobStatus.SUSPENDED) rt.status = "UNKNOWN";
                            else if (!rt.cancelRequested.get()) rt.status = next;
                        } else if (!rt.cancelRequested.get() || !isActive(next)) rt.status = next;
                    }
                }
            } catch (Exception ignored) {
                if (guarded) rt.status = "UNKNOWN";
            }
        }
        if (guarded && workers.remoteGuarded(taskId) && !isActive(rt.status)) rt.status = "UNKNOWN";
        m.put("remoteGuarded", workers != null && workers.remoteGuarded(taskId));
        if (rt.lease != null) {
            m.put("leaseEpoch", rt.lease.fence().epoch());
            m.put("leaseState", rt.lease.state());
        }
        var capture = "RUNNING".equals(rt.status) ? CaptureProgress.forJob(rt.flinkJobId) : null;
        m.put("initialSlotHeld", initialRuns.containsKey(taskId));
        m.put("flinkStatus", rt.flinkStatus == null ? null : rt.flinkStatus.name());
        m.put("capturePhase", capture == null ? null : capture.phase().name());
        m.put("captureCheckpointId", capture == null ? null : capture.lastCheckpointId());
        m.put("captureCounters", CaptureProgress.countersForJob(rt.flinkJobId));
        m.put("failureStage", rt.failureStage);
        m.put("restoredCheckpointId", rt.restoredCheckpointId);
        m.put("restoredCheckpointTime", rt.restoredCheckpointTime);
        m.put("status", rt.status);
        m.put("flinkJobId", rt.flinkJobId);
        m.put("startedAt", rt.startedAt);
        m.put("errorMessage", rt.errorMessage);
        AutoHealState heal = autoHealStates.get(taskId);
        if (heal != null) {
            synchronized (heal) {
                m.put("autoHealScheduled", heal.scheduled);
                m.put("autoHealAttempt", heal.attempts);
                m.put("autoHealNextRetryAt", heal.nextRetryAt);
                if (heal.scheduled && "FAILED".equals(rt.status) && heal.nextRetryAt > 0) {
                    long remainSec = Math.max(1L, (heal.nextRetryAt - System.currentTimeMillis() + 999L) / 1000L);
                    m.put(
                            "errorMessage",
                            (rt.errorMessage == null ? "" : rt.errorMessage + " ")
                                    + "（已开启持续自动退避恢复：第 "
                                    + heal.attempts
                                    + " 次重试将于约 "
                                    + remainSec
                                    + " 秒后自动断点续传）");
                }
            }
        } else {
            m.put("autoHealScheduled", false);
            m.put("autoHealAttempt", 0);
            m.put("autoHealNextRetryAt", 0L);
        }
        m.put("logs", rt.snapshotLogs());
        m.putAll(nextStartPosition(taskId));
        m.put("timeline", timeline(rt, m, capture));
        return m;
    }

    private static Map<String, Object> timeline(
            RunningTask rt, Map<String, Object> status, CaptureProgress.Status phase) {
        var liveCapture = CaptureProgress.activityForJob(rt.flinkJobId);
        if (liveCapture != null) rt.captureActivity = liveCapture;
        return timeline(rt, status, phase, liveCapture != null, System.currentTimeMillis());
    }

    static Map<String, Object> timeline(
            RunningTask rt, Map<String, Object> status, CaptureProgress.Status phase, boolean captureLive, long now) {
        var activity = rt.captureActivity;
        var jdbc = JdbcSinkObservations.snapshot(rt.flinkJobId);
        long lastCapture = activity == null ? 0 : activity.lastEventAt();
        long lastCommit = Math.max(rt.lastStarRocksCommitAt, jdbc == null ? 0 : jdbc.lastCommitAt());
        long writeFailure = jdbc == null ? 0 : jdbc.lastWriteFailureAt();
        long pending = jdbc == null ? 0 : jdbc.oldestBufferedAt();
        int aborted = activity == null ? 0 : activity.consecutiveAborts();
        long stalledAfter = Math.max(30_000, Math.min(rt.flushIntervalMs, 300_000) * 3);
        long completedAt = activity == null ? 0 : activity.completedCheckpointAt();
        long checkpointThreshold = Math.max(
                30_000,
                FlinkRecovery.checkpointInterval(System.getenv("CDC_CHECKPOINT_INTERVAL_MS"))
                                .toMillis()
                        * 3);
        long checkpointAge = now - Math.max(rt.startedAt, completedAt);
        String diagnosis;
        if ("FAILED".equals(rt.status)) diagnosis = "FAILED";
        else if ("RESTARTING".equals(rt.status) || "FAILING".equals(rt.status)) diagnosis = "RECOVERING";
        else if (!"RUNNING".equals(rt.status)) diagnosis = rt.status;
        else if (aborted >= 2) diagnosis = "CHECKPOINT_FAILURES";
        else if (pending > 0 && now - pending >= stalledAfter) diagnosis = "SINK_BACKLOG";
        else if (rt.starRocksRun != null
                && lastCapture > lastCommit
                && now - Math.max(lastCommit, rt.startedAt) >= stalledAfter) diagnosis = "SINK_COMMIT_DELAY";
        else if (rt.embedded
                && captureLive
                && lastCapture > 0
                && now - lastCapture < checkpointThreshold
                && checkpointAge >= checkpointThreshold) diagnosis = "CHECKPOINT_STALLED";
        else if (phase != null
                && phase.phase() == CaptureProgress.Phase.STREAMING
                && captureLive
                && activity != null
                && (lastCapture == 0 ? now - rt.startedAt : now - lastCapture) >= stalledAfter
                && pending == 0
                && activity.completedCheckpointAt() > now - stalledAfter) diagnosis = "SOURCE_IDLE";
        else if (phase != null && phase.phase() == CaptureProgress.Phase.CONNECTING) diagnosis = "SOURCE_CONNECTING";
        else diagnosis = "OBSERVING";
        var timeline = new LinkedHashMap<String, Object>();
        timeline.put("state", diagnosis);
        timeline.put("lastCaptureAt", lastCapture);
        timeline.put("lastCommitAt", lastCommit);
        timeline.put("oldestBufferedAt", pending);
        timeline.put("lastWriteFailureAt", writeFailure);
        timeline.put("lastFailureAt", rt.failureAt);
        long retainedTime = status.get("resumeCheckpointTime") instanceof Number time ? time.longValue() : 0;
        timeline.put("observedAt", now);
        timeline.put("lastCheckpointAt", Math.max(retainedTime, completedAt));
        timeline.put(
                "lastCheckpointId",
                retainedTime >= completedAt && retainedTime > 0
                        ? status.get("resumeCheckpointId")
                        : activity != null ? activity.completedCheckpointId() : null);
        timeline.put("consecutiveCheckpointAborts", aborted);
        timeline.put("lastCheckpointAbortAt", activity == null ? 0 : activity.lastAbortAt());
        timeline.put(
                "commitSignal",
                jdbc != null ? "JDBC_ACK" : rt.starRocksRun != null ? "STARROCKS_TRANSACTION_ACK" : "UNAVAILABLE");
        return timeline;
    }

    static JobClient submitObservedLocal(StreamExecutionEnvironment env, String name, RunningTask run)
            throws Exception {
        var config = Configuration.fromMap(env.getConfiguration().toMap());
        var graph = env.getStreamGraph();
        graph.setJobName(name);
        // Keep Flink's normal per-job executor and capture the actual ephemeral REST endpoint.
        var clusterRef = new AtomicReference<MiniCluster>();
        var executor = LocalExecutor.createWithFactory(config, miniConfig -> {
            var cluster = new MiniCluster(miniConfig);
            clusterRef.set(cluster);
            return cluster;
        });
        var client = executor.execute(graph, config, Thread.currentThread().getContextClassLoader())
                .get();
        try {
            run.diagnosticsEndpoint = clusterRef.get().getRestAddress().exceptionally(error -> null);
        } catch (IllegalStateException finished) {
            // A short-lived job can finish before the REST endpoint is read.
        }
        return client;
    }

    public Map<String, Object> flinkDiagnostics(String taskId) throws IOException, InterruptedException {
        var task = store.findTask(taskId);
        if (task == null) throw new IllegalArgumentException("任务不存在");
        if (workerPinned(taskId)) return workers.flinkDiagnostics(taskId);

        var run = runningTasks.get(taskId);
        var jobId = run == null ? null : run.flinkJobId;
        var endpoint = run == null ? null : run.diagnosticsEndpoint;
        var rest = endpoint == null ? null : endpoint.getNow(null);
        var live = jobId != null && isActive(run.status)
                ? FlinkJobDiagnostics.read(rest, jobId)
                : FlinkJobDiagnostics.View.unavailable();
        if (runningTasks.get(taskId) != run || run != null && !java.util.Objects.equals(jobId, run.flinkJobId))
            throw new IllegalStateException("作业执行已变化，请刷新");
        var result = new LinkedHashMap<String, Object>(nextStartPosition(taskId));
        if (result.get("positionError") != null) result.put("positionError", "检查点存储或配置校验失败");
        result.put("live", live);
        result.put("jobId", jobId);
        result.put("observedAt", System.currentTimeMillis());
        result.put(
                "mode",
                remoteCluster(task) != null
                        ? "REMOTE"
                        : task.workerNode != null && !task.workerNode.isBlank() ? "WORKER" : "EMBEDDED");
        result.put("restoredCheckpointId", run == null ? null : run.restoredCheckpointId);
        result.put("restoredCheckpointTime", run == null ? null : run.restoredCheckpointTime);
        return result;
    }

    record TrendSignal(
            String job, Long captureEventsPerMinute, Long commitCount, Long checkpointDurationMs, Long bufferedAgeMs) {}

    TrendSignal trendSignal(String taskId, long now) {
        var task = runningTasks.get(taskId);
        if (task == null || !"RUNNING".equals(task.status) || !task.embedded || task.flinkJobId == null) return null;
        var capture = CaptureProgress.countersForJob(task.flinkJobId);
        var jdbc = JdbcSinkObservations.snapshot(task.flinkJobId);
        return new TrendSignal(
                task.flinkJobId,
                capture == null ? null : capture.lastMinuteEvents(),
                jdbc == null ? null : jdbc.committedEvents(),
                task.checkpointDurationMs,
                jdbc == null ? null : jdbc.oldestBufferedAt() > 0 ? Math.max(0, now - jdbc.oldestBufferedAt()) : 0L);
    }

    public record TableProgress(
            String sourceTable, String targetTable, String phase, Long lastCaptureAt, Long lastCommitAt) {}

    public List<TableProgress> tableProgress(String id) throws IOException {
        if (workerPinned(id)) return workers.tableProgress(id);
        var task = store.findTask(id);
        if (task == null) throw new IllegalArgumentException("任务不存在");
        var sink = store.findDataSource(task.sinkId);
        var run = runningTasks.get(id);
        String job = run == null ? null : run.flinkJobId;
        var source = CaptureProgress.tablesForJob(job);
        var phase = CaptureProgress.forJob(job);
        var committed = run != null && run.starRocksRun != null
                ? Map.copyOf(run.starRocksTableCommits)
                : JdbcSinkObservations.tableCommits(job);
        var rows = new ArrayList<TableProgress>();
        if (task.tables == null) return rows;
        for (String table : task.tables) {
            if (table == null || table.isBlank()) continue;
            String target = sink == null ? "" : PipelineYamlBuilder.resolveTargetTable(task, sink.type, table);
            var activity = tableSignal(source, table);
            String stage = phase == null
                    ? "UNAVAILABLE"
                    : switch (phase.phase()) {
                        case CONNECTING -> "CONNECTING";
                        case SNAPSHOTTING -> activity == null ? "SNAPSHOT_PENDING" : "SNAPSHOT_SEEN";
                        case SNAPSHOT_COMPLETE -> "SNAPSHOT_COMPLETE";
                        case STREAMING -> "STREAMING";
                    };
            Long lastCapture = activity == null ? null : activity.lastEventAt();
            // A physical target receiving multiple input tables has a shared commit signal.
            Long lastCommit = tableSignal(committed, target);
            rows.add(new TableProgress(table, target, stage, lastCapture, lastCommit));
        }
        return rows;
    }

    private static <T> T tableSignal(Map<String, T> values, String table) {
        T exact = values.get(table);
        if (exact != null) return exact;
        T candidate = null;
        for (var entry : values.entrySet()) {
            String key = entry.getKey();
            if (key.equalsIgnoreCase(table)
                    || (table.contains(".")
                            && key.toLowerCase(java.util.Locale.ROOT)
                                    .endsWith("." + table.toLowerCase(java.util.Locale.ROOT)))) {
                if (candidate != null) return null;
                candidate = entry.getValue();
            }
        }
        return candidate;
    }

    public int countActiveLocalExecutions() {
        return (int)
                runningTasks.values().stream().filter(rt -> isActive(rt.status)).count();
    }

    public int countRunningTasks() {
        int cnt = 0;
        for (RunningTask rt : runningTasks.values()) {
            if (isActive(rt.status) && !"STOPPING".equals(rt.status)) {
                cnt++;
            }
        }
        if (workers != null)
            for (var task : store.listTasks()) {
                if (workerPinned(task.id)
                        && isActive(String.valueOf(workers.status(task.id).get("status")))) cnt++;
                else if (workers.remoteGuarded(task.id) && !runningTasks.containsKey(task.id)) cnt++;
            }
        return cnt;
    }

    public synchronized void shutdownAll() {
        closing = true;
        Thread resume = this.autoResumeThread;
        if (resume != null) {
            resume.interrupt();
        }
        queuedStarts.clear();
        for (String id : new ArrayList<>(autoHealStates.keySet())) {
            cancelAutoHeal(id, true);
        }
        autoHealScheduler.shutdownNow();
        startScheduler.shutdownNow();
        positionCache.close();
        for (String id : new ArrayList<>(runningTasks.keySet())) {
            stopTask(id);
        }
    }

    /** Keep the process lock if a local writer has not confirmed termination. */
    public boolean embeddedExecutionsStopped() {
        return runningTasks.values().stream()
                .noneMatch(rt -> rt.embedded && (!rt.launcherFinished || isActive(rt.status)));
    }
}
