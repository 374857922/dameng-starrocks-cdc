package com.dm8.cdc.platform.service;

import com.dm8.cdc.connector.debezium.CaptureProgress;
import com.dm8.cdc.platform.model.PlatformModels;
import com.dm8.cdc.platform.store.PlatformStore;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import org.apache.flink.api.common.JobStatus;
import org.apache.flink.cdc.cli.parser.YamlPipelineDefinitionParser;
import org.apache.flink.cdc.composer.definition.PipelineDef;
import org.apache.flink.cdc.composer.flink.FlinkPipelineComposer;
import org.apache.flink.core.execution.JobClient;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Property;
import org.apache.logging.log4j.core.layout.PatternLayout;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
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
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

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
    private static final DateTimeFormatter TS_FMT = DateTimeFormatter.ofPattern("HH:mm:ss.SSS")
            .withZone(ZoneId.systemDefault());

    private static final DateTimeFormatter TIME_FMT = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")
            .withZone(ZoneId.systemDefault());
    private static final String FINGERPRINT_FILE = "position.fingerprint";
    private static final ObjectMapper FINGERPRINT_MAPPER = new ObjectMapper()
            .configure(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS, true);

    private final PlatformStore store;
    private final DiagnosticService diagnosticService;
    private final Path checkpointRoot;
    private final SharedCheckpointStorage sharedCheckpoints;
    private final CheckpointStatusCache positionCache=new CheckpointStatusCache();
    private final int embeddedTaskLimit=EmbeddedAdmission.setting("CDC_EMBEDDED_MAX_TASKS",4,1,32);
    private final int embeddedReserveMiB=EmbeddedAdmission.setting("CDC_EMBEDDED_TASK_RESERVE_MIB",512,128,16384);
    private WorkerDispatch workers;
    private volatile boolean closing;
    public synchronized void attachWorkers(WorkerDispatch dispatch){if(workers!=null)throw new IllegalStateException("Worker pool already attached");workers=dispatch;}
    public boolean workerPinned(String taskId){return workers!=null&&workers.pinned(taskId);}
    String sharedStorageIdentity(){return sharedCheckpoints==null?"":sharedCheckpoints.identity();}
    synchronized SharedCheckpointStorage.TransferProof exportTransfer(String taskId,String fingerprint)throws IOException{
        if(sharedCheckpoints==null||!transferStopped(taskId))throw new IllegalStateException("Source must be stopped with shared checkpoints");
        var task=store.findTask(taskId);
        if(task==null||!task.postgresFencing)throw new IllegalStateException("Only fenced PostgreSQL tasks can transfer");
        var src=store.findDataSource(task.sourceId);var sink=store.findDataSource(task.sinkId);
        if(src==null||sink==null||!fingerprint.equals(positionFingerprint(task,src,sink)))throw new IllegalStateException("Task fingerprint changed");
        return sharedCheckpoints.exportTransfer(taskId,checkpointDirectory(taskId),fingerprint);
    }
    synchronized void verifyTransfer(String taskId,String fingerprint,SharedCheckpointStorage.TransferProof proof)throws IOException{
        if(sharedCheckpoints==null||!transferStopped(taskId)||sharedPositionBound(taskId))throw new IllegalStateException("Destination is not fresh");
        sharedCheckpoints.verifyTransfer(taskId,checkpointDirectory(taskId),fingerprint,proof);
    }
    synchronized void adoptTransfer(String taskId,String fingerprint,SharedCheckpointStorage.TransferProof proof)throws IOException{
        if(sharedCheckpoints==null||!transferStopped(taskId))throw new IllegalStateException("Destination must be stopped with shared storage");
        sharedCheckpoints.adoptTransfer(taskId,checkpointDirectory(taskId),fingerprint,proof);
    }
    private boolean transferStopped(String id){
        var rt=runningTasks.get(id);
        if(rt==null)return true;
        getRuntimeStatus(id);
        return rt.launcherFinished&&!isActive(rt.status)&&(rt.jobClient==null||rt.flinkStatus!=null&&rt.flinkStatus.isGloballyTerminalState())
                &&(rt.lease==null||!"HELD".equals(rt.lease.state()));
    }
    public boolean sharedPositionBound(String taskId){return Files.exists(checkpointDirectory(taskId).resolve(SharedCheckpointStorage.BINDING));}
    public synchronized void requirePlacementChangeAllowed(PlatformModels.SyncTaskConfig task){
        if(task.id==null||task.id.isBlank())return;
        if(isActive(String.valueOf(getRuntimeStatus(task.id).get("status"))))throw new IllegalStateException("请先确认任务停止再编辑");
        if(workerPinned(task.id)&&(!"AUTO".equals(task.workerNode)&&!workers.pinnedNode(task.id).equals(task.workerNode)
                ||remoteCluster(task)!=null))throw new IllegalStateException("任务检查点已绑定原 Worker，禁止直接迁移");
    }
    private final Map<String, RunningTask> runningTasks = new ConcurrentHashMap<>();
    private final Deque<String> globalLogs = new ArrayDeque<>(MAX_GLOBAL_LOGS);

    public static class RunningTask {
        public final String taskId;
        public volatile String status = "STARTING";
        public volatile String flinkJobId;
        public volatile JobStatus flinkStatus;
        public volatile long startedAt;
        public volatile String errorMessage;
        public volatile String failureStage;
        public Long restoredCheckpointId;
        public Long restoredCheckpointTime;
        public volatile JobClient jobClient;
        public volatile boolean launcherFinished;
        public boolean embedded=true;
        public int requestedParallelism=1;
        public volatile PostgresLeaseSession lease;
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
        this(store,diagnosticService,checkpointRoot,SharedCheckpointStorage.fromEnvironment());
    }
    TaskRunnerService(PlatformStore store,DiagnosticService diagnosticService,Path checkpointRoot,SharedCheckpointStorage shared){
        this.store = store;
        this.diagnosticService = diagnosticService;
        this.checkpointRoot = checkpointRoot.toAbsolutePath().normalize();
        this.sharedCheckpoints=shared;
        installLog4jRingBuffer();
    }

    private void installLog4jRingBuffer() {
        try {
            LoggerContext ctx = (LoggerContext) LogManager.getContext(false);
            AbstractAppender appender = new AbstractAppender(
                    "WebConsoleRingBuffer",
                    null,
                    PatternLayout.createDefaultLayout(),
                    true,
                    Property.EMPTY_ARRAY) {
                @Override
                public void append(LogEvent event) {
                    String loggerName = event.getLoggerName();
                    if (loggerName == null)
                        return;
                    if (!loggerName.startsWith("com.dm8.cdc")
                            && !loggerName.startsWith("org.apache.flink.cdc")
                            && !loggerName.startsWith("com.starrocks")) {
                        return;
                    }
                    String shortLogger = loggerName.contains(".")
                            ? loggerName.substring(loggerName.lastIndexOf('.') + 1)
                            : loggerName;
                    String formatted = String.format(
                            "%s [%-5s] %s - %s",
                            TS_FMT.format(Instant.ofEpochMilli(event.getTimeMillis())),
                            event.getLevel().name(),
                            shortLogger,
                            event.getMessage().getFormattedMessage());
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

    public synchronized Map<String,Object> migrateTask(String taskId,String destination)throws IOException{
        if(closing||workers==null||!workerPinned(taskId))throw new IllegalStateException("Task is not on a managed worker");
        var task=store.findTask(taskId);
        if(task==null||!task.postgresFencing||!"AUTO".equals(task.workerNode)||remoteCluster(task)!=null)
            throw new IllegalStateException("Migration requires fenced PostgreSQL task with AUTO worker placement");
        var src=store.findDataSource(task.sourceId);var sink=store.findDataSource(task.sinkId);
        if(src==null||sink==null||!"postgres".equalsIgnoreCase(sink.type))throw new IllegalStateException("Missing PostgreSQL task endpoints");
        return workers.migrate(taskId,destination,positionFingerprint(task,src,sink));
    }
    public synchronized Map<String, Object> startTask(String taskId) throws Exception {
        if(closing)throw new IllegalStateException("Runtime is shutting down");
        checkpointDirectory(taskId);
        PlatformModels.SyncTaskConfig task = store.findTask(taskId);
        if (task == null) {
            throw new IllegalArgumentException("任务不存在: " + taskId);
        }
        if(workers!=null&&workers.remoteGuarded(taskId))throw new IllegalStateException("远程作业尚未确认终止，禁止重复启动；请检查 Flink 集群");
        RunningTask existing = runningTasks.get(taskId);
        if (existing != null && isActive(existing.status)) {
            throw new IllegalStateException("任务正在运行中");
        }

        PlatformModels.DataSourceConfig src = store.findDataSource(task.sourceId);
        PlatformModels.DataSourceConfig sink = store.findDataSource(task.sinkId);
        if (src == null || sink == null) {
            throw new IllegalArgumentException("源或目标数据源配置不存在，请重新编辑任务");
        }
        if (task.tables == null || task.tables.isEmpty()) {
            throw new IllegalArgumentException("请至少选择一张需要同步的源表");
        }

        if (workerPinned(taskId) || task.workerNode != null && !task.workerNode.isBlank()) {
            if (workers==null || task.workerNode==null || task.workerNode.isBlank() || remoteCluster(task)!=null)
                throw new IllegalStateException("Worker assignment cannot be changed to local/remote mode; retain checkpoint ownership");
            if (!workerPinned(taskId) && (Files.exists(checkpointDirectory(taskId).resolve(FINGERPRINT_FILE))||Files.exists(checkpointDirectory(taskId).resolve(SharedCheckpointStorage.BINDING))))
                throw new IllegalStateException("Local checkpoint history exists; migration requires explicit reset and reconciliation");
            if ("tidb".equalsIgnoreCase(src.type) && !ConnectorTypes.isTiDbCdc(src))
                throw new IllegalArgumentException("TiDB handoff is not yet supported on independent workers");
            return workers.start(task,src,sink);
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
        if ("doris".equalsIgnoreCase(sink.type)
                && !"true".equalsIgnoreCase(System.getenv("CDC_ENABLE_DORIS"))) {
            throw new IllegalArgumentException("Doris 尚未启用，请在联调环境设置 CDC_ENABLE_DORIS=true");
        }

        if ("mongodb".equalsIgnoreCase(src.type)
                && !"true".equalsIgnoreCase(System.getenv("CDC_ENABLE_MONGODB"))) {
            throw new IllegalArgumentException("MongoDB 尚未启用，请在联调环境设置 CDC_ENABLE_MONGODB=true");
        }

        if ("oceanbase".equalsIgnoreCase(src.type)
                && !"true".equalsIgnoreCase(System.getenv("CDC_ENABLE_OCEANBASE"))) {
            throw new IllegalArgumentException("OceanBase 源尚未启用，请在联调环境设置 CDC_ENABLE_OCEANBASE=true");
        }

        DiagnosticService.ReplicationEndpoint remote = remoteCluster(task);
        if(remote==null){
            var active=runningTasks.values().stream().filter(rt->rt.embedded&&(!rt.launcherFinished||isActive(rt.status)))
                    .map(rt->rt.requestedParallelism).toList();
            EmbeddedAdmission.require(task.parallelism,active,Runtime.getRuntime().maxMemory(),embeddedTaskLimit,embeddedReserveMiB);
        }
        if(remote!=null&&(Files.exists(checkpointDirectory(taskId).resolve(FINGERPRINT_FILE))||Files.exists(checkpointDirectory(taskId).resolve(SharedCheckpointStorage.BINDING))))
            throw new IllegalStateException("Local checkpoint history exists; remote migration requires explicit reset and reconciliation");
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

        // TiDB handoff requires preloaded target tables. Kafka has no JDBC namespace.
        if (!task.postgresFencing && !tiDbSource && !ConnectorTypes.NON_JDBC_SINKS.contains(sink.type)
                && task.targetDatabase != null && !task.targetDatabase.isBlank()) {
            diagnosticService.createTargetNamespace(sink, task.targetDatabase);
        }

        // Persist only the masked configuration. The execution YAML stays in memory.
        if (!tiDbSource) {
            task.generatedYaml = PipelineYamlBuilder.buildYaml(src, sink, task, true);
            store.saveTask(task);
        }

        org.apache.flink.configuration.Configuration flinkCfg = FlinkRecovery.jobConfiguration();
        flinkCfg.setString("taskmanager.numberOfTaskSlots", String.valueOf(Math.max(4, task.parallelism * 2)));
        Optional<SharedCheckpointStorage.Checkpoint> resume = Optional.empty();
        if (remote != null) {
            flinkCfg.setString("rest.address", remote.host());
            flinkCfg.setString("rest.port", String.valueOf(remote.port()));
        } else {
            Path checkpointDir = checkpointDirectory(taskId);
            String fingerprint = positionFingerprint(task, src, sink);
            if(sharedCheckpoints!=null){
                resume=sharedCheckpoints.prepare(flinkCfg,taskId,checkpointDir,fingerprint);
            }else{
                SharedCheckpointStorage.requireLocal(checkpointDir);
                requireCompatiblePosition(checkpointDir, fingerprint);
                resume = FlinkRecovery.enableRetainedCheckpoints(flinkCfg, checkpointDir)
                    .map(c->new SharedCheckpointStorage.Checkpoint(c.id(),c.directory().toUri().toString(),c.completedAt()));
                Files.writeString(checkpointDir.resolve(FINGERPRINT_FILE), fingerprint, StandardCharsets.UTF_8);
            }
        }

        if(remote!=null&&workers!=null)workers.guardRemote(taskId,task.remoteFlinkCluster,"PENDING");
        RunningTask rt = new RunningTask(taskId);
        rt.embedded=remote==null;
        resume.ifPresent(checkpoint -> {
            rt.restoredCheckpointId = checkpoint.id();
            rt.restoredCheckpointTime = checkpoint.completedAt();
        });
        rt.requestedParallelism=task.parallelism;
        if(task.postgresFencing){
            rt.lease=PostgresLeaseSession.open(sink,taskId,()->{
                synchronized(rt){if(!isActive(rt.status))return;rt.cancelRequested.set(true);rt.status="STOPPING";rt.errorMessage="PostgreSQL lease lost; execution cancellation requested";}
                JobClient client=rt.jobClient;if(client!=null)client.cancel();
            });
        }
        final String executionYaml=rt.lease==null?rawYaml:rawYaml.replace("  sink.postgres-fence: MANAGED_LEASE_REQUIRED\n","  sink.postgres-fence: "+rt.lease.fence().encode()+"\n");
        runningTasks.put(taskId, rt);
        if (remote != null) {
            rt.appendLog("[WARN] 远程 Flink 集群的检查点保留与恢复不由控制台托管，停止后再次启动按启动模式 "
                    + task.startupMode + " 重新开始");
        } else {
            rt.appendLog(resume.map(c -> "[INFO] 从检查点 #" + c.id() + "（" + TIME_FMT.format(
                            Instant.ofEpochMilli(c.completedAt())) + " 完成）恢复同步位点")
                    .orElse("[INFO] 没有可恢复的检查点，按启动模式 " + task.startupMode + " 全新启动"));
        }
        rt.appendLog("[INFO] 正在解析 Flink CDC 3.7.0 Pipeline YAML 并提交作业...");
        boolean positionManaged = remote == null;

        Thread launcher = new Thread(
                () -> {
                    try {
                        if (rt.cancelRequested.get()) {
                            clearUnsubmittedRemote(taskId,remote);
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
                            clearUnsubmittedRemote(taskId,remote);
                            rt.status = "STOPPED";
                            rt.appendLog("[INFO] 作业在启动前已被用户取消");
                            return;
                        }
                        JobClient client = composer.getEnv().executeAsync(task.name);
                        rt.flinkJobId = client.getJobID().toHexString();
                        rt.jobClient = client;
                        if(remote!=null&&workers!=null)workers.guardRemote(taskId,task.remoteFlinkCluster,rt.flinkJobId);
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
                        synchronized (rt) {
                            if(remote!=null&&workers!=null&&workers.remoteGuarded(taskId)){
                                rt.status="UNKNOWN";
                                rt.errorMessage="远程提交结果未知，必须确认 Flink 作业状态";
                            } else if (rt.cancelRequested.get() && rt.jobClient == null) {
                                rt.status = "STOPPED";
                                rt.appendLog("[INFO] 作业在提交过程中已被用户取消: " + e.getMessage());
                            } else {
                                rt.status = "FAILED";
                                rt.errorMessage = rootCauseMessage(e);
                                rt.failureStage = "LAUNCH";
                                rt.appendLog("[ERROR] 启动失败: " + rt.errorMessage);
                            }
                        }
                        LOG.error("Failed to start task {}", task.name, e);
                    } finally {rt.launcherFinished=true;if(rt.lease!=null&&(rt.jobClient==null||!isActive(rt.status)))rt.lease.close();}
                },
                "task-launcher-" + taskId);
        launcher.setDaemon(true);
        try{launcher.start();}catch(RuntimeException|Error e){if(rt.lease!=null)rt.lease.close();rt.launcherFinished=true;rt.status="FAILED";throw e;}

        return getRuntimeStatus(taskId);
    }

    private void clearUnsubmittedRemote(String taskId,DiagnosticService.ReplicationEndpoint remote) throws IOException{
        if(remote!=null&&workers!=null)workers.clearRemote(taskId);
    }

    private void recordCompletion(RunningTask rt, String taskName, boolean positionManaged, Throwable error) {
        if(rt.lease!=null)rt.lease.close();
        synchronized (rt) {
            if(!positionManaged&&workers!=null&&workers.remoteGuarded(rt.taskId)){
                // A failed remote client future is not proof the remote job stopped.
                if(error==null){
                    try{if(workers.clearRemoteIfJob(rt.taskId,rt.flinkJobId)){rt.flinkStatus=JobStatus.FINISHED;rt.status="FINISHED";}}
                    catch(IOException e){rt.status="UNKNOWN";}
                }else{rt.status="UNKNOWN";rt.errorMessage="远程作业结果未确认，请检查 Flink 集群";}
                return;
            }
            if (error == null) {
                rt.flinkStatus = JobStatus.FINISHED;
                rt.status = "FINISHED";
                rt.appendLog("[INFO] 作业运行完成");
                return;
            }
            String message = error.getCause() != null ? error.getCause().getMessage() : error.getMessage();
            if (rt.cancelRequested.get() || "STOPPING".equals(rt.status) || rt.flinkStatus == JobStatus.CANCELED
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
            rt.appendLog("[ERROR] 作业异常终止: " + rt.errorMessage);
            LOG.error("Task {} failed", taskName, error);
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
        return restartsExhausted
                ? "已达到自动重启上限（" + FlinkRecovery.MAX_RESTART_ATTEMPTS + " 次），根因: " + cause
                : cause;
    }

    public synchronized Map<String, Object> stopTask(String taskId) {
        if(workerPinned(taskId))return workers.stop(taskId);
        RunningTask rt = runningTasks.get(taskId);
        if(rt==null&&workers!=null&&workers.remoteGuarded(taskId))return getRuntimeStatus(taskId);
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
            case "STARTING", "RUNNING", "RESTARTING", "STOPPING", "FAILING", "UNKNOWN" -> true;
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
    public static void authorizeRemoteCluster(String role, PlatformModels.SyncTaskConfig incoming,
                                              PlatformModels.SyncTaskConfig existing) {
        String requested = incoming.remoteFlinkCluster == null ? "" : incoming.remoteFlinkCluster.trim();
        String current = existing == null || existing.remoteFlinkCluster == null
                ? "" : existing.remoteFlinkCluster.trim();
        if (!requested.equals(current) && !"ADMIN".equalsIgnoreCase(role)) {
            throw new SecurityException("仅管理员可以设置或修改远程 Flink 集群地址");
        }
        incoming.remoteFlinkCluster = requested;
        remoteCluster(incoming);
        String node=incoming.workerNode==null?"":incoming.workerNode.trim();
        String old=existing==null||existing.workerNode==null?"":existing.workerNode.trim();
        if(!node.equals(old)&&!"ADMIN".equalsIgnoreCase(role))throw new SecurityException("仅管理员可配置执行节点");
        if(!node.isEmpty()&&(!node.matches("[A-Za-z0-9_-]{1,64}")||!requested.isEmpty()))
            throw new IllegalArgumentException("Worker ID 非法，或同时设置了远程 Flink");
        incoming.workerNode=node;
        boolean wasFenced=existing!=null&&existing.postgresFencing;
        if(incoming.postgresFencing!=wasFenced&&!"ADMIN".equalsIgnoreCase(role))throw new SecurityException("仅管理员可启用 PostgreSQL fencing");
        if(wasFenced&&!incoming.postgresFencing)throw new IllegalArgumentException("已启用 fencing 的任务不能降级为无隔离执行");
    }

    /** 管理员重置同步位点：删除任务的全部保留检查点，下次启动按启动模式重新开始。 */
    public synchronized void discardPosition(String taskId) throws IOException {
        if(workers!=null&&workers.remoteGuarded(taskId))throw new IllegalStateException("远程作业尚未确认终止");
        if(workerPinned(taskId)){
            if(!WorkerDispatch.terminal(workers.status(taskId)))throw new IllegalStateException("Worker stop not confirmed");
            if(!WorkerDispatch.terminal(workers.reset(taskId)))throw new IllegalStateException("Worker reset not confirmed");
            return;
        }
        RunningTask rt = runningTasks.get(taskId);
        if (rt != null && isActive(rt.status)) {
            throw new IllegalStateException("请先停止任务再重置同步位点");
        }
        SharedCheckpointStorage.requireLocal(checkpointDirectory(taskId)); // no automatic deletion of shared state
        FlinkRecovery.deleteRecursively(checkpointDirectory(taskId));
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
        if (Files.isDirectory(checkpointDir) && !fingerprint.equals(readFingerprint(checkpointDir))
                && FlinkRecovery.newestComplete(checkpointDir).isPresent()) {
            throw new IllegalStateException("同步配置与保留检查点不匹配。旧位点已保留；请还原配置，或由管理员明确重置位点后重新启动");
        }
    }

    private static String readFingerprint(Path checkpointDir) throws IOException {
        Path file = checkpointDir.resolve(FINGERPRINT_FILE);
        return Files.isRegularFile(file) ? Files.readString(file, StandardCharsets.UTF_8).trim() : null;
    }

    /**
     * 决定检查点能否继续使用的配置指纹：源与目标的连接身份、同步表、目标库/表名路由、字段与行转换、
     * 主键、启动模式、并行度和 DDL 演进方式。刷新间隔、批量大小、限速等调优参数不参与。
     */
    static String positionFingerprint(PlatformModels.SyncTaskConfig task,
                                      PlatformModels.DataSourceConfig src,
                                      PlatformModels.DataSourceConfig sink) {
        Map<String, Object> identity = new LinkedHashMap<>();
        if(task.postgresFencing)identity.put("postgresFencing",true);
        identity.put("source", endpointIdentity(src));
        if("postgres".equalsIgnoreCase(src.type)||"postgresql".equalsIgnoreCase(src.type))identity.put("postgresTableIdMode","database-schema-table-v1");
        identity.put("sink", endpointIdentity(sink));
        identity.put("tables", task.tables == null ? List.of() : task.tables.stream().sorted().toList());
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
        if (ds.jdbcParameters != null && !ds.jdbcParameters.isEmpty()) m.put("jdbcParameters", JdbcConnectionOptions.normalized(ds));
        String zone=DiagnosticService.serverTimeZone(ds);
        if(!"Asia/Shanghai".equals(zone))m.put("serverTimeZone",zone);
        return m;
    }

    /** 任务卡片展示的下次启动位点：恢复的检查点编号与完成时间，或配置变化导致的待人工处理状态。 */
    private Map<String,Object> nextStartPosition(String taskId){
        if(sharedCheckpoints==null)return readNextStartPosition(taskId);
        return positionCache.get(taskId,()->readNextStartPosition(taskId));
    }
    private Map<String, Object> readNextStartPosition(String taskId) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("positionManaged", false);
        m.put("resumeCheckpointId", null);
        m.put("resumeCheckpointTime", null);
        m.put("positionResetPending", false);
        m.put("positionError", null);
        PlatformModels.SyncTaskConfig task = store.findTask(taskId);
        if (task == null || (task.remoteFlinkCluster != null && !task.remoteFlinkCluster.isBlank())
                || task.workerNode!=null&&!task.workerNode.isBlank()) {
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
            if(sharedCheckpoints!=null){
                m.put("checkpointBackend","SHARED");
                var cp=sharedCheckpoints.inspect(taskId,dir,positionFingerprint(task,src,sink));
                cp.ifPresent(c->{m.put("resumeCheckpointId",c.id());m.put("resumeCheckpointTime",c.completedAt());});
                return m;
            }
            SharedCheckpointStorage.requireLocal(dir);
            m.put("checkpointBackend","LOCAL");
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

    public synchronized void confirmRemoteStopped(String taskId,boolean confirmed) throws IOException{
        if(!confirmed||workers==null||!workers.remoteGuarded(taskId))
            throw new IllegalStateException("请明确确认远程 Flink 作业已终止");
        var rt=runningTasks.get(taskId);
        if(rt!=null&&(!rt.launcherFinished||!"UNKNOWN".equals(getRuntimeStatus(taskId).get("status"))))
            throw new IllegalStateException("远程提交尚未结束或作业仍可查询，请正常停止");
        workers.clearRemote(taskId);runningTasks.remove(taskId);
    }

    public Map<String, Object> getRuntimeStatus(String taskId) {
        if(workerPinned(taskId))return workers.status(taskId);
        RunningTask rt = runningTasks.get(taskId);
        Map<String, Object> m = new LinkedHashMap<>();
        if (rt == null) {
            if(workers!=null&&workers.remoteGuarded(taskId)){
                var entry=workers.remoteEntry(taskId);
                if(entry!=null){
                    m.put("status","UNKNOWN");m.put("flinkJobId","PENDING".equals(entry.attempt())?null:entry.attempt());
                    m.put("positionManaged",false);m.put("logs",List.of());
                    m.put("errorMessage","控制台重启前的远程 Flink 作业尚未确认终止");
                    m.put("remoteGuarded",true);return m;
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
        boolean guarded=workers!=null&&workers.remoteGuarded(taskId);
        if ((isActive(rt.status)||guarded) && rt.jobClient != null) {
            try {
                JobStatus status = rt.jobClient.getJobStatus().get(2, TimeUnit.SECONDS);
                synchronized (rt) {
                    if (isActive(rt.status)||guarded) {
                        rt.flinkStatus = status;
                        String next = platformStatus(status);
                        if(guarded){
                            if(status==JobStatus.CANCELED||status==JobStatus.FAILED||status==JobStatus.FINISHED){
                                if(workers.clearRemoteIfJob(taskId,rt.flinkJobId))rt.status=next;
                            }else if(status==JobStatus.SUSPENDED)rt.status="UNKNOWN";
                            else if(!rt.cancelRequested.get())rt.status=next;
                        }else if (!rt.cancelRequested.get() || !isActive(next)) rt.status = next;
                    }
                }
            } catch (Exception ignored) {
                if(guarded)rt.status="UNKNOWN";
            }
        }
        if(guarded&&workers.remoteGuarded(taskId)&&!isActive(rt.status))rt.status="UNKNOWN";
        m.put("remoteGuarded",workers!=null&&workers.remoteGuarded(taskId));
        if(rt.lease!=null){m.put("leaseEpoch",rt.lease.fence().epoch());m.put("leaseState",rt.lease.state());}
        var capture = "RUNNING".equals(rt.status) ? CaptureProgress.forJob(rt.flinkJobId) : null;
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
        m.put("logs", rt.snapshotLogs());
        m.putAll(nextStartPosition(taskId));
        return m;
    }

    public int countActiveLocalExecutions(){return (int)runningTasks.values().stream().filter(rt->isActive(rt.status)).count();}

    public int countRunningTasks() {
        int cnt = 0;
        for (RunningTask rt : runningTasks.values()) {
            if (isActive(rt.status) && !"STOPPING".equals(rt.status)) {
                cnt++;
            }
        }
        if(workers!=null)for(var task:store.listTasks()){
            if(workerPinned(task.id)&&isActive(String.valueOf(workers.status(task.id).get("status"))))cnt++;
            else if(workers.remoteGuarded(task.id)&&!runningTasks.containsKey(task.id))cnt++;
        }
        return cnt;
    }

    public synchronized void shutdownAll() {
        closing=true;
        positionCache.close();
        for (String id : new ArrayList<>(runningTasks.keySet())) {
            stopTask(id);
        }
    }

    /** Keep the process lock if a local writer has not confirmed termination. */
    public boolean embeddedExecutionsStopped(){
        return runningTasks.values().stream().noneMatch(rt->rt.embedded&&(!rt.launcherFinished||isActive(rt.status)));
    }
}
