package com.dm8.cdc.platform.service;

import com.dm8.cdc.connector.debezium.CaptureProgress;
import com.dm8.cdc.platform.model.PlatformModels;
import com.dm8.cdc.platform.store.PlatformStore;
import org.apache.flink.api.common.JobStatus;
import org.apache.flink.cdc.cli.parser.YamlPipelineDefinitionParser;
import org.apache.flink.cdc.common.configuration.Configuration;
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

import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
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
 * </ul>
 */
public class TaskRunnerService {

    private static final Logger LOG = LoggerFactory.getLogger(TaskRunnerService.class);
    private static final int MAX_GLOBAL_LOGS = 500;
    private static final int MAX_TASK_LOGS = 200;
    private static final DateTimeFormatter TS_FMT = DateTimeFormatter.ofPattern("HH:mm:ss.SSS")
            .withZone(ZoneId.systemDefault());

    private final PlatformStore store;
    private final DiagnosticService diagnosticService;
    private final Map<String, RunningTask> runningTasks = new ConcurrentHashMap<>();
    private final Deque<String> globalLogs = new ArrayDeque<>(MAX_GLOBAL_LOGS);

    public static class RunningTask {
        public final String taskId;
        public volatile String status = "STARTING";
        public volatile String flinkJobId;
        public volatile JobStatus flinkStatus;
        public volatile long startedAt;
        public volatile String errorMessage;
        public volatile JobClient jobClient;
        public volatile Thread launcherThread;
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

    public TaskRunnerService(PlatformStore store, DiagnosticService diagnosticService) {
        this.store = store;
        this.diagnosticService = diagnosticService;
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

    public synchronized Map<String, Object> startTask(String taskId) throws Exception {
        PlatformModels.SyncTaskConfig task = store.findTask(taskId);
        if (task == null) {
            throw new IllegalArgumentException("任务不存在: " + taskId);
        }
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

        if ("debezium".equals(src.captureEngine) || "kingbase".equalsIgnoreCase(src.type)) {
            if (task.parallelism != 1 || (task.remoteFlinkCluster != null && !task.remoteFlinkCluster.isBlank())) {
                throw new IllegalArgumentException("Debezium 直连任务仅支持内置 Flink，且并行度须为 1");
            }
            if (java.util.Set.of("kafka", "doris").contains(sink.type)) {
                throw new IllegalArgumentException("Debezium 直连任务仅支持 StarRocks 或 JDBC 目标");
            }
        }
        SourceConnectorManager.validateInstalled(src);
        String executionYaml = PipelineYamlBuilder.buildYaml(src, sink, task, false, handoffKafka);

        // TiDB handoff requires preloaded target tables. Kafka has no JDBC namespace.
        if (!tiDbSource && !ConnectorTypes.NON_JDBC_SINKS.contains(sink.type)
                && task.targetDatabase != null && !task.targetDatabase.isBlank()) {
            diagnosticService.createTargetNamespace(sink, task.targetDatabase);
        }

        // Persist only the masked configuration. The execution YAML stays in memory.
        if (!tiDbSource) {
            task.generatedYaml = PipelineYamlBuilder.buildYaml(src, sink, task, true);
            store.saveTask(task);
        }

        RunningTask rt = new RunningTask(taskId);
        runningTasks.put(taskId, rt);
        rt.appendLog("[INFO] 正在解析 Flink CDC 3.7.0 Pipeline YAML 并提交作业...");

        Thread launcher = new Thread(
                () -> {
                    try {
                        if (rt.cancelRequested.get()) {
                            rt.status = "STOPPED";
                            rt.appendLog("[INFO] 作业在提交前已被用户取消");
                            return;
                        }
                        YamlPipelineDefinitionParser parser = new YamlPipelineDefinitionParser();
                        PipelineDef pipelineDef = parser.parse(executionYaml, new Configuration());

                        org.apache.flink.configuration.Configuration flinkCfg = new org.apache.flink.configuration.Configuration();
                        flinkCfg.setString("execution.checkpointing.interval", "10s");
                        flinkCfg.setString("execution.checkpointing.mode", "EXACTLY_ONCE");
                        flinkCfg.setString("classloader.resolve-order", "parent-first");
                        flinkCfg.setString(
                                "taskmanager.numberOfTaskSlots",
                                String.valueOf(Math.max(4, task.parallelism * 2)));

                        FlinkPipelineComposer composer;
                        if (task.remoteFlinkCluster != null && !task.remoteFlinkCluster.isBlank()) {
                            String[] hp = task.remoteFlinkCluster.trim().split(":");
                            flinkCfg.setString("rest.address", hp[0]);
                            flinkCfg.setString(
                                    "rest.port",
                                    hp.length > 1 ? hp[1] : "8081");
                            composer = FlinkPipelineComposer.ofRemoteCluster(
                                    flinkCfg, Collections.emptyList());
                            rt.appendLog("[INFO] 提交至远程 Flink 集群: " + task.remoteFlinkCluster);
                        } else {
                            composer = FlinkPipelineComposer.ofMiniCluster(
                                    flinkCfg, Collections.emptyList());
                            rt.appendLog("[INFO] 使用内置 Flink 2.2 MiniCluster 启动 CDC 3.7.0 Pipeline...");
                        }

                        composer.compose(pipelineDef);
                        if (rt.cancelRequested.get()) {
                            rt.status = "STOPPED";
                            rt.appendLog("[INFO] 作业在启动前已被用户取消");
                            return;
                        }
                        JobClient client = composer.getEnv().executeAsync(task.name);
                        rt.flinkJobId = client.getJobID().toHexString();
                        rt.jobClient = client;
                        if (rt.cancelRequested.get()) {
                            rt.appendLog("[INFO] 检测到启动期间的停止请求，立即取消作业 " + rt.flinkJobId);
                            rt.status = "STOPPING";
                            try {
                                client.cancel().get(10, TimeUnit.SECONDS);
                            } catch (Exception e) {
                                rt.appendLog("[WARN] 尚未确认作业已停止: " + e.getMessage());
                            }
                            return;
                        }
                        rt.appendLog("[INFO] 作业已提交，等待 Flink 启动。JobID = " + rt.flinkJobId);
                        LOG.info("Task {} started with Flink JobID {}", task.name, rt.flinkJobId);

                        // Monitor job completion/failure asynchronously
                        client.getJobExecutionResult()
                                .whenComplete(
                                        (res, err) -> recordCompletion(rt, task.name, err));
                    } catch (Throwable e) {
                        rt.status = "FAILED";
                        rt.errorMessage = e.getMessage();
                        rt.appendLog("[ERROR] 启动失败: " + e.getMessage());
                        LOG.error("Failed to start task {}", task.name, e);
                    }
                },
                "task-launcher-" + taskId);
        launcher.setDaemon(true);
        rt.launcherThread = launcher;
        launcher.start();

        return getRuntimeStatus(taskId);
    }

    private static void recordCompletion(RunningTask rt, String taskName, Throwable error) {
        synchronized (rt) {
            if (error == null) {
                rt.flinkStatus = JobStatus.FINISHED;
                rt.status = "FINISHED";
                rt.appendLog("[INFO] 作业运行完成");
                return;
            }
            String message = error.getCause() != null ? error.getCause().getMessage() : error.getMessage();
            if ("STOPPING".equals(rt.status) || rt.flinkStatus == JobStatus.CANCELED
                    || (message != null && message.contains("CANCELED"))) {
                rt.flinkStatus = JobStatus.CANCELED;
                rt.status = "STOPPED";
                rt.appendLog("[INFO] 同步作业已停止");
                return;
            }
            rt.flinkStatus = JobStatus.FAILED;
            rt.status = "FAILED";
            rt.errorMessage = message;
            rt.appendLog("[ERROR] 作业异常终止: " + message);
            LOG.error("Task {} failed", taskName, error);
        }
    }

    public synchronized Map<String, Object> stopTask(String taskId) {
        RunningTask rt = runningTasks.get(taskId);
        if (rt == null) {
            return getRuntimeStatus(taskId);
        }
        synchronized (rt) {
            if (!isActive(rt.status)) return getRuntimeStatus(taskId);
            rt.cancelRequested.set(true);
            rt.status = "STOPPING";
        }
        rt.appendLog("[INFO] 正在发送取消信号停止 Flink CDC 作业...");
        JobClient client = rt.jobClient;
        if (client != null) {
            try {
                client.cancel().get(15, TimeUnit.SECONDS);
                rt.appendLog("[INFO] Flink 已接受取消请求 (JobID=" + rt.flinkJobId + ")");
            } catch (Exception e) {
                rt.appendLog("[WARN] 尚未确认作业已停止: " + e.getMessage());
            }
        } else {
            if (rt.launcherThread != null) {
                rt.launcherThread.interrupt();
            }
        }
        return getRuntimeStatus(taskId);
    }

    /** 停止任务并从内存运行态注册表中彻底移除（任务删除时调用，避免内存泄漏）。 */
    public synchronized void removeTask(String taskId) {
        String status = String.valueOf(stopTask(taskId).get("status"));
        if ("STOPPING".equals(status)) {
            throw new IllegalStateException("请等待作业停止后再删除任务");
        }
        runningTasks.remove(taskId);
    }

    private static boolean isActive(String status) {
        return switch (status) {
            case "STARTING", "RUNNING", "RESTARTING", "STOPPING", "FAILING" -> true;
            default -> false;
        };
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

    public Map<String, Object> getRuntimeStatus(String taskId) {
        RunningTask rt = runningTasks.get(taskId);
        Map<String, Object> m = new LinkedHashMap<>();
        if (rt == null) {
            m.put("status", "STOPPED");
            m.put("flinkJobId", null);
            m.put("flinkStatus", null);
            m.put("capturePhase", null);
            m.put("captureCheckpointId", null);
            m.put("startedAt", null);
            m.put("errorMessage", null);
            m.put("logs", List.of());
            return m;
        }
        if (isActive(rt.status) && rt.jobClient != null) {
            try {
                JobStatus status = rt.jobClient.getJobStatus().get(2, TimeUnit.SECONDS);
                synchronized (rt) {
                    if (isActive(rt.status)) {
                        rt.flinkStatus = status;
                        String next = platformStatus(status);
                        if (!rt.cancelRequested.get() || !isActive(next)) rt.status = next;
                    }
                }
            } catch (Exception ignored) {
                // Keep the last known state if Flink cannot be queried.
            }
        }
        var capture = "RUNNING".equals(rt.status) ? CaptureProgress.forJob(rt.flinkJobId) : null;
        m.put("flinkStatus", rt.flinkStatus == null ? null : rt.flinkStatus.name());
        m.put("capturePhase", capture == null ? null : capture.phase().name());
        m.put("captureCheckpointId", capture == null ? null : capture.lastCheckpointId());
        m.put("status", rt.status);
        m.put("flinkJobId", rt.flinkJobId);
        m.put("startedAt", rt.startedAt);
        m.put("errorMessage", rt.errorMessage);
        m.put("logs", rt.snapshotLogs());
        return m;
    }

    public int countRunningTasks() {
        int cnt = 0;
        for (RunningTask rt : runningTasks.values()) {
            if (isActive(rt.status) && !"STOPPING".equals(rt.status)) {
                cnt++;
            }
        }
        return cnt;
    }

    public void shutdownAll() {
        for (String id : new ArrayList<>(runningTasks.keySet())) {
            stopTask(id);
        }
    }
}
