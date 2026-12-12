package com.dm8.cdc.app;

import com.dm8.cdc.platform.service.DiagnosticService;
import com.dm8.cdc.platform.service.FlinkRecovery;
import com.dm8.cdc.platform.web.CdcWebServer;
import java.io.File;
import java.util.Collections;
import org.apache.flink.cdc.cli.parser.YamlPipelineDefinitionParser;
import org.apache.flink.cdc.composer.PipelineExecution;
import org.apache.flink.cdc.composer.definition.PipelineDef;
import org.apache.flink.cdc.composer.flink.FlinkPipelineComposer;
import org.apache.flink.core.fs.Path;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Flink CDC 3.7.0 多源异构实时同步平台统一启动入口。
 *
 * <p>
 * 支持三种运维启动模式：
 * <ol>
 * <li><b>可视化 Web 控制台模式（默认）：</b>{@code --web [--port 18080] [--data-dir data]}
 * <li><b>命令行 YAML
 * 管道执行模式：</b>{@code --yaml config/dameng-to-starrocks.yaml [--remote flink-jm:8081] [--checkpoint-dir data/cli-checkpoints/x]}
 * （不传 {@code --remote} 时自动使用内置 Flink 2.2 MiniCluster 运行，传入时提交至远程 Flink 集群；
 * {@code --checkpoint-dir} 仅用于内置集群：检查点在取消/失败后保留，下次启动从最新完成的检查点恢复）
 * <li><b>命令行环境预检模式：</b>{@code --check [--dm-host ...] [--sr-host ...]}
 * （快速核验达梦 LogMiner 与 StarRocks Stream Load 是否就绪）
 * </ol>
 */
public class DamengToStarRocksApp {

    private static final Logger LOG = LoggerFactory.getLogger(DamengToStarRocksApp.class);

    public static void main(String[] args) throws Exception {
        if (hasFlag(args, "--worker")) {
            int port = Integer.parseInt(getArgValue(args, "--port", "18081"));
            var worker = new com.dm8.cdc.platform.service.WorkerServer(
                    java.nio.file.Path.of(getArgValue(args, "--data-dir", "worker-data")), port);
            worker.start();
            return;
        }
        if (args.length == 0 || hasFlag(args, "--web")) {
            int port = Integer.parseInt(getArgValue(args, "--port", "18080"));
            String dataDir = getArgValue(args, "--data-dir", "data");
            CdcWebServer server = new CdcWebServer(port, new File(dataDir));
            server.start();
            return;
        }

        if (hasFlag(args, "--replay-dlq")) {
            throw new IllegalStateException(
                    "Unsafe historical replay disabled; use --inspect-dlq and fix/resume or reconcile from source");
        }
        if (hasFlag(args, "--inspect-dlq")) {
            String file = getArgValue(args, "--inspect-dlq", null);
            if (file == null) throw new IllegalArgumentException("Usage: --inspect-dlq incident.json");
            var report = com.dm8.cdc.sink.jdbc.JdbcDeadLetterReplay.inspect(java.nio.file.Path.of(file));
            System.out.println(new com.fasterxml.jackson.databind.ObjectMapper()
                    .writerWithDefaultPrettyPrinter()
                    .writeValueAsString(report));
            return;
        }

        if (hasFlag(args, "--check")) {
            runCheck(args);
            return;
        }

        String yamlPath = getArgValue(args, "--yaml", "config/dameng-to-starrocks.yaml");
        String remote = getArgValue(args, "--remote", null);
        String checkpointDir = getArgValue(args, "--checkpoint-dir", null);
        runYamlPipeline(yamlPath, remote, checkpointDir);
    }

    public static void runYamlPipeline(String yamlPath, String remoteCluster, String checkpointDir) throws Exception {
        File f = new File(yamlPath);
        if (!f.exists()) {
            throw new IllegalArgumentException("YAML pipeline file not found: " + f.getAbsolutePath());
        }
        boolean remote = remoteCluster != null && !remoteCluster.isBlank();
        if (remote && checkpointDir != null) {
            throw new IllegalArgumentException("--checkpoint-dir 只用于内置 MiniCluster；远程集群的检查点与恢复请在该集群上配置");
        }
        LOG.info("Loading Flink CDC 3.7.0 Pipeline YAML: {}", f.getAbsolutePath());

        YamlPipelineDefinitionParser parser = new YamlPipelineDefinitionParser();
        PipelineDef pipelineDef = parser.parse(new Path(f.toURI()), FlinkRecovery.pipelineConfiguration());

        org.apache.flink.configuration.Configuration flinkCfg = FlinkRecovery.jobConfiguration();

        FlinkPipelineComposer composer;
        if (remote) {
            DiagnosticService.ReplicationEndpoint endpoint =
                    DiagnosticService.hostPortEndpoint(remoteCluster, "--remote 须为 host:port（如 flink-jm:8081）");
            flinkCfg.setString("rest.address", endpoint.host());
            flinkCfg.setString("rest.port", String.valueOf(endpoint.port()));
            composer = FlinkPipelineComposer.ofRemoteCluster(flinkCfg, Collections.emptyList());
            LOG.info("Submitting Flink CDC 3.7.0 Pipeline to remote cluster {}", remoteCluster);
        } else {
            if (checkpointDir != null) {
                java.nio.file.Path dir = java.nio.file.Path.of(checkpointDir);
                FlinkRecovery.enableRetainedCheckpoints(flinkCfg, dir)
                        .ifPresentOrElse(
                                c -> LOG.info("Resuming from retained checkpoint #{} at {}", c.id(), c.directory()),
                                () -> LOG.info(
                                        "No complete checkpoint under {}; starting with the YAML startup mode",
                                        dir.toAbsolutePath()));
            }
            composer = FlinkPipelineComposer.ofMiniCluster(flinkCfg, Collections.emptyList());
            LOG.info("Starting Flink CDC 3.7.0 Pipeline on local MiniCluster...");
        }

        PipelineExecution execution = composer.compose(pipelineDef);
        PipelineExecution.ExecutionInfo info = execution.execute();
        LOG.info("Pipeline executed: id={}, desc={}", info.getId(), info.getDescription());
    }

    private static void runCheck(String[] args) {
        DiagnosticService diag = new DiagnosticService();
        String dmHost = getArgValue(args, "--dm-host", "127.0.0.1");
        int dmPort = Integer.parseInt(getArgValue(args, "--dm-port", "5236"));
        String dmUser = getArgValue(args, "--dm-user", "SYSDBA");
        String dmPass = getArgValue(args, "--dm-pass", System.getenv().getOrDefault("CDC_DM_PASSWORD", ""));

        String srHost = getArgValue(args, "--sr-host", "127.0.0.1");
        int srPort = Integer.parseInt(getArgValue(args, "--sr-port", "9030"));
        String srLoad = getArgValue(args, "--sr-load", srHost + ":8040");
        String srUser = getArgValue(args, "--sr-user", "root");
        String srPass = getArgValue(args, "--sr-pass", System.getenv().getOrDefault("CDC_SR_PASSWORD", ""));

        printReport("Dameng 8", diag.checkDameng(dmHost, dmPort, dmUser, dmPass));
        printReport("StarRocks", diag.checkStarRocks(srHost, srPort, srLoad, srUser, srPass));
    }

    private static void printReport(String title, DiagnosticService.DiagnosticReport r) {
        System.out.println("========== " + title + " Pre-flight Diagnostics ==========");
        System.out.println("Summary: " + r.summary + " (cdcReady=" + r.cdcReady + ")");
        for (DiagnosticService.CheckItem c : r.checks) {
            System.out.printf("  [%s] %s => %s (%s)%n", c.status, c.title, c.value, c.message);
            if (c.fixSql != null) {
                System.out.println("    Fix SQL:\n" + c.fixSql);
            }
        }
    }

    private static boolean hasFlag(String[] args, String flag) {
        for (String a : args) {
            if (flag.equals(a)) return true;
        }
        return false;
    }

    private static String getArgValue(String[] args, String key, String defaultVal) {
        for (int i = 0; i < args.length - 1; i++) {
            if (key.equals(args[i])) {
                return args[i + 1];
            }
        }
        return defaultVal;
    }
}
