package com.dm8.cdc.platform.web;

import com.dm8.cdc.platform.service.ControllerLeaderElection;
import com.dm8.cdc.platform.service.JdbcBatchSyncService;
import com.dm8.cdc.platform.service.WorkerDispatch;
import com.dm8.cdc.platform.store.PlatformStore;
import com.sun.net.httpserver.HttpExchange;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;

/** 纯内网 Prometheus 指标端点处理器（零外部依赖，支持可选 {@code CDC_METRICS_TOKEN} Bearer 鉴权）。 */
final class WebMetricsHandler {

    private final WebContext web;
    private final ControllerLeaderElection leaderElection;
    private final PlatformStore store;
    private final JdbcBatchSyncService jdbcBatch;
    private final WorkerDispatch workers;
    private final String metricsToken;

    WebMetricsHandler(
            WebContext web,
            ControllerLeaderElection leaderElection,
            PlatformStore store,
            JdbcBatchSyncService jdbcBatch,
            WorkerDispatch workers) {
        this(web, leaderElection, store, jdbcBatch, workers, System.getenv("CDC_METRICS_TOKEN"));
    }

    WebMetricsHandler(
            WebContext web,
            ControllerLeaderElection leaderElection,
            PlatformStore store,
            JdbcBatchSyncService jdbcBatch,
            WorkerDispatch workers,
            String metricsToken) {
        this.web = web;
        this.leaderElection = leaderElection;
        this.store = store;
        this.jdbcBatch = jdbcBatch;
        this.workers = workers;
        this.metricsToken = (metricsToken == null || metricsToken.isBlank()) ? null : metricsToken.trim();
    }

    static boolean isAuthorized(String expectedToken, String authorizationHeader) {
        if (expectedToken == null || expectedToken.isBlank()) {
            return true;
        }
        if (authorizationHeader == null || !authorizationHeader.startsWith("Bearer ")) {
            return false;
        }
        String provided = authorizationHeader.substring(7).trim();
        return MessageDigest.isEqual(
                expectedToken.getBytes(StandardCharsets.UTF_8), provided.getBytes(StandardCharsets.UTF_8));
    }

    void handle(HttpExchange ex) throws IOException {
        if (!"GET".equalsIgnoreCase(ex.getRequestMethod())) {
            web.sendText(ex, 405, "Method Not Allowed\n", "text/plain; charset=utf-8");
            return;
        }
        if (!isAuthorized(metricsToken, ex.getRequestHeaders().getFirst("Authorization"))) {
            ex.getResponseHeaders().set("WWW-Authenticate", "Bearer realm=\"metrics\"");
            web.sendText(ex, 401, "Unauthorized\n", "text/plain; charset=utf-8");
            return;
        }
        var ha = leaderElection.status();
        Runtime runtime = Runtime.getRuntime();
        long heapUsed = runtime.totalMemory() - runtime.freeMemory();
        long heapMax = runtime.maxMemory();
        int dataSourceCount = store.listDataSources().size();
        int taskCount = store.listTasks().size();
        int batchJobCount = jdbcBatch.list().size();
        long activeWorkers = workers == null
                ? 0L
                : workers.cachedNodes().stream()
                        .filter(n -> "ONLINE".equals(n.status()))
                        .count();
        StringBuilder sb = new StringBuilder(1024);
        sb.append(
                "# HELP dsp_controller_leader Whether this controller holds active HA leadership (1=LEADER, 0=STANDBY)\n");
        sb.append("# TYPE dsp_controller_leader gauge\n");
        sb.append("dsp_controller_leader ").append(ha.isLeader() ? 1 : 0).append('\n');
        sb.append("# HELP dsp_controller_epoch Monotonic HA leadership epoch\n");
        sb.append("# TYPE dsp_controller_epoch gauge\n");
        sb.append("dsp_controller_epoch ").append(ha.epoch()).append('\n');
        sb.append("# HELP dsp_platform_store_version Monotonic platform metadata store version\n");
        sb.append("# TYPE dsp_platform_store_version gauge\n");
        sb.append("dsp_platform_store_version ").append(store.stateVersion()).append('\n');
        sb.append("# HELP dsp_datasources_total Configured data source count\n");
        sb.append("# TYPE dsp_datasources_total gauge\n");
        sb.append("dsp_datasources_total ").append(dataSourceCount).append('\n');
        sb.append("# HELP dsp_tasks_total Configured CDC sync task count\n");
        sb.append("# TYPE dsp_tasks_total gauge\n");
        sb.append("dsp_tasks_total ").append(taskCount).append('\n');
        sb.append("# HELP dsp_jdbc_batch_jobs_total Configured JDBC batch sync job count\n");
        sb.append("# TYPE dsp_jdbc_batch_jobs_total gauge\n");
        sb.append("dsp_jdbc_batch_jobs_total ").append(batchJobCount).append('\n');
        sb.append("# HELP dsp_workers_online Online managed worker nodes\n");
        sb.append("# TYPE dsp_workers_online gauge\n");
        sb.append("dsp_workers_online ").append(activeWorkers).append('\n');
        sb.append("# HELP dsp_jvm_heap_used_bytes JVM heap memory currently used in bytes\n");
        sb.append("# TYPE dsp_jvm_heap_used_bytes gauge\n");
        sb.append("dsp_jvm_heap_used_bytes ").append(heapUsed).append('\n');
        sb.append("# HELP dsp_jvm_heap_max_bytes JVM maximum heap memory in bytes\n");
        sb.append("# TYPE dsp_jvm_heap_max_bytes gauge\n");
        sb.append("dsp_jvm_heap_max_bytes ").append(heapMax).append('\n');
        web.sendText(ex, 200, sb.toString(), "text/plain; version=0.0.4; charset=utf-8");
    }
}
