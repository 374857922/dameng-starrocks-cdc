package com.dm8.cdc.platform.web;

import com.dm8.cdc.platform.model.PlatformModels;
import com.dm8.cdc.platform.service.AiAssistantService;
import com.dm8.cdc.platform.service.AiConfigService;
import com.dm8.cdc.platform.service.AlertCenterService;
import com.dm8.cdc.platform.service.AuditLog;
import com.dm8.cdc.platform.service.AuthService;
import com.dm8.cdc.platform.service.DiagnosticService;
import com.dm8.cdc.platform.service.ParityService;
import com.dm8.cdc.platform.service.PipelineYamlBuilder;
import com.dm8.cdc.platform.service.QualityCenter;
import com.dm8.cdc.platform.service.TaskRunnerService;
import com.dm8.cdc.platform.service.TiDbMapping;
import com.dm8.cdc.platform.service.TiDbMappingService;
import com.dm8.cdc.platform.service.TiDbMirrorService;
import com.dm8.cdc.platform.service.WorkerDispatch;
import com.dm8.cdc.platform.store.PlatformStore;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Semaphore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 内置轻量级 Web 管理控制台服务端（基于 JDK {@link HttpServer}，零 Spring Boot 依赖冲突）。
 *
 * <p>
 * 【运维与接口架构说明】
 * <ul>
 * <li>静态前端资源位于 {@code classpath:/static/}（{@code index.html} / {@code app.js} /
 * {@code styles.css}），
 * 纯原生 ES6 + CSS，无外网 CDN 依赖，内网离线环境可直接打开。
 * <li>鉴权策略：除 {@code GET /api/health} 与 {@code POST /api/auth/login} 外，其余所有
 * {@code /api/**}
 * 接口均强制校验 {@code Authorization: Bearer <token>}；用户管理接口额外校验 {@code ADMIN} 角色。
 * <li>安全脱敏：对外返回数据源列表时统一通过 {@link #maskDataSource} 将数据库密码脱敏为 {@code ******}。
 * <li>优雅停机：注册 JVM ShutdownHook，在进程退出时先取消所有运行中的 Flink CDC 作业再停止 HTTP 服务。
 * </ul>
 */
public class CdcWebServer implements WebContext {

    private static final boolean CORE_IMAGE = "core".equals(System.getenv("CDC_IMAGE_EDITION"));
    private static final List<String> CORE_DATA_SOURCE_TYPES =
            List.of("dameng", "kingbase", "mysql", "postgres", "sqlserver", "mongodb", "starrocks", "tidb");

    private static void requireAvailableDataSourceType(String type) {
        if (CORE_IMAGE
                && type != null
                && !CORE_DATA_SOURCE_TYPES.contains(type.strip().toLowerCase(Locale.ROOT))) {
            throw new IllegalArgumentException("精简版不提供该数据源类型，请使用完整版镜像");
        }
    }

    private static final Logger LOG = LoggerFactory.getLogger(CdcWebServer.class);

    private final AuditLog auditLog;
    private final ParityService parity = new ParityService();
    private final Semaphore paritySlots = new Semaphore(2);
    private final Semaphore scanSlots = new Semaphore(2);
    private final Semaphore repairSlots = new Semaphore(2);
    private final Semaphore preflightSlots = new Semaphore(2);
    private final com.dm8.cdc.platform.service.ParityJobs parityJobs;
    private final com.dm8.cdc.platform.service.TableResyncJobs tableResync;
    private final QualityCenter quality;
    private final com.dm8.cdc.platform.service.TaskSchemaHistory schemaHistory;
    private final com.dm8.cdc.platform.service.SyncProbe syncProbe;
    private final com.dm8.cdc.platform.service.ApiPullService apiPull;
    private final com.dm8.cdc.platform.service.JdbcBatchSyncService jdbcBatch;
    private final com.dm8.cdc.platform.service.CsvImportService csvImport;
    private final com.dm8.cdc.platform.service.DirectoryWatchImportService inboxWatch;
    private final com.dm8.cdc.platform.service.SyncTrendHistory syncTrends;
    private final com.dm8.cdc.platform.service.CriticalTableSla tableSla;
    private final com.dm8.cdc.platform.service.HistoryRetention historyRetention;
    private final int port;
    private final java.nio.file.Path dataPath;
    private WorkerDispatch workers;
    private final PlatformStore store;
    private final AuthService authService;
    private final DiagnosticService diagnosticService;
    private final TaskRunnerService taskRunnerService;
    private final com.dm8.cdc.platform.service.ControllerLeaderElection leaderElection;
    private final com.dm8.cdc.platform.service.StarRocksLoadOpsService starRocksLoadOps =
            new com.dm8.cdc.platform.service.StarRocksLoadOpsService();
    private final WebMetricsHandler metricsHandler;
    private final AuthWebHandler authHandler;
    private final TiDbMirrorService mirror;
    private final AlertCenterService alerts;
    private final AiConfigService aiConfig;
    private final AiAssistantService aiAssistant;
    private final JdbcBatchWebHandler jdbcBatchHandler;
    private final NonCdcScheduleWebHandler nonCdcScheduleHandler;
    private final StarRocksLoadOpsWebHandler starRocksLoadOpsHandler;
    private final TrustedProxyResolver trustedProxies = TrustedProxyResolver.fromEnvironment();
    private final ObjectMapper mapper;
    private java.util.concurrent.ExecutorService httpExecutor;
    private HttpServer server;

    public CdcWebServer(int port, File dataDir) throws IOException {
        this.port = port;
        this.dataPath = dataDir.toPath();
        String nodesFile = System.getenv("CDC_WORKER_NODES_FILE");
        this.workers = new WorkerDispatch(
                dataPath.resolve("worker-assignments.json"),
                nodesFile == null || nodesFile.isBlank() ? null : java.nio.file.Path.of(nodesFile));
        try {
            this.store = new PlatformStore(dataDir);
            this.auditLog = new AuditLog(dataDir.toPath().resolve("audit.jsonl"));
            this.quality = new QualityCenter(dataDir.toPath().resolve("quality.json"), store, parity, scanSlots);
            this.parityJobs = new com.dm8.cdc.platform.service.ParityJobs(quality, scanSlots);
            this.authService = new AuthService(store);
            this.diagnosticService = new DiagnosticService();
            this.taskRunnerService = new TaskRunnerService(
                    store, diagnosticService, dataDir.toPath().resolve("checkpoints"));
            this.schemaHistory = new com.dm8.cdc.platform.service.TaskSchemaHistory(
                    dataPath.resolve("schema-history"), store, taskRunnerService);
            this.tableResync = new com.dm8.cdc.platform.service.TableResyncJobs(
                    dataPath.resolve("table-resync"), store, taskRunnerService, parity);
            this.syncProbe = new com.dm8.cdc.platform.service.SyncProbe(
                    dataPath.resolve("sync-probes"), store, taskRunnerService);
            this.syncTrends = new com.dm8.cdc.platform.service.SyncTrendHistory(
                    dataPath.resolve("sync-trends"), store, taskRunnerService, syncProbe);
            this.tableSla = new com.dm8.cdc.platform.service.CriticalTableSla(
                    dataPath.resolve("table-sla"), store, taskRunnerService, quality, syncProbe);
            this.apiPull = new com.dm8.cdc.platform.service.ApiPullService(dataPath, store, taskRunnerService);
            this.csvImport = new com.dm8.cdc.platform.service.CsvImportService(
                    dataPath.resolve("csv-import"), store, taskRunnerService, diagnosticService);
            this.inboxWatch = new com.dm8.cdc.platform.service.DirectoryWatchImportService(dataPath, csvImport);
            this.historyRetention =
                    new com.dm8.cdc.platform.service.HistoryRetention(dataPath, quality, tableResync, syncTrends);
            this.mirror = new TiDbMirrorService(dataPath, store);
            this.alerts = new AlertCenterService(dataPath, store, taskRunnerService, quality, mirror);
            this.aiConfig = new AiConfigService(dataPath);
            this.aiAssistant = new AiAssistantService(aiConfig, store, diagnosticService, taskRunnerService);
            this.jdbcBatch = new com.dm8.cdc.platform.service.JdbcBatchSyncService(dataPath, store, taskRunnerService);
            this.leaderElection = com.dm8.cdc.platform.service.ControllerLeaderElection.fromEnvironment(
                    this::activateAsLeader, this::deactivateFromLeadership);
            this.metricsHandler = new WebMetricsHandler(this, leaderElection, store, jdbcBatch, workers);
            this.authHandler = new AuthWebHandler(this, authService);
            this.jdbcBatchHandler = new JdbcBatchWebHandler(this, jdbcBatch);
            this.nonCdcScheduleHandler = new NonCdcScheduleWebHandler(
                    this, new com.dm8.cdc.platform.service.NonCdcScheduleCenter(jdbcBatch, apiPull), inboxWatch);
            this.starRocksLoadOpsHandler = new StarRocksLoadOpsWebHandler(this, starRocksLoadOps);
            this.mapper = new ObjectMapper().configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);
            taskRunnerService.attachWorkers(workers);
        } catch (IOException | RuntimeException e) {
            workers.close();
            throw e;
        }
    }

    public void start() throws IOException {
        String bind = System.getenv().getOrDefault("CDC_WEB_BIND", "127.0.0.1");
        var address = java.net.InetAddress.getByName(bind);
        var admin = store.findUser("admin");
        if (!address.isLoopbackAddress()
                && admin != null
                && java.security.MessageDigest.isEqual(
                        AuthService.hashPassword("Admin@2026", admin.salt).getBytes(StandardCharsets.UTF_8),
                        admin.passwordHash.getBytes(StandardCharsets.UTF_8))) {
            throw new IllegalStateException("请先在本机修改旧默认管理员密码，再开放非回环地址");
        }
        try {
            this.server = HttpServer.create(new InetSocketAddress(address, port), 0);
        } catch (IOException | RuntimeException e) {
            workers.close();
            throw e;
        }
        this.httpExecutor = new java.util.concurrent.ThreadPoolExecutor(
                16,
                32,
                60L,
                java.util.concurrent.TimeUnit.SECONDS,
                new java.util.concurrent.ArrayBlockingQueue<>(256),
                r -> {
                    Thread t = new Thread(r, "cdc-web-http");
                    t.setDaemon(true);
                    return t;
                });
        this.server.setExecutor(this.httpExecutor);
        this.server.createContext("/metrics", metricsHandler::handle);
        this.server.createContext("/api/", this::handleApi);
        this.server.createContext("/", this::handleStatic);

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            LOG.info("Shutting down CDC Web Platform...");
            stop();
        }));

        this.server.start();
        if (leaderElection.haEnabled()) {
            leaderElection.start();
        } else {
            startBackgroundServices();
        }
        var ha = leaderElection.status();
        LOG.info("======================================================================");
        LOG.info("  DataSyncPilot 多源异构实时数据同步平台已启动!");
        LOG.info("  HTTP 监听地址: {}:{}", bind, port);
        LOG.info("  控制器角色: {} (haEnabled={}, nodeId={}, epoch={})", ha.role(), ha.haEnabled(), ha.nodeId(), ha.epoch());
        LOG.info("  元数据存储: {}", store.storageDescription());
        LOG.info("  管理员账号: admin；首次初始化使用 CDC_ADMIN_INITIAL_PASSWORD");
        LOG.info("======================================================================");
    }

    private void startBackgroundServices() {
        quality.start();
        schemaHistory.start();
        syncProbe.start();
        syncTrends.start();
        historyRetention.start();
        workers.startHeartbeat();
        taskRunnerService.startAutoResume();
        if (!leaderElection.haEnabled()) mirror.start();
        alerts.start();
        jdbcBatch.start();
        inboxWatch.start();
    }

    private void activateAsLeader() {
        LOG.info("Controller promoted to LEADER; reloading platform store and starting background schedulers");
        store.reloadFromRepository();
        startBackgroundServices();
    }

    private void deactivateFromLeadership() {
        LOG.warn("Controller demoted to STANDBY; halting active embedded executions");
        taskRunnerService.shutdownAll();
    }

    private void closeWorkerDispatch() {
        if (workers != null && taskRunnerService.embeddedExecutionsStopped())
            try {
                workers.close();
            } catch (IOException e) {
                LOG.warn("Cannot close worker ledger", e);
            }
    }

    public void stop() {
        if (server != null) server.stop(1);
        if (httpExecutor != null) httpExecutor.shutdownNow();
        leaderElection.close();
        alerts.close();
        mirror.close();
        jdbcBatch.close();
        inboxWatch.close();
        apiPull.close();
        csvImport.close();
        tableResync.close();
        parityJobs.close();
        quality.close();
        schemaHistory.close();
        syncProbe.close();
        syncTrends.close();
        historyRetention.close();
        taskRunnerService.shutdownAll();
        closeWorkerDispatch();
    }

    static boolean isSafeStaticPath(String path) {
        if (path == null || !path.startsWith("/") || path.length() > 256) {
            return false;
        }
        if (path.contains("..") || path.contains("\\") || path.contains("//") || path.indexOf('\0') >= 0) {
            return false;
        }
        return path.matches("/[A-Za-z0-9/._-]*");
    }

    private void handleStatic(HttpExchange ex) throws IOException {
        String path = ex.getRequestURI().getPath();
        if (path == null || path.equals("/") || path.isEmpty()) {
            path = "/index.html";
        }
        if (!isSafeStaticPath(path)) {
            sendText(ex, 403, "Forbidden", "text/plain");
            return;
        }
        String resourcePath = "/static" + path;
        try (InputStream is = getClass().getResourceAsStream(resourcePath)) {
            if (is == null) {
                // SPA fallback to index.html
                try (InputStream idx = getClass().getResourceAsStream("/static/index.html")) {
                    if (idx == null) {
                        sendText(ex, 404, "Not Found", "text/plain");
                        return;
                    }
                    sendBytes(ex, 200, idx.readAllBytes(), "text/html; charset=utf-8");
                    return;
                }
            }
            sendBytes(ex, 200, is.readAllBytes(), contentTypeFor(path));
        }
    }

    private void handleApi(HttpExchange ex) throws IOException {
        addCorsHeaders(ex);
        if ("OPTIONS".equalsIgnoreCase(ex.getRequestMethod())) {
            ex.sendResponseHeaders(204, -1);
            return;
        }

        String method = ex.getRequestMethod().toUpperCase();
        String path = ex.getRequestURI().getPath();

        String auditUser = "";
        String auditResource = path;
        boolean auditRead = false;
        try {
            // Public endpoints
            if ("GET".equals(method) && "/api/health".equals(path)) {
                var ha = leaderElection.status();
                Map<String, Object> payload = new LinkedHashMap<>();
                payload.put("status", "UP");
                payload.put("edition", CORE_IMAGE ? "core" : "full");
                payload.put("allowedDataSourceTypes", CORE_IMAGE ? CORE_DATA_SOURCE_TYPES : List.of());
                payload.put("haEnabled", ha.haEnabled());
                payload.put("controllerRole", ha.role());
                payload.put("controllerNodeId", ha.nodeId());
                payload.put("controllerEpoch", ha.epoch());
                sendJson(ex, 200, payload);
                return;
            }
            if ("GET".equals(method) && "/api/ready".equals(path)) {
                var ha = leaderElection.status();
                sendJson(
                        ex,
                        ha.isLeader() ? 200 : 503,
                        Map.of(
                                "ready", ha.isLeader(),
                                "controllerRole", ha.role(),
                                "controllerNodeId", ha.nodeId(),
                                "controllerEpoch", ha.epoch()));
                return;
            }
            if (!leaderElection.isLeader() && !"GET".equals(method) && !"HEAD".equals(method)) {
                sendJson(ex, 503, Map.of("error", "当前控制器处于备节点（STANDBY）状态，请将写操作转发至主节点", "controllerRole", "STANDBY"));
                return;
            }
            if ("GET".equals(method) && "/api/auth/captcha".equals(path)) {
                try {
                    sendJson(ex, 200, authService.generateCaptcha(clientIp(ex)));
                } catch (AuthService.ThrottledException e) {
                    sendJson(ex, 429, Map.of("error", e.getMessage()));
                }
                return;
            }
            if ("POST".equals(method) && "/api/auth/login".equals(path)) {
                Map<String, String> body = readJson(ex, new TypeReference<>() {});
                String attemptedUser = java.util.Objects.toString(body.get("username"), "");
                auditUser = attemptedUser.length() <= 128 ? attemptedUser : attemptedUser.substring(0, 128);
                if (!authService.verifyCaptcha(body.get("captchaId"), body.get("captchaAnswer"))) {
                    sendJson(ex, 400, Map.of("error", "验证码错误或已过期，请重新计算"));
                    return;
                }
                AuthService.SessionInfo session;
                try {
                    session = authService.login(body.get("username"), body.get("password"), clientIp(ex));
                } catch (AuthService.ThrottledException e) {
                    sendJson(ex, 429, Map.of("error", e.getMessage()));
                    return;
                }
                if (session == null) {
                    sendJson(ex, 401, Map.of("error", "用户名或密码错误"));
                    return;
                }
                sendJson(
                        ex,
                        200,
                        Map.of(
                                "token", session.token,
                                "username", session.username,
                                "displayName", session.displayName,
                                "role", session.role,
                                "expiresAt", session.expiresAt));
                return;
            }

            // Authenticated endpoints
            String token = extractBearerToken(ex);
            AuthService.SessionInfo session = authService.validateToken(token);
            if (session == null) {
                sendJson(ex, 401, Map.of("error", "未登录或会话已过期，请重新登录"));
                return;
            }

            auditUser = session.username;
            if ("GET".equals(method) && "/api/audit".equals(path)) {
                requireAdmin(session);
                var query = parseQuery(ex.getRequestURI().getRawQuery());
                long from = Long.parseLong(query.getOrDefault("from", "0"));
                long to = Long.parseLong(query.getOrDefault("to", String.valueOf(Long.MAX_VALUE)));
                if (from > to) throw new IllegalArgumentException("审计查询起始时间必须早于结束时间");
                if ("true".equals(query.get("export"))) {
                    auditResource = path + "/export";
                    var exportFile = Files.createTempFile("cdc-audit-", ".json");
                    try {
                        long skipped = auditLog.export(query.get("username"), from, to, exportFile);
                        ex.getResponseHeaders().set("X-Audit-Skipped-Lines", String.valueOf(skipped));
                        ex.getResponseHeaders().set("Content-Disposition", "attachment; filename=audit.json");
                        ex.getResponseHeaders().set("Content-Type", "application/json; charset=utf-8");
                        ex.getResponseHeaders().set("Cache-Control", "no-store");
                        addSecurityHeaders(ex);
                        ex.sendResponseHeaders(200, Files.size(exportFile));
                        try (var out = ex.getResponseBody()) {
                            Files.copy(exportFile, out);
                        }
                    } finally {
                        Files.deleteIfExists(exportFile);
                    }
                } else {
                    var result = auditLog.query(query.get("username"), from, to, 500);
                    // The body stays the entry array the console reads; unreadable lines are reported in a header.
                    ex.getResponseHeaders().set("X-Audit-Skipped-Lines", String.valueOf(result.skippedLines()));
                    sendJson(ex, 200, result.entries());
                }
                return;
            }
            if ("/api/config/backup/preview".equals(path) && "POST".equals(method)) {
                requireAdmin(session);
                sendJson(
                        ex,
                        200,
                        store.previewImport(mapper.readValue(
                                readBoundedBody(ex, 16 * MAX_BODY_BYTES), PlatformStore.ConfigBackup.class)));
                return;
            }
            if ("/api/config/backup".equals(path)) {
                requireAdmin(session);
                if ("GET".equals(method)) {
                    ex.getResponseHeaders().set("Content-Disposition", "attachment; filename=cdc-config.json");
                    sendJson(ex, 200, store.exportConfig());
                    return;
                }
                if ("POST".equals(method)) {
                    sendJson(
                            ex,
                            200,
                            store.importConfig(mapper.readValue(
                                    readBoundedBody(ex, 16 * MAX_BODY_BYTES), PlatformStore.ConfigBackup.class)));
                    return;
                }
            }

            // Auth & User management
            if (authHandler.handle(ex, method, path, session, token)) {
                return;
            }

            // Dashboard summary
            if ("GET".equals(method) && "/api/dashboard".equals(path)) {
                List<PlatformModels.DataSourceConfig> dss = store.listDataSources();
                List<PlatformModels.SyncTaskConfig> tasks = store.listTasks();
                long srcCount = dss.stream()
                        .filter(d -> !"starrocks".equalsIgnoreCase(d.type))
                        .count();
                long sinkCount = dss.size();
                sendJson(
                        ex,
                        200,
                        Map.of(
                                "engineVersion",
                                "Realtime Sync Engine",
                                "totalDataSources",
                                dss.size(),
                                "damengSources",
                                srcCount,
                                "starrocksSinks",
                                sinkCount,
                                "totalTasks",
                                tasks.size(),
                                "runningTasks",
                                taskRunnerService.countRunningTasks(),
                                "currentUser",
                                session.username));
                return;
            }

            // Global live logs
            if ("GET".equals(method) && "/api/logs/recent".equals(path)) {
                sendJson(ex, 200, Map.of("logs", taskRunnerService.getGlobalLogs()));
                return;
            }

            // Non-CDC Schedule Center & JDBC Batch Sync
            if (nonCdcScheduleHandler.handle(ex, method, path, session)) {
                return;
            }
            if (path.startsWith("/api/ai/")) {
                String action = path.substring("/api/ai/".length());
                if ("GET".equals(method) && "config".equals(action)) {
                    boolean isAdmin = "ADMIN".equalsIgnoreCase(session.role);
                    sendJson(ex, 200, isAdmin ? aiConfig.maskedView() : aiConfig.publicStatus());
                    return;
                }
                if ("PUT".equals(method) && "config".equals(action)) {
                    requireAdmin(session);
                    var cfg = readJson(ex, AiConfigService.Config.class);
                    sendJson(ex, 200, aiConfig.update(cfg));
                    return;
                }
                if ("POST".equals(method) && "test".equals(action)) {
                    requireAdmin(session);
                    var draft = readJson(ex, AiConfigService.Config.class);
                    sendJson(ex, 200, aiAssistant.testConnection(draft));
                    return;
                }
                if ("POST".equals(method) && "models".equals(action)) {
                    requireAdmin(session);
                    var draft = readJson(ex, AiConfigService.Config.class);
                    sendJson(ex, 200, Map.of("models", aiAssistant.listModels(draft)));
                    return;
                }
                if ("POST".equals(method) && "chat".equals(action)) {
                    var req = readJson(ex, AiAssistantService.ChatRequest.class);
                    sendJson(ex, 200, aiAssistant.chat(req));
                    return;
                }
                if ("POST".equals(method) && "chat/stream".equals(action)) {
                    var req = readJson(ex, AiAssistantService.ChatRequest.class);
                    addSecurityHeaders(ex);
                    ex.getResponseHeaders().set("Content-Type", "text/event-stream; charset=utf-8");
                    ex.getResponseHeaders().set("Cache-Control", "no-cache");
                    ex.getResponseHeaders().set("X-Accel-Buffering", "no");
                    ex.sendResponseHeaders(200, 0);
                    try (OutputStream os = ex.getResponseBody()) {
                        try {
                            AiAssistantService.ChatResponse finalRes = aiAssistant.chatStream(req, delta -> {
                                try {
                                    String line = "event: delta\ndata: "
                                            + mapper.writeValueAsString(Map.of("delta", delta))
                                            + "\n\n";
                                    os.write(line.getBytes(StandardCharsets.UTF_8));
                                    os.flush();
                                } catch (IOException ignored) {
                                }
                            });
                            String done = "event: done\ndata: " + mapper.writeValueAsString(finalRes) + "\n\n";
                            os.write(done.getBytes(StandardCharsets.UTF_8));
                            os.flush();
                        } catch (Exception streamErr) {
                            String errMsg = java.util.Objects.toString(streamErr.getMessage(), "AI 流式响应异常");
                            String errEvt = "event: error\ndata: "
                                    + mapper.writeValueAsString(Map.of("error", errMsg))
                                    + "\n\n";
                            os.write(errEvt.getBytes(StandardCharsets.UTF_8));
                            os.flush();
                        }
                    }
                    return;
                }
                sendJson(ex, 404, Map.of("error", "未知 AI 接口"));
                return;
            }
            if (path.startsWith("/api/alerts/")) {
                String action = path.substring("/api/alerts/".length());
                if ("GET".equals(method) && "config".equals(action)) {
                    sendJson(ex, 200, alerts.configView());
                    return;
                }
                if ("PUT".equals(method) && "config".equals(action)) {
                    requireAdmin(session);
                    var cfg = readJson(ex, AlertCenterService.Config.class);
                    sendJson(ex, 200, alerts.updateConfig(cfg));
                    return;
                }
                if ("POST".equals(method) && "test".equals(action)) {
                    requireAdmin(session);
                    var req = readJson(ex, AlertCenterService.TestRequest.class);
                    sendJson(ex, 200, alerts.testChannel(req));
                    return;
                }
                if ("GET".equals(method) && "history".equals(action)) {
                    sendJson(ex, 200, alerts.history());
                    return;
                }
                sendJson(ex, 404, Map.of("error", "未知告警接口"));
                return;
            }
            if (path.startsWith("/api/tidb-mirror/")) {
                requireAdmin(session);
                if (leaderElection.haEnabled()) throw new IllegalStateException("TiDB 跨库同步仅支持单控制器");
                String action = path.substring("/api/tidb-mirror/".length());
                if (method.equals("GET") && action.equals("tasks")) sendJson(ex, 200, mirror.list());
                else if (method.equals("POST") && action.equals("inspect-workbook")) {
                    @SuppressWarnings("unchecked")
                    Map<String, Object> body = readJson(ex, Map.class);
                    String wb = body == null || body.get("workbook") == null ? "" : String.valueOf(body.get("workbook"));
                    sendJson(ex, 200, com.dm8.cdc.platform.service.TiDbMapping.inspectWorkbook(wb));
                } else if (method.equals("POST") && action.equals("bulk-action")) {
                    var req = readJson(ex, TiDbMirrorService.BulkRequest.class);
                    sendJson(ex, 200, mirror.bulkAction(req));
                } else if (method.equals("PUT") && action.matches("tasks/[0-9a-f-]{36}")) {
                    var parts = action.split("/");
                    var req = readJson(ex, TiDbMirrorService.UpdateInput.class);
                    sendJson(ex, 200, mirror.update(parts[1], req));
                } else if (method.equals("POST") && action.matches("ddl|export|preview|tasks")) {
                    try {
                        sendJson(
                                ex,
                                200,
                                mirror.configure(
                                        action,
                                        mapper.readValue(
                                                readBoundedBody(ex, 16 * MAX_BODY_BYTES),
                                                TiDbMirrorService.Input.class)));
                    } catch (java.sql.SQLException e) {
                        throw new IllegalArgumentException(
                                "TiDB 预检失败 SQLSTATE " + e.getSQLState() + " / " + e.getErrorCode());
                    }
                } else if (method.equals("POST")
                        && action.matches("tasks/[0-9a-f-]{36}/(run|resume|pause|delete|audit|repair)")) {
                    var parts = action.split("/");
                    sendJson(ex, 200, mirror.action(parts[1], parts[2]));
                } else sendJson(ex, 404, Map.of("error", "未知同步操作"));
                return;
            }
            if (jdbcBatchHandler.handle(ex, method, path, session)) {
                return;
            }
            if (path.startsWith("/api/api-pull/")) {
                requireAdmin(session);
                switch (method + " " + path) {
                    case "GET /api/api-pull/settings" -> {
                        sendJson(ex, 200, apiPull.poolStatus());
                        return;
                    }
                    case "PUT /api/api-pull/settings" -> {
                        sendJson(
                                ex,
                                200,
                                apiPull.updateLimits(
                                        readApiPullJson(ex, com.dm8.cdc.platform.service.ApiPullService.Limits.class)));
                        return;
                    }
                    case "GET /api/api-pull/tasks" -> {
                        sendJson(ex, 200, apiPull.list());
                        return;
                    }
                    case "POST /api/api-pull/tasks" -> {
                        sendJson(
                                ex,
                                201,
                                apiPull.add(
                                        readApiPullJson(ex, com.dm8.cdc.platform.service.ApiPullService.Input.class)));
                        return;
                    }
                    case "POST /api/api-pull/preview" -> {
                        if (!preflightSlots.tryAcquire()) {
                            sendJson(ex, 429, Map.of("error", "接口预览繁忙"));
                            return;
                        }
                        try {
                            sendJson(
                                    ex,
                                    200,
                                    apiPull.preview(readApiPullJson(
                                            ex, com.dm8.cdc.platform.service.ApiPullService.Source.class)));
                        } catch (IOException error) {
                            sendJson(ex, 400, Map.of("error", "接口连接、响应解析或请求读取失败"));
                        } finally {
                            preflightSlots.release();
                        }
                        return;
                    }
                    case "POST /api/api-pull/ddl" -> {
                        sendJson(
                                ex,
                                200,
                                Map.of(
                                        "sql",
                                        apiPull.ddl(readApiPullJson(
                                                ex, com.dm8.cdc.platform.service.ApiPullService.Target.class))));
                        return;
                    }
                    case "POST /api/api-pull/create-table" -> {
                        try {
                            apiPull.create(
                                    readApiPullJson(ex, com.dm8.cdc.platform.service.ApiPullService.Target.class));
                        } catch (java.sql.SQLException error) {
                            sendJson(ex, 400, Map.of("error", "目标库建表失败，请检查建表权限及字段定义"));
                            return;
                        }
                        sendJson(ex, 200, Map.of("ok", true));
                        return;
                    }
                    default -> {
                        String[] parts =
                                path.substring("/api/api-pull/".length()).split("/", -1);
                        if ("POST".equals(method)
                                && "inspect".equals(parts[0])
                                && (parts.length == 1 || parts.length == 2 && parts[1].matches("[0-9a-f-]{36}"))) {
                            if (!preflightSlots.tryAcquire()) {
                                sendJson(ex, 429, Map.of("error", "接口预览繁忙"));
                                return;
                            }
                            try {
                                sendJson(
                                        ex,
                                        200,
                                        apiPull.inspect(
                                                parts.length == 2 ? parts[1] : null,
                                                readApiPullJson(
                                                        ex,
                                                        com.dm8.cdc.platform.service.ApiPullService.Inspect.class)));
                            } catch (IOException error) {
                                sendJson(ex, 400, Map.of("error", "接口连接或响应解析失败"));
                            } finally {
                                preflightSlots.release();
                            }
                            return;
                        }
                        if (parts.length == 2 && parts[1].matches("[0-9a-f-]{36}")) {
                            String id = parts[1];
                            if ("GET".equals(method) && "edit".equals(parts[0])) {
                                sendJson(ex, 200, apiPull.editView(id));
                                return;
                            }
                            if ("GET".equals(method) && "template".equals(parts[0])) {
                                sendJson(ex, 200, apiPull.template(id));
                                return;
                            }
                            if ("PUT".equals(method) && "tasks".equals(parts[0])) {
                                sendJson(
                                        ex,
                                        200,
                                        apiPull.update(
                                                id,
                                                readApiPullJson(
                                                        ex, com.dm8.cdc.platform.service.ApiPullService.Edit.class)));
                                return;
                            }
                            if ("PUT".equals(method) && "credentials".equals(parts[0])) {
                                sendJson(
                                        ex,
                                        200,
                                        apiPull.rotate(
                                                id,
                                                readApiPullJson(
                                                        ex,
                                                        com.dm8.cdc.platform.service.ApiPullService.Credentials
                                                                .class)));
                                return;
                            }
                            if ("POST".equals(method) && "backfill".equals(parts[0])) {
                                apiPull.backfill(
                                        id,
                                        readApiPullJson(ex, com.dm8.cdc.platform.service.ApiPullService.Range.class));
                                sendJson(ex, 202, Map.of("queued", true));
                                return;
                            }
                            if ("DELETE".equals(method) && "backfill".equals(parts[0])) {
                                apiPull.discardBackfill(id);
                                sendJson(ex, 200, Map.of("ok", true));
                                return;
                            }
                            if ("POST".equals(method) && ("pause".equals(parts[0]) || "resume".equals(parts[0]))) {
                                sendJson(ex, 200, apiPull.pause(id, "pause".equals(parts[0])));
                                return;
                            }
                            if ("DELETE".equals(method) && "queue".equals(parts[0])) {
                                apiPull.cancelQueued(id);
                                sendJson(ex, 200, Map.of("ok", true));
                                return;
                            }
                            if ("POST".equals(method) && "run".equals(parts[0])) {
                                apiPull.start(parts[1]);
                                sendJson(ex, 202, Map.of("queued", true));
                                return;
                            }
                            if ("PUT".equals(method) && "schedule".equals(parts[0])) {
                                var request = readJson(ex, new TypeReference<Map<String, Integer>>() {});
                                sendJson(ex, 200, apiPull.interval(parts[1], request.getOrDefault("minutes", -1)));
                                return;
                            }
                            if ("DELETE".equals(method) && "tasks".equals(parts[0])) {
                                apiPull.delete(parts[1]);
                                sendJson(ex, 200, Map.of("ok", true));
                                return;
                            }
                        }
                    }
                }
            }
            if (path.startsWith("/api/csv-import/")) {
                requireAdmin(session);
                if ("GET".equals(method) && "/api/csv-import/history".equals(path)) {
                    sendJson(ex, 200, csvImport.history());
                    return;
                }
                if ("POST".equals(method) && "/api/csv-import/preview".equals(path)) {
                    var query = parseQuery(ex.getRequestURI().getRawQuery());
                    String format = query.getOrDefault("format", "csv");
                    String expected = "csv".equals(format) ? "text/csv" : "application/octet-stream";
                    if (!expected.equalsIgnoreCase(ex.getRequestHeaders().getFirst("Content-Type")))
                        throw new IllegalArgumentException("上传格式不匹配");
                    var target = new com.dm8.cdc.platform.service.CsvImportService.Target(
                            query.get("sink"), query.get("database"), query.get("table"));
                    try (var csv = ex.getRequestBody()) {
                        sendJson(ex, 200, csvImport.preview(target, session.username, csv, format, query.get("sheet")));
                    }
                    return;
                }
                if ("POST".equals(method) && "/api/csv-import/start".equals(path)) {
                    var input = readJson(ex, com.dm8.cdc.platform.service.CsvImportService.Start.class);
                    var batch = csvImport.start(input, session.username);
                    auditResource = "/api/csv-import/" + batch.id();
                    sendJson(ex, 202, batch);
                    return;
                }
                if ("GET".equals(method) && path.matches("/api/csv-import/[0-9a-f-]{36}/retry")) {
                    String id = path.substring("/api/csv-import/".length(), path.length() - "/retry".length());
                    try (var file = csvImport.retryFile(id, session.username)) {
                        addSecurityHeaders(ex);
                        ex.getResponseHeaders().set("Cache-Control", "no-store");
                        ex.getResponseHeaders().set("Content-Type", "application/octet-stream");
                        ex.getResponseHeaders().set("Content-Disposition", "attachment; filename=retry-" + id + ".csv");
                        ex.sendResponseHeaders(200, 0);
                        try (var body = ex.getResponseBody()) {
                            file.transferTo(body);
                        }
                    }
                    return;
                }
                if ("DELETE".equals(method) && path.matches("/api/csv-import/[0-9a-f-]{36}")) {
                    csvImport.discard(path.substring("/api/csv-import/".length()), session.username);
                    sendJson(ex, 200, Map.of("ok", true));
                    return;
                }
            }
            if ("GET".equals(method) && "/api/datasources".equals(path)) {
                List<Map<String, Object>> safeList = new ArrayList<>();
                for (PlatformModels.DataSourceConfig ds : store.listDataSources()) {
                    safeList.add(maskDataSource(ds));
                }
                sendJson(ex, 200, safeList);
                return;
            }
            if ("POST".equals(method) && "/api/datasources".equals(path)) {
                requireAdmin(session);
                PlatformModels.DataSourceConfig ds = readJson(ex, PlatformModels.DataSourceConfig.class);
                DiagnosticService.validateDataSourceConfig(ds);
                requireAvailableDataSourceType(ds.type);
                PlatformModels.DataSourceConfig saved;
                synchronized (taskRunnerService) {
                    taskRunnerService.requireNoRepair(ds, ds.id == null ? null : store.findDataSource(ds.id));
                    taskRunnerService.requireDataSourceIdle(ds.id);
                    saved = store.saveDataSource(ds);
                }
                auditResource = "/api/datasources/" + saved.id;
                sendJson(ex, 200, maskDataSource(saved));
                return;
            }
            if ("POST".equals(method) && "/api/datasources/test".equals(path)) {
                requireAdmin(session);
                PlatformModels.DataSourceConfig req = readJson(ex, PlatformModels.DataSourceConfig.class);
                if (req.id != null && !req.id.isBlank()) {
                    PlatformModels.DataSourceConfig existing = store.findDataSource(req.id);
                    if (existing != null) {
                        if (req.host == null || req.host.isBlank()) {
                            req = existing;
                        } else if (req.password == null || req.password.isEmpty() || "******".equals(req.password)) {
                            req.password = existing.password;
                        }
                    }
                }
                DiagnosticService.validateDataSourceConfig(req);
                requireAvailableDataSourceType(req.type);
                DiagnosticService.DiagnosticReport report = diagnosticService.checkDataSource(req);
                sendJson(ex, 200, report);
                return;
            }
            if (path.startsWith("/api/datasources/")) {
                String rest = path.substring("/api/datasources/".length());
                String[] parts = rest.split("/");
                String dsId = parts[0];

                if (parts.length == 1 && "PUT".equals(method)) {
                    requireAdmin(session);
                    PlatformModels.DataSourceConfig ds = readJson(ex, PlatformModels.DataSourceConfig.class);
                    ds.id = dsId;
                    DiagnosticService.validateDataSourceConfig(ds);
                    PlatformModels.DataSourceConfig saved;
                    synchronized (taskRunnerService) {
                        taskRunnerService.requireNoRepair(ds, store.findDataSource(dsId));
                        mirror.requireIdle(dsId);
                        taskRunnerService.requireDataSourceIdle(dsId);
                        saved = store.saveDataSource(ds);
                    }
                    for (var task : store.listTasks()) {
                        if (dsId.equals(task.sourceId) || dsId.equals(task.sinkId)) {
                            taskRunnerService.reconcilePosition(task.id);
                        }
                    }
                    sendJson(ex, 200, maskDataSource(saved));
                    return;
                }
                if (parts.length == 1 && "DELETE".equals(method)) {
                    requireAdmin(session);
                    boolean deleted;
                    synchronized (taskRunnerService) {
                        taskRunnerService.requireNoRepair(store.findDataSource(dsId));
                        mirror.requireIdle(dsId);
                        taskRunnerService.requireDataSourceIdle(dsId);
                        deleted = store.deleteDataSource(dsId);
                    }
                    sendJson(ex, 200, Map.of("deleted", deleted));
                    return;
                }
                if (parts.length == 2 && "tables".equals(parts[1]) && "GET".equals(method)) {
                    PlatformModels.DataSourceConfig ds = requireDataSource(dsId);
                    sendJson(ex, 200, diagnosticService.listTables(ds));
                    return;
                }
                if (parts.length == 2 && "columns".equals(parts[1]) && "GET".equals(method)) {
                    var query = parseQuery(ex.getRequestURI().getRawQuery());
                    String table = query.get("table");
                    if (table == null || table.isBlank()) throw new IllegalArgumentException("缺少源表");
                    sendJson(ex, 200, parity.columns(requireDataSource(dsId), table));
                    return;
                }
                if (parts.length == 2 && "databases".equals(parts[1]) && "GET".equals(method)) {
                    PlatformModels.DataSourceConfig ds = requireDataSource(dsId);
                    sendJson(ex, 200, diagnosticService.listTargetNamespaces(ds));
                    return;
                }
                if (parts.length == 2 && "databases".equals(parts[1]) && "POST".equals(method)) {
                    requireAdmin(session);
                    PlatformModels.DataSourceConfig ds = requireDataSource(dsId);
                    Map<String, String> body = readJson(ex, new TypeReference<>() {});
                    diagnosticService.createTargetNamespace(ds, body.get("database"));
                    sendJson(ex, 200, Map.of("ok", true));
                    return;
                }
                if (parts.length == 2 && "preview-tables".equals(parts[1]) && "GET".equals(method)) {
                    requireAdmin(session);
                    var ds = requireDataSource(dsId);
                    var query = parseQuery(ex.getRequestURI().getRawQuery());
                    sendJson(ex, 200, diagnosticService.listPreviewTargetTables(ds, query.get("database")));
                    return;
                }
                if (parts.length == 2 && "preview".equals(parts[1]) && "GET".equals(method)) {
                    auditRead = true;
                    requireAdmin(session);
                    PlatformModels.DataSourceConfig ds = requireDataSource(dsId);
                    Map<String, String> q = parseQuery(ex.getRequestURI().getRawQuery());
                    String database = q.getOrDefault("database", "");
                    String table = q.getOrDefault("table", "");
                    if (database.matches("[A-Za-z0-9_]{1,128}") && table.matches("[A-Za-z0-9_]{1,128}")) {
                        auditResource = path + "/" + database + "." + table;
                    }
                    sendJson(ex, 200, diagnosticService.previewTargetTable(ds, database, table));
                    return;
                }
            }

            if ("GET".equals(method) && "/api/workers".equals(path)) {
                sendJson(ex, 200, workers == null ? List.of() : workers.cachedNodes());
                return;
            }

            if ("POST".equals(method) && "/api/workers/reload".equals(path)) {
                requireAdmin(session);
                sendJson(ex, 200, Map.of("configured", workers.reload()));
                return;
            }
            if ("PUT".equals(method) && path.startsWith("/api/workers/") && path.endsWith("/maintenance")) {
                requireAdmin(session);
                String id = path.substring("/api/workers/".length(), path.length() - "/maintenance".length());
                Map<String, Boolean> body = readJson(ex, new TypeReference<>() {});
                if (body == null || body.get("enabled") == null)
                    throw new IllegalArgumentException("Missing maintenance state");
                workers.setMaintenance(id, body.get("enabled"));
                sendJson(ex, 200, Map.of("id", id, "maintenance", body.get("enabled")));
                return;
            }

            if ("POST".equals(method) && path.startsWith("/api/task-groups/")) {
                requireAdmin(session);
                String[] action = path.substring("/api/task-groups/".length()).split("/", -1);
                if (action.length != 2 || !Set.of("start", "stop").contains(action[1]))
                    throw new IllegalArgumentException("未知表组操作");
                var family = store.taskFamily(action[0]);
                if (family == null) throw new IllegalArgumentException("表组不存在");
                var outcomes = new ArrayList<Map<String, Object>>();
                for (String id : family.members()) {
                    try {
                        var runtime = "stop".equals(action[1])
                                ? taskRunnerService.operatorStop(id)
                                : taskRunnerService.operatorStart(id, true, true);
                        outcomes.add(Map.of("id", id, "status", String.valueOf(runtime.get("status"))));
                    } catch (Exception e) {
                        outcomes.add(Map.of("id", id, "status", "REJECTED", "error", String.valueOf(e.getMessage())));
                    }
                }
                sendJson(ex, 200, outcomes);
                return;
            }

            if ("/api/table-coverage".equals(path) && "GET".equals(method)) {
                if (!preflightSlots.tryAcquire()) {
                    sendJson(ex, 429, Map.of("error", "覆盖检查繁忙"));
                    return;
                }
                try {
                    var query = parseQuery(ex.getRequestURI().getRawQuery());
                    sendJson(
                            ex,
                            200,
                            com.dm8.cdc.platform.service.TableCoverage.scan(
                                    store, diagnosticService, query.get("sourceId"), query.get("schema")));
                } finally {
                    preflightSlots.release();
                }
                return;
            }
            if (Set.of("/api/table-coverage/preview", "/api/table-coverage/apply")
                            .contains(path)
                    && "POST".equals(method)) {
                requireAdmin(session);
                if (!preflightSlots.tryAcquire()) {
                    sendJson(ex, 429, Map.of("error", "新表预检繁忙"));
                    return;
                }
                try {
                    var input = readJson(ex, com.dm8.cdc.platform.service.TableCoverage.Onboard.class);
                    var prepared = com.dm8.cdc.platform.service.TableCoverage.prepare(store, diagnosticService, input);
                    if (path.endsWith("/preview")) sendJson(ex, 200, prepared.preview());
                    else {
                        PlatformModels.SyncTaskConfig child;
                        synchronized (taskRunnerService) {
                            taskRunnerService.requireNoRepair(prepared.source(), prepared.target());
                            child = store.addCoverageGroup(prepared);
                        }
                        auditResource = "/api/tasks/" + child.id;
                        sendJson(ex, 201, enrichTask(child));
                    }
                } finally {
                    preflightSlots.release();
                }
                return;
            }
            if ("/api/history-retention".equals(path)) {
                requireAdmin(session);
                if ("GET".equals(method)) {
                    sendJson(ex, 200, historyRetention.view());
                    return;
                }
                if ("PUT".equals(method)) {
                    historyRetention.configure(
                            readJson(ex, com.dm8.cdc.platform.service.HistoryRetention.Policy.class));
                    sendJson(ex, 200, historyRetention.view());
                    return;
                }
            }
            if ("/api/history-retention/sweep".equals(path) && "POST".equals(method)) {
                requireAdmin(session);
                var body = readJson(ex, new TypeReference<Map<String, Boolean>>() {});
                if (body == null || !Boolean.TRUE.equals(body.get("confirm")))
                    throw new IllegalArgumentException("请确认按现有保留策略清理");
                sendJson(ex, 200, historyRetention.sweep());
                return;
            }
            // Tasks CRUD, YAML preview, Start/Stop/Logs
            if ("GET".equals(method) && "/api/tasks".equals(path)) {
                List<Map<String, Object>> result = new ArrayList<>();
                for (PlatformModels.SyncTaskConfig t : store.listTasks()) {
                    result.add(enrichTask(t));
                }
                sendJson(ex, 200, result);
                return;
            }
            if ("POST".equals(method) && path.startsWith("/api/tasks/tidb-mapping/")) {
                if (!preflightSlots.tryAcquire()) {
                    sendJson(ex, 429, Map.of("error", "TiDB 映射预检繁忙，请稍后重试"));
                    return;
                }
                try {
                    String action = path.substring("/api/tasks/tidb-mapping/".length());
                    int limit = "import".equals(action) ? 16 * MAX_BODY_BYTES : 4 * MAX_BODY_BYTES;
                    var input = mapper.readValue(readBoundedBody(ex, limit), TiDbMapping.Input.class);
                    sendJson(ex, 200, TiDbMappingService.prepare(store, input, action));
                } finally {
                    preflightSlots.release();
                }
                return;
            }
            if ("POST".equals(method) && "/api/tasks/batch-table-configuration".equals(path)) {
                if (!preflightSlots.tryAcquire()) {
                    sendJson(ex, 429, Map.of("error", "批量配置预览繁忙，请稍后重试"));
                    return;
                }
                try {
                    var input = readJson(ex, com.dm8.cdc.platform.service.BatchTableConfiguration.Input.class);
                    sendJson(
                            ex,
                            200,
                            com.dm8.cdc.platform.service.BatchTableConfiguration.preview(
                                    store, diagnosticService, input));
                } finally {
                    preflightSlots.release();
                }
                return;
            }
            if ("POST".equals(method) && "/api/tasks/target-conflicts".equals(path)) {
                var task = readJson(ex, PlatformModels.SyncTaskConfig.class);
                if (task == null) throw new IllegalArgumentException("缺少任务配置");
                sendJson(ex, 200, com.dm8.cdc.platform.service.TargetRouteConflicts.check(store, task));
                return;
            }
            if ("POST".equals(method)
                    && Set.of("/api/tasks/batch-start", "/api/tasks/batch-stop").contains(path)) {
                var ids = readJson(ex, new TypeReference<List<String>>() {});
                if (ids == null
                        || ids.isEmpty()
                        || ids.size() > 25
                        || new java.util.HashSet<>(ids).size() != ids.size())
                    throw new IllegalArgumentException("请选择 1 至 25 个不同的任务");
                boolean start = path.endsWith("batch-start");
                var rows = new ArrayList<Map<String, Object>>();
                for (String id : ids) {
                    var task = requireTask(id);
                    if (start
                            && (TaskRunnerService.remoteCluster(task) != null
                                    || task.workerNode != null && !task.workerNode.isBlank())) requireAdmin(session);
                }
                for (String id : ids) {
                    try {
                        Map<String, Object> runtime;
                        synchronized (taskRunnerService) {
                            var task = requireTask(id);
                            if (start
                                    && (TaskRunnerService.remoteCluster(task) != null
                                            || task.workerNode != null && !task.workerNode.isBlank()))
                                requireAdmin(session);
                            runtime = start
                                    ? taskRunnerService.operatorStart(id, true, false)
                                    : taskRunnerService.operatorStop(id);
                        }
                        rows.add(Map.of("id", id, "status", runtime.get("status")));
                    } catch (Exception e) {
                        rows.add(Map.of(
                                "id",
                                id,
                                "status",
                                "REJECTED",
                                "error",
                                e instanceof IllegalArgumentException || e instanceof IllegalStateException
                                        ? String.valueOf(e.getMessage())
                                        : "任务操作失败，请查看任务诊断"));
                    }
                }
                sendJson(ex, 200, rows);
                return;
            }
            if ("POST".equals(method) && "/api/tasks".equals(path)) {
                PlatformModels.SyncTaskConfig t = readJson(ex, PlatformModels.SyncTaskConfig.class);
                TaskRunnerService.authorizeRemoteCluster(
                        session.role, t, t.id == null || t.id.isBlank() ? null : store.findTask(t.id));
                PlatformModels.SyncTaskConfig saved;
                synchronized (taskRunnerService) {
                    taskRunnerService.requirePlacementChangeAllowed(t);
                    synchronized (store) {
                        com.dm8.cdc.platform.service.TargetRouteConflicts.requireSafe(store, t);
                        saved = store.saveTask(t);
                    }
                    taskRunnerService.reconcilePosition(saved.id);
                }
                auditResource = "/api/tasks/" + saved.id;
                sendJson(ex, 200, enrichTask(saved));
                return;
            }
            if ("POST".equals(method) && "/api/tasks/preview-yaml".equals(path)) {
                PlatformModels.SyncTaskConfig t = readJson(ex, PlatformModels.SyncTaskConfig.class);
                PlatformModels.DataSourceConfig src = requireDataSource(t.sourceId);
                PlatformModels.DataSourceConfig sink = requireDataSource(t.sinkId);
                var saved = t.id == null ? null : store.findTask(t.id);
                t.groupParentId = saved == null ? null : saved.groupParentId;
                t.groupServerId = saved == null ? 0 : saved.groupServerId;
                String yaml = PipelineYamlBuilder.buildYaml(src, sink, t);
                sendJson(ex, 200, Map.of("yaml", yaml));
                return;
            }
            if (path.startsWith("/api/tasks/")) {
                String rest = path.substring("/api/tasks/".length());
                String[] parts = rest.split("/");
                String taskId = parts[0];

                if (parts.length == 1 && "PUT".equals(method)) {
                    PlatformModels.SyncTaskConfig t = readJson(ex, PlatformModels.SyncTaskConfig.class);
                    t.id = taskId;
                    TaskRunnerService.authorizeRemoteCluster(session.role, t, store.findTask(taskId));
                    PlatformModels.SyncTaskConfig saved;
                    synchronized (taskRunnerService) {
                        taskRunnerService.requirePlacementChangeAllowed(t);
                        synchronized (store) {
                            com.dm8.cdc.platform.service.TargetRouteConflicts.requireSafe(store, t);
                            saved = store.saveTask(t);
                        }
                        taskRunnerService.reconcilePosition(saved.id);
                    }
                    sendJson(ex, 200, enrichTask(saved));
                    return;
                }
                if (parts.length == 1 && "DELETE".equals(method)) {
                    requireAdmin(session);
                    boolean deleted;
                    synchronized (taskRunnerService) {
                        var task = requireTask(taskId);
                        if (task.groupParentId != null) throw new IllegalArgumentException("分组成员保留，请停止该组");
                        taskRunnerService.removeTask(taskId);
                        deleted = store.deleteTask(taskId);
                        // Worker checkpoint and pin are intentionally retained as a tombstone.
                        if (deleted
                                && !taskRunnerService.workerPinned(taskId)
                                && !taskRunnerService.sharedPositionBound(taskId))
                            taskRunnerService.discardPosition(taskId);
                    }
                    sendJson(ex, 200, Map.of("deleted", deleted));
                    return;
                }
                if (parts.length == 3 && "tidb-handoff".equals(parts[1]) && "POST".equals(method)) {
                    requireAdmin(session);
                    var task = store.findTask(taskId);
                    if (task == null
                            || !"tidb".equalsIgnoreCase(requireDataSource(task.sourceId).type)
                            || task.tables == null
                            || task.tables.isEmpty()
                            || task.tablePrimaryKeys == null
                            || task.tables.stream().anyMatch(table -> task.tablePrimaryKeys
                                    .getOrDefault(table, List.of())
                                    .isEmpty())) {
                        throw new IllegalArgumentException("请选择有主键表的 TiDB 源任务");
                    }
                    var source = requireDataSource(task.sourceId);
                    var sink = requireDataSource(task.sinkId);
                    PlatformModels.DataSourceConfig kafka;
                    var previousHandoff = task.tiDbHandoff;
                    com.dm8.cdc.tidb.TiDbHandoff.State handoff;
                    switch (parts[2]) {
                        case "prepare" -> {
                            var request = readJson(ex, com.dm8.cdc.tidb.TiDbHandoff.Preparation.class);
                            kafka = requireDataSource(request.kafkaDataSourceId());
                            handoff = com.dm8.cdc.tidb.TiDbHandoff.prepare(
                                    request, kafka, com.dm8.cdc.tidb.TiDbSchemaCapture.capture(source, task.tables));
                        }
                        case "confirm" -> {
                            if (previousHandoff == null) {
                                throw new IllegalStateException("请先准备 TiDB 全量交接");
                            }
                            var request = readJson(ex, com.dm8.cdc.tidb.TiDbHandoff.Confirmation.class);
                            if (!previousHandoff
                                    .schemas()
                                    .equals(com.dm8.cdc.tidb.TiDbSchemaCapture.capture(source, task.tables))) {
                                throw new IllegalStateException("TiDB 表结构已变更或交接记录缺少表结构，请重新准备");
                            }
                            kafka = requireDataSource(previousHandoff.kafkaDataSourceId());
                            handoff = com.dm8.cdc.tidb.TiDbHandoff.confirm(previousHandoff, request, kafka);
                        }
                        default -> throw new IllegalArgumentException("未知的 TiDB 交接操作");
                    }
                    var savedHandoff = store.saveTiDbHandoff(task, previousHandoff, handoff, source, sink, kafka);
                    taskRunnerService.reconcilePosition(savedHandoff.id);
                    sendJson(ex, 200, enrichTask(savedHandoff));
                    return;
                }
                if (parts.length == 2 && "migrate".equals(parts[1]) && "POST".equals(method)) {
                    requireAdmin(session);
                    Map<String, String> body = readJson(ex, new TypeReference<>() {});
                    if (body == null || !"YES".equals(body.get("confirm")))
                        throw new IllegalArgumentException("Explicit migration confirmation required");
                    sendJson(ex, 200, taskRunnerService.migrateTask(taskId, body.get("destination")));
                    return;
                }
                if (parts.length == 3
                        && "starrocks-loads".equals(parts[1])
                        && "POST".equals(method)
                        && starRocksLoadOpsHandler.handle(
                                ex,
                                parts[2],
                                requireTask(taskId),
                                requireDataSource(requireTask(taskId).sinkId),
                                session)) {
                    return;
                }
                if (parts.length == 3 && "rebalance".equals(parts[1]) && "POST".equals(method)) {
                    requireAdmin(session);
                    var input = readJson(ex, com.dm8.cdc.platform.service.TaskGroups.Rebalance.class);
                    var task = requireTask(taskId);
                    if ("preview".equals(parts[2])) {
                        sendJson(ex, 200, store.previewRebalance(taskId, input));
                        return;
                    }
                    if ("apply".equals(parts[2])) {
                        PlatformStore.TaskFamily family;
                        synchronized (taskRunnerService) {
                            task = requireTask(taskId);
                            taskRunnerService.requireRebalanceStopped(task);
                            if (taskRunnerService.workerPinned(taskId) || taskRunnerService.sharedPositionBound(taskId))
                                throw new IllegalStateException("原组位点绑定外部存储或 Worker");
                            family = store.rebalanceTask(taskId, input);
                        }
                        sendJson(ex, 201, family);
                        return;
                    }
                }
                if (parts.length == 2 && "log-retention-risk".equals(parts[1]) && "GET".equals(method)) {
                    var task = requireTask(taskId);
                    if (!preflightSlots.tryAcquire()) {
                        sendJson(ex, 429, Map.of("error", "日志保留检查繁忙"));
                        return;
                    }
                    try {
                        sendJson(
                                ex,
                                200,
                                com.dm8.cdc.platform.service.LogRetentionRisk.read(store, taskRunnerService, task));
                    } finally {
                        preflightSlots.release();
                    }
                    return;
                }
                if (parts.length == 2 && "table-sla".equals(parts[1])) {
                    requireTask(taskId);
                    if ("GET".equals(method)) {
                        sendJson(ex, 200, tableSla.read(taskId));
                        return;
                    }
                    if ("PUT".equals(method)) {
                        requireAdmin(session);
                        tableSla.save(taskId, readJson(ex, com.dm8.cdc.platform.service.CriticalTableSla.Policy.class));
                        sendJson(ex, 200, tableSla.read(taskId));
                        return;
                    }
                }
                if (parts.length == 2 && "sync-probe".equals(parts[1])) {
                    requireTask(taskId);
                    if ("GET".equals(method)) {
                        sendJson(ex, 200, syncProbe.view(taskId));
                        return;
                    }
                    if ("PUT".equals(method)) {
                        requireAdmin(session);
                        if (!preflightSlots.tryAcquire()) {
                            sendJson(ex, 429, Map.of("error", "探针验证繁忙"));
                            return;
                        }
                        try {
                            sendJson(
                                    ex,
                                    200,
                                    syncProbe.configure(
                                            taskId, readJson(ex, com.dm8.cdc.platform.service.SyncProbe.Input.class)));
                        } finally {
                            preflightSlots.release();
                        }
                        return;
                    }
                }
                if (parts.length == 2 && "flink-diagnostics".equals(parts[1]) && "GET".equals(method)) {
                    requireTask(taskId);
                    if (!preflightSlots.tryAcquire()) {
                        sendJson(ex, 429, Map.of("error", "诊断查询繁忙，请稍后重试"));
                        return;
                    }
                    try {
                        sendJson(ex, 200, taskRunnerService.flinkDiagnostics(taskId));
                    } finally {
                        preflightSlots.release();
                    }
                    return;
                }
                if (parts.length == 2 && "sync-trends".equals(parts[1]) && "GET".equals(method)) {
                    requireTask(taskId);
                    sendJson(ex, 200, syncTrends.history(taskId, System.currentTimeMillis()));
                    return;
                }
                if (parts.length == 2 && "wal-slots".equals(parts[1]) && "GET".equals(method)) {
                    var task = requireTask(taskId);
                    if (!preflightSlots.tryAcquire()) {
                        sendJson(ex, 429, Map.of("error", "复制槽查询繁忙，请稍后重试"));
                        return;
                    }
                    try {
                        sendJson(ex, 200, com.dm8.cdc.platform.service.SlotWalMonitor.read(store, task));
                    } finally {
                        preflightSlots.release();
                    }
                    return;
                }
                if (parts.length == 2 && "table-groups".equals(parts[1])) {
                    requireAdmin(session);
                    if ("GET".equals(method)) {
                        var task = requireTask(taskId);
                        var source = requireDataSource(task.sourceId);
                        var target = requireDataSource(task.sinkId);
                        com.dm8.cdc.platform.service.TaskGroups.validate(task, source, target);
                        if (!preflightSlots.tryAcquire()) {
                            sendJson(ex, 429, Map.of("error", "表统计查询繁忙，请稍后重试"));
                            return;
                        }
                        try {
                            var query = parseQuery(ex.getRequestURI().getRawQuery());
                            long threshold = Long.parseLong(query.getOrDefault("threshold", "1000000"));
                            sendJson(
                                    ex,
                                    200,
                                    com.dm8.cdc.platform.service.TaskGroups.propose(
                                            task, source, diagnosticService, threshold));
                        } finally {
                            preflightSlots.release();
                        }
                        return;
                    }
                    if ("POST".equals(method)) {
                        var split = readJson(ex, com.dm8.cdc.platform.service.TaskGroups.Split.class);
                        PlatformStore.TaskFamily family;
                        synchronized (taskRunnerService) {
                            var task = requireTask(taskId);
                            taskRunnerService.requirePlacementChangeAllowed(task);
                            if (taskRunnerService.workerPinned(taskId) || taskRunnerService.sharedPositionBound(taskId))
                                throw new IllegalStateException("原任务位点绑定外部存储或 Worker，暂不能拆分");
                            family = store.splitTask(taskId, split);
                        }
                        sendJson(ex, 201, family);
                        return;
                    }
                }
                if (parts.length == 2 && "change-preview".equals(parts[1]) && "POST".equals(method)) {
                    var current = requireTask(taskId);
                    var draft = readJson(ex, PlatformModels.SyncTaskConfig.class);
                    TaskRunnerService.authorizeRemoteCluster(session.role, draft, current);
                    if (!preflightSlots.tryAcquire()) {
                        sendJson(ex, 429, Map.of("error", "配置预检繁忙，请稍后重试"));
                        return;
                    }
                    try {
                        var inspection =
                                new com.dm8.cdc.platform.service.TaskLaunchInspection(store, taskRunnerService);
                        sendJson(ex, 200, inspection.preview(taskId, draft));
                    } finally {
                        preflightSlots.release();
                    }
                    return;
                }
                if (parts.length == 2 && "schema-history".equals(parts[1])) {
                    requireTask(taskId);
                    if ("GET".equals(method)) {
                        sendJson(ex, 200, schemaHistory.history(taskId));
                        return;
                    }
                    if ("POST".equals(method)) {
                        requireAdmin(session);
                        var query = parseQuery(ex.getRequestURI().getRawQuery());
                        sendJson(
                                ex,
                                200,
                                schemaHistory.sample(taskId, Integer.parseInt(query.getOrDefault("offset", "0"))));
                        return;
                    }
                }
                if (parts.length == 2 && "launch-inspection".equals(parts[1]) && "GET".equals(method)) {
                    requireTask(taskId);
                    if (!preflightSlots.tryAcquire()) {
                        sendJson(ex, 429, Map.of("error", "上线体检繁忙，请稍后重试"));
                        return;
                    }
                    try {
                        var query = parseQuery(ex.getRequestURI().getRawQuery());
                        int offset = Integer.parseInt(query.getOrDefault("offset", "0"));
                        var inspection =
                                new com.dm8.cdc.platform.service.TaskLaunchInspection(store, taskRunnerService);
                        sendJson(ex, 200, inspection.check(taskId, offset));
                    } finally {
                        preflightSlots.release();
                    }
                    return;
                }
                if (parts.length == 2 && "preflight".equals(parts[1]) && "GET".equals(method)) {
                    requireTask(taskId);
                    if (!preflightSlots.tryAcquire()) {
                        sendJson(ex, 429, Map.of("error", "启动预检繁忙，请稍后重试"));
                        return;
                    }
                    try {
                        sendJson(ex, 200, taskRunnerService.startPreflight(taskId));
                    } finally {
                        preflightSlots.release();
                    }
                    return;
                }
                if (parts.length == 2 && "start".equals(parts[1]) && "POST".equals(method)) {
                    Map<String, Object> runtime;
                    synchronized (taskRunnerService) {
                        var task = requireTask(taskId);
                        if (TaskRunnerService.remoteCluster(task) != null
                                || task.workerNode != null && !task.workerNode.isBlank()) requireAdmin(session);
                        runtime = taskRunnerService.operatorStart(taskId, false, false);
                    }
                    sendJson(ex, 200, runtime);
                    return;
                }
                if (parts.length == 2 && "confirm-initial-complete".equals(parts[1]) && "POST".equals(method)) {
                    requireAdmin(session);
                    requireTask(taskId);
                    taskRunnerService.confirmInitialComplete(taskId);
                    sendJson(ex, 200, Map.of("released", true));
                    return;
                }
                if (parts.length == 2 && "stop".equals(parts[1]) && "POST".equals(method)) {
                    sendJson(ex, 200, taskRunnerService.operatorStop(taskId));
                    return;
                }
                if (parts.length == 2 && "confirm-remote-stopped".equals(parts[1]) && "POST".equals(method)) {
                    requireAdmin(session);
                    requireTask(taskId);
                    Map<String, Boolean> body = readJson(ex, new TypeReference<>() {});
                    taskRunnerService.confirmRemoteStopped(
                            taskId, body != null && Boolean.TRUE.equals(body.get("confirmed")));
                    sendJson(ex, 200, taskRunnerService.getRuntimeStatus(taskId));
                    return;
                }
                if (parts.length == 2 && "reset-position".equals(parts[1]) && "POST".equals(method)) {
                    requireAdmin(session);
                    taskRunnerService.operatorResetPosition(taskId);
                    sendJson(ex, 200, enrichTask(requireTask(taskId)));
                    return;
                }
                if (parts.length == 2 && "quality-schedule".equals(parts[1])) {
                    requireTask(taskId);
                    if ("GET".equals(method)) {
                        sendJson(ex, 200, quality.schedule(taskId));
                        return;
                    }
                    if ("PUT".equals(method)) {
                        requireAdmin(session);
                        sendJson(ex, 200, quality.configure(taskId, readJson(ex, QualityCenter.ScheduleInput.class)));
                        return;
                    }
                }
                if (parts.length == 2 && "quality-schedules".equals(parts[1]) && "GET".equals(method)) {
                    requireTask(taskId);
                    sendJson(ex, 200, quality.schedules(taskId));
                    return;
                }
                if (parts.length == 2 && "quality-reports".equals(parts[1]) && "GET".equals(method)) {
                    requireTask(taskId);
                    sendJson(ex, 200, quality.reports(taskId));
                    return;
                }
                if (parts.length == 2 && "repair-plans".equals(parts[1])) {
                    requireTask(taskId);
                    if ("GET".equals(method)) {
                        sendJson(ex, 200, quality.plans(taskId));
                        return;
                    }
                    if ("POST".equals(method)) {
                        sendJson(
                                ex,
                                200,
                                quality.createFromPreview(
                                        taskId, session.username, readJson(ex, QualityCenter.PlanInput.class)));
                        return;
                    }
                }
                if (parts.length == 4 && "repair-plans".equals(parts[1]) && "POST".equals(method)) {
                    requireAdmin(session);
                    requireTask(taskId);
                    String planId = parts[2];
                    if ("approve".equals(parts[3]) || "reject".equals(parts[3])) {
                        sendJson(
                                ex, 200, quality.approve(taskId, planId, session.username, "approve".equals(parts[3])));
                        return;
                    }
                }
                boolean directRepair = parts.length == 2 && "heal".equals(parts[1]) && "POST".equals(method);
                boolean legacyRepair = parts.length == 4
                        && "repair-plans".equals(parts[1])
                        && "execute".equals(parts[3])
                        && "POST".equals(method);
                if (directRepair || legacyRepair) {
                    requireAdmin(session);
                    var directInput = directRepair ? readJson(ex, QualityCenter.DirectRepairInput.class) : null;
                    Map<String, Boolean> body = directRepair ? null : readJson(ex, new TypeReference<>() {});
                    if (!repairSlots.tryAcquire()) {
                        sendJson(ex, 429, Map.of("error", "对账繁忙"));
                        return;
                    }
                    try {
                        PlatformModels.SyncTaskConfig task;
                        PlatformModels.DataSourceConfig source, sink;
                        TaskRunnerService.RepairLease lease;
                        synchronized (taskRunnerService) {
                            task = requireTask(taskId);
                            if (task.postgresFencing)
                                throw new IllegalStateException(
                                        "Fenced task repair requires dedicated fenced repair transaction; currently disabled");
                            source = requireDataSource(task.sourceId);
                            sink = requireDataSource(task.sinkId);
                            lease = taskRunnerService.reserveRepair(source, sink);
                        }
                        Object result;
                        try (lease) {
                            String planId;
                            ParityService.Request request;
                            if (directRepair) {
                                var claim = quality.claimDirectRepair(taskId, session.username, directInput);
                                planId = claim.planId();
                                request = claim.request();
                            } else {
                                planId = parts[2];
                                request = quality.claimRepair(
                                        taskId,
                                        planId,
                                        body != null && Boolean.TRUE.equals(body.get("confirmQuiesced")));
                            }
                            ParityService.RepairResult repaired;
                            try {
                                if (!store.matchesConfiguration(task, source, sink))
                                    throw new IllegalStateException("任务或数据源配置已变化");
                                repaired = parity.repair(source, sink, task, request);
                            } catch (Exception e) {
                                quality.finishRepair(taskId, planId, null);
                                throw new IllegalStateException("补数未确认完成，禁止重复执行该计划；请重新对账检查目标数据", e);
                            }
                            result = quality.finishRepair(taskId, planId, repaired);
                        }
                        sendJson(ex, 200, result);
                        return;
                    } finally {
                        repairSlots.release();
                    }
                }
                if (parts.length >= 2 && parts.length <= 3 && "table-resync".equals(parts[1])) {
                    requireAdmin(session);
                    requireTask(taskId);
                    if (parts.length == 3 && "history".equals(parts[2]) && "GET".equals(method)) {
                        sendJson(ex, 200, tableResync.history(taskId, session.username));
                        return;
                    }
                    if (parts.length == 2 && "POST".equals(method)) {
                        var input = readJson(ex, com.dm8.cdc.platform.service.TableResyncJobs.Input.class);
                        var job = tableResync.submit(taskId, session.username, input);
                        auditResource = path + "/" + job.id();
                        sendJson(ex, 202, job);
                        return;
                    }
                    if ("GET".equals(method)) {
                        sendJson(
                                ex,
                                200,
                                parts.length == 2
                                        ? tableResync.latest(taskId, session.username)
                                        : tableResync.status(taskId, session.username, parts[2]));
                        return;
                    }
                    if (parts.length == 3 && "DELETE".equals(method)) {
                        sendJson(ex, 200, tableResync.cancel(taskId, session.username, parts[2]));
                        return;
                    }
                }
                if (parts.length == 2 && "parity-detail".equals(parts[1]) && "POST".equals(method)) {
                    requireAdmin(session);
                    var input = readJson(ex, QualityCenter.DetailInput.class);
                    if (!paritySlots.tryAcquire()) {
                        sendJson(ex, 429, Map.of("error", "已有对账请求正在处理，请稍后重试"));
                        return;
                    }
                    try {
                        sendJson(ex, 200, quality.previewDetail(taskId, session.username, input));
                    } finally {
                        paritySlots.release();
                    }
                    return;
                }
                if (parts.length == 2 && "parity-jobs".equals(parts[1]) && "POST".equals(method)) {
                    requireTask(taskId);
                    try {
                        sendJson(
                                ex,
                                202,
                                parityJobs.submit(taskId, session.username, readJson(ex, ParityService.Request.class)));
                    } catch (java.util.concurrent.RejectedExecutionException e) {
                        sendJson(ex, 429, Map.of("error", "对账队列已满，请稍后重试"));
                    }
                    return;
                }
                if (parts.length == 3 && "parity-jobs".equals(parts[1])) {
                    if ("GET".equals(method)) {
                        sendJson(ex, 200, parityJobs.status(taskId, session.username, parts[2]));
                        return;
                    }
                    if ("DELETE".equals(method)) {
                        sendJson(ex, 200, parityJobs.cancel(taskId, session.username, parts[2]));
                        return;
                    }
                }
                if (parts.length == 2
                        && Set.of("parity", "parity-recheck").contains(parts[1])
                        && "POST".equals(method)) {
                    boolean recheck = "parity-recheck".equals(parts[1]);
                    if (recheck) requireAdmin(session);
                    var slots = recheck ? paritySlots : scanSlots;
                    if (!slots.tryAcquire()) {
                        sendJson(ex, 429, Map.of("error", "已有对账请求正在处理，请稍后重试"));
                        return;
                    }
                    try {
                        var preview = recheck
                                ? quality.recheckRepair(
                                        taskId, session.username, readJson(ex, QualityCenter.RecheckInput.class))
                                : quality.checkPreview(
                                        taskId, readJson(ex, ParityService.Request.class), session.username);
                        com.fasterxml.jackson.databind.node.ObjectNode response = mapper.valueToTree(preview.result());
                        response.put("previewId", preview.previewId());
                        response.put("previewExpiresAt", preview.previewExpiresAt());
                        sendJson(ex, 200, response);
                    } finally {
                        slots.release();
                    }
                    return;
                }
                if (parts.length == 2 && "incidents".equals(parts[1]) && "GET".equals(method)) {
                    requireAdmin(session);
                    var task = requireTask(taskId);
                    var page = taskRunnerService.incidentPage(taskId);
                    var sink = requireDataSource(task.sinkId);
                    String fingerprint = !com.dm8.cdc.platform.service.ConnectorTypes.hasJdbcTarget(sink.type)
                            ? ""
                            : com.dm8.cdc.sink.jdbc.JdbcEventSinkWriter.targetFingerprint(
                                    DiagnosticService.buildJdbcUrl(sink));
                    var rows = page.entries().stream()
                            .map(entry -> {
                                var incident = entry.incident();
                                var mapped = fingerprint.equals(incident.targetFingerprint())
                                        ? task.tables.stream()
                                                .filter(table -> PipelineYamlBuilder.resolveTargetTable(
                                                                task, sink.type, table)
                                                        .equalsIgnoreCase(incident.table()))
                                                .limit(2)
                                                .toList()
                                        : List.<String>of();
                                var row = new LinkedHashMap<String, Object>();
                                row.put("incident", incident);
                                row.put("handling", entry.handling());
                                row.put("sourceTable", mapped.size() == 1 ? mapped.get(0) : null);
                                return row;
                            })
                            .toList();
                    var runtime = taskRunnerService.getRuntimeStatus(taskId);
                    boolean resumable = TaskRunnerService.remoteCluster(task) == null
                            && !TaskRunnerService.isActive(String.valueOf(runtime.get("status")))
                            && runtime.get("resumeCheckpointId") != null
                            && runtime.get("positionError") == null
                            && !Boolean.TRUE.equals(runtime.get("positionResetPending"));
                    sendJson(
                            ex,
                            200,
                            Map.of(
                                    "rows",
                                    rows,
                                    "truncated",
                                    page.truncated(),
                                    "resumeAvailable",
                                    resumable,
                                    "replayAvailable",
                                    !task.postgresFencing
                                            && !taskRunnerService.workerPinned(taskId)
                                            && TaskRunnerService.remoteCluster(task) == null
                                            && !TaskRunnerService.isActive(String.valueOf(runtime.get("status")))));
                    return;
                }
                if (parts.length == 3
                        && "incidents".equals(parts[1])
                        && "replay".equals(parts[2])
                        && "POST".equals(method)) {
                    requireAdmin(session);
                    requireTask(taskId);
                    var input = readJson(ex, TaskRunnerService.IncidentReplayInput.class);
                    sendJson(ex, 200, taskRunnerService.replayIncidents(taskId, session.username, input, parity));
                    return;
                }
                if (parts.length == 4 && "incidents".equals(parts[1]) && "POST".equals(method)) {
                    requireAdmin(session);
                    requireTask(taskId);
                    switch (parts[3]) {
                        case "verified" -> sendJson(
                                ex, 200, taskRunnerService.verifyIncident(taskId, parts[2], session.username));
                        case "resume" -> sendJson(ex, 200, taskRunnerService.resumeFromIncident(taskId, parts[2]));
                        default -> throw new IllegalArgumentException("未知死信操作");
                    }
                    return;
                }
                if (parts.length == 2 && "diagnostics".equals(parts[1]) && "GET".equals(method)) {
                    requireTask(taskId);
                    var diagnostic = new LinkedHashMap<>(taskRunnerService.getRuntimeStatus(taskId));
                    quality.reports(taskId).stream()
                            .filter(report -> Set.of("MATCH", "DIFFERENCES").contains(report.status()))
                            .findFirst()
                            .ifPresent(report -> diagnostic.put("latestVerification", report));
                    sendJson(ex, 200, diagnostic);
                    return;
                }
                if (parts.length == 2 && "table-progress".equals(parts[1]) && "GET".equals(method)) {
                    sendJson(ex, 200, taskRunnerService.tableProgress(taskId));
                    return;
                }
                if (parts.length == 2 && "logs".equals(parts[1]) && "GET".equals(method)) {
                    sendJson(ex, 200, taskRunnerService.getRuntimeStatus(taskId));
                    return;
                }
                if (parts.length == 2 && "clone".equals(parts[1]) && "POST".equals(method)) {
                    PlatformModels.SyncTaskConfig template = store.findTask(taskId);
                    if (template == null) {
                        throw new IllegalArgumentException("模板任务不存在: " + taskId);
                    }
                    Map<String, String> body = readJson(ex, new TypeReference<>() {});
                    PlatformModels.SyncTaskConfig cloned = cloneTaskForCity(template, body);
                    requireDataSource(cloned.sourceId);
                    requireDataSource(cloned.sinkId);
                    TaskRunnerService.authorizeRemoteCluster(session.role, cloned, null);
                    PlatformModels.SyncTaskConfig saved;
                    synchronized (store) {
                        com.dm8.cdc.platform.service.TargetRouteConflicts.requireSafe(store, cloned);
                        saved = store.saveTask(cloned);
                    }
                    auditResource = path + " -> /api/tasks/" + saved.id;
                    sendJson(ex, 200, enrichTask(saved));
                    return;
                }
            }

            sendJson(ex, 404, Map.of("error", "API endpoint not found: " + method + " " + path));
        } catch (IllegalArgumentException | IllegalStateException e) {
            sendJson(ex, 400, Map.of("error", e.getMessage()));
        } catch (SecurityException e) {
            sendJson(ex, 403, Map.of("error", e.getMessage()));
        } catch (Throwable e) {
            LOG.error("API error on {} {}", method, path, e);
            sendJson(ex, 500, Map.of("error", e.getMessage() == null ? e.toString() : e.getMessage()));
        } finally {
            if (auditRead
                    || !"GET".equals(method)
                    || "/api/config/backup".equals(path)
                    || "/api/audit/export".equals(auditResource)) {
                try {
                    auditLog.append(new AuditLog.Entry(
                            System.currentTimeMillis(),
                            auditUser,
                            ex.getRemoteAddress().getAddress().getHostAddress(),
                            method,
                            auditResource,
                            ex.getResponseCode()));
                } catch (IOException e) {
                    LOG.error("Unable to persist audit entry", e);
                }
            }
        }
    }

    /**
     * 基于已有任务模板一键克隆出新地市的同步任务（复用全套表清单、主键映射、Transform 规则与调优参数，仅替换源库与地市标识）。
     */
    private PlatformModels.SyncTaskConfig cloneTaskForCity(
            PlatformModels.SyncTaskConfig tpl, Map<String, String> overrides) {
        PlatformModels.SyncTaskConfig copy = new PlatformModels.SyncTaskConfig();
        copy.id = null; // 让 store.saveTask 生成全新任务 ID
        String newCityVal = overrides.getOrDefault("cityTagValue", "").trim();
        String newName = overrides.getOrDefault("name", "").trim();
        copy.name =
                !newName.isEmpty() ? newName : tpl.name + (newCityVal.isEmpty() ? " (副本)" : " [" + newCityVal + "]");
        String newSourceId = overrides.getOrDefault("sourceId", "").trim();
        copy.sourceId = !newSourceId.isEmpty() ? newSourceId : tpl.sourceId;
        String newSinkId = overrides.getOrDefault("sinkId", "").trim();
        copy.sinkId = !newSinkId.isEmpty() ? newSinkId : tpl.sinkId;
        copy.tables = tpl.tables == null ? new ArrayList<>() : new ArrayList<>(tpl.tables);
        String newTargetDb = overrides.getOrDefault("targetDatabase", "").trim();
        copy.targetDatabase = !newTargetDb.isEmpty() ? newTargetDb : tpl.targetDatabase;
        if (overrides.containsKey("tablePrefix")
                && !overrides.get("tablePrefix").trim().isEmpty()) {
            copy.tablePrefix = overrides.get("tablePrefix").trim();
        } else {
            copy.tablePrefix = tpl.tablePrefix;
        }
        copy.lowerCaseTableName = tpl.lowerCaseTableName;
        copy.tiDbTablePattern = tpl.tiDbTablePattern;
        copy.tiDbColumnPattern = tpl.tiDbColumnPattern;
        copy.allowSharedTarget = "true".equals(overrides.get("allowSharedTarget"));
        copy.dlqEnabled = tpl.dlqEnabled;
        copy.allowKeyless = false; // every new task must explicitly accept unsafe keyless writes
        copy.postgresFencing = tpl.postgresFencing; // cannot silently clone a protected job into an unprotected one
        copy.tableColumns = tpl.tableColumns == null ? new LinkedHashMap<>() : new LinkedHashMap<>(tpl.tableColumns);
        copy.customMappings =
                tpl.customMappings == null ? new LinkedHashMap<>() : new LinkedHashMap<>(tpl.customMappings);
        String newStartupMode = overrides.getOrDefault("startupMode", "").trim();
        copy.startupMode = !newStartupMode.isEmpty() ? newStartupMode : tpl.startupMode;
        copy.specificScn = tpl.specificScn;
        copy.pollIntervalMs = tpl.pollIntervalMs;
        copy.schemaChangeEnabled = tpl.schemaChangeEnabled;
        copy.parallelism = tpl.parallelism;
        copy.replicationNum = tpl.replicationNum;
        copy.starRocksBuckets = tpl.starRocksBuckets;
        copy.flushIntervalMs = tpl.flushIntervalMs;
        copy.snapshotChunkSize = tpl.snapshotChunkSize;
        copy.snapshotChunkSleepMs = tpl.snapshotChunkSleepMs;
        copy.snapshotBatchDelayMs = tpl.snapshotBatchDelayMs;
        copy.sinkBatchSize = tpl.sinkBatchSize;
        copy.sinkBatchMaxMiB = tpl.sinkBatchMaxMiB;
        copy.sinkEventMaxMiB = tpl.sinkEventMaxMiB;
        copy.autoCreateTable = tpl.autoCreateTable;
        copy.autoResumeOnBoot = tpl.autoResumeOnBoot;
        copy.desiredRunning = false;
        copy.ignoreDropColumn = tpl.ignoreDropColumn;
        copy.cityTagColumn = tpl.cityTagColumn;
        copy.cityTagValue = !newCityVal.isEmpty() ? newCityVal : tpl.cityTagValue;
        copy.cityNameColumn = tpl.cityNameColumn;
        String newCityNameVal = overrides.getOrDefault("cityNameValue", "").trim();
        copy.cityNameValue = !newCityNameVal.isEmpty() ? newCityNameVal : tpl.cityNameValue;
        copy.appendCityTagToPrimaryKey = tpl.appendCityTagToPrimaryKey;
        copy.customProjection = tpl.customProjection;
        copy.rowFilter = tpl.rowFilter;
        copy.tablePrimaryKeys = new LinkedHashMap<>();
        if (tpl.tablePrimaryKeys != null) {
            for (Map.Entry<String, List<String>> e : tpl.tablePrimaryKeys.entrySet()) {
                copy.tablePrimaryKeys.put(e.getKey(), new ArrayList<>(e.getValue()));
            }
        }
        copy.remoteFlinkCluster = tpl.remoteFlinkCluster;
        return copy;
    }

    private Map<String, Object> enrichTask(PlatformModels.SyncTaskConfig t) {
        Map<String, Object> map = mapper.convertValue(t, new TypeReference<>() {});
        Map<String, Object> rt = taskRunnerService.getRuntimeStatus(t.id);
        map.put("runtime", rt);
        PlatformModels.DataSourceConfig src = store.findDataSource(t.sourceId);
        PlatformModels.DataSourceConfig sink = store.findDataSource(t.sinkId);
        map.put("sourceName", src != null ? src.name : t.sourceId);
        map.put("sinkName", sink != null ? sink.name : t.sinkId);
        if (t.groupParentId != null) {
            var family = store.taskFamily(t.groupParentId);
            map.put("groupParentName", family == null ? t.groupParentId : family.name());
            map.put("groupArchivedSlot", family == null ? null : family.archivedSlot());
            map.put("replicationSlot", com.dm8.cdc.platform.service.TaskGroups.replicationSlot(src, t));
        }
        Map<String, String> targetTables = new LinkedHashMap<>();
        if (sink != null && t.tables != null) {
            for (String table : t.tables) {
                if (table != null && !table.isBlank()) {
                    targetTables.put(table, PipelineYamlBuilder.resolveTargetTable(t, sink.type, table));
                }
            }
        }
        map.put("targetTables", targetTables);
        return map;
    }

    private Map<String, Object> maskDataSource(PlatformModels.DataSourceConfig ds) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("id", ds.id);
        m.put("name", ds.name);
        m.put("type", ds.type);
        m.put("captureEngine", ds.captureEngine);
        m.put("host", ds.host);
        m.put("port", ds.port);
        m.put("loadUrl", ds.loadUrl);
        m.put("uri", ds.uri);
        m.put("databaseName", ds.databaseName);
        m.put("serverTimeZone", DiagnosticService.serverTimeZone(ds));
        m.put("jdbcParameters", ds.jdbcParameters == null ? Map.of() : ds.jdbcParameters);
        m.put("username", ds.username);
        m.put("password", ds.password != null && !ds.password.isEmpty() ? "******" : "");
        m.put("description", ds.description);
        m.put("updatedAt", ds.updatedAt);
        return m;
    }

    private String clientIp(HttpExchange ex) {
        String remote = ex.getRemoteAddress() != null && ex.getRemoteAddress().getAddress() != null
                ? ex.getRemoteAddress().getAddress().getHostAddress()
                : "unknown";
        String xff = ex.getRequestHeaders().getFirst("X-Forwarded-For");
        return trustedProxies.resolveClientIp(remote, xff);
    }

    private PlatformModels.SyncTaskConfig requireTask(String id) {
        var task = store.findTask(id);
        if (task == null) {
            throw new IllegalArgumentException("任务不存在: " + id);
        }
        return task;
    }

    private PlatformModels.DataSourceConfig requireDataSource(String id) {
        PlatformModels.DataSourceConfig ds = store.findDataSource(id);
        if (ds == null) {
            throw new IllegalArgumentException("数据源不存在: " + id);
        }
        return ds;
    }

    @Override
    public void requireAdmin(AuthService.SessionInfo session) {
        if (!"ADMIN".equalsIgnoreCase(session.role)) {
            throw new SecurityException("需要管理员权限");
        }
    }

    private String extractBearerToken(HttpExchange ex) {
        String auth = ex.getRequestHeaders().getFirst("Authorization");
        if (auth != null && auth.startsWith("Bearer ")) {
            return auth.substring(7).trim();
        }
        return null;
    }

    private static final int MAX_BODY_BYTES = 1024 * 1024; // 限制单次请求体最大 1MB 防 DoS

    private byte[] readBoundedBody(HttpExchange ex) throws IOException {
        return readBoundedBody(ex, MAX_BODY_BYTES);
    }

    private byte[] readBoundedBody(HttpExchange ex, int limit) throws IOException {
        try (InputStream is = ex.getRequestBody()) {
            byte[] buf = is.readNBytes(limit + 1);
            if (buf.length > limit) {
                throw new IllegalArgumentException("请求体超过最大限制 (" + (limit / MAX_BODY_BYTES) + " MB)");
            }
            return buf;
        }
    }

    private <T> T readApiPullJson(HttpExchange ex, Class<T> type) {
        try {
            return readJson(ex, type);
        } catch (IOException e) {
            throw new IllegalArgumentException("API 拉取配置 JSON 无效");
        }
    }

    @Override
    public <T> T readJson(HttpExchange ex, Class<T> clazz) throws IOException {
        // Explicit mappings for a hundred wide tables can exceed the default 1 MiB.
        int limit = clazz == PlatformModels.SyncTaskConfig.class ? 4 * MAX_BODY_BYTES : MAX_BODY_BYTES;
        return mapper.readValue(readBoundedBody(ex, limit), clazz);
    }

    @Override
    public <T> T readJson(HttpExchange ex, TypeReference<T> ref) throws IOException {
        return mapper.readValue(readBoundedBody(ex), ref);
    }

    @Override
    public void sendJson(HttpExchange ex, int status, Object payload) throws IOException {
        ex.getResponseHeaders().set("Cache-Control", "no-store");
        byte[] bytes = mapper.writeValueAsBytes(payload);
        sendBytes(ex, status, bytes, "application/json; charset=utf-8");
    }

    @Override
    public void sendText(HttpExchange ex, int status, String text, String contentType) throws IOException {
        sendBytes(ex, status, text.getBytes(StandardCharsets.UTF_8), contentType);
    }

    private void sendBytes(HttpExchange ex, int status, byte[] bytes, String contentType) throws IOException {
        addSecurityHeaders(ex);
        ex.getResponseHeaders().set("Content-Type", contentType);
        ex.sendResponseHeaders(status, bytes.length);
        try (OutputStream os = ex.getResponseBody()) {
            os.write(bytes);
        }
    }

    private void addSecurityHeaders(HttpExchange ex) {
        ex.getResponseHeaders().set("X-Content-Type-Options", "nosniff");
        ex.getResponseHeaders().set("X-Frame-Options", "DENY");
        ex.getResponseHeaders().set("Referrer-Policy", "no-referrer");
        ex.getResponseHeaders()
                .set(
                        "Content-Security-Policy",
                        "default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; frame-ancestors 'none'");
    }

    private void addCorsHeaders(HttpExchange ex) {
        String allowedOrigin = System.getenv("CDC_ALLOWED_ORIGIN");
        if (allowedOrigin != null && !allowedOrigin.isBlank()) {
            ex.getResponseHeaders().set("Access-Control-Allow-Origin", allowedOrigin.trim());
            ex.getResponseHeaders().set("Vary", "Origin");
            ex.getResponseHeaders().set("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS");
            ex.getResponseHeaders().set("Access-Control-Allow-Headers", "Content-Type, Authorization");
        }
    }

    private static Map<String, String> parseQuery(String rawQuery) {
        Map<String, String> map = new LinkedHashMap<>();
        if (rawQuery == null || rawQuery.isBlank()) {
            return map;
        }
        for (String pair : rawQuery.split("&")) {
            int eq = pair.indexOf('=');
            if (eq > 0) {
                String k = URLDecoder.decode(pair.substring(0, eq), StandardCharsets.UTF_8);
                String v = URLDecoder.decode(pair.substring(eq + 1), StandardCharsets.UTF_8);
                map.put(k, v);
            }
        }
        return map;
    }

    private static String contentTypeFor(String path) {
        if (path.endsWith(".html")) return "text/html; charset=utf-8";
        if (path.endsWith(".css")) return "text/css; charset=utf-8";
        if (path.endsWith(".js") || path.endsWith(".mjs")) return "application/javascript; charset=utf-8";
        if (path.endsWith(".svg")) return "image/svg+xml";
        if (path.endsWith(".png")) return "image/png";
        if (path.endsWith(".jpg") || path.endsWith(".jpeg")) return "image/jpeg";
        if (path.endsWith(".webp")) return "image/webp";
        if (path.endsWith(".ico")) return "image/x-icon";
        if (path.endsWith(".woff2")) return "font/woff2";
        if (path.endsWith(".woff")) return "font/woff";
        if (path.endsWith(".ttf")) return "font/ttf";
        if (path.endsWith(".json")) return "application/json; charset=utf-8";
        return "application/octet-stream";
    }
}
