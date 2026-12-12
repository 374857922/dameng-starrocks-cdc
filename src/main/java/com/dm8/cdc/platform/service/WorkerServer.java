package com.dm8.cdc.platform.service;

import com.dm8.cdc.platform.store.PlatformStore;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.*;
import java.util.concurrent.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Independent JVM; binds only to loopback. Remote traffic must use a trusted HTTPS reverse proxy. */
public final class WorkerServer implements AutoCloseable {
    private static final Logger LOG = LoggerFactory.getLogger(WorkerServer.class);
    private final NodeLedger ledger;
    private final PlatformStore store;
    private final TaskRunnerService runner;
    private final String id, token;
    private final int capacity;
    private final Path dataDir;
    private final HttpServer server;
    private final ExecutorService executor = Executors.newFixedThreadPool(4);
    private final ExecutorService control = new ThreadPoolExecutor(
            1,
            1,
            0L,
            TimeUnit.MILLISECONDS,
            new ArrayBlockingQueue<>(32),
            r -> {
                var t = new Thread(r, "worker-control");
                t.setDaemon(true);
                return t;
            },
            new ThreadPoolExecutor.AbortPolicy());
    private final ObjectMapper json = new ObjectMapper();
    private boolean closed;

    public WorkerServer(Path dir, int port) throws IOException {
        this(
                dir,
                port,
                System.getenv("CDC_WORKER_ID"),
                System.getenv("CDC_WORKER_TOKEN"),
                Integer.parseInt(System.getenv().getOrDefault("CDC_WORKER_CAPACITY", "2")));
    }

    WorkerServer(Path dir, int port, String id, String token, int capacity) throws IOException {
        this(dir, port, id, token, capacity, SharedCheckpointStorage.fromEnvironment());
    }

    WorkerServer(Path dir, int port, String id, String token, int capacity, SharedCheckpointStorage shared)
            throws IOException {
        this.id = id;
        this.token = token;
        this.capacity = capacity;
        this.dataDir = dir;
        if (id == null
                || !id.matches("[A-Za-z0-9_-]{1,64}")
                || "AUTO".equalsIgnoreCase(id)
                || token == null
                || !token.matches("[A-Za-z0-9_-]{32,256}")
                || capacity < 1
                || capacity > 32)
            throw new IllegalArgumentException(
                    "Configure CDC_WORKER_ID, strong CDC_WORKER_TOKEN and CDC_WORKER_CAPACITY");
        ledger = new NodeLedger(dir.resolve("worker-executions.json"));
        try {
            store = new PlatformStore(dir.toFile(), UUID.randomUUID().toString());
            runner = new TaskRunnerService(store, new DiagnosticService(), dir.resolve("checkpoints"), shared);
            server = HttpServer.create(new InetSocketAddress("127.0.0.1", port), 0);
            server.setExecutor(executor);
            server.createContext("/worker/", this::dispatch);
        } catch (IOException | RuntimeException e) {
            ledger.close();
            executor.shutdownNow();
            control.shutdownNow();
            throw e;
        }
    }

    public void start() {
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            try {
                close();
            } catch (Exception ignored) {
            }
        }));
        server.start();
    }

    int port() {
        return server.getAddress().getPort();
    }

    private void dispatch(HttpExchange ex) throws IOException {
        // Reject unauthorized or malformed requests before they can occupy the control queue.
        String auth = ex.getRequestHeaders().getFirst("Authorization");
        boolean authenticated = auth != null
                && MessageDigest.isEqual(
                        ("Bearer " + token).getBytes(StandardCharsets.UTF_8), auth.getBytes(StandardCharsets.UTF_8));
        if (!authenticated
                || !"POST".equals(ex.getRequestMethod())
                || ex.getRequestURI().getRawQuery() != null
                || "/worker/health".equals(ex.getRequestURI().getPath())) {
            handle(ex);
            return;
        }
        try {
            control.execute(() -> {
                try {
                    handle(ex);
                } catch (IOException ignored) {
                    ex.close();
                }
            });
        } catch (RejectedExecutionException overloaded) {
            ex.getResponseHeaders().set("Cache-Control", "no-store");
            ex.sendResponseHeaders(503, -1);
            ex.close();
        }
    }

    private void handle(HttpExchange ex) throws IOException {
        int code = 200;
        Object response;
        try {
            String auth = ex.getRequestHeaders().getFirst("Authorization");
            if (auth == null
                    || !MessageDigest.isEqual(
                            ("Bearer " + token).getBytes(StandardCharsets.UTF_8),
                            auth.getBytes(StandardCharsets.UTF_8))) {
                code = 401;
                response = Map.of("error", "Unauthorized");
            } else if (!"POST".equals(ex.getRequestMethod())
                    || ex.getRequestURI().getRawQuery() != null) {
                code = 405;
                response = Map.of("error", "Invalid request");
            } else {
                byte[] body;
                try (var in = ex.getRequestBody()) {
                    body = in.readNBytes(1024 * 1024 + 1);
                }
                if (body.length > 1024 * 1024) throw new IllegalArgumentException("Request too large");
                String path = ex.getRequestURI().getPath();
                if ("/worker/health".equals(path))
                    response = Map.of(
                            "nodeId",
                            id,
                            "capacity",
                            capacity,
                            "active",
                            runner.countActiveLocalExecutions(),
                            "metrics",
                            WorkerMetrics.snapshot(dataDir),
                            "transferProtocol",
                            1,
                            "sharedStorageIdentity",
                            runner.sharedStorageIdentity());
                else if ("/worker/start".equals(path) || "/worker/start-from-checkpoint".equals(path))
                    response = startTask(
                            json.readValue(body, WorkerDispatch.StartRequest.class),
                            "/worker/start-from-checkpoint".equals(path));
                else if ("/worker/cancel-start".equals(path))
                    response = cancelStart(json.readValue(body, WorkerDispatch.CancelStartRequest.class));
                else if ("/worker/transfer-preview".equals(path))
                    response = transferPreview(json.readValue(body, WorkerDispatch.SealRequest.class));
                else if ("/worker/transfer-ready".equals(path))
                    response = transferReady(json.readValue(body, WorkerDispatch.AdoptRequest.class));
                else if ("/worker/seal".equals(path))
                    response = seal(json.readValue(body, WorkerDispatch.SealRequest.class));
                else if ("/worker/adopt".equals(path))
                    response = adopt(json.readValue(body, WorkerDispatch.AdoptRequest.class));
                else if ("/worker/flink-diagnostics".equals(path))
                    response = flinkDiagnostics(json.readValue(body, WorkerDispatch.TaskRequest.class));
                else if (java.util.Set.of("/worker/incidents", "/worker/incident-verify", "/worker/table-progress")
                        .contains(path))
                    response = incidentAction(path, json.readValue(body, WorkerDispatch.IncidentRequest.class));
                else {
                    var request = json.readValue(body, WorkerDispatch.TaskRequest.class);
                    response = taskAction(path, request);
                }
            }
        } catch (IllegalArgumentException | IllegalStateException e) {
            LOG.warn(
                    "Worker [{}] rejected request on {}: {}",
                    id,
                    ex.getRequestURI().getPath(),
                    e.getMessage());
            code = 409;
            response = Map.of("error", "Worker request rejected");
        } catch (Exception e) {
            LOG.error(
                    "Worker [{}] operation failed on {}", id, ex.getRequestURI().getPath(), e);
            code = 500;
            response = Map.of("error", "Worker operation failed");
        }
        if (code == 200 && response instanceof Map<?, ?> map) {
            var envelope = new LinkedHashMap<String, Object>();
            map.forEach((k, v) -> envelope.put(String.valueOf(k), v));
            envelope.put("nodeId", id);
            response = envelope;
        }
        byte[] bytes = json.writeValueAsBytes(response);
        ex.getResponseHeaders().set("Content-Type", "application/json");
        ex.getResponseHeaders().set("Cache-Control", "no-store");
        ex.sendResponseHeaders(code, bytes.length);
        try (var out = ex.getResponseBody()) {
            out.write(bytes);
        }
    }

    private static void validate(String task, String attempt) {
        if (task == null || !task.matches("[A-Za-z0-9_-][A-Za-z0-9._-]{0,127}") || attempt == null)
            throw new IllegalArgumentException("Invalid execution identifiers");
        UUID.fromString(attempt);
    }

    private synchronized Map<String, Object> startTask(WorkerDispatch.StartRequest req, boolean requireCheckpoint)
            throws Exception {
        if (req == null) throw new IllegalArgumentException("Missing start");
        validate(req.taskId(), req.attempt());
        var prior = ledger.get(req.taskId());
        if (ledger.get("sealed:" + req.taskId()) != null)
            throw new IllegalStateException("Source task permanently sealed");
        if (ledger.get("incoming:" + req.taskId()) != null && ledger.get("adopt-ready:" + req.taskId()) == null)
            throw new IllegalStateException("Destination adoption incomplete");
        if (prior != null && prior.attempt().equals(req.attempt())) return status(req.taskId());
        if (!Objects.equals(prior == null ? null : prior.attempt(), req.previousAttempt()))
            throw new IllegalStateException("Stale start predecessor");
        if (prior != null && !WorkerDispatch.terminal(status(req.taskId())))
            throw new IllegalStateException("Prior execution active");
        ledger.put(req.taskId(), new NodeLedger.Entry(id, req.attempt()));
        try {
            if (runner.countActiveLocalExecutions() >= capacity)
                throw new IllegalStateException("Worker capacity reached");
            var task = req.task();
            var src = req.source();
            var sink = req.sink();
            if (task == null
                    || src == null
                    || sink == null
                    || !req.taskId().equals(task.id)
                    || src.id == null
                    || sink.id == null
                    || !src.id.equals(task.sourceId)
                    || !sink.id.equals(task.sinkId)
                    || task.remoteFlinkCluster != null && !task.remoteFlinkCluster.isBlank()
                    || "tidb".equalsIgnoreCase(src.type) && !ConnectorTypes.isTiDbCdc(src))
                throw new IllegalArgumentException("Invalid worker task");
            // Credentials travel only over the authenticated private channel and are encrypted by PlatformStore.
            DiagnosticService.validateDataSourceConfig(src);
            DiagnosticService.validateDataSourceConfig(sink);
            task.workerNode = "";
            task.generatedYaml = null;
            store.saveDataSource(src);
            store.saveDataSource(sink);
            store.saveTask(task);
            if (requireCheckpoint) runner.startTaskFromCheckpoint(task.id);
            else runner.startTask(task.id);
            return status(task.id);
        } catch (Exception e) {
            LOG.warn("Worker [{}] failed to start task {}: {}", id, req.taskId(), e.getMessage(), e);
            // An exception before asynchronous launch is safe; if a job is active, return actual status.
            var actual = status(req.taskId());
            if (TaskRunnerService.isActive(String.valueOf(actual.get("status")))) return actual;
            var failed = new LinkedHashMap<>(actual);
            failed.put("status", "FAILED");
            failed.put("errorMessage", "Worker start rejected; inspect node logs and configuration");
            return failed;
        }
    }

    private synchronized Map<String, Object> cancelStart(WorkerDispatch.CancelStartRequest req) throws Exception {
        validate(req.taskId(), req.attempt());
        var prior = ledger.get(req.taskId());
        if (ledger.get("sealed:" + req.taskId()) != null
                || ledger.get("incoming:" + req.taskId()) != null && ledger.get("adopt-ready:" + req.taskId()) == null)
            throw new IllegalStateException("Task transfer prevents start cancellation");
        if (prior != null && prior.attempt().equals(req.attempt())) {
            runner.stopTask(req.taskId());
            return status(req.taskId());
        }
        if (!Objects.equals(prior == null ? null : prior.attempt(), req.previousAttempt())
                || !WorkerDispatch.terminal(status(req.taskId())))
            throw new IllegalStateException("Cannot prove previous execution stopped");
        // Consume this exact attempt without launching. Delayed start becomes a no-op.
        ledger.put(req.taskId(), new NodeLedger.Entry(id, req.attempt()));
        return status(req.taskId());
    }

    private synchronized Map<String, Object> transferPreview(WorkerDispatch.SealRequest req) throws IOException {
        validate(req.taskId(), req.attempt());
        var entry = ledger.get(req.taskId());
        if (entry == null
                || !entry.attempt().equals(req.attempt())
                || req.fingerprint() == null
                || !req.fingerprint().matches("[0-9a-f]{64}")
                || ledger.get("sealed:" + req.taskId()) != null)
            throw new IllegalStateException("Invalid or sealed source");
        return Map.of("proof", runner.exportTransfer(req.taskId(), req.fingerprint()));
    }

    private synchronized Map<String, Object> transferReady(WorkerDispatch.AdoptRequest req) throws IOException {
        validate(req.taskId(), req.attempt());
        if (ledger.get(req.taskId()) != null
                || store.findTask(req.taskId()) != null
                || ledger.get("sealed:" + req.taskId()) != null)
            throw new IllegalStateException("Destination already has task history");
        runner.verifyTransfer(req.taskId(), req.fingerprint(), req.proof());
        return Map.of("ready", true);
    }

    private synchronized Map<String, Object> seal(WorkerDispatch.SealRequest req) throws IOException {
        validate(req.taskId(), req.attempt());
        var entry = ledger.get(req.taskId());
        if (entry == null
                || !entry.attempt().equals(req.attempt())
                || req.fingerprint() == null
                || !req.fingerprint().matches("[0-9a-f]{64}"))
            throw new IllegalStateException("Invalid source execution");
        var proof = runner.exportTransfer(req.taskId(), req.fingerprint());
        ledger.put("sealed:" + req.taskId(), entry);
        return Map.of("sealed", true, "proof", proof);
    }

    private synchronized Map<String, Object> adopt(WorkerDispatch.AdoptRequest req) throws IOException {
        validate(req.taskId(), req.attempt());
        if (req.fingerprint() == null
                || !req.fingerprint().matches("[0-9a-f]{64}")
                || req.proof() == null
                || ledger.get("sealed:" + req.taskId()) != null) throw new IllegalStateException("Invalid destination");
        var reservation = new NodeLedger.Entry(id, req.attempt());
        var incoming = ledger.get("incoming:" + req.taskId());
        var prior = ledger.get(req.taskId());
        if (incoming == null) {
            if (prior != null || store.findTask(req.taskId()) != null || runner.sharedPositionBound(req.taskId()))
                throw new IllegalStateException("Destination already has task history");
            ledger.putAll(Map.of(req.taskId(), reservation, "incoming:" + req.taskId(), reservation));
        } else if (!reservation.equals(incoming) || !reservation.equals(prior))
            throw new IllegalStateException("Conflicting destination reservation");
        runner.adoptTransfer(req.taskId(), req.fingerprint(), req.proof());
        ledger.put("adopt-ready:" + req.taskId(), reservation);
        return Map.of("adopted", true);
    }

    private Map<String, Object> flinkDiagnostics(WorkerDispatch.TaskRequest request)
            throws IOException, InterruptedException {
        validate(request.taskId(), request.attempt());
        var entry = ledger.get(request.taskId());
        if (entry == null || !entry.attempt().equals(request.attempt()))
            throw new IllegalStateException("Execution not known");
        var result = runner.flinkDiagnostics(request.taskId());
        if (!entry.equals(ledger.get(request.taskId()))) throw new IllegalStateException("Execution changed");
        return result;
    }

    private synchronized Map<String, Object> incidentAction(String path, WorkerDispatch.IncidentRequest request)
            throws IOException {
        if (request == null) throw new IllegalArgumentException("Missing request");
        validate(request.taskId(), request.attempt());
        var entry = ledger.get(request.taskId());
        if (entry == null || !entry.attempt().equals(request.attempt()))
            throw new IllegalStateException("Execution not known");
        if ("/worker/table-progress".equals(path)) return Map.of("rows", runner.tableProgress(request.taskId()));
        if ("/worker/incidents".equals(path)) {
            var page = runner.localIncidentPage(request.taskId());
            return Map.of("entries", page.entries(), "truncated", page.truncated());
        }
        if (request.actor() == null
                || request.actor().isBlank()
                || request.actor().length() > 128) throw new IllegalArgumentException("Invalid operator");
        var verified = runner.verifyLocalIncident(request.taskId(), request.incidentId(), request.actor());
        return Map.of("actor", verified.actor(), "handledAt", verified.handledAt());
    }

    private Map<String, Object> status(String task) {
        var actual = new LinkedHashMap<>(runner.getRuntimeStatus(task));
        // Raw SQL/driver logs can contain row data; do not transport them through the worker API.
        actual.put("logs", List.of());
        if (actual.get("errorMessage") != null)
            actual.put("errorMessage", "Worker job error; inspect protected worker logs");
        return actual;
    }

    private synchronized Map<String, Object> taskAction(String path, WorkerDispatch.TaskRequest req) throws Exception {
        if (req == null) throw new IllegalArgumentException("Missing request");
        validate(req.taskId(), req.attempt());
        var entry = ledger.get(req.taskId());
        if (entry == null || !entry.attempt().equals(req.attempt()))
            throw new IllegalStateException("Execution not known");
        switch (path) {
            case "/worker/status":
                return status(req.taskId());
            case "/worker/stop":
                runner.stopTask(req.taskId());
                return status(req.taskId());
            case "/worker/reset":
                if (ledger.get("sealed:" + req.taskId()) != null || ledger.get("incoming:" + req.taskId()) != null)
                    throw new IllegalStateException("Transferred checkpoint history is protected");
                if (!WorkerDispatch.terminal(status(req.taskId()))) throw new IllegalStateException("Execution active");
                runner.discardPosition(req.taskId());
                return status(req.taskId());
            default:
                throw new IllegalArgumentException("Unknown action");
        }
    }

    @Override
    public synchronized void close() throws IOException {
        if (closed) return;
        closed = true;
        server.stop(0);
        executor.shutdownNow();
        control.shutdownNow();
        runner.shutdownAll();
        // If a local Flink writer has not stopped, hold the OS lock until this JVM actually exits.
        if (runner.embeddedExecutionsStopped()) ledger.close();
    }
}
