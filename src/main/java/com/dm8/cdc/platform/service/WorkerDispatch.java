package com.dm8.cdc.platform.service;

import com.dm8.cdc.platform.model.PlatformModels.*;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.URI;
import java.net.http.*;
import java.nio.ByteBuffer;
import java.nio.file.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.Flow;

/** Trusted worker pool. A durable pin is never moved on heartbeat loss. */
public final class WorkerDispatch implements AutoCloseable {
    public record NodeConfig(String id, String url, String tokenEnv, int capacity) {}

    public record NodeView(
            String id,
            String status,
            int active,
            int capacity,
            boolean maintenance,
            long checkedAt,
            long lastSeenAt,
            Map<String, Object> metrics) {}

    public record StartRequest(
            String taskId,
            String attempt,
            SyncTaskConfig task,
            DataSourceConfig source,
            DataSourceConfig sink,
            String previousAttempt) {
        public StartRequest(
                String taskId, String attempt, SyncTaskConfig task, DataSourceConfig source, DataSourceConfig sink) {
            this(taskId, attempt, task, source, sink, null);
        }
    }

    public record SealRequest(String taskId, String attempt, String fingerprint) {}

    public record AdoptRequest(
            String taskId, String attempt, String fingerprint, SharedCheckpointStorage.TransferProof proof) {}

    public record TaskRequest(String taskId, String attempt) {}

    public record IncidentRequest(String taskId, String attempt, String incidentId, String actor) {}

    public record CancelStartRequest(String taskId, String attempt, String previousAttempt) {}

    private record Node(NodeConfig config, URI uri, String token) {}

    private volatile Map<String, Node> nodes = Map.of();
    private final Path registryFile;
    private final java.util.function.Function<String, String> tokenLookup;
    private final NodeLedger ledger;
    private final ExecutorService probes = Executors.newFixedThreadPool(8, r -> {
        var t = new Thread(r, "worker-health-probe");
        t.setDaemon(true);
        return t;
    });
    private final ScheduledExecutorService heartbeat = Executors.newSingleThreadScheduledExecutor(r -> {
        var t = new Thread(r, "worker-heartbeat");
        t.setDaemon(true);
        return t;
    });
    private final Map<String, NodeView> observed = new ConcurrentHashMap<>();
    private boolean heartbeatStarted;
    private static final long STALE_MS = 45000;
    private final ObjectMapper json = new ObjectMapper();
    private final HttpClient http = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(3))
            .followRedirects(HttpClient.Redirect.NEVER)
            .build();

    public WorkerDispatch(Path state, Path config) throws IOException {
        this(state, config, System::getenv);
    }

    WorkerDispatch(Path state, Path config, java.util.function.Function<String, String> tokenLookup)
            throws IOException {
        this.registryFile = config;
        this.tokenLookup = tokenLookup;
        ledger = new NodeLedger(state);
        try {
            if (config != null) reload();
        } catch (IOException | RuntimeException e) {
            ledger.close();
            throw e;
        }
    }
    /** Only an administrator-maintained OS file is accepted, not URLs or tokens from the web API. */
    public synchronized int reload() throws IOException {
        if (registryFile == null) throw new IllegalStateException("No trusted node registry file configured");
        var config = registryFile;
        Map<String, Node> next = new LinkedHashMap<>();
        {
            if (Files.size(config) > 128 * 1024) throw new IOException("Worker configuration too large");
            List<NodeConfig> configs = json.readValue(config.toFile(), new TypeReference<List<NodeConfig>>() {});
            if (configs == null || configs.size() > 32) throw new IllegalArgumentException("Maximum 32 worker nodes");
            for (var c : configs) {
                if (c == null
                        || c.id == null
                        || !c.id.matches("[A-Za-z0-9_-]{1,64}")
                        || "AUTO".equalsIgnoreCase(c.id)
                        || c.capacity < 1
                        || c.capacity > 32
                        || c.tokenEnv == null
                        || !c.tokenEnv.matches("[A-Z_][A-Z0-9_]*"))
                    throw new IllegalArgumentException("Invalid worker configuration");
                String token = tokenLookup.apply(c.tokenEnv);
                if (token == null || !token.matches("[A-Za-z0-9_-]{32,256}"))
                    throw new IllegalArgumentException("Missing strong worker token: " + c.tokenEnv);
                URI uri = validateUri(c.url);
                if (next.putIfAbsent(c.id, new Node(c, uri, token)) != null)
                    throw new IllegalArgumentException("Duplicate worker id");
                if (next.values().stream().filter(n -> n.uri.equals(uri)).count() > 1)
                    throw new IllegalArgumentException("Duplicate worker endpoint");
            }
        }
        var oldEntries = ledger.all();
        var additions = new LinkedHashMap<String, NodeLedger.Entry>();
        for (var n : next.values()) {
            var identity = new NodeLedger.Entry(n.uri.toString(), n.config.tokenEnv);
            var previous = oldEntries.get("node:" + n.config.id);
            if (previous != null && !previous.equals(identity))
                throw new IllegalStateException("Node identity cannot change: " + n.config.id);
            additions.put("node:" + n.config.id, identity);
        }
        for (var entry : oldEntries.entrySet()) {
            if (entry.getKey().contains(":") && !entry.getKey().startsWith("migration:")) continue;
            if (!next.containsKey(entry.getValue().node()))
                throw new IllegalStateException("Cannot remove a worker with retained task assignment: "
                        + entry.getValue().node());
        }
        ledger.putAll(additions);
        nodes = Collections.unmodifiableMap(next);
        observed.clear();
        return nodes.size();
    }

    static URI validateUri(String url) {
        URI u = URI.create(url);
        if (u.getHost() == null
                || u.getUserInfo() != null
                || u.getQuery() != null
                || u.getFragment() != null
                || !(u.getPath().isEmpty() || u.getPath().equals("/"))
                || !("https".equals(u.getScheme())
                        || "http".equals(u.getScheme())
                                && Set.of("127.0.0.1", "localhost", "[::1]").contains(u.getHost())))
            throw new IllegalArgumentException(
                    "Worker endpoint must be HTTPS or loopback HTTP, with no path or credentials");
        return u.resolve("/");
    }

    public boolean pinned(String task) {
        return ledger.get(task) != null;
    }

    boolean remoteGuarded(String task) {
        return ledger.get("remote:" + task) != null;
    }

    NodeLedger.Entry remoteEntry(String task) {
        return ledger.get("remote:" + task);
    }

    synchronized void guardRemote(String task, String endpoint, String jobId) throws IOException {
        ledger.put("remote:" + task, new NodeLedger.Entry(endpoint, jobId));
    }

    synchronized void clearRemote(String task) throws IOException {
        ledger.remove("remote:" + task);
    }

    synchronized boolean clearRemoteIfJob(String task, String jobId) throws IOException {
        var e = remoteEntry(task);
        if (e == null || jobId == null || !jobId.equals(e.attempt())) return false;
        clearRemote(task);
        return true;
    }

    public String pinnedNode(String task) {
        var entry = ledger.get(task);
        return entry == null ? null : entry.node();
    }

    public boolean enabled() {
        return !nodes.isEmpty();
    }

    public synchronized void startHeartbeat() {
        if (heartbeatStarted) return;
        heartbeatStarted = true;
        heartbeat.scheduleWithFixedDelay(
                () -> {
                    try {
                        list();
                    } catch (RuntimeException ignored) {
                    }
                },
                0,
                10,
                TimeUnit.SECONDS);
    }

    public List<NodeView> cachedNodes() {
        long now = System.currentTimeMillis();
        return nodes.values().stream()
                .map(n -> {
                    var v = observed.get(n.config.id);
                    boolean maintenance = maintenance(n.config.id);
                    if (v == null)
                        return new NodeView(n.config.id, "UNKNOWN", 0, n.config.capacity, maintenance, 0, 0, Map.of());
                    if (now - v.checkedAt > STALE_MS)
                        return new NodeView(
                                v.id, "UNKNOWN", 0, v.capacity, maintenance, v.checkedAt, v.lastSeenAt, Map.of());
                    return new NodeView(
                            v.id, v.status, v.active, v.capacity, maintenance, v.checkedAt, v.lastSeenAt, v.metrics);
                })
                .toList();
    }

    boolean maintenance(String id) {
        return ledger.get("maintenance:" + id) != null;
    }

    public synchronized void setMaintenance(String id, boolean enabled) throws IOException {
        required(id);
        if (enabled) ledger.put("maintenance:" + id, new NodeLedger.Entry(id, "DRAIN"));
        else ledger.remove("maintenance:" + id);
    }
    // Synchronous fresh probe for admission; periodic cached views never authorize a start.
    public List<NodeView> list() {
        return nodes.values().stream().map(n -> CompletableFuture.supplyAsync(() -> probe(n), probes)).toList().stream()
                .map(CompletableFuture::join)
                .toList();
    }

    private NodeView probe(Node n) {
        try {
            var health = call(n, "health", Map.of());
            int active = ((Number) health.get("active")).intValue();
            int capacity = Math.min(n.config.capacity, ((Number) health.get("capacity")).intValue());
            if (active < 0 || capacity < 1) throw new IOException("Worker identity mismatch");
            long now = System.currentTimeMillis();
            var view = new NodeView(
                    n.config.id,
                    "ONLINE",
                    active,
                    capacity,
                    maintenance(n.config.id),
                    now,
                    now,
                    safeMetrics(health.get("metrics")));
            if (nodes.get(n.config.id) == n) observed.put(n.config.id, view);
            return view;
        } catch (Exception e) {
            long now = System.currentTimeMillis();
            var old = observed.get(n.config.id);
            var view = new NodeView(
                    n.config.id,
                    "OFFLINE",
                    0,
                    n.config.capacity,
                    maintenance(n.config.id),
                    now,
                    old == null ? 0 : old.lastSeenAt,
                    Map.of());
            if (nodes.get(n.config.id) == n) observed.put(n.config.id, view);
            return view;
        }
    }

    private static Map<String, Object> safeMetrics(Object input) {
        if (!(input instanceof Map<?, ?> map)) return Map.of();
        var out = new LinkedHashMap<String, Object>();
        for (String key : List.of(
                "cpuLoad",
                "processCpuLoad",
                "processors",
                "memoryTotal",
                "memoryFree",
                "heapUsed",
                "heapMax",
                "diskTotal",
                "diskUsable",
                "diskLastSuccessAt",
                "uptimeMs")) {
            if (map.get(key) instanceof Number n
                    && Double.isFinite(n.doubleValue())
                    && n.doubleValue() >= 0
                    && (!key.endsWith("Load") || n.doubleValue() <= 1)) out.put(key, n);
        }
        return Map.copyOf(out);
    }

    private Node required(String id) {
        var n = nodes.get(id);
        if (n == null) throw new IllegalStateException("Pinned worker missing from configuration: " + id);
        return n;
    }

    public synchronized Map<String, Object> start(SyncTaskConfig task, DataSourceConfig src, DataSourceConfig sink)
            throws IOException {
        return start(task, src, sink, false);
    }

    synchronized Map<String, Object> start(
            SyncTaskConfig task, DataSourceConfig src, DataSourceConfig sink, boolean requireCheckpoint)
            throws IOException {
        if (ledger.get("migration:" + task.id) != null)
            throw new IllegalStateException("Task migration pending; retry migration first");
        var previous = ledger.get(task.id);
        if (requireCheckpoint && previous == null) throw new IllegalStateException("任务没有已分配的 Worker 检查点");
        String desired = task.workerNode == null || task.workerNode.isBlank() ? "AUTO" : task.workerNode;
        Node n;
        if (previous != null) {
            if (!"AUTO".equals(desired) && !previous.node().equals(desired))
                throw new IllegalStateException("Task checkpoint is pinned to " + previous.node());
            var status = status(task.id);
            if (!terminal(status))
                throw new IllegalStateException("Previous worker execution has not been confirmed terminal");
            n = required(previous.node());
            if (maintenance(n.config.id))
                throw new IllegalStateException("Worker is draining; resume admission before restarting pinned tasks");
        } else {
            var views = list().stream()
                    .filter(v -> "ONLINE".equals(v.status)
                            && !maintenance(v.id)
                            && v.active < v.capacity
                            && ("AUTO".equals(desired) || v.id.equals(desired)))
                    .sorted(Comparator.comparingDouble((NodeView v) -> (double) v.active / v.capacity)
                            .thenComparing(NodeView::id))
                    .toList();
            if (views.isEmpty()) throw new IllegalStateException("No available worker capacity");
            n = required(views.get(0).id);
        }
        String attempt = UUID.randomUUID().toString();
        var request = new StartRequest(task.id, attempt, task, src, sink, previous == null ? null : previous.attempt());
        if (json.writeValueAsBytes(request).length > 1024 * 1024)
            throw new IllegalArgumentException("Worker request exceeds 1 MiB");
        ledger.putAll(Map.of(
                task.id,
                new NodeLedger.Entry(n.config.id, attempt),
                "start-intent:" + task.id,
                new NodeLedger.Entry(n.config.id, previous == null ? "NONE" : previous.attempt())));
        // An ambiguous network result is UNKNOWN, never a retry on a different node.
        try {
            var result = annotate(call(n, requireCheckpoint ? "start-from-checkpoint" : "start", request), n.config.id);
            if (!"UNKNOWN".equals(result.get("status"))) ledger.remove("start-intent:" + task.id);
            return result;
        } catch (Exception e) {
            return unknown(n.config.id);
        }
    }

    public synchronized Map<String, Object> migrate(String task, String destination, String fingerprint)
            throws IOException {
        var source = ledger.get(task);
        if (source == null
                || destination == null
                || source.node().equals(destination)
                || !fingerprint.matches("[0-9a-f]{64}"))
            throw new IllegalArgumentException("Invalid migration destination or task");
        var target = required(destination);
        if (maintenance(destination)) throw new IllegalStateException("Destination worker is draining");
        var intent = ledger.get("migration:" + task);
        if (intent == null) {
            if (!terminal(status(task))) throw new IllegalStateException("Source execution must be confirmed terminal");
            intent = new NodeLedger.Entry(destination, UUID.randomUUID().toString());
            try {
                var a = call(required(source.node()), "health", Map.of());
                var b = call(target, "health", Map.of());
                Object identity = a.get("sharedStorageIdentity");
                if (!Integer.valueOf(1).equals(a.get("transferProtocol"))
                        || !Integer.valueOf(1).equals(b.get("transferProtocol"))
                        || !(identity instanceof String value)
                        || !value.matches("[0-9a-f]{64}")
                        || !identity.equals(b.get("sharedStorageIdentity")))
                    throw new IllegalStateException(
                            "Workers must use matching shared checkpoint storage and transfer protocol");
                var preview = call(
                        required(source.node()),
                        "transfer-preview",
                        new SealRequest(task, source.attempt(), fingerprint));
                var proof = json.convertValue(preview.get("proof"), SharedCheckpointStorage.TransferProof.class);
                if (proof == null || !fingerprint.equals(proof.fingerprint()))
                    throw new IOException("Missing source checkpoint proof");
                var ready =
                        call(target, "transfer-ready", new AdoptRequest(task, intent.attempt(), fingerprint, proof));
                if (!Boolean.TRUE.equals(ready.get("ready"))) throw new IOException("Destination not ready");
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IOException("Migration preflight interrupted", e);
            } catch (IOException e) {
                throw new IOException("Migration preflight failed; no intent created", e);
            }
            ledger.put("migration:" + task, intent);
        } else if (!destination.equals(intent.node()))
            throw new IllegalStateException("Pending migration destination is immutable");
        try {
            var sealed = call(required(source.node()), "seal", new SealRequest(task, source.attempt(), fingerprint));
            if (!Boolean.TRUE.equals(sealed.get("sealed"))) throw new IOException("Source seal not confirmed");
            var proof = json.convertValue(sealed.get("proof"), SharedCheckpointStorage.TransferProof.class);
            if (proof == null || !fingerprint.equals(proof.fingerprint()))
                throw new IOException("Source checkpoint proof missing");
            var adopted = call(target, "adopt", new AdoptRequest(task, intent.attempt(), fingerprint, proof));
            if (!Boolean.TRUE.equals(adopted.get("adopted")))
                throw new IOException("Destination adoption not confirmed");
            ledger.replace(
                    Map.of(
                            task,
                            intent,
                            "migration-done:" + task,
                            new NodeLedger.Entry(source.node(), source.attempt())),
                    Set.of("migration:" + task));
            return status(task);
        } catch (Exception e) {
            return pendingMigration(source, intent);
        }
    }

    private static Map<String, Object> pendingMigration(NodeLedger.Entry source, NodeLedger.Entry intent) {
        var m = new LinkedHashMap<>(unknown(source.node()));
        m.put("migrationTarget", intent.node());
        m.put("migrationState", "PENDING");
        m.put("errorMessage", "Migration not confirmed; retry same destination. Do not start either node.");
        return m;
    }

    public Map<String, Object> status(String task) {
        var e = ledger.get(task);
        var intent = ledger.get("migration:" + task);
        if (intent != null && e != null) return pendingMigration(e, intent);
        if (e == null) return null;
        try {
            return annotate(call(required(e.node()), "status", new TaskRequest(task, e.attempt())), e.node());
        } catch (Exception ex) {
            return unknown(e.node());
        }
    }

    public Map<String, Object> flinkDiagnostics(String task) throws IOException {
        var entry = ledger.get(task);
        if (entry == null || ledger.get("migration:" + task) != null) throw new IllegalStateException("Worker 归属尚未确认");
        try {
            var result = call(required(entry.node()), "flink-diagnostics", new TaskRequest(task, entry.attempt()));
            if (!entry.equals(ledger.get(task)) || ledger.get("migration:" + task) != null)
                throw new IllegalStateException("Worker 归属已变化，请刷新");
            result.put("mode", "WORKER");
            return result;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("Worker 诊断请求已中断", e);
        }
    }

    public List<TaskRunnerService.TableProgress> tableProgress(String task) throws IOException {
        var response = incidentAction(task, "table-progress", null, null);
        return json.convertValue(response.get("rows"), new com.fasterxml.jackson.core.type.TypeReference<>() {});
    }

    public com.dm8.cdc.sink.jdbc.JdbcIncidentStore.Page incidents(String task) throws IOException {
        var result = incidentAction(task, "incidents", null, null);
        return json.convertValue(
                Map.of("entries", result.get("entries"), "truncated", result.get("truncated")),
                com.dm8.cdc.sink.jdbc.JdbcIncidentStore.Page.class);
    }

    public com.dm8.cdc.sink.jdbc.JdbcIncidentStore.Handling verifyIncident(String task, String id, String actor)
            throws IOException {
        var result = incidentAction(task, "incident-verify", id, actor);
        return json.convertValue(
                Map.of("actor", result.get("actor"), "handledAt", result.get("handledAt")),
                com.dm8.cdc.sink.jdbc.JdbcIncidentStore.Handling.class);
    }

    private Map<String, Object> incidentAction(String task, String action, String id, String actor) throws IOException {
        var entry = ledger.get(task);
        if (entry == null || ledger.get("migration:" + task) != null) throw new IllegalStateException("Worker 归属尚未确认");
        try {
            return call(required(entry.node()), action, new IncidentRequest(task, entry.attempt(), id, actor));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("Worker 诊断请求已中断", e);
        }
    }

    public synchronized Map<String, Object> stop(String task) {
        if (ledger.get("migration:" + task) != null) return status(task);
        var e = ledger.get(task);
        if (e == null) return null;
        try {
            var pending = ledger.get("start-intent:" + task);
            Map<String, Object> result;
            if (pending != null) {
                result = annotate(
                        call(
                                required(e.node()),
                                "cancel-start",
                                new CancelStartRequest(
                                        task,
                                        e.attempt(),
                                        "NONE".equals(pending.attempt()) ? null : pending.attempt())),
                        e.node());
                if (terminal(result)) ledger.remove("start-intent:" + task);
            } else result = annotate(call(required(e.node()), "stop", new TaskRequest(task, e.attempt())), e.node());
            return result;
        } catch (Exception ex) {
            return unknown(e.node());
        }
    }

    public synchronized Map<String, Object> reset(String task) {
        if (ledger.get("migration:" + task) != null) throw new IllegalStateException("Migration pending");
        var e = ledger.get(task);
        if (e == null) throw new IllegalStateException("Task has no worker assignment");
        try {
            return annotate(call(required(e.node()), "reset", new TaskRequest(task, e.attempt())), e.node());
        } catch (Exception ex) {
            throw new IllegalStateException("Worker reset not confirmed; inspect worker before retrying", ex);
        }
    }

    static boolean terminal(Map<String, Object> status) {
        return status != null && Set.of("STOPPED", "FAILED", "FINISHED").contains(status.get("status"));
    }

    private static Map<String, Object> annotate(Map<String, Object> raw, String node) {
        if (!Set.of(
                        "STARTING",
                        "RUNNING",
                        "RESTARTING",
                        "STOPPING",
                        "FAILING",
                        "STOPPED",
                        "FAILED",
                        "FINISHED",
                        "UNKNOWN")
                .contains(raw.get("status"))) return unknown(node);
        var out = new LinkedHashMap<>(raw);
        out.put("workerNode", node);
        out.put("executionMode", "WORKER");
        return out;
    }

    private static Map<String, Object> unknown(String node) {
        return Map.of(
                "status",
                "UNKNOWN",
                "workerNode",
                node,
                "executionMode",
                "WORKER",
                "positionManaged",
                true,
                "errorMessage",
                "Worker execution not confirmed; no automatic migration or duplicate start",
                "logs",
                List.of());
    }

    private static boolean longOperation(String action) {
        return Set.of(
                        "start",
                        "start-from-checkpoint",
                        "stop",
                        "cancel-start",
                        "seal",
                        "adopt",
                        "transfer-preview",
                        "transfer-ready")
                .contains(action);
    }

    private Map<String, Object> call(Node n, String action, Object body) throws IOException, InterruptedException {
        long timeout = longOperation(action) ? 40 : "flink-diagnostics".equals(action) ? 8 : 5;
        var req = HttpRequest.newBuilder(n.uri.resolve("worker/" + action))
                .timeout(Duration.ofSeconds(timeout))
                .header("Authorization", "Bearer " + n.token)
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofByteArray(json.writeValueAsBytes(body)))
                .build();
        var pending = http.sendAsync(req, info -> new BoundedBody());
        try {
            var resp = pending.get(timeout, TimeUnit.SECONDS);
            if (resp.statusCode() != 200) throw new IOException("Worker rejected request");
            Map<String, Object> result = json.readValue(resp.body(), new TypeReference<Map<String, Object>>() {});
            if (!n.config.id.equals(result.get("nodeId"))) throw new IOException("Worker identity mismatch");
            return result;
        } catch (TimeoutException | ExecutionException e) {
            throw new IOException("Worker request not confirmed", e);
        } finally {
            if (!pending.isDone()) pending.cancel(true);
        }
    }

    static final class BoundedBody implements HttpResponse.BodySubscriber<byte[]> {
        private final CompletableFuture<byte[]> body = new CompletableFuture<>();
        private final ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        private Flow.Subscription subscription;

        public CompletionStage<byte[]> getBody() {
            return body;
        }

        public void onSubscribe(Flow.Subscription s) {
            subscription = s;
            s.request(1);
        }

        public void onNext(List<ByteBuffer> buffers) {
            for (var buffer : buffers) {
                if (buffer.remaining() > 1024 * 1024 - bytes.size()) {
                    subscription.cancel();
                    body.completeExceptionally(new IOException("Worker response too large"));
                    return;
                }
                byte[] chunk = new byte[buffer.remaining()];
                buffer.get(chunk);
                bytes.writeBytes(chunk);
            }
            subscription.request(1);
        }

        public void onError(Throwable e) {
            body.completeExceptionally(e);
        }

        public void onComplete() {
            body.complete(bytes.toByteArray());
        }
    }

    @Override
    public void close() throws IOException {
        heartbeat.shutdownNow();
        probes.shutdownNow();
        ledger.close();
    }
}
