package com.dm8.cdc.platform.service;

import com.dm8.cdc.platform.model.PlatformModels.DataSourceConfig;
import com.dm8.cdc.platform.store.PlatformStore;
import com.dm8.cdc.sink.jdbc.JdbcDialect;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.common.schema.Schema;
import org.apache.flink.cdc.common.types.DataTypes;

/** Administrator-managed HTTP imports with page-level commits and durable cursor checkpoints. */
public final class ApiPullService implements AutoCloseable {
    private static final org.slf4j.Logger LOG = org.slf4j.LoggerFactory.getLogger(ApiPullService.class);
    private static final ObjectMapper JSON =
            new ObjectMapper().enable(com.fasterxml.jackson.databind.DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS);
    private static final HttpClient HTTP = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(5))
            .followRedirects(HttpClient.Redirect.NEVER)
            .build();
    private static final Set<String> KINDS = Set.of("BIGINT", "DECIMAL", "BOOLEAN", "TEXT", "DATE", "DATETIME", "JSON");
    public static final Set<String> TARGETS =
            Set.of("mysql", "postgres", "postgresql", "starrocks", "dameng", "kingbase", "sqlserver");
    private static final int MAX_ROWS = 500;
    private static final int MAX_PAGES = 20;
    private static final int MAX_POOL = 8;
    private static final int MAX_QUEUE = 50;
    private static final Duration RUN_TIMEOUT = Duration.ofMinutes(5);

    public record Source(
            String url,
            String method,
            String body,
            String auth,
            String username,
            String secret,
            Map<String, String> headers,
            String tokenUrl,
            String scope,
            String records,
            String pagination,
            String parameter,
            String nextCursor,
            String paramLocation) {
        public Source(
                String url,
                String method,
                String body,
                String auth,
                String username,
                String secret,
                Map<String, String> headers,
                String tokenUrl,
                String scope,
                String records,
                String pagination,
                String parameter,
                String nextCursor) {
            this(
                    url,
                    method,
                    body,
                    auth,
                    username,
                    secret,
                    headers,
                    tokenUrl,
                    scope,
                    records,
                    pagination,
                    parameter,
                    nextCursor,
                    "QUERY");
        }

        public Source {
            paramLocation = (paramLocation == null || paramLocation.isBlank())
                    ? "QUERY"
                    : paramLocation.trim().toUpperCase(Locale.ROOT);
        }
    }

    public record Field(String path, String column, String kind, boolean nullable) {}

    public record Target(String sourceId, String namespace, String table, List<Field> fields, List<String> keys) {}

    public record Incremental(
            String timePath, String fromParameter, String toParameter, String initialFrom, int lookbackMinutes) {}

    public record Range(String from, String to) {}

    public record Input(
            String name,
            Source source,
            Target target,
            int intervalMinutes,
            Incremental incremental,
            List<String> knownFields,
            String cron) {
        public Input(String name, Source source, Target target, int intervalMinutes) {
            this(name, source, target, intervalMinutes, null, null, null);
        }

        public Input(
                String name,
                Source source,
                Target target,
                int intervalMinutes,
                Incremental incremental,
                List<String> knownFields) {
            this(name, source, target, intervalMinutes, incremental, knownFields, null);
        }

        public Input {
            cron = (cron == null || cron.isBlank()) ? null : cron.trim();
        }
    }

    public record Edit(Input task, boolean resetProgress) {}

    public record Credentials(String username, String secret, Map<String, String> headers) {}

    public record Template(int version, Input task) {}

    public record Inspect(Source source, Incremental incremental) {}

    public record Preview(
            List<Field> fields, List<Map<String, String>> sample, int count, List<String> suggestedKeys) {}

    public record Run(
            long time,
            String status,
            int pages,
            long written,
            String message,
            String mode,
            Range range,
            List<String> schemaChanges) {
        Run(long time, String status, int pages, long written, String message) {
            this(time, status, pages, written, message, null, null, List.of());
        }
    }

    public record View(
            String id,
            String name,
            String endpoint,
            String authentication,
            Target target,
            int intervalMinutes,
            long nextAt,
            boolean running,
            int queuePosition,
            boolean hasCursor,
            int nextPage,
            List<Run> history,
            boolean incremental,
            String watermark,
            Range backfill,
            boolean paused,
            String pauseReason,
            long retryAt,
            String waitingReason,
            String cron) {}

    record Backfill(Range range, String cursor, int page, long readyAt) {}

    record Progress(
            String watermark,
            Range normalWindow,
            Backfill backfill,
            boolean backfillRequested,
            String pauseReason,
            long retryAt) {
        static Progress empty() {
            return new Progress(null, null, null, false, null, 0);
        }

        Progress normal(String value, Range range) {
            return new Progress(value, range, backfill, backfillRequested, pauseReason, retryAt);
        }

        Progress manual(Backfill value, boolean requested) {
            return new Progress(watermark, normalWindow, value, requested, pauseReason, retryAt);
        }

        Progress gate(String reason, long at) {
            return new Progress(watermark, normalWindow, backfill, backfillRequested, reason, at);
        }
    }

    record Stored(
            String id,
            String configuration,
            String cursor,
            long nextAt,
            List<Run> history,
            int nextPage,
            long requestedAt,
            boolean writePending,
            Progress progress) {
        Stored {
            if (progress == null) progress = Progress.empty();
        }

        Stored execution(String position, int page, long requested, boolean pending) {
            return new Stored(id, configuration, position, nextAt, history, page, requested, pending, progress);
        }

        Stored state(Progress value) {
            return new Stored(id, configuration, cursor, nextAt, history, nextPage, requestedAt, writePending, value);
        }

        Stored scheduled(long at) {
            return new Stored(id, configuration, cursor, at, history, nextPage, requestedAt, writePending, progress);
        }
    }

    public record Limits(int poolSize, int maxConcurrent) {}

    public record PoolStatus(Limits limits, int running, int queued, int queueCapacity) {}

    private record Queued(Stored task, DataSourceConfig target) {}

    private record Page(List<JsonNode> rows, String cursor) {}

    private final Path directory;
    private final PlatformStore store;
    private final TaskRunnerService runner;
    private final CryptoUtils crypto;
    private final Set<String> origins;
    private final Map<String, Stored> tasks = new LinkedHashMap<>();
    private final java.util.concurrent.ScheduledExecutorService scheduler =
            Executors.newSingleThreadScheduledExecutor(runnable -> daemon(runnable, "api-pull-scheduler"));
    private final java.util.concurrent.ThreadPoolExecutor workers;
    private final Map<String, Queued> queued = new LinkedHashMap<>();
    private final Map<String, Queued> active = new LinkedHashMap<>();
    private Limits limits;
    private boolean closed;
    private long lastRequestOrder;

    private static Thread daemon(Runnable runnable, String name) {
        var thread = new Thread(runnable, name);
        thread.setDaemon(true);
        return thread;
    }

    public ApiPullService(Path data, PlatformStore store, TaskRunnerService runner) throws IOException {
        this(data, store, runner, System.getenv().getOrDefault("CDC_API_PULL_ORIGINS", ""));
    }

    ApiPullService(Path data, PlatformStore store, TaskRunnerService runner, String allowedOrigins) throws IOException {
        directory = data.resolve("api-pull");
        this.store = store;
        this.runner = runner;
        crypto = new CryptoUtils(data.toFile());
        origins = java.util.Arrays.stream((allowedOrigins == null ? "" : allowedOrigins).split(","))
                .map(String::strip)
                .filter(s -> !s.isEmpty())
                .map(s -> origin(URI.create(s)))
                .collect(Collectors.toUnmodifiableSet());
        Files.createDirectories(directory);
        try (var files = Files.list(directory)) {
            for (var path : files.filter(p -> p.getFileName().toString().matches("[0-9a-f-]{36}\\.json"))
                    .toList()) {
                var saved = JSON.readValue(path.toFile(), Stored.class);
                tasks.put(saved.id(), saved);
            }
        }
        var settings = directory.resolve("settings.json");
        limits = Files.exists(settings)
                ? validateLimits(JSON.readValue(settings.toFile(), Limits.class))
                : new Limits(2, 2);
        workers = new java.util.concurrent.ThreadPoolExecutor(
                limits.poolSize(),
                limits.poolSize(),
                0,
                TimeUnit.SECONDS,
                new java.util.concurrent.ArrayBlockingQueue<>(MAX_POOL),
                runnable -> daemon(runnable, "api-pull-worker"));
        for (var saved : List.copyOf(tasks.values())) {
            if (!saved.writePending()) continue;
            var history = new ArrayList<Run>();
            history.add(new Run(System.currentTimeMillis(), "UNCONFIRMED", 0, 0, "服务中断前存在未确认提交，请核对目标表后手动恢复"));
            history.addAll(saved.history().stream().limit(19).toList());
            save(new Stored(
                    saved.id(),
                    saved.configuration(),
                    saved.cursor(),
                    0,
                    history,
                    saved.nextPage(),
                    0,
                    false,
                    saved.progress().manual(saved.progress().backfill(), false).gate("提交待核实", 0)));
        }
        lastRequestOrder =
                tasks.values().stream().mapToLong(Stored::requestedAt).max().orElse(0);
        tasks.values().stream()
                .filter(task -> task.requestedAt() > 0)
                .sorted(java.util.Comparator.comparingLong(Stored::requestedAt).thenComparing(Stored::id))
                .forEach(this::enqueue);
        scheduler.scheduleWithFixedDelay(this::schedule, 2, 5, TimeUnit.SECONDS);
    }

    private static String origin(URI uri) {
        if (uri.getHost() == null
                || uri.getUserInfo() != null
                || uri.getFragment() != null
                || !Set.of("http", "https")
                        .contains(String.valueOf(uri.getScheme()).toLowerCase(Locale.ROOT)))
            throw new IllegalArgumentException("仅支持不含账号和片段的 HTTP/HTTPS 地址");
        String scheme = uri.getScheme().toLowerCase(Locale.ROOT);
        return scheme + "://" + uri.getHost().toLowerCase(Locale.ROOT) + ":"
                + (uri.getPort() >= 0 ? uri.getPort() : scheme.equals("https") ? 443 : 80);
    }

    private URI allowed(String address) {
        if (address == null || address.length() > 2048) throw new IllegalArgumentException("接口地址无效");
        URI uri;
        try {
            uri = URI.create(address);
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("接口地址无效");
        }
        String host = uri.getHost() == null ? "" : uri.getHost().toLowerCase(Locale.ROOT);
        if ("169.254.169.254".equals(host) || "169.254.170.2".equals(host))
            throw new IllegalArgumentException("禁止访问云元数据地址");
        if (!origins.contains(origin(uri))) throw new IllegalArgumentException("接口地址不在 CDC_API_PULL_ORIGINS 配置范围内");
        return uri;
    }

    private void validate(Source s) {
        if (s == null || s.method() == null || s.auth() == null || s.pagination() == null)
            throw new IllegalArgumentException("缺少接口配置");
        var uri = allowed(s.url());
        if (!List.of("GET", "POST").contains(s.method())
                || !List.of("NONE", "BASIC", "BEARER", "HEADER", "OAUTH").contains(s.auth())
                || !List.of("SINGLE", "PAGE", "CURSOR", "OFFSET").contains(s.pagination()))
            throw new IllegalArgumentException("请求方法、认证或分页模式无效");
        if (!List.of("QUERY", "BODY").contains(s.paramLocation()))
            throw new IllegalArgumentException("参数传递位置仅支持 QUERY 或 BODY");
        if ("BODY".equals(s.paramLocation()) && !"POST".equals(s.method()))
            throw new IllegalArgumentException("仅 POST 请求支持将分页与增量参数写入 JSON 请求体");
        pointer(s.records());
        if ("POST".equals(s.method()) && s.body() != null && !s.body().isBlank()) {
            try {
                if (!JSON.readTree(s.body()).isObject()) throw new IllegalArgumentException();
            } catch (RuntimeException | IOException e) {
                throw new IllegalArgumentException("查询请求体须为 JSON 对象");
            }
        }
        if (!"SINGLE".equals(s.pagination())
                && (s.parameter() == null || !s.parameter().matches("[A-Za-z0-9_.-]{1,64}")))
            throw new IllegalArgumentException("请输入分页参数名");
        if (!"SINGLE".equals(s.pagination())
                && uri.getRawQuery() != null
                && java.util.Arrays.stream(uri.getRawQuery().split("&"))
                        .map(pair -> pair.split("=", 2)[0])
                        .map(key -> java.net.URLDecoder.decode(key, StandardCharsets.UTF_8))
                        .anyMatch(s.parameter()::equals)) throw new IllegalArgumentException("接口 URL 不能预填任务管理的分页参数");
        if ("CURSOR".equals(s.pagination())
                && (s.nextCursor() == null || s.nextCursor().isBlank()))
            throw new IllegalArgumentException("请配置下一页游标路径");
        pointer(s.nextCursor());
        if ("OAUTH".equals(s.auth())) allowed(s.tokenUrl());
        if (List.of("BASIC", "BEARER", "OAUTH").contains(s.auth())
                && (s.secret() == null || s.secret().isBlank())) throw new IllegalArgumentException("请输入密码、令牌或客户端密钥");
        if (List.of("BASIC", "OAUTH").contains(s.auth())
                && (s.username() == null || s.username().isBlank()))
            throw new IllegalArgumentException("请输入用户名或客户端 ID");
        if ("HEADER".equals(s.auth()) && (s.headers() == null || s.headers().isEmpty()))
            throw new IllegalArgumentException("请配置认证 Header");
        if (s.headers() != null) {
            if (s.headers().size() > 16) throw new IllegalArgumentException("最多支持 16 个 Header");
            var seen = new HashSet<String>();
            for (var h : s.headers().entrySet()) {
                String name = h.getKey().toLowerCase(Locale.ROOT);
                if (!h.getKey().matches("[A-Za-z0-9_-]{1,64}")
                        || !seen.add(name)
                        || Set.of(
                                        "host",
                                        "content-length",
                                        "connection",
                                        "transfer-encoding",
                                        "upgrade",
                                        "expect",
                                        "proxy-authorization",
                                        "content-type",
                                        "accept")
                                .contains(name)
                        || "authorization".equals(name)
                                && !List.of("HEADER", "NONE").contains(s.auth())
                        || h.getValue() == null
                        || h.getValue().length() > 4096
                        || h.getValue().matches("(?s).*[\\r\\n].*"))
                    throw new IllegalArgumentException("Header 名称或值无效");
            }
        }
    }

    private static String pointer(String path) {
        if (path == null || path.isEmpty()) return "";
        if (path.length() > 512 || !path.startsWith("/"))
            throw new IllegalArgumentException("字段路径使用 JSON Pointer，例如 /data/items");
        try {
            com.fasterxml.jackson.core.JsonPointer.compile(path);
            return path;
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("JSON 字段路径无效");
        }
    }

    private static String encode(String value) {
        return URLEncoder.encode(value, StandardCharsets.UTF_8);
    }

    private JsonNode send(HttpRequest.Builder builder) throws IOException, InterruptedException {
        HttpRequest request = builder.timeout(Duration.ofSeconds(15)).build();
        long[] backoffsMs = {500L, 1500L};
        for (int attempt = 0; ; attempt++) {
            var pending = HTTP.sendAsync(request, ignored -> new WorkerDispatch.BoundedBody());
            try {
                var response = pending.get(16, TimeUnit.SECONDS);
                int status = response.statusCode();
                if (status / 100 != 2) {
                    if (attempt < backoffsMs.length && (status == 502 || status == 503 || status == 504)) {
                        Thread.sleep(backoffsMs[attempt]);
                        continue;
                    }
                    throw new UpstreamStatus(
                            status, response.headers().firstValue("Retry-After").orElse(null));
                }
                return JSON.readTree(response.body());
            } catch (java.util.concurrent.ExecutionException | java.util.concurrent.TimeoutException e) {
                if (attempt < backoffsMs.length) {
                    Thread.sleep(backoffsMs[attempt]);
                    continue;
                }
                throw new IOException("接口连接失败、超时或响应超过 1 MiB");
            } finally {
                if (!pending.isDone()) pending.cancel(true);
            }
        }
    }

    private static final class UpstreamStatus extends IllegalStateException {
        final int code;
        final long retryAt;

        UpstreamStatus(int code, String retryAfter) {
            super("接口返回 HTTP " + code);
            this.code = code;
            retryAt = code == 429 ? retryAfter(retryAfter, Instant.now()) : 0;
        }
    }

    static long retryAfter(String header, Instant now) {
        long fallback = now.plusSeconds(60).toEpochMilli();
        if (header == null) return fallback;
        try {
            return now.plusSeconds(Math.max(1, Long.parseLong(header.strip()))).toEpochMilli();
        } catch (NumberFormatException e) {
            try {
                return Math.max(
                        now.plusSeconds(1).toEpochMilli(),
                        ZonedDateTime.parse(header, DateTimeFormatter.RFC_1123_DATE_TIME)
                                .toInstant()
                                .toEpochMilli());
            } catch (java.time.DateTimeException invalid) {
                return fallback;
            }
        } catch (ArithmeticException | java.time.DateTimeException invalid) {
            return Long.MAX_VALUE;
        }
    }

    private static final class TokenRequestRejected extends IllegalStateException {
        TokenRequestRejected() {
            super("OAuth 令牌端点拒绝请求（HTTP 400）");
        }
    }

    private String authorization(Source s) throws IOException, InterruptedException {
        return switch (s.auth()) {
            case "BASIC" -> "Basic " + basic(s.username(), s.secret());
            case "BEARER" -> "Bearer " + s.secret();
            case "OAUTH" -> {
                if (!"https".equalsIgnoreCase(allowed(s.tokenUrl()).getScheme()))
                    throw new IllegalArgumentException("OAuth 令牌地址须使用 HTTPS");
                String fields = "grant_type=client_credentials"
                        + (s.scope() == null || s.scope().isBlank() ? "" : "&scope=" + encode(s.scope()));
                String token;
                try {
                    token = send(HttpRequest.newBuilder(allowed(s.tokenUrl()))
                                    .header("Authorization", "Basic " + basic(encode(s.username()), encode(s.secret())))
                                    .header("Content-Type", "application/x-www-form-urlencoded")
                                    .POST(HttpRequest.BodyPublishers.ofString(fields)))
                            .path("access_token")
                            .asText("");
                } catch (UpstreamStatus error) {
                    if (error.code == 400) throw new TokenRequestRejected();
                    throw error;
                }
                if (token.isBlank() || token.length() > 8192) throw new IllegalStateException("OAuth 响应缺少有效访问令牌");
                yield "Bearer " + token;
            }
            default -> null;
        };
    }

    private static String basic(String user, String secret) {
        return Base64.getEncoder().encodeToString((user + ":" + secret).getBytes(StandardCharsets.UTF_8));
    }

    private Page page(Source source, String auth, int number, String cursor, Incremental incremental, Range range)
            throws IOException, InterruptedException {
        URI url = allowed(source.url());
        boolean bodyParams = "POST".equals(source.method()) && "BODY".equals(source.paramLocation());
        Map<String, Object> bodyInjected = new LinkedHashMap<>();
        String value = "PAGE".equals(source.pagination())
                ? String.valueOf(number)
                : "OFFSET".equals(source.pagination()) ? String.valueOf(Math.max(0, number - 1)) : cursor;
        if (!"SINGLE".equals(source.pagination()) && value != null) {
            if (bodyParams) {
                bodyInjected.put(
                        source.parameter(),
                        ("PAGE".equals(source.pagination()) || "OFFSET".equals(source.pagination()))
                                ? Integer.parseInt(value)
                                : value);
            } else {
                url = query(url, source.parameter(), value);
            }
        }
        if (range != null) {
            if (bodyParams) {
                bodyInjected.put(incremental.fromParameter(), range.from());
                bodyInjected.put(incremental.toParameter(), range.to());
            } else {
                url = query(url, incremental.fromParameter(), range.from());
                url = query(url, incremental.toParameter(), range.to());
            }
        }
        var request = HttpRequest.newBuilder(url).header("Accept", "application/json");
        try {
            if (source.headers() != null) source.headers().forEach(request::header);
            if (auth != null) request.header("Authorization", auth);
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("HTTP Header 格式无效");
        }
        if ("POST".equals(source.method())) {
            String payload = bodyParams
                    ? buildPostBodyWithParams(source.body(), bodyInjected)
                    : (source.body() == null || source.body().isBlank() ? "{}" : source.body());
            request.header("Content-Type", "application/json").POST(HttpRequest.BodyPublishers.ofString(payload));
        }
        var json = send(request);
        var array = json.at(pointer(source.records()));
        if (!array.isArray() || array.size() > MAX_ROWS)
            throw new IllegalArgumentException("记录路径须为 JSON 数组，每页最多 500 条");
        var rows = new ArrayList<JsonNode>();
        for (var row : array) {
            if (!row.isObject()) throw new IllegalArgumentException("记录必须为 JSON 对象");
            rows.add(row);
        }
        var next = "CURSOR".equals(source.pagination()) ? json.at(pointer(source.nextCursor())) : JSON.missingNode();
        String nextCursor = next.isMissingNode() || next.isNull()
                ? null
                : next.isTextual() || next.isIntegralNumber() ? next.asText() : "";
        if (nextCursor != null && nextCursor.length() > 1024) throw new IllegalArgumentException("游标超过长度限制");
        return new Page(rows, nextCursor == null || nextCursor.isBlank() ? null : nextCursor);
    }

    /** 将分页参数与增量时间窗口注入 POST JSON 对象请求体（不覆盖其它静态查询条件）。 */
    static String buildPostBodyWithParams(String baseBody, Map<String, Object> injected) throws IOException {
        com.fasterxml.jackson.databind.node.ObjectNode root;
        if (baseBody == null || baseBody.isBlank()) {
            root = JSON.createObjectNode();
        } else {
            JsonNode parsed = JSON.readTree(baseBody);
            if (!parsed.isObject()) {
                throw new IllegalArgumentException("查询请求体须为 JSON 对象");
            }
            root = (com.fasterxml.jackson.databind.node.ObjectNode) parsed;
        }
        for (var entry : injected.entrySet()) {
            Object v = entry.getValue();
            if (v instanceof Integer n) {
                root.put(entry.getKey(), n);
            } else if (v != null) {
                root.put(entry.getKey(), String.valueOf(v));
            }
        }
        return JSON.writeValueAsString(root);
    }

    private URI query(URI uri, String key, String value) {
        return allowed(uri + (uri.getRawQuery() == null ? "?" : "&") + encode(key) + "=" + encode(value));
    }

    private void validateIncremental(Input input) {
        var incremental = input.incremental();
        if (incremental == null) return;
        if (pointer(incremental.timePath()).isEmpty()
                || incremental.lookbackMinutes() < 0
                || incremental.lookbackMinutes() > 10080)
            throw new IllegalArgumentException("请指定时间字段路径，回看范围须为 0 至 10080 分钟");
        var from = incremental.fromParameter();
        var to = incremental.toParameter();
        if (from == null
                || to == null
                || !from.matches("[A-Za-z0-9_.-]{1,64}")
                || !to.matches("[A-Za-z0-9_.-]{1,64}")
                || from.equals(to)
                || List.of(from, to)
                        .contains(java.util.Objects.toString(input.source().parameter(), "")))
            throw new IllegalArgumentException("起止查询参数须不同，也不能与分页参数重复");
        var uri = allowed(input.source().url());
        if (uri.getRawQuery() != null
                && java.util.Arrays.stream(uri.getRawQuery().split("&"))
                        .map(pair -> java.net.URLDecoder.decode(pair.split("=", 2)[0], StandardCharsets.UTF_8))
                        .anyMatch(List.of(from, to)::contains)) throw new IllegalArgumentException("接口 URL 不能预填增量起止参数");
        if (instant(incremental.initialFrom()).isAfter(Instant.now())) throw new IllegalArgumentException("增量起点不能在未来");
    }

    private static String timeColumn(Input input) {
        return input.target().fields().stream()
                .filter(field -> field.path().equals(input.incremental().timePath())
                        && "DATETIME".equals(field.kind())
                        && !field.nullable())
                .map(Field::column)
                .findFirst()
                .orElseThrow(() -> new IllegalArgumentException("将增量时间字段映射到一个不可空的 DATETIME 列"));
    }

    private static Instant instant(String value) {
        try {
            return Instant.parse(java.util.Objects.toString(value, ""));
        } catch (java.time.DateTimeException e) {
            throw new IllegalArgumentException("时间须为带时区的 ISO 8601 时间，例如 2026-12-01T00:00:00Z");
        }
    }

    private static Range normalizedRange(Range range) {
        if (range == null) throw new IllegalArgumentException("请填写补拉范围");
        var from = instant(range.from());
        var to = instant(range.to());
        if (!from.isBefore(to) || to.isAfter(Instant.now())) throw new IllegalArgumentException("补拉起点须早于终点，且终点不能在未来");
        return new Range(from.toString(), to.toString());
    }

    public Preview preview(Source source) throws IOException, InterruptedException {
        return inspect(null, new Inspect(source, null));
    }

    public Preview inspect(String id, Inspect request) throws IOException, InterruptedException {
        if (request == null || request.source() == null) throw new IllegalArgumentException("缺少接口配置");
        var source = request.source();
        if (id != null) {
            synchronized (this) {
                source = mergeSource(input(require(id)).source(), source);
            }
        }
        validate(source);
        Range range = null;
        var incremental = request.incremental();
        if (incremental != null) {
            validateIncremental(new Input("", source, null, 0, incremental, null));
            range = normalWindow(incremental, Progress.empty());
            if (range == null) throw new IllegalArgumentException("预览范围尚无时间窗口");
        }
        var rows =
                page(source, authorization(source), 1, null, incremental, range).rows();
        if (range != null) validateWindow(incremental, range, rows);
        var fields = infer(rows);
        var candidates = fields.stream()
                .filter(f ->
                        !f.nullable() && (f.kind().equals("BIGINT") || f.kind().equals("TEXT")))
                .filter(f -> f.column().matches("(?i).*(^id$|_id$|_no$)|id"))
                .filter(f -> {
                    try {
                        return rows.stream()
                                        .map(r -> bindValue(r.at(f.path()), f, true))
                                        .distinct()
                                        .count()
                                == rows.size();
                    } catch (RuntimeException ignored) {
                        return false;
                    }
                })
                .map(Field::column)
                .toList();
        var sample = rows.stream()
                .limit(5)
                .map(row -> {
                    Map<String, String> values = new LinkedHashMap<>();
                    for (var field : fields) {
                        var v = row.at(field.path());
                        values.put(
                                field.path(),
                                v.isMissingNode() || v.isNull()
                                        ? null
                                        : field.path()
                                                        .matches(
                                                                "(?i).*(password|token|secret|authorization|api[_-]?key).*")
                                                ? "******"
                                                : v.isContainerNode()
                                                        ? "[JSON]"
                                                        : v.asText()
                                                                .substring(
                                                                        0,
                                                                        Math.min(
                                                                                100,
                                                                                v.asText()
                                                                                        .length())));
                    }
                    return values;
                })
                .toList();
        return new Preview(fields, sample, rows.size(), candidates);
    }

    static List<Field> infer(List<JsonNode> rows) {
        var kinds = new LinkedHashMap<String, String>();
        var counts = new LinkedHashMap<String, Integer>();
        for (var row : rows)
            row.fields().forEachRemaining(entry -> {
                var key = entry.getKey();
                if (!kinds.containsKey(key) && kinds.size() == 64) throw new IllegalArgumentException("最多识别 64 个字段");
                var value = entry.getValue();
                String detected = kind(value);
                kinds.merge(key, detected, (a, b) -> {
                    if (a.equals("UNKNOWN")) return b;
                    if (b.equals("UNKNOWN") || a.equals(b)) return a;
                    if (Set.of(a, b).equals(Set.of("BIGINT", "DECIMAL"))) return "DECIMAL";
                    return "TEXT";
                });
                if (!value.isNull()) counts.merge(key, 1, Integer::sum);
            });
        var result = new ArrayList<Field>();
        var used = new HashSet<String>();
        for (var field : kinds.entrySet()) {
            String stem = field.getKey().replaceAll("[^A-Za-z0-9_]", "_");
            if (stem.isEmpty() || Character.isDigit(stem.charAt(0))) stem = "col_" + stem;
            stem = stem.substring(0, Math.min(50, stem.length()));
            String name = stem;
            for (int i = 2; !used.add(name.toLowerCase(Locale.ROOT)); i++) name = stem + "_" + i;
            result.add(new Field(
                    "/" + field.getKey().replace("~", "~0").replace("/", "~1"),
                    name,
                    field.getValue(),
                    counts.getOrDefault(field.getKey(), 0) < rows.size()));
        }
        return List.copyOf(result);
    }

    private static String kind(JsonNode v) {
        if (v.isNull()) return "UNKNOWN";
        if (v.isIntegralNumber()) return v.canConvertToLong() ? "BIGINT" : "DECIMAL";
        if (v.isNumber()) return "DECIMAL";
        if (v.isBoolean()) return "BOOLEAN";
        if (v.isContainerNode()) return "JSON";
        if (v.isTextual()) {
            var text = v.textValue();
            if (text.matches("[0-9]{4}-[0-9]{2}-[0-9]{2}")) {
                try {
                    java.time.LocalDate.parse(text);
                    return "DATE";
                } catch (java.time.DateTimeException ignored) {
                }
            }
            if (text.matches("[0-9]{4}-[0-9]{2}-[0-9]{2}[T ].*")) {
                try {
                    dateTime(text);
                    return "DATETIME";
                } catch (java.time.DateTimeException ignored) {
                }
            }
        }
        return "TEXT";
    }

    private DataSourceConfig target(Target t) {
        if (t == null
                || t.fields() == null
                || t.fields().isEmpty()
                || t.fields().size() > 64
                || t.keys() == null
                || t.keys().isEmpty()
                || t.keys().size() > 4) throw new IllegalArgumentException("请确认字段和 1 至 4 个主键列");
        identifier(t.namespace());
        identifier(t.table());
        var columns = new HashSet<String>();
        for (var field : t.fields()) {
            identifier(field.column());
            if (!columns.add(field.column().toLowerCase(Locale.ROOT)) || !KINDS.contains(field.kind()))
                throw new IllegalArgumentException("字段重复或类型待确认");
            pointer(field.path());
        }
        if (new HashSet<>(t.keys()).size() != t.keys().size()
                || !t.keys().stream().allMatch(key -> t.fields().stream()
                        .anyMatch(f -> f.column().equals(key)
                                && List.of("BIGINT", "TEXT").contains(f.kind()))))
            throw new IllegalArgumentException("主键必须选择文本或整数映射列");
        if (t.sourceId() == null || t.sourceId().isBlank()) throw new IllegalArgumentException("请选择目标数据源");
        var ds = store.findDataSource(t.sourceId());
        if (ds == null || !TARGETS.contains(ds.type))
            throw new IllegalArgumentException("仅支持 MySQL、PostgreSQL、达梦、金仓、SQL Server 和 StarRocks 目标");
        return ds;
    }

    private static void identifier(String value) {
        if (value == null || !value.matches("[A-Za-z_][A-Za-z0-9_]{0,62}"))
            throw new IllegalArgumentException("目标标识符须以字母或下划线开始，最长 63 字符");
    }

    private static JdbcDialect dialect(DataSourceConfig ds) {
        return JdbcDialect.of("starrocks".equals(ds.type) ? "mysql" : ds.type);
    }

    private static TableId table(Target t) {
        return TableId.tableId(t.namespace(), t.table());
    }

    private static Schema schema(Target t) {
        var builder = Schema.newBuilder();
        for (var f : t.fields()) {
            var type =
                    switch (f.kind()) {
                        case "BIGINT" -> DataTypes.BIGINT();
                        case "DECIMAL" -> DataTypes.DECIMAL(38, 10);
                        case "BOOLEAN" -> DataTypes.BOOLEAN();
                        case "DATE" -> DataTypes.DATE();
                        case "DATETIME" -> DataTypes.TIMESTAMP(6);
                        case "TEXT" -> t.keys().contains(f.column()) ? DataTypes.VARCHAR(128) : DataTypes.STRING();
                        default -> DataTypes.STRING();
                    };
            builder.physicalColumn(f.column(), !f.nullable() || t.keys().contains(f.column()) ? type.notNull() : type);
        }
        return builder.primaryKey(t.keys()).build();
    }

    public String ddl(Target target) {
        var ds = target(target);
        var dialect = dialect(ds);
        var schema = schema(target);
        if ("starrocks".equals(ds.type)) {
            var columns = new ArrayList<String>();
            for (var key : target.keys()) {
                var f = target.fields().stream()
                        .filter(c -> c.column().equals(key))
                        .findFirst()
                        .orElseThrow();
                columns.add(dialect.quoteIdentifier(key) + ("BIGINT".equals(f.kind()) ? " BIGINT" : " VARCHAR(128)")
                        + " NOT NULL");
            }
            for (var f : target.fields())
                if (!target.keys().contains(f.column())) {
                    String type =
                            switch (f.kind()) {
                                case "BIGINT" -> "BIGINT";
                                case "DECIMAL" -> "DECIMAL(38,10)";
                                case "BOOLEAN" -> "BOOLEAN";
                                case "DATE" -> "DATE";
                                case "DATETIME" -> "DATETIME";
                                default -> "VARCHAR(1048576)";
                            };
                    columns.add(
                            dialect.quoteIdentifier(f.column()) + " " + type + (f.nullable() ? " NULL" : " NOT NULL"));
                }
            String keys = target.keys().stream().map(dialect::quoteIdentifier).collect(Collectors.joining(", "));
            return "CREATE TABLE IF NOT EXISTS " + dialect.qualifyTable(table(target)) + " ("
                    + String.join(", ", columns) + ") PRIMARY KEY (" + keys + ") DISTRIBUTED BY HASH (" + keys
                    + ") PROPERTIES (\"replication_num\"=\"1\")";
        }
        String name = dialect.qualifyTable(table(target));
        String create = dialect instanceof JdbcDialect.SqlServerDialect
                ? "IF OBJECT_ID(N'" + name + "', N'U') IS NULL CREATE TABLE "
                : "CREATE TABLE IF NOT EXISTS ";
        String columns = ((JdbcDialect.AbstractDialect) dialect).buildCreateTableBody(schema);
        if (dialect instanceof JdbcDialect.SqlServerDialect) {
            for (var field : target.fields()) {
                if ("TEXT".equals(field.kind()) && target.keys().contains(field.column())) {
                    String prefix = dialect.quoteIdentifier(field.column()) + " NVARCHAR(128)";
                    columns =
                            columns.replace(prefix + " NOT NULL", prefix + " COLLATE Latin1_General_100_BIN2 NOT NULL");
                }
            }
        }
        return create + name + " (" + columns + ")"
                + ("mysql".equals(ds.type) ? " ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin" : "");
    }

    public void create(Target t) throws SQLException {
        String sql = ddl(t);
        DataSourceConfig ds;
        TaskRunnerService.RepairLease lease;
        synchronized (runner) {
            ds = target(t);
            lease = runner.reserveRepair(null, ds);
        }
        try (lease;
                var conn = connectBounded(ds);
                var statement = conn.createStatement()) {
            statement.setQueryTimeout(30);
            statement.execute(sql);
        }
    }

    private synchronized void save(Stored task) throws IOException {
        persist(directory.resolve(task.id() + ".json"), task);
        tasks.put(task.id(), task);
    }

    private void persist(Path destination, Object content) throws IOException {
        var tmp = Files.createTempFile(directory, "task-", ".tmp");
        try {
            try (var out = new java.io.FileOutputStream(tmp.toFile())) {
                out.write(JSON.writeValueAsBytes(content));
                out.getFD().sync();
            }
            Files.move(tmp, destination, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } finally {
            Files.deleteIfExists(tmp);
        }
    }

    private Input input(Stored task) throws IOException {
        return JSON.readValue(crypto.decrypt(task.configuration()), Input.class);
    }

    private void validateInput(Input input) {
        if (input == null
                || input.name() == null
                || input.name().isBlank()
                || input.name().length() > 100
                || input.intervalMinutes() < 0
                || input.intervalMinutes() > 1440) throw new IllegalArgumentException("任务名或执行间隔无效");
        if (input.cron() != null) {
            if (input.intervalMinutes() != 0) throw new IllegalArgumentException("Cron 表达式与固定间隔分钟数互斥");
            JdbcBatchSchedule.next(input.cron(), System.currentTimeMillis());
        }
        validate(input.source());
        target(input.target());
        validateIncremental(input);
        if (input.incremental() != null) {
            if ("starrocks".equals(target(input.target()).type))
                throw new IllegalArgumentException("StarRocks 暂不可用于按时间增量和补拉");
            timeColumn(input);
        }
        if (input.knownFields() != null) {
            if (input.knownFields().size() > 64) throw new IllegalArgumentException("最多保存 64 个已识别字段");
            input.knownFields().forEach(ApiPullService::pointer);
        }
    }

    public synchronized View add(Input input) throws IOException {
        if (tasks.size() >= 50) throw new IllegalStateException("API 拉取任务已达 50 个");
        validateInput(input);
        var saved = new Stored(
                UUID.randomUUID().toString(),
                crypto.encrypt(JSON.writeValueAsString(input)),
                null,
                next(input),
                List.of(),
                1,
                0,
                false,
                Progress.empty());
        save(saved);
        return view(saved);
    }

    public synchronized List<View> list() throws IOException {
        var result = new ArrayList<View>();
        for (var task : tasks.values()) result.add(view(task));
        return result;
    }

    private View view(Stored task) throws IOException {
        var input = input(task);
        var progress = task.progress();
        return new View(
                task.id(),
                input.name(),
                origin(URI.create(input.source().url())),
                input.source().auth(),
                input.target(),
                input.intervalMinutes(),
                task.nextAt(),
                active.containsKey(task.id()),
                queuePosition(task.id()),
                task.cursor() != null,
                Math.max(1, task.nextPage()),
                task.history(),
                input.incremental() != null,
                progress.watermark(),
                progress.backfill() == null ? null : progress.backfill().range(),
                progress.pauseReason() != null,
                progress.pauseReason(),
                progress.retryAt(),
                waitingReason(task.id()),
                input.cron());
    }

    private String waitingReason(String id) {
        var request = queued.get(id);
        if (request == null) return null;
        if (!queued.keySet().iterator().next().equals(id)) return "等待前序请求";
        if (active.size() >= limits.maxConcurrent()) return "等待全局并发名额";
        if (active.values().stream().anyMatch(task -> TaskRunnerService.sameEndpoint(task.target(), request.target())))
            return "等待同一目标库上的任务结束";
        return "等待运行池领取";
    }

    private Stored editable(String id) {
        var task = require(id);
        if (busy(id) || task.writePending()) throw new IllegalStateException("请等待排队或运行结束并核对未确认写入");
        return task;
    }

    public synchronized View interval(String id, int minutes) throws IOException {
        var task = editable(id);
        var old = input(task);
        if (minutes < 0 || minutes > 1440) throw new IllegalArgumentException("间隔须在 0 至 1440 分钟");
        return persistEdit(
                task,
                new Input(old.name(), old.source(), old.target(), minutes, old.incremental(), old.knownFields()),
                false);
    }

    public synchronized Input editView(String id) throws IOException {
        return masked(input(require(id)), false);
    }

    public synchronized Template template(String id) throws IOException {
        return new Template(1, masked(input(require(id)), true));
    }

    private static Input masked(Input input, boolean portable) {
        var source = input.source();
        var sanitized = new Source(
                null,
                source.method(),
                null,
                source.auth(),
                null,
                null,
                null,
                null,
                source.scope(),
                source.records(),
                source.pagination(),
                source.parameter(),
                source.nextCursor(),
                source.paramLocation());
        var original = input.target();
        var target = portable ? new Target(null, null, original.table(), original.fields(), original.keys()) : original;
        return new Input(
                input.name(),
                sanitized,
                target,
                portable ? 0 : input.intervalMinutes(),
                input.incremental(),
                input.knownFields(),
                portable ? null : input.cron());
    }

    public synchronized View update(String id, Edit change) throws IOException {
        var saved = editable(id);
        var old = input(saved);
        if (change == null || change.task() == null || change.task().source() == null)
            throw new IllegalArgumentException("缺少任务配置");
        var incoming = change.task();
        var merged = mergeSource(old.source(), incoming.source());
        var updated = new Input(
                incoming.name(),
                merged,
                incoming.target(),
                incoming.intervalMinutes(),
                incoming.incremental(),
                incoming.knownFields() == null ? old.knownFields() : incoming.knownFields(),
                incoming.cron());
        validateInput(updated);
        boolean changed = !resumePlan(old).equals(resumePlan(updated));
        if (changed && hasPosition(saved) && !change.resetProgress())
            throw new IllegalArgumentException("接口取数规则或目标映射已变化，请确认重置当前拉取进度");
        return persistEdit(saved, updated, changed && change.resetProgress());
    }

    private Source mergeSource(Source before, Source source) {
        String url = retain(source.url(), before.url());
        boolean sameOrigin = origin(URI.create(before.url())).equals(origin(allowed(url)));
        boolean sameAuth = sameOrigin && java.util.Objects.equals(before.auth(), source.auth());
        String oauthUrl = sameAuth ? retain(source.tokenUrl(), before.tokenUrl()) : source.tokenUrl();
        boolean sameTokenEndpoint =
                !sameAuth || !"OAUTH".equals(source.auth()) || java.util.Objects.equals(oauthUrl, before.tokenUrl());
        return new Source(
                url,
                source.method(),
                source.body() == null && sameOrigin ? before.body() : source.body(),
                source.auth(),
                sameAuth && sameTokenEndpoint ? retain(source.username(), before.username()) : source.username(),
                sameAuth && sameTokenEndpoint ? retain(source.secret(), before.secret()) : source.secret(),
                source.headers() == null && sameOrigin ? before.headers() : source.headers(),
                oauthUrl,
                source.scope(),
                source.records(),
                source.pagination(),
                source.parameter(),
                source.nextCursor(),
                source.paramLocation());
    }

    private static Input resumePlan(Input input) {
        var s = input.source();
        var source = new Source(
                s.url(),
                s.method(),
                "POST".equals(s.method()) ? java.util.Objects.toString(s.body(), "{}") : null,
                null,
                null,
                null,
                null,
                null,
                null,
                pointer(s.records()),
                s.pagination(),
                "SINGLE".equals(s.pagination()) ? null : s.parameter(),
                "CURSOR".equals(s.pagination()) ? s.nextCursor() : null,
                s.paramLocation());
        return new Input("", source, input.target(), 0, input.incremental(), null);
    }

    private static boolean hasPosition(Stored task) {
        var p = task.progress();
        return task.cursor() != null
                || task.nextPage() > 1
                || p.watermark() != null
                || p.normalWindow() != null
                || p.backfill() != null;
    }

    private static String retain(String incoming, String old) {
        return incoming == null || incoming.isBlank() ? old : incoming;
    }

    public synchronized View rotate(String id, Credentials credentials) throws IOException {
        var task = editable(id);
        if (credentials == null) throw new IllegalArgumentException("缺少新凭据");
        var old = input(task);
        var s = old.source();
        var updated = new Source(
                s.url(),
                s.method(),
                s.body(),
                s.auth(),
                retain(credentials.username(), s.username()),
                retain(credentials.secret(), s.secret()),
                credentials.headers() == null ? s.headers() : credentials.headers(),
                s.tokenUrl(),
                s.scope(),
                s.records(),
                s.pagination(),
                s.parameter(),
                s.nextCursor(),
                s.paramLocation());
        var replacement = new Input(
                old.name(),
                updated,
                old.target(),
                old.intervalMinutes(),
                old.incremental(),
                old.knownFields(),
                old.cron());
        validateInput(replacement);
        return persistEdit(task, replacement, false);
    }

    private View persistEdit(Stored task, Input change, boolean reset) throws IOException {
        var progress = task.progress();
        if (reset) {
            if (progress.pauseReason() != null && progress.pauseReason().equals("提交待核实"))
                throw new IllegalArgumentException("请先核实目标库并恢复任务");
            progress = Progress.empty().gate(progress.pauseReason(), progress.retryAt());
        }
        Input previous = input(task);
        long scheduled = change.intervalMinutes() == previous.intervalMinutes()
                        && java.util.Objects.equals(change.cron(), previous.cron())
                        && !reset
                ? task.nextAt()
                : next(change);
        var saved = new Stored(
                task.id(),
                crypto.encrypt(JSON.writeValueAsString(change)),
                reset ? null : task.cursor(),
                progress.pauseReason() == null ? scheduled : 0,
                task.history(),
                reset ? 1 : task.nextPage(),
                0,
                false,
                progress);
        save(saved);
        return view(saved);
    }

    public synchronized View pause(String id, boolean paused) throws IOException {
        var task = editable(id);
        var progress = task.progress();
        if (paused && progress.pauseReason() != null) return view(task);
        var updated = task.state(progress.gate(paused ? "已手动暂停" : null, progress.retryAt()))
                .scheduled(paused ? 0 : next(input(task)));
        save(updated);
        return view(updated);
    }

    public synchronized void cancelQueued(String id) throws IOException {
        var task = require(id);
        if (!queued.containsKey(id)) throw new IllegalStateException("任务已领取或未排队");
        var progress = task.progress();
        if (progress.backfillRequested()) {
            var b = progress.backfill();
            task = task.state(progress.manual(new Backfill(b.range(), b.cursor(), b.page(), 0), false));
        } else {
            task = task.scheduled(next(input(task)));
        }
        save(task.execution(task.cursor(), task.nextPage(), 0, false));
        queued.remove(id);
        dispatch();
    }

    public synchronized void backfill(String id, Range range) throws IOException {
        var task = editable(id);
        checkReady(task);
        if (input(task).incremental() == null) throw new IllegalArgumentException("请先配置按时间范围拉取");
        var bounds = normalizedRange(range);
        var previous = task.progress().backfill();
        if (previous != null && !previous.range().equals(bounds))
            throw new IllegalArgumentException("存在未完成的补拉，请继续原范围或清除原补拉记录");
        var work = previous == null ? new Backfill(bounds, null, 1, 0) : previous;
        submit(task.state(task.progress().manual(work, true)));
        dispatch();
    }

    public synchronized void discardBackfill(String id) throws IOException {
        var task = editable(id);
        if ("提交待核实".equals(task.progress().pauseReason())) throw new IllegalArgumentException("请先核实目标提交");
        save(task.state(task.progress().manual(null, false)));
    }

    public synchronized void delete(String id) throws IOException {
        editable(id);
        Files.delete(directory.resolve(id + ".json"));
        tasks.remove(id);
    }

    private Stored require(String id) {
        var task = tasks.get(id);
        if (task == null) throw new IllegalArgumentException("任务不存在");
        return task;
    }

    private String protectCursor(String cursor) {
        return cursor == null ? null : crypto.encrypt(":" + cursor);
    }

    private static long next(Input input) {
        if (input == null) return 0;
        if (input.cron() != null) {
            return JdbcBatchSchedule.next(input.cron(), System.currentTimeMillis());
        }
        return next(input.intervalMinutes());
    }

    private static long next(int minutes) {
        return minutes == 0 ? 0 : System.currentTimeMillis() + TimeUnit.MINUTES.toMillis(minutes);
    }

    private int queuePosition(String id) {
        int position = 0;
        for (var queuedId : queued.keySet()) {
            position++;
            if (queuedId.equals(id)) return position;
        }
        return 0;
    }

    private boolean busy(String id) {
        return queued.containsKey(id) || active.containsKey(id);
    }

    public synchronized PoolStatus poolStatus() {
        return new PoolStatus(limits, active.size(), queued.size(), MAX_QUEUE);
    }

    private static Limits validateLimits(Limits settings) {
        if (settings == null
                || settings.poolSize() < 1
                || settings.poolSize() > MAX_POOL
                || settings.maxConcurrent() < 1
                || settings.maxConcurrent() > settings.poolSize())
            throw new IllegalArgumentException("运行池大小须为 1 至 8，并发上限不能超过运行池大小");
        return settings;
    }

    public synchronized PoolStatus updateLimits(Limits requested) throws IOException {
        if (closed) throw new IllegalStateException("API 拉取运行池已关闭");
        validateLimits(requested);
        persist(directory.resolve("settings.json"), requested);
        if (requested.poolSize() > limits.poolSize()) {
            workers.setMaximumPoolSize(requested.poolSize());
            workers.setCorePoolSize(requested.poolSize());
        } else {
            workers.setCorePoolSize(requested.poolSize());
            workers.setMaximumPoolSize(requested.poolSize());
        }
        limits = requested;
        dispatch();
        return poolStatus();
    }

    private long dueAt(Stored task, long now) {
        var progress = task.progress();
        if (busy(task.id()) || task.writePending() || progress.pauseReason() != null || progress.retryAt() > now)
            return 0;
        if (progress.backfill() != null
                && progress.backfill().readyAt() > 0
                && progress.backfill().readyAt() <= now)
            return progress.backfill().readyAt();
        return task.nextAt() > 0 && task.nextAt() <= now ? task.nextAt() : 0;
    }

    private synchronized void schedule() {
        if (closed) return;
        long now = System.currentTimeMillis();
        var due = tasks.values().stream()
                .filter(task -> dueAt(task, now) > 0)
                .sorted(java.util.Comparator.comparingLong((Stored task) -> dueAt(task, now))
                        .thenComparing(Stored::id))
                .toList();
        for (var task : due) {
            if (queued.size() == MAX_QUEUE) break;
            try {
                var backfill = task.progress().backfill();
                if (backfill != null && backfill.readyAt() > 0 && backfill.readyAt() <= now)
                    task = task.state(task.progress().manual(backfill, true));
                submit(task);
            } catch (IOException e) {
                org.slf4j.LoggerFactory.getLogger(ApiPullService.class).warn("Cannot queue due API pull {}", task.id());
                break;
            }
        }
        dispatch();
    }

    private void checkReady(Stored task) {
        if (closed) throw new IllegalStateException("API 拉取运行池已关闭");
        if (queued.size() >= MAX_QUEUE) throw new IllegalStateException("API 拉取队列已满");
        if (task.writePending()) throw new IllegalStateException("当前存在未确认写入，请核对存储与目标库");
        if (task.progress().pauseReason() != null
                && !"已手动暂停".equals(task.progress().pauseReason())) throw new IllegalStateException("请先恢复已暂停任务");
        if (task.progress().retryAt() > System.currentTimeMillis()) throw new IllegalStateException("接口处于限流等待期");
    }

    public synchronized void start(String id) throws IOException {
        var task = require(id);
        if (busy(id)) return;
        checkReady(task);
        submit(task.state(task.progress().manual(task.progress().backfill(), false)));
        dispatch();
    }

    private void submit(Stored task) throws IOException {
        lastRequestOrder = Math.max(System.currentTimeMillis(), lastRequestOrder + 1);
        var requested = task.execution(task.cursor(), task.nextPage(), lastRequestOrder, false);
        save(requested);
        enqueue(requested);
    }

    private void enqueue(Stored task) {
        // Keep the queue available when a configured target was removed. The worker records the error.
        DataSourceConfig target = null;
        try {
            target = store.findDataSource(input(task).target().sourceId());
        } catch (IOException | RuntimeException ignored) {
        }
        queued.put(task.id(), new Queued(task, target));
    }

    private void dispatch() {
        while (!closed && active.size() < limits.maxConcurrent() && !queued.isEmpty()) {
            var first = queued.entrySet().iterator().next();
            String id = first.getKey();
            var job = first.getValue();
            if (active.values().stream()
                    .anyMatch(running -> TaskRunnerService.sameEndpoint(running.target(), job.target()))) return;
            active.put(id, job);
            try {
                workers.execute(() -> run(job.task()));
                queued.remove(id);
            } catch (java.util.concurrent.RejectedExecutionException rejected) {
                active.remove(id);
                return;
            }
        }
    }

    private static Range normalWindow(Incremental config, Progress progress) {
        if (progress.normalWindow() != null) return progress.normalWindow();
        var initial = instant(config.initialFrom());
        var start = progress.watermark() == null
                ? initial
                : instant(progress.watermark()).minus(Duration.ofMinutes(config.lookbackMinutes()));
        var now = Instant.now().truncatedTo(java.time.temporal.ChronoUnit.SECONDS);
        if (progress.watermark() != null && !now.isAfter(instant(progress.watermark()))) return null;
        if (start.isBefore(initial)) start = initial;
        return start.isBefore(now) ? new Range(start.toString(), now.toString()) : null;
    }

    private String restoreCursor(String value) {
        var cursor = crypto.decrypt(value);
        return cursor != null && cursor.startsWith(":") ? cursor.substring(1) : cursor;
    }

    private Stored position(Stored task, boolean manual, Range range, String cursor, int page, boolean pending) {
        if (manual)
            return task.state(task.progress().manual(new Backfill(range, protectCursor(cursor), page, 0), true))
                    .execution(task.cursor(), task.nextPage(), task.requestedAt(), pending);
        return task.execution(protectCursor(cursor), page, task.requestedAt(), pending);
    }

    private void run(Stored initial) {
        boolean manual = initial.progress().backfillRequested();
        var snapshot = initial;
        Range range = null;
        long deadline = System.nanoTime() + RUN_TIMEOUT.toNanos();
        int pages = 0;
        long written = 0;
        String status = "COMPLETED";
        String message = null;
        Input config = null;
        boolean complete = false;
        var drift = new java.util.LinkedHashSet<String>();
        try {
            config = input(initial);
            var incremental = config.incremental();
            if (manual) range = initial.progress().backfill().range();
            else if (incremental != null) {
                range = normalWindow(incremental, initial.progress());
                if (range == null) {
                    complete = true;
                    return;
                }
                snapshot = snapshot.state(
                        snapshot.progress().normal(snapshot.progress().watermark(), range));
                save(snapshot);
            }
            String cursor =
                    restoreCursor(manual ? snapshot.progress().backfill().cursor() : snapshot.cursor());
            int pageNumber = Math.max(1, manual ? snapshot.progress().backfill().page() : snapshot.nextPage());
            var source = config.source();
            var dest = config.target();
            var auth = authorization(source);
            checkDeadline(deadline);
            DataSourceConfig ds;
            TaskRunnerService.RepairLease lease;
            synchronized (runner) {
                ds = target(dest);
                lease = runner.reserveRepair(null, ds);
            }
            try (lease;
                    var conn = connectBounded(ds)) {
                var dialect = dialect(ds);
                boolean star = "starrocks".equals(ds.type);
                verifyTarget(conn, dest, ds, dialect);
                if (incremental != null) verifyVersionColumn(conn, dest, dialect, timeColumn(config));
                if (!star) conn.setAutoCommit(false);
                var seen = new HashSet<String>();
                if (cursor != null) seen.add(cursor);
                boolean numbered = "PAGE".equals(source.pagination());
                boolean offsetPaged = "OFFSET".equals(source.pagination());
                for (int count = 1; count <= MAX_PAGES; count++) {
                    checkDeadline(deadline);
                    var response = page(source, auth, pageNumber, cursor, incremental, range);
                    if (response.rows().isEmpty() && response.cursor() == null) {
                        complete = true;
                        break;
                    }
                    if (response.cursor() != null && !seen.add(response.cursor()))
                        throw new IllegalStateException("接口返回了重复游标");
                    observeSchema(config, response.rows(), drift);
                    if (range != null) validateWindow(incremental, range, response.rows());
                    checkDeadline(deadline);
                    int nextPage = numbered
                            ? Math.incrementExact(pageNumber)
                            : offsetPaged
                                    ? Math.addExact(pageNumber, response.rows().size())
                                    : pageNumber;
                    String nextCursor = response.cursor() != null ? response.cursor() : cursor;
                    if (!response.rows().isEmpty()) {
                        save(position(snapshot, manual, range, cursor, pageNumber, true));
                        writePage(
                                conn,
                                dest,
                                dialect,
                                star,
                                response.rows(),
                                incremental == null ? null : timeColumn(config));
                        written += response.rows().size();
                    }
                    pages++;
                    var confirmed = position(snapshot, manual, range, nextCursor, nextPage, false);
                    try {
                        save(confirmed);
                    } catch (IOException e) {
                        if (!response.rows().isEmpty()) throw new CommitUnconfirmed(e);
                        throw e;
                    }
                    snapshot = confirmed;
                    pageNumber = nextPage;
                    cursor = nextCursor;
                    if ("SINGLE".equals(source.pagination())
                            || "CURSOR".equals(source.pagination()) && response.cursor() == null) {
                        complete = true;
                        break;
                    }
                    if (count == MAX_PAGES) {
                        status = "LIMIT";
                        message = "本次达到 20 页上限";
                    }
                }
            }
        } catch (Exception e) {
            complete = false;
            status = e instanceof CommitUnconfirmed ? "UNCONFIRMED" : "FAILED";
            message = runFailure(e);
            if (e instanceof CommitUnconfirmed) {
                snapshot = snapshot.state(snapshot.progress().gate("提交待核实", 0));
            } else if (e instanceof TokenRequestRejected) {
                status = "AUTH_FAILED";
                snapshot = snapshot.state(snapshot.progress().gate("令牌端点拒绝请求，请核对 OAuth 客户端配置", 0));
            } else if (e instanceof UpstreamStatus upstream) {
                if (upstream.code == 429) {
                    status = "RATE_LIMITED";
                    snapshot = snapshot.state(snapshot.progress().gate(null, upstream.retryAt));
                } else if (upstream.code == 401 || upstream.code == 403) {
                    status = "AUTH_FAILED";
                    snapshot = snapshot.state(snapshot.progress().gate("认证失败，请更新凭据并恢复", 0));
                }
            }
            if (e instanceof InterruptedException) Thread.currentThread().interrupt();
        } finally {
            synchronized (this) {
                var progress = snapshot.progress();
                long nextAt = manual ? initial.nextAt() : next(config);
                if (manual) {
                    var work = progress.backfill();
                    if (complete) progress = progress.manual(null, false);
                    else if (work != null) {
                        long retry = "RATE_LIMITED".equals(status)
                                ? progress.retryAt()
                                : "LIMIT".equals(status) ? System.currentTimeMillis() : 0;
                        progress =
                                progress.manual(new Backfill(work.range(), work.cursor(), work.page(), retry), false);
                    }
                } else if (complete) {
                    if (range != null) {
                        progress = progress.normal(range.to(), null);
                        snapshot = snapshot.execution(null, 1, 0, false);
                    } else if (config != null
                            && ("PAGE".equals(config.source().pagination())
                                    || "OFFSET".equals(config.source().pagination()))) {
                        snapshot = snapshot.execution(snapshot.cursor(), 1, 0, false);
                    }
                }
                if (progress.pauseReason() != null) nextAt = 0;
                if ("RATE_LIMITED".equals(status) && !manual && nextAt > 0)
                    nextAt = Math.max(nextAt, progress.retryAt());
                var history = new ArrayList<Run>();
                history.add(new Run(
                        System.currentTimeMillis(),
                        status,
                        pages,
                        written,
                        message,
                        manual ? "BACKFILL" : range != null ? "INCREMENTAL" : "REGULAR",
                        range,
                        List.copyOf(drift)));
                history.addAll(initial.history().stream().limit(19).toList());
                try {
                    save(new Stored(
                            initial.id(),
                            initial.configuration(),
                            snapshot.cursor(),
                            nextAt,
                            history,
                            snapshot.nextPage(),
                            0,
                            false,
                            progress));
                } catch (IOException e) {
                    org.slf4j.LoggerFactory.getLogger(ApiPullService.class)
                            .warn("API pull history not saved for {}", initial.id());
                }
                active.remove(initial.id());
                dispatch();
            }
        }
    }

    static void validateWindow(Incremental mode, Range bounds, List<JsonNode> rows) {
        var from = instant(bounds.from());
        var to = instant(bounds.to());
        for (var row : rows) {
            var v = row.at(mode.timePath());
            var value = instant(v.isTextual() ? v.textValue() : null);
            if (value.isBefore(from) || !value.isBefore(to))
                throw new IllegalArgumentException("响应包含时间窗口之外的数据，请核对上游起止过滤规则");
            if (value.getNano() % 1000 != 0) throw new IllegalArgumentException("增量时间精度不能超过微秒");
        }
    }

    private static void observeSchema(Input config, List<JsonNode> rows, Set<String> warnings) {
        var known = new HashSet<String>();
        if (config.knownFields() != null) known.addAll(config.knownFields());
        config.target().fields().forEach(field -> known.add(field.path()));
        for (var row : rows) {
            if (warnings.size() >= 24) return;
            row.fieldNames().forEachRemaining(field -> {
                var path = "/" + field.replace("~", "~0").replace("/", "~1");
                if (warnings.size() < 24
                        && !known.contains(path)
                        && known.stream().noneMatch(k -> k.startsWith(path + "/")))
                    warnings.add("新增字段 " + path.substring(0, Math.min(path.length(), 100)) + "，可检查映射和目标结构");
            });
            for (var field : config.target().fields()) {
                if (warnings.size() >= 24) break;
                var value = row.at(field.path());
                if (value.isMissingNode()) warnings.add("映射字段缺失 " + field.column());
                else if ("TEXT".equals(field.kind()) && !value.isTextual() && !value.isNull())
                    warnings.add("字段 " + field.column() + " 返回非文本值，已按文本处理");
                else
                    try {
                        bindValue(value, field, config.target().keys().contains(field.column()));
                    } catch (RuntimeException e) {
                        warnings.add("字段类型或空值与映射不符 " + field.column());
                    }
            }
        }
    }

    private static String runFailure(Exception error) {
        if (error instanceof CommitUnconfirmed) return "目标提交结果待核实，已保留上一确认位置并暂停定时执行";
        if (error instanceof RunTimeout) return "本次拉取达到执行期限，下次从上一确认位置继续";
        if (error instanceof IllegalArgumentException || error instanceof IllegalStateException)
            return error.getMessage();
        if (error instanceof SQLException) return "目标库校验或写入失败，请核对目标状态";
        return "请求、响应解析或进度保存失败";
    }

    private static final class RunTimeout extends IOException {}

    private static void checkDeadline(long deadline) throws IOException, InterruptedException {
        if (Thread.currentThread().isInterrupted()) throw new InterruptedException();
        if (System.nanoTime() >= deadline) throw new RunTimeout();
    }

    private static java.sql.Connection connectBounded(DataSourceConfig ds) throws SQLException {
        boolean postgres = Set.of("postgres", "postgresql", "kingbase").contains(ds.type);
        var properties = ds.jdbcParameters == null
                ? new LinkedHashMap<String, String>()
                : new LinkedHashMap<>(ds.jdbcParameters);
        properties
                .keySet()
                .removeIf(name -> name.equalsIgnoreCase("connectTimeout")
                        || name.equalsIgnoreCase("socketTimeout")
                        || name.equalsIgnoreCase("loginTimeout"));
        if ("sqlserver".equals(ds.type)) properties.put("loginTimeout", "5");
        else properties.put("connectTimeout", postgres ? "5" : "5000");
        properties.put("socketTimeout", postgres ? "20" : "20000");
        // 复制临时副本构造连接串，严禁就地修改 PlatformStore 内存中的共享 DataSourceConfig 对象
        DataSourceConfig copy = new DataSourceConfig();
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
        copy.jdbcParameters = properties;
        copy.username = ds.username;
        copy.password = ds.password;
        copy.description = ds.description;
        copy.updatedAt = ds.updatedAt;
        return DriverManager.getConnection(DiagnosticService.buildJdbcUrl(copy), copy.username, copy.password);
    }

    private static final class CommitUnconfirmed extends SQLException {
        CommitUnconfirmed(Exception cause) {
            super("Target commit is unconfirmed", cause);
        }
    }

    private static void verifyTarget(java.sql.Connection conn, Target t, DataSourceConfig ds, JdbcDialect dialect)
            throws SQLException {
        boolean mysql = "mysql".equals(ds.type);
        boolean star = "starrocks".equals(ds.type);
        if (star || mysql) {
            try (var query = conn.createStatement()) {
                query.setQueryTimeout(15);
                if (star) {
                    query.execute("SET enable_insert_strict=true");
                } else {
                    query.execute(
                            "SET SESSION sql_mode=CONCAT_WS(',', NULLIF(@@SESSION.sql_mode,''), 'STRICT_ALL_TABLES')");
                    try (var rows = query.executeQuery("SHOW CREATE TABLE " + dialect.qualifyTable(table(t)))) {
                        if (!rows.next() || !rows.getString(2).matches("(?is).*\\bENGINE=InnoDB\\b.*"))
                            throw new IllegalArgumentException("MySQL 目标必须使用 InnoDB");
                    }
                }
            }
        }
        if (!JdbcTargetWrites.primaryKeys(conn, ds.type, table(t)).equals(t.keys()))
            throw new IllegalArgumentException("实际目标主键与任务配置不一致");
        if (mysql || dialect instanceof JdbcDialect.SqlServerDialect) verifyBinaryTextKeys(conn, t);
        if (mysql) JdbcTargetWrites.requireNoSecondaryUniqueKeys(conn, table(t));
        verifyMappedColumns(conn, t, dialect, star);
    }

    private static void verifyMappedColumns(java.sql.Connection conn, Target target, JdbcDialect dialect, boolean all)
            throws SQLException {
        try (var query = conn.createStatement()) {
            query.setQueryTimeout(15);
            try (var rows = query.executeQuery("SELECT * FROM " + dialect.qualifyTable(table(target)) + " WHERE 1=0")) {
                var metadata = rows.getMetaData();
                if (all && metadata.getColumnCount() != target.fields().size())
                    throw new IllegalArgumentException("StarRocks 写入须映射全部目标列");
                var columns = new LinkedHashMap<String, Integer>();
                for (int i = 1; i <= metadata.getColumnCount(); i++) columns.put(metadata.getColumnName(i), i);
                for (var field : target.fields()) {
                    Integer index = columns.get(field.column());
                    if (index == null
                            || metadata.isAutoIncrement(index)
                            || !compatibleField(field.kind(), metadata.getColumnType(index), metadata.getScale(index)))
                        throw new IllegalArgumentException("目标列不存在、为自增列或与映射类型不兼容：" + field.column());
                }
            }
        }
    }

    static boolean compatibleField(String kind, int type, int scale) {
        return switch (kind) {
            case "TEXT", "JSON" -> Set.of(
                            java.sql.Types.CHAR,
                            java.sql.Types.VARCHAR,
                            java.sql.Types.LONGVARCHAR,
                            java.sql.Types.NCHAR,
                            java.sql.Types.NVARCHAR,
                            java.sql.Types.LONGNVARCHAR,
                            java.sql.Types.CLOB,
                            java.sql.Types.NCLOB)
                    .contains(type);
            case "BIGINT" -> Set.of(
                                    java.sql.Types.BIGINT,
                                    java.sql.Types.INTEGER,
                                    java.sql.Types.SMALLINT,
                                    java.sql.Types.TINYINT)
                            .contains(type)
                    || (type == java.sql.Types.NUMERIC || type == java.sql.Types.DECIMAL) && scale == 0;
            case "DECIMAL" -> type == java.sql.Types.DECIMAL || type == java.sql.Types.NUMERIC;
            case "BOOLEAN" -> type == java.sql.Types.BIT || type == java.sql.Types.BOOLEAN;
            case "DATE" -> type == java.sql.Types.DATE;
            case "DATETIME" -> type == java.sql.Types.TIMESTAMP;
            default -> false;
        };
    }

    private static void verifyBinaryTextKeys(java.sql.Connection conn, Target target) throws SQLException {
        var textKeys = target.fields().stream()
                .filter(field -> "TEXT".equals(field.kind()) && target.keys().contains(field.column()))
                .map(Field::column)
                .collect(Collectors.toSet());
        if (textKeys.isEmpty()) return;
        try (var query = conn.prepareStatement("SELECT COLUMN_NAME,COLLATION_NAME FROM information_schema.COLUMNS"
                + " WHERE TABLE_SCHEMA=? AND TABLE_NAME=?")) {
            query.setQueryTimeout(15);
            query.setString(1, target.namespace());
            query.setString(2, target.table());
            try (var rows = query.executeQuery()) {
                while (rows.next()) {
                    String collation = rows.getString(2);
                    if (collation != null && collation.toLowerCase(Locale.ROOT).matches(".*_bin2?")) {
                        textKeys.remove(rows.getString(1));
                    }
                }
            }
        }
        if (!textKeys.isEmpty()) throw new IllegalArgumentException("目标表文本主键必须使用区分大小写的二进制排序规则");
    }

    private static void writePage(
            java.sql.Connection conn,
            Target t,
            JdbcDialect dialect,
            boolean star,
            List<JsonNode> rows,
            String timeColumn)
            throws SQLException {
        var layout = schema(t);
        var records = new ArrayList<List<Object>>(rows.size());
        for (var row : rows) {
            var values = new ArrayList<Object>();
            for (Field f : t.fields()) {
                var v = row.at(f.path());
                try {
                    values.add(bindValue(v, f, t.keys().contains(f.column())));
                } catch (RuntimeException e) {
                    throw new IllegalArgumentException("字段缺失或类型不匹配：" + f.column());
                }
            }
            records.add(values);
        }
        String sql = timeColumn == null
                ? JdbcTargetWrites.upsert(dialect, table(t), layout)
                : versionedUpsert(t, dialect, layout, timeColumn);
        if (star) {
            String columns = t.fields().stream()
                    .map(f -> dialect.quoteIdentifier(f.column()))
                    .collect(Collectors.joining(","));
            String row = "("
                    + String.join(",", java.util.Collections.nCopies(t.fields().size(), "?")) + ")";
            sql = "INSERT INTO " + dialect.qualifyTable(table(t)) + " (" + columns + ") VALUES "
                    + String.join(",", java.util.Collections.nCopies(rows.size(), row));
        }
        // Some DM8 drivers return no per-command counts for a multi-row MERGE JDBC batch.
        boolean perRow = dialect instanceof JdbcDialect.DamengDialect;
        boolean commitAttempted = false;
        try (var statement = conn.prepareStatement(sql)) {
            statement.setQueryTimeout(60);
            int parameter = 1;
            for (var row : records) {
                for (var value : row) {
                    if (dialect instanceof JdbcDialect.DamengDialect
                            && value instanceof java.time.LocalDateTime timestamp)
                        statement.setTimestamp(parameter++, java.sql.Timestamp.valueOf(timestamp));
                    else if (dialect instanceof JdbcDialect.DamengDialect && value instanceof java.time.LocalDate date)
                        statement.setDate(parameter++, java.sql.Date.valueOf(date));
                    else statement.setObject(parameter++, value);
                }
                if (!star) {
                    if (perRow) statement.executeUpdate();
                    else statement.addBatch();
                    parameter = 1;
                }
            }
            if (star) {
                commitAttempted = true;
                if (statement.executeUpdate() != records.size())
                    throw new SQLException("StarRocks write not confirmed");
                if (statement.getWarnings() != null) {
                    LOG.warn(
                            "StarRocks write returned SQLWarning for {}.{}: {}",
                            t.namespace(),
                            t.table(),
                            statement.getWarnings().getMessage());
                }
            } else {
                if (!perRow) {
                    var counts = statement.executeBatch();
                    if (counts.length != records.size()
                            || java.util.Arrays.stream(counts).anyMatch(count -> count == Statement.EXECUTE_FAILED))
                        throw new SQLException("Incomplete JDBC batch");
                }
                commitAttempted = true;
                conn.commit();
            }
        } catch (SQLException e) {
            if (!star)
                try {
                    conn.rollback();
                } catch (SQLException failed) {
                    e.addSuppressed(failed);
                    throw new CommitUnconfirmed(e);
                }
            if (commitAttempted) throw new CommitUnconfirmed(e);
            throw e;
        }
    }

    private static void verifyVersionColumn(java.sql.Connection conn, Target target, JdbcDialect dialect, String column)
            throws SQLException {
        if (dialect instanceof JdbcDialect.DamengDialect) {
            try (var query = conn.prepareStatement("SELECT DATA_TYPE,DATA_SCALE,NULLABLE FROM ALL_TAB_COLUMNS"
                    + " WHERE OWNER=? AND TABLE_NAME=? AND COLUMN_NAME=?")) {
                query.setQueryTimeout(15);
                query.setString(1, target.namespace());
                query.setString(2, target.table());
                query.setString(3, column);
                try (var result = query.executeQuery()) {
                    if (!result.next()
                            || !result.getString(1).matches("(?i)TIMESTAMP(?:\\(\\d+\\))?")
                            || result.getInt(2) < 6
                            || !"N".equalsIgnoreCase(result.getString(3)))
                        throw new IllegalArgumentException("目标时间列必须是不可空的 TIMESTAMP(6)");
                }
            }
            return;
        }
        try (var query =
                conn.prepareStatement("SELECT DATA_TYPE,DATETIME_PRECISION,IS_NULLABLE FROM INFORMATION_SCHEMA.COLUMNS"
                        + " WHERE TABLE_SCHEMA=? AND TABLE_NAME=? AND COLUMN_NAME=?")) {
            query.setQueryTimeout(15);
            query.setString(1, target.namespace());
            query.setString(2, target.table());
            query.setString(3, column);
            try (var result = query.executeQuery()) {
                String type = dialect instanceof JdbcDialect.PostgresDialect
                        ? "timestamp without time zone"
                        : dialect instanceof JdbcDialect.SqlServerDialect ? "datetime2" : "datetime";
                if (!result.next()
                        || !type.equalsIgnoreCase(result.getString(1))
                        || result.getInt(2) < 6
                        || !"NO".equalsIgnoreCase(result.getString(3)))
                    throw new IllegalArgumentException("目标时间列必须是不可空的 DATETIME(6) / TIMESTAMP(6)");
            }
        }
    }

    static String versionedUpsert(Target target, JdbcDialect dialect, Schema layout, String timeColumn) {
        var time = dialect.quoteIdentifier(timeColumn);
        var sql = JdbcTargetWrites.upsert(dialect, table(target), layout);
        if (dialect instanceof JdbcDialect.DamengDialect)
            return sql.replace(
                    " WHEN NOT MATCHED THEN", " WHERE s." + time + " > t." + time + " WHEN NOT MATCHED THEN");
        if (dialect instanceof JdbcDialect.SqlServerDialect)
            return sql.replace(
                    " WHEN MATCHED THEN UPDATE SET ",
                    " WHEN MATCHED AND s." + time + " > t." + time + " THEN UPDATE SET ");
        if (dialect instanceof JdbcDialect.PostgresDialect) {
            return sql + " WHERE EXCLUDED." + time + " > " + dialect.quoteIdentifier(target.table()) + "." + time;
        }
        int update = sql.indexOf(" ON DUPLICATE KEY UPDATE ");
        var columns = new ArrayList<>(layout.getColumnNames().stream()
                .filter(column -> !target.keys().contains(column) && !column.equals(timeColumn))
                .toList());
        columns.add(timeColumn);
        return sql.substring(0, update) + " ON DUPLICATE KEY UPDATE "
                + columns.stream()
                        .map(dialect::quoteIdentifier)
                        .map(column -> column + " = IF(VALUES(" + time + ") > " + time + ", VALUES(" + column + "), "
                                + column + ")")
                        .collect(Collectors.joining(", "));
    }

    static Object bindValue(JsonNode v, Field f, boolean key) {
        if (v.isMissingNode() || v.isNull()) {
            if (key || !f.nullable()) throw new IllegalArgumentException();
            return null;
        }
        return switch (f.kind()) {
            case "BIGINT" -> {
                if (!v.isIntegralNumber() || !v.canConvertToLong()) throw new IllegalArgumentException();
                yield v.longValue();
            }
            case "DECIMAL" -> {
                if (!v.isNumber()) throw new IllegalArgumentException();
                var n = v.decimalValue().setScale(10, java.math.RoundingMode.UNNECESSARY);
                if (n.precision() > 38) throw new IllegalArgumentException();
                yield n;
            }
            case "BOOLEAN" -> {
                if (!v.isBoolean()) throw new IllegalArgumentException();
                yield v.booleanValue();
            }
            case "DATE" -> java.time.LocalDate.parse(v.asText());
            case "DATETIME" -> dateTime(v.asText());
            case "JSON" -> {
                if (!v.isContainerNode()) throw new IllegalArgumentException();
                yield v.toString();
            }
            default -> {
                if (key && !v.isTextual()) throw new IllegalArgumentException();
                String value = v.isTextual() ? v.textValue() : v.toString();
                if (key && (value.isBlank() || value.length() > 128 || !value.equals(value.stripTrailing())))
                    throw new IllegalArgumentException();
                yield value;
            }
        };
    }

    private static java.time.LocalDateTime dateTime(String text) {
        String iso = text.replace(' ', 'T');
        try {
            return OffsetDateTime.parse(iso)
                    .withOffsetSameInstant(java.time.ZoneOffset.UTC)
                    .toLocalDateTime();
        } catch (java.time.DateTimeException ignored) {
            return java.time.LocalDateTime.parse(iso);
        }
    }

    @Override
    public void close() {
        synchronized (this) {
            closed = true;
            queued.clear();
            scheduler.shutdownNow();
            workers.shutdownNow();
        }
        try {
            workers.awaitTermination(5, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
