package com.dm8.cdc.platform.service;

import com.dm8.cdc.platform.store.PlatformStore;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 主动告警通知中心：支持纯内网通用 Webhook、钉钉、企业微信、飞书机器人通道，
 * 带按告警键静默去重、定时巡检（退避自愈失败、对账差异、TiDB 跨库异常/差异）及发送历史持久化。
 */
public final class AlertCenterService implements AutoCloseable {
    private static final Logger LOG = LoggerFactory.getLogger(AlertCenterService.class);
    private static final String MASK = "******";
    private static final int MAX_HISTORY = 200;
    private static final Set<String> ALLOWED_TYPES = Set.of("WEBHOOK", "DINGTALK", "WECOM", "FEISHU");
    private static final DateTimeFormatter FMT =
            DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss").withZone(ZoneId.of("Asia/Shanghai"));

    public record Channel(String id, String name, String type, String url, String secret, boolean enabled) {}

    public record Config(
            boolean enabled,
            int silenceMinutes,
            int notifyOnAutoHealAttempt,
            boolean notifyOnParityDiff,
            boolean notifyOnDlqIncident,
            boolean notifyOnTiDbMirrorDrift,
            List<Channel> channels) {
        public static Config defaults() {
            return new Config(false, 15, 3, true, true, true, List.of());
        }
    }

    public record EventRecord(
            String id,
            long timestamp,
            String severity,
            String category,
            String target,
            String title,
            String message,
            String channelName,
            boolean delivered,
            int httpStatus,
            String error) {}

    public record TestRequest(String channelId, Channel channel) {}

    private record Persisted(Config config, List<EventRecord> history) {}

    private final Path file;
    private final PlatformStore store;
    private final TaskRunnerService tasks;
    private final QualityCenter quality;
    private final TiDbMirrorService mirror;
    private final ObjectMapper mapper;
    private final HttpClient http;
    private final ScheduledExecutorService scheduler;
    private final Map<String, Long> silencedUntil = new ConcurrentHashMap<>();

    private Config config;
    private final List<EventRecord> history = new ArrayList<>();
    private volatile boolean closed;

    public AlertCenterService(
            Path dataDir,
            PlatformStore store,
            TaskRunnerService tasks,
            QualityCenter quality,
            TiDbMirrorService mirror)
            throws IOException {
        this.file = dataDir.resolve("alerts.json");
        this.store = store;
        this.tasks = tasks;
        this.quality = quality;
        this.mirror = mirror;
        this.mapper = new ObjectMapper().configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);
        this.http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
        this.scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "dsp-alert-center");
            t.setDaemon(true);
            return t;
        });
        Files.createDirectories(dataDir);
        load();
    }

    private synchronized void load() throws IOException {
        if (!Files.exists(file)) {
            this.config = Config.defaults();
            return;
        }
        try {
            Persisted p = mapper.readValue(file.toFile(), Persisted.class);
            this.config = p.config() != null ? p.config() : Config.defaults();
            if (p.history() != null) {
                history.clear();
                history.addAll(p.history().subList(0, Math.min(MAX_HISTORY, p.history().size())));
            }
        } catch (Exception e) {
            LOG.warn("Failed to load alerts.json, falling back to defaults: {}", e.getMessage());
            this.config = Config.defaults();
        }
    }

    private synchronized void persist() {
        try {
            Path tmp = Files.createTempFile(file.getParent(), "alerts-", ".tmp");
            try {
                mapper.writerWithDefaultPrettyPrinter()
                        .writeValue(tmp.toFile(), new Persisted(config, List.copyOf(history)));
                try (var ch = FileChannel.open(tmp, StandardOpenOption.WRITE)) {
                    ch.force(true);
                }
                Files.move(tmp, file, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
            } finally {
                Files.deleteIfExists(tmp);
            }
        } catch (IOException e) {
            throw new UncheckedIOException("保存告警配置失败", e);
        }
    }

    public void start() {
        scheduler.scheduleWithFixedDelay(this::pollSignalsSafely, 30, 30, TimeUnit.SECONDS);
    }

    public synchronized Config configView() {
        List<Channel> masked = (config.channels() == null ? List.<Channel>of() : config.channels())
                .stream()
                .map(c -> new Channel(
                        c.id(),
                        c.name(),
                        c.type(),
                        c.url(),
                        c.secret() != null && !c.secret().isBlank() ? MASK : "",
                        c.enabled()))
                .toList();
        return new Config(
                config.enabled(),
                config.silenceMinutes(),
                config.notifyOnAutoHealAttempt(),
                config.notifyOnParityDiff(),
                config.notifyOnDlqIncident(),
                config.notifyOnTiDbMirrorDrift(),
                masked);
    }

    public synchronized Config updateConfig(Config in) {
        if (in == null) throw new IllegalArgumentException("缺少告警配置");
        if (in.silenceMinutes() < 1 || in.silenceMinutes() > 1440) {
            throw new IllegalArgumentException("告警静默窗口必须在 1–1440 分钟之间");
        }
        if (in.notifyOnAutoHealAttempt() < 1 || in.notifyOnAutoHealAttempt() > 100) {
            throw new IllegalArgumentException("退避自愈告警阈值必须在 1–100 次之间");
        }
        Map<String, String> existingSecrets = new LinkedHashMap<>();
        if (config.channels() != null) {
            for (Channel c : config.channels()) {
                if (c.id() != null && c.secret() != null) existingSecrets.put(c.id(), c.secret());
            }
        }
        List<Channel> cleaned = new ArrayList<>();
        List<Channel> rawChannels = in.channels() == null ? List.of() : in.channels();
        if (rawChannels.size() > 20) throw new IllegalArgumentException("最多配置 20 个告警通道");
        for (Channel c : rawChannels) {
            cleaned.add(validateAndNormalizeChannel(c, existingSecrets));
        }
        this.config = new Config(
                in.enabled(),
                in.silenceMinutes(),
                in.notifyOnAutoHealAttempt(),
                in.notifyOnParityDiff(),
                in.notifyOnDlqIncident(),
                in.notifyOnTiDbMirrorDrift(),
                List.copyOf(cleaned));
        persist();
        return configView();
    }

    private Channel validateAndNormalizeChannel(Channel c, Map<String, String> existingSecrets) {
        if (c == null) throw new IllegalArgumentException("通道配置不能为空");
        String name = c.name() == null ? "" : c.name().trim();
        if (name.isEmpty() || name.length() > 64) throw new IllegalArgumentException("通道名称长度须为 1–64 字符");
        String type = c.type() == null ? "WEBHOOK" : c.type().trim().toUpperCase(Locale.ROOT);
        if (!ALLOWED_TYPES.contains(type)) throw new IllegalArgumentException("不支持的告警通道类型: " + type);
        String url = c.url() == null ? "" : c.url().trim();
        URI uri;
        try {
            uri = URI.create(url);
        } catch (Exception e) {
            throw new IllegalArgumentException("无效的 Webhook URL: " + url);
        }
        String scheme = uri.getScheme() == null ? "" : uri.getScheme().toLowerCase(Locale.ROOT);
        if (!Set.of("http", "https").contains(scheme) || uri.getHost() == null || uri.getHost().isBlank()) {
            throw new IllegalArgumentException("Webhook URL 必须为合法的 http:// 或 https:// 地址");
        }
        String id = (c.id() == null || c.id().isBlank()) ? UUID.randomUUID().toString() : c.id().trim();
        String secret = c.secret() == null ? "" : c.secret().trim();
        if (MASK.equals(secret)) {
            secret = existingSecrets.getOrDefault(id, "");
        }
        return new Channel(id, name, type, url, secret, c.enabled());
    }

    public synchronized List<EventRecord> history() {
        return List.copyOf(history);
    }

    public Map<String, Object> testChannel(TestRequest req) {
        Channel target = null;
        synchronized (this) {
            if (req != null && req.channelId() != null && !req.channelId().isBlank() && config.channels() != null) {
                for (Channel c : config.channels()) {
                    if (req.channelId().equals(c.id())) {
                        target = c;
                        break;
                    }
                }
            }
            if (target == null && req != null && req.channel() != null) {
                Map<String, String> secrets = new LinkedHashMap<>();
                if (config.channels() != null) {
                    for (Channel c : config.channels()) {
                        if (c.id() != null && c.secret() != null) secrets.put(c.id(), c.secret());
                    }
                }
                target = validateAndNormalizeChannel(req.channel(), secrets);
            }
        }
        if (target == null) throw new IllegalArgumentException("请指定要测试的告警通道");
        EventRecord rec = deliverToChannel(
                target,
                "INFO",
                "TEST",
                "DataSyncPilot",
                "告警通道连通性测试",
                "这是一条来自 DataSyncPilot 同步平台的测试告警消息，收到此消息说明通知链路正常。");
        appendHistory(rec);
        return Map.of(
                "ok", rec.delivered(),
                "httpStatus", rec.httpStatus(),
                "error", Objects.toString(rec.error(), ""),
                "record", rec);
    }

    private void pollSignalsSafely() {
        if (closed) return;
        try {
            pollSignals();
        } catch (Throwable t) {
            LOG.debug("Alert center poll skipped: {}", t.getMessage());
        }
    }

    void pollSignals() {
        Config snap;
        synchronized (this) {
            snap = this.config;
        }
        if (snap == null || !snap.enabled() || snap.channels() == null) return;
        List<Channel> activeChannels = snap.channels().stream().filter(Channel::enabled).toList();
        if (activeChannels.isEmpty()) return;

        long now = System.currentTimeMillis();
        long silenceMs = snap.silenceMinutes() * 60_000L;

        // 1. CDC task failures / auto-heal backoff attempts
        if (store != null && tasks != null) {
            for (var task : store.listTasks()) {
                try {
                    Map<String, Object> rt = tasks.getRuntimeStatus(task.id);
                    String status = String.valueOf(rt.getOrDefault("status", ""));
                    int healAttempt = rt.get("autoHealAttempt") instanceof Number n ? n.intValue() : 0;
                    boolean healScheduled = Boolean.TRUE.equals(rt.get("autoHealScheduled"));
                    if ("FAILED".equalsIgnoreCase(status)
                            && (!healScheduled || healAttempt >= snap.notifyOnAutoHealAttempt())) {
                        String err = Objects.toString(rt.get("errorMessage"), "任务处于异常状态");
                        dispatchIfNotSilenced(
                                "cdc-fail:" + task.id,
                                now,
                                silenceMs,
                                activeChannels,
                                "CRITICAL",
                                "AUTO_HEAL",
                                task.name,
                                "实时同步任务异常 / 退避告警",
                                "任务 [" + task.name + "] 状态=" + status
                                        + (healScheduled ? ("，已退避重试 " + healAttempt + " 次") : "")
                                        + "，详情：" + err);
                    }
                    if (snap.notifyOnDlqIncident()) {
                        var page = tasks.incidentPage(task.id);
                        long unhandled = page.entries().stream()
                                .filter(e -> e.handling() == null)
                                .count();
                        if (unhandled > 0) {
                            dispatchIfNotSilenced(
                                    "dlq:" + task.id + ":" + unhandled,
                                    now,
                                    silenceMs,
                                    activeChannels,
                                    "WARN",
                                    "DLQ",
                                    task.name,
                                    "写入死信（DLQ）未处理告警",
                                    "任务 [" + task.name + "] 当前有 " + unhandled + " 条待处理死信记录，请及时核验或回放。");
                        }
                    }
                } catch (Exception ignored) {
                    // skip individual task check
                }
            }
        }

        // 2. Recent parity differences
        if (snap.notifyOnParityDiff() && store != null && quality != null) {
            for (var task : store.listTasks()) {
                try {
                    var reports = quality.reports(task.id);
                    if (!reports.isEmpty()) {
                        var latest = reports.get(0);
                        if (("DIFFERENCES".equalsIgnoreCase(latest.status())
                                        || "FAILED".equalsIgnoreCase(latest.status()))
                                && (now - latest.finishedAt()) <= 15 * 60_000L) {
                            dispatchIfNotSilenced(
                                    "parity:" + latest.id(),
                                    now,
                                    Math.max(silenceMs, 30 * 60_000L),
                                    activeChannels,
                                    "WARN",
                                    "PARITY_DIFF",
                                    task.name + " / " + latest.table(),
                                    "数据对账发现差异",
                                    "表 " + latest.table() + " 状态=" + latest.status()
                                            + "，缺失 " + latest.missing()
                                            + " / 多余 " + latest.extra()
                                            + " / 字段差异 " + latest.changed());
                        }
                    }
                } catch (Exception ignored) {
                    // skip
                }
            }
        }

        // 3. TiDB Mirror drift / error
        if (snap.notifyOnTiDbMirrorDrift() && mirror != null) {
            try {
                for (TiDbMirrorService.Job job : mirror.snapshotJobs()) {
                    String tbl = job.row != null ? job.row.table() + " -> " + job.row.target() : job.id;
                    if (job.error != null && !job.error.isBlank()) {
                        dispatchIfNotSilenced(
                                "tidb-err:" + job.id + ":" + job.error.hashCode(),
                                now,
                                silenceMs,
                                activeChannels,
                                "CRITICAL",
                                "TIDB_MIRROR",
                                tbl,
                                "TiDB 跨库镜像异常",
                                "任务 [" + tbl + "] 最近执行报错：" + job.error);
                    } else if (job.drift > 0 || job.missing > 0) {
                        dispatchIfNotSilenced(
                                "tidb-drift:" + job.id + ":" + job.drift + ":" + job.missing,
                                now,
                                silenceMs,
                                activeChannels,
                                "WARN",
                                "TIDB_MIRROR",
                                tbl,
                                "TiDB 跨库对账发现差异",
                                "任务 [" + tbl + "] 目标多余行=" + job.missing + "，最近对账缺行或值不同=" + job.drift);
                    }
                }
            } catch (Exception ignored) {
                // skip
            }
        }
    }

    private void dispatchIfNotSilenced(
            String dedupKey,
            long now,
            long silenceMs,
            List<Channel> channels,
            String severity,
            String category,
            String target,
            String title,
            String message) {
        Long until = silencedUntil.get(dedupKey);
        if (until != null && now < until) return;
        silencedUntil.put(dedupKey, now + silenceMs);
        for (Channel ch : channels) {
            EventRecord rec = deliverToChannel(ch, severity, category, target, title, message);
            appendHistory(rec);
        }
    }

    private synchronized void appendHistory(EventRecord rec) {
        history.add(0, rec);
        while (history.size() > MAX_HISTORY) {
            history.remove(history.size() - 1);
        }
        persist();
    }

    EventRecord deliverToChannel(
            Channel ch, String severity, String category, String target, String title, String message) {
        long now = System.currentTimeMillis();
        String id = UUID.randomUUID().toString();
        try {
            String targetUrl = ch.url();
            String body = buildPayload(ch.type(), severity, category, target, title, message, now);
            HttpRequest.Builder req = HttpRequest.newBuilder()
                    .timeout(Duration.ofSeconds(8))
                    .header("Content-Type", "application/json; charset=utf-8");

            if ("DINGTALK".equals(ch.type()) && ch.secret() != null && !ch.secret().isBlank()) {
                String stringToSign = now + "\n" + ch.secret();
                Mac mac = Mac.getInstance("HmacSHA256");
                mac.init(new SecretKeySpec(ch.secret().getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
                String sign = URLEncoder.encode(
                        Base64.getEncoder().encodeToString(mac.doFinal(stringToSign.getBytes(StandardCharsets.UTF_8))),
                        StandardCharsets.UTF_8);
                targetUrl += (targetUrl.contains("?") ? "&" : "?") + "timestamp=" + now + "&sign=" + sign;
            } else if ("WEBHOOK".equals(ch.type()) && ch.secret() != null && !ch.secret().isBlank()) {
                req.header("X-DSP-Secret", ch.secret());
            }

            req.uri(URI.create(targetUrl)).POST(HttpRequest.BodyPublishers.ofString(body, StandardCharsets.UTF_8));
            HttpResponse<String> resp = http.send(req.build(), HttpResponse.BodyHandlers.ofString());
            boolean ok = resp.statusCode() >= 200 && resp.statusCode() < 300;
            String err = ok ? "" : ("HTTP " + resp.statusCode() + ": " + truncate(resp.body(), 200));
            return new EventRecord(id, now, severity, category, target, title, message, ch.name(), ok, resp.statusCode(), err);
        } catch (Exception e) {
            return new EventRecord(
                    id, now, severity, category, target, title, message, ch.name(), false, 0, truncate(e.getMessage(), 200));
        }
    }

    String buildPayload(
            String type,
            String severity,
            String category,
            String target,
            String title,
            String message,
            long now)
            throws IOException {
        String timeStr = FMT.format(Instant.ofEpochMilli(now));
        String md = "### [" + severity + "] DataSyncPilot · " + title + "\n"
                + "- **对象**：" + target + "\n"
                + "- **分类**：" + category + "\n"
                + "- **时间**：" + timeStr + "\n"
                + "- **详情**：" + message;
        return switch (type) {
            case "DINGTALK" -> mapper.writeValueAsString(Map.of(
                    "msgtype", "markdown",
                    "markdown", Map.of("title", "[" + severity + "] " + title, "text", md)));
            case "WECOM" -> mapper.writeValueAsString(Map.of(
                    "msgtype", "markdown",
                    "markdown", Map.of("content", md)));
            case "FEISHU" -> mapper.writeValueAsString(Map.of(
                    "msgtype", "text",
                    "content", Map.of("text", "[" + severity + "] DataSyncPilot · " + title + "\n对象: " + target + "\n时间: " + timeStr + "\n详情: " + message)));
            default -> mapper.writeValueAsString(Map.of(
                    "platform", "DataSyncPilot",
                    "severity", severity,
                    "category", category,
                    "target", target,
                    "title", title,
                    "message", message,
                    "timestamp", now,
                    "time", timeStr));
        };
    }

    private static String truncate(String s, int max) {
        if (s == null) return "";
        return s.length() <= max ? s : s.substring(0, max) + "...";
    }

    @Override
    public void close() {
        closed = true;
        scheduler.shutdownNow();
    }
}
