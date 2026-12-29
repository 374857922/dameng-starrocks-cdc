package com.dm8.cdc.platform.service;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * AI 智能助理模型接入与上下文参数持久化服务（支持任意 OpenAI 兼容协议）。
 * 密钥落盘在数据目录，对外读取统一脱敏为 {@code ******}。
 */
public final class AiConfigService {
    private static final Logger LOG = LoggerFactory.getLogger(AiConfigService.class);
    static final String MASK = "******";

    public record Config(
            boolean enabled,
            String providerName,
            String baseUrl,
            String apiKey,
            String model,
            double temperature,
            int maxTokens,
            int timeoutSeconds,
            int maxHistoryTurns,
            int maxContextTables,
            boolean includeRecentLogs,
            boolean streamEnabled,
            String customSystemPrompt) {
        public static Config defaults() {
            return new Config(
                    false,
                    "本地 Ollama / 自定义 OpenAI 兼容模型",
                    "http://127.0.0.1:11434/v1",
                    "",
                    "qwen2.5:14b",
                    0.15,
                    2048,
                    45,
                    6,
                    60,
                    true,
                    false,
                    "");
        }
    }

    private final Path file;
    private final ObjectMapper mapper;
    private Config current;

    public AiConfigService(Path dataDir) throws IOException {
        this.file = dataDir.resolve("ai-config.json");
        this.mapper = new ObjectMapper().configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);
        Files.createDirectories(dataDir);
        load();
    }

    private synchronized void load() {
        if (!Files.exists(file)) {
            this.current = Config.defaults();
            return;
        }
        try {
            Config loaded = mapper.readValue(file.toFile(), Config.class);
            this.current = loaded != null ? loaded : Config.defaults();
        } catch (Exception e) {
            LOG.warn("Failed to load ai-config.json, falling back to defaults: {}", e.getMessage());
            this.current = Config.defaults();
        }
    }

    private synchronized void persist() {
        try {
            Path tmp = Files.createTempFile(file.getParent(), "ai-config-", ".tmp");
            try {
                mapper.writerWithDefaultPrettyPrinter().writeValue(tmp.toFile(), current);
                try (var ch = FileChannel.open(tmp, StandardOpenOption.WRITE)) {
                    ch.force(true);
                }
                Files.move(tmp, file, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
            } finally {
                Files.deleteIfExists(tmp);
            }
        } catch (IOException e) {
            throw new UncheckedIOException("保存 AI 模型配置失败", e);
        }
    }

    synchronized Config rawConfig() {
        return current;
    }

    public synchronized Config maskedView() {
        return new Config(
                current.enabled(),
                current.providerName(),
                current.baseUrl(),
                current.apiKey() != null && !current.apiKey().isBlank() ? MASK : "",
                current.model(),
                current.temperature(),
                current.maxTokens(),
                current.timeoutSeconds(),
                current.maxHistoryTurns(),
                current.maxContextTables(),
                current.includeRecentLogs(),
                current.streamEnabled(),
                current.customSystemPrompt());
    }

    /** 面向非管理员用户的精简只读状态视图（不暴露地址、密钥或自定义内部提示词）。 */
    public synchronized Map<String, Object> publicStatus() {
        return Map.of(
                "enabled", current.enabled(),
                "providerName", current.providerName() == null ? "" : current.providerName(),
                "model", current.model() == null ? "" : current.model(),
                "streamEnabled", current.streamEnabled());
    }

    public synchronized Config update(Config in) {
        Config normalized = validateAndResolve(in, current.apiKey());
        this.current = normalized;
        persist();
        return maskedView();
    }

    public synchronized Config resolveForProbe(Config draft) {
        if (draft == null) return current;
        return validateAndResolve(draft, current.apiKey());
    }

    private static Config validateAndResolve(Config in, String existingSecret) {
        if (in == null) throw new IllegalArgumentException("缺少 AI 配置参数");
        String provider = in.providerName() == null ? "" : in.providerName().trim();
        if (provider.length() > 64) throw new IllegalArgumentException("模型提供方名称不能超过 64 字符");
        String baseUrl = in.baseUrl() == null ? "" : in.baseUrl().trim();
        if (!baseUrl.isEmpty()) {
            URI uri;
            try {
                uri = URI.create(baseUrl);
            } catch (Exception e) {
                throw new IllegalArgumentException("无效的 API Base URL: " + baseUrl);
            }
            String scheme = uri.getScheme() == null ? "" : uri.getScheme().toLowerCase(Locale.ROOT);
            if (!Set.of("http", "https").contains(scheme) || uri.getHost() == null || uri.getHost().isBlank()) {
                throw new IllegalArgumentException("API Base URL 必须为合法的 http:// 或 https:// 地址");
            }
        } else if (in.enabled()) {
            throw new IllegalArgumentException("启用 AI 智能助理前必须填写 API Base URL");
        }
        String model = in.model() == null ? "" : in.model().trim();
        if (in.enabled() && model.isEmpty()) {
            throw new IllegalArgumentException("启用 AI 智能助理前必须填写模型名称 (model)");
        }
        if (model.length() > 128) throw new IllegalArgumentException("模型名称过长");
        if (Double.isNaN(in.temperature()) || in.temperature() < 0.0 || in.temperature() > 1.5) {
            throw new IllegalArgumentException("Temperature 必须在 0.0–1.5 之间");
        }
        if (in.maxTokens() < 128 || in.maxTokens() > 16384) {
            throw new IllegalArgumentException("Max Tokens 必须在 128–16384 之间");
        }
        if (in.timeoutSeconds() < 5 || in.timeoutSeconds() > 180) {
            throw new IllegalArgumentException("推理超时时间必须在 5–180 秒之间");
        }
        if (in.maxHistoryTurns() < 1 || in.maxHistoryTurns() > 20) {
            throw new IllegalArgumentException("多轮记忆轮数必须在 1–20 之间");
        }
        if (in.maxContextTables() < 5 || in.maxContextTables() > 200) {
            throw new IllegalArgumentException("上下文最大注入表数必须在 5–200 之间");
        }
        String customPrompt = in.customSystemPrompt() == null ? "" : in.customSystemPrompt().trim();
        if (customPrompt.length() > 4000) {
            throw new IllegalArgumentException("企业自定义规范提示词不能超过 4000 字符");
        }
        String rawKey = in.apiKey() == null ? "" : in.apiKey().trim();
        String resolvedKey = MASK.equals(rawKey) ? (existingSecret == null ? "" : existingSecret) : rawKey;
        return new Config(
                in.enabled(),
                provider.isEmpty() ? "OpenAI Compatible" : provider,
                baseUrl,
                resolvedKey,
                model,
                in.temperature(),
                in.maxTokens(),
                in.timeoutSeconds(),
                in.maxHistoryTurns(),
                in.maxContextTables(),
                in.includeRecentLogs(),
                in.streamEnabled(),
                customPrompt);
    }
}
