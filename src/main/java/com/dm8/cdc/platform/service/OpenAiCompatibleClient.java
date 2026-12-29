package com.dm8.cdc.platform.service;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;

/**
 * 轻量级 OpenAI 协议兼容客户端（基于 JDK HttpClient，零外部 SDK 依赖），
 * 支持标准 JSON 响应与 SSE (`stream: true`) 逐字流式输出。
 */
public final class OpenAiCompatibleClient {
    public record ChatResult(String content, int promptTokens, int completionTokens, long latencyMs) {}

    private final HttpClient http = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(10))
            .followRedirects(HttpClient.Redirect.NORMAL)
            .build();
    private final ObjectMapper mapper = new ObjectMapper();

    static String resolveChatUrl(String baseUrl) {
        String trimmed = baseUrl == null ? "" : baseUrl.trim();
        while (trimmed.endsWith("/")) trimmed = trimmed.substring(0, trimmed.length() - 1);
        if (trimmed.endsWith("/chat/completions")) return trimmed;
        return trimmed + "/chat/completions";
    }

    static String resolveModelsUrl(String baseUrl) {
        String trimmed = baseUrl == null ? "" : baseUrl.trim();
        while (trimmed.endsWith("/")) trimmed = trimmed.substring(0, trimmed.length() - 1);
        if (trimmed.endsWith("/chat/completions")) {
            trimmed = trimmed.substring(0, trimmed.length() - "/chat/completions".length());
        }
        return trimmed + "/models";
    }

    public List<String> listModels(AiConfigService.Config cfg) throws IOException, InterruptedException {
        if (cfg.baseUrl() == null || cfg.baseUrl().isBlank()) {
            throw new IllegalArgumentException("请先填写 API Base URL");
        }
        HttpRequest.Builder req = HttpRequest.newBuilder()
                .uri(URI.create(resolveModelsUrl(cfg.baseUrl())))
                .timeout(Duration.ofSeconds(Math.min(cfg.timeoutSeconds(), 20)))
                .header("Accept", "application/json")
                .GET();
        if (cfg.apiKey() != null && !cfg.apiKey().isBlank()) {
            req.header("Authorization", "Bearer " + cfg.apiKey());
        }
        HttpResponse<String> resp = http.send(req.build(), HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        if (resp.statusCode() < 200 || resp.statusCode() >= 300) {
            throw new IllegalStateException("拉取模型列表失败（HTTP " + resp.statusCode() + "）：" + truncate(resp.body(), 240));
        }
        JsonNode root = mapper.readTree(resp.body());
        JsonNode data = root.path("data");
        List<String> models = new ArrayList<>();
        if (data.isArray()) {
            for (JsonNode item : data) {
                String id = item.path("id").asText("");
                if (!id.isBlank()) models.add(id);
            }
        }
        Collections.sort(models);
        return models;
    }

    public ChatResult chat(AiConfigService.Config cfg, List<Map<String, String>> messages)
            throws IOException, InterruptedException {
        long start = System.currentTimeMillis();
        Map<String, Object> body = buildRequestBody(cfg, messages, false);
        HttpRequest req = buildPostRequest(cfg, body);
        HttpResponse<String> resp = http.send(req, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        long elapsed = System.currentTimeMillis() - start;
        if (resp.statusCode() < 200 || resp.statusCode() >= 300) {
            throw new IllegalStateException("模型调用失败（HTTP " + resp.statusCode() + "）：" + extractError(resp.body()));
        }
        JsonNode root = mapper.readTree(resp.body());
        String content = root.path("choices").path(0).path("message").path("content").asText("");
        int promptTokens = root.path("usage").path("prompt_tokens").asInt(0);
        int completionTokens = root.path("usage").path("completion_tokens").asInt(0);
        return new ChatResult(content, promptTokens, completionTokens, elapsed);
    }

    public ChatResult chatStream(
            AiConfigService.Config cfg, List<Map<String, String>> messages, Consumer<String> onDelta)
            throws IOException, InterruptedException {
        long start = System.currentTimeMillis();
        Map<String, Object> body = buildRequestBody(cfg, messages, true);
        HttpRequest req = buildPostRequest(cfg, body);
        HttpResponse<InputStream> resp = http.send(req, HttpResponse.BodyHandlers.ofInputStream());
        if (resp.statusCode() < 200 || resp.statusCode() >= 300) {
            String errBody = new String(resp.body().readAllBytes(), StandardCharsets.UTF_8);
            throw new IllegalStateException("模型流式调用失败（HTTP " + resp.statusCode() + "）：" + extractError(errBody));
        }
        StringBuilder full = new StringBuilder();
        try (BufferedReader reader =
                new BufferedReader(new InputStreamReader(resp.body(), StandardCharsets.UTF_8))) {
            String line;
            while ((line = reader.readLine()) != null) {
                if (!line.startsWith("data:")) continue;
                String payload = line.substring(5).trim();
                if (payload.isEmpty() || "[DONE]".equals(payload)) break;
                try {
                    JsonNode chunk = mapper.readTree(payload);
                    JsonNode deltaNode = chunk.path("choices").path(0).path("delta").path("content");
                    if (!deltaNode.isMissingNode() && !deltaNode.isNull()) {
                        String delta = deltaNode.asText("");
                        if (!delta.isEmpty()) {
                            full.append(delta);
                            if (onDelta != null) onDelta.accept(delta);
                        }
                    }
                } catch (Exception ignored) {
                    // ignore non-JSON keepalive lines
                }
            }
        }
        return new ChatResult(full.toString(), 0, 0, System.currentTimeMillis() - start);
    }

    private Map<String, Object> buildRequestBody(
            AiConfigService.Config cfg, List<Map<String, String>> messages, boolean stream) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("model", cfg.model());
        body.put("messages", messages);
        body.put("temperature", cfg.temperature());
        body.put("max_tokens", cfg.maxTokens());
        body.put("stream", stream);
        return body;
    }

    private HttpRequest buildPostRequest(AiConfigService.Config cfg, Map<String, Object> body) throws IOException {
        if (cfg.baseUrl() == null || cfg.baseUrl().isBlank()) {
            throw new IllegalArgumentException("请先配置 AI 模型 API Base URL");
        }
        if (cfg.model() == null || cfg.model().isBlank()) {
            throw new IllegalArgumentException("请先配置 AI 模型名称");
        }
        String json = mapper.writeValueAsString(body);
        HttpRequest.Builder req = HttpRequest.newBuilder()
                .uri(URI.create(resolveChatUrl(cfg.baseUrl())))
                .timeout(Duration.ofSeconds(cfg.timeoutSeconds()))
                .header("Content-Type", "application/json; charset=utf-8")
                .header("Accept", "application/json, text/event-stream")
                .POST(HttpRequest.BodyPublishers.ofString(json, StandardCharsets.UTF_8));
        if (cfg.apiKey() != null && !cfg.apiKey().isBlank()) {
            req.header("Authorization", "Bearer " + cfg.apiKey());
        }
        return req.build();
    }

    private String extractError(String raw) {
        try {
            JsonNode root = mapper.readTree(raw);
            String msg = root.path("error").path("message").asText("");
            if (!msg.isBlank()) return truncate(msg, 240);
        } catch (Exception ignored) {
            // fallback to raw snippet
        }
        return truncate(raw, 240);
    }

    private static String truncate(String s, int max) {
        if (s == null) return "";
        return s.length() <= max ? s : s.substring(0, max) + "...";
    }
}
