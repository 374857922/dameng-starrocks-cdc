package com.dm8.cdc.platform.service;

import static org.junit.jupiter.api.Assertions.*;

import com.dm8.cdc.platform.model.PlatformModels;
import com.dm8.cdc.platform.store.PlatformStore;
import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class AiAssistantTest {

    @Test
    void aiConfigPersistsMasksKeyValidatesBoundsAndHidesSecretsFromPublicStatus(@TempDir Path tempDir)
            throws Exception {
        AiConfigService svc = new AiConfigService(tempDir);
        assertFalse(svc.maskedView().enabled());

        AiConfigService.Config saved = svc.update(new AiConfigService.Config(
                true,
                "内网 DeepSeek",
                "http://127.0.0.1:11434/v1",
                "sk-super-secret-key-999",
                "qwen2.5:14b",
                0.2,
                2048,
                30,
                8,
                50,
                true,
                true,
                "所有表前缀统一 ods_"));
        assertEquals("******", saved.apiKey());
        assertEquals("sk-super-secret-key-999", svc.rawConfig().apiKey());

        // Re-saving masked key preserves original secret
        AiConfigService.Config resaved = svc.update(new AiConfigService.Config(
                true,
                "内网 DeepSeek",
                "http://127.0.0.1:11434/v1",
                "******",
                "qwen2.5:32b",
                0.15,
                4096,
                45,
                6,
                60,
                true,
                false,
                "所有表前缀统一 ods_"));
        assertEquals("******", resaved.apiKey());
        assertEquals("sk-super-secret-key-999", svc.rawConfig().apiKey());
        assertEquals("qwen2.5:32b", svc.rawConfig().model());

        // Reload from disk preserves secret
        AiConfigService reloaded = new AiConfigService(tempDir);
        assertEquals("sk-super-secret-key-999", reloaded.rawConfig().apiKey());
        assertEquals("******", reloaded.maskedView().apiKey());

        // Public status for non-admins does not leak baseUrl, apiKey, or customSystemPrompt
        Map<String, Object> pub = reloaded.publicStatus();
        assertEquals(Boolean.TRUE, pub.get("enabled"));
        assertEquals("qwen2.5:32b", pub.get("model"));
        assertFalse(pub.containsKey("baseUrl"));
        assertFalse(pub.containsKey("apiKey"));
        assertFalse(pub.containsKey("customSystemPrompt"));

        // Invalid scheme rejected
        assertThrows(
                IllegalArgumentException.class,
                () -> svc.update(new AiConfigService.Config(
                        true, "bad", "file:///etc/passwd", "", "m", 0.2, 1024, 30, 6, 50, true, false, "")));
        // Invalid bounds rejected
        assertThrows(
                IllegalArgumentException.class,
                () -> svc.update(new AiConfigService.Config(
                        true, "bad", "http://127.0.0.1:11434/v1", "", "m", 2.5, 1024, 30, 6, 50, true, false, "")));
    }

    @Test
    void systemPromptNeverLeaksDataSourcePasswords(@TempDir Path tempDir) throws Exception {
        PlatformStore store = new PlatformStore(tempDir.toFile(), "InitAdminPass!2026");
        PlatformModels.DataSourceConfig src = new PlatformModels.DataSourceConfig();
        src.name = "测试源MySQL";
        src.type = "mysql";
        src.host = "10.0.0.11";
        src.port = 3306;
        src.databaseName = "biz_db";
        src.username = "sync_ro";
        src.password = "SuperSecretDbPwd!99";
        store.saveDataSource(src);

        AiConfigService cfgSvc = new AiConfigService(tempDir);
        cfgSvc.update(new AiConfigService.Config(
                true,
                "Mock",
                "http://127.0.0.1:11434/v1",
                "sk-hidden-token-123",
                "qwen2.5:14b",
                0.15,
                2048,
                30,
                6,
                40,
                true,
                false,
                "禁止直连生产主库写操作"));

        AiAssistantService ai = new AiAssistantService(cfgSvc, store, null, null);
        String prompt = ai.buildSystemPrompt(
                cfgSvc.rawConfig(),
                new AiAssistantService.ChatRequest(
                        List.of(new AiAssistantService.Message("user", "帮我建一个同步任务")),
                        null,
                        null,
                        "/tasks"));

        assertTrue(prompt.contains("测试源MySQL"));
        assertTrue(prompt.contains("禁止直连生产主库写操作"));
        assertFalse(prompt.contains("SuperSecretDbPwd!99"), "DataSource password must NEVER be sent to LLM");
        assertFalse(prompt.contains("sk-hidden-token-123"), "API key must NEVER appear in prompt");
    }

    @Test
    void openAiClientAndAssistantSupportJsonAndSseProposalsWithLiveValidation(@TempDir Path tempDir)
            throws Exception {
        PlatformStore store = new PlatformStore(tempDir.toFile(), "InitAdminPass!2026");
        PlatformModels.DataSourceConfig src = new PlatformModels.DataSourceConfig();
        src.name = "源MySQL";
        src.type = "mysql";
        src.host = "10.0.0.21";
        src.port = 3306;
        src.databaseName = "erp";
        src.username = "root";
        src.password = "secret1";
        src = store.saveDataSource(src);

        PlatformModels.DataSourceConfig sink = new PlatformModels.DataSourceConfig();
        sink.name = "目标PG";
        sink.type = "postgres";
        sink.host = "10.0.0.22";
        sink.port = 5432;
        sink.databaseName = "ods";
        sink.username = "postgres";
        sink.password = "secret2";
        sink = store.saveDataSource(sink);

        final String srcId = src.id;
        final String sinkId = sink.id;
        AtomicReference<String> lastAuthHeader = new AtomicReference<>();

        HttpServer mockLlm = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        mockLlm.createContext("/v1/models", ex -> {
            lastAuthHeader.set(ex.getRequestHeaders().getFirst("Authorization"));
            byte[] body = "{\"data\":[{\"id\":\"qwen2.5:14b\"},{\"id\":\"deepseek-r1:14b\"}]}"
                    .getBytes(StandardCharsets.UTF_8);
            ex.getResponseHeaders().set("Content-Type", "application/json");
            ex.sendResponseHeaders(200, body.length);
            ex.getResponseBody().write(body);
            ex.close();
        });
        mockLlm.createContext("/v1/chat/completions", ex -> {
            lastAuthHeader.set(ex.getRequestHeaders().getFirst("Authorization"));
            String reqBody = new String(ex.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
            if (reqBody.contains("\"stream\":true")) {
                String actionBlock = "```dsp-action\\n{\\\"type\\\":\\\"CREATE_CDC_TASK\\\",\\\"title\\\":\\\"实时同步 orders\\\",\\\"summary\\\":\\\"将 orders 实时同步至目标 PG\\\",\\\"draft\\\":{\\\"name\\\":\\\"orders实时同步\\\",\\\"sourceId\\\":\\\""
                        + srcId + "\\\",\\\"sinkId\\\":\\\"" + sinkId
                        + "\\\",\\\"tables\\\":[\\\"erp.orders\\\"],\\\"targetDatabase\\\":\\\"public\\\",\\\"startupMode\\\":\\\"initial\\\",\\\"parallelism\\\":2}}\\n```";
                String sse = "data: {\"choices\":[{\"delta\":{\"content\":\"好的，已为你生成实时同步方案：\\n\"}}]}\n\n"
                        + "data: {\"choices\":[{\"delta\":{\"content\":\"" + actionBlock + "\"}}]}\n\n"
                        + "data: [DONE]\n\n";
                byte[] out = sse.getBytes(StandardCharsets.UTF_8);
                ex.getResponseHeaders().set("Content-Type", "text/event-stream; charset=utf-8");
                ex.sendResponseHeaders(200, out.length);
                ex.getResponseBody().write(out);
                ex.close();
            } else {
                // Return CREATE_JDBC_BATCH with batchSize=5000 so live validator clamps it to 1000 with a warning
                String content = "建议使用无日志 JDBC 定时批同步：\\n```dsp-action\\n"
                        + "{\\\"type\\\":\\\"CREATE_JDBC_BATCH\\\",\\\"title\\\":\\\"每晚同步 orders\\\",\\\"summary\\\":\\\"每天凌晨 2 点全量批同步\\\",\\\"draft\\\":{"
                        + "\\\"name\\\":\\\"orders夜间批同步\\\",\\\"sourceId\\\":\\\"" + srcId
                        + "\\\",\\\"targetId\\\":\\\"" + sinkId
                        + "\\\",\\\"sourceTable\\\":\\\"orders\\\",\\\"targetTable\\\":\\\"ods_orders\\\",\\\"mode\\\":\\\"FULL\\\",\\\"cron\\\":\\\"0 2 * * *\\\",\\\"intervalMinutes\\\":60,\\\"batchSize\\\":5000}}\\n```";
                String json = "{\"choices\":[{\"message\":{\"content\":\"" + content
                        + "\"}}],\"usage\":{\"prompt_tokens\":120,\"completion_tokens\":85}}";
                byte[] out = json.getBytes(StandardCharsets.UTF_8);
                ex.getResponseHeaders().set("Content-Type", "application/json");
                ex.sendResponseHeaders(200, out.length);
                ex.getResponseBody().write(out);
                ex.close();
            }
        });
        mockLlm.start();

        try {
            int port = mockLlm.getAddress().getPort();
            String baseUrl = "http://127.0.0.1:" + port + "/v1";

            AiConfigService cfgSvc = new AiConfigService(tempDir);
            cfgSvc.update(new AiConfigService.Config(
                    true,
                    "Local Mock",
                    baseUrl,
                    "sk-test-token",
                    "qwen2.5:14b",
                    0.15,
                    2048,
                    30,
                    6,
                    60,
                    true,
                    false,
                    ""));

            AiAssistantService ai = new AiAssistantService(cfgSvc, store, null, null);

            // 1. Model discovery
            List<String> models = ai.listModels(null);
            assertEquals(List.of("deepseek-r1:14b", "qwen2.5:14b"), models);
            assertEquals("Bearer sk-test-token", lastAuthHeader.get());

            // 2. Connectivity test
            Map<String, Object> probe = ai.testConnection(null);
            assertEquals(Boolean.TRUE, probe.get("ok"));

            // 3. Standard JSON chat + live validation clamping batchSize & cron/interval conflict
            AiAssistantService.ChatResponse resp = ai.chat(new AiAssistantService.ChatRequest(
                    List.of(new AiAssistantService.Message("user", "每天凌晨2点把 orders 同步到 PG")),
                    srcId,
                    null,
                    "/noncdc"));
            assertNotNull(resp.proposal());
            assertEquals("CREATE_JDBC_BATCH", resp.proposal().type());
            assertTrue(resp.proposal().validation().ok());
            assertEquals(1000, resp.proposal().draft().get("batchSize"));
            assertEquals(0, resp.proposal().draft().get("intervalMinutes"));
            assertFalse(resp.proposal().validation().warnings().isEmpty());
            assertEquals(120, resp.promptTokens());
            assertEquals(85, resp.completionTokens());

            // 4. SSE streaming chat + CDC task proposal validation
            List<String> chunks = new ArrayList<>();
            AiAssistantService.ChatResponse streamResp = ai.chatStream(
                    new AiAssistantService.ChatRequest(
                            List.of(new AiAssistantService.Message("user", "实时把 orders 同步到 PG")),
                            srcId,
                            null,
                            "/tasks"),
                    chunks::add);
            assertEquals(2, chunks.size());
            assertNotNull(streamResp.proposal());
            assertEquals("CREATE_CDC_TASK", streamResp.proposal().type());
            assertTrue(streamResp.proposal().validation().ok());
            assertTrue(streamResp.proposal().validation().errors().isEmpty());
        } finally {
            mockLlm.stop(0);
        }
    }
}
