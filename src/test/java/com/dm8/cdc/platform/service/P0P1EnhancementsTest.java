package com.dm8.cdc.platform.service;

import static org.junit.jupiter.api.Assertions.*;

import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class P0P1EnhancementsTest {

    @Test
    void alertCenterPersistsMasksSecretsAndDeliversWebhook(@TempDir Path tempDir) throws Exception {
        AtomicReference<String> receivedBody = new AtomicReference<>();
        AtomicReference<String> receivedSecret = new AtomicReference<>();
        HttpServer mockHook = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        mockHook.createContext("/hook", ex -> {
            receivedSecret.set(ex.getRequestHeaders().getFirst("X-DSP-Secret"));
            receivedBody.set(new String(ex.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
            byte[] ok = "{\"ok\":true}".getBytes(StandardCharsets.UTF_8);
            ex.sendResponseHeaders(200, ok.length);
            ex.getResponseBody().write(ok);
            ex.close();
        });
        mockHook.start();
        try (AlertCenterService svc = new AlertCenterService(tempDir, null, null, null, null)) {
            int port = mockHook.getAddress().getPort();
            String url = "http://127.0.0.1:" + port + "/hook";

            var ch = new AlertCenterService.Channel("", "内网测试网关", "WEBHOOK", url, "my-secret-token", true);
            var saved = svc.updateConfig(new AlertCenterService.Config(true, 10, 2, true, true, true, List.of(ch)));
            assertEquals(1, saved.channels().size());
            assertEquals("******", saved.channels().get(0).secret());
            String chId = saved.channels().get(0).id();

            // Re-saving masked secret preserves original secret
            svc.updateConfig(saved);

            var testRes = svc.testChannel(new AlertCenterService.TestRequest(chId, null));
            assertEquals(Boolean.TRUE, testRes.get("ok"));
            assertEquals(200, testRes.get("httpStatus"));
            assertEquals("my-secret-token", receivedSecret.get());
            assertTrue(receivedBody.get().contains("DataSyncPilot"));
            assertEquals(1, svc.history().size());

            // Reject invalid URL schemes
            var bad = new AlertCenterService.Channel("", "bad", "WEBHOOK", "file:///etc/passwd", "", true);
            assertThrows(
                    IllegalArgumentException.class,
                    () -> svc.updateConfig(new AlertCenterService.Config(true, 10, 2, true, true, true, List.of(bad))));
        } finally {
            mockHook.stop(0);
        }
    }

    @Test
    void jdbcBatchAutoCreateAllowsOnUpdateCurrentTimestampAndRejectsVirtualGenerated() {
        var cols = new LinkedHashMap<String, JdbcBatchSyncService.Column>();
        cols.put("id", new JdbcBatchSyncService.Column("int", "int", "NO", "auto_increment", null));
        cols.put("title", new JdbcBatchSyncService.Column("varchar", "varchar(64)", "NO", "", null));
        cols.put(
                "updated_at",
                new JdbcBatchSyncService.Column(
                        "datetime", "datetime", "NO", "DEFAULT_GENERATED on update CURRENT_TIMESTAMP", null));
        var mapping = Map.of("id", "id", "title", "title", "updated_at", "updated_at");

        String pgDdl = JdbcBatchTarget.postgresCreateSql("public", "products_batch", cols, List.of("id"), mapping);
        assertTrue(pgDdl.contains("\"updated_at\" TIMESTAMP(0) WITHOUT TIME ZONE NOT NULL"));

        String srDdl = JdbcBatchTarget.starRocksCreateSql("ods", "products_batch", cols, List.of("id"), mapping, 4, 1);
        assertTrue(srDdl.contains("`updated_at` DATETIME NOT NULL"));

        // Must still reject VIRTUAL GENERATED columns
        cols.put("gen_col", new JdbcBatchSyncService.Column("varchar", "varchar(32)", "YES", "VIRTUAL GENERATED", null));
        var mapping2 = new LinkedHashMap<>(mapping);
        mapping2.put("gen_col", "gen_col");
        assertThrows(
                IllegalArgumentException.class,
                () -> JdbcBatchTarget.postgresCreateSql("public", "products_batch", cols, List.of("id"), mapping2));
    }

    @Test
    void alertCenterFormatsDingTalkWeComFeishuPayloads(@TempDir Path tempDir) throws IOException {
        try (AlertCenterService svc = new AlertCenterService(tempDir, null, null, null, null)) {
            long now = System.currentTimeMillis();
            assertTrue(svc.buildPayload("DINGTALK", "CRITICAL", "AUTO_HEAL", "task1", "标题", "内容", now)
                    .contains("\"msgtype\":\"markdown\""));
            assertTrue(svc.buildPayload("WECOM", "WARN", "PARITY_DIFF", "task1", "标题", "内容", now)
                    .contains("\"content\""));
            assertTrue(svc.buildPayload("FEISHU", "INFO", "TEST", "task1", "标题", "内容", now)
                    .contains("\"msgtype\":\"text\""));
        }
    }

    @Test
    void inspectTiDbWorkbookExtractsMultipleTablesAndDatabases() {
        var draft = new com.dm8.cdc.platform.model.PlatformModels.SyncTaskConfig();
        draft.targetDatabase = "ods_target";
        draft.tables = List.of("biz_src.orders", "biz_src.order_items");
        var input = new TiDbMapping.Input(draft, "", "", "keep", false, Map.of(), false, "", "", null);
        var sources = List.of(
                new TiDbMapping.Source("biz_src.orders", List.of("id", "amount"), List.of("id")),
                new TiDbMapping.Source("biz_src.order_items", List.of("id", "order_id"), List.of("id")));
        String xlsxBase64 = TiDbMapping.export(input, sources);

        var summary = TiDbMapping.inspectWorkbook(xlsxBase64);
        assertEquals("biz_src", summary.sourceDatabase());
        assertEquals("ods_target", summary.targetDatabase());
        assertEquals(List.of("orders", "order_items"), summary.tables());
        assertEquals(2, summary.mappings().size());
    }
}
