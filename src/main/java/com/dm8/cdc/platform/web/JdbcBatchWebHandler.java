package com.dm8.cdc.platform.web;

import com.dm8.cdc.platform.service.AuthService;
import com.dm8.cdc.platform.service.JdbcBatchSyncService;
import com.sun.net.httpserver.HttpExchange;
import java.io.IOException;
import java.util.Map;

/** 无日志 JDBC 定时批同步路由处理器（`/api/jdbc-batch/**`）。 */
final class JdbcBatchWebHandler {

    private final WebContext web;
    private final JdbcBatchSyncService jdbcBatch;

    JdbcBatchWebHandler(WebContext web, JdbcBatchSyncService jdbcBatch) {
        this.web = web;
        this.jdbcBatch = jdbcBatch;
    }

    boolean handle(HttpExchange ex, String method, String path, AuthService.SessionInfo session) throws IOException {
        if (!path.startsWith("/api/jdbc-batch/")) {
            return false;
        }
        web.requireAdmin(session);
        if ("GET".equals(method) && "/api/jdbc-batch/tasks".equals(path)) {
            web.sendJson(ex, 200, jdbcBatch.list());
            return true;
        }
        if ("POST".equals(method) && "/api/jdbc-batch/preview".equals(path)) {
            var input = web.readJson(ex, JdbcBatchSyncService.Input.class);
            try {
                web.sendJson(ex, 200, jdbcBatch.preview(input));
            } catch (java.sql.SQLException e) {
                throw new IllegalStateException(JdbcBatchSyncService.sanitizeError(e), e);
            }
            return true;
        }
        if ("POST".equals(method) && "/api/jdbc-batch/tasks".equals(path)) {
            var input = web.readJson(ex, JdbcBatchSyncService.Input.class);
            web.sendJson(ex, 201, jdbcBatch.add(input));
            return true;
        }
        if ("PUT".equals(method) && path.matches("/api/jdbc-batch/tasks/[0-9a-f-]{36}")) {
            String[] parts = path.split("/");
            var input = web.readJson(ex, JdbcBatchSyncService.Input.class);
            web.sendJson(ex, 200, jdbcBatch.update(parts[4], input));
            return true;
        }
        if ("POST".equals(method) && path.matches("/api/jdbc-batch/tasks/[0-9a-f-]{36}/reset-watermark")) {
            String[] parts = path.split("/");
            @SuppressWarnings("unchecked")
            Map<String, Object> body = web.readJson(ex, Map.class);
            String watermark = body == null || body.get("watermark") == null ? "" : String.valueOf(body.get("watermark"));
            web.sendJson(ex, 200, jdbcBatch.resetWatermark(parts[4], watermark));
            return true;
        }
        if ("POST".equals(method) && path.matches("/api/jdbc-batch/tasks/[0-9a-f-]{36}/(run|pause|resume|delete)")) {
            String[] parts = path.split("/");
            web.sendJson(ex, 200, jdbcBatch.action(parts[4], parts[5]));
            return true;
        }
        web.sendJson(ex, 404, Map.of("error", "Unknown JDBC batch endpoint"));
        return true;
    }
}
