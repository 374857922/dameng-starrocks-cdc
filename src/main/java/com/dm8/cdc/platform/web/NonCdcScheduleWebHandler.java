package com.dm8.cdc.platform.web;

import com.dm8.cdc.platform.service.AuthService;
import com.dm8.cdc.platform.service.DirectoryWatchImportService;
import com.dm8.cdc.platform.service.NonCdcScheduleCenter;
import com.fasterxml.jackson.core.type.TypeReference;
import com.sun.net.httpserver.HttpExchange;
import java.io.IOException;
import java.time.ZoneId;
import java.util.Map;

/** 非 CDC 定时同步统一调度路由处理器（`/api/schedules/**`）。 */
final class NonCdcScheduleWebHandler {

    private final WebContext web;
    private final NonCdcScheduleCenter center;
    private final DirectoryWatchImportService inboxWatch;

    NonCdcScheduleWebHandler(WebContext web, NonCdcScheduleCenter center, DirectoryWatchImportService inboxWatch) {
        this.web = web;
        this.center = center;
        this.inboxWatch = inboxWatch;
    }

    boolean handle(HttpExchange ex, String method, String path, AuthService.SessionInfo session) throws IOException {
        if (!path.startsWith("/api/schedules/")) {
            return false;
        }
        web.requireAdmin(session);
        if ("GET".equals(method) && "/api/schedules/non-cdc".equals(path)) {
            web.sendJson(ex, 200, center.overview());
            return true;
        }
        if ("POST".equals(method) && "/api/schedules/cron-preview".equals(path)) {
            Map<String, Object> body = web.readJson(ex, new TypeReference<>() {});
            String expr = body != null && body.get("expression") instanceof String s ? s : "";
            int count = body != null && body.get("count") instanceof Number n ? n.intValue() : 5;
            web.sendJson(
                    ex,
                    200,
                    NonCdcScheduleCenter.previewCron(
                            expr, count, System.currentTimeMillis(), ZoneId.of("Asia/Shanghai")));
            return true;
        }
        if ("POST".equals(method) && "/api/schedules/non-cdc/batch-create".equals(path)) {
            var req = web.readJson(ex, NonCdcScheduleCenter.BatchCreateRequest.class);
            web.sendJson(ex, 201, center.batchCreateJdbcJobs(req));
            return true;
        }
        if ("POST".equals(method) && "/api/schedules/non-cdc/bulk-action".equals(path)) {
            Map<String, String> body = web.readJson(ex, new TypeReference<>() {});
            String action = body != null ? body.get("action") : null;
            web.sendJson(ex, 200, center.bulkAction(action));
            return true;
        }
        if (inboxWatch != null && path.startsWith("/api/schedules/inbox/")) {
            if ("GET".equals(method) && "/api/schedules/inbox/tasks".equals(path)) {
                web.sendJson(ex, 200, inboxWatch.list());
                return true;
            }
            if ("POST".equals(method) && "/api/schedules/inbox/tasks".equals(path)) {
                var input = web.readJson(ex, DirectoryWatchImportService.Input.class);
                web.sendJson(ex, 201, inboxWatch.add(input));
                return true;
            }
            if ("POST".equals(method)
                    && path.matches("/api/schedules/inbox/tasks/[0-9a-f-]{36}/(scan|pause|resume|delete)")) {
                String[] parts = path.split("/");
                web.sendJson(ex, 200, inboxWatch.action(parts[5], parts[6]));
                return true;
            }
        }
        web.sendJson(ex, 404, Map.of("error", "Unknown schedule endpoint"));
        return true;
    }
}
