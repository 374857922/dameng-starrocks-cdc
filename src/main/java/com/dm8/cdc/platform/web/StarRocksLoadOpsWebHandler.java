package com.dm8.cdc.platform.web;

import com.dm8.cdc.platform.model.PlatformModels;
import com.dm8.cdc.platform.service.AuthService;
import com.dm8.cdc.platform.service.StarRocksLoadOpsService;
import com.fasterxml.jackson.core.type.TypeReference;
import com.sun.net.httpserver.HttpExchange;
import java.io.IOException;
import java.sql.SQLException;
import java.util.Map;

/** StarRocks 导入回执核对与过期 Epoch 清理运维路由处理器（`/api/tasks/{id}/starrocks-loads/*`）。 */
final class StarRocksLoadOpsWebHandler {

    private final WebContext web;
    private final StarRocksLoadOpsService ops;

    StarRocksLoadOpsWebHandler(WebContext web, StarRocksLoadOpsService ops) {
        this.web = web;
        this.ops = ops;
    }

    boolean handle(
            HttpExchange ex,
            String action,
            PlatformModels.SyncTaskConfig task,
            PlatformModels.DataSourceConfig sink,
            AuthService.SessionInfo session)
            throws IOException, SQLException {
        web.requireAdmin(session);
        Map<String, Object> body = web.readJson(ex, new TypeReference<>() {});
        if ("inspect".equals(action)) {
            String prefix = body != null && body.get("labelPrefix") instanceof String s ? s : null;
            Long currentEpoch = body != null && body.get("currentEpoch") instanceof Number n ? n.longValue() : null;
            web.sendJson(ex, 200, ops.inspect(sink, task, prefix, currentEpoch));
            return true;
        }
        if ("cancel-stale".equals(action)) {
            long staleEpoch = body != null && body.get("staleEpoch") instanceof Number n ? n.longValue() : 0L;
            boolean confirmStopped = body != null && Boolean.TRUE.equals(body.get("confirmStopped"));
            web.sendJson(ex, 200, ops.cancelStaleEpoch(sink, task, staleEpoch, confirmStopped));
            return true;
        }
        return false;
    }
}
