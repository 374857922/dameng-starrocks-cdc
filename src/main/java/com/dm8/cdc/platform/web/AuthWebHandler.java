package com.dm8.cdc.platform.web;

import com.dm8.cdc.platform.model.PlatformModels;
import com.dm8.cdc.platform.service.AuthService;
import com.fasterxml.jackson.core.type.TypeReference;
import com.sun.net.httpserver.HttpExchange;
import java.io.IOException;
import java.util.Map;

/** 已认证会话的账号与用户管理路由处理器（`/api/auth/*` 与 `/api/users/*`）。 */
final class AuthWebHandler {

    private final WebContext web;
    private final AuthService authService;

    AuthWebHandler(WebContext web, AuthService authService) {
        this.web = web;
        this.authService = authService;
    }

    boolean handle(HttpExchange ex, String method, String path, AuthService.SessionInfo session, String token)
            throws IOException {
        if ("POST".equals(method) && "/api/auth/logout".equals(path)) {
            authService.logout(token);
            web.sendJson(ex, 200, Map.of("ok", true));
            return true;
        }
        if ("GET".equals(method) && "/api/auth/me".equals(path)) {
            web.sendJson(
                    ex,
                    200,
                    Map.of(
                            "username", session.username,
                            "displayName", session.displayName,
                            "role", session.role));
            return true;
        }
        if ("POST".equals(method) && "/api/auth/password".equals(path)) {
            Map<String, String> body = web.readJson(ex, new TypeReference<>() {});
            boolean ok = authService.changePassword(
                    session.username, body.get("oldPassword"), body.get("newPassword"), token);
            if (!ok) {
                web.sendJson(ex, 400, Map.of("error", "原密码不正确"));
                return true;
            }
            web.sendJson(ex, 200, Map.of("ok", true, "message", "密码修改成功，历史会话已自动失效"));
            return true;
        }
        if ("GET".equals(method) && "/api/users".equals(path)) {
            web.requireAdmin(session);
            web.sendJson(ex, 200, authService.listSafeUsers());
            return true;
        }
        if ("POST".equals(method) && "/api/users".equals(path)) {
            web.requireAdmin(session);
            Map<String, String> body = web.readJson(ex, new TypeReference<>() {});
            PlatformModels.UserAccount u = authService.createUser(
                    body.get("username"), body.get("displayName"), body.get("role"), body.get("password"));
            web.sendJson(ex, 200, Map.of("username", u.username, "role", u.role));
            return true;
        }
        if ("DELETE".equals(method) && path.startsWith("/api/users/")) {
            web.requireAdmin(session);
            String targetUser = path.substring("/api/users/".length());
            boolean deleted = authService.deleteUser(targetUser, session.username);
            web.sendJson(ex, 200, Map.of("deleted", deleted));
            return true;
        }
        return false;
    }
}
