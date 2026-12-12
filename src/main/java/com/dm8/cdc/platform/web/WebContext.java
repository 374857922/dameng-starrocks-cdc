package com.dm8.cdc.platform.web;

import com.dm8.cdc.platform.service.AuthService;
import com.fasterxml.jackson.core.type.TypeReference;
import com.sun.net.httpserver.HttpExchange;
import java.io.IOException;

/**
 * 控制台 Web 领域处理器共享上下文（封装请求体安全解析、JSON/文本响应、安全响应头与管理员校验）。
 */
interface WebContext {

    <T> T readJson(HttpExchange ex, Class<T> clazz) throws IOException;

    <T> T readJson(HttpExchange ex, TypeReference<T> ref) throws IOException;

    void sendJson(HttpExchange ex, int status, Object payload) throws IOException;

    void sendText(HttpExchange ex, int status, String text, String contentType) throws IOException;

    void requireAdmin(AuthService.SessionInfo session);
}
