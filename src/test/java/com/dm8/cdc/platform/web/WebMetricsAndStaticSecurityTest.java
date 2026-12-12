package com.dm8.cdc.platform.web;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

class WebMetricsAndStaticSecurityTest {

    @Test
    void metricsAllowsOpenIntranetWhenTokenUnsetAndEnforcesBearerWhenSet() {
        assertTrue(WebMetricsHandler.isAuthorized(null, null));
        assertTrue(WebMetricsHandler.isAuthorized("   ", null));
        assertFalse(WebMetricsHandler.isAuthorized("secret-metrics-token", null));
        assertFalse(WebMetricsHandler.isAuthorized("secret-metrics-token", "Basic dXNlcjpwYXNz"));
        assertFalse(WebMetricsHandler.isAuthorized("secret-metrics-token", "Bearer wrong-token"));
        assertTrue(WebMetricsHandler.isAuthorized("secret-metrics-token", "Bearer secret-metrics-token"));
    }

    @Test
    void staticPathRejectsTraversalBackslashDoubleSlashAndUnsafeCharacters() {
        assertTrue(CdcWebServer.isSafeStaticPath("/index.html"));
        assertTrue(CdcWebServer.isSafeStaticPath("/modules/dom-safe.js"));
        assertTrue(CdcWebServer.isSafeStaticPath("/styles.css"));
        assertFalse(CdcWebServer.isSafeStaticPath(null));
        assertFalse(CdcWebServer.isSafeStaticPath("index.html"));
        assertFalse(CdcWebServer.isSafeStaticPath("/../application.properties"));
        assertFalse(CdcWebServer.isSafeStaticPath("/static\\..\\secret"));
        assertFalse(CdcWebServer.isSafeStaticPath("//etc/passwd"));
        assertFalse(CdcWebServer.isSafeStaticPath("/index.html\0.png"));
        assertFalse(CdcWebServer.isSafeStaticPath("/modules/<script>.js"));
    }
}
