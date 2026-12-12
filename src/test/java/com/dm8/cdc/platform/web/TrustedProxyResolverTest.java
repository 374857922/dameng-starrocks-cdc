package com.dm8.cdc.platform.web;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;

class TrustedProxyResolverTest {

    @Test
    void ignoresForwardedForWhenPeerIsUntrusted() {
        var resolver = new TrustedProxyResolver("10.0.0.0/8,127.0.0.1");
        assertEquals("203.0.113.5", resolver.resolveClientIp("203.0.113.5", "198.51.100.9"));
        assertFalse(resolver.isTrustedProxy("203.0.113.5"));
    }

    @Test
    void extractsRightmostUntrustedHopDefeatingSpoofedPrefix() {
        var resolver = new TrustedProxyResolver("10.0.0.0/8,172.16.0.0/12");
        // Client spoofed 1.2.3.4, real client is 192.168.50.11, passed through two internal proxies
        String client = resolver.resolveClientIp("10.1.2.3", "1.2.3.4, 192.168.50.11, 172.16.0.8");
        assertEquals("192.168.50.11", client);
    }

    @Test
    void fallsBackToDirectPeerOnMalformedHeaderOrEmptyConfig() {
        var empty = new TrustedProxyResolver("");
        assertEquals("10.1.2.3", empty.resolveClientIp("10.1.2.3", "192.168.1.9"));

        var resolver = new TrustedProxyResolver("10.0.0.0/8");
        assertEquals("10.1.2.3", resolver.resolveClientIp("10.1.2.3", "not-an-ip"));
        assertEquals("10.1.2.3", resolver.resolveClientIp("10.1.2.3", "10.2.3.4, 10.5.6.7"));
    }

    @Test
    void rejectsInvalidCidrSpecification() {
        assertThrows(IllegalArgumentException.class, () -> new TrustedProxyResolver("10.0.0.0/33"));
        assertThrows(IllegalArgumentException.class, () -> new TrustedProxyResolver("not.a.host"));
    }
}
