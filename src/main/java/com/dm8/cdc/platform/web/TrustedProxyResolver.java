package com.dm8.cdc.platform.web;

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.ArrayList;
import java.util.List;

/**
 * 可信反向代理客户端 IP 解析器（面向政务内网 Nginx / SLB / Keepalived 转发场景）。
 *
 * <p>安全策略：
 * <ul>
 *   <li>仅当直连对端 IP 命中 {@code CDC_TRUSTED_PROXIES}（支持精确 IP 或 IPv4/IPv6 CIDR）时，才解析 {@code X-Forwarded-For}。
 *   <li>采用“从右向左跳过可信代理、取首个非可信 IP”算法，防御客户端伪造头部前缀绕过登录限流。
 *   <li>未配置可信代理或头部非法时，始终回退到直连 Socket 对端地址（fail-closed）。
 * </ul>
 */
public final class TrustedProxyResolver {

    private record CidrRule(byte[] network, int prefixBits) {
        boolean matches(InetAddress address) {
            byte[] candidate = address.getAddress();
            if (candidate.length != network.length) {
                return false;
            }
            int fullBytes = prefixBits / 8;
            int remainingBits = prefixBits % 8;
            for (int i = 0; i < fullBytes; i++) {
                if (candidate[i] != network[i]) {
                    return false;
                }
            }
            if (remainingBits > 0) {
                int mask = (0xFF << (8 - remainingBits)) & 0xFF;
                return (candidate[fullBytes] & mask) == (network[fullBytes] & mask);
            }
            return true;
        }
    }

    private final List<CidrRule> rules;

    public static TrustedProxyResolver fromEnvironment() {
        return new TrustedProxyResolver(System.getenv("CDC_TRUSTED_PROXIES"));
    }

    public TrustedProxyResolver(String spec) {
        List<CidrRule> parsed = new ArrayList<>();
        if (spec != null && !spec.isBlank()) {
            for (String token : spec.split(",")) {
                String trimmed = token.trim();
                if (trimmed.isEmpty()) continue;
                parsed.add(parseRule(trimmed));
            }
        }
        this.rules = List.copyOf(parsed);
    }

    private static CidrRule parseRule(String entry) {
        int slash = entry.indexOf('/');
        String ipPart = slash >= 0 ? entry.substring(0, slash).trim() : entry;
        InetAddress addr = parseLiteralAddress(ipPart);
        if (addr == null) {
            throw new IllegalArgumentException("非法的 CDC_TRUSTED_PROXIES 地址: " + entry);
        }
        int maxBits = addr.getAddress().length * 8;
        int prefixBits = maxBits;
        if (slash >= 0) {
            try {
                prefixBits = Integer.parseInt(entry.substring(slash + 1).trim());
            } catch (NumberFormatException e) {
                throw new IllegalArgumentException("非法的 CIDR 前缀长度: " + entry, e);
            }
            if (prefixBits < 0 || prefixBits > maxBits) {
                throw new IllegalArgumentException("CIDR 前缀长度越界: " + entry);
            }
        }
        return new CidrRule(addr.getAddress(), prefixBits);
    }

    public boolean isTrustedProxy(String ip) {
        if (rules.isEmpty() || ip == null || ip.isBlank()) {
            return false;
        }
        InetAddress addr = parseLiteralAddress(ip.trim());
        if (addr == null) {
            return false;
        }
        for (CidrRule rule : rules) {
            if (rule.matches(addr)) {
                return true;
            }
        }
        return false;
    }

    /** 解析真实客户端 IP；直连 IP 不在可信代理白名单内时忽略 {@code X-Forwarded-For}。 */
    public String resolveClientIp(String remoteIp, String xForwardedFor) {
        String direct = remoteIp == null ? "unknown" : remoteIp.trim();
        if (!isTrustedProxy(direct) || xForwardedFor == null || xForwardedFor.isBlank()) {
            return direct;
        }
        String[] hops = xForwardedFor.split(",");
        for (int i = hops.length - 1; i >= 0; i--) {
            String hop = hops[i].trim();
            if (hop.isEmpty()) continue;
            InetAddress addr = parseLiteralAddress(hop);
            if (addr == null) {
                return direct;
            }
            if (!isTrustedProxy(hop)) {
                return addr.getHostAddress();
            }
        }
        return direct;
    }

    /** 仅解析字面 IPv4/IPv6 地址，绝不触发 DNS 查询。 */
    private static InetAddress parseLiteralAddress(String value) {
        if (value == null || value.isEmpty() || value.length() > 64) {
            return null;
        }
        String normalized = value;
        if (normalized.startsWith("[") && normalized.endsWith("]")) {
            normalized = normalized.substring(1, normalized.length() - 1);
        }
        if (!normalized.matches("[0-9a-fA-F.:]+")) {
            return null;
        }
        try {
            return InetAddress.getByName(normalized);
        } catch (UnknownHostException e) {
            return null;
        }
    }
}
