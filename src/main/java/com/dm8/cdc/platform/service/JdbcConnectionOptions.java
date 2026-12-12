package com.dm8.cdc.platform.service;

import com.dm8.cdc.platform.model.PlatformModels.DataSourceConfig;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/** Operator-configurable JDBC properties. Endpoint and credentials remain separate fields. */
final class JdbcConnectionOptions {
    private static final Set<String> MYSQL = Set.of(
            "connectTimeout",
            "socketTimeout",
            "sslMode",
            "tcpKeepAlive",
            "rewriteBatchedStatements",
            "characterEncoding",
            "allowPublicKeyRetrieval");
    private static final Set<String> POSTGRES = Set.of(
            "connectTimeout", "socketTimeout", "sslmode", "tcpKeepAlive", "ApplicationName", "reWriteBatchedInserts");
    private static final Set<String> SQLSERVER = Set.of(
            "loginTimeout",
            "socketTimeout",
            "encrypt",
            "trustServerCertificate",
            "applicationName",
            "multiSubnetFailover",
            "hostNameInCertificate");
    private static final Set<String> DAMENG = Set.of("connectTimeout", "socketTimeout", "sessionTimeout", "appName");
    private static final Set<String> ORACLE = Set.of("oracle.net.CONNECT_TIMEOUT", "oracle.jdbc.ReadTimeout");
    private static final Set<String> DB2 = Set.of("loginTimeout", "blockingReadConnectionTimeout", "sslConnection");

    private JdbcConnectionOptions() {}

    static Map<String, String> normalized(DataSourceConfig source) {
        if (source.jdbcParameters == null || source.jdbcParameters.isEmpty()) return Map.of();
        String type = source.type == null ? "" : source.type.strip().toLowerCase(Locale.ROOT);
        Set<String> supported =
                switch (type) {
                    case "mysql", "mariadb", "oceanbase", "tidb", "vitess", "starrocks", "doris" -> MYSQL;
                    case "postgres", "postgresql", "kingbase" -> POSTGRES;
                    case "sqlserver" -> SQLSERVER;
                    case "dameng" -> DAMENG;
                    case "oracle" -> ORACLE;
                    case "db2" -> DB2;
                    default -> Set.of();
                };
        var result = new TreeMap<String, String>();
        source.jdbcParameters.forEach((key, value) -> {
            String canonical = supported.stream()
                    .filter(option -> option.equalsIgnoreCase(key))
                    .findFirst()
                    .orElseThrow(() -> new IllegalArgumentException("当前数据源不支持该 JDBC 参数，可用参数："
                            + String.join(", ", supported.stream().sorted().toList())));
            if (value == null || !value.matches("[A-Za-z0-9_.-]{1,128}")) {
                throw new IllegalArgumentException("JDBC 参数值只能包含字母、数字、下划线、点和连字符：" + canonical);
            }
            if (result.putIfAbsent(canonical, value) != null) {
                throw new IllegalArgumentException("重复的 JDBC 参数：" + canonical);
            }
        });
        return result;
    }

    static String merge(DataSourceConfig source, String url) {
        var overrides = normalized(source);
        if (overrides.isEmpty()) return url;
        boolean semicolon = url.startsWith("jdbc:sqlserver:") || url.startsWith("jdbc:db2:");
        String marker = url.startsWith("jdbc:db2:") ? ":" : semicolon ? ";" : "?";
        String separator = semicolon ? ";" : "&";
        int delimiter = url.indexOf(marker, url.indexOf("://") + 3);
        if (url.startsWith("jdbc:db2:")) delimiter = url.indexOf(':', url.lastIndexOf('/') + 1);
        String base = delimiter < 0 ? url : url.substring(0, delimiter);
        var parameters = new java.util.LinkedHashMap<String, String>();
        if (delimiter >= 0) {
            for (String pair : url.substring(delimiter + 1).split(separator)) {
                int equals = pair.indexOf('=');
                if (equals > 0) parameters.put(pair.substring(0, equals), pair.substring(equals + 1));
            }
        }
        parameters.putAll(overrides);
        String joined = String.join(
                separator,
                parameters.entrySet().stream()
                        .map(entry -> entry.getKey() + "=" + entry.getValue())
                        .toList());
        return base + marker + joined + (url.startsWith("jdbc:db2:") ? ";" : "");
    }
}
