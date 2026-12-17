package com.dm8.cdc.platform.service;

import com.dm8.cdc.platform.model.PlatformModels;
import com.dm8.cdc.sink.jdbc.JdbcDialect;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.sql.CallableStatement;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * 全库种（6 大数据库）CDC/Binlog 前置参数体检、元数据探查与目标表数据核验服务。
 *
 * <p>
 * 【各库体检项速查（供运维排障参考）】
 * <ul>
 * <li><b>达梦 8</b>：检查
 * {@code ARCH_MODE=Y}、{@code RLOG_APPEND_LOGIC=2}、{@code V$ARCHIVED_LOG}、{@code DBMS_LOGMNR}
 * 实测调用。
 * <li><b>MySQL</b>：检查
 * {@code log_bin=ON}、{@code binlog_format=ROW}、{@code binlog_row_image=FULL}、复制授权。
 * <li><b>PostgreSQL / 人大金仓</b>：检查
 * {@code wal_level=logical}、{@code max_replication_slots}、{@code max_wal_senders}、{@code REPLICATION}
 * 角色权限。
 * <li><b>SQL Server</b>：检查 {@code sys.databases.is_cdc_enabled=1}、已开启表级 CDC
 * 数量、SQL Server Agent 状态。
 * <li><b>StarRocks</b>：检查 FE/BE 存活节点与副本数建议，并通过禁用自动跳转的 HTTP 探测识别 FE 8030 重定向到
 * {@code 127.0.0.1:8040} 的跨主机写入陷阱。
 * </ul>
 * <p>
 * 每项未通过检查均自动附带精确的 {@code fixSql} 修复指引，直接展示在 Web 控制台和 CLI 预检输出中。
 */
public class DiagnosticService {

    static {
        for (String drv : new String[] {
            "dm.jdbc.driver.DmDriver",
            "com.mysql.cj.jdbc.Driver",
            "org.postgresql.Driver",
            "com.microsoft.sqlserver.jdbc.SQLServerDriver",
            "com.kingbase8.Driver"
        }) {
            try {
                Class.forName(drv);
            } catch (ClassNotFoundException ignored) {
            }
        }
    }

    public static class CheckItem {
        public String key;
        public String title;
        public String status; // PASS, WARN, FAIL
        public String value;
        public String message;
        public String fixSql;

        public CheckItem() {}

        public CheckItem(String key, String title, String status, String value, String message, String fixSql) {
            this.key = key;
            this.title = title;
            this.status = status;
            this.value = value;
            this.message = message;
            this.fixSql = fixSql;
        }
    }

    public static class DiagnosticReport {
        public boolean ok;
        public boolean cdcReady;
        public String type;
        public String version;
        public String summary;
        public List<CheckItem> checks = new ArrayList<>();
        public Map<String, Object> extra = new LinkedHashMap<>();
    }

    /**
     * Unified dispatcher for testing & diagnosing any supported datasource type.
     */
    public DiagnosticReport checkDataSource(PlatformModels.DataSourceConfig ds) {
        String type = ds.type == null ? "" : ds.type.trim().toLowerCase(Locale.ROOT);
        switch (type) {
            case "mongodb":
                return checkMongo(ds);
            case "oracle":
            case "kafka":
            case "doris":
            case "oceanbase":
            case "tidb":
            case "db2":
            case "vitess":
                return checkConnectivity(ds, type);
            case "elasticsearch":
            case "fluss":
            case "hudi":
            case "iceberg":
            case "paimon":
            case "maxcompute":
                return checkServiceEndpoints(ds, type);
            case "dameng":
                return checkDameng(ds.host, ds.port, ds.username, ds.password, buildJdbcUrl(ds));
            case "starrocks":
                return checkStarRocks(ds.host, ds.port, ds.loadUrl, ds.username, ds.password, buildJdbcUrl(ds));
            case "mariadb":
            case "mysql":
                return checkMySql(
                        ds.host,
                        ds.port,
                        ds.databaseName,
                        ds.username,
                        ds.password,
                        serverTimeZone(ds),
                        buildJdbcUrl(ds));
            case "postgres":
            case "postgresql":
                return checkPgCompatible(
                        "postgres",
                        "PostgreSQL",
                        ds.host,
                        ds.port,
                        ds.databaseName == null || ds.databaseName.isBlank() ? "postgres" : ds.databaseName,
                        ds.username,
                        ds.password,
                        serverTimeZone(ds),
                        buildJdbcUrl(ds));
            case "sqlserver":
                return checkSqlServer(ds.host, ds.port, ds.databaseName, ds.username, ds.password, buildJdbcUrl(ds));
            case "kingbase":
                return checkPgCompatible(
                        "kingbase",
                        "人大金仓 KingbaseES",
                        ds.host,
                        ds.port,
                        ds.databaseName == null || ds.databaseName.isBlank() ? "test" : ds.databaseName,
                        ds.username,
                        ds.password,
                        serverTimeZone(ds),
                        buildJdbcUrl(ds));
            default:
                DiagnosticReport r = new DiagnosticReport();
                r.type = type;
                r.ok = false;
                r.cdcReady = false;
                r.summary = "不支持的数据源类型: " + ds.type;
                return r;
        }
    }

    enum RestoreSlotStatus {
        RETAINED,
        MISSING,
        ACTIVE,
        INVALID,
        UNAVAILABLE
    }

    RestoreSlotStatus restoreSlotStatus(PlatformModels.DataSourceConfig source, String type, String slot) {
        boolean kingbase = "kingbase".equals(type);
        String expectedPlugin = kingbase ? "syslogical_output" : "pgoutput";
        List<String> catalogs =
                kingbase ? List.of("sys_replication_slots", "pg_replication_slots") : List.of("pg_replication_slots");
        try (var connection = DriverManager.getConnection(buildJdbcUrl(source), source.username, source.password)) {
            for (String catalog : catalogs) {
                try (var statement =
                        connection.prepareStatement("SELECT database = current_database(), plugin, active, "
                                + "restart_lsn FROM " + catalog + " WHERE slot_name = ?")) {
                    statement.setQueryTimeout(5);
                    statement.setString(1, slot);
                    try (var rows = statement.executeQuery()) {
                        if (!rows.next()) return RestoreSlotStatus.MISSING;
                        if (!rows.getBoolean(1)
                                || !expectedPlugin.equals(rows.getString(2))
                                || rows.getString(4) == null) return RestoreSlotStatus.INVALID;
                        return rows.getBoolean(3) ? RestoreSlotStatus.ACTIVE : RestoreSlotStatus.RETAINED;
                    }
                } catch (SQLException e) {
                    if (!"42P01".equals(e.getSQLState())) return RestoreSlotStatus.UNAVAILABLE;
                }
            }
        } catch (SQLException e) {
            return RestoreSlotStatus.UNAVAILABLE;
        }
        return RestoreSlotStatus.UNAVAILABLE;
    }

    private DiagnosticReport checkMongo(PlatformModels.DataSourceConfig ds) {
        DiagnosticReport report = new DiagnosticReport();
        report.type = "mongodb";
        try (var client = openMongo(ds)) {
            var hello = client.getDatabase("admin").runCommand(new org.bson.Document("hello", 1));
            report.ok = true;
            report.cdcReady = hello.getString("setName") != null;
            report.summary =
                    report.cdcReady ? "MongoDB 副本集可连接，Change Streams 权限需在联调作业中确认" : "MongoDB 可连接，但当前入口未识别为副本集成员";
        } catch (com.mongodb.MongoException e) {
            report.summary = "MongoDB 连接或认证失败 (" + e.getClass().getSimpleName() + ")";
        }
        return report;
    }

    private static com.mongodb.client.MongoClient openMongo(PlatformModels.DataSourceConfig ds) {
        validateDataSourceConfig(ds);
        var settings = com.mongodb.MongoClientSettings.builder()
                .applyConnectionString(new com.mongodb.ConnectionString("mongodb://" + ds.host.trim() + ":" + ds.port))
                .applyToClusterSettings(
                        cluster -> cluster.serverSelectionTimeout(5, java.util.concurrent.TimeUnit.SECONDS))
                .applyToSocketSettings(socket -> socket.readTimeout(5, java.util.concurrent.TimeUnit.SECONDS));
        if (ds.username != null && !ds.username.isBlank()) {
            settings.credential(com.mongodb.MongoCredential.createCredential(
                    ds.username, "admin", (ds.password == null ? "" : ds.password).toCharArray()));
        }
        return com.mongodb.client.MongoClients.create(settings.build());
    }

    public record ReplicationEndpoint(String host, int port) {}

    public static ReplicationEndpoint oceanBaseReplicationEndpoint(String address) {
        return hostPortEndpoint(address, "OceanBase Binlog 接入地址须为 host:port");
    }

    public static ReplicationEndpoint hostPortEndpoint(String address, String message) {
        if (address == null || !address.trim().matches("[A-Za-z0-9._-]+:[0-9]{1,5}")) {
            throw new IllegalArgumentException(message);
        }
        String[] parts = address.trim().split(":");
        int port = Integer.parseInt(parts[1]);
        validateHostAndPort(parts[0], port);
        return new ReplicationEndpoint(parts[0], port);
    }

    /** Normalizes a comma-separated TiKV PD address list. */
    public static String tiDbPdAddresses(String addresses) {
        if (addresses == null || addresses.isBlank()) {
            throw new IllegalArgumentException("TiDB CDC 需要填写 PD 地址（host:port，多个用逗号分隔）");
        }
        List<String> normalized = new ArrayList<>();
        for (String address : addresses.split(",", -1)) {
            var endpoint = hostPortEndpoint(address, "PD 地址须为 host:port，多个用逗号分隔");
            normalized.add(endpoint.host() + ":" + endpoint.port());
        }
        return String.join(",", normalized);
    }

    private static List<ReplicationEndpoint> auxiliaryEndpoints(PlatformModels.DataSourceConfig ds, String type) {
        if ("vitess".equals(type)) {
            return List.of(hostPortEndpoint(ds.loadUrl, "Vitess VTGate gRPC 地址须为 host:port"));
        }
        if (ConnectorTypes.isTiDbCdc(ds)) {
            List<ReplicationEndpoint> endpoints = new ArrayList<>();
            for (String address : tiDbPdAddresses(ds.loadUrl).split(",")) {
                endpoints.add(hostPortEndpoint(address, "PD 地址须为 host:port"));
            }
            return endpoints;
        }
        return List.of();
    }

    private static String unreachable(List<ReplicationEndpoint> endpoints) {
        for (var endpoint : endpoints) {
            try (java.net.Socket socket = new java.net.Socket()) {
                socket.connect(new java.net.InetSocketAddress(endpoint.host(), endpoint.port()), 3000);
            } catch (java.io.IOException e) {
                return endpoint.host() + ":" + endpoint.port();
            }
        }
        return null;
    }

    /** Lakehouse, search and cloud targets have no JDBC endpoint; check reachable service ports only. */
    private DiagnosticReport checkServiceEndpoints(PlatformModels.DataSourceConfig ds, String type) {
        DiagnosticReport report = new DiagnosticReport();
        report.type = type;
        try {
            validateDataSourceConfig(ds);
            List<ReplicationEndpoint> endpoints = new ArrayList<>();
            if ("maxcompute".equals(type)) {
                var uri = java.net.URI.create(ds.uri.trim());
                endpoints.add(new ReplicationEndpoint(
                        uri.getHost(),
                        uri.getPort() > 0 ? uri.getPort() : ("https".equalsIgnoreCase(uri.getScheme()) ? 443 : 80)));
            } else if (ds.host != null && !ds.host.isBlank()) {
                endpoints.add(new ReplicationEndpoint(ds.host.trim(), ds.port));
            }
            String failed = unreachable(endpoints);
            report.ok = failed == null;
            report.summary = failed != null
                    ? "端口不可达: " + failed
                    : endpoints.isEmpty() ? "配置格式有效（文件系统 Catalog），仓库路径与写入权限在作业运行时验证" : "服务端口可达，认证与写入权限在作业运行时验证";
        } catch (Exception e) {
            report.summary = "连接检查失败: " + e.getMessage();
        }
        return report;
    }

    private DiagnosticReport checkConnectivity(PlatformModels.DataSourceConfig ds, String type) {
        DiagnosticReport report = new DiagnosticReport();
        report.type = type;
        try {
            validateDataSourceConfig(ds);
            if (!"kafka".equals(type)) {
                try (Connection conn = DriverManager.getConnection(buildJdbcUrl(ds), ds.username, ds.password)) {
                    report.ok = conn.isValid(5);
                    report.summary = !report.ok
                            ? "JDBC 连接验证失败"
                            : "oracle".equals(type)
                                    ? "Oracle JDBC 可连接，尚未验证 LogMiner 权限"
                                    : "db2".equals(type) ? "Db2 JDBC 可连接，CDC 需要已启用 ASN 捕获程序的源表" : "目标库 JDBC 可连接";
                }
                String failed = report.ok ? unreachable(auxiliaryEndpoints(ds, type)) : null;
                if (failed != null) {
                    report.ok = false;
                    report.summary = "SQL 端口可连接，但 CDC 端点不可达: " + failed;
                    return report;
                }
                if (report.ok && ("vitess".equals(type) || ConnectorTypes.isTiDbCdc(ds))) {
                    report.summary = "SQL 端口与 CDC 端点均可达，读取权限需通过联调作业确认";
                }
                if (report.ok && "oceanbase".equals(type) && ds.loadUrl != null && !ds.loadUrl.isBlank()) {
                    var endpoint = oceanBaseReplicationEndpoint(ds.loadUrl);
                    try (java.net.Socket socket = new java.net.Socket()) {
                        socket.connect(new java.net.InetSocketAddress(endpoint.host(), endpoint.port()), 3000);
                    } catch (java.io.IOException e) {
                        report.ok = false;
                        report.summary = "OceanBase SQL 可连接，但 Binlog 接入端口不可达";
                        return report;
                    }
                    report.summary = "OceanBase SQL 可连接，Binlog 接入端口可达，复制权限需通过联调作业确认";
                }
                if (report.ok && "doris".equals(type)) {
                    String[] fe = ds.loadUrl.trim().split(":");
                    try (java.net.Socket socket = new java.net.Socket()) {
                        socket.connect(new java.net.InetSocketAddress(fe[0], Integer.parseInt(fe[1])), 3000);
                    } catch (java.io.IOException e) {
                        report.ok = false;
                        report.summary = "Doris JDBC 可连接，但 FE HTTP 端口不可达";
                        return report;
                    }
                    report.summary = "Doris JDBC 可连接，FE HTTP 端口可达";
                }
            } else {
                try (java.net.Socket socket = new java.net.Socket()) {
                    socket.connect(new java.net.InetSocketAddress(ds.host.trim(), ds.port), 3000);
                    report.ok = true;
                    report.summary = "Kafka 端口可达，尚未验证协议及 Topic 权限";
                }
            }
        } catch (Exception e) {
            report.summary = "连接检查失败: " + e.getMessage();
        }
        return report;
    }

    private static final java.util.regex.Pattern SAFE_HOST_PATTERN =
            java.util.regex.Pattern.compile("^[A-Za-z0-9._:\\[\\]-]{1,253}$");
    private static final java.util.regex.Pattern SAFE_DB_PATTERN =
            java.util.regex.Pattern.compile("^[A-Za-z0-9_$-]{1,128}$");
    private static final java.util.regex.Pattern SAFE_LOAD_URL_PATTERN =
            java.util.regex.Pattern.compile("^(https?://)?[A-Za-z0-9._:\\[\\]-]{1,253}(:[0-9]{1,5})?$");

    /** 严格校验数据源连接参数，阻断 JDBC URL 参数注入与非法协议 SSRF。 */
    public static void validateDataSourceConfig(PlatformModels.DataSourceConfig ds) {
        if (ds == null) {
            throw new IllegalArgumentException("数据源配置不能为空");
        }
        serverTimeZone(ds);
        SourceConnectorManager.validateSelection(ds);
        validateConnectionSettings(ds);
    }

    /**
     * 仅校验连接参数，不校验采集引擎选择。配置导入用它保留已弃用的达梦 LogMiner 数据源：
     * 连接参数仍须安全，弃用提示在启动任务时给出。
     */
    public static void validateConnectionSettings(PlatformModels.DataSourceConfig ds) {
        if (ds == null) {
            throw new IllegalArgumentException("数据源配置不能为空");
        }
        JdbcConnectionOptions.normalized(ds);
        String type = ds.type == null ? "" : ds.type.trim().toLowerCase(Locale.ROOT);
        boolean uriSink = ConnectorTypes.URI_SINKS.contains(type);
        if (!uriSink || (ds.host != null && !ds.host.isBlank())) {
            validateHostAndPort(ds.host, ds.port);
        }
        if (uriSink) {
            validateUri(ds.uri, type);
        }
        if (java.util.Set.of("db2", "vitess", "maxcompute").contains(type)
                && (ds.databaseName == null || ds.databaseName.isBlank())) {
            throw new IllegalArgumentException(
                    "vitess".equals(type)
                            ? "请填写 Vitess Keyspace"
                            : "maxcompute".equals(type) ? "请填写 MaxCompute 项目名" : "请填写 Db2 数据库名");
        }
        if ("maxcompute".equals(type) && (ds.username == null || ds.username.isBlank())) {
            throw new IllegalArgumentException("请填写 MaxCompute AccessKey ID");
        }
        if ("elasticsearch".equals(type)
                && ds.databaseName != null
                && !ds.databaseName.isBlank()
                && !java.util.Set.of("6", "7", "8").contains(ds.databaseName.trim())) {
            throw new IllegalArgumentException("Elasticsearch 主版本须为 6、7 或 8");
        }
        if ("vitess".equals(type) || ConnectorTypes.isTiDbCdc(ds)) {
            auxiliaryEndpoints(ds, type);
        }
        if ("mongodb".equalsIgnoreCase(ds.type)
                && (ds.databaseName == null || !ds.databaseName.trim().matches("[A-Za-z0-9_-]+"))) {
            throw new IllegalArgumentException("请填写 MongoDB 数据库名（字母、数字、下划线或连字符）");
        }
        if ("kafka".equalsIgnoreCase(ds.type)) {
            String topic = ds.databaseName == null ? "" : ds.databaseName.trim();
            if (!topic.matches("[A-Za-z0-9._-]{1,249}") || ".".equals(topic) || "..".equals(topic)) {
                throw new IllegalArgumentException("请填写有效的 Kafka Topic");
            }
        } else if (ds.databaseName != null && !ds.databaseName.isBlank()) {
            validateDatabaseName(ds.databaseName.trim());
        }
        if ("oceanbase".equalsIgnoreCase(ds.type) && ds.loadUrl != null && !ds.loadUrl.isBlank()) {
            oceanBaseReplicationEndpoint(ds.loadUrl);
        }
        if ("doris".equalsIgnoreCase(ds.type)
                && (ds.loadUrl == null || !ds.loadUrl.trim().matches("[A-Za-z0-9._-]+:[0-9]{1,5}"))) {
            throw new IllegalArgumentException("Doris FE HTTP 地址须为 host:port");
        }
        if ("doris".equalsIgnoreCase(ds.type)) {
            String[] fe = ds.loadUrl.trim().split(":");
            validateHostAndPort(fe[0], Integer.parseInt(fe[1]));
        }
        if (ds.loadUrl != null && !ds.loadUrl.isBlank() && !ConnectorTypes.isTiDbCdc(ds)) {
            validateLoadUrl(ds.loadUrl.trim());
        }
    }

    private static final java.util.regex.Pattern SAFE_URI_PATTERN =
            java.util.regex.Pattern.compile("^[A-Za-z0-9._~:/\\\\@%+=,-]{1,1024}$");

    /** Warehouse paths and service endpoints are written verbatim into the pipeline definition. */
    static void validateUri(String uri, String type) {
        if (uri == null || !SAFE_URI_PATTERN.matcher(uri.trim()).matches()) {
            throw new IllegalArgumentException(
                    "maxcompute".equals(type)
                            ? "请填写 MaxCompute Endpoint（http(s):// 开头）"
                            : "请填写仓库路径（本地路径或 hdfs://、s3://、oss:// 等 URI）");
        }
        if ("maxcompute".equals(type) && !uri.trim().matches("(?i)https?://.+")) {
            throw new IllegalArgumentException("MaxCompute Endpoint 须以 http:// 或 https:// 开头");
        }
    }

    public static void validateHostAndPort(String host, int port) {
        if (host == null || !SAFE_HOST_PATTERN.matcher(host.trim()).matches()) {
            throw new IllegalArgumentException("非法主机地址（仅允许域名或 IP，禁止包含路径/查询参数字符）");
        }
        if (port < 1 || port > 65535) {
            throw new IllegalArgumentException("端口号必须在 1-65535 之间");
        }
    }

    public static void validateDatabaseName(String dbName) {
        if (dbName != null
                && !dbName.isBlank()
                && !SAFE_DB_PATTERN.matcher(dbName.trim()).matches()) {
            throw new IllegalArgumentException("非法数据库名（仅允许字母、数字、下划线、$、-）");
        }
    }

    public static void validateLoadUrl(String loadUrl) {
        if (!SAFE_LOAD_URL_PATTERN.matcher(loadUrl.trim()).matches()) {
            throw new IllegalArgumentException("非法 Stream Load 地址格式（仅允许 http(s)://host:port 或 host:port）");
        }
    }

    public static String serverTimeZone(PlatformModels.DataSourceConfig ds) {
        String zone =
                ds.serverTimeZone == null || ds.serverTimeZone.isBlank() ? "Asia/Shanghai" : ds.serverTimeZone.trim();
        if (zone.length() > 100 || !zone.matches("[A-Za-z0-9_+:/-]+"))
            throw new IllegalArgumentException("Invalid server time zone");
        try {
            java.time.ZoneId.of(zone);
        } catch (java.time.DateTimeException e) {
            throw new IllegalArgumentException("Invalid server time zone: " + zone, e);
        }
        return zone;
    }

    private static String jdbcZone(String zone) {
        return "Asia/Shanghai".equals(zone)
                ? zone
                : java.net.URLEncoder.encode(zone, java.nio.charset.StandardCharsets.UTF_8);
    }

    static boolean matchesOffset(String zone, long actualSeconds, java.time.Instant instant) {
        return java.time.ZoneId.of(zone).getRules().getOffset(instant).getTotalSeconds() == actualSeconds;
    }

    public static String buildJdbcUrl(PlatformModels.DataSourceConfig ds) {
        validateDataSourceConfig(ds);
        return JdbcConnectionOptions.merge(ds, baseJdbcUrl(ds));
    }

    private static String baseJdbcUrl(PlatformModels.DataSourceConfig ds) {
        String host = ds.host.trim();
        String type = ds.type == null ? "" : ds.type.trim().toLowerCase(Locale.ROOT);
        String db = ds.databaseName == null ? "" : ds.databaseName.trim();
        switch (type) {
            case "oracle":
                if (db.isEmpty()) {
                    throw new IllegalArgumentException("请填写 Oracle 服务名");
                }
                return String.format("jdbc:oracle:thin:@//%s:%d/%s", host, ds.port, db);
            case "dameng":
                return String.format("jdbc:dm://%s:%d?zeroDateTimeBehavior=convertToNull", host, ds.port);
            case "db2":
                return String.format("jdbc:db2://%s:%d/%s", host, ds.port, db);
            case "vitess":
            case "oceanbase":
            case "tidb":
            case "mariadb":
            case "mysql":
                return String.format(
                        "jdbc:mysql://%s:%d/%s?useSSL=false&allowPublicKeyRetrieval=true&allowLoadLocalInfile=false&allowUrlInLocalInfile=false&autoDeserialize=false&rewriteBatchedStatements=true&serverTimezone=%s&characterEncoding=utf8",
                        host, ds.port, db, jdbcZone(serverTimeZone(ds)));
            case "doris":
            case "starrocks":
                return String.format(
                        "jdbc:mysql://%s:%d/%s?useSSL=false&allowPublicKeyRetrieval=true&allowLoadLocalInfile=false&autoDeserialize=false&serverTimezone=%s",
                        host, ds.port, db, jdbcZone(serverTimeZone(ds)));
            case "postgres":
            case "postgresql":
                return String.format(
                        "jdbc:postgresql://%s:%d/%s?reWriteBatchedInserts=true",
                        host, ds.port, db.isEmpty() ? "postgres" : db);
            case "kingbase":
                return String.format(
                        "jdbc:kingbase8://%s:%d/%s?reWriteBatchedInserts=true",
                        host, ds.port, db.isEmpty() ? "test" : db);
            case "sqlserver":
                StringBuilder sb = new StringBuilder();
                sb.append(String.format("jdbc:sqlserver://%s:%d", host, ds.port));
                if (!db.isEmpty()) {
                    sb.append(";databaseName=").append(db);
                }
                sb.append(";encrypt=false;trustServerCertificate=true");
                return sb.toString();
            default:
                throw new IllegalArgumentException("Unsupported datasource type: " + ds.type);
        }
    }

    // -------------------------------------------------------------------------
    // 1. Dameng 8 CDC Diagnostics
    // -------------------------------------------------------------------------

    public DiagnosticReport checkDameng(String host, int port, String username, String password) {
        return checkDameng(host, port, username, password, String.format("jdbc:dm://%s:%d", host, port));
    }

    private DiagnosticReport checkDameng(String host, int port, String username, String password, String jdbcUrl) {
        DiagnosticReport report = new DiagnosticReport();
        report.type = "dameng";

        try (Connection conn = DriverManager.getConnection(jdbcUrl, username, password)) {
            report.ok = true;
            Statement st = conn.createStatement();

            StringBuilder ver = new StringBuilder();
            try (ResultSet rs = st.executeQuery("SELECT BANNER FROM V$VERSION")) {
                while (rs.next()) {
                    if (ver.length() > 0) ver.append(" | ");
                    ver.append(rs.getString(1));
                }
            }
            report.version = ver.toString();
            report.checks.add(
                    new CheckItem("connectivity", "JDBC 连通性与版本", "PASS", report.version, "成功连接达梦 8 数据库", null));

            String archMode = "N";
            try (ResultSet rs = st.executeQuery("SELECT ARCH_MODE FROM V$DATABASE")) {
                if (rs.next()) archMode = rs.getString(1);
            }
            boolean archOk = "Y".equalsIgnoreCase(archMode);
            report.checks.add(
                    new CheckItem(
                            "arch_mode",
                            "归档日志模式 (ARCH_MODE / 等同 Binlog)",
                            archOk ? "PASS" : "FAIL",
                            archMode,
                            archOk ? "已开启归档日志，满足 CDC 实时挖掘基础条件" : "未开启归档模式！达梦 8 必须开启归档日志才能使用 LogMiner 实时同步。",
                            archOk
                                    ? null
                                    : "ALTER DATABASE MOUNT;\nALTER DATABASE ARCHIVELOG;\nALTER DATABASE ADD ARCHIVELOG 'DEST=/opt/dmdbms/data/DAMENG/arch, TYPE=LOCAL, FILE_SIZE=1024, SPACE_LIMIT=20480';\nALTER DATABASE OPEN;"));

            Map<String, String> iniParams = new LinkedHashMap<>();
            try (ResultSet rs = st.executeQuery(
                    "SELECT PARA_NAME, PARA_VALUE FROM V$DM_INI WHERE PARA_NAME IN ('ARCH_INI','RLOG_APPEND_LOGIC','COMPATIBLE_MODE','ENABLE_FLASHBACK')")) {
                while (rs.next()) iniParams.put(rs.getString(1), rs.getString(2));
            }
            String rlogLogic = iniParams.getOrDefault("RLOG_APPEND_LOGIC", "0");
            boolean rlogOk = "1".equals(rlogLogic) || "2".equals(rlogLogic);
            boolean rlogBest = "2".equals(rlogLogic);
            report.checks.add(new CheckItem(
                    "rlog_append_logic",
                    "逻辑附加日志 (RLOG_APPEND_LOGIC)",
                    rlogBest ? "PASS" : (rlogOk ? "WARN" : "FAIL"),
                    rlogLogic,
                    rlogBest
                            ? "RLOG_APPEND_LOGIC=2（推荐值），完整记录前镜像与行变更，支持 INSERT/UPDATE/DELETE"
                            : (rlogOk ? "当前值为 1，建议设为 2 以输出完整前镜像" : "未开启逻辑附加日志！LogMiner 无法解析行级 DML 变更。"),
                    rlogBest ? null : "SP_SET_PARA_VALUE(1, 'RLOG_APPEND_LOGIC', 2);"));

            // The Debezium DM connector snapshots with SELECT ... AS OF SCN, a flashback query.
            boolean flashbackOn = "1".equals(iniParams.get("ENABLE_FLASHBACK"));
            report.checks.add(new CheckItem(
                    "enable_flashback",
                    "闪回查询 (ENABLE_FLASHBACK)",
                    flashbackOn ? "PASS" : "WARN",
                    iniParams.getOrDefault("ENABLE_FLASHBACK", "未知"),
                    flashbackOn
                            ? "已开启闪回，Debezium 全量快照可按起始 SCN 一致读取"
                            : "未开启闪回！Debezium 采集的 initial 全量快照执行 SELECT ... AS OF SCN 会失败；仅用 latest-offset 增量或仅作目标库时不受影响。",
                    flashbackOn ? null : "SP_SET_PARA_VALUE(1, 'ENABLE_FLASHBACK', 1);"));

            long curLsn = 0;
            try (ResultSet rs = st.executeQuery("SELECT CUR_LSN FROM V$RLOG")) {
                if (rs.next()) curLsn = rs.getLong(1);
            }
            report.extra.put("currentScn", curLsn);

            String latestArchName = null;
            long latestArchNext = -1;
            try (ResultSet rs = st.executeQuery(
                    "SELECT NAME, NEXT_CHANGE# FROM V$ARCHIVED_LOG WHERE STATUS='A' ORDER BY FIRST_CHANGE# DESC FETCH FIRST 1 ROWS ONLY")) {
                if (rs.next()) {
                    latestArchName = rs.getString(1);
                    latestArchNext = rs.getLong(2);
                }
            } catch (SQLException ignored) {
            }
            boolean hasArchLog = latestArchName != null;
            report.checks.add(new CheckItem(
                    "archived_log",
                    "有效归档日志与最新 LSN 覆盖",
                    hasArchLog ? "PASS" : "FAIL",
                    hasArchLog
                            ? String.format("CUR_LSN=%d, 最新归档=%s (NEXT=%d)", curLsn, latestArchName, latestArchNext)
                            : "无有效归档日志",
                    hasArchLog ? "归档日志实时覆盖当前 LSN" : "未检测到有效归档日志",
                    hasArchLog ? null : "ALTER SYSTEM ARCHIVE LOG CURRENT;"));

            boolean logmnrValid = false;
            try (ResultSet rs = st.executeQuery(
                    "SELECT COUNT(*) FROM ALL_OBJECTS WHERE OBJECT_NAME = 'DBMS_LOGMNR' AND OBJECT_TYPE = 'PACKAGE' AND STATUS = 'VALID'")) {
                if (rs.next()) logmnrValid = rs.getInt(1) > 0;
            }
            boolean logmnrExecOk = false;
            String logmnrMsg = null;
            if (logmnrValid && hasArchLog) {
                try {
                    try (CallableStatement cs = conn.prepareCall("{call DBMS_LOGMNR.ADD_LOGFILE(?, 1)}")) {
                        cs.setString(1, latestArchName);
                        cs.execute();
                    }
                    try (CallableStatement cs =
                            conn.prepareCall("{call DBMS_LOGMNR.START_LOGMNR(STARTSCN => ?, OPTIONS => 2128)}")) {
                        cs.setLong(1, Math.max(0, curLsn - 10));
                        cs.execute();
                    }
                    try (ResultSet rs = st.executeQuery("SELECT COUNT(*) FROM V$LOGMNR_CONTENTS")) {
                        rs.next();
                        logmnrExecOk = true;
                        logmnrMsg = "DBMS_LOGMNR 实测调用成功，具备完整日志挖掘权限";
                    }
                } catch (SQLException e) {
                    logmnrMsg = "DBMS_LOGMNR 调用失败: " + e.getMessage();
                } finally {
                    try (CallableStatement cs = conn.prepareCall("{call DBMS_LOGMNR.END_LOGMNR()}")) {
                        cs.execute();
                    } catch (SQLException ignored) {
                    }
                }
            }
            report.checks.add(new CheckItem(
                    "dbms_logmnr",
                    "DBMS_LOGMNR 系统包与执行权限",
                    (logmnrValid && logmnrExecOk) ? "PASS" : "FAIL",
                    logmnrValid ? (logmnrExecOk ? "VALID & EXECUTABLE" : "NO_EXEC_PRIV") : "MISSING",
                    logmnrMsg != null ? logmnrMsg : "未检测到 DBMS_LOGMNR 系统包",
                    (logmnrValid && logmnrExecOk)
                            ? null
                            : "SP_CREATE_SYSTEM_PACKAGES(1, 'DBMS_LOGMNR');\nGRANT DBA TO \"" + username + "\";"));

            finalizeReport(report, "达梦 8 CDC 环境体检全部通过，可作为源库或目标库使用！", "达梦 8 存在未满足 CDC 源库的参数项（如仅作目标库仍可正常写入）。");
        } catch (Exception e) {
            failConnectivity(report, jdbcUrl, "连接达梦 8 失败: " + e.getMessage());
        }
        return report;
    }

    // -------------------------------------------------------------------------
    // 2. MySQL Binlog / CDC Diagnostics
    // -------------------------------------------------------------------------

    public DiagnosticReport checkMySql(String host, int port, String dbName, String username, String password) {
        return checkMySql(host, port, dbName, username, password, "Asia/Shanghai", null);
    }

    private DiagnosticReport checkMySql(
            String host, int port, String dbName, String username, String password, String zone, String configuredUrl) {
        DiagnosticReport report = new DiagnosticReport();
        report.type = "mysql";
        String jdbcUrl = configuredUrl != null
                ? configuredUrl
                : String.format(
                        "jdbc:mysql://%s:%d/%s?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=%s",
                        host, port, dbName == null ? "" : dbName.trim(), jdbcZone(zone));

        try (Connection conn = DriverManager.getConnection(jdbcUrl, username, password);
                Statement st = conn.createStatement()) {
            report.ok = true;
            try (ResultSet rs = st.executeQuery("SELECT VERSION()")) {
                if (rs.next()) report.version = rs.getString(1);
            }
            report.checks.add(new CheckItem(
                    "connectivity", "MySQL JDBC 连通性与版本", "PASS", "MySQL " + report.version, "成功连接 MySQL", null));

            try (ResultSet tz = st.executeQuery(
                    "SELECT @@global.time_zone, @@session.time_zone, @@system_time_zone, TIMESTAMPDIFF(SECOND, UTC_TIMESTAMP(), NOW())")) {
                if (tz.next()) {
                    long offset = tz.getLong(4);
                    boolean match = !tz.wasNull() && matchesOffset(zone, offset, java.time.Instant.now());
                    report.checks.add(new CheckItem(
                            "server_time_zone",
                            "MySQL 服务端时区",
                            match ? "PASS" : "FAIL",
                            "global=" + tz.getString(1) + ", session=" + tz.getString(2) + ", system=" + tz.getString(3)
                                    + ", offset=" + offset + "s",
                            match ? "当前偏移与配置 " + zone + " 一致（仍须核实 DST 规则）" : "请配置实际数据库时区，不要为适配任务修改生产数据库全局时区",
                            null));
                }
            } catch (SQLException e) {
                report.checks.add(
                        new CheckItem("server_time_zone", "MySQL 服务端时区", "WARN", "UNKNOWN", "无法读取实际时区，启动前请核实配置", null));
            }

            Map<String, String> vars = new LinkedHashMap<>();
            try (ResultSet rs = st.executeQuery(
                    "SHOW VARIABLES WHERE Variable_name IN ('log_bin','binlog_format','binlog_row_image','server_id','gtid_mode')")) {
                while (rs.next()) vars.put(rs.getString(1).toLowerCase(Locale.ROOT), rs.getString(2));
            }

            boolean logBin = "ON".equalsIgnoreCase(vars.get("log_bin")) || "1".equals(vars.get("log_bin"));
            report.checks.add(
                    new CheckItem(
                            "log_bin",
                            "Binlog 日志开关 (log_bin)",
                            logBin ? "PASS" : "FAIL",
                            vars.getOrDefault("log_bin", "OFF"),
                            logBin ? "已开启 Binlog" : "未开启 Binlog！MySQL 作为源库必须开启 log_bin。",
                            logBin
                                    ? null
                                    : "# 在 my.cnf [mysqld] 中添加并重启:\nserver-id = 1\nlog_bin = mysql-bin\nbinlog_format = ROW\nbinlog_row_image = FULL"));

            boolean rowFmt = "ROW".equalsIgnoreCase(vars.get("binlog_format"));
            report.checks.add(new CheckItem(
                    "binlog_format",
                    "Binlog 格式 (binlog_format)",
                    rowFmt ? "PASS" : "FAIL",
                    vars.getOrDefault("binlog_format", "UNKNOWN"),
                    rowFmt ? "ROW 模式，完整捕获行级变更" : "Flink CDC 要求 binlog_format 必须为 ROW！",
                    rowFmt ? null : "SET GLOBAL binlog_format = 'ROW';"));

            boolean rowImg = "FULL".equalsIgnoreCase(vars.get("binlog_row_image"));
            report.checks.add(new CheckItem(
                    "binlog_row_image",
                    "Binlog 行镜像 (binlog_row_image)",
                    rowImg ? "PASS" : "WARN",
                    vars.getOrDefault("binlog_row_image", "UNKNOWN"),
                    rowImg ? "FULL 模式，包含完整前后镜像" : "建议设为 FULL 以保证 UPDATE/DELETE 包含全字段",
                    rowImg ? null : "SET GLOBAL binlog_row_image = 'FULL';"));

            // Check replication privileges
            boolean hasReplPriv = false;
            try (ResultSet rs = st.executeQuery("SHOW GRANTS FOR CURRENT_USER()")) {
                while (rs.next()) {
                    String g = rs.getString(1).toUpperCase(Locale.ROOT);
                    if (g.contains("ALL PRIVILEGES")
                            || (g.contains("REPLICATION SLAVE") && g.contains("REPLICATION CLIENT"))) {
                        hasReplPriv = true;
                    }
                }
            } catch (SQLException ignored) {
            }
            report.checks.add(new CheckItem(
                    "replication_priv",
                    "Binlog 复制权限 (REPLICATION SLAVE/CLIENT)",
                    hasReplPriv ? "PASS" : "WARN",
                    hasReplPriv ? "GRANTED" : "CHECK_REQUIRED",
                    hasReplPriv ? "当前账号具备 Binlog 读取权限" : "未显式匹配到 REPLICATION SLAVE/CLIENT 授权，如作源库请授权",
                    hasReplPriv
                            ? null
                            : "GRANT SELECT, RELOAD, SHOW DATABASES, REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO '"
                                    + username + "'@'%';\nFLUSH PRIVILEGES;"));

            finalizeReport(report, "MySQL Binlog 环境体检全部通过，可作为源库或目标库使用！", "MySQL 未开启完整 Binlog 参数（仅可作目标库，作源库前请先按提示修复）。");
        } catch (Exception e) {
            failConnectivity(report, jdbcUrl, "连接 MySQL 失败: " + e.getMessage());
        }
        return report;
    }

    // -------------------------------------------------------------------------
    // 3. PostgreSQL Logical Replication Diagnostics
    // -------------------------------------------------------------------------

    public DiagnosticReport checkPostgres(String host, int port, String dbName, String username, String password) {
        return checkPgCompatible(
                "postgres",
                "PostgreSQL",
                host,
                port,
                dbName == null || dbName.isBlank() ? "postgres" : dbName,
                username,
                password);
    }

    // -------------------------------------------------------------------------
    // 4. KingbaseES (人大金仓) Logical Replication Diagnostics
    // -------------------------------------------------------------------------

    public DiagnosticReport checkKingbase(String host, int port, String dbName, String username, String password) {
        return checkPgCompatible(
                "kingbase",
                "人大金仓 KingbaseES",
                host,
                port,
                dbName == null || dbName.isBlank() ? "test" : dbName,
                username,
                password);
    }

    private DiagnosticReport checkPgCompatible(
            String type, String displayName, String host, int port, String dbName, String username, String password) {
        return checkPgCompatible(type, displayName, host, port, dbName, username, password, "Asia/Shanghai", null);
    }

    private DiagnosticReport checkPgCompatible(
            String type,
            String displayName,
            String host,
            int port,
            String dbName,
            String username,
            String password,
            String zone,
            String configuredUrl) {
        DiagnosticReport report = new DiagnosticReport();
        report.type = type;
        String jdbcUrl = configuredUrl != null
                ? configuredUrl
                : "kingbase".equals(type)
                        ? String.format("jdbc:kingbase8://%s:%d/%s", host, port, dbName)
                        : String.format("jdbc:postgresql://%s:%d/%s", host, port, dbName);

        try (Connection conn = DriverManager.getConnection(jdbcUrl, username, password);
                Statement st = conn.createStatement()) {
            report.ok = true;
            try (ResultSet rs = st.executeQuery("SELECT version()")) {
                if (rs.next()) report.version = rs.getString(1);
            }
            report.checks.add(new CheckItem(
                    "connectivity", displayName + " JDBC 连通性与版本", "PASS", report.version, "成功连接 " + displayName, null));

            try {
                String actual = querySingleString(st, "SHOW TimeZone");
                report.checks.add(new CheckItem(
                        "server_time_zone",
                        displayName + " 会话时区",
                        "PASS",
                        actual,
                        "CDC 配置=" + zone + "；数据库会话时区为参考信息，需按时间字段语义核对",
                        null));
            } catch (SQLException e) {
                report.checks.add(
                        new CheckItem("server_time_zone", displayName + " 会话时区", "WARN", "UNKNOWN", "无法读取会话时区", null));
            }
            String walLevel = querySingleString(st, "SHOW wal_level");
            boolean walOk = "logical".equalsIgnoreCase(walLevel);
            report.checks.add(
                    new CheckItem(
                            "wal_level",
                            "逻辑复制日志级别 (wal_level / 等同 Binlog)",
                            walOk ? "PASS" : "FAIL",
                            walLevel,
                            walOk ? "wal_level=logical，已开启逻辑复制解码" : "未开启逻辑复制！必须将 wal_level 设为 logical 并重启数据库。",
                            walOk
                                    ? null
                                    : "ALTER SYSTEM SET wal_level = logical;\nALTER SYSTEM SET max_replication_slots = 10;\nALTER SYSTEM SET max_wal_senders = 10;\n-- 修改后重启数据库生效"));

            int maxSlots = parseIntSafe(querySingleString(st, "SHOW max_replication_slots"), 0);
            int maxSenders = parseIntSafe(querySingleString(st, "SHOW max_wal_senders"), 0);
            boolean slotOk = maxSlots >= 2 && maxSenders >= 2;
            report.checks.add(new CheckItem(
                    "replication_slots",
                    "复制槽与发送进程配额 (max_replication_slots / max_wal_senders)",
                    slotOk ? "PASS" : "FAIL",
                    String.format("slots=%d, senders=%d", maxSlots, maxSenders),
                    slotOk ? "复制槽与发送进程配额充足" : "配额不足，建议均设置为 >= 10",
                    slotOk
                            ? null
                            : "ALTER SYSTEM SET max_replication_slots = 10;\nALTER SYSTEM SET max_wal_senders = 10;"));

            // Check REPLICATION / SUPERUSER role privilege
            boolean hasRepl = false;
            try (ResultSet rs =
                    st.executeQuery("SELECT rolsuper, rolreplication FROM pg_roles WHERE rolname = current_user")) {
                if (rs.next()) {
                    hasRepl = rs.getBoolean(1) || rs.getBoolean(2);
                }
            } catch (SQLException ignored) {
                try (ResultSet rs = st.executeQuery(
                        "SELECT rolsuper, rolreplication FROM sys_roles WHERE rolname = current_user")) {
                    if (rs.next()) hasRepl = rs.getBoolean(1) || rs.getBoolean(2);
                } catch (SQLException ignored2) {
                }
            }
            report.checks.add(new CheckItem(
                    "replication_role",
                    "账号逻辑复制权限 (REPLICATION / SUPERUSER)",
                    hasRepl ? "PASS" : "FAIL",
                    hasRepl ? "GRANTED" : "MISSING",
                    hasRepl ? "当前用户具备逻辑复制权限" : "当前用户缺少 REPLICATION 权限，无法创建/读取逻辑复制槽",
                    hasRepl ? null : "ALTER USER \"" + username + "\" WITH REPLICATION;"));

            report.checks.add(new CheckItem(
                    "replica_identity",
                    "表级 REPLICA IDENTITY 提示",
                    "PASS",
                    "FULL (推荐)",
                    "对需要同步 UPDATE/DELETE 完整前镜像的源表，建议执行 ALTER TABLE <table> REPLICA IDENTITY FULL",
                    null));

            finalizeReport(
                    report,
                    displayName + " 逻辑复制环境体检全部通过，可作为源库或目标库使用！",
                    displayName + " 存在未开启的逻辑复制参数（仅可作目标库，作源库前请先修复）。");
        } catch (Exception e) {
            failConnectivity(report, jdbcUrl, "连接 " + displayName + " 失败: " + e.getMessage());
        }
        return report;
    }

    // -------------------------------------------------------------------------
    // 5. SQL Server CDC Diagnostics
    // -------------------------------------------------------------------------

    // Localized display names vary. The executable and SCM status code are language independent.
    static boolean isSqlServerAgent(String name, String filename) {
        if (filename != null) {
            String path = filename.replace('\\', '/').replace("\"", "").strip();
            String executable = path.substring(path.lastIndexOf('/') + 1);
            if ("sqlagent.exe".equalsIgnoreCase(executable) || "sqlagent".equalsIgnoreCase(executable)) {
                return true;
            }
        }
        if (name == null) return false;
        String service = name.split("[(（]", 2)[0].strip().replaceAll("\\s+", " ").toLowerCase(Locale.ROOT);
        return switch (service) {
            case "sql server agent", "sql server 代理", "sql server 代理程式" -> true;
            default -> false;
        };
    }

    static boolean isAgentRunning(int status) {
        return status == 4;
    }

    public DiagnosticReport checkSqlServer(String host, int port, String dbName, String username, String password) {
        PlatformModels.DataSourceConfig tmp = new PlatformModels.DataSourceConfig();
        tmp.type = "sqlserver";
        tmp.host = host;
        tmp.port = port;
        tmp.databaseName = dbName;
        return checkSqlServer(host, port, dbName, username, password, buildJdbcUrl(tmp));
    }

    private DiagnosticReport checkSqlServer(
            String host, int port, String dbName, String username, String password, String jdbcUrl) {
        DiagnosticReport report = new DiagnosticReport();
        report.type = "sqlserver";

        try (Connection conn = DriverManager.getConnection(jdbcUrl, username, password);
                Statement st = conn.createStatement()) {
            report.ok = true;
            try (ResultSet rs = st.executeQuery("SELECT @@VERSION")) {
                if (rs.next()) report.version = rs.getString(1).split("\\r?\\n")[0];
            }
            report.checks.add(new CheckItem(
                    "connectivity", "SQL Server JDBC 连通性与版本", "PASS", report.version, "成功连接 SQL Server", null));

            boolean dbCdc = false;
            String curDb = dbName;
            try (ResultSet rs =
                    st.executeQuery("SELECT name, is_cdc_enabled FROM sys.databases WHERE database_id = DB_ID()")) {
                if (rs.next()) {
                    curDb = rs.getString(1);
                    dbCdc = rs.getInt(2) == 1;
                }
            }
            report.checks.add(new CheckItem(
                    "db_cdc_enabled",
                    "数据库级 CDC 开关 (sys.databases.is_cdc_enabled)",
                    dbCdc ? "PASS" : "FAIL",
                    curDb + " => " + (dbCdc ? "ENABLED (1)" : "DISABLED (0)"),
                    dbCdc ? "当前数据库已开启 CDC" : "当前数据库未开启 CDC！SQL Server 源库必须先启用库级和表级 CDC。",
                    dbCdc ? null : "USE [" + curDb + "];\nEXEC sys.sp_cdc_enable_db;"));

            int trackedTables = 0;
            try (ResultSet rs = st.executeQuery("SELECT COUNT(*) FROM sys.tables WHERE is_tracked_by_cdc = 1")) {
                if (rs.next()) trackedTables = rs.getInt(1);
            }
            report.checks.add(
                    new CheckItem(
                            "table_cdc_enabled",
                            "已开启表级 CDC 的表数量 (is_tracked_by_cdc)",
                            trackedTables > 0 ? "PASS" : "WARN",
                            trackedTables + " 张表已启用表级 CDC",
                            trackedTables > 0
                                    ? "已有 " + trackedTables + " 张表启用了 CDC 捕获（同步前请确保所选表均已启用）"
                                    : "当前库尚未对任何表启用表级 CDC，同步源表前请执行 sp_cdc_enable_table",
                            trackedTables > 0
                                    ? null
                                    : "EXEC sys.sp_cdc_enable_table\n  @source_schema = N'dbo',\n  @source_name = N'your_table',\n  @role_name = NULL,\n  @supports_net_changes = 0;"));

            // Check SQL Server Agent running state
            String agentStatus = "UNKNOWN";
            boolean agentRunning = false;
            try (ResultSet rs = st.executeQuery(
                    "SELECT servicename, filename, status, status_desc FROM sys.dm_server_services")) {
                while (rs.next()) {
                    if (!isSqlServerAgent(rs.getString("servicename"), rs.getString("filename"))) continue;
                    agentRunning = isAgentRunning(rs.getInt("status"));
                    agentStatus = rs.getString("status_desc");
                    if (agentStatus == null) agentStatus = agentRunning ? "Running" : "UNKNOWN";
                    break;
                }
            } catch (SQLException ignored) {
                agentStatus = "NO_VIEW_SERVER_STATE_PRIV";
            }
            report.checks.add(new CheckItem(
                    "sql_agent",
                    "SQL Server Agent 捕获服务状态",
                    agentRunning ? "PASS" : "WARN",
                    agentStatus,
                    agentRunning
                            ? "SQL Server Agent 运行正常，可实时捕获事务日志"
                            : "请确认 SQL Server Agent 服务已启动（Linux 需开启 mssql-conf set sqlagent.enabled true）",
                    null));

            finalizeReport(
                    report,
                    "SQL Server CDC 环境体检通过，可作为源库或目标库使用！",
                    "SQL Server 未启用库级 CDC（仅可作目标库，作源库前请启用 sp_cdc_enable_db）。");
        } catch (Exception e) {
            failConnectivity(report, jdbcUrl, "连接 SQL Server 失败: " + e.getMessage());
        }
        return report;
    }

    // -------------------------------------------------------------------------
    // 6. StarRocks Diagnostics
    // -------------------------------------------------------------------------

    public DiagnosticReport checkStarRocks(
            String host, int queryPort, String loadUrl, String username, String password) {
        return checkStarRocks(
                host,
                queryPort,
                loadUrl,
                username,
                password,
                String.format(
                        "jdbc:mysql://%s:%d/?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=Asia/Shanghai",
                        host, queryPort));
    }

    private DiagnosticReport checkStarRocks(
            String host, int queryPort, String loadUrl, String username, String password, String jdbcUrl) {
        DiagnosticReport report = new DiagnosticReport();
        report.type = "starrocks";

        try (Connection conn = DriverManager.getConnection(jdbcUrl, username, password);
                Statement st = conn.createStatement()) {
            report.ok = true;
            try (ResultSet rs = st.executeQuery("SELECT current_version()")) {
                if (rs.next()) report.version = rs.getString(1);
            }
            report.checks.add(new CheckItem(
                    "connectivity",
                    "StarRocks MySQL 协议连通性",
                    "PASS",
                    "StarRocks " + report.version,
                    "成功连接 StarRocks FE (" + host + ":" + queryPort + ")",
                    null));

            int aliveBes = 0;
            List<String> beHosts = new ArrayList<>();
            try (ResultSet rs = st.executeQuery("SHOW BACKENDS")) {
                while (rs.next()) {
                    String ip = rs.getString("IP");
                    String httpPort = rs.getString("HttpPort");
                    String alive = rs.getString("Alive");
                    if ("true".equalsIgnoreCase(alive)) aliveBes++;
                    beHosts.add(ip + ":" + httpPort + " (Alive=" + alive + ")");
                }
            }
            int recommendedReplica = Math.min(Math.max(aliveBes, 1), 3);
            report.extra.put("aliveBackends", aliveBes);
            report.extra.put("recommendedReplicationNum", recommendedReplica);
            report.checks.add(new CheckItem(
                    "backends",
                    "BE 节点状态与副本数建议",
                    aliveBes > 0 ? "PASS" : "FAIL",
                    String.join(", ", beHosts),
                    aliveBes > 0
                            ? String.format("共有 %d 个存活 BE 节点，建议表副本数 replication_num=%d", aliveBes, recommendedReplica)
                            : "未发现存活的 StarRocks BE 节点！",
                    null));

            List<String> dbs = new ArrayList<>();
            try (ResultSet rs = st.executeQuery("SHOW DATABASES")) {
                while (rs.next()) {
                    String db = rs.getString(1);
                    if (!"information_schema".equalsIgnoreCase(db)
                            && !"_statistics_".equalsIgnoreCase(db)
                            && !"sys".equalsIgnoreCase(db)) {
                        dbs.add(db);
                    }
                }
            }
            report.extra.put("databases", dbs);

            String normalizedLoadUrl = (loadUrl == null || loadUrl.isBlank()) ? host + ":8040" : loadUrl.trim();
            String httpTarget = normalizedLoadUrl.startsWith("http://") || normalizedLoadUrl.startsWith("https://")
                    ? normalizedLoadUrl
                    : "http://" + normalizedLoadUrl;
            try {
                HttpClient client = HttpClient.newBuilder()
                        .followRedirects(HttpClient.Redirect.NEVER)
                        .connectTimeout(Duration.ofSeconds(4))
                        .build();
                String auth = Base64.getEncoder()
                        .encodeToString((username + ":" + password).getBytes(StandardCharsets.UTF_8));
                String probeDb = dbs.isEmpty() ? "_probe_db" : dbs.get(0);
                HttpRequest req = HttpRequest.newBuilder()
                        .uri(URI.create(httpTarget + "/api/transaction/begin"))
                        .timeout(Duration.ofSeconds(4))
                        .header("Authorization", "Basic " + auth)
                        .header("db", probeDb)
                        .header("table", "_probe_tbl")
                        .header("label", "cdc_probe_" + System.currentTimeMillis())
                        .POST(HttpRequest.BodyPublishers.noBody())
                        .build();
                HttpResponse<String> resp = client.send(req, HttpResponse.BodyHandlers.ofString());
                int code = resp.statusCode();
                String location = resp.headers().firstValue("Location").orElse(null);

                if (code == 307
                        && location != null
                        && (location.contains("127.0.0.1") || location.contains("localhost"))) {
                    report.checks.add(new CheckItem(
                            "stream_load",
                            "Stream Load HTTP 端口检测",
                            "WARN",
                            normalizedLoadUrl + " -> 307 " + location,
                            "检测到 FE HTTP 端口重定向到了 127.0.0.1！跨机器写入会失败。请将 load-url 改为 BE 直连地址（如 " + host + ":8040）。",
                            null));
                } else if (code == 200 || code == 307) {
                    report.checks.add(new CheckItem(
                            "stream_load",
                            "Stream Load HTTP 端口检测",
                            "PASS",
                            normalizedLoadUrl + " (HTTP " + code + ")",
                            "Stream Load 接口响应正常，可直接承载 Flink CDC 实时写入",
                            null));
                } else {
                    report.checks.add(new CheckItem(
                            "stream_load",
                            "Stream Load HTTP 端口检测",
                            "WARN",
                            normalizedLoadUrl + " (HTTP " + code + ")",
                            "HTTP 返回状态码 " + code,
                            null));
                }
            } catch (Exception httpEx) {
                report.checks.add(new CheckItem(
                        "stream_load",
                        "Stream Load HTTP 端口检测",
                        "FAIL",
                        normalizedLoadUrl,
                        "无法访问 Stream Load 接口: " + httpEx.getMessage(),
                        null));
            }

            finalizeReport(report, "StarRocks 目标库连接与 Stream Load 检查通过！", "StarRocks 目标库存在异常项，请检查详情。");
        } catch (Exception e) {
            failConnectivity(report, jdbcUrl, "连接 StarRocks 失败: " + e.getMessage());
        }
        return report;
    }

    // -------------------------------------------------------------------------
    // Unified Table Discovery for ALL 5 Source Databases
    // -------------------------------------------------------------------------

    public List<Map<String, Object>> listTables(PlatformModels.DataSourceConfig ds) throws SQLException {
        String type = ds.type == null ? "" : ds.type.trim().toLowerCase(Locale.ROOT);
        switch (type) {
            case "mongodb":
                try (var client = openMongo(ds)) {
                    var db = client.getDatabase(ds.databaseName.trim());
                    List<Map<String, Object>> collections = new ArrayList<>();
                    for (var collection : db.listCollections()) {
                        String name = collection.getString("name");
                        if ("collection".equals(collection.getString("type"))
                                && name != null
                                && name.matches("[A-Za-z0-9_-]+")) {
                            collections.add(buildTableItem(
                                    db.getName(), name, db.getName() + "." + name, 2, -1, List.of("_id")));
                        }
                    }
                    return collections;
                } catch (com.mongodb.MongoException e) {
                    throw new SQLException("MongoDB 集合发现失败 (" + e.getClass().getSimpleName() + ")");
                }
            case "oracle":
                return listOracleStyleTables(buildJdbcUrl(ds), ds.username, ds.password);
            case "dameng":
                return listOracleStyleTables(buildJdbcUrl(ds), ds.username, ds.password);
            case "db2":
                return listDb2Tables(ds);
            case "vitess":
            case "tidb":
            case "oceanbase":
            case "mariadb":
            case "mysql":
                return listMySqlTables(ds);
            case "postgres":
            case "postgresql":
                return listPgOrKingbaseTables(ds, true);
            case "kingbase":
                return listPgOrKingbaseTables(ds, false);
            case "sqlserver":
                return listSqlServerTables(ds);
            default:
                throw new IllegalArgumentException("该数据源类型不支持作为源库拉取表: " + ds.type);
        }
    }

    private List<Map<String, Object>> listDb2Tables(PlatformModels.DataSourceConfig ds) throws SQLException {
        List<Map<String, Object>> tables = new ArrayList<>();
        try (Connection conn = DriverManager.getConnection(buildJdbcUrl(ds), ds.username, ds.password);
                Statement st = conn.createStatement()) {
            String userSchemas = "NOT LIKE 'SYS%%' AND %s NOT IN ('ASN','NULLID','SQLJ')";
            Map<String, List<String>> pkMap = new LinkedHashMap<>();
            try (ResultSet rs = st.executeQuery("SELECT k.TABSCHEMA, k.TABNAME, k.COLNAME FROM SYSCAT.KEYCOLUSE k "
                    + "JOIN SYSCAT.TABCONST c ON k.CONSTNAME = c.CONSTNAME AND k.TABSCHEMA = c.TABSCHEMA "
                    + "AND k.TABNAME = c.TABNAME WHERE c.TYPE = 'P' AND k.TABSCHEMA "
                    + String.format(userSchemas, "k.TABSCHEMA") + " ORDER BY k.TABSCHEMA, k.TABNAME, k.COLSEQ")) {
                while (rs.next()) {
                    pkMap.computeIfAbsent(
                                    rs.getString(1).trim() + "."
                                            + rs.getString(2).trim(),
                                    k -> new ArrayList<>())
                            .add(rs.getString(3).trim());
                }
            }
            try (ResultSet rs = st.executeQuery("SELECT TABSCHEMA, TABNAME, COLCOUNT, CARD FROM SYSCAT.TABLES "
                    + "WHERE TYPE = 'T' AND TABSCHEMA " + String.format(userSchemas, "TABSCHEMA")
                    + " ORDER BY TABSCHEMA, TABNAME")) {
                while (rs.next()) {
                    String schema = rs.getString(1).trim();
                    String table = rs.getString(2).trim();
                    String full = schema + "." + table;
                    tables.add(buildTableItem(
                            schema, table, full, rs.getInt(3), rs.getLong(4), pkMap.getOrDefault(full, List.of())));
                }
            }
        }
        return tables;
    }

    public List<Map<String, Object>> listDamengTables(String host, int port, String username, String password)
            throws SQLException {
        return listOracleStyleTables(String.format("jdbc:dm://%s:%d", host, port), username, password);
    }

    private List<Map<String, Object>> listOracleStyleTables(String jdbcUrl, String username, String password)
            throws SQLException {
        List<Map<String, Object>> tables = new ArrayList<>();
        try (Connection conn = DriverManager.getConnection(jdbcUrl, username, password);
                Statement st = conn.createStatement()) {
            Map<String, List<String>> pkMap = new LinkedHashMap<>();
            String pkSql = "SELECT c.OWNER, c.TABLE_NAME, cc.COLUMN_NAME "
                    + "FROM ALL_CONSTRAINTS c JOIN ALL_CONS_COLUMNS cc "
                    + "  ON c.OWNER = cc.OWNER AND c.CONSTRAINT_NAME = cc.CONSTRAINT_NAME "
                    + "WHERE c.CONSTRAINT_TYPE = 'P' AND c.OWNER NOT IN ('SYS','SYSAUDITOR','SYSSSO','CTISYS') "
                    + "ORDER BY c.OWNER, c.TABLE_NAME, cc.POSITION";
            try (ResultSet rs = st.executeQuery(pkSql)) {
                while (rs.next()) {
                    pkMap.computeIfAbsent(rs.getString(1) + "." + rs.getString(2), k -> new ArrayList<>())
                            .add(rs.getString(3));
                }
            }
            Map<String, Integer> colMap = new LinkedHashMap<>();
            try (ResultSet rs = st.executeQuery("SELECT OWNER, TABLE_NAME, COUNT(*) FROM ALL_TAB_COLUMNS "
                    + "WHERE OWNER NOT IN ('SYS','SYSAUDITOR','SYSSSO','CTISYS') GROUP BY OWNER, TABLE_NAME")) {
                while (rs.next()) colMap.put(rs.getString(1) + "." + rs.getString(2), rs.getInt(3));
            }
            // 改用系统统计视图 ALL_TABLES.NUM_ROWS 估算行数，严禁在 100+ 百万级大表上逐表执行 SELECT COUNT(*) 导致超时卡死
            try (ResultSet rs = st.executeQuery(
                    "SELECT OWNER, TABLE_NAME, NUM_ROWS FROM ALL_TABLES "
                            + "WHERE OWNER NOT IN ('SYS','SYSAUDITOR','SYSSSO','CTISYS') AND TABLE_NAME NOT LIKE '##%' ORDER BY OWNER, TABLE_NAME")) {
                while (rs.next()) {
                    String owner = rs.getString(1);
                    String tbl = rs.getString(2);
                    String full = owner + "." + tbl;
                    Object numRowsObj = rs.getObject(3);
                    long cnt = numRowsObj == null ? -1L : ((Number) numRowsObj).longValue();
                    tables.add(buildTableItem(
                            owner, tbl, full, colMap.getOrDefault(full, 0), cnt, pkMap.getOrDefault(full, List.of())));
                }
            }
        }
        return tables;
    }

    private List<Map<String, Object>> listMySqlTables(PlatformModels.DataSourceConfig ds) throws SQLException {
        validateDataSourceConfig(ds);
        List<Map<String, Object>> tables = new ArrayList<>();
        boolean hasDb = ds.databaseName != null && !ds.databaseName.isBlank();
        String dbName = hasDb ? ds.databaseName.trim() : null;
        try (Connection conn = DriverManager.getConnection(buildJdbcUrl(ds), ds.username, ds.password)) {
            Map<String, List<String>> pkMap = new LinkedHashMap<>();
            String pkSql = hasDb
                    ? "SELECT TABLE_SCHEMA, TABLE_NAME, COLUMN_NAME FROM information_schema.KEY_COLUMN_USAGE WHERE CONSTRAINT_NAME = 'PRIMARY' AND TABLE_SCHEMA = ? ORDER BY ORDINAL_POSITION"
                    : "SELECT TABLE_SCHEMA, TABLE_NAME, COLUMN_NAME FROM information_schema.KEY_COLUMN_USAGE WHERE CONSTRAINT_NAME = 'PRIMARY' AND TABLE_SCHEMA NOT IN ('information_schema','mysql','performance_schema','sys') ORDER BY ORDINAL_POSITION";
            try (java.sql.PreparedStatement ps = conn.prepareStatement(pkSql)) {
                if (hasDb) ps.setString(1, dbName);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        pkMap.computeIfAbsent(rs.getString(1) + "." + rs.getString(2), k -> new ArrayList<>())
                                .add(rs.getString(3));
                    }
                }
            }
            Map<String, Integer> colMap = new LinkedHashMap<>();
            String colSql = hasDb
                    ? "SELECT TABLE_SCHEMA, TABLE_NAME, COUNT(*) FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = ? GROUP BY TABLE_SCHEMA, TABLE_NAME"
                    : "SELECT TABLE_SCHEMA, TABLE_NAME, COUNT(*) FROM information_schema.COLUMNS WHERE TABLE_SCHEMA NOT IN ('information_schema','mysql','performance_schema','sys') GROUP BY TABLE_SCHEMA, TABLE_NAME";
            try (java.sql.PreparedStatement ps = conn.prepareStatement(colSql)) {
                if (hasDb) ps.setString(1, dbName);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        colMap.put(rs.getString(1) + "." + rs.getString(2), rs.getInt(3));
                    }
                }
            }
            String tblSql = hasDb
                    ? "SELECT TABLE_SCHEMA, TABLE_NAME, TABLE_ROWS FROM information_schema.TABLES WHERE TABLE_TYPE = 'BASE TABLE' AND TABLE_SCHEMA = ? ORDER BY TABLE_SCHEMA, TABLE_NAME"
                    : "SELECT TABLE_SCHEMA, TABLE_NAME, TABLE_ROWS FROM information_schema.TABLES WHERE TABLE_TYPE = 'BASE TABLE' AND TABLE_SCHEMA NOT IN ('information_schema','mysql','performance_schema','sys') ORDER BY TABLE_SCHEMA, TABLE_NAME";
            try (java.sql.PreparedStatement ps = conn.prepareStatement(tblSql)) {
                if (hasDb) ps.setString(1, dbName);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        String db = rs.getString(1);
                        String tbl = rs.getString(2);
                        String full = db + "." + tbl;
                        long rows = rs.getLong(3);
                        if (rs.wasNull()) rows = -1;
                        tables.add(buildTableItem(
                                db,
                                tbl,
                                full,
                                colMap.getOrDefault(full, 0),
                                rows,
                                pkMap.getOrDefault(full, List.of())));
                    }
                }
            }
        }
        return tables;
    }

    private static String quoteDouble(String ident) {
        return "\"" + ident.replace("\"", "\"\"") + "\"";
    }

    private List<Map<String, Object>> listPgOrKingbaseTables(
            PlatformModels.DataSourceConfig ds, boolean includeDbPrefix) throws SQLException {
        List<Map<String, Object>> tables = new ArrayList<>();
        String dbName = (ds.databaseName == null || ds.databaseName.isBlank())
                ? ("kingbase".equalsIgnoreCase(ds.type) ? "test" : "postgres")
                : ds.databaseName.trim();
        try (Connection conn = DriverManager.getConnection(buildJdbcUrl(ds), ds.username, ds.password);
                Statement st = conn.createStatement()) {
            Map<String, List<String>> pkMap = new LinkedHashMap<>();
            String pkSql = "SELECT tc.table_schema, tc.table_name, kcu.column_name "
                    + "FROM information_schema.table_constraints tc "
                    + "JOIN information_schema.key_column_usage kcu "
                    + "  ON tc.constraint_name = kcu.constraint_name AND tc.table_schema = kcu.table_schema "
                    + "WHERE tc.constraint_type = 'PRIMARY KEY' "
                    + "  AND tc.table_schema NOT IN ('pg_catalog','information_schema','sys','sysmac','sysaudit','anon') "
                    + "ORDER BY kcu.ordinal_position";
            try (ResultSet rs = st.executeQuery(pkSql)) {
                while (rs.next()) {
                    pkMap.computeIfAbsent(rs.getString(1) + "." + rs.getString(2), k -> new ArrayList<>())
                            .add(rs.getString(3));
                }
            }
            Map<String, Integer> colMap = new LinkedHashMap<>();
            try (ResultSet rs =
                    st.executeQuery("SELECT table_schema, table_name, COUNT(*) FROM information_schema.columns "
                            + "WHERE table_schema NOT IN ('pg_catalog','information_schema','sys','sysmac','sysaudit','anon') "
                            + "GROUP BY table_schema, table_name")) {
                while (rs.next()) colMap.put(rs.getString(1) + "." + rs.getString(2), rs.getInt(3));
            }
            // 读取系统统计视图估算行数，避免大表拉取超时
            Map<String, Long> estRows = new LinkedHashMap<>();
            try (ResultSet rs = st.executeQuery(
                    "SELECT n.nspname, c.relname, c.reltuples::bigint "
                            + "FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
                            + "WHERE c.relkind IN ('r','p') AND n.nspname NOT IN ('pg_catalog','information_schema','sys','sysmac','sysaudit','anon')")) {
                while (rs.next()) {
                    estRows.put(rs.getString(1) + "." + rs.getString(2), rs.getLong(3));
                }
            } catch (SQLException ignored) {
            }
            try (ResultSet rs = st.executeQuery("SELECT table_schema, table_name FROM information_schema.tables "
                    + "WHERE table_type = 'BASE TABLE' "
                    + "  AND table_schema NOT IN ('pg_catalog','information_schema','sys','sysmac','sysaudit','anon') "
                    + "ORDER BY table_schema, table_name")) {
                while (rs.next()) {
                    String schema = rs.getString(1);
                    String tbl = rs.getString(2);
                    String key = schema + "." + tbl;
                    // Official Flink CDC postgres connector expects db.schema.table; kingbase expects schema.table
                    String full = includeDbPrefix ? (dbName + "." + schema + "." + tbl) : key;
                    long cnt = estRows.getOrDefault(key, -1L);
                    tables.add(buildTableItem(
                            schema, tbl, full, colMap.getOrDefault(key, 0), cnt, pkMap.getOrDefault(key, List.of())));
                }
            }
        }
        return tables;
    }

    private List<Map<String, Object>> listSqlServerTables(PlatformModels.DataSourceConfig ds) throws SQLException {
        List<Map<String, Object>> tables = new ArrayList<>();
        try (Connection conn = DriverManager.getConnection(buildJdbcUrl(ds), ds.username, ds.password);
                Statement st = conn.createStatement()) {
            String curDb = querySingleString(st, "SELECT DB_NAME()");
            Map<String, List<String>> pkMap = new LinkedHashMap<>();
            String pkSql = "SELECT s.name, t.name, c.name "
                    + "FROM sys.indexes i "
                    + "JOIN sys.index_columns ic ON i.object_id = ic.object_id AND i.index_id = ic.index_id "
                    + "JOIN sys.columns c ON ic.object_id = c.object_id AND ic.column_id = c.column_id "
                    + "JOIN sys.tables t ON i.object_id = t.object_id "
                    + "JOIN sys.schemas s ON t.schema_id = s.schema_id "
                    + "WHERE i.is_primary_key = 1 ORDER BY ic.key_ordinal";
            try (ResultSet rs = st.executeQuery(pkSql)) {
                while (rs.next()) {
                    pkMap.computeIfAbsent(rs.getString(1) + "." + rs.getString(2), k -> new ArrayList<>())
                            .add(rs.getString(3));
                }
            }
            Map<String, Integer> colMap = new LinkedHashMap<>();
            try (ResultSet rs = st.executeQuery(
                    "SELECT TABLE_SCHEMA, TABLE_NAME, COUNT(*) FROM INFORMATION_SCHEMA.COLUMNS GROUP BY TABLE_SCHEMA, TABLE_NAME")) {
                while (rs.next()) colMap.put(rs.getString(1) + "." + rs.getString(2), rs.getInt(3));
            }
            String tblSql = "SELECT s.name, t.name, t.is_tracked_by_cdc, "
                    + "  ISNULL((SELECT SUM(p.row_count) FROM sys.dm_db_partition_stats p WHERE p.object_id = t.object_id AND p.index_id IN (0, 1)), -1) AS est_rows "
                    + "FROM sys.tables t "
                    + "JOIN sys.schemas s ON t.schema_id = s.schema_id "
                    + "WHERE s.name <> 'cdc' ORDER BY s.name, t.name";
            try (ResultSet rs = st.executeQuery(tblSql)) {
                while (rs.next()) {
                    String schema = rs.getString(1);
                    String tbl = rs.getString(2);
                    boolean cdcEnabled = rs.getInt(3) == 1;
                    long cnt = rs.getLong(4);
                    String key = schema + "." + tbl;
                    String full = curDb + "." + schema + "." + tbl;
                    Map<String, Object> item = buildTableItem(
                            schema, tbl, full, colMap.getOrDefault(key, 0), cnt, pkMap.getOrDefault(key, List.of()));
                    item.put("cdcEnabled", cdcEnabled);
                    tables.add(item);
                }
            }
        }
        return tables;
    }

    // -------------------------------------------------------------------------
    // Unified Target Namespace (Database/Schema) List, Create & Preview
    // -------------------------------------------------------------------------

    void requireTargetNamespaces(PlatformModels.DataSourceConfig ds, java.util.Set<String> namespaces)
            throws SQLException {
        if (namespaces.isEmpty()) return;
        String type = ds.type.strip().toLowerCase(Locale.ROOT);
        String url = "starrocks".equals(type) ? PipelineYamlBuilder.starRocksSinkJdbcUrl(ds) : buildJdbcUrl(ds);
        try (Connection conn = DriverManager.getConnection(url, ds.username, ds.password)) {
            requireTargetNamespaces(conn, type, namespaces);
        }
    }

    static void requireTargetNamespaces(Connection conn, String type, java.util.Set<String> namespaces)
            throws SQLException {
        String sql =
                switch (type) {
                    case "starrocks", "mysql", "mariadb", "tidb", "oceanbase", "doris" -> "SHOW DATABASES";
                    case "dameng" -> "SELECT NAME FROM SYS.SYSOBJECTS WHERE TYPE$ = 'SCH'";
                    case "sqlserver" -> "SELECT name FROM sys.schemas";
                    default -> "SELECT schema_name FROM information_schema.schemata";
                };
        var missing = new java.util.TreeSet<>(namespaces);
        try (Statement statement = conn.createStatement()) {
            statement.setQueryTimeout(30);
            try (ResultSet rows = statement.executeQuery(sql)) {
                while (rows.next()) {
                    missing.remove(rows.getString(1));
                }
            }
        }
        if (!missing.isEmpty()) {
            throw new IllegalStateException("目标库或 Schema 不存在或不可见，请管理员先创建并授权: " + String.join(", ", missing));
        }
    }

    public Map<String, Object> listTargetNamespaces(PlatformModels.DataSourceConfig ds) throws SQLException {
        String type = ds.type == null ? "" : ds.type.trim().toLowerCase(Locale.ROOT);
        List<String> list = new ArrayList<>();
        int recommendedReplica = 1;
        if ("kafka".equals(type)) {
            validateDataSourceConfig(ds);
            return Map.of("databases", List.of(ds.databaseName.trim()));
        }
        if (ConnectorTypes.NON_JDBC_SINKS.contains(type)) {
            validateDataSourceConfig(ds);
            return Map.of(
                    "databases",
                    List.of("maxcompute".equals(type) ? "default" : "ods"),
                    "recommendedReplicationNum",
                    1);
        }
        if ("starrocks".equals(type)) {
            DiagnosticReport r =
                    checkStarRocks(ds.host, ds.port, ds.loadUrl, ds.username, ds.password, buildJdbcUrl(ds));
            @SuppressWarnings("unchecked")
            List<String> dbs = (List<String>) r.extra.getOrDefault("databases", List.of());
            list.addAll(dbs);
            recommendedReplica = ((Number) r.extra.getOrDefault("recommendedReplicationNum", 1)).intValue();
        } else {
            try (Connection conn = DriverManager.getConnection(buildJdbcUrl(ds), ds.username, ds.password);
                    Statement st = conn.createStatement()) {
                String sql;
                if (java.util.Set.of("mysql", "mariadb", "tidb", "oceanbase", "doris")
                        .contains(type)) {
                    sql = "SHOW DATABASES";
                } else if ("dameng".equals(type)) {
                    sql =
                            "SELECT DISTINCT NAME FROM SYS.SYSOBJECTS WHERE TYPE$='SCH' AND NAME NOT IN ('SYS','SYSAUDITOR','SYSSSO','CTISYS') ORDER BY NAME";
                } else if ("sqlserver".equals(type)) {
                    sql =
                            "SELECT name FROM sys.schemas WHERE name NOT IN ('sys','INFORMATION_SCHEMA','guest','cdc') AND name NOT LIKE 'db_%' ORDER BY name";
                } else {
                    sql =
                            "SELECT schema_name FROM information_schema.schemata WHERE schema_name NOT IN ('pg_catalog','information_schema','sys','sysmac','sysaudit','anon') AND schema_name NOT LIKE 'pg_%' ORDER BY schema_name";
                }
                try (ResultSet rs = st.executeQuery(sql)) {
                    while (rs.next()) {
                        String n = rs.getString(1);
                        if (!"information_schema".equalsIgnoreCase(n)
                                && !"__internal_schema".equalsIgnoreCase(n)
                                && !"mysql".equalsIgnoreCase(n)
                                && !"performance_schema".equalsIgnoreCase(n)
                                && !"sys".equalsIgnoreCase(n)) {
                            list.add(n);
                        }
                    }
                }
            }
        }
        return Map.of("databases", list, "recommendedReplicationNum", recommendedReplica);
    }

    /** StarRocks 与 Doris 走 MySQL 协议在 FE 上建库，二者都不是 JDBC Sink 方言。 */
    static boolean createsDatabaseOverMySqlProtocol(String type) {
        String normalized = type == null ? "" : type.trim().toLowerCase(Locale.ROOT);
        return "starrocks".equals(normalized) || "doris".equals(normalized);
    }

    static String createDatabaseSql(String dbName) {
        if (dbName == null || !dbName.matches("[A-Za-z0-9_]+")) {
            throw new IllegalArgumentException("数据库名称仅允许字母、数字和下划线");
        }
        return "CREATE DATABASE IF NOT EXISTS `" + dbName + "`";
    }

    public void createTargetNamespace(PlatformModels.DataSourceConfig ds, String name) throws SQLException {
        if (name == null || !name.matches("[A-Za-z0-9_]+")) {
            throw new IllegalArgumentException("库/Schema 名称仅允许字母、数字和下划线");
        }
        if (createsDatabaseOverMySqlProtocol(ds.type)) {
            validateDataSourceConfig(ds);
            createMySqlProtocolDatabase(ds.host.trim(), ds.port, ds.username, ds.password, name);
            return;
        }
        JdbcDialect dialect = JdbcDialect.of(ds.type);
        try (Connection conn = DriverManager.getConnection(buildJdbcUrl(ds), ds.username, ds.password)) {
            dialect.ensureNamespaceExists(conn, name);
        }
    }

    private static void createMySqlProtocolDatabase(
            String host, int queryPort, String username, String password, String dbName) throws SQLException {
        String ddl = createDatabaseSql(dbName);
        String jdbcUrl = String.format(
                "jdbc:mysql://%s:%d/?useSSL=false&allowPublicKeyRetrieval=true&allowLoadLocalInfile=false"
                        + "&allowUrlInLocalInfile=false&autoDeserialize=false&serverTimezone=Asia/Shanghai",
                host, queryPort);
        try (Connection conn = DriverManager.getConnection(jdbcUrl, username, password);
                Statement st = conn.createStatement()) {
            st.execute(ddl);
        }
    }

    /**
     * Unified live target table preview across StarRocks, MySQL, PG, Kingbase, DM8,
     * SQL Server.
     */
    public List<String> listPreviewTargetTables(PlatformModels.DataSourceConfig ds, String namespace)
            throws SQLException {
        if (namespace == null || !namespace.matches("[A-Za-z0-9_]+")) {
            throw new IllegalArgumentException("非法目标库或 Schema 名");
        }
        String type = ds.type == null ? "" : ds.type.strip().toLowerCase(Locale.ROOT);
        boolean catalogNamespace = java.util.Set.of("starrocks", "mysql", "mariadb", "tidb", "oceanbase", "doris")
                .contains(type);
        var names = new java.util.TreeSet<String>();
        try (Connection conn = DriverManager.getConnection(buildJdbcUrl(ds), ds.username, ds.password);
                ResultSet tables = conn.getMetaData()
                        .getTables(
                                catalogNamespace ? namespace : conn.getCatalog(),
                                catalogNamespace ? null : namespace,
                                "%",
                                new String[] {"TABLE", "BASE TABLE"})) {
            while (tables.next()) {
                String owner = tables.getString(catalogNamespace ? "TABLE_CAT" : "TABLE_SCHEM");
                String table = tables.getString("TABLE_NAME");
                if (namespace.equals(owner) && table != null && table.matches("[A-Za-z0-9_]+")) {
                    names.add(table);
                }
            }
        }
        return List.copyOf(names);
    }

    public Map<String, Object> previewTargetTable(PlatformModels.DataSourceConfig ds, String namespace, String table)
            throws SQLException {
        if (namespace == null
                || !namespace.matches("[A-Za-z0-9_]+")
                || table == null
                || !table.matches("[A-Za-z0-9_]+")) {
            throw new IllegalArgumentException("非法库/Schema 名或表名");
        }
        String type = ds.type == null ? "" : ds.type.trim().toLowerCase(Locale.ROOT);
        String qualified;
        String sampleSql;
        if ("starrocks".equals(type)
                || java.util.Set.of("mysql", "mariadb", "tidb", "oceanbase", "doris")
                        .contains(type)) {
            qualified = "`" + namespace + "`.`" + table + "`";
            sampleSql = "SELECT * FROM " + qualified + " LIMIT 20";
        } else if ("sqlserver".equals(type)) {
            qualified = "[" + namespace + "].[" + table + "]";
            sampleSql = "SELECT TOP 20 * FROM " + qualified;
        } else if ("dameng".equals(type)) {
            qualified = "\"" + namespace + "\".\"" + table + "\"";
            sampleSql = "SELECT * FROM " + qualified + " FETCH FIRST 20 ROWS ONLY";
        } else {
            qualified = "\"" + namespace + "\".\"" + table + "\"";
            sampleSql = "SELECT * FROM " + qualified + " LIMIT 20";
        }

        Map<String, Object> result = new LinkedHashMap<>();
        try (Connection conn = DriverManager.getConnection(buildJdbcUrl(ds), ds.username, ds.password);
                Statement st = conn.createStatement()) {
            try (ResultSet rs = st.executeQuery("SELECT COUNT(*) FROM " + qualified)) {
                if (rs.next()) result.put("rowCount", rs.getLong(1));
            }
            List<String> columns = new ArrayList<>();
            List<List<Object>> rows = new ArrayList<>();
            try (ResultSet rs = st.executeQuery(sampleSql)) {
                int colCnt = rs.getMetaData().getColumnCount();
                for (int i = 1; i <= colCnt; i++) {
                    columns.add(rs.getMetaData().getColumnLabel(i));
                }
                while (rs.next()) {
                    List<Object> r = new ArrayList<>(colCnt);
                    for (int i = 1; i <= colCnt; i++) {
                        Object v = rs.getObject(i);
                        r.add(v == null ? null : v.toString());
                    }
                    rows.add(r);
                }
            }
            result.put("columns", columns);
            result.put("rows", rows);
        }
        return result;
    }

    // -------------------------------------------------------------------------
    // Helpers
    // -------------------------------------------------------------------------

    private static Map<String, Object> buildTableItem(
            String schema, String table, String fullName, int colCount, long rowCount, List<String> pks) {
        Map<String, Object> item = new LinkedHashMap<>();
        item.put("schema", schema);
        item.put("table", table);
        item.put("fullName", fullName);
        item.put("columnCount", colCount);
        item.put("rowCount", rowCount);
        item.put("primaryKeys", pks);
        item.put("hasPrimaryKey", !pks.isEmpty());
        return item;
    }

    private static long safeCount(Connection conn, String sql) {
        try (Statement st = conn.createStatement();
                ResultSet rs = st.executeQuery(sql)) {
            if (rs.next()) return rs.getLong(1);
        } catch (SQLException ignored) {
        }
        return -1L;
    }

    private static String querySingleString(Statement st, String sql) throws SQLException {
        try (ResultSet rs = st.executeQuery(sql)) {
            return rs.next() ? rs.getString(1) : "";
        }
    }

    private static int parseIntSafe(String s, int def) {
        try {
            return Integer.parseInt(s.trim());
        } catch (Exception e) {
            return def;
        }
    }

    private static void finalizeReport(DiagnosticReport r, String okMsg, String failMsg) {
        boolean anyFail = r.checks.stream().anyMatch(c -> "FAIL".equals(c.status));
        long warnings = r.checks.stream().filter(c -> "WARN".equals(c.status)).count();
        r.cdcReady = !anyFail;
        r.summary = !r.cdcReady ? failMsg : warnings == 0 ? okMsg : okMsg + "（另有 " + warnings + " 项警告，请查看详情）";
    }

    private static void failConnectivity(DiagnosticReport r, String jdbcUrl, String msg) {
        r.ok = false;
        r.cdcReady = false;
        r.summary = msg;
        r.checks.add(new CheckItem("connectivity", "JDBC 连通性", "FAIL", jdbcUrl, msg, null));
    }
}
