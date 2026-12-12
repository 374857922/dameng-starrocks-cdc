package com.dm8.cdc.platform.store;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ConcurrentModificationException;
import java.util.Optional;
import java.util.Properties;

/**
 * 外置 PostgreSQL 平台元数据存储实现（支持多控制器共享配置与乐观版本 CAS）。
 *
 * <p>表结构见 {@code deploy/postgres-platform-store.sql}：
 * <pre>{@code
 * CREATE TABLE public.datasyncpilot_platform_state (
 *     state_key VARCHAR(64) PRIMARY KEY,
 *     version BIGINT NOT NULL CHECK (version > 0),
 *     payload TEXT NOT NULL,
 *     updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
 * );
 * }</pre>
 */
public final class PostgresPlatformStateRepository implements PlatformStateRepository {

    public static final String DEFAULT_SCHEMA = "public";
    public static final String DEFAULT_TABLE = "datasyncpilot_platform_state";
    private static final String STATE_KEY = "default";

    @FunctionalInterface
    public interface ConnectionSupplier {
        Connection get() throws SQLException;
    }

    private final ConnectionSupplier connectionSupplier;
    private final String qualifiedTable;
    private final String description;

    public PostgresPlatformStateRepository(String jdbcUrl, String username, String password) {
        this(jdbcUrl, username, password, DEFAULT_SCHEMA, DEFAULT_TABLE);
    }

    public PostgresPlatformStateRepository(
            String jdbcUrl, String username, String password, String schema, String table) {
        this(
                () -> openConnection(jdbcUrl, username, password),
                schema,
                table,
                "postgresql://" + sanitizeUrl(jdbcUrl) + "/" + schema + "." + table);
    }

    public PostgresPlatformStateRepository(
            ConnectionSupplier connectionSupplier, String schema, String table, String description) {
        if (connectionSupplier == null) {
            throw new IllegalArgumentException("connectionSupplier 不能为空");
        }
        this.connectionSupplier = connectionSupplier;
        this.qualifiedTable = quoteIdentifier(schema) + "." + quoteIdentifier(table);
        this.description = description == null || description.isBlank() ? this.qualifiedTable : description;
    }

    private static Connection openConnection(String jdbcUrl, String username, String password) throws SQLException {
        if (jdbcUrl == null || !jdbcUrl.startsWith("jdbc:postgresql:")) {
            throw new IllegalArgumentException("外置元数据存储仅支持 jdbc:postgresql: 连接串");
        }
        Properties props = new Properties();
        props.setProperty("user", username == null ? "" : username);
        props.setProperty("password", password == null ? "" : password);
        props.setProperty("connectTimeout", "5");
        props.setProperty("socketTimeout", "10");
        props.setProperty("loginTimeout", "5");
        Connection conn = DriverManager.getConnection(jdbcUrl, props);
        try (var st = conn.createStatement()) {
            st.execute("SET lock_timeout='5s'");
            st.execute("SET statement_timeout='10s'");
            return conn;
        } catch (SQLException e) {
            conn.close();
            throw e;
        }
    }

    private static String quoteIdentifier(String name) {
        if (name == null || !name.matches("[A-Za-z_][A-Za-z0-9_]{0,62}")) {
            throw new IllegalArgumentException("非法的 PostgreSQL 标识符: " + name);
        }
        return "\"" + name + "\"";
    }

    private static String sanitizeUrl(String url) {
        if (url == null) return "unknown";
        int q = url.indexOf('?');
        String base = q >= 0 ? url.substring(0, q) : url;
        return base.replaceFirst("^jdbc:postgresql://", "");
    }

    @Override
    public Optional<StoredState> load() throws IOException {
        String sql = "SELECT version, payload FROM " + qualifiedTable + " WHERE state_key = ?";
        try (Connection conn = connectionSupplier.get();
                PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, STATE_KEY);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    return Optional.empty();
                }
                long version = rs.getLong(1);
                String payload = rs.getString(2);
                if (payload == null) {
                    throw new IOException("PostgreSQL 平台配置内容为空");
                }
                return Optional.of(new StoredState(version, payload.getBytes(StandardCharsets.UTF_8)));
            }
        } catch (SQLException e) {
            throw new IOException("无法从 PostgreSQL 加载平台配置: " + e.getMessage(), e);
        }
    }

    @Override
    public long save(byte[] payload, long expectedVersion) throws IOException {
        String jsonText = new String(payload, StandardCharsets.UTF_8);
        try (Connection conn = connectionSupplier.get()) {
            if (expectedVersion == 0L) {
                String insertSql = "INSERT INTO " + qualifiedTable
                        + " (state_key, version, payload, updated_at) VALUES (?, 1, ?, clock_timestamp()) "
                        + "ON CONFLICT (state_key) DO NOTHING";
                try (PreparedStatement ps = conn.prepareStatement(insertSql)) {
                    ps.setString(1, STATE_KEY);
                    ps.setString(2, jsonText);
                    int inserted = ps.executeUpdate();
                    if (inserted != 1) {
                        throw new ConcurrentModificationException("PostgreSQL 平台配置已由其他控制器初始化，请重新加载");
                    }
                    return 1L;
                }
            }
            String updateSql = "UPDATE " + qualifiedTable
                    + " SET version = version + 1, payload = ?, updated_at = clock_timestamp() "
                    + "WHERE state_key = ? AND version = ?";
            try (PreparedStatement ps = conn.prepareStatement(updateSql)) {
                ps.setString(1, jsonText);
                ps.setString(2, STATE_KEY);
                ps.setLong(3, expectedVersion);
                int updated = ps.executeUpdate();
                if (updated != 1) {
                    throw new ConcurrentModificationException(
                            "PostgreSQL 平台配置版本冲突（期望版本 " + expectedVersion + "），可能已发生主备切换");
                }
                return expectedVersion + 1L;
            }
        } catch (SQLException e) {
            throw new IOException("无法向 PostgreSQL 保存平台配置: " + e.getMessage(), e);
        }
    }

    @Override
    public String describe() {
        return description;
    }
}
