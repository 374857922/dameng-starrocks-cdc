package com.dm8.cdc.platform.service;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.HexFormat;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ConcurrentHashMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 平台会话存储抽象（单机默认内存，多控制器 HA 模式自动切换为 PostgreSQL 共享会话表）。
 *
 * <p>安全设计：外部持久化只存储 Bearer Token 的 {@code SHA-256} 摘要，绝不明文落库。
 */
public interface SessionStore {

    void put(AuthService.SessionInfo session);

    AuthService.SessionInfo get(String token);

    void remove(String token);

    void revokeUserExcept(String username, String keepToken);

    void purgeExpired(long now);

    static String tokenHash(String token) {
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256").digest(token.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(digest);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    /** 根据环境变量自动选择内存实现或 PostgreSQL HA 共享会话实现。 */
    static SessionStore fromEnvironment() {
        String metaUrl = System.getenv("CDC_META_DB_URL");
        if (metaUrl != null && !metaUrl.isBlank()) {
            String user = System.getenv("CDC_META_DB_USER");
            String pass = System.getenv("CDC_META_DB_PASSWORD");
            String schema = envOrDefault("CDC_META_DB_SCHEMA", "public");
            String table = envOrDefault("CDC_HA_SESSION_TABLE", "datasyncpilot_sessions");
            return new Postgres(metaUrl.trim(), user, pass, schema, table);
        }
        return new InMemory();
    }

    private static String envOrDefault(String key, String fallback) {
        String val = System.getenv(key);
        return val == null || val.isBlank() ? fallback : val.trim();
    }

    /** 默认单机内存会话存储（按 Token SHA-256 索引，不额外暴露明文）。 */
    final class InMemory implements SessionStore {
        private final Map<String, AuthService.SessionInfo> sessions = new ConcurrentHashMap<>();

        @Override
        public void put(AuthService.SessionInfo session) {
            sessions.put(tokenHash(session.token), session);
        }

        @Override
        public AuthService.SessionInfo get(String token) {
            return sessions.get(tokenHash(token));
        }

        @Override
        public void remove(String token) {
            sessions.remove(tokenHash(token));
        }

        @Override
        public void revokeUserExcept(String username, String keepToken) {
            String keepHash = keepToken == null ? null : tokenHash(keepToken);
            sessions.entrySet()
                    .removeIf(e -> e.getValue().username.equalsIgnoreCase(username)
                            && (keepHash == null || !e.getKey().equals(keepHash)));
        }

        @Override
        public void purgeExpired(long now) {
            sessions.entrySet().removeIf(e -> e.getValue().expiresAt <= now);
        }
    }

    /** PostgreSQL 共享会话存储，实现多控制器 HA 主备切换管理员无感续接。 */
    final class Postgres implements SessionStore {
        private static final Logger LOG = LoggerFactory.getLogger(Postgres.class);

        @FunctionalInterface
        public interface ConnectionSupplier {
            Connection get() throws SQLException;
        }

        private final ConnectionSupplier connections;
        private final String qualifiedTable;

        public Postgres(String url, String user, String password, String schema, String table) {
            this(() -> open(url, user, password), schema, table);
        }

        public Postgres(ConnectionSupplier connections, String schema, String table) {
            this.connections = connections;
            this.qualifiedTable = quote(schema) + "." + quote(table);
        }

        private static Connection open(String url, String user, String password) throws SQLException {
            Properties props = new Properties();
            props.setProperty("user", user == null ? "" : user);
            props.setProperty("password", password == null ? "" : password);
            props.setProperty("connectTimeout", "5");
            props.setProperty("socketTimeout", "8");
            props.setProperty("loginTimeout", "5");
            Connection c = DriverManager.getConnection(url, props);
            try (var st = c.createStatement()) {
                st.execute("SET lock_timeout='5s'");
                st.execute("SET statement_timeout='7s'");
                return c;
            } catch (SQLException e) {
                c.close();
                throw e;
            }
        }

        private static String quote(String ident) {
            if (ident == null || !ident.matches("[A-Za-z_][A-Za-z0-9_]{0,62}")) {
                throw new IllegalArgumentException("非法的 PostgreSQL 会话表标识符: " + ident);
            }
            return "\"" + ident + "\"";
        }

        @Override
        public void put(AuthService.SessionInfo session) {
            String sql = "INSERT INTO " + qualifiedTable
                    + " (token_hash, username, display_name, role, expires_at) VALUES (?, ?, ?, ?, ?) "
                    + "ON CONFLICT (token_hash) DO UPDATE SET username=EXCLUDED.username, "
                    + "display_name=EXCLUDED.display_name, role=EXCLUDED.role, expires_at=EXCLUDED.expires_at";
            try (Connection c = connections.get();
                    PreparedStatement ps = c.prepareStatement(sql)) {
                ps.setString(1, tokenHash(session.token));
                ps.setString(2, session.username);
                ps.setString(3, session.displayName);
                ps.setString(4, session.role);
                ps.setLong(5, session.expiresAt);
                ps.executeUpdate();
            } catch (SQLException e) {
                throw new IllegalStateException("无法写入 PostgreSQL 共享会话", e);
            }
        }

        @Override
        public AuthService.SessionInfo get(String token) {
            String sql =
                    "SELECT username, display_name, role, expires_at FROM " + qualifiedTable + " WHERE token_hash = ?";
            try (Connection c = connections.get();
                    PreparedStatement ps = c.prepareStatement(sql)) {
                ps.setString(1, tokenHash(token));
                try (ResultSet rs = ps.executeQuery()) {
                    if (!rs.next()) return null;
                    return new AuthService.SessionInfo(
                            token, rs.getString(1), rs.getString(2), rs.getString(3), rs.getLong(4));
                }
            } catch (SQLException e) {
                LOG.warn("Failed to read shared session from PostgreSQL: {}", e.getMessage());
                return null;
            }
        }

        @Override
        public void remove(String token) {
            String sql = "DELETE FROM " + qualifiedTable + " WHERE token_hash = ?";
            try (Connection c = connections.get();
                    PreparedStatement ps = c.prepareStatement(sql)) {
                ps.setString(1, tokenHash(token));
                ps.executeUpdate();
            } catch (SQLException e) {
                LOG.warn("Failed to delete shared session from PostgreSQL: {}", e.getMessage());
            }
        }

        @Override
        public void revokeUserExcept(String username, String keepToken) {
            String keepHash = keepToken == null ? "" : tokenHash(keepToken);
            String sql = "DELETE FROM " + qualifiedTable + " WHERE LOWER(username) = LOWER(?) AND token_hash <> ?";
            try (Connection c = connections.get();
                    PreparedStatement ps = c.prepareStatement(sql)) {
                ps.setString(1, username);
                ps.setString(2, keepHash);
                ps.executeUpdate();
            } catch (SQLException e) {
                LOG.warn("Failed to revoke user sessions in PostgreSQL: {}", e.getMessage());
            }
        }

        @Override
        public void purgeExpired(long now) {
            String sql = "DELETE FROM " + qualifiedTable + " WHERE expires_at <= ?";
            try (Connection c = connections.get();
                    PreparedStatement ps = c.prepareStatement(sql)) {
                ps.setLong(1, now);
                ps.executeUpdate();
            } catch (SQLException e) {
                LOG.debug("Failed to purge expired sessions: {}", e.getMessage());
            }
        }
    }
}
