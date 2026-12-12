package com.dm8.cdc.platform.service;

import com.dm8.cdc.platform.model.PlatformModels.DataSourceConfig;
import com.dm8.cdc.sink.jdbc.JdbcFence;
import java.sql.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;

/** One execution, one immutable epoch. On first uncertain renewal stop permanently. */
final class PostgresLeaseSession implements AutoCloseable {
    private static final String SCHEMA = "public", TABLE = "datasyncpilot_task_lease";
    private static final Duration TTL = Duration.ofSeconds(30);
    private final PostgresTaskLease lease;
    private final String schema, table;
    private final String url, user, password;
    private final Runnable onLost;
    private final PostgresTaskLease.Grant grant;
    private final ScheduledExecutorService renewer = Executors.newSingleThreadScheduledExecutor(r -> {
        var t = new Thread(r, "postgres-lease-renew");
        t.setDaemon(true);
        return t;
    });
    private final AtomicBoolean closed = new AtomicBoolean();
    private volatile String state = "HELD";

    static PostgresLeaseSession open(DataSourceConfig sink, String taskId, Runnable onLost) throws SQLException {
        return new PostgresLeaseSession(
                DiagnosticService.buildJdbcUrl(sink), sink.username, sink.password, taskId, onLost);
    }

    PostgresLeaseSession(String url, String user, String password, String taskId, Runnable onLost) throws SQLException {
        this(url, user, password, taskId, onLost, SCHEMA, TABLE);
    }

    PostgresLeaseSession(
            String url, String user, String password, String taskId, Runnable onLost, String schema, String table)
            throws SQLException {
        this.schema = schema;
        this.table = table;
        this.lease = new PostgresTaskLease(schema, table);
        this.url = url;
        this.user = user;
        this.password = password;
        this.onLost = onLost;
        // Hash to handle historical task identifiers safely and keep key length fixed.
        String key = "dsp:" + java.util.HexFormat.of().formatHex(sha256(taskId));
        try (var c = connect()) {
            grant = lease.acquire(c, key, UUID.randomUUID(), TTL)
                    .orElseThrow(
                            () -> new SQLException("Task lease already held; retry only after confirmed stop/expiry"));
        } catch (SQLException | RuntimeException e) {
            renewer.shutdownNow();
            throw e;
        }
        renewer.scheduleWithFixedDelay(this::renew, 5, 5, TimeUnit.SECONDS);
    }

    private static byte[] sha256(String value) {
        try {
            return java.security.MessageDigest.getInstance("SHA-256")
                    .digest(value.getBytes(java.nio.charset.StandardCharsets.UTF_8));
        } catch (java.security.NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    private Connection connect() throws SQLException {
        var p = new Properties();
        p.setProperty("user", user == null ? "" : user);
        p.setProperty("password", password == null ? "" : password);
        p.setProperty("connectTimeout", "5");
        p.setProperty("socketTimeout", "8");
        p.setProperty("loginTimeout", "5");
        Connection c = DriverManager.getConnection(url, p);
        try (var st = c.createStatement()) {
            st.execute("SET lock_timeout='5s'");
            st.execute("SET statement_timeout='7s'");
            return c;
        } catch (SQLException e) {
            c.close();
            throw e;
        }
    }

    JdbcFence fence() {
        return new JdbcFence(schema, table, grant.taskKey(), grant.owner(), grant.epoch());
    }

    String state() {
        return state;
    }

    private void renew() {
        if (closed.get()) return;
        try (var c = connect()) {
            if (lease.renew(c, grant, TTL).isEmpty()) throw new SQLException("Lease lost");
        } catch (Exception e) {
            if (closed.compareAndSet(false, true)) {
                state = "LOST";
                renewer.shutdown();
                onLost.run();
            }
        }
    }
    /** No early release: an uncertain client termination must never shorten the old epoch. */
    @Override
    public void close() {
        if (closed.compareAndSet(false, true)) {
            state = "STOPPED";
            renewer.shutdownNow();
        }
    }
}
