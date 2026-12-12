package com.dm8.cdc.sink.jdbc;

import java.io.Serializable;

/** Immutable serializable configuration for the universal JDBC Pipeline Sink. */
public class JdbcSinkConfig implements Serializable {
    private static final long serialVersionUID = 1L;

    private final String dialect;
    private final String url;
    private final String username;
    private final String password;
    private final int batchSize;
    private final long flushIntervalMs;
    private final boolean autoCreateTable;
    private final boolean ignoreDropColumn;
    private final boolean dlqEnabled;
    private final boolean allowKeyless;
    private final JdbcFence fence;
    public static final long DEFAULT_BATCH_BYTES = 8L * 1024 * 1024;
    public static final long DEFAULT_EVENT_BYTES = 32L * 1024 * 1024;
    private final long batchBytes, eventBytes;
    private final String dlqTask, dlqPath;

    public JdbcSinkConfig(
            String dialect,
            String url,
            String username,
            String password,
            int batchSize,
            long flushIntervalMs,
            boolean autoCreateTable) {
        this(dialect, url, username, password, batchSize, flushIntervalMs, autoCreateTable, false);
    }

    public JdbcSinkConfig(
            String dialect,
            String url,
            String username,
            String password,
            int batchSize,
            long flushIntervalMs,
            boolean autoCreateTable,
            boolean ignoreDropColumn) {
        this(dialect, url, username, password, batchSize, flushIntervalMs, autoCreateTable, ignoreDropColumn, false);
    }

    public JdbcSinkConfig(
            String dialect,
            String url,
            String username,
            String password,
            int batchSize,
            long flushIntervalMs,
            boolean autoCreateTable,
            boolean ignoreDropColumn,
            boolean dlqEnabled) {
        this(
                dialect,
                url,
                username,
                password,
                batchSize,
                flushIntervalMs,
                autoCreateTable,
                ignoreDropColumn,
                dlqEnabled,
                false);
    }

    public JdbcSinkConfig(
            String dialect,
            String url,
            String username,
            String password,
            int batchSize,
            long flushIntervalMs,
            boolean autoCreateTable,
            boolean ignoreDropColumn,
            boolean dlqEnabled,
            boolean allowKeyless) {
        this(
                dialect,
                url,
                username,
                password,
                batchSize,
                flushIntervalMs,
                autoCreateTable,
                ignoreDropColumn,
                dlqEnabled,
                allowKeyless,
                null);
    }

    public JdbcSinkConfig(
            String dialect,
            String url,
            String username,
            String password,
            int batchSize,
            long flushIntervalMs,
            boolean autoCreateTable,
            boolean ignoreDropColumn,
            boolean dlqEnabled,
            boolean allowKeyless,
            JdbcFence fence) {
        this(
                dialect,
                url,
                username,
                password,
                batchSize,
                flushIntervalMs,
                autoCreateTable,
                ignoreDropColumn,
                dlqEnabled,
                allowKeyless,
                fence,
                DEFAULT_BATCH_BYTES,
                DEFAULT_EVENT_BYTES);
    }

    public JdbcSinkConfig(
            String dialect,
            String url,
            String username,
            String password,
            int batchSize,
            long flushIntervalMs,
            boolean autoCreateTable,
            boolean ignoreDropColumn,
            boolean dlqEnabled,
            boolean allowKeyless,
            JdbcFence fence,
            long batchBytes,
            long eventBytes) {
        this(
                dialect,
                url,
                username,
                password,
                batchSize,
                flushIntervalMs,
                autoCreateTable,
                ignoreDropColumn,
                dlqEnabled,
                allowKeyless,
                fence,
                batchBytes,
                eventBytes,
                "",
                "");
    }

    public JdbcSinkConfig(
            String dialect,
            String url,
            String username,
            String password,
            int batchSize,
            long flushIntervalMs,
            boolean autoCreateTable,
            boolean ignoreDropColumn,
            boolean dlqEnabled,
            boolean allowKeyless,
            JdbcFence fence,
            long batchBytes,
            long eventBytes,
            String dlqTask,
            String dlqPath) {
        if (dlqTask != null && !dlqTask.isEmpty()) JdbcIncidentStore.directory(java.nio.file.Path.of("."), dlqTask);
        this.dlqTask = dlqTask;
        this.dlqPath = dlqPath;
        if (batchBytes < 64 * 1024 || eventBytes < batchBytes || eventBytes > 64L * 1024 * 1024)
            throw new IllegalArgumentException("JDBC byte limits require 64 KiB <= batch <= event <= 64 MiB");
        if (batchSize > 100000) throw new IllegalArgumentException("JDBC batch size exceeds 100000 events");
        this.batchBytes = batchBytes;
        this.eventBytes = eventBytes;
        if (fence != null
                && (!"postgres".equalsIgnoreCase(dialect)
                        || url == null
                        || !url.startsWith("jdbc:postgresql:")
                        || autoCreateTable
                        || allowKeyless))
            throw new IllegalArgumentException("Fenced sink requires PostgreSQL, precreated tables and primary keys");
        this.fence = fence;
        this.allowKeyless = allowKeyless;
        this.dlqEnabled = dlqEnabled;
        this.dialect = dialect;
        this.url = url;
        this.username = username;
        this.password = password;
        this.batchSize = Math.max(1, batchSize);
        this.flushIntervalMs = Math.max(100L, flushIntervalMs);
        this.autoCreateTable = autoCreateTable;
        this.ignoreDropColumn = ignoreDropColumn;
    }

    String dlqTask() {
        return dlqTask;
    }

    java.nio.file.Path dlqDirectory() {
        var root = dlqPath == null || dlqPath.isBlank()
                ? JdbcIncidentStore.defaultRoot(java.nio.file.Path.of("data"))
                : java.nio.file.Path.of(dlqPath);
        return dlqTask == null || dlqTask.isEmpty() ? root : JdbcIncidentStore.directory(root, dlqTask);
    }

    // Old serialized configurations have zero in newly added fields.
    public long getBatchBytes() {
        return batchBytes == 0 ? DEFAULT_BATCH_BYTES : batchBytes;
    }

    public long getEventBytes() {
        return eventBytes == 0 ? DEFAULT_EVENT_BYTES : eventBytes;
    }

    public JdbcFence getFence() {
        return fence;
    }

    void fenceTransaction(java.sql.Connection conn) throws java.sql.SQLException {
        if (fence != null) fence.verify(conn);
    }

    public String getDialect() {
        return dialect;
    }

    public String getUrl() {
        return url;
    }

    public String getUsername() {
        return username;
    }

    public String getPassword() {
        return password;
    }

    public int getBatchSize() {
        return batchSize;
    }

    public long getFlushIntervalMs() {
        return flushIntervalMs;
    }

    public boolean isAutoCreateTable() {
        return autoCreateTable;
    }

    public boolean isDlqEnabled() {
        return dlqEnabled;
    }

    public boolean isAllowKeyless() {
        return allowKeyless;
    }

    void requireWritableSchema(org.apache.flink.cdc.common.schema.Schema schema) {
        if (!allowKeyless && schema.primaryKeys().isEmpty()) {
            throw new IllegalArgumentException(
                    "JDBC sink requires a primary key; sink.allow-keyless=true explicitly accepts duplicate/delete risks");
        }
    }

    public boolean isIgnoreDropColumn() {
        return ignoreDropColumn;
    }
}
