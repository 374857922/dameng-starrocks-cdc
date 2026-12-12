package com.dm8.cdc.platform.service;

import java.sql.*;
import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

/**
 * PostgreSQL lease/fencing primitive used by opt-in managed PostgreSQL JDBC tasks.
 * Correctness requires all protected writes and the fence check to share one target transaction.
 */
public final class PostgresTaskLease {
    public record Grant(String taskKey, UUID owner, long epoch, Instant expiresAt) {}

    private final String table;

    public PostgresTaskLease(String schema, String name) {
        table = identifier(schema) + "." + identifier(name);
    }

    private static String identifier(String name) {
        if (name == null || !name.matches("[A-Za-z_][A-Za-z0-9_]{0,62}"))
            throw new IllegalArgumentException("Invalid lease table identifier");
        return "\"" + name + "\"";
    }

    private static void requireAutoCommit(Connection c) throws SQLException {
        if (!c.getAutoCommit()) throw new SQLException("Lease operations require their own auto-commit connection");
    }

    private static long ttl(Duration duration) {
        if (duration == null
                || duration.compareTo(Duration.ofSeconds(1)) < 0
                || duration.compareTo(Duration.ofMinutes(5)) > 0)
            throw new IllegalArgumentException("Lease TTL must be 1 second to 5 minutes");
        return duration.toMillis();
    }

    private static void validate(String key, UUID owner) {
        if (key == null || !key.matches("[A-Za-z0-9_:-]{1,128}") || owner == null)
            throw new IllegalArgumentException("Invalid lease identity");
    }
    /** Atomically acquire if absent/expired, using database time and a strictly increasing epoch. */
    public Optional<Grant> acquire(Connection c, String key, UUID owner, Duration duration) throws SQLException {
        requireAutoCommit(c);
        validate(key, owner);
        long ms = ttl(duration);
        String sql = "INSERT INTO " + table
                + " AS lease (task_key,owner_id,epoch,expires_at) VALUES (?, ?, 1, clock_timestamp() + ? * interval '1 millisecond') "
                + "ON CONFLICT (task_key) DO UPDATE SET owner_id=EXCLUDED.owner_id,epoch=lease.epoch+1,"
                + "expires_at=clock_timestamp() + ? * interval '1 millisecond' "
                + "WHERE lease.expires_at<=clock_timestamp() RETURNING epoch,expires_at";
        try (var ps = c.prepareStatement(sql)) {
            ps.setString(1, key);
            ps.setObject(2, owner);
            ps.setLong(3, ms);
            ps.setLong(4, ms);
            return grant(ps, key, owner);
        }
    }
    /** Expired or replaced leases cannot be revived. */
    public Optional<Grant> renew(Connection c, Grant existing, Duration duration) throws SQLException {
        requireAutoCommit(c);
        validate(existing.taskKey, existing.owner);
        long ms = ttl(duration);
        try (var ps = c.prepareStatement(
                "UPDATE " + table + " SET expires_at=clock_timestamp()+? * interval '1 millisecond' "
                        + "WHERE task_key=? AND owner_id=? AND epoch=? AND expires_at>clock_timestamp() RETURNING epoch,expires_at")) {
            ps.setLong(1, ms);
            ps.setString(2, existing.taskKey);
            ps.setObject(3, existing.owner);
            ps.setLong(4, existing.epoch);
            return grant(ps, existing.taskKey, existing.owner);
        }
    }
    /** Keep the epoch row forever; deletion would allow token reuse. */
    public boolean release(Connection c, Grant existing) throws SQLException {
        requireAutoCommit(c);
        validate(existing.taskKey, existing.owner);
        try (var ps = c.prepareStatement(
                "UPDATE " + table
                        + " SET expires_at=clock_timestamp() WHERE task_key=? AND owner_id=? AND epoch=? AND expires_at>clock_timestamp()")) {
            ps.setString(1, existing.taskKey);
            ps.setObject(2, existing.owner);
            ps.setLong(3, existing.epoch);
            return ps.executeUpdate() == 1;
        }
    }
    /**
     * Acquire a transaction-held row lock and validate the current epoch against DB time.
     * Call BEFORE any target DML in the SAME PostgreSQL transaction, at READ COMMITTED.
     * Caller must roll back on failure. A successor cannot acquire while this lock is held,
     * even if the wall-clock lease expires. Never use this to fence another database.
     */
    public void fenceTransaction(Connection c, Grant existing) throws SQLException {
        if (c.getAutoCommit() || c.getTransactionIsolation() != Connection.TRANSACTION_READ_COMMITTED)
            throw new SQLException("Fence requires a READ COMMITTED transaction");
        validate(existing.taskKey, existing.owner);
        Instant expiry;
        try (var ps =
                c.prepareStatement("SELECT owner_id,epoch,expires_at FROM " + table + " WHERE task_key=? FOR UPDATE")) {
            ps.setString(1, existing.taskKey);
            try (var rs = ps.executeQuery()) {
                if (!rs.next()
                        || !existing.owner.equals(rs.getObject(1, UUID.class))
                        || existing.epoch != rs.getLong(2))
                    throw new SQLException("Stale or missing fencing epoch", "55000");
                expiry = rs.getTimestamp(3).toInstant();
            }
        }
        try (var st = c.createStatement();
                var rs = st.executeQuery("SELECT clock_timestamp()")) {
            if (!rs.next() || !expiry.isAfter(rs.getTimestamp(1).toInstant()))
                throw new SQLException("Lease expired", "55000");
        }
    }

    private static Optional<Grant> grant(PreparedStatement ps, String key, UUID owner) throws SQLException {
        try (var rs = ps.executeQuery()) {
            return rs.next()
                    ? Optional.of(new Grant(
                            key, owner, rs.getLong(1), rs.getTimestamp(2).toInstant()))
                    : Optional.empty();
        }
    }
}
