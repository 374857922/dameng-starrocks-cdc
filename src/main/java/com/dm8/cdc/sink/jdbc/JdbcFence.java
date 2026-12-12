package com.dm8.cdc.sink.jdbc;

import com.dm8.cdc.platform.service.PostgresTaskLease;
import java.io.Serializable;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Instant;
import java.util.UUID;

/** Immutable identity; expiry is read from the locked target lease row, not the serialized job. */
public record JdbcFence(String schema, String table, String taskKey, UUID owner, long epoch) implements Serializable {
    public JdbcFence {
        new PostgresTaskLease(schema, table);
        if (taskKey == null || !taskKey.matches("[A-Za-z0-9_:-]{1,128}") || owner == null || epoch <= 0)
            throw new IllegalArgumentException("Invalid PostgreSQL fence identity");
    }

    public static JdbcFence parse(String value) {
        if (value == null || value.isBlank()) return null;
        String[] fields = value.split("/", -1);
        if (fields.length != 5) throw new IllegalArgumentException("Invalid PostgreSQL fence identity");
        return new JdbcFence(fields[0], fields[1], fields[2], UUID.fromString(fields[3]), Long.parseLong(fields[4]));
    }

    public String encode() {
        return schema + "/" + table + "/" + taskKey + "/" + owner + "/" + epoch;
    }

    public void verify(Connection conn) throws SQLException {
        new PostgresTaskLease(schema, table)
                .fenceTransaction(conn, new PostgresTaskLease.Grant(taskKey, owner, epoch, Instant.EPOCH));
    }
}
