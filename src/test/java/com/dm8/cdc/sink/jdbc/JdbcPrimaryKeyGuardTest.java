package com.dm8.cdc.sink.jdbc;

import static org.junit.jupiter.api.Assertions.*;

import java.sql.SQLException;
import java.util.Set;
import org.junit.jupiter.api.Test;

class JdbcPrimaryKeyGuardTest {
    @Test
    void requiresExactPhysicalKeyEvenForCompositeKeys() {
        assertDoesNotThrow(() -> JdbcPrimaryKeyGuard.requireMatch(Set.of("id", "city"), Set.of("city", "id"), 2));
        assertThrows(SQLException.class, () -> JdbcPrimaryKeyGuard.requireMatch(Set.of("id"), Set.of(), 1));
        assertThrows(SQLException.class, () -> JdbcPrimaryKeyGuard.requireMatch(Set.of("id"), Set.of("id", "city"), 1));
        assertThrows(SQLException.class, () -> JdbcPrimaryKeyGuard.requireMatch(Set.of("id"), Set.of("ID"), 1));
        assertThrows(SQLException.class, () -> JdbcPrimaryKeyGuard.requireMatch(Set.of("id"), Set.of("id"), 2));
    }
}
