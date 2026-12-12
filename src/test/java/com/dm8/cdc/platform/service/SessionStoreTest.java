package com.dm8.cdc.platform.service;

import static org.junit.jupiter.api.Assertions.*;

import com.dm8.cdc.platform.store.PlatformStore;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class SessionStoreTest {

    @Test
    void sharedSessionStoreAllowsSeamlessFailoverBetweenControllers(@TempDir Path dir) {
        PlatformStore store = new PlatformStore(dir.toFile(), "StrongGovPass@2026");
        SessionStore shared = new SessionStore.InMemory();

        AuthService ctrlA = new AuthService(store, shared);
        AuthService ctrlB = new AuthService(store, shared);

        var session = ctrlA.login("admin", "StrongGovPass@2026", "127.0.0.1");
        assertNotNull(session);
        assertEquals(64, SessionStore.tokenHash(session.token).length());
        assertNotEquals(session.token, SessionStore.tokenHash(session.token));

        // Controller B validates the token issued by Controller A seamlessly
        var validated = ctrlB.validateToken(session.token);
        assertNotNull(validated);
        assertEquals("admin", validated.username);
        assertEquals("ADMIN", validated.role);

        // Changing password on Controller B revokes other sessions for the same user
        var second = ctrlA.login("admin", "StrongGovPass@2026", "127.0.0.1");
        assertNotNull(second);
        assertTrue(ctrlB.changePassword("admin", "StrongGovPass@2026", "NewStrongGov@2027", session.token));
        assertNotNull(ctrlA.validateToken(session.token));
        assertNull(ctrlA.validateToken(second.token));

        ctrlB.logout(session.token);
        assertNull(ctrlA.validateToken(session.token));
    }

    @Test
    void postgresSessionStoreRejectsInvalidIdentifiers() {
        assertThrows(
                IllegalArgumentException.class,
                () -> new SessionStore.Postgres("jdbc:postgresql://127.0.0.1/db", "u", "p", "bad;schema", "t"));
        assertThrows(
                IllegalArgumentException.class,
                () -> new SessionStore.Postgres("jdbc:postgresql://127.0.0.1/db", "u", "p", "public", "bad table"));
    }
}
