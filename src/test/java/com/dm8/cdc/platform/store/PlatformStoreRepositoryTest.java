package com.dm8.cdc.platform.store;

import static org.junit.jupiter.api.Assertions.*;

import com.dm8.cdc.platform.model.PlatformModels;
import java.io.IOException;
import java.nio.file.Path;
import java.util.ConcurrentModificationException;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class PlatformStoreRepositoryTest {

    /** In-memory CAS repository simulating shared PostgreSQL metadata storage across two controllers. */
    private static final class SharedCasRepository implements PlatformStateRepository {
        private long version;
        private byte[] payload;

        @Override
        public synchronized Optional<StoredState> load() {
            return payload == null ? Optional.empty() : Optional.of(new StoredState(version, payload.clone()));
        }

        @Override
        public synchronized long save(byte[] nextPayload, long expectedVersion) {
            if (expectedVersion != version) {
                throw new ConcurrentModificationException(
                        "Expected version " + expectedVersion + " but was " + version);
            }
            this.payload = nextPayload.clone();
            this.version++;
            return this.version;
        }

        @Override
        public String describe() {
            return "memory://shared-cas";
        }
    }

    @Test
    void detectsOptimisticLockConflictAndRecoversOnReload(@TempDir Path dirA, @TempDir Path dirB) {
        // Share the same master key across both controller nodes by using the same dataDir for CryptoUtils
        SharedCasRepository shared = new SharedCasRepository();
        PlatformStore leaderA = new PlatformStore(dirA.toFile(), "StrongGovPass@2026", shared);
        PlatformStore standbyB = new PlatformStore(dirA.toFile(), "StrongGovPass@2026", shared);

        assertEquals(1L, leaderA.stateVersion());
        assertEquals(1L, standbyB.stateVersion());

        PlatformModels.DataSourceConfig ds = new PlatformModels.DataSourceConfig();
        ds.id = "ds-gov-pg";
        ds.name = "政务元数据库";
        ds.type = "postgres";
        ds.host = "10.10.1.5";
        ds.port = 5432;
        ds.databaseName = "gov_meta";
        ds.username = "dsp";
        ds.password = "Secret@123456";
        leaderA.saveDataSource(ds);
        assertEquals(2L, leaderA.stateVersion());

        // Stale standby B still at version 1 must fail closed on write
        PlatformModels.DataSourceConfig conflicting = new PlatformModels.DataSourceConfig();
        conflicting.id = "ds-conflict";
        conflicting.name = "冲突源";
        conflicting.type = "mysql";
        conflicting.host = "10.10.1.6";
        conflicting.port = 3306;
        assertThrows(ConcurrentModificationException.class, () -> standbyB.saveDataSource(conflicting));

        // After failover, standby B reloads from shared repository and can safely read & write
        standbyB.reloadFromRepository();
        assertEquals(2L, standbyB.stateVersion());
        PlatformModels.DataSourceConfig loaded = standbyB.findDataSource("ds-gov-pg");
        assertNotNull(loaded);
        assertEquals("Secret@123456", loaded.password);

        standbyB.saveDataSource(conflicting);
        assertEquals(3L, standbyB.stateVersion());
    }

    @Test
    void postgresRepositoryRejectsInvalidJdbcUrlAndIdentifiers() {
        assertThrows(
                IllegalArgumentException.class,
                () -> new PostgresPlatformStateRepository(
                        "jdbc:postgresql://127.0.0.1:5432/db", "u", "p", "bad;schema", "t"));
        assertThrows(
                IllegalArgumentException.class,
                () -> new PostgresPlatformStateRepository(
                        "jdbc:postgresql://127.0.0.1:5432/db", "u", "p", "public", "bad table"));
        var repo = new PostgresPlatformStateRepository("jdbc:mysql://127.0.0.1:3306/db", "u", "p");
        assertThrows(IllegalArgumentException.class, repo::load);
    }

    @Test
    void fileRepositoryTracksVersionAndRejectsStaleSave(@TempDir Path dir) throws IOException {
        FilePlatformStateRepository repo = new FilePlatformStateRepository(
                dir.resolve("platform-store.json").toFile());
        assertTrue(repo.load().isEmpty());
        long v1 = repo.save("{\"users\":[]}".getBytes(), 0L);
        assertEquals(1L, v1);
        assertThrows(ConcurrentModificationException.class, () -> repo.save("{}".getBytes(), 0L));
        long v2 = repo.save("{\"users\":[]}".getBytes(), 1L);
        assertEquals(2L, v2);
    }
}
