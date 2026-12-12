package com.dm8.cdc.platform.service;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.file.*;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.StateRecoveryOptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class SharedCheckpointStorageTest {
    @TempDir
    Path dir;

    static final String ID = "fixture-storage-001";

    @Test
    void sharedStoreSelectionAndFailClosedRecovery() throws Exception {
        Path root = Files.createDirectory(dir.resolve("shared")), local = dir.resolve("local");
        Files.writeString(root.resolve(SharedCheckpointStorage.ROOT_MARKER), ID);
        var store = new SharedCheckpointStorage(root.toUri().toString(), ID, new Configuration());
        var cfg = new Configuration();
        assertTrue(store.prepare(cfg, "task-1", local, "fingerprint").isEmpty());
        assertTrue(cfg.get(CheckpointingOptions.CHECKPOINTS_DIRECTORY).contains(ID + "/task-1"));
        assertThrows(Exception.class, () -> store.prepare(new Configuration(), "task-1", local, "fingerprint"));
        Path job = Files.createDirectories(root.resolve(ID).resolve("task-1").resolve("a".repeat(32)));
        Path checkpoint = Files.createDirectories(job.resolve("chk-7"));
        Files.writeString(checkpoint.resolve("_metadata"), "fixture-not-real-flink-metadata");
        Files.createDirectories(job.resolve("chk-8"));
        var resumed = new Configuration();
        assertEquals(
                7,
                store.prepare(resumed, "task-1", local, "fingerprint")
                        .orElseThrow()
                        .id());
        assertTrue(resumed.get(StateRecoveryOptions.SAVEPOINT_PATH).endsWith("chk-7"));
        assertThrows(Exception.class, () -> store.prepare(new Configuration(), "task-1", local, "changed"));
        assertThrows(Exception.class, () -> SharedCheckpointStorage.requireLocal(local));
        assertThrows(
                Exception.class,
                () -> store.prepare(new Configuration(), "task-1", dir.resolve("lost"), "fingerprint"));
        Files.delete(root.resolve(SharedCheckpointStorage.ROOT_MARKER));
        assertThrows(Exception.class, () -> store.prepare(new Configuration(), "task-1", local, "fingerprint"));
    }

    @Test
    void rejectsImplicitLocalMigrationAndUnsafeRoot() throws Exception {
        var root = Files.createDirectory(dir.resolve("shared"));
        Files.writeString(root.resolve(SharedCheckpointStorage.ROOT_MARKER), ID);
        var local = Files.createDirectory(dir.resolve("local"));
        Files.writeString(local.resolve("position.fingerprint"), "old");
        var store = new SharedCheckpointStorage(root.toUri().toString(), ID, new Configuration());
        assertThrows(Exception.class, () -> store.prepare(new Configuration(), "task-1", local, "old"));
        assertThrows(
                IllegalArgumentException.class,
                () -> new SharedCheckpointStorage("s3://bucket/", ID, new Configuration()));
        assertThrows(
                IllegalArgumentException.class,
                () -> new SharedCheckpointStorage("s3://user:pass@bucket/prefix", ID, new Configuration()));
    }
}
