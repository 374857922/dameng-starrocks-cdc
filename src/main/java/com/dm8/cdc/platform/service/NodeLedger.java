package com.dm8.cdc.platform.service;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.file.*;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.*;

/** One process owns a ledger directory. Atomic durable writes precede external effects. */
final class NodeLedger implements AutoCloseable {
    record Entry(String node, String attempt) {}

    private final Path path;
    private final FileChannel channel;
    private final FileLock lock;
    private final ObjectMapper json = new ObjectMapper();
    private Map<String, Entry> entries;

    NodeLedger(Path path) throws IOException {
        this.path = path.toAbsolutePath().normalize();
        Files.createDirectories(this.path.getParent());
        channel = FileChannel.open(
                this.path.resolveSibling(this.path.getFileName() + ".lock"),
                StandardOpenOption.CREATE,
                StandardOpenOption.WRITE);
        FileLock acquired = null;
        try {
            acquired = channel.tryLock();
            if (acquired == null) throw new IOException("Execution ledger already owned by another process");
            if (Files.exists(this.path) && Files.size(this.path) > 8 * 1024 * 1024)
                throw new IOException("Execution ledger too large");
            entries = Files.exists(this.path)
                    ? json.readValue(this.path.toFile(), new TypeReference<Map<String, Entry>>() {})
                    : new LinkedHashMap<>();
            if (entries == null) throw new IOException("Invalid execution ledger");
            lock = acquired;
        } catch (IOException | RuntimeException e) {
            if (acquired != null) acquired.release();
            channel.close();
            throw e;
        }
    }

    synchronized Entry get(String task) {
        return entries.get(task);
    }

    synchronized Map<String, Entry> all() {
        return Map.copyOf(entries);
    }

    synchronized void put(String task, Entry entry) throws IOException {
        var next = new LinkedHashMap<>(entries);
        next.put(task, entry);
        persist(next);
    }

    synchronized void putAll(Map<String, Entry> additions) throws IOException {
        var next = new LinkedHashMap<>(entries);
        next.putAll(additions);
        if (!next.equals(entries)) persist(next);
    }

    synchronized void replace(Map<String, Entry> additions, Set<String> removals) throws IOException {
        var next = new LinkedHashMap<>(entries);
        removals.forEach(next::remove);
        next.putAll(additions);
        persist(next);
    }

    synchronized void remove(String task) throws IOException {
        var next = new LinkedHashMap<>(entries);
        next.remove(task);
        persist(next);
    }

    private void persist(Map<String, Entry> next) throws IOException {
        if (next.size() > 10000) throw new IOException("Execution ledger capacity exceeded");
        Path parent = path.getParent();
        Path tmp = createTempFile(parent, "execution-", ".tmp");
        try {
            json.writeValue(tmp.toFile(), next);
            if (Files.size(tmp) > 8 * 1024 * 1024) throw new IOException("Execution ledger exceeds durable size limit");
            try (var out = FileChannel.open(tmp, StandardOpenOption.WRITE)) {
                out.force(true);
            }
            Files.move(tmp, path, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            entries = next;
        } finally {
            Files.deleteIfExists(tmp);
        }
    }

    private static Path createTempFile(Path parent, String prefix, String suffix) throws IOException {
        try {
            return Files.createTempFile(
                    parent,
                    prefix,
                    suffix,
                    PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------")));
        } catch (UnsupportedOperationException ignored) {
            return Files.createTempFile(parent, prefix, suffix);
        }
    }

    @Override
    public synchronized void close() throws IOException {
        if (lock.isValid()) lock.release();
        channel.close();
    }
}
