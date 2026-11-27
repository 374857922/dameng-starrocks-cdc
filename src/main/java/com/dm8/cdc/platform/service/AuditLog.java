package com.dm8.cdc.platform.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;

public final class AuditLog {
    public record Entry(long timestamp, String username, String ip, String action, String resource, int status) {}

    private final Path file;
    private final ObjectMapper mapper = new ObjectMapper();

    public AuditLog(Path file) {
        this.file = file;
    }

    public synchronized void append(Entry entry) throws IOException {
        Files.writeString(file, mapper.writeValueAsString(entry) + "\n",
                StandardOpenOption.CREATE, StandardOpenOption.APPEND);
    }

    public synchronized void export(String user, long from, long to, Path destination) throws IOException {
        try (var generator = mapper.getFactory().createGenerator(Files.newOutputStream(destination),
                com.fasterxml.jackson.core.JsonEncoding.UTF8)) {
            generator.writeStartArray();
            readMatching(user, from, to, generator::writeObject);
            generator.writeEndArray();
        }
    }

    public synchronized List<Entry> query(String user, long from, long to, int limit) throws IOException {
        var results = new java.util.ArrayDeque<Entry>();
        readMatching(user, from, to, entry -> {
            if (results.size() == limit) {
                results.removeFirst();
            }
            results.addLast(entry);
        });
        var ordered = new ArrayList<>(results);
        java.util.Collections.reverse(ordered);
        return ordered;
    }

    @FunctionalInterface
    private interface EntryConsumer {
        void accept(Entry entry) throws IOException;
    }

    private void readMatching(String user, long from, long to, EntryConsumer consumer) throws IOException {
        if (!Files.exists(file)) return;
        try (var reader = Files.newBufferedReader(file)) {
            String line;
            while ((line = reader.readLine()) != null) {
                Entry entry = mapper.readValue(line, Entry.class);
                if ((user == null || user.equals(entry.username()))
                        && entry.timestamp() >= from && entry.timestamp() <= to) {
                    consumer.accept(entry);
                }
            }
        }
    }
}
