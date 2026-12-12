package com.dm8.cdc.platform.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public final class AuditLog {
    private static final Logger LOG = LoggerFactory.getLogger(AuditLog.class);

    public record Entry(long timestamp, String username, String ip, String action, String resource, int status) {}

    /** Matching entries, newest first, plus the number of unreadable lines skipped while scanning. */
    public record QueryResult(List<Entry> entries, long skippedLines) {}

    private final Path file;
    private final ObjectMapper mapper = new ObjectMapper();

    public AuditLog(Path file) {
        this.file = file;
    }

    public synchronized void append(Entry entry) throws IOException {
        byte[] line = (mapper.writeValueAsString(entry) + "\n").getBytes(StandardCharsets.UTF_8);
        try (var channel =
                FileChannel.open(file, StandardOpenOption.CREATE, StandardOpenOption.READ, StandardOpenOption.WRITE)) {
            long size = channel.size();
            ByteBuffer last = ByteBuffer.allocate(1);
            // A crash mid-append leaves a line without its terminator; start a new line so the next entry
            // is not glued onto the truncated one and lost with it.
            boolean terminate = size > 0 && channel.read(last, size - 1) == 1 && last.get(0) != '\n';
            ByteBuffer out = ByteBuffer.allocate(line.length + (terminate ? 1 : 0));
            if (terminate) {
                out.put((byte) '\n');
            }
            out.put(line).flip();
            long position = size;
            while (out.hasRemaining()) {
                position += channel.write(out, position);
            }
        }
    }

    /** Writes matching entries as a JSON array; returns the number of unreadable lines skipped. */
    public synchronized long export(String user, long from, long to, Path destination) throws IOException {
        try (var generator = mapper.getFactory()
                .createGenerator(Files.newOutputStream(destination), com.fasterxml.jackson.core.JsonEncoding.UTF8)) {
            generator.writeStartArray();
            long skipped = readMatching(user, from, to, generator::writeObject);
            generator.writeEndArray();
            return skipped;
        }
    }

    public synchronized QueryResult query(String user, long from, long to, int limit) throws IOException {
        var results = new java.util.ArrayDeque<Entry>();
        long skipped = readMatching(user, from, to, entry -> {
            if (results.size() == limit) {
                results.removeFirst();
            }
            results.addLast(entry);
        });
        var ordered = new ArrayList<>(results);
        java.util.Collections.reverse(ordered);
        return new QueryResult(ordered, skipped);
    }

    @FunctionalInterface
    private interface EntryConsumer {
        void accept(Entry entry) throws IOException;
    }

    private long readMatching(String user, long from, long to, EntryConsumer consumer) throws IOException {
        if (!Files.exists(file)) return 0;
        long skipped = 0;
        long lineNumber = 0;
        try (var reader = Files.newBufferedReader(file)) {
            String line;
            while ((line = reader.readLine()) != null) {
                lineNumber++;
                if (line.isBlank()) {
                    continue;
                }
                Entry entry;
                try {
                    entry = mapper.readValue(line, Entry.class);
                } catch (JsonProcessingException e) {
                    entry = null;
                }
                if (entry == null) {
                    if (skipped == 0) {
                        LOG.warn("Skipping unreadable audit line {} in {}", lineNumber, file);
                    }
                    skipped++;
                    continue;
                }
                if ((user == null || user.equals(entry.username()))
                        && entry.timestamp() >= from
                        && entry.timestamp() <= to) {
                    consumer.accept(entry);
                }
            }
        }
        if (skipped > 1) {
            LOG.warn("Skipped {} unreadable audit lines in {}", skipped, file);
        }
        return skipped;
    }
}
