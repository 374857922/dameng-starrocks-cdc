package com.dm8.cdc.worker;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

/**
 * Bounded, de-duplicated copy of the Debezium schema history that travels inside every Flink checkpoint.
 * Depends only on the JDK and Jackson so it can be unit-tested outside the isolated worker class path.
 *
 * <p>Debezium 1.9.7 {@code AbstractDatabaseHistory.recover} applies a record's {@code tableChanges}
 * (unless {@code database.history.prefer.ddl} is set): CREATE and ALTER overwrite the complete table,
 * an ALTER with {@code previousId} also removes the old id, DROP removes the table. A later change entry
 * therefore fully determines every table id it touches, and an earlier record whose every touched id is
 * touched again later is redundant. Records without table changes are replayed as DDL and always kept.
 */
final class SchemaHistoryState {
    static final String LIMIT_ENV = "CDC_DM_DEBEZIUM_SCHEMA_HISTORY_MAX_BYTES";
    /** Well below Flink's 5 MiB JobManager checkpoint-storage state limit, leaving room for the rest of the split. */
    static final long DEFAULT_LIMIT = 2L * 1024 * 1024;

    /** One serialized history record. {@code touched} is null when the record cannot be superseded. */
    static final class Entry {
        final String line;
        final long checkpointBytes;
        final Set<String> touched;

        private Entry(String line, long checkpointBytes, Set<String> touched) {
            this.line = line;
            this.checkpointBytes = checkpointBytes;
            this.touched = touched;
        }
    }

    private SchemaHistoryState() {}

    static Entry entry(ObjectMapper json, String line) throws IOException {
        if (line.indexOf('\n') >= 0 || line.indexOf('\r') >= 0) {
            throw new IOException("DM8 schema history record spans multiple lines");
        }
        JsonNode record = json.readTree(line);
        if (record == null || !record.isObject()) throw new IOException("Invalid DM8 schema history record");
        // The split stores the history as one JSON string: count its escaped UTF-8 bytes plus the escaped '\n'.
        long bytes = json.writeValueAsBytes(line).length - 2L + 2L;
        JsonNode changes = record.get("tableChanges");
        if (changes == null || !changes.isArray() || changes.isEmpty()) return new Entry(line, bytes, null);
        String source = record.path("source").toString();
        var touched = new LinkedHashSet<String>();
        for (JsonNode change : changes) {
            JsonNode id = change.get("id");
            if (id == null || !id.isTextual() || id.textValue().isEmpty()) return new Entry(line, bytes, null);
            touched.add(source + '\u0000' + id.textValue());
            JsonNode previous = change.get("previousId");
            if (previous != null
                    && previous.isTextual()
                    && !previous.textValue().isEmpty()) {
                touched.add(source + '\u0000' + previous.textValue());
            }
        }
        return new Entry(line, bytes, Collections.unmodifiableSet(touched));
    }

    /** Keeps the entries still needed for recovery, in their original order. */
    static List<Entry> compact(List<Entry> entries) {
        var later = new HashSet<String>();
        var kept = new ArrayList<Entry>(entries.size());
        for (int i = entries.size() - 1; i >= 0; i--) {
            Entry entry = entries.get(i);
            if (entry.touched == null || !later.containsAll(entry.touched)) kept.add(entry);
            if (entry.touched != null) later.addAll(entry.touched);
        }
        Collections.reverse(kept);
        return kept;
    }

    /** Renders compacted entries, failing before an oversized history can reach a checkpoint. */
    static String render(List<Entry> entries, long limit) throws IOException {
        long bytes = 2; // The surrounding JSON string quotes.
        int chars = 0;
        for (Entry entry : entries) {
            bytes += entry.checkpointBytes;
            chars += entry.line.length() + 1;
        }
        if (bytes > limit) {
            throw new IOException(
                    "DM8 schema history needs " + bytes + " bytes in the Flink checkpoint after keeping only "
                            + "the latest structure record per table, above the limit of " + limit + " bytes ("
                            + LIMIT_ENV + "). Capture fewer tables or raise " + LIMIT_ENV
                            + " while keeping it below the Flink checkpoint storage state limit (JobManager storage: 5 MiB).");
        }
        var text = new StringBuilder(chars);
        for (Entry entry : entries) text.append(entry.line).append('\n');
        return text.toString();
    }

    static long limit(String configured) {
        if (configured == null || configured.isBlank()) return DEFAULT_LIMIT;
        try {
            long value = Long.parseLong(configured.trim());
            if (value > 0) return value;
        } catch (NumberFormatException e) {
            // Reported below with the variable name.
        }
        throw new IllegalArgumentException(LIMIT_ENV + " must be a positive number of bytes");
    }

    /** Entries of {@code included} that {@link #compact} dropped, for pruning the live history. */
    static Set<Entry> superseded(List<Entry> included, List<Entry> kept) {
        Set<Entry> result = Collections.newSetFromMap(new IdentityHashMap<>());
        result.addAll(included);
        kept.forEach(result::remove);
        return result;
    }

    /** Compacts and renders newline-separated history records; used by the worker's tests. */
    static String compactLines(String lines, long limit) throws IOException {
        var json = new ObjectMapper();
        var entries = new ArrayList<Entry>();
        for (String line : lines.split("\n")) {
            if (!line.isEmpty()) entries.add(entry(json, line));
        }
        return render(compact(entries), limit);
    }
}
