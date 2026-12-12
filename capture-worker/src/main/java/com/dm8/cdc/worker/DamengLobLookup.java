package com.dm8.cdc.worker;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Types;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Resolves DM LogMiner placeholders without changing instance-wide settings.
 *
 * <p>Placeholders only in the before image are stripped and flagged with {@code dm8LobBeforeUnavailable}
 * (the key still identifies the row), with or without lookup. After-image placeholders need
 * an explicit lookup policy. SCN_LOOKUP reads the committed transaction view, not the intermediate
 * state of multiple changes to the same row within a transaction. No missing historical row is synthesized.
 */
final class DamengLobLookup implements AutoCloseable {
    private static final Logger LOG = LoggerFactory.getLogger(DamengLobLookup.class);
    private static final int MAX_CHARS_PER_EVENT = 4 * 1024 * 1024;
    /** Debezium's placeholder for an unchanged LOB column omitted from LogMiner (non-LOB-only UPDATE). */
    private static final String UNAVAILABLE = "__debezium_unavailable_value";
    /** The same placeholder on a binary column, as encoded by the JSON converter. */
    private static final String UNAVAILABLE_BYTES =
            java.util.Base64.getEncoder().encodeToString(UNAVAILABLE.getBytes(java.nio.charset.StandardCharsets.UTF_8));

    private static final java.util.Set<String> MARKERS =
            java.util.Set.of("OUT_CLOB", "OUT_BLOB", UNAVAILABLE, UNAVAILABLE_BYTES);

    enum Policy {
        STRICT,
        SCN_LOOKUP,
        LATEST_LOOKUP
    }

    private final Policy policy =
            policy(System.getenv("CDC_DM_DEBEZIUM_LOB_POLICY"), System.getenv("CDC_DM_DEBEZIUM_LOB_LOOKUP"));

    static Policy policy(String configured, String legacy) {
        if (configured == null || configured.isBlank()) {
            return Boolean.parseBoolean(legacy) ? Policy.LATEST_LOOKUP : Policy.STRICT;
        }
        try {
            return Policy.valueOf(configured.trim().toUpperCase(java.util.Locale.ROOT));
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException(
                    "CDC_DM_DEBEZIUM_LOB_POLICY must be STRICT, SCN_LOOKUP or LATEST_LOOKUP");
        }
    }

    /** Only explicit event commit SCN is accepted; connector progress SCN is not an event commit. */
    static String commitScn(com.fasterxml.jackson.databind.JsonNode source) throws IOException {
        var node = source.path("commit_scn");
        if (!(node.isTextual() || node.isIntegralNumber())) {
            throw new IOException("DM8 LOB flashback requires source.commit_scn");
        }
        String value = node.asText();
        if (!value.matches("[0-9]{1,19}")) {
            throw new IOException("Invalid DM8 commit SCN");
        }
        try {
            long parsed = Long.parseLong(value);
            if (parsed <= 0) throw new NumberFormatException();
            return Long.toString(parsed);
        } catch (NumberFormatException e) {
            throw new IOException("Invalid DM8 commit SCN");
        }
    }

    static String lookupSql(String owner, String table, List<String> keys, List<String> columns, String commitScn) {
        // The SCN literal is canonicalized as a positive signed long, never arbitrary SQL.
        String flashback = "";
        if (commitScn != null) {
            long scn = Long.parseLong(commitScn);
            if (scn <= 0 || !Long.toString(scn).equals(commitScn)) {
                throw new IllegalArgumentException("Invalid canonical commit SCN");
            }
            flashback = " AS OF SCN " + scn;
        }
        String selection =
                String.join(", ", columns.stream().map(DamengLobLookup::quote).toList());
        String predicate = String.join(
                " AND ", keys.stream().map(key -> quote(key) + " = ?").toList());
        return "SELECT " + selection + " FROM " + quote(owner) + "." + quote(table) + flashback + " WHERE " + predicate;
    }

    private final Properties properties;
    private final ObjectMapper json;
    private Connection connection;

    DamengLobLookup(Properties properties, ObjectMapper json) {
        this.properties = properties;
        this.json = json;
    }

    /** Returns the resolved envelope, or null when the event must be dropped. */
    String resolve(SourceRecord record, String encoded) throws IOException {
        if (encoded == null || MARKERS.stream().noneMatch(encoded::contains)) return encoded;
        var envelope = json.readTree(encoded);
        if (!(envelope.path("payload") instanceof ObjectNode payload)) return encoded;
        String operation = payload.path("op").asText();
        if (!List.of("c", "u", "d").contains(operation)) return encoded;
        var before = markers(payload.path("before"));
        var after = markers(payload.path("after"));
        if (before.isEmpty() && after.isEmpty()) return encoded;

        var source = payload.path("source");
        String owner = source.path("schema").asText();
        String table = source.path("table").asText();
        if (owner.isBlank() || table.isBlank()) throw new IOException("Missing DM8 LOB source table");
        try {
            if (connection == null) {
                connection = DriverManager.getConnection(
                        properties.getProperty("database.url"),
                        properties.getProperty("database.user"),
                        properties.getProperty("database.password"));
            }
            // Identify types before treating a marker-like VARCHAR literal as unavailable.
            Map<String, Integer> types = new HashMap<>();
            try (var columns = connection.getMetaData().getColumns(null, owner, table, null)) {
                while (columns.next()) {
                    if (owner.equals(columns.getString("TABLE_SCHEM"))
                            && table.equals(columns.getString("TABLE_NAME"))) {
                        types.put(columns.getString("COLUMN_NAME"), columns.getInt("DATA_TYPE"));
                    }
                }
            }
            if (!types.keySet().containsAll(before.keySet()) || !types.keySet().containsAll(after.keySet())) {
                throw new IOException("Cannot determine DM8 placeholder column type for " + owner + "." + table);
            }
            before.entrySet().removeIf(entry -> !isLob(types.get(entry.getKey()), entry.getValue()));
            after.entrySet().removeIf(entry -> !isLob(types.get(entry.getKey()), entry.getValue()));
            if (before.isEmpty() && after.isEmpty()) return encoded;
            if (!after.isEmpty() && policy == Policy.STRICT) {
                throw new IOException("DM8 LogMiner returned a LOB placeholder for " + owner + "." + table
                        + ". STRICT policy refuses unavailable LOB data; review CDC_DM_DEBEZIUM_LOB_POLICY.");
            }
            if (!(record.key() instanceof Struct key) || key.schema().fields().isEmpty()) {
                throw new IOException("DM8 LOB recovery requires a source primary key");
            }
            var keys = key.schema().fields().stream().map(field -> field.name()).toList();
            if (keys.stream().anyMatch(column -> before.containsKey(column) || after.containsKey(column))) {
                throw new IOException("DM8 LOB recovery does not support a placeholder in a primary key");
            }
            if (after.values().stream()
                    .anyMatch(marker -> "OUT_BLOB".equals(marker) || UNAVAILABLE_BYTES.equals(marker))) {
                throw new IOException("DM8 binary LOB recovery is unsupported");
            }
            if (!after.isEmpty()) {
                Struct row = ((Struct) record.value()).getStruct("after");
                var afterImage = (ObjectNode) payload.get("after");
                String scn = policy == Policy.SCN_LOOKUP ? commitScn(source) : null;
                if (!readAfter(owner, table, keys, row, afterImage, new ArrayList<>(after.keySet()), scn)) {
                    if (policy == Policy.SCN_LOOKUP) {
                        throw new IOException(
                                "DM8 LOB flashback row not visible at commit SCN; refusing to advance offset");
                    }
                    if ("c".equals(operation)) {
                        LOG.warn(
                                "DM8 LOB lookup found no row for {}.{} key {}; skipping the insert, a later delete removes it",
                                owner,
                                table,
                                key);
                        return null;
                    }
                    LOG.warn(
                            "DM8 LOB lookup found no row for {}.{} key {}; applying the update as a delete of its before image",
                            owner,
                            table,
                            key);
                    if (!(payload.get("before") instanceof ObjectNode)) {
                        // No before image: the key from the after image is the best identity available.
                        ObjectNode keyOnly = payload.putObject("before");
                        for (String column : keys) keyOnly.set(column, afterImage.get(column));
                    }
                    payload.put("op", "d");
                    payload.putNull("after");
                }
            }
            if (!before.isEmpty()) {
                ((ObjectNode) payload.get("before")).remove(before.keySet());
                payload.put("dm8LobBeforeUnavailable", true);
            }
            return json.writeValueAsString(envelope);
        } catch (SQLException e) {
            // Avoid including driver messages that can contain SQL values or connection details.
            throw new IOException("DM8 LOB lookup failed for " + owner + "." + table + " (SQLState " + e.getSQLState()
                    + ", error " + e.getErrorCode() + ")");
        }
    }

    /** Fills the after image from the requested view; false when the row is not visible. */
    private boolean readAfter(
            String owner,
            String table,
            List<String> keys,
            Struct row,
            ObjectNode after,
            List<String> columns,
            String scn)
            throws IOException, SQLException {
        String sql = lookupSql(owner, table, keys, columns, scn);
        try (var statement = connection.prepareStatement(sql)) {
            statement.setQueryTimeout(30);
            for (int i = 0; i < keys.size(); i++) {
                Object value = row.get(keys.get(i));
                if (value == null) throw new IOException("Missing DM8 LOB lookup key");
                statement.setObject(i + 1, value);
            }
            try (var result = statement.executeQuery()) {
                if (!result.next()) return false;
                int remaining = MAX_CHARS_PER_EVENT;
                char[] buffer = new char[8192];
                for (int i = 0; i < columns.size(); i++) {
                    try (var reader = result.getCharacterStream(i + 1)) {
                        if (reader == null) {
                            after.putNull(columns.get(i));
                            continue;
                        }
                        var text = new StringBuilder();
                        int count;
                        while ((count = reader.read(buffer)) != -1) {
                            remaining -= count;
                            if (remaining < 0)
                                throw new IOException("DM8 LOB lookup exceeded the per-event character limit");
                            text.append(buffer, 0, count);
                        }
                        after.put(columns.get(i), text.toString());
                    }
                }
                if (result.next()) throw new IOException("DM8 LOB lookup primary key matched multiple rows");
                return true;
            }
        }
    }

    private static Map<String, String> markers(com.fasterxml.jackson.databind.JsonNode image) {
        Map<String, String> result = new HashMap<>();
        image.fields().forEachRemaining(field -> {
            String value = field.getValue().textValue();
            if (value != null && MARKERS.contains(value)) {
                result.put(field.getKey(), field.getValue().textValue());
            }
        });
        return result;
    }

    private static boolean isLob(int type, String marker) {
        boolean text =
                type == Types.CLOB || type == Types.NCLOB || type == Types.LONGVARCHAR || type == Types.LONGNVARCHAR;
        boolean binary = type == Types.BLOB || type == Types.LONGVARBINARY;
        return "OUT_CLOB".equals(marker) || UNAVAILABLE.equals(marker) ? text : binary;
    }

    private static String quote(String name) {
        return "\"" + name.replace("\"", "\"\"") + "\"";
    }

    @Override
    public void close() throws SQLException {
        if (connection != null) connection.close();
    }
}
