import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;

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

/** Resolves DM LogMiner placeholders without changing instance-wide settings. */
final class DamengLobLookup implements AutoCloseable {
    private static final int MAX_CHARS_PER_EVENT = 4 * 1024 * 1024;
    private final boolean enabled = Boolean.parseBoolean(System.getenv("CDC_DM_DEBEZIUM_LOB_LOOKUP"));
    private final Properties properties;
    private final ObjectMapper json;
    private Connection connection;

    DamengLobLookup(Properties properties, ObjectMapper json) {
        this.properties = properties;
        this.json = json;
    }

    String resolve(SourceRecord record, String encoded) throws IOException {
        if (encoded == null || (!encoded.contains("OUT_CLOB") && !encoded.contains("OUT_BLOB"))) return encoded;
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
                connection = DriverManager.getConnection(properties.getProperty("database.url"),
                        properties.getProperty("database.user"), properties.getProperty("database.password"));
            }
            // Identify types before treating a marker-like VARCHAR literal as unavailable.
            Map<String, Integer> types = new HashMap<>();
            try (var columns = connection.getMetaData().getColumns(null, owner, table, null)) {
                while (columns.next()) {
                    if (owner.equals(columns.getString("TABLE_SCHEM")) && table.equals(columns.getString("TABLE_NAME"))) {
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
            if (!enabled) {
                throw new IOException("DM8 LogMiner returned a LOB placeholder for " + owner + "." + table
                        + ". Enable CDC_DM_DEBEZIUM_LOB_LOOKUP for latest-row CLOB recovery.");
            }
            if (!(record.key() instanceof Struct key) || key.schema().fields().isEmpty()) {
                throw new IOException("DM8 LOB recovery requires a source primary key");
            }
            var keys = key.schema().fields().stream().map(field -> field.name()).toList();
            if (keys.stream().anyMatch(column -> before.containsKey(column) || after.containsKey(column))) {
                throw new IOException("DM8 LOB recovery does not support a placeholder in a primary key");
            }
            if (after.containsValue("OUT_BLOB")) {
                throw new IOException("DM8 binary LOB recovery is unsupported");
            }
            if (!after.isEmpty()) {
                Struct row = ((Struct) record.value()).getStruct("after");
                readAfter(owner, table, keys, row, (ObjectNode) payload.get("after"), new ArrayList<>(after.keySet()));
            }
            if (!before.isEmpty()) {
                ((ObjectNode) payload.get("before")).remove(before.keySet());
                payload.put("dm8LobBeforeUnavailable", true);
            }
            return json.writeValueAsString(envelope);
        } catch (SQLException e) {
            // Avoid including driver messages that can contain SQL values or connection details.
            throw new IOException("DM8 LOB lookup failed for " + owner + "." + table
                    + " (SQLState " + e.getSQLState() + ", error " + e.getErrorCode() + ")");
        }
    }

    private void readAfter(String owner, String table, List<String> keys, Struct row,
                           ObjectNode after, List<String> columns) throws IOException, SQLException {
        String selection = String.join(", ", columns.stream().map(DamengLobLookup::quote).toList());
        String predicate = String.join(" AND ", keys.stream().map(key -> quote(key) + " = ?").toList());
        String sql = "SELECT " + selection + " FROM " + quote(owner) + "." + quote(table) + " WHERE " + predicate;
        try (var statement = connection.prepareStatement(sql)) {
            statement.setQueryTimeout(30);
            for (int i = 0; i < keys.size(); i++) {
                Object value = row.get(keys.get(i));
                if (value == null) throw new IOException("Missing DM8 LOB lookup key");
                statement.setObject(i + 1, value);
            }
            try (var result = statement.executeQuery()) {
                if (!result.next()) throw new IOException("DM8 LOB lookup row no longer exists");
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
                            if (remaining < 0) throw new IOException("DM8 LOB lookup exceeded the per-event character limit");
                            text.append(buffer, 0, count);
                        }
                        after.put(columns.get(i), text.toString());
                    }
                }
                if (result.next()) throw new IOException("DM8 LOB lookup primary key matched multiple rows");
            }
        }
    }

    private static Map<String, String> markers(com.fasterxml.jackson.databind.JsonNode image) {
        Map<String, String> result = new HashMap<>();
        image.fields().forEachRemaining(field -> {
            if ("OUT_CLOB".equals(field.getValue().textValue()) || "OUT_BLOB".equals(field.getValue().textValue())) {
                result.put(field.getKey(), field.getValue().textValue());
            }
        });
        return result;
    }

    private static boolean isLob(int type, String marker) {
        return "OUT_CLOB".equals(marker)
                ? type == Types.CLOB || type == Types.NCLOB || type == Types.LONGVARCHAR || type == Types.LONGNVARCHAR
                : type == Types.BLOB || type == Types.LONGVARBINARY;
    }

    private static String quote(String name) {
        return "\"" + name.replace("\"", "\"\"") + "\"";
    }

    @Override
    public void close() throws SQLException {
        if (connection != null) connection.close();
    }
}
