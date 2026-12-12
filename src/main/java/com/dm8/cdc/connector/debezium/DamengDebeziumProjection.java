package com.dm8.cdc.connector.debezium;

import com.dm8.cdc.connector.schema.DamengTypeMapper;
import com.dm8.cdc.util.Utf8TextLimit;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.DateTimeException;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Base64;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.StringJoiner;
import org.apache.flink.cdc.common.data.DateData;
import org.apache.flink.cdc.common.data.DecimalData;
import org.apache.flink.cdc.common.data.LocalZonedTimestampData;
import org.apache.flink.cdc.common.data.TimeData;
import org.apache.flink.cdc.common.data.TimestampData;
import org.apache.flink.cdc.common.data.binary.BinaryStringData;
import org.apache.flink.cdc.common.event.AddColumnEvent;
import org.apache.flink.cdc.common.event.AlterColumnTypeEvent;
import org.apache.flink.cdc.common.event.CreateTableEvent;
import org.apache.flink.cdc.common.event.DataChangeEvent;
import org.apache.flink.cdc.common.event.DropColumnEvent;
import org.apache.flink.cdc.common.event.Event;
import org.apache.flink.cdc.common.event.SchemaChangeEvent;
import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.common.event.TruncateTableEvent;
import org.apache.flink.cdc.common.schema.Column;
import org.apache.flink.cdc.common.schema.Schema;
import org.apache.flink.cdc.common.types.DataType;
import org.apache.flink.cdc.common.types.DataTypeRoot;
import org.apache.flink.cdc.common.types.DecimalType;
import org.apache.flink.cdc.common.types.RowType;
import org.apache.flink.cdc.common.utils.SchemaUtils;
import org.apache.flink.cdc.runtime.serializer.schema.SchemaSerializer;
import org.apache.flink.cdc.runtime.typeutils.BinaryRecordDataGenerator;
import org.apache.flink.core.memory.DataInputDeserializer;
import org.apache.flink.core.memory.DataOutputSerializer;

/**
 * Converts Debezium envelopes independently of the destination connector.
 *
 * <p>The projection owns the current Flink schema of every captured table. Streaming
 * {@code tableChanges} records are diffed against it and become Flink CDC schema change events;
 * {@link #snapshotState()} carries the schemas through a checkpoint together with the position.
 */
final class DamengDebeziumProjection {
    private static final ObjectMapper JSON = new ObjectMapper()
            .enable(
                    DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS,
                    DeserializationFeature.FAIL_ON_TRAILING_TOKENS,
                    DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY);
    private static final org.slf4j.Logger LOG = org.slf4j.LoggerFactory.getLogger(DamengDebeziumProjection.class);
    private static final int STATE_VERSION = 1;
    private static final Set<String> SNAPSHOT_MARKERS = Set.of("true", "last");
    private static final Set<DataTypeRoot> SUPPORTED_TYPES = EnumSet.of(
            DataTypeRoot.BOOLEAN,
            DataTypeRoot.TINYINT,
            DataTypeRoot.SMALLINT,
            DataTypeRoot.INTEGER,
            DataTypeRoot.BIGINT,
            DataTypeRoot.DECIMAL,
            DataTypeRoot.FLOAT,
            DataTypeRoot.DOUBLE,
            DataTypeRoot.CHAR,
            DataTypeRoot.VARCHAR,
            DataTypeRoot.BINARY,
            DataTypeRoot.VARBINARY,
            DataTypeRoot.DATE,
            DataTypeRoot.TIME_WITHOUT_TIME_ZONE,
            DataTypeRoot.TIMESTAMP_WITHOUT_TIME_ZONE,
            DataTypeRoot.TIMESTAMP_WITH_LOCAL_TIME_ZONE);
    private static final long NANOS_PER_DAY = 86_400_000_000_000L;

    /** Structural Debezium column facts. Comments, defaults and positions are deliberately absent. */
    record ColumnShape(String typeName, Integer length, Integer scale, boolean optional) {}

    /** {@code structure} is the last Debezium table structure seen, or null before the first one. */
    private record Table(Schema schema, BinaryRecordDataGenerator generator, Map<String, ColumnShape> structure) {
        Table(Schema schema, Map<String, ColumnShape> structure) {
            this(schema, new BinaryRecordDataGenerator((RowType) schema.toRowDataType()), structure);
        }
    }

    private final Map<TableId, Table> tables = new LinkedHashMap<>();
    // One exact envelope schema per captured table, never keyed by untrusted row content or a hash.
    // This cache is transient; the checkpoint continues to own schema and structural state.
    private final Map<TableId, EnvelopeMetadata> envelopes = new HashMap<>();

    private static final class EnvelopeMetadata {
        final JsonNode schema;
        final Map<String, Map<String, ColumnShape>> structures = new HashMap<>();
        final Map<String, String> beforeTypes, afterTypes;
        Table validatedTable;
        String validatedImage;

        EnvelopeMetadata(JsonNode schema) {
            this.schema = schema;
            beforeTypes = logicalTypes(schema, "before");
            afterTypes = logicalTypes(schema, "after");
        }

        Map<String, ColumnShape> structure(String image) {
            if (!structures.containsKey(image)) structures.put(image, rowStructure(schema, image));
            return structures.get(image);
        }
    }

    private EnvelopeMetadata metadata(TableId id, JsonNode schema) {
        var cached = envelopes.get(id);
        if (cached == null || !Objects.equals(cached.schema, schema)) {
            cached = new EnvelopeMetadata(schema);
            envelopes.put(id, cached);
        }
        return cached;
    }

    private final boolean kingbase;
    /** Serialized {@link #snapshotState()}; null after any schema or structure change. */
    private String cachedState;

    private final long stringMaxBytes;
    private final boolean truncateOversizedStrings;
    private long truncatedStrings;

    DamengDebeziumProjection(Map<TableId, Schema> schemas) {
        this(schemas, false, 0);
    }

    DamengDebeziumProjection(Map<TableId, Schema> schemas, boolean kingbase, long stringMaxBytes) {
        this(schemas, kingbase, stringMaxBytes, false);
    }

    DamengDebeziumProjection(
            Map<TableId, Schema> schemas, boolean kingbase, long stringMaxBytes, boolean truncateOversizedStrings) {
        this(kingbase, stringMaxBytes, truncateOversizedStrings);
        schemas.forEach((id, schema) -> {
            requireSupported(id, schema);
            tables.put(id, new Table(schema, null));
        });
    }

    private DamengDebeziumProjection(boolean kingbase, long stringMaxBytes, boolean truncateOversizedStrings) {
        if (stringMaxBytes < 0) throw new IllegalArgumentException("debezium.string-max-bytes must not be negative");
        this.kingbase = kingbase;
        this.stringMaxBytes = stringMaxBytes;
        this.truncateOversizedStrings = truncateOversizedStrings;
    }

    /** Fails before the job starts when the projection cannot convert a column of this table. */
    static void requireSupported(TableId id, Schema schema) {
        if (schema.primaryKeys().isEmpty()) {
            throw new IllegalArgumentException("Debezium requires a primary key for " + id);
        }
        for (Column column : schema.getColumns()) {
            if (!SUPPORTED_TYPES.contains(column.getType().getTypeRoot())) {
                throw new IllegalArgumentException(
                        "Debezium 不支持表 " + id + " 的列 " + column.getName() + "（" + column.getType() + "）");
            }
        }
    }

    List<Event> schemas() {
        return tables.entrySet().stream()
                .<Event>map(entry ->
                        new CreateTableEvent(entry.getKey(), entry.getValue().schema()))
                .toList();
    }

    /**
     * Serializes the current schemas and Debezium structures for the checkpoint split. Cached until
     * the next schema or structure change, so calling it per delivered batch is cheap.
     */
    String snapshotState() {
        if (cachedState != null) return cachedState;
        var root = JSON.createObjectNode();
        root.put("version", STATE_VERSION);
        var array = root.putArray("tables");
        try {
            for (var entry : tables.entrySet()) {
                var node = array.addObject();
                TableId id = entry.getKey();
                node.put("namespace", id.getNamespace());
                node.put("schema", id.getSchemaName());
                node.put("table", id.getTableName());
                var output = new DataOutputSerializer(256);
                SchemaSerializer.INSTANCE.serialize(entry.getValue().schema(), output);
                node.put("flinkSchema", Base64.getEncoder().encodeToString(output.getCopyOfBuffer()));
                if (entry.getValue().structure() != null) {
                    node.set("structure", JSON.valueToTree(entry.getValue().structure()));
                }
            }
        } catch (IOException e) {
            throw new IllegalStateException("Cannot serialize Debezium projection schemas", e);
        }
        cachedState = root.toString();
        return cachedState;
    }

    /** Restores a projection from {@link #snapshotState()}. */
    static DamengDebeziumProjection restore(String state, boolean kingbase, long stringMaxBytes) throws IOException {
        return restore(state, kingbase, stringMaxBytes, false);
    }

    static DamengDebeziumProjection restore(
            String state, boolean kingbase, long stringMaxBytes, boolean truncateOversizedStrings) throws IOException {
        JsonNode root = JSON.readTree(state);
        if (root == null || root.path("version").asInt() != STATE_VERSION) {
            throw new IOException("Unsupported Debezium projection state version");
        }
        var projection = new DamengDebeziumProjection(kingbase, stringMaxBytes, truncateOversizedStrings);
        for (JsonNode node : root.path("tables")) {
            String namespace =
                    node.path("namespace").isTextual() ? node.get("namespace").textValue() : null;
            String schemaName =
                    node.path("schema").isTextual() ? node.get("schema").textValue() : null;
            String tableName = node.path("table").asText("");
            TableId id = namespace != null
                    ? TableId.tableId(namespace, schemaName, tableName)
                    : schemaName != null ? TableId.tableId(schemaName, tableName) : TableId.tableId(tableName);
            Schema schema = SchemaSerializer.INSTANCE.deserialize(new DataInputDeserializer(
                    Base64.getDecoder().decode(node.path("flinkSchema").asText(""))));
            requireSupported(id, schema);
            Map<String, ColumnShape> structure = node.hasNonNull("structure")
                    ? JSON.convertValue(
                            node.get("structure"), new TypeReference<LinkedHashMap<String, ColumnShape>>() {})
                    : null;
            projection.tables.put(id, new Table(schema, structure));
        }
        return projection;
    }

    Set<TableId> tableIds() {
        return tables.keySet();
    }

    List<Event> convert(DirectCaptureProtocol.Change frame) throws IOException {
        if (frame.value() == null && frame.valueJson() == null) return List.of(); // Tombstone following delete.
        JsonNode value;
        try {
            value = frame.valueJson() != null ? frame.valueJson() : JSON.readTree(frame.value());
        } catch (com.fasterxml.jackson.core.JsonProcessingException e) {
            throw new IOException("Invalid Debezium envelope in batch " + frame.batch());
        }
        JsonNode envelopeSchema = value == null ? null : value.get("schema");
        if (value != null && value.has("payload")) value = value.get("payload");
        if (value == null || !value.isObject()) throw new IOException("Invalid Debezium payload");
        JsonNode source = value.path("source");
        String op = value.path("op").asText("");
        if (op.isEmpty()) {
            if (value.has("tableChanges")) return schemaChange(value, source, frame.batch());
            throw new IOException("Unsupported Debezium non-row event in batch " + frame.batch());
        }
        String owner = source.path("schema").asText("");
        String name = source.path("table").asText("");
        if (owner.isBlank() || name.isBlank())
            throw new IOException("Missing Debezium source table in batch " + frame.batch());
        TableId id = TableId.tableId(owner, name);
        Table table = tables.get(id);
        if (table == null) throw new IOException("Unregistered Debezium source table " + id);
        if ("t".equals(op)) return List.of(new TruncateTableEvent(id));
        List<SchemaChangeEvent> evolved = List.of();
        var metadata = metadata(id, envelopeSchema);
        String imageName = "d".equals(op) ? "before" : "after";
        Map<String, ColumnShape> rowStructure = metadata.structure(imageName);
        // A repeated exact schema against the exact same table state cannot produce a new DDL diff.
        // An intervening DDL, changed envelope, or different image always revalidates.
        if (rowStructure != null && (metadata.validatedTable != table || !imageName.equals(metadata.validatedImage))) {
            try {
                evolved = diffStructure(id, table, rowStructure, List.of(), true);
            } catch (IllegalArgumentException e) {
                throw unsupportedDdl(id, frame.batch(), e.getMessage(), "");
            }
            table = tables.get(id);
            metadata.validatedTable = table;
            metadata.validatedImage = imageName;
            if (!evolved.isEmpty()) {
                LOG.info(
                        "DM8 schema of {} changed in batch {} (derived from the row schema): {}",
                        id,
                        frame.batch(),
                        evolved);
            }
        }
        try {
            if (kingbase && value.path("after").isObject()) {
                for (JsonNode field : value.path("after")) {
                    if ("__debezium_unavailable_value".equals(field.textValue())) {
                        throw new IOException("Kingbase Debezium returned unavailable column data for " + id
                                + " in batch " + frame.batch());
                    }
                }
            }
            List<Event> rows =
                    switch (op) {
                        case "r", "c" -> List.of(DataChangeEvent.insertEvent(
                                id,
                                table.generator()
                                        .generate(
                                                image(table, value.path("after"), false, true, metadata.afterTypes))));
                        case "d" -> List.of(DataChangeEvent.deleteEvent(
                                id,
                                table.generator()
                                        .generate(beforeImage(table, value, metadata.beforeTypes, frame, true))));
                        case "u" -> {
                            Object[] before = beforeImage(
                                    table,
                                    value,
                                    metadata.beforeTypes,
                                    frame,
                                    value.path("dm8LobBeforeUnavailable").asBoolean());
                            Object[] after = image(table, value.path("after"), false, true, metadata.afterTypes);
                            if (keyChanged(table, before, after)) {
                                yield List.of(
                                        DataChangeEvent.deleteEvent(
                                                id, table.generator().generate(before)),
                                        DataChangeEvent.insertEvent(
                                                id, table.generator().generate(after)));
                            }
                            yield List.of(DataChangeEvent.updateEvent(
                                    id,
                                    table.generator().generate(before),
                                    table.generator().generate(after)));
                        }
                        default -> throw new IllegalArgumentException("unsupported row operation '" + op + "'");
                    };
            if (evolved.isEmpty()) return rows;
            var events = new ArrayList<Event>(evolved);
            events.addAll(rows);
            return events;
        } catch (IllegalArgumentException | ArithmeticException e) {
            // Messages name columns and representations; they never carry the raw before or after image.
            throw new IOException("Invalid or unsupported Debezium row for " + id + " in batch " + frame.batch() + ": "
                    + e.getMessage());
        }
    }

    private List<Event> schemaChange(JsonNode value, JsonNode source, long batch) throws IOException {
        boolean snapshot = SNAPSHOT_MARKERS.contains(source.path("snapshot").asText());
        String ddl = value.path("ddl").asText("");
        var events = new ArrayList<Event>();
        for (JsonNode change : value.path("tableChanges")) {
            TableId id = debeziumTableId(change.path("id").asText(""), batch);
            Table table = tables.get(id);
            if (table == null) continue; // Not a captured table.
            String type = change.path("type").asText("");
            if (!"CREATE".equals(type) && !"ALTER".equals(type)) {
                throw unsupportedDdl(id, batch, type + " TABLE", ddl);
            }
            try {
                envelopes.remove(id);
                List<SchemaChangeEvent> applied = applyStructure(id, table, change.path("table"), snapshot);
                // Names only the table and the DDL kind; never row values.
                LOG.info(
                        "DM8 table change {} for {} in batch {} (snapshot={}): {} schema change event(s)",
                        type,
                        id,
                        batch,
                        snapshot,
                        applied.size());
                events.addAll(applied);
            } catch (IllegalArgumentException e) {
                throw unsupportedDdl(id, batch, e.getMessage(), ddl);
            }
        }
        return events;
    }

    /**
     * Diffs a Debezium table structure against the current schema. Snapshot records only record
     * the structure: the initial schema already comes from the source catalog.
     */
    private List<SchemaChangeEvent> applyStructure(TableId id, Table table, JsonNode tableNode, boolean snapshot) {
        if (!tableNode.isObject() || !tableNode.path("columns").isArray()) {
            throw new IllegalArgumentException("table change has no column list");
        }
        var columns = new ArrayList<JsonNode>();
        tableNode.path("columns").forEach(columns::add);
        columns.sort(java.util.Comparator.comparingInt(
                column -> column.path("position").asInt()));
        Map<String, ColumnShape> structure = new LinkedHashMap<>();
        for (JsonNode column : columns) {
            String name = column.path("name").asText("");
            if (name.isEmpty()) throw new IllegalArgumentException("table change has a column without a name");
            structure.put(
                    name,
                    new ColumnShape(
                            column.path("typeName").asText("").trim().toUpperCase(Locale.ROOT),
                            column.path("length").isIntegralNumber()
                                    ? column.get("length").intValue()
                                    : null,
                            column.path("scale").isIntegralNumber()
                                    ? column.get("scale").intValue()
                                    : null,
                            !column.has("optional") || column.path("optional").asBoolean()));
        }
        if (snapshot) {
            if (!structure.equals(table.structure())) {
                tables.put(id, new Table(table.schema(), table.generator(), structure));
                cachedState = null;
            }
            return List.of();
        }

        var keys = new ArrayList<String>();
        tableNode.path("primaryKeyColumnNames").forEach(key -> keys.add(key.asText()));
        return diffStructure(id, table, structure, keys, false);
    }

    /**
     * Diffs a full column structure against the current schema and applies the result.
     *
     * @param keys reported primary key, or empty when the source does not report it
     * @param baselineOnlyTypes when true, a type change is reported only against a known previous
     *     structure; the first structure merely becomes the baseline
     */
    private List<SchemaChangeEvent> diffStructure(
            TableId id, Table table, Map<String, ColumnShape> structure, List<String> keys, boolean baselineOnlyTypes) {
        Schema current = table.schema();
        if (!keys.isEmpty() && !keys.equals(current.primaryKeys())) {
            throw new IllegalArgumentException("primary key change " + current.primaryKeys() + " -> " + keys);
        }

        var events = new ArrayList<SchemaChangeEvent>();
        var added = new ArrayList<AddColumnEvent.ColumnWithPosition>();
        var names = new ArrayList<>(structure.keySet());
        for (int i = 0; i < names.size(); i++) {
            String name = names.get(i);
            if (current.getColumn(name).isPresent()) continue;
            ColumnShape shape = structure.get(name);
            Column column = Column.physicalColumn(name, flinkType(name, shape, false));
            added.add(
                    i == names.size() - 1
                            ? AddColumnEvent.last(column)
                            : i == 0 ? AddColumnEvent.first(column) : AddColumnEvent.after(column, names.get(i - 1)));
        }
        if (!added.isEmpty()) events.add(new AddColumnEvent(id, added));

        var dropped = new ArrayList<String>();
        for (Column column : current.getColumns()) {
            if (structure.containsKey(column.getName())) continue;
            if (current.primaryKeys().contains(column.getName())) {
                throw new IllegalArgumentException("drop of primary key column " + column.getName());
            }
            dropped.add(column.getName());
        }
        if (!dropped.isEmpty()) events.add(new DropColumnEvent(id, dropped));

        var newTypes = new LinkedHashMap<String, DataType>();
        var oldTypes = new LinkedHashMap<String, DataType>();
        for (Column column : current.getColumns()) {
            ColumnShape shape = structure.get(column.getName());
            if (shape == null) continue;
            ColumnShape previous =
                    table.structure() == null ? null : table.structure().get(column.getName());
            if (shape.equals(previous)) continue; // Debezium reports no structural change.
            if (previous == null && baselineOnlyTypes) continue;
            DataType type =
                    flinkType(column.getName(), shape, current.primaryKeys().contains(column.getName()));
            if (!type.equals(column.getType())) {
                newTypes.put(column.getName(), type);
                oldTypes.put(column.getName(), column.getType());
            }
        }
        if (!newTypes.isEmpty()) events.add(new AlterColumnTypeEvent(id, newTypes, oldTypes));

        Schema next = current;
        for (SchemaChangeEvent event : events) next = SchemaUtils.applySchemaChangeEvent(next, event);
        if (!events.isEmpty() || !structure.equals(table.structure())) {
            tables.put(
                    id,
                    events.isEmpty() ? new Table(current, table.generator(), structure) : new Table(next, structure));
            cachedState = null;
        }
        return events;
    }

    private static final String SOURCE_TYPE = "__debezium.source.column.type";

    /**
     * The full column structure of one row image, from the field parameters Debezium adds with
     * {@code column.propagate.source.type}. Null when the parameters are absent.
     *
     * <p>The RestCloud DM connector refreshes its table metadata after a DDL but emits no schema
     * change record (observed on DM8 with ALTER TABLE ... ADD COLUMN), so the row schema is the only
     * reliable signal of a column added, dropped or retyped while streaming.
     */
    private static Map<String, ColumnShape> rowStructure(JsonNode envelopeSchema, String image) {
        if (envelopeSchema == null) return null;
        for (JsonNode field : envelopeSchema.path("fields")) {
            if (!image.equals(field.path("field").asText())) continue;
            Map<String, ColumnShape> structure = new LinkedHashMap<>();
            for (JsonNode column : field.path("fields")) {
                JsonNode parameters = column.path("parameters");
                if (!parameters.hasNonNull(SOURCE_TYPE)) return null;
                structure.put(
                        column.path("field").asText(),
                        new ColumnShape(
                                parameters.path(SOURCE_TYPE).asText().trim().toUpperCase(Locale.ROOT),
                                integerParameter(parameters, "__debezium.source.column.length"),
                                integerParameter(parameters, "__debezium.source.column.scale"),
                                column.path("optional").asBoolean(true)));
            }
            return structure.isEmpty() ? null : structure;
        }
        return null;
    }

    private static Integer integerParameter(JsonNode parameters, String name) {
        String text = parameters.path(name).asText("");
        return text.matches("-?\\d+") ? Integer.valueOf(text) : null;
    }

    private static DataType flinkType(String column, ColumnShape shape, boolean key) {
        if (!DamengTypeMapper.isDebeziumSupported(shape.typeName())) {
            throw new IllegalArgumentException("column " + column + " has unsupported type " + shape.typeName());
        }
        // Debezium reports numeric precision as length; DDL-parsed temporal precision may also arrive as length.
        Integer scale = shape.scale();
        boolean temporal =
                shape.typeName().startsWith("TIME") || shape.typeName().startsWith("DATETIME");
        if (temporal && scale == null && shape.length() != null && shape.length() <= 9) scale = shape.length();
        DataType type = DamengTypeMapper.toFlinkDataType(
                shape.typeName(), shape.length(), shape.length(), scale, shape.optional() && !key);
        if (!SUPPORTED_TYPES.contains(type.getTypeRoot())) {
            throw new IllegalArgumentException("column " + column + " maps to unsupported type " + type);
        }
        return type;
    }

    private static IOException unsupportedDdl(TableId id, long batch, String change, String ddl) {
        String text = ddl.length() > 500 ? ddl.substring(0, 500) + "..." : ddl;
        return new IOException("Unsupported DM8 DDL on captured table " + id + " in batch " + batch + ": " + change
                + (text.isBlank() ? "" : " (DDL: " + text + ")")
                + "。请停止任务，在目标端手工调整后从新快照重建任务");
    }

    /** Parses {@code "DB"."SCHEMA"."TABLE"} (record payloads) or {@code DB.SCHEMA.TABLE} (history). */
    private static TableId debeziumTableId(String text, long batch) throws IOException {
        var parts = new ArrayList<String>();
        int i = 0;
        while (i < text.length()) {
            var part = new StringBuilder();
            if (text.charAt(i) == '"') {
                i++;
                while (i < text.length()) {
                    char c = text.charAt(i++);
                    if (c == '"') {
                        if (i < text.length() && text.charAt(i) == '"') {
                            part.append('"');
                            i++;
                        } else {
                            break;
                        }
                    } else {
                        part.append(c);
                    }
                }
            } else {
                while (i < text.length() && text.charAt(i) != '.') part.append(text.charAt(i++));
            }
            parts.add(part.toString());
            if (i < text.length() && text.charAt(i) == '.') i++;
        }
        if (parts.size() < 2 || parts.get(parts.size() - 1).isEmpty()) {
            throw new IOException("Invalid Debezium table id in schema change of batch " + batch);
        }
        return TableId.tableId(parts.get(parts.size() - 2), parts.get(parts.size() - 1));
    }

    private Object[] beforeImage(
            Table table,
            JsonNode value,
            Map<String, String> beforeTypes,
            DirectCaptureProtocol.Change frame,
            boolean keyOnlyAllowed)
            throws IOException {
        JsonNode before = value.path("before");
        if (!kingbase) return image(table, before, keyOnlyAllowed, false, beforeTypes);

        JsonNode recordKey = null;
        boolean parsedKey = false;
        var keys = JSON.createObjectNode();
        for (String key : table.schema().primaryKeys()) {
            JsonNode field = before.get(key);
            if (field == null || field.isNull()) {
                if (!parsedKey) {
                    recordKey = frame.keyJson() != null
                            ? frame.keyJson()
                            : frame.key() == null ? null : JSON.readTree(frame.key());
                    if (recordKey != null && recordKey.has("payload")) recordKey = recordKey.get("payload");
                    parsedKey = true;
                }
                field = recordKey == null ? null : recordKey.get(key);
            }
            if (field == null || field.isNull())
                throw new IllegalArgumentException("missing Kingbase primary key " + key);
            keys.set(key, field);
        }
        return image(table, keys, true, false, beforeTypes);
    }

    private static boolean keyChanged(Table table, Object[] before, Object[] after) {
        for (int i = 0; i < before.length; i++) {
            String name = table.schema().getColumns().get(i).getName();
            if (table.schema().primaryKeys().contains(name) && !Objects.deepEquals(before[i], after[i])) {
                return true;
            }
        }
        return false;
    }

    private Object[] image(
            Table table,
            JsonNode node,
            boolean keyOnlyAllowed,
            boolean limitStrings,
            Map<String, String> logicalTypes) {
        if (!node.isObject()) throw new IllegalArgumentException("missing row image");
        var unknown = new ArrayList<String>();
        node.fieldNames().forEachRemaining(name -> {
            if (table.schema().getColumn(name).isEmpty()) unknown.add(name);
        });
        if (!unknown.isEmpty()) {
            throw new IllegalArgumentException("row has columns " + unknown
                    + " that are not in the captured schema; the DDL that added them was not captured");
        }
        var cols = table.schema().getColumns();
        var row = new Object[cols.size()];
        String oversized = null;
        long oversizedBytes = 0;
        for (int i = 0; i < cols.size(); i++) {
            Column column = cols.get(i);
            boolean key = table.schema().primaryKeys().contains(column.getName());
            JsonNode value = node.get(column.getName());
            if (value == null || value.isNull()) {
                if (key) throw new IllegalArgumentException("missing primary key column " + column.getName());
                if (value == null && keyOnlyAllowed) continue;
                if (!column.getType().isNullable()) {
                    throw new IllegalArgumentException(
                            (value == null ? "missing" : "null") + " value for NOT NULL column " + column.getName());
                }
                continue; // Absent nullable column, e.g. added after this row was written.
            }
            try {
                row[i] = convertValue(column, value, logicalTypes.get(column.getName()));
            } catch (IllegalArgumentException | ArithmeticException e) {
                throw new IllegalArgumentException("column " + column.getName() + ": " + e.getMessage());
            }
            if (limitStrings
                    && stringMaxBytes > 0
                    && oversized == null
                    && value.isTextual()
                    && (column.getType().getTypeRoot() == DataTypeRoot.CHAR
                            || column.getType().getTypeRoot() == DataTypeRoot.VARCHAR)) {
                long bytes = utf8Length(value.textValue(), stringMaxBytes);
                if (bytes > stringMaxBytes) {
                    if (truncateOversizedStrings && !key) {
                        row[i] = BinaryStringData.fromString(Utf8TextLimit.prefix(value.textValue(), stringMaxBytes)
                                .text());
                        long count = ++truncatedStrings;
                        if (count == 1 || count % 10_000 == 0) {
                            LOG.warn(
                                    "Truncated oversized Debezium text: column={}, originalBytes={}, byteLimit={}, count={}",
                                    column.getName(),
                                    bytes,
                                    stringMaxBytes,
                                    count);
                        }
                    } else {
                        oversized = column.getName();
                        oversizedBytes = bytes;
                    }
                }
            }
        }
        if (oversized != null) {
            throw new IllegalArgumentException("column " + oversized + " is " + oversizedBytes
                    + " UTF-8 bytes, above debezium.string-max-bytes=" + stringMaxBytes
                    + " (primary key " + keyText(table, row) + ")");
        }
        return row;
    }

    private static String keyText(Table table, Object[] row) {
        var joiner = new StringJoiner(", ");
        var cols = table.schema().getColumns();
        for (int i = 0; i < cols.size(); i++) {
            if (!table.schema().primaryKeys().contains(cols.get(i).getName())) continue;
            Object value = row[i];
            joiner.add(cols.get(i).getName() + "="
                    + (value instanceof byte[] bytes ? "0x" + HexFormat.of().formatHex(bytes) : String.valueOf(value)));
        }
        return joiner.toString();
    }

    /** UTF-8 byte length, exact whenever it can exceed {@code limit}. */
    static long utf8Length(String text, long limit) {
        if ((long) text.length() * 3 <= limit) return text.length(); // Cannot exceed; exact size not needed.
        long bytes = 0;
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            if (c < 0x80) {
                bytes++;
            } else if (c < 0x800) {
                bytes += 2;
            } else if (Character.isHighSurrogate(c)
                    && i + 1 < text.length()
                    && Character.isLowSurrogate(text.charAt(i + 1))) {
                bytes += 4;
                i++;
            } else {
                bytes += 3;
            }
        }
        return bytes;
    }

    private static Map<String, String> logicalTypes(JsonNode schema, String image) {
        if (schema == null) return Map.of();
        var result = new HashMap<String, String>();
        for (var field : schema.path("fields")) {
            if (!image.equals(field.path("field").asText())) continue;
            for (var column : field.path("fields")) {
                result.put(column.path("field").asText(), column.path("name").asText());
            }
        }
        return result;
    }

    private static Object convertValue(Column column, JsonNode value, String logicalType) {
        String representation = logicalType == null ? "" : logicalType;
        return switch (column.getType().getTypeRoot()) {
            case TINYINT -> number(value).byteValueExact();
            case SMALLINT -> number(value).shortValueExact();
            case INTEGER -> number(value).intValueExact();
            case BIGINT -> number(value).longValueExact();
            case DECIMAL -> {
                var type = (DecimalType) column.getType();
                var result = DecimalData.fromBigDecimal(
                        number(value).setScale(type.getScale(), RoundingMode.UNNECESSARY),
                        type.getPrecision(),
                        type.getScale());
                if (result == null) throw new IllegalArgumentException("decimal overflow");
                yield result;
            }
            case CHAR, VARCHAR -> {
                if (!value.isTextual()) throw new IllegalArgumentException("expected text");
                yield BinaryStringData.fromString(value.textValue());
            }
            case DATE -> switch (representation) {
                case "io.debezium.time.Date", "org.apache.kafka.connect.data.Date" -> DateData.fromEpochDay(
                        number(value).intValueExact());
                case "io.debezium.time.Timestamp",
                        "org.apache.kafka.connect.data.Timestamp",
                        "io.debezium.time.MicroTimestamp",
                        "io.debezium.time.NanoTimestamp" -> {
                    LocalDateTime timestamp = epochTimestamp(value, representation);
                    if (!timestamp.toLocalTime().equals(LocalTime.MIDNIGHT)) {
                        throw new IllegalArgumentException("DATE value carries a time of day");
                    }
                    yield DateData.fromLocalDate(timestamp.toLocalDate());
                }
                default -> throw unknownRepresentation("DATE", representation);
            };
            case TIME_WITHOUT_TIME_ZONE -> {
                long nanos =
                        switch (representation) {
                            case "io.debezium.time.Time", "org.apache.kafka.connect.data.Time" -> Math.multiplyExact(
                                    number(value).longValueExact(), 1_000_000L);
                            case "io.debezium.time.MicroTime" -> Math.multiplyExact(
                                    number(value).longValueExact(), 1_000L);
                            case "io.debezium.time.NanoTime" -> number(value).longValueExact();
                            default -> throw unknownRepresentation("TIME", representation);
                        };
                if (nanos < 0 || nanos >= NANOS_PER_DAY) throw new IllegalArgumentException("TIME value out of range");
                yield TimeData.fromNanoOfDay(nanos);
            }
            case FLOAT -> {
                float result = number(value).floatValue();
                if (!Float.isFinite(result)) throw new IllegalArgumentException("FLOAT overflow");
                yield result;
            }
            case DOUBLE -> {
                double result = number(value).doubleValue();
                if (!Double.isFinite(result)) throw new IllegalArgumentException("DOUBLE overflow");
                yield result;
            }
            case BINARY, VARBINARY -> {
                if (!value.isTextual()) throw new IllegalArgumentException("expected base64 data");
                yield Base64.getDecoder().decode(value.textValue());
            }
            case TIMESTAMP_WITHOUT_TIME_ZONE -> switch (representation) {
                case "io.debezium.time.Timestamp",
                        "org.apache.kafka.connect.data.Timestamp",
                        "io.debezium.time.MicroTimestamp",
                        "io.debezium.time.NanoTimestamp" -> TimestampData.fromLocalDateTime(
                        epochTimestamp(value, representation));
                default -> throw unknownRepresentation("TIMESTAMP", representation);
            };
            case TIMESTAMP_WITH_LOCAL_TIME_ZONE -> {
                if (!"io.debezium.time.ZonedTimestamp".equals(representation)) {
                    throw unknownRepresentation("TIMESTAMP_LTZ", representation);
                }
                if (!value.isTextual()) throw new IllegalArgumentException("expected ISO-8601 timestamp text");
                try {
                    yield LocalZonedTimestampData.fromInstant(
                            OffsetDateTime.parse(value.textValue(), DateTimeFormatter.ISO_OFFSET_DATE_TIME)
                                    .toInstant());
                } catch (DateTimeException e) {
                    throw new IllegalArgumentException("invalid io.debezium.time.ZonedTimestamp text");
                }
            }
            case BOOLEAN -> {
                if (!value.isBoolean()) throw new IllegalArgumentException("expected boolean");
                yield value.booleanValue();
            }
            default -> throw new IllegalArgumentException("unsupported column type " + column.getType());
        };
    }

    /** Debezium local timestamps are ticks since the epoch of the wall-clock value read as UTC. */
    private static LocalDateTime epochTimestamp(JsonNode value, String representation) {
        long units =
                switch (representation) {
                    case "io.debezium.time.Timestamp", "org.apache.kafka.connect.data.Timestamp" -> 1_000L;
                    case "io.debezium.time.MicroTimestamp" -> 1_000_000L;
                    case "io.debezium.time.NanoTimestamp" -> 1_000_000_000L;
                    default -> throw new IllegalStateException(representation);
                };
        long ticks = number(value).longValueExact();
        try {
            return LocalDateTime.ofEpochSecond(
                    Math.floorDiv(ticks, units),
                    (int) (Math.floorMod(ticks, units) * (1_000_000_000L / units)),
                    ZoneOffset.UTC);
        } catch (DateTimeException e) {
            throw new IllegalArgumentException("timestamp out of range");
        }
    }

    private static IllegalArgumentException unknownRepresentation(String type, String representation) {
        return new IllegalArgumentException("unsupported Debezium representation "
                + (representation.isEmpty() ? "(none)" : representation) + " for a " + type + " column");
    }

    private static BigDecimal number(JsonNode value) {
        if (value.isNumber()) return value.decimalValue();
        if (value.isTextual()) {
            try {
                return new BigDecimal(value.textValue());
            } catch (NumberFormatException e) {
                throw new IllegalArgumentException("expected number");
            }
        }
        throw new IllegalArgumentException("expected number");
    }
}
