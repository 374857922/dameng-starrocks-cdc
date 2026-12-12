package com.dm8.cdc.sink.jdbc;

import static org.junit.jupiter.api.Assertions.*;

import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.Driver;
import java.sql.DriverManager;
import java.sql.DriverPropertyInfo;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.TreeMap;
import java.util.logging.Logger;
import org.apache.flink.cdc.common.data.RecordData;
import org.apache.flink.cdc.common.data.binary.BinaryStringData;
import org.apache.flink.cdc.common.event.CreateTableEvent;
import org.apache.flink.cdc.common.event.DataChangeEvent;
import org.apache.flink.cdc.common.event.DropColumnEvent;
import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.common.exceptions.SchemaEvolveException;
import org.apache.flink.cdc.common.schema.Schema;
import org.apache.flink.cdc.common.types.DataType;
import org.apache.flink.cdc.common.types.DataTypes;
import org.apache.flink.cdc.runtime.typeutils.BinaryRecordDataGenerator;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Drives the writer against a recording JDBC driver: every executed statement is logged with its parameters. */
class JdbcEventSinkWriterTest {
    private static final TableId TABLE = TableId.tableId("ods", "t");
    private static final String URL = "jdbc:recording:test";

    private final List<String> executed = new ArrayList<>();
    private RecordingDriver driver;

    @BeforeEach
    void registerDriver() throws Exception {
        driver = new RecordingDriver(executed);
        DriverManager.registerDriver(driver);
    }

    @AfterEach
    void deregisterDriver() throws Exception {
        DriverManager.deregisterDriver(driver);
    }

    @Test
    void updateWithoutPrimaryKeyDeletesBeforeImageThenInsertsAfterInOrder() throws Exception {
        Schema schema = Schema.newBuilder()
                .physicalColumn("id", DataTypes.INT())
                .physicalColumn("name", DataTypes.STRING())
                .build();
        try (var writer = new JdbcEventSinkWriter(
                new JdbcSinkConfig("mysql", URL, "u", "p", 100, 60_000L, false, false, false, true))) {
            writer.write(new CreateTableEvent(TABLE, schema), null);
            writer.write(DataChangeEvent.insertEvent(TABLE, row(schema, 1, "a")), null);
            writer.write(DataChangeEvent.updateEvent(TABLE, row(schema, 1, "a"), row(schema, 1, "b")), null);
            writer.write(DataChangeEvent.updateEvent(TABLE, row(schema, 2, null), row(schema, 2, "c")), null);
            writer.flush(false);
        }
        assertEquals(
                List.of(
                        "INSERT INTO `ods`.`t` (`id`, `name`) VALUES (?, ?) [1, a]",
                        "DELETE FROM `ods`.`t` WHERE `id` = ? AND `name` = ? [1, a]",
                        "INSERT INTO `ods`.`t` (`id`, `name`) VALUES (?, ?) [1, b]",
                        "DELETE FROM `ods`.`t` WHERE `id` = ? AND `name` IS NULL [2]",
                        "INSERT INTO `ods`.`t` (`id`, `name`) VALUES (?, ?) [2, c]",
                        "COMMIT"),
                executed);
    }

    @Test
    void deadLetterStopsLaterEventsAndCloseDoesNotRetry(@org.junit.jupiter.api.io.TempDir java.nio.file.Path dir)
            throws Exception {
        Schema schema = Schema.newBuilder()
                .physicalColumn("id", DataTypes.INT().notNull())
                .physicalColumn("name", DataTypes.STRING())
                .primaryKey("id")
                .build();
        driver.rejectBad = true;
        try (var writer = new JdbcEventSinkWriter(
                new JdbcSinkConfig("mysql", URL, "u", "p", 100, 60_000L, false, false, true), null, dir)) {
            writer.write(new CreateTableEvent(TABLE, schema), null);
            writer.write(DataChangeEvent.insertEvent(TABLE, row(schema, 1, "ok")), null);
            writer.write(DataChangeEvent.insertEvent(TABLE, row(schema, 2, "bad")), null);
            writer.write(DataChangeEvent.insertEvent(TABLE, row(schema, 3, "later")), null);
            assertThrows(java.io.IOException.class, () -> writer.flush(false));
            assertThrows(java.io.IOException.class, () -> writer.flush(false));
        }
        assertTrue(executed.stream().anyMatch(s -> s.endsWith("[1, ok]")));
        assertFalse(executed.stream().anyMatch(s -> s.endsWith("[3, later]")));
        assertEquals(1, executed.stream().filter("COMMIT"::equals).count());
        try (var files = java.nio.file.Files.list(dir)) {
            var incidents = files.toList();
            assertEquals(1, incidents.size());
            assertEquals(
                    "FIX_AND_RESUME_CHECKPOINT",
                    JdbcDeadLetterReplay.inspect(incidents.get(0)).get("recoveryPolicy"));
        }
    }

    @Test
    void managedIncidentExposesRedactedSummaryAndDurableOperatorVerification(
            @org.junit.jupiter.api.io.TempDir java.nio.file.Path dir) throws Exception {
        Schema schema = Schema.newBuilder()
                .physicalColumn("id", DataTypes.INT().notNull())
                .physicalColumn("name", DataTypes.STRING())
                .primaryKey("id")
                .build();
        driver.rejectBad = true;
        var config = new JdbcSinkConfig(
                "mysql",
                URL,
                "u",
                "p",
                100,
                60_000,
                false,
                false,
                true,
                false,
                null,
                JdbcSinkConfig.DEFAULT_BATCH_BYTES,
                JdbcSinkConfig.DEFAULT_EVENT_BYTES,
                "task-a",
                dir.toString());
        try (var writer = new JdbcEventSinkWriter(config)) {
            writer.bindJob("job-a");
            JdbcSinkObservations.opened("job-a", writer);
            writer.write(new CreateTableEvent(TABLE, schema), null);
            writer.write(DataChangeEvent.insertEvent(TABLE, row(schema, 1, "ok")), null);
            writer.write(DataChangeEvent.insertEvent(TABLE, row(schema, 2, "bad")), null);
            assertTrue(JdbcSinkObservations.snapshot("job-a").oldestBufferedAt() > 0);
            assertThrows(java.io.IOException.class, () -> writer.flush(false));
        }
        var metrics = JdbcSinkObservations.snapshot("job-a");
        assertTrue(metrics.lastCommitAt() > 0);
        assertTrue(metrics.lastWriteFailureAt() > 0);
        assertEquals(0, metrics.activeWriters());
        assertTrue(JdbcSinkObservations.tableCommits("job-a").get(TABLE.identifier()) > 0);
        var store = new JdbcIncidentStore(dir);
        var entry = store.list("task-a").entries().get(0);
        assertEquals("22001", entry.incident().sqlState());
        assertEquals("job-a", entry.incident().jobId());
        assertEquals("••••", entry.incident().keys().get("id"));
        assertEquals(1, entry.incident().keys().size());
        var summary = new com.fasterxml.jackson.databind.ObjectMapper()
                .readTree(dir.resolve("task-a")
                        .resolve(entry.incident().id() + ".summary.json")
                        .toFile());
        assertFalse(summary.has("before"));
        assertFalse(summary.has("after"));
        assertFalse(summary.path("keys").has("name"));
        assertEquals(java.util.Map.of("id", "2"), store.replayKeys("task-a", entry.incident()));
        assertThrows(java.io.IOException.class, () -> store.replayKeys("task-b", entry.incident()));
        assertTrue(store.list("task-b").entries().isEmpty());
        assertThrows(
                IllegalArgumentException.class,
                () -> store.markVerified("task-b", entry.incident().id(), "operator"));
        var handling = store.markVerified("task-a", entry.incident().id(), "operator");
        assertEquals(
                handling,
                new JdbcIncidentStore(dir).list("task-a").entries().get(0).handling());
    }

    @Test
    void postgresDisconnectedBatchAssertionRetriesOnlyBeforeCommit() throws Exception {
        Schema schema = Schema.newBuilder()
                .physicalColumn("id", DataTypes.INT().notNull())
                .physicalColumn("name", DataTypes.STRING())
                .primaryKey("id")
                .build();
        driver.postgresDisconnect = true;
        try (var w = new JdbcEventSinkWriter(new JdbcSinkConfig("postgres", URL, "u", "p", 100, 60000, false))) {
            w.write(new CreateTableEvent(TABLE, schema), null);
            w.write(DataChangeEvent.insertEvent(TABLE, row(schema, 1, "value")), null);
            w.flush(false);
            assertEquals(1, w.statistics().retries());
            assertEquals(1, w.statistics().committedEvents());
            assertEquals(0, w.statistics().bufferedEvents());
        }
        assertEquals(2, driver.connections);
        assertEquals(1, executed.stream().filter("COMMIT"::equals).count());
        assertEquals(1, executed.stream().filter(v -> v.endsWith("[1, value]")).count());
    }

    @Test
    void unrelatedDriverAssertionFailsClosedAndDoesNotRetry() throws Exception {
        Schema schema = Schema.newBuilder()
                .physicalColumn("id", DataTypes.INT().notNull())
                .physicalColumn("name", DataTypes.STRING())
                .primaryKey("id")
                .build();
        driver.unexpectedAssertion = true;
        try (var w = new JdbcEventSinkWriter(new JdbcSinkConfig("postgres", URL, "u", "p", 100, 60000, false))) {
            w.write(new CreateTableEvent(TABLE, schema), null);
            w.write(DataChangeEvent.insertEvent(TABLE, row(schema, 1, "value")), null);
            assertThrows(AssertionError.class, () -> w.flush(false));
            assertThrows(java.io.IOException.class, () -> w.flush(false));
            assertEquals(0, w.statistics().retries());
            assertEquals(0, w.statistics().bufferedEvents());
        }
        assertEquals(1, driver.connections);
        assertFalse(executed.contains("COMMIT"));
    }

    @Test
    void failedTransactionSetupDoesNotPublishAutocommitConnection() throws Exception {
        driver.failSetup = true;
        assertThrows(
                java.io.IOException.class,
                () -> new JdbcEventSinkWriter(new JdbcSinkConfig("postgres", URL, "u", "p", 100, 60000, false)));
        assertEquals(1, driver.closedConnections);
        assertFalse(executed.contains("COMMIT"));
    }

    @Test
    void ambiguousCommitNeverRetriesWithinWriter() throws Exception {
        Schema schema = Schema.newBuilder()
                .physicalColumn("id", DataTypes.INT().notNull())
                .physicalColumn("name", DataTypes.STRING())
                .primaryKey("id")
                .build();
        driver.failCommit = true;
        try (var w = writer()) {
            w.write(new CreateTableEvent(TABLE, schema), null);
            w.write(DataChangeEvent.insertEvent(TABLE, row(schema, 1, "value")), null);
            assertThrows(java.io.IOException.class, () -> w.flush(false));
            assertEquals(0, w.statistics().retries());
            assertEquals(0, w.statistics().committedEvents());
            assertThrows(java.io.IOException.class, () -> w.flush(false));
        }
        assertEquals(1, executed.stream().filter("COMMIT"::equals).count());
        assertEquals(1, executed.stream().filter(v -> v.endsWith("[1, value]")).count());
    }

    @Test
    void byteBudgetFlushesBeforeOverflowAndRejectsOversizedEvent() throws Exception {
        Schema schema = Schema.newBuilder()
                .physicalColumn("id", DataTypes.INT().notNull())
                .physicalColumn("name", DataTypes.STRING())
                .primaryKey("id")
                .build();
        var cfg =
                new JdbcSinkConfig("mysql", URL, "u", "p", 100, 60000, false, false, false, false, null, 65536, 262144);
        try (var w = new JdbcEventSinkWriter(cfg)) {
            w.write(new CreateTableEvent(TABLE, schema), null);
            String payload = "x".repeat(40000);
            w.write(DataChangeEvent.insertEvent(TABLE, row(schema, 1, payload)), null);
            w.write(DataChangeEvent.insertEvent(TABLE, row(schema, 2, payload)), null);
            assertEquals(1, w.statistics().committedEvents());
            assertEquals(1, w.statistics().bufferedEvents());
            assertTrue(w.statistics().peakBufferedBytes() <= 65536);
            w.write(DataChangeEvent.insertEvent(TABLE, row(schema, 3, "x".repeat(100000))), null);
            assertEquals(3, w.statistics().committedEvents());
            assertEquals(0, w.statistics().bufferedBytes());
            assertThrows(
                    java.io.IOException.class,
                    () -> w.write(DataChangeEvent.insertEvent(TABLE, row(schema, 4, "x".repeat(300000))), null));
            assertThrows(java.io.IOException.class, () -> w.flush(false));
        }
    }

    @Test
    void keylessSchemaRejectedByDefaultBeforeAnyWrite() throws Exception {
        Schema schema =
                Schema.newBuilder().physicalColumn("id", DataTypes.INT()).build();
        try (var writer = writer()) {
            assertThrows(IllegalArgumentException.class, () -> writer.write(new CreateTableEvent(TABLE, schema), null));
        }
        assertTrue(executed.isEmpty());
    }

    @Test
    void updateWithPrimaryKeyStaysAnUpsertUnlessTheKeyChanges() throws Exception {
        Schema schema = Schema.newBuilder()
                .physicalColumn("id", DataTypes.INT().notNull())
                .physicalColumn("name", DataTypes.STRING())
                .primaryKey("id")
                .build();
        String upsert =
                "INSERT INTO `ods`.`t` (`id`, `name`) VALUES (?, ?) ON DUPLICATE KEY UPDATE `name` = VALUES(`name`)";
        try (var writer = writer()) {
            writer.write(new CreateTableEvent(TABLE, schema), null);
            writer.write(DataChangeEvent.updateEvent(TABLE, row(schema, 1, "a"), row(schema, 1, "b")), null);
            writer.write(DataChangeEvent.updateEvent(TABLE, row(schema, 1, "b"), row(schema, 2, "b")), null);
            writer.flush(false);
        }
        assertEquals(
                List.of(upsert + " [1, b]", "DELETE FROM `ods`.`t` WHERE `id` = ? [1]", upsert + " [2, b]", "COMMIT"),
                executed);
    }

    @Test
    void restoredTableWithSecondaryUniqueIndexCannotWrite() throws Exception {
        driver.secondaryUnique = true;
        Schema schema = Schema.newBuilder()
                .physicalColumn("id", DataTypes.INT().notNull())
                .physicalColumn("name", DataTypes.STRING())
                .primaryKey("id")
                .build();
        try (var writer = writer()) {
            // Flink gives the writer a restored schema without invoking the metadata applier.
            writer.write(new CreateTableEvent(TABLE, schema), null);
            writer.write(DataChangeEvent.insertEvent(TABLE, row(schema, 1, "duplicate")), null);
            var error = assertThrows(java.io.IOException.class, () -> writer.flush(false));
            assertTrue(error.getMessage().contains("secondary or unverified unique index"));
        }
        assertTrue(executed.stream().allMatch("ROLLBACK"::equals), executed.toString());
    }

    @Test
    void restoredWriterFailsClosedWhenUniqueIndexMetadataIsUnavailable() throws Exception {
        driver.indexMetadataUnavailable = true;
        Schema schema = Schema.newBuilder()
                .physicalColumn("id", DataTypes.INT().notNull())
                .primaryKey("id")
                .build();
        try (var writer = new JdbcEventSinkWriter(new JdbcSinkConfig("postgres", URL, "u", "p", 100, 60_000L, false))) {
            writer.write(new CreateTableEvent(TABLE, schema), null);
            writer.write(DataChangeEvent.insertEvent(TABLE, row(schema, 1)), null);
            var error = assertThrows(java.io.IOException.class, () -> writer.flush(false));
            assertTrue(error.getMessage().contains("unique-index metadata is unavailable"));
        }
        assertTrue(executed.stream().allMatch("ROLLBACK"::equals), executed.toString());
    }

    @Test
    void restoredWriterRejectsMySqlPrefixPrimaryKey() throws Exception {
        driver.primaryKeyPrefix = "3";
        Schema schema = Schema.newBuilder()
                .physicalColumn("id", DataTypes.STRING().notNull())
                .primaryKey("id")
                .build();
        try (var writer = writer()) {
            writer.write(new CreateTableEvent(TABLE, schema), null);
            writer.write(DataChangeEvent.insertEvent(TABLE, row(schema, "abc123")), null);
            var error = assertThrows(java.io.IOException.class, () -> writer.flush(false));
            assertTrue(error.getMessage().contains("primary key uses a column prefix"));
        }
        assertTrue(executed.stream().allMatch("ROLLBACK"::equals), executed.toString());
    }

    @Test
    void droppingSourceColumnNeverExecutesTargetDdl() throws Exception {
        var event = new DropColumnEvent(TABLE, List.of("name"));
        var ignore = new JdbcMetadataApplier(new JdbcSinkConfig("mysql", URL, "u", "p", 100, 60_000L, false, true));
        var reject = new JdbcMetadataApplier(new JdbcSinkConfig("mysql", URL, "u", "p", 100, 60_000L, false, false));
        driver.retainedColumnVisible = true;
        driver.retainedColumnNullable = true;
        ignore.applySchemaChange(event);
        assertTrue(assertThrows(SchemaEvolveException.class, () -> reject.applySchemaChange(event))
                .getMessage()
                .contains("Automatic DROP COLUMN is disabled"));
        assertEquals(1, driver.connections);
        assertTrue(executed.isEmpty(), executed.toString());
    }

    @Test
    void dropColumnRejectsRequiredRetainedColumnUntilItCanBeOmitted() throws Exception {
        var event = new DropColumnEvent(TABLE, List.of("name"));
        var applier = new JdbcMetadataApplier(new JdbcSinkConfig("postgres", URL, "u", "p", 100, 60_000L, false, true));
        driver.retainedColumnVisible = true;
        var error = assertThrows(SchemaEvolveException.class, () -> applier.applySchemaChange(event));
        assertTrue(error.getMessage().contains("new rows omit it"), error.getMessage());

        driver.retainedColumnDefault = "'legacy'";
        applier.applySchemaChange(event);
        driver.retainedColumnDefault = "(NULL)";
        assertThrows(SchemaEvolveException.class, () -> applier.applySchemaChange(event));

        driver.retainedColumnVisible = false;
        applier.applySchemaChange(event);
        assertTrue(executed.isEmpty(), executed.toString());
    }

    private static JdbcEventSinkWriter writer() throws Exception {
        return new JdbcEventSinkWriter(new JdbcSinkConfig("mysql", URL, "u", "p", 100, 60_000L, false));
    }

    private static RecordData row(Schema schema, Object... values) {
        Object[] fields = new Object[values.length];
        for (int i = 0; i < values.length; i++) {
            fields[i] = values[i] instanceof String s ? BinaryStringData.fromString(s) : values[i];
        }
        return new BinaryRecordDataGenerator(schema.getColumnDataTypes().toArray(new DataType[0])).generate(fields);
    }

    private static final class RecordingDriver implements Driver {
        private final List<String> executed;
        private boolean rejectBad, failCommit, postgresDisconnect, unexpectedAssertion, failSetup;
        private boolean secondaryUnique;
        private boolean indexMetadataUnavailable;
        private String primaryKeyPrefix;
        private boolean retainedColumnVisible, retainedColumnNullable;
        private String retainedColumnDefault;
        private int connections, closedConnections;

        RecordingDriver(List<String> executed) {
            this.executed = executed;
        }

        @Override
        public Connection connect(String url, Properties info) {
            if (!acceptsURL(url)) {
                return null;
            }
            connections++;
            boolean[] closed = {false};
            return (Connection) Proxy.newProxyInstance(
                    getClass().getClassLoader(),
                    new Class<?>[] {Connection.class},
                    (proxy, method, args) -> switch (method.getName()) {
                        case "getMetaData" -> metadata();
                        case "createStatement" -> guardStatement();
                        case "prepareStatement" -> statement((String) args[0], closed);
                        case "setAutoCommit" -> {
                            if (failSetup) throw new java.sql.SQLException("setup failed", "08006");
                            yield null;
                        }
                        case "getAutoCommit" -> false;
                        case "close" -> {
                            closed[0] = true;
                            closedConnections++;
                            yield null;
                        }
                        case "commit" -> {
                            executed.add("COMMIT");
                            if (failCommit)
                                throw new java.sql.SQLException("connection lost after commit request", "08006");
                            yield null;
                        }
                        case "rollback" -> {
                            executed.add("ROLLBACK");
                            yield null;
                        }
                        case "isClosed" -> closed[0];
                        default -> null;
                    });
        }

        private DatabaseMetaData metadata() {
            return proxy(DatabaseMetaData.class, (proxy, method, args) -> switch (method.getName()) {
                case "getColumns" -> columnRows((String) args[0], (String) args[1]);
                case "getPrimaryKeys" -> keyRows((String) args[0], (String) args[1], false);
                case "getIndexInfo" -> indexMetadataUnavailable
                        ? null
                        : keyRows((String) args[0], (String) args[1], true);
                default -> null;
            });
        }

        private ResultSet columnRows(String catalog, String schema) {
            int[] row = {0};
            return proxy(ResultSet.class, (proxy, method, args) -> switch (method.getName()) {
                case "next" -> ++row[0] <= (retainedColumnVisible ? 2 : 1);
                case "getInt" -> retainedColumnNullable
                        ? DatabaseMetaData.columnNullable
                        : DatabaseMetaData.columnNoNulls;
                case "getString" -> switch ((String) args[0]) {
                    case "TABLE_CAT" -> catalog;
                    case "TABLE_SCHEM" -> schema;
                    case "TABLE_NAME" -> "t";
                    case "COLUMN_NAME" -> row[0] == 1 ? "id" : "name";
                    case "COLUMN_DEF" -> retainedColumnDefault;
                    case "IS_AUTOINCREMENT", "IS_GENERATEDCOLUMN" -> "NO";
                    default -> throw new SQLException("Unexpected column metadata field: " + args[0]);
                };
                default -> null;
            });
        }

        private ResultSet keyRows(String catalog, String schema, boolean indexes) {
            int[] row = {0};
            String primary = catalog == null ? "t_pkey" : "PRIMARY";
            return proxy(ResultSet.class, (proxy, method, args) -> switch (method.getName()) {
                case "next" -> ++row[0] <= (indexes && secondaryUnique ? 2 : 1);
                case "getShort" -> DatabaseMetaData.tableIndexOther;
                case "getBoolean", "wasNull" -> false;
                case "getString" -> switch ((String) args[0]) {
                    case "TABLE_CAT" -> catalog;
                    case "TABLE_SCHEM" -> schema;
                    case "TABLE_NAME" -> "t";
                    case "PK_NAME" -> primary;
                    case "INDEX_NAME" -> row[0] == 1 ? primary : "uq_same_key";
                    case "COLUMN_NAME" -> "id";
                    case "FILTER_CONDITION" -> null;
                    default -> throw new SQLException("Unexpected key metadata column: " + args[0]);
                };
                default -> null;
            });
        }

        private Statement guardStatement() {
            return proxy(Statement.class, (proxy, method, args) -> switch (method.getName()) {
                case "executeQuery" -> guardQuery((String) args[0]);
                default -> null;
            });
        }

        private ResultSet guardQuery(String sql) {
            if (sql.startsWith("SHOW INDEX")) {
                int[] row = {0};
                return proxy(ResultSet.class, (r, method, args) -> switch (method.getName()) {
                    case "next" -> ++row[0] <= (secondaryUnique ? 2 : 1);
                    case "getString" -> switch ((String) args[0]) {
                        case "Key_name" -> row[0] == 1 ? "PRIMARY" : "uq_same_key";
                        case "Column_name" -> "id";
                        case "Sub_part" -> primaryKeyPrefix;
                        default -> throw new SQLException("Unexpected SHOW INDEX column: " + args[0]);
                    };
                    default -> null;
                });
            }
            return proxy(
                    ResultSet.class,
                    (r, method, args) -> method.getName().equals("getMetaData")
                            ? proxy(ResultSetMetaData.class, (md, accessor, column) -> switch (accessor.getName()) {
                                case "getColumnCount" -> retainedColumnVisible ? 2 : 1;
                                case "getColumnName" -> (int) column[0] == 1 ? "id" : "name";
                                case "getTableName" -> "t";
                                case "getCatalogName" -> sql.contains("`ods`") ? "ods" : null;
                                case "getSchemaName" -> sql.contains("\"ods\"") ? "ods" : null;
                                default -> null;
                            })
                            : null);
        }

        private static <T> T proxy(Class<T> type, java.lang.reflect.InvocationHandler handler) {
            return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] {type}, handler));
        }

        private PreparedStatement statement(String sql, boolean[] closed) {
            var params = new TreeMap<Integer, Object>();
            var batch = new ArrayList<String>();
            return (PreparedStatement) Proxy.newProxyInstance(
                    getClass().getClassLoader(), new Class<?>[] {PreparedStatement.class}, (proxy, method, args) -> {
                        String name = method.getName();
                        if (name.startsWith("set")
                                && args != null
                                && args.length == 2
                                && args[0] instanceof Integer i) {
                            params.put(i, name.equals("setNull") ? null : args[1]);
                            return null;
                        }
                        return switch (name) {
                            case "addBatch" -> {
                                batch.add(sql + " " + params.values());
                                params.clear();
                                yield null;
                            }
                            case "executeBatch" -> {
                                if (unexpectedAssertion) throw new AssertionError("unrelated driver failure");
                                if (postgresDisconnect) {
                                    postgresDisconnect = false;
                                    closed[0] = true;
                                    var failure = new AssertionError(
                                            "pgStatement.getConnection().getAutoCommit() should not throw");
                                    failure.setStackTrace(new StackTraceElement[] {
                                        new StackTraceElement(
                                                "org.postgresql.jdbc.BatchResultHandler",
                                                "isAutoCommit",
                                                "BatchResultHandler.java",
                                                115)
                                    });
                                    throw failure;
                                }
                                if (rejectBad && batch.stream().anyMatch(s -> s.endsWith("[2, bad]"))) {
                                    throw new java.sql.SQLException("invalid data", "22001");
                                }
                                executed.addAll(batch);
                                int[] counts = new int[batch.size()];
                                batch.clear();
                                yield counts;
                            }
                            case "executeUpdate" -> {
                                executed.add(sql + " "
                                        + params.values().stream()
                                                .filter(v -> v != null)
                                                .toList());
                                params.clear();
                                yield 1;
                            }
                            default -> null;
                        };
                    });
        }

        @Override
        public boolean acceptsURL(String url) {
            return url != null && url.startsWith("jdbc:recording:");
        }

        @Override
        public DriverPropertyInfo[] getPropertyInfo(String url, Properties info) {
            return new DriverPropertyInfo[0];
        }

        @Override
        public int getMajorVersion() {
            return 1;
        }

        @Override
        public int getMinorVersion() {
            return 0;
        }

        @Override
        public boolean jdbcCompliant() {
            return false;
        }

        @Override
        public Logger getParentLogger() throws SQLFeatureNotSupportedException {
            throw new SQLFeatureNotSupportedException();
        }
    }
}
