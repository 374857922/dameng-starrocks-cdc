package com.dm8.cdc.sink.jdbc;

import static org.junit.jupiter.api.Assertions.*;

import java.io.IOException;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.List;
import java.util.UUID;
import org.apache.flink.cdc.common.data.DecimalData;
import org.apache.flink.cdc.common.data.RecordData;
import org.apache.flink.cdc.common.data.binary.BinaryStringData;
import org.apache.flink.cdc.common.event.CreateTableEvent;
import org.apache.flink.cdc.common.event.DataChangeEvent;
import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.common.schema.Schema;
import org.apache.flink.cdc.common.types.DataType;
import org.apache.flink.cdc.common.types.DataTypes;
import org.apache.flink.cdc.runtime.typeutils.BinaryRecordDataGenerator;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Real JDBC target acceptance tests; intentionally excluded from the default Surefire suite. */
class JdbcDatabaseIT {
    private static String url, user, password, namespace, dialectName;
    private static JdbcDialect dialect;

    @BeforeAll
    static void configure() throws Exception {
        assertEquals(
                "YES",
                System.getenv("CDC_IT_ALLOW_DDL"),
                "Explicit permission to create/drop uniquely named fixture tables in a dedicated test database is required");
        dialectName = required("CDC_IT_DIALECT");
        assertTrue(
                List.of("mysql", "postgres", "dameng", "kingbase", "sqlserver").contains(dialectName),
                "Unsupported integration dialect");
        url = required("CDC_IT_URL");
        user = required("CDC_IT_USER");
        password = required("CDC_IT_PASSWORD");
        namespace = required("CDC_IT_NAMESPACE");
        assertTrue(namespace.matches("[A-Za-z_][A-Za-z0-9_]{0,63}"), "Use a dedicated simple test namespace");
        dialect = JdbcDialect.of(dialectName);
        Class.forName(dialect.driverClassName());
        try (Connection conn = connect()) {
            assertFalse(conn.isClosed(), "Real database connection required");
        }
    }

    private static String required(String key) {
        String value = System.getenv(key);
        if (value == null || value.isBlank())
            throw new IllegalStateException("Missing required integration setting: " + key);
        return value;
    }

    private static Connection connect() throws SQLException {
        return DriverManager.getConnection(url, user, password);
    }

    private static JdbcSinkConfig config(boolean dlq) {
        return new JdbcSinkConfig(dialectName, url, user, password, 100, 60_000L, false, false, dlq);
    }

    private static Schema schema(DataType payload) {
        return Schema.newBuilder()
                .physicalColumn("id", DataTypes.INT().notNull())
                .physicalColumn("tenant", DataTypes.INT().notNull())
                .physicalColumn("body", payload)
                .physicalColumn("bin_data", DataTypes.BYTES())
                .physicalColumn("amount", DataTypes.DECIMAL(18, 4))
                .primaryKey(List.of("id", "tenant"))
                .build();
    }

    private static RecordData row(Schema schema, int id, int tenant, String body, byte[] bytes, String amount) {
        return new BinaryRecordDataGenerator(schema.getColumnDataTypes().toArray(new DataType[0]))
                .generate(new Object[] {
                    id,
                    tenant,
                    body == null ? null : BinaryStringData.fromString(body),
                    bytes,
                    amount == null ? null : DecimalData.fromBigDecimal(new BigDecimal(amount), 18, 4)
                });
    }

    private static final class Fixture implements AutoCloseable {
        final TableId table = TableId.tableId(
                namespace,
                "dsp_it_" + UUID.randomUUID().toString().replace("-", "").substring(0, 20));
        final Schema schema;
        final String qualified = dialect.qualifyTable(table);

        Fixture(Schema schema, boolean physicalKey) throws SQLException {
            this.schema = schema;
            // No IF NOT EXISTS: a collision must fail, never adopt/drop another table.
            var defs = new java.util.ArrayList<String>();
            for (var c : schema.getColumns()) {
                defs.add(dialect.quoteIdentifier(c.getName()) + " " + dialect.toSqlType(c.getType())
                        + (c.getType().isNullable() ? "" : " NOT NULL"));
            }
            if (physicalKey)
                defs.add("PRIMARY KEY ("
                        + String.join(
                                ", ",
                                schema.primaryKeys().stream()
                                        .map(dialect::quoteIdentifier)
                                        .toList()) + ")");
            String suffix = dialectName.equals("mysql") ? " ENGINE=InnoDB DEFAULT CHARSET=utf8mb4" : "";
            try (var conn = connect();
                    var st = conn.createStatement()) {
                st.execute("CREATE TABLE " + qualified + " (" + String.join(", ", defs) + ")" + suffix);
            }
        }

        CreateTableEvent event() {
            return new CreateTableEvent(table, schema);
        }

        void checkMetadata() throws Exception {
            new JdbcMetadataApplier(config(false)).applySchemaChange(event());
        }

        int count() throws SQLException {
            try (var conn = connect();
                    var st = conn.createStatement();
                    var rs = st.executeQuery("SELECT COUNT(*) FROM " + qualified)) {
                assertTrue(rs.next());
                return rs.getInt(1);
            }
        }

        void assertRow(int id, int tenant, String body, byte[] binary, String amount) throws SQLException {
            String sql = "SELECT "
                    + String.join(
                            ", ",
                            List.of("body", "bin_data", "amount").stream()
                                    .map(dialect::quoteIdentifier)
                                    .toList())
                    + " FROM " + qualified
                    + " WHERE " + dialect.quoteIdentifier("id") + "=? AND " + dialect.quoteIdentifier("tenant") + "=?";
            try (var conn = connect();
                    var ps = conn.prepareStatement(sql)) {
                ps.setInt(1, id);
                ps.setInt(2, tenant);
                try (var rs = ps.executeQuery()) {
                    assertTrue(rs.next(), "Expected row missing");
                    String actual = rs.getString(1);
                    if (body == null) assertNull(actual);
                    else {
                        assertNotNull(actual);
                        assertEquals(body.length(), actual.length(), "Text length differs");
                        assertTrue(body.equals(actual), "Text contents differ");
                    }
                    assertArrayEquals(binary, rs.getBytes(2), "Binary contents differ");
                    if (amount == null) assertNull(rs.getBigDecimal(3));
                    else assertEquals(0, new BigDecimal(amount).compareTo(rs.getBigDecimal(3)));
                    assertFalse(rs.next(), "Primary key is not unique");
                }
            }
        }

        @Override
        public void close() throws SQLException {
            try (var conn = connect();
                    var st = conn.createStatement()) {
                st.execute("DROP TABLE " + qualified);
            }
        }
    }

    private static com.dm8.cdc.platform.model.PlatformModels.DataSourceConfig parityConfig() {
        var ds = new com.dm8.cdc.platform.model.PlatformModels.DataSourceConfig();
        ds.id = "fixture";
        ds.type = dialectName;
        ds.username = user;
        ds.password = password;
        if (List.of("mysql", "postgres").contains(dialectName)) {
            var uri = java.net.URI.create(url.substring(5));
            ds.host = uri.getHost();
            ds.port = uri.getPort();
            ds.databaseName = uri.getPath().substring(1);
        } else {
            ds.host = required("CDC_IT_HOST");
            ds.port = Integer.parseInt(required("CDC_IT_PORT"));
            ds.databaseName = required("CDC_IT_DATABASE");
            if (List.of("dameng", "kingbase").contains(dialectName)) ds.captureEngine = "debezium";
        }
        return ds;
    }

    private static com.dm8.cdc.platform.service.ParityService.Request previewRequest(String table) {
        return new com.dm8.cdc.platform.service.ParityService.Request(table, null, null, null, null);
    }

    @Test
    void postgresSinkFencesStaleWriterAndMetadata() throws Exception {
        if (!"postgres".equals(dialectName)) return;
        String leaseName = "dsp_fence_" + UUID.randomUUID().toString().replace("-", "");
        String leaseTable = dialect.quoteIdentifier(namespace) + "." + dialect.quoteIdentifier(leaseName);
        var lease = new com.dm8.cdc.platform.service.PostgresTaskLease(namespace, leaseName);
        try (var conn = connect();
                var st = conn.createStatement()) {
            st.execute(
                    "CREATE TABLE " + leaseTable
                            + " (task_key VARCHAR(128) PRIMARY KEY,owner_id UUID NOT NULL,epoch BIGINT NOT NULL,expires_at TIMESTAMPTZ NOT NULL)");
            try (var f = new Fixture(schema(DataTypes.STRING()), true)) {
                var a = lease.acquire(conn, "task", UUID.randomUUID(), java.time.Duration.ofSeconds(30))
                        .orElseThrow();
                var fenceA = new JdbcFence(namespace, leaseName, "task", a.owner(), a.epoch());
                var ca = new JdbcSinkConfig(
                        dialectName, url, user, password, 100, 60000, false, false, true, false, fenceA);
                new JdbcMetadataApplier(ca).applySchemaChange(f.event());
                try (var old = new JdbcEventSinkWriter(ca)) {
                    old.write(f.event(), null);
                    old.write(DataChangeEvent.insertEvent(f.table, row(f.schema, 1, 1, "old", null, null)), null);
                    old.flush(false);
                    assertTrue(lease.release(conn, a));
                    var b = lease.acquire(conn, "task", UUID.randomUUID(), java.time.Duration.ofSeconds(30))
                            .orElseThrow();
                    var cb = new JdbcSinkConfig(
                            dialectName,
                            url,
                            user,
                            password,
                            100,
                            60000,
                            false,
                            false,
                            false,
                            false,
                            new JdbcFence(namespace, leaseName, "task", b.owner(), b.epoch()));
                    try (var current = new JdbcEventSinkWriter(cb)) {
                        current.write(f.event(), null);
                        current.write(
                                DataChangeEvent.insertEvent(f.table, row(f.schema, 1, 1, "new", null, null)), null);
                        current.flush(false);
                    }
                    old.write(DataChangeEvent.insertEvent(f.table, row(f.schema, 1, 1, "stale", null, null)), null);
                    assertThrows(IOException.class, () -> old.flush(false));
                    assertThrows(
                            org.apache.flink.cdc.common.exceptions.SchemaEvolveException.class,
                            () -> new JdbcMetadataApplier(ca).applySchemaChange(f.event()));
                    f.assertRow(1, 1, "new", null, null);
                    assertEquals(1, f.count());
                }
            } finally {
                st.execute("DROP TABLE " + leaseTable);
            }
        }
    }

    @Test
    void realReconciliationPreviewsRepairsAndRejectsStaleContent() throws Exception {
        var schema = schema(DataTypes.STRING());
        try (var src = new Fixture(schema, true);
                var dst = new Fixture(schema, true)) {
            var ds = parityConfig();
            var task = new com.dm8.cdc.platform.model.PlatformModels.SyncTaskConfig();
            String table = src.table.identifier();
            task.tables = List.of(table);
            task.targetDatabase = namespace;
            task.customMappings = java.util.Map.of(table, dst.table.identifier());
            task.tablePrimaryKeys = java.util.Map.of(table, List.of("id", "tenant"));
            String large = "中文🌍".repeat(90000);
            byte[] bytes = new byte[1024 * 1024];
            new java.util.Random(17).nextBytes(bytes);
            var same = row(schema, 1, 1, large, bytes, "1.0000");
            var missing = row(schema, 2, 1, large, bytes, "2.0000");
            var correct = row(schema, 3, 1, "", null, null);
            var wrong = row(schema, 3, 1, null, null, null);
            var extra = row(schema, 4, 1, "target only", null, null);
            try (var writer = new JdbcEventSinkWriter(config(false))) {
                writer.write(src.event(), null);
                for (var value : List.of(same, missing, correct))
                    writer.write(DataChangeEvent.insertEvent(src.table, value), null);
                writer.flush(false);
                writer.write(dst.event(), null);
                for (var value : List.of(same, wrong, extra))
                    writer.write(DataChangeEvent.insertEvent(dst.table, value), null);
                writer.flush(false);
            }
            var service = new com.dm8.cdc.platform.service.ParityService();
            var preview = service.check(ds, ds, task, previewRequest(table));
            assertEquals(3, preview.sourceRows());
            assertEquals(3, preview.targetRows());
            assertEquals(1, preview.missingTarget());
            assertEquals(1, preview.targetOnly());
            assertEquals(1, preview.changed());
            var expected = new java.util.LinkedHashMap<String, String>();
            for (var d : preview.keys()) if (d.expected() != null) expected.put(d.key(), d.expected());
            var keys = List.copyOf(expected.keySet());
            assertEquals(2, keys.size());
            assertThrows(
                    IllegalArgumentException.class,
                    () -> service.repair(
                            ds,
                            ds,
                            task,
                            new com.dm8.cdc.platform.service.ParityService.Request(table, null, null, null, keys)));
            var plan = new com.dm8.cdc.platform.service.ParityService.Request(
                    table, null, null, null, keys, expected, true);
            try (var writer = new JdbcEventSinkWriter(config(false))) {
                writer.write(src.event(), null);
                writer.write(
                        DataChangeEvent.updateEvent(
                                src.table, correct, row(schema, 3, 1, "changed after preview", null, null)),
                        null);
                writer.flush(false);
            }
            assertThrows(IllegalStateException.class, () -> service.repair(ds, ds, task, plan));
            assertEquals(3, dst.count(), "Stale plan must fail before inserting the missing row");
            preview = service.check(ds, ds, task, previewRequest(table));
            expected.clear();
            for (var d : preview.keys()) if (d.expected() != null) expected.put(d.key(), d.expected());
            var repaired = service.repair(
                    ds,
                    ds,
                    task,
                    new com.dm8.cdc.platform.service.ParityService.Request(
                            table, null, null, null, List.copyOf(expected.keySet()), expected, true));
            assertEquals(1, repaired.inserted());
            assertEquals(1, repaired.updated());
            assertEquals(2, repaired.verified());
            dst.assertRow(2, 1, large, bytes, "2.0000");
            dst.assertRow(3, 1, "changed after preview", null, null);
            var finalResult = service.check(ds, ds, task, previewRequest(table));
            assertEquals(1, finalResult.differences());
            assertEquals(1, finalResult.targetOnly());
            assertEquals(4, dst.count(), "Target-only row must remain");
        }
    }

    @Test
    void stringCompositeKeysUseCanonicalTokensAndExactComparison() throws Exception {
        var schema = Schema.newBuilder()
                .physicalColumn("code", DataTypes.VARCHAR(32).notNull())
                .physicalColumn("tenant", DataTypes.INT().notNull())
                .physicalColumn("body", DataTypes.VARCHAR(100))
                .primaryKey(List.of("code", "tenant"))
                .build();
        try (var src = new Fixture(schema, true);
                var dst = new Fixture(schema, true)) {
            var ds = parityConfig();
            var task = new com.dm8.cdc.platform.model.PlatformModels.SyncTaskConfig();
            String table = src.table.identifier();
            task.tables = List.of(table);
            task.targetDatabase = namespace;
            task.customMappings = java.util.Map.of(table, dst.table.identifier());
            task.tablePrimaryKeys = java.util.Map.of(table, List.of("code", "tenant"));
            var generator =
                    new BinaryRecordDataGenerator(schema.getColumnDataTypes().toArray(new DataType[0]));
            try (var writer = new JdbcEventSinkWriter(config(false))) {
                writer.write(src.event(), null);
                for (String code : List.of("A", "z", "中文")) {
                    writer.write(
                            DataChangeEvent.insertEvent(src.table, generator.generate(new Object[] {
                                BinaryStringData.fromString(code), 1, BinaryStringData.fromString("value")
                            })),
                            null);
                }
                writer.flush(false);
            }
            var service = new com.dm8.cdc.platform.service.ParityService();
            var result = service.check(ds, ds, task, previewRequest(table));
            assertEquals(3, result.missingTarget());
            var expected = new java.util.LinkedHashMap<String, String>();
            for (var d : result.keys()) expected.put(d.key(), d.expected());
            assertTrue(expected.containsKey("[\"中文\",\"1\"]"));
            assertEquals(
                    3,
                    service.repair(
                                    ds,
                                    ds,
                                    task,
                                    new com.dm8.cdc.platform.service.ParityService.Request(
                                            table, null, null, null, List.copyOf(expected.keySet()), expected, true))
                            .verified());
            assertEquals(0, service.check(ds, ds, task, previewRequest(table)).differences());
        }
    }

    @Test
    void sameOrderReplayAndCompositeKeyChangesPreserveExactRows() throws Exception {
        var schema = schema(DataTypes.STRING());
        try (var f = new Fixture(schema, true)) {
            f.checkMetadata();
            var a = row(schema, 1, 10, "first", new byte[] {0, -1}, "123.4500");
            var b = row(schema, 1, 10, "更新", null, "-0.0123");
            var c = row(schema, 2, 10, null, new byte[] {42}, null);
            var other = row(schema, 1, 20, "other tenant", null, "1.0000");
            var deleted = row(schema, 9, 10, "delete me", null, null);
            // Reopen the actual writer and replay the same event sequence twice.
            // This is sink replay, not a Flink checkpoint or source recovery test.
            for (int attempt = 0; attempt < 2; attempt++) {
                try (var writer = new JdbcEventSinkWriter(config(false))) {
                    writer.write(f.event(), null);
                    writer.write(DataChangeEvent.insertEvent(f.table, a), null);
                    writer.write(DataChangeEvent.insertEvent(f.table, other), null);
                    writer.write(DataChangeEvent.insertEvent(f.table, deleted), null);
                    writer.write(DataChangeEvent.updateEvent(f.table, a, b), null);
                    writer.write(DataChangeEvent.updateEvent(f.table, b, c), null);
                    writer.write(DataChangeEvent.deleteEvent(f.table, deleted), null);
                    writer.flush(false);
                }
                assertEquals(2, f.count());
                f.assertRow(2, 10, null, new byte[] {42}, null);
                f.assertRow(1, 20, "other tenant", null, "1.0000");
            }
        }
    }

    @Test
    void largeUnicodeAndBinaryValuesRoundTripWithoutTruncation() throws Exception {
        var schema = schema(DataTypes.STRING());
        try (var f = new Fixture(schema, true)) {
            f.checkMetadata();
            String body = "数据同步🌍".repeat(80_000); // > 1 MiB UTF-8
            byte[] bytes = new byte[1024 * 1024];
            new java.util.Random(2026).nextBytes(bytes);
            try (var writer = new JdbcEventSinkWriter(config(false))) {
                writer.write(f.event(), null);
                writer.write(
                        DataChangeEvent.insertEvent(f.table, row(schema, 1, 1, body, bytes, "99999999.0001")), null);
                writer.flush(false);
            }
            assertEquals(1, f.count());
            f.assertRow(1, 1, body, bytes, "99999999.0001");
        }
    }

    @Test
    void missingPhysicalPrimaryKeyIsRejectedBeforeDml() throws Exception {
        var schema = schema(DataTypes.STRING());
        try (var f = new Fixture(schema, false)) {
            assertThrows(org.apache.flink.cdc.common.exceptions.SchemaEvolveException.class, f::checkMetadata);
            assertEquals(0, f.count());
        }
    }

    @Test
    void secondaryUniqueIndexIsRejectedAtCreateAndAfterRestore() throws Exception {
        var schema = schema(DataTypes.STRING());
        try (var f = new Fixture(schema, true)) {
            String index = dialect.quoteIdentifier(f.table.getTableName() + "_u");
            try (var conn = connect();
                    var statement = conn.createStatement()) {
                statement.execute("CREATE UNIQUE INDEX " + index + " ON " + f.qualified + " ("
                        + dialect.quoteIdentifier("tenant") + ")");
            }
            var metadataFailure =
                    assertThrows(org.apache.flink.cdc.common.exceptions.SchemaEvolveException.class, f::checkMetadata);
            assertTrue(metadataFailure.getMessage().contains("secondary or unverified unique index"));
            try (var writer = new JdbcEventSinkWriter(config(false))) {
                writer.write(f.event(), null);
                writer.write(DataChangeEvent.insertEvent(f.table, row(schema, 1, 1, "body", null, null)), null);
                var failure = assertThrows(IOException.class, () -> writer.flush(false));
                assertTrue(failure.getMessage().contains("secondary or unverified unique index"));
            }
            assertEquals(0, f.count());
        }
    }

    @Test
    void targetRowErrorStopsFollowingWritesAndProducesIncident(@TempDir Path dir) throws Exception {
        var schema = schema(DataTypes.VARCHAR(8));
        try (var f = new Fixture(schema, true)) {
            f.checkMetadata();
            try (var writer = new JdbcEventSinkWriter(config(true), null, dir)) {
                writer.write(f.event(), null);
                writer.write(DataChangeEvent.insertEvent(f.table, row(schema, 1, 1, "ok", null, null)), null);
                writer.write(
                        DataChangeEvent.insertEvent(f.table, row(schema, 2, 1, "x".repeat(200), null, null)), null);
                writer.write(DataChangeEvent.insertEvent(f.table, row(schema, 3, 1, "later", null, null)), null);
                assertThrows(IOException.class, () -> writer.flush(false));
                assertThrows(IOException.class, () -> writer.flush(false));
            }
            assertEquals(1, f.count(), "Only preceding valid event may commit");
            f.assertRow(1, 1, "ok", null, null);
            try (var files = Files.list(dir)) {
                var incidents = files.toList();
                assertEquals(1, incidents.size(), "Driver must classify this rejection as SQLSTATE 22");
                assertEquals(
                        "FIX_AND_RESUME_CHECKPOINT",
                        JdbcDeadLetterReplay.inspect(incidents.get(0)).get("recoveryPolicy"));
            }
            // Correct the target data constraint by supplying a valid replacement event in this test,
            // then demonstrate replay of the preceding committed row and continuation.
            try (var writer = new JdbcEventSinkWriter(config(false))) {
                writer.write(f.event(), null);
                writer.write(DataChangeEvent.insertEvent(f.table, row(schema, 1, 1, "ok", null, null)), null);
                writer.write(DataChangeEvent.insertEvent(f.table, row(schema, 2, 1, "fixed", null, null)), null);
                writer.write(DataChangeEvent.insertEvent(f.table, row(schema, 3, 1, "later", null, null)), null);
                writer.flush(false);
            }
            assertEquals(3, f.count());
            f.assertRow(2, 1, "fixed", null, null);
            f.assertRow(3, 1, "later", null, null);
        }
    }
}
