package com.dm8.cdc.sink.jdbc;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.file.*;
import java.sql.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.LongAccumulator;
import java.util.concurrent.atomic.LongAdder;
import org.apache.flink.cdc.common.data.RecordData;
import org.apache.flink.cdc.common.data.binary.BinaryStringData;
import org.apache.flink.cdc.common.event.*;
import org.apache.flink.cdc.common.schema.Schema;
import org.apache.flink.cdc.common.types.*;
import org.apache.flink.cdc.runtime.typeutils.BinaryRecordDataGenerator;
import org.junit.jupiter.api.*;

/** Real target stress, bounded JVM heap, deterministic row-by-row verification. Dedicated test database only. */
class JdbcStressIT {
    static String dialectName, url, user, password, namespace;
    static JdbcDialect dialect;
    static int rows, writers;
    static final long BATCH = 2L * 1024 * 1024, EVENT = 8L * 1024 * 1024;
    static final Schema SCHEMA = Schema.newBuilder()
            .physicalColumn("id", DataTypes.INT().notNull())
            .physicalColumn("rev", DataTypes.INT().notNull())
            .physicalColumn("body", DataTypes.STRING())
            .physicalColumn("bin_data", DataTypes.BYTES())
            .primaryKey("id")
            .build();
    static final Map<String, Object> report = new LinkedHashMap<>();

    static String required(String n) {
        String v = System.getenv(n);
        if (v == null || v.isBlank()) throw new IllegalStateException("Missing " + n);
        return v;
    }

    static int number(String n, int fallback, int min, int max) {
        int v = Integer.parseInt(System.getenv().getOrDefault(n, String.valueOf(fallback)));
        if (v < min || v > max) throw new IllegalArgumentException(n + " outside bounds");
        return v;
    }

    @BeforeAll
    static void setup() throws Exception {
        assertEquals("YES", required("CDC_IT_ALLOW_DDL"));
        dialectName = required("CDC_IT_DIALECT");
        assertTrue(Set.of("mysql", "postgres").contains(dialectName));
        namespace = required("CDC_IT_NAMESPACE");
        assertTrue(namespace.matches("[A-Za-z_][A-Za-z0-9_]{0,62}"));
        url = required("CDC_IT_URL");
        user = required("CDC_IT_USER");
        password = required("CDC_IT_PASSWORD");
        rows = number("CDC_STRESS_ROWS", 100000, 1000, 10000000);
        writers = number("CDC_STRESS_WRITERS", 4, 1, 16);
        dialect = JdbcDialect.of(dialectName);
        Class.forName(dialect.driverClassName());
        report.put("dialect", dialectName);
        report.put("rows", rows);
        report.put("writers", writers);
        report.put("heapMaxBytes", Runtime.getRuntime().maxMemory());
        assertTrue(Runtime.getRuntime().maxMemory() <= 600L * 1024 * 1024, "Stress JVM must use bounded heap");
    }

    @AfterAll
    static void saveReport() throws Exception {
        Files.createDirectories(Path.of("target"));
        new com.fasterxml.jackson.databind.ObjectMapper()
                .writerWithDefaultPrettyPrinter()
                .writeValue(Path.of("target/stress-report.json").toFile(), report);
    }

    static Connection connect() throws SQLException {
        return DriverManager.getConnection(url, user, password);
    }

    static JdbcSinkConfig config() {
        return new JdbcSinkConfig(
                dialectName, url, user, password, 1000, 2000, false, false, false, false, null, BATCH, EVENT);
    }

    static String body(int id, int rev) {
        return "行-" + id + "-版本-" + rev + "-" + "0123456789中文".repeat(12);
    }

    static byte[] binary(int id, int rev) {
        return java.nio.ByteBuffer.allocate(8).putInt(id).putInt(rev).array();
    }

    static RecordData row(int id, int rev, String text, byte[] bytes) {
        return new BinaryRecordDataGenerator(SCHEMA.getColumnDataTypes().toArray(new DataType[0]))
                .generate(new Object[] {id, rev, BinaryStringData.fromString(text), bytes});
    }

    static RecordData row(int id, int rev) {
        return row(id, rev, body(id, rev), binary(id, rev));
    }

    static class Fixture implements AutoCloseable {
        final TableId table = TableId.tableId(
                namespace,
                "dsp_stress_" + UUID.randomUUID().toString().replace("-", "").substring(0, 20));
        final String name = dialect.qualifyTable(table);

        Fixture() throws Exception {
            var defs = new ArrayList<String>();
            for (var col : SCHEMA.getColumns())
                defs.add(dialect.quoteIdentifier(col.getName()) + " " + dialect.toSqlType(col.getType())
                        + (col.getType().isNullable() ? "" : " NOT NULL"));
            defs.add("PRIMARY KEY (" + dialect.quoteIdentifier("id") + ")");
            try (var c = connect();
                    var s = c.createStatement()) {
                s.execute("CREATE TABLE " + name + " (" + String.join(",", defs) + ")"
                        + ("mysql".equals(dialectName) ? " ENGINE=InnoDB DEFAULT CHARSET=utf8mb4" : ""));
            }
            new JdbcMetadataApplier(config()).applySchemaChange(event());
        }

        CreateTableEvent event() {
            return new CreateTableEvent(table, SCHEMA);
        }

        public void close() throws SQLException {
            try (var c = connect();
                    var s = c.createStatement()) {
                s.execute("DROP TABLE " + name);
            }
        }
    }

    @Test
    @Timeout(value = 60, unit = TimeUnit.MINUTES)
    void concurrentSnapshotChurnAndReplay() throws Exception {
        try (var f = new Fixture()) {
            var pool = Executors.newFixedThreadPool(writers);
            var events = new LongAdder();
            var batches = new LongAdder();
            var peak = new LongAccumulator(Long::max, 0);
            long started = System.nanoTime();
            try {
                var jobs = new ArrayList<Future<?>>();
                for (int worker = 0; worker < writers; worker++) {
                    final int slot = worker;
                    jobs.add(pool.submit(() -> {
                        try (var w = new JdbcEventSinkWriter(config())) {
                            w.write(f.event(), null);
                            for (int id = slot + 1; id <= rows; id += writers)
                                w.write(DataChangeEvent.insertEvent(f.table, row(id, 0)), null);
                            w.flush(false);
                            for (int id = slot + 1; id <= rows; id += writers) {
                                if (id % 10 == 0) w.write(DataChangeEvent.deleteEvent(f.table, row(id, 0)), null);
                                else if (id % 5 == 0)
                                    w.write(DataChangeEvent.updateEvent(f.table, row(id, 0), row(id, 1)), null);
                            }
                            w.flush(false);
                            // Replay a bounded final-state subset after a simulated checkpoint replay.
                            for (int id = slot + 1; id <= Math.min(rows, 10000); id += writers)
                                if (id % 10 == 0) w.write(DataChangeEvent.deleteEvent(f.table, row(id, 0)), null);
                                else w.write(DataChangeEvent.insertEvent(f.table, row(id, id % 5 == 0 ? 1 : 0)), null);
                            w.flush(false);
                            var stats = w.statistics();
                            assertEquals(0, stats.bufferedBytes());
                            assertEquals(0, stats.flushFailures());
                            assertTrue(stats.peakBufferedBytes() <= BATCH);
                            events.add(stats.committedEvents());
                            batches.add(stats.committedBatches());
                            peak.accumulate(stats.peakBufferedBytes());
                        }
                        return null;
                    }));
                }
                for (var job : jobs) job.get();
            } finally {
                pool.shutdownNow();
                assertTrue(pool.awaitTermination(30, TimeUnit.SECONDS));
            }
            double seconds = (System.nanoTime() - started) / 1e9;
            long expectedEvents = rows + rows / 5 + Math.min(rows, 10000);
            assertEquals(expectedEvents, events.sum());
            long verifyStart = System.nanoTime();
            int count = 0, last = 0;
            // Keyset pagination bounds memory even for JDBC drivers that buffer entire ResultSets.
            try (var c = connect();
                    var ps = c.prepareStatement(
                            "SELECT id,rev,body,bin_data FROM " + f.name + " WHERE id>? ORDER BY id LIMIT 2000")) {
                int expected = 1;
                while (true) {
                    ps.setInt(1, last);
                    int page = 0;
                    try (var rs = ps.executeQuery()) {
                        while (rs.next()) {
                            while (expected % 10 == 0) expected++;
                            int id = rs.getInt(1), rev = expected % 5 == 0 ? 1 : 0;
                            assertEquals(expected, id);
                            assertEquals(rev, rs.getInt(2));
                            assertEquals(body(id, rev), rs.getString(3));
                            assertArrayEquals(binary(id, rev), rs.getBytes(4));
                            last = id;
                            expected++;
                            count++;
                            page++;
                        }
                    }
                    if (page == 0) break;
                }
            }
            assertEquals(rows - rows / 10, count);
            report.put(
                    "concurrent",
                    Map.of(
                            "committedEvents",
                            events.sum(),
                            "committedBatches",
                            batches.sum(),
                            "verifiedRows",
                            count,
                            "writeSeconds",
                            seconds,
                            "eventsPerSecond",
                            events.sum() / seconds,
                            "verifySeconds",
                            (System.nanoTime() - verifyStart) / 1e9,
                            "peakEstimatedWriterBytes",
                            peak.get()));
        }
    }

    @Test
    @Timeout(value = 10, unit = TimeUnit.MINUTES)
    void largePayloadsUnderByteBudget() throws Exception {
        int count = number("CDC_STRESS_LOB_ROWS", 128, 16, 4096);
        String text = "中文🌍".repeat(12000);
        byte[] bytes = new byte[256 * 1024];
        new Random(99).nextBytes(bytes);
        try (var f = new Fixture();
                var w = new JdbcEventSinkWriter(config())) {
            w.write(f.event(), null);
            long start = System.nanoTime();
            for (int i = 1; i <= count; i++)
                w.write(DataChangeEvent.insertEvent(f.table, row(i, 0, text, bytes)), null);
            w.flush(false);
            var stats = w.statistics();
            assertEquals(count, stats.committedEvents());
            assertTrue(stats.committedBatches() > 1);
            assertTrue(stats.peakBufferedBytes() <= BATCH);
            try (var c = connect();
                    var ps = c.prepareStatement("SELECT body,bin_data FROM " + f.name + " WHERE id=?")) {
                for (int i = 1; i <= count; i++) {
                    ps.setInt(1, i);
                    try (var rs = ps.executeQuery()) {
                        assertTrue(rs.next());
                        assertEquals(text, rs.getString(1));
                        assertArrayEquals(bytes, rs.getBytes(2));
                        assertFalse(rs.next());
                    }
                }
            }
            report.put(
                    "largePayload",
                    Map.of(
                            "verifiedRows",
                            count,
                            "binaryBytesPerRow",
                            bytes.length,
                            "textUtf8BytesPerRow",
                            text.getBytes(java.nio.charset.StandardCharsets.UTF_8).length,
                            "committedBatches",
                            stats.committedBatches(),
                            "peakEstimatedWriterBytes",
                            stats.peakBufferedBytes(),
                            "seconds",
                            (System.nanoTime() - start) / 1e9));
        }
    }

    @Test
    @Timeout(value = 75, unit = TimeUnit.MINUTES)
    void repeatedUpdatesSoakWithStableCardinality() throws Exception {
        int seconds = number("CDC_STRESS_SOAK_SECONDS", 15, 15, 3600), count = 2000;
        try (var f = new Fixture();
                var w = new JdbcEventSinkWriter(config())) {
            w.write(f.event(), null);
            for (int i = 1; i <= count; i++) w.write(DataChangeEvent.insertEvent(f.table, row(i, 0)), null);
            w.flush(false);
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(seconds), started = System.nanoTime();
            var mem = java.lang.management.ManagementFactory.getMemoryMXBean();
            long heapPeak = 0, gcStart = gcMillis(), maxFlush = 0;
            int round = 0;
            do {
                round++;
                for (int i = 1; i <= count; i++)
                    w.write(DataChangeEvent.updateEvent(f.table, row(i, round - 1), row(i, round)), null);
                w.flush(false);
                maxFlush = Math.max(maxFlush, w.statistics().maxFlushMillis());
                heapPeak = Math.max(heapPeak, mem.getHeapMemoryUsage().getUsed());
            } while (System.nanoTime() < deadline);
            var stats = w.statistics();
            assertEquals((long) count * (round + 1), stats.committedEvents());
            assertEquals(0, stats.flushFailures());
            assertEquals(0, stats.bufferedBytes());
            assertTrue(stats.peakBufferedBytes() <= BATCH);
            try (var c = connect();
                    var st = c.createStatement();
                    var rs = st.executeQuery("SELECT id,rev,body,bin_data FROM " + f.name + " ORDER BY id")) {
                for (int i = 1; i <= count; i++) {
                    assertTrue(rs.next());
                    assertEquals(i, rs.getInt(1));
                    assertEquals(round, rs.getInt(2));
                    assertEquals(body(i, round), rs.getString(3));
                    assertArrayEquals(binary(i, round), rs.getBytes(4));
                }
                assertFalse(rs.next());
            }
            report.put(
                    "soak",
                    Map.of(
                            "seconds",
                            (System.nanoTime() - started) / 1e9,
                            "rounds",
                            round,
                            "verifiedRows",
                            count,
                            "committedEvents",
                            stats.committedEvents(),
                            "peakSampledHeapBytes",
                            heapPeak,
                            "gcMillis",
                            gcMillis() - gcStart,
                            "maxFlushMillis",
                            maxFlush,
                            "peakEstimatedWriterBytes",
                            stats.peakBufferedBytes(),
                            "retries",
                            stats.retries()));
        }
    }

    private static long gcMillis() {
        return java.lang.management.ManagementFactory.getGarbageCollectorMXBeans().stream()
                .mapToLong(b -> Math.max(0, b.getCollectionTime()))
                .sum();
    }

    @Test
    @Timeout(value = 2, unit = TimeUnit.MINUTES)
    void disconnectedTargetReconnectsWithoutLosingRows() throws Exception {
        try (var f = new Fixture();
                var w = new JdbcEventSinkWriter(config())) {
            w.write(f.event(), null);
            w.write(DataChangeEvent.insertEvent(f.table, row(1, 0)), null);
            w.flush(false);
            var field = JdbcEventSinkWriter.class.getDeclaredField("connection");
            field.setAccessible(true);
            Connection victim = (Connection) field.get(w);
            long id;
            try (var s = victim.createStatement();
                    var rs = s.executeQuery(
                            "postgres".equals(dialectName) ? "SELECT pg_backend_pid()" : "SELECT CONNECTION_ID()")) {
                assertTrue(rs.next());
                id = rs.getLong(1);
            }
            victim.rollback();
            try (var c = connect();
                    var s = c.createStatement()) {
                if ("postgres".equals(dialectName)) {
                    try (var rs = s.executeQuery("SELECT pg_terminate_backend(" + id + ")")) {
                        assertTrue(rs.next());
                        assertTrue(rs.getBoolean(1));
                    }
                } else s.execute("KILL CONNECTION " + id);
            }
            // Let the server close the socket; writer must reconnect or retry only before commit.
            Thread.sleep(200);
            for (int i = 2; i <= 1001; i++) w.write(DataChangeEvent.insertEvent(f.table, row(i, 0)), null);
            w.flush(false);
            try (var c = connect();
                    var s = c.createStatement();
                    var rs = s.executeQuery("SELECT id,rev,body,bin_data FROM " + f.name + " ORDER BY id")) {
                for (int i = 1; i <= 1001; i++) {
                    assertTrue(rs.next());
                    assertEquals(i, rs.getInt(1));
                    assertEquals(0, rs.getInt(2));
                    assertEquals(body(i, 0), rs.getString(3));
                    assertArrayEquals(binary(i, 0), rs.getBytes(4));
                }
                assertFalse(rs.next());
            }
            report.put(
                    "reconnect",
                    Map.of("verifiedRows", 1001, "retries", w.statistics().retries()));
        }
    }
}
