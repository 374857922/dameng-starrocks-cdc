package com.dm8.cdc.sink.jdbc;

import static org.junit.jupiter.api.Assertions.*;

import com.dm8.cdc.platform.model.PlatformModels.DataSourceConfig;
import com.dm8.cdc.platform.model.PlatformModels.SyncTaskConfig;
import com.dm8.cdc.platform.service.DiagnosticService;
import com.dm8.cdc.platform.service.FlinkRecovery;
import com.dm8.cdc.platform.service.PipelineYamlBuilder;
import java.io.File;
import java.io.IOException;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.CleanupMode;
import org.junit.jupiter.api.io.TempDir;

/** Real, opt-in domestic source -> packaged Flink process -> database recovery acceptance gate. */
class DomesticCdcRecoveryIT {
    @TempDir(cleanup = CleanupMode.ON_SUCCESS)
    Path work;

    private static final Duration PHASE_TIMEOUT = Duration.ofMinutes(setting("CDC_E2E_PHASE_MINUTES", 3, 1, 180));

    private static int setting(String key, int def, int min, int max) {
        int value = Integer.parseInt(System.getenv().getOrDefault(key, String.valueOf(def)));
        if (value < min || value > max) throw new IllegalArgumentException(key + " outside bounds");
        return value;
    }

    private static final String LARGE = "数据同步-中文-".repeat(12000);

    record Digest(long count, String sha256) {}

    private static final boolean ORACLE_TYPES = "YES".equals(System.getenv("CDC_E2E_KINGBASE_ORACLE_TYPES"));

    private static final boolean STRESS = "YES".equals(System.getenv("CDC_KB_STRESS"));
    private static final Path METRICS = Path.of("target/kingbase-stress");

    private static void metric(String phase, long events, double seconds) throws Exception {
        if (!STRESS) return;
        Files.createDirectories(METRICS);
        String line = System.currentTimeMillis() + "," + phase + "," + events + "," + seconds + "\n";
        Files.writeString(
                METRICS.resolve("phases.csv"),
                line,
                java.nio.file.StandardOpenOption.CREATE,
                java.nio.file.StandardOpenOption.APPEND);
        System.out.print("KINGBASE_STRESS " + line);
    }

    private static double elapsed(long start) {
        return (System.nanoTime() - start) / 1e9;
    }

    @Test
    @Timeout(value = 320, unit = TimeUnit.MINUTES)
    void snapshotStreamingRollbackAndForcedProcessRecovery() throws Exception {
        assertEquals(
                "YES",
                System.getenv("CDC_E2E_ALLOW_DDL"),
                "Use only isolated databases and explicitly authorize fixture DDL");
        var source = config("SOURCE", List.of("dameng", "kingbase", "mysql", "postgres"));
        var target = config("TARGET", List.of("starrocks", "mysql", "postgres"));
        if (ORACLE_TYPES) {
            assertEquals("kingbase", source.type, "Oracle type fixtures require a Kingbase source");
            verifyKingbaseVariant(source);
        }
        String token = UUID.randomUUID().toString().replace("-", "").substring(0, 16);
        String sourceNamespace = identifier(required("SOURCE_NAMESPACE"));
        String targetNamespace = identifier(required("TARGET_NAMESPACE"));
        String sourceLeaf = source.type.equals("dameng")
                ? "DSP_E2E_" + token.toUpperCase(java.util.Locale.ROOT)
                : "dsp_e2e_" + token;
        String targetLeaf = "dsp_e2e_dst_" + token;
        String id = source.type.equals("dameng") ? "ID" : "id";
        String body = source.type.equals("dameng") ? "BODY" : "body";
        String amount = source.type.equals("dameng") ? "AMOUNT" : "amount";
        var src = new Endpoint(source, sourceNamespace, sourceLeaf, id, body, amount);
        var dst = new Endpoint(target, targetNamespace, targetLeaf, id, body, amount);
        Path yaml = work.resolve("pipeline.yaml");
        Path checkpoints = work.resolve("checkpoints");
        Path firstLog = work.resolve("first.log"), secondLog = work.resolve("recovered.log");
        int bulkRows = setting("CDC_E2E_BULK_ROWS", 0, 0, 10000000);
        int burst = Math.min(bulkRows / 10, 100000);
        Process process = null;
        if (STRESS) assertEquals("kingbase", source.type);
        metric("seed", bulkRows, 0);
        try (src;
                dst) {
            src.create();
            dst.create();
            // Use a unique task id for the Kingbase logical replication slot.
            var task = new SyncTaskConfig();
            task.id = token;
            task.name = "DataSyncPilot acceptance " + token;
            task.tables = List.of(
                    ("postgres".equals(source.type) ? source.databaseName + "." : "") + src.namespace + "." + src.leaf);
            task.targetDatabase = dst.namespace;
            task.customMappings = Map.of(task.tables.get(0), dst.namespace + "." + dst.leaf);
            task.lowerCaseTableName = false;
            task.tablePrimaryKeys = Map.of(task.tables.get(0), List.of(id));
            task.autoCreateTable = false;
            task.flushIntervalMs = 1000L;
            task.sinkBatchSize = bulkRows > 0 ? 1000 : 10;
            task.parallelism = 1;
            System.out.println("E2E fixture token=" + token + "; source=" + src.namespace + "." + src.leaf + "; target="
                    + dst.namespace + "." + dst.leaf + "; diagnostics=" + work);
            if ("kingbase".equals(source.type)) System.out.println("Test-only replication slot: dbz_kb_" + token);

            try {
                writePrivate(yaml, PipelineYamlBuilder.buildYaml(source, target, task, false));
                src.insert(1, LARGE, "12.3400");
                src.insert(2, "will delete while offline", "1.0000");
                src.insert(3, null, null);
                long loadStart = System.nanoTime();
                if (STRESS) src.bulkSeedKingbase(1000, bulkRows);
                else src.bulkInsert(1000, bulkRows, 0);
                metric("seed_done", bulkRows, elapsed(loadStart));
                System.out.println(
                        "Bulk source seed rows=" + bulkRows + " seconds=" + (System.nanoTime() - loadStart) / 1e9);
                long snapshotStart = System.nanoTime();
                metric("snapshot", bulkRows, 0);
                process = launch(yaml, checkpoints, firstLog);
                awaitParity(process, src, dst, "initial snapshot");
                System.out.println("Initial snapshot verified rows=" + (bulkRows + 3L) + " seconds="
                        + (System.nanoTime() - snapshotStart) / 1e9);
                metric("snapshot_verified", bulkRows + 3L, elapsed(snapshotStart));
                long streamStart = System.nanoTime();
                metric("streaming", 0, 0);
                src.bulkChurn(1000, burst);
                src.bulkInsert(1000L + bulkRows, burst, 1);
                src.update(1, "committed update 中文", "5.4321");
                src.insert(4, LARGE + "new", "-0.0010");
                src.rollbackInsert(99);
                if (ORACLE_TYPES) src.insertGeneratedIdentity();
                awaitParity(process, src, dst, "streaming CRUD and rollback");
                metric("streaming_verified", 2L * burst + 2, elapsed(streamStart));
                if (STRESS) sustainedUpdates(process, src, dst, bulkRows);
                int idleSeconds = setting("CDC_E2E_IDLE_BEFORE_CRASH_SECONDS", 0, 0, 120);
                for (int i = 0; i < idleSeconds; i++) {
                    requireAlive(process, "idle before crash");
                    Thread.sleep(1000);
                }
                long committedObservedAt = System.currentTimeMillis();
                var checkpoint = awaitCheckpoint(process, checkpoints, committedObservedAt, null);
                metric("offline", 0, 0);
                stop(process);
                process = null;
                // A final checkpoint may have completed between observation and process death.
                checkpoint = FlinkRecovery.newestComplete(checkpoints).orElseThrow();
                assertTrue(checkpoint.completedAt() >= committedObservedAt);
                System.out.println("Killed first JVM after checkpoint #" + checkpoint.id());

                src.delete(2); // fresh snapshot alone must not hide an offline delete in a pre-existing target
                src.update(1, LARGE + "offline", "999.0001");
                src.insert(5, "offline insert", null);
                src.rollbackInsert(98);
                src.bulkInsert(1000L + bulkRows + burst, burst, 2);
                if (burst > 0) src.bulkChurn(1000L + burst, burst);
                assertFalse(src.digest().equals(dst.digest()), "Offline changes must not have reached stopped target");
                long restartAt = System.currentTimeMillis();
                metric("recovering", 2L * burst + 3, 0);
                process = launch(yaml, checkpoints, secondLog);
                awaitParity(process, src, dst, "restore including offline delete/update/insert");
                assertTrue(
                        logContains(secondLog, "Resuming from retained checkpoint #" + checkpoint.id()),
                        "Restart did not select the retained checkpoint; inspect " + secondLog);
                metric("recovery_verified", 2L * burst + 3, (System.currentTimeMillis() - restartAt) / 1000.0);
                src.update(5, "after restart", "7.0000");
                awaitParity(process, src, dst, "post-recovery streaming");
                var recovered = awaitCheckpoint(
                        process, checkpoints, restartAt, checkpoint.directory().getParent());
                System.out.println("New job completed checkpoint #" + recovered.id());
                assertEquals(src.digest(), dst.digest(), "Final source/target parity failed");
                if (STRESS) {
                    metric("final_verified", src.count(), 0);
                    // Give the observer multiple samples of the live recovered slot and JVMs.
                    for (int i = 0; i < 6; i++) {
                        requireAlive(process, "final observation");
                        Thread.sleep(5000);
                    }
                    metric("done", src.count(), 0);
                }
            } finally {
                try {
                    if (process != null) stop(process);
                } finally {
                    Files.deleteIfExists(yaml);
                    if (STRESS) collectWindowMetrics(firstLog, secondLog);
                }
            }
        }
    }

    private static void verifyKingbaseVariant(DataSourceConfig source) throws SQLException {
        String expected = required("KINGBASE_EXPECT_VERSION");
        try (var connection = DriverManager.getConnection(
                        DiagnosticService.buildJdbcUrl(source), source.username, source.password);
                var statement = connection.createStatement()) {
            try (var rows = statement.executeQuery("SELECT version()")) {
                assertTrue(rows.next());
                String actual = rows.getString(1);
                assertTrue(actual.startsWith("KingbaseES " + expected + " "), "Unexpected server build: " + actual);
            }
            try (var rows = statement.executeQuery("SHOW database_mode")) {
                assertTrue(rows.next());
                assertEquals("oracle", rows.getString(1).toLowerCase(java.util.Locale.ROOT));
            }
        }
    }

    private static void collectWindowMetrics(Path... logs) throws IOException {
        Files.createDirectories(METRICS);
        Path output = METRICS.resolve("window.log");
        try (var writer = Files.newBufferedWriter(output)) {
            for (Path log : logs)
                if (Files.isRegularFile(log)) {
                    writer.write(log.getFileName().toString());
                    writer.newLine();
                    try (var lines = Files.lines(log)) {
                        for (var iter = lines.iterator(); iter.hasNext(); ) {
                            String line = iter.next();
                            if (line.startsWith("KINGBASE_WINDOW ") || line.startsWith("Kingbase window config ")) {
                                writer.write(line);
                                writer.newLine();
                            }
                        }
                    }
                }
        }
    }

    private static void sustainedUpdates(Process process, Endpoint src, Endpoint dst, int rows) throws Exception {
        int seconds = setting("CDC_KB_SOAK_SECONDS", 300, 60, 1800);
        int batch = setting("CDC_KB_SOAK_BATCH", 500, 100, 20000);
        int rate = setting("CDC_KB_SOAK_RATE", 2000, 100, 10000);
        assertTrue(batch <= rate, "Batch must fit one second of rate budget");
        assertTrue(rows > 300000 + batch);
        // No fresh snapshot can hide an incorrect update. Use untouched keys beyond the churn ranges.
        long first = 301000;
        int range = Math.min(rows - 300000, 500000) / batch;
        long auditBase = 1000L + rows + 2L * Math.min(rows / 10, 100000) + 1000;
        src.insert(6, "soak-marker-0", "0.0000");
        long start = System.nanoTime(), committed = 0;
        int revision = 0;
        metric("soak", 0, 0);
        do {
            requireAlive(process, "sustained incremental writes");
            assertTrue(
                    Files.getFileStore(Path.of(".").toAbsolutePath()).getUsableSpace() >= 4L * 1024 * 1024 * 1024,
                    "Runner disk reserve below 4 GiB; stop load instead of filling WAL disk");
            revision++;
            src.updateSoakBatch(first + (long) ((revision - 1) % range) * batch, batch, revision, auditBase + revision);
            committed += batch + 2L;
            metric("soak_commit", committed, elapsed(start));
            long targetNanos = start + (long) (committed * 1_000_000_000.0 / rate);
            long remaining = targetNanos - System.nanoTime();
            if (remaining > 0) TimeUnit.NANOSECONDS.sleep(remaining);
        } while (elapsed(start) < seconds);
        double producerSeconds = elapsed(start);
        metric("soak_drain", committed, producerSeconds);
        long deadline = System.nanoTime() + PHASE_TIMEOUT.toNanos();
        String marker = "soak-marker-" + revision;
        while (!marker.equals(dst.bodyAt(6))) {
            requireAlive(process, "sustained incremental drain");
            assertTrue(System.nanoTime() < deadline, "Sustained update marker did not reach target");
            Thread.sleep(500);
        }
        metric("soak_visible", committed, elapsed(start));
        awaitParity(process, src, dst, "sustained updates full digest");
        assertEquals(
                revision,
                dst.keys(auditBase + 1, auditBase + revision + 1).size(),
                "Missing committed transaction audit keys");
        metric("soak_verified", committed, elapsed(start));
    }

    private static DataSourceConfig config(String prefix, List<String> allowed) {
        var ds = new DataSourceConfig();
        ds.type = required(prefix + "_TYPE");
        if (!allowed.contains(ds.type)) throw new IllegalArgumentException("Unsupported " + prefix + " dialect");
        if ("SOURCE".equals(prefix) && List.of("dameng", "kingbase").contains(ds.type)) ds.captureEngine = "debezium";
        ds.host = required(prefix + "_HOST");
        ds.port = Integer.parseInt(required(prefix + "_PORT"));
        ds.databaseName = required(prefix + "_DATABASE");
        ds.username = required(prefix + "_USER");
        ds.password = required(prefix + "_PASSWORD");
        ds.serverTimeZone = System.getenv().getOrDefault("CDC_E2E_" + prefix + "_TIME_ZONE", "Asia/Shanghai");
        if ("starrocks".equals(ds.type)) ds.loadUrl = required(prefix + "_LOAD_URL");
        DiagnosticService.validateDataSourceConfig(ds);
        return ds;
    }

    private static String required(String suffix) {
        String name = "CDC_E2E_" + suffix;
        String value = System.getenv(name);
        if (value == null || value.isBlank()) throw new IllegalStateException("Missing " + name);
        return value;
    }

    private static String identifier(String name) {
        if (!name.matches("[A-Za-z_][A-Za-z0-9_]{0,63}"))
            throw new IllegalArgumentException("Use a simple dedicated namespace");
        return name;
    }

    private static void writePrivate(Path file, String content) throws Exception {
        if (Files.getFileStore(file.getParent()).supportsFileAttributeView("posix")) {
            Files.createFile(file, PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------")));
        } else {
            Files.createFile(file);
        }
        Files.writeString(file, content);
    }

    private static Process launch(Path yaml, Path checkpoints, Path log) throws Exception {
        Path root = Path.of("").toAbsolutePath();
        Path libs = root.resolve("target/runtime-libs");
        Path jar = root.resolve("target/flink-cdc-pipeline-connector-dameng-3.7.0-SNAPSHOT.jar");
        Path runtime = libs.resolve("flink-cdc-runtime-3.7.0-2.2.jar");
        assertTrue(Files.isRegularFile(jar) && Files.isRegularFile(runtime), "Run the packaged verify lifecycle");
        String javaExecutable = Path.of(
                        System.getProperty("java.home"),
                        "bin",
                        System.getProperty("os.name")
                                        .toLowerCase(java.util.Locale.ROOT)
                                        .contains("win")
                                ? "java.exe"
                                : "java")
                .toString();
        String cp = String.join(
                File.pathSeparator,
                jar.toString(),
                libs.resolve("flink-cdc-flink2-compat-3.7.0-2.2.jar").toString(),
                runtime.toString(),
                libs.resolve("*").toString());
        writePrivate(log, "");
        var builder = new ProcessBuilder(
                javaExecutable,
                "-Xmx2g",
                "-Dfile.encoding=UTF-8",
                "-cp",
                cp,
                "com.dm8.cdc.app.DamengToStarRocksApp",
                "--yaml",
                yaml.toString(),
                "--checkpoint-dir",
                checkpoints.toString());
        builder.directory(root.toFile()).redirectErrorStream(true).redirectOutput(log.toFile());
        // Do not pass the test credential environment to capture children; the private YAML contains the required
        // credentials.
        builder.environment().keySet().removeIf(key -> key.startsWith("CDC_E2E_"));
        return builder.start();
    }

    private static void stop(Process process) throws Exception {
        var children = process.descendants().toList();
        process.destroyForcibly();
        for (var child : children) if (child.isAlive()) child.destroyForcibly();
        assertTrue(process.waitFor(30, TimeUnit.SECONDS), "Flink JVM did not stop");
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        for (var child : children) {
            while (child.isAlive() && System.nanoTime() < deadline) Thread.sleep(100);
            assertFalse(child.isAlive(), "Capture child did not stop: " + child.pid());
        }
    }

    private static void requireAlive(Process process, String phase) {
        assertTrue(process.isAlive(), "Flink exited during " + phase + "; inspect the private process log");
    }

    private static void awaitParity(Process process, Endpoint src, Endpoint dst, String phase) throws Exception {
        Digest expected = src.digest();
        long deadline = System.nanoTime() + PHASE_TIMEOUT.toNanos();
        long observed = -1;
        while (System.nanoTime() < deadline) {
            requireAlive(process, phase);
            observed = dst.count();
            if (observed == expected.count() && expected.equals(dst.digest())) return;
            Thread.sleep(2000);
        }
        // Do not dump row images (including large CLOB values) into the test report.
        // The fixture is synthetic. Report only primary key presence, never row payloads.
        var sentinels = new ArrayList<String>();
        for (long key : new long[] {1, 2, 3, 4, 5, 6, 98, 99}) {
            boolean a = src.hasKey(key), b = dst.hasKey(key);
            if (a != b) sentinels.add(key + ":source=" + a + ",target=" + b);
        }
        var missing = new ArrayList<Long>();
        var extra = new ArrayList<Long>();
        long max = Math.max(src.maxKey(), dst.maxKey());
        assertTrue(max <= 12000000L, "Fixture key outside bounded range");
        for (long start = 0; start <= max && missing.size() + extra.size() < 20; start += 8192) {
            var a = src.keys(start, start + 8192);
            var b = dst.keys(start, start + 8192);
            for (long key : a) if (!b.contains(key) && missing.size() < 20) missing.add(key);
            for (long key : b) if (!a.contains(key) && extra.size() < 20) extra.add(key);
        }
        fail(phase + ": expected rows=" + expected.count() + ", observed rows=" + observed
                + "; sentinel mismatches=" + sentinels + "; missing target keys=" + missing + "; extra target keys="
                + extra
                + "; digest may differ");
    }

    private static FlinkRecovery.RetainedCheckpoint awaitCheckpoint(
            Process process, Path root, long after, Path previousJob) throws Exception {
        long deadline = System.nanoTime() + PHASE_TIMEOUT.toNanos();
        while (System.nanoTime() < deadline) {
            requireAlive(process, "checkpoint");
            var newest = FlinkRecovery.newestComplete(root);
            if (newest.isPresent()) {
                var checkpoint = newest.get();
                if (checkpoint.completedAt() >= after
                        && !checkpoint.directory().getParent().equals(previousJob)) return checkpoint;
            }
            Thread.sleep(1000);
        }
        throw new AssertionError("No fresh completed checkpoint; inspect " + root);
    }

    private static boolean logContains(Path file, String value) throws Exception {
        try (var lines = Files.lines(file)) {
            return lines.anyMatch(line -> line.contains(value));
        }
    }

    static final class Endpoint implements AutoCloseable {
        final DataSourceConfig config;
        final JdbcDialect dialect;
        final String namespace, leaf, table, id, body, amount;
        boolean owned;

        Endpoint(DataSourceConfig config, String namespace, String leaf, String id, String body, String amount) {
            this.config = config;
            this.namespace = namespace;
            this.leaf = leaf;
            dialect = JdbcDialect.of(config.type.equals("starrocks") ? "mysql" : config.type);
            table = q(namespace) + "." + q(leaf);
            this.id = q(id);
            this.body = q(body);
            this.amount = q(amount);
        }

        String q(String name) {
            return dialect.quoteIdentifier(name);
        }

        Connection open() throws SQLException {
            return DriverManager.getConnection(
                    DiagnosticService.buildJdbcUrl(config), config.username, config.password);
        }

        void create() throws SQLException {
            String text =
                    switch (config.type) {
                        case "dameng" -> "CLOB";
                        case "mysql" -> "LONGTEXT";
                        case "starrocks" -> "VARCHAR(1048576)";
                        case "kingbase" -> ORACLE_TYPES ? "CLOB" : "TEXT";
                        default -> "TEXT";
                    };
            boolean oracle = ORACLE_TYPES && "kingbase".equals(config.type);
            String keyType =
                    oracle ? " BIGINT GENERATED ALWAYS AS IDENTITY (START WITH 42) NOT NULL" : " BIGINT NOT NULL";
            String numericType = oracle ? " NUMBER(18,4)" : " DECIMAL(18,4)";
            String columns = id + keyType + ", " + body + " " + text + ", " + amount + numericType;
            String sql = "CREATE TABLE " + table + " (" + columns;
            if ("starrocks".equals(config.type)) {
                sql += ") PRIMARY KEY (" + id + ") DISTRIBUTED BY HASH(" + id
                        + ") BUCKETS 4 PROPERTIES (\"replication_num\"=\"1\")";
            } else {
                sql += ", PRIMARY KEY (" + id + "))";
                if ("mysql".equals(config.type)) sql += " ENGINE=InnoDB DEFAULT CHARSET=utf8mb4";
            }
            try (var conn = open();
                    var st = conn.createStatement()) {
                st.execute(sql);
                owned = true;
                if (List.of("postgres", "kingbase").contains(config.type))
                    st.execute("ALTER TABLE " + table + " REPLICA IDENTITY FULL");
            }
        }

        void insert(long key, String value, String number) throws SQLException {
            try (var conn = open()) {
                insert(conn, key, value, number);
            }
        }

        private void insert(Connection conn, long key, String value, String number) throws SQLException {
            String override = ORACLE_TYPES && "kingbase".equals(config.type) ? " OVERRIDING SYSTEM VALUE" : "";
            try (var ps = conn.prepareStatement("INSERT INTO " + table + " (" + id + "," + body + "," + amount + ")"
                    + override + " VALUES (?,?,?)")) {
                ps.setLong(1, key);
                ps.setString(2, value);
                ps.setBigDecimal(3, number == null ? null : new BigDecimal(number));
                assertEquals(1, ps.executeUpdate());
            }
        }

        void insertGeneratedIdentity() throws SQLException {
            try (var connection = open();
                    var insert = connection.prepareStatement(
                            "INSERT INTO " + table + " (" + body + "," + amount + ") VALUES (?,?)")) {
                insert.setString(1, "generated identity");
                insert.setBigDecimal(2, new BigDecimal("123.4567"));
                assertEquals(1, insert.executeUpdate());
            }
            assertTrue(hasKey(42L), "Generated identity must keep the source-assigned key");
        }

        void update(long key, String value, String number) throws SQLException {
            try (var conn = open();
                    var ps = conn.prepareStatement(
                            "UPDATE " + table + " SET " + body + "=?," + amount + "=? WHERE " + id + "=?")) {
                ps.setString(1, value);
                ps.setBigDecimal(2, number == null ? null : new BigDecimal(number));
                ps.setLong(3, key);
                assertEquals(1, ps.executeUpdate());
            }
        }

        void rollbackInsert(long key) throws SQLException {
            try (var conn = open()) {
                conn.setAutoCommit(false);
                try {
                    insert(conn, key, "never committed", "1");
                } finally {
                    conn.rollback();
                }
            }
        }

        void delete(long key) throws SQLException {
            try (var conn = open();
                    var ps = conn.prepareStatement("DELETE FROM " + table + " WHERE " + id + "=?")) {
                ps.setLong(1, key);
                assertEquals(1, ps.executeUpdate());
            }
        }

        void bulkSeedKingbase(long first, int count) throws SQLException {
            // Server-side generation avoids ten million round trips through the JDBC driver.
            // Identical deterministic fields to bulkInsert, bounded 50k-row transactions.
            try (var c = open();
                    var ps = c.prepareStatement("INSERT INTO " + table + " (" + id + "," + body + "," + amount
                            + ") SELECT k, 'bulk-' || k || '-0-' || repeat('中文abc',20), CAST(k AS DECIMAL(18,4))/10000"
                            + " FROM generate_series(CAST(? AS BIGINT),CAST(? AS BIGINT)) AS g(k)")) {
                c.setAutoCommit(false);
                for (long start = first; start < first + count; start += 50000) {
                    long end = Math.min(start + 49999, first + count - 1);
                    ps.setLong(1, start);
                    ps.setLong(2, end);
                    assertEquals(end - start + 1, ps.executeUpdate());
                    c.commit();
                }
            }
        }

        void updateSoakBatch(long first, int batch, int revision, long auditKey) throws SQLException {
            try (var c = open();
                    var ps = c.prepareStatement("UPDATE " + table + " SET " + body + "=? || CAST(" + id
                            + " AS VARCHAR(32)) WHERE " + id + ">=? AND " + id + "<?");
                    var marker = c.prepareStatement("UPDATE " + table + " SET " + body + "=? WHERE " + id + "=6")) {
                c.setAutoCommit(false);
                ps.setString(1, "soak-" + revision + "-");
                ps.setLong(2, first);
                ps.setLong(3, first + batch);
                assertEquals(batch, ps.executeUpdate());
                marker.setString(1, "soak-marker-" + revision);
                assertEquals(1, marker.executeUpdate());
                insert(c, auditKey, "soak-audit-" + revision, "1.0000");
                c.commit();
            }
        }

        String bodyAt(long key) throws SQLException {
            try (var c = open();
                    var ps = c.prepareStatement("SELECT " + body + " FROM " + table + " WHERE " + id + "=?")) {
                ps.setQueryTimeout(30);
                ps.setLong(1, key);
                try (var rs = ps.executeQuery()) {
                    return rs.next() ? rs.getString(1) : null;
                }
            }
        }

        void bulkInsert(long first, int count, int revision) throws SQLException {
            if (count == 0) return;
            try (var c = open();
                    var ps = c.prepareStatement(
                            "INSERT INTO " + table + " (" + id + "," + body + "," + amount + ") VALUES (?,?,?)")) {
                c.setAutoCommit(false);
                try {
                    for (int n = 0; n < count; n++) {
                        long key = first + n;
                        ps.setLong(1, key);
                        ps.setString(2, "bulk-" + key + "-" + revision + "-" + "中文abc".repeat(20));
                        ps.setBigDecimal(3, BigDecimal.valueOf(key, 4));
                        ps.addBatch();
                        if ((n + 1) % 1000 == 0) {
                            ps.executeBatch();
                            c.commit();
                        }
                    }
                    if (count % 1000 != 0) {
                        ps.executeBatch();
                        c.commit();
                    }
                } catch (SQLException e) {
                    c.rollback();
                    throw e;
                }
            }
        }

        void bulkChurn(long first, int count) throws SQLException {
            if (count == 0) return;
            try (var c = open();
                    var upd = c.prepareStatement("UPDATE " + table + " SET " + body + "=? WHERE " + id + "=?");
                    var del = c.prepareStatement("DELETE FROM " + table + " WHERE " + id + "=?")) {
                c.setAutoCommit(false);
                try {
                    for (int n = 0; n < count; n++) {
                        long key = first + n;
                        if (n % 2 == 0) {
                            upd.setString(1, "bulk updated " + key);
                            upd.setLong(2, key);
                            upd.addBatch();
                        } else {
                            del.setLong(1, key);
                            del.addBatch();
                        }
                        if ((n + 1) % 1000 == 0) {
                            upd.executeBatch();
                            del.executeBatch();
                            c.commit();
                        }
                    }
                    if (count % 1000 != 0) {
                        upd.executeBatch();
                        del.executeBatch();
                        c.commit();
                    }
                } catch (SQLException e) {
                    c.rollback();
                    throw e;
                }
            }
        }

        boolean hasKey(long key) throws SQLException {
            return keys(key, key + 1).contains(key);
        }

        long maxKey() throws SQLException {
            try (var c = open();
                    var st = c.createStatement()) {
                st.setQueryTimeout(30);
                try (var rs = st.executeQuery("SELECT MAX(" + id + ") FROM " + table)) {
                    assertTrue(rs.next());
                    return rs.getLong(1);
                }
            }
        }

        java.util.Set<Long> keys(long first, long end) throws SQLException {
            var result = new java.util.TreeSet<Long>();
            try (var c = open();
                    var ps = c.prepareStatement(
                            "SELECT " + id + " FROM " + table + " WHERE " + id + ">=? AND " + id + "<?")) {
                ps.setQueryTimeout(30);
                ps.setLong(1, first);
                ps.setLong(2, end);
                try (var rs = ps.executeQuery()) {
                    while (rs.next()) result.add(rs.getLong(1));
                }
            }
            return result;
        }

        long count() throws SQLException {
            try (var c = open();
                    var st = c.createStatement()) {
                st.setQueryTimeout(120);
                try (var rs = st.executeQuery("SELECT COUNT(*) FROM " + table)) {
                    assertTrue(rs.next());
                    return rs.getLong(1);
                }
            }
        }

        Digest digest() throws Exception {
            var digest = java.security.MessageDigest.getInstance("SHA-256");
            long total = 0, last = Long.MIN_VALUE;
            try (var c = open();
                    var st = c.createStatement()) {
                st.setQueryTimeout(120);
                long min, max, expected;
                try (var rs = st.executeQuery("SELECT COUNT(*),MIN(" + id + "),MAX(" + id + ") FROM " + table)) {
                    assertTrue(rs.next());
                    expected = rs.getLong(1);
                    min = rs.getLong(2);
                    max = rs.getLong(3);
                }
                if (expected == 0) return new Digest(0, java.util.HexFormat.of().formatHex(digest.digest()));
                if (min < 0 || max > 12000000L) throw new AssertionError("Fixture key outside bounded range");
                // Fixed ranges bound each result set, even on drivers with client-side buffering.
                try (var ps = c.prepareStatement("SELECT " + id + "," + body + "," + amount + " FROM " + table
                        + " WHERE " + id + ">=? AND " + id + "<? ORDER BY " + id)) {
                    ps.setQueryTimeout(120);
                    int range = STRESS ? 8192 : 2048;
                    for (long start = min; start <= max; start += range) {
                        ps.setLong(1, start);
                        ps.setLong(2, start + range);
                        try (var rs = ps.executeQuery()) {
                            while (rs.next()) {
                                long key = rs.getLong(1);
                                assertTrue(key > last, "Duplicate or unordered fixture key");
                                last = key;
                                hashField(digest, Long.toString(key));
                                hashField(digest, rs.getString(2));
                                var value = rs.getBigDecimal(3);
                                hashField(
                                        digest,
                                        value == null
                                                ? null
                                                : value.stripTrailingZeros().toPlainString());
                                total++;
                            }
                        }
                    }
                }
                // Target may still be changing while sampled. A different count cannot falsely pass parity.
                if (total != expected) return new Digest(-1, "unstable");
            }
            return new Digest(total, java.util.HexFormat.of().formatHex(digest.digest()));
        }

        private static void hashField(java.security.MessageDigest digest, String value) {
            if (value == null) {
                digest.update((byte) 0);
                return;
            }
            digest.update((byte) 1);
            byte[] bytes = value.getBytes(java.nio.charset.StandardCharsets.UTF_8);
            digest.update(java.nio.ByteBuffer.allocate(4).putInt(bytes.length).array());
            digest.update(bytes);
        }

        @Override
        public void close() throws SQLException {
            if (!owned) return;
            try (var conn = open();
                    var st = conn.createStatement()) {
                st.execute("DROP TABLE " + table);
            }
        }
    }
}
