package com.dm8.cdc.platform.service;

import static org.junit.jupiter.api.Assertions.*;

import com.dm8.cdc.platform.model.PlatformModels.DataSourceConfig;
import java.sql.*;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

/** Opt-in destructive test on disposable databases only. Generates bounded chunks and verifies ID resume. */
class JdbcBatchStressTest {
    @Test
    @EnabledIfEnvironmentVariable(named = "CDC_BATCH_STRESS_ROWS", matches = "10000|1000000|10000000")
    void bulkAndResume() throws Exception {
        long total = Long.parseLong(System.getenv("CDC_BATCH_STRESS_ROWS"));
        var src = ds("source", "CDC_BATCH_SOURCE_PORT");
        var dst = ds("target", "CDC_BATCH_TARGET_PORT");
        String ddl =
                "CREATE TABLE batch_stress (id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY, payload VARCHAR(128) NOT NULL) ENGINE=InnoDB";
        try (Connection a = connection(src);
                Connection b = connection(dst);
                Statement s = a.createStatement();
                Statement t = b.createStatement()) {
            s.execute("DROP TABLE IF EXISTS batch_stress");
            t.execute("DROP TABLE IF EXISTS batch_stress");
            s.execute(ddl);
            t.execute(ddl);
            s.execute("DROP TABLE IF EXISTS batch_stress_digits");
            s.execute("CREATE TABLE batch_stress_digits(d INT PRIMARY KEY) ENGINE=InnoDB");
            s.execute("INSERT INTO batch_stress_digits VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9)");
            // Generate 10k rows in SQL, without constructing large Java objects.
            try (PreparedStatement p = a.prepareStatement(
                    "INSERT INTO batch_stress(id,payload) SELECT n+?,REPEAT('x',64) FROM (SELECT a.d+10*b.d+100*c.d+1000*d.d AS n FROM batch_stress_digits a CROSS JOIN batch_stress_digits b CROSS JOIN batch_stress_digits c CROSS JOIN batch_stress_digits d) v")) {
                for (long base = 1; base <= total; base += 10000) {
                    p.setLong(1, base);
                    assertEquals(10000, p.executeUpdate());
                }
            }
            s.execute("DROP TABLE batch_stress_digits");
            var input = new JdbcBatchSyncService.Input(
                    "stress", "source", "target", "batch_stress", "batch_stress", "ID", null, 0, 1000, 0);
            var confirmed = new AtomicLong();
            long started = System.nanoTime();
            assertThrows(
                    InjectedStop.class,
                    () -> JdbcBatchSyncService.execute(input, src, dst, null, (count, mark) -> {
                        confirmed.set(Long.parseLong(mark));
                        if (count >= Math.min(total / 2, 10000)) throw new InjectedStop();
                    }));
            assertTrue(confirmed.get() > 0);
            try (ResultSet rows = t.executeQuery("SELECT COUNT(*) FROM batch_stress")) {
                assertTrue(rows.next());
                assertEquals(confirmed.get(), rows.getLong(1));
            }
            var done = JdbcBatchSyncService.execute(input, src, dst, Long.toString(confirmed.get()));
            assertEquals(Long.toString(total), done.watermark());
            assertEquals(total - confirmed.get(), done.rows());
            try (ResultSet rows = t.executeQuery(
                    "SELECT COUNT(*),MIN(id),MAX(id),SUM(id),SUM(CHAR_LENGTH(payload)) FROM batch_stress")) {
                assertTrue(rows.next());
                assertEquals(total, rows.getLong(1));
                assertEquals(1, rows.getLong(2));
                assertEquals(total, rows.getLong(3));
                assertEquals(total * (total + 1) / 2, rows.getLong(4));
                assertEquals(total * 64, rows.getLong(5));
            }
            double seconds = (System.nanoTime() - started) / 1_000_000_000.0;
            System.out.printf(
                    java.util.Locale.ROOT,
                    "JDBC_BATCH_STRESS rows=%d seconds=%.2f rowsPerSecond=%.2f confirmedBeforeStop=%d%n",
                    total,
                    seconds,
                    total / seconds,
                    confirmed.get());
        }
    }

    private static class InjectedStop extends RuntimeException {}

    private static DataSourceConfig ds(String id, String portEnv) {
        var d = new DataSourceConfig();
        d.id = id;
        d.name = id;
        d.type = "mysql";
        d.host = "127.0.0.1";
        d.port = Integer.parseInt(System.getenv(portEnv));
        d.databaseName = "batch_test";
        d.username = "root";
        d.password = System.getenv("CDC_BATCH_ROOT_PASSWORD");
        d.serverTimeZone = "UTC";
        return d;
    }

    private static Connection connection(DataSourceConfig ds) throws SQLException {
        return DriverManager.getConnection(DiagnosticService.buildJdbcUrl(ds), ds.username, ds.password);
    }
}
