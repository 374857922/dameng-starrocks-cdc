package com.dm8.cdc.platform.service;

import static org.junit.jupiter.api.Assertions.*;

import com.dm8.cdc.platform.model.PlatformModels.DataSourceConfig;
import java.sql.*;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

class JdbcBatchSyncServiceTest {
    private static JdbcBatchSyncService.Input input(String mode, String field, int interval, int size, int lookback) {
        return new JdbcBatchSyncService.Input(
                "test", "source", "target", "orders", "orders", mode, field, interval, size, lookback);
    }

    @Test
    void validatesModesAndBounds() {
        assertDoesNotThrow(() -> JdbcBatchSyncService.validate(input("FULL", null, 0, 1000, 0)));
        assertDoesNotThrow(() -> JdbcBatchSyncService.validate(input("ID", null, 5, 100, 0)));
        assertDoesNotThrow(() -> JdbcBatchSyncService.validate(input("TIME", "updated_at", 5, 100, 10)));
        assertThrows(
                IllegalArgumentException.class,
                () -> JdbcBatchSyncService.validate(input("TIME", "updated_at", 5, 100, 0)));
        assertThrows(
                IllegalArgumentException.class,
                () -> JdbcBatchSyncService.validate(input("TIME", "x;delete", 5, 100, 10)));
        assertThrows(
                IllegalArgumentException.class, () -> JdbcBatchSyncService.validate(input("FULL", null, 1441, 100, 0)));
        assertThrows(
                IllegalArgumentException.class, () -> JdbcBatchSyncService.validate(input("FULL", null, 5, 1001, 0)));
        assertThrows(
                IllegalArgumentException.class,
                () -> JdbcBatchSyncService.validate(input("TRUNCATE", null, 5, 100, 0)));
        assertThrows(IllegalArgumentException.class, () -> JdbcBatchSyncService.identifier("orders` WHERE 1=1"));
    }

    @Test
    void generatesParameterizedNonDestructiveUpsert() {
        assertEquals(
                "INSERT INTO `db`.`orders` (`id`,`name`) VALUES (?,?) ON DUPLICATE KEY UPDATE `name`=VALUES(`name`)",
                JdbcBatchSyncService.upsert(JdbcBatchSyncService.table("db", "orders"), List.of("id", "name"), "id"));
    }

    @Test
    void retryPolicyAndThrottleBounds() {
        assertTrue(JdbcBatchSyncService.transientRollback(new SQLException("deadlock", "40001", 1213)));
        assertTrue(JdbcBatchSyncService.transientRollback(new SQLException("deadlock", "40P01")));
        assertTrue(JdbcBatchSyncService.transientRollback(new SQLException("lock timeout", "HY000", 1205)));
        assertFalse(JdbcBatchSyncService.transientRollback(new SQLException("connection lost", "08006")));
        assertFalse(JdbcBatchSyncService.transientRollback(new SQLException("constraint", "23000")));
        assertEquals(30000, JdbcBatchSyncService.retryDelayMs(0));
        assertEquals(480000, JdbcBatchSyncService.retryDelayMs(4));
        var invalid = new JdbcBatchSyncService.Input(
                "test", "source", "target", "orders", "orders", "FULL", null, 0, 100, 0, null, null, null, false, null,
                false, 6, 0);
        assertThrows(IllegalArgumentException.class, () -> JdbcBatchSyncService.validate(invalid));
    }

    @Test
    void restrictedQueryParser() {
        var plan = JdbcBatchQuery.parse(
                "SELECT o.id,o.name FROM orders AS o INNER JOIN extra AS e ON o.id=e.id WHERE e.name = 'O''Brien' AND o.id>=10",
                "batch_test",
                "orders");
        assertTrue(plan.preservesKeys(List.of("id")));
        assertEquals(List.of("O'Brien", new java.math.BigDecimal("10")), plan.parameters());
        assertFalse(plan.sql().contains("O'Brien"));
        assertThrows(
                IllegalArgumentException.class,
                () -> JdbcBatchQuery.parse("SELECT * FROM orders; DELETE FROM orders", "batch_test", "orders"));
        assertThrows(
                IllegalArgumentException.class,
                () -> JdbcBatchQuery.parse("SELECT SLEEP(1) FROM orders", "batch_test", "orders"));
        assertThrows(
                IllegalArgumentException.class,
                () -> JdbcBatchQuery.parse("SELECT * FROM orders INTO OUTFILE 'x'", "batch_test", "orders"));
        assertThrows(
                IllegalArgumentException.class,
                () -> JdbcBatchQuery.parse("SELECT * FROM other.orders", "batch_test", "orders"));
        assertFalse(JdbcBatchQuery.parse("SELECT name FROM orders", "batch_test", "orders")
                .preservesKeys(List.of("id")));
    }

    @Test
    void compositeCursorAndCron() {
        var params = new java.util.ArrayList<Object>();
        assertEquals(
                "((`tenant` > ?) OR (`tenant` = ? AND `code` > ?))",
                JdbcBatchSyncService.after(List.of("tenant", "code"), List.of(7, "a"), params));
        assertEquals(List.of(7, 7, "a"), params);
        long now = java.time.Instant.parse("2026-12-08T08:01:42Z").toEpochMilli();
        assertEquals(
                java.time.Instant.parse("2026-12-08T08:05:00Z").toEpochMilli(),
                JdbcBatchSchedule.next("*/5 * * * *", now));
        assertThrows(IllegalArgumentException.class, () -> JdbcBatchSchedule.next("*/0 * * * *", now));
        assertThrows(IllegalArgumentException.class, () -> JdbcBatchSchedule.next("0 0 31 2 *", now));
        assertDoesNotThrow(() ->
                JdbcBatchSyncService.checkWarnings(new SQLWarning("'VALUES function' is deprecated", "HY000", 1287)));
        assertThrows(
                SQLException.class,
                () -> JdbcBatchSyncService.checkWarnings(new SQLWarning("Data truncated", "01000", 1265)));
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "CDC_BATCH_MYSQL_TEST", matches = "true")
    void compositeStringKeyAndMappedPostgres() throws Exception {
        DataSourceConfig source = ds(
                "source",
                Integer.parseInt(System.getenv("CDC_BATCH_SOURCE_PORT")),
                "root",
                System.getenv("CDC_BATCH_ROOT_PASSWORD"));
        DataSourceConfig target = ds(
                "target",
                Integer.parseInt(System.getenv("CDC_BATCH_TARGET_PORT")),
                "root",
                System.getenv("CDC_BATCH_ROOT_PASSWORD"));
        String ddl =
                "CREATE TABLE batch_composite (tenant INT NOT NULL, code VARCHAR(20) COLLATE utf8mb4_bin NOT NULL, payload VARCHAR(40) NOT NULL, updated_at DATETIME(6) NOT NULL, PRIMARY KEY(tenant,code)) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4";
        try (Connection a = connect(source);
                Connection b = connect(target);
                Statement s = a.createStatement();
                Statement t = b.createStatement()) {
            s.execute("DROP TABLE IF EXISTS batch_composite");
            t.execute("DROP TABLE IF EXISTS batch_composite");
            s.execute(ddl);
            t.execute(ddl);
            s.execute(
                    "INSERT INTO batch_composite VALUES(1,'a','first','2020-01-01'),(1,'b','second','2020-01-01'),(2,'a','third','2020-01-01')");
            var in = new JdbcBatchSyncService.Input(
                    "test", "source", "target", "batch_composite", "batch_composite", "TIME", "updated_at", 5, 1, 10);
            assertEquals(
                    3, JdbcBatchSyncService.execute(in, source, target, null).rows());
            t.execute("DROP TABLE IF EXISTS batch_auto");
            var auto = new JdbcBatchSyncService.Input(
                    "auto",
                    "source",
                    "target",
                    "batch_composite",
                    "batch_auto",
                    "FULL",
                    null,
                    0,
                    2,
                    0,
                    null,
                    java.util.Map.of("payload", "renamed"),
                    null,
                    true);
            assertEquals(
                    3, JdbcBatchSyncService.execute(auto, source, target, null).rows());
            t.execute("DELETE FROM batch_auto");
            s.execute("DROP TABLE IF EXISTS batch_filter");
            s.execute("CREATE TABLE batch_filter(tenant INT PRIMARY KEY) ENGINE=InnoDB");
            s.execute("INSERT INTO batch_filter VALUES (1)");
            var custom = new JdbcBatchSyncService.Input(
                    "custom",
                    "source",
                    "target",
                    "batch_composite",
                    "batch_auto",
                    "FULL",
                    null,
                    0,
                    1,
                    0,
                    null,
                    java.util.Map.of("payload", "renamed"),
                    null,
                    false,
                    "SELECT c.* FROM batch_composite AS c JOIN batch_filter AS f ON c.tenant=f.tenant WHERE c.code <> 'z'");
            assertEquals(
                    2,
                    JdbcBatchSyncService.execute(custom, source, target, null).rows());
            s.execute("DROP TABLE IF EXISTS batch_fanout");
            s.execute("CREATE TABLE batch_fanout(id INT PRIMARY KEY,tenant INT) ENGINE=InnoDB");
            s.execute("INSERT INTO batch_fanout VALUES (1,1),(2,1)");
            var fanout = new JdbcBatchSyncService.Input(
                    "custom",
                    "source",
                    "target",
                    "batch_composite",
                    "batch_auto",
                    "FULL",
                    null,
                    0,
                    1,
                    0,
                    null,
                    java.util.Map.of("payload", "renamed"),
                    null,
                    false,
                    "SELECT c.* FROM batch_composite AS c JOIN batch_fanout AS f ON c.tenant=f.tenant");
            assertThrows(
                    IllegalArgumentException.class, () -> JdbcBatchSyncService.execute(fanout, source, target, null));
            t.execute("DELETE FROM batch_auto");
            assertEquals(
                    3, JdbcBatchSyncService.execute(auto, source, target, null).rows());

            try (ResultSet result = t.executeQuery("SELECT COUNT(*) FROM batch_auto")) {
                assertTrue(result.next());
                assertEquals(3, result.getInt(1));
            }

            try (ResultSet result = t.executeQuery("SELECT COUNT(*) FROM batch_composite")) {
                assertTrue(result.next());
                assertEquals(3, result.getInt(1));
            }
            if (System.getenv("CDC_BATCH_POSTGRES_PORT") != null) {
                DataSourceConfig pg = ds(
                        "pg",
                        Integer.parseInt(System.getenv("CDC_BATCH_POSTGRES_PORT")),
                        "postgres",
                        System.getenv("CDC_BATCH_ROOT_PASSWORD"));
                pg.type = "postgres";
                s.execute("DROP TABLE IF EXISTS batch_pg");
                s.execute("CREATE TABLE batch_pg(id BIGINT PRIMARY KEY, label VARCHAR(20) NOT NULL) ENGINE=InnoDB");
                s.execute("INSERT INTO batch_pg VALUES(1,'first'),(2,'second')");
                try (Connection dest = connect(pg);
                        Statement p = dest.createStatement()) {
                    p.execute("DROP TABLE IF EXISTS public.batch_pg");
                    var cross = new JdbcBatchSyncService.Input(
                            "pg",
                            "source",
                            "pg",
                            "batch_pg",
                            "batch_pg",
                            "FULL",
                            null,
                            0,
                            2,
                            0,
                            "public",
                            java.util.Map.of("label", "renamed"),
                            null,
                            true);
                    assertEquals(
                            2,
                            JdbcBatchSyncService.execute(cross, source, pg, null)
                                    .rows());
                    s.execute("UPDATE batch_pg SET label='changed' WHERE id=1");
                    assertEquals(
                            2,
                            JdbcBatchSyncService.execute(cross, source, pg, null)
                                    .rows());
                    try (ResultSet result = p.executeQuery("SELECT renamed FROM public.batch_pg WHERE id=1")) {
                        assertTrue(result.next());
                        assertEquals("changed", result.getString(1));
                    }
                }
            }
        }
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "CDC_BATCH_MYSQL_TEST", matches = "true")
    void realMysqlWithoutBinlog() throws Exception {
        DataSourceConfig source = ds(
                "source",
                Integer.parseInt(System.getenv("CDC_BATCH_SOURCE_PORT")),
                "batch_reader",
                "batch-reader-secret");
        DataSourceConfig sourceAdmin =
                ds("source-admin", source.port, "root", System.getenv("CDC_BATCH_ROOT_PASSWORD"));
        DataSourceConfig target = ds(
                "target",
                Integer.parseInt(System.getenv("CDC_BATCH_TARGET_PORT")),
                "root",
                System.getenv("CDC_BATCH_ROOT_PASSWORD"));
        String ddl =
                "CREATE TABLE orders (id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY, name VARCHAR(40) NOT NULL, updated_at DATETIME(6) NOT NULL) ENGINE=InnoDB";
        try (Connection a = connect(sourceAdmin);
                Connection b = connect(target);
                Statement s = a.createStatement();
                Statement t = b.createStatement()) {
            try (ResultSet r = s.executeQuery("SELECT @@GLOBAL.log_bin")) {
                assertTrue(r.next());
                assertEquals(0, r.getInt(1));
            }
            s.execute("DROP TABLE IF EXISTS orders");
            t.execute("DROP TABLE IF EXISTS orders");
            s.execute(ddl);
            t.execute(ddl);
            s.execute("CREATE USER IF NOT EXISTS 'batch_reader'@'%' IDENTIFIED BY 'batch-reader-secret'");
            s.execute("GRANT SELECT ON batch_test.* TO 'batch_reader'@'%'");
            s.execute(
                    "INSERT INTO orders VALUES (1,'one','2020-01-01 00:00:00.123456'),(2,'two','2020-01-01 00:00:00.123456'),(3,'three','2020-01-01 00:00:01')");
            var id = input("ID", null, 5, 1, 0);
            var first = JdbcBatchSyncService.execute(id, source, target, null);
            assertEquals("3", first.watermark());
            assertEquals(3, first.rows());
            s.execute("INSERT INTO orders VALUES(4,'four','2020-01-01 00:00:02')");
            assertEquals(
                    1,
                    JdbcBatchSyncService.execute(id, source, target, first.watermark())
                            .rows());
            s.execute("UPDATE orders SET name='changed' WHERE id=1");
            assertEquals(
                    4,
                    JdbcBatchSyncService.execute(input("FULL", null, 5, 2, 0), source, target, null)
                            .rows());
            try (ResultSet r = t.executeQuery("SELECT name FROM orders WHERE id=1")) {
                assertTrue(r.next());
                assertEquals("changed", r.getString(1));
            }
            var time = input("TIME", "updated_at", 5, 1, 10);
            var ts = JdbcBatchSyncService.execute(time, source, target, null);
            assertEquals(4, ts.rows());
            assertNotNull(ts.watermark());
            s.execute("UPDATE orders SET name='recent',updated_at=UTC_TIMESTAMP(6)-INTERVAL 120 SECOND WHERE id=1");
            JdbcBatchSyncService.execute(time, source, target, ts.watermark());
            // Force a deterministic second window rather than relying on wall-clock microseconds.
            JdbcBatchSyncService.execute(time, source, target, "2020-01-01 00:00:00.000000");
            try (ResultSet r = t.executeQuery("SELECT name FROM orders WHERE id=1")) {
                assertTrue(r.next());
                assertEquals("recent", r.getString(1));
            }
            t.execute("CREATE UNIQUE INDEX extra_unique ON orders(name)");
            assertThrows(
                    IllegalArgumentException.class,
                    () -> JdbcBatchSyncService.execute(input("FULL", null, 5, 2, 0), source, target, null));
        }
    }

    private static Connection connect(DataSourceConfig d) throws SQLException {
        return DriverManager.getConnection(DiagnosticService.buildJdbcUrl(d), d.username, d.password);
    }

    private static DataSourceConfig ds(String id, int port, String user, String pass) {
        DataSourceConfig d = new DataSourceConfig();
        d.id = id;
        d.name = id;
        d.type = "mysql";
        d.host = "127.0.0.1";
        d.port = port;
        d.databaseName = "batch_test";
        d.username = user;
        d.password = pass;
        d.serverTimeZone = "UTC";
        return d;
    }
}
