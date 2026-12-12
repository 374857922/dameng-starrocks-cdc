package com.dm8.cdc.platform.service;

import static org.junit.jupiter.api.Assertions.*;

import com.dm8.cdc.platform.model.PlatformModels.DataSourceConfig;
import com.dm8.cdc.platform.model.PlatformModels.SyncTaskConfig;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

class StarRocksLoadOpsServiceTest {

    private static DataSourceConfig starRocksSink() {
        DataSourceConfig ds = new DataSourceConfig();
        ds.id = "ds-sr";
        ds.type = "starrocks";
        ds.host = "10.0.0.2";
        ds.port = 9030;
        ds.databaseName = "ods_gov";
        ds.username = "root";
        ds.password = "secret";
        return ds;
    }

    private static SyncTaskConfig task() {
        SyncTaskConfig t = new SyncTaskConfig();
        t.id = "task-dm8-sr-001";
        t.targetDatabase = "ods_gov";
        return t;
    }

    private static Connection mockConnection(List<String> executedSql, List<String[]> rows) {
        String[] headers = {"Label", "State", "Progress", "Type", "ErrorMsg", "CreateTime", "LoadFinishTime"};
        ResultSetMetaData meta = (ResultSetMetaData) Proxy.newProxyInstance(
                ResultSetMetaData.class.getClassLoader(),
                new Class<?>[] {ResultSetMetaData.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "getColumnCount" -> headers.length;
                    case "getColumnLabel" -> headers[((Integer) args[0]) - 1];
                    default -> null;
                });
        int[] index = {-1};
        ResultSet rs = (ResultSet) Proxy.newProxyInstance(
                ResultSet.class.getClassLoader(),
                new Class<?>[] {ResultSet.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "getMetaData" -> meta;
                    case "next" -> ++index[0] < rows.size();
                    case "getString" -> rows.get(index[0])[((Integer) args[0]) - 1];
                    case "close" -> null;
                    default -> null;
                });
        Statement stmt = (Statement) Proxy.newProxyInstance(
                Statement.class.getClassLoader(),
                new Class<?>[] {Statement.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "executeQuery" -> {
                        executedSql.add((String) args[0]);
                        yield rs;
                    }
                    case "execute" -> {
                        executedSql.add((String) args[0]);
                        yield true;
                    }
                    case "setQueryTimeout", "setMaxRows", "close" -> null;
                    default -> null;
                });
        return (Connection) Proxy.newProxyInstance(
                Connection.class.getClassLoader(),
                new Class<?>[] {Connection.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "createStatement" -> stmt;
                    case "close" -> null;
                    default -> null;
                });
    }

    @Test
    void inspectsLoadReceiptsAndFlagsStaleEpochs() throws Exception {
        SyncTaskConfig t = task();
        String oldLabel = StarRocksFencing.labelPrefix(t.id, 2L, "aaaaaaaa") + "_10";
        String curLabel = StarRocksFencing.labelPrefix(t.id, 3L, "bbbbbbbb") + "_1";
        List<String> executed = new ArrayList<>();
        List<String[]> rows = List.of(
                new String[] {oldLabel, "LOADING", "50%", "STREAM_LOAD", "", "2026-12-12 10:00:00", ""}, new String[] {
                    curLabel, "FINISHED", "100%", "STREAM_LOAD", "", "2026-12-12 10:05:00", "2026-12-12 10:05:02"
                });

        StarRocksLoadOpsService svc = new StarRocksLoadOpsService(sink -> mockConnection(executed, rows));
        var res = svc.inspect(starRocksSink(), t, null, 3L);

        assertEquals("ods_gov", res.database());
        assertEquals(1, executed.size());
        assertTrue(executed.get(0).startsWith("SHOW LOAD FROM `ods_gov` WHERE LABEL LIKE 'dsp_"));
        assertEquals(2, res.receipts().size());
        assertEquals(2L, res.receipts().get(0).epoch());
        assertTrue(res.receipts().get(0).stale());
        assertEquals(3L, res.receipts().get(1).epoch());
        assertFalse(res.receipts().get(1).stale());
    }

    @Test
    void cancelsStaleEpochOnlyWithExplicitConfirmation() throws Exception {
        List<String> executed = new ArrayList<>();
        StarRocksLoadOpsService svc = new StarRocksLoadOpsService(sink -> mockConnection(executed, List.of()));
        SyncTaskConfig t = task();

        assertThrows(IllegalArgumentException.class, () -> svc.cancelStaleEpoch(starRocksSink(), t, 2L, false));
        assertThrows(IllegalArgumentException.class, () -> svc.cancelStaleEpoch(starRocksSink(), t, 0L, true));

        var res = svc.cancelStaleEpoch(starRocksSink(), t, 2L, true);
        assertTrue(res.executed());
        assertEquals(1, executed.size());
        assertEquals(
                "CANCEL LOAD FROM `ods_gov` WHERE LABEL LIKE 'dsp_" + StarRocksFencing.taskHash(t.id) + "_e2_%'",
                executed.get(0));

        DataSourceConfig pg = new DataSourceConfig();
        pg.type = "postgres";
        assertThrows(IllegalArgumentException.class, () -> svc.inspect(pg, t, null, null));
    }
}
