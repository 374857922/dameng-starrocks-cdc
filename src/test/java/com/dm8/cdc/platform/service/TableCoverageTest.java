package com.dm8.cdc.platform.service;

import static org.junit.jupiter.api.Assertions.*;

import com.dm8.cdc.platform.model.PlatformModels.DataSourceConfig;
import com.dm8.cdc.platform.model.PlatformModels.SyncTaskConfig;
import com.dm8.cdc.platform.store.PlatformStore;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class TableCoverageTest {
    @Test
    void legacySelectorsHoldUncertainTablesForReview(@TempDir Path work) {
        var store = new PlatformStore(work.toFile(), "FixturePassword@2026");
        var connection = new DataSourceConfig();
        connection.type = "mysql";
        connection.host = "localhost";
        connection.databaseName = "app";
        connection.port = 3306;
        connection.username = "fixture";
        connection.password = "fixture-password";
        var source = store.saveDataSource(connection);
        connection.id = null;
        connection.port = 3307;
        connection.databaseName = "target";
        var target = store.saveDataSource(connection);
        var task = new SyncTaskConfig();
        task.name = "legacy";
        task.sourceId = source.id;
        task.sinkId = target.id;
        task.targetDatabase = "target";
        task.tables = List.of("app.orders.*");
        store.saveTask(task);
        var rows = TableCoverage.scan(
                store,
                source,
                List.of(Map.of("fullName", "app.orders_2026", "schema", "app", "primaryKeys", List.of("id"))),
                "app");
        assertEquals(1, rows.size());
        assertEquals("UNVERIFIED", rows.get(0).state());
        assertEquals(List.of("legacy"), rows.get(0).tasks());
        assertFalse(TableCoverage.explicit("app.orders.*"));
        assertTrue(TableCoverage.explicit("app.orders_2026"));
    }
}
