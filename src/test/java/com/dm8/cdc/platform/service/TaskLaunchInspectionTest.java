package com.dm8.cdc.platform.service;

import static org.junit.jupiter.api.Assertions.*;

import com.dm8.cdc.platform.model.PlatformModels.SyncTaskConfig;
import java.sql.Types;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class TaskLaunchInspectionTest {
    @Test
    void mappedPrimaryKeysAndColumnPrecisionAreChecked() {
        var task = new SyncTaskConfig();
        task.tableColumns = Map.of("app.orders", Map.of("ORDER_ID", "id", "TS", "created_at"));
        var source = new TaskLaunchInspection.Shape(
                Map.of(
                        "ORDER_ID", new TaskLaunchInspection.Column("ORDER_ID", Types.BIGINT, "BIGINT", 19, 0),
                        "TS", new TaskLaunchInspection.Column("TS", Types.TIMESTAMP, "TIMESTAMP", 26, 6)),
                List.of("ORDER_ID"));
        var target = new TaskLaunchInspection.Shape(
                Map.of(
                        "id", new TaskLaunchInspection.Column("id", Types.BIGINT, "BIGINT", 19, 0),
                        "created_at",
                                new TaskLaunchInspection.Column("created_at", Types.TIMESTAMP, "DATETIME", 19, 0)),
                List.of("id"));
        var findings = new ArrayList<TaskLaunchInspection.Finding>();
        TaskLaunchInspection.compare(task, "app.orders", source, target, "mysql", false, findings);
        assertEquals(
                List.of("TIMESTAMP_PRECISION"),
                findings.stream().map(TaskLaunchInspection.Finding::code).toList());
        assertEquals("created_at", findings.get(0).field());

        findings.clear();
        TaskLaunchInspection.compare(task, "app.orders", source, target, "starrocks", true, findings);
        assertTrue(findings.isEmpty(), "StarRocks can store microseconds even when the driver reports scale 0");

        findings.clear();
        TaskLaunchInspection.compare(
                task,
                "app.orders",
                source,
                new TaskLaunchInspection.Shape(target.columns(), List.of("created_at")),
                "starrocks",
                true,
                findings);
        assertEquals(TaskLaunchInspection.Severity.BLOCKING, findings.get(0).severity());
        assertEquals("TARGET_KEY_MISMATCH", findings.get(0).code());
    }

    @Test
    void sqlServerTimePrecisionBlocksOnlyPrimaryKeyColumns() {
        var fields = Map.of(
                "Id", new TaskLaunchInspection.Column("Id", -155, "datetimeoffset", 34, 7),
                "UpdatedAt", new TaskLaunchInspection.Column("UpdatedAt", Types.TIMESTAMP, "datetime2", 27, 7));
        var findings = new ArrayList<TaskLaunchInspection.Finding>();
        TaskLaunchInspection.checkSqlServerStarRocksTypes(
                new TaskLaunchInspection.Shape(fields, List.of("ID")), findings);

        assertEquals(2, findings.size());
        assertTrue(findings.stream()
                .anyMatch(finding -> "Id".equals(finding.field())
                        && "STARROCKS_KEY_TIMESTAMP_SCALE".equals(finding.code())
                        && finding.severity() == TaskLaunchInspection.Severity.BLOCKING));
        assertTrue(findings.stream()
                .anyMatch(finding -> "UpdatedAt".equals(finding.field())
                        && "STARROCKS_TIMESTAMP_SCALE".equals(finding.code())
                        && finding.severity() == TaskLaunchInspection.Severity.WARNING));
    }
}
