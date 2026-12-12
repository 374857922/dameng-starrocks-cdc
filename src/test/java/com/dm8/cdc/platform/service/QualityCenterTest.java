package com.dm8.cdc.platform.service;

import static org.junit.jupiter.api.Assertions.*;

import com.dm8.cdc.platform.model.PlatformModels.DataSourceConfig;
import com.dm8.cdc.platform.model.PlatformModels.SyncTaskConfig;
import com.dm8.cdc.platform.store.PlatformStore;
import java.nio.file.Path;
import java.time.*;
import java.util.*;
import java.util.concurrent.Semaphore;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class QualityCenterTest {
    @TempDir
    Path dir;

    static final Instant NOW = Instant.parse("2026-01-01T00:00:00Z");
    static final String TABLE = "app.orders";

    static class MutableClock extends Clock {
        Instant now = NOW;

        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        public Clock withZone(ZoneId zone) {
            return Clock.fixed(now, zone);
        }

        public Instant instant() {
            return now;
        }
    }

    private static DataSourceConfig source(int port) {
        var d = new DataSourceConfig();
        d.type = "mysql";
        d.host = "localhost";
        d.port = port;
        d.databaseName = "app";
        d.username = "test";
        d.password = "fixture-password";
        return d;
    }

    private SyncTaskConfig task(PlatformStore store) {
        var task = new SyncTaskConfig();
        task.sourceId = store.saveDataSource(source(3306)).id;
        task.sinkId = store.saveDataSource(source(3307)).id;
        task.tables = List.of(TABLE);
        task.tablePrimaryKeys = Map.of(TABLE, List.of("id"));
        return store.saveTask(task);
    }

    private static ParityService.Request request() {
        return new ParityService.Request(TABLE, null, null, null, List.of("1"), Map.of("1", "a".repeat(64)), false);
    }

    private QualityCenter center(PlatformStore store, Clock clock) {
        return new QualityCenter(dir.resolve("quality.json"), store, new ParityService(), new Semaphore(2), clock);
    }

    @Test
    void scheduleWindowsAndDurableClaim() {
        var store = new PlatformStore(dir.toFile(), "TestPassword@2026");
        var task = task(store);
        var clock = new MutableClock();
        var input = new QualityCenter.ScheduleInput(TABLE, "updated_at", 60, 120, 15, true);
        var window = QualityCenter.window(input, NOW);
        assertEquals("2026-01-01T05:45", window.from());
        assertEquals("2026-01-01T07:45", window.to());
        assertThrows(
                IllegalArgumentException.class,
                () -> QualityCenter.validateSchedule(new QualityCenter.ScheduleInput(TABLE, "", 60, 30, 0, true)));
        try (var q = center(store, clock)) {
            q.configure(task.id, input);
            assertNull(q.due());
        }
        clock.now = NOW.plusSeconds(3600);
        try (var q = center(store, clock)) {
            assertEquals(task.id, q.due().taskId());
            q.updateSchedule(q.due(), true);
            assertNull(q.due());
        }
        try (var q = center(store, clock)) {
            assertNull(q.due());
            assertEquals(clock.millis() + 3600000, q.schedule(task.id).nextAt());
        }
    }

    @Test
    void schedulesAreIndependentAndCatchUpFromTheOriginalDueTime() {
        var store = new PlatformStore(dir.toFile(), "TestPassword@2026");
        var task = task(store);
        String other = "app.items";
        task.tables = List.of(TABLE, other);
        store.saveTask(task);
        var clock = new MutableClock();
        try (var quality = center(store, clock)) {
            quality.configure(task.id, new QualityCenter.ScheduleInput(TABLE, "updated_at", 15, 15, 5, true));
            quality.configure(task.id, new QualityCenter.ScheduleInput(other, "updated_at", 30, 60, 10, true));
        }
        clock.now = NOW.plusSeconds(7200);
        try (var quality = center(store, clock)) {
            assertEquals(2, quality.schedules(task.id).size());
            var first = quality.due();
            assertEquals(TABLE, first.settings().table());
            assertEquals(NOW.plusSeconds(900).toEpochMilli(), first.nextAt());
            quality.updateSchedule(first, true);
            assertTrue(quality.schedules(task.id).stream()
                    .allMatch(s -> s.nextAt() == NOW.plusSeconds(1800).toEpochMilli()));
        }
    }

    @Test
    void approvalsAreSeparateExpireAndSurviveRestart() {
        var store = new PlatformStore(dir.toFile(), "TestPassword@2026");
        var task = task(store);
        var clock = new MutableClock();
        String id;
        try (var q = center(store, clock)) {
            var plan = q.createPlan(task.id, "operator", request());
            id = plan.id();
            assertThrows(SecurityException.class, () -> q.approve(task.id, id, "OPERATOR", true));
            assertThrows(IllegalStateException.class, () -> q.claimRepair(task.id, id, true));
            q.approve(task.id, id, "admin2", true);
            assertThrows(IllegalStateException.class, () -> q.claimRepair(task.id, id, false));
        }
        try (var q = center(store, clock)) {
            assertEquals("APPROVED", q.plans(task.id).get(0).state());
            assertTrue(q.claimRepair(task.id, id, true).confirmQuiesced());
            assertThrows(IllegalStateException.class, () -> q.claimRepair(task.id, id, true));
        }
        try (var q = center(store, clock)) {
            assertEquals("UNKNOWN", q.plans(task.id).get(0).state());
            assertThrows(IllegalStateException.class, () -> q.claimRepair(task.id, id, true));
            var p = q.createPlan(task.id, "operator", request());
            clock.now = NOW.plusMillis(QualityCenter.PLAN_TTL);
            assertThrows(IllegalStateException.class, () -> q.approve(task.id, p.id(), "admin2", true));
        }
    }

    @Test
    void serverPreviewIsOwnedBoundedAndSingleUse() {
        var store = new PlatformStore(dir.toFile(), "TestPassword@2026");
        var task = task(store);
        var clock = new MutableClock();
        try (var q = center(store, clock)) {
            var result = new ParityService.Result(
                    1,
                    0,
                    1,
                    List.of(new ParityService.Difference("1", "MISSING_TARGET", "a".repeat(64))),
                    List.of(),
                    1,
                    0,
                    0,
                    false,
                    false,
                    0,
                    0);
            var preview = q.rememberPreview(q.context(task.id), "operator", request(), result);
            var detail = new QualityCenter.DetailInput(preview.previewId(), "1");
            assertThrows(IllegalStateException.class, () -> q.previewDetail(task.id, "other", detail));
            assertThrows(
                    IllegalArgumentException.class,
                    () -> q.previewDetail(
                            task.id, "operator", new QualityCenter.DetailInput(preview.previewId(), "2")));
            var input = new QualityCenter.PlanInput(preview.previewId(), List.of("1"));
            assertThrows(IllegalStateException.class, () -> q.createFromPreview(task.id, "other", input));
            assertThrows(
                    IllegalArgumentException.class,
                    () -> q.createFromPreview(
                            task.id, "operator", new QualityCenter.PlanInput(preview.previewId(), List.of("2"))));
            assertEquals(
                    List.of("1"),
                    q.createFromPreview(task.id, "operator", input).keys());
            assertThrows(IllegalStateException.class, () -> q.createFromPreview(task.id, "operator", input));
            var another = q.rememberPreview(q.context(task.id), "operator", request(), result);
            clock.now = NOW.plusSeconds(900);
            assertThrows(
                    IllegalStateException.class,
                    () -> q.createFromPreview(
                            task.id, "operator", new QualityCenter.PlanInput(another.previewId(), List.of("1"))));
        }
    }

    @Test
    void unverifiedRepairRowsSurviveRestartAndCannotBeExecutedTwice() {
        var store = new PlatformStore(dir.toFile(), "TestPassword@2026");
        var task = task(store);
        var clock = new MutableClock();
        String id;
        var rows = List.of(new ParityService.RepairRow("1", ParityService.RowState.UNKNOWN, "需重新对账"));
        try (var q = center(store, clock)) {
            var plan = q.createPlan(task.id, "operator", request());
            id = plan.id();
            q.approve(task.id, id, "admin2", true);
            q.claimRepair(task.id, id, true);
            q.finishRepair(
                    task.id, id, new ParityService.RepairResult(0, 0, 0, 0, ParityService.RepairState.UNKNOWN, rows));
        }
        try (var q = center(store, clock)) {
            var plan = q.plans(task.id).get(0);
            assertEquals("UNKNOWN", plan.state());
            assertEquals(rows, plan.result().rows());
            assertThrows(IllegalStateException.class, () -> q.claimRepair(task.id, id, true));
            assertThrows(
                    SecurityException.class,
                    () -> q.recheckRepair(task.id, "other", new QualityCenter.RecheckInput(id)));
        }
    }

    @Test
    void backgroundScanCanBeCancelledWhileWaitingForCapacity() throws Exception {
        var store = new PlatformStore(dir.toFile(), "TestPassword@2026");
        var task = task(store);
        var capacity = new Semaphore(0);
        try (var quality = center(store, new MutableClock());
                var jobs = new ParityJobs(quality, capacity)) {
            var running = jobs.submit(task.id, "operator", request());
            var queued = jobs.submit(task.id, "operator", request());
            assertThrows(IllegalArgumentException.class, () -> jobs.status(task.id, "other", running.id()));
            assertEquals(
                    ParityJobs.State.CANCELLED,
                    jobs.cancel(task.id, "operator", queued.id()).state());
            jobs.cancel(task.id, "operator", running.id());
            for (int i = 0;
                    i < 100 && jobs.status(task.id, "operator", running.id()).state() != ParityJobs.State.CANCELLED;
                    i++) {
                Thread.sleep(10);
            }
            assertEquals(
                    ParityJobs.State.CANCELLED,
                    jobs.status(task.id, "operator", running.id()).state());
            assertEquals(0, capacity.availablePermits());
            assertTrue(quality.reports(task.id).isEmpty());
        }
    }

    @Test
    void configurationChangeInvalidatesApprovedPlan() {
        var store = new PlatformStore(dir.toFile(), "TestPassword@2026");
        var task = task(store);
        try (var q = center(store, new MutableClock())) {
            var plan = q.createPlan(task.id, "operator", request());
            q.approve(task.id, plan.id(), "admin2", true);
            task.tablePrefix = "new_";
            store.saveTask(task);
            assertThrows(IllegalStateException.class, () -> q.claimRepair(task.id, plan.id(), true));
        }
    }
}
