package com.dm8.cdc.platform.service;

import com.dm8.cdc.platform.model.PlatformModels.DataSourceConfig;
import com.dm8.cdc.platform.model.PlatformModels.SyncTaskConfig;
import com.dm8.cdc.platform.store.PlatformStore;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.nio.file.*;
import java.nio.file.attribute.PosixFilePermissions;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Single-controller quality scheduler and durable, single-use repair approvals. */
public final class QualityCenter implements AutoCloseable {
    private static final Logger LOG = LoggerFactory.getLogger(QualityCenter.class);
    static final long PLAN_TTL = 30 * 60_000L;
    private static final int MAX_SCHEDULES = 50, MAX_REPORTS = 100, MAX_PLANS = 32;
    private static final ZoneId WINDOW_ZONE = ZoneId.of("Asia/Shanghai");
    private final Path file;
    private final PlatformStore store;
    private final ParityService parity;
    private final Semaphore slots;
    private final Clock clock;
    private final ObjectMapper json = new ObjectMapper();
    private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "quality-scheduler");
        t.setDaemon(true);
        return t;
    });
    private State state;
    private boolean started;
    private final Map<String, Preview> previews = new LinkedHashMap<>();
    private static final long PREVIEW_TTL = 15 * 60_000L;
    private static final int MAX_PREVIEWS = 32;

    public record ScheduleInput(
            String table,
            String timeColumn,
            int intervalMinutes,
            int lookbackMinutes,
            int lagMinutes,
            boolean enabled) {}

    public record Schedule(String taskId, ScheduleInput settings, String fingerprint, long nextAt) {}

    public record Report(
            String id,
            String taskId,
            String origin,
            String table,
            String from,
            String to,
            long startedAt,
            long finishedAt,
            String status,
            long sourceRows,
            long targetRows,
            long missing,
            long extra,
            long changed,
            String error,
            String timeColumn,
            String keyFrom,
            String keyTo) {}

    public record Plan(
            String id,
            String taskId,
            String requester,
            String approver,
            long createdAt,
            long expiresAt,
            String state,
            String fingerprint,
            ParityService.Request request,
            ParityService.RepairResult result) {}

    public record PlanView(
            String id,
            String taskId,
            String requester,
            String approver,
            long createdAt,
            long expiresAt,
            String state,
            String table,
            String timeColumn,
            String from,
            String to,
            List<String> keys,
            ParityService.RepairResult result) {}

    public record PlanInput(String previewId, List<String> keys) {}

    public record DirectRepairInput(String previewId, List<String> keys, boolean confirmQuiesced) {}

    public record ManualPreview(String previewId, long previewExpiresAt, ParityService.Result result) {}

    record Preview(String taskId, String actor, String fingerprint, long expiresAt, ParityService.Request request) {}

    public record State(List<Schedule> schedules, List<Report> reports, List<Plan> plans) {}

    record Context(SyncTaskConfig task, DataSourceConfig source, DataSourceConfig target, String fingerprint) {}

    public QualityCenter(Path file, PlatformStore store, ParityService parity, Semaphore slots) {
        this(file, store, parity, slots, Clock.systemUTC());
    }

    QualityCenter(Path file, PlatformStore store, ParityService parity, Semaphore slots, Clock clock) {
        this.file = file;
        this.store = store;
        this.parity = parity;
        this.slots = slots;
        this.clock = clock;
        try {
            if (Files.exists(file) && Files.size(file) > 32L * 1024 * 1024)
                throw new IOException("Quality state exceeds size budget");
            state = Files.exists(file)
                    ? json.readValue(file.toFile(), State.class)
                    : new State(List.of(), List.of(), List.of());
            // A crash after a repair was claimed never permits automatic retry.
            var plans = state.plans.stream()
                    .map(p -> "EXECUTING".equals(p.state) ? transition(p, "UNKNOWN", p.approver, null) : p)
                    .toList();
            var reports = state.reports.stream()
                    .map(r -> "RUNNING".equals(r.status)
                            ? new Report(
                                    r.id,
                                    r.taskId,
                                    r.origin,
                                    r.table,
                                    r.from,
                                    r.to,
                                    r.startedAt,
                                    clock.millis(),
                                    "INTERRUPTED",
                                    0,
                                    0,
                                    0,
                                    0,
                                    0,
                                    "控制台已重启",
                                    r.timeColumn,
                                    r.keyFrom,
                                    r.keyTo)
                            : r)
                    .toList();
            if (!plans.equals(state.plans) || !reports.equals(state.reports))
                save(new State(state.schedules, reports, plans));
        } catch (IOException e) {
            throw new IllegalStateException("Cannot load quality state", e);
        }
    }

    private void save(State next) {
        Path tmp = null;
        try {
            Files.createDirectories(file.toAbsolutePath().getParent());
            var parent = file.toAbsolutePath().getParent();
            tmp = createTempFile(parent, "quality-", ".tmp");
            try (var out = new java.io.FileOutputStream(tmp.toFile())) {
                json.writeValue(out, next);
                // ObjectMapper closes its output stream by default; force via a separate channel below.
            }
            try (var ch = java.nio.channels.FileChannel.open(tmp, StandardOpenOption.WRITE)) {
                ch.force(true);
            }
            Files.move(tmp, file, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            state = next;
        } catch (IOException e) {
            throw new IllegalStateException("Cannot persist quality state", e);
        } finally {
            if (tmp != null)
                try {
                    Files.deleteIfExists(tmp);
                } catch (IOException e) {
                    LOG.warn("Cannot remove quality temporary file");
                }
        }
    }

    private static Path createTempFile(Path parent, String prefix, String suffix) throws IOException {
        try {
            return Files.createTempFile(
                    parent,
                    prefix,
                    suffix,
                    PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------")));
        } catch (UnsupportedOperationException ignored) {
            return Files.createTempFile(parent, prefix, suffix);
        }
    }

    Context context(String taskId) {
        synchronized (store) {
            var task = store.findTask(taskId);
            if (task == null) throw new IllegalArgumentException("任务不存在");
            var src = store.findDataSource(task.sourceId);
            var dst = store.findDataSource(task.sinkId);
            if (src == null || dst == null) throw new IllegalArgumentException("数据源不存在");
            String fingerprint = TaskRunnerService.positionFingerprint(task, src, dst) + ":" + task.updatedAt + ":"
                    + src.updatedAt + ":" + dst.updatedAt;
            return new Context(task, src, dst, fingerprint);
        }
    }

    private static void validateTable(Context c, String table) {
        if (table == null || table.length() > 512 || c.task.tables == null || !c.task.tables.contains(table))
            throw new IllegalArgumentException("请选择任务内的源表");
    }

    static void validateSchedule(ScheduleInput s) {
        if (s == null
                || s.intervalMinutes < 15
                || s.intervalMinutes > 10080
                || s.lookbackMinutes < 0
                || s.lookbackMinutes > 43200
                || s.lagMinutes < 0
                || s.lagMinutes > 1440
                || s.lookbackMinutes > 0
                        && (s.timeColumn == null
                                || s.timeColumn.isBlank()
                                || s.timeColumn.length() > 128
                                || s.lookbackMinutes < s.intervalMinutes)
                || s.lookbackMinutes == 0 && s.lagMinutes != 0)
            throw new IllegalArgumentException("间隔15分钟至7天；滚动窗口须包含时间字段且不少于执行间隔；延迟0至1440分钟");
    }

    public synchronized Schedule configure(String taskId, ScheduleInput input) {
        validateSchedule(input);
        var c = context(taskId);
        validateTable(c, input.table);
        var next = new ArrayList<>(state.schedules);
        next.removeIf(s -> s.taskId.equals(taskId) && s.settings.table.equals(input.table));
        if (next.size() >= MAX_SCHEDULES) throw new IllegalStateException("定时对账数量达到上限");
        var schedule = new Schedule(taskId, input, c.fingerprint, clock.millis() + input.intervalMinutes * 60_000L);
        next.add(schedule);
        save(new State(next, state.reports, state.plans));
        return schedule;
    }

    public synchronized Schedule schedule(String taskId) {
        return state.schedules.stream()
                .filter(s -> s.taskId.equals(taskId))
                .findFirst()
                .orElse(null);
    }

    public synchronized List<Schedule> schedules(String taskId) {
        return state.schedules.stream()
                .filter(schedule -> schedule.taskId.equals(taskId))
                .toList();
    }

    public synchronized List<Report> reports(String taskId) {
        return state.reports.stream().filter(r -> r.taskId.equals(taskId)).toList();
    }

    synchronized int purgeReportsBefore(long cutoff) {
        var kept = state.reports.stream()
                .filter(item -> "RUNNING".equals(item.status) || item.finishedAt >= cutoff)
                .toList();
        int count = state.reports.size() - kept.size();
        if (count > 0) save(new State(state.schedules, kept, state.plans));
        return count;
    }

    synchronized int reportCount() {
        return state.reports.size();
    }

    private synchronized void putReport(Report report) {
        var next = new ArrayList<>(state.reports);
        next.removeIf(r -> r.id.equals(report.id));
        next.add(0, report);
        while (next.size() > MAX_REPORTS) {
            int index = next.size() - 1;
            while (index >= 0 && "RUNNING".equals(next.get(index).status)) index--;
            if (index < 0) throw new IllegalStateException("报告容量不足");
            next.remove(index);
        }
        save(new State(state.schedules, next, state.plans));
    }

    public ManualPreview checkPreview(String taskId, ParityService.Request request, String actor)
            throws java.sql.SQLException {
        return checkPreview(taskId, request, actor, (left, right) -> {});
    }

    ManualPreview checkPreview(
            String taskId,
            ParityService.Request request,
            String actor,
            java.util.function.BiConsumer<Long, Long> progress)
            throws java.sql.SQLException {
        if (request == null) throw new IllegalArgumentException("缺少对账参数");
        validateScope(request);
        var c = context(taskId);
        validateTable(c, request.table());
        var result = runCheck(c, taskId, request, "MANUAL", UUID.randomUUID().toString(), progress);
        if (!context(taskId).fingerprint.equals(c.fingerprint)) throw new IllegalStateException("对账期间配置已变化，请重新对账");
        return rememberPreview(c, actor, request, result);
    }

    synchronized ManualPreview rememberPreview(
            Context c, String actor, ParityService.Request scope, ParityService.Result result) {
        long now = clock.millis();
        var expected = new LinkedHashMap<String, String>();
        for (var d : result.keys())
            if (d.expected() != null && !"TARGET_ONLY".equals(d.state())) expected.put(d.key(), d.expected());
        if (expected.isEmpty()) return new ManualPreview(null, 0, result);
        previews.values().removeIf(p -> p.expiresAt <= now);
        while (previews.size() >= MAX_PREVIEWS)
            previews.remove(previews.keySet().iterator().next());
        String id = UUID.randomUUID().toString();
        var request = scope.withRepair(List.copyOf(expected.keySet()), Map.copyOf(expected), false);
        previews.put(id, new Preview(c.task.id, actor, c.fingerprint, now + PREVIEW_TTL, request));
        return new ManualPreview(id, now + PREVIEW_TTL, result);
    }

    public record DetailInput(String previewId, String key) {}

    public ParityService.DifferenceDetail previewDetail(String taskId, String actor, DetailInput input)
            throws java.sql.SQLException {
        if (input == null || input.previewId() == null || input.key() == null)
            throw new IllegalArgumentException("缺少对账预览或主键");
        Context c;
        Preview preview;
        synchronized (this) {
            c = context(taskId);
            preview = requirePreview(taskId, actor, input.previewId(), c);
        }
        String proof = preview.request.expected().get(input.key());
        if (proof == null) throw new IllegalArgumentException("主键不在对账预览中");
        return parity.detail(c.source, c.target, c.task, preview.request, input.key(), proof);
    }

    private Preview requirePreview(String taskId, String actor, String previewId, Context c) {
        var preview = previews.get(previewId);
        if (preview == null
                || preview.expiresAt <= clock.millis()
                || !preview.taskId.equals(taskId)
                || !preview.actor.equalsIgnoreCase(actor)
                || !c.fingerprint.equals(preview.fingerprint)) throw new IllegalStateException("对账预览已失效，请重新对账");
        return preview;
    }

    public record RecheckInput(String planId) {}

    public ManualPreview recheckRepair(String taskId, String actor, RecheckInput input) throws java.sql.SQLException {
        if (input == null || input.planId() == null) throw new IllegalArgumentException("缺少补数记录");
        Context c;
        Plan plan;
        synchronized (this) {
            c = context(taskId);
            plan = get(taskId, input.planId());
            if (!plan.requester.equalsIgnoreCase(actor)) throw new SecurityException("补数记录不属于当前用户");
            if (!plan.fingerprint.equals(c.fingerprint)) throw new IllegalStateException("任务配置已变化，请重新对账");
            if (plan.result == null || !Set.of("PARTIAL", "FAILED", "UNKNOWN").contains(plan.state))
                throw new IllegalStateException("该补数记录没有可复查的逐行结果");
        }
        var keys = plan.result.rows().stream()
                .filter(row -> !row.state().verified())
                .map(ParityService.RepairRow::key)
                .toList();
        if (keys.isEmpty()) throw new IllegalStateException("没有待复查的主键");
        var result = parity.recheck(c.source, c.target, c.task, plan.request, keys);
        return rememberPreview(c, actor, plan.request, result);
    }

    public synchronized PlanView createFromPreview(String taskId, String actor, PlanInput input) {
        if (input == null
                || input.previewId == null
                || input.keys == null
                || input.keys.isEmpty()
                || input.keys.size() > 500) throw new IllegalArgumentException("请先完成对账并选择待修复记录");
        var preview = requirePreview(taskId, actor, input.previewId, context(taskId));
        var expected = new LinkedHashMap<String, String>();
        for (String key : input.keys) {
            String proof = preview.request.expected().get(key);
            if (proof == null || expected.putIfAbsent(key, proof) != null)
                throw new IllegalArgumentException("主键不在服务端预览或重复");
        }
        var scope = preview.request;
        var plan = createPlan(
                taskId, actor, scope.withRepair(List.copyOf(expected.keySet()), Map.copyOf(expected), false));
        previews.remove(input.previewId);
        return plan;
    }

    private static void validateScope(ParityService.Request request) {
        if (request.timeColumn() != null && request.timeColumn().length() > 128
                || request.from() != null && request.from().length() > 64
                || request.to() != null && request.to().length() > 64) throw new IllegalArgumentException("对账范围过长");
    }

    private static Report report(
            String id,
            String taskId,
            String origin,
            ParityService.Request request,
            long started,
            long finished,
            String status,
            ParityService.Result result,
            String error) {
        return new Report(
                id,
                taskId,
                origin,
                request.table(),
                request.from(),
                request.to(),
                started,
                finished,
                status,
                result == null ? 0 : result.sourceRows(),
                result == null ? 0 : result.targetRows(),
                result == null ? 0 : result.missingTarget(),
                result == null ? 0 : result.targetOnly(),
                result == null ? 0 : result.changed(),
                error,
                request.timeColumn(),
                request.keyFrom(),
                request.keyTo());
    }

    private ParityService.Result runCheck(
            Context c,
            String taskId,
            ParityService.Request request,
            String origin,
            String id,
            java.util.function.BiConsumer<Long, Long> progress)
            throws java.sql.SQLException {
        long start = clock.millis();
        putReport(report(id, taskId, origin, request, start, 0, "RUNNING", null, null));
        try {
            var result = parity.check(c.source, c.target, c.task, request, progress);
            if (!context(taskId).fingerprint.equals(c.fingerprint)) throw new IllegalStateException("对账期间配置已变化");
            putReport(report(
                    id,
                    taskId,
                    origin,
                    request,
                    start,
                    clock.millis(),
                    result.differences() == 0 ? "MATCH" : "DIFFERENCES",
                    result,
                    null));
            return result;
        } catch (java.sql.SQLException | RuntimeException e) {
            boolean interrupted = Thread.interrupted();
            boolean cancelled = interrupted || e instanceof java.util.concurrent.CancellationException;
            try {
                putReport(report(
                        id,
                        taskId,
                        origin,
                        request,
                        start,
                        clock.millis(),
                        cancelled ? "CANCELLED" : "FAILED",
                        null,
                        cancelled ? null : e instanceof java.sql.SQLException ? "数据库对账失败" : "检查或配置失败"));
            } finally {
                if (interrupted) Thread.currentThread().interrupt();
            }
            throw e;
        }
    }

    static ParityService.Request window(ScheduleInput s, Instant now) {
        if (s.lookbackMinutes == 0) return new ParityService.Request(s.table, null, null, null, null);
        var end = LocalDateTime.ofInstant(now, WINDOW_ZONE)
                .minusMinutes(s.lagMinutes)
                .withNano(0);
        return new ParityService.Request(
                s.table, s.timeColumn, end.minusMinutes(s.lookbackMinutes).toString(), end.toString(), null);
    }

    synchronized Schedule due() {
        return state.schedules.stream()
                .filter(s -> s.settings.enabled && s.nextAt <= clock.millis())
                .min(Comparator.comparingLong(Schedule::nextAt))
                .orElse(null);
    }

    void tick() {
        if (!slots.tryAcquire()) return;
        try {
            var due = due();
            if (due == null) return;
            // Anchor the window to its scheduled time so downtime does not silently drop an interval.
            var request = window(due.settings, Instant.ofEpochMilli(due.nextAt));
            var id = UUID.nameUUIDFromBytes((due.taskId + "\0" + due.settings.table + "\0" + due.nextAt)
                            .getBytes(java.nio.charset.StandardCharsets.UTF_8))
                    .toString();
            Context c;
            try {
                c = context(due.taskId);
            } catch (IllegalArgumentException e) {
                putReport(report(
                        id,
                        due.taskId,
                        "SCHEDULED",
                        request,
                        clock.millis(),
                        clock.millis(),
                        "FAILED",
                        null,
                        "任务或数据源已移除"));
                updateSchedule(due, false);
                return;
            }
            if (!due.fingerprint.equals(c.fingerprint)) {
                putReport(report(
                        id,
                        due.taskId,
                        "SCHEDULED",
                        request,
                        clock.millis(),
                        clock.millis(),
                        "FAILED",
                        null,
                        "配置已变化，请重新保存该表的定时配置"));
                updateSchedule(due, false);
                return;
            }
            if (!finishedScheduledReport(id)) {
                try {
                    runCheck(c, due.taskId, request, "SCHEDULED", id, (left, right) -> {});
                } catch (java.sql.SQLException | RuntimeException e) {
                    LOG.warn("Scheduled quality check failed for task {}", due.taskId);
                }
            }
            if (!Thread.currentThread().isInterrupted() && finishedScheduledReport(id)) updateSchedule(due, true);
        } catch (RuntimeException e) {
            LOG.error("Quality scheduler state operation failed", e);
        } finally {
            slots.release();
        }
    }

    private synchronized boolean finishedScheduledReport(String id) {
        return state.reports.stream()
                .anyMatch(report -> report.id.equals(id)
                        && Set.of("MATCH", "DIFFERENCES", "FAILED").contains(report.status));
    }

    synchronized void updateSchedule(Schedule due, boolean enabled) {
        if (!state.schedules.contains(due)) return;
        var input = due.settings;
        var settings = enabled
                ? input
                : new ScheduleInput(
                        input.table,
                        input.timeColumn,
                        input.intervalMinutes,
                        input.lookbackMinutes,
                        input.lagMinutes,
                        false);
        long base = input.lookbackMinutes == 0 ? clock.millis() : due.nextAt;
        var next = new ArrayList<>(state.schedules);
        next.remove(due);
        next.add(new Schedule(due.taskId, settings, due.fingerprint, base + input.intervalMinutes * 60_000L));
        save(new State(next, state.reports, state.plans));
    }

    public synchronized void start() {
        if (started) return;
        started = true;
        scheduler.scheduleWithFixedDelay(this::tick, 5, 15, TimeUnit.SECONDS);
    }

    @Override
    public void close() {
        scheduler.shutdownNow();
    }

    synchronized PlanView createPlan(String taskId, String requester, ParityService.Request request) {
        var c = context(taskId);
        if (request == null
                || request.keys() == null
                || request.expected() == null
                || request.keys().isEmpty()
                || request.keys().size() > 500
                || request.expected().size() != request.keys().size())
            throw new IllegalArgumentException("请先对账并选择可修复记录");
        validateTable(c, request.table());
        validateScope(request);
        int chars = 0;
        var keys = new LinkedHashSet<String>();
        for (String key : request.keys()) {
            if (key == null
                    || key.length() > 32768
                    || !keys.add(key)
                    || !Objects.toString(request.expected().get(key), "").matches("[a-f0-9]{64}"))
                throw new IllegalArgumentException("非法或重复预览凭据");
            chars += key.length();
        }
        if (chars > 32768) throw new IllegalArgumentException("主键总长度超过预算");
        long now = clock.millis();
        var plans = new ArrayList<>(state.plans);
        // Retain recent terminal/expired plans for audit; evict oldest non-executable entries only when full.
        while (plans.size() >= MAX_PLANS) {
            int index = plans.size() - 1;
            while (index >= 0) {
                var old = plans.get(index);
                if (!Set.of("PENDING", "APPROVED", "EXECUTING").contains(view(old).state)) break;
                index--;
            }
            if (index < 0) throw new IllegalStateException("审批计划容量已满，请稍后再试");
            plans.remove(index);
        }
        var frozen = request.withRepair(List.copyOf(keys), Map.copyOf(request.expected()), false);
        var p = new Plan(
                UUID.randomUUID().toString(),
                taskId,
                requester,
                null,
                now,
                now + PLAN_TTL,
                "PENDING",
                c.fingerprint,
                frozen,
                null);
        plans.add(0, p);
        save(new State(state.schedules, state.reports, plans));
        return view(p);
    }

    private Plan get(String taskId, String id) {
        return state.plans.stream()
                .filter(p -> p.taskId.equals(taskId) && p.id.equals(id))
                .findFirst()
                .orElseThrow(() -> new IllegalArgumentException("审批计划不存在"));
    }

    private static Plan transition(Plan p, String status, String approver, ParityService.RepairResult result) {
        return new Plan(
                p.id,
                p.taskId,
                p.requester,
                approver,
                p.createdAt,
                p.expiresAt,
                status,
                p.fingerprint,
                p.request,
                result);
    }

    private void replace(Plan p) {
        var plans = new ArrayList<>(state.plans);
        plans.removeIf(old -> old.id.equals(p.id));
        plans.add(0, p);
        save(new State(state.schedules, state.reports, plans));
    }

    private PlanView view(Plan p) {
        String status =
                p.expiresAt <= clock.millis() && Set.of("PENDING", "APPROVED").contains(p.state) ? "EXPIRED" : p.state;
        return new PlanView(
                p.id,
                p.taskId,
                p.requester,
                p.approver,
                p.createdAt,
                p.expiresAt,
                status,
                p.request.table(),
                p.request.timeColumn(),
                p.request.from(),
                p.request.to(),
                p.request.keys(),
                p.result);
    }

    public synchronized List<PlanView> plans(String taskId) {
        return state.plans.stream()
                .filter(p -> p.taskId.equals(taskId))
                .map(this::view)
                .toList();
    }

    static boolean requireFourEyesApproval() {
        String raw = System.getenv("CDC_REPAIR_REQUIRE_FOUR_EYES");
        return raw == null || !Set.of("false", "0", "no", "off").contains(raw.trim().toLowerCase(java.util.Locale.ROOT));
    }

    public synchronized PlanView approve(String taskId, String id, String actor, boolean approved) {
        var p = get(taskId, id);
        if (!"PENDING".equals(view(p).state)) throw new IllegalStateException("计划已失效或已审批");
        if (requireFourEyesApproval() && p.requester.equalsIgnoreCase(actor))
            throw new SecurityException("四眼审批原则：申请人与审批人必须不同（单管理员请使用一键直接补数，或配置 CDC_REPAIR_REQUIRE_FOUR_EYES=false）");
        if (approved && !context(taskId).fingerprint.equals(p.fingerprint)) throw new IllegalStateException("任务配置已变化");
        p = transition(p, approved ? "APPROVED" : "REJECTED", actor, null);
        replace(p);
        return view(p);
    }

    public synchronized ParityService.Request claimRepair(String taskId, String id, boolean confirmed) {
        return claimRepair(taskId, id, confirmed, "APPROVED");
    }

    public record DirectRepairClaim(String planId, ParityService.Request request) {}

    public synchronized DirectRepairClaim claimDirectRepair(String taskId, String actor, DirectRepairInput input) {
        if (input == null || !input.confirmQuiesced()) throw new IllegalArgumentException("请确认已停止相关任务和外部写入");
        var plan = createFromPreview(taskId, actor, new PlanInput(input.previewId(), input.keys()));
        return new DirectRepairClaim(plan.id(), claimRepair(taskId, plan.id(), true, "PENDING"));
    }

    private ParityService.Request claimRepair(String taskId, String id, boolean confirmed, String requiredState) {
        var p = get(taskId, id);
        if (!confirmed || !requiredState.equals(view(p).state)) throw new IllegalStateException("补数记录已失效或未确认停写");
        if (!context(taskId).fingerprint.equals(p.fingerprint)) throw new IllegalStateException("任务配置已变化");
        replace(transition(p, "EXECUTING", p.approver, null));
        var r = p.request;
        return r.withRepair(r.keys(), r.expected(), true);
    }

    public synchronized PlanView finishRepair(String taskId, String id, ParityService.RepairResult result) {
        var p = get(taskId, id);
        if (!"EXECUTING".equals(p.state)) throw new IllegalStateException("计划未执行");
        p = transition(p, result == null ? "UNKNOWN" : result.state().name(), p.approver, result);
        replace(p);
        return view(p);
    }
}
