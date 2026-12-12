package com.dm8.cdc.platform.service;

import com.dm8.cdc.platform.model.PlatformModels.DataSourceConfig;
import com.dm8.cdc.platform.model.PlatformModels.SyncTaskConfig;
import com.dm8.cdc.platform.store.PlatformStore;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.sql.SQLException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

public final class TableResyncJobs implements AutoCloseable {
    public record Input(
            String table,
            boolean confirmQuiesced,
            String keyFrom,
            String keyTo,
            String resumeId,
            String writeMode,
            String timeColumn,
            String from,
            String to) {
        public Input(String table, boolean confirmed, String keyFrom, String keyTo, String resumeId, String mode) {
            this(table, confirmed, keyFrom, keyTo, resumeId, mode, null, null, null);
        }

        public Input(String table, boolean confirmQuiesced) {
            this(table, confirmQuiesced, null, null, null, null);
        }

        public Input(String table, boolean confirmQuiesced, String keyFrom, String keyTo, String resumeId) {
            this(table, confirmQuiesced, keyFrom, keyTo, resumeId, null);
        }
    }

    public record View(
            String id,
            String taskId,
            String table,
            String targetTable,
            String state,
            long sourceScanned,
            long targetScanned,
            long inserted,
            long updated,
            long verified,
            long elapsedMs,
            ParityService.ResyncResult result,
            String error,
            String keyFrom,
            String keyTo,
            boolean resumable,
            long batches,
            long lastBatchMs,
            long scanMs,
            long applyMs,
            long verifyMs,
            long startedAt,
            String writeMode,
            String timeColumn,
            String from,
            String to) {}

    record Saved(View view, String actor, String fingerprint, long offset, long started) {}

    private static final org.slf4j.Logger LOG = org.slf4j.LoggerFactory.getLogger(TableResyncJobs.class);
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final int HISTORY_LIMIT = 32;

    private final Map<String, Job> jobs = new LinkedHashMap<>();
    private final ExecutorService execution = Executors.newSingleThreadExecutor(r -> {
        var thread = new Thread(r, "table-resync");
        thread.setDaemon(true);
        return thread;
    });
    private final PlatformStore store;
    private final TaskRunnerService runner;
    private final ParityService parity;
    private final Path directory;
    private Job active;
    private boolean closed;

    public TableResyncJobs(Path directory, PlatformStore store, TaskRunnerService runner, ParityService parity) {
        this.directory = directory;
        this.store = store;
        this.runner = runner;
        this.parity = parity;
        restore();
    }

    public synchronized View submit(String taskId, String actor, Input input) {
        if (closed || active != null) throw new IllegalStateException("已有单表重同步正在执行");
        if (input == null
                || !input.confirmQuiesced()
                || input.table() == null
                || input.table().length() > 512) throw new IllegalArgumentException("请选择源表并确认相关同步任务和外部写入已停止");
        var task = store.findTask(taskId);
        if (task == null || task.tables == null || !task.tables.contains(input.table()))
            throw new IllegalArgumentException("请选择当前任务中明确配置的源表");
        if (task.postgresFencing) throw new IllegalArgumentException("带 PostgreSQL 写入围栏的任务暂不支持单表重同步");
        var source = store.findDataSource(task.sourceId);
        var target = store.findDataSource(task.sinkId);
        if (source == null || target == null) throw new IllegalArgumentException("缺少源或目标数据源");
        String route = PipelineYamlBuilder.resolveTargetTable(task, target.type, input.table());
        if (TargetRouteConflicts.check(store, task).stream()
                .anyMatch(row -> "SHARED_TARGET".equals(row.kind())
                        && route.toLowerCase(Locale.ROOT).equals(row.targetTable())))
            throw new IllegalStateException("该目标表由多个任务共享，无法安全地只从当前源表重同步");
        if (input.keyFrom() != null && input.keyFrom().length() > 160
                || input.keyTo() != null && input.keyTo().length() > 160) throw new IllegalArgumentException("主键范围过长");
        if (input.resumeId() == null
                && (input.timeColumn() != null || input.from() != null || input.to() != null)
                && (input.timeColumn() == null
                        || input.timeColumn().isBlank()
                        || input.timeColumn().length() > 128
                        || input.from() == null
                        || input.from().isBlank()
                        || input.from().length() > 64
                        || input.to() == null
                        || input.to().isBlank()
                        || input.to().length() > 64)) throw new IllegalArgumentException("按业务时间补数须填写时间字段、起点和终点");
        String fingerprint =
                TaskRunnerService.positionFingerprint(task, source, target) + "|" + task.truncateOversizedStarRocksText;
        String mode = input.writeMode() == null ? "JDBC" : input.writeMode();
        if (!"JDBC".equals(mode) && !("STREAM_LOAD".equals(mode) && "starrocks".equalsIgnoreCase(target.type)))
            throw new IllegalArgumentException("仅 StarRocks 支持 Stream Load 写入方式");
        Job job;
        if (input.resumeId() != null) {
            job = owned(taskId, actor, input.resumeId());
            if (!job.table.equals(input.table())
                    || !job.snapshot().resumable()
                    || !job.fingerprint.equals(fingerprint)
                    || !Files.isRegularFile(proofs(job))) throw new IllegalStateException("续跑范围、配置或暂存已失效，请重新扫描");
        } else {
            job = new Job(
                    UUID.randomUUID().toString(),
                    taskId,
                    actor,
                    input.table(),
                    route,
                    input.keyFrom(),
                    input.keyTo(),
                    fingerprint,
                    System.currentTimeMillis(),
                    mode,
                    input.timeColumn(),
                    input.from(),
                    input.to());
        }
        // Never perform a database mutation until the same endpoint lease as direct repair is held.
        var lease = runner.reserveRepair(source, target);
        if (!store.matchesConfiguration(task, source, target)) {
            lease.close();
            throw new IllegalStateException("任务或数据源配置已变化，请刷新后重试");
        }
        try {
            if (input.resumeId() != null) job.restart();
            persist(job);
            execution.execute(() -> run(job, lease, task, source, target));
        } catch (RuntimeException e) {
            lease.close();
            throw e;
        }
        active = job;
        jobs.putIfAbsent(job.id, job);
        trim();
        return job.snapshot();
    }

    public synchronized View status(String task, String actor, String id) {
        return owned(task, actor, id).snapshot();
    }

    public synchronized View latest(String task, String actor) {
        return jobs.values().stream()
                .filter(job -> job.task.equals(task) && job.actor.equalsIgnoreCase(actor))
                .reduce((previous, current) -> current)
                .map(Job::snapshot)
                .orElse(null);
    }

    public synchronized List<View> history(String task, String actor) {
        var entries = new java.util.ArrayList<>(jobs.values().stream()
                .filter(job -> job.task.equals(task) && job.actor.equalsIgnoreCase(actor))
                .map(Job::snapshot)
                .toList());
        java.util.Collections.reverse(entries);
        return entries;
    }

    private Path proofs(Job job) {
        return directory.resolve(job.id + ".proof");
    }

    private void persist(Job job) {
        Path temporary = null;
        try {
            Files.createDirectories(directory);
            temporary = Files.createTempFile(directory, "job-", ".tmp");
            try (var out = new java.io.FileOutputStream(temporary.toFile())) {
                out.write(JSON.writeValueAsBytes(job.saved()));
                out.getFD().sync();
            }
            Files.move(
                    temporary,
                    directory.resolve(job.id + ".json"),
                    StandardCopyOption.ATOMIC_MOVE,
                    StandardCopyOption.REPLACE_EXISTING);
        } catch (IOException e) {
            throw new UncheckedIOException("无法保存重同步进度", e);
        } finally {
            if (temporary != null) remove(temporary);
        }
    }

    private void restore() {
        if (!Files.isDirectory(directory)) return;
        try (var files = Files.list(directory)) {
            for (Path file : files.filter(path -> path.getFileName().toString().matches("[0-9a-f-]{36}\\.json"))
                    .toList()) {
                try {
                    var saved = JSON.readValue(file.toFile(), Saved.class);
                    var job = new Job(saved);
                    if (!file.getFileName().toString().equals(UUID.fromString(job.id) + ".json")) continue;
                    jobs.put(job.id, job);
                } catch (IOException | RuntimeException ignored) {
                    // A damaged record does not hide other jobs.
                }
            }
            var sorted = jobs.values().stream()
                    .sorted(java.util.Comparator.comparingLong(job -> job.started))
                    .toList();
            jobs.clear();
            sorted.forEach(job -> jobs.put(job.id, job));
            trim();
        } catch (IOException e) {
            throw new UncheckedIOException("无法读取重同步历史", e);
        }
    }

    synchronized int purgeCompletedBefore(long cutoff) throws IOException {
        int count = 0;
        for (var entry : new java.util.ArrayList<>(jobs.values())) {
            var view = entry.snapshot();
            var journal = directory.resolve(entry.id + ".json");
            if (entry == active
                    || view.resumable()
                    || !java.util.Set.of("COMPLETED", "TARGET_ONLY_RETAINED", "DIFFERENCES_REMAIN")
                            .contains(view.state())
                    || !Files.isRegularFile(journal)
                    || Files.getLastModifiedTime(journal).toMillis() >= cutoff) continue;
            Files.deleteIfExists(journal);
            jobs.remove(entry.id);
            count++;
        }
        return count;
    }

    private void trim() {
        while (jobs.size() > HISTORY_LIMIT) {
            var oldest = jobs.remove(jobs.keySet().iterator().next());
            remove(proofs(oldest));
            remove(directory.resolve(oldest.id + ".json"));
        }
    }

    private static void remove(Path path) {
        try {
            Files.deleteIfExists(path);
        } catch (IOException ignored) {
        }
    }

    public synchronized View cancel(String task, String actor, String id) {
        var job = owned(task, actor, id);
        if (active == job) job.cancel = true;
        return job.snapshot();
    }

    private Job owned(String task, String actor, String id) {
        var job = jobs.get(id);
        if (job == null || !job.task.equals(task) || !job.actor.equalsIgnoreCase(actor))
            throw new IllegalArgumentException("单表重同步记录不存在或已过期");
        return job;
    }

    private void run(
            Job job,
            TaskRunnerService.RepairLease lease,
            SyncTaskConfig task,
            DataSourceConfig source,
            DataSourceConfig target) {
        String finalState = "FAILED";
        String error = null;
        ParityService.ResyncResult result = null;
        Path spool = proofs(job);
        try (lease) {
            job.checkCancelled();
            if (!store.matchesConfiguration(task, source, target))
                throw new IllegalStateException("任务或数据源配置已变化，请刷新后重试");
            // Recheck under the endpoint lease, including tasks added while the request was being admitted.
            if (TargetRouteConflicts.check(store, task).stream()
                    .anyMatch(row ->
                            "SHARED_TARGET".equals(row.kind()) && job.target.equalsIgnoreCase(row.targetTable())))
                throw new IllegalStateException("该目标表由多个任务共享");
            Files.createDirectories(directory);
            if (job.offset < 0) {
                var temporary = Files.createTempFile(directory, "proof-", ".tmp");
                try {
                    Files.move(temporary, spool, StandardCopyOption.ATOMIC_MOVE);
                } finally {
                    remove(temporary);
                }
            }
            var scope = new ParityService.Request(
                    job.table, job.timeColumn, job.from, job.to, null, null, false, job.keyFrom, job.keyTo);
            result = parity.resync(source, target, task, scope, spool, job.offset, job.writeMode, job);
            finalState = result.missingTarget() == 0 && result.contentDifferences() == 0
                    ? result.targetOnly() == 0 ? "COMPLETED" : "TARGET_ONLY_RETAINED"
                    : "DIFFERENCES_REMAIN";
        } catch (CancellationException e) {
            finalState = "CANCELLED";
        } catch (IllegalArgumentException | IllegalStateException | StarRocksResyncLoad.LoadFailure e) {
            error = e.getMessage();
        } catch (SQLException e) {
            LOG.warn("Resync {} JDBC failure: SQLSTATE={}, errorCode={}", job.id, e.getSQLState(), e.getErrorCode());
            error = e.getSQLState() != null && e.getSQLState().startsWith("08")
                    ? "数据库连接中断。连接恢复并确认停写后可续跑"
                    : "数据库读取、写入或验证失败。已确认写入的批次会保留";
        } catch (IOException | RuntimeException e) {
            error = "读取、写入或验证失败，请检查相关数据库和暂存空间。已确认写入的批次会保留";
        } finally {
            synchronized (this) {
                job.finish(finalState, result, error);
                try {
                    persist(job);
                    if (!job.snapshot().resumable()) remove(spool);
                } catch (UncheckedIOException e) {
                    LOG.error("Unable to persist final resync checkpoint for {}", job.id, e);
                } finally {
                    active = null;
                }
            }
        }
    }

    @Override
    public synchronized void close() {
        closed = true;
        if (active != null) active.cancel = true;
        execution.shutdown();
    }

    private final class Job implements ParityService.ResyncListener {
        final String id, task, actor, table, target, keyFrom, keyTo, fingerprint, writeMode, timeColumn, from, to;
        final long started;
        private long attemptStarted = System.currentTimeMillis(), phaseStarted = attemptStarted;
        private long offset = -1, batches, lastBatchMs, scanMs, applyMs, verifyMs;
        volatile boolean cancel;
        private String state = "SCANNING";
        private long sourceScanned, targetScanned, inserted, updated, verified, finished;
        private ParityService.ResyncResult result;
        private String error;

        Job(
                String id,
                String task,
                String actor,
                String table,
                String target,
                String keyFrom,
                String keyTo,
                String fingerprint,
                long started,
                String writeMode,
                String timeColumn,
                String from,
                String to) {
            this.id = id;
            this.task = task;
            this.actor = actor;
            this.table = table;
            this.target = target;
            this.keyFrom = keyFrom;
            this.keyTo = keyTo;
            this.fingerprint = fingerprint;
            this.started = started;
            this.writeMode = writeMode == null ? "JDBC" : writeMode;
            this.timeColumn = timeColumn;
            this.from = from;
            this.to = to;
        }

        Job(Saved saved) {
            this(
                    saved.view.id(),
                    saved.view.taskId(),
                    saved.actor(),
                    saved.view.table(),
                    saved.view.targetTable(),
                    saved.view.keyFrom(),
                    saved.view.keyTo(),
                    saved.fingerprint(),
                    saved.started(),
                    saved.view.writeMode(),
                    saved.view.timeColumn(),
                    saved.view.from(),
                    saved.view.to());
            View view = saved.view();
            state = switch (view.state()) {
                case "SCANNING", "APPLYING", "VERIFYING", "CANCELLING" -> "INTERRUPTED";
                default -> view.state();
            };
            finished = attemptStarted;
            attemptStarted -= view.elapsedMs();
            sourceScanned = view.sourceScanned();
            targetScanned = view.targetScanned();
            inserted = view.inserted();
            updated = view.updated();
            verified = view.verified();
            batches = view.batches();
            lastBatchMs = view.lastBatchMs();
            scanMs = view.scanMs();
            applyMs = view.applyMs();
            verifyMs = view.verifyMs();
            result = view.result();
            error = view.error();
            offset = saved.offset();
        }

        synchronized void restart() {
            state = "APPLYING";
            cancel = false;
            finished = 0;
            error = null;
            attemptStarted = phaseStarted = System.currentTimeMillis();
        }

        synchronized Saved saved() {
            return new Saved(snapshot(), actor, fingerprint, offset, started);
        }

        @Override
        public void checkCancelled() {
            if (cancel) throw new CancellationException();
        }

        @Override
        public synchronized void scanning(long left, long right) {
            sourceScanned = left;
            targetScanned = right;
        }

        @Override
        public synchronized void applying() throws IOException {
            if (offset < 0) {
                try (var channel =
                        java.nio.channels.FileChannel.open(proofs(this), java.nio.file.StandardOpenOption.WRITE)) {
                    channel.force(true);
                }
                offset = 0;
                scanMs = System.currentTimeMillis() - phaseStarted;
            }
            phaseStarted = System.currentTimeMillis();
            state = "APPLYING";
            persist(this);
        }

        @Override
        public synchronized void applied(ParityService.RepairResult batch, long next, long elapsedMs) {
            inserted += batch.inserted();
            updated += batch.updated();
            verified += batch.verified();
            offset = next;
            batches++;
            lastBatchMs = elapsedMs;
            applyMs += elapsedMs;
            persist(this);
        }

        @Override
        public synchronized void verifying() {
            state = "VERIFYING";
            phaseStarted = System.currentTimeMillis();
            persist(this);
        }

        synchronized void finish(String value, ParityService.ResyncResult outcome, String failure) {
            if ("VERIFYING".equals(state)) verifyMs = System.currentTimeMillis() - phaseStarted;
            state = value;
            result = outcome;
            error = failure;
            finished = System.currentTimeMillis();
            if (outcome != null) offset = -1;
        }

        synchronized View snapshot() {
            return new View(
                    id,
                    task,
                    table,
                    target,
                    cancel && finished == 0 ? "CANCELLING" : state,
                    sourceScanned,
                    targetScanned,
                    inserted,
                    updated,
                    verified,
                    (finished == 0 ? System.currentTimeMillis() : finished) - attemptStarted,
                    result,
                    error,
                    keyFrom,
                    keyTo,
                    finished != 0 && offset >= 0 && Files.isRegularFile(proofs(this)),
                    batches,
                    lastBatchMs,
                    scanMs,
                    applyMs,
                    verifyMs,
                    started,
                    writeMode,
                    timeColumn,
                    from,
                    to);
        }
    }
}
