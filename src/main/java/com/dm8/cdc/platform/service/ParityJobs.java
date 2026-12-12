package com.dm8.cdc.platform.service;

import java.sql.SQLException;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CancellationException;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

public final class ParityJobs implements AutoCloseable {
    public enum State {
        QUEUED,
        RUNNING,
        CANCELLING,
        CANCELLED,
        COMPLETED,
        FAILED
    }

    public record View(
            String id,
            State state,
            long sourceRows,
            long targetRows,
            long elapsedMs,
            QualityCenter.ManualPreview preview,
            String error) {}

    private static final int MAX_JOBS = 16;
    private static final long RETENTION = Duration.ofMinutes(15).toMillis();
    private final Map<String, Job> jobs = new LinkedHashMap<>();
    private final ThreadPoolExecutor pool =
            new ThreadPoolExecutor(1, 1, 0, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(8), runnable -> {
                var thread = new Thread(runnable, "manual-parity-scan");
                thread.setDaemon(true);
                return thread;
            });
    private final QualityCenter quality;
    private final Semaphore scanSlots;

    public ParityJobs(QualityCenter quality, Semaphore scanSlots) {
        this.quality = quality;
        this.scanSlots = scanSlots;
    }

    public synchronized View submit(String task, String actor, ParityService.Request request) {
        if (request == null) throw new IllegalArgumentException("缺少对账参数");
        removeExpired();
        while (jobs.size() >= MAX_JOBS) {
            var expired =
                    jobs.values().stream().filter(job -> job.finishedAt != 0).findFirst();
            if (expired.isEmpty()) throw new RejectedExecutionException("对账队列已满");
            jobs.remove(expired.get().id);
        }
        var job = new Job(task, actor, request.withRepair(null, null, false));
        pool.execute(job);
        jobs.put(job.id, job);
        return job.view();
    }

    public synchronized View status(String task, String actor, String id) {
        return ownedJob(task, actor, id).view();
    }

    public synchronized View cancel(String task, String actor, String id) {
        var job = ownedJob(task, actor, id);
        if (job.finishedAt != 0) return job.view();
        if (pool.remove(job)) job.finish(State.CANCELLED);
        else {
            job.state = State.CANCELLING;
            if (job.thread != null) job.thread.interrupt();
        }
        return job.view();
    }

    private Job ownedJob(String task, String actor, String id) {
        removeExpired();
        var job = jobs.get(id);
        if (job == null || !job.task.equals(task) || !job.actor.equalsIgnoreCase(actor))
            throw new IllegalArgumentException("对账作业不存在或结果已过期");
        return job;
    }

    private void removeExpired() {
        long now = System.currentTimeMillis();
        jobs.values().removeIf(job -> job.finishedAt != 0 && now - job.finishedAt >= RETENTION);
    }

    @Override
    public synchronized void close() {
        for (Runnable pending : pool.shutdownNow()) {
            ((Job) pending).finish(State.CANCELLED);
        }
        for (var job : jobs.values()) {
            if (job.finishedAt == 0) job.state = State.CANCELLING;
        }
    }

    private final class Job implements Runnable {
        private final String id = UUID.randomUUID().toString();
        private final String task;
        private final String actor;
        private final ParityService.Request request;
        private final long submittedAt = System.currentTimeMillis();
        private State state = State.QUEUED;
        private long sourceRows, targetRows, finishedAt;
        private Thread thread;
        private QualityCenter.ManualPreview preview;
        private String error;

        private Job(String task, String actor, ParityService.Request request) {
            this.task = task;
            this.actor = actor;
            this.request = request;
        }

        @Override
        public void run() {
            synchronized (ParityJobs.this) {
                if (state == State.CANCELLING) {
                    finish(State.CANCELLED);
                    return;
                }
                thread = Thread.currentThread();
            }
            boolean acquired = false;
            try {
                scanSlots.acquire();
                acquired = true;
                synchronized (ParityJobs.this) {
                    if (state == State.CANCELLING) throw new CancellationException();
                    state = State.RUNNING;
                }
                var result = quality.checkPreview(task, request, actor, (left, right) -> {
                    synchronized (ParityJobs.this) {
                        if (state == State.CANCELLING) throw new CancellationException();
                        sourceRows = left;
                        targetRows = right;
                    }
                });
                synchronized (ParityJobs.this) {
                    if (state == State.CANCELLING) finish(State.CANCELLED);
                    else {
                        preview = result;
                        finish(State.COMPLETED);
                    }
                }
            } catch (Exception e) {
                synchronized (ParityJobs.this) {
                    if (state == State.CANCELLING
                            || e instanceof InterruptedException
                            || e instanceof CancellationException) {
                        finish(State.CANCELLED);
                    } else {
                        error = e instanceof SQLException
                                ? "数据库对账失败，请检查连接和表结构"
                                : e instanceof IllegalArgumentException || e instanceof IllegalStateException
                                        ? e.getMessage()
                                        : "对账失败";
                        finish(State.FAILED);
                    }
                }
            } finally {
                if (acquired) scanSlots.release();
            }
        }

        private void finish(State finalState) {
            state = finalState;
            finishedAt = System.currentTimeMillis();
            thread = null;
        }

        private View view() {
            return new View(
                    id,
                    state,
                    sourceRows,
                    targetRows,
                    (finishedAt == 0 ? System.currentTimeMillis() : finishedAt) - submittedAt,
                    preview,
                    error);
        }
    }
}
