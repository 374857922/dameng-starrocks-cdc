package com.dm8.cdc.platform.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.io.InputStream;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Docker 挂载目录定时扫描 CSV / Excel 自动入库服务。
 *
 * <p>面向政务内网文件汇交场景（NFS / SFTP / Docker Volume 挂载至 {@code CDC_INBOX_ROOT}）：
 * <ul>
 *   <li>严格限定所有任务子目录位于受控根目录内，彻底阻断路径穿越；
 *   <li>支持固定间隔或 5 段 UTC Cron（复用 {@link JdbcBatchSchedule}）定时扫描 {@code .csv} / {@code .xlsx} 文件；
 *   <li>按文件内容 {@code SHA-256} 持久化去重，成功文件归档至 {@code processed/}，失败文件移入 {@code failed/}。
 * </ul>
 */
public final class DirectoryWatchImportService implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(DirectoryWatchImportService.class);
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final int MAX_JOBS = 32;
    private static final int MAX_FILES_PER_SCAN = 20;
    private static final int MAX_RECENT_FILES = 30;
    private static final int MAX_DIGEST_HISTORY = 5000;

    @FunctionalInterface
    public interface FileImporter {
        void importFile(Input config, Path file) throws Exception;
    }

    public record Input(
            String name,
            String subDirectory,
            String sinkId,
            String database,
            String table,
            List<String> mapping,
            String writeMode,
            int intervalMinutes,
            String cron) {
        public Input {
            mapping = mapping == null ? List.of() : List.copyOf(mapping);
            writeMode = (writeMode == null || writeMode.isBlank())
                    ? "INSERT"
                    : writeMode.trim().toUpperCase(Locale.ROOT);
            cron = (cron == null || cron.isBlank()) ? null : cron.trim();
        }
    }

    public record ProcessedFile(String fileName, String sha256, long processedAt, String status, String message) {}

    public record Job(
            String id,
            Input config,
            boolean enabled,
            long nextAt,
            String status,
            long lastScanAt,
            int processedCount,
            int failedCount,
            String lastError,
            List<ProcessedFile> recentFiles,
            Set<String> seenDigests) {
        public Job {
            recentFiles = recentFiles == null ? List.of() : List.copyOf(recentFiles);
            seenDigests = seenDigests == null ? Set.of() : Set.copyOf(seenDigests);
        }
    }

    public record Ledger(List<Job> jobs) {}

    private final Path inboxRoot;
    private final Path ledgerFile;
    private final FileImporter importer;
    private final Map<String, Job> jobs = new LinkedHashMap<>();
    private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "inbox-watch-scheduler");
        t.setDaemon(true);
        return t;
    });
    private boolean started;
    private boolean closed;

    public DirectoryWatchImportService(Path dataDir, CsvImportService csvImport) throws IOException {
        this(resolveInboxRoot(dataDir), dataDir.resolve("inbox-watch.json"), defaultImporter(csvImport));
    }

    public DirectoryWatchImportService(Path inboxRoot, Path ledgerFile, FileImporter importer) throws IOException {
        this.inboxRoot = inboxRoot.toAbsolutePath().normalize();
        this.ledgerFile = ledgerFile;
        this.importer = importer;
        Files.createDirectories(this.inboxRoot);
        if (Files.exists(ledgerFile)) {
            Ledger ledger = JSON.readValue(ledgerFile.toFile(), Ledger.class);
            if (ledger != null && ledger.jobs() != null) {
                for (Job j : ledger.jobs()) {
                    jobs.put(j.id(), j);
                }
            }
        }
    }

    private static Path resolveInboxRoot(Path dataDir) {
        String env = System.getenv("CDC_INBOX_ROOT");
        return (env != null && !env.isBlank()) ? Path.of(env.trim()) : dataDir.resolve("inbox");
    }

    private static FileImporter defaultImporter(CsvImportService csvImport) {
        return (config, file) -> {
            var target = new CsvImportService.Target(config.sinkId(), config.database(), config.table());
            String fileName = file.getFileName().toString().toLowerCase(Locale.ROOT);
            String format = fileName.endsWith(".xlsx") ? "xlsx" : "csv";
            try (InputStream in = Files.newInputStream(file)) {
                var preview = csvImport.preview(target, "inbox-watch", in, format, null);
                List<String> effectiveMapping = config.mapping().isEmpty() ? preview.headers() : config.mapping();
                csvImport.start(
                        new CsvImportService.Start(preview.token(), effectiveMapping, config.writeMode()),
                        "inbox-watch");
            }
        };
    }

    public synchronized void start() {
        if (closed || started) return;
        started = true;
        scheduler.scheduleWithFixedDelay(this::tickSafe, 10, 15, TimeUnit.SECONDS);
    }

    public synchronized List<Job> list() {
        return List.copyOf(jobs.values());
    }

    public synchronized Job add(Input input) {
        validate(input);
        if (closed || jobs.size() >= MAX_JOBS) {
            throw new IllegalStateException("目录监听任务已达上限或服务已关闭");
        }
        resolveSubDirectory(input.subDirectory());
        long now = System.currentTimeMillis();
        long nextAt = computeNext(input, now);
        Job job = new Job(
                UUID.randomUUID().toString(), input, nextAt > 0, nextAt, "IDLE", 0L, 0, 0, null, List.of(), Set.of());
        save(job);
        return job;
    }

    public synchronized Job action(String id, String action) {
        Job job = jobs.get(id);
        if (closed || job == null) throw new IllegalArgumentException("目录监听任务不存在");
        long now = System.currentTimeMillis();
        return switch (action) {
            case "pause" -> {
                Job paused = new Job(
                        job.id(),
                        job.config(),
                        false,
                        0L,
                        "PAUSED",
                        job.lastScanAt(),
                        job.processedCount(),
                        job.failedCount(),
                        job.lastError(),
                        job.recentFiles(),
                        job.seenDigests());
                save(paused);
                yield paused;
            }
            case "resume" -> {
                long next = computeNext(job.config(), now);
                if (next <= 0) throw new IllegalArgumentException("请配置有效的间隔分钟数或 Cron 表达式");
                Job resumed = new Job(
                        job.id(),
                        job.config(),
                        true,
                        next,
                        "IDLE",
                        job.lastScanAt(),
                        job.processedCount(),
                        job.failedCount(),
                        null,
                        job.recentFiles(),
                        job.seenDigests());
                save(resumed);
                yield resumed;
            }
            case "scan" -> scanJobNow(id);
            case "delete" -> {
                Map<String, Job> next = new LinkedHashMap<>(jobs);
                next.remove(id);
                replace(next);
                yield job;
            }
            default -> throw new IllegalArgumentException("不支持的操作: " + action);
        };
    }

    /** 立即扫描一次指定目录监听任务（可供定时器和单元测试直接驱动）。 */
    public synchronized Job scanJobNow(String id) {
        Job job = jobs.get(id);
        if (job == null) throw new IllegalArgumentException("目录监听任务不存在");
        long now = System.currentTimeMillis();
        Path dir = resolveSubDirectory(job.config().subDirectory());
        Path processedDir = dir.resolve("processed");
        Path failedDir = dir.resolve("failed");
        int processedDelta = 0;
        int failedDelta = 0;
        String lastError = null;
        List<ProcessedFile> recent = new ArrayList<>(job.recentFiles());
        Set<String> seen = new HashSet<>(job.seenDigests());
        try {
            Files.createDirectories(dir);
            Files.createDirectories(processedDir);
            Files.createDirectories(failedDir);
            List<Path> candidates;
            try (var stream = Files.list(dir)) {
                candidates = stream.filter(Files::isRegularFile)
                        .filter(DirectoryWatchImportService::isSupportedDataFile)
                        .sorted(Comparator.comparing(p -> p.getFileName().toString()))
                        .limit(MAX_FILES_PER_SCAN)
                        .toList();
            }
            for (Path file : candidates) {
                String name = file.getFileName().toString();
                if (Files.size(file) > CsvImportService.MAX_UPLOAD_BYTES) {
                    failedDelta++;
                    lastError = "文件超过 32 MiB 上限: " + name;
                    moveSafe(file, failedDir.resolve(name));
                    recent.add(new ProcessedFile(name, "", now, "FAILED", lastError));
                    continue;
                }
                String digest = sha256File(file);
                if (seen.contains(digest)) {
                    moveSafe(file, processedDir.resolve(name));
                    recent.add(new ProcessedFile(name, digest, now, "SKIPPED_DUPLICATE", "文件内容 SHA-256 已入库，跳过重复导入"));
                    continue;
                }
                try {
                    importer.importFile(job.config(), file);
                    if (seen.size() < MAX_DIGEST_HISTORY) {
                        seen.add(digest);
                    }
                    processedDelta++;
                    moveSafe(file, processedDir.resolve(name));
                    recent.add(new ProcessedFile(name, digest, now, "SUCCESS", "导入成功并归档"));
                } catch (Exception e) {
                    failedDelta++;
                    lastError = e.getMessage() == null ? e.getClass().getSimpleName() : e.getMessage();
                    moveSafe(file, failedDir.resolve(name));
                    recent.add(new ProcessedFile(name, digest, now, "FAILED", lastError));
                }
            }
        } catch (IOException e) {
            failedDelta++;
            lastError = "目录扫描失败: " + e.getMessage();
        }
        List<ProcessedFile> boundedRecent = recent.size() <= MAX_RECENT_FILES
                ? recent
                : recent.subList(recent.size() - MAX_RECENT_FILES, recent.size());
        long nextAt = job.enabled() ? computeNext(job.config(), now) : 0L;
        Job updated = new Job(
                job.id(),
                job.config(),
                job.enabled(),
                nextAt,
                lastError == null ? "SUCCESS" : "PARTIAL_ERROR",
                now,
                job.processedCount() + processedDelta,
                job.failedCount() + failedDelta,
                lastError,
                boundedRecent,
                seen);
        save(updated);
        return updated;
    }

    private void tickSafe() {
        try {
            long now = System.currentTimeMillis();
            List<String> due;
            synchronized (this) {
                if (closed) return;
                due = jobs.values().stream()
                        .filter(j -> j.enabled() && j.nextAt() > 0 && j.nextAt() <= now)
                        .map(Job::id)
                        .toList();
            }
            for (String id : due) {
                if (closed) break;
                scanJobNow(id);
            }
        } catch (Exception e) {
            LOG.warn("Inbox watch tick error: {}", e.getMessage());
        }
    }

    public Path resolveSubDirectory(String subDir) {
        if (subDir == null
                || subDir.isBlank()
                || subDir.contains("..")
                || subDir.startsWith("/")
                || subDir.startsWith("\\")) {
            throw new IllegalArgumentException("子目录路径非法（不允许绝对路径或 ..）: " + subDir);
        }
        if (!subDir.matches("[A-Za-z0-9_/-]{1,128}")) {
            throw new IllegalArgumentException("子目录仅允许字母、数字、下划线、短横线和斜杠");
        }
        Path resolved = inboxRoot.resolve(subDir).normalize();
        if (!resolved.startsWith(inboxRoot) || resolved.equals(inboxRoot)) {
            throw new IllegalArgumentException("子目录越界");
        }
        return resolved;
    }

    private static void validate(Input input) {
        if (input == null
                || input.name() == null
                || input.name().isBlank()
                || input.name().length() > 128
                || input.sinkId() == null
                || input.sinkId().isBlank()
                || input.table() == null
                || input.table().isBlank()) {
            throw new IllegalArgumentException("目录监听配置缺少名称、目标数据源或目标表");
        }
        if (input.intervalMinutes() < 0 || input.intervalMinutes() > 1440) {
            throw new IllegalArgumentException("扫描间隔须在 0~1440 分钟之间");
        }
        if (input.cron() != null) {
            if (input.intervalMinutes() != 0) throw new IllegalArgumentException("Cron 表达式与固定间隔互斥");
            JdbcBatchSchedule.next(input.cron(), System.currentTimeMillis());
        }
    }

    private static long computeNext(Input config, long now) {
        if (config.cron() != null) return JdbcBatchSchedule.next(config.cron(), now);
        return config.intervalMinutes() > 0 ? now + TimeUnit.MINUTES.toMillis(config.intervalMinutes()) : 0L;
    }

    private static boolean isSupportedDataFile(Path path) {
        String lower = path.getFileName().toString().toLowerCase(Locale.ROOT);
        return !lower.startsWith(".") && (lower.endsWith(".csv") || lower.endsWith(".xlsx"));
    }

    private static String sha256File(Path file) throws IOException {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            try (InputStream in = Files.newInputStream(file)) {
                byte[] buf = new byte[8192];
                int n;
                while ((n = in.read(buf)) > 0) {
                    md.update(buf, 0, n);
                }
            }
            return HexFormat.of().formatHex(md.digest());
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    private static void moveSafe(Path src, Path dst) throws IOException {
        try {
            Files.move(src, dst, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        } catch (IOException fallback) {
            Files.move(src, dst, StandardCopyOption.REPLACE_EXISTING);
        }
    }

    private void save(Job job) {
        Map<String, Job> next = new LinkedHashMap<>(jobs);
        next.put(job.id(), job);
        replace(next);
    }

    private void replace(Map<String, Job> next) {
        try {
            Files.createDirectories(ledgerFile.getParent());
            Path tmp = Files.createTempFile(ledgerFile.getParent(), "inbox-watch-", ".tmp");
            try {
                JSON.writeValue(tmp.toFile(), new Ledger(List.copyOf(next.values())));
                try (FileChannel ch = FileChannel.open(tmp, StandardOpenOption.WRITE)) {
                    ch.force(true);
                }
                Files.move(tmp, ledgerFile, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            } finally {
                Files.deleteIfExists(tmp);
            }
        } catch (IOException e) {
            throw new IllegalStateException("无法持久化目录监听任务状态", e);
        }
        jobs.clear();
        jobs.putAll(next);
    }

    @Override
    public synchronized void close() {
        closed = true;
        scheduler.shutdownNow();
    }
}
