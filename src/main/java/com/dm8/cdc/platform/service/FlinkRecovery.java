package com.dm8.cdc.platform.service;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Optional;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import org.apache.flink.cdc.common.pipeline.PipelineOptions;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.ExternalizedCheckpointRetention;
import org.apache.flink.configuration.RestartStrategyOptions;
import org.apache.flink.configuration.StateRecoveryOptions;
import org.apache.flink.core.execution.CheckpointingMode;

/**
 * 内置 MiniCluster 作业的公共 Flink 配置、有界重启策略与外部化检查点的保留/恢复。
 *
 * <p>检查点目录布局由 Flink 决定：{@code <dir>/<32 位 JobID>/chk-<N>/_metadata}。只有写出非空
 * {@code _metadata} 的 {@code chk-N} 才是完成的检查点；进程被杀时残留的半成品目录会被忽略。
 */
public final class FlinkRecovery {

    /** Flink CDC composer 仅在设置该前缀时为 source / schema / transform / partition / sink 分配固定 uid。 */
    public static final String OPERATOR_UID_PREFIX = "dm8cdc";

    public static final int RETAINED_CHECKPOINTS = 3;
    public static final int MAX_RESTART_ATTEMPTS = 10;

    private static final Pattern JOB_DIR = Pattern.compile("[0-9a-f]{32}");
    private static final Pattern CHECKPOINT_DIR = Pattern.compile("chk-(\\d+)");
    private static final String METADATA_FILE = "_metadata";

    private FlinkRecovery() {}

    /** 一个已完成、可用于恢复的外部化检查点。 */
    public record RetainedCheckpoint(long id, Path directory, long completedAt) {}

    /**
     * 控制台与命令行作业共用的 Flink 配置：默认 10s（CDC_CHECKPOINT_INTERVAL_MS 可配置）EXACTLY_ONCE 检查点、parent-first 类加载、
     * 指数退避且最多 {@value #MAX_RESTART_ATTEMPTS} 次的重启策略（稳定运行 1 小时后计数清零）。
     * 超过次数后作业进入 FAILED，异常根因由调用方展示。
     */
    public static Configuration jobConfiguration() {
        Configuration cfg = new Configuration();
        cfg.set(
                CheckpointingOptions.CHECKPOINTING_INTERVAL,
                checkpointInterval(System.getenv("CDC_CHECKPOINT_INTERVAL_MS")));
        cfg.set(CheckpointingOptions.CHECKPOINTING_CONSISTENCY_MODE, CheckpointingMode.EXACTLY_ONCE);
        cfg.setString("classloader.resolve-order", "parent-first");
        cfg.set(RestartStrategyOptions.RESTART_STRATEGY, "exponential-delay");
        cfg.set(RestartStrategyOptions.RESTART_STRATEGY_EXPONENTIAL_DELAY_INITIAL_BACKOFF, Duration.ofSeconds(2));
        cfg.set(RestartStrategyOptions.RESTART_STRATEGY_EXPONENTIAL_DELAY_MAX_BACKOFF, Duration.ofMinutes(1));
        cfg.set(RestartStrategyOptions.RESTART_STRATEGY_EXPONENTIAL_DELAY_RESET_BACKOFF_THRESHOLD, Duration.ofHours(1));
        cfg.set(RestartStrategyOptions.RESTART_STRATEGY_EXPONENTIAL_DELAY_ATTEMPTS, MAX_RESTART_ATTEMPTS);
        return cfg;
    }

    /** Embedded jobs only; remote clusters retain their own checkpoint configuration. */
    static Duration checkpointInterval(String value) {
        if (value == null || value.isBlank()) return Duration.ofSeconds(10);
        try {
            long ms = Long.parseLong(value.trim());
            if (ms >= 1000 && ms <= 300000) return Duration.ofMillis(ms);
        } catch (NumberFormatException ignored) {
            // Reject invalid values instead of silently disabling or changing checkpoints.
        }
        throw new IllegalArgumentException("CDC_CHECKPOINT_INTERVAL_MS must be between 1000 and 300000");
    }

    /**
     * 解析 Pipeline YAML 时使用的全局配置：设置 {@code operator.uid.prefix}，使 composer 为有状态算子
     * 分配固定 uid，检查点可以映射回同一 YAML 重新编译出的作业。YAML 中显式设置的同名项优先。
     */
    public static org.apache.flink.cdc.common.configuration.Configuration pipelineConfiguration() {
        return new org.apache.flink.cdc.common.configuration.Configuration()
                .set(PipelineOptions.PIPELINE_OPERATOR_UID_PREFIX, OPERATOR_UID_PREFIX);
    }

    /**
     * 让作业把检查点写入 {@code dir} 并在取消/失败后保留；若目录中已有完成的检查点，则从最新的一个恢复。
     * 历史作业目录保留，防止增量状态引用的旧文件被删除。
     *
     * @return 本次启动将要恢复的检查点；为空表示全新启动
     */
    public static Optional<RetainedCheckpoint> enableRetainedCheckpoints(Configuration cfg, Path dir)
            throws IOException {
        Path root = dir.toAbsolutePath().normalize();
        Files.createDirectories(root);
        Optional<RetainedCheckpoint> resume = newestComplete(root);
        // Keep previous job generations: incremental state handles may reference their files.
        // Explicit position reset remains the administrator-controlled cleanup path.
        cfg.set(CheckpointingOptions.CHECKPOINT_STORAGE, "filesystem");
        cfg.set(CheckpointingOptions.CHECKPOINTS_DIRECTORY, flinkUri(root));
        cfg.set(
                CheckpointingOptions.EXTERNALIZED_CHECKPOINT_RETENTION,
                ExternalizedCheckpointRetention.RETAIN_ON_CANCELLATION);
        cfg.set(CheckpointingOptions.MAX_RETAINED_CHECKPOINTS, RETAINED_CHECKPOINTS);
        resume.ifPresent(c -> cfg.set(StateRecoveryOptions.SAVEPOINT_PATH, flinkUri(c.directory())));
        return resume;
    }

    /**
     * 返回 {@code dir} 下按完成时间优先选出的完成检查点（{@code chk-N/_metadata} 存在且非空）。
     * 扫描期间被 Flink 回收的检查点目录不计入结果。
     */
    public static Optional<RetainedCheckpoint> newestComplete(Path dir) throws IOException {
        Path root = dir.toAbsolutePath().normalize();
        if (!Files.isDirectory(root)) return Optional.empty();
        RetainedCheckpoint best = null;
        int scanned = 0;
        var order = Comparator.comparingLong(RetainedCheckpoint::completedAt).thenComparingLong(RetainedCheckpoint::id);
        try (Stream<Path> jobs = Files.list(root)) {
            for (var jobIt = jobs.iterator(); jobIt.hasNext(); ) {
                Path job = jobIt.next();
                if (++scanned > 100000)
                    throw new IOException("Local checkpoint scan exceeds 100000 entries; inspect retention");
                if (!Files.isDirectory(job)
                        || !JOB_DIR.matcher(job.getFileName().toString()).matches()) continue;
                try (Stream<Path> children = Files.list(job)) {
                    for (var it = children.iterator(); it.hasNext(); ) {
                        Path chk = it.next();
                        if (++scanned > 100000)
                            throw new IOException("Local checkpoint scan exceeds 100000 entries; inspect retention");
                        Matcher m = CHECKPOINT_DIR.matcher(chk.getFileName().toString());
                        Path metadata = chk.resolve(METADATA_FILE);
                        if (!m.matches() || m.group(1).length() > 18 || !Files.isDirectory(chk)) continue;
                        try {
                            if (Files.isRegularFile(metadata) && Files.size(metadata) > 0) {
                                var candidate = new RetainedCheckpoint(
                                        Long.parseLong(m.group(1)),
                                        chk,
                                        Files.getLastModifiedTime(metadata).toMillis());
                                if (best == null || order.compare(candidate, best) > 0) best = candidate;
                            }
                        } catch (NoSuchFileException removed) {
                            /* discarded by Flink */
                        }
                    }
                } catch (NoSuchFileException removed) {
                    /* discarded by Flink */
                }
            }
        } catch (UncheckedIOException e) {
            throw e.getCause();
        }
        return Optional.ofNullable(best);
    }

    /** 删除目录及其全部内容；目录不存在时不做任何事。 */
    public static void deleteRecursively(Path dir) throws IOException {
        if (!Files.exists(dir)) {
            return;
        }
        try (Stream<Path> walk = Files.walk(dir)) {
            for (Path p : (Iterable<Path>) walk.sorted(Comparator.reverseOrder())::iterator) {
                Files.delete(p);
            }
        } catch (UncheckedIOException e) {
            throw e.getCause();
        }
    }

    private static List<Path> jobDirectories(Path root) throws IOException {
        if (!Files.isDirectory(root)) {
            return List.of();
        }
        List<Path> result = new ArrayList<>();
        try (Stream<Path> children = Files.list(root)) {
            children.filter(p -> Files.isDirectory(p)
                            && JOB_DIR.matcher(p.getFileName().toString()).matches())
                    .forEach(result::add);
        }
        return result;
    }

    private static String flinkUri(Path path) {
        return new org.apache.flink.core.fs.Path(path.toUri()).toString();
    }
}
