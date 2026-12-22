package com.dm8.cdc.platform.service;

import java.io.EOFException;
import java.net.ConnectException;
import java.net.NoRouteToHostException;
import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.net.UnknownHostException;
import java.net.http.HttpTimeoutException;
import java.nio.channels.ClosedChannelException;
import java.sql.SQLNonTransientConnectionException;
import java.sql.SQLRecoverableException;
import java.sql.SQLTimeoutException;
import java.sql.SQLTransientException;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.ThreadLocalRandom;

/**
 * 同步任务可恢复故障判定与持久化指数退避策略。
 *
 * <p>当 Flink 作业内部 10 次短重启耗尽（或启动阶段遭遇网络/目的库闪断）进入 {@code FAILED} 后，
 * 由外层调度器按指数退避（默认 {@code 60s -> 120s -> 240s -> 480s -> 960s -> 1800s}，后续每 30 分钟持续探测）
 * 自动断点续传，直至网络/目的库恢复或运维人员显式停止任务。
 */
public final class TaskAutoHealPolicy {

    public static final long DEFAULT_INITIAL_DELAY_MS = 60_000L;
    public static final long DEFAULT_MAX_DELAY_MS = 30L * 60_000L;
    public static final long DEFAULT_STABLE_RESET_MS = 10L * 60_000L;

    private static final List<String> FATAL_CLASS_NAMES = List.of(
            "ValidationException",
            "SecurityException",
            "IllegalArgumentException",
            "ClassNotFoundException",
            "NoClassDefFoundError",
            "NoSuchMethodError",
            "OutOfMemoryError",
            "StackOverflowError");

    private static final List<String> FATAL_KEYWORDS = List.of(
            "access denied",
            "login failed",
            "authentication failed",
            "password authentication failed",
            "permission denied",
            "insufficient privileges",
            "ora-01017",
            "unknown column",
            "doesn't exist",
            "does not exist",
            "table not found",
            "invalid object name",
            "表不存在",
            "缺少主键",
            "无主键",
            "schema mismatch",
            "incompatible",
            "sql server agent is not running",
            "lease conflict",
            "fencing");

    private static final List<String> RECOVERABLE_CLASS_NAMES = List.of(
            "HttpHostConnectException",
            "ConnectTimeoutException",
            "NoHttpResponseException",
            "ConnectionClosedException",
            "CommunicationsException",
            "CJCommunicationsException");

    private static final List<String> RECOVERABLE_KEYWORDS = List.of(
            "connection refused",
            "connection reset",
            "broken pipe",
            "read timed out",
            "connect timed out",
            "connection timed out",
            "timed out",
            "network is unreachable",
            "no route to host",
            "temporary failure in name resolution",
            "unknown host",
            "communications link failure",
            "connection is closed",
            "the connection has been closed",
            "socket closed",
            "unexpected end of stream",
            "premature eof",
            "too many connections",
            "unable to acquire jdbc connection",
            "lock wait timeout",
            "deadlock",
            "server is shutting down",
            "the database system is starting up",
            "502 bad gateway",
            "503 service unavailable",
            "504 gateway timeout",
            "service unavailable",
            "temporarily unavailable",
            "failed to connect",
            "cannot connect",
            "connect to ",
            "no alive backend",
            "backend not found",
            "stream load failed");

    private final boolean enabled;
    private final long initialDelayMs;
    private final long maxDelayMs;
    private final long stableResetMs;

    public TaskAutoHealPolicy(boolean enabled, long initialDelayMs, long maxDelayMs, long stableResetMs) {
        this.enabled = enabled;
        this.initialDelayMs = Math.max(1_000L, initialDelayMs);
        this.maxDelayMs = Math.max(this.initialDelayMs, maxDelayMs);
        this.stableResetMs = Math.max(10_000L, stableResetMs);
    }

    public static TaskAutoHealPolicy fromEnvironment() {
        String enabledRaw = System.getenv("CDC_AUTO_HEAL_ENABLED");
        boolean enabled = enabledRaw == null
                || (!"false".equalsIgnoreCase(enabledRaw.trim()) && !"0".equals(enabledRaw.trim()));
        long initialSec = parseLongEnv("CDC_AUTO_HEAL_INITIAL_DELAY_SEC", DEFAULT_INITIAL_DELAY_MS / 1000, 5, 3600);
        long maxSec = parseLongEnv("CDC_AUTO_HEAL_MAX_DELAY_SEC", DEFAULT_MAX_DELAY_MS / 1000, initialSec, 86400);
        long stableSec = parseLongEnv("CDC_AUTO_HEAL_STABLE_RESET_SEC", DEFAULT_STABLE_RESET_MS / 1000, 30, 86400);
        return new TaskAutoHealPolicy(enabled, initialSec * 1000L, maxSec * 1000L, stableSec * 1000L);
    }

    private static long parseLongEnv(String name, long defaultVal, long min, long max) {
        String raw = System.getenv(name);
        if (raw == null || raw.isBlank()) {
            return defaultVal;
        }
        try {
            long parsed = Long.parseLong(raw.trim());
            return Math.max(min, Math.min(max, parsed));
        } catch (NumberFormatException ignored) {
            return defaultVal;
        }
    }

    public boolean enabled() {
        return enabled;
    }

    public long initialDelayMs() {
        return initialDelayMs;
    }

    public long maxDelayMs() {
        return maxDelayMs;
    }

    public long stableResetMs() {
        return stableResetMs;
    }

    /** 计算第 {@code attempt} 次（从 1 开始）退避等待时长，带 0%~10% 正向随机抖动防止多任务惊群。 */
    public long nextDelayMs(int attempt) {
        return nextDelayMs(attempt, ThreadLocalRandom.current().nextDouble());
    }

    /** 确定性退避计算（供单元测试校验）：{@code jitterUnit} 取值 [0.0, 1.0)。 */
    public long nextDelayMs(int attempt, double jitterUnit) {
        int exp = Math.max(0, Math.min(20, attempt - 1));
        long factor = 1L << exp;
        long base = (initialDelayMs > maxDelayMs / factor) ? maxDelayMs : initialDelayMs * factor;
        base = Math.min(base, maxDelayMs);
        double clamped = Math.max(0.0, Math.min(1.0, jitterUnit));
        long jitter = (long) (base * 0.10 * clamped);
        return Math.min(maxDelayMs, base + jitter);
    }

    /**
     * 判断故障是否属于可恢复的临时网络或目的库/源库异常。
     * 配置、权限、缺列、位点过期等致命错误一律返回 {@code false}，避免无意义空转。
     */
    public boolean isRecoverable(Throwable error, String errorMessage) {
        boolean sawRecoverable = false;
        if (errorMessage != null && !errorMessage.isBlank()) {
            String lower = errorMessage.toLowerCase(Locale.ROOT);
            if (isFatalMessage(lower)) {
                return false;
            }
            if (isRecoverableMessage(lower)) {
                sawRecoverable = true;
            }
        }
        if (error != null) {
            Set<Throwable> seen = Collections.newSetFromMap(new IdentityHashMap<>());
            Throwable cur = error;
            while (cur != null && seen.add(cur)) {
                String simple = cur.getClass().getSimpleName();
                if (FATAL_CLASS_NAMES.contains(simple)) {
                    return false;
                }
                String msg = cur.getMessage();
                if (msg != null && !msg.isBlank()) {
                    String lower = msg.toLowerCase(Locale.ROOT);
                    if (isFatalMessage(lower)) {
                        return false;
                    }
                    if (isRecoverableMessage(lower)) {
                        sawRecoverable = true;
                    }
                }
                if (isRecoverableThrowable(cur, simple)) {
                    sawRecoverable = true;
                }
                cur = cur.getCause();
            }
        }
        return sawRecoverable;
    }

    private static boolean isRecoverableThrowable(Throwable t, String simpleName) {
        if (t instanceof ConnectException
                || t instanceof SocketTimeoutException
                || t instanceof SocketException
                || t instanceof UnknownHostException
                || t instanceof NoRouteToHostException
                || t instanceof EOFException
                || t instanceof ClosedChannelException
                || t instanceof HttpTimeoutException
                || t instanceof SQLTransientException
                || t instanceof SQLRecoverableException
                || t instanceof SQLNonTransientConnectionException
                || t instanceof SQLTimeoutException) {
            return true;
        }
        return RECOVERABLE_CLASS_NAMES.contains(simpleName);
    }

    private static boolean isFatalMessage(String lower) {
        for (String kw : FATAL_KEYWORDS) {
            if (lower.contains(kw)) {
                return true;
            }
        }
        return (lower.contains("binlog") && lower.contains("purged"))
                || (lower.contains("wal") && lower.contains("removed"))
                || ((lower.contains("lsn") || lower.contains("scn")) && lower.contains("expired"));
    }

    private static boolean isRecoverableMessage(String lower) {
        for (String kw : RECOVERABLE_KEYWORDS) {
            if (lower.contains(kw)) {
                return true;
            }
        }
        return false;
    }
}
