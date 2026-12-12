package com.dm8.cdc.platform.service;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Duration;
import java.util.HexFormat;
import java.util.Optional;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * StarRocks 写入围栏（Fencing）与确定性 Epoch Stream Load 标签治理。
 *
 * <p>StarRocks Stream Load 本身不提供跨语句的 {@code SELECT ... FOR UPDATE} 交互式行锁事务，因此通过三层机制防止多实例/慢节点脑裂写入：
 * <ol>
 *   <li><b>外部单调递增 Epoch 租约：</b>复用 {@link PostgresTaskLease}（基于数据库时钟 {@code clock_timestamp()}）为每次执行颁发唯一、严格递增的 {@code epoch}。
 *   <li><b>Epoch 绑定 Stream Load 标签前缀：</b>所有 Stream Load 标签强制使用 {@code dsp_<16位任务摘要>_e<epoch>_<8位运行ID>}，严格满足 StarRocks 128 字符标签上限与字符集约束。
 *   <li><b>受控切换/迁移清理：</b>切换或故障恢复时，可通过 {@link #buildCancelStaleLoadSql} 与 {@link #buildInspectLoadSql} 精确识别并中止旧 Epoch 残留的在途导入任务，且租约续期一旦失联即触发 fail-closed 停机回调。
 * </ol>
 */
public final class StarRocksFencing {

    private static final int MAX_LABEL_LENGTH = 128;
    private static final Pattern SAFE_IDENTIFIER = Pattern.compile("^[A-Za-z_][A-Za-z0-9_]{0,63}$");
    private static final Pattern EPOCH_LABEL =
            Pattern.compile("^dsp_([0-9a-f]{16})_e([1-9][0-9]{0,17})_([0-9a-f]{8})(?:_[A-Za-z0-9_-]{1,64})?$");

    private StarRocksFencing() {}

    /** 一次受围栏保护的 StarRocks 执行凭证。 */
    public record Fence(String taskKey, UUID owner, long epoch, String labelPrefix) {
        public Fence {
            if (taskKey == null || taskKey.isBlank()) {
                throw new IllegalArgumentException("taskKey 不能为空");
            }
            if (owner == null) {
                throw new IllegalArgumentException("owner 不能为空");
            }
            if (epoch <= 0) {
                throw new IllegalArgumentException("epoch 必须为正整数");
            }
            if (labelPrefix == null
                    || labelPrefix.length() > MAX_LABEL_LENGTH
                    || !EPOCH_LABEL.matcher(labelPrefix).matches()) {
                throw new IllegalArgumentException("非法的 StarRocks 围栏标签前缀: " + labelPrefix);
            }
        }

        /** 为当前 Epoch 下的单个批次生成确定性完整 Stream Load 标签。 */
        public String batchLabel(long sequence) {
            if (sequence <= 0) {
                throw new IllegalArgumentException("批次序号必须为正整数");
            }
            String full = labelPrefix + "_" + sequence;
            if (full.length() > MAX_LABEL_LENGTH) {
                throw new IllegalArgumentException("StarRocks Stream Load 标签超过 128 字符上限");
            }
            return full;
        }
    }

    /** 从 Stream Load 标签中解析出的任务摘要与 Epoch。 */
    public record ParsedLabel(String taskHash, long epoch, String runId) {}

    /** 计算 16 位十六进制任务摘要，避免原始任务 ID 含特殊字符或过长。 */
    public static String taskHash(String taskId) {
        if (taskId == null || taskId.isBlank()) {
            throw new IllegalArgumentException("taskId 不能为空");
        }
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256").digest(taskId.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(digest, 0, 8);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    /** 生成与 PostgreSQL 租约表兼容的 StarRocks 任务租约键。 */
    public static String leaseKey(String taskId) {
        return "sr:" + taskHash(taskId);
    }

    /** 为指定任务与 Epoch 构造确定性 Stream Load 标签前缀。 */
    public static String labelPrefix(String taskId, long epoch, String runIdHex8) {
        if (epoch <= 0) {
            throw new IllegalArgumentException("epoch 必须大于 0");
        }
        if (runIdHex8 == null || !runIdHex8.matches("[0-9a-f]{8}")) {
            throw new IllegalArgumentException("runId 必须为 8 位小写十六进制");
        }
        return "dsp_" + taskHash(taskId) + "_e" + epoch + "_" + runIdHex8;
    }

    /** 解析 StarRocks 围栏标签；非本协议格式的标签返回 empty。 */
    public static Optional<ParsedLabel> parseLabel(String label) {
        if (label == null || label.isEmpty() || label.length() > MAX_LABEL_LENGTH) {
            return Optional.empty();
        }
        Matcher m = EPOCH_LABEL.matcher(label);
        if (!m.matches()) {
            return Optional.empty();
        }
        try {
            long epoch = Long.parseLong(m.group(2));
            return Optional.of(new ParsedLabel(m.group(1), epoch, m.group(3)));
        } catch (NumberFormatException e) {
            return Optional.empty();
        }
    }

    /** 判断某条 Stream Load 标签是否属于指定任务且已过期（旧 Epoch）。 */
    public static boolean isStaleLabel(String taskId, long currentEpoch, String label) {
        if (currentEpoch <= 0) {
            throw new IllegalArgumentException("currentEpoch 必须大于 0");
        }
        String expectedHash = taskHash(taskId);
        return parseLabel(label)
                .filter(parsed -> parsed.taskHash().equals(expectedHash))
                .map(parsed -> parsed.epoch() < currentEpoch)
                .orElse(false);
    }

    /** 生成用于中止旧 Epoch 在途导入的安全 StarRocks SQL。 */
    public static String buildCancelStaleLoadSql(String database, String taskId, long staleEpoch) {
        validateIdentifier(database, "database");
        if (staleEpoch <= 0) {
            throw new IllegalArgumentException("staleEpoch 必须大于 0");
        }
        String pattern = "dsp_" + taskHash(taskId) + "_e" + staleEpoch + "_%";
        return "CANCEL LOAD FROM `" + database + "` WHERE LABEL LIKE '" + pattern + "'";
    }

    /** 生成用于核对指定标签前缀导入回执的安全 StarRocks SQL。 */
    public static String buildInspectLoadSql(String database, String labelPrefix) {
        validateIdentifier(database, "database");
        if (labelPrefix == null || !EPOCH_LABEL.matcher(labelPrefix).matches()) {
            throw new IllegalArgumentException("非法的标签前缀: " + labelPrefix);
        }
        return "SHOW LOAD FROM `" + database + "` WHERE LABEL LIKE '" + labelPrefix + "%'";
    }

    /** 生成用于核对某任务全部围栏导入回执的安全 StarRocks SQL（按任务摘要前缀过滤）。 */
    public static String buildInspectTaskLoadsSql(String database, String taskId) {
        validateIdentifier(database, "database");
        return "SHOW LOAD FROM `" + database + "` WHERE LABEL LIKE 'dsp_" + taskHash(taskId) + "_%'";
    }

    private static void validateIdentifier(String value, String name) {
        if (value == null || !SAFE_IDENTIFIER.matcher(value).matches()) {
            throw new IllegalArgumentException("非法的 StarRocks 标识符 " + name + ": " + value);
        }
    }

    /**
     * 基于 PostgreSQL 协调库的 StarRocks 围栏租约会话。
     * 任一续期失败或失联立即触发 {@code onLost} 回调（fail-closed）并停止续期。
     */
    public static final class LeaseSession implements AutoCloseable {
        private static final String DEFAULT_SCHEMA = "public";
        private static final String DEFAULT_TABLE = "datasyncpilot_task_lease";
        private static final Duration DEFAULT_TTL = Duration.ofSeconds(30);

        private final PostgresTaskLease lease;
        private final String url;
        private final String user;
        private final String password;
        private final Runnable onLost;
        private final PostgresTaskLease.Grant grant;
        private final Fence fence;
        private final ScheduledExecutorService renewer = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "starrocks-fence-renew");
            t.setDaemon(true);
            return t;
        });
        private final AtomicBoolean closed = new AtomicBoolean();
        private volatile String state = "HELD";

        public LeaseSession(String coordJdbcUrl, String user, String password, String taskId, Runnable onLost)
                throws SQLException {
            this(coordJdbcUrl, user, password, taskId, onLost, DEFAULT_SCHEMA, DEFAULT_TABLE, DEFAULT_TTL);
        }

        public LeaseSession(
                String coordJdbcUrl,
                String user,
                String password,
                String taskId,
                Runnable onLost,
                String schema,
                String table,
                Duration ttl)
                throws SQLException {
            this.lease = new PostgresTaskLease(schema, table);
            this.url = coordJdbcUrl;
            this.user = user;
            this.password = password;
            this.onLost = onLost == null ? () -> {} : onLost;
            String key = leaseKey(taskId);
            UUID owner = UUID.randomUUID();
            try (Connection c = connect()) {
                this.grant = lease.acquire(c, key, owner, ttl)
                        .orElseThrow(() -> new SQLException("StarRocks 任务租约已被占用，请确认原实例已停止或等待租约过期"));
            } catch (SQLException | RuntimeException e) {
                renewer.shutdownNow();
                throw e;
            }
            String runId = UUID.randomUUID().toString().replace("-", "").substring(0, 8);
            this.fence = new Fence(key, owner, grant.epoch(), labelPrefix(taskId, grant.epoch(), runId));
            long periodSec = Math.max(1L, ttl.toSeconds() / 6L);
            renewer.scheduleWithFixedDelay(() -> renew(ttl), periodSec, periodSec, TimeUnit.SECONDS);
        }

        private Connection connect() throws SQLException {
            Properties p = new Properties();
            p.setProperty("user", user == null ? "" : user);
            p.setProperty("password", password == null ? "" : password);
            p.setProperty("connectTimeout", "5");
            p.setProperty("socketTimeout", "8");
            p.setProperty("loginTimeout", "5");
            Connection c = DriverManager.getConnection(url, p);
            try (var st = c.createStatement()) {
                st.execute("SET lock_timeout='5s'");
                st.execute("SET statement_timeout='7s'");
                return c;
            } catch (SQLException e) {
                c.close();
                throw e;
            }
        }

        public Fence fence() {
            return fence;
        }

        public String state() {
            return state;
        }

        private void renew(Duration ttl) {
            if (closed.get()) return;
            try (Connection c = connect()) {
                if (lease.renew(c, grant, ttl).isEmpty()) {
                    throw new SQLException("StarRocks fencing lease lost");
                }
            } catch (Exception e) {
                if (closed.compareAndSet(false, true)) {
                    state = "LOST";
                    renewer.shutdown();
                    onLost.run();
                }
            }
        }

        @Override
        public void close() {
            if (closed.compareAndSet(false, true)) {
                state = "STOPPED";
                renewer.shutdownNow();
            }
        }
    }
}
