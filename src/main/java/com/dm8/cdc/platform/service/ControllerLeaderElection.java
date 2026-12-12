package com.dm8.cdc.platform.service;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Optional;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 多控制器高可用（Active / Standby）选主服务。
 *
 * <p>基于 PostgreSQL {@link PostgresTaskLease}（数据库单调时钟 {@code clock_timestamp()} + 严格递增 {@code epoch}），
 * 面向政务内网无外部依赖场景（搭配内网 Nginx / Keepalived / LVS）：
 * <ul>
 *   <li>仅当 {@code CDC_HA_ENABLED=true} 且配置了 {@code CDC_META_DB_URL} 时启用多控制器选主；否则默认单机模式始终为 {@code LEADER}。
 *   <li>获取主节点租约时触发 {@code onBecomeLeader}（重载共享元数据库状态并拉起后台调度器）。
 *   <li>续期失败、租约过期或节点停机时立即切回 {@code STANDBY} 并触发 {@code onLoseLeadership}（fail-closed，防止脑裂双写）。
 * </ul>
 */
public final class ControllerLeaderElection implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(ControllerLeaderElection.class);
    public static final String LEADER_LEASE_KEY = "controller:leader";

    public record Status(boolean haEnabled, String role, String nodeId, long epoch, long lastTransitionAt) {
        public boolean isLeader() {
            return "LEADER".equals(role);
        }
    }

    /** 可插拔租约后端（生产默认 PostgreSQL，单测可注入内存实现）。 */
    public interface LeaseBackend {
        Optional<PostgresTaskLease.Grant> acquire(String key, UUID owner, Duration ttl) throws SQLException;

        Optional<PostgresTaskLease.Grant> renew(PostgresTaskLease.Grant existing, Duration ttl) throws SQLException;

        boolean release(PostgresTaskLease.Grant existing) throws SQLException;
    }

    private final boolean haEnabled;
    private final String nodeId;
    private final UUID ownerId;
    private final Duration leaseTtl;
    private final LeaseBackend backend;
    private final Runnable onBecomeLeader;
    private final Runnable onLoseLeadership;
    private final ScheduledExecutorService scheduler;
    private final AtomicBoolean started = new AtomicBoolean();
    private final AtomicBoolean closed = new AtomicBoolean();

    private volatile boolean leader;
    private volatile long epoch;
    private volatile long lastTransitionAt;
    private PostgresTaskLease.Grant activeGrant;

    /** 单机模式：始终为 LEADER，不启动外部选主线程。 */
    public static ControllerLeaderElection standalone(String nodeId) {
        String id = nodeId == null || nodeId.isBlank() ? "standalone" : nodeId.trim();
        return new ControllerLeaderElection(false, id, Duration.ofSeconds(20), null, null, null);
    }

    /** 根据环境变量自动构造单机模式或 PostgreSQL 多控制器 HA 模式。 */
    public static ControllerLeaderElection fromEnvironment(Runnable onBecomeLeader, Runnable onLoseLeadership) {
        String nodeId = envOrDefault(
                "CDC_CONTROLLER_ID", "ctrl-" + UUID.randomUUID().toString().substring(0, 8));
        if (!"true".equalsIgnoreCase(System.getenv("CDC_HA_ENABLED"))) {
            return standalone(nodeId);
        }
        String metaUrl = System.getenv("CDC_META_DB_URL");
        if (metaUrl == null || metaUrl.isBlank()) {
            throw new IllegalStateException("启用多控制器高可用（CDC_HA_ENABLED=true）必须同时配置外置 PostgreSQL 元数据库 CDC_META_DB_URL");
        }
        String user = System.getenv("CDC_META_DB_USER");
        String password = System.getenv("CDC_META_DB_PASSWORD");
        String schema = envOrDefault("CDC_META_DB_SCHEMA", "public");
        String leaseTable = envOrDefault("CDC_HA_LEASE_TABLE", "datasyncpilot_task_lease");
        int ttlSeconds = EmbeddedAdmission.setting("CDC_HA_LEASE_TTL_SECONDS", 20, 5, 180);
        LeaseBackend pgBackend = new PostgresLeaseBackend(metaUrl.trim(), user, password, schema, leaseTable);
        return new ControllerLeaderElection(
                true, nodeId, Duration.ofSeconds(ttlSeconds), pgBackend, onBecomeLeader, onLoseLeadership);
    }

    public ControllerLeaderElection(
            boolean haEnabled,
            String nodeId,
            Duration leaseTtl,
            LeaseBackend backend,
            Runnable onBecomeLeader,
            Runnable onLoseLeadership) {
        this.haEnabled = haEnabled;
        this.nodeId = nodeId == null || nodeId.isBlank() ? "controller" : nodeId.trim();
        this.ownerId = UUID.randomUUID();
        this.leaseTtl = leaseTtl == null ? Duration.ofSeconds(20) : leaseTtl;
        this.backend = backend;
        this.onBecomeLeader = onBecomeLeader == null ? () -> {} : onBecomeLeader;
        this.onLoseLeadership = onLoseLeadership == null ? () -> {} : onLoseLeadership;
        this.lastTransitionAt = System.currentTimeMillis();
        if (!haEnabled) {
            this.leader = true;
            this.epoch = 1L;
            this.scheduler = null;
        } else {
            if (backend == null) {
                throw new IllegalArgumentException("HA 模式必须提供 LeaseBackend");
            }
            this.leader = false;
            this.epoch = 0L;
            this.scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
                Thread t = new Thread(r, "controller-leader-election");
                t.setDaemon(true);
                return t;
            });
        }
    }

    public void start() {
        if (!started.compareAndSet(false, true) || closed.get()) {
            return;
        }
        if (!haEnabled) {
            return;
        }
        long periodMs = Math.max(1000L, leaseTtl.toMillis() / 4L);
        // Perform one synchronous attempt on startup so the first controller becomes LEADER immediately
        tickOnce();
        scheduler.scheduleWithFixedDelay(this::tickOnce, periodMs, periodMs, TimeUnit.MILLISECONDS);
    }

    /** 执行一轮选主或续期（包级可见，供确定性单元测试直接驱动）。 */
    public synchronized void tickOnce() {
        if (!haEnabled || closed.get()) {
            return;
        }
        if (leader && activeGrant != null) {
            try {
                Optional<PostgresTaskLease.Grant> renewed = backend.renew(activeGrant, leaseTtl);
                if (renewed.isPresent()) {
                    activeGrant = renewed.get();
                    return;
                }
                LOG.warn("Controller {} lost leader lease (epoch={}); stepping down to STANDBY", nodeId, epoch);
            } catch (Exception e) {
                LOG.warn(
                        "Controller {} failed to renew leader lease (epoch={}): {}; stepping down to STANDBY",
                        nodeId,
                        epoch,
                        e.getMessage());
            }
            stepDown();
            return;
        }

        try {
            Optional<PostgresTaskLease.Grant> acquired = backend.acquire(LEADER_LEASE_KEY, ownerId, leaseTtl);
            if (acquired.isPresent()) {
                activeGrant = acquired.get();
                epoch = activeGrant.epoch();
                leader = true;
                lastTransitionAt = System.currentTimeMillis();
                LOG.info("Controller {} acquired leadership (epoch={})", nodeId, epoch);
                try {
                    onBecomeLeader.run();
                } catch (RuntimeException e) {
                    LOG.error("Controller {} failed during leader activation; stepping down", nodeId, e);
                    stepDown();
                }
            }
        } catch (Exception e) {
            LOG.debug("Controller {} standby lease probe failed: {}", nodeId, e.getMessage());
        }
    }

    private void stepDown() {
        boolean wasLeader = leader;
        leader = false;
        activeGrant = null;
        lastTransitionAt = System.currentTimeMillis();
        if (wasLeader) {
            try {
                onLoseLeadership.run();
            } catch (RuntimeException e) {
                LOG.error("Error in onLoseLeadership callback for controller {}", nodeId, e);
            }
        }
    }

    public boolean isLeader() {
        return leader;
    }

    public boolean haEnabled() {
        return haEnabled;
    }

    public Status status() {
        return new Status(haEnabled, leader ? "LEADER" : "STANDBY", nodeId, epoch, lastTransitionAt);
    }

    @Override
    public synchronized void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        if (scheduler != null) {
            scheduler.shutdownNow();
        }
        PostgresTaskLease.Grant grantToRelease = activeGrant;
        stepDown();
        if (haEnabled && grantToRelease != null && backend != null) {
            try {
                backend.release(grantToRelease);
            } catch (Exception e) {
                LOG.warn("Controller {} failed to release leader lease cleanly: {}", nodeId, e.getMessage());
            }
        }
    }

    private static String envOrDefault(String key, String fallback) {
        String val = System.getenv(key);
        return val == null || val.isBlank() ? fallback : val.trim();
    }

    /** 基于 {@link PostgresTaskLease} 的生产级 PostgreSQL 租约后端。 */
    public static final class PostgresLeaseBackend implements LeaseBackend {
        private final PostgresTaskLease lease;
        private final String url;
        private final String user;
        private final String password;

        public PostgresLeaseBackend(String url, String user, String password, String schema, String table) {
            this.lease = new PostgresTaskLease(schema, table);
            this.url = url;
            this.user = user;
            this.password = password;
        }

        private Connection connect() throws SQLException {
            Properties props = new Properties();
            props.setProperty("user", user == null ? "" : user);
            props.setProperty("password", password == null ? "" : password);
            props.setProperty("connectTimeout", "5");
            props.setProperty("socketTimeout", "8");
            props.setProperty("loginTimeout", "5");
            Connection c = DriverManager.getConnection(url, props);
            try (var st = c.createStatement()) {
                st.execute("SET lock_timeout='5s'");
                st.execute("SET statement_timeout='7s'");
                return c;
            } catch (SQLException e) {
                c.close();
                throw e;
            }
        }

        @Override
        public Optional<PostgresTaskLease.Grant> acquire(String key, UUID owner, Duration ttl) throws SQLException {
            try (Connection c = connect()) {
                return lease.acquire(c, key, owner, ttl);
            }
        }

        @Override
        public Optional<PostgresTaskLease.Grant> renew(PostgresTaskLease.Grant existing, Duration ttl)
                throws SQLException {
            try (Connection c = connect()) {
                return lease.renew(c, existing, ttl);
            }
        }

        @Override
        public boolean release(PostgresTaskLease.Grant existing) throws SQLException {
            try (Connection c = connect()) {
                return lease.release(c, existing);
            }
        }
    }
}
