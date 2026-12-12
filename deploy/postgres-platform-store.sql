-- DataSyncPilot 外置元数据存储与多控制器 HA 协调表（PostgreSQL）
-- 在政务内网高可用部署前，由 DBA 在元数据 PostgreSQL 库中执行一次。
-- 请仅授予服务账号 SELECT/INSERT/UPDATE 权限，禁止 TRUNCATE/DELETE 租约表。

CREATE TABLE IF NOT EXISTS public.datasyncpilot_platform_state (
    state_key VARCHAR(64) PRIMARY KEY,
    version BIGINT NOT NULL CHECK (version > 0),
    payload TEXT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

-- 多控制器选主与任务写入围栏复用同一租约表（与 deploy/postgres-task-lease.sql 一致）
CREATE TABLE IF NOT EXISTS public.datasyncpilot_task_lease (
    task_key VARCHAR(128) PRIMARY KEY,
    owner_id UUID NOT NULL,
    epoch BIGINT NOT NULL CHECK (epoch > 0),
    expires_at TIMESTAMPTZ NOT NULL
);

-- 多控制器 HA 共享登录会话表（仅存 Bearer Token 的 SHA-256 哈希，绝不明文落库）
CREATE TABLE IF NOT EXISTS public.datasyncpilot_sessions (
    token_hash VARCHAR(64) PRIMARY KEY,
    username VARCHAR(64) NOT NULL,
    display_name VARCHAR(128),
    role VARCHAR(32) NOT NULL,
    expires_at BIGINT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_dsp_sessions_user ON public.datasyncpilot_sessions (LOWER(username));
CREATE INDEX IF NOT EXISTS idx_dsp_sessions_exp ON public.datasyncpilot_sessions (expires_at);
