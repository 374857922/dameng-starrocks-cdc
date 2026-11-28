-- Optional coordination primitive, not active in V0.4.3 dispatcher.
-- Create once in the same PostgreSQL target database as the protected DML.
-- Restrict UPDATE/INSERT/SELECT to the intended service role; never TRUNCATE/DELETE rows.
CREATE TABLE public.datasyncpilot_task_lease (
    task_key VARCHAR(128) PRIMARY KEY,
    owner_id UUID NOT NULL,
    epoch BIGINT NOT NULL CHECK (epoch > 0),
    expires_at TIMESTAMPTZ NOT NULL
);
