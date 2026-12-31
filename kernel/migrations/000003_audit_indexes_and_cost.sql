-- Audit hardening: partial composite index for version-pinned QUEUED polling
-- and separation of inherited fork prefix cost from newly spent USD.

CREATE INDEX IF NOT EXISTS idx_agent_runs_poll_ver
    ON agent_runs (agent_type, workflow_version, priority DESC, created_at ASC)
    WHERE status = 'QUEUED';

ALTER TABLE agent_runs
    ADD COLUMN IF NOT EXISTS inherited_budget_usd NUMERIC(12, 6) NOT NULL DEFAULT 0.000000;
