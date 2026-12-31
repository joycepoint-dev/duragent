-- Duragent Core Schema (PostgreSQL 16+)
-- Idempotent initial migration: safe to run repeatedly.

-- 1. Process Control Block (PCB) & Distributed Task Queue
CREATE TABLE IF NOT EXISTS agent_runs (
    run_id            UUID PRIMARY KEY,
    parent_run_id     UUID REFERENCES agent_runs(run_id),
    root_run_id       UUID NOT NULL,
    forked_from_run   UUID REFERENCES agent_runs(run_id),
    forked_from_seq   INT,
    agent_type        TEXT NOT NULL,
    workflow_version  TEXT NOT NULL DEFAULT 'v1',
    status            TEXT NOT NULL,                 -- QUEUED|RUNNING|SUSPENDED|COMPLETED|FAILED|CANCELED
    priority          INT NOT NULL DEFAULT 100,
    input_payload     JSONB NOT NULL,
    output_payload    JSONB,
    error_message     TEXT,
    current_seq       INT NOT NULL DEFAULT 0,
    max_steps         INT NOT NULL DEFAULT 100,
    budget_usd_limit  NUMERIC(12, 6) NOT NULL DEFAULT 1.000000,
    budget_usd_used   NUMERIC(12, 6) NOT NULL DEFAULT 0.000000,
    waiting_signal    TEXT,
    wake_at           TIMESTAMPTZ,
    lease_owner       TEXT,
    lease_expires_at  TIMESTAMPTZ,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_agent_runs_poll
    ON agent_runs (priority DESC, created_at ASC)
    WHERE status = 'QUEUED';

CREATE INDEX IF NOT EXISTS idx_agent_runs_wake
    ON agent_runs (wake_at ASC)
    WHERE status = 'SUSPENDED' AND wake_at IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_agent_runs_lease
    ON agent_runs (lease_expires_at ASC)
    WHERE status = 'RUNNING';

CREATE INDEX IF NOT EXISTS idx_agent_runs_root
    ON agent_runs (root_run_id);

-- 2. Immutable Append-Only Write-Ahead Event Log (WAL)
CREATE TABLE IF NOT EXISTS run_events (
    run_id            UUID NOT NULL REFERENCES agent_runs(run_id) ON DELETE CASCADE,
    seq               INT NOT NULL,
    event_type        TEXT NOT NULL,                 -- RUN_STARTED|LLM_COMPLETED|TOOL_COMPLETED|SLEEP_STARTED|TIMER_FIRED|SIGNAL_RECEIVED|CHILD_SPAWNED|CHILD_COMPLETED|RUN_COMPLETED|RUN_FAILED|RUN_CANCELED
    step_name         TEXT NOT NULL DEFAULT '',
    idempotency_key   TEXT UNIQUE,                   -- Deterministic key: hash(run_id, seq, step_name)
    payload           JSONB NOT NULL,
    cost_usd          NUMERIC(12, 6) NOT NULL DEFAULT 0,
    prompt_tokens     INT NOT NULL DEFAULT 0,
    completion_tokens INT NOT NULL DEFAULT 0,
    latency_ms        INT NOT NULL DEFAULT 0,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (run_id, seq)
);

-- 3. Durable Actor Mailbox (IPC Signals)
CREATE TABLE IF NOT EXISTS run_signals (
    signal_id         UUID PRIMARY KEY,
    target_run_id     UUID NOT NULL REFERENCES agent_runs(run_id) ON DELETE CASCADE,
    signal_name       TEXT NOT NULL,
    payload           JSONB NOT NULL,
    consumed_at       TIMESTAMPTZ,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_run_signals_pending
    ON run_signals (target_run_id, signal_name, created_at ASC)
    WHERE consumed_at IS NULL;

-- 4. Two-Phase Commit Outbox for External Side Effects
CREATE TABLE IF NOT EXISTS tool_outbox (
    idempotency_key   TEXT PRIMARY KEY,
    run_id            UUID NOT NULL REFERENCES agent_runs(run_id) ON DELETE CASCADE,
    seq               INT NOT NULL,
    tool_name         TEXT NOT NULL,
    purity            TEXT NOT NULL,                 -- READ_ONLY|IDEMPOTENT|SIDE_EFFECT
    request_payload   JSONB NOT NULL,
    response_payload  JSONB,
    status            TEXT NOT NULL,                 -- INTENT|EXECUTING|COMMITTED|FAILED|COMPENSATED
    attempt_count     INT NOT NULL DEFAULT 0,
    last_error        TEXT,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
