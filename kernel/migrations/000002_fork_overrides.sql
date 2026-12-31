-- Milestone 3: Fork override columns for transparent time-travel replay.
ALTER TABLE agent_runs
    ADD COLUMN IF NOT EXISTS override_model  TEXT,
    ADD COLUMN IF NOT EXISTS override_prompt TEXT;
