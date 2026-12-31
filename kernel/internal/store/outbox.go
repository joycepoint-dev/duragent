package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5"
)

func scanToolOutbox(row pgx.Row) (*ToolOutbox, error) {
	var o ToolOutbox
	err := row.Scan(
		&o.IdempotencyKey,
		&o.RunID,
		&o.Seq,
		&o.ToolName,
		&o.Purity,
		&o.RequestPayload,
		&o.ResponsePayload,
		&o.Status,
		&o.AttemptCount,
		&o.LastError,
		&o.CreatedAt,
		&o.UpdatedAt,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, err
	}
	return &o, nil
}

const outboxSelectCols = `
	idempotency_key, run_id::text, seq, tool_name, purity,
	request_payload, response_payload, status, attempt_count,
	last_error, created_at, updated_at`

// BeginToolOutbox executes Phase 1 of the two-phase commit outbox protocol:
// INTENT -> EXECUTING, returning alreadyCommitted=true with the cached response
// if this deterministic idempotency_key was already committed.
func (s *Store) BeginToolOutbox(ctx context.Context, params BeginToolOutboxParams) (*ToolOutbox, *RunEvent, bool, error) {
	if params.Seq <= 0 {
		return nil, nil, false, fmt.Errorf("seq must be > 0")
	}
	if strings.TrimSpace(params.ToolName) == "" {
		return nil, nil, false, fmt.Errorf("tool_name is required")
	}
	purity := params.Purity
	if purity == "" {
		purity = PurityReadOnly
	}
	reqPayload := params.RequestPayload
	if len(reqPayload) == 0 {
		reqPayload = json.RawMessage(`{}`)
	}
	if !json.Valid(reqPayload) {
		return nil, nil, false, fmt.Errorf("request_payload must be valid JSON")
	}
	idemKey := params.IdempotencyKey
	if idemKey == "" {
		idemKey = hashKey(fmt.Sprintf("%s:%d:tool:%s", params.RunID, params.Seq, params.ToolName))
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, nil, false, fmt.Errorf("begin tool outbox tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	run, err := scanAgentRun(tx.QueryRow(ctx,
		`SELECT `+agentRunSelectCols+` FROM agent_runs WHERE run_id = $1::uuid FOR UPDATE`,
		params.RunID,
	))
	if err != nil {
		return nil, nil, false, err
	}
	if run.Status != StatusRunning {
		return nil, nil, false, fmt.Errorf("%w: status=%s", ErrInvalidState, run.Status)
	}
	if params.WorkerID != "" && (run.LeaseOwner == nil || *run.LeaseOwner != params.WorkerID) {
		return nil, nil, false, ErrLeaseLost
	}
	if params.Seq > run.MaxSteps {
		return nil, nil, false, fmt.Errorf("%w: seq=%d max=%d", ErrMaxStepsExceeded, params.Seq, run.MaxSteps)
	}

	// Check if run_events already committed this seq.
	existingEv, err := scanRunEvent(tx.QueryRow(ctx, `
SELECT run_id::text, seq, event_type, step_name, idempotency_key,
       payload, cost_usd::float8, prompt_tokens, completion_tokens, latency_ms, created_at
FROM run_events
WHERE run_id = $1::uuid AND seq = $2`, params.RunID, params.Seq))
	if err == nil {
		if existingEv.EventType != EventToolCompleted || existingEv.StepName != params.ToolName {
			return nil, nil, false, fmt.Errorf("%w: seq=%d has (%s,%s), expected (%s,%s)",
				ErrNonDeterminism, params.Seq, existingEv.EventType, existingEv.StepName, EventToolCompleted, params.ToolName)
		}
		ob, _ := scanToolOutbox(tx.QueryRow(ctx,
			`SELECT `+outboxSelectCols+` FROM tool_outbox WHERE idempotency_key = $1`, idemKey))
		if ob == nil {
			ob = &ToolOutbox{
				IdempotencyKey:  idemKey,
				RunID:           params.RunID,
				Seq:             params.Seq,
				ToolName:        params.ToolName,
				Purity:          purity,
				ResponsePayload: extractToolOutputJSON(existingEv.Payload),
				Status:          OutboxCommitted,
			}
		}
		return ob, existingEv, true, nil
	} else if !errors.Is(err, ErrNotFound) {
		return nil, nil, false, fmt.Errorf("check run_events before outbox: %w", err)
	}

	// Check existing tool_outbox entry.
	existingOB, err := scanToolOutbox(tx.QueryRow(ctx,
		`SELECT `+outboxSelectCols+` FROM tool_outbox WHERE idempotency_key = $1 FOR UPDATE`, idemKey))
	if err == nil {
		if existingOB.Status == OutboxCommitted {
			return existingOB, nil, true, nil
		}
		updatedOB, err := scanToolOutbox(tx.QueryRow(ctx, `
UPDATE tool_outbox
SET status = $2,
    attempt_count = attempt_count + 1,
    updated_at = NOW()
WHERE idempotency_key = $1
RETURNING `+outboxSelectCols, idemKey, OutboxExecuting))
		if err != nil {
			return nil, nil, false, fmt.Errorf("transition outbox to EXECUTING: %w", err)
		}
		if err := tx.Commit(ctx); err != nil {
			return nil, nil, false, fmt.Errorf("commit outbox retry begin: %w", err)
		}
		return updatedOB, nil, false, nil
	} else if !errors.Is(err, ErrNotFound) {
		return nil, nil, false, fmt.Errorf("query existing outbox: %w", err)
	}

	// Record INTENT first, then transition INTENT -> EXECUTING atomically.
	if _, err := tx.Exec(ctx, `
INSERT INTO tool_outbox (
	idempotency_key, run_id, seq, tool_name, purity, request_payload, status, attempt_count
) VALUES (
	$1, $2::uuid, $3, $4, $5, $6::jsonb, $7, 0
)`, idemKey, params.RunID, params.Seq, params.ToolName, purity, string(reqPayload), OutboxIntent); err != nil {
		return nil, nil, false, fmt.Errorf("insert outbox INTENT: %w", err)
	}

	outbox, err := scanToolOutbox(tx.QueryRow(ctx, `
UPDATE tool_outbox
SET status = $2, attempt_count = 1, updated_at = NOW()
WHERE idempotency_key = $1
RETURNING `+outboxSelectCols, idemKey, OutboxExecuting))
	if err != nil {
		return nil, nil, false, fmt.Errorf("transition new outbox INTENT->EXECUTING: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, nil, false, fmt.Errorf("commit begin outbox: %w", err)
	}
	return outbox, nil, false, nil
}

// CommitToolOutbox executes Phase 2 of the 2PC outbox protocol:
// On success: atomically marks tool_outbox COMMITTED and appends TOOL_COMPLETED to run_events.
// On failure: marks tool_outbox FAILED (or COMPENSATED if compensation ran).
func (s *Store) CommitToolOutbox(ctx context.Context, params CommitToolOutboxParams) (*ToolOutbox, *RunEvent, bool, error) {
	idemKey := params.IdempotencyKey
	if idemKey == "" {
		idemKey = hashKey(fmt.Sprintf("%s:%d:tool:%s", params.RunID, params.Seq, params.ToolName))
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, nil, false, fmt.Errorf("begin commit outbox tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	run, err := scanAgentRun(tx.QueryRow(ctx,
		`SELECT `+agentRunSelectCols+` FROM agent_runs WHERE run_id = $1::uuid FOR UPDATE`,
		params.RunID,
	))
	if err != nil {
		return nil, nil, false, err
	}

	ob, err := scanToolOutbox(tx.QueryRow(ctx,
		`SELECT `+outboxSelectCols+` FROM tool_outbox WHERE idempotency_key = $1 FOR UPDATE`, idemKey))
	if err != nil {
		return nil, nil, false, err
	}

	if ob.Status == OutboxCommitted {
		ev, evErr := scanRunEvent(tx.QueryRow(ctx, `
SELECT run_id::text, seq, event_type, step_name, idempotency_key,
       payload, cost_usd::float8, prompt_tokens, completion_tokens, latency_ms, created_at
FROM run_events WHERE run_id = $1::uuid AND seq = $2`, params.RunID, params.Seq))
		if evErr != nil && !errors.Is(evErr, ErrNotFound) {
			return nil, nil, false, evErr
		}
		return ob, ev, true, nil
	}

	if run.Status != StatusRunning {
		return nil, nil, false, fmt.Errorf("%w: status=%s", ErrInvalidState, run.Status)
	}
	if params.WorkerID != "" && (run.LeaseOwner == nil || *run.LeaseOwner != params.WorkerID) {
		return nil, nil, false, ErrLeaseLost
	}

	if !params.Success {
		finalStatus := OutboxFailed
		if params.Compensated {
			finalStatus = OutboxCompensated
		}
		updatedOB, err := scanToolOutbox(tx.QueryRow(ctx, `
UPDATE tool_outbox
SET status = $2, last_error = $3, updated_at = NOW()
WHERE idempotency_key = $1
RETURNING `+outboxSelectCols, idemKey, finalStatus, params.ErrorMessage))
		if err != nil {
			return nil, nil, false, fmt.Errorf("mark outbox %s: %w", finalStatus, err)
		}
		if err := tx.Commit(ctx); err != nil {
			return nil, nil, false, fmt.Errorf("commit failed outbox: %w", err)
		}
		return updatedOB, nil, false, nil
	}

	respPayload := params.ResponsePayload
	if len(respPayload) == 0 {
		respPayload = json.RawMessage(`{}`)
	}
	if !json.Valid(respPayload) {
		return nil, nil, false, fmt.Errorf("response_payload must be valid JSON")
	}

	updatedOB, err := scanToolOutbox(tx.QueryRow(ctx, `
UPDATE tool_outbox
SET status = $2, response_payload = $3::jsonb, last_error = NULL, updated_at = NOW()
WHERE idempotency_key = $1
RETURNING `+outboxSelectCols, idemKey, OutboxCommitted, string(respPayload)))
	if err != nil {
		return nil, nil, false, fmt.Errorf("mark outbox COMMITTED: %w", err)
	}

	evPayload, _ := json.Marshal(map[string]any{
		"tool":            ob.ToolName,
		"purity":          ob.Purity,
		"input":           json.RawMessage(ob.RequestPayload),
		"output":          json.RawMessage(respPayload),
		"idempotency_key": idemKey,
	})

	ev, err := scanRunEvent(tx.QueryRow(ctx, `
INSERT INTO run_events (
	run_id, seq, event_type, step_name, idempotency_key, payload, latency_ms
) VALUES (
	$1::uuid, $2, $3, $4, $5, $6::jsonb, $7
)
RETURNING run_id::text, seq, event_type, step_name, idempotency_key,
          payload, cost_usd::float8, prompt_tokens, completion_tokens, latency_ms, created_at`,
		params.RunID, params.Seq, EventToolCompleted, ob.ToolName, idemKey, string(evPayload), params.LatencyMS,
	))
	if err != nil {
		return nil, nil, false, fmt.Errorf("insert TOOL_COMPLETED event in 2PC commit: %w", err)
	}

	if _, err := tx.Exec(ctx, `
UPDATE agent_runs
SET current_seq = GREATEST(current_seq, $2), updated_at = NOW()
WHERE run_id = $1::uuid`, params.RunID, params.Seq); err != nil {
		return nil, nil, false, fmt.Errorf("update agent_runs seq in 2PC commit: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, nil, false, fmt.Errorf("commit 2PC outbox: %w", err)
	}
	return updatedOB, ev, false, nil
}

// GetToolOutbox retrieves a tool_outbox record by its idempotency key.
func (s *Store) GetToolOutbox(ctx context.Context, idempotencyKey string) (*ToolOutbox, error) {
	return scanToolOutbox(s.pool.QueryRow(ctx,
		`SELECT `+outboxSelectCols+` FROM tool_outbox WHERE idempotency_key = $1`, idempotencyKey))
}

func extractToolOutputJSON(evPayload json.RawMessage) json.RawMessage {
	var m map[string]json.RawMessage
	if err := json.Unmarshal(evPayload, &m); err == nil {
		if out, ok := m["output"]; ok {
			return out
		}
	}
	return evPayload
}
