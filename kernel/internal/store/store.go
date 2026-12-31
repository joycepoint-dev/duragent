package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Store provides transactional PostgreSQL access to agent_runs, run_events, run_signals, and tool_outbox.
type Store struct {
	pool *pgxpool.Pool
}

// New creates a new Store backed by the given pgxpool.Pool.
func New(pool *pgxpool.Pool) *Store {
	return &Store{pool: pool}
}

// Pool returns the underlying pgxpool.Pool.
func (s *Store) Pool() *pgxpool.Pool {
	return s.pool
}

const agentRunSelectCols = `
	run_id::text,
	parent_run_id::text,
	root_run_id::text,
	forked_from_run::text,
	forked_from_seq,
	agent_type,
	workflow_version,
	status,
	priority,
	input_payload,
	output_payload,
	error_message,
	current_seq,
	max_steps,
	budget_usd_limit::float8,
	budget_usd_used::float8,
	inherited_budget_usd::float8,
	waiting_signal,
	wake_at,
	lease_owner,
	lease_expires_at,
	created_at,
	updated_at,
	override_model,
	override_prompt`

func scanAgentRun(row pgx.Row) (*AgentRun, error) {
	var r AgentRun
	err := row.Scan(
		&r.RunID,
		&r.ParentRunID,
		&r.RootRunID,
		&r.ForkedFromRun,
		&r.ForkedFromSeq,
		&r.AgentType,
		&r.WorkflowVersion,
		&r.Status,
		&r.Priority,
		&r.InputPayload,
		&r.OutputPayload,
		&r.ErrorMessage,
		&r.CurrentSeq,
		&r.MaxSteps,
		&r.BudgetUSDLimit,
		&r.BudgetUSDUsed,
		&r.InheritedBudgetUSD,
		&r.WaitingSignal,
		&r.WakeAt,
		&r.LeaseOwner,
		&r.LeaseExpiresAt,
		&r.CreatedAt,
		&r.UpdatedAt,
		&r.OverrideModel,
		&r.OverridePrompt,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, err
	}
	return &r, nil
}

func scanRunEvent(row pgx.Row) (*RunEvent, error) {
	var e RunEvent
	err := row.Scan(
		&e.RunID,
		&e.Seq,
		&e.EventType,
		&e.StepName,
		&e.IdempotencyKey,
		&e.Payload,
		&e.CostUSD,
		&e.PromptTokens,
		&e.CompletionTokens,
		&e.LatencyMS,
		&e.CreatedAt,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, err
	}
	return &e, nil
}

func validateUUID(id, field string) error {
	if _, err := uuid.Parse(id); err != nil {
		return fmt.Errorf("%w: %s must be a valid UUID", ErrInvalidInput, field)
	}
	return nil
}

// SubmitRun creates a new QUEUED agent run.
func (s *Store) SubmitRun(ctx context.Context, params SubmitRunParams) (*AgentRun, error) {
	if strings.TrimSpace(params.AgentType) == "" {
		return nil, fmt.Errorf("%w: agent_type is required", ErrInvalidInput)
	}
	version := params.WorkflowVersion
	if version == "" {
		version = "v1"
	}
	priority := params.Priority
	if priority == 0 {
		priority = 100
	}
	maxSteps := params.MaxSteps
	if maxSteps <= 0 {
		maxSteps = 100
	}
	budgetLimit := params.BudgetUSDLimit
	if budgetLimit <= 0 {
		budgetLimit = 1.0
	}
	inputPayload := params.InputPayload
	if len(inputPayload) == 0 {
		inputPayload = json.RawMessage(`{}`)
	}
	if !json.Valid(inputPayload) {
		return nil, fmt.Errorf("%w: input_payload must be valid JSON", ErrInvalidInput)
	}

	runID := uuid.New().String()
	rootRunID := runID

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("begin submit run tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if params.ParentRunID != nil && *params.ParentRunID != "" {
		if err := validateUUID(*params.ParentRunID, "parent_run_id"); err != nil {
			return nil, err
		}
		err = tx.QueryRow(ctx, `SELECT root_run_id::text FROM agent_runs WHERE run_id = $1::uuid`, *params.ParentRunID).Scan(&rootRunID)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return nil, fmt.Errorf("parent run %s: %w", *params.ParentRunID, ErrNotFound)
			}
			return nil, fmt.Errorf("lookup parent run: %w", err)
		}
	}

	query := `
INSERT INTO agent_runs (
	run_id, parent_run_id, root_run_id, agent_type, workflow_version,
	status, priority, input_payload, max_steps, budget_usd_limit
) VALUES (
	$1::uuid, $2::uuid, $3::uuid, $4, $5,
	$6, $7, $8::jsonb, $9, $10
)
RETURNING ` + agentRunSelectCols

	var parentArg any
	if params.ParentRunID != nil && *params.ParentRunID != "" {
		parentArg = *params.ParentRunID
	}

	run, err := scanAgentRun(tx.QueryRow(ctx, query,
		runID, parentArg, rootRunID, params.AgentType, version,
		StatusQueued, priority, string(inputPayload), maxSteps, budgetLimit,
	))
	if err != nil {
		return nil, fmt.Errorf("insert agent_run: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("commit submit run: %w", err)
	}
	return run, nil
}

// GetRun returns a consistent REPEATABLE READ snapshot of an AgentRun and optionally its ordered events.
func (s *Store) GetRun(ctx context.Context, runID string, includeEvents bool) (*AgentRun, []RunEvent, error) {
	if err := validateUUID(runID, "run_id"); err != nil {
		return nil, nil, err
	}
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{
		IsoLevel:   pgx.RepeatableRead,
		AccessMode: pgx.ReadOnly,
	})
	if err != nil {
		return nil, nil, fmt.Errorf("begin read tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	run, err := scanAgentRun(tx.QueryRow(ctx,
		`SELECT `+agentRunSelectCols+` FROM agent_runs WHERE run_id = $1::uuid`, runID,
	))
	if err != nil {
		return nil, nil, err
	}
	if !includeEvents {
		return run, nil, nil
	}
	events, err := s.listEvents(ctx, tx, runID)
	if err != nil {
		return nil, nil, err
	}
	return run, events, nil
}

// ListRuns lists runs with optional status and agent_type filters.
func (s *Store) ListRuns(ctx context.Context, filter ListRunsFilter) ([]AgentRun, error) {
	limit := filter.Limit
	if limit <= 0 {
		limit = 50
	} else if limit > 200 {
		limit = 200
	}
	offset := filter.Offset
	if offset < 0 {
		offset = 0
	}

	var conditions []string
	var args []any
	argIdx := 1

	if filter.Status != "" {
		conditions = append(conditions, fmt.Sprintf("status = $%d", argIdx))
		args = append(args, filter.Status)
		argIdx++
	}
	if filter.AgentType != "" {
		conditions = append(conditions, fmt.Sprintf("agent_type = $%d", argIdx))
		args = append(args, filter.AgentType)
		argIdx++
	}

	whereClause := ""
	if len(conditions) > 0 {
		whereClause = " WHERE " + strings.Join(conditions, " AND ")
	}

	query := fmt.Sprintf(
		`SELECT %s FROM agent_runs%s ORDER BY created_at DESC LIMIT $%d OFFSET $%d`,
		agentRunSelectCols, whereClause, argIdx, argIdx+1,
	)
	args = append(args, limit, offset)

	rows, err := s.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list runs: %w", err)
	}
	defer rows.Close()

	runs := make([]AgentRun, 0)
	for rows.Next() {
		r, err := scanAgentRun(rows)
		if err != nil {
			return nil, err
		}
		runs = append(runs, *r)
	}
	return runs, rows.Err()
}

// PollTask claims the highest-priority QUEUED task matching agentTypes.
func (s *Store) PollTask(ctx context.Context, workerID string, agentTypes []string, leaseSeconds int32) (*AgentRun, []RunEvent, error) {
	return s.PollTaskWithVersions(ctx, workerID, agentTypes, nil, leaseSeconds)
}

// PollTaskWithVersions claims the highest-priority QUEUED task using FOR UPDATE SKIP LOCKED
// backed by the partial index idx_agent_runs_poll_ver, using database NOW() for lease expiry.
// Requires at least one agentType or agentVersion to prevent unconfigured workers from stealing arbitrary tasks.
func (s *Store) PollTaskWithVersions(
	ctx context.Context,
	workerID string,
	agentTypes []string,
	agentVersions []string,
	leaseSeconds int32,
) (*AgentRun, []RunEvent, error) {
	if strings.TrimSpace(workerID) == "" {
		return nil, nil, fmt.Errorf("%w: worker_id is required", ErrInvalidInput)
	}
	if len(agentTypes) == 0 && len(agentVersions) == 0 {
		return nil, nil, fmt.Errorf("%w: at least one agent_type or agent_version is required", ErrInvalidInput)
	}
	if leaseSeconds <= 0 {
		leaseSeconds = 30
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, nil, fmt.Errorf("begin poll tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var query string
	var args []any
	if len(agentVersions) > 0 {
		types := make([]string, 0, len(agentVersions))
		versions := make([]string, 0, len(agentVersions))
		for _, av := range agentVersions {
			aType, aVer, ok := strings.Cut(av, "@")
			if !ok || strings.TrimSpace(aType) == "" || strings.TrimSpace(aVer) == "" {
				return nil, nil, fmt.Errorf("%w: invalid agent_version %q (expected name@version)", ErrInvalidInput, av)
			}
			types = append(types, aType)
			versions = append(versions, aVer)
		}
		query = `
SELECT r.run_id::text
FROM agent_runs r
JOIN UNNEST($1::text[], $2::text[]) AS f(agent_type, workflow_version)
  ON r.agent_type = f.agent_type AND r.workflow_version = f.workflow_version
WHERE r.status = 'QUEUED'
ORDER BY r.priority DESC, r.created_at ASC
FOR UPDATE OF r SKIP LOCKED
LIMIT 1`
		args = []any{types, versions}
	} else {
		query = `
SELECT run_id::text
FROM agent_runs
WHERE status = 'QUEUED'
  AND agent_type = ANY($1::text[])
ORDER BY priority DESC, created_at ASC
FOR UPDATE SKIP LOCKED
LIMIT 1`
		args = []any{agentTypes}
	}

	var runID string
	err = tx.QueryRow(ctx, query, args...).Scan(&runID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil, nil
		}
		return nil, nil, fmt.Errorf("select runnable task: %w", err)
	}

	updateQuery := `
UPDATE agent_runs
SET status = $2,
    lease_owner = $3,
    lease_expires_at = NOW() + ($4 * INTERVAL '1 second'),
    updated_at = NOW()
WHERE run_id = $1::uuid
RETURNING ` + agentRunSelectCols

	run, err := scanAgentRun(tx.QueryRow(ctx, updateQuery, runID, StatusRunning, workerID, leaseSeconds))
	if err != nil {
		return nil, nil, fmt.Errorf("claim task lease: %w", err)
	}

	events, err := s.listEvents(ctx, tx, runID)
	if err != nil {
		return nil, nil, err
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, nil, fmt.Errorf("commit poll task: %w", err)
	}
	return run, events, nil
}

// HeartbeatTask extends the lease of a RUNNING task owned by workerID using PostgreSQL NOW().
func (s *Store) HeartbeatTask(ctx context.Context, runID, workerID string, leaseSeconds int32) (bool, time.Time, error) {
	if err := validateUUID(runID, "run_id"); err != nil {
		return false, time.Time{}, err
	}
	if leaseSeconds <= 0 {
		leaseSeconds = 30
	}
	var expiry time.Time
	err := s.pool.QueryRow(ctx, `
UPDATE agent_runs
SET lease_expires_at = NOW() + ($3 * INTERVAL '1 second'), updated_at = NOW()
WHERE run_id = $1::uuid AND status = 'RUNNING' AND lease_owner = $2
RETURNING lease_expires_at`,
		runID, workerID, leaseSeconds,
	).Scan(&expiry)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return false, time.Time{}, nil
		}
		return false, time.Time{}, fmt.Errorf("heartbeat task: %w", err)
	}
	return true, expiry, nil
}

// GetEventBySeq looks up an existing event at (run_id, seq).
func (s *Store) GetEventBySeq(ctx context.Context, runID string, seq int32) (*RunEvent, error) {
	if err := validateUUID(runID, "run_id"); err != nil {
		return nil, err
	}
	return scanRunEvent(s.pool.QueryRow(ctx, `
SELECT run_id::text, seq, event_type, step_name, idempotency_key,
       payload, cost_usd::float8, prompt_tokens, completion_tokens, latency_ms, created_at
FROM run_events
WHERE run_id = $1::uuid AND seq = $2`,
		runID, seq,
	))
}

// VerifyLeaseAndBudget checks that the worker holds an active lease (and is not canceled),
// checks for an existing event at seq AFTER lease validation, and verifies shared root_run_id
// tree USD and step budget. If the tree budget is exhausted, it cascade-cancels the tree atomically.
func (s *Store) VerifyLeaseAndBudget(ctx context.Context, runID, workerID string, seq int32) (*AgentRun, *RunEvent, error) {
	if err := validateUUID(runID, "run_id"); err != nil {
		return nil, nil, err
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, nil, fmt.Errorf("begin verify budget tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	run, root, err := s.lockRunHierarchyTx(ctx, tx, runID)
	if err != nil {
		return nil, nil, err
	}
	if run.Status == StatusCanceled || root.Status == StatusCanceled {
		return nil, nil, ErrRunCanceled
	}
	if run.Status != StatusRunning {
		return nil, nil, fmt.Errorf("%w: status=%s", ErrInvalidState, run.Status)
	}
	if workerID != "" && (run.LeaseOwner == nil || *run.LeaseOwner != workerID) {
		return nil, nil, ErrLeaseLost
	}

	// Lease verified; check if (run_id, seq) was already committed for idempotent retry.
	existing, err := scanRunEvent(tx.QueryRow(ctx, `
SELECT run_id::text, seq, event_type, step_name, idempotency_key,
       payload, cost_usd::float8, prompt_tokens, completion_tokens, latency_ms, created_at
FROM run_events
WHERE run_id = $1::uuid AND seq = $2`, runID, seq))
	if err == nil {
		return run, existing, nil
	} else if !errors.Is(err, ErrNotFound) {
		return nil, nil, fmt.Errorf("check existing event during verify: %w", err)
	}

	if breakerErr := s.enforceTreeBudgetTx(ctx, tx, root, seq, 0, false); breakerErr != nil {
		if cErr := tx.Commit(ctx); cErr != nil {
			return nil, nil, fmt.Errorf("commit budget circuit breaker: %w", cErr)
		}
		return nil, nil, breakerErr
	}
	return run, nil, nil
}

// AppendEvent durably appends an event to run_events with lease validation BEFORE deduplication
// and shared root_run_id budget/step circuit breaking.
func (s *Store) AppendEvent(ctx context.Context, params AppendEventParams) (*RunEvent, bool, error) {
	if err := validateUUID(params.RunID, "run_id"); err != nil {
		return nil, false, err
	}
	if params.Seq <= 0 {
		return nil, false, fmt.Errorf("%w: seq must be > 0", ErrInvalidInput)
	}
	payload := params.Payload
	if len(payload) == 0 {
		payload = json.RawMessage(`{}`)
	}
	if !json.Valid(payload) {
		return nil, false, fmt.Errorf("%w: event payload must be valid JSON", ErrInvalidInput)
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, false, fmt.Errorf("begin append event tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	run, root, err := s.lockRunHierarchyTx(ctx, tx, params.RunID)
	if err != nil {
		return nil, false, err
	}
	if run.Status == StatusCanceled || root.Status == StatusCanceled {
		return nil, false, ErrRunCanceled
	}
	if run.Status != StatusRunning {
		return nil, false, fmt.Errorf("%w: status=%s", ErrInvalidState, run.Status)
	}
	if params.WorkerID != "" && (run.LeaseOwner == nil || *run.LeaseOwner != params.WorkerID) {
		return nil, false, ErrLeaseLost
	}

	// Lease verified; check for existing event at (run_id, seq) for idempotent retry.
	existing, err := scanRunEvent(tx.QueryRow(ctx, `
SELECT run_id::text, seq, event_type, step_name, idempotency_key,
       payload, cost_usd::float8, prompt_tokens, completion_tokens, latency_ms, created_at
FROM run_events
WHERE run_id = $1::uuid AND seq = $2`,
		params.RunID, params.Seq,
	))
	if err == nil {
		if existing.EventType != params.EventType || existing.StepName != params.StepName {
			return nil, false, fmt.Errorf("%w: seq=%d existing=(%s,%s) incoming=(%s,%s)",
				ErrNonDeterminism, params.Seq, existing.EventType, existing.StepName, params.EventType, params.StepName)
		}
		return existing, true, nil
	} else if !errors.Is(err, ErrNotFound) {
		return nil, false, fmt.Errorf("check existing event: %w", err)
	}

	if !params.RecordBeforeCircuitBrk {
		if breakerErr := s.enforceTreeBudgetTx(ctx, tx, root, params.Seq, params.CostUSD, false); breakerErr != nil {
			if cErr := tx.Commit(ctx); cErr != nil {
				return nil, false, fmt.Errorf("commit budget circuit breaker: %w", cErr)
			}
			return nil, false, breakerErr
		}
	}

	var idemArg any
	if params.IdempotencyKey != "" {
		idemArg = params.IdempotencyKey
	}

	inserted, err := scanRunEvent(tx.QueryRow(ctx, `
INSERT INTO run_events (
	run_id, seq, event_type, step_name, idempotency_key,
	payload, cost_usd, prompt_tokens, completion_tokens, latency_ms
) VALUES (
	$1::uuid, $2, $3, $4, $5,
	$6::jsonb, $7, $8, $9, $10
)
RETURNING run_id::text, seq, event_type, step_name, idempotency_key,
          payload, cost_usd::float8, prompt_tokens, completion_tokens, latency_ms, created_at`,
		params.RunID, params.Seq, params.EventType, params.StepName, idemArg,
		string(payload), params.CostUSD, params.PromptTokens, params.CompletionTokens, params.LatencyMS,
	))
	if err != nil {
		return nil, false, fmt.Errorf("insert run_event: %w", err)
	}

	_, err = tx.Exec(ctx, `
UPDATE agent_runs
SET current_seq = GREATEST(current_seq, $2),
    budget_usd_used = budget_usd_used + $3,
    updated_at = NOW()
WHERE run_id = $1::uuid`,
		params.RunID, params.Seq, params.CostUSD,
	)
	if err != nil {
		return nil, false, fmt.Errorf("update agent_runs after event: %w", err)
	}

	// If external spend was already incurred (e.g. LLM call), we have now durably accounted
	// for the real USD cost; check if total tree spend exceeded budget and trip the circuit breaker.
	if params.RecordBeforeCircuitBrk {
		if breakerErr := s.checkPostSpendBudgetTx(ctx, tx, root); breakerErr != nil {
			if cErr := tx.Commit(ctx); cErr != nil {
				return nil, false, fmt.Errorf("commit post-spend budget breaker: %w", cErr)
			}
			return inserted, false, breakerErr
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, false, fmt.Errorf("commit append event: %w", err)
	}
	return inserted, false, nil
}

// CompleteRun transitions a RUNNING task to COMPLETED, locking ancestors top-down first to avoid AB-BA deadlocks.
func (s *Store) CompleteRun(ctx context.Context, runID, workerID string, output json.RawMessage) (*AgentRun, error) {
	if err := validateUUID(runID, "run_id"); err != nil {
		return nil, err
	}
	if len(output) == 0 {
		output = json.RawMessage(`null`)
	}
	if !json.Valid(output) {
		return nil, fmt.Errorf("%w: output must be valid JSON", ErrInvalidInput)
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("begin complete tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	run, root, err := s.lockRunHierarchyTx(ctx, tx, runID)
	if err != nil {
		return nil, err
	}
	if run.Status == StatusCompleted {
		return run, nil
	}
	if run.Status == StatusCanceled || root.Status == StatusCanceled {
		return nil, ErrRunCanceled
	}
	if run.Status != StatusRunning {
		return nil, fmt.Errorf("%w: status=%s", ErrInvalidState, run.Status)
	}
	if workerID != "" && (run.LeaseOwner == nil || *run.LeaseOwner != workerID) {
		return nil, ErrLeaseLost
	}

	nextSeq := run.CurrentSeq + 1
	_, err = tx.Exec(ctx, `
INSERT INTO run_events (run_id, seq, event_type, step_name, payload)
VALUES ($1::uuid, $2, $3, 'run_completed', $4::jsonb)`,
		runID, nextSeq, EventRunCompleted, string(output),
	)
	if err != nil {
		return nil, fmt.Errorf("insert RUN_COMPLETED event: %w", err)
	}

	updated, err := scanAgentRun(tx.QueryRow(ctx, `
UPDATE agent_runs
SET status = $2,
    output_payload = $3::jsonb,
    current_seq = $4,
    lease_owner = NULL,
    lease_expires_at = NULL,
    updated_at = NOW()
WHERE run_id = $1::uuid
RETURNING `+agentRunSelectCols,
		runID, StatusCompleted, string(output), nextSeq,
	))
	if err != nil {
		return nil, fmt.Errorf("update completed run: %w", err)
	}

	if updated.ParentRunID != nil {
		if err := s.notifyParentChildTerminalTx(ctx, tx, *updated.ParentRunID, updated.RunID, StatusCompleted, output, ""); err != nil {
			return nil, err
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("commit complete run: %w", err)
	}
	return updated, nil
}

// FailRun transitions a RUNNING task to FAILED, locking ancestors top-down first to avoid AB-BA deadlocks.
func (s *Store) FailRun(ctx context.Context, runID, workerID, errorMessage string) (*AgentRun, error) {
	if err := validateUUID(runID, "run_id"); err != nil {
		return nil, err
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("begin fail tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	run, root, err := s.lockRunHierarchyTx(ctx, tx, runID)
	if err != nil {
		return nil, err
	}
	if run.Status == StatusFailed {
		return run, nil
	}
	if run.Status == StatusCanceled || root.Status == StatusCanceled {
		return nil, ErrRunCanceled
	}
	if run.Status != StatusRunning {
		return nil, fmt.Errorf("%w: status=%s", ErrInvalidState, run.Status)
	}
	if workerID != "" && (run.LeaseOwner == nil || *run.LeaseOwner != workerID) {
		return nil, ErrLeaseLost
	}

	errPayload, _ := json.Marshal(map[string]string{"error": errorMessage})
	nextSeq := run.CurrentSeq + 1
	_, err = tx.Exec(ctx, `
INSERT INTO run_events (run_id, seq, event_type, step_name, payload)
VALUES ($1::uuid, $2, $3, 'run_failed', $4::jsonb)`,
		runID, nextSeq, EventRunFailed, string(errPayload),
	)
	if err != nil {
		return nil, fmt.Errorf("insert RUN_FAILED event: %w", err)
	}

	updated, err := scanAgentRun(tx.QueryRow(ctx, `
UPDATE agent_runs
SET status = $2,
    error_message = $3,
    current_seq = $4,
    lease_owner = NULL,
    lease_expires_at = NULL,
    updated_at = NOW()
WHERE run_id = $1::uuid
RETURNING `+agentRunSelectCols,
		runID, StatusFailed, errorMessage, nextSeq,
	))
	if err != nil {
		return nil, fmt.Errorf("update failed run: %w", err)
	}

	if updated.ParentRunID != nil {
		if err := s.notifyParentChildTerminalTx(ctx, tx, *updated.ParentRunID, updated.RunID, StatusFailed, nil, errorMessage); err != nil {
			return nil, err
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("commit fail run: %w", err)
	}
	return updated, nil
}

type eventQuerier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}

func (s *Store) listEvents(ctx context.Context, q eventQuerier, runID string) ([]RunEvent, error) {
	rows, err := q.Query(ctx, `
SELECT run_id::text, seq, event_type, step_name, idempotency_key,
       payload, cost_usd::float8, prompt_tokens, completion_tokens, latency_ms, created_at
FROM run_events
WHERE run_id = $1::uuid
ORDER BY seq ASC`, runID)
	if err != nil {
		return nil, fmt.Errorf("list run_events: %w", err)
	}
	defer rows.Close()

	events := make([]RunEvent, 0)
	for rows.Next() {
		ev, err := scanRunEvent(rows)
		if err != nil {
			return nil, err
		}
		events = append(events, *ev)
	}
	return events, rows.Err()
}
