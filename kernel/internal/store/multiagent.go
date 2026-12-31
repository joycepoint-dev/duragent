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
)

// lockRunAndRootTx locks the root run first (to prevent deadlocks between parent/child)
// and then locks the target run.
func (s *Store) lockRunAndRootTx(ctx context.Context, tx pgx.Tx, runID string) (*AgentRun, *AgentRun, error) {
	var rootRunID string
	err := tx.QueryRow(ctx, `SELECT root_run_id::text FROM agent_runs WHERE run_id = $1::uuid`, runID).Scan(&rootRunID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil, ErrNotFound
		}
		return nil, nil, fmt.Errorf("lookup root_run_id: %w", err)
	}

	root, err := scanAgentRun(tx.QueryRow(ctx,
		`SELECT `+agentRunSelectCols+` FROM agent_runs WHERE run_id = $1::uuid FOR UPDATE`, rootRunID,
	))
	if err != nil {
		return nil, nil, err
	}
	if rootRunID == runID {
		return root, root, nil
	}

	run, err := scanAgentRun(tx.QueryRow(ctx,
		`SELECT `+agentRunSelectCols+` FROM agent_runs WHERE run_id = $1::uuid FOR UPDATE`, runID,
	))
	if err != nil {
		return nil, nil, err
	}
	return run, root, nil
}

// enforceTreeBudgetTx checks USD budget and step limits across the entire root_run_id tree.
// If a limit is breached, it cascade-cancels all non-terminal runs in the tree inside tx
// and returns ErrBudgetExceeded or ErrMaxStepsExceeded. Caller MUST commit tx on breach!
func (s *Store) enforceTreeBudgetTx(
	ctx context.Context,
	tx pgx.Tx,
	root *AgentRun,
	incomingSeq int32,
	incomingCost float64,
	isSpawn bool,
) error {
	var treeBudgetUsed float64
	var treeRunCount int32
	if err := tx.QueryRow(ctx, `
SELECT COALESCE(SUM(budget_usd_used), 0)::float8, COUNT(*)::int
FROM agent_runs
WHERE root_run_id = $1::uuid`, root.RunID).Scan(&treeBudgetUsed, &treeRunCount); err != nil {
		return fmt.Errorf("sum tree budget: %w", err)
	}

	var treeStepEvents int32
	if err := tx.QueryRow(ctx, `
SELECT COUNT(*)::int
FROM run_events re
JOIN agent_runs ar ON ar.run_id = re.run_id
WHERE ar.root_run_id = $1::uuid
  AND re.event_type NOT IN ('RUN_COMPLETED', 'RUN_FAILED', 'RUN_CANCELED')`,
		root.RunID,
	).Scan(&treeStepEvents); err != nil {
		return fmt.Errorf("count tree steps: %w", err)
	}

	// Budget check: exact breach on incoming cost or already exhausted before new work.
	budgetExceeded := (incomingCost > 0 && treeBudgetUsed+incomingCost > root.BudgetUSDLimit+1e-9) ||
		(incomingCost == 0 && treeBudgetUsed >= root.BudgetUSDLimit-1e-9)
	if budgetExceeded {
		reason := fmt.Sprintf("shared tree budget exceeded: used=%.6f + next=%.6f > limit=%.6f",
			treeBudgetUsed, incomingCost, root.BudgetUSDLimit)
		if _, err := s.cascadeCancelTreeTx(ctx, tx, root.RunID, reason); err != nil {
			return err
		}
		return fmt.Errorf("%w: %s", ErrBudgetExceeded, reason)
	}

	projectedSteps := treeStepEvents + 1
	if isSpawn {
		// Include spawned child count so runaway recursive spawning trips max_steps immediately.
		projectedSteps = max(projectedSteps, treeRunCount+1)
	}
	if incomingSeq > root.MaxSteps || projectedSteps > root.MaxSteps {
		reason := fmt.Sprintf("shared tree max_steps exceeded: projected=%d seq=%d limit=%d",
			projectedSteps, incomingSeq, root.MaxSteps)
		if _, err := s.cascadeCancelTreeTx(ctx, tx, root.RunID, reason); err != nil {
			return err
		}
		return fmt.Errorf("%w: %s", ErrMaxStepsExceeded, reason)
	}

	return nil
}

// cascadeCancelTreeTx cancels all non-terminal runs belonging to rootRunID inside tx.
func (s *Store) cascadeCancelTreeTx(ctx context.Context, tx pgx.Tx, rootRunID, reason string) (int32, error) {
	rows, err := tx.Query(ctx, `
SELECT run_id::text, current_seq
FROM agent_runs
WHERE root_run_id = $1::uuid
  AND status IN ('QUEUED', 'RUNNING', 'SUSPENDED')
ORDER BY created_at ASC, run_id ASC
FOR UPDATE`, rootRunID)
	if err != nil {
		return 0, fmt.Errorf("lock tree runs for cancel: %w", err)
	}
	type target struct {
		id  string
		seq int32
	}
	var targets []target
	for rows.Next() {
		var t target
		if err := rows.Scan(&t.id, &t.seq); err != nil {
			rows.Close()
			return 0, err
		}
		targets = append(targets, t)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return 0, err
	}

	payload, _ := json.Marshal(map[string]string{"reason": reason})
	var canceled int32
	for _, t := range targets {
		nextSeq := t.seq + 1
		if _, err := tx.Exec(ctx, `
INSERT INTO run_events (run_id, seq, event_type, step_name, payload)
VALUES ($1::uuid, $2, $3, 'run_canceled', $4::jsonb)`,
			t.id, nextSeq, EventRunCanceled, string(payload),
		); err != nil {
			return canceled, fmt.Errorf("insert RUN_CANCELED for %s: %w", t.id, err)
		}
		if _, err := tx.Exec(ctx, `
UPDATE agent_runs
SET status = $2,
    error_message = $3,
    current_seq = $4,
    waiting_signal = NULL,
    wake_at = NULL,
    lease_owner = NULL,
    lease_expires_at = NULL,
    updated_at = NOW()
WHERE run_id = $1::uuid`,
			t.id, StatusCanceled, reason, nextSeq,
		); err != nil {
			return canceled, fmt.Errorf("update canceled run %s: %w", t.id, err)
		}
		canceled++
	}
	return canceled, nil
}

// notifyParentChildTerminalTx delivers a "child_completed:<childRunID>" signal to the parent
// and wakes the parent if it is SUSPENDED waiting on that child.
func (s *Store) notifyParentChildTerminalTx(
	ctx context.Context,
	tx pgx.Tx,
	parentRunID, childRunID, childStatus string,
	output json.RawMessage,
	errorMsg string,
) error {
	parent, err := scanAgentRun(tx.QueryRow(ctx,
		`SELECT `+agentRunSelectCols+` FROM agent_runs WHERE run_id = $1::uuid FOR UPDATE`, parentRunID,
	))
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return nil
		}
		return err
	}
	if parent.Status == StatusCompleted || parent.Status == StatusFailed || parent.Status == StatusCanceled {
		return nil
	}

	signalName := "child_completed:" + childRunID
	sigBodyMap := map[string]any{
		"child_run_id": childRunID,
		"status":       childStatus,
	}
	if len(output) > 0 && json.Valid(output) {
		sigBodyMap["output"] = json.RawMessage(output)
	}
	if errorMsg != "" {
		sigBodyMap["error"] = errorMsg
	}
	sigBody, _ := json.Marshal(sigBodyMap)

	sigID := uuid.New().String()
	shouldWake := parent.Status == StatusSuspended && parent.WaitingSignal != nil && *parent.WaitingSignal == signalName
	var consumedArg any
	if shouldWake {
		consumedArg = time.Now().UTC()
	}

	if _, err := tx.Exec(ctx, `
INSERT INTO run_signals (signal_id, target_run_id, signal_name, payload, consumed_at)
VALUES ($1::uuid, $2::uuid, $3, $4::jsonb, $5)`,
		sigID, parentRunID, signalName, string(sigBody), consumedArg,
	); err != nil {
		return fmt.Errorf("insert child completion signal: %w", err)
	}

	if shouldWake {
		nextSeq := parent.CurrentSeq + 1
		evPayload, _ := json.Marshal(map[string]any{
			"signal_id":   sigID,
			"signal_name": signalName,
			"payload":     json.RawMessage(sigBody),
			"timed_out":   false,
		})
		idem := hashKey(fmt.Sprintf("%s:%d:signal:%s", parentRunID, nextSeq, sigID))
		if _, err := tx.Exec(ctx, `
INSERT INTO run_events (run_id, seq, event_type, step_name, idempotency_key, payload)
VALUES ($1::uuid, $2, $3, $4, $5, $6::jsonb)`,
			parentRunID, nextSeq, EventSignalReceived, signalName, idem, string(evPayload),
		); err != nil {
			return fmt.Errorf("insert parent SIGNAL_RECEIVED for child: %w", err)
		}
		if _, err := tx.Exec(ctx, `
UPDATE agent_runs
SET status = $2,
    current_seq = $3,
    waiting_signal = NULL,
    wake_at = NULL,
    updated_at = NOW()
WHERE run_id = $1::uuid`,
			parentRunID, StatusQueued, nextSeq,
		); err != nil {
			return fmt.Errorf("wake parent after child terminal: %w", err)
		}
	}
	return nil
}

// SpawnChild creates a child AgentRun sharing root_run_id and records CHILD_SPAWNED on parent.
func (s *Store) SpawnChild(ctx context.Context, params SpawnChildParams) (*AgentRun, *RunEvent, error) {
	if params.Seq <= 0 {
		return nil, nil, fmt.Errorf("seq must be > 0")
	}
	if strings.TrimSpace(params.ChildAgentType) == "" {
		return nil, nil, fmt.Errorf("child_agent_type is required")
	}
	version := params.WorkflowVersion
	if version == "" {
		version = "v1"
	}
	inputPayload := params.InputPayload
	if len(inputPayload) == 0 {
		inputPayload = json.RawMessage(`{}`)
	}
	if !json.Valid(inputPayload) {
		return nil, nil, fmt.Errorf("child input_payload must be valid JSON")
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, nil, fmt.Errorf("begin spawn child tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	parent, root, err := s.lockRunAndRootTx(ctx, tx, params.ParentRunID)
	if err != nil {
		return nil, nil, err
	}
	if parent.Status == StatusCanceled || root.Status == StatusCanceled {
		return nil, nil, ErrRunCanceled
	}

	// Idempotency: if parent already spawned at (parent_run_id, seq), return existing child & event.
	existingEv, err := scanRunEvent(tx.QueryRow(ctx, `
SELECT run_id::text, seq, event_type, step_name, idempotency_key,
       payload, cost_usd::float8, prompt_tokens, completion_tokens, latency_ms, created_at
FROM run_events
WHERE run_id = $1::uuid AND seq = $2`, params.ParentRunID, params.Seq))
	if err == nil {
		if existingEv.EventType != EventChildSpawned || existingEv.StepName != params.ChildAgentType {
			return nil, nil, fmt.Errorf("%w: seq=%d has (%s,%s), expected (%s,%s)",
				ErrNonDeterminism, params.Seq, existingEv.EventType, existingEv.StepName, EventChildSpawned, params.ChildAgentType)
		}
		var meta struct {
			ChildRunID string `json:"child_run_id"`
		}
		_ = json.Unmarshal(existingEv.Payload, &meta)
		if meta.ChildRunID != "" {
			child, cErr := scanAgentRun(tx.QueryRow(ctx,
				`SELECT `+agentRunSelectCols+` FROM agent_runs WHERE run_id = $1::uuid`, meta.ChildRunID))
			if cErr == nil {
				return child, existingEv, nil
			}
		}
		return nil, existingEv, nil
	} else if !errors.Is(err, ErrNotFound) {
		return nil, nil, fmt.Errorf("check existing spawn event: %w", err)
	}

	if parent.Status != StatusRunning {
		return nil, nil, fmt.Errorf("%w: parent status=%s", ErrInvalidState, parent.Status)
	}
	if params.WorkerID != "" && (parent.LeaseOwner == nil || *parent.LeaseOwner != params.WorkerID) {
		return nil, nil, ErrLeaseLost
	}

	// Shared tree budget & max_steps circuit breaker!
	if breakerErr := s.enforceTreeBudgetTx(ctx, tx, root, params.Seq, 0, true); breakerErr != nil {
		if cErr := tx.Commit(ctx); cErr != nil {
			return nil, nil, fmt.Errorf("commit spawn budget circuit breaker: %w", cErr)
		}
		return nil, nil, breakerErr
	}

	childID := uuid.New().String()
	childRun, err := scanAgentRun(tx.QueryRow(ctx, `
INSERT INTO agent_runs (
	run_id, parent_run_id, root_run_id, agent_type, workflow_version,
	status, priority, input_payload, max_steps, budget_usd_limit
) VALUES (
	$1::uuid, $2::uuid, $3::uuid, $4, $5,
	$6, $7, $8::jsonb, $9, $10
)
RETURNING `+agentRunSelectCols,
		childID, parent.RunID, parent.RootRunID, params.ChildAgentType, version,
		StatusQueued, parent.Priority, string(inputPayload), root.MaxSteps, root.BudgetUSDLimit,
	))
	if err != nil {
		return nil, nil, fmt.Errorf("insert child agent_run: %w", err)
	}

	evPayload, _ := json.Marshal(map[string]any{
		"child_run_id":     childRun.RunID,
		"child_agent_type": childRun.AgentType,
		"workflow_version": childRun.WorkflowVersion,
		"input":            json.RawMessage(inputPayload),
	})
	idem := hashKey(fmt.Sprintf("%s:%d:spawn:%s", parent.RunID, params.Seq, params.ChildAgentType))
	ev, err := scanRunEvent(tx.QueryRow(ctx, `
INSERT INTO run_events (run_id, seq, event_type, step_name, idempotency_key, payload)
VALUES ($1::uuid, $2, $3, $4, $5, $6::jsonb)
RETURNING run_id::text, seq, event_type, step_name, idempotency_key,
          payload, cost_usd::float8, prompt_tokens, completion_tokens, latency_ms, created_at`,
		parent.RunID, params.Seq, EventChildSpawned, params.ChildAgentType, idem, string(evPayload),
	))
	if err != nil {
		return nil, nil, fmt.Errorf("insert CHILD_SPAWNED event: %w", err)
	}

	if _, err := tx.Exec(ctx, `
UPDATE agent_runs
SET current_seq = GREATEST(current_seq, $2), updated_at = NOW()
WHERE run_id = $1::uuid`, parent.RunID, params.Seq); err != nil {
		return nil, nil, fmt.Errorf("update parent seq after spawn: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, nil, fmt.Errorf("commit spawn child: %w", err)
	}
	return childRun, ev, nil
}

// CancelRun cancels a single run or cascades cancellation across its entire descendant subtree.
func (s *Store) CancelRun(ctx context.Context, runID string, cascade bool, reason string) (int32, error) {
	if strings.TrimSpace(reason) == "" {
		reason = "canceled by request"
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return 0, fmt.Errorf("begin cancel run tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	target, err := scanAgentRun(tx.QueryRow(ctx,
		`SELECT `+agentRunSelectCols+` FROM agent_runs WHERE run_id = $1::uuid FOR UPDATE`, runID,
	))
	if err != nil {
		return 0, err
	}

	type cancelItem struct {
		id  string
		seq int32
	}
	var items []cancelItem

	if cascade {
		rows, err := tx.Query(ctx, `
WITH RECURSIVE subtree AS (
    SELECT run_id, current_seq, status, created_at
    FROM agent_runs
    WHERE run_id = $1::uuid
    UNION ALL
    SELECT c.run_id, c.current_seq, c.status, c.created_at
    FROM agent_runs c
    JOIN subtree s ON c.parent_run_id = s.run_id
)
SELECT ar.run_id::text, ar.current_seq
FROM agent_runs ar
JOIN subtree st ON st.run_id = ar.run_id
WHERE ar.status IN ('QUEUED', 'RUNNING', 'SUSPENDED')
ORDER BY ar.created_at ASC, ar.run_id ASC
FOR UPDATE OF ar`, runID)
		if err != nil {
			return 0, fmt.Errorf("query cancel subtree: %w", err)
		}
		for rows.Next() {
			var it cancelItem
			if err := rows.Scan(&it.id, &it.seq); err != nil {
				rows.Close()
				return 0, err
			}
			items = append(items, it)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return 0, err
		}
	} else if target.Status == StatusQueued || target.Status == StatusRunning || target.Status == StatusSuspended {
		items = append(items, cancelItem{id: target.RunID, seq: target.CurrentSeq})
	}

	payload, _ := json.Marshal(map[string]string{"reason": reason})
	var canceled int32
	for _, it := range items {
		nextSeq := it.seq + 1
		if _, err := tx.Exec(ctx, `
INSERT INTO run_events (run_id, seq, event_type, step_name, payload)
VALUES ($1::uuid, $2, $3, 'run_canceled', $4::jsonb)`,
			it.id, nextSeq, EventRunCanceled, string(payload),
		); err != nil {
			return canceled, fmt.Errorf("insert RUN_CANCELED for %s: %w", it.id, err)
		}
		if _, err := tx.Exec(ctx, `
UPDATE agent_runs
SET status = $2,
    error_message = $3,
    current_seq = $4,
    waiting_signal = NULL,
    wake_at = NULL,
    lease_owner = NULL,
    lease_expires_at = NULL,
    updated_at = NOW()
WHERE run_id = $1::uuid`,
			it.id, StatusCanceled, reason, nextSeq,
		); err != nil {
			return canceled, fmt.Errorf("mark run canceled %s: %w", it.id, err)
		}
		canceled++
	}

	if canceled > 0 && target.ParentRunID != nil {
		if err := s.notifyParentChildTerminalTx(ctx, tx, *target.ParentRunID, target.RunID, StatusCanceled, nil, reason); err != nil {
			return canceled, err
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return canceled, fmt.Errorf("commit cancel run: %w", err)
	}
	return canceled, nil
}

// ListTreeRuns returns all runs sharing the same root_run_id ordered by creation time.
func (s *Store) ListTreeRuns(ctx context.Context, rootRunID string) ([]AgentRun, error) {
	rows, err := s.pool.Query(ctx,
		`SELECT `+agentRunSelectCols+` FROM agent_runs WHERE root_run_id = $1::uuid ORDER BY created_at ASC`,
		rootRunID,
	)
	if err != nil {
		return nil, fmt.Errorf("list tree runs: %w", err)
	}
	defer rows.Close()

	var runs []AgentRun
	for rows.Next() {
		r, err := scanAgentRun(rows)
		if err != nil {
			return nil, err
		}
		runs = append(runs, *r)
	}
	return runs, rows.Err()
}
