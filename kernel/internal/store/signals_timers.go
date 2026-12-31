package store

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

func scanRunSignal(row pgx.Row) (*RunSignal, error) {
	var sig RunSignal
	err := row.Scan(
		&sig.SignalID,
		&sig.TargetRunID,
		&sig.SignalName,
		&sig.Payload,
		&sig.ConsumedAt,
		&sig.CreatedAt,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, err
	}
	return &sig, nil
}

// SuspendRun suspends a RUNNING agent for either ctx.sleep (waitingSignal=="")
// or ctx.wait_signal (waitingSignal!="").
//   - Locks ancestors top-down via lockRunHierarchyTx and checks budget/cancellation.
//   - Checks (run_id, seq) WAL idempotency BEFORE touching run_signals so retries never double-consume.
//   - If waiting for "child_completed:<id>" and that child is already terminal (e.g. after a Fork),
//     synthesizes the SIGNAL_RECEIVED immediately to prevent cross-child Fork hangs.
//   - Uses PostgreSQL NOW() for wake_at calculation to avoid clock skew.
func (s *Store) SuspendRun(
	ctx context.Context,
	runID, workerID string,
	seq int32,
	waitingSignal string,
	timeoutMS int64,
) (*AgentRun, bool, *RunSignal, error) {
	if err := validateUUID(runID, "run_id"); err != nil {
		return nil, false, nil, err
	}
	if seq <= 0 {
		return nil, false, nil, fmt.Errorf("%w: seq must be > 0", ErrInvalidInput)
	}
	waitingSignal = strings.TrimSpace(waitingSignal)
	if waitingSignal == "" && timeoutMS <= 0 {
		return nil, false, nil, fmt.Errorf("%w: timeout_ms must be > 0 for sleep", ErrInvalidInput)
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, false, nil, fmt.Errorf("begin suspend tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	run, root, err := s.lockRunHierarchyTx(ctx, tx, runID)
	if err != nil {
		return nil, false, nil, err
	}
	if run.Status == StatusCanceled || root.Status == StatusCanceled {
		return nil, false, nil, ErrRunCanceled
	}
	if run.Status != StatusRunning {
		return nil, false, nil, fmt.Errorf("%w: status=%s", ErrInvalidState, run.Status)
	}
	if workerID != "" && (run.LeaseOwner == nil || *run.LeaseOwner != workerID) {
		return nil, false, nil, ErrLeaseLost
	}

	// Idempotency check BEFORE touching run_signals: if (run_id, seq) already committed, return cached signal.
	existingEv, evErr := scanRunEvent(tx.QueryRow(ctx, `
SELECT run_id::text, seq, event_type, step_name, idempotency_key,
       payload, cost_usd::float8, prompt_tokens, completion_tokens, latency_ms, created_at
FROM run_events
WHERE run_id = $1::uuid AND seq = $2`, runID, seq))
	if evErr == nil {
		if existingEv.EventType == EventSignalReceived && existingEv.StepName == waitingSignal {
			var env struct {
				SignalID   string          `json:"signal_id"`
				SignalName string          `json:"signal_name"`
				Payload    json.RawMessage `json:"payload"`
			}
			_ = json.Unmarshal(existingEv.Payload, &env)
			now := existingEv.CreatedAt
			return run, true, &RunSignal{
				SignalID:    env.SignalID,
				TargetRunID: runID,
				SignalName:  waitingSignal,
				Payload:     env.Payload,
				ConsumedAt:  &now,
				CreatedAt:   now,
			}, nil
		}
		return nil, false, nil, fmt.Errorf("%w: seq=%d already has (%s,%s)",
			ErrNonDeterminism, seq, existingEv.EventType, existingEv.StepName)
	} else if !errors.Is(evErr, ErrNotFound) {
		return nil, false, nil, fmt.Errorf("check existing event before suspend: %w", evErr)
	}

	// Enforce shared root_run_id tree budget & step limits before suspending/consuming.
	if breakerErr := s.enforceTreeBudgetTx(ctx, tx, root, seq, 0, false); breakerErr != nil {
		if cErr := tx.Commit(ctx); cErr != nil {
			return nil, false, nil, fmt.Errorf("commit suspend budget circuit breaker: %w", cErr)
		}
		return nil, false, nil, breakerErr
	}

	// If waiting for a signal, check mailbox first for any pre-arrived unconsumed signal.
	if waitingSignal != "" {
		sig, err := scanRunSignal(tx.QueryRow(ctx, `
SELECT signal_id::text, target_run_id::text, signal_name, payload, consumed_at, created_at
FROM run_signals
WHERE target_run_id = $1::uuid AND signal_name = $2 AND consumed_at IS NULL
ORDER BY created_at ASC
FOR UPDATE SKIP LOCKED
LIMIT 1`, runID, waitingSignal))
		if err == nil {
			var consumedAt time.Time
			if err := tx.QueryRow(ctx,
				`UPDATE run_signals SET consumed_at = NOW() WHERE signal_id = $1::uuid RETURNING consumed_at`,
				sig.SignalID,
			).Scan(&consumedAt); err != nil {
				return nil, false, nil, fmt.Errorf("consume pending signal: %w", err)
			}
			sig.ConsumedAt = &consumedAt

			evPayload, _ := json.Marshal(map[string]any{
				"signal_id":   sig.SignalID,
				"signal_name": sig.SignalName,
				"payload":     json.RawMessage(sig.Payload),
				"timed_out":   false,
			})
			idem := hashKey(fmt.Sprintf("%s:%d:signal:%s", runID, seq, sig.SignalID))
			if _, err := tx.Exec(ctx, `
INSERT INTO run_events (run_id, seq, event_type, step_name, idempotency_key, payload)
VALUES ($1::uuid, $2, $3, $4, $5, $6::jsonb)`,
				runID, seq, EventSignalReceived, waitingSignal, idem, string(evPayload),
			); err != nil {
				return nil, false, nil, fmt.Errorf("insert pre-arrived SIGNAL_RECEIVED: %w", err)
			}

			updatedRun, err := scanAgentRun(tx.QueryRow(ctx, `
UPDATE agent_runs
SET current_seq = GREATEST(current_seq, $2), updated_at = NOW()
WHERE run_id = $1::uuid
RETURNING `+agentRunSelectCols, runID, seq))
			if err != nil {
				return nil, false, nil, fmt.Errorf("update run current_seq after signal: %w", err)
			}
			if err := tx.Commit(ctx); err != nil {
				return nil, false, nil, fmt.Errorf("commit immediate signal consume: %w", err)
			}
			return updatedRun, true, sig, nil
		} else if !errors.Is(err, ErrNotFound) {
			return nil, false, nil, fmt.Errorf("query pending signal: %w", err)
		}

		// Cross-child Fork protection: if waiting for a child that is ALREADY terminal (e.g.
		// spawned before ForkRun so its signal went to the source run's mailbox), synthesize
		// the terminal signal immediately instead of hanging forever.
		if strings.HasPrefix(waitingSignal, "child_completed:") {
			childID := strings.TrimPrefix(waitingSignal, "child_completed:")
			if _, parseErr := uuid.Parse(childID); parseErr == nil {
				child, cErr := scanAgentRun(tx.QueryRow(ctx,
					`SELECT `+agentRunSelectCols+` FROM agent_runs WHERE run_id = $1::uuid`, childID))
				if cErr == nil && (child.Status == StatusCompleted || child.Status == StatusFailed || child.Status == StatusCanceled) {
					sigBodyMap := map[string]any{
						"child_run_id": child.RunID,
						"status":       child.Status,
					}
					if len(child.OutputPayload) > 0 && json.Valid(child.OutputPayload) {
						sigBodyMap["output"] = json.RawMessage(child.OutputPayload)
					}
					if child.ErrorMessage != nil && *child.ErrorMessage != "" {
						sigBodyMap["error"] = *child.ErrorMessage
					}
					sigPayload, _ := json.Marshal(sigBodyMap)
					sigID := uuid.New().String()
					evPayload, _ := json.Marshal(map[string]any{
						"signal_id":   sigID,
						"signal_name": waitingSignal,
						"payload":     json.RawMessage(sigPayload),
						"timed_out":   false,
					})
					idem := hashKey(fmt.Sprintf("%s:%d:signal:%s", runID, seq, sigID))
					if _, err := tx.Exec(ctx, `
INSERT INTO run_events (run_id, seq, event_type, step_name, idempotency_key, payload)
VALUES ($1::uuid, $2, $3, $4, $5, $6::jsonb)`,
						runID, seq, EventSignalReceived, waitingSignal, idem, string(evPayload),
					); err != nil {
						return nil, false, nil, fmt.Errorf("insert synthesized child SIGNAL_RECEIVED: %w", err)
					}
					updatedRun, err := scanAgentRun(tx.QueryRow(ctx, `
UPDATE agent_runs
SET current_seq = GREATEST(current_seq, $2), updated_at = NOW()
WHERE run_id = $1::uuid
RETURNING `+agentRunSelectCols, runID, seq))
					if err != nil {
						return nil, false, nil, err
					}
					if err := tx.Commit(ctx); err != nil {
						return nil, false, nil, err
					}
					now := time.Now().UTC()
					return updatedRun, true, &RunSignal{
						SignalID:    sigID,
						TargetRunID: runID,
						SignalName:  waitingSignal,
						Payload:     sigPayload,
						ConsumedAt:  &now,
						CreatedAt:   now,
					}, nil
				}
			}
		}
	}

	var wsArg any
	if waitingSignal != "" {
		wsArg = waitingSignal
	}

	var suspended *AgentRun
	if timeoutMS > 0 {
		suspended, err = scanAgentRun(tx.QueryRow(ctx, `
UPDATE agent_runs
SET status = $2,
    waiting_signal = $3,
    wake_at = NOW() + ($4 * INTERVAL '1 millisecond'),
    lease_owner = NULL,
    lease_expires_at = NULL,
    updated_at = NOW()
WHERE run_id = $1::uuid
RETURNING `+agentRunSelectCols,
			runID, StatusSuspended, wsArg, timeoutMS,
		))
	} else {
		suspended, err = scanAgentRun(tx.QueryRow(ctx, `
UPDATE agent_runs
SET status = $2,
    waiting_signal = $3,
    wake_at = NULL,
    lease_owner = NULL,
    lease_expires_at = NULL,
    updated_at = NOW()
WHERE run_id = $1::uuid
RETURNING `+agentRunSelectCols,
			runID, StatusSuspended, wsArg,
		))
	}
	if err != nil {
		return nil, false, nil, fmt.Errorf("suspend run: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, false, nil, fmt.Errorf("commit suspend run: %w", err)
	}
	return suspended, false, nil, nil
}

// SendSignal delivers a durable signal to a target run's mailbox. If the run is currently
// SUSPENDED waiting on signalName, it consumes the signal, appends SIGNAL_RECEIVED, and
// atomically transitions the run back to QUEUED.
func (s *Store) SendSignal(ctx context.Context, targetRunID, signalName string, payload json.RawMessage) (*RunSignal, bool, error) {
	if err := validateUUID(targetRunID, "target_run_id"); err != nil {
		return nil, false, err
	}
	signalName = strings.TrimSpace(signalName)
	if signalName == "" {
		return nil, false, fmt.Errorf("%w: signal_name is required", ErrInvalidInput)
	}
	if len(payload) == 0 {
		payload = json.RawMessage(`{}`)
	}
	if !json.Valid(payload) {
		return nil, false, fmt.Errorf("%w: signal payload must be valid JSON", ErrInvalidInput)
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, false, fmt.Errorf("begin send signal tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	run, _, err := s.lockRunHierarchyTx(ctx, tx, targetRunID)
	if err != nil {
		return nil, false, err
	}
	if run.Status == StatusCompleted || run.Status == StatusFailed || run.Status == StatusCanceled {
		return nil, false, fmt.Errorf("%w: cannot signal terminal run (%s)", ErrInvalidState, run.Status)
	}

	sigID := uuid.New().String()
	shouldWake := run.Status == StatusSuspended && run.WaitingSignal != nil && *run.WaitingSignal == signalName

	var sig *RunSignal
	if shouldWake {
		sig, err = scanRunSignal(tx.QueryRow(ctx, `
INSERT INTO run_signals (signal_id, target_run_id, signal_name, payload, consumed_at)
VALUES ($1::uuid, $2::uuid, $3, $4::jsonb, NOW())
RETURNING signal_id::text, target_run_id::text, signal_name, payload, consumed_at, created_at`,
			sigID, targetRunID, signalName, string(payload),
		))
	} else {
		sig, err = scanRunSignal(tx.QueryRow(ctx, `
INSERT INTO run_signals (signal_id, target_run_id, signal_name, payload, consumed_at)
VALUES ($1::uuid, $2::uuid, $3, $4::jsonb, NULL)
RETURNING signal_id::text, target_run_id::text, signal_name, payload, consumed_at, created_at`,
			sigID, targetRunID, signalName, string(payload),
		))
	}
	if err != nil {
		return nil, false, fmt.Errorf("insert run_signal: %w", err)
	}

	if shouldWake {
		nextSeq := run.CurrentSeq + 1
		evPayload, _ := json.Marshal(map[string]any{
			"signal_id":   sig.SignalID,
			"signal_name": sig.SignalName,
			"payload":     json.RawMessage(sig.Payload),
			"timed_out":   false,
		})
		idem := hashKey(fmt.Sprintf("%s:%d:signal:%s", targetRunID, nextSeq, sig.SignalID))
		if _, err := tx.Exec(ctx, `
INSERT INTO run_events (run_id, seq, event_type, step_name, idempotency_key, payload)
VALUES ($1::uuid, $2, $3, $4, $5, $6::jsonb)`,
			targetRunID, nextSeq, EventSignalReceived, signalName, idem, string(evPayload),
		); err != nil {
			return nil, false, fmt.Errorf("insert SIGNAL_RECEIVED event: %w", err)
		}

		if _, err := tx.Exec(ctx, `
UPDATE agent_runs
SET status = $2,
    current_seq = $3,
    waiting_signal = NULL,
    wake_at = NULL,
    updated_at = NOW()
WHERE run_id = $1::uuid`,
			targetRunID, StatusQueued, nextSeq,
		); err != nil {
			return nil, false, fmt.Errorf("wake run on signal: %w", err)
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, false, fmt.Errorf("commit send signal: %w", err)
	}
	return sig, shouldWake, nil
}

// ReclaimExpiredLeases resets RUNNING tasks whose worker leases have expired back to QUEUED.
func (s *Store) ReclaimExpiredLeases(ctx context.Context, batchSize int) (int, error) {
	if batchSize <= 0 {
		batchSize = 100
	}
	tag, err := s.pool.Exec(ctx, `
WITH expired AS (
    SELECT run_id
    FROM agent_runs
    WHERE status = 'RUNNING' AND lease_expires_at <= NOW()
    ORDER BY lease_expires_at ASC
    FOR UPDATE SKIP LOCKED
    LIMIT $1
)
UPDATE agent_runs r
SET status = 'QUEUED',
    lease_owner = NULL,
    lease_expires_at = NULL,
    updated_at = NOW()
FROM expired
WHERE r.run_id = expired.run_id`, batchSize)
	if err != nil {
		return 0, fmt.Errorf("reclaim expired leases: %w", err)
	}
	return int(tag.RowsAffected()), nil
}

// WakeExpiredTimers scans SUSPENDED runs whose wake_at <= NOW(), appends TIMER_FIRED,
// and transitions them back to QUEUED. Each run is isolated with a SQL SAVEPOINT so
// a single poison-pill row can never block or roll back healthy timers in the batch.
func (s *Store) WakeExpiredTimers(ctx context.Context, batchSize int) (int, error) {
	if batchSize <= 0 {
		batchSize = 100
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return 0, fmt.Errorf("begin wake timers tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	rows, err := tx.Query(ctx, `
SELECT run_id::text, current_seq, waiting_signal
FROM agent_runs
WHERE status = 'SUSPENDED' AND wake_at IS NOT NULL AND wake_at <= NOW()
ORDER BY wake_at ASC
FOR UPDATE SKIP LOCKED
LIMIT $1`, batchSize)
	if err != nil {
		return 0, fmt.Errorf("query expired timers: %w", err)
	}

	type dueTimer struct {
		runID         string
		currentSeq    int32
		waitingSignal *string
	}
	var due []dueTimer
	for rows.Next() {
		var d dueTimer
		if err := rows.Scan(&d.runID, &d.currentSeq, &d.waitingSignal); err != nil {
			rows.Close()
			return 0, err
		}
		due = append(due, d)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return 0, err
	}
	if len(due) == 0 {
		return 0, nil
	}

	woken := 0
	for i, d := range due {
		spName := fmt.Sprintf("sp_timer_%d", i)
		if _, err := tx.Exec(ctx, "SAVEPOINT "+spName); err != nil {
			return 0, fmt.Errorf("create savepoint %s: %w", spName, err)
		}

		nextSeq := d.currentSeq + 1
		stepName := "sleep"
		payloadMap := map[string]any{"timed_out": false}
		if d.waitingSignal != nil && *d.waitingSignal != "" {
			stepName = *d.waitingSignal
			payloadMap["waiting_signal"] = stepName
			payloadMap["timed_out"] = true
		}
		payloadBytes, _ := json.Marshal(payloadMap)
		idem := hashKey(fmt.Sprintf("%s:%d:timer:%s", d.runID, nextSeq, stepName))

		_, insertErr := tx.Exec(ctx, `
INSERT INTO run_events (run_id, seq, event_type, step_name, idempotency_key, payload)
VALUES ($1::uuid, $2, $3, $4, $5, $6::jsonb)`,
			d.runID, nextSeq, EventTimerFired, stepName, idem, string(payloadBytes),
		)
		if insertErr != nil {
			_, _ = tx.Exec(ctx, "ROLLBACK TO SAVEPOINT "+spName)
			_, _ = tx.Exec(ctx, "RELEASE SAVEPOINT "+spName)
			// Quarantine poison-pill timer so it doesn't block subsequent healthy timers.
			slog.Warn("quarantining poison-pill timer run", "run_id", d.runID, "error", insertErr)
			_, _ = tx.Exec(ctx, `
UPDATE agent_runs
SET status = $2,
    error_message = $3,
    waiting_signal = NULL,
    wake_at = NULL,
    updated_at = NOW()
WHERE run_id = $1::uuid`, d.runID, StatusFailed, "timer wake conflict: "+insertErr.Error())
			continue
		}

		if _, updErr := tx.Exec(ctx, `
UPDATE agent_runs
SET status = $2,
    current_seq = $3,
    waiting_signal = NULL,
    wake_at = NULL,
    updated_at = NOW()
WHERE run_id = $1::uuid`,
			d.runID, StatusQueued, nextSeq,
		); updErr != nil {
			_, _ = tx.Exec(ctx, "ROLLBACK TO SAVEPOINT "+spName)
			_, _ = tx.Exec(ctx, "RELEASE SAVEPOINT "+spName)
			slog.Warn("failed to update timer run", "run_id", d.runID, "error", updErr)
			continue
		}

		if _, relErr := tx.Exec(ctx, "RELEASE SAVEPOINT "+spName); relErr != nil {
			return 0, fmt.Errorf("release savepoint %s: %w", spName, relErr)
		}
		woken++
	}

	if err := tx.Commit(ctx); err != nil {
		return 0, fmt.Errorf("commit wake timers: %w", err)
	}
	return woken, nil
}

func hashKey(raw string) string {
	sum := sha256.Sum256([]byte(raw))
	return hex.EncodeToString(sum[:])
}
