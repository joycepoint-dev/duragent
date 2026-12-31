package store

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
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
// or ctx.wait_signal (waitingSignal!=""). If a matching unconsumed signal is already
// sitting in run_signals, it consumes it immediately inside the same transaction and
// returns alreadySignaled=true without suspending.
func (s *Store) SuspendRun(
	ctx context.Context,
	runID, workerID string,
	seq int32,
	waitingSignal string,
	timeoutMS int64,
) (*AgentRun, bool, *RunSignal, error) {
	if seq <= 0 {
		return nil, false, nil, fmt.Errorf("seq must be > 0")
	}
	waitingSignal = strings.TrimSpace(waitingSignal)
	if waitingSignal == "" && timeoutMS <= 0 {
		return nil, false, nil, fmt.Errorf("timeout_ms must be > 0 for sleep")
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, false, nil, fmt.Errorf("begin suspend tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	run, err := scanAgentRun(tx.QueryRow(ctx,
		`SELECT `+agentRunSelectCols+` FROM agent_runs WHERE run_id = $1::uuid FOR UPDATE`, runID,
	))
	if err != nil {
		return nil, false, nil, err
	}
	if run.Status != StatusRunning {
		return nil, false, nil, fmt.Errorf("%w: status=%s", ErrInvalidState, run.Status)
	}
	if workerID != "" && (run.LeaseOwner == nil || *run.LeaseOwner != workerID) {
		return nil, false, nil, ErrLeaseLost
	}
	if seq > run.MaxSteps {
		return nil, false, nil, fmt.Errorf("%w: seq=%d max=%d", ErrMaxStepsExceeded, seq, run.MaxSteps)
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
			now := time.Now().UTC()
			if _, err := tx.Exec(ctx, `UPDATE run_signals SET consumed_at = $2 WHERE signal_id = $1::uuid`, sig.SignalID, now); err != nil {
				return nil, false, nil, fmt.Errorf("consume pending signal: %w", err)
			}
			sig.ConsumedAt = &now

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
	}

	var wsArg any
	if waitingSignal != "" {
		wsArg = waitingSignal
	}
	var wakeArg any
	if timeoutMS > 0 {
		wakeArg = time.Now().UTC().Add(time.Duration(timeoutMS) * time.Millisecond)
	}

	suspended, err := scanAgentRun(tx.QueryRow(ctx, `
UPDATE agent_runs
SET status = $2,
    waiting_signal = $3,
    wake_at = $4,
    lease_owner = NULL,
    lease_expires_at = NULL,
    updated_at = NOW()
WHERE run_id = $1::uuid
RETURNING `+agentRunSelectCols,
		runID, StatusSuspended, wsArg, wakeArg,
	))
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
	signalName = strings.TrimSpace(signalName)
	if signalName == "" {
		return nil, false, fmt.Errorf("signal_name is required")
	}
	if len(payload) == 0 {
		payload = json.RawMessage(`{}`)
	}
	if !json.Valid(payload) {
		return nil, false, fmt.Errorf("signal payload must be valid JSON")
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, false, fmt.Errorf("begin send signal tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	run, err := scanAgentRun(tx.QueryRow(ctx,
		`SELECT `+agentRunSelectCols+` FROM agent_runs WHERE run_id = $1::uuid FOR UPDATE`, targetRunID,
	))
	if err != nil {
		return nil, false, err
	}
	if run.Status == StatusCompleted || run.Status == StatusFailed || run.Status == StatusCanceled {
		return nil, false, fmt.Errorf("%w: cannot signal terminal run (%s)", ErrInvalidState, run.Status)
	}

	sigID := uuid.New().String()
	shouldWake := run.Status == StatusSuspended && run.WaitingSignal != nil && *run.WaitingSignal == signalName

	var consumedArg any
	if shouldWake {
		consumedArg = time.Now().UTC()
	}

	sig, err := scanRunSignal(tx.QueryRow(ctx, `
INSERT INTO run_signals (signal_id, target_run_id, signal_name, payload, consumed_at)
VALUES ($1::uuid, $2::uuid, $3, $4::jsonb, $5)
RETURNING signal_id::text, target_run_id::text, signal_name, payload, consumed_at, created_at`,
		sigID, targetRunID, signalName, string(payload), consumedArg,
	))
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
// and transitions them back to QUEUED inside a single ACID transaction.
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

	for _, d := range due {
		nextSeq := d.currentSeq + 1
		stepName := "sleep"
		timedOut := false
		payloadMap := map[string]any{"timed_out": false}
		if d.waitingSignal != nil && *d.waitingSignal != "" {
			stepName = *d.waitingSignal
			timedOut = true
			payloadMap["waiting_signal"] = stepName
			payloadMap["timed_out"] = timedOut
		}
		payloadBytes, _ := json.Marshal(payloadMap)
		idem := hashKey(fmt.Sprintf("%s:%d:timer:%s", d.runID, nextSeq, stepName))

		if _, err := tx.Exec(ctx, `
INSERT INTO run_events (run_id, seq, event_type, step_name, idempotency_key, payload)
VALUES ($1::uuid, $2, $3, $4, $5, $6::jsonb)`,
			d.runID, nextSeq, EventTimerFired, stepName, idem, string(payloadBytes),
		); err != nil {
			return 0, fmt.Errorf("insert TIMER_FIRED for %s: %w", d.runID, err)
		}

		if _, err := tx.Exec(ctx, `
UPDATE agent_runs
SET status = $2,
    current_seq = $3,
    waiting_signal = NULL,
    wake_at = NULL,
    updated_at = NOW()
WHERE run_id = $1::uuid`,
			d.runID, StatusQueued, nextSeq,
		); err != nil {
			return 0, fmt.Errorf("wake run %s after timer: %w", d.runID, err)
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return 0, fmt.Errorf("commit wake timers: %w", err)
	}
	return len(due), nil
}

func hashKey(raw string) string {
	sum := sha256.Sum256([]byte(raw))
	return hex.EncodeToString(sum[:])
}
