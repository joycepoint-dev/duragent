package store

import (
	"context"
	"fmt"
)

// StatsSnapshot holds live aggregate runtime counters for dashboard, CLI, and Prometheus.
type StatsSnapshot struct {
	StatusCounts     map[string]int64 `json:"status_counts"`
	TotalRuns        int64            `json:"total_runs"`
	TotalEvents      int64            `json:"total_events"`
	TotalUSDUsed     float64          `json:"total_usd_used"`
	ActiveWorkers    int64            `json:"active_workers"`
	PendingApprovals int64            `json:"pending_approvals"`
}

// GetStats computes real-time runtime statistics from PostgreSQL.
func (s *Store) GetStats(ctx context.Context) (*StatsSnapshot, error) {
	snap := &StatsSnapshot{
		StatusCounts: map[string]int64{
			StatusQueued:    0,
			StatusRunning:   0,
			StatusSuspended: 0,
			StatusCompleted: 0,
			StatusFailed:    0,
			StatusCanceled:  0,
		},
	}

	rows, err := s.pool.Query(ctx, `
SELECT status, COUNT(*)::bigint, COALESCE(SUM(budget_usd_used), 0)::float8
FROM agent_runs
GROUP BY status`)
	if err != nil {
		return nil, fmt.Errorf("query run status counts: %w", err)
	}
	for rows.Next() {
		var status string
		var cnt int64
		var usd float64
		if err := rows.Scan(&status, &cnt, &usd); err != nil {
			rows.Close()
			return nil, err
		}
		snap.StatusCounts[status] = cnt
		snap.TotalRuns += cnt
		snap.TotalUSDUsed += usd
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}

	if err := s.pool.QueryRow(ctx, `SELECT COUNT(*)::bigint FROM run_events`).Scan(&snap.TotalEvents); err != nil {
		return nil, fmt.Errorf("count run_events: %w", err)
	}

	if err := s.pool.QueryRow(ctx, `
SELECT COUNT(DISTINCT lease_owner)::bigint
FROM agent_runs
WHERE status = 'RUNNING' AND lease_owner IS NOT NULL AND lease_expires_at > NOW()`).Scan(&snap.ActiveWorkers); err != nil {
		return nil, fmt.Errorf("count active workers: %w", err)
	}

	if err := s.pool.QueryRow(ctx, `
SELECT COUNT(*)::bigint
FROM agent_runs
WHERE status = 'SUSPENDED' AND waiting_signal IS NOT NULL AND waiting_signal NOT LIKE 'child_completed:%'`).Scan(&snap.PendingApprovals); err != nil {
		return nil, fmt.Errorf("count pending approvals: %w", err)
	}

	return snap, nil
}

// ListPendingApprovals returns SUSPENDED runs waiting on external/human signals (excluding internal child waits).
func (s *Store) ListPendingApprovals(ctx context.Context, limit int32) ([]AgentRun, error) {
	if limit <= 0 {
		limit = 50
	} else if limit > 200 {
		limit = 200
	}
	rows, err := s.pool.Query(ctx, `
SELECT `+agentRunSelectCols+`
FROM agent_runs
WHERE status = 'SUSPENDED'
  AND waiting_signal IS NOT NULL
  AND waiting_signal NOT LIKE 'child_completed:%'
ORDER BY updated_at ASC
LIMIT $1`, limit)
	if err != nil {
		return nil, fmt.Errorf("list pending approvals: %w", err)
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
