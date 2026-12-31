package server

import (
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/joycepoint-dev/duragent/kernel/internal/scheduler"
	"github.com/joycepoint-dev/duragent/kernel/internal/store"
)

// runSummaryDTO provides a clean, consistent snake_case JSON representation for REST APIs
// (eliminating PascalCase struct leakage and nil JSON arrays).
type runSummaryDTO struct {
	RunID           string          `json:"run_id"`
	ParentRunID     *string         `json:"parent_run_id,omitempty"`
	RootRunID       string          `json:"root_run_id"`
	AgentType       string          `json:"agent_type"`
	WorkflowVersion string          `json:"workflow_version"`
	Status          string          `json:"status"`
	CurrentSeq      int32           `json:"current_seq"`
	BudgetUSDUsed   float64         `json:"budget_usd_used"`
	BudgetUSDLimit  float64         `json:"budget_usd_limit"`
	WaitingSignal   *string         `json:"waiting_signal,omitempty"`
	InputPayload    json.RawMessage `json:"input_payload"`
	CreatedAt       time.Time       `json:"created_at"`
}

func toRunSummaryDTOs(runs []store.AgentRun) []runSummaryDTO {
	out := make([]runSummaryDTO, 0, len(runs))
	for _, r := range runs {
		input := r.InputPayload
		if len(input) == 0 {
			input = json.RawMessage(`{}`)
		}
		out = append(out, runSummaryDTO{
			RunID:           r.RunID,
			ParentRunID:     r.ParentRunID,
			RootRunID:       r.RootRunID,
			AgentType:       r.AgentType,
			WorkflowVersion: r.WorkflowVersion,
			Status:          r.Status,
			CurrentSeq:      r.CurrentSeq,
			BudgetUSDUsed:   r.BudgetUSDUsed,
			BudgetUSDLimit:  r.BudgetUSDLimit,
			WaitingSignal:   r.WaitingSignal,
			InputPayload:    input,
			CreatedAt:       r.CreatedAt,
		})
	}
	return out
}

// RegisterHTTPRoutes registers REST/observability endpoints (/api/stats, /api/inbox,
// /api/runs/{id}/tree, /metrics, /healthz) alongside the ConnectRPC handler.
func RegisterHTTPRoutes(mux *http.ServeMux, version string, st *store.Store, sched *scheduler.Scheduler) {
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{
			"status":  "ok",
			"version": version,
		})
	})

	mux.HandleFunc("/api/stats", func(w http.ResponseWriter, r *http.Request) {
		snap, err := st.GetStats(r.Context())
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		out := map[string]any{
			"version":           version,
			"status_counts":     snap.StatusCounts,
			"total_runs":        snap.TotalRuns,
			"total_events":      snap.TotalEvents,
			"total_usd_used":    snap.TotalUSDUsed,
			"active_workers":    snap.ActiveWorkers,
			"pending_approvals": snap.PendingApprovals,
		}
		if sched != nil {
			out["reclaimed_leases_total"] = sched.ReclaimedTotal()
			out["timers_fired_total"] = sched.TimersFiredTotal()
		}
		writeJSON(w, http.StatusOK, out)
	})

	mux.HandleFunc("/api/inbox", func(w http.ResponseWriter, r *http.Request) {
		runs, err := st.ListPendingApprovals(r.Context(), 100)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"runs": toRunSummaryDTOs(runs)})
	})

	mux.HandleFunc("/api/runs/", func(w http.ResponseWriter, r *http.Request) {
		trimmed := strings.TrimPrefix(r.URL.Path, "/api/runs/")
		parts := strings.Split(trimmed, "/")
		if len(parts) == 2 && parts[1] == "tree" && parts[0] != "" {
			run, _, err := st.GetRun(r.Context(), parts[0], false)
			if err != nil {
				switch {
				case errors.Is(err, store.ErrNotFound):
					writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
				case errors.Is(err, store.ErrInvalidInput):
					writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
				default:
					writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
				}
				return
			}
			tree, err := st.ListTreeRuns(r.Context(), run.RootRunID)
			if err != nil {
				writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
				return
			}
			writeJSON(w, http.StatusOK, map[string]any{
				"root_run_id": run.RootRunID,
				"runs":        toRunSummaryDTOs(tree),
			})
			return
		}
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "not found"})
	})

	mux.HandleFunc("/metrics", func(w http.ResponseWriter, r *http.Request) {
		snap, err := st.GetStats(r.Context())
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		_, _ = fmt.Fprintln(w, "# HELP duragent_runs_by_status Number of agent runs grouped by status")
		_, _ = fmt.Fprintln(w, "# TYPE duragent_runs_by_status gauge")
		for _, status := range []string{
			store.StatusQueued, store.StatusRunning, store.StatusSuspended,
			store.StatusCompleted, store.StatusFailed, store.StatusCanceled,
		} {
			_, _ = fmt.Fprintf(w, "duragent_runs_by_status{status=%q} %d\n", status, snap.StatusCounts[status])
		}
		_, _ = fmt.Fprintln(w, "# HELP duragent_runs_total Total number of agent runs stored")
		_, _ = fmt.Fprintln(w, "# TYPE duragent_runs_total gauge")
		_, _ = fmt.Fprintf(w, "duragent_runs_total %d\n", snap.TotalRuns)

		_, _ = fmt.Fprintln(w, "# HELP duragent_events_total Total number of WAL run_events stored")
		_, _ = fmt.Fprintln(w, "# TYPE duragent_events_total counter")
		_, _ = fmt.Fprintf(w, "duragent_events_total %d\n", snap.TotalEvents)

		_, _ = fmt.Fprintln(w, "# HELP duragent_budget_usd_used_total Cumulative real USD spent across runs")
		_, _ = fmt.Fprintln(w, "# TYPE duragent_budget_usd_used_total counter")
		_, _ = fmt.Fprintf(w, "duragent_budget_usd_used_total %.6f\n", snap.TotalUSDUsed)

		_, _ = fmt.Fprintln(w, "# HELP duragent_active_workers Distinct workers holding active run leases")
		_, _ = fmt.Fprintln(w, "# TYPE duragent_active_workers gauge")
		_, _ = fmt.Fprintf(w, "duragent_active_workers %d\n", snap.ActiveWorkers)

		_, _ = fmt.Fprintln(w, "# HELP duragent_pending_approvals Suspended runs awaiting human signal approval")
		_, _ = fmt.Fprintln(w, "# TYPE duragent_pending_approvals gauge")
		_, _ = fmt.Fprintf(w, "duragent_pending_approvals %d\n", snap.PendingApprovals)

		if sched != nil {
			_, _ = fmt.Fprintln(w, "# HELP duragent_reclaimed_leases_total Cumulative expired worker leases reclaimed")
			_, _ = fmt.Fprintln(w, "# TYPE duragent_reclaimed_leases_total counter")
			_, _ = fmt.Fprintf(w, "duragent_reclaimed_leases_total %d\n", sched.ReclaimedTotal())

			_, _ = fmt.Fprintln(w, "# HELP duragent_timers_fired_total Cumulative suspended timers woken")
			_, _ = fmt.Fprintln(w, "# TYPE duragent_timers_fired_total counter")
			_, _ = fmt.Fprintf(w, "duragent_timers_fired_total %d\n", sched.TimersFiredTotal())
		}
	})
}

// WithCORS wraps an http.Handler with configurable allowed origins (defaults to local Vite dev origins).
func WithCORS(next http.Handler, allowedOrigins ...string) http.Handler {
	allowAll := false
	allowed := make(map[string]struct{}, len(allowedOrigins))
	for _, o := range allowedOrigins {
		o = strings.TrimSpace(o)
		if o == "" {
			continue
		}
		if o == "*" {
			allowAll = true
		}
		allowed[o] = struct{}{}
	}
	if !allowAll && len(allowed) == 0 {
		allowed["http://localhost:5173"] = struct{}{}
		allowed["http://127.0.0.1:5173"] = struct{}{}
	}

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		origin := r.Header.Get("Origin")
		if allowAll {
			w.Header().Set("Access-Control-Allow-Origin", "*")
		} else if origin != "" {
			if _, ok := allowed[origin]; ok {
				w.Header().Set("Access-Control-Allow-Origin", origin)
				w.Header().Set("Vary", "Origin")
			}
		}
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization, Connect-Protocol-Version, Connect-Timeout-Ms")
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// WithBearerAuth enforces optional static Bearer token authentication on all non-health endpoints.
// When apiToken is empty, authentication is disabled (suitable for local development).
func WithBearerAuth(next http.Handler, apiToken string) http.Handler {
	apiToken = strings.TrimSpace(apiToken)
	if apiToken == "" {
		return next
	}
	expected := []byte("Bearer " + apiToken)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/healthz" || r.Method == http.MethodOptions {
			next.ServeHTTP(w, r)
			return
		}
		provided := []byte(r.Header.Get("Authorization"))
		if subtle.ConstantTimeCompare(provided, expected) != 1 {
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized: valid Bearer token required"})
			return
		}
		next.ServeHTTP(w, r)
	})
}

func writeJSON(w http.ResponseWriter, status int, data any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(data)
}
