package server

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"

	"github.com/joycepoint-dev/duragent/kernel/internal/scheduler"
	"github.com/joycepoint-dev/duragent/kernel/internal/store"
)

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
		writeJSON(w, http.StatusOK, map[string]any{"runs": runs})
	})

	mux.HandleFunc("/api/runs/", func(w http.ResponseWriter, r *http.Request) {
		trimmed := strings.TrimPrefix(r.URL.Path, "/api/runs/")
		parts := strings.Split(trimmed, "/")
		if len(parts) == 2 && parts[1] == "tree" && parts[0] != "" {
			run, _, err := st.GetRun(r.Context(), parts[0], false)
			if err != nil {
				writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
				return
			}
			tree, err := st.ListTreeRuns(r.Context(), run.RootRunID)
			if err != nil {
				writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
				return
			}
			writeJSON(w, http.StatusOK, map[string]any{
				"root_run_id": run.RootRunID,
				"runs":        tree,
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
		_, _ = fmt.Fprintf(w, "duragent_runs_total %d\n", snap.TotalRuns)
		_, _ = fmt.Fprintf(w, "duragent_events_total %d\n", snap.TotalEvents)
		_, _ = fmt.Fprintf(w, "duragent_budget_usd_used_total %.6f\n", snap.TotalUSDUsed)
		_, _ = fmt.Fprintf(w, "duragent_active_workers %d\n", snap.ActiveWorkers)
		_, _ = fmt.Fprintf(w, "duragent_pending_approvals %d\n", snap.PendingApprovals)
		if sched != nil {
			_, _ = fmt.Fprintf(w, "duragent_reclaimed_leases_total %d\n", sched.ReclaimedTotal())
			_, _ = fmt.Fprintf(w, "duragent_timers_fired_total %d\n", sched.TimersFiredTotal())
		}
	})
}

// WithCORS wraps an http.Handler to allow direct browser requests from the React UI.
func WithCORS(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization, Connect-Protocol-Version, Connect-Timeout-Ms")
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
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
