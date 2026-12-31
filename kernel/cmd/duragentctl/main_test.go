package main

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/joycepoint-dev/duragent/kernel/gen/duragent/v1/duragentv1connect"
	"github.com/joycepoint-dev/duragent/kernel/internal/llmrouter"
	"github.com/joycepoint-dev/duragent/kernel/internal/scheduler"
	"github.com/joycepoint-dev/duragent/kernel/internal/server"
	"github.com/joycepoint-dev/duragent/kernel/internal/store"
)

func TestCLISubmitInspectSignalForkCancelStats(t *testing.T) {
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		t.Skip("DATABASE_URL not set; skipping duragentctl integration test")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("connect postgres: %v", err)
	}
	defer pool.Close()

	if _, err := store.Migrate(ctx, pool); err != nil {
		t.Fatalf("migrate: %v", err)
	}

	st := store.New(pool)
	sched := scheduler.New(st, scheduler.Config{}, nil)
	svc := server.NewHandler("1.0.0-test", st, llmrouter.NewMockProvider(), nil)

	mux := http.NewServeMux()
	path, h := duragentv1connect.NewDuragentServiceHandler(svc)
	mux.Handle(path, h)
	server.RegisterHTTPRoutes(mux, "1.0.0-test", st, sched)
	ts := httptest.NewServer(server.WithCORS(mux))
	defer ts.Close()

	runCmd := func(args ...string) string {
		t.Helper()
		var buf bytes.Buffer
		if err := runCLI(args, &buf); err != nil {
			t.Fatalf("runCLI(%v) failed: %v", args, err)
		}
		return buf.String()
	}

	// 1. health
	out := runCmd("health", "--kernel", ts.URL)
	if !strings.Contains(out, "status=ok") {
		t.Fatalf("unexpected health output: %s", out)
	}

	// 2. submit
	out = runCmd("run", "submit", "cli_test_agent", "--input", `{"order_id":"ord_cli"}`, "--budget-usd", "0.5", "--kernel", ts.URL)
	if !strings.Contains(out, "run_id=") {
		t.Fatalf("unexpected submit output: %s", out)
	}
	runID := strings.TrimPrefix(strings.Fields(out)[0], "run_id=")

	// 3. inspect --events (also verifies mixed flag ordering: --kernel URL before positional runID!)
	out = runCmd("run", "inspect", "--kernel", ts.URL, runID, "--events")
	if !strings.Contains(out, "cli_test_agent@v1") {
		t.Fatalf("unexpected inspect output: %s", out)
	}

	// 3b. list --status QUEUED
	out = runCmd("run", "list", "--status", "QUEUED", "--agent-type", "cli_test_agent", "--kernel", ts.URL)
	if !strings.Contains(out, runID) {
		t.Fatalf("expected runID in `run list --status QUEUED`, got: %s", out)
	}

	// 4. signal
	out = runCmd("run", "signal", runID, "human_approval", "--payload", `{"approved":true}`, "--kernel", ts.URL)
	if !strings.Contains(out, "signal_id=") {
		t.Fatalf("unexpected signal output: %s", out)
	}

	// 5. fork from seq 0
	out = runCmd("run", "fork", runID, "--from-seq", "0", "--override-model", "gpt-4o", "--kernel", ts.URL)
	if !strings.Contains(out, "forked_run_id=") {
		t.Fatalf("unexpected fork output: %s", out)
	}
	forkID := strings.TrimPrefix(strings.Fields(out)[0], "forked_run_id=")

	// 6. cancel both
	out = runCmd("run", "cancel", runID, "--cascade", "--kernel", ts.URL)
	if !strings.Contains(out, "canceled_count=1") {
		t.Fatalf("unexpected cancel output: %s", out)
	}
	_ = runCmd("run", "cancel", forkID, "--cascade", "--kernel", ts.URL)

	// 7. stats
	out = runCmd("stats", "--kernel", ts.URL)
	if !strings.Contains(out, "Total Runs:") || !strings.Contains(out, "Duragent Kernel 1.0.0-test") {
		t.Fatalf("unexpected stats output: %s", out)
	}
}
