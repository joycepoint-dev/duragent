package store_test

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/joycepoint-dev/duragent/kernel/internal/store"
)

func openTestStore(t *testing.T) *store.Store {
	t.Helper()
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		t.Skip("DATABASE_URL not set; skipping PostgreSQL store test")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("connect postgres: %v", err)
	}
	t.Cleanup(pool.Close)

	if _, err := store.Migrate(ctx, pool); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	return store.New(pool)
}

func TestStoreLifecycleAndWALIdempotency(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()
	agentType := "test_m1_lifecycle_" + time.Now().Format("150405.000000")

	// 1. SubmitRun
	run, err := st.SubmitRun(ctx, store.SubmitRunParams{
		AgentType:       agentType,
		WorkflowVersion: "v1",
		InputPayload:    json.RawMessage(`{"order_id":"ord_42"}`),
		BudgetUSDLimit:  0.50,
	})
	if err != nil {
		t.Fatalf("SubmitRun failed: %v", err)
	}
	if run.Status != store.StatusQueued {
		t.Fatalf("expected QUEUED, got %s", run.Status)
	}
	if run.RootRunID != run.RunID {
		t.Fatalf("expected root_run_id == run_id")
	}

	// 2. Concurrent PollTask: only one worker claims the task.
	var wg sync.WaitGroup
	claimed := make(chan string, 4)
	for i := 0; i < 4; i++ {
		wg.Add(1)
		workerID := "worker-" + string(rune('a'+i))
		go func(wid string) {
			defer wg.Done()
			r, _, err := st.PollTask(ctx, wid, []string{agentType}, 10)
			if err != nil {
				t.Errorf("PollTask error: %v", err)
				return
			}
			if r != nil {
				claimed <- wid
			}
		}(workerID)
	}
	wg.Wait()
	close(claimed)

	var winner string
	count := 0
	for w := range claimed {
		winner = w
		count++
	}
	if count != 1 {
		t.Fatalf("expected exactly 1 worker to claim run, got %d", count)
	}

	// 3. AppendEvent + idempotent duplicate + non-determinism conflict
	ev1, dedup, err := st.AppendEvent(ctx, store.AppendEventParams{
		RunID:          run.RunID,
		WorkerID:       winner,
		Seq:            1,
		EventType:      store.EventToolCompleted,
		StepName:       "get_order",
		IdempotencyKey: run.RunID + ":1:get_order",
		Payload:        json.RawMessage(`{"output":{"amount":99}}`),
		CostUSD:        0.01,
	})
	if err != nil || dedup || ev1.Seq != 1 {
		t.Fatalf("first AppendEvent unexpected: ev=%v dedup=%v err=%v", ev1, dedup, err)
	}

	// Exact retry returns deduplicated=true
	ev1Dup, dedup, err := st.AppendEvent(ctx, store.AppendEventParams{
		RunID:          run.RunID,
		WorkerID:       winner,
		Seq:            1,
		EventType:      store.EventToolCompleted,
		StepName:       "get_order",
		IdempotencyKey: run.RunID + ":1:get_order",
		Payload:        json.RawMessage(`{"output":{"amount":99}}`),
	})
	if err != nil || !dedup || ev1Dup.Seq != 1 {
		t.Fatalf("duplicate AppendEvent unexpected: ev=%v dedup=%v err=%v", ev1Dup, dedup, err)
	}

	// Conflicting step name at same seq triggers ErrNonDeterminism
	_, _, err = st.AppendEvent(ctx, store.AppendEventParams{
		RunID:     run.RunID,
		WorkerID:  winner,
		Seq:       1,
		EventType: store.EventToolCompleted,
		StepName:  "different_tool",
		Payload:   json.RawMessage(`{}`),
	})
	if !errors.Is(err, store.ErrNonDeterminism) {
		t.Fatalf("expected ErrNonDeterminism, got %v", err)
	}

	// Wrong worker lease rejected
	_, _, err = st.AppendEvent(ctx, store.AppendEventParams{
		RunID:     run.RunID,
		WorkerID:  "rogue-worker",
		Seq:       2,
		EventType: store.EventToolCompleted,
		StepName:  "step2",
		Payload:   json.RawMessage(`{}`),
	})
	if !errors.Is(err, store.ErrLeaseLost) {
		t.Fatalf("expected ErrLeaseLost, got %v", err)
	}

	// 4. CompleteRun
	doneRun, err := st.CompleteRun(ctx, run.RunID, winner, json.RawMessage(`{"status":"ok"}`))
	if err != nil {
		t.Fatalf("CompleteRun failed: %v", err)
	}
	if doneRun.Status != store.StatusCompleted {
		t.Fatalf("expected COMPLETED, got %s", doneRun.Status)
	}

	fetched, events, err := st.GetRun(ctx, run.RunID, true)
	if err != nil {
		t.Fatalf("GetRun failed: %v", err)
	}
	if fetched.Status != store.StatusCompleted || len(events) != 2 {
		t.Fatalf("unexpected GetRun: status=%s events=%d", fetched.Status, len(events))
	}
}

func TestStoreLeaseExpiryReclaim(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()
	agentType := "test_m1_reclaim_" + time.Now().Format("150405.000000")

	run, err := st.SubmitRun(ctx, store.SubmitRunParams{
		AgentType:    agentType,
		InputPayload: json.RawMessage(`{}`),
	})
	if err != nil {
		t.Fatalf("SubmitRun: %v", err)
	}

	claimed1, _, err := st.PollTask(ctx, "worker-dead", []string{agentType}, 1)
	if err != nil || claimed1 == nil || claimed1.RunID != run.RunID {
		t.Fatalf("first PollTask failed: run=%v err=%v", claimed1, err)
	}

	// Wait for 1s lease to expire, reclaim expired leases, then verify another worker claims it.
	time.Sleep(1200 * time.Millisecond)
	reclaimed, err := st.ReclaimExpiredLeases(ctx, 50)
	if err != nil || reclaimed < 1 {
		t.Fatalf("ReclaimExpiredLeases failed: reclaimed=%d err=%v", reclaimed, err)
	}

	claimed2, _, err := st.PollTask(ctx, "worker-alive", []string{agentType}, 10)
	if err != nil || claimed2 == nil || claimed2.RunID != run.RunID {
		t.Fatalf("reclaim PollTask failed: run=%v err=%v", claimed2, err)
	}
	if claimed2.LeaseOwner == nil || *claimed2.LeaseOwner != "worker-alive" {
		t.Fatalf("expected lease_owner=worker-alive, got %v", claimed2.LeaseOwner)
	}
}
