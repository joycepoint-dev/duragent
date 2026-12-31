package scheduler_test

import (
	"context"
	"encoding/json"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/joycepoint-dev/duragent/kernel/internal/scheduler"
	"github.com/joycepoint-dev/duragent/kernel/internal/store"
)

func openSchedulerTestStore(t *testing.T) *store.Store {
	t.Helper()
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		t.Skip("DATABASE_URL not set; skipping scheduler integration test")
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

func TestSchedulerReclaimsZombieLeaseAndWakesTimers(t *testing.T) {
	st := openSchedulerTestStore(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sched := scheduler.New(st, scheduler.Config{
		ReclaimInterval: 100 * time.Millisecond,
		TimerInterval:   100 * time.Millisecond,
	}, nil)
	wait := sched.Start(ctx)
	defer func() {
		cancel()
		wait()
	}()

	agentType := "test_sched_" + time.Now().Format("150405.000000")

	// 1. Zombie lease reclaim: claim with 1s lease, never heartbeat, verify reclaimer resets to QUEUED.
	runZombie, err := st.SubmitRun(ctx, store.SubmitRunParams{
		AgentType:    agentType,
		InputPayload: json.RawMessage(`{"case":"zombie"}`),
	})
	if err != nil {
		t.Fatalf("SubmitRun zombie: %v", err)
	}
	if _, _, err := st.PollTask(ctx, "dead-worker", []string{agentType}, 1); err != nil {
		t.Fatalf("PollTask zombie: %v", err)
	}

	deadline := time.Now().Add(4 * time.Second)
	reclaimed := false
	for time.Now().Before(deadline) {
		r, _, err := st.GetRun(ctx, runZombie.RunID, false)
		if err != nil {
			t.Fatalf("GetRun zombie: %v", err)
		}
		if r.Status == store.StatusQueued && r.LeaseOwner == nil {
			reclaimed = true
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if !reclaimed {
		t.Fatal("expected scheduler to reclaim expired RUNNING lease back to QUEUED")
	}

	// Claim by healthy worker to prove takeover.
	taken, _, err := st.PollTask(ctx, "healthy-worker", []string{agentType}, 10)
	if err != nil || taken == nil || taken.RunID != runZombie.RunID {
		t.Fatalf("healthy-worker takeover failed: taken=%v err=%v", taken, err)
	}

	// 2. Timer wake: suspend run with 300ms timeout, verify timer scanner appends TIMER_FIRED & wakes to QUEUED.
	_, already, _, err := st.SuspendRun(ctx, runZombie.RunID, "healthy-worker", 1, "human_approval", 300)
	if err != nil || already {
		t.Fatalf("SuspendRun failed: already=%v err=%v", already, err)
	}

	woken := false
	deadline = time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		r, events, err := st.GetRun(ctx, runZombie.RunID, true)
		if err != nil {
			t.Fatalf("GetRun timer: %v", err)
		}
		if r.Status == store.StatusQueued && len(events) == 1 && events[0].EventType == store.EventTimerFired {
			woken = true
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if !woken {
		t.Fatal("expected timer scanner to wake suspended run with TIMER_FIRED event")
	}
}
