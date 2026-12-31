package store_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/joycepoint-dev/duragent/kernel/internal/store"
)

// Audit P0 #1: Concurrent child CompleteRun vs parent cascade CancelRun must NEVER deadlock (40P01).
func TestNoABBADeadlockParentCancelVsChildComplete(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()

	for iter := 0; iter < 10; iter++ {
		agentType := fmt.Sprintf("test_ab_ba_%d_%s", iter, time.Now().Format("150405.000000"))
		parent, err := st.SubmitRun(ctx, store.SubmitRunParams{AgentType: agentType, InputPayload: json.RawMessage(`{}`)})
		if err != nil {
			t.Fatalf("SubmitRun parent: %v", err)
		}
		if _, _, err := st.PollTask(ctx, "w-p", []string{agentType}, 10); err != nil {
			t.Fatalf("PollTask parent: %v", err)
		}
		child, _, err := st.SpawnChild(ctx, store.SpawnChildParams{
			ParentRunID: parent.RunID, WorkerID: "w-p", Seq: 1, ChildAgentType: agentType,
		})
		if err != nil {
			t.Fatalf("SpawnChild: %v", err)
		}
		if _, _, err := st.PollTask(ctx, "w-c", []string{agentType}, 10); err != nil {
			t.Fatalf("PollTask child: %v", err)
		}

		var wg sync.WaitGroup
		errs := make(chan error, 2)
		wg.Add(2)
		go func() {
			defer wg.Done()
			if _, err := st.CompleteRun(ctx, child.RunID, "w-c", json.RawMessage(`{"ok":true}`)); err != nil {
				if !errors.Is(err, store.ErrRunCanceled) && !errors.Is(err, store.ErrLeaseLost) {
					errs <- fmt.Errorf("child CompleteRun unexpected err: %w", err)
				}
			}
		}()
		go func() {
			defer wg.Done()
			if _, err := st.CancelRun(ctx, parent.RunID, true, "race cancel"); err != nil {
				errs <- fmt.Errorf("parent CancelRun unexpected err: %w", err)
			}
		}()
		wg.Wait()
		close(errs)
		for err := range errs {
			t.Fatalf("iter %d deadlock or unexpected error: %v", iter, err)
		}
	}
}

// Audit P0 #5 + P2 #16: Outbox cross-run ownership, tree budget enforcement, SuspendRun retry idempotency,
// and zombie worker lease check BEFORE dedup.
func TestOutboxOwnershipSuspendIdempotencyAndZombieLeaseBeforeDedup(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()
	agentType := "test_audit_p0_5_" + time.Now().Format("150405.000000")

	r1, err := st.SubmitRun(ctx, store.SubmitRunParams{AgentType: agentType, MaxSteps: 5, InputPayload: json.RawMessage(`{}`)})
	if err != nil {
		t.Fatalf("SubmitRun r1: %v", err)
	}
	r2, err := st.SubmitRun(ctx, store.SubmitRunParams{AgentType: agentType, MaxSteps: 5, InputPayload: json.RawMessage(`{}`)})
	if err != nil {
		t.Fatalf("SubmitRun r2: %v", err)
	}
	if _, _, err := st.PollTask(ctx, "w-1", []string{agentType}, 10); err != nil {
		t.Fatalf("PollTask r1: %v", err)
	}
	if _, _, err := st.PollTask(ctx, "w-2", []string{agentType}, 10); err != nil {
		t.Fatalf("PollTask r2: %v", err)
	}

	// Cross-run outbox key hijacking MUST be rejected!
	sharedKey := "custom-shared-key-" + r1.RunID
	if _, _, _, err := st.BeginToolOutbox(ctx, store.BeginToolOutboxParams{
		RunID: r1.RunID, WorkerID: "w-1", Seq: 1, ToolName: "pay", Purity: store.PuritySideEffect, IdempotencyKey: sharedKey,
	}); err != nil {
		t.Fatalf("BeginToolOutbox r1: %v", err)
	}
	if _, _, _, err := st.BeginToolOutbox(ctx, store.BeginToolOutboxParams{
		RunID: r2.RunID, WorkerID: "w-2", Seq: 1, ToolName: "pay", Purity: store.PuritySideEffect, IdempotencyKey: sharedKey,
	}); !errors.Is(err, store.ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput on cross-run outbox key conflict, got %v", err)
	}

	// Zombie worker retrying already-committed seq=1 MUST get ErrLeaseLost (NOT deduplicated=true)!
	if _, _, _, err := st.CommitToolOutbox(ctx, store.CommitToolOutboxParams{
		RunID: r1.RunID, WorkerID: "w-1", Seq: 1, ToolName: "pay", IdempotencyKey: sharedKey, Success: true, ResponsePayload: json.RawMessage(`{"ok":true}`),
	}); err != nil {
		t.Fatalf("CommitToolOutbox r1: %v", err)
	}
	if _, _, err := st.AppendEvent(ctx, store.AppendEventParams{
		RunID: r1.RunID, WorkerID: "zombie-worker", Seq: 1, EventType: store.EventToolCompleted, StepName: "pay",
	}); !errors.Is(err, store.ErrLeaseLost) {
		t.Fatalf("expected ErrLeaseLost for zombie worker retrying committed seq=1, got %v", err)
	}

	// SuspendRun retry idempotency: pre-arrive TWO signals, call SuspendRun(seq=2) twice -> must NOT consume 2nd signal!
	if _, _, err := st.SendSignal(ctx, r1.RunID, "approval", json.RawMessage(`{"n":1}`)); err != nil {
		t.Fatalf("SendSignal 1: %v", err)
	}
	if _, _, err := st.SendSignal(ctx, r1.RunID, "approval", json.RawMessage(`{"n":2}`)); err != nil {
		t.Fatalf("SendSignal 2: %v", err)
	}
	_, already1, sig1, err := st.SuspendRun(ctx, r1.RunID, "w-1", 2, "approval", 5000)
	if err != nil || !already1 || sig1 == nil {
		t.Fatalf("first SuspendRun failed: already=%v err=%v", already1, err)
	}
	_, already2, sig2, err := st.SuspendRun(ctx, r1.RunID, "w-1", 2, "approval", 5000)
	if err != nil || !already2 || sig2 == nil || sig2.SignalID != sig1.SignalID {
		t.Fatalf("retry SuspendRun must be idempotent and return same signal: sig1=%v sig2=%v err=%v", sig1, sig2, err)
	}
}

// Audit P1 #10 & #12 & P2 #15: ForkRun terminal seq guard + bare {"content":"hi"} override + inherited cost,
// CancelRun on COMPLETED parent with running child must not falsely signal grandparent,
// and WakeExpiredTimers SAVEPOINT isolates poison pills.
func TestForkGuardsCancelFalseNotificationAndTimerPoisonPill(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()
	agentType := "test_audit_p1_" + time.Now().Format("150405.000000")

	// 1. ForkRun terminal seq guard & bare {"content":"hi"} override preservation
	r, err := st.SubmitRun(ctx, store.SubmitRunParams{AgentType: agentType, InputPayload: json.RawMessage(`{}`)})
	if err != nil {
		t.Fatalf("SubmitRun: %v", err)
	}
	if _, _, err := st.PollTask(ctx, "w-1", []string{agentType}, 10); err != nil {
		t.Fatalf("PollTask: %v", err)
	}
	if _, _, err := st.AppendEvent(ctx, store.AppendEventParams{
		RunID: r.RunID, WorkerID: "w-1", Seq: 1, EventType: store.EventLLMCompleted, StepName: "gpt-4o-mini",
		Payload: json.RawMessage(`{"model":"gpt-4o-mini","content":{"content":"orig"}}`), CostUSD: 0.05,
	}); err != nil {
		t.Fatalf("AppendEvent: %v", err)
	}
	if _, err := st.CompleteRun(ctx, r.RunID, "w-1", json.RawMessage(`{"done":true}`)); err != nil {
		t.Fatalf("CompleteRun: %v", err)
	}

	// seq=2 is RUN_COMPLETED -> ForkRun(from_seq=2) MUST be rejected with ErrInvalidInput!
	if _, err := st.ForkRun(ctx, store.ForkRunParams{SourceRunID: r.RunID, FromSeq: 2}); !errors.Is(err, store.ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput when forking from terminal seq=2, got %v", err)
	}

	// Override with bare payload {"content":"replaced"} MUST be wrapped inside envelope (not stripped to "replaced"!)
	forked, err := st.ForkRun(ctx, store.ForkRunParams{
		SourceRunID:           r.RunID,
		FromSeq:               1,
		OverrideEventPayloads: map[int32]json.RawMessage{1: json.RawMessage(`{"content":"replaced"}`)},
	})
	if err != nil {
		t.Fatalf("ForkRun valid: %v", err)
	}
	if forked.BudgetUSDUsed != 0 || forked.InheritedBudgetUSD < 0.049 {
		t.Fatalf("expected forked budget_usd_used=0 and inherited=0.05, got used=%f inherited=%f",
			forked.BudgetUSDUsed, forked.InheritedBudgetUSD)
	}
	_, fEvents, err := st.GetRun(ctx, forked.RunID, true)
	if err != nil || len(fEvents) != 1 {
		t.Fatalf("GetRun forked failed: len=%d err=%v", len(fEvents), err)
	}
	var env map[string]any
	_ = json.Unmarshal(fEvents[0].Payload, &env)
	inner, ok := env["content"].(map[string]any)
	if !ok || inner["content"] != "replaced" {
		t.Fatalf("expected bare {content:replaced} wrapped in envelope, got %v", env)
	}

	// 2. WakeExpiredTimers SAVEPOINT poison-pill isolation
	poisonType := "test_poison_" + time.Now().Format("150405.000000")
	rPoison, _ := st.SubmitRun(ctx, store.SubmitRunParams{AgentType: poisonType, InputPayload: json.RawMessage(`{}`)})
	rHealthy, _ := st.SubmitRun(ctx, store.SubmitRunParams{AgentType: poisonType, InputPayload: json.RawMessage(`{}`)})
	_, _, _ = st.PollTask(ctx, "w-p1", []string{poisonType}, 10)
	_, _, _ = st.PollTask(ctx, "w-p2", []string{poisonType}, 10)
	_, _, _, _ = st.SuspendRun(ctx, rPoison.RunID, "w-p1", 1, "", 50)
	_, _, _, _ = st.SuspendRun(ctx, rHealthy.RunID, "w-p2", 1, "", 50)
	// Corrupt rPoison by inserting a conflicting event at seq=1 while current_seq=0
	_, _ = st.Pool().Exec(ctx, `INSERT INTO run_events (run_id, seq, event_type, step_name, payload) VALUES ($1::uuid, 1, 'TOOL_COMPLETED', 'corrupt', '{}'::jsonb)`, rPoison.RunID)
	time.Sleep(120 * time.Millisecond)

	if _, err := st.WakeExpiredTimers(ctx, 50); err != nil {
		t.Fatalf("WakeExpiredTimers should isolate poison pill, got err=%v", err)
	}
	hRun, _, _ := st.GetRun(ctx, rHealthy.RunID, false)
	pRun, _, _ := st.GetRun(ctx, rPoison.RunID, false)
	if hRun.Status != store.StatusQueued || pRun.Status != store.StatusFailed {
		t.Fatalf("expected healthy=QUEUED and poison=FAILED, got healthy=%s poison=%s", hRun.Status, pRun.Status)
	}

	// 3. Audit P1 #12: CancelRun(target, cascade=true) when target is ALREADY COMPLETED
	//    must cancel descendants WITHOUT sending a false CANCELED signal to target's parent!
	treeType := "test_cancel_false_sig_" + time.Now().Format("150405.000000")
	gp, _ := st.SubmitRun(ctx, store.SubmitRunParams{AgentType: treeType, InputPayload: json.RawMessage(`{}`)})
	_, _, _ = st.PollTask(ctx, "w-gp", []string{treeType}, 10)
	mid, _, _ := st.SpawnChild(ctx, store.SpawnChildParams{ParentRunID: gp.RunID, WorkerID: "w-gp", Seq: 1, ChildAgentType: treeType})
	_, _, _ = st.PollTask(ctx, "w-mid", []string{treeType}, 10)
	leaf, _, _ := st.SpawnChild(ctx, store.SpawnChildParams{ParentRunID: mid.RunID, WorkerID: "w-mid", Seq: 1, ChildAgentType: treeType})
	// Complete mid (delivers 1 COMPLETED signal to gp), leave leaf QUEUED!
	if _, err := st.CompleteRun(ctx, mid.RunID, "w-mid", json.RawMessage(`{"done":"mid"}`)); err != nil {
		t.Fatalf("CompleteRun mid: %v", err)
	}
	// Now cascade-cancel mid (already COMPLETED) -> cancels leaf ONLY, must NOT send a 2nd CANCELED signal to gp!
	canceledCnt, err := st.CancelRun(ctx, mid.RunID, true, "cleanup orphan leaf")
	if err != nil || canceledCnt != 1 {
		t.Fatalf("expected canceledCnt=1 (leaf only), got %d err=%v", canceledCnt, err)
	}
	leafAfter, _, _ := st.GetRun(ctx, leaf.RunID, false)
	if leafAfter.Status != store.StatusCanceled {
		t.Fatalf("expected leaf CANCELED, got %s", leafAfter.Status)
	}
	var gpSigCount int
	_ = st.Pool().QueryRow(ctx, `SELECT COUNT(*) FROM run_signals WHERE target_run_id = $1::uuid AND signal_name = $2`,
		gp.RunID, "child_completed:"+mid.RunID).Scan(&gpSigCount)
	if gpSigCount != 1 {
		t.Fatalf("expected exactly 1 completion signal on grandparent (no false CANCELED signal), got %d", gpSigCount)
	}
}
