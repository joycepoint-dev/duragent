package store_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/joycepoint-dev/duragent/kernel/internal/store"
)

func TestSignalsPreArrivalAndLiveWake(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()
	agentType := "test_signals_" + time.Now().Format("150405.000000")

	// Case 1: Live wake on SUSPENDED run
	run1, err := st.SubmitRun(ctx, store.SubmitRunParams{AgentType: agentType, InputPayload: json.RawMessage(`{}`)})
	if err != nil {
		t.Fatalf("SubmitRun 1: %v", err)
	}
	if _, _, err := st.PollTask(ctx, "w1", []string{agentType}, 10); err != nil {
		t.Fatalf("PollTask 1: %v", err)
	}
	sus, already, _, err := st.SuspendRun(ctx, run1.RunID, "w1", 1, "human_approval", 60000)
	if err != nil || already || sus.Status != store.StatusSuspended {
		t.Fatalf("SuspendRun 1 unexpected: status=%v already=%v err=%v", sus, already, err)
	}

	sig, woken, err := st.SendSignal(ctx, run1.RunID, "human_approval", json.RawMessage(`{"approved":true}`))
	if err != nil || !woken || sig.ConsumedAt == nil {
		t.Fatalf("SendSignal live wake failed: woken=%v sig=%v err=%v", woken, sig, err)
	}

	r1, evs1, err := st.GetRun(ctx, run1.RunID, true)
	if err != nil || r1.Status != store.StatusQueued || len(evs1) != 1 || evs1[0].EventType != store.EventSignalReceived {
		t.Fatalf("unexpected run1 after signal: status=%v events=%d err=%v", r1.Status, len(evs1), err)
	}

	// Case 2: Pre-arrived signal buffered in mailbox before wait_signal
	run2, err := st.SubmitRun(ctx, store.SubmitRunParams{AgentType: agentType, InputPayload: json.RawMessage(`{}`)})
	if err != nil {
		t.Fatalf("SubmitRun 2: %v", err)
	}
	sig2, woken2, err := st.SendSignal(ctx, run2.RunID, "human_approval", json.RawMessage(`{"approved":false,"comment":"pre"}`))
	if err != nil || woken2 || sig2.ConsumedAt != nil {
		t.Fatalf("pre-arrived SendSignal unexpected: woken=%v consumed=%v err=%v", woken2, sig2.ConsumedAt, err)
	}

	// Drain run1 first so w2 claims run2
	_, _, _ = st.PollTask(ctx, "w-drain", []string{agentType}, 10)
	claimed2, _, err := st.PollTask(ctx, "w2", []string{agentType}, 10)
	if err != nil || claimed2 == nil || claimed2.RunID != run2.RunID {
		t.Fatalf("PollTask 2 failed: claimed=%v err=%v", claimed2, err)
	}

	r2, already2, consumedSig, err := st.SuspendRun(ctx, run2.RunID, "w2", 1, "human_approval", 60000)
	if err != nil || !already2 || consumedSig == nil || r2.Status != store.StatusRunning {
		t.Fatalf("SuspendRun pre-arrived failed: already=%v status=%v err=%v", already2, r2.Status, err)
	}
}

func TestToolOutboxTwoPhaseCommitAndCrashRecovery(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()
	agentType := "test_outbox_" + time.Now().Format("150405.000000")

	run, err := st.SubmitRun(ctx, store.SubmitRunParams{AgentType: agentType, InputPayload: json.RawMessage(`{}`)})
	if err != nil {
		t.Fatalf("SubmitRun: %v", err)
	}
	if _, _, err := st.PollTask(ctx, "w-crash", []string{agentType}, 1); err != nil {
		t.Fatalf("PollTask: %v", err)
	}

	// Worker 1 begins 2PC outbox (INTENT -> EXECUTING), then simulates crash BEFORE commit!
	ob1, _, committed1, err := st.BeginToolOutbox(ctx, store.BeginToolOutboxParams{
		RunID:          run.RunID,
		WorkerID:       "w-crash",
		Seq:            1,
		ToolName:       "stripe_refund",
		Purity:         store.PuritySideEffect,
		RequestPayload: json.RawMessage(`{"order_id":"ord_1","amount":5000}`),
	})
	if err != nil || committed1 || ob1.Status != store.OutboxExecuting || ob1.AttemptCount != 1 {
		t.Fatalf("BeginToolOutbox #1 unexpected: ob=%+v committed=%v err=%v", ob1, committed1, err)
	}

	// Lease expires -> Reclaimer resets to QUEUED -> Worker 2 reclaims
	time.Sleep(1200 * time.Millisecond)
	if n, err := st.ReclaimExpiredLeases(ctx, 50); err != nil || n < 1 {
		t.Fatalf("ReclaimExpiredLeases failed: n=%d err=%v", n, err)
	}
	reclaimed, _, err := st.PollTask(ctx, "w-recover", []string{agentType}, 10)
	if err != nil || reclaimed == nil || reclaimed.RunID != run.RunID {
		t.Fatalf("PollTask reclaim failed: %v", err)
	}

	// Worker 2 calls BeginToolOutbox with same (run, seq, tool) -> same idempotency_key, attempt_count=2
	ob2, _, committed2, err := st.BeginToolOutbox(ctx, store.BeginToolOutboxParams{
		RunID:          run.RunID,
		WorkerID:       "w-recover",
		Seq:            1,
		ToolName:       "stripe_refund",
		Purity:         store.PuritySideEffect,
		RequestPayload: json.RawMessage(`{"order_id":"ord_1","amount":5000}`),
	})
	if err != nil || committed2 || ob2.IdempotencyKey != ob1.IdempotencyKey || ob2.AttemptCount != 2 {
		t.Fatalf("BeginToolOutbox #2 unexpected: ob=%+v committed=%v err=%v", ob2, committed2, err)
	}

	// Worker 2 commits Phase 2 -> COMMITTED + TOOL_COMPLETED event in single tx
	obDone, ev, dedup, err := st.CommitToolOutbox(ctx, store.CommitToolOutboxParams{
		RunID:           run.RunID,
		WorkerID:        "w-recover",
		Seq:             1,
		ToolName:        "stripe_refund",
		IdempotencyKey:  ob2.IdempotencyKey,
		Success:         true,
		ResponsePayload: json.RawMessage(`{"refund_id":"re_999"}`),
		LatencyMS:       12,
	})
	if err != nil || dedup || obDone.Status != store.OutboxCommitted || ev == nil || ev.Seq != 1 {
		t.Fatalf("CommitToolOutbox failed: ob=%+v ev=%v dedup=%v err=%v", obDone, ev, dedup, err)
	}

	// Re-calling BeginToolOutbox now returns alreadyCommitted=true with cached response!
	ob3, _, committed3, err := st.BeginToolOutbox(ctx, store.BeginToolOutboxParams{
		RunID:          run.RunID,
		WorkerID:       "w-recover",
		Seq:            1,
		ToolName:       "stripe_refund",
		Purity:         store.PuritySideEffect,
		RequestPayload: json.RawMessage(`{"order_id":"ord_1","amount":5000}`),
	})
	if err != nil || !committed3 || string(ob3.ResponsePayload) != `{"refund_id": "re_999"}` && string(ob3.ResponsePayload) != `{"refund_id":"re_999"}` {
		t.Fatalf("BeginToolOutbox #3 should return cached committed response: ob=%+v committed=%v err=%v", ob3, committed3, err)
	}
}
