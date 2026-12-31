package store_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/joycepoint-dev/duragent/kernel/internal/store"
)

func TestForkRunCopiesPrefixAndKeepsSourceImmutable(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()
	agentType := "test_fork_" + time.Now().Format("150405.000000")

	src, err := st.SubmitRun(ctx, store.SubmitRunParams{
		AgentType:       agentType,
		WorkflowVersion: "v1",
		InputPayload:    json.RawMessage(`{"order_id":"ord_orig"}`),
		BudgetUSDLimit:  1.0,
	})
	if err != nil {
		t.Fatalf("SubmitRun: %v", err)
	}
	if _, _, err := st.PollTask(ctx, "w-orig", []string{agentType}, 10); err != nil {
		t.Fatalf("PollTask: %v", err)
	}

	for seq := int32(1); seq <= 3; seq++ {
		_, _, err := st.AppendEvent(ctx, store.AppendEventParams{
			RunID:     src.RunID,
			WorkerID:  "w-orig",
			Seq:       seq,
			EventType: store.EventToolCompleted,
			StepName:  "step_" + string(rune('0'+seq)),
			Payload:   json.RawMessage(`{"output":{"step":` + string(rune('0'+seq)) + `,"bad":true}}`),
			CostUSD:   0.01,
		})
		if err != nil {
			t.Fatalf("AppendEvent seq=%d: %v", seq, err)
		}
	}
	if _, err := st.FailRun(ctx, src.RunID, "w-orig", "step 4 failed due to bad step 3 output"); err != nil {
		t.Fatalf("FailRun: %v", err)
	}

	// Fork from seq=3 with overridden step 3 output and overridden model.
	forked, err := st.ForkRun(ctx, store.ForkRunParams{
		SourceRunID:   src.RunID,
		FromSeq:       3,
		OverrideModel: "gpt-4o",
		OverrideEventPayloads: map[int32]json.RawMessage{
			3: json.RawMessage(`{"step":3,"bad":false,"fixed":true}`),
		},
	})
	if err != nil {
		t.Fatalf("ForkRun failed: %v", err)
	}
	if forked.Status != store.StatusQueued || forked.CurrentSeq != 3 {
		t.Fatalf("unexpected forked run: status=%s seq=%d", forked.Status, forked.CurrentSeq)
	}
	if forked.ForkedFromRun == nil || *forked.ForkedFromRun != src.RunID {
		t.Fatalf("expected forked_from_run=%s, got %v", src.RunID, forked.ForkedFromRun)
	}
	if forked.OverrideModel == nil || *forked.OverrideModel != "gpt-4o" {
		t.Fatalf("expected override_model=gpt-4o, got %v", forked.OverrideModel)
	}

	// Verify source run & its events remained 100% immutable!
	srcAfter, srcEvents, err := st.GetRun(ctx, src.RunID, true)
	if err != nil || srcAfter.Status != store.StatusFailed || len(srcEvents) != 4 {
		t.Fatalf("source run mutated! status=%v events=%d err=%v", srcAfter.Status, len(srcEvents), err)
	}
	var origEv3 map[string]any
	_ = json.Unmarshal(srcEvents[2].Payload, &origEv3)
	origOut := origEv3["output"].(map[string]any)
	if origOut["bad"] != true {
		t.Fatalf("source event 3 payload was mutated: %v", origEv3)
	}

	// Verify forked run copied 1..3 and applied override at seq=3.
	_, forkEvents, err := st.GetRun(ctx, forked.RunID, true)
	if err != nil || len(forkEvents) != 3 {
		t.Fatalf("expected 3 copied events on fork, got %d err=%v", len(forkEvents), err)
	}
	var forkEv3 map[string]any
	_ = json.Unmarshal(forkEvents[2].Payload, &forkEv3)
	forkOut := forkEv3["output"].(map[string]any)
	if forkOut["fixed"] != true || forkOut["bad"] != false {
		t.Fatalf("expected overridden output at seq=3, got %v", forkEv3)
	}
}

func TestVersionPinnedPolling(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()
	agentType := "test_verpin_" + time.Now().Format("150405.000000")

	rV1, err := st.SubmitRun(ctx, store.SubmitRunParams{
		AgentType:       agentType,
		WorkflowVersion: "v1",
		InputPayload:    json.RawMessage(`{"v":1}`),
	})
	if err != nil {
		t.Fatalf("SubmitRun v1: %v", err)
	}

	// Worker supporting only v2 must NOT claim the v1 run!
	claimedByV2, _, err := st.PollTaskWithVersions(ctx, "w-v2", []string{agentType}, []string{agentType + "@v2"}, 10)
	if err != nil {
		t.Fatalf("PollTaskWithVersions v2: %v", err)
	}
	if claimedByV2 != nil {
		t.Fatalf("v2-only worker erroneously claimed v1 run %s", claimedByV2.RunID)
	}

	// Worker supporting v1 claims it cleanly!
	claimedByV1, _, err := st.PollTaskWithVersions(ctx, "w-v1", []string{agentType}, []string{agentType + "@v1"}, 10)
	if err != nil || claimedByV1 == nil || claimedByV1.RunID != rV1.RunID {
		t.Fatalf("v1 worker failed to claim v1 run: claimed=%v err=%v", claimedByV1, err)
	}
}

func TestSharedBudgetTreeCircuitBreakerAndCascadeCancel(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()
	agentType := "test_tree_" + time.Now().Format("150405.000000")

	root, err := st.SubmitRun(ctx, store.SubmitRunParams{
		AgentType:      agentType,
		InputPayload:   json.RawMessage(`{"depth":0}`),
		MaxSteps:       5,
		BudgetUSDLimit: 0.05,
	})
	if err != nil {
		t.Fatalf("SubmitRun root: %v", err)
	}
	if _, _, err := st.PollTask(ctx, "w-root", []string{agentType}, 10); err != nil {
		t.Fatalf("PollTask root: %v", err)
	}

	// Parent spawns child 1 -> shares root_run_id
	child1, _, err := st.SpawnChild(ctx, store.SpawnChildParams{
		ParentRunID:    root.RunID,
		WorkerID:       "w-root",
		Seq:            1,
		ChildAgentType: agentType,
		InputPayload:   json.RawMessage(`{"depth":1}`),
	})
	if err != nil {
		t.Fatalf("SpawnChild 1: %v", err)
	}
	if child1.RootRunID != root.RunID {
		t.Fatalf("expected child1 root_run_id=%s, got %s", root.RunID, child1.RootRunID)
	}

	// Child 1 claims and spends $0.03
	claimedChild, _, err := st.PollTask(ctx, "w-child1", []string{agentType}, 10)
	if err != nil || claimedChild == nil || claimedChild.RunID != child1.RunID {
		t.Fatalf("PollTask child1 failed: %v %v", claimedChild, err)
	}
	if _, _, err := st.AppendEvent(ctx, store.AppendEventParams{
		RunID:     child1.RunID,
		WorkerID:  "w-child1",
		Seq:       1,
		EventType: store.EventLLMCompleted,
		StepName:  "gpt-4o-mini",
		Payload:   json.RawMessage(`{"content":{"ok":true}}`),
		CostUSD:   0.03,
	}); err != nil {
		t.Fatalf("child1 AppendEvent $0.03: %v", err)
	}

	// Child 1 tries to spend another $0.03 -> tree total $0.06 > $0.05 limit -> CIRCUIT BREAKER!
	_, _, err = st.AppendEvent(ctx, store.AppendEventParams{
		RunID:     child1.RunID,
		WorkerID:  "w-child1",
		Seq:       2,
		EventType: store.EventLLMCompleted,
		StepName:  "gpt-4o-mini",
		Payload:   json.RawMessage(`{"content":{"ok":true}}`),
		CostUSD:   0.03,
	})
	if !errors.Is(err, store.ErrBudgetExceeded) {
		t.Fatalf("expected ErrBudgetExceeded circuit breaker, got %v", err)
	}

	// Entire tree (both root AND child1) MUST now be CANCELED!
	treeRuns, err := st.ListTreeRuns(ctx, root.RunID)
	if err != nil || len(treeRuns) != 2 {
		t.Fatalf("ListTreeRuns unexpected: len=%d err=%v", len(treeRuns), err)
	}
	for _, r := range treeRuns {
		if r.Status != store.StatusCanceled {
			t.Fatalf("expected run %s to be CANCELED after tree circuit breaker, got %s", r.RunID, r.Status)
		}
	}

	// Further calls from parent MUST fail with ErrRunCanceled!
	_, _, err = st.AppendEvent(ctx, store.AppendEventParams{
		RunID:     root.RunID,
		WorkerID:  "w-root",
		Seq:       2,
		EventType: store.EventToolCompleted,
		StepName:  "should_fail",
		Payload:   json.RawMessage(`{}`),
	})
	if !errors.Is(err, store.ErrRunCanceled) {
		t.Fatalf("expected ErrRunCanceled on canceled parent, got %v", err)
	}
}
