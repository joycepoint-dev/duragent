package server_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/jackc/pgx/v5/pgxpool"
	duragentv1 "github.com/joycepoint-dev/duragent/kernel/gen/duragent/v1"
	"github.com/joycepoint-dev/duragent/kernel/gen/duragent/v1/duragentv1connect"
	"github.com/joycepoint-dev/duragent/kernel/internal/llmrouter"
	"github.com/joycepoint-dev/duragent/kernel/internal/server"
	"github.com/joycepoint-dev/duragent/kernel/internal/store"
)

func TestHandlerInvokeLLMDeduplication(t *testing.T) {
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		t.Skip("DATABASE_URL not set; skipping handler integration test")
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

	mockLLM := llmrouter.NewMockProvider()
	h := server.NewHandler("test", store.New(pool), mockLLM, nil)

	mux := http.NewServeMux()
	path, rpcHandler := duragentv1connect.NewDuragentServiceHandler(h)
	mux.Handle(path, rpcHandler)
	ts := httptest.NewServer(mux)
	defer ts.Close()

	client := duragentv1connect.NewDuragentServiceClient(ts.Client(), ts.URL)
	agentType := "test_llm_dedup_" + time.Now().Format("150405.000000")

	submitResp, err := client.SubmitRun(ctx, connect.NewRequest(&duragentv1.SubmitRunRequest{
		AgentType: agentType,
		InputJson: `{"msg":"hi"}`,
	}))
	if err != nil {
		t.Fatalf("SubmitRun: %v", err)
	}
	runID := submitResp.Msg.Run.RunId

	pollResp, err := client.PollTask(ctx, connect.NewRequest(&duragentv1.PollTaskRequest{
		WorkerId:     "w-1",
		AgentTypes:   []string{agentType},
		LeaseSeconds: 30,
	}))
	if err != nil || !pollResp.Msg.HasTask {
		t.Fatalf("PollTask: hasTask=%v err=%v", pollResp.Msg.GetHasTask(), err)
	}

	llmReq := &duragentv1.InvokeLLMRequest{
		RunId:        runID,
		WorkerId:     "w-1",
		Seq:          1,
		Model:        "gpt-4o-mini",
		MessagesJson: `[{"role":"user","content":"summarize order"}]`,
	}

	resp1, err := client.InvokeLLM(ctx, connect.NewRequest(llmReq))
	if err != nil {
		t.Fatalf("first InvokeLLM: %v", err)
	}
	if resp1.Msg.Deduplicated {
		t.Fatal("first InvokeLLM should not be deduplicated")
	}

	// Second call at same seq must replay from WAL without hitting mockLLM again!
	resp2, err := client.InvokeLLM(ctx, connect.NewRequest(llmReq))
	if err != nil {
		t.Fatalf("second InvokeLLM: %v", err)
	}
	if !resp2.Msg.Deduplicated {
		t.Fatal("second InvokeLLM must be deduplicated")
	}
	if resp1.Msg.ContentJson != resp2.Msg.ContentJson {
		t.Fatalf("expected identical content on replay: %s vs %s", resp1.Msg.ContentJson, resp2.Msg.ContentJson)
	}
	if mockLLM.CallCount() != 1 {
		t.Fatalf("expected mockLLM CallCount == 1, got %d", mockLLM.CallCount())
	}

	_, err = client.CompleteRun(ctx, connect.NewRequest(&duragentv1.CompleteRunRequest{
		RunId:      runID,
		WorkerId:   "w-1",
		OutputJson: `{"done":true}`,
	}))
	if err != nil {
		t.Fatalf("CompleteRun: %v", err)
	}
}
