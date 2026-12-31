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

func TestHandlerExecuteToolWasmExecAndBearerAuth(t *testing.T) {
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		t.Skip("DATABASE_URL not set; skipping handler wasm_exec test")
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
	h := server.NewHandler("1.0.0", st, llmrouter.NewMockProvider(), nil)
	mux := http.NewServeMux()
	path, rpcHandler := duragentv1connect.NewDuragentServiceHandler(h)
	mux.Handle(path, rpcHandler)
	server.RegisterHTTPRoutes(mux, "1.0.0", st, nil)

	ts := httptest.NewServer(server.WithBearerAuth(mux, "secret-token-123"))
	defer ts.Close()

	// Unauthenticated request to /api/stats MUST return 401
	unauthResp, err := ts.Client().Get(ts.URL + "/api/stats")
	if err != nil || unauthResp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 without Bearer token, got resp=%v err=%v", unauthResp, err)
	}
	_ = unauthResp.Body.Close()

	// /healthz remains accessible without token
	hzResp, err := ts.Client().Get(ts.URL + "/healthz")
	if err != nil || hzResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on /healthz, got resp=%v err=%v", hzResp, err)
	}
	_ = hzResp.Body.Close()

	// ExecuteTool("wasm_exec") via authenticated ConnectRPC client
	authClient := &http.Client{
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			r2 := r.Clone(r.Context())
			r2.Header.Set("Authorization", "Bearer secret-token-123")
			return http.DefaultTransport.RoundTrip(r2)
		}),
	}
	client := duragentv1connect.NewDuragentServiceClient(authClient, ts.URL)
	agentType := "test_wasm_tool_" + time.Now().Format("150405.000000")

	sub, err := client.SubmitRun(ctx, connect.NewRequest(&duragentv1.SubmitRunRequest{
		AgentType: agentType, InputJson: `{}`,
	}))
	if err != nil {
		t.Fatalf("SubmitRun: %v", err)
	}
	runID := sub.Msg.Run.RunId
	if _, err := client.PollTask(ctx, connect.NewRequest(&duragentv1.PollTaskRequest{
		WorkerId: "w-wasm", AgentTypes: []string{agentType}, LeaseSeconds: 30,
	})); err != nil {
		t.Fatalf("PollTask: %v", err)
	}

	// Base64 of minimal add(i32, i32) -> i32 WASM binary
	const wasmAddB64 = "AGFzbQEAAAABBwFgAn9/AX8DAgEABwcBA2FkZAAACgkBBwAgACABags="
	execResp, err := client.ExecuteTool(ctx, connect.NewRequest(&duragentv1.ExecuteToolRequest{
		RunId:       runID,
		WorkerId:    "w-wasm",
		Seq:         1,
		ToolName:    "wasm_exec",
		Purity:      duragentv1.ToolPurity_TOOL_PURITY_READ_ONLY,
		RequestJson: `{"wasm_base64":"` + wasmAddB64 + `","function_name":"add","args":[20,22],"timeout_ms":2000}`,
	}))
	if err != nil {
		t.Fatalf("ExecuteTool wasm_exec failed: %v", err)
	}
	if execResp.Msg.Event == nil || execResp.Msg.Event.LatencyMs <= 0 {
		t.Fatalf("expected non-zero latency_ms on ExecuteTool event, got %+v", execResp.Msg.Event)
	}
	if execResp.Msg.ResponseJson == "" || execResp.Msg.Deduplicated {
		t.Fatalf("unexpected ExecuteTool response: %+v", execResp.Msg)
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
