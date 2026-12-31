package llmrouter_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/joycepoint-dev/duragent/kernel/internal/llmrouter"
)

func TestMockProviderDeterministicAndSchema(t *testing.T) {
	p := llmrouter.NewMockProvider()
	schema := `{"type":"object","properties":{"need_human_review":{"type":"boolean"},"reason":{"type":"string"}}}`
	req := llmrouter.InvokeRequest{
		Model:              "gpt-4o-mini",
		MessagesJSON:       `[{"role":"user","content":"Assess refund risk for order 123"}]`,
		ResponseSchemaJSON: schema,
	}

	resp, err := p.Invoke(context.Background(), req)
	if err != nil {
		t.Fatalf("MockProvider.Invoke failed: %v", err)
	}
	if p.CallCount() != 1 {
		t.Fatalf("expected 1 call, got %d", p.CallCount())
	}

	var out map[string]any
	if err := json.Unmarshal([]byte(resp.ContentJSON), &out); err != nil {
		t.Fatalf("invalid json response %q: %v", resp.ContentJSON, err)
	}
	if needReview, ok := out["need_human_review"].(bool); !ok || !needReview {
		t.Fatalf("expected need_human_review=true, got %#v", out["need_human_review"])
	}
	if reason, ok := out["reason"].(string); !ok || reason == "" {
		t.Fatalf("expected non-empty reason, got %#v", out["reason"])
	}
	if resp.CostUSD <= 0 {
		t.Fatalf("expected positive cost, got %f", resp.CostUSD)
	}
}

func TestOpenAICompatibleProvider(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		if r.URL.Path != "/v1/chat/completions" {
			t.Errorf("unexpected path: %s", r.URL.Path)
		}
		if r.Header.Get("Authorization") != "Bearer sk-test" {
			t.Errorf("unexpected auth header: %s", r.Header.Get("Authorization"))
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{
			"choices":[{"message":{"content":"{\"approved\":true,\"summary\":\"ok\"}"}}],
			"usage":{"prompt_tokens":42,"completion_tokens":18}
		}`))
	}))
	defer srv.Close()

	p := llmrouter.NewOpenAICompatibleProvider(srv.URL+"/v1", "sk-test")
	resp, err := p.Invoke(context.Background(), llmrouter.InvokeRequest{
		Model:        "gpt-4o-mini",
		MessagesJSON: `[{"role":"user","content":"hello"}]`,
	})
	if err != nil {
		t.Fatalf("OpenAICompatibleProvider.Invoke failed: %v", err)
	}
	if hits.Load() != 1 {
		t.Fatalf("expected 1 HTTP call, got %d", hits.Load())
	}
	if resp.PromptTokens != 42 || resp.CompletionTokens != 18 {
		t.Fatalf("unexpected tokens: prompt=%d completion=%d", resp.PromptTokens, resp.CompletionTokens)
	}
	if resp.ContentJSON != `{"approved":true,"summary":"ok"}` {
		t.Fatalf("unexpected content: %s", resp.ContentJSON)
	}

	// Verify Markdown ```json ... ``` fence stripping and per-model pricing!
	srvFence := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{
			"choices":[{"message":{"content":"` + "```json\\n{\\\"fenced\\\":true}\\n```" + `"}}],
			"usage":{"prompt_tokens":1000,"completion_tokens":500}
		}`))
	}))
	defer srvFence.Close()
	pFence := llmrouter.NewOpenAICompatibleProvider(srvFence.URL+"/v1", "sk-test")
	r4o, err := pFence.Invoke(context.Background(), llmrouter.InvokeRequest{
		Model:        "gpt-4o",
		MessagesJSON: `[{"role":"user","content":"hi"}]`,
	})
	if err != nil {
		t.Fatalf("fenced Invoke failed: %v", err)
	}
	if r4o.ContentJSON != `{"fenced":true}` {
		t.Fatalf("expected unwrapped JSON from markdown fence, got %s", r4o.ContentJSON)
	}
	// gpt-4o: 1000*2.50/1e6 + 500*10.00/1e6 = 0.0075 (much higher than gpt-4o-mini 0.00045!)
	if r4o.CostUSD < 0.007 || r4o.CostUSD > 0.008 {
		t.Fatalf("expected accurate gpt-4o cost ~0.0075, got %.6f", r4o.CostUSD)
	}
}
