package llmrouter_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/joycepoint-dev/duragent/kernel/internal/llmrouter"
)

type always429Provider struct {
	id    string
	calls int
}

func (p *always429Provider) Invoke(_ context.Context, req llmrouter.InvokeRequest) (*llmrouter.InvokeResponse, error) {
	p.calls++
	return nil, &llmrouter.RateLimitError{
		BackendID:  p.id,
		Model:      req.Model,
		RetryAfter: 10 * time.Millisecond,
		Message:    "too many requests",
	}
}

func TestSmartRouterPrefixAffinityVsRandomBenchmark(t *testing.T) {
	const (
		numReplicas = 4
		numPrefixes = 8
		numRequests = 200
		cacheCap    = 3 // Each replica fits ~3 prefixes; with 4 replicas HRW holds all 8 prefixes hot!
	)

	runBench := func(strategy llmrouter.RoutingStrategy) (hitRate float64, avgLatencyMS float64) {
		backends := make([]llmrouter.Backend, numReplicas)
		for i := 0; i < numReplicas; i++ {
			id := fmt.Sprintf("vllm-replica-%d", i)
			backends[i] = llmrouter.Backend{
				ID:       id,
				Models:   []string{"gpt-4o-mini"},
				Provider: llmrouter.NewKVCacheSimProvider(id, cacheCap, 1*time.Millisecond, 12*time.Millisecond),
			}
		}
		router := llmrouter.NewSmartRouter(backends, llmrouter.SmartRouterConfig{Strategy: strategy})

		var totalLatencyMS int64
		for i := 0; i < numRequests; i++ {
			prefix := fmt.Sprintf("sys-prefix-%02d", i%numPrefixes)
			resp, err := router.Invoke(context.Background(), llmrouter.InvokeRequest{
				Model:        "gpt-4o-mini",
				MessagesJSON: fmt.Sprintf(`[{"role":"user","content":"req %d"}]`, i),
				PrefixHash:   prefix,
			})
			if err != nil {
				t.Fatalf("Invoke failed (%s): %v", strategy, err)
			}
			totalLatencyMS += int64(resp.LatencyMS)
		}
		stats := router.Stats()
		return stats.CacheHitRate, float64(totalLatencyMS) / float64(numRequests)
	}

	affinityHitRate, affinityAvgMS := runBench(llmrouter.StrategyPrefixAffinity)
	randomHitRate, randomAvgMS := runBench(llmrouter.StrategyRandom)

	t.Logf("Prefix-Affinity: hit_rate=%.1f%% avg_latency=%.2fms | Random: hit_rate=%.1f%% avg_latency=%.2fms",
		affinityHitRate*100, affinityAvgMS, randomHitRate*100, randomAvgMS)

	if affinityHitRate < 0.80 {
		t.Fatalf("expected Prefix-Affinity KV-Cache hit rate >= 80%%, got %.1f%%", affinityHitRate*100)
	}
	if affinityHitRate <= randomHitRate+0.35 {
		t.Fatalf("expected Prefix-Affinity hit rate (%.1f%%) to significantly outperform Random (%.1f%%)",
			affinityHitRate*100, randomHitRate*100)
	}
	if affinityAvgMS >= randomAvgMS*0.65 {
		t.Fatalf("expected Prefix-Affinity latency (%.2fms) < 65%% of Random latency (%.2fms)",
			affinityAvgMS, randomAvgMS)
	}
}

func TestSmartRouter429BackoffAndModelFallback(t *testing.T) {
	primary429 := &always429Provider{id: "openai-gpt4o-primary"}
	fallbackMock := llmrouter.NewMockProvider()

	router := llmrouter.NewSmartRouter(
		[]llmrouter.Backend{
			{ID: "openai-gpt4o-primary", Models: []string{"gpt-4o"}, Provider: primary429},
			{ID: "openai-gpt4o-mini-fallback", Models: []string{"gpt-4o-mini"}, Provider: fallbackMock},
		},
		llmrouter.SmartRouterConfig{
			Strategy:        llmrouter.StrategyPrefixAffinity,
			FallbackModels:  map[string]string{"gpt-4o": "gpt-4o-mini"},
			MaxRetries:      2,
			BaseBackoff:     5 * time.Millisecond,
			DefaultCooldown: 10 * time.Millisecond,
		},
	)

	resp, err := router.Invoke(context.Background(), llmrouter.InvokeRequest{
		Model:        "gpt-4o",
		MessagesJSON: `[{"role":"user","content":"hello fallback"}]`,
		PrefixHash:   "pref-1",
	})
	if err != nil {
		t.Fatalf("SmartRouter should have fallen back cleanly on 429, got error: %v", err)
	}
	if !resp.FallbackUsed {
		t.Fatal("expected FallbackUsed == true")
	}
	if resp.EffectiveModel != "gpt-4o-mini" {
		t.Fatalf("expected EffectiveModel=gpt-4o-mini, got %s", resp.EffectiveModel)
	}
	if fallbackMock.CallCount() != 1 {
		t.Fatalf("expected fallbackMock CallCount == 1, got %d", fallbackMock.CallCount())
	}
	// Verify SmartRouter actually retried primary429 (1 initial + MaxRetries=2 -> 3 attempts) before falling back!
	if primary429.calls != 3 {
		t.Fatalf("expected primary429 to be retried 3 times after cooldown expiry, got %d", primary429.calls)
	}
	if router.Stats().Fallbacks != 1 {
		t.Fatalf("expected router.Stats().Fallbacks == 1, got %d", router.Stats().Fallbacks)
	}
}

type modelSelective429Provider struct {
	id             string
	primary429Hits int
	fallbackHits   int
}

func (p *modelSelective429Provider) Invoke(_ context.Context, req llmrouter.InvokeRequest) (*llmrouter.InvokeResponse, error) {
	if req.Model == "gpt-4o" {
		p.primary429Hits++
		return nil, &llmrouter.RateLimitError{BackendID: p.id, Model: req.Model, RetryAfter: 10 * time.Millisecond}
	}
	p.fallbackHits++
	return &llmrouter.InvokeResponse{
		ContentJSON:    `{"ok":true}`,
		EffectiveModel: req.Model,
		Provider:       "shared-backend",
	}, nil
}

func TestSmartRouterPerModelCooldownOnSharedBackend(t *testing.T) {
	shared := &modelSelective429Provider{id: "shared-openai"}
	router := llmrouter.NewSmartRouter(
		[]llmrouter.Backend{{ID: "shared-openai", Provider: shared}},
		llmrouter.SmartRouterConfig{
			FallbackModels:  map[string]string{"gpt-4o": "gpt-4o-mini"},
			MaxRetries:      1,
			BaseBackoff:     5 * time.Millisecond,
			DefaultCooldown: 500 * time.Millisecond,
		},
	)
	resp, err := router.Invoke(context.Background(), llmrouter.InvokeRequest{
		Model:        "gpt-4o",
		MessagesJSON: `[{"role":"user","content":"test shared backend fallback"}]`,
	})
	if err != nil {
		t.Fatalf("expected fallback to succeed on shared backend, got %v", err)
	}
	if !resp.FallbackUsed || resp.EffectiveModel != "gpt-4o-mini" || shared.fallbackHits != 1 {
		t.Fatalf("unexpected fallback response: resp=%+v shared=%+v", resp, shared)
	}
}
