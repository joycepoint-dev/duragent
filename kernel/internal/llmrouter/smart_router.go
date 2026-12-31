package llmrouter

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand/v2"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// Backend represents a single LLM serving replica (e.g. a vLLM worker or provider endpoint).
type Backend struct {
	ID       string
	Models   []string // Empty means accepts any model
	Provider Provider
}

func (b *Backend) supportsModel(model string) bool {
	if len(b.Models) == 0 {
		return true
	}
	for _, m := range b.Models {
		if m == model || m == "*" {
			return true
		}
	}
	return false
}

// RoutingStrategy controls how SmartRouter selects among healthy replicas.
type RoutingStrategy string

const (
	StrategyPrefixAffinity RoutingStrategy = "prefix_affinity"
	StrategyRandom         RoutingStrategy = "random"
)

// SmartRouterConfig configures multi-backend prefix-affinity routing, 429 backoff, and fallback.
type SmartRouterConfig struct {
	Strategy        RoutingStrategy
	FallbackModels  map[string]string // e.g. {"gpt-4o": "gpt-4o-mini"}
	MaxRetries      int
	BaseBackoff     time.Duration
	MaxBackoff      time.Duration
	DefaultCooldown time.Duration
}

// SmartRouter implements LLM-aware scheduling:
//   - Highest Random Weight (HRW) rendezvous hashing on PrefixHash for KV-Cache affinity
//   - Per-(backend, model) adaptive 429 cooldown and exponential backoff retries
//   - Automatic model degradation/fallback when primary model backends are exhausted
type SmartRouter struct {
	cfg      SmartRouterConfig
	backends []Backend

	mu            sync.RWMutex
	cooldownUntil map[string]time.Time

	totalRequests atomic.Int64
	cacheHits     atomic.Int64
	fallbacks     atomic.Int64
}

// NewSmartRouter builds a SmartRouter over the provided backends.
func NewSmartRouter(backends []Backend, cfg SmartRouterConfig) *SmartRouter {
	if cfg.Strategy == "" {
		cfg.Strategy = StrategyPrefixAffinity
	}
	if cfg.MaxRetries <= 0 {
		cfg.MaxRetries = 2
	}
	if cfg.BaseBackoff <= 0 {
		cfg.BaseBackoff = 25 * time.Millisecond
	}
	if cfg.MaxBackoff <= 0 {
		cfg.MaxBackoff = 5 * time.Second
	}
	if cfg.DefaultCooldown <= 0 {
		cfg.DefaultCooldown = 500 * time.Millisecond
	}
	fb := make(map[string]string, len(cfg.FallbackModels))
	for k, v := range cfg.FallbackModels {
		fb[k] = v
	}
	cfg.FallbackModels = fb

	bCopy := make([]Backend, len(backends))
	copy(bCopy, backends)

	return &SmartRouter{
		cfg:           cfg,
		backends:      bCopy,
		cooldownUntil: make(map[string]time.Time),
	}
}

// RouterStats returns cumulative routing metrics.
type RouterStats struct {
	TotalRequests int64
	CacheHits     int64
	CacheHitRate  float64
	Fallbacks     int64
}

func (r *SmartRouter) Stats() RouterStats {
	total := r.totalRequests.Load()
	hits := r.cacheHits.Load()
	rate := 0.0
	if total > 0 {
		rate = float64(hits) / float64(total)
	}
	return RouterStats{
		TotalRequests: total,
		CacheHits:     hits,
		CacheHitRate:  rate,
		Fallbacks:     r.fallbacks.Load(),
	}
}

func cooldownKey(backendID, model string) string {
	return backendID + "|" + model
}

// Invoke routes the request using prefix affinity, per-(backend, model) adaptive 429 retries,
// and automatic model fallback when primary backends remain rate-limited.
func (r *SmartRouter) Invoke(ctx context.Context, req InvokeRequest) (*InvokeResponse, error) {
	r.totalRequests.Add(1)

	modelsToTry := []string{req.Model}
	seen := map[string]bool{req.Model: true}
	cur := req.Model
	for {
		next, ok := r.cfg.FallbackModels[cur]
		if !ok || next == "" || seen[next] {
			break
		}
		modelsToTry = append(modelsToTry, next)
		seen[next] = true
		cur = next
	}

	var lastErr error
	for modelIdx, model := range modelsToTry {
		candidates := r.orderCandidates(model, req.PrefixHash)
		if len(candidates) == 0 {
			continue
		}

		subReq := req
		subReq.Model = model

		for attempt := 0; attempt <= r.cfg.MaxRetries; attempt++ {
			var rateLimited bool
			var shortestRemainingCooldown time.Duration
			triedAny := false

			for _, backend := range candidates {
				if rem := r.remainingCooldown(backend.ID, model); rem > 0 {
					if shortestRemainingCooldown == 0 || rem < shortestRemainingCooldown {
						shortestRemainingCooldown = rem
					}
					continue
				}
				triedAny = true
				resp, err := backend.Provider.Invoke(ctx, subReq)
				if err == nil {
					resp.BackendID = backend.ID
					resp.EffectiveModel = model
					if modelIdx > 0 {
						resp.FallbackUsed = true
						r.fallbacks.Add(1)
					}
					if resp.CacheHit {
						r.cacheHits.Add(1)
					}
					return resp, nil
				}

				lastErr = err
				var rlErr *RateLimitError
				if errors.As(err, &rlErr) {
					rateLimited = true
					cooldown := rlErr.RetryAfter
					if cooldown <= 0 {
						cooldown = r.cfg.DefaultCooldown
					}
					r.setCooldown(backend.ID, model, cooldown)
					if shortestRemainingCooldown == 0 || cooldown < shortestRemainingCooldown {
						shortestRemainingCooldown = cooldown
					}
				}
			}

			if attempt == r.cfg.MaxRetries {
				break
			}
			// If neither a fresh 429 occurred nor all candidates were cooling down, don't retry blindly.
			if !rateLimited && triedAny {
				break
			}

			// Wait at least max(expBackoff, shortestRemainingCooldown) so at least one candidate
			// exits cooldown before the next retry attempt!
			wait := r.cfg.BaseBackoff * time.Duration(1<<attempt)
			if shortestRemainingCooldown > wait {
				wait = shortestRemainingCooldown
			}
			if wait > r.cfg.MaxBackoff {
				// Cooldown exceeds max retry budget for this model -> move to fallback model immediately.
				break
			}
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(wait):
			}
		}
	}

	if lastErr != nil {
		return nil, lastErr
	}
	return nil, fmt.Errorf("no healthy LLM backend available for model %q", req.Model)
}

func (r *SmartRouter) remainingCooldown(backendID, model string) time.Duration {
	r.mu.RLock()
	until, ok := r.cooldownUntil[cooldownKey(backendID, model)]
	r.mu.RUnlock()
	if !ok {
		return 0
	}
	rem := time.Until(until)
	if rem < 0 {
		return 0
	}
	return rem
}

func (r *SmartRouter) setCooldown(backendID, model string, d time.Duration) {
	r.mu.Lock()
	r.cooldownUntil[cooldownKey(backendID, model)] = time.Now().Add(d)
	r.mu.Unlock()
}

func (r *SmartRouter) orderCandidates(model, prefixHash string) []Backend {
	matching := make([]Backend, 0, len(r.backends))
	for _, b := range r.backends {
		if b.supportsModel(model) {
			matching = append(matching, b)
		}
	}
	if len(matching) <= 1 {
		return matching
	}

	if r.cfg.Strategy == StrategyRandom || prefixHash == "" {
		rand.Shuffle(len(matching), func(i, j int) {
			matching[i], matching[j] = matching[j], matching[i]
		})
		return matching
	}

	// Highest Random Weight (HRW) Rendezvous Hashing for minimal KV-Cache eviction on failover.
	type scored struct {
		backend Backend
		weight  uint64
	}
	list := make([]scored, len(matching))
	for i, b := range matching {
		list[i] = scored{backend: b, weight: hrwWeight(prefixHash, b.ID)}
	}
	sort.Slice(list, func(i, j int) bool {
		return list[i].weight > list[j].weight
	})
	ordered := make([]Backend, len(list))
	for i := range list {
		ordered[i] = list[i].backend
	}
	return ordered
}

func hrwWeight(prefixHash, backendID string) uint64 {
	sum := sha256.Sum256([]byte(prefixHash + "::" + backendID))
	return binary.BigEndian.Uint64(sum[:8])
}

// KVCacheSimProvider simulates a vLLM serving replica with a bounded prefix KV-Cache,
// returning lower latency on cache hits and higher prefill latency on cache misses.
type KVCacheSimProvider struct {
	mu          sync.Mutex
	id          string
	capacity    int
	hitLatency  time.Duration
	missLatency time.Duration
	order       []string
	cache       map[string]struct{}
	hits        atomic.Int64
	misses      atomic.Int64
}

// NewKVCacheSimProvider creates a simulated KV-cache LLM replica for routing benchmarks.
func NewKVCacheSimProvider(id string, capacity int, hitLatency, missLatency time.Duration) *KVCacheSimProvider {
	if capacity <= 0 {
		capacity = 4
	}
	return &KVCacheSimProvider{
		id:          id,
		capacity:    capacity,
		hitLatency:  hitLatency,
		missLatency: missLatency,
		cache:       make(map[string]struct{}, capacity),
	}
}

func (p *KVCacheSimProvider) Invoke(ctx context.Context, req InvokeRequest) (*InvokeResponse, error) {
	key := req.PrefixHash
	if key == "" {
		key = req.MessagesJSON
	}

	p.mu.Lock()
	_, hit := p.cache[key]
	if !hit {
		if len(p.order) >= p.capacity {
			evict := p.order[0]
			p.order = p.order[1:]
			delete(p.cache, evict)
		}
		p.cache[key] = struct{}{}
		p.order = append(p.order, key)
	}
	p.mu.Unlock()

	delay := p.missLatency
	if hit {
		p.hits.Add(1)
		delay = p.hitLatency
	} else {
		p.misses.Add(1)
	}

	if delay > 0 {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(delay):
		}
	}

	return &InvokeResponse{
		ContentJSON:      fmt.Sprintf(`{"text":"replica %s ok","cache_hit":%t}`, p.id, hit),
		PromptTokens:     32,
		CompletionTokens: 16,
		CostUSD:          CalculateCostUSD(req.Model, 32, 16),
		LatencyMS:        int32(max(1, delay.Milliseconds())),
		Provider:         "kv-sim",
		BackendID:        p.id,
		EffectiveModel:   req.Model,
		CacheHit:         hit,
	}, nil
}
