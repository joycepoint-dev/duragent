package llmrouter

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

// RateLimitError indicates an upstream HTTP 429 response with optional Retry-After guidance.
type RateLimitError struct {
	BackendID  string
	Model      string
	RetryAfter time.Duration
	Message    string
}

func (e *RateLimitError) Error() string {
	return fmt.Sprintf("rate limited (429) on backend=%s model=%s retry_after=%s: %s",
		e.BackendID, e.Model, e.RetryAfter, e.Message)
}

// ModelPrice holds USD per 1,000,000 input/output tokens.
type ModelPrice struct {
	InputPer1M  float64
	OutputPer1M float64
}

var defaultPricingTable = map[string]ModelPrice{
	"gpt-4o":            {InputPer1M: 2.50, OutputPer1M: 10.00},
	"gpt-4o-mini":       {InputPer1M: 0.15, OutputPer1M: 0.60},
	"gpt-4.1":           {InputPer1M: 2.00, OutputPer1M: 8.00},
	"gpt-4.1-mini":      {InputPer1M: 0.40, OutputPer1M: 1.60},
	"claude-3-5-sonnet": {InputPer1M: 3.00, OutputPer1M: 15.00},
	"claude-3-5-haiku":  {InputPer1M: 0.80, OutputPer1M: 4.00},
	"deepseek-chat":     {InputPer1M: 0.27, OutputPer1M: 1.10},
	"deepseek-reasoner": {InputPer1M: 0.55, OutputPer1M: 2.19},
}

// CalculateCostUSD estimates USD cost using per-model token pricing (falling back to gpt-4o-mini rates).
func CalculateCostUSD(model string, promptTokens, completionTokens int32) float64 {
	normalized := strings.ToLower(strings.TrimSpace(model))
	price, ok := defaultPricingTable[normalized]
	if !ok {
		for prefix, p := range defaultPricingTable {
			if strings.HasPrefix(normalized, prefix) {
				price = p
				ok = true
				break
			}
		}
	}
	if !ok {
		price = ModelPrice{InputPer1M: 0.15, OutputPer1M: 0.60}
	}
	return (float64(promptTokens)*price.InputPer1M + float64(completionTokens)*price.OutputPer1M) / 1_000_000.0
}

// InvokeRequest encapsulates an LLM inference call routed through the Duragent kernel.
type InvokeRequest struct {
	Model              string
	MessagesJSON       string
	ResponseSchemaJSON string
	PrefixHash         string
}

// InvokeResponse captures the structured or textual LLM output plus accounting metadata.
type InvokeResponse struct {
	ContentJSON      string
	PromptTokens     int32
	CompletionTokens int32
	CostUSD          float64
	LatencyMS        int32
	Provider         string
	BackendID        string
	EffectiveModel   string
	CacheHit         bool
	FallbackUsed     bool
}

// Provider is the pluggable backend interface for LLM execution.
type Provider interface {
	Invoke(ctx context.Context, req InvokeRequest) (*InvokeResponse, error)
}

// MockProvider is a strictly deterministic built-in LLM provider for local development and tests.
type MockProvider struct {
	calls atomic.Int64
}

// NewMockProvider creates a new strictly deterministic MockProvider.
func NewMockProvider() *MockProvider {
	return &MockProvider{}
}

// CallCount returns the total number of non-cached invocations served by this provider.
func (m *MockProvider) CallCount() int64 {
	return m.calls.Load()
}

// Invoke generates a strictly deterministic JSON response derived purely from model + messages + schema.
func (m *MockProvider) Invoke(_ context.Context, req InvokeRequest) (*InvokeResponse, error) {
	start := time.Now()
	m.calls.Add(1)

	sum := sha256.Sum256([]byte(req.Model + "|" + req.MessagesJSON))
	digest := hex.EncodeToString(sum[:6])

	lastPrompt := ""
	var msgs []map[string]any
	if err := json.Unmarshal([]byte(req.MessagesJSON), &msgs); err == nil && len(msgs) > 0 {
		if c, ok := msgs[len(msgs)-1]["content"].(string); ok {
			lastPrompt = c
		}
	}

	var outObj map[string]any
	if req.ResponseSchemaJSON != "" {
		outObj = buildSchemaMockObject(req.ResponseSchemaJSON, lastPrompt, digest)
	} else {
		outObj = map[string]any{
			"text":   fmt.Sprintf("mock(%s): %s [%s]", req.Model, lastPrompt, digest),
			"model":  req.Model,
			"digest": digest,
		}
	}

	raw, err := json.Marshal(outObj)
	if err != nil {
		return nil, fmt.Errorf("marshal mock response: %w", err)
	}

	promptTokens := int32(max(10, len(req.MessagesJSON)/4))
	completionTokens := int32(max(8, len(raw)/4))
	costUSD := CalculateCostUSD(req.Model, promptTokens, completionTokens)

	return &InvokeResponse{
		ContentJSON:      string(raw),
		PromptTokens:     promptTokens,
		CompletionTokens: completionTokens,
		CostUSD:          costUSD,
		LatencyMS:        int32(max(1, time.Since(start).Milliseconds())),
		Provider:         "mock",
		EffectiveModel:   req.Model,
	}, nil
}

func buildSchemaMockObject(schemaJSON, prompt, digest string) map[string]any {
	var schema map[string]any
	if err := json.Unmarshal([]byte(schemaJSON), &schema); err != nil {
		return map[string]any{"text": prompt, "digest": digest}
	}
	props, _ := schema["properties"].(map[string]any)
	result := make(map[string]any, len(props))
	for k, v := range props {
		propMap, _ := v.(map[string]any)
		typ, _ := propMap["type"].(string)
		switch typ {
		case "boolean":
			result[k] = strings.Contains(strings.ToLower(prompt), "review") || strings.Contains(strings.ToLower(prompt), "risk")
		case "integer":
			result[k] = 1
		case "number":
			result[k] = 0.95
		case "array":
			result[k] = []any{}
		case "object":
			result[k] = map[string]any{}
		default:
			result[k] = fmt.Sprintf("mock_%s_%s", k, digest)
		}
	}
	if len(result) == 0 {
		result["text"] = fmt.Sprintf("mock: %s [%s]", prompt, digest)
	}
	return result
}

// OpenAICompatibleProvider calls any OpenAI Chat Completions compatible endpoint
// (OpenAI, DeepSeek, vLLM, Ollama, or a local test mock server).
type OpenAICompatibleProvider struct {
	BaseURL string
	APIKey  string
	Client  *http.Client
}

// NewOpenAICompatibleProvider constructs a provider targeting baseURL (e.g. https://api.openai.com/v1).
func NewOpenAICompatibleProvider(baseURL, apiKey string) *OpenAICompatibleProvider {
	return &OpenAICompatibleProvider{
		BaseURL: strings.TrimRight(baseURL, "/"),
		APIKey:  apiKey,
		Client:  &http.Client{Timeout: 60 * time.Second},
	}
}

type chatCompletionsRequest struct {
	Model          string          `json:"model"`
	Messages       json.RawMessage `json:"messages"`
	ResponseFormat any             `json:"response_format,omitempty"`
}

type chatCompletionsResponse struct {
	Choices []struct {
		Message struct {
			Content string `json:"content"`
		} `json:"message"`
	} `json:"choices"`
	Usage struct {
		PromptTokens     int32 `json:"prompt_tokens"`
		CompletionTokens int32 `json:"completion_tokens"`
	} `json:"usage"`
}

// stripMarkdownCodeFence unwraps ```json ... ``` fences that LLMs frequently emit around JSON.
func stripMarkdownCodeFence(s string) string {
	trimmed := strings.TrimSpace(s)
	if !strings.HasPrefix(trimmed, "```") {
		return trimmed
	}
	newline := strings.IndexByte(trimmed, '\n')
	if newline < 0 {
		return trimmed
	}
	body := trimmed[newline+1:]
	if idx := strings.LastIndex(body, "```"); idx >= 0 {
		return strings.TrimSpace(body[:idx])
	}
	return trimmed
}

// Invoke sends a Chat Completions request to the configured OpenAI-compatible endpoint.
func (p *OpenAICompatibleProvider) Invoke(ctx context.Context, req InvokeRequest) (*InvokeResponse, error) {
	start := time.Now()
	messages := json.RawMessage(req.MessagesJSON)
	if len(messages) == 0 {
		messages = json.RawMessage(`[]`)
	}

	body := chatCompletionsRequest{
		Model:    req.Model,
		Messages: messages,
	}
	if req.ResponseSchemaJSON != "" {
		var schemaObj any
		if err := json.Unmarshal([]byte(req.ResponseSchemaJSON), &schemaObj); err == nil {
			body.ResponseFormat = map[string]any{
				"type": "json_schema",
				"json_schema": map[string]any{
					"name":   "duragent_structured_output",
					"schema": schemaObj,
				},
			}
		}
	}

	payload, err := json.Marshal(body)
	if err != nil {
		return nil, fmt.Errorf("marshal openai request: %w", err)
	}

	endpoint := p.BaseURL + "/chat/completions"
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(payload))
	if err != nil {
		return nil, fmt.Errorf("build openai http request: %w", err)
	}
	httpReq.Header.Set("Content-Type", "application/json")
	if p.APIKey != "" {
		httpReq.Header.Set("Authorization", "Bearer "+p.APIKey)
	}
	if req.PrefixHash != "" {
		httpReq.Header.Set("X-Duragent-Prefix-Hash", req.PrefixHash)
	}

	resp, err := p.Client.Do(httpReq)
	if err != nil {
		return nil, fmt.Errorf("openai http call failed: %w", err)
	}
	defer resp.Body.Close()

	respBytes, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("read openai response: %w", err)
	}
	if resp.StatusCode == http.StatusTooManyRequests {
		retryAfter := 200 * time.Millisecond
		if ra := strings.TrimSpace(resp.Header.Get("Retry-After")); ra != "" {
			if secs, err := strconv.Atoi(ra); err == nil && secs >= 0 {
				retryAfter = time.Duration(secs) * time.Second
			}
		}
		return nil, &RateLimitError{
			BackendID:  p.BaseURL,
			Model:      req.Model,
			RetryAfter: retryAfter,
			Message:    strings.TrimSpace(string(respBytes)),
		}
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("openai endpoint returned status %d: %s", resp.StatusCode, strings.TrimSpace(string(respBytes)))
	}

	var parsed chatCompletionsResponse
	if err := json.Unmarshal(respBytes, &parsed); err != nil {
		return nil, fmt.Errorf("decode openai response: %w", err)
	}
	if len(parsed.Choices) == 0 {
		return nil, fmt.Errorf("openai response contained no choices")
	}

	rawContent := strings.TrimSpace(parsed.Choices[0].Message.Content)
	unwrapped := stripMarkdownCodeFence(rawContent)
	contentJSON := unwrapped
	if !json.Valid([]byte(contentJSON)) {
		wrapped, _ := json.Marshal(map[string]string{"text": rawContent})
		contentJSON = string(wrapped)
	}

	promptTokens := parsed.Usage.PromptTokens
	completionTokens := parsed.Usage.CompletionTokens
	costUSD := CalculateCostUSD(req.Model, promptTokens, completionTokens)

	return &InvokeResponse{
		ContentJSON:      contentJSON,
		PromptTokens:     promptTokens,
		CompletionTokens: completionTokens,
		CostUSD:          costUSD,
		LatencyMS:        int32(max(1, time.Since(start).Milliseconds())),
		Provider:         "openai-compatible",
		EffectiveModel:   req.Model,
	}, nil
}

// Config controls which LLM provider(s) and fallback rules duragentd activates.
type Config struct {
	Provider       string            // "mock" | "openai"
	BaseURL        string            // Single or comma-separated list of OpenAI-compatible endpoints
	APIKey         string
	FallbackModels map[string]string // e.g. {"gpt-4o": "gpt-4o-mini"}
}

// NewFromConfig builds a SmartRouter wrapping the configured backend(s) so Prefix-Hash
// affinity routing, adaptive 429 retries, and model fallback are active in production.
func NewFromConfig(cfg Config) Provider {
	fallbacks := cfg.FallbackModels
	if len(fallbacks) == 0 {
		fallbacks = map[string]string{"gpt-4o": "gpt-4o-mini"}
	}

	if strings.EqualFold(cfg.Provider, "openai") || (cfg.Provider == "" && strings.TrimSpace(cfg.BaseURL) != "") {
		rawURLs := strings.Split(cfg.BaseURL, ",")
		backends := make([]Backend, 0, len(rawURLs))
		for i, u := range rawURLs {
			trimmed := strings.TrimSpace(u)
			if trimmed == "" {
				continue
			}
			backends = append(backends, Backend{
				ID:       fmt.Sprintf("openai-%d", i),
				Provider: NewOpenAICompatibleProvider(trimmed, cfg.APIKey),
			})
		}
		if len(backends) == 0 {
			backends = append(backends, Backend{
				ID:       "openai-0",
				Provider: NewOpenAICompatibleProvider("https://api.openai.com/v1", cfg.APIKey),
			})
		}
		return NewSmartRouter(backends, SmartRouterConfig{
			Strategy:       StrategyPrefixAffinity,
			FallbackModels: fallbacks,
		})
	}

	return NewSmartRouter([]Backend{
		{ID: "mock-0", Provider: NewMockProvider()},
	}, SmartRouterConfig{
		Strategy:       StrategyPrefixAffinity,
		FallbackModels: fallbacks,
	})
}
