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

// MockProvider is a deterministic built-in LLM provider for local development and tests.
type MockProvider struct {
	calls atomic.Int64
}

// NewMockProvider creates a new deterministic MockProvider.
func NewMockProvider() *MockProvider {
	return &MockProvider{}
}

// CallCount returns the total number of non-cached invocations served by this provider.
func (m *MockProvider) CallCount() int64 {
	return m.calls.Load()
}

// Invoke generates a deterministic JSON response derived from the prompt messages and schema.
func (m *MockProvider) Invoke(_ context.Context, req InvokeRequest) (*InvokeResponse, error) {
	start := time.Now()
	n := m.calls.Add(1)

	sum := sha256.Sum256([]byte(req.Model + "|" + req.MessagesJSON))
	digest := hex.EncodeToString(sum[:6])

	// Extract last user content if available for readable deterministic mock output.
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
			"text":     fmt.Sprintf("mock(%s): %s [%s]", req.Model, lastPrompt, digest),
			"model":    req.Model,
			"call_seq": n,
		}
	}

	raw, err := json.Marshal(outObj)
	if err != nil {
		return nil, fmt.Errorf("marshal mock response: %w", err)
	}

	promptTokens := int32(max(10, len(req.MessagesJSON)/4))
	completionTokens := int32(max(8, len(raw)/4))
	costUSD := float64(promptTokens)*0.00000015 + float64(completionTokens)*0.00000060

	return &InvokeResponse{
		ContentJSON:      string(raw),
		PromptTokens:     promptTokens,
		CompletionTokens: completionTokens,
		CostUSD:          costUSD,
		LatencyMS:        int32(max(1, time.Since(start).Milliseconds())),
		Provider:         "mock",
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
	contentJSON := rawContent
	if !json.Valid([]byte(contentJSON)) {
		wrapped, _ := json.Marshal(map[string]string{"text": rawContent})
		contentJSON = string(wrapped)
	}

	promptTokens := parsed.Usage.PromptTokens
	completionTokens := parsed.Usage.CompletionTokens
	costUSD := float64(promptTokens)*0.00000015 + float64(completionTokens)*0.00000060

	return &InvokeResponse{
		ContentJSON:      contentJSON,
		PromptTokens:     promptTokens,
		CompletionTokens: completionTokens,
		CostUSD:          costUSD,
		LatencyMS:        int32(max(1, time.Since(start).Milliseconds())),
		Provider:         "openai-compatible",
	}, nil
}

// Config controls which LLM provider duragentd activates.
type Config struct {
	Provider string // "mock" | "openai"
	BaseURL  string
	APIKey   string
}

// NewFromConfig builds the configured Provider.
func NewFromConfig(cfg Config) Provider {
	if strings.EqualFold(cfg.Provider, "openai") || (cfg.Provider == "" && cfg.BaseURL != "") {
		baseURL := cfg.BaseURL
		if baseURL == "" {
			baseURL = "https://api.openai.com/v1"
		}
		return NewOpenAICompatibleProvider(baseURL, cfg.APIKey)
	}
	return NewMockProvider()
}
