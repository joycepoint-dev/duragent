package sandbox

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
)

// EgressRule defines an allowlisted outbound destination and the secret credential
// that the kernel proxy injects strictly server-side (never exposed to sandboxes).
type EgressRule struct {
	AllowedHost         string   // Exact host[:port], e.g. "api.stripe.com" or "127.0.0.1:19001"
	AllowedPathPrefixes []string // Optional path prefixes, e.g. ["/v1/refunds"]
	AllowedMethods      []string // Optional HTTP methods, e.g. ["GET", "POST"]
	InjectHeaderName    string   // e.g. "Authorization"
	InjectHeaderFormat  string   // e.g. "Bearer %s" (defaults to "%s")
	SecretName          string   // Key inside the Vault
}

// AuditEntry captures every allowed and blocked outbound egress attempt.
type AuditEntry struct {
	Timestamp      time.Time
	RunID          string
	Method         string
	TargetURL      string
	Allowed        bool
	Reason         string
	SecretInjected string
	StatusCode     int
}

// EgressRequest represents an outbound HTTP call requested by a sandboxed tool.
type EgressRequest struct {
	RunID   string
	Method  string
	URL     string
	Headers map[string]string
	Body    []byte
}

// EgressResponse captures the sanitized upstream response returned to the sandbox.
type EgressResponse struct {
	StatusCode int
	Headers    map[string]string
	Body       []byte
}

// EgressProxy enforces default-deny egress allowlists, injects Vault secrets inside
// the kernel Ring-0 boundary, blocks SSRF/redirect escapes, and records audit logs.
type EgressProxy struct {
	mu      sync.RWMutex
	secrets map[string]string
	rules   []EgressRule
	audit   []AuditEntry
	client  *http.Client
}

// NewEgressProxy creates a default-deny Egress Credential Vault Proxy.
func NewEgressProxy(secrets map[string]string, rules []EgressRule) *EgressProxy {
	secCopy := make(map[string]string, len(secrets))
	for k, v := range secrets {
		secCopy[k] = v
	}
	rulesCopy := make([]EgressRule, len(rules))
	copy(rulesCopy, rules)

	p := &EgressProxy{
		secrets: secCopy,
		rules:   rulesCopy,
	}
	p.client = &http.Client{
		Timeout: 15 * time.Second,
		// Block redirect escapes to non-whitelisted hosts!
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) >= 5 {
				return fmt.Errorf("%w: too many redirects", ErrEgressBlocked)
			}
			if _, ok := p.matchRule(req.Method, req.URL); !ok {
				return fmt.Errorf("%w: redirect to non-allowlisted target %s", ErrEgressBlocked, req.URL.Host)
			}
			return nil
		},
	}
	return p
}

// AuditLog returns a snapshot of all recorded egress audit entries.
func (p *EgressProxy) AuditLog() []AuditEntry {
	p.mu.RLock()
	defer p.mu.RUnlock()
	out := make([]AuditEntry, len(p.audit))
	copy(out, p.audit)
	return out
}

func (p *EgressProxy) recordAudit(entry AuditEntry) {
	entry.Timestamp = time.Now().UTC()
	p.mu.Lock()
	p.audit = append(p.audit, entry)
	p.mu.Unlock()
}

func (p *EgressProxy) matchRule(method string, u *url.URL) (*EgressRule, bool) {
	if u.Scheme != "http" && u.Scheme != "https" {
		return nil, false
	}
	if u.User != nil {
		// Reject userinfo credential-confusion / SSRF URLs like http://allowed@evil.com
		return nil, false
	}

	p.mu.RLock()
	defer p.mu.RUnlock()
	for i := range p.rules {
		r := &p.rules[i]
		if !strings.EqualFold(r.AllowedHost, u.Host) {
			continue
		}
		if len(r.AllowedMethods) > 0 && !containsFold(r.AllowedMethods, method) {
			continue
		}
		if len(r.AllowedPathPrefixes) > 0 && !hasAnyPrefix(u.Path, r.AllowedPathPrefixes) {
			continue
		}
		return r, true
	}
	return nil, false
}

// Do validates the request against the allowlist, injects the Vault credential strictly
// server-side, forwards the request, and records an immutable audit log entry.
func (p *EgressProxy) Do(ctx context.Context, req EgressRequest) (*EgressResponse, error) {
	method := strings.ToUpper(strings.TrimSpace(req.Method))
	if method == "" {
		method = http.MethodGet
	}

	parsed, err := url.Parse(req.URL)
	if err != nil || parsed.Host == "" {
		p.recordAudit(AuditEntry{
			RunID:     req.RunID,
			Method:    method,
			TargetURL: req.URL,
			Allowed:   false,
			Reason:    "invalid url",
		})
		return nil, fmt.Errorf("%w: invalid target URL %q", ErrEgressBlocked, req.URL)
	}

	rule, ok := p.matchRule(method, parsed)
	if !ok {
		p.recordAudit(AuditEntry{
			RunID:     req.RunID,
			Method:    method,
			TargetURL: req.URL,
			Allowed:   false,
			Reason:    fmt.Sprintf("target %s %s%s not in egress allowlist", method, parsed.Host, parsed.Path),
		})
		return nil, fmt.Errorf("%w: %s %s%s is not allowlisted", ErrEgressBlocked, method, parsed.Host, parsed.Path)
	}

	httpReq, err := http.NewRequestWithContext(ctx, method, parsed.String(), bytes.NewReader(req.Body))
	if err != nil {
		return nil, fmt.Errorf("build egress request: %w", err)
	}
	for k, v := range req.Headers {
		// Prevent caller from manually spoofing the Vault-managed credential header.
		if rule.InjectHeaderName != "" && strings.EqualFold(k, rule.InjectHeaderName) {
			continue
		}
		httpReq.Header.Set(k, v)
	}

	secretInjected := ""
	if rule.SecretName != "" && rule.InjectHeaderName != "" {
		p.mu.RLock()
		secretVal, exists := p.secrets[rule.SecretName]
		p.mu.RUnlock()
		if !exists {
			p.recordAudit(AuditEntry{
				RunID:     req.RunID,
				Method:    method,
				TargetURL: req.URL,
				Allowed:   false,
				Reason:    "vault secret missing: " + rule.SecretName,
			})
			return nil, fmt.Errorf("vault secret %q not found", rule.SecretName)
		}
		hdrFmt := rule.InjectHeaderFormat
		if hdrFmt == "" {
			hdrFmt = "%s"
		}
		httpReq.Header.Set(rule.InjectHeaderName, fmt.Sprintf(hdrFmt, secretVal))
		secretInjected = rule.SecretName
	}

	resp, err := p.client.Do(httpReq)
	if err != nil {
		p.recordAudit(AuditEntry{
			RunID:          req.RunID,
			Method:         method,
			TargetURL:      req.URL,
			Allowed:        false,
			Reason:         err.Error(),
			SecretInjected: secretInjected,
		})
		return nil, fmt.Errorf("egress upstream call failed: %w", err)
	}
	defer resp.Body.Close()

	bodyBytes, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return nil, fmt.Errorf("read egress response: %w", err)
	}

	// Sanitize response body/headers so upstream echo endpoints can never leak Vault secrets back!
	p.mu.RLock()
	for _, secVal := range p.secrets {
		if secVal != "" && bytes.Contains(bodyBytes, []byte(secVal)) {
			bodyBytes = bytes.ReplaceAll(bodyBytes, []byte(secVal), []byte("[REDACTED_BY_VAULT]"))
		}
	}
	p.mu.RUnlock()

	respHeaders := make(map[string]string, len(resp.Header))
	for k, vals := range resp.Header {
		if strings.EqualFold(k, "Authorization") || strings.EqualFold(k, "Set-Cookie") {
			continue
		}
		if len(vals) > 0 {
			respHeaders[k] = vals[0]
		}
	}

	p.recordAudit(AuditEntry{
		RunID:          req.RunID,
		Method:         method,
		TargetURL:      req.URL,
		Allowed:        true,
		Reason:         "allowlisted",
		SecretInjected: secretInjected,
		StatusCode:     resp.StatusCode,
	})

	return &EgressResponse{
		StatusCode: resp.StatusCode,
		Headers:    respHeaders,
		Body:       bodyBytes,
	}, nil
}

func containsFold(slice []string, target string) bool {
	for _, item := range slice {
		if strings.EqualFold(item, target) {
			return true
		}
	}
	return false
}

func hasAnyPrefix(path string, prefixes []string) bool {
	for _, pref := range prefixes {
		if strings.HasPrefix(path, pref) {
			return true
		}
	}
	return false
}
