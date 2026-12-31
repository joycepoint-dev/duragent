package sandbox

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"path"
	"strings"
	"sync"
	"time"
)

const defaultMaxAuditEntries = 10_000

// EgressRule defines an allowlisted outbound destination and the secret credential
// that the kernel proxy injects strictly server-side (never exposed to sandboxes).
type EgressRule struct {
	AllowedHost         string   `json:"allowed_host"`          // Exact host[:port], e.g. "api.stripe.com"
	AllowedSchemes      []string `json:"allowed_schemes"`       // Defaults to ["https"] when empty
	AllowedPathPrefixes []string `json:"allowed_path_prefixes"` // Segment-safe path prefixes, e.g. ["/v1/refunds"]
	AllowedMethods      []string `json:"allowed_methods"`       // Optional HTTP methods, e.g. ["GET", "POST"]
	InjectHeaderName    string   `json:"inject_header_name"`    // e.g. "Authorization"
	InjectHeaderFormat  string   `json:"inject_header_format"`  // e.g. "Bearer %s" (defaults to "%s")
	SecretName          string   `json:"secret_name"`           // Key inside the Vault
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

// EgressProxy enforces default-deny egress allowlists, segment-safe path matching,
// strict same-host / non-downgrade redirect protection, Vault credential injection,
// full body & header secret redaction, and bounded audit logging.
type EgressProxy struct {
	mu              sync.RWMutex
	secrets         map[string]string
	rules           []EgressRule
	audit           []AuditEntry
	maxAuditEntries int
	client          *http.Client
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
		secrets:         secCopy,
		rules:           rulesCopy,
		maxAuditEntries: defaultMaxAuditEntries,
	}
	p.client = &http.Client{
		Timeout: 15 * time.Second,
		// Strictly block cross-host redirects AND HTTPS->HTTP downgrades to prevent credential leakage!
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) >= 5 {
				return fmt.Errorf("%w: too many redirects", ErrEgressBlocked)
			}
			orig := via[0].URL
			if !strings.EqualFold(req.URL.Host, orig.Host) {
				return fmt.Errorf("%w: cross-host redirect from %s to %s blocked", ErrEgressBlocked, orig.Host, req.URL.Host)
			}
			if strings.EqualFold(orig.Scheme, "https") && !strings.EqualFold(req.URL.Scheme, "https") {
				return fmt.Errorf("%w: https->%s downgrade redirect blocked", ErrEgressBlocked, req.URL.Scheme)
			}
			if hasPathTraversal(req.URL) {
				return fmt.Errorf("%w: path traversal in redirect target blocked", ErrEgressBlocked)
			}
			rule, ok := p.matchRule(req.Method, req.URL)
			if !ok {
				return fmt.Errorf("%w: redirect target %s%s not allowlisted", ErrEgressBlocked, req.URL.Host, req.URL.Path)
			}
			// Strip all Vault-managed headers and re-inject strictly for the matched rule.
			p.stripManagedHeaders(req.Header)
			if rule.SecretName != "" && rule.InjectHeaderName != "" {
				if val, exists := p.getSecret(rule.SecretName); exists {
					req.Header.Set(rule.InjectHeaderName, formatHeaderValue(rule.InjectHeaderFormat, val))
				}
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
	if len(p.audit) >= p.maxAuditEntries {
		// Drop oldest 10% to keep O(1) amortized bounded memory.
		drop := max(1, p.maxAuditEntries/10)
		copy(p.audit, p.audit[drop:])
		p.audit = p.audit[:len(p.audit)-drop]
	}
	p.audit = append(p.audit, entry)
	p.mu.Unlock()
}

func (p *EgressProxy) getSecret(name string) (string, bool) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	val, ok := p.secrets[name]
	return val, ok
}

func (p *EgressProxy) stripManagedHeaders(h http.Header) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	for _, r := range p.rules {
		if r.InjectHeaderName != "" {
			h.Del(r.InjectHeaderName)
		}
	}
}

func hasPathTraversal(u *url.URL) bool {
	lowerRaw := strings.ToLower(u.EscapedPath() + "|" + u.RawPath + "|" + u.Path)
	if strings.Contains(lowerRaw, "..") ||
		strings.Contains(lowerRaw, "%2e") ||
		strings.Contains(lowerRaw, "%2f") ||
		strings.Contains(lowerRaw, "%5c") ||
		strings.Contains(lowerRaw, "\\") {
		return true
	}
	return false
}

func (p *EgressProxy) matchRule(method string, u *url.URL) (*EgressRule, bool) {
	if u.Scheme != "http" && u.Scheme != "https" {
		return nil, false
	}
	if u.User != nil {
		// Reject userinfo credential-confusion / SSRF URLs like http://allowed@evil.com
		return nil, false
	}
	if hasPathTraversal(u) {
		return nil, false
	}

	cleanedPath := path.Clean("/" + strings.TrimPrefix(u.Path, "/"))

	p.mu.RLock()
	defer p.mu.RUnlock()
	for i := range p.rules {
		r := &p.rules[i]
		if !strings.EqualFold(r.AllowedHost, u.Host) {
			continue
		}
		schemes := r.AllowedSchemes
		if len(schemes) == 0 {
			schemes = []string{"https"}
		}
		if !containsFold(schemes, u.Scheme) {
			continue
		}
		if len(r.AllowedMethods) > 0 && !containsFold(r.AllowedMethods, method) {
			continue
		}
		if len(r.AllowedPathPrefixes) > 0 && !matchesPathSegmentPrefix(cleanedPath, r.AllowedPathPrefixes) {
			continue
		}
		return r, true
	}
	return nil, false
}

// Do validates the request against the allowlist, injects the Vault credential strictly
// server-side, forwards the request, redacts secrets from BOTH body and headers, and logs an audit entry.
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
			Reason:    fmt.Sprintf("target %s %s://%s%s not in egress allowlist", method, parsed.Scheme, parsed.Host, parsed.Path),
		})
		return nil, fmt.Errorf("%w: %s %s://%s%s is not allowlisted", ErrEgressBlocked, method, parsed.Scheme, parsed.Host, parsed.Path)
	}

	httpReq, err := http.NewRequestWithContext(ctx, method, parsed.String(), bytes.NewReader(req.Body))
	if err != nil {
		return nil, fmt.Errorf("build egress request: %w", err)
	}
	for k, v := range req.Headers {
		if rule.InjectHeaderName != "" && strings.EqualFold(k, rule.InjectHeaderName) {
			continue
		}
		httpReq.Header.Set(k, v)
	}

	secretInjected := ""
	if rule.SecretName != "" && rule.InjectHeaderName != "" {
		secretVal, exists := p.getSecret(rule.SecretName)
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
		httpReq.Header.Set(rule.InjectHeaderName, formatHeaderValue(rule.InjectHeaderFormat, secretVal))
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

	// Redact Vault secrets across BOTH response body AND every response header!
	p.mu.RLock()
	secretsSnapshot := make([]string, 0, len(p.secrets))
	for _, secVal := range p.secrets {
		if secVal != "" {
			secretsSnapshot = append(secretsSnapshot, secVal)
		}
	}
	p.mu.RUnlock()

	for _, secVal := range secretsSnapshot {
		if bytes.Contains(bodyBytes, []byte(secVal)) {
			bodyBytes = bytes.ReplaceAll(bodyBytes, []byte(secVal), []byte("[REDACTED_BY_VAULT]"))
		}
	}

	respHeaders := make(map[string]string, len(resp.Header))
	for k, vals := range resp.Header {
		if strings.EqualFold(k, "Authorization") || strings.EqualFold(k, "Set-Cookie") {
			continue
		}
		if len(vals) > 0 {
			val := vals[0]
			for _, secVal := range secretsSnapshot {
				if strings.Contains(val, secVal) {
					val = strings.ReplaceAll(val, secVal, "[REDACTED_BY_VAULT]")
				}
			}
			respHeaders[k] = val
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

func formatHeaderValue(hdrFmt, secretVal string) string {
	if hdrFmt == "" {
		return secretVal
	}
	return fmt.Sprintf(hdrFmt, secretVal)
}

func containsFold(slice []string, target string) bool {
	for _, item := range slice {
		if strings.EqualFold(item, target) {
			return true
		}
	}
	return false
}

// matchesPathSegmentPrefix checks path prefix by whole path segments so "/v1/refunds"
// matches "/v1/refunds" and "/v1/refunds/123" but NEVER "/v1/refunds_admin".
func matchesPathSegmentPrefix(cleanedPath string, prefixes []string) bool {
	for _, rawPref := range prefixes {
		pref := path.Clean("/" + strings.TrimPrefix(rawPref, "/"))
		if pref == "/" {
			return true
		}
		if cleanedPath == pref || strings.HasPrefix(cleanedPath, pref+"/") {
			return true
		}
	}
	return false
}
