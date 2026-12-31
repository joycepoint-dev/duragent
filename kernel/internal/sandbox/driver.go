package sandbox

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"time"
)

const DefaultMaxOutputBytes = 1 << 20 // 1 MiB cap per output stream

var (
	ErrTimeout        = errors.New("sandbox execution timed out")
	ErrMemoryLimit    = errors.New("sandbox memory limit exceeded")
	ErrEgressBlocked  = errors.New("egress request blocked by allowlist policy")
	ErrInvalidRequest = errors.New("invalid sandbox request")
)

// ExecRequest specifies a capability-restricted sandbox execution.
// Host environment variables, host filesystem, and network access are NEVER inherited by default.
type ExecRequest struct {
	// WASM driver inputs
	WasmBytes    []byte
	FunctionName string // Defaults to WASI "_start" when empty
	Args         []uint64

	// Docker driver inputs
	Image   string   // Defaults to "alpine:3.20"
	Command []string // e.g. ["sh", "-c", "echo hi"]

	// Common isolation constraints
	Stdin          []byte
	Env            map[string]string // Explicitly granted safe env ONLY
	Timeout        time.Duration     // Defaults to 5s
	MemoryMB       int64             // Defaults to 64MB (max 4096MB)
	CPUCores       float64           // Defaults to 0.5 (Docker)
	AllowNetwork   bool              // Defaults to false (--network=none)
	MaxOutputBytes int               // Defaults to 1 MiB per stream to prevent kernel OOM
}

// ExecResult captures sandbox stdout/stderr, exit code, and timing.
type ExecResult struct {
	ExitCode   int
	Stdout     string
	Stderr     string
	Truncated  bool
	ReturnVals []uint64
	DurationMS int64
	Driver     string
}

// Driver is the unified capability-isolated execution interface (wazero WASM / Docker / Firecracker).
type Driver interface {
	Name() string
	Execute(ctx context.Context, req ExecRequest) (*ExecResult, error)
}

// limitedBuffer caps captured stdout/stderr bytes so a malicious sandbox cannot OOM duragentd.
type limitedBuffer struct {
	mu        sync.Mutex
	buf       bytes.Buffer
	limit     int
	truncated bool
}

func newLimitedBuffer(limit int) *limitedBuffer {
	if limit <= 0 {
		limit = DefaultMaxOutputBytes
	}
	return &limitedBuffer{limit: limit}
}

func (l *limitedBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	origLen := len(p)
	remaining := l.limit - l.buf.Len()
	if remaining <= 0 {
		l.truncated = true
		return origLen, nil
	}
	if len(p) > remaining {
		p = p[:remaining]
		l.truncated = true
	}
	_, _ = l.buf.Write(p)
	return origLen, nil
}

func (l *limitedBuffer) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.String()
}

func (l *limitedBuffer) Truncated() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.truncated
}
