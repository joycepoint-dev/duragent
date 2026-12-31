package sandbox

import (
	"context"
	"errors"
	"time"
)

var (
	ErrTimeout       = errors.New("sandbox execution timed out")
	ErrMemoryLimit   = errors.New("sandbox memory limit exceeded")
	ErrEgressBlocked = errors.New("egress request blocked by allowlist policy")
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
	Stdin        []byte
	Env          map[string]string // Explicitly granted safe env ONLY
	Timeout      time.Duration     // Defaults to 5s
	MemoryMB     int64             // Defaults to 64MB
	CPUCores     float64           // Defaults to 0.5 (Docker)
	AllowNetwork bool              // Defaults to false (--network=none)
}

// ExecResult captures sandbox stdout/stderr, exit code, and timing.
type ExecResult struct {
	ExitCode   int
	Stdout     string
	Stderr     string
	ReturnVals []uint64
	DurationMS int64
	Driver     string
}

// Driver is the unified capability-isolated execution interface (wazero WASM / Docker / Firecracker).
type Driver interface {
	Name() string
	Execute(ctx context.Context, req ExecRequest) (*ExecResult, error)
}
