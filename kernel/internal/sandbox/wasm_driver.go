package sandbox

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/tetratelabs/wazero"
	"github.com/tetratelabs/wazero/imports/wasi_snapshot_preview1"
	"github.com/tetratelabs/wazero/sys"
)

const maxWasmMemoryMB = 4096 // 4 GiB (65536 WebAssembly pages, avoids uint32 overflow)

// WasmDriver runs untrusted WebAssembly modules in a pure-Go wazero sandbox
// with zero CGO, millisecond cold start, hard memory/timeout/output limits, and zero
// access to host environment variables, host filesystem, or network sockets.
type WasmDriver struct{}

// NewWasmDriver creates a new wazero-backed SandboxDriver.
func NewWasmDriver() *WasmDriver {
	return &WasmDriver{}
}

func (d *WasmDriver) Name() string {
	return "wazero"
}

func (d *WasmDriver) Execute(ctx context.Context, req ExecRequest) (*ExecResult, error) {
	if len(req.WasmBytes) == 0 {
		return nil, fmt.Errorf("%w: wasm_bytes is required for wazero sandbox", ErrInvalidRequest)
	}
	timeout := req.Timeout
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	memMB := req.MemoryMB
	if memMB <= 0 {
		memMB = 64
	}
	if memMB > maxWasmMemoryMB {
		return nil, fmt.Errorf("%w: memory_mb=%d exceeds max allowed %d", ErrInvalidRequest, memMB, maxWasmMemoryMB)
	}
	// WebAssembly linear memory page size is 64 KiB -> 16 pages per MiB.
	maxPages := uint32(memMB * 16)
	if maxPages < 1 {
		maxPages = 1
	}

	execCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	start := time.Now()
	rtCfg := wazero.NewRuntimeConfig().
		WithCloseOnContextDone(true).
		WithMemoryLimitPages(maxPages)

	rt := wazero.NewRuntimeWithConfig(execCtx, rtCfg)
	defer func() { _ = rt.Close(context.Background()) }()

	if _, err := wasi_snapshot_preview1.Instantiate(execCtx, rt); err != nil {
		return nil, fmt.Errorf("instantiate WASI: %w", err)
	}

	stdout := newLimitedBuffer(req.MaxOutputBytes)
	stderr := newLimitedBuffer(req.MaxOutputBytes)
	modCfg := wazero.NewModuleConfig().
		WithName("sandbox").
		WithStdin(bytes.NewReader(req.Stdin)).
		WithStdout(stdout).
		WithStderr(stderr)

	// Explicitly inject ONLY caller-approved safe env vars; NEVER inherit host os.Environ()!
	// And intentionally do NOT mount any host FS (no WithFS) or sockets!
	for k, v := range req.Env {
		modCfg = modCfg.WithEnv(k, v)
	}

	// If executing an exported function directly (not WASI _start), prevent auto-running _start.
	if req.FunctionName != "" && req.FunctionName != "_start" {
		modCfg = modCfg.WithStartFunctions()
	}

	mod, err := rt.InstantiateWithConfig(execCtx, req.WasmBytes, modCfg)
	if err != nil {
		return d.handleExecError(execCtx, err, stdout, stderr, start)
	}
	defer func() { _ = mod.Close(context.Background()) }()

	var returnVals []uint64
	if req.FunctionName != "" && req.FunctionName != "_start" {
		fn := mod.ExportedFunction(req.FunctionName)
		if fn == nil {
			return nil, fmt.Errorf("%w: exported wasm function %q not found", ErrInvalidRequest, req.FunctionName)
		}
		vals, callErr := fn.Call(execCtx, req.Args...)
		if callErr != nil {
			return d.handleExecError(execCtx, callErr, stdout, stderr, start)
		}
		returnVals = vals
	}

	return &ExecResult{
		ExitCode:   0,
		Stdout:     stdout.String(),
		Stderr:     stderr.String(),
		Truncated:  stdout.Truncated() || stderr.Truncated(),
		ReturnVals: returnVals,
		DurationMS: max(1, time.Since(start).Milliseconds()),
		Driver:     d.Name(),
	}, nil
}

func (d *WasmDriver) handleExecError(
	execCtx context.Context,
	err error,
	stdout, stderr *limitedBuffer,
	start time.Time,
) (*ExecResult, error) {
	var exitErr *sys.ExitError
	if errors.As(err, &exitErr) {
		if errors.Is(execCtx.Err(), context.DeadlineExceeded) {
			return nil, fmt.Errorf("%w: %v", ErrTimeout, err)
		}
		return &ExecResult{
			ExitCode:   int(exitErr.ExitCode()),
			Stdout:     stdout.String(),
			Stderr:     stderr.String(),
			Truncated:  stdout.Truncated() || stderr.Truncated(),
			DurationMS: max(1, time.Since(start).Milliseconds()),
			Driver:     d.Name(),
		}, nil
	}
	if errors.Is(execCtx.Err(), context.DeadlineExceeded) || errors.Is(err, context.DeadlineExceeded) {
		return nil, fmt.Errorf("%w: %v", ErrTimeout, err)
	}
	if strings.Contains(strings.ToLower(err.Error()), "memory") {
		return nil, fmt.Errorf("%w: %v", ErrMemoryLimit, err)
	}
	return nil, fmt.Errorf("wasm execution error: %w", err)
}
