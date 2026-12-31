package server

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"connectrpc.com/connect"
	duragentv1 "github.com/joycepoint-dev/duragent/kernel/gen/duragent/v1"
	"github.com/joycepoint-dev/duragent/kernel/gen/duragent/v1/duragentv1connect"
	"github.com/joycepoint-dev/duragent/kernel/internal/llmrouter"
	"github.com/joycepoint-dev/duragent/kernel/internal/replay"
	"github.com/joycepoint-dev/duragent/kernel/internal/sandbox"
	"github.com/joycepoint-dev/duragent/kernel/internal/store"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// Handler implements duragentv1connect.DuragentServiceHandler.
type Handler struct {
	duragentv1connect.UnimplementedDuragentServiceHandler

	version string
	store   *store.Store
	replay  *replay.Engine
	llm     llmrouter.Provider
	wasm    sandbox.Driver
	egress  *sandbox.EgressProxy
	logger  *slog.Logger

	// Serializes concurrent InvokeLLM budget checks within the same root_run_id tree
	// to prevent sibling TOCTOU budget overruns.
	budgetLocks sync.Map // map[string]*sync.Mutex
}

// NewHandler creates a ConnectRPC service handler backed by PostgreSQL Store and LLM Provider.
func NewHandler(version string, st *store.Store, llm llmrouter.Provider, logger *slog.Logger) *Handler {
	if logger == nil {
		logger = slog.Default()
	}
	if llm == nil {
		llm = llmrouter.NewMockProvider()
	}
	return &Handler{
		version: version,
		store:   st,
		replay:  replay.NewEngine(st),
		llm:     llm,
		wasm:    sandbox.NewWasmDriver(),
		egress:  sandbox.NewEgressProxy(nil, nil),
		logger:  logger,
	}
}

// WithSandbox configures custom SandboxDriver and EgressProxy instances on the Handler.
func (h *Handler) WithSandbox(wasm sandbox.Driver, egress *sandbox.EgressProxy) *Handler {
	if wasm != nil {
		h.wasm = wasm
	}
	if egress != nil {
		h.egress = egress
	}
	return h
}

func (h *Handler) getTreeLock(rootRunID string) *sync.Mutex {
	val, _ := h.budgetLocks.LoadOrStore(rootRunID, &sync.Mutex{})
	return val.(*sync.Mutex)
}

func mapStoreError(err error) error {
	switch {
	case errors.Is(err, store.ErrNotFound):
		return connect.NewError(connect.CodeNotFound, err)
	case errors.Is(err, store.ErrInvalidInput):
		return connect.NewError(connect.CodeInvalidArgument, err)
	case errors.Is(err, store.ErrLeaseLost):
		return connect.NewError(connect.CodeFailedPrecondition, err)
	case errors.Is(err, store.ErrNonDeterminism):
		return connect.NewError(connect.CodeFailedPrecondition, err)
	case errors.Is(err, store.ErrBudgetExceeded):
		return connect.NewError(connect.CodeResourceExhausted, err)
	case errors.Is(err, store.ErrMaxStepsExceeded):
		return connect.NewError(connect.CodeResourceExhausted, err)
	case errors.Is(err, store.ErrInvalidState):
		return connect.NewError(connect.CodeFailedPrecondition, err)
	case errors.Is(err, store.ErrRunCanceled):
		return connect.NewError(connect.CodeCanceled, err)
	default:
		return connect.NewError(connect.CodeInternal, err)
	}
}

func (h *Handler) HealthCheck(
	_ context.Context,
	_ *connect.Request[duragentv1.HealthCheckRequest],
) (*connect.Response[duragentv1.HealthCheckResponse], error) {
	return connect.NewResponse(&duragentv1.HealthCheckResponse{
		Status:  "ok",
		Version: h.version,
	}), nil
}

func (h *Handler) SubmitRun(
	ctx context.Context,
	req *connect.Request[duragentv1.SubmitRunRequest],
) (*connect.Response[duragentv1.SubmitRunResponse], error) {
	msg := req.Msg
	if msg.AgentType == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("agent_type is required"))
	}
	var parentID *string
	if msg.ParentRunId != "" {
		p := msg.ParentRunId
		parentID = &p
	}
	inputRaw := json.RawMessage(msg.InputJson)
	if len(inputRaw) == 0 {
		inputRaw = json.RawMessage(`{}`)
	}

	run, err := h.store.SubmitRun(ctx, store.SubmitRunParams{
		AgentType:       msg.AgentType,
		WorkflowVersion: msg.WorkflowVersion,
		InputPayload:    inputRaw,
		Priority:        msg.Priority,
		MaxSteps:        msg.MaxSteps,
		BudgetUSDLimit:  msg.BudgetUsdLimit,
		ParentRunID:     parentID,
	})
	if err != nil {
		return nil, mapStoreError(err)
	}

	h.logger.Info("run submitted", "run_id", run.RunID, "agent_type", run.AgentType, "version", run.WorkflowVersion)
	return connect.NewResponse(&duragentv1.SubmitRunResponse{
		Run: agentRunToProto(run),
	}), nil
}

func (h *Handler) GetRun(
	ctx context.Context,
	req *connect.Request[duragentv1.GetRunRequest],
) (*connect.Response[duragentv1.GetRunResponse], error) {
	if req.Msg.RunId == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("run_id is required"))
	}
	run, events, err := h.store.GetRun(ctx, req.Msg.RunId, req.Msg.IncludeEvents)
	if err != nil {
		return nil, mapStoreError(err)
	}
	pbEvents := make([]*duragentv1.RunEvent, 0, len(events))
	for i := range events {
		pbEvents = append(pbEvents, runEventToProto(&events[i]))
	}
	return connect.NewResponse(&duragentv1.GetRunResponse{
		Run:    agentRunToProto(run),
		Events: pbEvents,
	}), nil
}

func (h *Handler) ListRuns(
	ctx context.Context,
	req *connect.Request[duragentv1.ListRunsRequest],
) (*connect.Response[duragentv1.ListRunsResponse], error) {
	runs, err := h.store.ListRuns(ctx, store.ListRunsFilter{
		Status:    runStatusFromProto(req.Msg.StatusFilter),
		AgentType: req.Msg.AgentType,
		Limit:     req.Msg.Limit,
		Offset:    req.Msg.Offset,
	})
	if err != nil {
		return nil, mapStoreError(err)
	}
	pbRuns := make([]*duragentv1.AgentRun, 0, len(runs))
	for i := range runs {
		pbRuns = append(pbRuns, agentRunToProto(&runs[i]))
	}
	return connect.NewResponse(&duragentv1.ListRunsResponse{
		Runs: pbRuns,
	}), nil
}

func (h *Handler) PollTask(
	ctx context.Context,
	req *connect.Request[duragentv1.PollTaskRequest],
) (*connect.Response[duragentv1.PollTaskResponse], error) {
	if req.Msg.WorkerId == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("worker_id is required"))
	}
	if len(req.Msg.AgentTypes) == 0 && len(req.Msg.AgentVersions) == 0 {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("at least one agent_type or agent_version is required"))
	}
	run, events, err := h.store.PollTaskWithVersions(
		ctx, req.Msg.WorkerId, req.Msg.AgentTypes, req.Msg.AgentVersions, req.Msg.LeaseSeconds,
	)
	if err != nil {
		return nil, mapStoreError(err)
	}
	if run == nil {
		return connect.NewResponse(&duragentv1.PollTaskResponse{HasTask: false}), nil
	}
	pbEvents := make([]*duragentv1.RunEvent, 0, len(events))
	for i := range events {
		pbEvents = append(pbEvents, runEventToProto(&events[i]))
	}
	h.logger.Info("task claimed", "run_id", run.RunID, "worker_id", req.Msg.WorkerId, "history_events", len(events))
	return connect.NewResponse(&duragentv1.PollTaskResponse{
		HasTask: true,
		Run:     agentRunToProto(run),
		Events:  pbEvents,
	}), nil
}

func (h *Handler) HeartbeatTask(
	ctx context.Context,
	req *connect.Request[duragentv1.HeartbeatTaskRequest],
) (*connect.Response[duragentv1.HeartbeatTaskResponse], error) {
	if req.Msg.RunId == "" || req.Msg.WorkerId == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("run_id and worker_id are required"))
	}
	valid, expiry, err := h.store.HeartbeatTask(ctx, req.Msg.RunId, req.Msg.WorkerId, req.Msg.LeaseSeconds)
	if err != nil {
		return nil, mapStoreError(err)
	}
	resp := &duragentv1.HeartbeatTaskResponse{LeaseValid: valid}
	if valid {
		resp.LeaseExpiresAt = timestamppb.New(expiry)
	}
	return connect.NewResponse(resp), nil
}

func (h *Handler) AppendEvent(
	ctx context.Context,
	req *connect.Request[duragentv1.AppendEventRequest],
) (*connect.Response[duragentv1.AppendEventResponse], error) {
	msg := req.Msg
	if msg.RunId == "" || msg.Seq <= 0 {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("run_id and seq > 0 are required"))
	}
	evType := eventTypeFromProto(msg.EventType)
	if evType == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("valid event_type is required"))
	}

	ev, dedup, err := h.store.AppendEvent(ctx, store.AppendEventParams{
		RunID:            msg.RunId,
		WorkerID:         msg.WorkerId,
		Seq:              msg.Seq,
		EventType:        evType,
		StepName:         msg.StepName,
		IdempotencyKey:   msg.IdempotencyKey,
		Payload:          json.RawMessage(msg.PayloadJson),
		CostUSD:          msg.CostUsd,
		PromptTokens:     msg.PromptTokens,
		CompletionTokens: msg.CompletionTokens,
		LatencyMS:        msg.LatencyMs,
	})
	if err != nil {
		return nil, mapStoreError(err)
	}
	return connect.NewResponse(&duragentv1.AppendEventResponse{
		Event:        runEventToProto(ev),
		Deduplicated: dedup,
	}), nil
}

func (h *Handler) InvokeLLM(
	ctx context.Context,
	req *connect.Request[duragentv1.InvokeLLMRequest],
) (*connect.Response[duragentv1.InvokeLLMResponse], error) {
	msg := req.Msg
	if msg.RunId == "" || msg.Seq <= 0 || msg.Model == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("run_id, seq > 0, and model are required"))
	}

	// Lookup run root_run_id to serialize concurrent sibling LLM calls on the same budget tree.
	runMeta, _, err := h.store.GetRun(ctx, msg.RunId, false)
	if err != nil {
		return nil, mapStoreError(err)
	}
	treeLock := h.getTreeLock(runMeta.RootRunID)
	treeLock.Lock()
	defer treeLock.Unlock()

	// 1. Verify worker lease, cancellation status, WAL dedup (AFTER lease check!), and remaining budget.
	run, existing, err := h.store.VerifyLeaseAndBudget(ctx, msg.RunId, msg.WorkerId, msg.Seq)
	if err != nil {
		return nil, mapStoreError(err)
	}
	if existing != nil {
		if existing.EventType != store.EventLLMCompleted {
			return nil, connect.NewError(connect.CodeFailedPrecondition,
				fmt.Errorf("%w: seq=%d has %s instead of %s", store.ErrNonDeterminism, msg.Seq, existing.EventType, store.EventLLMCompleted))
		}
		return connect.NewResponse(&duragentv1.InvokeLLMResponse{
			Event:        runEventToProto(existing),
			ContentJson:  extractLLMContentJSON(existing.Payload),
			Deduplicated: true,
		}), nil
	}

	// Apply time-travel fork model/prompt overrides transparently when present on the run.
	effectiveModel := msg.Model
	if run.OverrideModel != nil && *run.OverrideModel != "" {
		effectiveModel = *run.OverrideModel
	}
	effectiveMessages := msg.MessagesJson
	if run.OverridePrompt != nil && *run.OverridePrompt != "" {
		effectiveMessages = prependSystemPrompt(msg.MessagesJson, *run.OverridePrompt)
	}

	// 2. Call configured LLM router (SmartRouter -> Mock or OpenAI-compatible).
	llmResp, err := h.llm.Invoke(ctx, llmrouter.InvokeRequest{
		Model:              effectiveModel,
		MessagesJSON:       effectiveMessages,
		ResponseSchemaJSON: msg.ResponseSchemaJson,
		PrefixHash:         msg.PrefixHash,
	})
	if err != nil {
		return nil, connect.NewError(connect.CodeUnavailable, fmt.Errorf("llm invoke failed: %w", err))
	}

	// 3. Durably record LLM_COMPLETED and REAL spend BEFORE checking post-spend budget circuit break,
	// so real external USD charges are never lost from accounting!
	recordedModel := effectiveModel
	if llmResp.EffectiveModel != "" {
		recordedModel = llmResp.EffectiveModel
	}
	payloadObj := map[string]any{
		"model":         recordedModel,
		"provider":      llmResp.Provider,
		"backend_id":    llmResp.BackendID,
		"cache_hit":     llmResp.CacheHit,
		"fallback_used": llmResp.FallbackUsed,
		"content":       json.RawMessage(llmResp.ContentJSON),
	}
	payloadBytes, err := json.Marshal(payloadObj)
	if err != nil {
		return nil, connect.NewError(connect.CodeInternal, err)
	}

	idemSum := sha256.Sum256([]byte(fmt.Sprintf("%s:%d:llm:%s", msg.RunId, msg.Seq, recordedModel)))
	idemKey := hex.EncodeToString(idemSum[:])

	ev, dedup, err := h.store.AppendEvent(ctx, store.AppendEventParams{
		RunID:                  msg.RunId,
		WorkerID:               msg.WorkerId,
		Seq:                    msg.Seq,
		EventType:              store.EventLLMCompleted,
		StepName:               recordedModel,
		IdempotencyKey:         idemKey,
		Payload:                payloadBytes,
		CostUSD:                llmResp.CostUSD,
		PromptTokens:           llmResp.PromptTokens,
		CompletionTokens:       llmResp.CompletionTokens,
		LatencyMS:              llmResp.LatencyMS,
		RecordBeforeCircuitBrk: true,
	})
	if err != nil {
		return nil, mapStoreError(err)
	}

	return connect.NewResponse(&duragentv1.InvokeLLMResponse{
		Event:        runEventToProto(ev),
		ContentJson:  extractLLMContentJSON(ev.Payload),
		Deduplicated: dedup,
	}), nil
}

func extractLLMContentJSON(payload json.RawMessage) string {
	var m map[string]json.RawMessage
	if err := json.Unmarshal(payload, &m); err == nil {
		if c, ok := m["content"]; ok {
			return string(c)
		}
	}
	return string(payload)
}

func (h *Handler) CompleteRun(
	ctx context.Context,
	req *connect.Request[duragentv1.CompleteRunRequest],
) (*connect.Response[duragentv1.CompleteRunResponse], error) {
	if req.Msg.RunId == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("run_id is required"))
	}
	run, err := h.store.CompleteRun(ctx, req.Msg.RunId, req.Msg.WorkerId, json.RawMessage(req.Msg.OutputJson))
	if err != nil {
		return nil, mapStoreError(err)
	}
	h.logger.Info("run completed", "run_id", run.RunID, "current_seq", run.CurrentSeq)
	return connect.NewResponse(&duragentv1.CompleteRunResponse{
		Run: agentRunToProto(run),
	}), nil
}

func (h *Handler) FailRun(
	ctx context.Context,
	req *connect.Request[duragentv1.FailRunRequest],
) (*connect.Response[duragentv1.FailRunResponse], error) {
	if req.Msg.RunId == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("run_id is required"))
	}
	run, err := h.store.FailRun(ctx, req.Msg.RunId, req.Msg.WorkerId, req.Msg.ErrorMessage)
	if err != nil {
		return nil, mapStoreError(err)
	}
	h.logger.Warn("run failed", "run_id", run.RunID, "error", req.Msg.ErrorMessage)
	return connect.NewResponse(&duragentv1.FailRunResponse{
		Run: agentRunToProto(run),
	}), nil
}

func (h *Handler) SuspendRun(
	ctx context.Context,
	req *connect.Request[duragentv1.SuspendRunRequest],
) (*connect.Response[duragentv1.SuspendRunResponse], error) {
	msg := req.Msg
	if msg.RunId == "" || msg.Seq <= 0 {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("run_id and seq > 0 are required"))
	}
	run, alreadySignaled, sig, err := h.store.SuspendRun(
		ctx, msg.RunId, msg.WorkerId, msg.Seq, msg.WaitingSignal, msg.TimeoutMs,
	)
	if err != nil {
		return nil, mapStoreError(err)
	}
	h.logger.Info("run suspend handled",
		"run_id", run.RunID,
		"waiting_signal", msg.WaitingSignal,
		"timeout_ms", msg.TimeoutMs,
		"already_signaled", alreadySignaled,
	)
	return connect.NewResponse(&duragentv1.SuspendRunResponse{
		Run:             agentRunToProto(run),
		AlreadySignaled: alreadySignaled,
		Signal:          runSignalToProto(sig),
	}), nil
}

func (h *Handler) SendSignal(
	ctx context.Context,
	req *connect.Request[duragentv1.SendSignalRequest],
) (*connect.Response[duragentv1.SendSignalResponse], error) {
	msg := req.Msg
	if msg.TargetRunId == "" || msg.SignalName == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("target_run_id and signal_name are required"))
	}
	sig, woken, err := h.store.SendSignal(ctx, msg.TargetRunId, msg.SignalName, json.RawMessage(msg.PayloadJson))
	if err != nil {
		return nil, mapStoreError(err)
	}
	h.logger.Info("signal delivered",
		"target_run_id", msg.TargetRunId,
		"signal_name", msg.SignalName,
		"run_woken", woken,
	)
	return connect.NewResponse(&duragentv1.SendSignalResponse{
		Signal:   runSignalToProto(sig),
		RunWoken: woken,
	}), nil
}

func (h *Handler) BeginToolExecution(
	ctx context.Context,
	req *connect.Request[duragentv1.BeginToolExecutionRequest],
) (*connect.Response[duragentv1.BeginToolExecutionResponse], error) {
	msg := req.Msg
	if msg.RunId == "" || msg.Seq <= 0 || msg.ToolName == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("run_id, seq > 0, and tool_name are required"))
	}
	ob, ev, alreadyCommitted, err := h.store.BeginToolOutbox(ctx, store.BeginToolOutboxParams{
		RunID:          msg.RunId,
		WorkerID:       msg.WorkerId,
		Seq:            msg.Seq,
		ToolName:       msg.ToolName,
		Purity:         toolPurityFromProto(msg.Purity),
		RequestPayload: json.RawMessage(msg.RequestJson),
		IdempotencyKey: msg.IdempotencyKey,
	})
	if err != nil {
		return nil, mapStoreError(err)
	}
	return connect.NewResponse(&duragentv1.BeginToolExecutionResponse{
		IdempotencyKey:   ob.IdempotencyKey,
		OutboxStatus:     ob.Status,
		AlreadyCommitted: alreadyCommitted,
		ResponseJson:     string(ob.ResponsePayload),
		AttemptCount:     ob.AttemptCount,
		Event:            runEventToProto(ev),
	}), nil
}

func (h *Handler) CommitToolExecution(
	ctx context.Context,
	req *connect.Request[duragentv1.CommitToolExecutionRequest],
) (*connect.Response[duragentv1.CommitToolExecutionResponse], error) {
	msg := req.Msg
	if msg.RunId == "" || msg.Seq <= 0 || msg.ToolName == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("run_id, seq > 0, and tool_name are required"))
	}
	ob, ev, dedup, err := h.store.CommitToolOutbox(ctx, store.CommitToolOutboxParams{
		RunID:           msg.RunId,
		WorkerID:        msg.WorkerId,
		Seq:             msg.Seq,
		ToolName:        msg.ToolName,
		IdempotencyKey:  msg.IdempotencyKey,
		Success:         msg.Success,
		ResponsePayload: json.RawMessage(msg.ResponseJson),
		ErrorMessage:    msg.ErrorMessage,
		Compensated:     msg.Compensated,
		LatencyMS:       msg.LatencyMs,
	})
	if err != nil {
		return nil, mapStoreError(err)
	}
	return connect.NewResponse(&duragentv1.CommitToolExecutionResponse{
		OutboxStatus: ob.Status,
		Event:        runEventToProto(ev),
		Deduplicated: dedup,
	}), nil
}

// ExecuteTool executes kernel-hosted capability-isolated tools ("egress_http", "wasm_exec")
// protected by 2PC tool_outbox + Egress Credential Vault Proxy + wazero SandboxDriver.
func (h *Handler) ExecuteTool(
	ctx context.Context,
	req *connect.Request[duragentv1.ExecuteToolRequest],
) (*connect.Response[duragentv1.ExecuteToolResponse], error) {
	msg := req.Msg
	if msg.RunId == "" || msg.Seq <= 0 || msg.ToolName == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("run_id, seq > 0, and tool_name are required"))
	}

	ob, existingEv, alreadyCommitted, err := h.store.BeginToolOutbox(ctx, store.BeginToolOutboxParams{
		RunID:          msg.RunId,
		WorkerID:       msg.WorkerId,
		Seq:            msg.Seq,
		ToolName:       msg.ToolName,
		Purity:         toolPurityFromProto(msg.Purity),
		RequestPayload: json.RawMessage(msg.RequestJson),
		IdempotencyKey: msg.IdempotencyKey,
	})
	if err != nil {
		return nil, mapStoreError(err)
	}
	if alreadyCommitted {
		return connect.NewResponse(&duragentv1.ExecuteToolResponse{
			Event:        runEventToProto(existingEv),
			ResponseJson: string(ob.ResponsePayload),
			Deduplicated: true,
		}), nil
	}

	start := time.Now()
	var respJSON []byte
	var execErr error
	var errCode connect.Code = connect.CodeInternal

	switch msg.ToolName {
	case "egress_http":
		var payload struct {
			Method  string            `json:"method"`
			URL     string            `json:"url"`
			Headers map[string]string `json:"headers"`
			Body    string            `json:"body"`
		}
		if err := json.Unmarshal([]byte(msg.RequestJson), &payload); err != nil {
			execErr = fmt.Errorf("invalid egress_http request json: %w", err)
			errCode = connect.CodeInvalidArgument
		} else {
			egResp, err := h.egress.Do(ctx, sandbox.EgressRequest{
				RunID:   msg.RunId,
				Method:  payload.Method,
				URL:     payload.URL,
				Headers: payload.Headers,
				Body:    []byte(payload.Body),
			})
			if err != nil {
				execErr = err
				if errors.Is(err, sandbox.ErrEgressBlocked) {
					errCode = connect.CodePermissionDenied
				} else {
					errCode = connect.CodeUnavailable
				}
			} else {
				respJSON, _ = json.Marshal(map[string]any{
					"status_code": egResp.StatusCode,
					"headers":     egResp.Headers,
					"body":        string(egResp.Body),
				})
			}
		}

	case "wasm_exec":
		var payload struct {
			WasmBase64   string            `json:"wasm_base64"`
			FunctionName string            `json:"function_name"`
			Args         []uint64          `json:"args"`
			Stdin        string            `json:"stdin"`
			Env          map[string]string `json:"env"`
			TimeoutMS    int64             `json:"timeout_ms"`
			MemoryMB     int64             `json:"memory_mb"`
		}
		if err := json.Unmarshal([]byte(msg.RequestJson), &payload); err != nil {
			execErr = fmt.Errorf("invalid wasm_exec request json: %w", err)
			errCode = connect.CodeInvalidArgument
		} else {
			wasmBytes, decErr := base64.StdEncoding.DecodeString(payload.WasmBase64)
			if decErr != nil {
				execErr = fmt.Errorf("invalid wasm_base64: %w", decErr)
				errCode = connect.CodeInvalidArgument
			} else {
				execRes, err := h.wasm.Execute(ctx, sandbox.ExecRequest{
					WasmBytes:    wasmBytes,
					FunctionName: payload.FunctionName,
					Args:         payload.Args,
					Stdin:        []byte(payload.Stdin),
					Env:          payload.Env,
					Timeout:      time.Duration(payload.TimeoutMS) * time.Millisecond,
					MemoryMB:     payload.MemoryMB,
				})
				if err != nil {
					execErr = err
					switch {
					case errors.Is(err, sandbox.ErrTimeout):
						errCode = connect.CodeDeadlineExceeded
					case errors.Is(err, sandbox.ErrMemoryLimit):
						errCode = connect.CodeResourceExhausted
					case errors.Is(err, sandbox.ErrInvalidRequest):
						errCode = connect.CodeInvalidArgument
					default:
						errCode = connect.CodeInternal
					}
				} else {
					respJSON, _ = json.Marshal(map[string]any{
						"exit_code":   execRes.ExitCode,
						"stdout":      execRes.Stdout,
						"stderr":      execRes.Stderr,
						"truncated":   execRes.Truncated,
						"return_vals": execRes.ReturnVals,
						"duration_ms": execRes.DurationMS,
						"driver":      execRes.Driver,
					})
				}
			}
		}

	default:
		execErr = fmt.Errorf("unsupported kernel-side tool %q", msg.ToolName)
		errCode = connect.CodeInvalidArgument
	}

	latencyMS := int32(max(1, time.Since(start).Milliseconds()))
	if execErr != nil {
		_, _, _, _ = h.store.CommitToolOutbox(ctx, store.CommitToolOutboxParams{
			RunID:          msg.RunId,
			WorkerID:       msg.WorkerId,
			Seq:            msg.Seq,
			ToolName:       msg.ToolName,
			IdempotencyKey: ob.IdempotencyKey,
			Success:        false,
			ErrorMessage:   execErr.Error(),
			LatencyMS:      latencyMS,
		})
		return nil, connect.NewError(errCode, execErr)
	}

	_, ev, dedup, err := h.store.CommitToolOutbox(ctx, store.CommitToolOutboxParams{
		RunID:           msg.RunId,
		WorkerID:        msg.WorkerId,
		Seq:             msg.Seq,
		ToolName:        msg.ToolName,
		IdempotencyKey:  ob.IdempotencyKey,
		Success:         true,
		ResponsePayload: respJSON,
		LatencyMS:       latencyMS,
	})
	if err != nil {
		return nil, mapStoreError(err)
	}
	return connect.NewResponse(&duragentv1.ExecuteToolResponse{
		Event:        runEventToProto(ev),
		ResponseJson: string(respJSON),
		Deduplicated: dedup,
	}), nil
}

func (h *Handler) ForkRun(
	ctx context.Context,
	req *connect.Request[duragentv1.ForkRunRequest],
) (*connect.Response[duragentv1.ForkRunResponse], error) {
	msg := req.Msg
	if msg.SourceRunId == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("source_run_id is required"))
	}
	forked, err := h.replay.Fork(ctx, replay.ForkRequest{
		SourceRunID:           msg.SourceRunId,
		FromSeq:               msg.FromSeq,
		OverrideModel:         msg.OverrideModel,
		OverridePrompt:        msg.OverridePrompt,
		OverrideInputJSON:     msg.OverrideInputJson,
		OverrideEventPayloads: msg.OverrideEventPayloads,
	})
	if err != nil {
		return nil, mapStoreError(err)
	}
	h.logger.Info("run forked",
		"source_run_id", msg.SourceRunId,
		"forked_run_id", forked.RunID,
		"from_seq", msg.FromSeq,
	)
	return connect.NewResponse(&duragentv1.ForkRunResponse{
		Run: agentRunToProto(forked),
	}), nil
}

func (h *Handler) CancelRun(
	ctx context.Context,
	req *connect.Request[duragentv1.CancelRunRequest],
) (*connect.Response[duragentv1.CancelRunResponse], error) {
	if req.Msg.RunId == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("run_id is required"))
	}
	canceled, err := h.store.CancelRun(ctx, req.Msg.RunId, req.Msg.Cascade, req.Msg.Reason)
	if err != nil {
		return nil, mapStoreError(err)
	}
	h.logger.Info("run canceled", "run_id", req.Msg.RunId, "cascade", req.Msg.Cascade, "canceled_count", canceled)
	return connect.NewResponse(&duragentv1.CancelRunResponse{
		CanceledCount: canceled,
	}), nil
}

func (h *Handler) SpawnChild(
	ctx context.Context,
	req *connect.Request[duragentv1.SpawnChildRequest],
) (*connect.Response[duragentv1.SpawnChildResponse], error) {
	msg := req.Msg
	if msg.ParentRunId == "" || msg.Seq <= 0 || msg.ChildAgentType == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("parent_run_id, seq > 0, and child_agent_type are required"))
	}
	child, ev, err := h.store.SpawnChild(ctx, store.SpawnChildParams{
		ParentRunID:     msg.ParentRunId,
		WorkerID:        msg.WorkerId,
		Seq:             msg.Seq,
		ChildAgentType:  msg.ChildAgentType,
		WorkflowVersion: msg.WorkflowVersion,
		InputPayload:    json.RawMessage(msg.InputJson),
	})
	if err != nil {
		return nil, mapStoreError(err)
	}
	h.logger.Info("child run spawned",
		"parent_run_id", msg.ParentRunId,
		"child_run_id", child.RunID,
		"child_agent_type", child.AgentType,
	)
	return connect.NewResponse(&duragentv1.SpawnChildResponse{
		ChildRun: agentRunToProto(child),
		Event:    runEventToProto(ev),
	}), nil
}

func prependSystemPrompt(messagesJSON, overridePrompt string) string {
	var msgs []map[string]any
	if err := json.Unmarshal([]byte(messagesJSON), &msgs); err != nil {
		return messagesJSON
	}
	out := make([]map[string]any, 0, len(msgs)+1)
	out = append(out, map[string]any{"role": "system", "content": overridePrompt})
	out = append(out, msgs...)
	raw, err := json.Marshal(out)
	if err != nil {
		return messagesJSON
	}
	return string(raw)
}
