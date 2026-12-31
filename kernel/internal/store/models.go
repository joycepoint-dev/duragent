package store

import (
	"encoding/json"
	"errors"
	"time"
)

const (
	StatusQueued    = "QUEUED"
	StatusRunning   = "RUNNING"
	StatusSuspended = "SUSPENDED"
	StatusCompleted = "COMPLETED"
	StatusFailed    = "FAILED"
	StatusCanceled  = "CANCELED"
)

const (
	EventRunStarted     = "RUN_STARTED"
	EventLLMCompleted   = "LLM_COMPLETED"
	EventToolCompleted  = "TOOL_COMPLETED"
	EventSleepStarted   = "SLEEP_STARTED"
	EventTimerFired     = "TIMER_FIRED"
	EventSignalReceived = "SIGNAL_RECEIVED"
	EventChildSpawned   = "CHILD_SPAWNED"
	EventChildCompleted = "CHILD_COMPLETED"
	EventRunCompleted   = "RUN_COMPLETED"
	EventRunFailed      = "RUN_FAILED"
	EventRunCanceled    = "RUN_CANCELED"
)

const (
	PurityReadOnly   = "READ_ONLY"
	PurityIdempotent = "IDEMPOTENT"
	PuritySideEffect = "SIDE_EFFECT"
)

const (
	OutboxIntent      = "INTENT"
	OutboxExecuting   = "EXECUTING"
	OutboxCommitted   = "COMMITTED"
	OutboxFailed      = "FAILED"
	OutboxCompensated = "COMPENSATED"
)

var (
	ErrNotFound         = errors.New("resource not found")
	ErrInvalidInput     = errors.New("invalid input")
	ErrLeaseLost        = errors.New("worker lease is no longer valid")
	ErrNonDeterminism   = errors.New("non-deterministic event conflict at sequence")
	ErrBudgetExceeded   = errors.New("run budget limit exceeded")
	ErrMaxStepsExceeded = errors.New("run max steps exceeded")
	ErrInvalidState     = errors.New("invalid run state transition")
	ErrRunCanceled      = errors.New("run has been canceled")
)

type AgentRun struct {
	RunID              string
	ParentRunID        *string
	RootRunID          string
	ForkedFromRun      *string
	ForkedFromSeq      *int32
	AgentType          string
	WorkflowVersion    string
	Status             string
	Priority           int32
	InputPayload       json.RawMessage
	OutputPayload      json.RawMessage
	ErrorMessage       *string
	CurrentSeq         int32
	MaxSteps           int32
	BudgetUSDLimit     float64
	BudgetUSDUsed      float64
	InheritedBudgetUSD float64
	WaitingSignal      *string
	WakeAt             *time.Time
	LeaseOwner         *string
	LeaseExpiresAt     *time.Time
	CreatedAt          time.Time
	UpdatedAt          time.Time
	OverrideModel      *string
	OverridePrompt     *string
}

type RunEvent struct {
	RunID            string
	Seq              int32
	EventType        string
	StepName         string
	IdempotencyKey   *string
	Payload          json.RawMessage
	CostUSD          float64
	PromptTokens     int32
	CompletionTokens int32
	LatencyMS        int32
	CreatedAt        time.Time
}

type SubmitRunParams struct {
	AgentType       string
	WorkflowVersion string
	InputPayload    json.RawMessage
	Priority        int32
	MaxSteps        int32
	BudgetUSDLimit  float64
	ParentRunID     *string
}

type ListRunsFilter struct {
	Status    string
	AgentType string
	Limit     int32
	Offset    int32
}

type AppendEventParams struct {
	RunID                  string
	WorkerID               string
	Seq                    int32
	EventType              string
	StepName               string
	IdempotencyKey         string
	Payload                json.RawMessage
	CostUSD                float64
	PromptTokens           int32
	CompletionTokens       int32
	LatencyMS              int32
	RecordBeforeCircuitBrk bool // For already-incurred external LLM spend: commit real cost/event before tripping breaker
}

type RunSignal struct {
	SignalID    string
	TargetRunID string
	SignalName  string
	Payload     json.RawMessage
	ConsumedAt  *time.Time
	CreatedAt   time.Time
}

type ToolOutbox struct {
	IdempotencyKey  string
	RunID           string
	Seq             int32
	ToolName        string
	Purity          string
	RequestPayload  json.RawMessage
	ResponsePayload json.RawMessage
	Status          string
	AttemptCount    int32
	LastError       *string
	CreatedAt       time.Time
	UpdatedAt       time.Time
}

type BeginToolOutboxParams struct {
	RunID          string
	WorkerID       string
	Seq            int32
	ToolName       string
	Purity         string
	RequestPayload json.RawMessage
	IdempotencyKey string
}

type CommitToolOutboxParams struct {
	RunID           string
	WorkerID        string
	Seq             int32
	ToolName        string
	IdempotencyKey  string
	Success         bool
	ResponsePayload json.RawMessage
	ErrorMessage    string
	Compensated     bool
	LatencyMS       int32
}

type ForkRunParams struct {
	SourceRunID           string
	FromSeq               int32
	OverrideModel         string
	OverridePrompt        string
	OverrideInputPayload  json.RawMessage
	OverrideEventPayloads map[int32]json.RawMessage
}

type SpawnChildParams struct {
	ParentRunID     string
	WorkerID        string
	Seq             int32
	ChildAgentType  string
	WorkflowVersion string
	InputPayload    json.RawMessage
}
