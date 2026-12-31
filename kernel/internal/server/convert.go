package server

import (
	duragentv1 "github.com/joycepoint-dev/duragent/kernel/gen/duragent/v1"
	"github.com/joycepoint-dev/duragent/kernel/internal/store"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func runStatusToProto(s string) duragentv1.RunStatus {
	switch s {
	case store.StatusQueued:
		return duragentv1.RunStatus_RUN_STATUS_QUEUED
	case store.StatusRunning:
		return duragentv1.RunStatus_RUN_STATUS_RUNNING
	case store.StatusSuspended:
		return duragentv1.RunStatus_RUN_STATUS_SUSPENDED
	case store.StatusCompleted:
		return duragentv1.RunStatus_RUN_STATUS_COMPLETED
	case store.StatusFailed:
		return duragentv1.RunStatus_RUN_STATUS_FAILED
	case store.StatusCanceled:
		return duragentv1.RunStatus_RUN_STATUS_CANCELED
	default:
		return duragentv1.RunStatus_RUN_STATUS_UNSPECIFIED
	}
}

func runStatusFromProto(s duragentv1.RunStatus) string {
	switch s {
	case duragentv1.RunStatus_RUN_STATUS_QUEUED:
		return store.StatusQueued
	case duragentv1.RunStatus_RUN_STATUS_RUNNING:
		return store.StatusRunning
	case duragentv1.RunStatus_RUN_STATUS_SUSPENDED:
		return store.StatusSuspended
	case duragentv1.RunStatus_RUN_STATUS_COMPLETED:
		return store.StatusCompleted
	case duragentv1.RunStatus_RUN_STATUS_FAILED:
		return store.StatusFailed
	case duragentv1.RunStatus_RUN_STATUS_CANCELED:
		return store.StatusCanceled
	default:
		return ""
	}
}

func eventTypeToProto(t string) duragentv1.EventType {
	switch t {
	case store.EventRunStarted:
		return duragentv1.EventType_EVENT_TYPE_RUN_STARTED
	case store.EventLLMCompleted:
		return duragentv1.EventType_EVENT_TYPE_LLM_COMPLETED
	case store.EventToolCompleted:
		return duragentv1.EventType_EVENT_TYPE_TOOL_COMPLETED
	case store.EventSleepStarted:
		return duragentv1.EventType_EVENT_TYPE_SLEEP_STARTED
	case store.EventTimerFired:
		return duragentv1.EventType_EVENT_TYPE_TIMER_FIRED
	case store.EventSignalReceived:
		return duragentv1.EventType_EVENT_TYPE_SIGNAL_RECEIVED
	case store.EventChildSpawned:
		return duragentv1.EventType_EVENT_TYPE_CHILD_SPAWNED
	case store.EventChildCompleted:
		return duragentv1.EventType_EVENT_TYPE_CHILD_COMPLETED
	case store.EventRunCompleted:
		return duragentv1.EventType_EVENT_TYPE_RUN_COMPLETED
	case store.EventRunFailed:
		return duragentv1.EventType_EVENT_TYPE_RUN_FAILED
	case store.EventRunCanceled:
		return duragentv1.EventType_EVENT_TYPE_RUN_CANCELED
	default:
		return duragentv1.EventType_EVENT_TYPE_UNSPECIFIED
	}
}

func eventTypeFromProto(t duragentv1.EventType) string {
	switch t {
	case duragentv1.EventType_EVENT_TYPE_RUN_STARTED:
		return store.EventRunStarted
	case duragentv1.EventType_EVENT_TYPE_LLM_COMPLETED:
		return store.EventLLMCompleted
	case duragentv1.EventType_EVENT_TYPE_TOOL_COMPLETED:
		return store.EventToolCompleted
	case duragentv1.EventType_EVENT_TYPE_SLEEP_STARTED:
		return store.EventSleepStarted
	case duragentv1.EventType_EVENT_TYPE_TIMER_FIRED:
		return store.EventTimerFired
	case duragentv1.EventType_EVENT_TYPE_SIGNAL_RECEIVED:
		return store.EventSignalReceived
	case duragentv1.EventType_EVENT_TYPE_CHILD_SPAWNED:
		return store.EventChildSpawned
	case duragentv1.EventType_EVENT_TYPE_CHILD_COMPLETED:
		return store.EventChildCompleted
	case duragentv1.EventType_EVENT_TYPE_RUN_COMPLETED:
		return store.EventRunCompleted
	case duragentv1.EventType_EVENT_TYPE_RUN_FAILED:
		return store.EventRunFailed
	case duragentv1.EventType_EVENT_TYPE_RUN_CANCELED:
		return store.EventRunCanceled
	default:
		return ""
	}
}

func agentRunToProto(r *store.AgentRun) *duragentv1.AgentRun {
	if r == nil {
		return nil
	}
	pb := &duragentv1.AgentRun{
		RunId:           r.RunID,
		RootRunId:       r.RootRunID,
		AgentType:       r.AgentType,
		WorkflowVersion: r.WorkflowVersion,
		Status:          runStatusToProto(r.Status),
		Priority:        r.Priority,
		InputJson:       string(r.InputPayload),
		OutputJson:      string(r.OutputPayload),
		CurrentSeq:      r.CurrentSeq,
		MaxSteps:        r.MaxSteps,
		BudgetUsdLimit:  r.BudgetUSDLimit,
		BudgetUsdUsed:   r.BudgetUSDUsed,
		CreatedAt:       timestamppb.New(r.CreatedAt),
		UpdatedAt:       timestamppb.New(r.UpdatedAt),
	}
	if r.ParentRunID != nil {
		pb.ParentRunId = *r.ParentRunID
	}
	if r.ForkedFromRun != nil {
		pb.ForkedFromRun = *r.ForkedFromRun
	}
	if r.ForkedFromSeq != nil {
		pb.ForkedFromSeq = *r.ForkedFromSeq
	}
	if r.ErrorMessage != nil {
		pb.ErrorMessage = *r.ErrorMessage
	}
	if r.WaitingSignal != nil {
		pb.WaitingSignal = *r.WaitingSignal
	}
	if r.WakeAt != nil {
		pb.WakeAt = timestamppb.New(*r.WakeAt)
	}
	if r.LeaseOwner != nil {
		pb.LeaseOwner = *r.LeaseOwner
	}
	if r.LeaseExpiresAt != nil {
		pb.LeaseExpiresAt = timestamppb.New(*r.LeaseExpiresAt)
	}
	if r.OverrideModel != nil {
		pb.OverrideModel = *r.OverrideModel
	}
	if r.OverridePrompt != nil {
		pb.OverridePrompt = *r.OverridePrompt
	}
	return pb
}

func runEventToProto(e *store.RunEvent) *duragentv1.RunEvent {
	if e == nil {
		return nil
	}
	pb := &duragentv1.RunEvent{
		RunId:            e.RunID,
		Seq:              e.Seq,
		EventType:        eventTypeToProto(e.EventType),
		StepName:         e.StepName,
		PayloadJson:      string(e.Payload),
		CostUsd:          e.CostUSD,
		PromptTokens:     e.PromptTokens,
		CompletionTokens: e.CompletionTokens,
		LatencyMs:        e.LatencyMS,
		CreatedAt:        timestamppb.New(e.CreatedAt),
	}
	if e.IdempotencyKey != nil {
		pb.IdempotencyKey = *e.IdempotencyKey
	}
	return pb
}

func runSignalToProto(sig *store.RunSignal) *duragentv1.RunSignal {
	if sig == nil {
		return nil
	}
	pb := &duragentv1.RunSignal{
		SignalId:    sig.SignalID,
		TargetRunId: sig.TargetRunID,
		SignalName:  sig.SignalName,
		PayloadJson: string(sig.Payload),
		CreatedAt:   timestamppb.New(sig.CreatedAt),
	}
	if sig.ConsumedAt != nil {
		pb.ConsumedAt = timestamppb.New(*sig.ConsumedAt)
	}
	return pb
}

func toolPurityFromProto(p duragentv1.ToolPurity) string {
	switch p {
	case duragentv1.ToolPurity_TOOL_PURITY_READ_ONLY:
		return store.PurityReadOnly
	case duragentv1.ToolPurity_TOOL_PURITY_IDEMPOTENT:
		return store.PurityIdempotent
	case duragentv1.ToolPurity_TOOL_PURITY_SIDE_EFFECT:
		return store.PuritySideEffect
	default:
		return store.PurityReadOnly
	}
}
