package store

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/google/uuid"
)

// ForkRun creates a Copy-on-Write branch of sourceRunID copying non-terminal WAL events
// in [1..fromSeq] inside a single ACID transaction, leaving sourceRunID completely immutable.
// Copied prefix spend is tracked in inherited_budget_usd so global spend stats are not double-counted.
func (s *Store) ForkRun(ctx context.Context, params ForkRunParams) (*AgentRun, error) {
	if err := validateUUID(params.SourceRunID, "source_run_id"); err != nil {
		return nil, err
	}
	if params.FromSeq < 0 {
		return nil, fmt.Errorf("%w: from_seq must be >= 0", ErrInvalidInput)
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("begin fork tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	source, err := scanAgentRun(tx.QueryRow(ctx,
		`SELECT `+agentRunSelectCols+` FROM agent_runs WHERE run_id = $1::uuid`,
		params.SourceRunID,
	))
	if err != nil {
		return nil, err
	}

	// Validate from_seq against the highest non-terminal event seq so terminal events
	// (RUN_COMPLETED / RUN_FAILED / RUN_CANCELED) cannot be selected or overridden silently.
	var maxNonTerminalSeq int32
	if err := tx.QueryRow(ctx, `
SELECT COALESCE(MAX(seq), 0)::int
FROM run_events
WHERE run_id = $1::uuid
  AND event_type NOT IN ('RUN_COMPLETED', 'RUN_FAILED', 'RUN_CANCELED')`,
		source.RunID,
	).Scan(&maxNonTerminalSeq); err != nil {
		return nil, fmt.Errorf("query max non-terminal seq: %w", err)
	}
	if params.FromSeq > maxNonTerminalSeq {
		return nil, fmt.Errorf("%w: from_seq=%d exceeds max non-terminal seq=%d",
			ErrInvalidInput, params.FromSeq, maxNonTerminalSeq)
	}

	inputPayload := source.InputPayload
	if len(params.OverrideInputPayload) > 0 {
		if !json.Valid(params.OverrideInputPayload) {
			return nil, fmt.Errorf("%w: override_input_json must be valid JSON", ErrInvalidInput)
		}
		inputPayload = params.OverrideInputPayload
	}

	var overrideModelArg, overridePromptArg any
	if params.OverrideModel != "" {
		overrideModelArg = params.OverrideModel
	} else if source.OverrideModel != nil {
		overrideModelArg = *source.OverrideModel
	}
	if params.OverridePrompt != "" {
		overridePromptArg = params.OverridePrompt
	} else if source.OverridePrompt != nil {
		overridePromptArg = *source.OverridePrompt
	}

	newRunID := uuid.New().String()
	forkedRun, err := scanAgentRun(tx.QueryRow(ctx, `
INSERT INTO agent_runs (
	run_id, root_run_id, forked_from_run, forked_from_seq,
	agent_type, workflow_version, status, priority,
	input_payload, current_seq, max_steps, budget_usd_limit,
	override_model, override_prompt
) VALUES (
	$1::uuid, $1::uuid, $2::uuid, $3,
	$4, $5, $6, $7,
	$8::jsonb, 0, $9, $10,
	$11, $12
)
RETURNING `+agentRunSelectCols,
		newRunID, source.RunID, params.FromSeq,
		source.AgentType, source.WorkflowVersion, StatusQueued, source.Priority,
		string(inputPayload), source.MaxSteps, source.BudgetUSDLimit,
		overrideModelArg, overridePromptArg,
	))
	if err != nil {
		return nil, fmt.Errorf("insert forked agent_run: %w", err)
	}

	// Copy non-terminal prefix events [1..fromSeq].
	rows, err := tx.Query(ctx, `
SELECT run_id::text, seq, event_type, step_name, idempotency_key,
       payload, cost_usd::float8, prompt_tokens, completion_tokens, latency_ms, created_at
FROM run_events
WHERE run_id = $1::uuid
  AND seq >= 1 AND seq <= $2
  AND event_type NOT IN ('RUN_COMPLETED', 'RUN_FAILED', 'RUN_CANCELED')
ORDER BY seq ASC`, source.RunID, params.FromSeq)
	if err != nil {
		return nil, fmt.Errorf("query source events for fork: %w", err)
	}

	var prefix []RunEvent
	for rows.Next() {
		ev, err := scanRunEvent(rows)
		if err != nil {
			rows.Close()
			return nil, err
		}
		prefix = append(prefix, *ev)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}

	var maxSeq int32
	var inheritedCost float64
	for _, ev := range prefix {
		payload := ev.Payload
		if overrideRaw, ok := params.OverrideEventPayloads[ev.Seq]; ok && len(overrideRaw) > 0 {
			if !json.Valid(overrideRaw) {
				return nil, fmt.Errorf("%w: override payload at seq=%d must be valid JSON", ErrInvalidInput, ev.Seq)
			}
			payload = normalizeEventOverride(ev.EventType, ev.StepName, ev.Payload, overrideRaw)
		}

		idem := hashKey(fmt.Sprintf("%s:%d:fork:%s:%s", newRunID, ev.Seq, ev.EventType, ev.StepName))
		if _, err := tx.Exec(ctx, `
INSERT INTO run_events (
	run_id, seq, event_type, step_name, idempotency_key,
	payload, cost_usd, prompt_tokens, completion_tokens, latency_ms
) VALUES (
	$1::uuid, $2, $3, $4, $5,
	$6::jsonb, $7, $8, $9, $10
)`,
			newRunID, ev.Seq, ev.EventType, ev.StepName, idem,
			string(payload), ev.CostUSD, ev.PromptTokens, ev.CompletionTokens, ev.LatencyMS,
		); err != nil {
			return nil, fmt.Errorf("copy event seq=%d to fork: %w", ev.Seq, err)
		}
		if ev.Seq > maxSeq {
			maxSeq = ev.Seq
		}
		inheritedCost += ev.CostUSD
	}

	forkedRun, err = scanAgentRun(tx.QueryRow(ctx, `
UPDATE agent_runs
SET current_seq = $2, inherited_budget_usd = $3, updated_at = NOW()
WHERE run_id = $1::uuid
RETURNING `+agentRunSelectCols, newRunID, maxSeq, inheritedCost))
	if err != nil {
		return nil, fmt.Errorf("update forked run seq/cost: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("commit fork run: %w", err)
	}
	return forkedRun, nil
}

// normalizeEventOverride wraps bare replacement values inside the canonical event envelope.
// A caller payload is only treated as a pre-wrapped full envelope when BOTH the event's
// metadata discriminator ("tool"/"model"/"signal_name") AND value field ("output"/"content"/"payload")
// are present, preventing user payloads like {"content": "hello"} or {"output": "ok", "code": 0}
// from being misidentified as envelopes and unwrapped on replay.
func normalizeEventOverride(eventType, stepName string, origPayload, overrideRaw json.RawMessage) json.RawMessage {
	var ovMap map[string]json.RawMessage
	isObj := json.Unmarshal(overrideRaw, &ovMap) == nil

	switch eventType {
	case EventToolCompleted:
		if isObj {
			if _, hasTool := ovMap["tool"]; hasTool {
				if _, hasOut := ovMap["output"]; hasOut {
					return overrideRaw
				}
			}
		}
		merged := map[string]any{}
		_ = json.Unmarshal(origPayload, &merged)
		merged["tool"] = stepName
		merged["output"] = json.RawMessage(overrideRaw)
		merged["overridden"] = true
		out, _ := json.Marshal(merged)
		return out
	case EventLLMCompleted:
		if isObj {
			if _, hasModel := ovMap["model"]; hasModel {
				if _, hasContent := ovMap["content"]; hasContent {
					return overrideRaw
				}
			}
		}
		merged := map[string]any{}
		_ = json.Unmarshal(origPayload, &merged)
		merged["model"] = stepName
		merged["content"] = json.RawMessage(overrideRaw)
		merged["overridden"] = true
		out, _ := json.Marshal(merged)
		return out
	case EventSignalReceived:
		if isObj {
			if _, hasSigName := ovMap["signal_name"]; hasSigName {
				if _, hasPayload := ovMap["payload"]; hasPayload {
					return overrideRaw
				}
			}
		}
		merged := map[string]any{}
		_ = json.Unmarshal(origPayload, &merged)
		merged["signal_name"] = stepName
		merged["payload"] = json.RawMessage(overrideRaw)
		merged["overridden"] = true
		out, _ := json.Marshal(merged)
		return out
	default:
		return overrideRaw
	}
}
