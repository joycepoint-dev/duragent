package replay

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/joycepoint-dev/duragent/kernel/internal/store"
)

// Engine coordinates Copy-on-Write Forking, event overrides, and version routing validation.
type Engine struct {
	store *store.Store
}

// NewEngine creates a Replay Engine backed by Store.
func NewEngine(st *store.Store) *Engine {
	return &Engine{store: st}
}

// ForkRequest captures all options for time-travel branching from a historical step.
type ForkRequest struct {
	SourceRunID           string
	FromSeq               int32
	OverrideModel         string
	OverridePrompt        string
	OverrideInputJSON     string
	OverrideEventPayloads map[int32]string
}

// Fork validates overrides and executes an atomic Copy-on-Write prefix clone.
func (e *Engine) Fork(ctx context.Context, req ForkRequest) (*store.AgentRun, error) {
	if req.SourceRunID == "" {
		return nil, fmt.Errorf("source_run_id is required")
	}
	if req.FromSeq < 0 {
		return nil, fmt.Errorf("from_seq must be >= 0")
	}

	var overrideInput json.RawMessage
	if req.OverrideInputJSON != "" {
		if !json.Valid([]byte(req.OverrideInputJSON)) {
			return nil, fmt.Errorf("override_input_json is not valid JSON")
		}
		overrideInput = json.RawMessage(req.OverrideInputJSON)
	}

	overrides := make(map[int32]json.RawMessage, len(req.OverrideEventPayloads))
	for seq, raw := range req.OverrideEventPayloads {
		if seq <= 0 || seq > req.FromSeq {
			return nil, fmt.Errorf("override seq=%d out of range [1..%d]", seq, req.FromSeq)
		}
		if !json.Valid([]byte(raw)) {
			return nil, fmt.Errorf("override payload at seq=%d is not valid JSON", seq)
		}
		overrides[seq] = json.RawMessage(raw)
	}

	return e.store.ForkRun(ctx, store.ForkRunParams{
		SourceRunID:           req.SourceRunID,
		FromSeq:               req.FromSeq,
		OverrideModel:         req.OverrideModel,
		OverridePrompt:        req.OverridePrompt,
		OverrideInputPayload:  overrideInput,
		OverrideEventPayloads: overrides,
	})
}
