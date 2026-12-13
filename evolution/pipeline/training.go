package pipeline

import (
	"context"
	"encoding/json"
	"errors"
	"strings"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/evolution/arena"
	"github.com/lamp-agent/lampos/evolution/miner"
)

func (w Worker) diagnoseSuite(ctx context.Context, l wire.Lease, q wire.ArenaRequest) error {
	driver, ok := w.Arena.(interface {
		DiagnoseAgentSuite(context.Context, wire.ArenaRequest) (int, error)
	})
	store, ready := w.Store.(interface {
		RecordSuiteDiagnosis(context.Context, wire.Lease, int) error
	})
	if !ok || !ready || len(l.Campaign.Candidates) > 0 {
		return w.fail(ctx, l, "creator_suite_requires_two_distinct_conversations", api.ErrForbidden)
	}
	if w.paused() {
		return nil
	}
	missed, err := driver.DiagnoseAgentSuite(ctx, q)
	if err != nil {
		return w.fail(ctx, l, "training_baseline_unavailable", err)
	}
	return store.RecordSuiteDiagnosis(ctx, l, missed)
}

// A miner or a workflow compiler receives personal evidence only. In
// particular saved scorecards can contain holdout or fixed-suite results.
func personalEvidence(l wire.Lease) wire.Lease {
	l.AgentSuite, l.Campaign.AgentSuite = nil, nil
	l.Campaign.ToolReplayPolicy = ""
	l.Campaign.FeedbackGate = 0
	l.Campaign.BusinessFeedbackCount, l.Campaign.BusinessFeedbackReasons = 0, nil
	l.Campaign.Candidates, l.Rejections = nil, nil
	l.Campaign.CaseIDs = nil
	return l
}

func (w Worker) targetCases(ctx context.Context, l wire.Lease, source Miner) ([]json.RawMessage, map[string]int, error) {
	if len(l.Campaign.Candidates) > 0 && len(l.Cases) == 0 && l.AgentSuite == nil {
		// Never infer a different benchmark for an existing proposal.
		return nil, nil, w.fail(ctx, l, "missing_committed_target_cases", api.ErrConflict)
	}
	// A suite-backed generation can have no verified personal rows even when
	// there were friction signals. Once proposals exist, keep that empty set
	// frozen as well, or a takeover could silently change the comparison.
	if len(l.Cases) > 0 || (l.AgentSuite != nil && (len(l.Signals) == 0 || len(l.Campaign.Candidates) > 0)) {
		if api.IsSystemAgentID(l.Campaign.AgentID) || len(l.Signals) == 0 {
			return l.Cases, nil, nil
		}
		friction, err := miner.Counts(personalEvidence(l))
		if err != nil {
			return nil, nil, w.fail(ctx, l, "invalid_friction_receipts", err)
		}
		return l.Cases, friction, nil
	}
	cases, friction, err := source.Mine(ctx, personalEvidence(l))
	if err != nil {
		return nil, nil, w.fail(ctx, l, "harvest_failed", err)
	}
	if len(cases) == 0 {
		if l.AgentSuite == nil {
			return nil, nil, w.fail(ctx, l, "no_verified_target_cases", api.ErrConflict)
		}
		return nil, friction, nil
	}
	if err = w.Store.SaveEvidence(ctx, l, cases); err != nil {
		return nil, nil, err
	}
	return cases, friction, nil
}

type trainingSamples struct {
	ids    []string
	inputs []json.RawMessage
}

type trainingExample struct {
	id    string
	input json.RawMessage
}

type observation struct {
	Prompt               string `json:"prompt"`
	SyntheticEvent       string `json:"synthetic_event,omitempty"`
	FailedAttemptSummary string `json:"failed_attempt_summary,omitempty"`
	HumanCorrection      string `json:"human_correction,omitempty"`
}

// Join local case IDs to positions only after limiting the inputs. Interleave
// prioritized failures with personal examples so neither side can starve.
func (w Worker) trainingSamples(ctx context.Context, l wire.Lease, evaluator Arena, q wire.ArenaRequest, inputs []trainingExample) (*trainingSamples, error) {
	var failures []json.RawMessage
	if q.AgentSuite != nil {
		source, ok := evaluator.(trainingArena)
		if !ok {
			return nil, w.fail(ctx, l, "training_arena_unavailable", api.ErrForbidden)
		}
		var err error
		failures, err = source.TrainingFailures(ctx, q)
		if err != nil {
			var gap arena.FeedbackGap
			if errors.As(err, &gap) && gap != 0 && len(l.Campaign.Candidates) == 0 {
				return nil, gap
			}
			return nil, w.fail(ctx, l, "training_baseline_unavailable", err)
		}
	}
	if len(failures)+len(inputs) == 0 {
		return nil, w.fail(ctx, l, "no_verified_target_cases", api.ErrConflict)
	}
	const limit = 32
	var samples trainingSamples
	for i := 0; i < max(len(inputs), len(failures)) && len(samples.inputs) < limit; i++ {
		if i < len(failures) {
			var item struct {
				observation
				ID string `json:"_training_id"`
			}
			if json.Unmarshal(failures[i], &item) != nil || strings.TrimSpace(item.Prompt) == "" {
				return nil, w.fail(ctx, l, "invalid_training_failure", api.ErrInvalid)
			}
			input, _ := json.Marshal(item.observation)
			samples.inputs = append(samples.inputs, input)
			samples.ids = append(samples.ids, item.ID)
		}
		if i < len(inputs) && len(samples.inputs) < limit {
			samples.inputs = append(samples.inputs, inputs[i].input)
			samples.ids = append(samples.ids, inputs[i].id)
		}
	}
	return &samples, nil
}
