package graders

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"slices"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/eval"
)

// ProactiveAndGroupGrader checks public transcript, admission and outbox
// evidence independently. A missing reading cannot pass as a measured zero.
type ProactiveAndGroupGrader struct{}

type groupOracle struct {
	Kind       string            `json:"kind"`
	Speakers   map[string]string `json:"speakers,omitempty"`
	Actionable *bool             `json:"actionable,omitempty"`
	EventIDs   []string          `json:"event_ids,omitempty"`
	Order      string            `json:"order,omitempty"`
}
type groupEvidence struct {
	Status      string            `json:"status"`
	Speakers    map[string]string `json:"speakers"`
	Passive     *int              `json:"passive_model_calls"`
	Answers     *int              `json:"visible_answers"`
	HopDelivery string            `json:"hop_delivery"`
	HopRun      *string           `json:"hop_run_id"`
	HopCalls    *int              `json:"hop_model_calls"`
	Duplicate   bool              `json:"duplicate"`
	SameRun     bool              `json:"same_run"`
	SameEvent   bool              `json:"same_event"`
	RPCCalls    *int              `json:"grpc_calls"`
	Order       string            `json:"grpc_order"`
	RPCFenced   bool              `json:"grpc_fenced"`
	RPCAnswer   bool              `json:"grpc_answer"`
	Outbox      *int              `json:"outbox_messages"`
	Private     *int              `json:"private_messages"`
	Early       *int              `json:"early_firings"`
	Firings     *int              `json:"firings"`
	EventIDs    []string          `json:"event_ids"`
}

func (ProactiveAndGroupGrader) GradeEpisode(ctx context.Context, c eval.Case, r eval.EpisodeResult) (eval.Grade, error) {
	if err := ctx.Err(); err != nil {
		return eval.Grade{}, err
	}
	var spec groupOracle
	var seen groupEvidence
	if err := decode(c.Expected, &spec, true); err != nil {
		return eval.Grade{}, err
	}
	if err := json.Unmarshal(r.Output, &seen); err != nil {
		return eval.Grade{}, fmt.Errorf("%w: invalid platform observation", api.ErrInvalid)
	}
	is := func(n *int, want int) bool { return n != nil && *n == want }
	if spec.Kind == "pulse" {
		if spec.Actionable == nil || len(spec.EventIDs) == 0 {
			return eval.Grade{}, fmt.Errorf("%w: missing pulse outcome oracle", api.ErrInvalid)
		}
		count, status := 0, "COMPLETED_SUPPRESSED"
		if *spec.Actionable {
			count, status = 1, "COMPLETED"
		}
		g, err := checksGrade(map[string]bool{
			"published_messages": is(seen.Answers, count), "committed_outbox": is(seen.Outbox, count), "terminal_status": seen.Status == status,
			"private_transcript": is(seen.Private, 0), "no_early_firing": is(seen.Early, 0), "one_firing": is(seen.Firings, 1),
			"model_received_ordered_batch": slices.Equal(seen.EventIDs, spec.EventIDs)})
		if seen.Answers != nil && seen.Outbox != nil {
			g.Proactive = &eval.ProactiveOutcome{ExpectedActionable: *spec.Actionable, Published: *seen.Answers > 0 || *seen.Outbox > 0}
		}
		return g, err
	}
	if len(spec.Speakers) == 0 {
		return eval.Grade{}, fmt.Errorf("%w: missing room attribution oracle", api.ErrInvalid)
	}
	checks := map[string]bool{"passive_cost": is(seen.Passive, 0), "visible_answers": is(seen.Answers, 1), "completed": seen.Status == "COMPLETED", "attribution": maps.Equal(spec.Speakers, seen.Speakers)}
	switch spec.Kind {
	case "mention":
	case "hop":
		checks["loop_stopped"] = seen.HopDelivery == "INGEST_ONLY" && seen.HopRun != nil && *seen.HopRun == "" && is(seen.HopCalls, 0)
	case "idempotency":
		checks["single_receipt"] = seen.Duplicate && seen.SameEvent && seen.SameRun
	case "grpc":
		if spec.Order == "" {
			return eval.Grade{}, api.ErrInvalid
		}
		checks["endpoint_observed"] = is(seen.RPCCalls, 1) && seen.Order == spec.Order
		checks["delegated_scope"] = seen.RPCFenced
		checks["answer_used_rpc_result"] = seen.RPCAnswer
	default:
		return eval.Grade{}, fmt.Errorf("%w: unsupported group oracle", api.ErrInvalid)
	}
	return checksGrade(checks)
}
