// Package miner turns owner-scoped friction receipts into replayable cases.
package miner

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/eval"
)

type Miner struct {
	Harvest func(context.Context, wire.Signal) (eval.Case, error)
}

type episode struct{ session, run string }

func group(lease wire.Lease) (map[episode]map[string]wire.Signal, map[string]int, error) {
	if lease.Owner.Validate() != nil || !api.ValidAgentID(lease.Campaign.AgentID) || lease.Campaign.BaselineVersion < 1 {
		return nil, nil, api.ErrInvalid
	}
	clusters := make(map[episode]map[string]wire.Signal)
	counts := make(map[string]int)
	for _, s := range lease.Signals {
		if s.Owner != lease.Owner || s.AgentID != lease.Campaign.AgentID || s.AgentVersion != lease.Campaign.BaselineVersion {
			return nil, nil, api.ErrForbidden
		}
		if s.ID == "" || s.SessionID == "" || !knownFriction(s.Kind) {
			return nil, nil, api.ErrInvalid
		}
		key := episode{s.SessionID, s.RunID}
		if clusters[key] == nil {
			clusters[key] = make(map[string]wire.Signal)
		}
		old, ok := clusters[key][s.Kind]
		if !ok {
			counts[s.Kind]++
		}
		if !ok || s.ID < old.ID {
			clusters[key][s.Kind] = s
		}
	}
	return clusters, counts, nil
}

// Counts reconstructs the same redacted diagnostic inputs after a takeover,
// even when several journal events refer to one tool failure in one run.
func Counts(lease wire.Lease) (map[string]int, error) {
	_, counts, err := group(lease)
	return counts, err
}

// Mine counts a friction kind once per episode, even when the same error
// appears at several steps. Only an independently resolved episode supplies
// a target case. Unresolved signals still contribute to diagnostic counts.
func (m Miner) Mine(ctx context.Context, lease wire.Lease) ([]json.RawMessage, map[string]int, error) {
	if m.Harvest == nil {
		return nil, nil, api.ErrInvalid
	}
	clusters, counts, err := group(lease)
	if err != nil {
		return nil, nil, err
	}
	var episodes []episode
	for k := range clusters {
		episodes = append(episodes, k)
	}
	slices.SortFunc(episodes, func(a, b episode) int {
		if a.session != b.session {
			return strings.Compare(a.session, b.session)
		}
		return strings.Compare(a.run, b.run)
	})
	cases := make(map[string]json.RawMessage)
	for _, k := range episodes {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		signals := clusters[k]
		var kinds []string
		for kind := range signals {
			kinds = append(kinds, kind)
		}
		if k.run == "" {
			continue
		}
		slices.Sort(kinds)
		chosen := signals[kinds[0]]
		// A rewind or negative rating invalidates the original answer even
		// when an earlier steer or edit in that run appeared to resolve it.
		for _, kind := range []string{
			"HIGH_STEP_FRICTION_SUCCESS", wire.BrowserWorkflowReady, wire.CrystallizedSkillDrift,
			"HITL_ARGS_MODIFIED", "USER_STEER_CORRECTION", "EXPLICIT_NEGATIVE_FEEDBACK", "USER_REWIND",
		} {
			if signal, ok := signals[kind]; ok {
				chosen = signal
			}
		}
		c, err := m.Harvest(ctx, chosen)
		if errors.Is(err, wire.ErrUnresolvedEvidence) {
			continue
		}
		if err != nil {
			return nil, nil, err
		}
		allowed := c.Grader == "exact" || (c.Grader == "trajectory" && (chosen.Kind == "HIGH_STEP_FRICTION_SUCCESS" || chosen.Kind == wire.BrowserWorkflowReady || chosen.Kind == wire.CrystallizedSkillDrift))
		if wire.CounterfactualSignal(chosen.Kind) {
			allowed = c.Grader == "rubric"
		}
		if c.ID == "" || !allowed || c.Category != "harvested" || !json.Valid(c.Input) || !json.Valid(c.Expected) {
			return nil, nil, api.ErrInvalid
		}
		raw, err := json.Marshal(c)
		if err != nil {
			return nil, nil, err
		}
		if prior := cases[c.ID]; prior != nil && !bytes.Equal(raw, prior) {
			return nil, nil, api.ErrConflict
		}
		cases[c.ID] = raw
	}
	var ids []string
	for id := range cases {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	result := make([]json.RawMessage, 0, len(ids))
	for _, id := range ids {
		result = append(result, cases[id])
	}
	return result, counts, nil
}

func knownFriction(kind string) bool {
	switch kind {
	case "USER_REWIND", "USER_STEER_CORRECTION", "HITL_REJECTED", "HITL_ARGS_MODIFIED", "REPEATED_TOOL_ERROR", "HIGH_STEP_FRICTION_SUCCESS", "EXPLICIT_NEGATIVE_FEEDBACK", wire.BrowserWorkflowReady, wire.CrystallizedSkillDrift:
		return true
	}
	return false
}
