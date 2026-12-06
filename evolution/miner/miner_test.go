package miner

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/eval"
)

func TestMineDeduplicatesEpisodesAndIncludesOnlyResolvedLabels(t *testing.T) {
	owner := api.Scope{TenantID: "tenant", UserID: "user"}
	lease := wire.Lease{Owner: owner, Campaign: wire.Campaign{AgentID: "release-writer", BaselineVersion: 2}}
	add := func(id, run, kind string) {
		lease.Signals = append(lease.Signals, wire.Signal{ID: id, Owner: owner, AgentID: lease.Campaign.AgentID, AgentVersion: 2, SessionID: "session", RunID: run, Kind: kind})
	}
	add("a", "1", "REPEATED_TOOL_ERROR")
	add("b", "1", "REPEATED_TOOL_ERROR")
	add("c", "2", "HITL_REJECTED")
	add("d", "2", "EXPLICIT_NEGATIVE_FEEDBACK")
	add("e", "3", "HITL_REJECTED")
	add("f", "4", "HIGH_STEP_FRICTION_SUCCESS")
	add("g", "5", "USER_REWIND")
	add("h", "6", "USER_STEER_CORRECTION")
	add("i", "5", "USER_STEER_CORRECTION")
	calls := 0
	m := Miner{Harvest: func(ctx context.Context, s wire.Signal) (eval.Case, error) {
		calls++
		if s.RunID == "2" {
			if s.Kind != "EXPLICIT_NEGATIVE_FEEDBACK" {
				t.Fatal("negative rating lost to another signal")
			}
			return eval.Case{}, wire.ErrUnresolvedEvidence
		}
		if s.RunID == "3" {
			return eval.Case{}, wire.ErrUnresolvedEvidence
		}
		if s.RunID == "5" || s.RunID == "6" {
			if (s.RunID == "5" && s.Kind != "USER_REWIND") || (s.RunID == "6" && s.Kind != "USER_STEER_CORRECTION") {
				t.Fatal("wrong correction signal selected", s)
			}
			return eval.Case{ID: "counterfactual-" + s.RunID, Revision: 1, Category: "harvested", Grader: "rubric",
				Input:    json.RawMessage(`{"prompt":"check","failed_attempt_summary":"stale","human_correction":"use newest"}`),
				Expected: json.RawMessage(`{"rubric":"use latest receipt","reference_answer":"current"}`)}, nil
		}
		return eval.Case{ID: "shared-case", Revision: 1, Category: "harvested", Grader: "exact", Input: json.RawMessage(`{"prompt":"check"}`), Expected: json.RawMessage(`{"answer":"confirmed"}`)}, nil
	}}
	raw, counts, err := m.Mine(t.Context(), lease)
	if err != nil || calls != 6 || len(raw) != 3 || counts["REPEATED_TOOL_ERROR"] != 1 || counts["HITL_REJECTED"] != 2 ||
		counts["USER_STEER_CORRECTION"] != 2 || counts["EXPLICIT_NEGATIVE_FEEDBACK"] != 1 || counts["USER_REWIND"] != 1 {
		t.Fatalf("%s %#v %d %v", raw, counts, calls, err)
	}
	lease.Signals[0].Owner.UserID = "other"
	if _, _, err = m.Mine(t.Context(), lease); !errors.Is(err, api.ErrForbidden) || calls != 6 {
		t.Fatal("cross-owner signal reached source", err)
	}
}
