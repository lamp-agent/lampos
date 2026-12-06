package engine

import (
	"bytes"
	"context"
	_ "embed"
	"encoding/json"
	"fmt"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/codemode"
	"github.com/lamp-agent/lampos/pkg/telemetry"
)

//go:embed specialist_itinerary.js
var travelSolver string

const (
	travelSpecialist  = "sys.travel-planner"
	analystSpecialist = "sys.data-analyst"
	analyticSkill     = "reproducible-data-analysis"
	analyticScript    = "scripts/analyze.py"
	// Leave room for base64, escaped column names and the envelope in the
	// existing 64 KiB Hands stdin budget.
	specialistDataLimit = 47 << 10
)

type specialistWork struct {
	Constraints json.RawMessage `json:"constraints"`
	Artifacts   []string        `json:"artifact_ids"`
}

type itineraryReceipt struct {
	HotelNights    int   `json:"hotel_nights"`
	HotelCents     int64 `json:"hotel_cents"`
	VisitCents     int64 `json:"visit_cents"`
	TransitCents   int64 `json:"transit_cents"`
	TransitMinutes int64 `json:"transit_minutes"`
	TotalCents     int64 `json:"total_cents"`
	RemainingCents int64 `json:"remaining_cents"`
	Stops          int   `json:"stops"`
}

// Each run uses a fresh goja VM and a fixed program. User data enters through
// JSON.parse, never as source or via any tool callback.
func solveItinerary(ctx context.Context, vm *codemode.Executor, constraints, plan json.RawMessage) (itineraryReceipt, error) {
	var out itineraryReceipt
	if vm == nil {
		return out, api.ErrForbidden
	}
	data, err := json.Marshal(struct {
		Constraints json.RawMessage `json:"constraints"`
		Itinerary   json.RawMessage `json:"itinerary"`
	}{constraints, plan})
	if err != nil || len(data) > 40<<10 {
		return out, api.ErrInvalid
	}
	quoted, err := json.Marshal(string(data))
	if err != nil {
		return out, api.ErrInvalid
	}
	got, err := vm.Run(ctx, travelSolver+"(JSON.parse("+string(quoted)+"))", nil)
	if err != nil {
		if ctx.Err() != nil {
			return out, ctx.Err()
		}
		return out, fmt.Errorf("%w: itinerary violates budget, required stops, opening hours or transit constraints", api.ErrInvalid)
	}
	if json.Unmarshal(got.Value, &out) != nil || out.Stops < 1 {
		return out, api.ErrInvalid
	}
	return out, nil
}

func (s *runStep) verifySpecialistComputation(ctx context.Context, raw string) (string, error) {
	agent := s.session.AgentID
	if agent != travelSpecialist && agent != analystSpecialist {
		return raw, nil
	}
	var reply map[string]json.RawMessage
	if len(raw) > 256<<10 || json.Unmarshal([]byte(raw), &reply) != nil || reply == nil {
		return "", api.ErrInvalid
	}
	// The host only admits a failure without evidence when it makes no
	// substantive claim. Give the caller a fixed failure response.
	if bytes.Equal(bytes.TrimSpace(reply["status"]), []byte(`"FAILED"`)) {
		var confidence *float64
		if json.Unmarshal(reply["confidence"], &confidence) != nil || confidence == nil || *confidence != 0 {
			return "", api.ErrInvalid
		}
		return `{"status":"FAILED","confidence":0,"executive_summary":"The specialist could not verify the requested computation.","citations":[]}`, nil
	}
	if err := s.h.checkAgentRevision(ctx, s.session, s.profile); err != nil {
		return "", err
	}
	if err := s.h.cfg.Durable.CheckRunLease(ctx, s.run); err != nil {
		return "", err
	}
	var work specialistWork
	if json.Unmarshal([]byte(s.in.Text), &work) != nil || len(work.Constraints) == 0 {
		return "", api.ErrInvalid
	}
	var summary string
	var detail []byte
	var err error
	if agent == travelSpecialist {
		if !s.profile.CodeModeEnabled || !s.profile.grants("run_tool_script") || s.h.cfg.CodeMode == nil {
			return "", api.ErrForbidden
		}
		if err = chargeTool(ctx, api.ToolIdempotencyKey(s.run.ID, s.c.ModelStep, "catalog.itinerary.verify")); err != nil {
			return "", err
		}
		active, span := telemetry.Start(ctx, "execute_tool", telemetry.Operation("execute_tool"), telemetry.Tool("run_tool_script"))
		var r itineraryReceipt
		r, err = solveItinerary(active, s.h.cfg.CodeMode, work.Constraints, reply["itinerary"])
		telemetry.End(span, err)
		if err != nil {
			return "", err
		}
		summary = fmt.Sprintf("Verified %d stops and %d hotel nights. Total %d cents, with %d cents remaining and %d minutes of transit.", r.Stops, r.HotelNights, r.TotalCents, r.RemainingCents, r.TransitMinutes)
		detail, err = json.Marshal(struct {
			Plan        json.RawMessage  `json:"itinerary"`
			Calculation itineraryReceipt `json:"calculation"`
			Notes       json.RawMessage  `json:"notes,omitempty"`
		}{reply["itinerary"], r, reply["detail"]})
		delete(reply, "itinerary")
	} else {
		r := s.c.Analysis
		_, digest := s.profile.SkillBundle(analyticSkill)
		if r == nil || len(work.Artifacts) != 1 || r.Dataset != work.Artifacts[0] || !s.profile.grants("read_artifact") || digest == "" || r.Bundle != digest {
			return "", fmt.Errorf("%w: verified analysis receipt required", api.ErrForbidden)
		}
		summary = fmt.Sprintf("Analyzed %d numeric values (%d null, %d outliers). Sum %s, mean %s, minimum %s, maximum %s.", r.Count, r.NullCount, r.OutlierCount, r.Sum, r.Mean, r.Min, r.Max)
		detail, err = json.Marshal(r)
	}
	if err != nil {
		return "", err
	}
	reply["executive_summary"], _ = json.Marshal(summary)
	reply["detail"], _ = json.Marshal(string(detail))
	out, err := json.Marshal(reply)
	return string(out), err
}
