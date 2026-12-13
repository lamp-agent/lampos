package engine

import (
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/store"
)

func TestFeedbackRunOnlyForDirectPersonalAnswers(t *testing.T) {
	owner := api.Scope{TenantID: "tenant", UserID: "user"}
	base := runStep{
		session: harness.Session{ID: "s", DotID: "d", Owner: owner, AgentID: api.DefaultAgentID, Kind: harness.Primary},
		run:     store.Run{ID: "run", Origin: store.OriginUserTurn, Owner: owner, SessionID: "s", DotID: "d"},
		c:       runCheckpoint{OriginSeq: 3},
	}
	if base.feedbackRunID() != "run" {
		t.Fatal("missing primary feedback receipt")
	}
	task := base
	task.session.Kind = harness.Task
	task.session.ForkedFromSessionID = "parent"
	if task.feedbackRunID() != "run" {
		t.Fatal("new local answer in a fork lost attribution")
	}
	for label, change := range map[string]func(*runStep){
		"scheduled":           func(s *runStep) { s.run.Origin = store.OriginProactiveCron },
		"event":               func(s *runStep) { s.run.Origin = store.OriginProactiveEventBatch },
		"weave":               func(s *runStep) { s.run.Origin = store.OriginMemoryWeave },
		"missing origin":      func(s *runStep) { s.c.OriginSeq = 0 },
		"owner":               func(s *runStep) { s.run.Owner.TenantID = "other" },
		"session":             func(s *runStep) { s.run.SessionID = "elsewhere" },
		"dot":                 func(s *runStep) { s.run.DotID = "other" },
		"business":            func(s *runStep) { s.session.AppID = "business" },
		"app scope":           func(s *runStep) { s.session.Owner.TenantID = "app.shop"; s.run.Owner = s.session.Owner },
		"group":               func(s *runStep) { s.session.Topology = "GROUP" },
		"previous delegation": func(s *runStep) { s.session.ParentSessionID = "parent" },
		"delegated":           func(s *runStep) { s.in.Delegated = true },
		"swarm":               func(s *runStep) { s.in.SwarmParentRun = "parent" },
		"child":               func(s *runStep) { s.run.ParentRunID = "parent" },
		"interop":             func(s *runStep) { s.in.UntrustedInterop = true },
		"resumed interop":     func(s *runStep) { s.c.InteropRestricted = true },
		"bot":                 func(s *runStep) { s.in.BotHopCount = 1 },
		"participant":         func(s *runStep) { s.in.Participant = &api.Participant{ActorID: owner.UserID, ActorType: "HUMAN"} },
		"shadow":              func(s *runStep) { s.in.DrillBinding = "fixture" },
	} {
		step := base
		change(&step)
		if step.feedbackRunID() != "" {
			t.Errorf("%s produced a personal feedback link", label)
		}
	}
}
