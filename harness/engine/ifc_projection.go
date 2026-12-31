package engine

import (
	"context"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/security/ifc"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

// The role controls provider rendering. Trust controls provenance only. The
// verifier obtains its owner inputs separately from the authenticated turn.
func classifyMessage(m *providers.Message) {
	switch {
	case m.UntrustedSource != "":
		m.TrustLevel = api.UntrustedExternal
	case m.TrustLevel != "":
		return
	case m.Role == api.User:
		m.TrustLevel = api.TrustedOwner
	default:
		m.TrustLevel = api.TrustedSystem
	}
}

func turnSource(ctx context.Context, req TurnRequest) string {
	if harness.UntrustedInterop(ctx) {
		return harness.InteropSource
	}
	if req.untrustedDelegation {
		return "delegated_task"
	}
	return ""
}

func seedTurnOwner(ctx context.Context, session harness.Session, req TurnRequest) error {
	if harness.UntrustedInterop(ctx) {
		return ifc.Observe(ctx, harness.InteropSource)
	}
	if req.delegated || req.Owner != session.Owner || req.SessionID != session.ID || session.AppID != "" {
		return nil
	}
	return ifc.Seed(ctx, []string{req.Text}, nil)
}

func (s *runStep) delegatedInput() bool {
	return s.in.Delegated || s.in.SwarmParentRun != "" || s.in.ExternalOrigin != nil
}

func (s *runStep) inputSource() string {
	if s.in.UntrustedInterop {
		return harness.InteropSource
	}
	// Approval authorizes a run. Keep the model-written prompt and any
	// quoted external input out of owner-authored evidence.
	if s.in.InboxApproval != nil {
		return "pulse_proposal"
	}
	if s.in.CallHandoff != nil {
		return "call_handoff"
	}
	if s.delegatedInput() {
		if s.run.TaintState.IsTainted {
			return "delegated_task"
		}
		return ""
	}
	return (harness.SessionEvent{Role: api.User, Participant: s.in.Participant, BotHopCount: s.in.BotHopCount}).DataSource(s.session)
}

func (s *runStep) seedOwner(ctx context.Context) error {
	if s.run.Origin != store.OriginUserTurn || s.delegatedInput() || s.inputSource() != "" {
		return nil
	}
	return ifc.Seed(ctx, []string{s.in.Text}, nil)
}

// The pinned window is reconstructed on every durable step. Re-read only
// steers applied after this run's origin, never historical owner messages or
// transcripts committed concurrently to the same session.
func (s *runStep) seedSteers(ctx context.Context, events []harness.SessionEvent) error {
	if s.c.OriginSeq == 0 || s.run.Origin != store.OriginUserTurn {
		return nil
	}
	var prompts []string
	for _, e := range events {
		if e.Seq > s.c.OriginSeq && e.Role == api.User && e.Subtype == "STEER" &&
			e.Owner == s.run.Owner && e.SessionID == s.run.SessionID && e.SourceSessionID == "" && e.DataSource(s.session) == "" {
			prompts = append(prompts, e.Text)
		}
	}
	if len(prompts) == 0 {
		return nil
	}
	return ifc.Seed(ctx, prompts, nil)
}
