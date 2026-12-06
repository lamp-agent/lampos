package osworld_test

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"testing"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/benchmarks/adapters/osworld"
	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/eval/graders"
)

type desktopCandidateFunc func(context.Context, eval.EpisodeRequest, string, []string, eval.PrepareDesktop) (eval.EpisodeResult, error)

func (f desktopCandidateFunc) RunDesktop(ctx context.Context, q eval.EpisodeRequest, text string, dirs []string, prepare eval.PrepareDesktop) (eval.EpisodeResult, error) {
	return f(ctx, q, text, dirs, prepare)
}

type desktopBindingProbe struct {
	osworld.Client
	expected eval.DesktopBinding
	calls    []string
	setupErr error
}

func (p *desktopBindingProbe) recorded(op string, o api.Scope, id string, revision int, session, run string) error {
	b := p.expected
	if o != b.Owner || id != b.AgentID || revision != b.AgentVersion || session != b.SessionID || run != b.RunID {
		return api.ErrForbidden
	}
	p.calls = append(p.calls, op)
	return nil
}
func (p *desktopBindingProbe) SetupEval(_ context.Context, o api.Scope, q wire.EvalSetupRequest) error {
	return errors.Join(p.recorded("setup", o, q.AgentID, q.AgentVersion, q.SessionID, q.RunID), p.setupErr)
}
func (p *desktopBindingProbe) EvalAction(_ context.Context, o api.Scope, q wire.EvalActionRequest) error {
	return p.recorded("action", o, q.AgentID, q.AgentVersion, q.SessionID, q.RunID)
}
func (p *desktopBindingProbe) CandidateProbe(_ context.Context, o api.Scope, q wire.ProbeRequest) (wire.ProbeResult, error) {
	return wire.ProbeResult{}, p.recorded("actor-read", o, q.AgentID, q.AgentVersion, q.SessionID, q.RunID)
}
func (p *desktopBindingProbe) Probe(_ context.Context, o api.Scope, q wire.ProbeRequest) (wire.ProbeResult, error) {
	return wire.ProbeResult{Exists: true}, p.recorded("grade", o, q.AgentID, q.AgentVersion, q.SessionID, q.RunID)
}
func (p *desktopBindingProbe) CloseEvalTarget(_ context.Context, o api.Scope, q wire.EvalCloseRequest) error {
	return p.recorded("close", o, q.AgentID, q.AgentVersion, q.SessionID, q.RunID)
}

func TestNamedDesktopBindsActionGradeAndCleanupToCanonicalEpisode(t *testing.T) {
	ctx := t.Context()
	target := eval.AgentTarget{AgentID: "desktop-agent", AgentVersion: 8}
	revoked := false
	b := eval.DesktopBinding{AgentTarget: target, Owner: api.Scope{TenantID: "trial", UserID: "user"}, DotID: "native-dot", RunID: "native-run", SessionID: "native-session", Tools: []string{"computer_exec", "computer_terminal"}, CheckCurrent: func(context.Context) error {
		if revoked {
			return api.ErrUnauthorizedForAgent
		}
		return nil
	}}
	client := &desktopBindingProbe{expected: b}
	q := eval.EpisodeRequest{AgentTarget: target, RunID: "matrix-not-a-trial", Input: json.RawMessage(`{"instruction":"workspace task","directories":["Desktop/original"]}`)}
	d := osworld.Driver{Client: client, BindCandidate: func(_ context.Context, got eval.DesktopBinding) error {
		if !slices.Equal(got.Tools, b.Tools) {
			t.Fatal("dropped native grants", got.Tools)
		}
		return client.recorded("bind", got.Owner, got.AgentID, got.AgentVersion, got.SessionID, got.RunID)
	}}
	d.Candidate = desktopCandidateFunc(func(ctx context.Context, q eval.EpisodeRequest, instruction string, dirs []string, prepare eval.PrepareDesktop) (eval.EpisodeResult, error) {
		r := eval.EpisodeResult{AgentTarget: q.AgentTarget, Owner: b.Owner, SessionID: b.SessionID, RunID: b.RunID, Output: json.RawMessage(`{"finished":true}`), Trace: eval.Trajectory{{Type: "native-trace"}}}
		if instruction != "workspace task" || !slices.Equal(dirs, []string{"Desktop/original"}) {
			t.Fatal("candidate received wrong task", instruction, dirs)
		}
		w, err := prepare(ctx, b)
		if err != nil {
			return r, err
		}
		if _, err := prepare(ctx, b); !errors.Is(err, api.ErrForbidden) {
			t.Fatal("duplicate workspace", err)
		}
		read := wire.ProbeRequest{AgentID: "forged", SessionID: "other", RunID: "wrong", Kind: "file_exists", Path: "answer"}
		if _, err := w.Read(ctx, read); err != nil {
			return r, err
		}
		action := wire.EvalActionRequest{AgentID: "forged", SessionID: "other", RunID: "wrong", Action: "write_file", Path: "answer", Text: "yes"}
		if err := w.Action(ctx, action); err != nil {
			return r, err
		}
		revoked = true
		if err := w.Action(ctx, action); !errors.Is(err, api.ErrUnauthorizedForAgent) {
			t.Error("revoked action", err)
		}
		if _, err := w.Read(ctx, read); !errors.Is(err, api.ErrUnauthorizedForAgent) {
			t.Error("revoked candidate read", err)
		}
		return r, nil
	})
	r, err := d.RunEpisode(ctx, q)
	if err != nil || len(r.Trace) != 1 || r.Trace[0].Type != "native-trace" {
		t.Fatal(r, err)
	}
	c := eval.Case{Expected: json.RawMessage(`{"probes":[{"kind":"file_exists","path":"answer","exists":true}]}`)}
	grade, err := (graders.SandboxStateGrader{Client: client}).GradeEpisode(ctx, c, r)
	if err != nil || !grade.Passed {
		t.Fatal(grade, err)
	}
	if r.Cleanup == nil {
		t.Fatal("cleanup missing")
	}
	if err = r.Cleanup(ctx); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(client.calls, []string{"bind", "setup", "actor-read", "action", "grade", "close"}) {
		t.Fatal(client.calls)
	}

	revoked = false
	client.calls = nil
	client.setupErr = errors.New("setup response lost")
	r, err = d.RunEpisode(ctx, q)
	if !errors.Is(err, client.setupErr) || r.Cleanup == nil {
		t.Fatal("uncertain workspace leaked", err)
	}
	if err = r.Cleanup(ctx); err != nil || !slices.Equal(client.calls, []string{"bind", "setup", "close"}) {
		t.Fatal(client.calls, err)
	}

	client.calls = nil
	client.setupErr = nil
	d.Candidate = desktopCandidateFunc(func(ctx context.Context, q eval.EpisodeRequest, _ string, _ []string, prepare eval.PrepareDesktop) (eval.EpisodeResult, error) {
		_, err := prepare(ctx, b)
		return eval.EpisodeResult{AgentTarget: q.AgentTarget, Owner: b.Owner, SessionID: b.SessionID, RunID: "foreign-run"}, err
	})
	r, err = d.RunEpisode(ctx, q)
	if !errors.Is(err, api.ErrForbidden) || r.Cleanup == nil {
		t.Fatal("allowed alternate grading target", err)
	}
	if err = r.Cleanup(ctx); err != nil || !slices.Equal(client.calls, []string{"bind", "setup", "close"}) {
		t.Fatal("original workspace cleanup", client.calls, err)
	}
}
