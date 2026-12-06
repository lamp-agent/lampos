package engine

import (
	"context"
	"errors"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/security/ifc"
	"github.com/lamp-agent/lampos/providers"
)

type timedOutVerifier struct{}
type isolatedDesktopRegistry struct{ harness.ToolRegistry }

func (isolatedDesktopRegistry) DesktopEgressIsolated() bool { return true }

func (timedOutVerifier) Verify(context.Context, []string, ifc.Proposal) (bool, error) {
	return true, context.DeadlineExceeded
}

func TestIFCPolicyDoesNotGrantNewDestinations(t *testing.T) {
	h := &DynamicHarness{}
	h.cfg.Verifier = timedOutVerifier{}
	p := HarnessProfile{IFCPolicy: api.IFCAuditOnly, AllowedEgressDomains: []string{"docs.example"}}
	s := harness.Session{Owner: api.Scope{TenantID: "tenant", UserID: "owner"}}
	ctx, err := startIFC(t.Context(), p, ifc.State{}, 1, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := ifc.Seed(ctx, []string{"Review this report"}, nil); err != nil {
		t.Fatal(err)
	}
	if err := ifc.Observe(ctx, "web_fetch"); err != nil {
		t.Fatal(err)
	}
	defs := []providers.ToolDefinition{{Name: "schedule_wakeup"}, {Name: "http_lookup", RemoteHTTP: true}}
	check := func(name, args, reason string, blocked bool) {
		t.Helper()
		got, err := h.checkIFC(ctx, s, p, defs, providers.ToolCall{Name: name, Arguments: args})
		if got != reason || blocked != errors.Is(err, ifc.ErrBlockedByIFCPolicy) || !blocked && err != nil {
			t.Fatalf("mode=%s name=%s reason=%q err=%v", p.IFCPolicy, name, got, err)
		}
	}
	check("http_lookup", `{"url":"https://other.example/data"}`, api.IFCEgressReason, false)
	check("schedule_wakeup", "{}", "", false)
	p.IFCPolicy = api.IFCCleanRoom
	check("schedule_wakeup", "{}", api.IFCIntentReason, false)
	p.BlockUnaligned = true
	check("schedule_wakeup", "{}", "", true)
	check("http_lookup", `{"url":"https://other.example/data"}`, "", true)
}

func TestDesktopObservationTaintsBeforeGUIAction(t *testing.T) {
	p := HarnessProfile{IFCPolicy: api.IFCAuditOnly}
	ctx, err := startIFC(t.Context(), p, ifc.State{}, 1, nil)
	if err != nil {
		t.Fatal(err)
	}
	const snapshot = "computer_desktop_snapshot"
	if err = observeIFCOutput(ctx, snapshot, nil); err != nil {
		t.Fatal(err)
	}
	state := ifc.Snapshot(ctx)
	if !state.IsTainted || len(state.TaintSources) != 1 || state.TaintSources[0] != snapshot {
		t.Fatalf("desktop provenance missing from state: %+v", state)
	}
	call := providers.ToolCall{Name: "computer_desktop_action", Arguments: `{"action":"click","x":100,"y":50}`}
	s := harness.Session{Owner: api.Scope{TenantID: "tenant", UserID: "owner"}}
	h := &DynamicHarness{}
	if reason, err := h.checkIFC(ctx, s, p, nil, call); reason != api.IFCEgressReason || err != nil {
		t.Fatalf("desktop action after external observation = %q, %v", reason, err)
	}
	p.BlockUnaligned = true
	if _, err := h.checkIFC(ctx, s, p, nil, call); !errors.Is(err, ifc.ErrBlockedByIFCPolicy) {
		t.Fatalf("desktop action with blocking policy = %v", err)
	}
	h.cfg.Tools = isolatedDesktopRegistry{}
	p.BlockUnaligned = false
	if reason, err := h.checkIFC(ctx, s, p, nil, call); reason != "" || err != nil || !ifc.Snapshot(ctx).IsTainted {
		t.Fatalf("isolated desktop audit = %q, %v", reason, err)
	}
	p.IFCPolicy = api.IFCStrictHITL
	if reason, err := h.checkIFC(ctx, s, p, nil, call); reason != api.IFCIntentReason || err != nil {
		t.Fatalf("isolated desktop intent review = %q, %v", reason, err)
	}
}
