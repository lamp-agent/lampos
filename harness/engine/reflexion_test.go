package engine

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

func TestDurableReflexion(t *testing.T) {
	for _, tc := range []struct {
		name      string
		steer     bool
		edit      bool
		nested    bool
		untrusted bool
	}{
		{name: "steer", steer: true},
		{name: "edit", edit: true},
		{name: "nested edit", edit: true, nested: true},
		{name: "tainted after corrections", steer: true, edit: true, untrusted: true},
		{name: "no correction"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			db := store.NewMemory()
			reg := memoryEvidenceRegistry{boundaryTools(), tc.untrusted}
			calls := []providers.ToolCall{call("lookup", "lookup", `{"n":1,"format":"json"}`)}
			if tc.nested {
				calls = []providers.ToolCall{codeCall("outer", `return tools.lookup({n:1,format:"json"})`)}
			}
			h, s := newCodeTestHarness(t, db, &crashCodeStore{RunStore: db}, reg, nil, calls)
			h.cfg.Primary.MemoryPolicy = registry.AgentOnly
			h.interactive = true
			if tc.edit {
				h.cfg.ApprovalTools = []string{"lookup"}
			}
			if _, err := h.SubmitRun(ctx, s.Owner, s.ID, "subject", TurnInput{Text: "Run the lookup"}); err != nil {
				t.Fatal(err)
			}
			r := claimStepTest(t, db, "first")
			if tc.steer {
				var err error
				r, err = h.ExecuteRunStep(ctx, r)
				if err != nil || r.Status != store.RunRunning {
					t.Fatalf("start: %s %v", r.Status, err)
				}
				if _, err := db.AddSteer(ctx, s.Owner, s.ID, "correction", "Always show the count first. API_KEY=steer-secret"); err != nil {
					t.Fatal(err)
				}
			}
			r, err := untilCodeStops(t, h, r)
			if tc.edit {
				if err != nil || r.Status != store.RunWaitingApproval || r.Interaction == nil {
					t.Fatalf("approval: %s %v", r.Status, err)
				}
				d := interactiveDecision(r, store.ModifyAndApprove)
				d.ModifiedArgs = json.RawMessage(`{"n":42,"format":"json","password":"edit-secret"}`)
				if _, err := db.DecideInteraction(ctx, s.Owner, r.ID, d); err != nil {
					t.Fatal(err)
				}
				r, err = untilCodeStops(t, h, claimStepTest(t, db, "after-approval"))
			}
			if err != nil || r.Status != store.RunCompleted || r.TaintState.IsTainted != tc.untrusted {
				t.Fatalf("completion: %s tainted=%v %v", r.Status, r.TaintState.IsTainted, err)
			}
			events, err := db.History(ctx, s.Owner, s.ID, 0, 100)
			if err != nil || len(events) == 0 {
				t.Fatal("read canonical completion", err)
			}
			last := events[len(events)-1]
			var meta struct {
				Correction string `json:"lamp_procedural_correction"`
			}
			if last.Role != api.Assistant || last.Modality != api.Text || json.Unmarshal(last.Tool, &meta) != nil {
				t.Fatal("missing final assistant event")
			}
			if got, want := strings.Contains(meta.Correction, "Always show the count first"), tc.steer && !tc.untrusted; got != want {
				t.Errorf("steer evidence: got %v, want %v", got, want)
			}
			if got, want := strings.Contains(meta.Correction, "Approved edit to lookup: n=42"), tc.edit && !tc.untrusted; got != want {
				t.Errorf("edit evidence: got %v, want %v", got, want)
			}
			if tc.untrusted && meta.Correction != "" || strings.Contains(meta.Correction, "-secret") || strings.Contains(meta.Correction, "format=") {
				t.Fatal("ineligible content reached correction evidence")
			}
		})
	}
}

func TestReflexionRequiresBusinessSessionOwner(t *testing.T) {
	owner := api.Scope{TenantID: "app.reflexion", UserID: "owner"}
	step := runStep{
		run:     store.Run{Owner: owner, Origin: store.OriginUserTurn},
		c:       runCheckpoint{OriginSeq: 1},
		session: harness.Session{Owner: owner, AppID: "reflexion", Topology: "DIRECT"},
		profile: HarnessProfile{MemoryPolicy: registry.AgentOnly},
	}
	for _, tc := range []struct {
		actor api.Participant
		hops  int
		want  bool
	}{
		{api.Participant{ActorID: "owner", ActorType: "HUMAN", DisplayName: "Owner"}, 0, true},
		{api.Participant{ActorID: "peer", ActorType: "HUMAN", DisplayName: "Owner"}, 0, false},
		{api.Participant{ActorID: "owner", ActorType: "AGENT", DisplayName: "Owner"}, 0, false},
		{api.Participant{ActorID: "owner", ActorType: "HUMAN", DisplayName: "Owner"}, 1, false},
	} {
		step.in.Participant, step.in.BotHopCount = &tc.actor, tc.hops
		if got := step.reflexionAllowed(t.Context()); got != tc.want {
			t.Errorf("actor %s/%s at hop %d: allowed=%v, want %v", tc.actor.ActorType, tc.actor.ActorID, tc.hops, got, tc.want)
		}
	}
}
