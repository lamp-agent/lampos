package gateway

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/providers"
)

func TestHybridGroundingToolArguments(t *testing.T) {
	for _, tc := range []struct {
		name, args string
	}{
		{"click", `{"selector":"#save"}`},
		{"click", `{"ref":"@e12"}`},
		{"type", `{"x":0,"y":20.5,"text":"hi"}`},
		{"select", `{"selector":"aria=Quarter","value":"Q1"}`},
		{"press", `{"ref":"@e2","key":"Enter"}`},
		{"scroll", `{"ref":"@e2","delta_y":350}`},
		{"hover", `{"x":100,"y":0}`},
		{"screenshot", `{"annotate_som":true}`},
	} {
		if req, err := desktopToolRequest("computer_browser_"+tc.name, tc.args); err != nil || req.Action != tc.name {
			t.Errorf("%s %s = %+v, %v", tc.name, tc.args, req, err)
		}
	}
	for _, tc := range []struct {
		name, args string
	}{
		{"click", `{"x":2}`},
		{"click", `{"x":1,"y":2,"selector":"#save"}`},
		{"click", `{"ref":"@e0"}`},
		{"click", `{"ref":"@e2","delta_y":1}`},
		{"click", `{"selector":"#save","ref":"@e1"}`},
		{"scroll", `{"ref":"@e2","delta_y":10001}`},
		{"scroll", `{"ref":"@e2","delta_y":0}`},
		{"hover", `{"x":-1,"y":2}`},
		{"extract", `{"ref":"@e1"}`},
	} {
		if _, err := desktopToolRequest("computer_browser_"+tc.name, tc.args); err == nil {
			t.Errorf("accepted %s %s", tc.name, tc.args)
		}
	}
}

func TestDesktopGUIJobReattachesWithoutRepeatingInput(t *testing.T) {
	adapter, driver, _ := handsFixture(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	owner := api.Scope{TenantID: "tenant", UserID: "user"}
	const session, operation = "session", "desktop-click"
	ctx = defaultHandsSession(ctx, owner, session)
	ops := operationalTools{hands: adapter}
	call := providers.ToolCall{Name: "computer_desktop_action", Arguments: `{"action":"click","x":20,"y":3}`}
	job, err := ops.StartToolJob(ctx, owner, session, operation, call)
	if err != nil {
		t.Fatal(err)
	}
	again, err := ops.StartToolJob(ctx, owner, session, operation, call)
	if err != nil || again.ID != job.ID {
		t.Fatalf("reattach = %+v, %v", again, err)
	}
	for again.Status == hands.JobRunning {
		again, err = ops.PollToolJob(ctx, owner, session, job.ID, call)
		if err != nil {
			t.Fatal(err)
		}
		if again.Status == hands.JobRunning {
			time.Sleep(time.Millisecond)
		}
	}
	out, err := hands.DesktopJobOutput(again)
	if err != nil || string(out) != `{"ok":true}` {
		t.Fatalf("desktop result = %s, %v", out, err)
	}
	call.Arguments = `{"action":"click","x":21,"y":3}`
	if _, err = ops.StartToolJob(ctx, owner, session, operation, call); !errors.Is(err, api.ErrConflict) {
		t.Fatalf("changed coordinates reattached: %v", err)
	}
	driver.mu.Lock()
	defer driver.mu.Unlock()
	if len(driver.operations) != 1 || driver.operations[0].DesktopAction == nil {
		t.Fatalf("desktop input dispatched incorrectly: %+v", driver.operations)
	}
}

func TestDesktopGUIToolArgumentsAndRunScopes(t *testing.T) {
	const snapshot, action = "computer_desktop_snapshot", "computer_desktop_action"
	read, err := desktopToolRequest(snapshot, `{"width":800,"include_accessibility":true,"annotate_som":true}`)
	if err != nil || read.DesktopSnapshot == nil || read.DesktopSnapshot.Width != 800 {
		t.Fatalf("snapshot = %+v, %v", read, err)
	}
	click, err := desktopToolRequest(action, `{"action":"click","x":0,"y":0}`)
	if err != nil || click.DesktopAction == nil || click.DesktopAction.X == nil || *click.DesktopAction.X != 0 {
		t.Fatalf("click = %+v, %v", click, err)
	}
	for _, args := range []string{
		`{"action":"click","x":1}`, `{"action":"drag","x":0,"y":0,"to_x":12}`,
		`{"action":"hotkey","keys":["ctrl","alt","not_a_key"]}`, `{"action":"wait","duration_ms":3001}`,
		`{"action":"type","text":"hi","session_id":"other"}`,
	} {
		if _, err := desktopToolRequest(action, args); err == nil {
			t.Errorf("accepted %s", args)
		}
	}
	p := engine.HarnessProfile{SandboxPolicy: api.AgentSandboxPersonal, ComputerAccess: true, ToolNames: []string{snapshot}}
	scopes := runScopes(p)
	if !slices.Equal(scopes, []string{hands.DesktopGUIScope, "tool:" + snapshot}) {
		t.Fatalf("snapshot scope = %v", scopes)
	}
	p.ToolNames = append(p.ToolNames, action)
	if !slices.Contains(runScopes(p), "tool:"+action) {
		t.Fatal("action scope missing")
	}
	p.ComputerAccess = false
	if got := runScopes(p); len(got) != 0 {
		t.Fatalf("disabled computer access granted %v", got)
	}
	p.ComputerAccess, p.SandboxPolicy = true, api.AgentSandboxHybridEdge
	if got := runScopes(p); len(got) != 0 {
		t.Fatalf("hybrid workspace received full desktop scope: %v", got)
	}
}
