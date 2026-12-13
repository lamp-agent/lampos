package gateway

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/canvas"
	"github.com/lamp-agent/lampos/app"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/identity"
)

// Exercise the shipped provider/profile through passwordless login, BFF,
// Gateway and a real scheduler. No fixture implements any of the tools.
func TestLoopbackDemoPublicBFF(t *testing.T) {
	file, err := os.Open("../deploy/configs/lamp.loopback.yaml")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	cfg, err := Load(file, func(string) string { return "" })
	if err != nil {
		t.Fatal(err)
	}
	cfg.MediaDir = t.TempDir()
	cfg.authorities, err = identity.NewDevelopmentAuthorities()
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("LAMP_CALL_SIGNING_KEY", strings.Repeat("l", 32))
	s, err := newService(t.Context(), cfg, Roles{Gateway: true, Harness: true, Realtime: true}, slog.New(slog.NewTextHandler(io.Discard, nil)), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer s.close()
	edge := httptest.NewServer(s.handler(func() bool { return true }))
	defer edge.Close()
	server, err := app.Open(t.Context(), app.Config{GatewayURL: edge.URL, ViewDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	bff := httptest.NewServer(server)
	defer bff.Close()

	login := func(handle string) splitAgentClient {
		t.Helper()
		c := splitAgentClient{t, bff.URL + "/bff/v1", ""}
		var pair tokenPair
		c.request("POST", "/auth/passwordless", "", map[string]string{"handle": handle}, &pair, 200)
		if pair.Access == "" {
			t.Fatal("missing login")
		}
		c.token = pair.Access
		return c
	}
	owner, other := login("launch-owner"), login("launch-other")
	var me struct {
		Primary  sessionInfo `json:"primary_session"`
		Loopback bool        `json:"loopback_chat"`
	}
	owner.request("GET", "/me", "", nil, &me, 200)
	if !me.Loopback || me.Primary.ID == "" {
		t.Fatal("missing primary or fixture flag")
	}
	var blueprint struct {
		Version struct {
			Tools struct {
				Allowed []string `json:"allowed_tools"`
			} `json:"tool_policy"`
		} `json:"version"`
	}
	owner.request("GET", "/agents/dot-default", "", nil, &blueprint, 200)
	for _, name := range []string{"plan_write", "plan_update", "canvas_create"} {
		if !slices.Contains(blueprint.Version.Tools.Allowed, name) {
			t.Fatalf("blueprint missing %s", name)
		}
	}
	room := "/sessions/" + me.Primary.ID
	wait := func(path string, status store.RunStatus) store.Run {
		t.Helper()
		until := time.Now().Add(12 * time.Second)
		for {
			var r store.Run
			owner.request("GET", path, "", nil, &r, 200)
			if r.Status == status {
				return r
			}
			if (r.Status != store.RunRunning && r.Status != store.RunQueued) || time.Now().After(until) {
				t.Fatalf("wanted %s, got %s (%s)", status, r.Status, r.LastError)
			}
			time.Sleep(15 * time.Millisecond)
		}
	}
	submit := func(key string, input map[string]any) string {
		t.Helper()
		var receipt agentRunReceipt
		owner.request("POST", room+"/messages", key, input, &receipt, 202)
		if receipt.Run == "" || receipt.Session != me.Primary.ID {
			t.Fatal("run admitted outside the primary")
		}
		return "/runs/" + receipt.Run
	}
	command := map[string]any{"text": "/demo launch"}
	path := submit("launch-1", command)
	parked := wait(path, store.RunWaitingUserInput)
	if parked.Interaction == nil || parked.Interaction.Kind != store.InteractionAsk || len(parked.Interaction.Options) != 2 {
		t.Fatal("missing audience selection")
	}
	if submit("launch-1", command) != path {
		t.Fatal("duplicate submission changed run")
	}
	reply := store.InteractionDecision{InteractionID: parked.Interaction.InteractionID, CallID: parked.Interaction.CallID, Selected: []string{"team"}}
	other.request("POST", path+"/respond", "", reply, nil, 403, 404)
	owner.request("POST", path+"/respond", "", reply, nil, 200)
	wait(path, store.RunCompleted)
	// The BFF renders assistant content through its stream. Canonical history
	// uses the authenticated Agent API, with its own event cursor.
	neutral := splitAgentClient{t, edge.URL + agentAPIPrefix, owner.token}
	history := func() []eventInfo {
		t.Helper()
		var events []eventInfo
		neutral.request("GET", room+"/events", "", nil, &events, 200)
		return events
	}
	events := history()
	if len(events) == 0 {
		t.Fatal("missing canonical events")
	}
	last := events[len(events)-1]
	tag := regexp.MustCompile(`<lamp-canvas id="([a-f0-9-]+)" revision="1" />`)
	match := tag.FindStringSubmatch(last.Text)
	if last.Role != api.Assistant || match == nil {
		t.Fatalf("missing confirmed canvas tag in %d events", len(events))
	}
	verifyDemoStream(t, owner, room, parked.ID, match[1])
	docPath := "/canvases/" + match[1] + "?session_id=" + me.Primary.ID
	other.request("GET", docPath, "", nil, nil, 403, 404)
	var doc canvas.Document
	owner.request("GET", docPath, "", nil, &doc, 200)
	if doc.CurrentRevision != 1 || !strings.Contains(doc.Content, "# Orbit team pilot") {
		t.Fatal("selection did not create the requested draft")
	}
	owner.request("PUT", docPath, "launch-owner-edit", map[string]any{"expected_revision": 1, "content": "Updated by the owner."}, &doc, 200)
	if doc.CurrentRevision != 2 || doc.Content != "Updated by the owner." {
		t.Fatal("draft was not editable")
	}
	// Repeated demos use identical scripted call names. The interaction IDs,
	// authenticated run and canvas receipts must remain independent.
	again := submit("launch-2", command)
	next := wait(again, store.RunWaitingUserInput)
	if next.Interaction == nil || next.Interaction.InteractionID == reply.InteractionID {
		t.Fatal("reused an earlier question")
	}
	owner.request("POST", again+"/respond", "", reply, nil, 400, 404, 409)
	decision := store.InteractionDecision{InteractionID: next.Interaction.InteractionID, CallID: next.Interaction.CallID, Selected: []string{"community"}}
	owner.request("POST", again+"/respond", "", decision, nil, 200)
	wait(again, store.RunCompleted)
	events = history()
	second := tag.FindStringSubmatch(events[len(events)-1].Text)
	if second == nil || second[1] == match[1] {
		t.Fatal("reused a canvas from another run")
	}
	owner.request("GET", "/canvases/"+second[1]+"?session_id="+me.Primary.ID, "", nil, &doc, 200)
	if doc.CurrentRevision != 1 || !strings.Contains(doc.Content, "# Meet Orbit") {
		t.Fatal("second choice did not reach canvas")
	}
	for key, input := range map[string]map[string]any{
		"no-grant": {"text": "/demo launch", "overrides": map[string]any{"tool_names": []string{}}},
		"normal":   {"text": "Please explain /demo launch"},
	} {
		wait(submit(key, input), store.RunCompleted)
		events = history()
		if last := events[len(events)-1]; last.Role != api.Assistant || last.Text != input["text"] {
			t.Fatalf("echo changed for %s", key)
		}
	}
}

func verifyDemoStream(t *testing.T, owner splitAgentClient, room, run, id string) {
	t.Helper()
	ctx, stop := context.WithTimeout(t.Context(), 10*time.Second)
	defer stop()
	req, err := http.NewRequestWithContext(ctx, "GET", owner.base+room+"/stream", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+owner.token)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatal(resp.Status)
	}
	var revisions []int
	var ready, completed, asked bool
	scanner := bufio.NewScanner(resp.Body)
	for !(ready && completed) && scanner.Scan() {
		line, ok := strings.CutPrefix(scanner.Text(), "data: ")
		if !ok {
			continue
		}
		var ev app.UIEvent
		if err := json.Unmarshal([]byte(line), &ev); err != nil {
			t.Fatal(err)
		}
		if ev.Run != run {
			continue
		}
		switch ev.Type {
		case "ui.interaction.ask_user":
			asked = true
		case "ui.plan.updated":
			var p struct {
				Revision int
				Items    []struct{ Status string }
			}
			if json.Unmarshal(ev.Data, &p) != nil || len(p.Items) != 2 || p.Revision == 2 && (p.Items[0].Status != "completed" || p.Items[1].Status != "completed") {
				t.Fatal("incomplete plan update")
			}
			revisions = append(revisions, p.Revision)
		case "ui.slot.ready":
			ready = strings.Contains(string(ev.Data), id) && strings.Contains(string(ev.Data), `"component_type":"canvas"`)
		case "ui.run.completed":
			completed = true
		}
	}
	if !ready || !completed || !asked || !slices.Equal(revisions, []int{1, 2}) || scanner.Err() != nil {
		t.Fatalf("demo stream ready=%v completed=%v asked=%v revisions=%v err=%v", ready, completed, asked, revisions, scanner.Err())
	}
}
