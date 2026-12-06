package gateway

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	host "github.com/lamp-agent/lampos/computer/hands"
	"github.com/lamp-agent/lampos/harness/artifacts"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/providers"
)

type screenshotModel struct {
	providers.Loopback
	tool string
}

func TestLegacySSEBudgetFailurePrecedesOriginAndHeaders(t *testing.T) {
	h := testAPI(t, Roles{Gateway: true, Harness: true})
	const token = "alice-secret"
	boot := requestAPI(t, h, "POST", "/v1/me/bootstrap", token, "", "", http.StatusOK)
	var session struct {
		Primary sessionInfo `json:"primary_session"`
	}
	if err := json.Unmarshal(boot.Body.Bytes(), &session); err != nil || session.Primary.ID == "" {
		t.Fatal(boot.Body, err)
	}
	response := requestAPI(t, h, "POST", "/v1/me/dot/messages", token, `{"text":"over budget","overrides":{"max_context_tokens":1}}`, "text/event-stream", http.StatusUnprocessableEntity)
	if response.Header().Get("Content-Type") != "application/json" || !strings.Contains(response.Body.String(), `"code":"run_limit"`) {
		t.Fatal(response.Header(), response.Body)
	}
	history := requestAPI(t, h, "GET", "/v1/sessions/"+session.Primary.ID+"/history", token, "", "", http.StatusOK)
	var events []eventInfo
	if err := json.Unmarshal(history.Body.Bytes(), &events); err != nil || len(events) != 0 {
		t.Fatal(history.Body, err)
	}
}

func (m screenshotModel) Stream(_ context.Context, req providers.ChatRequest, emit func(providers.ChatDelta) error) error {
	last := req.Messages[len(req.Messages)-1]
	if last.StartsUserTurn() {
		return emit(providers.ChatDelta{ToolCalls: []providers.ToolCall{{ID: "frame", Name: m.tool, Arguments: "{}"}}, FinishReason: "tool_calls"})
	}
	tool := req.Messages[len(req.Messages)-2]
	if tool.Role != api.Tool || tool.ToolCallID != "frame" || len(tool.Parts) != 1 ||
		!strings.Contains(tool.Parts[0].Text, "image/png") || strings.Contains(tool.Parts[0].Text, "iVBOR") ||
		last.Role != api.User || last.TrustLevel != api.UntrustedExternal || len(last.Parts) != 2 ||
		!strings.HasPrefix(last.Parts[1].ImageURL, "data:image/png;base64,iVBOR") {
		return errors.New("expected signed desktop screenshot")
	}
	return emit(providers.ChatDelta{Text: "Screen checked.", FinishReason: "stop"})
}

func TestLegacyTurnStreamsThroughSignedRuntimeAndHands(t *testing.T) {
	for _, test := range []struct{ tool, action string }{
		{"computer_browser_screenshot", "screenshot"},
		{"computer_desktop_snapshot", "desktop_snapshot"},
	} {
		t.Run(test.tool, func(t *testing.T) {
			checkLegacyTurnStreamsThroughSignedRuntimeAndHands(t, test.tool, test.action)
		})
	}
}

func checkLegacyTurnStreamsThroughSignedRuntimeAndHands(t *testing.T, tool, action string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	keys, err := identity.NewDevelopmentAuthorities()
	if err != nil {
		t.Fatal(err)
	}
	db := store.NewMemory()
	runtime := &service{roles: Roles{Harness: true}, repo: db, runs: db, agents: db.AgentRegistry(), workbenchHistory: db, runtimeAuthority: keys[identity.Runtime]}
	mux := http.NewServeMux()
	runtime.mountBrain(mux)
	backend := httptest.NewServer(mux)
	defer backend.Close()
	check, err := host.NewLeaseChecker(backend.URL, keys[identity.Computerd])
	if err != nil {
		t.Fatal(err)
	}
	driver := &handsDriver{}
	controller, err := host.New(ctx, host.Config{HostID: "signed-worker", Workers: 1}, driver)
	if err != nil {
		t.Fatal(err)
	}
	defer controller.Close()
	handler, err := controller.SignedHandler(keys[identity.Computerd], check)
	if err != nil {
		t.Fatal(err)
	}
	computer := httptest.NewServer(handler)
	defer computer.Close()
	adapter, err := newHands(HandsConfig{URL: computer.URL}, func(string) string { return "" }, computer.Client(), true)
	if err != nil {
		t.Fatal(err)
	}
	adapter.enableIdentity(nil, keys[identity.Runtime])
	p := engine.DefaultPrimaryProfile()
	p.ComputerAccess = true
	p.ToolNames = []string{tool}
	cfg := engine.Config{Store: db, Durable: db, Agents: runtime.agents, RuntimeID: "legacy-runtime", Primary: p, Tools: operationalTools{hands: adapter}, Artifacts: artifacts.NewMemoryWithSessions(db),
		Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) {
			return screenshotModel{tool: tool}, nil
		},
	}
	runtime.configureRunIdentity(&cfg)
	runtime.kernel, err = engine.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer runtime.kernel.Close()

	brain, err := newBrainClient(backend.URL, "", keys[identity.Gateway])
	if err != nil {
		t.Fatal(err)
	}
	defer brain.client.CloseIdleConnections()
	owner := api.Scope{TenantID: "rack", UserID: "owner"}
	desktop := openComputerFixtureSession(t, runtime, owner, p.ToolNames)
	edge := &service{roles: Roles{Gateway: true}, brain: brain, access: &access{keys: []credentials{{owner: owner, digest: sha256.Sum256([]byte("user"))}}}}
	front := httptest.NewServer(edge.handler(func() bool { return true }))
	defer front.Close()
	req, err := http.NewRequestWithContext(ctx, "POST", front.URL+"/v1/sessions/"+desktop.ID+"/turns", strings.NewReader(`{"text":"Inspect my screen."}`))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer user")
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "text/event-stream")
	resp, err := front.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil || resp.StatusCode != 200 || resp.Header.Get("Content-Type") != "text/event-stream" {
		t.Fatalf("response %d: %s, %v", resp.StatusCode, data, err)
	}
	var types []string
	var session string
	for _, frame := range strings.Split(strings.TrimSuffix(string(data), "\n\n"), "\n\n") {
		lines := strings.Split(frame, "\n")
		if len(lines) != 2 || !strings.HasPrefix(lines[0], "event: ") || !strings.HasPrefix(lines[1], "data: ") {
			t.Fatalf("incorrect legacy frame: %q", frame)
		}
		var event engine.RuntimeEvent
		if err := json.Unmarshal([]byte(strings.TrimPrefix(lines[1], "data: ")), &event); err != nil || event.Type != strings.TrimPrefix(lines[0], "event: ") || event.SessionID == "" {
			t.Fatal(frame, err)
		}
		if session != "" && session != event.SessionID {
			t.Fatal("mixed session events")
		}
		session = event.SessionID
		types = append(types, event.Type)
		if event.Type == "text.delta" && event.Text != "Screen checked." {
			t.Fatal(event)
		}
	}
	if !slices.Equal(types, []string{"turn.started", "tool.call", "tool.result", "text.delta", "turn.completed"}) {
		t.Fatal(types)
	}
	runs, err := db.ListRuns(ctx, owner, session, 4)
	if err != nil || len(runs) != 1 || runs[0].Status != store.RunCompleted || runs[0].LeaseEpoch != 1 {
		t.Fatal(runs, err)
	}
	if err := check(ctx, owner, identity.Actor{RunID: runs[0].ID, SessionID: session, LeaseEpoch: runs[0].LeaseEpoch, AgentID: desktop.AgentID, AgentVersion: desktop.AgentVersion}); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("completed lease is still accepted", err)
	}
	driver.mu.Lock()
	defer driver.mu.Unlock()
	if len(driver.operations) != 1 || driver.operations[0].Action != action {
		t.Fatalf("unexpected computer operations %+v", driver.operations)
	}
}
