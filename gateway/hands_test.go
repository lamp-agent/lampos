package gateway

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/browserflow"
	wire "github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/api/skillbundle"
	host "github.com/lamp-agent/lampos/computer/hands"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/skills"
	"github.com/lamp-agent/lampos/harness/skills/bundler"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

// The fake substitutes the container driver. The skill registry, transport,
// authenticated host, worker pool, personal desktop and leases are real.
type handsDriver struct {
	host.Driver
	mu         sync.Mutex
	runs       []host.Resource
	inputs     []wire.RunRequest
	desktop    []host.Resource
	operations []wire.DesktopRequest
	bundles    *skillbundle.Memory
}

func (d *handsDriver) Recover(context.Context, string) error {
	return nil
}
func (d *handsDriver) Warm(context.Context, host.Resource) error {
	return nil
}
func (d *handsDriver) Remove(context.Context, host.Resource) error {
	return nil
}
func (d *handsDriver) EnsureDesktop(context.Context, host.Resource) error {
	return nil
}
func (d *handsDriver) State(context.Context, host.Resource) (string, error) {
	return host.Running, nil
}
func (d *handsDriver) RunBundle(ctx context.Context, resource host.Resource, req wire.RunRequest, source host.BundleSource) (wire.Result, error) {
	r, err := source.OpenBundle(ctx, req.BundleDigest)
	if err != nil {
		return wire.Result{}, err
	}
	defer r.Close()
	if err := skillbundle.Read(ctx, req.BundleDigest, r, nil); err != nil {
		return wire.Result{}, err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	d.runs = append(d.runs, resource)
	d.inputs = append(d.inputs, req)
	return wire.Result{Stdout: `{"ran":true}`}, nil
}

func (d *handsDriver) Operate(_ context.Context, resource host.Resource, req wire.DesktopRequest) (wire.DesktopResult, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.desktop = append(d.desktop, resource)
	d.operations = append(d.operations, req)
	switch req.Action {
	case "navigate", "click", "type", "select", "press", "download", "extract":
		data, err := json.Marshal(map[string]string{"browser_action": req.Action})
		result := wire.DesktopResult{Data: data}
		if req.RunID != "" {
			action := req.Action
			if action == "type" {
				action = "fill"
			}
			trace := &browserflow.BrowserActionTrace{TraceID: browserflow.TraceID(req.RunID, req.SessionID, req.AgentID, req.AgentVersion, req.OperationID), RunID: req.RunID, SessionID: req.SessionID, OperationID: req.OperationID,
				Step: len(d.operations), TargetDomain: "example.org", Action: action, Success: true, Selector: browserflow.SelectorBundle{CSS: req.Selector}, URL: req.URL, PostCondition: browserflow.PostCondition{Status: 200}}
			if action == "press" {
				trace.Key = req.Text
			}
			if action == "select" || action == "fill" {
				trace.ValueHash = browserflow.HashValue(req.RunID, req.Text)
			}
			result.Trace = trace
		}
		return result, err
	case "screenshot":
		return wire.DesktopResult{Data: json.RawMessage(`{"mime_type":"image/png","data":"iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAIAAACQd1PeAAAADElEQVR4nGNwSOgHAAITATAtHdvvAAAAAElFTkSuQmCC"}`)}, nil
	case wire.DesktopSnapshotAction:
		return wire.DesktopResult{Data: json.RawMessage(`{"mime_type":"image/png","width":1,"height":1,"screen_width":1,"screen_height":1,"data":"iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAIAAACQd1PeAAAADElEQVR4nGNwSOgHAAITATAtHdvvAAAAAElFTkSuQmCC"}`)}, nil
	case wire.DesktopInputAction:
		return wire.DesktopResult{Data: json.RawMessage(`{"ok":true}`)}, nil
	case "exec", "install":
		return wire.DesktopResult{Result: &wire.Result{Stdout: "/home/lamp/workspace/fixture"}}, nil
	default:
		return wire.DesktopResult{}, api.ErrInvalid
	}
}

func (d *handsDriver) Stream(_ context.Context, _ host.Resource, _ bool) (io.ReadWriteCloser, error) {
	client, server := net.Pipe()
	go func() {
		defer server.Close()
		_, _ = io.Copy(server, server)
	}()
	return client, nil
}

func handsFixture(t *testing.T) (*handsAdapter, *handsDriver, string) {
	t.Helper()
	server, driver := handsFixtureHost(t, host.Config{HostID: "test-one", Workers: 1})
	client, err := newHands(HandsConfig{URL: server.URL}, func(string) string {
		return "test-hands-key"
	}, server.Client())
	if err != nil {
		t.Fatal(err)
	}
	return client, driver, server.URL
}

func handsFixtureHost(t *testing.T, cfg host.Config) (*httptest.Server, *handsDriver) {
	t.Helper()
	driver := &handsDriver{bundles: skillbundle.NewMemory()}
	if cfg.BundleSource == nil {
		cfg.BundleSource = driver.bundles
	}
	controller, err := host.New(context.Background(), cfg, driver)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(controller.Close)
	handler, err := controller.Handler("test-hands-key")
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	return server, driver
}

func TestRemoteSkillRoutingFromRegistryToIsolatedDriver(t *testing.T) {
	h, driver, _ := handsFixture(t)
	manifest := func(name, sandbox string) map[string]string {
		return map[string]string{
			"SKILL.md":        "---\nname: " + name + "\ndescription: Test fixture\nsandbox: " + sandbox + "\n---\nRun the declared script.",
			"scripts/echo.py": "print('fixture')",
		}
	}
	registry, err := skills.NewMemoryWithStore(context.Background(), map[string]map[string]string{
		"head": manifest("head", "headless"), "desk": manifest("desk", "personal_computer"),
	}, h, driver.bundles)
	if err != nil {
		t.Fatal(err)
	}
	owner := api.Scope{TenantID: "a", UserID: "person"}
	canonical := harness.WithToolSession(t.Context(), harness.Session{AgentID: api.DefaultAgentID, AgentVersion: 1, ID: "session", Owner: owner, Kind: harness.Task, Title: "stored\x00title"})
	metadata := wire.DesktopRequest{SessionID: "forged", SessionKind: "PRIMARY_DOT", SessionTitle: "untrusted"}
	if err := bindDesktopSession(canonical, owner, "session", &metadata); err != nil || metadata.SessionID != "session" || metadata.SessionKind != string(harness.Task) || metadata.SessionTitle != "stored\uFFFDtitle" {
		t.Fatal(metadata, err)
	}
	for _, field := range []string{"user_id", "session_id", "session_kind", "session_title", "bundle_digest", "sandbox_lane"} {
		args, _ := json.Marshal(map[string]string{"skill": "desk", "script": "scripts/echo.py", field: "override"})
		if _, err := registry.Invoke(canonical, owner, []string{"desk"}, providers.ToolCall{Name: "run_skill_script", Arguments: string(args)}); !errors.Is(err, api.ErrInvalid) {
			t.Fatal(field, err)
		}
	}
	run := func(owner api.Scope, name string) {
		t.Helper()
		ctx := harness.WithToolSession(context.Background(), harness.Session{AgentID: api.DefaultAgentID, AgentVersion: 1, ID: "session", Owner: owner, Kind: harness.Task, Title: "echo"})
		out, err := registry.Invoke(ctx, owner, []string{"head", "desk"}, providers.ToolCall{Name: "run_skill_script", Arguments: `{"skill":"` + name + `","script":"scripts/echo.py","args":["two words"],"stdin":{"x":1},"env":{"LAMP_SKILL_LABEL":"ok"}}`})
		if err != nil || string(out) != `{"ran":true}` {
			t.Fatal(string(out), err)
		}
	}
	run(owner, "head")
	run(owner, "desk")
	run(owner, "desk")
	run(api.Scope{TenantID: "b", UserID: "person"}, "desk")
	driver.mu.Lock()
	defer driver.mu.Unlock()
	if len(driver.runs) != 4 || driver.runs[0].Lane != wire.WorkerLane || driver.runs[1].Lane != wire.PersonalLane ||
		driver.runs[1].ID != driver.runs[2].ID || driver.runs[1].ID == driver.runs[3].ID || driver.runs[0].ID == driver.runs[1].ID {
		t.Fatalf("unexpected isolated resource assignment: %+v", driver.runs)
	}
	for _, input := range driver.inputs {
		if !skillbundle.ValidDigest(input.BundleDigest) || input.SessionID != "session" || input.SessionKind != string(harness.Task) || input.SessionTitle != "echo" || input.Env["LAMP_SKILL_LABEL"] != "ok" || len(input.Args) != 1 || input.Args[0] != "two words" || string(input.Stdin) != `{"x":1}` {
			t.Fatal("invalid remote execution envelope", input)
		}
	}
}

func TestOwnerScopedDesktopLeaseAndWebSocket(t *testing.T) {
	h, _, _ := handsFixture(t)
	owner := api.Scope{TenantID: "a", UserID: "person"}
	repo := store.NewMemory()
	_, primary, err := repo.EnsureDot(t.Context(), owner)
	if err != nil {
		t.Fatal(err)
	}
	other := api.Scope{TenantID: "b", UserID: "person"}
	_, unrelated, err := repo.EnsureDot(t.Context(), other)
	if err != nil {
		t.Fatal(err)
	}
	s := &service{repo: repo, agents: repo.AgentRegistry(),
		config: Config{WorkbenchOrigin: "https://workbench.example.test"},
		hands:  h,
		roles:  Roles{Gateway: true},
		access: &access{
			keys: []credentials{
				{owner: owner, digest: sha256.Sum256([]byte("alice-key"))},
				{owner: api.Scope{TenantID: "b", UserID: "person"}, digest: sha256.Sum256([]byte("bob-key"))},
			},
			signingKey: []byte(strings.Repeat("a", 32)),
		},
	}
	mux := http.NewServeMux()
	s.mountHands(mux)
	server := httptest.NewServer(mux)
	defer server.Close()
	requestAPI(t, mux, "GET", "/v1/me/computer", "", "", "", 401)
	requestAPI(t, mux, "POST", "/v1/me/computer/view", "alice-key", "", "", 400)
	requestAPI(t, mux, "POST", "/v1/me/computer/view?session_id="+unrelated.ID, "alice-key", "", "", 404)
	granted := requestAPI(t, mux, "POST", "/v1/me/computer/view?session_id="+primary.ID, "alice-key", "", "", 200)
	var lease struct {
		URL          string   `json:"url"`
		LeaseID      string   `json:"lease_id"`
		Subprotocols []string `json:"subprotocols"`
	}
	if err := json.Unmarshal(granted.Body.Bytes(), &lease); err != nil || lease.LeaseID == "" || len(lease.Subprotocols) != 2 {
		t.Fatal(lease, err)
	}
	requestAPI(t, mux, "DELETE", "/v1/me/computer/leases/"+lease.LeaseID+"?session_id="+unrelated.ID, "bob-key", "", "", http.StatusForbidden)
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	u := "ws" + strings.TrimPrefix(server.URL, "http") + lease.URL
	_, response, err := websocket.Dial(ctx, u+"-another", &websocket.DialOptions{Subprotocols: lease.Subprotocols})
	if err == nil || response == nil || response.StatusCode != 401 {
		t.Fatal("cross-lease ticket accepted", err)
	}
	if response.Body != nil {
		_ = response.Body.Close()
	}
	// A reverse proxy forwards the upgrade to this private listener while
	// the browser continues to identify the public workbench origin.
	conn, _, err := websocket.Dial(ctx, u, &websocket.DialOptions{
		Subprotocols: lease.Subprotocols,
		HTTPHeader:   http.Header{"Origin": {"https://workbench.example.test"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.CloseNow()
	if conn.Subprotocol() != "binary" {
		t.Fatal(conn.Subprotocol())
	}
	if err := conn.Write(ctx, websocket.MessageBinary, []byte("rfb-test")); err != nil {
		t.Fatal(err)
	}
	kind, frame, err := conn.Read(ctx)
	if err != nil || kind != websocket.MessageBinary || string(frame) != "rfb-test" {
		t.Fatal(kind, string(frame), err)
	}
	requestAPI(t, mux, "DELETE", "/v1/me/computer/leases/"+lease.LeaseID+"?session_id="+primary.ID, "alice-key", "", "", 204)
	if _, _, err = conn.Read(ctx); err == nil || errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("active stream not revoked", err)
	}
}

func TestComputerToolArgumentsAndGrantBoundary(t *testing.T) {
	terminal := "computer_terminal"
	for _, raw := range []string{`{"command":"ls","path":"../private"}`, `{"command":"pwd","owner":"b"}`, `{"command":"other"}`} {
		if _, err := desktopToolRequest(terminal, raw); err == nil {
			t.Fatal("accepted", raw)
		}
	}
	v, err := desktopToolRequest(terminal, `{"command":"ls","path":"my notes"}`)
	if err != nil || v.Action != "exec" || len(v.Args) != 2 || v.Args[1] != "my notes" {
		t.Fatal(v, err)
	}
	if _, err := desktopToolRequest("computer_browser_navigate", `{"url":"file:///tmp/x"}`); err == nil {
		t.Fatal("accepted local file as a web URL")
	}
}

func TestOptInComputerToolsForwardValidatedArguments(t *testing.T) {
	adapter, driver, _ := handsFixture(t)
	tools := operationalTools{hands: adapter}
	owner := api.Scope{TenantID: "a", UserID: "person"}
	ctx := defaultHandsSession(context.Background(), owner, "session")
	defs, err := tools.List(ctx, owner)
	if err != nil {
		t.Fatal(err)
	}
	wantProperties := map[string][]string{
		"computer_exec":               {"command", "args"},
		"computer_install":            {"args"},
		"computer_browser_screenshot": {"annotate_som"},
	}
	for _, def := range defs {
		properties, ok := wantProperties[def.Name]
		if !ok {
			continue
		}
		var schema struct {
			Properties           map[string]json.RawMessage `json:"properties"`
			AdditionalProperties *bool                      `json:"additionalProperties"`
		}
		if err := json.Unmarshal(def.Parameters, &schema); err != nil || schema.AdditionalProperties == nil ||
			*schema.AdditionalProperties || len(schema.Properties) != len(properties) {
			t.Fatalf("unexpected %s model schema: %s", def.Name, def.Parameters)
		}
		for _, name := range properties {
			if schema.Properties[name] == nil {
				t.Errorf("%s schema missing %s", def.Name, name)
			}
		}
		delete(wantProperties, def.Name)
	}
	if len(wantProperties) != 0 {
		t.Fatalf("missing operational tools: %v", wantProperties)
	}
	for _, tc := range []struct {
		tool, input, action, command string
		args                         []string
	}{
		{"computer_exec", `{"command":"printf","args":["%s","one argument"]}`, "exec", "printf", []string{"%s", "one argument"}},
		{"computer_exec", `{"command":"/bin/sh","args":["-c","pwd"]}`, "exec", "/bin/sh", []string{"-c", "pwd"}},
		{"computer_install", `{"args":["example==1.2.3"]}`, "install", "", []string{"example==1.2.3"}},
		{"computer_browser_screenshot", `{}`, "screenshot", "", nil},
	} {
		out, err := tools.Invoke(ctx, owner, providers.ToolCall{Name: tc.tool, Arguments: tc.input})
		if err != nil || !json.Valid(out) {
			t.Fatal(tc.tool, err)
		}
		driver.mu.Lock()
		got := driver.operations[len(driver.operations)-1]
		where := driver.desktop[len(driver.desktop)-1]
		driver.mu.Unlock()
		if got.Action != tc.action || got.Command != tc.command || !slices.Equal(got.Args, tc.args) ||
			where.OwnerKey != wire.OwnerKey(owner) || where.Lane != wire.PersonalLane {
			t.Fatalf("%s: unexpected dispatch %+v %+v", tc.tool, got, where)
		}
	}
	for _, tc := range []struct{ name, input string }{
		{"computer_terminal", `{"command":"/bin/sh"}`},
		{"computer_exec", `{"command":"echo","args":["hello"],"user":"root"}`},
		{"computer_exec", `{"command":"echo","args":["a\u0000b"]}`},
		{"computer_install", `{"args":[]}`},
		{"computer_install", `{"args":["--target"]}`},
		{"computer_install", `{"args":["https://example.org/file"]}`},
		{"computer_browser_screenshot", `{"url":"other"}`},
		{"computer_browser_screenshot", `null`},
	} {
		if _, err := tools.Invoke(ctx, owner, providers.ToolCall{Name: tc.name, Arguments: tc.input}); err == nil {
			t.Fatal("accepted invalid computer tool input", tc.name, tc.input)
		}
	}
	for _, data := range []string{`{"mime_type":"text/plain","data":"x"}`, `{"mime_type":"image/png","data":"%%%"}`, `{"mime_type":"image/png","data":"aGVsbG8="}`, strings.Repeat("a", (2<<20)+1)} {
		if _, err := checkedScreenshot(json.RawMessage(data)); err == nil {
			t.Error("accepted invalid or oversized screenshot")
		}
	}
}

func openComputerFixtureSession(t *testing.T, s *service, owner api.Scope, grants []string) harness.Session {
	t.Helper()
	ctx := t.Context()
	const id = "desktop-fixture"
	_, err := s.agents.Create(ctx, owner, registry.Definition{ID: id, Archetype: registry.Companion}, registry.Version{
		SystemPrompt:  "Inspect the authorized desktop.",
		SandboxPolicy: registry.PersonalComputer,
		ToolPolicy:    registry.ToolPolicy{AllowedTools: grants},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = s.agents.Install(ctx, owner, id, registry.InstallOptions{}); err != nil {
		t.Fatal(err)
	}
	session, err := s.repo.OpenAgentSession(ctx, owner, id, "desktop test")
	if err != nil {
		t.Fatal(err)
	}
	return session
}

func TestGatewayTurnDispatchesToRemotePersonalComputer(t *testing.T) {
	_, driver, endpoint := handsFixture(t)
	computerGrants := []string{"computer_terminal", "computer_exec", "computer_install", "computer_browser_screenshot"}
	var steps atomic.Int32
	model := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var query struct {
			Tools []struct {
				Function struct {
					Name string
				} `json:"function"`
			} `json:"tools"`
			Messages []struct {
				Role    string          `json:"role"`
				Content json.RawMessage `json:"content"`
			} `json:"messages"`
		}
		if err := json.NewDecoder(r.Body).Decode(&query); err != nil {
			t.Error(err)
			http.Error(w, "bad request", http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		var advertised []string
		for _, tool := range query.Tools {
			if strings.HasPrefix(tool.Function.Name, "computer_") {
				advertised = append(advertised, tool.Function.Name)
			}
		}
		switch steps.Add(1) {
		case 1:
			for _, grant := range computerGrants {
				if !slices.Contains(advertised, grant) {
					t.Errorf("authorized computer tool %s missing", grant)
				}
			}
			fmt.Fprint(w, `data: {"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"pwd-call","type":"function","function":{"name":"computer_terminal","arguments":"{\"command\":\"pwd\"}"}}]},"finish_reason":"tool_calls"}]}`)
		case 2:
			received := false
			for _, message := range query.Messages {
				if message.Role == "tool" && strings.Contains(string(message.Content), "/home/lamp/workspace/fixture") {
					received = true
				}
			}
			if !received {
				t.Error("remote driver output missing from subsequent model request")
			}
			fmt.Fprint(w, `data: {"choices":[{"index":0,"delta":{"content":"Workspace checked."},"finish_reason":"stop"}]}`)
		case 3:
			if len(advertised) != 0 {
				t.Errorf("disabled computer_access still grants %v", advertised)
			}
			fmt.Fprint(w, `data: {"choices":[{"index":0,"delta":{"content":"OK"},"finish_reason":"stop"}]}`)
		case 4:
			if !slices.Equal(advertised, []string{"computer_terminal"}) {
				t.Errorf("restricted tool names still grant %v", advertised)
			}
			fmt.Fprint(w, `data: {"choices":[{"index":0,"delta":{"content":"OK"},"finish_reason":"stop"}]}`)
		default:
			t.Error("unexpected model step")
		}
		fmt.Fprint(w, "\n\ndata: [DONE]\n\n")
	}))
	defer model.Close()
	file, err := os.Open("../deploy/configs/lamp.dev.yaml")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	cfg, err := Load(file, func(string) string {
		return ""
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("LAMP_HANDS_TOKEN", "test-hands-key")
	t.Setenv("LAMP_USER_TOKEN", "test-computer-owner")
	t.Setenv("LAMP_CALL_SIGNING_KEY", "")
	cfg.Hands = HandsConfig{URL: endpoint}
	cfg.DevHands = false
	cfg.MCP = nil
	cfg.Objects = ObjectConfig{}
	cfg.SkillsDir = ""
	cfg.Profiles.Primary.Tools = computerGrants
	enabled := true
	cfg.Profiles.Primary.Computer = &enabled
	chat := cfg.Providers.Endpoints["text"]
	chat.BaseURL = model.URL + "/v1"
	cfg.Providers.Endpoints["text"] = chat
	s, err := newService(context.Background(), cfg, Roles{true, true, true}, slog.New(slog.NewTextHandler(io.Discard, nil)), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer s.close()
	session := openComputerFixtureSession(t, s, s.access.keys[0].owner, computerGrants)
	path := "/v1/sessions/" + session.ID + "/turns"
	h := s.handler(func() bool { return true })
	rec := requestAPI(t, h, http.MethodPost, path, "test-computer-owner", `{"text":"Check my workspace."}`, "", http.StatusOK)
	var reply struct {
		Text string
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &reply); err != nil || reply.Text != "Workspace checked." || steps.Load() != 2 {
		t.Fatalf("unexpected reply %s, steps %d", rec.Body, steps.Load())
	}
	for _, input := range []string{
		`{"text":"Continue without a computer.","overrides":{"computer_access":false}}`,
		`{"text":"Allow inspection only.","overrides":{"tool_names":["computer_terminal"]}}`,
	} {
		requestAPI(t, h, http.MethodPost, path, "test-computer-owner", input, "", http.StatusOK)
	}
	if steps.Load() != 4 {
		t.Fatalf("expected four model requests, received %d", steps.Load())
	}
	driver.mu.Lock()
	defer driver.mu.Unlock()
	if len(driver.desktop) != 1 || driver.desktop[0].Lane != wire.PersonalLane || driver.desktop[0].OwnerKey == "" {
		t.Fatalf("incorrect desktop dispatch: %+v", driver.desktop)
	}
}

func TestHandsClusterUsesDesktopHomeForEveryRequest(t *testing.T) {
	store := skillbundle.NewMemory()
	bundle, err := bundler.Build(context.Background(), "sample", map[string]string{"SKILL.md": "---\nname: sample\ndescription: Example\n---\nExample", "scripts/info.py": "print(1)"})
	if err != nil {
		t.Fatal(err)
	}
	objectKey, _ := skillbundle.ObjectKey(bundle.Digest)
	if err = store.Put(context.Background(), objectKey, skillbundle.MediaType, bundle.Data); err != nil {
		t.Fatal(err)
	}
	hosts := []string{"west", "east"}
	origins := map[string]string{}
	drivers := map[string]*handsDriver{}
	for _, id := range hosts {
		server, driver := handsFixtureHost(t, host.Config{HostID: id, Hosts: hosts, Workers: 1, BundleSource: store})
		origins[id], drivers[id] = server.URL, driver
	}
	adapter, err := newHands(HandsConfig{Hosts: origins}, func(string) string {
		return "test-hands-key"
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	seen := map[string]bool{}
	for n := 0; n < 64 && len(seen) < len(hosts); n++ {
		owner := api.Scope{TenantID: fmt.Sprintf("tenant-%d", n), UserID: "member"}
		home, err := wire.HomeHost(owner, hosts)
		if err != nil {
			t.Fatal(err)
		}
		if seen[home] {
			continue
		}
		seen[home] = true
		ctx := defaultHandsSession(ctx, owner, "session")
		for _, sandbox := range []string{"headless", "personal_computer"} {
			_, err := adapter.RunSkillScript(harness.WithToolSession(ctx, harness.Session{AgentID: api.DefaultAgentID, AgentVersion: 1, ID: "session", Owner: owner, Kind: harness.Task}), owner, skills.ScriptRequest{Sandbox: sandbox, Skill: "sample", Path: "scripts/info.py", BundleDigest: bundle.Digest})
			if err != nil {
				t.Fatal(err)
			}
		}
		res, err := adapter.desktop(ctx, owner, wire.DesktopRequest{Action: "view"})
		if err != nil || res.HostID != home || res.LeaseID == "" {
			t.Fatalf("desktop went to wrong host: %+v %v", res, err)
		}
		client, err := adapter.forOwner(owner)
		if err != nil {
			t.Fatal(err)
		}
		endpoint, _, err := client.StreamEndpointForSessionContext(ctx, owner, "session", res.LeaseID)
		want := "ws" + strings.TrimPrefix(origins[home], "http") + "/v1/hands/desktop/stream/" + res.LeaseID
		if err != nil || endpoint != want {
			t.Fatalf("wrong host for stream: %s %v", endpoint, err)
		}
		if _, err := adapter.desktop(ctx, owner, wire.DesktopRequest{Action: "release", LeaseID: res.LeaseID}); err != nil {
			t.Fatal(err)
		}
	}
	if len(seen) != len(hosts) {
		t.Fatalf("test did not exercise both hosts: %v", seen)
	}
	for id, driver := range drivers {
		driver.mu.Lock()
		runs := append([]host.Resource(nil), driver.runs...)
		driver.mu.Unlock()
		if len(runs) != 2 || runs[0].Host != id || runs[1].Host != id || runs[0].Lane != wire.WorkerLane || runs[1].Lane != wire.PersonalLane {
			t.Fatalf("incorrect execution placement on %q: %+v", id, runs)
		}
	}
}
