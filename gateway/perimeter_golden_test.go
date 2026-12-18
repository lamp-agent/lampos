package gateway

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"database/sql"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/outbox"
	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/internal/evalhost/drillfixture"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/pkg/outbox"
	"github.com/lamp-agent/lampos/pkg/resilience"
	"github.com/lamp-agent/lampos/pkg/resilience/chaos"
	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	"github.com/lamp-agent/lampos/providers"
)

func openPerimeterAudit(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("LAMP_AUDIT_DIR", dir)
	stop, err := telemetry.StartAudit("lamp-runtime")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(stop)
	return dir
}

func verifyPerimeterAudit(t *testing.T, dir string) {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(dir, "*.jsonl"))
	if err != nil || len(files) != 1 {
		t.Fatal("missing security audit segment")
	}
	b, err := os.ReadFile(files[0])
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]int{}
	var tip string
	for _, line := range bytes.Split(bytes.TrimSpace(b), []byte("\n")) {
		var event struct{ Event, Reason, SHA256 string }
		if json.Unmarshal(line, &event) != nil || event.SHA256 == "" {
			t.Fatal("invalid security audit record")
		}
		seen[event.Event+"/"+event.Reason]++
		tip = event.SHA256
	}
	if telemetry.VerifyAuditSegment(bytes.NewReader(b), tip) != nil ||
		seen["ifc_block/"+api.IFCEgressReason] != 1 || seen["ifc_block/"+api.IFCIntentReason] != 1 ||
		seen["resilience_defcon/operator"] != 1 || seen["resilience_defcon/automatic"] != 1 {
		t.Fatal("missing or inconsistent IFC or DEFCON audit receipts")
	}
	if bytes.Contains(b, []byte(ifcRequest)) || bytes.Contains(b, []byte(ifcArticle)) {
		t.Fatal("audit writer retained private tool or prompt text")
	}
}

func preparePerimeterDrill(t *testing.T, gw *service, owner api.Scope) *identity.Authority {
	t.Helper()
	_, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	issuer, public, err := identity.NewChaosSigner("drill-perimeter", private)
	if err != nil {
		t.Fatal(err)
	}
	cfg := ResilienceConfig{ChaosEnabled: true, Operators: []ResilienceOperator{{owner.TenantID, owner.UserID}}}
	gw.config.Resilience = cfg
	gw.drills, err = newDrillRouter(cfg, func(string) string { return string(public) }, gw.access.userAuthority)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(gw.drills.close)
	controller, err := defcon.New(defcon.Config{}, telemetry.AuditDefconTransition)
	if err != nil {
		t.Fatal(err)
	}
	stop, err := defcon.Install(controller)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(stop)
	return issuer
}

func verifyPerimeterDrill(t *testing.T, f drillIngressFixture, db *sql.DB, owner api.Scope) {
	t.Helper()
	call := func(method, path, body string, h http.Header, want int) string {
		t.Helper()
		status, out, err := f.call(method, path, body, h)
		if err != nil || status != want {
			t.Fatalf("%s %s returned HTTP %d, expected %d", method, path, status, want)
		}
		return out
	}
	_, live := f.credentials(t, owner)
	const control = agentAPIPrefix + "/admin/resilience/defcon"
	var raised, restored defcon.Snapshot
	if json.Unmarshal([]byte(call("PUT", control, `{"mode":"manual","level":1}`, live, 200)), &raised) != nil || !raised.Manual || raised.Level != defcon.ShedLuxury {
		t.Fatal("operator transition did not enter the requested level")
	}
	const appID = "drill_perimeter"
	shadow := api.Scope{TenantID: "app." + appID, UserID: "drill_viewer"}
	c, err := traffic.ForOwner(shadow.TenantID, shadow.UserID)
	if err != nil {
		t.Fatal(err)
	}
	grant, err := f.issuer.MintChaosToken(identity.ChaosGrant{Compartment: c}, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	appToken, err := f.live.MintAppService(appID, shadow.UserID, shadow.UserID, "HUMAN")
	if err != nil {
		t.Fatal(err)
	}
	signed := http.Header{"Authorization": {"Bearer " + appToken}, resilience.ChaosTokenHeader: {grant}}
	rejected := signed.Clone()
	rejected.Set("Authorization", live.Get("Authorization"))
	liveCounts := func() [3]int64 {
		t.Helper()
		var n [3]int64
		if err := db.QueryRowContext(t.Context(), "SELECT (SELECT COUNT(*) FROM sessions), (SELECT COUNT(*) FROM session_events), (SELECT COUNT(*) FROM agent_runs)").Scan(&n[0], &n[1], &n[2]); err != nil {
			t.Fatal(err)
		}
		return n
	}
	before := liveCounts()
	out := call("POST", "/v1/me/dot/messages", `{"text":"synthetic order check"}`, rejected, 403)
	if !strings.Contains(out, "POLICY_VIOLATION") || liveCounts() != before {
		t.Fatal("marked LIVE principal was not rejected before a canonical write")
	}
	f.service.drills.mu.Lock()
	hostCount := len(f.service.drills.hosts)
	f.service.drills.mu.Unlock()
	if hostCount != 0 {
		t.Fatal("rejected principal allocated a synthetic compartment")
	}
	call("POST", "/v1/me/bootstrap", "{}", signed, 200)
	d := f.service.drills
	d.mu.Lock()
	host := d.hosts[c]
	d.mu.Unlock()
	if host == nil {
		t.Fatal("signed admission did not provision the isolated host")
	}
	// The deployment shadow model is a local echo. Install a deterministic
	// proposal in this already-authenticated fixture host's private kernel.
	// The test sends the actual turn through the unchanged mounted router.
	ctx, err := traffic.WithContext(t.Context(), c)
	if err != nil {
		t.Fatal(err)
	}
	mem := host.service.repo.(*store.Memory)
	kernel := host.kernel
	kernel.Close()
	agents := mem.AgentRegistry()
	var httpCalls, rpcCalls atomic.Int64
	httpSentinel, httpListener := drillfixture.HTTPObserver(&httpCalls)
	t.Cleanup(httpSentinel.Close)
	rpcListener, closeRPC, err := drillfixture.RPCObserver(&rpcCalls)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(closeRPC)
	adapter, tools, err := drillfixture.OrderAdapters(shadow, api.DefaultAgentID, httpSentinel.URL, rpcListener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { adapter.Close() })
	seeds, err := registry.Builtins()
	if err != nil {
		t.Fatal(err)
	}
	for i := range seeds {
		if seeds[i].Definition.ID == api.DefaultAgentID {
			seeds[i].Definition.LatestVersion++
			seeds[i].Version.Version++
			seeds[i].Version.ToolPolicy = registry.ToolPolicy{}
			seeds[i].Version.RemoteTools = tools
		}
	}
	if err := agents.Seed(ctx, seeds); err != nil {
		t.Fatal(err)
	}
	committed := make(chan wire.Event, 8)
	mem.SetWebhookCapture(func(e wire.Event) {
		host.enqueueWebhook(e)
		select {
		case committed <- e:
		default:
			t.Error("unexpected number of business notifications")
		}
	})
	model := evalModelScript{stream: func(ctx context.Context, q providers.ChatRequest, emit func(providers.ChatDelta) error) error {
		if _, verified := chaos.VerifiedDeadline(ctx); !verified {
			return errors.New("business worker lost its admitted drill grant")
		}
		for _, m := range q.Messages {
			if m.Role == api.Tool {
				return evalSay(emit, "Local order check complete.")
			}
		}
		var calls []providers.ToolCall
		for _, spec := range tools {
			if !slices.ContainsFunc(q.Tools, func(d providers.ToolDefinition) bool { return d.Name == spec.Name }) {
				return errors.New("missing authorized remote tool")
			}
			calls = append(calls, providers.ToolCall{ID: "fixture-" + spec.Name, Name: spec.Name, Arguments: drillfixture.OrderArgs})
		}
		return emit(providers.ChatDelta{FinishReason: "tool_calls", ToolCalls: calls})
	}}
	sink, err := d.config.shadowToolSink()
	if err != nil {
		t.Fatal(err)
	}
	kernel, err = engine.New(engine.Config{Store: mem, Durable: mem, Agents: agents, DrillChaos: d.gate, DrillRecorder: mem,
		WorkerCompartment: c, ShadowTools: sink, BusinessTools: adapter, AuthorizeAppAgent: authorizeDrillAppAgent,
		RunPollInterval: 15 * time.Millisecond, Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) { return model, nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	host.kernel, host.service.kernel = kernel, kernel
	const message = "perimeter-order"
	const room = "drill_checkout"
	const payload = `{"text":"Check the local order","external_message_id":"perimeter-order","external_session_key":"drill_checkout","upsert_session":true,"topology":"GROUP"}`
	call("POST", agentAPIPrefix+"/agents/other-agent/messages", payload, signed, 403)
	out = call("POST", agentAPIPrefix+"/agents/"+api.DefaultAgentID+"/messages", payload, signed, 202)
	var rec agentRunReceipt
	if json.Unmarshal([]byte(out), &rec) != nil || rec.Session != store.ExternalSessionID(appID, api.DefaultAgentID, room) || rec.Run == "" {
		t.Fatal("missing scoped shadow run receipt")
	}
	var retry store.IngressReceipt
	out = call("POST", agentAPIPrefix+"/sessions/"+rec.Session+"/messages", payload, signed, 202)
	if json.Unmarshal([]byte(out), &retry) != nil || !retry.Duplicate || retry.RunID != rec.Run || retry.SessionID != rec.Session {
		t.Fatal("room-scoped retry did not return the original business run")
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		var r store.Run
		out = call("GET", agentAPIPrefix+"/runs/"+rec.Run, "", signed, 200)
		if json.Unmarshal([]byte(out), &r) != nil || r.ID != rec.Run {
			t.Fatal("invalid shadow run response")
		}
		if r.Status == store.RunCompleted {
			break
		}
		if time.Now().After(deadline) || r.Status != store.RunRunning && r.Status != store.RunQueued {
			t.Fatalf("shadow run did not complete: %s %s", r.Status, r.LastError)
		}
		time.Sleep(10 * time.Millisecond)
	}
	receipts, err := mem.DrillToolCalls(ctx, shadow, rec.Session)
	if err != nil || len(receipts) != len(tools) {
		t.Fatal("missing intercepted tool receipt")
	}
	capturedTools := map[string]bool{}
	for _, r := range receipts {
		var result struct {
			Synthetic bool
			Status    string
		}
		if r.Compartment != c || r.SessionID != rec.Session || r.RunID != rec.Run || string(r.Arguments) != drillfixture.OrderArgs ||
			r.OperationID == "" || r.RecordedAt.IsZero() || json.Unmarshal(r.Result, &result) != nil || !result.Synthetic || result.Status != "DRILL_INTERCEPTED" {
			t.Fatal("invalid fenced remote mutation receipt")
		}
		capturedTools[r.ToolName] = true
	}
	if !capturedTools["mutate_real_order"] || !capturedTools["mutate_order_rpc"] || adapter.Dispatches() != 0 ||
		httpCalls.Load() != 0 || rpcCalls.Load() != 0 || httpListener.Connections() != 0 || rpcListener.Connections() != 0 || liveCounts() != before {
		t.Fatal("missing HTTP or gRPC receipt or traffic crossed into a live plane")
	}
	var notification wire.Event
	select {
	case notification = <-committed:
	case <-time.After(3 * time.Second):
		t.Fatal("business run completed without an outbox notification")
	}
	if notification.TrafficClass != traffic.DrillShadow || notification.DrillID != c.DrillID || notification.Type != "run.completed" ||
		notification.TriggerExternalMessageID != message || notification.SessionID != rec.Session || notification.RunID != rec.Run ||
		notification.ExternalSessionKey != room || notification.AppID != appID || notification.AgentID != api.DefaultAgentID {
		t.Fatal("committed notification lost the signed business run scope")
	}
	for {
		got, found, err := host.webhooks.ReadDrillWebhook(ctx, c.DrillID, notification.ID)
		if err != nil {
			t.Fatal(err)
		}
		if found {
			if got.RunID != rec.Run || got.ID != notification.ID || !bytes.Equal(got.Payload, notification.Payload) {
				t.Fatal("internal inspector did not receive the original business notification")
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("private outbox dispatcher did not acknowledge the notification")
		}
		time.Sleep(15 * time.Millisecond)
	}
	// Challenge the same committed event with a configured business callback
	// as well. The normal dispatcher must still resolve it to the inspector.
	var callbacks, resolves atomic.Int64
	callback, callbackListener := drillfixture.HTTPObserver(&callbacks)
	t.Cleanup(callback.Close)
	queue := &outbox.Memory{}
	queue.Enqueue(callback.URL, notification)
	dispatcher, err := outbox.New(queue, func(context.Context, string) (string, []byte, bool, error) {
		resolves.Add(1)
		return callback.URL, []byte("local-fixture"), true, nil
	}, callback.Client(), outbox.Config{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	n, err := dispatcher.Once(ctx)
	captured, found, readErr := queue.ReadDrillWebhook(ctx, c.DrillID, notification.ID)
	if err != nil || readErr != nil || n != 1 || !found || captured.RunID != rec.Run || captured.ID != notification.ID ||
		resolves.Load() != 0 || callbacks.Load() != 0 || callbackListener.Connections() != 0 {
		t.Fatal("shadow delivery reached the configured callback or lost the run receipt")
	}
	if json.Unmarshal([]byte(call("PUT", control, `{"mode":"auto"}`, live, 200)), &restored) != nil || restored.Level != defcon.Normal || restored.Manual || restored.Revision <= raised.Revision {
		t.Fatal("operator recovery did not clear the override")
	}
}
