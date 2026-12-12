package guestd

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
	"github.com/lamp-agent/lampos/api"
	flow "github.com/lamp-agent/lampos/api/browserflow"
	wire "github.com/lamp-agent/lampos/api/hands"
)

const fixturePortal = "https://portal.example/exports?csrf=raw-query#raw-fragment"

func tracePortal(w http.ResponseWriter, r *http.Request) {
	switch r.URL.Path {
	case "/json/list":
		writeJSON(w, []string{})
	case "/json/new":
		writeJSON(w, map[string]string{"type": "page", "id": "portal", "webSocketDebuggerUrl": "ws://" + r.Host + "/devtools/page/portal"})
	case "/json/close/portal":
		w.WriteHeader(http.StatusOK)
	case "/devtools/page/portal":
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer conn.CloseNow()
		ctx := r.Context()
		selectors := map[int]flow.SelectorBundle{
			2: {Role: "textbox", Name: "Choose quarter", ID: "quarter", Label: "Quarter", CSS: "input:nth-of-type(1)"},
			3: {Role: "button", Name: "Export", TestID: "export-action", QA: "confirmed", ID: "export", FieldName: "exportReport", Text: "Export", CSS: "button:nth-of-type(1)"},
			4: {Role: "button", Name: "Export", ID: "confirm", CSS: "button:nth-of-type(2)"},
		}
		backend := 3
		for {
			var q cdpCommand
			if wsjson.Read(ctx, conn, &q) != nil {
				return
			}
			out := map[string]any{}
			switch q.Method {
			case "Network.enable", "Network.disable", "Page.bringToFront", "Input.dispatchKeyEvent", "DOM.focus", "Input.insertText", "Target.getTargets":
			case "Page.getLayoutMetrics":
				out["cssVisualViewport"] = map[string]int{"clientWidth": 1000, "clientHeight": 800}
			case "Accessibility.getFullAXTree":
				out["nodes"] = []any{map[string]any{"backendDOMNodeId": 3, "role": axValue{"button"}, "name": axValue{"Export"}}}
			case "DOM.describeNode":
				out["node"] = map[string]int{"backendNodeId": backend}
			case "DOM.resolveNode":
				var params struct{ BackendNodeID int }
				_ = json.Unmarshal(q.Params, &params)
				backend = params.BackendNodeID
				out["object"] = map[string]string{"objectId": "target"}
			case "DOM.getContentQuads":
				out["quads"] = [][8]float64{{100, 100, 180, 100, 180, 130, 100, 130}}
			case "DOM.getNodeForLocation":
				out["backendNodeId"], out["frameId"] = backend, "main"
			case "Runtime.callFunctionOn":
				out["result"] = map[string]any{"value": groundedMetadata{Visible: true, TextInput: backend == 2, Selector: selectors[backend]}}
			case "Input.dispatchMouseEvent":
				if backend == 4 && bytes.Contains(q.Params, []byte(`"mouseReleased"`)) {
					for _, event := range []string{
						`{"method":"Network.requestWillBeSent","params":{"requestId":"rpc","type":"Fetch","request":{"method":"POST","url":"https://portal.example/api/reports/78234?signature=raw-query","headers":{"Authorization":"Bearer secret123","Cookie":"sid=xyz","X-CSRF":"raw-header"},"postData":"raw-body"}}}`,
						`{"method":"Network.responseReceived","params":{"requestId":"rpc","type":"Fetch","response":{"status":201,"url":"https://portal.example/api/reports/78234?signature=raw-query","mimeType":"application/json;csrf=raw-parameter","headers":{"Set-Cookie":"sid=xyz"}}}}`,
					} {
						if conn.Write(ctx, websocket.MessageText, []byte(event)) != nil {
							return
						}
					}
				}
			case "Page.getFrameTree":
				out["frameTree"] = map[string]any{"frame": map[string]string{"id": "main", "url": fixturePortal}}
			case "Page.createIsolatedWorld":
				out["executionContextId"] = 45
			case "Page.navigate":
				out["frameId"] = "main"
			case "Runtime.evaluate":
				var p struct {
					Expression string
					ContextID  int
				}
				if json.Unmarshal(q.Params, &p) != nil {
					return
				}
				if p.ContextID != 45 {
					return
				}
				switch {
				case strings.Contains(p.Expression, `"#quarter"`):
					backend = 2
				case strings.Contains(p.Expression, `"#confirm"`):
					backend = 4
				case strings.Contains(p.Expression, `"#result"`):
					sel := flow.SelectorBundle{ID: "result", Text: "2026-Q3 raw-result", Name: "Report 2026-Q3", Label: "Bearer secret123"}
					out["result"] = map[string]any{"value": map[string]any{"ok": true, "url": fixturePortal, "selector": sel, "text": "2026-Q3 raw-result"}}
				}
				if out["result"] == nil {
					out["result"] = map[string]string{"objectId": "target"}
				}
			default:
				return
			}
			if wsjson.Write(ctx, conn, map[string]any{"id": q.ID, "result": out}) != nil {
				return
			}
		}
	default:
		http.NotFound(w, r)
	}
}

func TestBrowserTraceScopedRPCAndCredentialFreeJSONL(t *testing.T) {
	chrome := httptest.NewServer(http.HandlerFunc(tracePortal))
	defer chrome.Close()
	dir := t.TempDir()
	cfg := Config{InstanceID: "guest", Token: strings.Repeat("x", 48), Workspace: filepath.Join(dir, "workspace"), StateDir: filepath.Join(dir, "state"), BrowserURL: chrome.URL}
	_, c, dial, _ := rpcGuest(t, cfg)
	ctx := t.Context()
	q := wire.DesktopRequest{SessionID: "task", SessionKind: "TASK_SUBSESSION", RunID: "run-a", AgentID: "dot-default", AgentVersion: 1}
	for i, step := range []struct{ action, selector, url, text string }{
		{"navigate", "", fixturePortal, ""}, {"type", "#quarter", "", "2026-Q3"}, {"click", "#export", "", ""}, {"click", "#confirm", "", ""}, {"extract", "#result", "", ""},
	} {
		q.Action, q.Selector, q.URL, q.Text, q.OperationID = step.action, step.selector, step.url, step.text, fmt.Sprintf("operation-%d", i+1)
		q.Ref = ""
		if i == 2 {
			snapshot := q
			snapshot.Action, snapshot.Selector = "snapshot", ""
			if raw, err := c.Browser(ctx, snapshot); err != nil || !bytes.Contains(raw, []byte(`"@e1"`)) {
				t.Fatal("missing compact ref", err, string(raw))
			}
			q.Ref, q.Selector = "@e1", ""
		}
		out, err := c.BrowserAction(ctx, q)
		if err != nil || out.Trace == nil || out.Trace.Step != i+1 || !out.Trace.Success {
			t.Fatalf("step %d failed: %v, trace=%+v", i+1, err, out.Trace)
		}
		if step.action == "extract" && !bytes.Contains(out.Data, []byte("raw-result")) {
			t.Fatal("missing transient extraction")
		}
	}
	rows, err := c.GetBrowserTrace(ctx, q)
	if err != nil || len(rows) != 5 {
		t.Fatalf("read: %v, %d", err, len(rows))
	}
	if _, err = c.BrowserAction(ctx, q); !errors.Is(err, api.ErrConflict) {
		t.Fatal("accepted a previously committed operation", err)
	}
	if rows[0].URL != "https://portal.example/exports" || rows[1].Action != "fill" || rows[1].ValueHash != flow.HashValue(q.RunID, "2026-Q3") || rows[1].Selector.Label != "Quarter" {
		t.Fatalf("invalid action traces: %+v", rows[:2])
	}
	if b := rows[2].Selector; b.Role != "button" || b.Name != "Export" || b.TestID != "export-action" || b.QA != "confirmed" || b.FieldName != "exportReport" || b.Text != "Export" || b.CSS == "" {
		t.Fatalf("incomplete selector: %+v", b)
	}
	if rows[2].Ref != "@e1" || rows[2].Contextual || rows[2].Selector.BBoxRatio != [4]float64{0.1, 0.125, 0.08, 0.0375} {
		t.Fatalf("missing replayable hybrid evidence: %+v", rows[2])
	}
	want := flow.NetworkCall{Method: "POST", URLTemplate: "https://portal.example/api/reports/:id", ContentType: "application/json", Status: 201}
	if calls := rows[3].CorrelatedNetworkCalls; len(calls) != 1 || calls[0] != want || rows[3].PostCondition.Status != 201 || len(rows[4].CorrelatedNetworkCalls) != 0 {
		t.Fatalf("incorrect network window: %+v", calls)
	}
	const name = ".lamp/traces/run-a.jsonl"
	journal := filepath.Join(cfg.Workspace, name)
	disk, err := os.ReadFile(journal)
	if err != nil || bytes.Count(disk, []byte("\n")) != 5 {
		t.Fatal("unexpected journal", err)
	}
	response, _ := json.Marshal(rows)
	for _, secret := range []string{"secret123", "sid=xyz", "raw-body", "raw-result", "raw-header", "raw-fragment", "raw-query", "raw-parameter", "2026-Q3", "78234", "Authorization", "Cookie", "CSRF"} {
		if bytes.Contains(response, []byte(secret)) || bytes.Contains(disk, []byte(secret)) {
			t.Errorf("retained private value %q", secret)
		}
	}
	if _, err = c.ReadFile(ctx, name); err == nil {
		t.Error("journal readable through general RPC")
	}
	if err = c.WriteFile(ctx, name, strings.NewReader("forged")); err == nil {
		t.Error("journal writable through general RPC")
	}
	if err = c.EnsureSession(ctx, "other", "TASK_SUBSESSION", "", q.AgentID, q.AgentVersion); err != nil {
		t.Fatal(err)
	}
	for _, change := range []func(*wire.DesktopRequest){
		func(v *wire.DesktopRequest) { v.SessionID = "other" }, func(v *wire.DesktopRequest) { v.AgentID = "other" }, func(v *wire.DesktopRequest) { v.AgentVersion++ }, func(v *wire.DesktopRequest) { v.RunID = "../elsewhere" },
	} {
		probe := q
		change(&probe)
		if _, err = c.GetBrowserTrace(ctx, probe); err == nil {
			t.Error("unscoped read")
		}
	}
	wrong, err := NewClient("different-guest", cfg.Token, dial)
	if err != nil {
		t.Fatal(err)
	}
	defer wrong.Close()
	if _, err = wrong.GetBrowserTrace(ctx, q); err == nil {
		t.Error("read with mismatched guest")
	}
	if _, err = c.GetBrowserTrace(ctx, q); err != nil {
		t.Fatal("read probe altered revision", err)
	}
	if err = c.PurgeSession(ctx, q.SessionID); err != nil {
		t.Fatal(err)
	}
	if _, err = c.GetBrowserTrace(ctx, q); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("read after purge", err)
	}
	if _, err = os.Stat(journal); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("retained purged evidence", err)
	}
}

func TestBrowserTabLockCancellationAndIsolation(t *testing.T) {
	var tabs browserTabs
	unlock, err := tabs.lock(t.Context(), "first")
	if err != nil {
		t.Fatal(err)
	}
	defer unlock()
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err = tabs.lock(canceled, "first"); !errors.Is(err, context.Canceled) {
		t.Fatal("interleaved action", err)
	}
	other, err := tabs.lock(t.Context(), "second")
	if err != nil {
		t.Fatal(err)
	}
	other()
	unlock()
	unlock()
	if len(tabs.locks) != 0 {
		t.Fatal("lock leak")
	}
}

func TestBrowserCompletedActionSurvivesTraceQuota(t *testing.T) {
	chrome := httptest.NewServer(http.HandlerFunc(tracePortal))
	defer chrome.Close()
	dir := t.TempDir()
	cfg := Config{InstanceID: "guest", Token: strings.Repeat("x", 48), Workspace: filepath.Join(dir, "work"), StateDir: filepath.Join(dir, "state"), BrowserURL: chrome.URL, WorkspaceQuotaBytes: 1}
	_, c, _, _ := rpcGuest(t, cfg)
	q := wire.DesktopRequest{SessionID: "long-task", RunID: "run-long", AgentID: "dot-default", AgentVersion: 1, OperationID: "a", Action: "click", Selector: "#confirm"}
	out, err := c.BrowserAction(t.Context(), q)
	if err != nil || out.Trace != nil || !bytes.Contains(out.Data, []byte("clicked")) {
		t.Fatal("lost completed click or fabricated evidence", err)
	}
	if _, err = c.GetBrowserTrace(t.Context(), q); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("unexpected trace", err)
	}
}

func TestBrowserPrivateJournalDoesNotFollowLink(t *testing.T) {
	work, outside := t.TempDir(), t.TempDir()
	if err := os.Symlink(outside, filepath.Join(work, ".lamp")); err != nil {
		t.Skip(err)
	}
	if _, err := privateTraceJournal(Config{Workspace: work, WorkspaceQuotaBytes: 4096}); err == nil {
		t.Fatal("followed private directory link")
	}
	if _, err := os.Stat(filepath.Join(outside, "traces")); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("modified linked directory")
	}
}
