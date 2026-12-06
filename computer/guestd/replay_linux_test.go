//go:build linux

package guestd

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"image/png"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
	"github.com/lamp-agent/lampos/api"
	flow "github.com/lamp-agent/lampos/api/browserflow"
	wire "github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/api/skillbundle"
)

const replayPortal = "https://portal.example.org/orders"

func replayFixture(t *testing.T, c *Client, address string, change func(map[string]string)) ExecRequest {
	t.Helper()
	domain := strings.Split(address, "/")[2]
	pc := flow.PostCondition{URLPattern: address}
	m := flow.Manifest{Name: "order-export", SkillKind: flow.Kind, TargetDomains: []string{domain}, FallbackOnDrift: true,
		InputSchema: json.RawMessage(`{"type":"object","additionalProperties":false,"required":["quarter"],"properties":{"quarter":{"type":"string","format":"quarter"}}}`),
		Steps: []flow.Step{
			{Action: "navigate", URL: address, PostCondition: pc},
			{Action: "fill", Selector: flow.SelectorBundle{ID: "period"}, Parameter: "quarter", PostCondition: pc},
			{Action: "click", Selector: flow.SelectorBundle{Role: "button", Name: "Go"}, PostCondition: flow.PostCondition{URLPattern: address, Landmark: &flow.SelectorBundle{TestID: "result"}}},
			{Action: "extract", Selector: flow.SelectorBundle{TestID: "result"}, PostCondition: pc},
		}}
	for i := range m.Steps {
		m.SourceTraceIDs = append(m.SourceTraceIDs, jobDigest([]byte(strconv.Itoa(i))))
	}
	files, err := flow.SkillFiles(m)
	if err != nil {
		t.Fatal(err)
	}
	if change != nil {
		change(files)
	}
	var data bytes.Buffer
	gz := gzip.NewWriter(&data)
	gz.Name = m.Name
	w := tar.NewWriter(gz)
	for _, name := range slices.Sorted(maps.Keys(files)) {
		body := files[name]
		if err = w.WriteHeader(&tar.Header{Name: name, Mode: skillbundle.Mode(name), Size: int64(len(body)), Format: tar.FormatUSTAR, ModTime: time.Unix(0, 0), Typeflag: tar.TypeReg}); err != nil {
			t.Fatal(err)
		}
		if _, err = io.WriteString(w, body); err != nil {
			t.Fatal(err)
		}
	}
	if err = errors.Join(w.Close(), gz.Close()); err != nil {
		t.Fatal(err)
	}
	digest := skillbundle.Digest(data.Bytes())
	if err = c.EnsureSkillBundle(t.Context(), digest, &data); err != nil {
		t.Fatal(err)
	}
	return ExecRequest{SessionID: "session", AgentID: "dot-default", AgentVersion: 1, RunID: "run", OperationID: "operation", Key: "replay",
		Skill: &BundleCommand{Name: m.Name, Path: flow.ScriptPath, Digest: digest}, Stdin: []byte(`{"quarter":"2026-Q4"}`), BrowserWorkflow: true, TargetDomains: m.TargetDomains}
}

type replayFixtureBrowser struct {
	tabs, actions, blocked, continued atomic.Int32
	missing                           atomic.Bool
}

func (f *replayFixtureBrowser) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch r.URL.Path {
	case "/json/list":
		_, _ = w.Write([]byte("[]"))
	case "/json/new":
		f.tabs.Add(1)
		_ = json.NewEncoder(w).Encode(browserTarget{"page", "live", "ws://" + r.Host + "/devtools/page/live"})
	case "/devtools/page/live":
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer conn.CloseNow()
		ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
		defer cancel()
		for {
			var cmd cdpCommand
			if wsjson.Read(ctx, conn, &cmd) != nil {
				return
			}
			result := any(map[string]any{})
			switch cmd.Method {
			case "Fetch.enable":
				for id, dest := range []string{"https://other.example.org/", replayPortal + "?private=test"} {
					_ = wsjson.Write(ctx, conn, map[string]any{"method": "Fetch.requestPaused", "params": map[string]any{"requestId": strconv.Itoa(id), "request": map[string]any{"url": dest}}})
				}
			case "Fetch.continueRequest":
				if bytes.Contains(cmd.Params, []byte(`"requestId":"1"`)) {
					f.continued.Add(1)
				}
			case "Fetch.failRequest":
				if bytes.Contains(cmd.Params, []byte(`"requestId":"0"`)) {
					f.blocked.Add(1)
				}
			case "Page.getFrameTree":
				result = map[string]any{"frameTree": map[string]any{"frame": map[string]string{"id": "frame", "url": replayPortal + "?private=hidden"}}}
			case "Page.createIsolatedWorld":
				result = map[string]int{"executionContextId": 123}
			case "Page.navigate":
				f.actions.Add(1)
			case "Runtime.evaluate":
				var p struct {
					Expression string
					ContextID  int
				}
				_ = json.Unmarshal(cmd.Params, &p)
				var value any
				switch {
				case cmd.ID == 522 && p.ContextID == 123:
					path := "html>:nth-child(2)"
					if f.missing.Load() && strings.Contains(p.Expression, `"name":"Go"`) || strings.Contains(p.Expression, `"id":"absent"`) {
						path = ""
					}
					value = map[string]any{"path": path, "boxes": [][]int{{1, 1, 5, 3}}}
				default:
					f.actions.Add(1)
					value = map[string]any{"ok": true, "url": replayPortal, "selector": map[string]string{"id": "period", "name": "Export 2026-Q4"}, "text": "private-page-data"}
				}
				result = map[string]any{"result": map[string]any{"value": value}}
			case "Network.enable", "Network.disable":
			default:
				return
			}
			if wsjson.Write(ctx, conn, map[string]any{"id": cmd.ID, "result": result}) != nil {
				return
			}
		}
	default:
		w.WriteHeader(http.StatusNotFound)
	}
}

func replayGuest(t *testing.T) (*Client, *replayFixtureBrowser, string) {
	t.Helper()
	return replayGuestWithQuota(t, 0)
}

func replayGuestWithQuota(t *testing.T, quota int64) (*Client, *replayFixtureBrowser, string) {
	t.Helper()
	state, work := guestJobDirs(t)
	portal := new(replayFixtureBrowser)
	server := httptest.NewServer(portal)
	t.Cleanup(server.Close)
	_, c, _, _ := rpcGuest(t, Config{InstanceID: "guest", Token: strings.Repeat("x", 44), Workspace: work, StateDir: state, SkillDir: filepath.Join(filepath.Dir(state), "skills"), EnableExec: true, BrowserURL: server.URL, WorkspaceQuotaBytes: quota})
	return c, portal, work
}

func TestGuestReplayFullTraceStorePreservesPrivateReceipt(t *testing.T) {
	c, portal, _ := replayGuestWithQuota(t, 64)
	q := replayFixture(t, c, replayPortal, nil)
	job, err := c.ExecCommand(t.Context(), q, nil)
	if err != nil || job.Workflow == nil || job.Workflow.Outcome != flow.FastSuccess || job.Workflow.CompletedSteps != 4 || len(job.Workflow.Trace) != 4 || portal.actions.Load() != 4 {
		t.Fatalf("trace quota interrupted a valid job %+v, %v", job, err)
	}
	again, err := c.GetJob(t.Context(), job.ID)
	if err != nil || again.Workflow == nil || len(again.Workflow.Trace) != 4 || again.Workflow.Validate() != nil {
		t.Fatalf("private receipt unavailable %+v, %v", again, err)
	}
	for i, trace := range again.Workflow.Trace {
		if trace.Step != i+1 || trace.OperationID != flow.StepOperationID(q.OperationID, i+1) || strings.Contains(trace.Selector.Name, "2026-Q4") {
			t.Fatal("invalid private step sequence")
		}
	}
}

func TestGuestReplayAuthenticatedJobAndDrift(t *testing.T) {
	c, portal, work := replayGuest(t)
	q := replayFixture(t, c, replayPortal, nil)
	for i, want := range []int{0, flow.ExitDOMDrift} {
		portal.missing.Store(i == 1)
		q.Key = "replay-" + strconv.Itoa(i)
		q.OperationID = q.Key
		q.RunID = "run-" + strconv.Itoa(i)
		var output bytes.Buffer
		job, err := c.ExecCommand(t.Context(), q, func(e Event) error { output.Write(e.Data); return nil })
		r := job.Workflow
		if err != nil || job.ExitCode == nil || *job.ExitCode != want || r == nil || r.Validate() != nil || r.OperationID != q.OperationID || r.Digest != q.Skill.Digest || r.CurrentURL != replayPortal {
			t.Fatalf("job=%+v replay=%+v err=%v", job, r, err)
		}
		if output.Len() == 0 || strings.Contains(output.String(), "private") || strings.Contains(output.String(), "2026-Q4") {
			t.Fatal("invalid replay stdout")
		}
		check, err := c.GetBrowserTrace(t.Context(), wire.DesktopRequest{AgentID: q.AgentID, AgentVersion: q.AgentVersion, SessionID: q.SessionID, RunID: q.RunID})
		if err != nil || len(check) != r.CompletedSteps || len(r.Trace) != len(check) || check[1].ValueHash != flow.HashValue(q.RunID, "2026-Q4") {
			t.Fatal("invalid successful prefix", err)
		}
		for k, trace := range check {
			if trace.TraceID != r.Trace[k].TraceID || trace.Step != k+1 || trace.OperationID != jobDigest([]byte(q.OperationID+":"+strconv.Itoa(k+1))) {
				t.Fatal("incorrect trace provenance")
			}
		}
		if want == 0 {
			if r.CompletedSteps != 4 || r.Outcome != flow.FastSuccess {
				t.Fatal(r)
			}
		} else {
			if r.ActionUnconfirmed || r.CompletedSteps != 2 || r.FailedStep != 3 || r.Outcome != flow.DOMDriftFallback || r.DOMHint == "" || r.ScreenshotPath != ".lamp/drift/"+job.ID+".png" {
				t.Fatal(r)
			}
			b, err := os.ReadFile(filepath.Join(work, "sessions", q.SessionID, r.ScreenshotPath))
			if err != nil {
				t.Fatal(err)
			}
			img, err := png.DecodeConfig(bytes.NewReader(b))
			if err != nil || img.Width != 320 || img.Height != 180 {
				t.Fatal("invalid diagnostic")
			}
		}
		previous := portal.actions.Load()
		again, err := c.AttachOrStartJob(t.Context(), q)
		if err != nil || again.Workflow == nil || again.Workflow.Outcome != r.Outcome || portal.actions.Load() != previous {
			t.Fatal("reattachment dispatched again", err)
		}
	}
	if portal.tabs.Load() != 1 || portal.actions.Load() != 6 || portal.blocked.Load() != 2 || portal.continued.Load() != 2 {
		t.Fatalf("tabs=%d actions=%d blocked=%d allowed=%d", portal.tabs.Load(), portal.actions.Load(), portal.blocked.Load(), portal.continued.Load())
	}
}

func TestGuestReplayRejectsUnreviewedRequestsBeforeAllocatingTab(t *testing.T) {
	c, portal, _ := replayGuest(t)
	q := replayFixture(t, c, replayPortal, nil)
	for _, alter := range []func(*ExecRequest){
		func(x *ExecRequest) { x.Skill.Args = []string{"foo"} },
		func(x *ExecRequest) { x.Skill.Env = map[string]string{"INFO": "bar"} },
		func(x *ExecRequest) { x.Stdin = []byte(`{"quarter":"2026-Q5"}`) },
		func(x *ExecRequest) { x.TargetDomains = []string{"elsewhere.example.org"} },
		func(x *ExecRequest) { x.OperationID = "" },
		func(x *ExecRequest) {
			x.BrowserWorkflow = false
			x.OperationID = ""
			x.RunID = ""
			x.TargetDomains = nil
		},
	} {
		x := q
		skill := *q.Skill
		x.Skill = &skill
		alter(&x)
		if _, err := c.AttachOrStartJob(t.Context(), x); !errors.Is(err, api.ErrInvalid) && !errors.Is(err, api.ErrForbidden) {
			t.Fatal("unexpected acceptance", err)
		}
	}
	for _, request := range []ExecRequest{
		replayFixture(t, c, "http://127.0.0.1:4200/portal", nil),
		replayFixture(t, c, replayPortal, func(files map[string]string) { files[flow.ScriptPath] += "# changed\n" }),
		replayFixture(t, c, replayPortal, func(files map[string]string) { files["references/extra.json"] = "{}" }),
	} {
		if _, err := c.AttachOrStartJob(t.Context(), request); !errors.Is(err, api.ErrForbidden) {
			t.Fatal("unreviewed archive or loopback accepted", err)
		}
	}
	if portal.tabs.Load() != 0 {
		t.Fatal("unexpected browser allocation")
	}
	ordinary, err := c.ExecCommand(t.Context(), ExecRequest{SessionID: q.SessionID, AgentID: q.AgentID, AgentVersion: q.AgentVersion, Key: "ordinary", Argv: []string{"/bin/sh", "-c", `echo '{"failed_step":3}';exit 75`}}, nil)
	if err != nil || ordinary.ExitCode == nil || *ordinary.ExitCode != 75 || ordinary.Workflow != nil {
		t.Fatal("ordinary exit code fabricated workflow", err)
	}
}

func TestGuestReplayChecksPostconditionsBeforeRecordingStep(t *testing.T) {
	for _, tc := range []struct {
		name            string
		edit            func(*flow.Step)
		expectedActions int32
	}{
		{"precondition", func(s *flow.Step) { s.URL = replayPortal + "/another-page" }, 2},
		{"url", func(s *flow.Step) { s.PostCondition.URLPattern = replayPortal + "/another-page" }, 3},
		{"status", func(s *flow.Step) { s.PostCondition.Status = 201 }, 3},
		{"landmark", func(s *flow.Step) { s.PostCondition.Landmark = &flow.SelectorBundle{ID: "absent"} }, 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, portal, _ := replayGuest(t)
			q := replayFixture(t, c, replayPortal, func(files map[string]string) {
				m, err := flow.ParseManifest([]byte(files[flow.ManifestPath]))
				if err != nil {
					t.Fatal(err)
				}
				tc.edit(&m.Steps[2])
				updated, err := flow.SkillFiles(m)
				if err != nil {
					t.Fatal(err)
				}
				maps.Copy(files, updated)
			})
			job, err := c.ExecCommand(t.Context(), q, nil)
			if err != nil || job.ExitCode == nil || *job.ExitCode != flow.ExitDOMDrift || job.Workflow == nil || job.Workflow.FailedStep != 3 || job.Workflow.CompletedSteps != 2 || len(job.Workflow.Trace) != 2 {
				t.Fatalf("unexpected drift receipt %+v, %v", job, err)
			}
			if n := portal.actions.Load(); n != tc.expectedActions {
				t.Fatalf("expected %d dispatched actions, got %d", tc.expectedActions, n)
			}
			if job.Workflow.ActionUnconfirmed != (tc.expectedActions == 3) {
				t.Fatal("recovery must distinguish an unconfirmed effect from a missing target")
			}
		})
	}
}
