package app

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestBFFCanvasAndMediaPresentation(t *testing.T) {
	const base = "/v1/agent-api/sessions/session"
	const doc = "/v1/agent-api/canvases/doc"
	const label = "private-document-bytes"
	var signed atomic.Int32
	var inaccessible atomic.Bool
	gw := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer owner" || inaccessible.Load() {
			http.Error(w, "unavailable", 403)
			return
		}
		switch r.URL.Path {
		case base:
			w.Header().Set("X-Lamp-Authorization-TTL-Ms", "unbounded")
			writeJSON(w, map[string]any{"id": "session", "viewer": map[string]string{"tenant_id": "tenant", "user_id": "user"}})
		case doc:
			if r.URL.Query().Get("session_id") != "session" {
				http.Error(w, "wrong document scope", 404)
				return
			}
			if r.Method == http.MethodPut {
				if r.Header.Get("If-Match") != `"3"` {
					http.Error(w, "wrong precondition", 409)
					return
				}
				var body struct{ Content string }
				if json.NewDecoder(r.Body).Decode(&body) != nil || body.Content != "restore version 2" {
					t.Error("save did not preserve user bytes")
				}
				writeJSON(w, map[string]int{"current_revision": 4})
				return
			}
			revision := 3
			if r.URL.Query().Get("revision") == "2" {
				revision = 2
			}
			writeJSON(w, map[string]any{"canvas_id": "doc", "session_id": "session", "title": "Working notes", "kind": "markdown", "content": label + strconv.Itoa(revision), "current_revision": revision})
		case doc + "/revisions":
			if r.URL.Query().Get("session_id") != "session" {
				t.Error("missing history scope")
			}
			writeJSON(w, map[string]any{"revisions": []int{3, 2}})
		case base + "/artifacts/pic":
			writeJSON(w, map[string]any{"artifact_id": "pic", "mime_type": "image/png", "size_bytes": 44, "width": 3, "height": 2, "url": "https://should-never-appear.test"})
		case base + "/artifacts/pic/access":
			writeJSON(w, map[string]any{"url": fmt.Sprintf("https://media.test/render?ticket=%d", signed.Add(1)), "expires_at": time.Now().Add(time.Minute)})
		case base + "/messages":
			var req struct {
				Selection struct {
					ID   string `json:"canvas_id"`
					Base int    `json:"base_revision"`
					Text string `json:"selected_text"`
				} `json:"canvas_selection"`
				Directives string `json:"response_directives"`
			}
			if json.NewDecoder(r.Body).Decode(&req) != nil || req.Selection.ID != "doc" || req.Selection.Base != 2 || req.Selection.Text != "text" || !strings.Contains(req.Directives, "lamp-canvas") {
				t.Error("selection missing from submission", req)
			}
			writeJSON(w, map[string]string{"run_id": "run"})
		case base + "/stream":
			w.Header().Set("X-Lamp-Authorization-TTL-Ms", "unbounded")
			w.Header().Set("Content-Type", "text/event-stream")
			a, _ := json.Marshal(neutralEvent{Seq: 1, Type: "agent.message.delta", Session: "session", Run: "run", Data: json.RawMessage(`{"step":1,"text":"<lamp-canvas id='doc' revision='2'/><lamp-media kind='image' id='pic' />"}`)})
			b, _ := json.Marshal(neutralEvent{Seq: 2, Type: "agent.canvas.user_updated", Session: "session", Data: json.RawMessage(`{"current_revision":3,"canvas_id":"doc","content":"must-not-persist"}`)})
			fmt.Fprintf(w, "id: 1\nevent: agent.message.delta\ndata: %s\n\nid: 2\nevent: agent.canvas.user_updated\ndata: %s\n\n", a, b)
			http.NewResponseController(w).Flush()
			<-r.Context().Done()
		default:
			t.Errorf("unexpected RPC %s", r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	defer gw.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
	defer cancel()
	bff, err := Open(ctx, Config{GatewayURL: gw.URL, ViewDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer bff.Close()
	app := httptest.NewServer(bff)
	defer app.Close()
	call := func(method, path, body, etag string, want int) []byte {
		t.Helper()
		r, e := http.NewRequestWithContext(ctx, method, app.URL+path, strings.NewReader(body))
		if e != nil {
			t.Fatal(e)
		}
		r.Header.Set("Authorization", "Bearer owner")
		if etag != "" {
			r.Header.Set("If-Match", etag)
		}
		r.Header.Set("Content-Type", "application/json")
		resp, e := app.Client().Do(r)
		if e != nil {
			t.Fatal(e)
		}
		defer resp.Body.Close()
		data, e := io.ReadAll(resp.Body)
		if e != nil || resp.StatusCode != want {
			t.Fatal(path, resp.Status, string(data), e)
		}
		return data
	}
	r, _ := http.NewRequestWithContext(ctx, "GET", app.URL+"/bff/v1/sessions/session/stream", nil)
	r.Header.Set("Authorization", "Bearer owner")
	resp, err := app.Client().Do(r)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	sc := bufio.NewScanner(resp.Body)
	slots := map[string]string{}
	paths := map[string]string{}
	updated := false
	for (len(paths) < 2 || !updated) && sc.Scan() {
		line := sc.Text()
		if !strings.HasPrefix(line, "data: ") {
			continue
		}
		var ev UIEvent
		if err = json.Unmarshal([]byte(line[6:]), &ev); err != nil {
			t.Fatal(err)
		}
		if strings.Contains(line, "ticket=") || strings.Contains(line, label) || strings.Contains(line, "must-not-persist") || strings.Contains(line, "should-never-appear") {
			t.Fatal("private data in durable UI event", line)
		}
		var d struct {
			Slot      string `json:"slot_id"`
			Kind      string `json:"kind"`
			Component string `json:"component_type"`
			Props     struct {
				Width, Height, Revision int
				Current                 int    `json:"current_revision"`
				Path                    string `json:"access_path"`
			} `json:"props"`
		}
		if json.Unmarshal(ev.Data, &d) != nil {
			t.Fatal(line)
		}
		switch ev.Type {
		case "ui.slot.skeleton":
			slots[d.Slot] = d.Kind
		case "ui.canvas.user_updated":
			updated = ev.Run == "" && strings.Contains(string(ev.Data), `"canvas_id":"doc"`)
		case "ui.slot.ready":
			if d.Component == "image" && slots[d.Slot] == "media" && d.Props.Width == 3 && d.Props.Height == 2 || d.Component == "canvas" && slots[d.Slot] == "canvas" && d.Props.Revision == 2 && d.Props.Current == 3 {
				paths[d.Component] = d.Props.Path
			} else {
				t.Fatal("unbound card", line)
			}
		}
	}
	if sc.Err() != nil || len(paths) != 2 || !updated || signed.Load() != 0 {
		t.Fatal("incomplete hydration or eagerly signed", paths, updated, signed.Load(), sc.Err())
	}
	if b := call("GET", paths["canvas"], "", "", 200); !strings.Contains(string(b), label+"2") {
		t.Fatal("incorrect initial revision", string(b))
	}
	for i := 1; i <= 2; i++ {
		if b := call("GET", paths["image"], "", "", 200); !strings.Contains(string(b), fmt.Sprintf("ticket=%d", i)) {
			t.Fatal("display did not obtain a fresh permit", string(b))
		}
	}
	const edit = "/bff/v1/canvases/doc?session_id=session"
	call("GET", "/bff/v1/canvases/doc/revisions?session_id=session", "", "", 200)
	call("PUT", edit, `{"content":"restore version 2"}`, `"2"`, 409)
	call("PUT", edit, `{"content":"restore version 2"}`, `"3"`, 200)
	call("POST", "/bff/v1/sessions/session/messages", `{"text":"shorten it","canvas_selection":{"canvas_id":"doc","base_revision":2,"start_line":1,"end_line":1,"selected_text":"text"}}`, "", 200)
	inaccessible.Store(true)
	call("GET", paths["canvas"], "", "", 403)
	call("GET", paths["image"], "", "", 403)
}
