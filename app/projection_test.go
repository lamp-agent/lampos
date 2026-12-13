package app

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestMissionProjectionKeepsOnlyPresentationFields(t *testing.T) {
	for _, tc := range []struct{ event, data, expected string }{
		{"agent.interaction.hitl_required", `{"kind":"hitl_required","interaction_id":"i","call_id":"c","tool_name":"publish","risk_reason":"TAINTED_UNTRUSTED_EGRESS_EXFILTRATION_RISK","proposed_args":{"text":"SENSITIVE"},"security_warning":"SENSITIVE","severity":"LOW"}`, "SECURITY WARNING"},
		{"agent.plan.updated", `{"revision":2,"goal":"Review orders","items":[{"item_id":"lookup","status":"completed","outcome_note":"Done","hidden":"SENSITIVE"}]}`, "outcome_note"},
		{"agent.swarm.updated", `{"swarm_group_id":"team","members":[{"task_key":"lookup","summary_text":"Done","passport":"SENSITIVE","detail_artifact_uri":"https://SENSITIVE/report"}]}`, "summary_text"},
		{"agent.preview.ready", `{"preview_id":"43","port":5173,"label":"Demo","url":"https://SENSITIVE/"}`, "preview_id"},
		{"agent.workspace.checkpoint", `{"checkpoint_id":"c","seq_no":5,"step_no":1,"files_changed_count":2,"manifest_digest":"SENSITIVE","root":"SENSITIVE"}`, "files_changed_count"},
	} {
		t.Run(tc.event, func(t *testing.T) {
			e := neutralEvent{Seq: 1, Type: tc.event, Session: "s", Run: "r", Data: json.RawMessage(tc.data)}
			var cp checkpoint
			rows, changed, err := project(e, &cp)
			if err != nil || !changed || len(rows) != 1 || rows[0].Type != strings.Replace(tc.event, "agent.", "ui.", 1) ||
				rows[0].Run != "r" || rows[0].Session != "s" || !strings.Contains(string(rows[0].Data), tc.expected) || strings.Contains(string(rows[0].Data), "SENSITIVE") {
				t.Fatalf("projection=%+v changed=%v err=%v", rows, changed, err)
			}
			if replay, changed, err := project(e, &cp); err != nil || changed || len(replay) != 0 {
				t.Fatalf("duplicate replay=%+v changed=%v err=%v", replay, changed, err)
			}
		})
	}
}

func TestInheritedNarrativeUsesOnlyPublicText(t *testing.T) {
	var row fields
	if err := json.Unmarshal([]byte(`{"id":"e","session_id":"fork","source_session_id":"ancestor","role":"assistant","modality":"TEXT","text":"Read <lamp-card type=\"entity-detail\" ref=\"PRIVATE\"/> the summary.","private":"PRIVATE"}`), &row); err != nil {
		t.Fatal(err)
	}
	data, err := json.Marshal(displayHistory(row))
	if err != nil || !strings.Contains(string(data), "Read ") || !strings.Contains(string(data), " the summary.") || strings.Contains(string(data), "PRIVATE") {
		t.Fatal(string(data), err)
	}
}

func TestResumePreservesPendingCardFromCommittedToolStep(t *testing.T) {
	var cp checkpoint
	projectOne := func(typ string, step int, text string) []UIEvent {
		t.Helper()
		data, _ := json.Marshal(map[string]any{"step": step, "text": text})
		events, _, err := project(neutralEvent{Seq: cp.Source + 1, Type: "agent." + typ, Session: "s", Run: "r", Data: data}, &cp)
		if err != nil {
			t.Fatal(err)
		}
		return events
	}
	projectOne("model.started", 1, "")
	projectOne("message.delta", 1, `<lamp-card type="entity-detail" ref="case"/> `)
	projectOne("tool.proposed", 1, "")
	projectOne("model.started", 2, "")
	projectOne("message.delta", 2, "<lamp-file")
	events := projectOne("run.resuming", 2, "")
	if len(cp.Pending) != 1 || len(cp.Lexer) != 0 || len(events) != 2 || events[0].Type != "ui.slot.ready" || events[1].Type != "ui.run.resuming" {
		t.Fatal("resume failed to isolate the interrupted step", cp, events)
	}
}

func TestConcurrentStreamsDrainHydrationAndExcludePrivateReceipts(t *testing.T) {
	t.Run("shared upstream", func(t *testing.T) { concurrentProjection(t, "owner", 1) })
	t.Run("isolated credentials", func(t *testing.T) { concurrentProjection(t, "different-owner-token", 2) })
}

func concurrentProjection(t *testing.T, secondToken string, wantUpstreams int32) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	start := make(chan struct{})
	var clients, upstreams, calls atomic.Int32
	const private = "https://artifact.invalid/?ticket=SECRET_SENTINEL"
	business := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		select {
		case <-r.Context().Done():
			return
		case <-time.After(150 * time.Millisecond):
			writeJSON(w, map[string]any{"title": "lookup complete"})
		}
	}))
	defer business.Close()
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/agent-api/sessions/s":
			w.Header().Set("X-Lamp-Authorization-TTL-Ms", "unbounded")
			writeJSON(w, map[string]any{"id": "s", "viewer": map[string]string{"tenant_id": "t", "user_id": "u"}})
		case "/v1/agent-api/sessions/s/stream":
			w.Header().Set("X-Lamp-Authorization-TTL-Ms", "unbounded")
			if r.URL.Query().Get("after_seq") != "0" {
				t.Error("streams did not open from the same gateway position")
			}
			w.Header().Set("Content-Type", "text/event-stream")
			upstreams.Add(1)
			if err := http.NewResponseController(w).Flush(); err != nil {
				return
			}
			select {
			case <-start:
			case <-ctx.Done():
				return
			}
			var seq uint64
			send := func(typ string, data map[string]any) {
				seq++
				data["private_internal_field"] = private
				raw, _ := json.Marshal(data)
				env, _ := json.Marshal(neutralEvent{Seq: seq, Type: "agent." + typ, Session: "s", Run: "r", Data: raw})
				fmt.Fprintf(w, "id: %d\ndata: %s\n\n", seq, env)
			}
			send("model.started", map[string]any{"step": 1})
			send("message.delta", map[string]any{"step": 1, "text": "<lamp-media"})
			send("tool.proposed", map[string]any{"step": 1, "call_id": "call", "tool_name": "example", "args": private})
			send("tool.completed", map[string]any{"step": 1, "call_id": "call", "tool_name": "example", "result": map[string]string{"status": "REJECTED", "reason": private}})
			send("interaction.hitl_required", map[string]any{"kind": "hitl_required", "interaction_id": "i", "call_id": "c", "risk_reason": "UNALIGNED_INJECTION_SUSPECTED", "security_warning": private, "proposed_args": map[string]string{"secret": private}})
			send("interaction.resolved", map[string]any{"interaction_id": "i", "call_id": "c", "decision": "MODIFY_AND_APPROVE", "modified_args": private, "feedback": private})
			send("model.started", map[string]any{"step": 2})
			send("message.delta", map[string]any{"step": 2, "text": "<lamp-file"})
			send("run.status", map[string]any{"status": "CANCELED", "approval": map[string]string{"input": private}})
			send("steer.expired", map[string]any{"id": "steer", "status": "EXPIRED", "text": "unapplied"})
			send("model.started", map[string]any{"step": 3})
			send("message.delta", map[string]any{"step": 3, "text": `<lamp-card type="entity-detail" ref="card" />`})
			send("run.completed", map[string]any{"step": 3, "event_id": "e"})
			send("feedback.negative", map[string]any{"reason": "missed_context"})
			// End the upstream before the delayed business RPC returns.
		default:
			http.NotFound(w, r)
		}
	}))
	defer up.Close()
	a, err := Open(ctx, Config{GatewayURL: up.URL, ViewDir: t.TempDir(), BusinessRPCURL: business.URL})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	bff := httptest.NewServer(a)
	defer bff.Close()
	get := func(path, token string) ([]byte, error) {
		req, err := http.NewRequestWithContext(ctx, "GET", bff.URL+"/bff/v1/sessions/s/"+path, nil)
		if err != nil {
			return nil, err
		}
		req.Header.Set("Authorization", "Bearer "+token)
		resp, err := bff.Client().Do(req)
		if err != nil {
			return nil, err
		}
		defer resp.Body.Close()
		if resp.StatusCode != 200 {
			return nil, fmt.Errorf("unexpected HTTP %d", resp.StatusCode)
		}
		// Gate the publisher on two admitted browsers regardless of how many
		// authenticated subscriptions those browsers need at the gateway.
		if path == "stream" && clients.Add(1) == 2 {
			close(start)
		}
		return io.ReadAll(resp.Body)
	}
	type reply struct {
		body []byte
		err  error
	}
	results := make(chan reply, 2)
	for _, token := range []string{"owner", secondToken} {
		go func() { b, err := get("stream", token); results <- reply{b, err} }()
	}
	var snapshot page
	for range 2 {
		got := <-results
		if got.err != nil {
			t.Fatal(got.err)
		}
		if strings.Contains(string(got.body), "SECRET_SENTINEL") {
			t.Fatal("SSE leaked a private field")
		}
		if !strings.Contains(string(got.body), `"severity":"HIGH"`) || !strings.Contains(string(got.body), "SECURITY WARNING") {
			t.Fatal("SSE lost the approval warning")
		}
		var evs []UIEvent
		sc := bufio.NewScanner(strings.NewReader(string(got.body)))
		for sc.Scan() {
			data, ok := strings.CutPrefix(sc.Text(), "data: ")
			if !ok {
				continue
			}
			var e UIEvent
			if err = json.Unmarshal([]byte(data), &e); err != nil {
				t.Fatal(err)
			}
			if e.Seq != uint64(len(evs)+1) {
				t.Fatal("duplicate or missing view event", e)
			}
			evs = append(evs, e)
		}
		if err = sc.Err(); err != nil {
			t.Fatal(err)
		}
		if snapshot.Events == nil {
			raw, err := get("view", "owner")
			if err != nil {
				t.Fatal(err)
			}
			if strings.Contains(string(raw), "SECRET_SENTINEL") || strings.Contains(string(raw), "missed_context") {
				t.Fatal("view leaked a private field")
			}
			if err = json.Unmarshal(raw, &snapshot); err != nil {
				t.Fatal(err)
			}
		}
		if !reflect.DeepEqual(evs, snapshot.Events) {
			t.Fatal("stream did not drain the complete snapshot", len(evs), len(snapshot.Events))
		}
	}
	var expired, rejected, skeleton, fallback, hydrated int
	for _, e := range snapshot.Events {
		switch e.Type {
		case "ui.feedback.negative":
			t.Fatal("run feedback appeared in the presentation stream")
		case "ui.slot.skeleton":
			skeleton++
		case "ui.slot.ready":
			var p struct {
				Component string `json:"component_type"`
			}
			_ = json.Unmarshal(e.Data, &p)
			switch p.Component {
			case "fallback":
				fallback++
			case "business":
				hydrated++
			}
		case "ui.steer.expired":
			expired++
		case "ui.tool.completed":
			var p struct{ Result map[string]string }
			_ = json.Unmarshal(e.Data, &p)
			if len(p.Result) == 1 && p.Result["status"] == "REJECTED" {
				rejected++
			}
		}
	}
	if skeleton != 3 || fallback != 2 || hydrated != 1 || expired != 1 || rejected != 1 || calls.Load() != 1 {
		t.Fatal(skeleton, fallback, hydrated, expired, rejected, calls.Load())
	}
	if upstreams.Load() != wantUpstreams {
		t.Fatalf("gateway subscriptions %d, want %d", upstreams.Load(), wantUpstreams)
	}
}
