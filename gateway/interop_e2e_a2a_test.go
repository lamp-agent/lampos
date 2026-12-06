package gateway

import (
	"encoding/json"
	"io"
	"slices"
	"strconv"
	"strings"
	"testing"
)

type peerPart struct {
	Type, Text string
	File       struct {
		URI  string
		MIME string `json:"mimeType"`
	}
	Data struct {
		InteractionID string `json:"interaction_id"`
		CallID        string `json:"call_id"`
		Question      string `json:"question"`
		Options       []struct{ ID, Label string }
		AllowFreeform bool `json:"allow_freeform"`
	}
}
type peerMessage struct {
	Role  string
	Parts []peerPart
}
type peerArtifact struct {
	Name      string
	Parts     []peerPart
	LastChunk bool
}
type peerTask struct {
	ID, SessionID string
	Status        struct {
		State   string
		Message peerMessage
	}
	Final     bool
	Artifact  *peerArtifact
	Artifacts []peerArtifact
	History   []peerMessage
}

func (c interopClient) rpcError(method, id string, params any) int {
	c.t.Helper()
	res := c.post(method, id, params, false, "", 200)
	defer res.Body.Close()
	var frame interopFrame
	if err := json.NewDecoder(io.LimitReader(res.Body, 1<<20)).Decode(&frame); err != nil || frame.ID != id || frame.Error == nil || frame.Result != nil {
		c.t.Fatalf("%s should return a JSON-RPC error: %v", method, err)
	}
	return frame.Error.Code
}

func peerFileSet(t *testing.T, items []peerArtifact, sid string) map[string]string {
	t.Helper()
	files := map[string]string{}
	for _, item := range items {
		for _, part := range item.Parts {
			if part.Type != "file" {
				continue
			}
			uri := part.File.URI
			if !item.LastChunk || files[uri] != "" {
				t.Fatal("duplicate or partial peer artifact")
			}
			switch {
			case strings.HasPrefix(uri, "lamp://sessions/"+sid+"/canvases/") && part.File.MIME == "text/markdown":
			case strings.HasPrefix(uri, "lamp://artifacts/") && part.File.MIME == "application/json":
			default:
				t.Fatal("unscoped peer resource or wrong MIME")
			}
			files[uri] = part.File.MIME
		}
	}
	if len(files) != 2 {
		t.Fatalf("expected both the Canvas and its offloaded JSON, received %d files", len(files))
	}
	return files
}

func TestInteropSplitA2AQuestionAndResubscribe(t *testing.T) {
	t.Setenv("LAMP_ENVELOPE_KEYS", `{"active":"fixture","keys":{"fixture":"AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8="}}`)
	f := newInteropFixture(t, true)
	const cardPath = interopA2APath + "/agent.json"
	f.a.request("GET", cardPath, "", nil, nil, 403, 404)
	f.enable()
	f.other.request("GET", cardPath, "", nil, nil, 403, 404)
	var card struct {
		Name, Description, URL, Version       string
		Capabilities                          struct{ Streaming, PushNotifications, StateTransitionHistory bool }
		Authentication                        struct{ Schemes []string }
		DefaultInputModes, DefaultOutputModes []string
		Skills                                []struct{ ID, Name string }
	}
	f.a.request("GET", cardPath, "", nil, &card, 200)
	if card.Name == "" || card.Description == "" || strings.Contains(card.Description, "Internal strategy fixture") || card.Version == "" || card.URL != f.a.base+interopA2APath ||
		!card.Capabilities.Streaming || !card.Capabilities.PushNotifications || !card.Capabilities.StateTransitionHistory ||
		!slices.Contains(card.Authentication.Schemes, "Bearer") || !slices.Contains(card.Authentication.Schemes, "ApiKey") ||
		!slices.Contains(card.DefaultInputModes, "text/plain") || !slices.Contains(card.DefaultOutputModes, "application/json") || len(card.Skills) == 0 {
		t.Fatal("invalid public Agent Card")
	}
	a := interopClient{splitAgentClient: f.a, path: interopA2APath}
	b := interopClient{splitAgentClient: f.b, path: interopA2APath}
	outsider := interopClient{splitAgentClient: f.other, path: interopA2APath}
	const taskID = "quarterly-review-1"
	send := func(part map[string]any) map[string]any {
		return map[string]any{"id": taskID, "message": map[string]any{"role": "user", "parts": []map[string]any{part}}}
	}
	var cursor string
	var pending peerPart
	var working bool
	a.stream("tasks/sendSubscribe", "request", send(map[string]any{"type": "text", "text": interopRequest}), "", func(frame interopFrame) {
		var event peerTask
		if json.Unmarshal(frame.Result, &event) != nil || event.ID != taskID || cursor != "" {
			t.Fatal("invalid initial task stream")
		}
		switch event.Status.State {
		case "submitted":
		case "working":
			working = true
		case "input-required":
			msg := event.Status.Message
			if !working || !event.Final || msg.Role != "agent" || len(msg.Parts) != 1 || msg.Parts[0].Type != "data" || frame.cursor == "" {
				t.Fatal("missing live working state, question or cursor")
			}
			cursor, pending = frame.cursor, msg.Parts[0]
		default:
			t.Fatal("unexpected state before answering:", event.Status.State)
		}
	})
	q := pending.Data
	start, err := strconv.ParseUint(cursor, 10, 64)
	if err != nil || start == 0 || q.InteractionID == "" || q.CallID != "action-0" || q.Question != interopQuestion || !q.AllowFreeform || len(q.Options) != 1 || q.Options[0].ID != "green" {
		t.Fatal("missing structured ask_user challenge")
	}
	get := map[string]any{"id": taskID, "historyLength": 10}
	outsider.post("tasks/get", "private", get, false, "", 403, 404).Body.Close()
	var parked peerTask
	b.rpc("tasks/get", "pending", get, &parked)
	if parked.ID != taskID || parked.Status.State != "input-required" || parked.SessionID == "" {
		t.Fatal("second gateway cannot see suspended task")
	}
	var runID string
	if err := f.db.QueryRowContext(t.Context(), `SELECT id FROM agent_runs WHERE session_id=$1 AND status='WAITING_USER_INPUT'`, parked.SessionID).Scan(&runID); err != nil {
		t.Fatal(err)
	}

	for i, url := range []string{"http://169.254.169.254/callback", "http://127.0.0.1:8080/hook", "https://127.0.0.1:8080/hook"} {
		code := b.rpcError("tasks/pushNotification/set", "blocked-"+strconv.Itoa(i), map[string]any{"id": taskID, "pushNotificationConfig": map[string]string{"url": url, "token": strings.Repeat("f", 32)}})
		if code != -32602 && code != -32008 {
			t.Fatalf("unexpected callback policy error %d", code)
		}
	}
	var registered int
	if err := f.db.QueryRowContext(t.Context(), `SELECT count(*) FROM a2a_push_configs WHERE run_id=$1`, runID).Scan(&registered); err != nil || registered != 0 {
		t.Fatal("rejected callback persisted", err)
	}
	// This private schema has no outbox dispatcher. A literal address takes
	// the validation-only path without DNS or any outbound HTTP connection.
	const endpoint = "https://93.184.216.34/events"
	signingMarker := strings.Repeat("fixture-marker", 3)
	checkPush := func(client interopClient, method, id string, params map[string]any, enabled bool) {
		t.Helper()
		var raw json.RawMessage
		client.rpc("tasks/pushNotification/"+method, id, params, &raw)
		var got struct {
			ID     string
			Config *struct{ URL string } `json:"pushNotificationConfig"`
		}
		if json.Unmarshal(raw, &got) != nil || got.ID != taskID || enabled != (got.Config != nil) || enabled && got.Config.URL != endpoint || strings.Contains(string(raw), signingMarker) || strings.Contains(string(raw), `"token"`) {
			t.Fatal("unexpected public push configuration")
		}
	}
	checkPush(a, "set", "register", map[string]any{"id": taskID, "pushNotificationConfig": map[string]string{"url": endpoint, "token": signingMarker}}, true)
	checkPush(b, "get", "check", map[string]any{"id": taskID}, true)
	reply := func(interaction string) map[string]any {
		return send(map[string]any{"type": "data", "data": map[string]string{"interaction_id": interaction, "call_id": q.CallID, "decision": "RESPOND", "freeform": interopAnswer}})
	}
	b.rpcError("tasks/send", "stale", reply(newUUID()))
	if f.model.calls.Load() != 1 {
		t.Fatal("stale decision restarted inference")
	}
	var completed peerTask
	b.rpc("tasks/send", "answer", reply(q.InteractionID), &completed)
	if completed.ID != taskID || completed.SessionID != parked.SessionID || completed.Status.State != "completed" {
		t.Fatalf("follow-up failed to resume the same task: %s", completed.Status.State)
	}
	files := peerFileSet(t, completed.Artifacts, parked.SessionID)
	var streamed []peerArtifact
	done := false
	a.stream("tasks/resubscribe", "resume", map[string]string{"id": taskID}, cursor, func(frame interopFrame) {
		var event peerTask
		if json.Unmarshal(frame.Result, &event) != nil || done || event.ID != taskID {
			t.Fatal("bad event on resumed task stream")
		}
		if frame.cursor != "" {
			n, err := strconv.ParseUint(frame.cursor, 10, 64)
			if err != nil || n <= start {
				t.Fatal("resubscribe replayed a consumed event")
			}
		}
		if event.Artifact != nil {
			streamed = append(streamed, *event.Artifact)
			return
		}
		switch event.Status.State {
		case "submitted", "working":
		case "completed":
			done = event.Final
		default:
			t.Fatal("unexpected resumed task state:", event.Status.State)
		}
	})
	if !done {
		t.Fatal("resubscribe did not emit completed")
	}
	for uri, mime := range peerFileSet(t, streamed, parked.SessionID) {
		if files[uri] != mime {
			t.Fatal("task and stream artifacts disagree")
		}
	}
	var final peerTask
	a.rpc("tasks/get", "history", get, &final)
	if final.ID != taskID || final.Status.State != "completed" || len(final.History) < 2 || final.History[0].Role != "user" || final.History[len(final.History)-1].Role != "agent" {
		t.Fatal("incomplete peer history")
	}
	var count int
	if err := f.db.QueryRowContext(t.Context(), `SELECT count(*) FROM agent_runs WHERE session_id=$1 AND id=$2 AND status='COMPLETED'`, parked.SessionID, runID).Scan(&count); err != nil || count != 1 {
		t.Fatal("suspended run not completed in place", err)
	}
	f.checkRun(4)
	var pendingNotifications, finalNotifications int
	if err := f.db.QueryRowContext(t.Context(), `SELECT count(*) FILTER(WHERE event_type='interaction.ask_user' AND payload#>>'{status,state}'='input-required'),
		count(*) FILTER(WHERE event_type='run.completed' AND payload#>>'{status,state}'='completed')
		FROM outbox_events WHERE run_id=$1 AND a2a_push_id IS NOT NULL AND payload->>'id'=$2
		AND endpoint='' AND strpos(payload::text,$3)=0`, runID, taskID, signingMarker).Scan(&pendingNotifications, &finalNotifications); err != nil || pendingNotifications != 1 || finalNotifications != 1 {
		t.Fatalf("unexpected push outbox receipts: question=%d completion=%d error=%v", pendingNotifications, finalNotifications, err)
	}
	checkPush(b, "set", "remove", map[string]any{"id": taskID, "pushNotificationConfig": nil}, false)
	checkPush(a, "get", "removed", map[string]any{"id": taskID}, false)
	f.cfg.A2AEnabled = false
	f.b.request("PUT", interopPolicyPath, "", f.cfg, nil, 200)
	a.post("tasks/get", "disabled", get, false, "", 403, 404).Body.Close()
}
