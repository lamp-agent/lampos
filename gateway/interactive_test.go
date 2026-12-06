package gateway

import (
	"bufio"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/store"
)

func TestNeutralStreamResumesWithoutExposingPrivateJournal(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	owner := api.Scope{TenantID: "tenant", UserID: "subject"}
	foreign := api.Scope{TenantID: "another", UserID: owner.UserID}
	mem := store.NewMemory()
	_, session, err := mem.EnsureDot(ctx, owner)
	if err != nil {
		t.Fatal(err)
	}
	run, err := mem.CreateRun(ctx, store.Run{Owner: owner, SessionID: session.ID, Input: json.RawMessage(`{}`)})
	if err != nil {
		t.Fatal(err)
	}
	claim, err := mem.ClaimRun(ctx, "runtime-a", time.Minute)
	if err != nil || claim == nil {
		t.Fatalf("claim: %v", err)
	}
	stored := []store.RunEvent{
		{Type: "assistant.thinking.delta", Data: json.RawMessage(`{"text":"Public summary","reasoning_content":"private"}`)},
		{Type: "model.private", Data: json.RawMessage(`{"text":"private"}`)},
		{Type: "tool.call", Data: json.RawMessage(`{"call_id":"c","tool_name":"lookup"}`)},
		{Type: "agent.tool.started", Data: json.RawMessage(`{"call_id":"c","tool_name":"lookup"}`)},
		{Type: "agent.interaction.hitl_required", Data: json.RawMessage(`{"kind":"hitl_required","interaction_id":"ordinary","call_id":"c","tool_name":"lookup","risk_reason":"uncertain_effect_requires_reconciliation","allowed_decisions":["REJECT"],"severity":"HIGH","security_warning":"private"}`)},
		{Type: "agent.interaction.hitl_required", Data: json.RawMessage(`{"kind":"hitl_required","interaction_id":"ifc","call_id":"p","tool_name":"publish","proposed_args":{"label":"review"},"risk_reason":"UNALIGNED_INJECTION_SUSPECTED","severity":"LOW","security_warning":"private","allowed_decisions":["REJECT"]}`)},
		{Type: "agent.plan.updated", Data: json.RawMessage(`{"revision":3,"goal":{"trace":"private"},"items":[{"item_id":"first","outcome_note":"done","internal":"private"}]}`)},
		{Type: "swarm.updated", Data: json.RawMessage(`{"swarm_group_id":"group","members":[{"task_key":"first","summary_text":"ready","detail_artifact_uri":"https://private/report","passport":"private","status":{"trace":"private"}}]}`)},
		{Type: "agent.preview.ready", Data: json.RawMessage(`{"port":5173,"label":"Site","url":"private","preview_id":"forged"}`)},
		{Type: "turn.completed", Data: json.RawMessage(`{"text":"done","event_id":"canonical"}`)},
	}
	for _, event := range stored {
		if err := mem.AppendRunEvent(ctx, *claim, event); err != nil {
			t.Fatal(err)
		}
	}
	secret := strings.Repeat("s", 32)
	back := httptest.NewServer((&service{roles: Roles{Harness: true}, config: Config{internalOnly: true}, repo: mem, runs: mem, workbenchHistory: mem, internalToken: secret}).handler(func() bool { return true }))
	t.Cleanup(back.Close)
	brain, err := newBrainClient(back.URL, secret)
	if err != nil {
		t.Fatal(err)
	}
	edge := &service{roles: Roles{Gateway: true}, brain: brain, access: &access{keys: []credentials{
		{owner: owner, digest: sha256.Sum256([]byte("user"))}, {owner: foreign, digest: sha256.Sum256([]byte("foreign"))},
	}}}
	front := httptest.NewServer(edge.handler(func() bool { return true }))
	t.Cleanup(edge.close)
	t.Cleanup(front.Close)
	path := agentAPIPrefix + "/sessions/" + session.ID
	for _, suffix := range []string{"", "/events", "/stream", "/queue", "/runs?status=WAITING_USER_INPUT"} {
		requestAPI(t, front.Config.Handler, "GET", path+suffix, "foreign", "", "", 404)
	}
	requestAPI(t, front.Config.Handler, "POST", agentAPIPrefix+"/runs/"+run.ID+"/cancel?clear_queue=true", "foreign", "", "", 404)
	requestAPI(t, front.Config.Handler, "POST", agentAPIPrefix+"/runs/"+run.ID+"/cancel?clear_queue=oops", "user", "", "", 400)
	requestAPI(t, front.Config.Handler, "POST", path+"/steer", "user", `{"text":"guide"}`, "", 400)
	req, err := http.NewRequestWithContext(ctx, "GET", front.URL+path+"/stream?after_seq=0", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer user")
	req.Header.Set("Last-Event-ID", "2")
	res, err := front.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if res.StatusCode != 200 {
		t.Fatalf("SSE: %d", res.StatusCode)
	}
	cursor := uint64(2)
	want := []string{"agent.thinking.delta", "agent.stream.cursor", "agent.tool.proposed", "agent.tool.started", "agent.interaction.hitl_required", "agent.interaction.hitl_required", "agent.plan.updated", "agent.swarm.updated", "agent.preview.ready", "agent.run.completed"}
	scan := bufio.NewScanner(res.Body)
	var id, name string
	for scan.Scan() {
		line := scan.Text()
		switch {
		case strings.HasPrefix(line, "id: "):
			id = strings.TrimPrefix(line, "id: ")
		case strings.HasPrefix(line, "event: "):
			name = strings.TrimPrefix(line, "event: ")
		case strings.HasPrefix(line, "data: "):
			cursor++
			var wire workbenchStreamEvent
			raw := strings.TrimPrefix(line, "data: ")
			if json.Unmarshal([]byte(raw), &wire) != nil || strings.Contains(raw, "private") || name != want[cursor-3] || wire.Type != name || wire.SessionID != session.ID || wire.RunID != run.ID || wire.Seq != cursor || id != strconv.FormatUint(cursor, 10) {
				t.Fatalf("event %d: %s", cursor, raw)
			}
			switch wire.Type {
			case "agent.plan.updated":
				if !strings.Contains(string(wire.Data), `"outcome_note":"done"`) {
					t.Fatalf("plan summary: %s", wire.Data)
				}
			case "agent.swarm.updated":
				if !strings.Contains(string(wire.Data), `"summary_text":"ready"`) {
					t.Fatalf("member summary: %s", wire.Data)
				}
			case "agent.preview.ready":
				if !strings.Contains(string(wire.Data), `"preview_id":"`+id+`"`) {
					t.Fatalf("preview receipt: %s", wire.Data)
				}
			case "agent.thinking.delta":
				if string(wire.Data) != `{"text":"Public summary"}` {
					t.Fatalf("summary: %s", wire.Data)
				}
			case "agent.stream.cursor":
				if len(wire.Data) != 0 {
					t.Fatalf("cursor data: %s", wire.Data)
				}
			case "agent.run.completed":
				if !strings.Contains(string(wire.Data), `"event_id":"canonical"`) {
					t.Fatalf("missing canonical event: %s", wire.Data)
				}
				return
			case "agent.interaction.hitl_required":
				if !strings.Contains(string(wire.Data), `"allowed_decisions":["REJECT"]`) {
					t.Fatalf("lost restricted decisions: %s", wire.Data)
				}
				var prompt store.Interaction
				if err := json.Unmarshal(wire.Data, &prompt); err != nil {
					t.Fatal(err)
				}
				if cursor == 7 {
					if prompt.InteractionID != "ordinary" || prompt.Severity != "" || prompt.SecurityWarning != "" {
						t.Fatalf("ordinary approval showed a forged warning: %s", wire.Data)
					}
				} else if prompt.InteractionID != "ifc" || prompt.CallID != "p" || prompt.RiskReason != api.IFCIntentReason ||
					prompt.Severity != "HIGH" || prompt.SecurityWarning != api.IFCWarning || string(prompt.ProposedArgs) != `{"label":"review"}` {
					t.Fatalf("missing scoped IFC action details: %s", wire.Data)
				}
			}
		}
	}
	t.Fatalf("stream stopped at %d: %v", cursor, scan.Err())
}

func TestNeutralPostgresQuestionQueueAndRecovery(t *testing.T) {
	questionStarted := make(chan struct{})
	questionHold, returnQuestion := context.WithCancel(t.Context())
	defer returnQuestion()
	var questionRequests atomic.Int32
	model := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request struct {
			Stream   bool
			Messages []struct {
				Role, Content string
				CallID        string `json:"tool_call_id"`
			}
		}
		if r.Method != http.MethodPost || r.URL.Path != "/v1/chat/completions" || json.NewDecoder(r.Body).Decode(&request) != nil || !request.Stream || len(request.Messages) == 0 {
			http.Error(w, "expected a streaming chat request", http.StatusBadRequest)
			return
		}
		// A worker may lose its lease after inference but before the model
		// checkpoint commits. The same conversation must yield the same question.
		last := request.Messages[len(request.Messages)-1]
		w.Header().Set("Content-Type", "text/event-stream")
		switch {
		case last.Role == "user" && last.Content == "Pick for me":
			if questionRequests.Add(1) == 1 {
				close(questionStarted)
				select {
				case <-questionHold.Done():
				case <-r.Context().Done():
					return
				}
			}
			const question = `{"question":"Which option?","options":[{"id":"one","label":"First"}],"allow_multiple":false,"allow_freeform":false}`
			fmt.Fprintf(w, "data: {\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"pick\",\"type\":\"function\",\"function\":{\"name\":\"ask_user\",\"arguments\":%q}}]},\"finish_reason\":\"tool_calls\"}]}\n\ndata: [DONE]\n\n", question)
			return
		case last.Role == "tool" && last.CallID == "pick":
			var answer struct {
				Status string
				IDs    []string `json:"option_ids"`
			}
			if json.Unmarshal([]byte(last.Content), &answer) != nil || answer.Status != "ANSWERED" || len(answer.IDs) != 1 || answer.IDs[0] != "one" {
				t.Errorf("unexpected question result: %s", last.Content)
				http.Error(w, "invalid question result", http.StatusBadRequest)
				return
			}
		case last.Role == "user" && last.Content == "follow up":
		default:
			t.Errorf("unexpected model turn: role=%q content=%q", last.Role, last.Content)
			http.Error(w, "unexpected conversation", http.StatusBadRequest)
			return
		}
		fmt.Fprint(w, "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"done\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n")
	}))
	t.Cleanup(model.Close)
	base, ownerToken, foreignToken := newSplitAgentFixture(t, model.URL)
	owner, foreign := splitAgentClient{t, base, ownerToken}, splitAgentClient{t, base, foreignToken}
	const agentID = "interactive-test"
	const agents = agentAPIPrefix + "/agents"
	owner.request("POST", agents, "", map[string]any{"agent_id": agentID, "visibility": "PRIVATE", "archetype": "TASK_SPECIALIST", "version": map[string]any{"system_prompt": "Choose an option", "model_role_overrides": map[string]string{"chat": "subagent.worker"}}}, nil, 201)
	var first agentRunReceipt
	owner.request("POST", agents+"/"+agentID+"/messages", "first", map[string]string{"text": "Pick for me"}, &first, 202)
	path := agentAPIPrefix + "/sessions/" + first.Session
	runPath := agentAPIPrefix + "/runs/" + first.Run
	if first.Run == "" || first.Stream != path+"/stream" {
		t.Fatalf("receipt: %+v", first)
	}
	select {
	case <-questionStarted:
	case <-time.After(15 * time.Second):
		t.Fatal("initial question did not reach the model")
	}
	db, err := sql.Open("postgres", os.Getenv("LAMP_POSTGRES_DSN"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	expired, err := db.ExecContext(t.Context(), "UPDATE agent_runs SET lease_expires_at=to_timestamp(0) WHERE id=$1 AND session_id=$2 AND status='RUNNING'", first.Run, first.Session)
	if err != nil {
		t.Fatal(err)
	}
	if n, err := expired.RowsAffected(); err != nil || n != 1 {
		t.Fatalf("could not expire the in-flight question lease: affected=%d err=%v", n, err)
	}
	// Return the original inference under its expired fence so its result
	// cannot checkpoint. The next worker must repeat the unanswered question.
	returnQuestion()
	wait := func(id string, want store.RunStatus) store.Run {
		t.Helper()
		deadline := time.Now().Add(15 * time.Second)
		for {
			var r store.Run
			owner.request("GET", agentAPIPrefix+"/runs/"+id, "", nil, &r, 200)
			if r.Status == want {
				return r
			}
			if r.Status != store.RunRunning && r.Status != store.RunQueued || time.Now().After(deadline) {
				t.Fatalf("run %s: status=%s error=%s, want %s", id, r.Status, r.LastError, want)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	parked := wait(first.Run, store.RunWaitingUserInput)
	if questionRequests.Load() < 2 {
		t.Fatal("question parked without replaying the lost model response")
	}
	if parked.Interaction == nil || parked.Interaction.CallID != "pick" {
		t.Fatalf("no pending question: %+v", parked.Interaction)
	}
	var queued struct {
		QueueID string `json:"queue_id"`
		RunID   string `json:"run_id"`
	}
	body := map[string]string{"text": "follow up", "response_directives": "Answer briefly"}
	owner.request("POST", path+"/queue", "next", body, &queued, 202)
	if queued.QueueID == "" || queued.QueueID != queued.RunID {
		t.Fatalf("queue receipt: %+v", queued)
	}
	var automatic agentRunReceipt
	owner.request("POST", path+"/messages", "later", map[string]string{"text": "later"}, &automatic, 202)
	var item store.QueueItem
	owner.request("PATCH", path+"/queue/"+automatic.Run, "", map[string]any{"text": "first instead", "position": 1}, &item, 200)
	var pending []store.QueueItem
	owner.request("GET", path+"/queue", "", nil, &pending, 200)
	if len(pending) != 2 || pending[0].ID != automatic.Run || pending[0].Position != 1 || pending[0].Text != "first instead" || pending[1].ID != queued.QueueID {
		t.Fatalf("queue order: %+v", pending)
	}
	owner.request("DELETE", path+"/queue/"+automatic.Run, "", nil, nil, 204)
	foreign.request("GET", path+"/queue", "", nil, nil, 404)
	foreign.request("POST", path+"/messages", "foreign", body, nil, 404)
	var waiting []store.Run
	owner.request("GET", path+"/runs?status=WAITING_USER_INPUT&limit=1", "", nil, &waiting, 200)
	if len(waiting) != 1 || waiting[0].ID != first.Run || waiting[0].Interaction == nil {
		t.Fatalf("parked input hidden by backlog: %+v", waiting)
	}
	var tasks []workbenchSession
	owner.request("GET", "/v1/subsessions", "", nil, &tasks, 200)
	if len(tasks) != 1 || tasks[0].ID != first.Session || tasks[0].PendingApprovalRun == nil || tasks[0].PendingApprovalRun.Interaction == nil || tasks[0].PendingApprovalRun.ID != first.Run {
		t.Fatalf("task list lost parked interaction behind the queue: %+v", tasks)
	}
	reply := store.InteractionDecision{InteractionID: parked.Interaction.InteractionID, CallID: "pick", Selected: []string{"one"}}
	foreign.request("POST", runPath+"/respond", "", reply, nil, 404)
	stale := reply
	stale.InteractionID = newUUID()
	owner.request("POST", runPath+"/respond", "", stale, nil, 409)
	owner.request("POST", runPath+"/respond", "", reply, nil, 200)
	owner.request("POST", runPath+"/respond", "", reply, nil, 200)
	wait(first.Run, store.RunCompleted)
	wait(queued.RunID, store.RunCompleted)
	var history []eventInfo
	owner.request("GET", path+"/events", "", nil, &history, 200)
	users := []string{}
	var assistantIDs []string
	for _, e := range history {
		if e.Role == api.User {
			users = append(users, e.Text)
		}
		if e.Role == api.Assistant && e.Text == "done" {
			assistantIDs = append(assistantIDs, e.ID)
		}
	}
	if strings.Join(users, "/") != "Pick for me/follow up" || len(assistantIDs) != 2 {
		t.Fatalf("canonical turns: users %q, assistant events %q", users, assistantIDs)
	}
	// Both final texts are identical. Canonical IDs, unlike text matching,
	// identify the assistant message for each run on replay.
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, "GET", base+first.Stream, nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+ownerToken)
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	scan := bufio.NewScanner(res.Body)
	completed := 0
	for scan.Scan() {
		data, ok := strings.CutPrefix(scan.Text(), "data: ")
		if !ok {
			continue
		}
		var e workbenchStreamEvent
		if err := json.Unmarshal([]byte(data), &e); err != nil {
			res.Body.Close()
			t.Fatal(err)
		}
		if e.Type != "agent.run.completed" {
			continue
		}
		var final struct {
			EventID string `json:"event_id"`
		}
		if err := json.Unmarshal(e.Data, &final); err != nil || final.EventID != assistantIDs[completed] {
			res.Body.Close()
			t.Fatalf("unlinked completion for %s: %s", e.RunID, e.Data)
		}
		completed++
		if completed == len(assistantIDs) {
			break
		}
	}
	res.Body.Close()
	if completed != 2 {
		t.Fatalf("missing completion replay: %d, %v", completed, scan.Err())
	}
	owner.request("DELETE", path, "", nil, nil, 204)
	var archived sessionInfo
	owner.request("GET", path, "", nil, &archived, 200)
	if archived.ID != first.Session || archived.Status != "ARCHIVED" {
		t.Fatalf("archive: %+v", archived)
	}
	foreign.request("GET", path, "", nil, nil, 404)
	owner.request("POST", path+"/messages", "archived", body, nil, 404)
}
