package gateway

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/canvas"
	"github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/api/rewind"
	host "github.com/lamp-agent/lampos/computer/hands"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/scheduler"
)

// The test carrier implements one literal command on its private volume.
// Hands still authorizes, journals and dispatches the actual computer job.
func (v *timelineTestVolume) Operate(ctx context.Context, r host.Resource, q hands.DesktopRequest) (hands.DesktopResult, error) {
	result, err := v.Mock.Operate(ctx, r, q)
	if err != nil || q.Command != "write-draft" {
		return result, err
	}
	if r.OwnerKey != hands.OwnerKey(v.owner) || r.Lane != hands.PersonalLane || !hands.ValidSessionID(q.SessionID) {
		return hands.DesktopResult{}, api.ErrForbidden
	}
	if q.Action != "exec" || len(q.Args) != 1 {
		return hands.DesktopResult{}, api.ErrInvalid
	}
	err = os.WriteFile(filepath.Join(v.sessions, q.SessionID, "draft.txt"), []byte(q.Args[0]), 0600)
	return hands.DesktopResult{Result: &hands.Result{Stdout: "draft written"}}, err
}

func TestGoldenTimelineWorkflow(t *testing.T) {
	const first = "Prepare the baseline manuscript."
	const second = "Revise the manuscript together."
	const originalFile = "baseline workspace\n"
	const editedFile = "revised workspace\n"
	lines := make([]string, 20)
	for i := range lines {
		lines[i] = fmt.Sprintf("draft line %02d", i+1)
	}
	baseline := strings.Join(lines, "\n")
	humanEdit := strings.Replace(baseline, lines[1], "Revised by the editor\nNew editor line", 1)
	merged := strings.Replace(humanEdit, lines[17], "Revised by the agent", 1)
	var canvasID atomic.Pointer[string]
	patchReady := make(chan struct{})
	releasePatch := make(chan struct{})
	abort := make(chan struct{})
	defer close(abort)
	var calls atomic.Int32
	model := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var q canvasModelRequest
		if r.URL.Path != "/v1/chat/completions" || json.NewDecoder(r.Body).Decode(&q) != nil {
			http.Error(w, "invalid model request", http.StatusBadRequest)
			return
		}
		n := int(calls.Add(1))
		call := func(name string, args any) { writeCanvasCompletion(w, q.Stream, n, name, args, "") }
		switch n {
		case 1:
			call("ask_user", map[string]any{"question": "Which draft?", "options": []map[string]string{{"id": "baseline", "label": "Baseline"}}, "allow_freeform": false, "allow_multiple": false})
		case 2:
			if len(q.Messages) == 0 || q.Messages[len(q.Messages)-1].Role != "tool" || !strings.Contains(string(q.Messages[len(q.Messages)-1].Content), "baseline") {
				t.Error("resumed provider call lacks the confirmed draft choice")
			}
			call("canvas_create", map[string]string{"title": "Manuscript", "kind": "markdown", "content": baseline})
		case 3:
			// Obtain the canvas ID solely from the mounted tool's receipt.
			re := regexp.MustCompile(`"canvas_id"\s*:\s*"([a-f0-9-]{36})"`)
			for _, m := range q.Messages {
				var output string
				if m.Role == "tool" && json.Unmarshal(m.Content, &output) == nil {
					if match := re.FindStringSubmatch(output); match != nil {
						canvasID.Store(&match[1])
						break
					}
				}
			}
			call("computer_exec", map[string]any{"command": "write-draft", "args": []string{originalFile}})
		case 4:
			writeCanvasCompletion(w, q.Stream, n, "", nil, "Baseline prepared.")
		case 5:
			close(patchReady)
			select {
			case <-releasePatch:
			case <-abort:
				return
			case <-r.Context().Done():
				return
			}
			// The user changed the document while this request was outstanding.
			// The assistant still submits the line address from revision 1.
			call("canvas_patch", map[string]any{"canvas_id": *canvasID.Load(), "base_revision": 1, "operations": []map[string]any{{"start_line": 18, "end_line": 18, "replacement": "Revised by the agent"}}})
		case 6:
			call("computer_exec", map[string]any{"command": "write-draft", "args": []string{editedFile}})
		case 7:
			writeCanvasCompletion(w, q.Stream, n, "", nil, "Revision prepared.")
		default:
			t.Errorf("unexpected provider call %d", n)
			http.Error(w, "unexpected model call", http.StatusBadRequest)
		}
	}))
	t.Cleanup(model.Close)
	volume := &timelineTestVolume{}
	replica := &splitReplicaFixture{workerTools: []string{"ask_user", "canvas_create", "canvas_patch", "computer_exec"}}
	base, token, other, _ := splitAgentReplicaServers(t, model.URL, false, volume, replica)
	owner := splitAgentClient{t, base, token}
	editor := splitAgentClient{t, replica.secondURL, token}
	foreign := splitAgentClient{t, replica.secondURL, other}
	const agent = "timeline-editor"
	owner.request("POST", "/v1/me/bootstrap", "", nil, nil, 200)
	owner.request("POST", "/v1/agents", "", map[string]any{"agent_id": agent, "visibility": "PRIVATE", "archetype": "TASK_SPECIALIST", "version": map[string]any{"system_prompt": "Edit the manuscript.", "sandbox_policy": "PERSONAL_COMPUTER", "tool_policy": map[string]any{"allowed_tools": replica.workerTools, "always_loaded_tools": replica.workerTools}}}, nil, 201)
	owner.request("POST", "/v1/me/agents/"+agent+"/install", "", map[string]any{}, nil, 200)
	var room sessionInfo
	owner.request("POST", "/v1/agents/"+agent+"/sessions", "", map[string]string{"title": "Manuscript"}, &room, 201)
	sessionPath := agentAPIPrefix + "/sessions/" + room.ID
	submit := func(key, message string) agentRunReceipt {
		t.Helper()
		var rec agentRunReceipt
		owner.request("POST", sessionPath+"/messages", key, map[string]string{"text": message}, &rec, 202)
		if rec.Session != room.ID || rec.Run == "" {
			t.Fatalf("invalid run receipt %+v", rec)
		}
		return rec
	}
	firstRun := submit("baseline-turn", first)
	runPath := agentAPIPrefix + "/runs/" + firstRun.Run
	db, err := sql.Open("postgres", os.Getenv("LAMP_POSTGRES_DSN"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	pulse := scheduler.Pulse{DB: db}
	waitFor := func(id string, want store.RunStatus) store.Run {
		t.Helper()
		deadline := time.Now().Add(30 * time.Second)
		for {
			var r store.Run
			editor.request("GET", agentAPIPrefix+"/runs/"+id, "", nil, &r, 200)
			if r.Status == want {
				return r
			}
			// A parked computer job needs the scheduler's PostgreSQL thaw
			// before a runtime can poll its durable Hands receipt.
			if r.Status == store.RunWaitingRemoteJob {
				if _, err := pulse.Tick(t.Context()); err != nil {
					t.Fatal(err)
				}
			}
			if r.Status == store.RunFailed || r.Status == store.RunWaitingApproval || r.Status == store.RunCanceled || time.Now().After(deadline) {
				t.Fatalf("run %s: got %s, want %s (%s)", id, r.Status, want, r.LastError)
			}
			time.Sleep(25 * time.Millisecond)
		}
	}
	parked := waitFor(firstRun.Run, store.RunWaitingUserInput)
	if calls.Load() != 1 || parked.Interaction == nil || parked.Interaction.CallID != "canvas-call-1" {
		t.Fatalf("unexpected parked interaction %+v", parked.Interaction)
	}
	decision := store.InteractionDecision{InteractionID: parked.Interaction.InteractionID, CallID: parked.Interaction.CallID, Selected: []string{"baseline"}}
	foreign.request("POST", runPath+"/respond", "", decision, nil, 403, 404)
	editor.request("POST", runPath+"/respond", "", decision, nil, 200)
	waitFor(firstRun.Run, store.RunCompleted)
	owner.verifyTurns(firstRun, "Baseline prepared.")
	id := canvasID.Load()
	if id == nil {
		t.Fatal("canvas_create did not return an identifier")
	}
	readFile := func(session, expected string) {
		t.Helper()
		data, err := os.ReadFile(filepath.Join(volume.sessions, session, "draft.txt"))
		if err != nil || string(data) != expected {
			t.Fatalf("workspace %s: got %q, want %q (%v)", session, data, expected, err)
		}
	}
	afterWrite := func(run string, added bool) rewind.Checkpoint {
		t.Helper()
		var timeline timelinePreview
		editor.request("GET", sessionPath+"/checkpoints", "", nil, &timeline, 200)
		for _, cp := range timeline.Items {
			paths := cp.ModifiedPaths
			if added {
				paths = cp.AddedPaths
			}
			if cp.RunID == run && cp.SessionID == room.ID && cp.TargetKind == "CLOUD_COMPUTER" && cp.ManifestDigest != "" && slices.Contains(paths, "draft.txt") {
				return cp
			}
		}
		t.Fatalf("no post-write checkpoint for run %s among %+v", run, timeline.Items)
		return rewind.Checkpoint{}
	}
	readFile(room.ID, originalFile)
	cp1 := afterWrite(firstRun.Run, true)
	canvasPath := agentAPIPrefix + "/canvases/" + *id + "?session_id="
	checkCanvas := func(session string, rev int, want string) {
		t.Helper()
		var doc canvas.Document
		editor.request("GET", canvasPath+session, "", nil, &doc, 200)
		if doc.CurrentRevision != rev || doc.Content != want {
			t.Fatalf("session %s canvas at revision %d: %q, want revision %d: %q", session, doc.CurrentRevision, doc.Content, rev, want)
		}
	}
	checkCanvas(room.ID, 1, baseline)
	secondRun := submit("revision-turn", second)
	select {
	case <-patchReady:
	case <-time.After(10 * time.Second):
		t.Fatal("provider did not receive the concurrent edit")
	}
	var saved canvas.Document
	editor.request("PUT", canvasPath+room.ID, "editor-change", map[string]any{"expected_revision": 1, "content": humanEdit}, &saved, 200)
	if saved.CurrentRevision != 2 {
		t.Fatal("user edit did not commit at revision 2")
	}
	close(releasePatch)
	waitFor(secondRun.Run, store.RunCompleted)
	owner.verifyTurns(secondRun, "Baseline prepared.", "Revision prepared.")
	checkCanvas(room.ID, 3, merged)
	readFile(room.ID, editedFile)
	cp2 := afterWrite(secondRun.Run, false)
	if cp2.SeqNo <= cp1.SeqNo || cp2.ManifestDigest == cp1.ManifestDigest {
		t.Fatal("second write did not advance conversation and workspace")
	}
	history := func(session string) []eventInfo {
		t.Helper()
		var events []eventInfo
		editor.request("GET", agentAPIPrefix+"/sessions/"+session+"/events?limit=100", "", nil, &events, 200)
		return events
	}
	originalHistory := history(room.ID)
	var fork rewind.Operation
	owner.request("POST", sessionPath+"/fork", "", map[string]any{"operation_id": "branch-edited", "seq_no": cp2.SeqNo, "checkpoint_id": cp2.ID, "fork_workspace": true}, &fork, 200)
	if fork.ChildSessionID == "" || fork.ChildSessionID == room.ID || fork.Stage != rewind.Completed || fork.Checkpoint == nil || fork.Checkpoint.ID != cp2.ID {
		t.Fatalf("unexpected fork %+v", fork)
	}
	readFile(fork.ChildSessionID, editedFile)
	checkCanvas(fork.ChildSessionID, 3, merged)
	request := map[string]any{"operation_id": "restore-baseline", "mode": rewind.Both, "target_seq_no": cp1.SeqNo, "checkpoint_id": cp1.ID}
	var restored, replay rewind.Operation
	owner.request("POST", sessionPath+"/rewind", "", request, &restored, 200)
	editor.request("POST", sessionPath+"/rewind", "", request, &replay, 200)
	if restored.Stage != rewind.Completed || restored.SafetyCheckpointID == "" || replay.Stage != rewind.Completed || replay.SafetyCheckpointID != restored.SafetyCheckpointID {
		t.Fatalf("rewind or retry lost safety receipt: %+v, %+v", restored, replay)
	}
	readFile(room.ID, originalFile)
	readFile(fork.ChildSessionID, editedFile)
	checkCanvas(room.ID, 1, baseline)
	checkCanvas(fork.ChildSessionID, 3, merged)
	checkHistory := func(session string, through uint64, want ...string) {
		t.Helper()
		events := history(session)
		end := 0
		for end < len(originalHistory) && originalHistory[end].Seq <= through {
			end++
		}
		if len(events) != end || end == 0 || events[end-1].Seq != through {
			t.Fatalf("session %s returned %d events for checkpoint %d, want %d", session, len(events), through, end)
		}
		var turns []string
		for i, event := range events {
			src := originalHistory[i]
			if event.Seq != src.Seq || event.ID != src.ID || event.Role != src.Role || event.Text != src.Text {
				t.Fatalf("session %s diverged from the canonical prefix at sequence %d", session, src.Seq)
			}
			if event.Role == api.User && (event.Text == first || event.Text == second) {
				turns = append(turns, event.Text)
			}
		}
		if !slices.Equal(turns, want) {
			t.Fatalf("session %s user history %q, want %q", session, turns, want)
		}
	}
	checkHistory(room.ID, cp1.SeqNo, first)
	checkHistory(fork.ChildSessionID, cp2.SeqNo, first, second)
}
