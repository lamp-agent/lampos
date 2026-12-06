package gateway

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/plan"
	"github.com/lamp-agent/lampos/harness/store"
)

func TestMissionMultiplexedInboxAcrossGatewayAndRuntime(t *testing.T) {
	ctx := t.Context()
	o := api.Scope{TenantID: "first", UserID: "person"}
	foreign := api.Scope{TenantID: "other", UserID: o.UserID}
	repo := store.NewMemory()
	dot, _, err := repo.EnsureDot(ctx, o)
	if err != nil {
		t.Fatal(err)
	}
	var claims []store.Run
	for range 3 {
		s, e := harness.Manual(dot, newUUID(), harness.Task)
		if e != nil {
			t.Fatal(e)
		}
		if e = repo.CreateTask(ctx, s); e != nil {
			t.Fatal(e)
		}
		if _, e = repo.CreateRun(ctx, store.Run{Owner: o, SessionID: s.ID, Input: json.RawMessage("{}")}); e != nil {
			t.Fatal(e)
		}
		r, e := repo.ClaimRun(ctx, newUUID(), time.Minute)
		if e != nil || r == nil {
			t.Fatal("claim", e)
		}
		claims = append(claims, *r)
	}
	ledger, err := plan.Replace(nil, claims[0].SessionID, claims[0].ID, plan.Write{Goal: "Review", Items: []plan.WriteItem{{ID: "read", Title: "Read", Status: "completed"}, {ID: "edit", Title: "Edit"}}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = repo.CommitRunStep(ctx, claims[0], store.RunStep{Status: store.RunRunning, Plan: ledger}); err != nil {
		t.Fatal(err)
	}
	asks := []store.Interaction{{InteractionID: newUUID(), Kind: store.InteractionHITL, CallID: "inspect", ToolName: "edit", AllowedDecisions: []string{store.Approve, store.Reject}},
		{InteractionID: newUUID(), Kind: store.InteractionAsk, CallID: "ask", ToolName: "ask_user", Question: store.Question{Question: "Choose", AllowFreeform: true}}}
	for i, s := range []store.RunStatus{store.RunWaitingApproval, store.RunWaitingUserInput} {
		b, _ := json.Marshal(map[string]any{"interaction": asks[i], "internal": "private-plan"})
		if _, err = repo.CommitRunStep(ctx, claims[i+1], store.RunStep{Status: s, Checkpoint: b}); err != nil {
			t.Fatal(err)
		}
	}
	token := strings.Repeat("r", 32)
	rt := &service{roles: Roles{Harness: true}, config: Config{internalOnly: true}, repo: repo, runs: repo, internalToken: token}
	back := httptest.NewServer(rt.handler(func() bool { return true }))
	defer back.Close()
	brain, err := newBrainClient(back.URL, token)
	if err != nil {
		t.Fatal(err)
	}
	gw := &service{roles: Roles{Gateway: true}, brain: brain, access: &access{keys: []credentials{{owner: o, digest: sha256.Sum256([]byte("alice"))}, {owner: foreign, digest: sha256.Sum256([]byte("bob"))}}}}
	defer gw.close()
	h := gw.handler(func() bool { return true })
	edge := httptest.NewServer(h)
	defer edge.Close()
	path := agentAPIPrefix + "/mission-control"
	requestAPI(t, h, "GET", path, "", "", "", 401)
	requestAPI(t, h, "GET", path+"?page=bad", "alice", "", "", 400)
	requestAPI(t, h, "GET", path+"/stream?after_cursor=bad", "alice", "", "", 400)
	get := func(key string) store.MissionSnapshot {
		t.Helper()
		w := requestAPI(t, h, "GET", path, key, "", "", 200)
		var v store.MissionSnapshot
		if json.Unmarshal(w.Body.Bytes(), &v) != nil || strings.Contains(w.Body.String(), "private-plan") {
			t.Fatal(w.Body.String())
		}
		return v
	}
	out := get("alice")
	if len(out.Inbox) != 2 || len(out.Active) != 3 || out.Active[2].Plan.Completed != 1 || out.Active[2].Plan.Total != 2 {
		t.Fatal(out)
	}
	if f := get("bob"); len(f.Active) != 0 || len(f.Inbox) != 0 {
		t.Fatal("owner isolation", f)
	}
	type stream struct {
		reader *bufio.Reader
		body   io.ReadCloser
		cancel context.CancelFunc
	}
	open := func(cursor string) stream {
		t.Helper()
		c, stop := context.WithTimeout(ctx, 6*time.Second)
		r, _ := http.NewRequestWithContext(c, "GET", edge.URL+path+"/stream", nil)
		r.Header.Set("Authorization", "Bearer alice")
		if cursor != "" {
			r.Header.Set("Last-Event-ID", cursor)
		}
		resp, e := edge.Client().Do(r)
		if e != nil {
			stop()
			t.Fatal(e)
		}
		if resp.StatusCode != 200 {
			resp.Body.Close()
			stop()
			t.Fatal(resp.Status)
		}
		return stream{bufio.NewReader(resp.Body), resp.Body, stop}
	}
	frame := func(s stream) string {
		t.Helper()
		var lines strings.Builder
		for {
			line, e := s.reader.ReadString('\n')
			if e != nil {
				t.Fatal(e)
			}
			if line == "\n" {
				return lines.String()
			}
			lines.WriteString(line)
		}
	}
	s := open("")
	first := frame(s)
	s.cancel()
	s.body.Close()
	if !strings.Contains(first, "event: mission.snapshot") || !strings.Contains(first, "id: "+out.Cursor) {
		t.Fatal(first)
	}
	s = open(out.Cursor)
	defer s.body.Close()
	defer s.cancel()
	if first = frame(s); !strings.HasPrefix(first, ":") {
		t.Fatal("equal bookmark generated duplicate", first)
	}
	for i, a := range asks {
		body := map[string]string{"interaction_id": a.InteractionID, "call_id": a.CallID}
		action := "respond"
		if i == 0 {
			body["decision"] = store.Approve
			action = "hitl"
		} else {
			body["freeform"] = "blue"
		}
		b, _ := json.Marshal(body)
		p := agentAPIPrefix + "/runs/" + claims[i+1].ID + "/" + action
		requestAPI(t, h, "POST", p, "bob", string(b), "", 404)
		w := requestAPI(t, h, "POST", p, "alice", string(b), "", 200)
		var resumed store.Run
		if json.Unmarshal(w.Body.Bytes(), &resumed) != nil || resumed.Status != store.RunQueued {
			t.Fatal("not immediately queued", w.Body.String())
		}
	}
	current := get("alice")
	if len(current.Inbox) != 0 || out.Cursor == current.Cursor {
		t.Fatal(current)
	}
	// Both actions may be coalesced into the same snapshot.
	for {
		f := frame(s)
		if !strings.Contains(f, "mission.snapshot") {
			t.Fatal(f)
		}
		if strings.Contains(f, "id: "+current.Cursor) {
			break
		}
	}
	stale := open(out.Cursor)
	defer stale.body.Close()
	defer stale.cancel()
	if f := frame(stale); !strings.Contains(f, "event: mission.reset") || !strings.Contains(f, "id: "+current.Cursor) {
		t.Fatal("reconnect failed", f)
	}
}
