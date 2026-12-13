package gateway

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/store"
)

func TestFeedbackThroughAuthenticatedGateway(t *testing.T) {
	ctx := t.Context()
	from := api.Scope{TenantID: "tenant", UserID: "owner"}
	other := api.Scope{TenantID: "other", UserID: from.UserID}
	m := store.NewMemory()
	_, s, err := m.EnsureDot(ctx, from)
	if err != nil {
		t.Fatal(err)
	}
	run, err := m.CreateRun(ctx, store.Run{Owner: from, SessionID: s.ID, Input: json.RawMessage(`{}`)})
	if err != nil {
		t.Fatal(err)
	}
	key := strings.Repeat("y", 32)
	runtime := httptest.NewServer((&service{roles: Roles{Harness: true}, config: Config{internalOnly: true}, repo: m, runs: m, internalToken: key}).handler(func() bool { return true }))
	defer runtime.Close()
	brain, err := newBrainClient(runtime.URL, key)
	if err != nil {
		t.Fatal(err)
	}
	front := &service{roles: Roles{Gateway: true}, brain: brain, access: &access{keys: []credentials{
		{owner: from, digest: sha256.Sum256([]byte("owner-key"))}, {owner: other, digest: sha256.Sum256([]byte("other-key"))},
	}}}
	h := front.handler(func() bool { return true })
	defer front.close()
	path := agentAPIPrefix + "/runs/" + run.ID + "/feedback"
	const classified = `{"rating":"negative","reason":"missed_context"}`
	const legacy = `{"rating":"negative"}`
	requestAPI(t, h, "POST", path, "", classified, "", 401)
	requestAPI(t, h, "POST", path, "other-key", classified, "", 404)
	for _, invalid := range []string{
		`{"rating":"positive"}`, `{"rating":"negative","owner":"intruder"}`,
		`{"reason":"wrong_tool"}`, `{"rating":"negative","reason":"free text"}`,
		`{"rating":"negative","reason":null}`, `{"rating":"negative","reason":""}`,
		`{"rating":"negative","reason":"wrong_tool","reason":"missed_context"}`,
		`{"rating":"negative","Reason":"wrong_tool"}`, classified + `{}`,
	} {
		requestAPI(t, h, "POST", path, "owner-key", invalid, "", 400)
	}
	for range 2 {
		requestAPI(t, h, "POST", path, "owner-key", legacy, "", 204)
	}
	requestAPI(t, h, "POST", path, "owner-key", classified, "", 409)
	second, err := m.CreateRun(ctx, store.Run{Owner: from, SessionID: s.ID, Input: json.RawMessage(`{}`)})
	if err != nil {
		t.Fatal(err)
	}
	path = agentAPIPrefix + "/runs/" + second.ID + "/feedback"
	requestAPI(t, h, "POST", path, "owner-key", classified, "", 204)
	requestAPI(t, h, "POST", path, "owner-key", legacy, "", 204)
	requestAPI(t, h, "POST", path, "owner-key", `{"rating":"negative","reason":"slow_response"}`, "", 409)
	requestAPI(t, h, "POST", path, "owner-key", classified, "", 204)
	requestAPI(t, h, "POST", path, "other-key", classified, "", 404)
	frames, err := m.ListRunEvents(ctx, from, s.ID, 0, 50)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]string{run.ID: "{}", second.ID: `{"reason":"missed_context"}`}
	var seq uint64
	for _, f := range frames {
		if f.Type == "agent.feedback.negative" {
			if data, ok := want[f.RunID]; !ok || string(f.Data) != data {
				t.Fatalf("unexpected feedback data: %s", f.Data)
			}
			delete(want, f.RunID)
			if f.RunID == second.ID {
				seq = f.Seq
			}
		}
	}
	if len(want) != 0 || seq == 0 {
		t.Fatal("missing feedback")
	}
	if events, err := m.History(ctx, from, s.ID, 0, 50); err != nil || len(events) != 0 {
		t.Fatalf("feedback must stay out of conversational history, got %d events: %v", len(events), err)
	}
	host := httptest.NewServer(h)
	defer host.Close()
	for _, prefix := range []string{"/v1", agentAPIPrefix} {
		checkFeedbackCursor(t, host, prefix+"/sessions/"+s.ID+"/stream", seq)
	}
}

func checkFeedbackCursor(t *testing.T, host *httptest.Server, path string, seq uint64) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, host.URL+path, nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer owner-key")
	req.Header.Set("Last-Event-ID", strconv.FormatUint(seq-1, 10))
	resp, err := host.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("%s: %s", path, resp.Status)
	}
	scan := bufio.NewScanner(resp.Body)
	for scan.Scan() {
		line := scan.Text()
		if strings.Contains(line, "feedback") || strings.Contains(line, "missed_context") {
			t.Fatalf("feedback exposed on %s", path)
		}
		if data, ok := strings.CutPrefix(line, "data: "); ok {
			var event workbenchStreamEvent
			if json.Unmarshal([]byte(data), &event) != nil || event.Type != "agent.stream.cursor" || event.Seq != seq || event.RunID != "" || len(event.Data) > 0 {
				t.Fatalf("expected only a cursor on %s, got %s", path, data)
			}
			return
		}
	}
	t.Fatalf("missing cursor on %s: %v", path, scan.Err())
}
