package gateway

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/store"
)

func TestFeedbackThroughAuthenticatedGateway(t *testing.T) {
	ctx := context.Background()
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
	path := agentAPIPrefix + "/runs/" + run.ID + "/feedback"
	requestAPI(t, h, "POST", path, "other-key", `{"rating":"negative"}`, "", 404)
	requestAPI(t, h, "POST", path, "owner-key", `{"rating":"positive"}`, "", 400)
	requestAPI(t, h, "POST", path, "owner-key", `{"rating":"negative","owner":"intruder"}`, "", 400)
	for range 2 {
		requestAPI(t, h, "POST", path, "owner-key", `{"rating":"negative"}`, "", 204)
	}
	frames, err := m.ListRunEvents(ctx, from, s.ID, 0, 50)
	if err != nil {
		t.Fatal(err)
	}
	votes := 0
	for _, f := range frames {
		if f.Type == "agent.feedback.negative" {
			votes++
			if string(f.Data) != "{}" {
				t.Fatalf("unexpected feedback data: %s", f.Data)
			}
		}
	}
	if votes != 1 {
		t.Fatalf("got %d votes", votes)
	}
}
