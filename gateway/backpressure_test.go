package gateway

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/internal/streamtest"
)

func TestGatewaySSEStalledSubscribers(t *testing.T) {
	ctx := t.Context()
	owner := api.Scope{TenantID: "tenant", UserID: "person"}
	mem := store.NewMemory()
	_, session, err := mem.EnsureDot(ctx, owner)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = mem.CreateRun(ctx, store.Run{Owner: owner, SessionID: session.ID, Input: json.RawMessage("{}")}); err != nil {
		t.Fatal(err)
	}
	claim, err := mem.ClaimRun(ctx, "worker", time.Minute)
	if err != nil || claim == nil {
		t.Fatal("claim:", err)
	}
	edge := &service{roles: Roles{Gateway: true, Harness: true}, repo: mem, runs: mem, workbenchHistory: mem, access: &access{keys: []credentials{{owner: owner, digest: sha256.Sum256([]byte("user"))}}}}
	streamtest.Fanout(t, edge.handler(func() bool { return true }), agentAPIPrefix+"/sessions/"+session.ID+"/stream", "agent.message.delta", 2, func() {
		for i := 1; i <= streamtest.Deltas; i++ {
			data, _ := json.Marshal(map[string]string{"text": fmt.Sprintf("delta-%04d-%s", i, strings.Repeat("x", 256))})
			if err := mem.AppendRunEvent(ctx, *claim, store.RunEvent{Type: "text.delta", Data: data}); err != nil {
				t.Fatal(err)
			}
		}
	})
}
