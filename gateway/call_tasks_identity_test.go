package gateway

import (
	"bytes"
	"encoding/json"
	"net/http/httptest"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/gateway/calls"
	"github.com/lamp-agent/lampos/harness/store"
)

func TestCallTaskRPCRequiresCurrentAgent(t *testing.T) {
	repo := store.NewMemory()
	owner := api.Scope{TenantID: "tenant", UserID: "voice-owner"}
	_, parent, err := repo.EnsureDot(t.Context(), owner)
	if err != nil {
		t.Fatal(err)
	}
	s := service{repo: repo}
	for _, tc := range []struct {
		agent           string
		version, status int
	}{{"", 0, 400}, {parent.AgentID, 0, 400}, {"other-agent", parent.AgentVersion, 403}, {parent.AgentID, parent.AgentVersion + 1, 403}} {
		req := calls.TaskRequest{Owner: owner, ParentID: parent.ID, ChildID: "child", AgentID: tc.agent, AgentVersion: tc.version}
		payload, err := json.Marshal(req)
		if err != nil {
			t.Fatal(err)
		}
		w := httptest.NewRecorder()
		s.rpcCallTaskStatus(w, httptest.NewRequest("POST", "/", bytes.NewReader(payload)))
		if w.Code != tc.status {
			t.Fatalf("agent %q version %d returned HTTP %d, want %d", tc.agent, tc.version, w.Code, tc.status)
		}
	}
}
