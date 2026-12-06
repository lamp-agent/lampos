package gateway

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/harness/store"
)

func TestAgentAPICancelClosesActiveModelHTTPStream(t *testing.T) {
	opened, closed := make(chan struct{}), make(chan struct{})
	model := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "POST" || r.URL.Path != "/v1/chat/completions" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"partial\"}}]}\n\n")
		w.(http.Flusher).Flush()
		close(opened)
		<-r.Context().Done()
		close(closed)
	}))
	t.Cleanup(model.Close)
	base, ownerToken, foreignToken := newSplitAgentFixture(t, model.URL)
	owner, foreign := splitAgentClient{t, base, ownerToken}, splitAgentClient{t, base, foreignToken}
	const agents = agentAPIPrefix + "/agents"
	const agentID = "cancel-stream-test"
	owner.request("POST", agents, "", map[string]any{"agent_id": agentID, "visibility": "PRIVATE", "archetype": "TASK_SPECIALIST", "version": map[string]any{"system_prompt": "Reply", "model_role_overrides": map[string]string{"chat": "subagent.worker"}}}, nil, 201)
	var run agentRunReceipt
	owner.request("POST", agents+"/"+agentID+"/messages", "stream", map[string]string{"text": "start"}, &run, 202)
	select {
	case <-opened:
	case <-time.After(5 * time.Second):
		t.Fatal("model stream never opened")
	}
	path := agentAPIPrefix + "/runs/" + run.Run
	foreign.request("POST", path+"/cancel?clear_queue=false", "", nil, nil, 404)
	select {
	case <-closed:
		t.Fatal("foreign cancel closed the model stream")
	default:
	}
	var stopped store.Run
	owner.request("POST", path+"/cancel?clear_queue=false", "", nil, &stopped, 200)
	if stopped.Status != store.RunCanceled {
		t.Fatal(stopped.Status)
	}
	select {
	case <-closed:
	case <-time.After(3 * time.Second):
		t.Fatal("model HTTP stream stayed open after cancel")
	}
	owner.request("GET", path, "", nil, &stopped, 200)
	if stopped.Status != store.RunCanceled || stopped.LeaseOwner != "" {
		t.Fatal("canceled stream overwrote fence", stopped.Status, stopped.LeaseOwner)
	}
}
