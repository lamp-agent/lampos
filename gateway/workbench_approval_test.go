package gateway

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/store"
)

func TestWorkbenchConfirmedRetryAcrossRuntime(t *testing.T) {
	t.Run("uncertain external mutation", func(t *testing.T) {
		checkRecoveryDecision(t, store.UncertainSideEffect, []string{store.Approve, store.ModifyAndApprove, store.Reject}, store.Approve)
	})
	t.Run("interrupted job requiring reconciliation", func(t *testing.T) {
		checkRecoveryDecision(t, "uncertain_effect_requires_reconciliation", []string{store.Reject}, store.Reject)
	})
}

func checkRecoveryDecision(t *testing.T, reason string, allowed []string, decision string) {
	t.Helper()
	ctx := t.Context()
	owner := api.Scope{TenantID: "first", UserID: "person"}
	foreign := api.Scope{TenantID: "second", UserID: "person"}
	repo := store.NewMemory()
	_, primary, err := repo.EnsureDot(ctx, owner)
	if err != nil {
		t.Fatal(err)
	}
	run, err := repo.CreateRun(ctx, store.Run{Owner: owner, SessionID: primary.ID, Input: json.RawMessage(`{}`)})
	if err != nil {
		t.Fatal(err)
	}
	first, err := repo.ClaimRun(ctx, "original", time.Minute)
	if err != nil || first == nil {
		t.Fatal(err)
	}
	key := api.ToolIdempotencyKey(run.ID, 1, "call")
	const args = `{"item":"trip"}`
	prompt := store.Interaction{InteractionID: newUUID(), Kind: store.InteractionHITL, CallID: "call", ToolName: "book", RiskReason: reason, ProposedArgs: json.RawMessage(args), AllowedDecisions: allowed}
	raw, _ := json.Marshal(map[string]any{"phase": "TOOL_DISPATCHING", "ModelStep": 1, "NextCall": 0, "IntentEpoch": first.LeaseEpoch,
		"tool_intent": store.ToolDispatchIntent{Class: api.ExternalMutation, Key: key, RequestHash: store.ToolCallFingerprint("book", args), Route: "direct"},
		"Calls":       []map[string]string{{"ID": "call", "Name": "book", "Arguments": args}},
		"interaction": prompt, "internal_state": "private-customer-reference"})
	if _, err := repo.CommitRunStep(ctx, *first, store.RunStep{Status: store.RunWaitingApproval, LastError: reason, Checkpoint: raw}); err != nil {
		t.Fatal(err)
	}
	token := strings.Repeat("r", 32)
	runtime := &service{roles: Roles{Harness: true}, config: Config{internalOnly: true}, repo: repo, runs: repo, workbenchHistory: repo, internalToken: token}
	legacy, stop := context.WithTimeout(ctx, time.Second)
	if err := runtime.followTurn(legacy, owner, run, 0, nil); !errors.Is(err, api.ErrConflict) {
		stop()
		t.Fatal("legacy turn did not surface pending confirmation", err)
	}
	stop()
	back := httptest.NewServer(runtime.handler(func() bool { return true }))
	defer back.Close()
	brain, err := newBrainClient(back.URL, token)
	if err != nil {
		t.Fatal(err)
	}
	edge := &service{roles: Roles{Gateway: true}, access: &access{keys: []credentials{
		{owner: owner, digest: sha256.Sum256([]byte("alice"))}, {owner: foreign, digest: sha256.Sum256([]byte("bob"))},
	}}, brain: brain}
	defer edge.close()
	h := edge.handler(func() bool { return true })
	path := agentAPIPrefix + "/runs/" + run.ID
	detail := requestAPI(t, h, "GET", path, "alice", "", "", 200)
	if strings.Contains(detail.Body.String(), "private-customer-reference") || strings.Contains(detail.Body.String(), key) {
		t.Fatal("checkpoint disclosed")
	}
	var parked store.Run
	if err := json.Unmarshal(detail.Body.Bytes(), &parked); err != nil || parked.Interaction == nil || parked.Interaction.ToolName != "book" || strings.Join(parked.Interaction.AllowedDecisions, ",") != strings.Join(allowed, ",") {
		t.Fatal("missing action", err)
	}
	filter := agentAPIPrefix + "/sessions/" + primary.ID + "/runs?status=WAITING_APPROVAL&limit=1"
	if !strings.Contains(requestAPI(t, h, "GET", filter, "alice", "", "", 200).Body.String(), prompt.InteractionID) {
		t.Fatal("missing filtered action")
	}
	requestAPI(t, h, "GET", filter, "bob", "", "", 404)
	reply := store.InteractionDecision{CallID: prompt.CallID, InteractionID: prompt.InteractionID, Decision: decision}
	if decision == store.Reject {
		reply.Feedback = "Operator reconciled with the destination"
	}
	body, _ := json.Marshal(reply)
	requestAPI(t, h, "POST", "/v1/runs/"+run.ID+"/approve-retry", "alice", string(body), "", 404)
	if _, err := runtime.localWorkbench(ctx, workbenchRequest{Owner: owner, Action: "approve-retry", ID: run.ID}); !errors.Is(err, api.ErrInvalid) {
		t.Fatal("retired RPC action:", err)
	}
	endpoint := path + "/hitl"
	requestAPI(t, h, "POST", endpoint, "", string(body), "", 401)
	requestAPI(t, h, "POST", endpoint, "bob", string(body), "", 404)
	requestAPI(t, h, "POST", endpoint, "alice", `{"checkpoint_step":1}`, "", 400)
	wrong := reply
	wrong.InteractionID = newUUID()
	unknown, _ := json.Marshal(wrong)
	requestAPI(t, h, "POST", endpoint, "alice", string(unknown), "", 409)
	if decision == store.Reject {
		blocked := reply
		blocked.Feedback = ""
		for _, value := range []string{store.Approve, store.ModifyAndApprove} {
			blocked.Decision = value
			if value == store.ModifyAndApprove {
				blocked.ModifiedArgs = json.RawMessage(args)
			}
			msg, _ := json.Marshal(blocked)
			requestAPI(t, h, "POST", endpoint, "alice", string(msg), "", 409)
		}
	}
	for range 2 {
		var accepted store.Run
		response := requestAPI(t, h, "POST", endpoint, "alice", string(body), "", 200)
		if err := json.Unmarshal(response.Body.Bytes(), &accepted); err != nil || accepted.Status != store.RunQueued || accepted.Interaction != nil {
			t.Fatal("approval response", response.Body.String())
		}
	}
	if got := requestAPI(t, h, "GET", filter, "alice", "", "", 200).Body.String(); strings.TrimSpace(got) != "[]" {
		t.Fatal(got)
	}
	claimed, err := repo.ClaimRun(ctx, "worker", time.Millisecond)
	if err != nil || claimed == nil {
		t.Fatal("approved queue", err)
	}
	_, cursor, err := repo.WorkbenchHistory(ctx, owner, primary.ID, 0, 1)
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(time.Until(claimed.LeaseExpiresAt) + time.Millisecond)
	if revived, err := repo.ClaimRun(store.WithMaxCrashTakeovers(ctx, 0), "standby", time.Minute); err != nil || revived != nil {
		t.Fatal("quarantine claim", revived, err)
	}
	requestAPI(t, h, "POST", endpoint, "alice", string(unknown), "", 409)
	var quarantined store.Run
	response := requestAPI(t, h, "POST", endpoint, "alice", string(body), "", 200)
	if err := json.Unmarshal(response.Body.Bytes(), &quarantined); err != nil || quarantined.Status != store.RunQuarantined || quarantined.Interaction != nil {
		t.Fatal("previous receipt revived quarantined run", response.Body.String())
	}
	follow, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	if err := runtime.followTurn(follow, owner, run, cursor, nil); err == nil || errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("legacy turn did not surface quarantine", err)
	}
}
