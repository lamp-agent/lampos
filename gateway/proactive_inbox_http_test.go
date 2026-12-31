package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

type inboxModel struct{ providers.Loopback }

func (inboxModel) Stream(_ context.Context, req providers.ChatRequest, emit func(providers.ChatDelta) error) error {
	for _, tool := range req.Tools {
		if tool.Name == "propose_owner_action" {
			text := req.Messages[len(req.Messages)-1].Parts[0].Text
			if strings.Contains(text, "report only") {
				return emit(providers.ChatDelta{Text: "Report ready.", FinishReason: "stop"})
			}
			call := providers.ToolCall{ID: "proposal", Name: tool.Name, Arguments: `{"title":"Review changes","summary":"A new issue needs review.","action_kind":"connector_action","target_connector":"github","target_account_label":"Work","foreground_prompt":"Check the new issue","draft_preview":{"issue":3}}`}
			if strings.Contains(text, "review notes") {
				call.Arguments = `{"title":"Review notes","summary":"Meeting notes are ready.","action_kind":"foreground_task","foreground_prompt":"Check the meeting notes"}`
			}
			return emit(providers.ChatDelta{ToolCalls: []providers.ToolCall{call}, FinishReason: "tool_calls"})
		}
	}
	last := req.Messages[len(req.Messages)-1]
	if strings.Contains(last.Parts[0].Text, "Check the new issue") {
		return errors.New("foreground prompt missing reviewed draft")
	}
	if strings.Contains(last.Parts[0].Text, "Reviewed action details") &&
		(last.TrustLevel != api.UntrustedExternal || last.UntrustedSource != "pulse_proposal" ||
			!strings.Contains(last.Parts[0].Text, `"draft_payload":{"issue":3}`) ||
			!strings.Contains(last.Parts[0].Text, `"target_account_label":"Work"`)) {
		return errors.New("incorrect reviewed account, draft or provenance")
	}
	return emit(providers.ChatDelta{Text: "Review complete.", FinishReason: "stop"})
}

func TestProactiveInboxSplitGateway(t *testing.T) {
	openPerimeterAudit(t)
	t.Run("memory", func(t *testing.T) {
		db := store.NewMemory()
		testProactiveInbox(t, db, db.AgentRegistry())
	})
	t.Run("postgres", func(t *testing.T) {
		db := store.NewPostgres(interopPolicyDB(t))
		testProactiveInbox(t, db, db.AgentRegistry())
	})
}

func testProactiveInbox(t *testing.T, db interface {
	store.Repository
	store.RunStore
	store.WorkbenchHistoryStore
}, agents engine.AgentRegistry) {
	ctx := t.Context()
	dot, session, err := db.EnsureDot(ctx, studioOwner)
	if err != nil {
		t.Fatal(err)
	}
	kernel, err := engine.New(engine.Config{
		Store: db, Durable: db, Agents: agents, RunPollInterval: 15 * time.Millisecond,
		Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) { return inboxModel{}, nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	defer kernel.Close()
	token := strings.Repeat("r", 32)
	runtime := &service{roles: Roles{Harness: true}, config: Config{internalOnly: true}, repo: db, runs: db,
		workbenchHistory: db, internalToken: token, kernel: kernel}
	back := httptest.NewServer(runtime.handler(func() bool { return true }))
	defer back.Close()
	brain, err := newBrainClient(back.URL, token)
	if err != nil {
		t.Fatal(err)
	}
	edge := &service{roles: Roles{Gateway: true}, access: studioAccess(), brain: brain}
	defer edge.close()
	front := httptest.NewServer(edge.handler(func() bool { return true }))
	defer front.Close()
	owner := splitAgentClient{t, front.URL, "owner"}
	const path = "/v1/inbox"
	requestAPI(t, front.Config.Handler, "GET", path, "", "", "", 401)
	requestAPI(t, front.Config.Handler, "GET", path+"/metrics", "", "", "", 401)
	owner.request("GET", path+"/metrics?user_id=bob", "", nil, nil, 400)
	owner.request("GET", path+"/metrics?limit=1", "", nil, nil, 400)
	empty := readInboxMetrics(t, owner, path+"/metrics")
	if empty.Proposed != 0 || empty.AdoptionRate != nil || empty.VerifiedRate != nil {
		t.Fatal("invented decisions in empty account")
	}
	for _, query := range []string{"?status=UNKNOWN", "?limit=0", "?limit=201", "?limit=2&limit=1", "?user_id=bob"} {
		owner.request("GET", path+query, "", nil, nil, 400)
	}
	list := func(client splitAgentClient, status string) []api.ProactiveInboxItem {
		t.Helper()
		var page struct{ Items []api.ProactiveInboxItem }
		client.request("GET", agentAPIPrefix+"/inbox?limit=1&status="+status, "", nil, &page, 200)
		if page.Items == nil {
			t.Fatal("expected an array of inbox items")
		}
		return page.Items
	}
	fire := func(sid, text, status string, expected ...string) api.ProactiveInboxItem {
		t.Helper()
		input, _ := json.Marshal(engine.RunInput{Text: text})
		run, err := db.CreateRun(ctx, store.Run{Owner: studioOwner, SessionID: sid, Origin: store.OriginProactiveCron, Input: input})
		if err != nil {
			t.Fatal(err)
		}
		kernel.NotifyRunReady(ctx, studioOwner)
		owner.verifyTurns(agentRunReceipt{Run: run.ID, Session: sid}, expected...)
		items := list(owner, status)
		if len(items) != 1 || items[0].SourceRunID != run.ID || items[0].Status != status {
			t.Fatalf("wrong inbox item for %s", run.ID)
		}
		return items[0]
	}
	item := fire(session.ID, "review issues", api.InboxPendingApproval)
	approve := path + "/" + item.ItemID + "/approve"
	dismiss := path + "/" + item.ItemID + "/dismiss"
	req := api.ApproveInboxItemRequest{ExpectedActionHash: item.ActionHash}
	for _, who := range []string{"other-user", "other-tenant"} {
		other := splitAgentClient{t, front.URL, who}
		if len(list(other, api.InboxPendingApproval)) != 0 {
			t.Fatal("proposal visible outside owner scope")
		}
		if m := readInboxMetrics(t, other, path+"/metrics"); m.Proposed != 0 || m.InfoOnly != 0 {
			t.Fatal("cross-owner metric")
		}
		other.request("POST", approve, "first", req, nil, 404)
		other.request("POST", dismiss, "", nil, nil, 404)
	}
	owner.request("POST", approve, "", req, nil, 400)
	owner.request("POST", approve, "first", map[string]string{"expected_action_hash": item.ActionHash, "foreground_prompt": "changed"}, nil, 400)
	owner.request("POST", approve, "first", api.ApproveInboxItemRequest{ExpectedActionHash: "changed"}, nil, 409)
	var approved, retry api.InboxActionResponse
	owner.request("POST", approve, "first", req, &approved, 202)
	owner.request("POST", approve, "first", req, &retry, 202)
	if approved.ExecutionRunID == "" || approved.ExecutionRunID != retry.ExecutionRunID ||
		approved.Item.ApprovalRunID != approved.ExecutionRunID || approved.SessionID != session.ID ||
		approved.Item.Status != api.InboxApproved || approved.Item.DecidedAt.IsZero() {
		t.Fatal("approval receipt is incomplete or changed on retry")
	}
	owner.request("POST", approve, "second", req, nil, 409)
	owner.request("POST", dismiss, "", nil, nil, 409)
	owner.verifyTurns(agentRunReceipt{Run: approved.ExecutionRunID, Session: session.ID}, "Review complete.")
	run, err := db.GetRun(ctx, studioOwner, approved.ExecutionRunID)
	var in engine.RunInput
	var limits engine.RunOverrides
	if err != nil || run.Origin != store.OriginUserTurn || json.Unmarshal(run.Input, &in) != nil ||
		in.Text != item.ForegroundPrompt || in.InboxApproval == nil || in.InboxApproval.ItemID != item.ItemID ||
		in.InboxApproval.ExpectedActionHash != item.ActionHash || in.InboxApproval.TargetConnector != "github" ||
		in.InboxApproval.TargetAccountLabel != "Work" || json.Unmarshal(run.Overrides, &limits) != nil ||
		limits.ToolNames == nil || limits.SkillNames == nil || limits.CodeModeEnabled == nil || *limits.CodeModeEnabled ||
		limits.ComputerAccess == nil || *limits.ComputerAccess {
		t.Fatal("foreground run lost its approval or connector restrictions", err)
	}
	history, err := db.History(ctx, studioOwner, session.ID, 0, 10)
	if err != nil || len(history) != 2 || history[0].Text != item.ForegroundPrompt || history[0].DataSource(session) != "pulse_proposal" {
		t.Fatal("expected exactly one foreground turn with proposal provenance", err)
	}
	report := fire(session.ID, "report only", api.InboxInfoOnly, "Review complete.", "Report ready.")
	owner.request("POST", path+"/"+report.ItemID+"/approve", "report", req, nil, 409)
	var dismissed api.InboxActionResponse
	owner.request("POST", path+"/"+report.ItemID+"/dismiss", "", nil, &dismissed, 200)
	if dismissed.Item.Status != api.InboxDismissed || dismissed.ExecutionRunID != "" || dismissed.Item.DecidedAt.IsZero() {
		t.Fatal("expected an informational dismissal")
	}
	next := fire(session.ID, "review again", api.InboxPendingApproval, "Review complete.", "Report ready.")
	owner.request("POST", agentAPIPrefix+"/inbox/"+next.ItemID+"/dismiss", "", struct{}{}, nil, 200)
	owner.request("POST", path+"/"+next.ItemID+"/approve", "first", req, nil, 409)

	task, err := harness.Manual(dot, newUUID(), harness.Task)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.CreateTask(ctx, task); err != nil {
		t.Fatal(err)
	}
	notes := fire(task.ID, "review notes", api.InboxPendingApproval)
	var global struct{ Items []api.ProactiveInboxItem }
	owner.request("GET", path, "", nil, &global, 200)
	if len(global.Items) != 4 || global.Items[0].SessionID != task.ID || global.Items[1].SessionID != session.ID {
		t.Fatal("global inbox did not combine both sessions in recency order")
	}
	var taskReceipt api.InboxActionResponse
	owner.request("POST", agentAPIPrefix+"/inbox/"+notes.ItemID+"/approve", "notes",
		api.ApproveInboxItemRequest{ExpectedActionHash: notes.ActionHash}, &taskReceipt, 202)
	if taskReceipt.SessionID != task.ID || taskReceipt.Item.ActionKind != "foreground_task" {
		t.Fatal("foreground task lost its source conversation")
	}
	owner.verifyTurns(agentRunReceipt{Run: taskReceipt.ExecutionRunID, Session: task.ID}, "Review complete.")
	m := readInboxMetrics(t, owner, agentAPIPrefix+"/inbox/metrics")
	if m.Proposed != 3 || m.Approved != 2 || m.Dismissed != 1 || m.InfoOnly != 1 || m.AdoptionRate == nil ||
		*m.AdoptionRate != 2.0/3 || m.CalendarApproved != 0 || m.VerifiedRate != nil {
		t.Fatalf("misclassified approved turns or dismissed information: %+v", m)
	}
}

func TestInboxConnectorOverrides(t *testing.T) {
	p := engine.HarnessProfile{ToolNames: []string{"gmail_send_message", "github_list_issues", "gcal_create_event", "run_tool_script"}}
	for target, want := range map[string][]string{
		"google":             {"gmail_send_message", "gcal_create_event"},
		"gmail":              {"gmail_send_message"},
		"github_list_issues": {"github_list_issues"},
		"unknown":            {},
	} {
		limits := inboxConnectorOverrides(p, target)
		if limits.ToolNames == nil || !slices.Equal(limits.ToolNames, want) {
			t.Errorf("target %q granted %v, want %v", target, limits.ToolNames, want)
		}
	}
}
