package controlrpc

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/evolution"
)

type feedbackControl struct{ row evolution.Campaign }

func (f feedbackControl) List(context.Context, api.Scope, string) ([]evolution.Campaign, error) {
	return []evolution.Campaign{{ID: "legacy", BusinessFeedbackCount: 3}, f.row}, nil
}
func (f feedbackControl) Trigger(context.Context, api.Scope, string, string) (evolution.Campaign, error) {
	return f.row, nil
}
func (f feedbackControl) TriggerForSuite(context.Context, api.Scope, string, string, int, string) (evolution.Campaign, error) {
	return f.row, nil
}
func (f feedbackControl) Decide(context.Context, api.Scope, string, string, string) (evolution.Campaign, error) {
	return f.row, nil
}

func feedbackClient(t *testing.T, h http.Handler) *Client {
	t.Helper()
	s := httptest.NewServer(h)
	t.Cleanup(s.Close)
	client, err := NewClient(s.URL, func() (string, error) { return "test-workload", nil }, s.Client().Transport)
	if err != nil {
		t.Fatal(err)
	}
	return client
}

func verifyFeedbackWorkload(token string) error {
	if token != "test-workload" {
		return api.ErrForbidden
	}
	return nil
}

func TestCampaignFeedbackThroughControlRPC(t *testing.T) {
	ctx := t.Context()
	o := api.Scope{TenantID: "t", UserID: "u"}
	id := "0f6b8e99-5aba-4679-bf31-6a19a7fa0344"
	row := evolution.Campaign{ID: id, AgentID: "assistant", BusinessFeedbackCount: 5, BusinessFeedbackReasons: map[string]int{"incomplete_task": 2, "missed_context": 1}}
	client := feedbackClient(t, NewHandler(feedbackControl{row: row}, verifyFeedbackWorkload))
	check := func(got evolution.Campaign, err error) {
		t.Helper()
		if err != nil || got.ID != id || got.BusinessFeedbackCount != 5 || !maps.Equal(got.BusinessFeedbackReasons, row.BusinessFeedbackReasons) {
			t.Fatal("feedback dropped by control channel", err)
		}
	}
	records, err := client.List(ctx, o, row.AgentID)
	if err != nil || len(records) != 2 || records[0].BusinessFeedbackCount != 3 || records[0].BusinessFeedbackReasons != nil {
		t.Fatal("list compatibility", err)
	}
	check(records[1], nil)
	check(client.Trigger(ctx, o, row.AgentID, id))
	check(client.TriggerForSuite(ctx, o, row.AgentID, id, 1, strings.Repeat("a", 64)))
	check(client.Decide(ctx, o, row.AgentID, id, "approve"))
}

func TestInvalidCampaignFeedbackFailsClosed(t *testing.T) {
	o := api.Scope{TenantID: "t", UserID: "u"}
	broken := evolution.Campaign{ID: "private", BusinessFeedbackCount: 3, BusinessFeedbackReasons: map[string]int{"private text": 1}}
	h := NewHandler(feedbackControl{row: broken}, verifyFeedbackWorkload)
	body, _ := json.Marshal(request{Action: "list", Owner: o, Agent: "assistant"})
	req := httptest.NewRequest(http.MethodPost, Path, strings.NewReader(string(body)))
	req.Header.Set("Authorization", "Bearer test-workload")
	response := httptest.NewRecorder()
	h.ServeHTTP(response, req)
	if response.Code != http.StatusServiceUnavailable || response.Body.Len() != 0 {
		t.Fatal("a malformed page leaked through the server")
	}

	// The client must also reject a malformed row from an older service. It
	// cannot return a valid-looking prefix or classify a duplicate JSON key.
	for _, raw := range []string{
		`[{"campaign_id":"first"},{"business_feedback_count":1,"business_feedback_reasons":{"private text":1}}]`,
		`[{"campaign_id":"first"},{"business_feedback_count":2,"business_feedback_reasons":{"wrong_tool":1,"wrong_tool":1}}]`,
		`[{"campaign_id":"first"},{"business_feedback_count":1,"business_feedback_reasons":{"wrong_tool":2}}]`,
	} {
		client := feedbackClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = io.WriteString(w, raw) }))
		if rows, err := client.List(t.Context(), o, "assistant"); !errors.Is(err, ErrUnavailable) || rows != nil {
			t.Fatal("client exposed malformed or partial aggregates", err)
		}
	}
}
