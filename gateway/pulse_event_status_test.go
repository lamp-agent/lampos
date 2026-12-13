package gateway

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/pulse"
	"github.com/lamp-agent/lampos/api/pulse/client"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/scheduler/rpc"
)

type eventStatusProbe struct {
	pulse.Control
	caller pulse.Caller
	id     string
	runID  string
}

func (p *eventStatusProbe) EventStatus(_ context.Context, c pulse.Caller, id string, q pulse.EventStatusQuery) (pulse.EventStatus, error) {
	if c != p.caller || id != p.id || q.AgentID != "orders-agent" {
		return pulse.EventStatus{}, api.ErrForbidden
	}
	switch q.ExternalEventID {
	case "buffered":
		return pulse.EventStatus{Status: "BUFFERED"}, nil
	case "discarded":
		return pulse.EventStatus{Status: "CANCELED"}, nil
	case "suppressed", "reviewed", "closed", "ineligible":
		r := pulse.EventStatus{Status: "COMPLETED", RunID: p.runID, BatchSize: 2}
		if q.ExternalEventID == "suppressed" {
			r.Status = "COMPLETED_SUPPRESSED"
		}
		if q.IncludeReview {
			r.ReviewState = map[string]string{"suppressed": "OPEN", "reviewed": "REVIEWED", "closed": "CLOSED", "ineligible": "INELIGIBLE"}[q.ExternalEventID]
		}
		return r, nil
	case "legacy":
		return pulse.EventStatus{Status: "COMPLETED", RunID: p.runID, BatchSize: 2}, nil
	case "unrequested":
		return pulse.EventStatus{Status: "COMPLETED", RunID: p.runID, BatchSize: 2, ReviewState: "OPEN"}, nil
	case "premature":
		return pulse.EventStatus{Status: "RUNNING", RunID: p.runID, BatchSize: 2, ReviewState: "OPEN"}, nil
	case "unknown-state":
		return pulse.EventStatus{Status: "COMPLETED", RunID: p.runID, BatchSize: 2, ReviewState: "UNKNOWN"}, nil
	case "incomplete":
		return pulse.EventStatus{Status: "QUEUED", RunID: p.runID}, nil
	case "old-scheduler":
		return pulse.EventStatus{}, api.ErrInvalid
	}
	return pulse.EventStatus{}, pulse.ErrNotFound
}

func TestManagedEventStatusGatewayRPC(t *testing.T) {
	keys, err := identity.NewDevelopmentAuthorities()
	if err != nil {
		t.Fatal(err)
	}
	probe := &eventStatusProbe{id: newUUID(), runID: newUUID(),
		caller: pulse.Caller{Owner: api.Scope{TenantID: "app.orders", UserID: "customer"}, ActorID: "buyer", ActorType: "HUMAN", AnalysisOnly: true}}
	server := httptest.NewServer(rpc.NewHandler(probe, keys[identity.Scheduler]))
	defer server.Close()
	key, operator := newUUID(), newUUID()
	s := &service{access: studioAccess(), roles: Roles{Gateway: true, Harness: true},
		config: Config{SchedulerURL: server.URL, authorities: keys},
		tenantApps: &tenantAppRegistry{apps: map[string]tenantApp{
			"orders": {appPolicy: appPolicy{ID: "orders", Managed: true, Allowed: []string{"orders-agent"}},
				key: sha256.Sum256([]byte(key)), settings: TenantAppConfig{Status: "ACTIVE"}},
			"shop": {appPolicy: appPolicy{ID: "shop", Allowed: []string{"orders-agent"}},
				key: sha256.Sum256([]byte(operator)), settings: TenantAppConfig{Status: "ACTIVE"}},
		}}}
	if err := s.initPulses(t.Context(), nil); err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	s.mountPulse(mux)
	path := agentAPIPrefix + "/triggers/" + probe.id + "/event-status"
	post := func(credential, actorType, body string, want int) string {
		t.Helper()
		req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		if credential == "" {
			req.Header.Set("Authorization", "Bearer owner")
		} else {
			req.Header.Set("X-Lamp-App-Key", credential)
			req.Header.Set("X-Lamp-User-ID", "customer")
			req.Header.Set("X-Lamp-Actor-ID", "buyer")
			if actorType != "" {
				req.Header.Set("X-Lamp-Actor-Type", actorType)
			}
		}
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, req)
		if w.Code != want || want == 200 && w.Header().Get("Cache-Control") != "no-store" {
			t.Fatalf("event status HTTP %d, want %d", w.Code, want)
		}
		return strings.TrimSpace(w.Body.String())
	}
	const buffered = `{"external_event_id":"buffered"}`
	if post(key, "", buffered, 200) != `{"status":"BUFFERED"}` ||
		post(key, "", `{"include_review":true,"external_event_id":"buffered"}`, 200) != `{"status":"BUFFERED"}` ||
		post(key, "HUMAN", `{"external_event_id":"discarded"}`, 200) != `{"status":"CANCELED"}` ||
		post(key, "HUMAN", `{"external_event_id":"suppressed","include_review":false}`, 200) != `{"status":"COMPLETED_SUPPRESSED","run_id":"`+probe.runID+`","batch_size":2}` ||
		post(key, "HUMAN", `{"external_event_id":"suppressed"}`, 200) != `{"status":"COMPLETED_SUPPRESSED","run_id":"`+probe.runID+`","batch_size":2}` {
		t.Fatal("unexpected receipt fields")
	}
	for id, state := range map[string]string{"suppressed": "OPEN", "reviewed": "REVIEWED", "closed": "CLOSED", "ineligible": "INELIGIBLE"} {
		raw := post(key, "HUMAN", `{"include_review":true,"external_event_id":"`+id+`"}`, 200)
		var got map[string]any
		want := "COMPLETED"
		if id == "suppressed" {
			want = "COMPLETED_SUPPRESSED"
		}
		if json.Unmarshal([]byte(raw), &got) != nil || len(got) != 4 || got["review_state"] != state ||
			got["status"] != want || got["run_id"] != probe.runID || got["batch_size"] != 2.0 {
			t.Fatalf("invalid review lookup for %s", id)
		}
	}
	post("", "", buffered, 403)
	post(operator, "HUMAN", buffered, 403)
	post(key, "AGENT", buffered, 403)
	post(key, "HUMAN", `{"external_event_id":"unknown"}`, 404)
	post(key, "HUMAN", `{"external_event_id":"incomplete"}`, 503)
	post(key, "HUMAN", `{"external_event_id":"old-scheduler"}`, 503)
	post(key, "HUMAN", `{"external_event_id":"old-scheduler","include_review":true}`, 503)
	post(key, "HUMAN", `{"external_event_id":"legacy"}`, 200)
	const optIn = `{"external_event_id":"suppressed","include_review":true}`
	post("", "", optIn, 403)
	post(operator, "HUMAN", optIn, 403)
	post(key, "AGENT", optIn, 403)
	post(key, "HUMAN", strings.Repeat(" ", client.MaxEventBytes)+buffered, 413)
	for _, body := range []string{"", "null", "{}", "[]", buffered + "{}", "{\"external_event_id\":\"\xff\"}",
		`{"external_event_id":null}`, `{"external_event_id":" "}`, `{"external_event_id":1}`,
		`{"External_Event_Id":"buffered"}`, `{"external_event_id":"first","external_event_id":"buffered"}`,
		`{"include_review":true}`, `{"external_event_id":"buffered","include_review":null}`,
		`{"external_event_id":"buffered","include_review":1}`, `{"external_event_id":"buffered","include_review":"true"}`,
		`{"external_event_id":"buffered","include_review":{}}`, `{"external_event_id":"buffered","include_review":[]}`,
		`{"external_event_id":"buffered","Include_Review":true}`, `{"external_event_id":"buffered","review_state":"OPEN"}`,
		`{"external_event_id":"buffered","include_review":false,"include_review":true}`,
		`{"include_review":true,"external_event_id":"buffered","include_review":false}`,
		`{"external_event_id":"buffered","agent_id":"orders-agent"}`, `{"external_event_id":"buffered","payload":{}}`} {
		post(key, "HUMAN", body, 400)
	}

	worker := probe.caller
	worker.Fence = &pulse.LeaseFence{RunID: newUUID(), Epoch: 1, SessionID: newUUID(), AgentID: "orders-agent", AgentVersion: 1}
	_, err = s.runtimePulse.(pulse.EventStatusReader).EventStatus(t.Context(), worker, probe.id,
		pulse.EventStatusQuery{AgentID: "orders-agent", ExternalEventID: "buffered"})
	if !errors.Is(err, api.ErrForbidden) {
		t.Fatalf("Runtime queried a managed event: %v", err)
	}

	// A mixed-version Scheduler may quietly omit a requested state. In
	// both deployment modes reject unbound or malformed lookup results.
	for _, reader := range []pulse.Control{s.pulse, probe} {
		s.pulse = reader
		for _, body := range []string{
			`{"external_event_id":"legacy","include_review":true}`,
			`{"external_event_id":"unrequested"}`,
			`{"external_event_id":"unrequested","include_review":false}`,
			`{"external_event_id":"premature","include_review":true}`,
			`{"external_event_id":"unknown-state","include_review":true}`,
		} {
			raw := post(key, "HUMAN", body, 503)
			if strings.Contains(raw, "review_state") || strings.Contains(raw, probe.runID) {
				t.Fatal("invalid review state returned to caller")
			}
		}
	}
}
