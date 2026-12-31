package gateway

import (
	"encoding/json"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/store"
)

func readInboxMetrics(t *testing.T, client splitAgentClient, path string) api.InboxMetrics {
	t.Helper()
	var raw map[string]json.RawMessage
	client.request("GET", path, "", nil, &raw, 200)
	keys := []string{"window_start", "as_of", "proposed", "pending", "approved", "dismissed", "expired", "info_only", "calendar_approved", "queued", "verified", "stale", "conflicts", "uncertain", "failed", "adoption_rate", "verified_rate"}
	if len(raw) != len(keys) {
		t.Fatal("unexpected metrics fields")
	}
	for _, key := range keys {
		if _, ok := raw[key]; !ok {
			t.Fatalf("missing metric %s", key)
		}
	}
	data, err := json.Marshal(raw)
	var m api.InboxMetrics
	if err != nil || json.Unmarshal(data, &m) != nil || m.AsOf.Sub(m.WindowStart) != 30*24*time.Hour ||
		m.Proposed != m.Approved+m.Pending+m.Dismissed+m.Expired || m.CalendarApproved != m.Queued+m.Verified+m.Stale+m.Uncertain+m.Failed ||
		m.Conflicts > m.Stale || m.CalendarApproved > m.Approved {
		t.Fatal("inconsistent metrics window")
	}
	return m
}

// This reference set belongs exclusively to the simulated calendar in
// TestCalendarPrepThroughAgentAPI. Match exact before/after times against
// every published proposal, including dismissed and now-expired items.
func checkCalendarMetrics(t *testing.T, owner, other splitAgentClient, origin time.Time) {
	t.Helper()
	want := [][2]int{{14, 29}, {29, -20}, {-20, -40}, {-40, -60}, {-60, -80}, {-80, -100}, {-100, -120}, {-120, -140}, {60, 80}, {80, 100}, {145, 170}, {185, 205}}
	expected := map[[2]time.Time]bool{}
	for _, pair := range want {
		expected[[2]time.Time{origin.Add(time.Duration(pair[0]) * time.Minute), origin.Add(time.Duration(pair[1]) * time.Minute)}] = true
	}
	var page struct{ Items []api.ProactiveInboxItem }
	owner.request("GET", "/inbox?limit=200", "", nil, &page, 200)
	extra := 0
	for _, item := range page.Items {
		var draft api.CalendarPrepDraft
		if item.ActionKind != api.CalendarPrep || json.Unmarshal(item.DraftPayload, &draft) != nil {
			t.Fatal("unexpected non-calendar action")
		}
		key := [2]time.Time{draft.PreviousStart.UTC(), draft.Start.UTC()}
		if !expected[key] {
			extra++
		}
		delete(expected, key)
	}
	t.Logf(`calendar_reference {"source":"fixture","expected":%d,"matched":%d,"missing":%d,"unexpected":%d,"miss_rate":%g}`,
		len(want), len(want)-len(expected), len(expected), extra, float64(len(expected))/float64(len(want)))
	if len(expected) != 0 || extra != 0 {
		t.Fatal("known calendar events and proposal receipts differ")
	}
	m := readInboxMetrics(t, owner, "/inbox/metrics")
	if m.Proposed != int64(len(want)) || m.Dismissed != 1 || m.Expired != 4 || m.Pending != 0 || m.Approved != 7 ||
		m.CalendarApproved != 7 || m.InfoOnly != 0 || m.Queued != 0 || m.Verified != 1 || m.Uncertain != 2 || m.Stale != 3 || m.Conflicts != 1 || m.Failed != 1 ||
		m.AdoptionRate == nil || *m.AdoptionRate != 7.0/8 || m.VerifiedRate == nil || *m.VerifiedRate != 1.0/7 {
		t.Fatalf("wrong calendar outcomes: %+v", m)
	}
	if foreign := readInboxMetrics(t, other, "/inbox/metrics"); foreign.Proposed != 0 || foreign.VerifiedRate != nil {
		t.Fatal("foreign calendar counts visible")
	}
}

func TestInboxMetricsAuthorizationAndWindow(t *testing.T) {
	db := interopPolicyDB(t)
	ctx := t.Context()
	repo := store.NewPostgres(db)
	_, session, err := repo.EnsureDot(ctx, studioOwner)
	if err != nil {
		t.Fatal(err)
	}
	s := &service{roles: Roles{Gateway: true, Harness: true}, access: studioAccess(), runs: repo, repo: repo, workbenchHistory: repo}
	h := httptest.NewServer(s.handler(func() bool { return true }))
	defer h.Close()
	owner := splitAgentClient{t, h.URL, "owner"}
	const path = "/v1/inbox/metrics"
	// One page cannot cover this cohort. Exclude future and old timestamps,
	// orphaned sessions, mismatched Agents and a revoked installation.
	_, err = db.ExecContext(ctx, `INSERT INTO proactive_inbox_items
	 (tenant_id,user_id,item_id,session_id,source_run_id,agent_id,title,summary,status,created_at)
	 SELECT $1,$2,'fixture-'||n,CASE WHEN n=204 THEN gen_random_uuid()::text ELSE $3 END,
	 gen_random_uuid()::text,CASE WHEN n=205 THEN 'other-agent' ELSE $4 END,
	 'Private','Private','INFO_ONLY',clock_timestamp()+CASE n WHEN 202 THEN interval '-31 days'
	 WHEN 203 THEN interval '1 hour' ELSE interval '-1 day' END FROM generate_series(1,205) n`,
		studioOwner.TenantID, studioOwner.UserID, session.ID, session.AgentID)
	if err != nil {
		t.Fatal(err)
	}
	if m := readInboxMetrics(t, owner, path); m.InfoOnly != 201 || m.Proposed != 0 || m.AdoptionRate != nil {
		t.Fatalf("partial or unauthorized cohort: %+v", m)
	}
	if _, err := db.ExecContext(ctx, `UPDATE user_agent_bindings SET enabled=false WHERE primary_session_id=$1`, session.ID); err != nil {
		t.Fatal(err)
	}
	if m := readInboxMetrics(t, owner, path); m.InfoOnly != 0 {
		t.Fatal("revoked Agent still counted")
	}
}
