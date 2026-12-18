package gateway

import (
	"database/sql"
	"net/http"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/store"
)

func studioRange(axis string, from, until time.Time) string {
	return url.Values{"axis": {axis}, "from": {from.Format(time.RFC3339Nano)}, "until": {until.Format(time.RFC3339Nano)}}.Encode()
}

func testStudioHistory(t *testing.T, h http.Handler, postgres bool) {
	t.Helper()
	const path = studioPath + "/items?"
	const fact = "Only a cobalt umbrella"
	a := createStudioItem(t, h, "owner", "Only a   COBALT umbrella.", "SEMANTIC", harness.UserGlobal, "", 8)
	const anchors = "/v1/memory/evidence"
	anchor := studioJSON[api.EvidenceAnchor](t, studioRequest(t, h, "POST", anchors, "owner", api.CreateMemoryEvidenceRequest{
		MemoryID: a.ID, Modality: api.EvidenceArtifactChunk, ArtifactURI: "artifact://umbrella", ContentSHA256: strings.Repeat("a", 64),
	}, 201))
	b := createStudioItem(t, h, "owner", fact, "SEMANTIC", harness.UserGlobal, "", 5)
	studioRequest(t, h, "POST", studioPath+"/consolidate", "owner", nil, 200)
	evidence := func(id string) []api.EvidenceAnchor {
		t.Helper()
		return studioJSON[api.MemoryEvidenceList](t, studioRequest(t, h, "GET", anchors+"?memory_id="+id, "owner", nil, 200)).Items
	}
	page := func(query string, n int) []studioItem {
		t.Helper()
		rec := studioRequest(t, h, "GET", path+query, "owner", nil, 200)
		got := studioJSON[studioPage](t, rec)
		if rec.Header().Get("Cache-Control") != "no-store" || len(got.Items) != n || got.EvidenceTimeAvailable != postgres {
			t.Fatalf("GET %s: %s", query, rec.Body)
		}
		return got.Items
	}
	active := page("", 1)[0]
	if active.ID != b.ID || active.Fact != fact || active.Salience != 8 || active.EvidenceCount != 1 {
		t.Fatalf("expected the newest fact with merged salience and evidence, got %+v", active)
	}
	if got := evidence(active.ID); len(got) != 1 || got[0].EvidenceID != anchor.EvidenceID || got[0].MemoryID != b.ID || len(evidence(a.ID)) != 0 {
		t.Fatalf("expected the original citation on the newest fact, got %+v", got)
	}
	if active.SupersededAt != nil || active.Evidence != nil {
		t.Fatal("a manual entry must not report supersession or evidence")
	}
	history := page("history=true&q=COBALT&kind=SEMANTIC", 2)
	if history[0].ID == active.ID {
		history[0] = history[1]
	}
	old := history[0]
	if !old.Merged || old.SupersededAt == nil || old.ID == active.ID {
		t.Fatal("missing superseded duplicate")
	}
	for _, token := range []string{"other-tenant", "other-user"} {
		if got := listStudioItems(t, h, token, "?history=true"); len(got) != 0 {
			t.Fatal("history escaped the owner")
		}
	}
	start, err := time.Parse(time.RFC3339Nano, a.IngestedAt)
	if err != nil {
		t.Fatal(err)
	}
	page("history=true&"+studioRange("recorded", start.Add(-time.Hour), start), 0)
	page("history=true&"+studioRange("recorded", start, start.Add(time.Hour)), 2)
	page("history=true&"+studioRange("valid", *old.SupersededAt, old.SupersededAt.Add(time.Hour)), 1)
	page("history=true&"+studioRange("evidence", start, start.Add(time.Hour)), 0)
	for _, bad := range []string{
		"history=1", "history=true&history=false", "axis=valid", "from=", "from=%zz", "until=invalid",
		studioRange("unknown", start, start.Add(time.Hour)), studioRange("recorded", start, start),
		studioRange("recorded", start, start.Add(367*24*time.Hour)), "axis=valid&" + studioRange("valid", start, start.Add(time.Hour)),
	} {
		studioRequest(t, h, "GET", path+bad, "owner", nil, 400)
	}
	studioRequest(t, h, "DELETE", studioPath+"/items/"+active.ID, "owner", nil, 204)
	page("history=true", 0)
	if len(evidence(active.ID))+len(evidence(a.ID)) != 0 {
		t.Fatal("forget retained merged citations")
	}
}

func TestMemoryStudioHistory(t *testing.T) {
	for _, split := range []bool{false, true} {
		h, _ := studioTestGateway(t, split)
		testStudioHistory(t, h, false)
	}
}

func TestMemoryStudioTimePostgres(t *testing.T) {
	dsn := os.Getenv("LAMP_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("set LAMP_TEST_POSTGRES_DSN")
	}
	db, err := sql.Open("postgres", agentFixturePostgres(t, dsn))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := t.Context()
	repo := store.NewPostgres(db)
	s := &service{roles: Roles{Gateway: true, Harness: true}, repo: repo, db: db, access: studioAccess()}
	h := s.handler(func() bool { return true })
	testStudioHistory(t, h, true)
	item := createStudioItem(t, h, "owner", "Original source", "SEMANTIC", harness.UserGlobal, "", 5)
	createStudioItem(t, h, "owner", "Newer unrelated memory", "SEMANTIC", harness.UserGlobal, "", 5)
	_, session, err := repo.EnsureDot(ctx, studioOwner)
	if err != nil {
		t.Fatal(err)
	}
	if err := repo.Append(ctx, harness.SessionEvent{ID: newUUID(), Owner: session.Owner, SessionID: session.ID, DotID: session.DotID, Role: api.User, Text: item.Fact, Modality: api.Text}, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `UPDATE memories SET source_session_id=$2,source_start_seq=1,source_end_seq=1 WHERE id=$1`, item.ID, session.ID); err != nil {
		t.Fatal(err)
	}
	var at time.Time
	if err := db.QueryRowContext(ctx, `SELECT created_at FROM session_events WHERE session_id=$1 AND seq_no=1`, session.ID).Scan(&at); err != nil {
		t.Fatal(err)
	}
	query := "?limit=1&" + studioRange("evidence", at, at.Add(time.Hour))
	page := studioJSON[studioPage](t, studioRequest(t, h, "GET", studioPath+"/items"+query, "owner", nil, 200))
	if len(page.Items) != 1 || page.Items[0].ID != item.ID || page.Items[0].Evidence == nil ||
		*page.Items[0].Evidence != (studioEvidence{SessionID: session.ID, Start: 1, End: 1}) {
		t.Fatalf("evidence was not applied before limit: %+v", page)
	}
	if got := listStudioItems(t, h, "owner", "?"+studioRange("evidence", at.Add(-time.Hour), at)); len(got) != 0 {
		t.Fatal("evidence at exclusive upper bound matched")
	}
	_, other, err := repo.EnsureDot(ctx, studioOtherUser)
	if err != nil {
		t.Fatal(err)
	}
	if err := repo.Append(ctx, harness.SessionEvent{ID: newUUID(), Owner: other.Owner, SessionID: other.ID, DotID: other.DotID, Role: api.User, Text: "Other owner's session", Modality: api.Text}, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `UPDATE memories SET source_session_id=$2 WHERE id=$1`, item.ID, other.ID); err != nil {
		t.Fatal(err)
	}
	if got := listStudioItems(t, h, "owner", query); len(got) != 0 {
		t.Fatal("other owner's event matched")
	}
	page = studioJSON[studioPage](t, studioRequest(t, h, "GET", studioPath+"/items?q=Original", "owner", nil, 200))
	if len(page.Items) != 1 || page.Items[0].Evidence != nil {
		t.Fatal("foreign session reference leaked")
	}
}
