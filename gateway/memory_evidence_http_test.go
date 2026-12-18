package gateway

import (
	"database/sql"
	"maps"
	"net/http"
	"os"
	"reflect"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/memory"
	"github.com/lamp-agent/lampos/harness/store"
)

func TestMemoryEvidence(t *testing.T) {
	for _, mode := range []string{"local", "split", "postgres"} {
		t.Run(mode, func(t *testing.T) {
			if mode != "postgres" {
				h, repo := studioTestGateway(t, mode == "split")
				testMemoryEvidence(t, h, repo, nil)
				return
			}
			dsn := os.Getenv("LAMP_TEST_POSTGRES_DSN")
			if dsn == "" {
				t.Skip("set LAMP_TEST_POSTGRES_DSN")
			}
			db, err := sql.Open("postgres", agentFixturePostgres(t, dsn))
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			repo := store.NewPostgres(db)
			s := &service{roles: Roles{Gateway: true, Harness: true}, repo: repo, db: db, access: studioAccess()}
			testMemoryEvidence(t, s.handler(func() bool { return true }), repo, db)
		})
	}
}

func testMemoryEvidence(t *testing.T, h http.Handler, repo store.Repository, db *sql.DB) {
	t.Helper()
	ctx := t.Context()
	const path = "/v1/memory/evidence"
	item := createStudioItem(t, h, "owner", "Atlas launches in July", "SEMANTIC", harness.UserGlobal, "", 5)
	dot, session, err := repo.EnsureDot(ctx, studioOwner)
	if err != nil {
		t.Fatal(err)
	}
	session.AgentID, session.AgentVersion = api.DefaultAgentID, 1
	before, err := repo.MemoryGeneration(ctx, session)
	if err != nil {
		t.Fatal(err)
	}
	base := map[string]any{
		"memory_id": item.ID, "modality": api.EvidenceArtifactChunk, "artifact_uri": "artifact://atlas",
		"content_sha256": strings.Repeat("a", 64), "title": "Project plan", "quote_excerpt": "Launch in July",
	}
	query := path + "?memory_id=" + item.ID
	list := func(url, token string) []api.EvidenceAnchor {
		t.Helper()
		res := studioRequest(t, h, "GET", url, token, nil, 200)
		items := studioJSON[api.MemoryEvidenceList](t, res).Items
		if items == nil || res.Header().Get("Cache-Control") != "no-store" {
			t.Fatal("expected a private evidence list")
		}
		return items
	}
	studioRequest(t, h, "GET", query, "", nil, 401)
	studioRequest(t, h, "POST", path, "", base, 401)
	for _, bad := range []string{path, path + "?memory_id=invalid", query + "&memory_id=" + item.ID, query + "&tenant_id=spoof"} {
		studioRequest(t, h, "GET", bad, "owner", nil, 400)
	}
	want := map[string]api.EvidenceAnchor{}
	for _, fields := range []map[string]any{
		{}, {"modality": "image_region", "bbox_json": []float64{0.2, 0.3, 0.8, 0.4}, "mime_type": "image/png"},
		{"modality": "audio_video_span", "start_ms": 0, "end_ms": 2500, "mime_type": "video/mp4"},
		{"modality": "document_page", "page_number": 7, "mime_type": "application/pdf"},
	} {
		in := maps.Clone(base)
		maps.Copy(in, fields)
		a := studioJSON[api.EvidenceAnchor](t, studioRequest(t, h, "POST", path, "owner", in, 201))
		if a.EvidenceID == "" || a.CreatedAt.IsZero() || a.MemoryID != item.ID || a.Modality != in["modality"] ||
			a.Title != base["title"] || a.QuoteExcerpt != base["quote_excerpt"] || a.ContentSHA256 != base["content_sha256"] {
			t.Fatalf("bad evidence: %+v", a)
		}
		want[a.EvidenceID] = a
	}
	if after, err := repo.MemoryGeneration(ctx, session); err != nil || after <= before {
		t.Fatal("attachment did not invalidate cached recall", after, err)
	}
	for _, url := range []string{query, "/v1/memory/" + item.ID + "/evidence", studioPath + "/" + item.ID + "/evidence", studioPath + "/evidence?memory_id=" + item.ID} {
		got := list(url, "owner")
		if len(got) != len(want) {
			t.Fatalf("wrong evidence count: %v", got)
		}
		for _, a := range got {
			if !reflect.DeepEqual(a, want[a.EvidenceID]) {
				t.Fatalf("anchor changed: %+v", a)
			}
		}
	}
	for _, token := range []string{"other-tenant", "other-user"} {
		createStudioItem(t, h, token, "Atlas launches in July", "SEMANTIC", harness.UserGlobal, "", 5)
		studioRequest(t, h, "POST", path, token, base, 404)
		if len(list(query, token)) != 0 {
			t.Fatal("another owner can see evidence")
		}
	}
	page := studioJSON[studioPage](t, studioRequest(t, h, "GET", studioPath+"/items", "owner", nil, 200))
	if len(page.Items) != 1 || page.Items[0].EvidenceCount != 4 {
		t.Fatalf("studio evidence counts: %v", page)
	}
	assertRecall := func(forgotten bool) {
		t.Helper()
		verify := func(rows []harness.Memory, err error) {
			t.Helper()
			if err != nil || (forgotten && len(rows) != 0) || (!forgotten &&
				(len(rows) != 1 || rows[0].Fact != item.Fact || !strings.HasPrefix(rows[0].Citation, "[source: Project plan#p7 | "))) {
				t.Fatalf("recall after forget=%t: %+v, %v", forgotten, rows, err)
			}
		}
		verify(repo.SearchAgent(ctx, studioOwner, dot.ID, session.AgentID, true, "Atlas"))
		if db != nil {
			verify((memory.Postgres{DB: db}).HybridSearch(ctx, session, true, memory.Query{Text: "Atlas", IncludeSupersededHistory: true}))
		}
	}
	assertRecall(false)
	if db != nil {
		// Retiring a single source leaves the fact and its other sources live.
		if _, err := db.ExecContext(ctx, `UPDATE memory_evidence_anchors SET forgotten_at=clock_timestamp()
 WHERE tenant_id=$1 AND user_id=$2 AND memory_id=$3 AND modality='document_page'`, studioOwner.TenantID, studioOwner.UserID, item.ID); err != nil {
			t.Fatal(err)
		}
		live := list(query, "owner")
		rows, err := (memory.Postgres{DB: db}).HybridSearch(ctx, session, true, memory.Query{Text: "Atlas"})
		if err != nil || len(live) != 3 || len(rows) != 1 || !strings.Contains(rows[0].Citation, live[0].EvidenceID) ||
			strings.Contains(rows[0].Citation, "#p7") {
			t.Fatalf("stale citation after source retirement: %+v, %v", rows, err)
		}
	}
	studioRequest(t, h, "DELETE", studioPath+"/items/"+item.ID, "owner", nil, 204)
	assertRecall(true)
	if len(list(query, "owner")) > 0 {
		t.Fatal("forgotten citations remained visible")
	}
	studioRequest(t, h, "POST", path, "owner", base, 404)
	if db != nil {
		var n int
		if err := db.QueryRowContext(ctx, `SELECT count(*) FROM memory_evidence_anchors WHERE tenant_id=$1 AND user_id=$2
 AND memory_id=$3 AND forgotten_at IS NOT NULL`, studioOwner.TenantID, studioOwner.UserID, item.ID).Scan(&n); err != nil || n != 4 {
			t.Fatalf("closed %d anchors, %v", n, err)
		}
	}
}

func TestMemoryEvidenceRejectsInvalidSources(t *testing.T) {
	h, _ := studioTestGateway(t, true)
	item := createStudioItem(t, h, "owner", "A fact", "SEMANTIC", harness.UserGlobal, "", 5)
	for _, fields := range []map[string]any{
		{"tenant_id": "spoof"}, {"evidence_id": "client-generated"}, {"modality": "unrecognized"},
		{"content_sha256": "invalid"}, {"artifact_uri": "https://example.org/file?signature=private"},
		{"artifact_uri": "https://user:password@example.org"}, {"artifact_uri": "javascript:alert(1)"},
		{"page_number": 2}, {"modality": "document_page", "page_number": 0}, {"modality": "document_page"},
		{"modality": "image_region", "bbox_json": []float64{0, 0, 1}},
		{"modality": "image_region", "bbox_json": []float64{0, 0, 0, 1}},
		{"modality": "image_region", "bbox_json": []float64{0, .1, 1, 1}},
		{"modality": "audio_video_span", "start_ms": 1, "end_ms": 1},
		{"modality": "audio_video_span", "end_ms": 20},
	} {
		in := map[string]any{"memory_id": item.ID, "modality": "artifact_chunk", "artifact_uri": "artifact://doc", "content_sha256": strings.Repeat("a", 64)}
		maps.Copy(in, fields)
		studioRequest(t, h, "POST", studioPath+"/evidence", "owner", in, 400)
	}
}
