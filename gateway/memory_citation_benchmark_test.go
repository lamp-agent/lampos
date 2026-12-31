package gateway

import (
	"database/sql"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/memory"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
)

// A fixed, source-selection test. All questions name the fact separately
// from its requested source. No text generator participates in the score.
func TestMemoryCitationAcrossMonths(t *testing.T) {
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
	host := &service{roles: Roles{Gateway: true, Harness: true}, repo: repo, db: db, access: studioAccess()}
	h := host.handler(func() bool { return true })
	dot, session, err := repo.EnsureDot(ctx, studioOwner)
	if err != nil {
		t.Fatal(err)
	}
	session.AgentID, session.AgentVersion = api.DefaultAgentID, 1
	reader := memory.Postgres{DB: db}
	// Relative creation times are fixed so the newest-only baseline is
	// independent of host wall clock jumps, request latency and ID order.
	january := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
	periods := []string{"blue 蓝色", "gold 金色", "green 绿色"}
	topics := []struct {
		label, question string
		anchor          int
	}{
		{"named page", "Aurora runbook page 3", 0},
		{"同一文件第二处", "极光部署手册第17页", 1},
		{"recording", "Aurora review recording", 2},
		{"示意图", "极光架构图截图", 3},
		{"English title", "Aurora readiness memo", 4},
		{"中文文档", "极光成本明细", 5},
		{"no source hint", "Aurora", 6},
		{"未给出来源", "极光", 6},
	}
	var facts []string
	var expected [][]api.EvidenceAnchor
	number := func(v int) *int { return &v }
	millis := func(v int64) *int64 { return &v }
	exec := func(q string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(ctx, q, args...); err != nil {
			t.Fatal(err)
		}
	}
	for i, topic := range periods {
		item := createStudioItem(t, h, "owner", "Aurora 极光 "+topic, "SEMANTIC", harness.UserGlobal, "", 6)
		facts = append(facts, item.ID)
		start := january.AddDate(0, 2*i, 0)
		exec(`UPDATE memories SET valid_from=$2,created_at=$2 WHERE id=$1`, item.ID, start)
		if i > 0 {
			exec(`UPDATE memories SET superseded_at=$2,superseded_by_id=$3 WHERE id=$1`, facts[i-1], start, item.ID)
		}
		var anchors []api.EvidenceAnchor
		for j, a := range []api.CreateMemoryEvidenceRequest{
			{Modality: api.EvidenceDocumentPage, PageNumber: number(3), Title: "Runbook 部署手册"},
			{Modality: api.EvidenceDocumentPage, PageNumber: number(17), Title: "Runbook 部署手册"},
			{Modality: api.EvidenceAudioVideoSpan, StartMS: millis(500), EndMS: millis(2400), Title: "Review"},
			{Modality: api.EvidenceImageRegion, BBoxJSON: []float64{0.25, 0, 0.75, 1}, Title: "架构图"},
			{Modality: api.EvidenceArtifactChunk, Title: "Readiness Memo"},
			{Modality: api.EvidenceDocumentPage, PageNumber: number(2), Title: "成本明细"},
			{Modality: api.EvidenceArtifactChunk, Title: "Index"},
		} {
			a.MemoryID = item.ID
			a.ArtifactURI = fmt.Sprintf("artifact://private/phase-%d/%d", i, j)
			a.ContentSHA256 = strings.Repeat("a", 64)
			a.QuoteExcerpt = "private evidence"
			saved := studioJSON[api.EvidenceAnchor](t, studioRequest(t, h, "POST", studioPath+"/evidence", "owner", a, 201))
			exec(`UPDATE memory_evidence_anchors SET created_at=$2 WHERE evidence_id=$1`, saved.EvidenceID, start.Add(time.Duration(j)*time.Minute))
			anchors = append(anchors, saved)
		}
		expected = append(expected, anchors)
	}
	// A same-phrase fact in a different scope must not become a candidate.
	if _, err := repo.AgentRegistry().Create(ctx, studioOwner, registry.Definition{ID: "other-agent", Archetype: registry.TaskSpecialist, Visibility: registry.Private},
		registry.Version{SystemPrompt: "Keep private notes."}); err != nil {
		t.Fatal(err)
	}
	for _, control := range []studioTestItem{
		createStudioItem(t, h, "owner", "Aurora 极光 private", "SEMANTIC", harness.AgentScoped, "other-agent", 9),
		createStudioItem(t, h, "other-tenant", "Aurora 极光 private", "SEMANTIC", harness.UserGlobal, "", 9),
	} {
		exec(`UPDATE memories SET valid_from=$2,created_at=$2 WHERE id=$1`, control.ID, january)
	}
	var hits, correct, newest int
	for i, id := range facts {
		from := january.AddDate(0, 2*i, 0)
		window := &harness.MemoryRange{Axis: "valid", From: from, Until: from.AddDate(0, 2, 0)}
		for _, topic := range topics {
			want := expected[i][topic.anchor]
			if want.EvidenceID == expected[i][len(expected[i])-1].EvidenceID {
				newest++
			}
			rows, err := reader.HybridSearch(ctx, session, true, memory.Query{Text: topic.question, Range: window, IncludeSupersededHistory: true})
			if err != nil {
				t.Fatal(err)
			}
			if len(rows) != 1 || rows[0].ID != id || rows[0].DotID != dot.ID {
				t.Errorf("period %d %s: got %d hits, expected only that period's authorized fact", i, topic.label, len(rows))
				continue
			}
			hits++
			if rows[0].Citation == memory.Citation(want) && !strings.Contains(rows[0].Citation, "private") {
				correct++
			} else {
				t.Errorf("period %d %s: wrong or unredacted citation", i, topic.label)
			}
		}
	}
	n := len(facts) * len(topics)
	t.Logf("historical fact %d/%d; requested anchor %d/%d; newest-only control %d/%d", hits, n, correct, n, newest, n)
}
