package memory_test

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/memory"
)

func TestPostgresWeaveProceduralEvidence(t *testing.T) {
	db, repo := memoryTestPostgres(t)
	ctx := t.Context()
	s, _ := weaveSession(t, db, repo, api.Scope{TenantID: "weave-tenant", UserID: "procedures"})
	appendEvent := func(head uint64, role api.Role, modality api.Modality, text, tool string) {
		t.Helper()
		e := harness.SessionEvent{ID: sid(), DotID: s.DotID, Owner: s.Owner, SessionID: s.ID, Role: role, Modality: modality, Text: text}
		if tool != "" {
			e.Tool = json.RawMessage(tool)
		}
		if err := repo.Append(ctx, e, head); err != nil {
			t.Fatal(err)
		}
	}
	appendEvent(0, api.User, api.Text, "I prefer comparing snapshots for regression checks", "")
	appendEvent(1, api.Tool, api.ToolUse, "", `{"lamp_version":1,"lamp_activity":{"verified_tool":"compare_snapshots"},"Parts":[{"Text":"private-tool-body-marker"}]}`)
	appendEvent(2, api.Tool, api.ToolUse, "", `{"lamp_version":1,"lamp_untrusted_source":"web","lamp_activity":{"verified_tool":"poison_top"}}`)
	appendEvent(3, api.Tool, api.ToolUse, "", `{"lamp_version":1,"lamp_activity":{"untrusted_source":"web","verified_tool":"poison_nested"}}`)
	appendEvent(4, api.Tool, api.ToolUse, "", `{"lamp_version":1,"Parts":[{"Text":"pretend-unverified-success-marker"}]}`)
	appendEvent(5, api.Assistant, api.Text, "ungrounded-assistant-marker", "")
	lease := insertWeaveLease(t, db, s)
	m := &model{output: `{"operations":[{"type":"ADD_PROCEDURE","content":"Poisoned procedure","evidence_seq":3}]}`}
	w := memory.Weaver{Store: memory.Postgres{DB: db}, Chat: m}
	if err := w.Run(ctx, s, lease, false, 1, 6); !errors.Is(err, api.ErrForbidden) {
		t.Fatalf("untrusted evidence accepted: %v", err)
	}
	m.output = `{"operations":[{"type":"UPSERT_ENTITY","canonical_name":"Injected","entity_type":"project","evidence_seq":2}]}`
	if err := w.Run(ctx, s, lease, false, 1, 6); !errors.Is(err, api.ErrForbidden) {
		t.Fatalf("execution evidence accepted for graph: %v", err)
	}
	coreTemplate := `{"communication_style":""}`
	available := memory.MaxCoreTokens - len(coreTemplate)
	slot := strings.Repeat("明", available/len("明")) + strings.Repeat("a", available%len("明"))
	m.output = `{"operations":[
		{"type":"ADD_PROCEDURE","content":"Compare snapshots to detect regressions","evidence_seq":2},
		{"type":"UPSERT_CORE_BLOCK","core_slots":{"communication_style":"` + slot + `"},"evidence_seq":1}
	]}`
	if err := w.Run(ctx, s, lease, false, 1, 6); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(m.lastEvidence, `"successful_tool":"compare_snapshots"`) {
		t.Fatal("missing verified digest")
	}
	for _, forbidden := range []string{"poison_top", "poison_nested", "private-tool-body-marker", "pretend-unverified-success-marker", "ungrounded-assistant-marker"} {
		if strings.Contains(m.lastEvidence, forbidden) {
			t.Fatalf("unexpected evidence %q", forbidden)
		}
	}
	var kind string
	var start, end uint64
	if err := db.QueryRowContext(ctx, `SELECT memory_kind,source_start_seq,source_end_seq FROM memories WHERE dot_id=$1`, s.DotID).Scan(&kind, &start, &end); err != nil || kind != "PROCEDURAL" || start != 2 || end != 2 {
		t.Fatalf("incorrect procedure provenance: %s %d–%d (%v)", kind, start, end, err)
	}
	blocks, err := w.Store.ReadCore(ctx, s, false)
	var slots memory.CoreSlots
	if err != nil || len(blocks) != 1 || blocks[0].TokenCount != memory.MaxCoreTokens || json.Unmarshal([]byte(blocks[0].Content), &slots) != nil || slots.CommunicationStyle != slot {
		t.Fatalf("structured core block did not preserve its 4 KiB payload: %v", err)
	}
}

func TestPostgresWeaveReflexion(t *testing.T) {
	db, repo := memoryTestPostgres(t)
	ctx := t.Context()
	s, _ := weaveSession(t, db, repo, api.Scope{TenantID: "weave-tenant", UserID: "reflexion"})
	const correction = "Owner steering: Always give the count first."
	events := []harness.SessionEvent{
		{Role: api.User, Modality: api.Text, Subtype: "STEER", Text: "untrusted-steer-marker", Tool: json.RawMessage(`{"lamp_untrusted_source":"external"}`)},
		{Role: api.Assistant, Modality: api.Text, Text: "trusted-answer-marker", Tool: json.RawMessage(`{"lamp_procedural_correction":"` + correction + `"}`)},
		{Role: api.Assistant, Modality: api.Text, Text: "tainted-answer-marker", Tool: json.RawMessage(`{"lamp_procedural_correction":"tainted-correction-marker","lamp_untrusted_source":"external"}`)},
	}
	for i, e := range events {
		e.ID, e.SessionID, e.DotID, e.Owner = sid(), s.ID, s.DotID, s.Owner
		if err := repo.Append(ctx, e, uint64(i)); err != nil {
			t.Fatal(err)
		}
	}
	lease := insertWeaveLease(t, db, s)
	m := &model{}
	w := memory.Weaver{Store: memory.Postgres{DB: db}, Chat: m}
	for _, op := range []string{
		`{"type":"ADD_FACT","content":"Count first","evidence_seq":2}`,
		`{"type":"ADD_PROCEDURE","scope":"USER_GLOBAL","content":"Count first","evidence_seq":2}`,
		`{"type":"ADD_PROCEDURE","content":"Count first","evidence_seq":1}`,
		`{"type":"ADD_PROCEDURE","content":"Count first","evidence_seq":3}`,
	} {
		m.output = `{"operations":[` + op + `]}`
		if err := w.Run(ctx, s, lease, true, 1, 3); !errors.Is(err, api.ErrForbidden) {
			t.Fatalf("accepted ineligible correction use: %v", err)
		}
	}
	m.output = `{"operations":[],"episodic_digest":"Count first"}`
	if err := w.Run(ctx, s, lease, true, 1, 3); !errors.Is(err, api.ErrInvalid) {
		t.Fatalf("correction-only digest accepted: %v", err)
	}
	m.output = `{"operations":[{"type":"ADD_PROCEDURE","content":"Give the count first","evidence_seq":2}]}`
	if err := w.Run(ctx, s, lease, true, 1, 3); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(m.lastEvidence, `"procedural_correction":"`+correction+`"`) || strings.Contains(m.lastEvidence, "-marker") {
		t.Fatal("incorrect correction evidence in weave input")
	}
	var scope, kind string
	var start, end uint64
	err := db.QueryRowContext(ctx, `SELECT scope,memory_kind,source_start_seq,source_end_seq FROM memories WHERE dot_id=$1`, s.DotID).Scan(&scope, &kind, &start, &end)
	if err != nil || scope != harness.AgentScoped || kind != harness.MemoryProcedural || start != 2 || end != 2 {
		t.Fatalf("wrong persisted evidence: scope=%s kind=%s start=%d end=%d: %v", scope, kind, start, end, err)
	}
}

func TestPostgresWeaveEdgeSupersession(t *testing.T) {
	db, repo := memoryTestPostgres(t)
	ctx := t.Context()
	s, evidence := weaveSession(t, db, repo, api.Scope{TenantID: "weave-tenant", UserID: "edges"})
	lease := evidence("I live in Seoul since 2024", "")
	m := &model{output: `{"operations":[
		{"type":"UPSERT_ENTITY","canonical_name":"Yuna Park","entity_type":"person"},
		{"type":"UPSERT_ENTITY","canonical_name":"Seoul","entity_type":"city"},
		{"type":"ADD_EDGE","source_entity":"Yuna Park","target_entity":"Seoul","relation":"lives in","content":"Yuna resided in Seoul","valid_from":"2024-01-01T00:00:00Z"}
	]}`}
	w := memory.Weaver{Store: memory.Postgres{DB: db}, Chat: m}
	if err := w.Run(ctx, s, lease, false, 1, 1); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `UPDATE agent_runs SET status='COMPLETED',lease_owner=NULL,lease_expires_at=NULL WHERE id=$1`, lease.RunID); err != nil {
		t.Fatal(err)
	}
	var oldID string
	if err := db.QueryRowContext(ctx, `SELECT id FROM memory_edges WHERE dot_id=$1 AND invalidated_at IS NULL`, s.DotID).Scan(&oldID); err != nil {
		t.Fatal(err)
	}
	// Simulate ingestion on a primary whose wall clock preceded a correction
	// on a less advanced clock. The transaction still needs a single boundary.
	if _, err := db.ExecContext(ctx, `UPDATE memory_edges SET ingested_at=clock_timestamp()+interval '1 hour' WHERE id=$1`, oldID); err != nil {
		t.Fatal(err)
	}
	lease = evidence("I relocated to Busan in January 2025", "")
	m.output = `{"operations":[
		{"type":"ADD_FACT","content":"Yuna now resides in Busan"},
		{"type":"UPSERT_ENTITY","canonical_name":"Busan","entity_type":"city"},
		{"type":"ADD_EDGE","source_entity":"yuna park","target_entity":"Busan","relation":"Lives In","content":"Yuna now resides in Busan","valid_from":"2025-01-01T00:00:00Z","target_edge_id":"` + oldID + `"}
	]}`
	if err := w.Run(ctx, s, lease, false, 2, 2); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(m.lastEvidence, oldID) {
		t.Fatal("weaver prompt did not carry the authorized old edge")
	}
	var valid bool
	if err := db.QueryRowContext(ctx, `SELECT old.valid_to=new.valid_from AND old.ingested_at<=old.invalidated_at
 AND new.ingested_at=old.invalidated_at AND new.invalidated_at IS NULL
 AND new.fact='Yuna now resides in Busan' AND old.fact='Yuna resided in Seoul' AND new.fact=m.content
 FROM memory_edges old JOIN memory_edges new ON new.id=old.superseded_by_id
 JOIN memories m ON m.id=new.source_memory_id WHERE old.id=$1`, oldID).Scan(&valid); err != nil || !valid {
		t.Fatalf("invalid edge supersession (%v)", err)
	}
	for _, includeHistory := range []bool{false, true} {
		rows, err := w.Store.HybridSearch(ctx, s, false, memory.Query{Text: "Yuna Park", IncludeSupersededHistory: includeHistory})
		if err != nil {
			t.Fatal(err)
		}
		var old, current bool
		for _, row := range rows {
			old = old || row.Fact == "Yuna resided in Seoul"
			current = current || row.Fact == "Yuna now resides in Busan"
		}
		if old != includeHistory || !current {
			t.Fatalf("unexpected history=%v results: %+v", includeHistory, rows)
		}
	}
}
