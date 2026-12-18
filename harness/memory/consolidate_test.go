package memory_test

import (
	"database/sql"
	"errors"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/memory"
	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
)

func TestPostgresConsolidation(t *testing.T) {
	db, repo := memoryTestPostgres(t)
	ctx := t.Context()
	session, evidence := weaveSession(t, db, repo, api.Scope{TenantID: "consolidate", UserID: "resident"})
	foreign, _ := weaveSession(t, db, repo, api.Scope{TenantID: "foreign-consolidate", UserID: "resident"})
	lease := evidence("We prefer using the train.", "")
	p := memory.Postgres{DB: db}
	scope := memory.ConsolidationScope{Session: session, Lease: lease}
	if err := p.Consolidate(ctx, scope); !errors.Is(err, api.ErrForbidden) {
		t.Fatalf("ordinary weave run used for consolidation: %v", err)
	}
	if _, err := db.ExecContext(ctx, `UPDATE agent_runs SET input='{"consolidate_memory":true}' WHERE id=$1`, lease.RunID); err != nil {
		t.Fatal(err)
	}
	stale := scope
	stale.Lease.Epoch++
	if err := p.Consolidate(ctx, stale); !errors.Is(err, api.ErrConflict) {
		t.Fatalf("stale consolidation lease: %v", err)
	}
	const otherAgent = "consolidation-specialist"
	if _, err := db.ExecContext(ctx, `BEGIN;
 INSERT INTO agent_definitions(id,visibility,archetype) VALUES ('consolidation-specialist','SYSTEM','TASK_SPECIALIST');
 INSERT INTO agent_versions(agent_id,version,system_prompt,model_role_overrides,harness_defaults,tool_policy,mounted_skills,sandbox_policy,memory_policy,handoff_agent_ids)
 VALUES ('consolidation-specialist',1,'test','{}','{}','{}','[]','NONE','AGENT_ONLY','[]'); COMMIT;`); err != nil {
		t.Fatal(err)
	}

	insertFact := func(s harness.Session, agent, kind, fact string, age, accesses int, source any) string {
		t.Helper()
		var id string
		err := db.QueryRowContext(ctx, `INSERT INTO memories(id,dot_id,scope,agent_id,memory_kind,content,created_at,valid_from,
 access_count,last_accessed_at,source_session_id,source_start_seq,source_end_seq)
 VALUES(gen_random_uuid(),$1,CASE WHEN $2='' THEN 'USER_GLOBAL' ELSE 'AGENT_SCOPED' END,NULLIF($2,''),$3,$4,
 now()-$5::int*interval '1 day',now()-$5::int*interval '1 day',$6,CASE WHEN $6::int>0 THEN now() END,
 $7::uuid,CASE WHEN $7::uuid IS NOT NULL THEN 1 END,CASE WHEN $7::uuid IS NOT NULL THEN 1 END) RETURNING id`,
			s.DotID, agent, kind, fact, age, accesses, source).Scan(&id)
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	winner := insertFact(session, session.AgentID, "SEMANTIC", "I prefer using the train", 29, 2, nil)
	copy := insertFact(session, session.AgentID, "SEMANTIC", "I prefer using the train", 30, 2, nil)
	near := insertFact(session, session.AgentID, "SEMANTIC", "i prefer  using the train.", 31, 4, session.ID)
	future := insertFact(session, session.AgentID, "SEMANTIC", "I prefer using the train", -1, 0, nil)
	decayed := insertFact(session, session.AgentID, "SEMANTIC", "I do not prefer using the train", 28, 0, nil)
	reinforced := insertFact(session, session.AgentID, "PROCEDURAL", "I prefer using the train", 28, 25, nil)
	global := insertFact(session, "", "SEMANTIC", "I prefer using the train", 32, 0, nil)
	otherAgentFact := insertFact(session, otherAgent, "SEMANTIC", "I prefer using the train", 32, 0, nil)
	other := insertFact(foreign, foreign.AgentID, "SEMANTIC", "I prefer using the train", 32, 0, nil)
	if _, err := db.ExecContext(ctx, `INSERT INTO memory_evidence_anchors
 (tenant_id,user_id,evidence_id,memory_id,modality,artifact_uri,content_sha256,forgotten_at) VALUES
 ($1,$2,'older',$3,'artifact_chunk','artifact://older',repeat('1',64),NULL),
 ($1,$2,'newer',$4,'artifact_chunk','artifact://newer',repeat('2',64),NULL),
 ($1,$2,'hidden',$3,'artifact_chunk','artifact://hidden',repeat('3',64),now()),
 ($5,$2,'foreign',$3,'artifact_chunk','artifact://foreign',repeat('4',64),NULL)`,
		session.Owner.TenantID, session.Owner.UserID, near, winner, foreign.Owner.TenantID); err != nil {
		t.Fatal(err)
	}

	insertEntity := func(s harness.Session, name string, age int) string {
		t.Helper()
		var id string
		if err := db.QueryRowContext(ctx, `INSERT INTO memory_entities(dot_id,scope,agent_id,canonical_name,entity_type,normalized_name,updated_at)
 VALUES($1,'AGENT_SCOPED',$2,$3,'place',lower($3),now()-$4::int*interval '1 day') RETURNING id`,
			s.DotID, s.AgentID, name, age).Scan(&id); err != nil {
			t.Fatal(err)
		}
		return id
	}
	orphan := insertEntity(session, "orphan", 31)
	recent := insertEntity(session, "recent", 1)
	left := insertEntity(session, "left historical endpoint", 31)
	right := insertEntity(session, "right historical endpoint", 31)
	foreignEntity := insertEntity(foreign, "foreign", 31)
	if _, err := db.ExecContext(ctx, `INSERT INTO memory_edges(dot_id,scope,agent_id,source_entity_id,target_entity_id,
 relation,fact,valid_from,valid_to,ingested_at,invalidated_at)
 VALUES($1,'AGENT_SCOPED',$2,$3,$4,'visited','visited the station',
 now()-interval '40 days',now()-interval '32 days',now()-interval '40 days',now()-interval '32 days')`,
		session.DotID, session.AgentID, left, right); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO memory_edges(dot_id,scope,agent_id,source_entity_id,target_entity_id,
 relation,fact,source_memory_id) VALUES($1,'AGENT_SCOPED',$2,$3,$4,'travels','by train',$5)`,
		session.DotID, session.AgentID, recent, insertEntity(session, "destination", 1), near); err != nil {
		t.Fatal(err)
	}
	if err := p.Consolidate(ctx, scope); err != nil {
		t.Fatal(err)
	}
	type factState struct {
		salience float64
		accesses int
		next     sql.NullString
		source   sql.NullString
		start    sql.NullInt64
		end      sql.NullInt64
	}
	readFact := func(id string) factState {
		t.Helper()
		var f factState
		if err := db.QueryRowContext(ctx, `SELECT salience,access_count,superseded_by_id,source_session_id,source_start_seq,source_end_seq
 FROM memories WHERE id=$1`, id).Scan(&f.salience, &f.accesses, &f.next, &f.source, &f.start, &f.end); err != nil {
			t.Fatal(err)
		}
		return f
	}
	gotWinner := readFact(winner)
	if gotWinner.next.Valid || gotWinner.accesses != 8 || gotWinner.source.String != session.ID || gotWinner.start.Int64 != 1 || gotWinner.end.Int64 != 1 {
		t.Fatalf("canonical fact did not merge evidence and usage: %+v", gotWinner)
	}
	if got := readFact(copy); got.next.String != winner {
		t.Fatalf("exact duplicate did not link to winner: %+v", got)
	}
	if got := readFact(near); got.next.String != winner || got.source.String != session.ID || got.start.Int64 != 1 {
		t.Fatalf("near duplicate lost its evidence or successor: %+v", got)
	}
	var citations bool
	if err := db.QueryRowContext(ctx, `SELECT count(*)=4 AND bool_and(memory_id=CASE
 WHEN evidence_id IN ('older','newer') THEN $1::text ELSE $2::text END) FROM memory_evidence_anchors`,
		winner, near).Scan(&citations); err != nil || !citations {
		t.Fatalf("evidence transfer altered ownership or lost citations: %v", err)
	}
	var linkedFact string
	if err := db.QueryRowContext(ctx, `SELECT source_memory_id FROM memory_edges WHERE relation='travels'`).Scan(&linkedFact); err != nil || linkedFact != winner {
		t.Fatalf("active edge references %q, want %q: %v", linkedFact, winner, err)
	}
	if got := readFact(decayed); got.next.Valid || !(got.salience > 0.1 && got.salience < 1) {
		t.Fatalf("unaccessed fact did not decay: %+v", got)
	}
	if got := readFact(reinforced); got.next.Valid || !(got.salience > 1 && got.salience <= 10) {
		t.Fatalf("accessed procedure did not reinforce: %+v", got)
	}
	for _, id := range []string{future, global, otherAgentFact, other} {
		if got := readFact(id); got.next.Valid || got.salience != 1 {
			t.Fatalf("fact outside grant changed: %+v", got)
		}
	}
	for id, want := range map[string]bool{orphan: false, recent: true, left: true, right: true, foreignEntity: true} {
		var exists bool
		if err := db.QueryRowContext(ctx, "SELECT EXISTS(SELECT FROM memory_entities WHERE id=$1)", id).Scan(&exists); err != nil || exists != want {
			t.Fatalf("entity %s exists %v, want %v, err %v", id, exists, want, err)
		}
	}
	newCopy := insertFact(session, session.AgentID, "SEMANTIC", "I prefer using the train", 1, 4, nil)
	if err := p.Consolidate(ctx, scope); err != nil || readFact(newCopy).next.Valid || readFact(winner) != gotWinner {
		t.Fatalf("same run applied more than once: %v", err)
	}
	if _, err := db.ExecContext(ctx, "UPDATE users SET erasing=true WHERE id=(SELECT user_id FROM dots WHERE id=$1)", session.DotID); err != nil {
		t.Fatal(err)
	}
	if err := p.Consolidate(ctx, scope); !errors.Is(err, api.ErrForbidden) {
		t.Fatalf("fenced owner admitted to consolidation: %v", err)
	}
}

func TestConsolidationPausesAtDefcon(t *testing.T) {
	controller, err := defcon.New(defcon.Config{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	restore, err := defcon.Install(controller)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(restore)
	for _, level := range []defcon.Level{defcon.CoreSurvival, defcon.SafeReadonly} {
		if err := controller.Override(t.Context(), level); err != nil {
			t.Fatal(err)
		}
		// No pool is installed, so this also verifies the check precedes SQL access.
		err := (memory.Postgres{}).Consolidate(t.Context(), memory.ConsolidationScope{})
		if !errors.Is(err, memory.ErrConsolidationPaused) {
			t.Fatalf("level %d consolidation: %v", level, err)
		}
	}
}
