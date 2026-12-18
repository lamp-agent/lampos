package compliance

import (
	"errors"
	"os"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/pkg/pgpool"
)

func TestPurgeSQLScopedFencedAndRetryable(t *testing.T) {
	dsn := os.Getenv("LAMP_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("LAMP_TEST_POSTGRES_DSN not configured")
	}
	ctx := t.Context()
	db, err := pgpool.Open(ctx, dsn, 2, os.Getenv)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	exec := func(sql string, args ...any) {
		t.Helper()
		if _, err := tx.ExecContext(ctx, sql, args...); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	one := func(sql string, args ...any) string {
		t.Helper()
		var id string
		if err := tx.QueryRowContext(ctx, sql, args...).Scan(&id); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
		return id
	}
	check := func(sql string, args ...any) {
		t.Helper()
		var ok bool
		if err := tx.QueryRowContext(ctx, sql, args...).Scan(&ok); err != nil || !ok {
			t.Fatalf("%s: ok=%v err=%v", sql, ok, err)
		}
	}
	denied := func(sql string, args ...any) {
		t.Helper()
		exec("SAVEPOINT denied")
		var violation *pgconn.PgError
		if _, err := tx.ExecContext(ctx, sql, args...); !errors.As(err, &violation) || violation.Code != "23514" {
			t.Fatalf("expected a guard violation for %s, got %v", sql, err)
		}
		exec("ROLLBACK TO SAVEPOINT denied")
	}
	owner := api.Scope{TenantID: "purge-a", UserID: one("SELECT gen_random_uuid()")}
	seed := func(tenant string) (user, dot, sid string) {
		user = one(`INSERT INTO users(tenant_id,subject) VALUES(sha256(convert_to($1,'UTF8')),$2) RETURNING id`, tenant, owner.UserID)
		dot = one(`INSERT INTO dots(user_id) VALUES($1) RETURNING id`, user)
		sid = one(`INSERT INTO sessions(dot_id,kind,agent_id) VALUES($1,'PRIMARY_DOT','dot-default') RETURNING id`, dot)
		exec(`INSERT INTO session_events(id,session_id,seq_no,modality,role,text_content) VALUES(gen_random_uuid(),$1,1,'TEXT','user','private turn')`, sid)
		memory := one(`INSERT INTO memories(id,dot_id,content,source_session_id) VALUES(gen_random_uuid(),$1,'private fact',NULL) RETURNING id`, dot)
		exec(`INSERT INTO memory_evidence_anchors(tenant_id,user_id,evidence_id,memory_id,modality,artifact_uri,content_sha256)
 VALUES($1,$2,'source',$3,'artifact_chunk','artifact://personal',repeat('a',64))`, tenant, owner.UserID, memory)
		exec(`INSERT INTO proactive_inbox_items(tenant_id,user_id,item_id,session_id,source_run_id,agent_id,title,summary,status)
 VALUES($1,$2,'report',$3,'pulse','dot-default','Report','Private summary','INFO_ONLY')`, tenant, owner.UserID, sid)
		entity := func(name string) string {
			return one(`INSERT INTO memory_entities(dot_id,scope,canonical_name,normalized_name,entity_type)
VALUES($1,'USER_GLOBAL',$2,$2,'person') RETURNING id`, dot, name)
		}
		source, target := entity("source"), entity("target")
		edge := func(fact string) string {
			return one(`INSERT INTO memory_edges(dot_id,scope,source_entity_id,target_entity_id,relation,fact,source_memory_id,source_session_id)
VALUES($1,'USER_GLOBAL',$2,$3,'knows',$4,$5,$6) RETURNING id`, dot, source, target, fact, memory, sid)
		}
		prior, current := edge("earlier relation"), edge("private relation")
		exec(`UPDATE memory_edges SET invalidated_at=clock_timestamp(),superseded_by_id=$2 WHERE id=$1`, prior, current)
		exec(`INSERT INTO user_credentials(user_id,kind,provider,secret) VALUES ($1,'mcp','fixture',convert_to('lamp:v1:'||repeat('x',100),'UTF8'))`, user)
		return
	}
	uid, dot, sid := seed(owner.TenantID)
	other, otherDot, otherSession := seed("purge-b")
	if err := FenceSQL(ctx, tx, owner); !errors.Is(err, api.ErrConflict) {
		t.Fatalf("unadmitted fence: %v", err)
	}
	denied("DELETE FROM session_events WHERE session_id=$1", sid)
	summary := one(`INSERT INTO session_events(id,session_id,seq_no,modality,role,covered_through_seq_no) VALUES(gen_random_uuid(),$1,2,'COMPACTION_SUMMARY','system',1) RETURNING id`, sid)
	exec(`UPDATE sessions SET latest_summary_event_id=$2,last_seq_no=2 WHERE id=$1`, sid, summary)
	exec(`INSERT INTO sessions(dot_id,kind,parent_session_id,spawned_from_event_id,agent_id) VALUES($1,'TASK_SUBSESSION',$2,$3,'dot-default')`, dot, sid, summary)
	run := one(`INSERT INTO agent_runs(id,user_id,tenant_subject,dot_id,session_id,mode,status,input,lease_owner,lease_epoch,lease_expires_at)
  VALUES(gen_random_uuid(),$1,convert_to($2,'UTF8'),$3,$4,'immediate','RUNNING','{}','test',3,now()+interval '1 hour') RETURNING id`, uid, owner.TenantID, dot, sid)
	exec(`INSERT INTO run_stream_events(session_id,seq_no,run_id,event_type) VALUES ($1,1,$2,'model.started')`, sid, run)
	exec(`INSERT INTO friction_signals(id,user_id,agent_id,agent_version,session_id,run_id,kind) VALUES(gen_random_uuid()::text,$1,'dot-default',1,$2,$3,'USER_REWIND')`, uid, sid, run)
	canvas := one(`INSERT INTO canvas_documents(id,user_id,dot_id,agent_id,session_id,title,kind,language,content,updated_by,created_at,updated_at)
  VALUES(gen_random_uuid(),$1,$2,'dot-default',$3,'secret','markdown','','private draft','USER',now(),now()) RETURNING id`, uid, dot, sid)
	exec(`INSERT INTO canvas_revisions(canvas_id,revision,dot_id,session_id,seq_no,operation_id,request_hash,author_type,author_id,patch_summary,hunks_json,content_snapshot,created_at)
  VALUES($1,1,$2,$3,1,'op',repeat('a',64),'USER','author','change','[]','draft',now())`, canvas, dot, sid)
	denied(`DELETE FROM canvas_revisions WHERE canvas_id=$1`, canvas)
	newAgent := func(creator string) string {
		agent := one(`INSERT INTO agent_definitions(id,visibility,owner_user_id,archetype) VALUES('agent-'||replace(gen_random_uuid()::text,'-',''),'PUBLIC',$1,'COMPANION') RETURNING id`, creator)
		exec(`INSERT INTO agent_versions(agent_id,version,system_prompt,model_role_overrides,harness_defaults,tool_policy,mounted_skills,sandbox_policy,memory_policy,handoff_agent_ids,delegation_contract)
   VALUES ($1,1,'private prompt','{}','{}','{}','[]','NONE','NONE','[]','{"input_schema":{"type":"object","description":"creator-private terms"},"output_schema":{"type":"object"},"max_summary_tokens":800}')`, agent)
		return agent
	}
	shared, private, otherAgent := newAgent(uid), newAgent(uid), newAgent(other)
	for _, item := range []struct{ id, agent, tenant string }{{uid, shared, owner.TenantID}, {other, otherAgent, "purge-b"}} {
		exec(`INSERT INTO evolution_agent_suites(user_id,agent_id,version,operation_id,digest,case_count,cases)
 VALUES($1,$2,1,'create',repeat('a',64),1,'[{"prompt":"private task","answer":"private answer"}]')`, item.id, item.agent)
		exec(`INSERT INTO agent_eval_jobs(user_id,tenant_subject,agent_id,agent_version,suite_version,suite_sha256,operation_id,total)
 VALUES($1,convert_to($2,'UTF8'),$3,1,1,repeat('a',64),'run',1)`, item.id, item.tenant, item.agent)
	}
	denied(`DELETE FROM evolution_agent_suites WHERE user_id=$1`, uid)
	graphOnly := newAgent(uid)
	graphEntity := func(name string) string {
		return one(`INSERT INTO memory_entities(dot_id,scope,agent_id,canonical_name,normalized_name,entity_type)
VALUES($1,'AGENT_SCOPED',$2,$3,$3,'person') RETURNING id`, otherDot, graphOnly, name)
	}
	graphSource, graphTarget := graphEntity("source"), graphEntity("target")
	exec(`INSERT INTO memory_edges(dot_id,scope,agent_id,source_entity_id,target_entity_id,relation,fact)
VALUES($1,'AGENT_SCOPED',$2,$3,$4,'knows','foreign graph relation')`, otherDot, graphOnly, graphSource, graphTarget)
	platform := one(`INSERT INTO agent_definitions(id,visibility,archetype) VALUES('sys.purge-'||replace(gen_random_uuid()::text,'-',''),'PUBLIC_PLATFORM','TASK_SPECIALIST') RETURNING id`)
	exec(`INSERT INTO agent_versions(agent_id,version,system_prompt,model_role_overrides,harness_defaults,tool_policy,mounted_skills,sandbox_policy,memory_policy,handoff_agent_ids,delegation_contract)
   VALUES ($1,1,'platform release','{}','{}','{}','[]','NONE','NONE','[]','{"input_schema":{"type":"object"},"output_schema":{"type":"object"},"max_summary_tokens":800}')`, platform)
	exec(`INSERT INTO user_agent_bindings(user_id,agent_id) VALUES($1,$2)`, other, shared)
	exec(`INSERT INTO sessions(dot_id,agent_id,kind) VALUES($1,$2,'PRIMARY_DOT')`, otherDot, shared)
	exec(`INSERT INTO erasure_jobs(id,owner_hash,tenant_id,subject) VALUES(gen_random_uuid(),sha256(sha256(convert_to($1,'UTF8')) || convert_to($2,'UTF8')),$1,$2)`, owner.TenantID, owner.UserID)
	if err := PurgeSQL(ctx, tx, owner); !errors.Is(err, api.ErrConflict) {
		t.Fatalf("unfenced purge: %v", err)
	}
	if err := FenceSQL(ctx, tx, owner); err != nil {
		t.Fatal(err)
	}
	check(`SELECT status='CANCELED' AND lease_owner IS NULL AND lease_epoch=4 FROM agent_runs WHERE id=$1`, run)
	denied(`INSERT INTO memory_entities(dot_id,scope,canonical_name,normalized_name,entity_type)
VALUES($1,'USER_GLOBAL','late','late','person')`, dot)
	denied(`UPDATE memory_edges SET fact='late' WHERE dot_id=$1`, dot)
	denied(`INSERT INTO session_events(id,session_id,seq_no,modality,role) VALUES(gen_random_uuid(),$1,3,'TEXT','user')`, sid)
	denied(`INSERT INTO agent_runs(id,user_id,tenant_subject,dot_id,session_id,mode,input) VALUES(gen_random_uuid(),$1,'test',$2,$3,'immediate','{}')`, uid, dot, sid)
	exec(`SELECT set_config('lamp.erasing_user',$1,true)`, uid)
	denied(`DELETE FROM evolution_agent_suites WHERE user_id=$1`, uid)
	denied(`DELETE FROM session_events WHERE session_id=$1`, sid)
	exec(`UPDATE erasure_jobs SET step=3,epoch=1,claim_until=now()-interval '1 minute' WHERE owner_hash=`+hashSQL, owner.TenantID, owner.UserID)
	denied(`DELETE FROM evolution_agent_suites WHERE user_id=$1`, uid)
	denied(`DELETE FROM session_events WHERE session_id=$1`, sid)
	if err := PurgeSQL(ctx, tx, owner); !errors.Is(err, api.ErrConflict) {
		t.Fatalf("expired erasure claim: %v", err)
	}
	exec(`UPDATE erasure_jobs SET epoch=2,claim_until=now()+interval '10 minutes' WHERE owner_hash=`+hashSQL, owner.TenantID, owner.UserID)
	denied(`DELETE FROM evolution_agent_suites WHERE user_id=$1`, other)
	denied(`DELETE FROM session_events WHERE session_id=$1`, otherSession)
	denied(`UPDATE agent_versions SET system_prompt='edited' WHERE agent_id='dot-default'`)
	denied(`UPDATE agent_versions SET system_prompt='edited' WHERE agent_id=$1`, platform)
	denied(`UPDATE agent_versions SET delegation_contract='{}' WHERE agent_id=$1`, platform)
	denied(`UPDATE agent_versions SET delegation_contract=NULL WHERE agent_id=$1`, otherAgent)
	exec(`INSERT INTO computer_cluster_sandboxes(sandbox_id,owner_tenant,owner_user,tier,last_activity,record) VALUES($1,$2,$1,'HOT',now(),'{}')`, owner.UserID, owner.TenantID)
	if err := PurgeSQL(ctx, tx, owner); !errors.Is(err, api.ErrConflict) {
		t.Fatalf("live sandbox not fenced: %v", err)
	}
	exec(`UPDATE computer_cluster_sandboxes SET tier='COLD' WHERE sandbox_id=$1`, owner.UserID)
	exec(`INSERT INTO computer_sandbox_visits(sandbox_id,visit_id,expires_at) VALUES($1,'live',now()+interval '1 minute')`, hands.OwnerKey(owner))
	if err := PurgeSQL(ctx, tx, owner); !errors.Is(err, api.ErrConflict) {
		t.Fatalf("active sandbox visit not fenced: %v", err)
	}
	exec(`UPDATE computer_sandbox_visits SET expires_at=now() WHERE sandbox_id=$1`, hands.OwnerKey(owner))
	for range 2 {
		if err := PurgeSQL(ctx, tx, owner); err != nil {
			t.Fatal(err)
		}
	}
	exec("SET CONSTRAINTS ALL IMMEDIATE")
	check(`SELECT NOT EXISTS(SELECT FROM computer_sandbox_visits WHERE sandbox_id=$1)`, hands.OwnerKey(owner))
	check(`SELECT NOT EXISTS(SELECT FROM proactive_inbox_items WHERE tenant_id=$1 AND user_id=$2)
 AND NOT EXISTS(SELECT FROM memory_evidence_anchors WHERE tenant_id=$1 AND user_id=$2)
 AND EXISTS(SELECT FROM proactive_inbox_items WHERE tenant_id='purge-b' AND user_id=$2)
 AND EXISTS(SELECT FROM memory_evidence_anchors WHERE tenant_id='purge-b' AND user_id=$2)`, owner.TenantID, owner.UserID)
	check(`SELECT NOT EXISTS(SELECT FROM evolution_agent_suites WHERE user_id=$1)
 AND NOT EXISTS(SELECT FROM agent_eval_jobs WHERE user_id=$1)
 AND EXISTS(SELECT FROM evolution_agent_suites WHERE user_id=$2)
 AND EXISTS(SELECT FROM agent_eval_jobs WHERE user_id=$2)`, uid, other)
	check(`SELECT NOT EXISTS(SELECT FROM users WHERE id=$1) AND NOT EXISTS(SELECT FROM user_credentials WHERE user_id=$1)
     AND NOT EXISTS(SELECT FROM canvas_documents WHERE user_id=$1) AND NOT EXISTS(SELECT FROM friction_signals WHERE user_id=$1)
     AND NOT EXISTS(SELECT FROM agent_runs WHERE user_id=$1)`, uid)
	check(`SELECT NOT EXISTS(SELECT FROM sessions WHERE dot_id=$1) AND NOT EXISTS(SELECT FROM memories WHERE dot_id=$1)`, dot)
	check(`SELECT NOT EXISTS(SELECT FROM memory_entities WHERE dot_id=$1) AND NOT EXISTS(SELECT FROM memory_edges WHERE dot_id=$1)`, dot)
	check(`SELECT NOT EXISTS(SELECT FROM session_events WHERE session_id=$1) AND NOT EXISTS(SELECT FROM canvas_revisions WHERE session_id=$1)`, sid)
	check(`SELECT NOT EXISTS(SELECT FROM agent_definitions WHERE id=$1)`, private)
	check(`SELECT owner_user_id IS NULL AND status='ARCHIVED' AND system_prompt='' AND delegation_contract IS NULL FROM agent_definitions d JOIN agent_versions v ON d.id=v.agent_id WHERE d.id=$1`, shared)
	check(`SELECT EXISTS(SELECT FROM user_agent_bindings WHERE user_id=$1 AND agent_id=$2) AND EXISTS(SELECT FROM user_credentials WHERE user_id=$1)`, other, shared)
	check(`SELECT EXISTS(SELECT FROM session_events WHERE session_id=$1) AND EXISTS(SELECT FROM memories WHERE dot_id=$2)`, otherSession, otherDot)
	check(`SELECT EXISTS(SELECT FROM memory_entities WHERE dot_id=$1) AND EXISTS(SELECT FROM memory_edges WHERE dot_id=$1 AND source_session_id=$2)`, otherDot, otherSession)
	check(`SELECT owner_user_id IS NULL AND status='ARCHIVED' AND EXISTS(
 SELECT FROM memory_edges WHERE dot_id=$1 AND agent_id=$2 AND fact='foreign graph relation'
 ) AND (SELECT count(*)=2 FROM memory_entities WHERE dot_id=$1 AND agent_id=$2)
 FROM agent_definitions WHERE id=$2`, otherDot, graphOnly)
	check(`SELECT system_prompt='' AND delegation_contract IS NULL FROM agent_versions WHERE agent_id=$1`, graphOnly)
	check(`SELECT system_prompt='platform release' AND delegation_contract->>'max_summary_tokens'='800' FROM agent_versions WHERE agent_id=$1`, platform)
	check(`SELECT delegation_contract->'input_schema'->>'description'='creator-private terms' FROM agent_versions WHERE agent_id=$1`, otherAgent)
	denied(`INSERT INTO users(tenant_id,subject) VALUES(sha256(convert_to($1,'UTF8')),$2) ON CONFLICT DO NOTHING`, owner.TenantID, owner.UserID)
}
