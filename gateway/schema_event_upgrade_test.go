package gateway

import (
	"encoding/json"
	"testing"

	"github.com/lamp-agent/lampos/api/evolution"
)

func TestUpgrade0038EventCases(t *testing.T) {
	p := newUpgradeProbe(t, 38)
	p.gate(38)
	p.run(`INSERT INTO users(tenant_id,tenant_subject,subject) VALUES
  (sha256('tenant'::bytea),'tenant'::bytea,'owner'),
  (sha256('app.shop'::bytea),'app.shop'::bytea,'customer');
INSERT INTO agent_definitions(id,owner_user_id,visibility,archetype)
SELECT 'briefing',id,'PRIVATE','TASK_SPECIALIST' FROM users WHERE subject='owner';
INSERT INTO agent_versions(agent_id,version,system_prompt,model_role_overrides,harness_defaults,
    tool_policy,mounted_skills,sandbox_policy,memory_policy,handoff_agent_ids)
VALUES ('briefing',1,'brief','{}','{}','{}','[]','NONE','NONE','[]');
INSERT INTO tenant_apps(id,name,api_key_hash,allowed_agent_ids,status,developer_managed,developer_user_id,developer_agent_id)
SELECT 'shop','Shop',sha256('shop'::bytea),'["briefing"]','ACTIVE',true,id,'briefing' FROM users WHERE subject='owner';
INSERT INTO dots(user_id) SELECT id FROM users WHERE subject='customer';
INSERT INTO sessions(dot_id,agent_id,kind,app_id,external_session_key,topology)
SELECT id,'briefing','TASK_SUBSESSION','shop','inbox','DIRECT' FROM dots;
INSERT INTO evolution_agent_suites(user_id,agent_id,version,operation_id,digest,case_count,cases)
SELECT id,'briefing',1,'text',repeat('a',64),2,
 '[{"id":"a","prompt":"Order status","answer":"ok"},{"id":"b","prompt":"  ORDER  STATUS","answer":"changed"}]'
 FROM users WHERE subject='owner';`)
	p.migrate(39, "up", "")
	p.expect(`SELECT NOT canary_eligible AND digest=repeat('a',64) FROM evolution_agent_suites WHERE version=1`)

	// Each refusal races an independent writer. The committed subscription
	// and its unfinished briefing must both be drained before old workers run.
	p.migrate(39, "down", "cancel managed event triggers",
		`INSERT INTO triggers(tenant_id,user_id,actor_id,actor_type,session_id,agent_id,kind,instruction,creation_hash,operation_id,coalesce_window_ms,max_batch_size)
SELECT 'app.shop','customer','buyer','HUMAN',id,agent_id,'EVENT_STREAM','brief',sha256('brief'::bytea),'watch',1000,2 FROM sessions;`)
	p.run(`UPDATE triggers SET status='CANCELED'`)
	p.migrate(39, "down", "finish or cancel managed briefings",
		`INSERT INTO agent_runs(id,user_id,tenant_subject,dot_id,session_id,mode,status,origin,input,checkpoint,checkpoint_phase)
SELECT gen_random_uuid(),d.user_id,u.tenant_subject,d.id,s.id,'immediate','QUEUED','PROACTIVE_EVENT_BATCH',
 '{"analysis_only":true}', '{"checkpoint_version":2,"phase":"STEP_COMMITTED"}','STEP_COMMITTED'
 FROM sessions s JOIN dots d ON d.id=s.dot_id JOIN users u ON u.id=d.user_id;`)
	p.run(`UPDATE agent_runs SET status='CANCELED'`)
	p.migrate(39, "down", "")
	p.expect(`SELECT to_regprocedure(format('%I.lamp_suite_inputs_distinct(jsonb)',current_schema())) IS NULL`)
	p.run(`INSERT INTO evolution_agent_suites(user_id,agent_id,version,operation_id,digest,case_count,cases)
SELECT id,'briefing',2,'turns',repeat('b',64),2,
 '[{"id":"a","prompt":"Status","answer":"ok"},{"id":"b","prompt":"Status","followups":["When?"],"answer":"today"}]'
 FROM users WHERE subject='owner';`)
	p.migrate(39, "up", "")
	p.expect(`SELECT canary_eligible AND digest=repeat('b',64) FROM evolution_agent_suites WHERE version=2`)

	// A single immutable event version blocks downgrade, even if a later
	// text-only suite replaces it and no campaign is currently active.
	p.migrate(39, "down", "rollback cannot preserve event evaluation cases",
		`INSERT INTO evolution_agent_suites(user_id,agent_id,version,operation_id,digest,case_count,cases)
SELECT id,'briefing',3,'events',repeat('c',64),2,
 '[{"id":"a","prompt":"Status","event_payload":"{\"state\":\"OK\"}","answer":"ok"},
   {"id":"b","prompt":"Status","event_payload":"{\"state\":\"ok\"}","answer":"","expect_suppressed":true}]'
 FROM users WHERE subject='owner';`)
	p.expect(`SELECT canary_eligible AND lamp_canary_suite_eligible(user_id,agent_id,version)
 FROM evolution_agent_suites WHERE version=3`)
	p.run(`INSERT INTO evolution_agent_suites(user_id,agent_id,version,operation_id,digest,case_count,cases)
SELECT user_id,agent_id,4,'text-again',repeat('d',64),case_count,cases FROM evolution_agent_suites WHERE version=1`)
	p.migrate(39, "down", "rollback cannot preserve event evaluation cases")

	// Compare the real Go publication normalization and SQL grouping on cases
	// that distinguish event identity from labels, turns and JSON key order.
	const event = `{"state":"OK","n":1e999999}`
	for _, test := range []struct {
		name   string
		second evolution.AgentSuiteCase
		want   bool
	}{
		{"labels", evolution.AgentSuiteCase{EventPayload: `{ "n":1e999999, "state":"OK" }`, ExpectSuppressed: true}, false},
		{"case", evolution.AgentSuiteCase{EventPayload: `{"state":"ok","n":1e999999}`, Answer: "ok"}, true},
		{"numbers", evolution.AgentSuiteCase{EventPayload: `{"state":"OK","n":1e999998}`, Answer: "ok"}, true},
		{"turn", evolution.AgentSuiteCase{Followups: []string{event}, Answer: "ok"}, true},
		{"plain", evolution.AgentSuiteCase{Answer: "ok"}, true},
	} {
		second := test.second
		second.ID, second.Prompt = "second", "  ORDER\u00a0 STATUS"
		suite, err := (evolution.AgentSuiteInput{OperationID: test.name, Cases: []evolution.AgentSuiteCase{
			{ID: "first", Prompt: "Order status", EventPayload: event, Answer: "ok"}, second,
		}}).Normalized()
		if err != nil {
			t.Fatal(test.name, err)
		}
		raw, err := json.Marshal(suite.Cases)
		if err != nil {
			t.Fatal(err)
		}
		var eligible bool
		err = p.db.QueryRowContext(t.Context(), "SELECT lamp_suite_inputs_distinct($1::jsonb)", string(raw)).Scan(&eligible)
		if err != nil || eligible != test.want || eligible != suite.HasIndependentHoldout() {
			t.Fatalf("%s eligibility: SQL=%v Go=%v want=%v err=%v", test.name, eligible, suite.HasIndependentHoldout(), test.want, err)
		}
	}
}
