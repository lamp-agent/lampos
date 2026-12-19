package gateway

import (
	"bytes"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	wire "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/gateway/agenteval"
	"github.com/lamp-agent/lampos/harness/quota"
	"github.com/lamp-agent/lampos/pkg/identity"
)

func metricBrief(id string, silent bool) wire.AgentSuiteCase {
	c := wire.AgentSuiteCase{ID: id, Prompt: "Only report a change.",
		EventPayload: `{"order":9007199254740993,"type":"` + id + `"}`, ExpectSuppressed: silent}
	if !silent {
		c.Answer = "private-oracle"
	}
	return c
}

func metricJob(t *testing.T, tests []wire.AgentSuiteCase, results ...wire.AgentEvalCaseResult) (wire.AgentEvalJob, []byte) {
	t.Helper()
	suite, err := (wire.AgentSuiteInput{OperationID: "publish", Cases: tests}).Normalized()
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(suite.Cases)
	if err != nil {
		t.Fatal(err)
	}
	job := wire.AgentEvalJob{SuiteVersion: suite.Version, SuiteSHA256: suite.Digest, Total: suite.CaseCount, Cases: results, Completed: len(results)}
	for _, result := range results {
		switch result.Status {
		case "PASSED":
			job.Passed++
		case "FAILED":
			job.Failed++
		case "ERROR":
			job.Errors++
		}
	}
	return job, raw
}

func TestCreatorEvalEventMetricsPartialMixedAndHistorical(t *testing.T) {
	job, raw := metricJob(t, []wire.AgentSuiteCase{
		{ID: "chat", Prompt: "Question", Answer: "OK"}, metricBrief("published", false), metricBrief("bad-copy", false),
		metricBrief("missed", false), metricBrief("quiet", true), metricBrief("alarm", true),
		metricBrief("error", true), metricBrief("legacy", false), metricBrief("invalid", true),
		metricBrief("contradiction", false), metricBrief("pending", true), {ID: "pending-chat", Prompt: "More", Answer: "OK"},
	},
		wire.AgentEvalCaseResult{ID: "chat", Status: "ERROR"},
		wire.AgentEvalCaseResult{ID: "published", Status: "PASSED", EventDecision: "publish"},
		wire.AgentEvalCaseResult{ID: "bad-copy", Status: "FAILED", EventDecision: "publish", ErrorCode: "answer_mismatch"},
		wire.AgentEvalCaseResult{ID: "missed", Status: "FAILED", EventDecision: "suppress", ErrorCode: "event_decision_mismatch"},
		wire.AgentEvalCaseResult{ID: "quiet", Status: "PASSED", EventDecision: "suppress"},
		wire.AgentEvalCaseResult{ID: "alarm", Status: "FAILED", EventDecision: "publish", ErrorCode: "event_decision_mismatch"},
		wire.AgentEvalCaseResult{ID: "error", Status: "ERROR", EventDecision: "publish"},
		wire.AgentEvalCaseResult{ID: "legacy", Status: "FAILED", Output: "Looks published"},
		wire.AgentEvalCaseResult{ID: "invalid", Status: "PASSED", EventDecision: "unrecognized"},
		wire.AgentEvalCaseResult{ID: "contradiction", Status: "PASSED", EventDecision: "suppress"},
	)
	job.Status = "CANCELED"
	if err := agenteval.ProjectEvalEventMetrics(&job, raw); err != nil {
		t.Fatal(err)
	}
	m := job.EventMetrics
	if m == nil || m.Total != 10 || m.Pending != 1 || m.Errors != 1 || m.Unknown != 3 ||
		m.TruePositives != 2 || m.FalsePositives != 1 || m.TrueNegatives != 1 || m.FalseNegatives != 1 ||
		m.Recall == nil || *m.Recall != 2.0/3 || m.MissRate == nil || *m.MissRate != 1.0/3 ||
		m.FalsePositiveRate == nil || *m.FalsePositiveRate != .5 {
		t.Fatalf("unexpected event counts: %+v", m)
	}
	report, err := json.Marshal(job)
	if err != nil || bytes.Contains(report, []byte("unrecognized")) || bytes.Contains(report, []byte("private-oracle")) ||
		bytes.Contains(report, []byte("9007199254740993")) {
		t.Fatal("invalid or private case data escaped in report", err)
	}
}

func TestCreatorEvalEventMetricsUnmeasuredRatesAreNull(t *testing.T) {
	for _, tc := range []struct {
		name                string
		item                wire.AgentSuiteCase
		result              []wire.AgentEvalCaseResult
		recall, miss, alarm string
	}{
		{"pending", metricBrief("a", true), nil, "null", "null", "null"},
		{"error", metricBrief("a", true), []wire.AgentEvalCaseResult{{ID: "a", Status: "ERROR"}}, "null", "null", "null"},
		{"unknown", metricBrief("a", true), []wire.AgentEvalCaseResult{{ID: "a", Status: "PASSED"}}, "null", "null", "null"},
		{"published", metricBrief("a", false), []wire.AgentEvalCaseResult{{ID: "a", Status: "PASSED", EventDecision: "publish"}}, "1", "0", "null"},
		{"missed", metricBrief("a", false), []wire.AgentEvalCaseResult{{ID: "a", Status: "FAILED", EventDecision: "suppress"}}, "0", "1", "null"},
		{"silent", metricBrief("a", true), []wire.AgentEvalCaseResult{{ID: "a", Status: "PASSED", EventDecision: "suppress"}}, "null", "null", "0"},
		{"alarm", metricBrief("a", true), []wire.AgentEvalCaseResult{{ID: "a", Status: "FAILED", EventDecision: "publish"}}, "null", "null", "1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			job, raw := metricJob(t, []wire.AgentSuiteCase{tc.item}, tc.result...)
			if err := agenteval.ProjectEvalEventMetrics(&job, raw); err != nil {
				t.Fatal(err)
			}
			body, err := json.Marshal(job.EventMetrics)
			var fields map[string]json.RawMessage
			if err != nil || json.Unmarshal(body, &fields) != nil || len(fields) != 11 || string(fields["recall"]) != tc.recall ||
				string(fields["miss_rate"]) != tc.miss || string(fields["false_positive_rate"]) != tc.alarm {
				t.Fatalf("incorrect wire metrics %s", body)
			}
		})
	}
	plain, raw := metricJob(t, []wire.AgentSuiteCase{{ID: "text", Prompt: "Hello", Answer: "Hi"}})
	if err := agenteval.ProjectEvalEventMetrics(&plain, raw); err != nil {
		t.Fatal(err)
	}
	body, err := json.Marshal(plain)
	if err != nil || bytes.Contains(body, []byte("event_metrics")) {
		t.Fatal("plain jobs should omit event metrics", err)
	}
}

func TestCreatorEvalEventMetricsRejectWrongEvidence(t *testing.T) {
	a, b := metricBrief("a", false), metricBrief("b", true)
	base, raw := metricJob(t, []wire.AgentSuiteCase{a, b}, wire.AgentEvalCaseResult{ID: "a", Status: "PASSED", EventDecision: "publish"})
	for _, mutate := range []func(*wire.AgentEvalJob){
		func(j *wire.AgentEvalJob) { j.SuiteSHA256 = strings.Repeat("f", 64) },
		func(j *wire.AgentEvalJob) { j.Total++ },
		func(j *wire.AgentEvalJob) { j.Completed++ },
		func(j *wire.AgentEvalJob) { j.Failed++ },
		func(j *wire.AgentEvalJob) { j.Cases[0].ID = "b" },
		func(j *wire.AgentEvalJob) { j.Cases[0].Status = "UNKNOWN" },
	} {
		job := base
		job.Cases = append([]wire.AgentEvalCaseResult(nil), base.Cases...)
		mutate(&job)
		if err := agenteval.ProjectEvalEventMetrics(&job, raw); !errors.Is(err, errEvalUnavailable) || job.EventMetrics != nil {
			t.Fatal("accepted unbound receipt", err)
		}
	}
	tampered := bytes.Replace(raw, []byte("private-oracle"), []byte("forged"), 1)
	if err := agenteval.ProjectEvalEventMetrics(&base, tampered); !errors.Is(err, errEvalUnavailable) {
		t.Fatal("trusted digest without checking suite", err)
	}
}

// Use the authenticated creator endpoint and a real worker. Advancing the
// suite between requests must not change a prior job's denominators.
func TestCreatorEvalWorkerEventMetricsSignedAPI(t *testing.T) {
	ctx := t.Context()
	s, clients, owner, agent, in := creatorEvalWorkerFixture(t, metricBrief("actionable-alert", false), metricBrief("quiet", true))
	s.interopLedger = quota.NewMemory()
	clients.chat["local"] = briefingModel{t: t}
	keys, err := identity.NewDevelopmentAuthorities()
	if err != nil {
		t.Fatal(err)
	}
	s.runtimeAuthority = keys[identity.Runtime]
	mux := http.NewServeMux()
	s.mountBrain(mux)
	rpc := httptest.NewServer(mux)
	t.Cleanup(rpc.Close)
	brain, err := newBrainClient(rpc.URL, "", keys[identity.Gateway])
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(brain.HTTP().CloseIdleConnections)
	ingress := &service{roles: Roles{Gateway: true}, brain: brain, access: &access{userAuthority: keys[identity.Gateway]}}
	server := httptest.NewServer(ingress.handler(func() bool { return true }))
	t.Cleanup(server.Close)
	token, err := keys[identity.Gateway].MintAccess(owner)
	if err != nil {
		t.Fatal(err)
	}
	path := agentAPIPrefix + "/agents/" + agent + "/eval-jobs"
	body, err := json.Marshal(in)
	if err != nil {
		t.Fatal(err)
	}
	read := func(method, target string, payload []byte, code int) wire.AgentEvalJob {
		t.Helper()
		raw := evalHTTP(t, server, method, target, token, payload, code)
		var job wire.AgentEvalJob
		if json.Unmarshal(raw, &job) != nil || job.EventMetrics == nil || job.EventMetrics.Total != 2 ||
			bytes.Contains(raw, []byte("private-oracle")) || bytes.Contains(raw, []byte("9007199254740993")) {
			t.Fatal("missing event summary or exposed oracle")
		}
		return job
	}
	first := read("POST", path, body, 202)
	if first.EventMetrics.Pending != 2 || first.EventMetrics.Recall != nil || first.EventMetrics.FalsePositiveRate != nil {
		t.Fatal("unmeasured rates on creation", first.EventMetrics)
	}
	detail := path + "/" + first.ID
	foreign := owner
	foreign.TenantID = "foreign"
	other, err := keys[identity.Gateway].MintAccess(foreign)
	if err != nil {
		t.Fatal(err)
	}
	evalHTTP(t, server, "GET", detail, other, nil, 404)
	next, err := (wire.AgentSuiteInput{OperationID: "next", ExpectedVersion: 1, Cases: []wire.AgentSuiteCase{
		metricBrief("actionable-alert", true), metricBrief("quiet", false),
	}}).Normalized()
	if err != nil {
		t.Fatal(err)
	}
	suiteCases, err := json.Marshal(next.Cases)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = s.db.ExecContext(ctx, `INSERT INTO evolution_agent_suites(user_id,agent_id,version,operation_id,digest,case_count,cases)
		SELECT owner_user_id,id,2,'next',$2,$3,$4 FROM agent_definitions WHERE id=$1`, agent, next.Digest, next.CaseCount, string(suiteCases)); err != nil {
		t.Fatal(err)
	}
	execute := func() {
		t.Helper()
		claim, err := s.claimEvalCase(ctx)
		if err != nil || claim == nil || claim.id != first.ID {
			t.Fatal("missing claim", err)
		}
		if err = s.executeEvalCase(ctx, clients, *claim); err != nil {
			t.Fatal(err)
		}
	}
	execute()
	partial := read("GET", detail, nil, 200)
	m := partial.EventMetrics
	// The publication was correct even though its answer was wrong.
	if partial.Failed != 1 || m.Pending != 1 || m.TruePositives != 1 || m.Recall == nil || *m.Recall != 1 || m.FalsePositiveRate != nil {
		t.Fatal("incorrect partial report", m)
	}
	execute()
	for _, job := range []wire.AgentEvalJob{read("GET", detail, nil, 200), read("POST", path, body, 202)} {
		m = job.EventMetrics
		if job.ID != first.ID || job.Status != "COMPLETED" || m.Pending != 0 || m.TruePositives != 1 || m.TrueNegatives != 1 ||
			m.FalsePositiveRate == nil || *m.FalsePositiveRate != 0 || m.MissRate == nil || *m.MissRate != 0 {
			t.Fatal("incorrect final report", m)
		}
	}
	page := evalHTTP(t, server, "GET", path, token, nil, 200)
	if !bytes.Contains(page, []byte(first.ID)) || bytes.Contains(page, []byte("event_metrics")) || bytes.Contains(page, []byte("cases")) {
		t.Fatal("list must omit event metrics and cases")
	}
}
