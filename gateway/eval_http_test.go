package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	personalbench "github.com/lamp-agent/lampos/benchmarks/lamp-personal-bench"
	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/eval/graders"
	"github.com/lamp-agent/lampos/eval/runner"
	evalstorage "github.com/lamp-agent/lampos/eval/storage"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/providers"
)

type evalHTTPFixture struct {
	edge, runtime                                *httptest.Server
	repo                                         *store.Memory
	owner                                        api.Scope
	alice, otherTenant, otherUser, wrongWorkload string
}

func newEvalHTTPFixture(t *testing.T) *evalHTTPFixture {
	t.Helper()
	// Keep real signing, verification and expiry, even if the host synchronizes
	// its wall clock between minting a test token and using it over HTTP.
	anchor := time.Now()
	keys, err := identity.NewDevelopmentAuthoritiesWithClock(func() time.Time {
		return anchor.Add(time.Since(anchor))
	})
	if err != nil {
		t.Fatal(err)
	}
	repo := store.NewMemory()
	runtime := &service{roles: Roles{Harness: true}, repo: repo, runs: repo, evalReports: evalstorage.NewMemory(), runtimeAuthority: keys[identity.Runtime]}
	mux := http.NewServeMux()
	runtime.mountBrain(mux)
	rpc := httptest.NewServer(mux)
	t.Cleanup(rpc.Close)
	brain, err := newBrainClient(rpc.URL, "", keys[identity.Gateway])
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(brain.client.CloseIdleConnections)
	edge := &service{roles: Roles{Gateway: true}, brain: brain, access: &access{userAuthority: keys[identity.Gateway]}}
	server := httptest.NewServer(edge.handler(func() bool { return true }))
	t.Cleanup(server.Close)
	owner := api.Scope{TenantID: "blue", UserID: "alex"}
	mint := func(o api.Scope) string {
		tok, err := keys[identity.Gateway].MintAccess(o)
		if err != nil {
			t.Fatal(err)
		}
		return tok
	}
	wrong, err := keys[identity.Realtime].MintWorkload(identity.Runtime)
	if err != nil {
		t.Fatal(err)
	}
	return &evalHTTPFixture{server, rpc, repo, owner, mint(owner), mint(api.Scope{TenantID: "green", UserID: owner.UserID}), mint(api.Scope{TenantID: owner.TenantID, UserID: "lee"}), wrong}
}

func evalHTTP(t *testing.T, s *httptest.Server, method, path, token string, body []byte, status int) []byte {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, method, s.URL+path, bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := s.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != status {
		t.Fatalf("%s %s returned %d, want %d: %.400s", method, path, resp.StatusCode, status, raw)
	}
	return raw
}

func TestEvalHTTPImportsUnderAuthenticatedOwnerAndRecomputesMetrics(t *testing.T) {
	f := newEvalHTTPFixture(t)
	evalHTTP(t, f.edge, "GET", "/v1/eval/suites", "", nil, 401)
	suites := evalHTTP(t, f.edge, "GET", "/v1/eval/suites", f.alice, nil, 200)
	if !bytes.Contains(suites, []byte("lamp-personal-bench")) {
		t.Fatal("missing native suite")
	}
	for _, bad := range []string{"", f.alice, f.wrongWorkload} {
		evalHTTP(t, f.runtime, "POST", brainPrefix+"Eval", bad, []byte(`{"Action":"suites","Owner":{"TenantID":"blue","UserID":"alex"}}`), 401)
	}
	// External callers provide trial results; their source and precomputed
	// aggregate totals may not impersonate a trusted server-side evaluation.
	now := time.Now().UTC()
	report := eval.RunResult{ID: newUUID(), Suite: "lamp-personal-bench", K: 2, Source: "native", StartedAt: now, FinishedAt: now,
		Variants: []eval.VariantResult{{Variant: eval.Variant{Name: "baseline"}, Metrics: eval.AggregateMetrics{Passed: 5678},
			Trials: []eval.TrialResult{{CaseID: "work", Trial: 1, Status: eval.TrialPassed, Grade: &eval.Grade{Passed: true, Score: 1}},
				{CaseID: "work", Trial: 2, Status: eval.TrialFailed, Grade: &eval.Grade{Passed: false, Score: 0}}}}}}
	data, err := json.Marshal(report)
	if err != nil {
		t.Fatal(err)
	}
	response := evalHTTP(t, f.edge, "POST", "/v1/eval/runs", f.alice, data, 201)
	var receipt struct{ ID, Source string }
	if json.Unmarshal(response, &receipt) != nil || receipt.ID != report.ID || receipt.Source != "user_import" {
		t.Fatal("missing import provenance")
	}
	path := "/v1/eval/runs/" + report.ID
	var saved eval.RunResult
	if err := json.Unmarshal(evalHTTP(t, f.edge, "GET", path, f.alice, nil, 200), &saved); err != nil {
		t.Fatal(err)
	}
	if saved.Source != "user_import" || len(saved.Variants) != 1 {
		t.Fatal("stored provenance or matrix changed")
	}
	m := saved.Variants[0].Metrics
	if m.Passed != 1 || m.Failed != 1 || m.PassAt1 == nil || *m.PassAt1 != .5 || m.PassAtK == nil || *m.PassAtK != 1 || m.PassHatK == nil || *m.PassHatK != 0 {
		t.Fatal("imported aggregate was not recomputed", m)
	}
	for _, token := range []string{f.otherTenant, f.otherUser} {
		evalHTTP(t, f.edge, "GET", path, token, nil, 404)
		if got := evalHTTP(t, f.edge, "GET", "/v1/eval/runs", token, nil, 200); string(bytes.TrimSpace(got)) != "[]" {
			t.Fatal("foreign report listed")
		}
	}
	report.Variants[0].Trials[1].Trial = 1
	report.ID = newUUID()
	data, err = json.Marshal(report)
	if err != nil {
		t.Fatal(err)
	}
	evalHTTP(t, f.edge, "POST", "/v1/eval/runs", f.alice, data, 400)
}

func TestEvalHTTPHarvestReloadsRunsAndComparesWithoutPrivateIdentifiers(t *testing.T) {
	f := newEvalHTTPFixture(t)
	ctx := context.Background()
	_, s, err := f.repo.EnsureDot(ctx, f.owner)
	if err != nil {
		t.Fatal(err)
	}
	const email = "fixture.person@example.invalid"
	const secret = "sk-proj-ThisIsASyntheticFixtureToken1234567890"
	const prompt = "Read back the clean trial note."
	// The memory tool's receipt includes both a replayable fact and metadata
	// private to the source session. Only the fact belongs in the new episode.
	for _, entry := range []harness.SessionEvent{
		{Role: api.User, Modality: api.Text, Text: "For this test contact " + email + " using " + secret + "."},
		{Role: api.Assistant, Modality: api.ToolUse, Tool: json.RawMessage(`{"ToolCalls":[{"ID":"original-call-handle","Name":"search_memory","Arguments":"source-arguments-marker"}]}`)},
		{Role: api.Tool, Modality: api.ToolUse, Tool: json.RawMessage(`{"ToolCallID":"original-call-handle","Parts":[{"Text":"[{\"fact\":\"Prefer dark mode.\",\"private_id\":\"source-memory-marker\"}]"}]}`)},
		{Role: api.Assistant, Modality: api.Text, Text: "Contact was read."},
		{Role: api.User, Modality: api.Text, Text: prompt},
		{Role: api.Assistant, Modality: api.Text, Text: prompt},
	} {
		entry.ID, entry.Owner, entry.DotID, entry.SessionID = newUUID(), f.owner, s.DotID, s.ID
		_, err := f.repo.AppendEvent(ctx, entry, s.LastSeq)
		if err != nil {
			t.Fatal(err)
		}
		s.LastSeq++
	}
	query, _ := json.Marshal(map[string]any{"session_id": s.ID})
	for _, token := range []string{f.otherTenant, f.otherUser} {
		evalHTTP(t, f.edge, "POST", "/v1/eval/harvest", token, query, 404)
	}
	unredacted, _ := json.Marshal(map[string]any{"session_id": s.ID, "redact_pii": false})
	evalHTTP(t, f.edge, "POST", "/v1/eval/harvest", f.alice, unredacted, 400)
	raw := evalHTTP(t, f.edge, "POST", "/v1/eval/harvest", f.alice, query, 200)
	for _, private := range []string{email, secret, s.ID, s.DotID, "original-call-handle", "source-arguments-marker", "source-memory-marker"} {
		if bytes.Contains(raw, []byte(private)) {
			t.Fatal("harvest retained a private identifier")
		}
	}
	var harvested eval.Case
	if err := json.Unmarshal(raw, &harvested); err != nil || harvested.ID == "" || harvested.Category != "harvested" || !strings.Contains(string(harvested.Input), prompt) {
		t.Fatal("invalid harvested case", err)
	}
	var state struct {
		Memories []struct{ Text string } `json:"initial_memories"`
	}
	if err := json.Unmarshal(harvested.Input, &state); err != nil || len(state.Memories) != 1 || state.Memories[0].Text != "Prefer dark mode." {
		t.Fatal("harvest lost the authorized initial memory", err)
	}
	file := filepath.Join(t.TempDir(), "harvest.jsonl")
	if err := os.WriteFile(file, raw, 0600); err != nil {
		t.Fatal(err)
	}
	cases, err := (personalbench.Loader{}).Load(ctx, file)
	if err != nil || len(cases) != 1 || cases[0].ID != harvested.ID {
		t.Fatal("native reload failed", err)
	}
	d, err := NewNativeEvalDriver(NativeEvalOptions{Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) {
		return providers.Loopback{}, nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	run := func(name string) eval.RunResult {
		r, err := runner.Run(ctx, runner.Options{Suite: "lamp-personal-bench", DatasetDir: file, K: 1, Variants: []eval.Variant{{Name: name}}}, personalbench.Loader{}, d, graders.Pipeline{})
		if err != nil || len(r.Variants) != 1 || len(r.Variants[0].Trials) != 1 || r.Variants[0].Trials[0].Status != eval.TrialPassed {
			t.Fatalf("harvested episode did not pass: %+v, %v", r.Variants, err)
		}
		return r
	}
	before, after := run("baseline"), run("candidate")
	delta := runner.Compare(before, after)
	if len(delta.Deltas) != 1 || !delta.Deltas[0].Comparable || delta.Deltas[0].PassAt1 == nil || *delta.Deltas[0].PassAt1 != 0 {
		t.Fatalf("reports cannot be compared: %+v", delta)
	}
}
