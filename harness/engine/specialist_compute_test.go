package engine

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/csv"
	"encoding/hex"
	"encoding/json"
	"encoding/xml"
	"errors"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/api/skillbundle"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/artifacts"
	"github.com/lamp-agent/lampos/harness/codemode"
	"github.com/lamp-agent/lampos/harness/engine/internal/specialist"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/skills"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

func TestSpecialistLegacyAnalysisCheckpoint(t *testing.T) {
	// A pre-extraction checkpoint flattened the embedded numbers into the
	// verified_analysis object. Preserve both field names and zero counters.
	const wire = `{"source_sha256":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","count":1,"null_count":0,"outlier_count":0,"sum":"2","min":"2","max":"2","mean":"2","query":{"format":"csv","column":"units"},"dataset_artifact_id":"file","skill_bundle_digest":"digest","job_sha256":"job","table_artifact_uri":"table","chart_artifact_uri":"chart"}`
	var c runCheckpoint
	decoder := json.NewDecoder(strings.NewReader(`{"verified_analysis":` + wire + `}`))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&c); err != nil || c.Analysis == nil || c.Analysis.Count != 1 || c.Analysis.Mean != "2" {
		t.Fatalf("read prior analysis receipt: %v", err)
	}
	body, err := json.Marshal(c.Analysis)
	if err != nil || string(body) != wire {
		t.Fatalf("analysis receipt changed: %s %v", body, err)
	}
}

func TestSpecialistItineraryRealGoja(t *testing.T) {
	vm, err := codemode.New(codemode.Limits{})
	if err != nil {
		t.Fatal(err)
	}
	c := json.RawMessage(`{"max_budget_cents":5000,"required_pois":["a","b"],"min_transit_minutes":20,"poi_windows":{"a":{"opens":"09:00","closes":"12:00"},"b":{"opens":"08:00","closes":"14:00"}}}`)
	visitA := `{"poi":"a","start":"09:00","end":"10:00","opens":"07:00","closes":"19:00","cost_cents":400,"transit_minutes":10,"transit_cents":101}`
	visitB := `{"poi":"b","start":"10:20","end":"11:00","opens":"09:00","closes":"14:00","cost_cents":100,"transit_minutes":20,"transit_cents":201}`
	plan := `{"days":[{"date":"2028-02-29","visits":[` + visitA + "," + visitB + `]},{"date":"2028-03-01","visits":[` + visitA + `]}],"hotel_nightly_cents":2750}`
	r, err := solveItinerary(t.Context(), vm, c, json.RawMessage(plan))
	if err != nil {
		t.Fatal(err)
	}
	want := itineraryReceipt{HotelNights: 1, HotelCents: 2750, VisitCents: 900, TransitCents: 403, TransitMinutes: 40, TotalCents: 4053, RemainingCents: 947, Stops: 3}
	if r != want {
		t.Fatalf("got %+v want %+v", r, want)
	}
	for _, change := range [][2]string{{"2750", "4000"}, {"2750", "1.5"}, {"2028-03-01", "2028-03-02"}, {"2028-02-29", "2027-02-29"}, {`"start":"10:20"`, `"start":"10:19"`}, {`"start":"09:00"`, `"start":"08:59"`}, {`"poi":"b"`, `"poi":"a"`}, {`"transit_minutes":20`, `"transit_minutes":19`}, {`"end":"11:00"`, `"end":"15:00"`}} {
		bad := strings.ReplaceAll(plan, change[0], change[1])
		if _, err = solveItinerary(t.Context(), vm, c, json.RawMessage(bad)); !errors.Is(err, api.ErrInvalid) {
			t.Errorf("accepted %v: %v", change, err)
		}
	}
	if _, err = solveItinerary(t.Context(), nil, c, json.RawMessage(plan)); !errors.Is(err, api.ErrForbidden) {
		t.Fatal(err)
	}
}

func analysisPython(t *testing.T) string {
	t.Helper()
	names := []string{"python3", "python"}
	if runtime.GOOS == "windows" {
		names = []string{"python", "python3"}
	}
	for _, name := range names {
		path, err := exec.LookPath(name)
		if err != nil || runtime.GOOS == "windows" && strings.Contains(strings.ToLower(path), `\microsoft\windowsapps\`) {
			continue
		}
		if exec.CommandContext(t.Context(), path, "-I", "-c", `import sqlite3; assert hasattr(sqlite3.Connection,"deserialize")`).Run() == nil {
			return path
		}
	}
	t.Skip("analysis integration fixture requires Python 3.11+ with SQLite deserialization")
	return ""
}

func invokeAnalysis(t *testing.T, in analyticRequest) ([]byte, error) {
	t.Helper()
	script := filepath.FromSlash("../catalog/skills/reproducible-data-analysis/scripts/analyze.py")
	cmd := exec.CommandContext(t.Context(), analysisPython(t), "-I", script)
	b, err := json.Marshal(in)
	if err != nil {
		t.Fatal(err)
	}
	cmd.Stdin = bytes.NewReader(b)
	return cmd.CombinedOutput()
}

func TestSpecialistAnalysisRealScript(t *testing.T) {
	d := exec.CommandContext(t.Context(), analysisPython(t), "-I", "-c", `import sqlite3,sys
db=sqlite3.connect(":memory:")
db.execute("create table records(revenue integer)")
db.executemany("insert into records values (?)",[(1,),(2,),(3,),(4,),(100,),(None,)])
sys.stdout.buffer.write(db.serialize())`)
	sqlite, err := d.Output()
	if err != nil {
		t.Fatalf("SQLite fixture requires Python 3.11+ with sqlite3: %v", err)
	}
	for _, in := range []analyticRequest{
		{Format: "csv", Column: "revenue", Dataset: []byte("revenue,id\n1,a\n2,b\n3,c\n4,d\n100,e\n,f\n")},
		{Format: "json", Column: "revenue", Dataset: []byte(`[{"revenue":1},{"revenue":2},{"revenue":3},{"revenue":4},{"revenue":100},{"revenue":null}]`)},
		{Format: "sqlite", Column: "revenue", Table: "records", Dataset: sqlite},
	} {
		t.Run(in.Format, func(t *testing.T) {
			result, err := invokeAnalysis(t, in)
			if err != nil {
				t.Fatalf("%s: %v", result, err)
			}
			sum := sha256.Sum256(in.Dataset)
			v, tab, svg, err := specialist.Report(result, hex.EncodeToString(sum[:]))
			if err != nil {
				t.Fatal(err)
			}
			if v.Count != 5 || v.NullCount != 1 || v.OutlierCount != 1 || v.Sum != "110" || v.Min != "1" || v.Max != "100" || v.Mean != "22.000000000000000000" {
				t.Fatalf("%+v", v)
			}
			rows, err := csv.NewReader(bytes.NewReader(tab)).ReadAll()
			if err != nil || len(rows) != 8 || rows[7][1] != "110" {
				t.Fatal(rows, err)
			}
			var chart struct {
				XMLName xml.Name
				Rects   []struct{} `xml:"rect"`
			}
			if err := xml.Unmarshal(svg, &chart); err != nil || chart.XMLName.Local != "svg" || len(chart.Rects) != 3 {
				t.Fatal(string(svg), err)
			}
		})
	}
	for _, bad := range []string{`[{"revenue":"N/A"}]`, `[{"revenue":1,"revenue":2}]`, `[{"revenue":null}]`, `[{"revenue":"1e99"}]`} {
		if res, err := invokeAnalysis(t, analyticRequest{Format: "json", Column: "revenue", Dataset: []byte(bad)}); err == nil {
			t.Errorf("bad dataset accepted: %s", res)
		}
	}
}

type analysisTestLease struct {
	store.RunStore
	stale bool
}

func (f *analysisTestLease) CheckRunLease(context.Context, store.Run) error {
	if f.stale {
		return store.ErrStaleLeaseFence
	}
	return nil
}

type analysisTestSessions struct {
	Store
	parent, child harness.Session
}

func (f analysisTestSessions) Get(_ context.Context, o api.Scope, id string) (harness.Session, error) {
	for _, s := range []harness.Session{f.parent, f.child} {
		if s.Owner == o && s.ID == id {
			return s, nil
		}
	}
	return harness.Session{}, api.ErrForbidden
}
func (f analysisTestSessions) SystemDelegationSourceVisible(_ context.Context, o api.Scope, sid, eid string) (bool, error) {
	return o == f.parent.Owner && sid == f.parent.ID && eid == f.child.SpawnedFromEventID, nil
}

type analysisTestAgents struct{ AgentRegistry }

func (analysisTestAgents) Resolve(_ context.Context, _ api.Scope, id string, rev int) (registry.Snapshot, error) {
	return registry.Snapshot{Definition: registry.Definition{ID: id, Status: registry.Active, LatestVersion: 1, Archetype: registry.TaskSpecialist}, Version: registry.Version{AgentID: id, Version: 1, HandoffAgentIDs: []string{analystSpecialist}}}, nil
}

// This transport fixture executes only the registered package selected by
// the real skill registry. The production transport remains the Hands RPC.
type analysisTestRunner struct {
	python        string
	job           hands.JobReceipt
	owner         api.Scope
	session, op   string
	starts, polls int
}

func (f *analysisTestRunner) RunSkillScript(context.Context, api.Scope, skills.ScriptRequest) (json.RawMessage, error) {
	return nil, api.ErrForbidden
}
func (f *analysisTestRunner) StartSkillJob(ctx context.Context, owner api.Scope, session, op string, req skills.ScriptRequest) (hands.JobReceipt, error) {
	actual, err := harness.ToolSession(ctx, owner)
	if err != nil || actual.ID != session || op == "" || req.Sandbox != "headless" || req.Skill != analyticSkill || req.Path != analyticScript || len(req.Args)+len(req.Env) > 0 || !json.Valid(req.Stdin) {
		return hands.JobReceipt{}, api.ErrForbidden
	}
	if f.job.ID != "" {
		if f.owner != owner || f.session != session || f.op != op {
			return hands.JobReceipt{}, api.ErrConflict
		}
		return f.job, nil
	}
	cmd := exec.CommandContext(ctx, f.python, "-I", "-c", req.Source)
	cmd.Stdin = bytes.NewReader(req.Stdin)
	raw, err := cmd.Output()
	if err != nil {
		return hands.JobReceipt{}, err
	}
	f.job = hands.JobReceipt{ID: "private-job-id", Action: "script", Status: hands.JobSucceeded, Lane: hands.WorkerLane, Skill: req.Skill, Path: req.Path, BundleDigest: req.BundleDigest, SourceHash: hands.BundleScriptFingerprint(req.BundleDigest, req.Path), Result: &hands.Result{Stdout: string(raw)}}
	f.owner, f.session, f.op = owner, session, op
	f.starts++
	initial := f.job
	initial.Status = hands.JobRunning
	initial.Result = nil
	return initial, nil
}
func (f *analysisTestRunner) GetSkillJob(_ context.Context, owner api.Scope, session, id string) (hands.JobReceipt, error) {
	if owner != f.owner || session != f.session || id != f.job.ID {
		return hands.JobReceipt{}, api.ErrForbidden
	}
	f.polls++
	return f.job, nil
}

func TestSpecialistAnalysisFencedJobAndArtifacts(t *testing.T) {
	ctx := t.Context()
	o := api.Scope{TenantID: "test", UserID: "owner"}
	parent := harness.Session{ID: "parent", Owner: o, DotID: "dot", Kind: harness.Primary, AgentID: "coordinator", AgentVersion: 1}
	child := harness.Session{ID: "child", Owner: o, DotID: "dot", Kind: harness.Task, ParentSessionID: parent.ID, SpawnedFromEventID: "event", AgentID: analystSpecialist, AgentVersion: 1}
	repo := artifacts.NewMemory()
	ref, err := repo.Put(ctx, o, parent.ID, "text/csv", []byte("revenue,id\n1,a\n2,b\n3,c\n"))
	if err != nil {
		t.Fatal(err)
	}
	runner := &analysisTestRunner{python: analysisPython(t)}
	pkg, err := skills.NewWithPackages(ctx, "", runner, skillbundle.NewMemory(), registry.BuiltinSkillPackages())
	if err != nil {
		t.Fatal(err)
	}
	digest, ok := pkg.BundleDigest(analyticSkill)
	if !ok {
		t.Fatal("missing analysis skill")
	}
	pin, err := pkg.Pinned(ctx, []api.MountedSkill{{SkillName: analyticSkill, BundleDigest: digest}}, api.AgentSandboxEphemeral)
	if err != nil {
		t.Fatal(err)
	}
	lease := new(analysisTestLease)
	s := runStep{h: &DynamicHarness{cfg: Config{Store: analysisTestSessions{parent: parent, child: child}, Agents: analysisTestAgents{}, Durable: lease, Artifacts: repo}},
		profile: HarnessProfile{sourceBehaviorVersion: 1, sourceAuthorityVersion: 1, AgentID: analystSpecialist, AgentVersion: 1, sessionID: child.ID, scoped: true, pinnedSkills: pin, SandboxPolicy: api.AgentSandboxEphemeral, SkillNames: []string{analyticSkill}, ToolNames: []string{"run_skill_script", "read_artifact"}},
		session: child, run: store.Run{ID: "run", SessionID: child.ID, ParentSessionID: parent.ID, DotID: "dot", Owner: o},
		in: RunInput{Text: `{"task":"Calculate revenue","artifact_ids":["` + ref.ID + `"],"constraints":{"format":"csv","column":"revenue"}}`},
	}
	call := providers.ToolCall{ID: "1", Name: "run_skill_script", Arguments: `{"skill":"reproducible-data-analysis","script":"scripts/analyze.py"}`}
	if _, err = s.bindAnalysisJob(ctx, call, "op"); !errors.Is(err, api.ErrForbidden) {
		t.Fatalf("missing delegation: %v", err)
	}
	ctx = withSpecialistArtifacts(ctx, child, []string{ref.ID})
	lease.stale = true
	if _, err = s.bindAnalysisJob(ctx, call, "op"); !errors.Is(err, store.ErrStaleLeaseFence) {
		t.Fatalf("stale lease: %v", err)
	}
	lease.stale = false
	injected := call
	injected.Arguments = strings.TrimSuffix(call.Arguments, "}") + `,"stdin":{"dataset":"fake"}}`
	if _, err = s.bindAnalysisJob(ctx, injected, "op"); !errors.Is(err, api.ErrForbidden) {
		t.Fatalf("override accepted: %v", err)
	}
	var jobInput struct {
		Stdin analyticRequest `json:"stdin"`
	}
	bound, err := s.bindAnalysisJob(ctx, call, "op")
	if err != nil {
		t.Fatal(err)
	}
	if err = json.Unmarshal([]byte(bound.Arguments), &jobInput); err != nil || !bytes.Equal(jobInput.Stdin.Dataset, []byte("revenue,id\n1,a\n2,b\n3,c\n")) {
		t.Fatal(err)
	}
	model := `{"status":"OK","confidence":1,"executive_summary":"unverified total","citations":[]}`
	if _, err = s.verifySpecialistComputation(ctx, model); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("success without computation", err)
	}
	ctx = skills.WithScriptVersion(ctx, digest)
	pending, err := s.requestFencedJob(ctx, call, jobAttempt{op: "op"})
	if err != nil || pending.Status != hands.JobRunning {
		t.Fatal(pending, err)
	}
	s.analysisSource = "" // a different worker resumes the durable job ID
	job, err := s.requestFencedJob(ctx, call, jobAttempt{op: "op", jobID: pending.ID})
	if err != nil || job.Status != hands.JobSucceeded || runner.starts != 1 || runner.polls != 1 {
		t.Fatal(job, err)
	}
	raw, err := s.remoteOutput(call, job)
	if err != nil {
		t.Fatal(err)
	}
	forged := job
	forged.BundleDigest = "wrong"
	if _, err = s.recordAnalysisJob(ctx, call, forged, raw); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("wrong digest", err)
	}
	lease.stale = true
	if _, err = s.recordAnalysisJob(ctx, call, job, raw); !errors.Is(err, store.ErrStaleLeaseFence) {
		t.Fatal("published after lease expiry", err)
	}
	lease.stale = false
	witness, err := s.recordAnalysisJob(ctx, call, job, raw)
	if err != nil || bytes.Contains(witness, []byte(job.ID)) {
		t.Fatalf("receipt=%s error=%v", witness, err)
	}
	// Reattach must produce identical scope-bound references. Both exported
	// documents must be readable by the parent, never by a sibling session.
	again, err := s.recordAnalysisJob(ctx, call, job, raw)
	if err != nil || !bytes.Equal(again, witness) {
		t.Fatal("unstable replay", err)
	}
	for _, uri := range []string{s.c.Analysis.TableURI, s.c.Analysis.ChartURI} {
		id, ok := api.ParseArtifactURI(uri)
		if !ok {
			t.Fatal(uri)
		}
		if _, r, e := repo.OpenReference(ctx, o, parent.ID, id, 4096); e != nil {
			t.Fatal(e)
		} else {
			r.Close()
		}
		if _, r, e := repo.OpenReference(ctx, o, child.ID, id, 4096); e == nil {
			r.Close()
			t.Fatal("unscoped artifact")
		}
	}
	checkpoint, err := json.Marshal(s.c)
	if err != nil {
		t.Fatal(err)
	}
	s.c = runCheckpoint{}
	if err = json.Unmarshal(checkpoint, &s.c); err != nil {
		t.Fatal(err)
	}
	out, err := s.verifySpecialistComputation(ctx, model)
	if err != nil || !strings.Contains(out, "Sum 6,") || strings.Contains(out, "unverified total") {
		t.Fatal(out, err)
	}
}
