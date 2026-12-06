package browserflow

import (
	"encoding/json"
	"math"
	"strings"
	"testing"
)

func testManifest() Manifest {
	const base = "https://reports.example/export"
	post := PostCondition{URLPattern: base}
	w := Manifest{
		Name: "export-quarter", SkillKind: Kind, TargetDomains: []string{"reports.example"}, FallbackOnDrift: true,
		InputSchema: json.RawMessage(`{"type":"object","additionalProperties":false,"required":["quarter"],"properties":{"quarter":{"type":"string","format":"quarter"}}}`),
		Steps: []Step{
			{Action: "navigate", URL: base, PostCondition: post},
			{Action: "select", Parameter: "quarter", Selector: SelectorBundle{FieldName: "period"}, PostCondition: post},
			{Action: "click", Selector: SelectorBundle{Role: "button", Name: "Download", CSS: "main:nth-of-type(1) > button:nth-of-type(2)"}, PostCondition: post},
			{Action: "extract", Selector: SelectorBundle{TestID: "result"}, PostCondition: post},
		}}
	for _, op := range []string{"nav", "select", "button", "read"} {
		w.SourceTraceIDs = append(w.SourceTraceIDs, TraceID("run", "session", "agent", 4, op))
	}
	return w
}

func TestTypedWorkflowContract(t *testing.T) {
	w := testManifest()
	b, err := json.Marshal(w)
	if err != nil {
		t.Fatal(err)
	}
	w, err = ParseManifest(b)
	if err != nil {
		t.Fatal(err)
	}
	if m, e := ValidateInputs(w, []byte(`{"quarter":"2026-Q4"}`)); e != nil || m["quarter"] != "2026-Q4" {
		t.Fatal(e)
	}
	for _, invalid := range []string{`{}`, `null`, `{"quarter":null}`, `{"quarter":"2026-Q5"}`,
		`{"quarter":"2026-Q3","qu\u0061rter":"2026-Q4"}`, `{"quarter":"2026-Q4","target":"other.example"}`, `{"quarter":"2026-Q4"}{}`} {
		if _, err := ValidateInputs(w, []byte(invalid)); err == nil {
			t.Fatal("invalid input accepted")
		}
	}
	if HashValue("a", "one") == HashValue("b", "one") || HashValue("a", "one") == HashValue("a", "two") {
		t.Fatal("input binding collapsed")
	}
	for _, patch := range []func(*Manifest){
		func(w *Manifest) { w.TargetDomains = []string{"other.example"} },
		func(w *Manifest) { w.Steps[0].URL += "?private=hidden" },
		func(w *Manifest) { w.Steps[0].URL = "https://reports.example/../admin" },
		func(w *Manifest) { w.Steps[2].Selector.CSS = "button, a" },
		func(w *Manifest) { w.Steps[1].Selector.FieldName = "password" },
		func(w *Manifest) { w.Steps[3].PostCondition = PostCondition{URLPattern: "https://other.example/"} },
		func(w *Manifest) { w.Steps[1].Parameter = "unknown" },
		func(w *Manifest) { w.SourceTraceIDs[1] = w.SourceTraceIDs[0] },
		func(w *Manifest) { w.SourceDurationMS = math.MaxInt64 },
		func(w *Manifest) { w.SourceTokens = -1 },
		func(w *Manifest) {
			w.InputSchema = json.RawMessage(strings.Replace(string(w.InputSchema), "false", "true", 1))
		},
	} {
		m := testManifest()
		patch(&m)
		if _, err := SkillFiles(m); err == nil {
			t.Fatal("unsafe manifest packaged")
		}
	}
}

func TestWorkflowDiagnosticBoundaries(t *testing.T) {
	w := testManifest()
	r := Receipt{Outcome: DOMDriftFallback, Digest: "sha256:" + strings.Repeat("a", 64), CompletedSteps: 2, FailedStep: 3, CurrentURL: w.Steps[0].URL,
		ScreenshotPath: ".lamp/drift/" + strings.Repeat("b", 64) + ".png", DOMHint: "control unavailable"}
	if err := r.Validate(); err != nil {
		t.Fatal(err)
	}
	for _, change := range []func(*Receipt){
		func(r *Receipt) { r.DurationMS = math.MaxInt64 },
		func(r *Receipt) { r.ScreenshotPath = "../other.png" },
		func(r *Receipt) { r.DOMHint = "Authorization: Bearer test" },
		func(r *Receipt) { r.FailedStep = 1 },
		func(r *Receipt) { r.CurrentURL += "#opaque" },
		func(r *Receipt) { r.Outcome = FastSuccess },
	} {
		bad := r
		change(&bad)
		if bad.Validate() == nil {
			t.Fatal("invalid progress accepted")
		}
	}
	a := BrowserActionTrace{TraceID: w.SourceTraceIDs[0], RunID: "r", SessionID: "s", OperationID: "op", Step: 1, Action: "navigate", TargetDomain: w.TargetDomains[0], URL: w.Steps[0].URL, PostCondition: w.Steps[0].PostCondition, Success: true,
		CorrelatedNetworkCalls: []NetworkCall{{Method: "GET", URLTemplate: "https://reports.example/api/:id", ContentType: "application/json", Status: 200}}}
	if a.Validate() != nil {
		t.Fatal("valid trace rejected")
	}
	a.CorrelatedNetworkCalls[0].ContentType += "; value=x"
	if a.Validate() == nil {
		t.Fatal("content type with parameters accepted")
	}
}
