package crystallizer

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/browserflow"
	"github.com/lamp-agent/lampos/api/skillbundle"
	"github.com/lamp-agent/lampos/providers"
)

const quarterReply = `{"slots":[{"step":2,"name":"quarter","format":"quarter"}]}`

type architect struct {
	providers.ChatProvider
	requests []providers.ChatRequest
	reply    string
}

func (p *architect) Complete(_ context.Context, q providers.ChatRequest) (providers.ChatResult, error) {
	p.requests = append(p.requests, q)
	return providers.ChatResult{FinishReason: "stop", Message: providers.Message{Role: api.Assistant, Parts: []providers.Part{{Text: p.reply}}}}, nil
}

func (p *architect) compiler() BrowserTraceCrystallizer {
	return BrowserTraceCrystallizer{Resolve: func(_ context.Context, role providers.Role) (providers.ChatProvider, error) {
		if role != providers.EvolutionArchitect {
			return nil, api.ErrForbidden
		}
		return p, nil
	}}
}

func export() Request {
	q := Request{OwnerPrompt: "导出2026-Q3季度报表，关联收件人 someone@example.com", TrustLevel: api.TrustedOwner, Successful: true, SourceTokens: 850, Name: "export-quarter"}
	for i, action := range []string{"navigate", "select", "click", "click", "download"} {
		op := fmt.Sprintf("op-%d", i+1)
		t := browserflow.BrowserActionTrace{TraceID: browserflow.TraceID("source", "session", "agent", 1, op),
			RunID: "source", SessionID: "session", OperationID: op, Step: i + 1, Action: action, Success: true, DurationMS: 20,
			TargetDomain: "portal.example", PostCondition: browserflow.PostCondition{Status: 200}}
		if i == 0 {
			t.URL = "https://portal.example/export"
		} else {
			t.Selector = browserflow.SelectorBundle{Role: "button", Name: "Export report", TestID: op}
		}
		if i == 1 {
			t.Selector = browserflow.SelectorBundle{Role: "combobox", Name: "Quarter", TestID: "period"}
			t.ValueHash = browserflow.HashValue(t.RunID, "2026-Q3")
		}
		q.Steps = append(q.Steps, t)
	}
	return q
}

func TestParameterizedWorkflowCanonicalArchive(t *testing.T) {
	p := &architect{reply: quarterReply}
	c := p.compiler()
	q := export()
	r, err := c.Compile(t.Context(), q)
	if err != nil {
		t.Fatal(err)
	}
	if len(p.requests) != 1 || len(p.requests[0].Tools) != 0 || len(p.requests[0].Messages) != 2 {
		t.Fatal("expected one text-only architect request")
	}
	wire, _ := json.Marshal(p.requests)
	for _, s := range []string{"2026-Q3", "someone", "portal.example", "Export report", "导出", q.Steps[1].ValueHash} {
		if bytes.Contains(wire, []byte(s)) {
			t.Fatal("architect received raw evidence")
		}
	}
	w := r.Workflow
	if !skillbundle.ValidDigest(r.Digest) || w.Steps[1].Parameter != "quarter" || w.SourceTokens != 850 || w.SourceDurationMS != 100 || len(w.SourceTraceIDs) != 5 {
		t.Fatal("missing validated binding, provenance, or baseline")
	}
	if _, err := browserflow.ValidateInputs(w, []byte(`{"quarter":"2026-Q4"}`)); err != nil {
		t.Fatal(err)
	}
	if _, err := browserflow.ValidateInputs(w, []byte(`{"quarter":"2026-Q5"}`)); err == nil {
		t.Fatal("accepted invalid quarter")
	}
	files := map[string]string{}
	name, err := skillbundle.ReadManifest(t.Context(), r.Digest, bytes.NewReader(r.Data), func(path string, _ int64, src io.Reader) error {
		b, err := io.ReadAll(src)
		if err != nil {
			return err
		}
		if bytes.ContainsAny(b, "\r") || bytes.Contains(b, []byte("2026-Q3")) || bytes.Contains(b, []byte(q.Steps[1].ValueHash)) {
			t.Fatal("noncanonical or unredacted member")
		}
		// ReadManifest rejects each tar header unless it has the canonical mode.
		mode := skillbundle.Mode(path)
		if path == browserflow.ScriptPath && mode != 0555 || path != browserflow.ScriptPath && mode != 0444 {
			t.Fatalf("mode %o", mode)
		}
		files[path] = string(b)
		return nil
	})
	if err != nil || name != q.Name || browserflow.VerifyFiles(w, files) != nil {
		t.Fatalf("package rejected: %v", err)
	}
	for _, s := range []string{"skill_kind: crystallized_browser_workflow", "target_domains: [", "input_schema: {", "source_trace_ids: [", "sandbox: personal_computer", "fallback_on_drift: true"} {
		if !strings.Contains(files["SKILL.md"], s) {
			t.Fatalf("missing %s", s)
		}
	}
	repeat, err := c.Compile(t.Context(), q)
	if err != nil || repeat.Digest != r.Digest || !bytes.Equal(r.Data, repeat.Data) {
		t.Fatal("nondeterministic archive")
	}
	w.InputSchema = json.RawMessage(`{ "required":["quarter"], "type":"object","properties":{"quarter":{"format":"quarter","type":"string"}}, "additionalProperties":false }`)
	if err := ValidateResult(w, r.Digest); err != nil {
		t.Fatal(err)
	}
	if err := ValidateSource(q, w); err != nil {
		t.Fatal(err)
	}
	if len(p.requests) != 2 {
		t.Fatal("revalidation invoked a provider")
	}
	if ValidateResult(w, "sha256:"+strings.Repeat("a", 64)) == nil {
		t.Fatal("accepted wrong digest")
	}
	for _, extra := range []string{"# Cookie: sensitive\n", "open('/tmp/other', 'w')\n", "# https://unrelated.example/\n"} {
		tampered := maps.Clone(files)
		tampered[browserflow.ScriptPath] += extra
		if browserflow.VerifyFiles(w, tampered) == nil {
			t.Fatal("accepted unreviewed script")
		}
	}
	files["references/extra.json"] = "{}"
	if browserflow.VerifyFiles(w, files) == nil {
		t.Fatal("accepted unreviewed file")
	}
	w.Steps[3].Selector.TestID = "alternate"
	if w.Validate() != nil || ValidateSource(q, w) == nil {
		t.Fatal("accepted rewritten source selector")
	}
}

func TestInvalidEvidenceNeverReachesArchitect(t *testing.T) {
	for label, change := range map[string]func(*Request){
		"untrusted":           func(q *Request) { q.TrustLevel = api.UntrustedExternal },
		"non-owner":           func(q *Request) { q.TrustLevel = api.TrustedSystem },
		"failed run":          func(q *Request) { q.Successful = false },
		"failed action":       func(q *Request) { q.Steps[3].Success = false },
		"too short":           func(q *Request) { q.Steps = q.Steps[:3] },
		"foreign domain":      func(q *Request) { q.Steps[3].TargetDomain = "unexpected.example" },
		"foreign URL":         func(q *Request) { q.Steps[0].URL = "https://unexpected.example/" },
		"cross run":           func(q *Request) { q.Steps[2].RunID = "other" },
		"cross session":       func(q *Request) { q.Steps[2].SessionID = "other" },
		"gap":                 func(q *Request) { q.Steps[2].Step = 9 },
		"duplicate operation": func(q *Request) { q.Steps[2].OperationID = q.Steps[1].OperationID },
		"duplicate trace":     func(q *Request) { q.Steps[2].TraceID = q.Steps[1].TraceID },
		"secret selector":     func(q *Request) { q.Steps[2].Selector.Name = "Authorization: Bearer example" },
		"empty hash":          func(q *Request) { q.Steps[1].ValueHash = "" },
		"absent value":        func(q *Request) { q.OwnerPrompt = "Export another quarter" },
		"partial owner token": func(q *Request) { q.OwnerPrompt = "Export 2026-Q3B" },
		"redacted value":      func(q *Request) { q.OwnerPrompt = "token=2026-Q3" },
	} {
		t.Run(label, func(t *testing.T) {
			q := export()
			change(&q)
			p := &architect{reply: quarterReply}
			if _, err := p.compiler().Compile(t.Context(), q); err == nil || len(p.requests) != 0 {
				t.Fatal("invalid evidence admitted")
			}
		})
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := (BrowserTraceCrystallizer{}).Compile(ctx, export()); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestArchitectCannotAlterProgramOrWeakenSlots(t *testing.T) {
	for _, reply := range []string{
		`{"slots":[]}`, `{"slots":null}`,
		`{"slots":[{"step":2,"name":"quarter","format":"query"}]}`,
		`{"slots":[{"step":2,"name":"command","format":"quarter"}]}`,
		`{"slots":[{"step":2,"name":"quarter","format":"quarter"}],"script":"x"}`,
		`{"slots":[{"step":3,"name":"quarter","format":"quarter"}]}`, quarterReply + "{}",
	} {
		p := &architect{reply: reply}
		if _, err := p.compiler().Compile(t.Context(), export()); err == nil {
			t.Fatal("accepted unbound architect proposal")
		}
	}
}

func TestHealReusesOnlyCompletedPrefix(t *testing.T) {
	p := &architect{reply: quarterReply}
	q := export()
	original, err := p.compiler().Compile(t.Context(), q)
	if err != nil {
		t.Fatal(err)
	}
	restore := Request{TrustLevel: api.TrustedOwner, Successful: true, OwnerPrompt: "Export 2026-Q4", Previous: &original.Workflow, FailedStep: 3, SourceTokens: 100, Steps: slices.Clone(q.Steps[2:])}
	for i := range restore.Steps {
		row := &restore.Steps[i]
		row.RunID = "recovery"
		row.TraceID = browserflow.TraceID(row.RunID, row.SessionID, "agent", 2, row.OperationID)
		row.Step = i + 1
	}
	restore.Steps[0].Selector.TestID = "redesigned-portal"
	p.reply = `{"slots":[]}`
	healed, err := p.compiler().Compile(t.Context(), restore)
	if err != nil {
		t.Fatal(err)
	}
	w := healed.Workflow
	if healed.Digest == original.Digest || w.Name != original.Workflow.Name || w.SourceTokens != 0 || w.SourceDurationMS != 0 ||
		!reflect.DeepEqual(w.Steps[:2], original.Workflow.Steps[:2]) || !slices.Equal(w.SourceTraceIDs[:2], original.Workflow.SourceTraceIDs[:2]) ||
		w.Steps[2].Selector.TestID != "redesigned-portal" || !bytes.Equal(w.InputSchema, original.Workflow.InputSchema) {
		t.Fatal("recovery changed completed prefix or left stale suffix")
	}
	if err := ValidateSource(restore, w); err != nil {
		t.Fatal(err)
	}
	t.Run("recovered values also satisfy replay policy", func(t *testing.T) {
		q := restore
		q.Steps = slices.Clone(restore.Steps)
		q.Steps[0].Action = "fill"
		q.Steps[0].ValueHash = browserflow.HashValue("recovery", "2026-02-30")
		q.OwnerPrompt = "Export 2026-Q4 on 2026-02-30"
		p := &architect{reply: `{"slots":[{"step":3,"name":"date","format":"date"}]}`}
		if _, err := p.compiler().Compile(t.Context(), q); err == nil || len(p.requests) != 0 {
			t.Fatal("bad recovery date reached the architect")
		}
	})
	restore.Steps[0].TargetDomain = "different.example"
	if _, err := p.compiler().Compile(t.Context(), restore); err == nil {
		t.Fatal("healing widened grant")
	}
}

func TestRejectDynamicLiteralsEchoedInStaticFields(t *testing.T) {
	for _, change := range []func(*browserflow.BrowserActionTrace){
		func(a *browserflow.BrowserActionTrace) { a.Selector.Name = "Download 2026-Q3" },
		func(a *browserflow.BrowserActionTrace) {
			a.PostCondition.Landmark = &browserflow.SelectorBundle{Label: "Results for 2026-Q3"}
		},
		func(a *browserflow.BrowserActionTrace) {
			a.PostCondition.URLPattern = "https://portal.example/export/2026-Q3"
		},
	} {
		q := export()
		change(&q.Steps[4])
		p := &architect{reply: quarterReply}
		if _, err := p.compiler().Compile(t.Context(), q); err == nil || len(p.requests) != 0 {
			t.Fatal("dynamic literal persisted outside a slot")
		}
	}
}

func TestTypedInputsAreBoundToTheirRecordedSteps(t *testing.T) {
	q := export()
	q.OwnerPrompt = `Use date 2026-01-21, search "two words", ID ABC-23 and filter "in stock"`
	for i, field := range []struct{ label, value string }{
		{"Date", "2026-01-21"}, {"Search", "two words"}, {"Item ID", "ABC-23"}, {"Filter", "in stock"},
	} {
		step := &q.Steps[i+1]
		step.Action = "fill"
		step.ValueHash = browserflow.HashValue(step.RunID, field.value)
		step.Selector = browserflow.SelectorBundle{Label: field.label}
	}
	q.Steps[4].Action = "select"
	p := &architect{reply: `{"slots":[{"step":2,"name":"date","format":"date"},{"step":3,"name":"query","format":"query"},{"step":4,"name":"id","format":"id"},{"step":5,"name":"filter","format":"filter"}]}`}
	r, err := p.compiler().Compile(t.Context(), q)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := browserflow.ValidateInputs(r.Workflow, []byte(`{"date":"2027-09-02","query":"other terms","id":"DEF-50","filter":"available"}`)); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []string{
		`{"date":"2027-02-30","query":"other terms","id":"DEF-50","filter":"available"}`,
		`{"date":"2027-01-30","query":"other terms","id":"DEF-50","filter":"available","extra":"extra"}`,
		`{"date":"2027-01-30","query":"other terms","id":"DEF-50","id":"DEF-51","filter":"available"}`,
		`{"date":"2027-01-30","query":"other terms","id":"invalid id","filter":"available"}`,
	} {
		if _, err := browserflow.ValidateInputs(r.Workflow, []byte(bad)); err == nil {
			t.Fatal("invalid input accepted")
		}
	}
}
