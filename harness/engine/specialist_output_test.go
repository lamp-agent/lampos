package engine

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/artifacts"
	"github.com/lamp-agent/lampos/harness/catalog"
	"github.com/lamp-agent/lampos/harness/engine/internal/specialist"
	"github.com/lamp-agent/lampos/harness/store"
)

func specialistTestContract(t *testing.T) *api.DelegationContract {
	t.Helper()
	specs, err := catalog.Builtins()
	if err != nil || len(specs) == 0 {
		t.Fatalf("load platform catalog: %v", err)
	}
	return &api.DelegationContract{OutputSchema: specs[0].OutputSchema, MaxSummaryTokens: specs[0].MaxSummaryTokens}
}

func TestSpecialistOutputRejectsMalformedAndForgedFields(t *testing.T) {
	h := &DynamicHarness{}
	c := specialistTestContract(t)
	const good = `{"status":"VERIFIED","confidence":0.9,"executive_summary":"verified","citations":[]}`
	if _, _, err := h.specialistAnswer(good, c); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []string{"Here is the result: " + good, good + " {}", strings.Replace(good, `"confidence":0.9`, `"confidence":0.3,"confidence":0.9`, 1),
		strings.Replace(good, `"confidence":0.9`, `"confidence":1.5`, 1), strings.Replace(good, `"confidence":0.9,`, "", 1),
		strings.Replace(good, `"verified"`, `" "`, 1), strings.Replace(good, `[]`, `[" "]`, 1), strings.Replace(good, `[]`, `null`, 1),
		strings.Replace(good, `[]`, `[],"detail_artifact_uri":"artifact://00000000-0000-8000-8000-000000000000"`, 1)} {
		if _, _, err := h.specialistAnswer(bad, c); !errors.Is(err, errSpecialistOutput) {
			t.Errorf("accepted malformed specialist result: %s", bad)
		}
	}
	if !specialist.UniqueJSON(good) || specialist.UniqueJSON(`{"itinerary":[{"price":1,"price":2}]}`) {
		t.Fatal("duplicate evidence keys not rejected")
	}
	if _, err := specialistReceipt(good[:len(good)-1] + `,"detail":"raw-report"}`); err == nil {
		t.Fatal("uncommitted detail treated as a canonical receipt")
	}
}

func TestSpecialistReportStoredUnderParentAndDeduplicated(t *testing.T) {
	ctx := t.Context()
	db := store.NewMemory()
	owner := api.Scope{TenantID: "museum", UserID: "visitor"}
	other := api.Scope{TenantID: owner.TenantID, UserID: "other"}
	_, parent, err := db.EnsureDot(ctx, owner)
	if err != nil {
		t.Fatal(err)
	}
	_, otherParent, err := db.EnsureDot(ctx, other)
	if err != nil {
		t.Fatal(err)
	}
	repo := artifacts.NewMemoryWithSessions(db)
	h := &DynamicHarness{cfg: Config{Artifacts: repo}}
	c := specialistTestContract(t)
	detail := strings.Repeat("Private report. ", 500)
	m := map[string]any{"status": "VERIFIED", "confidence": 0.99, "executive_summary": "Two sources agree.", "citations": []string{"museum inventory"}, "detail": detail}
	body, _ := json.Marshal(m)
	summary, uri, size, err := h.projectSpecialistOutput(ctx, owner, parent.ID, string(body), c)
	answer, invalid := specialistReceipt(summary)
	if err != nil || invalid != nil || size != int64(len(detail)) || uri == "" || answer.DetailArtifactURI != uri || strings.Contains(summary, "Private report") {
		t.Fatalf("unexpected summary and receipt: %q %d %v %v", summary, size, err, invalid)
	}
	again, uri2, size2, err := h.projectSpecialistOutput(ctx, owner, parent.ID, string(body), c)
	if err != nil || again != summary || uri2 != uri || size2 != size {
		t.Fatal("redelivery changed immutable report", err)
	}
	q := artifacts.ReadRequest{URI: uri, Limit: 128}
	page, err := repo.Read(ctx, owner, parent.ID, q)
	if err != nil || page.Content != detail[:128] || page.Size != size {
		t.Fatal("authorised parent cannot read report", err)
	}
	if _, err = repo.Read(ctx, other, otherParent.ID, q); err == nil {
		t.Fatal("other owner received report")
	}
	if _, err = repo.Read(ctx, owner, otherParent.ID, q); err == nil {
		t.Fatal("wrong session received report")
	}
	delete(m, "detail")
	body, _ = json.Marshal(m)
	short, uri, size, err := h.projectSpecialistOutput(ctx, owner, parent.ID, string(body), c)
	if err != nil || uri != "" || size != 0 || !strings.Contains(short, "Two sources agree.") {
		t.Fatal("short summary should need no artifact", short, err)
	}
}

func TestSpecialistCompactPreservesUnicodeAndEvidence(t *testing.T) {
	ctx := t.Context()
	owner := api.Scope{TenantID: "t", UserID: "u"}
	db := store.NewMemory()
	_, parent, err := db.EnsureDot(ctx, owner)
	if err != nil {
		t.Fatal(err)
	}
	repo := artifacts.NewMemoryWithSessions(db)
	h := &DynamicHarness{cfg: Config{Artifacts: repo}}
	c := specialistTestContract(t)
	c.MaxSummaryTokens = 260
	m := map[string]any{"status": "VERIFIED", "confidence": 0.5, "executive_summary": strings.Repeat("中文🌄<&", 1000), "citations": []string{"source one", strings.Repeat("third source", 100)}}
	body, _ := json.Marshal(m)
	compact, uri, size, err := h.projectSpecialistOutput(ctx, owner, parent.ID, string(body), c)
	if err != nil {
		t.Fatal(err)
	}
	answer, err := specialistReceipt(compact)
	if err != nil || !utf8.ValidString(compact) || len(compact) > c.MaxSummaryTokens || !strings.HasPrefix(answer.ExecutiveSummary, "中文") || !strings.HasSuffix(answer.ExecutiveSummary, "…") || answer.DetailArtifactURI != uri || size != int64(len(body)) {
		t.Fatalf("invalid compact receipt %q size %d err %v", compact, size, err)
	}
	page, err := repo.Read(ctx, owner, parent.ID, artifacts.ReadRequest{URI: uri, Mode: "tail", Limit: 10})
	if err != nil || page.Content != string(body[len(body)-10:]) {
		t.Fatal("full document was not preserved", err)
	}
	c.MaxSummaryTokens = 1
	if _, _, _, err = h.projectSpecialistOutput(ctx, owner, parent.ID, string(body), c); !errors.Is(err, errSpecialistOutput) {
		t.Fatal("impossible envelope budget should fail", err)
	}
}

func TestSpecialistCallCallbackKeepsTypedResult(t *testing.T) {
	r := &callRoom{down: newCallWriter()}
	a := &SpecialistSynthesis{Status: "VERIFIED", Confidence: 0.8, ExecutiveSummary: "Sources agree.", Citations: []string{"inventory"}, DetailArtifactURI: "artifact://00000000-0000-8000-8000-000000000000"}
	if err := r.notify(CallTaskStatus{SessionID: "child", Status: "COMPLETED", Synthesis: a}); err != nil {
		t.Fatal(err)
	}
	if len(r.callbacks) != 1 || !strings.HasSuffix(r.callbacks[0], a.ExecutiveSummary) || strings.Contains(r.callbacks[0], "artifact://") {
		t.Fatal("voice callback did not use only the summary")
	}
	if r.down.count != 1 {
		t.Fatal("missing client callback")
	}
	got, err := specialistReceipt(r.down.queue[r.down.head].Text)
	if err != nil || got.DetailArtifactURI != a.DetailArtifactURI {
		t.Fatal("client lost typed specialist result", err)
	}
}
