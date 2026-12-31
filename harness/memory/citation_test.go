package memory

import (
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
)

func TestCitationUsesOnlyVisibleEvidence(t *testing.T) {
	sheet := func(id, title string, page int) api.EvidenceAnchor {
		return api.EvidenceAnchor{EvidenceID: id, CreateMemoryEvidenceRequest: api.CreateMemoryEvidenceRequest{
			Modality: api.EvidenceDocumentPage, Title: title, PageNumber: &page,
		}}
	}
	segment := func(id string, start, end int64) api.EvidenceAnchor {
		return api.EvidenceAnchor{EvidenceID: id, CreateMemoryEvidenceRequest: api.CreateMemoryEvidenceRequest{
			Modality: api.EvidenceAudioVideoSpan, Title: "Workshop", StartMS: &start, EndMS: &end,
		}}
	}
	newest := sheet("latest", "Targets", 5)
	notes := sheet("notes", "Minutes", 5)
	older := sheet("older", "Minutes", 8)
	paper := sheet("paper", "季度计划", 6)
	photo := api.EvidenceAnchor{EvidenceID: "picture", CreateMemoryEvidenceRequest: api.CreateMemoryEvidenceRequest{
		Modality: api.EvidenceImageRegion, BBoxJSON: []float64{0, .25, .5, .5}, Title: "截图",
	}}
	s1, s2 := segment("start", 0, 1250), segment("end", 1250, 3800)
	hidden := sheet("secret", strings.Repeat("A", 48)+" appendix", 7)
	hidden.ArtifactURI = "artifact://private/endpoints"
	hidden.QuoteExcerpt = "planned launch"
	hidden.ContentSHA256 = strings.Repeat("b", 64)
	all := []api.EvidenceAnchor{newest, notes, older, paper, photo, s2, s1, hidden}
	for _, tc := range []struct {
		query string
		want  api.EvidenceAnchor
	}{
		{"", newest}, {"unknown", newest}, {"Minutes", notes}, {"Compare MINUTES page #8", older},
		{"Minutes#p5", notes}, {"季度计划第6页", paper}, {"look at this image", photo},
		{"Workshop audio 0:01.249", s1}, {"工作坊录音 1250毫秒", s2}, {"录音0:00", s1}, {"Workshop#0–1250ms", s1},
		{"Start at 10:30, target 12ms", newest}, {"private endpoints appendix planned launch " + hidden.ContentSHA256, newest},
	} {
		if got := SelectCitation(tc.query, all); got != Citation(tc.want) {
			t.Errorf("query %q: got %q want %q", tc.query, got, Citation(tc.want))
		}
	}
	for _, q := range []string{"Targets page 8", "第17页", "Workshop audio 0:03.800", "录音9000毫秒"} {
		if got := SelectCitation(q, all); got != "" {
			t.Errorf("missing source %q substituted %s", q, got)
		}
	}
	candidates := make([]api.EvidenceAnchor, citationWindow)
	for i := range candidates {
		candidates[i] = newest
	}
	if got := SelectCitation("Minutes page 8", append(candidates, older)); got != "" {
		t.Fatal("looked beyond the citation window")
	}
}
