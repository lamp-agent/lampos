package specialist

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
)

func TestModelAnswerAndHostReceipt(t *testing.T) {
	const body = `{"status":"VERIFIED","confidence":0,"executive_summary":"ready","citations":["source"]`
	input := body + `,"detail":"report"}`
	a, detail, err := ModelAnswer(input)
	if err != nil || detail != "report" || a.DetailArtifactURI != "" {
		t.Fatalf("model answer: %+v %q %v", a, detail, err)
	}
	if _, err := Receipt(input); !errors.Is(err, ErrOutput) {
		t.Fatal("accepted model report as a receipt")
	}
	for _, uri := range []string{"", "artifact://00000000-0000-8000-8000-000000000000"} {
		a.DetailArtifactURI = uri
		data, err := a.Compact(MaxSummaryBytes)
		if err != nil {
			t.Fatal(err)
		}
		parsed, err := Receipt(data)
		if err != nil || parsed.DetailArtifactURI != uri || parsed.Confidence != 0 {
			t.Fatalf("host receipt: %+v %v", parsed, err)
		}
		if _, _, err := ModelAnswer(data); !errors.Is(err, ErrOutput) {
			t.Fatal("model supplied the host's artifact field")
		}
	}
	for _, raw := range []string{
		body + `,"confidence":0.3}`, body + `,"Confidence":0.3}`,
		body + `,"detail":null}`, body + `,"citations":[]}`, input + input,
		strings.Replace(input, `"confidence":0`, `"confidence":null`, 1),
		`{"cost":{"segments":[{"id":1,"\u0069d":2}]}}`,
	} {
		if _, _, err := ModelAnswer(raw); !errors.Is(err, ErrOutput) {
			t.Fatalf("accepted invalid answer %q", raw)
		}
	}
}

func TestCompactCountsEncodedBytes(t *testing.T) {
	a := Synthesis{Status: "VERIFIED", Confidence: 1, ExecutiveSummary: strings.Repeat("中<\n", 500), Citations: []string{strings.Repeat("x", 500)}}
	got, err := a.Compact(199)
	if err != nil || !utf8.ValidString(got) || len(got) > 199 || !json.Valid([]byte(got)) {
		t.Fatalf("encoded summary %q: %v", got, err)
	}
	decoded, err := Receipt(got)
	if err != nil || len(decoded.Citations) != 0 || !strings.HasSuffix(decoded.ExecutiveSummary, "…") || len(a.Citations) != 1 {
		t.Fatalf("truncated summary %+v: %v", decoded, err)
	}
	if _, err := a.Compact(12); !errors.Is(err, api.ErrInvalid) {
		t.Fatal("impossible summary limit accepted")
	}
}

func TestReportRequiresCompleteAndUnambiguousCounts(t *testing.T) {
	digest := strings.Repeat("a", 64)
	raw := `{"source_sha256":"` + digest + `","count":2,"null_count":0,"outlier_count":0,"sum":"6","min":"1","max":"5","mean":"3"}`
	values, csv, svg, err := Report([]byte(raw), digest)
	if err != nil || values.Count != 2 || len(csv) == 0 || len(svg) == 0 {
		t.Fatal("valid report rejected", err)
	}
	for _, bad := range []string{
		strings.Replace(raw, "null_count", "Null_Count", 1),
		strings.Replace(raw, `"null_count":0,`, "", 1),
		strings.Replace(raw, `"null_count":0`, `"null_count":null`, 1),
		strings.Replace(raw, `"count":2`, `"count":9,"count":2`, 1),
		strings.Replace(raw, digest, strings.Repeat("b", 64), 1),
		strings.Replace(raw, `"mean":"3"`, `"mean":"4"`, 1),
	} {
		v, table, chart, err := Report([]byte(bad), digest)
		if !errors.Is(err, api.ErrInvalid) || v != (Numbers{}) || table != nil || chart != nil {
			t.Fatalf("invalid report published: %s", bad)
		}
	}
}
