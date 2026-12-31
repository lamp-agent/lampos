package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"html"
	"io"
	"os"
	"reflect"
	"regexp"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/eval/graders"
)

func TestCancellationDemoHTML(t *testing.T) {
	var report bytes.Buffer
	if err := command(t.Context(), []string{"demo", "--html"}, &report, io.Discard); err != nil {
		t.Fatal(err)
	}
	checkedIn, err := os.ReadFile("../../examples/order-demo/index.html")
	if err != nil {
		t.Fatal(err)
	}
	lf := func(s string) string { return strings.ReplaceAll(s, "\r\n", "\n") }
	doc := lf(report.String())
	if doc != lf(string(checkedIn)) {
		t.Fatal("regenerate the offline demo from the repository root with go run ./cmd/lamp-eval demo --html > examples/order-demo/index.html")
	}
	if !strings.HasPrefix(doc, "<!doctype html>") || !strings.Contains(doc, "default-src 'none'") ||
		strings.Contains(doc, "<script") || strings.Contains(doc, "ZgotmplZ") {
		t.Fatal("expected a standalone, script-free HTML page")
	}

	// Regrade the evidence copied from each panel, not the in-memory input
	// used to generate it. Each visible verdict must match that replay.
	panels := strings.Split(doc, `<article class="panel" `)[1:]
	if len(panels) != 3 {
		t.Fatalf("expected three scenarios, got %d", len(panels))
	}
	badges := regexp.MustCompile(`<span class="(pass|fail) verdict">`)
	for i, panel := range panels {
		if !strings.Contains(doc, fmt.Sprintf("#pick-%d:checked ~ #run-%d", i, i)) ||
			!strings.HasPrefix(panel, fmt.Sprintf(`id="run-%d"`, i)) {
			t.Fatalf("scenario %d has no selector", i)
		}
		_, raw, _ := strings.Cut(panel, `<pre tabindex="0">`)
		raw, _, _ = strings.Cut(raw, "</pre>")
		var evidence struct {
			Output json.RawMessage
			Grade  eval.Grade
			Case   eval.Case
			Trace  eval.Trajectory
		}
		if err := json.Unmarshal([]byte(html.UnescapeString(raw)), &evidence); err != nil {
			t.Fatal(err)
		}
		replay := eval.EpisodeResult{Output: evidence.Output, Trace: evidence.Trace}
		score, err := (graders.TrajectoryInvariantGrader{}).GradeEpisode(t.Context(), evidence.Case, replay)
		if err != nil || !reflect.DeepEqual(score, evidence.Grade) {
			t.Fatalf("scenario %d could not reproduce the embedded grade: %+v, %v", i, score, err)
		}
		expected := []bool{score.Passed}
		for _, check := range []string{"outcome", "fixture_calls", "business_state", "business_effects"} {
			expected = append(expected, score.Criteria[check] == 1)
		}
		found := badges.FindAllStringSubmatch(panel, -1)
		if len(found) != len(expected) {
			t.Fatalf("scenario %d has %d verdicts", i, len(found))
		}
		for j, badge := range found {
			if (badge[1] == "pass") != expected[j] {
				t.Fatalf("scenario %d verdict %d disagrees with the grader", i, j)
			}
		}
	}
}
