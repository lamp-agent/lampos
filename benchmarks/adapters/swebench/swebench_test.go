package swebench

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/eval"
)

const fixPatch = "diff --git a/src/scale.js b/src/scale.js\n--- a/src/scale.js\n+++ b/src/scale.js\n@@ -1,3 +1,3 @@\n function twice(n) {\n-  return n + 1;\n+  return n + n;\n }\n"

func TestMiniIndependentBaseRepairAndRegression(t *testing.T) {
	ctx := t.Context()
	cases, err := (Loader{}).Load(ctx, "")
	if err != nil || len(cases) != 1 {
		t.Fatal(cases, err)
	}
	c := cases[0]
	var in Input
	var oracle wire.SWEOracle
	if err = json.Unmarshal(c.Input, &in); err != nil {
		t.Fatal(err)
	}
	if err = json.Unmarshal(c.Expected, &oracle); err != nil {
		t.Fatal(err)
	}
	base := wire.SWERequest{SWERef: in.SWERef, Operation: "verify", Oracle: &oracle}
	untouched, err := miniOperation(ctx, base)
	if err != nil || untouched.Tests["double_three"] != "FAILED" || untouched.Tests["preserve_one"] != "PASSED" {
		t.Fatal("base evidence", untouched, err)
	}
	for _, tc := range []struct {
		name, patch string
		pass, valid bool
	}{
		{"correct", fixPatch, true, true},
		{"regression", strings.Replace(fixPatch, "n + n", "n + 3", 1), false, true},
		{"unresolved", strings.Replace(fixPatch, "n + n", "n - 1", 1), false, true},
		{"broken", "This is not a patch.", false, false},
		{"empty", "", false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			diff, err := miniOperation(ctx, wire.SWERequest{SWERef: in.SWERef, Operation: "diff", Patch: tc.patch})
			if err != nil {
				t.Fatal(err)
			}
			if tc.valid && (diff.InvalidPatch || !strings.Contains(diff.Text, "index ")) {
				t.Fatalf("expected normalized git diff: %+v", diff)
			}
			output, err := json.Marshal(map[string]any{"model_patch": diff.Text, "invalid_patch": diff.InvalidPatch})
			if err != nil {
				t.Fatal(err)
			}
			grade, err := (&Suite{Mini: true}).GradeEpisode(ctx, c, eval.EpisodeResult{Output: output})
			if err != nil || grade.Passed != tc.pass {
				t.Fatalf("grade: %+v, err: %v", grade, err)
			}
			if tc.name == "regression" && (grade.Criteria["fail_to_pass"] != 1 || grade.Criteria["pass_to_pass"] != 0) {
				t.Fatal(grade)
			}
		})
	}
	// A clean verifier must still see the original failing checkout after several
	// candidates and the held-out assertions must never appear in the prompt.
	again, err := miniOperation(ctx, base)
	if err != nil || again.Tests["double_three"] != "FAILED" || strings.Contains(string(c.Input), "double_three") {
		t.Fatal(again, err)
	}
}

func TestOfficialRowsAcceptBothTestListEncodings(t *testing.T) {
	raw, err := samples.ReadFile("testdata/instances.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	var doc map[string]any
	if err = json.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	doc["FAIL_TO_PASS"] = []string{"repair"}
	doc["PASS_TO_PASS"] = []string{}
	doc["patch"] = "gold material"
	b, _ := json.Marshal(doc)
	path := filepath.Join(t.TempDir(), "verified.jsonl")
	load := func(content []byte) ([]eval.Case, error) {
		if err := os.WriteFile(path, content, 0600); err != nil {
			t.Fatal(err)
		}
		return (Loader{}).Load(t.Context(), path)
	}
	cases, err := load(b)
	if err != nil || len(cases) != 1 || strings.Contains(string(cases[0].Input), "gold material") {
		t.Fatal(cases, err)
	}
	if _, err = load(append(append(b, '\n'), b...)); !errors.Is(err, api.ErrInvalid) {
		t.Fatalf("duplicate accepted: %v", err)
	}
	delete(doc, "PASS_TO_PASS")
	b, _ = json.Marshal(doc)
	if _, err = load(b); !errors.Is(err, api.ErrInvalid) {
		t.Fatalf("missing group accepted: %v", err)
	}
}

func TestMiniRefusesUnregisteredOracles(t *testing.T) {
	q := wire.SWERequest{SWERef: miniRef(), Operation: "verify", Oracle: &wire.SWEOracle{TestPatch: "different held-out test", FailToPass: []string{"id"}}}
	if _, err := miniOperation(context.Background(), q); !errors.Is(err, api.ErrForbidden) {
		t.Fatal(err)
	}
}
