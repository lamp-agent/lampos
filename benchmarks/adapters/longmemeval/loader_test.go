package longmemeval

import (
	"bytes"
	"context"
	"encoding/json"
	"github.com/lamp-agent/lampos/eval"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

type observedRuntime struct{ input json.RawMessage }

func (r *observedRuntime) RunLongMemory(_ context.Context, req eval.EpisodeRequest) (eval.EpisodeResult, error) {
	r.input = req.Input
	return eval.EpisodeResult{}, nil
}

func TestSplitIndexUsesPortableDigestsAndVerifiesFile(t *testing.T) {
	ctx := t.Context()
	m := new(observedRuntime)
	s := New(m, false)
	dir := t.TempDir()
	p := filepath.Join(dir, "split.json")
	raw := append([]byte(" \r\n"), fixture...)
	if err := os.WriteFile(p, raw, 0600); err != nil {
		t.Fatal(err)
	}
	cases, err := s.Load(ctx, dir)
	if err != nil {
		t.Fatal(err)
	}
	file, twin := filepath.Join(t.TempDir(), "other.jsonl"), New(new(observedRuntime), false)
	var rows []json.RawMessage
	if err := json.Unmarshal(raw, &rows); err != nil {
		t.Fatal(err)
	}
	var f bytes.Buffer
	enc := json.NewEncoder(&f)
	for _, row := range rows {
		if err := enc.Encode(row); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(file, f.Bytes(), 0600); err != nil {
		t.Fatal(err)
	}
	other, err := twin.Load(ctx, file)
	if err != nil {
		t.Fatal(err)
	}
	for i, c := range cases {
		if !bytes.Equal(other[i].Input, c.Input) || bytes.Contains(c.Input, []byte("Juniper")) || bytes.Contains(c.Input, []byte(dir)) {
			t.Fatal("index includes local paths, formatting, or historical contents")
		}
		if _, err := s.RunEpisode(ctx, eval.EpisodeRequest{CaseID: c.ID, Input: c.Input}); err != nil {
			t.Fatal(err)
		}
		if !bytes.Contains(m.input, []byte("Juniper Hall")) || bytes.Contains(m.input, []byte("has_answer")) {
			t.Fatal("runtime did not receive the sanitized original history")
		}
	}
	changed := bytes.Replace(raw, []byte("Cedar Gallery"), []byte("Cedar Library"), 1)
	if err := os.WriteFile(p, changed, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := s.RunEpisode(ctx, eval.EpisodeRequest{CaseID: cases[0].ID, Input: cases[0].Input}); err == nil {
		t.Fatal("accepted changed split")
	}
	src := bytes.NewReader(append([]byte(`[{"ignored":"`), bytes.Repeat([]byte(":"), 1<<20)...))
	err = (Loader{}).visit(ctx, src, 1024, func(eval.Case, string, string, int64, []byte) error { return nil })
	if err == nil || src.Size()-int64(src.Len()) > 2048 {
		t.Fatalf("oversized row was not bounded at the source: %d, %v", src.Size()-int64(src.Len()), err)
	}
}

func TestLoadOfficialShapeWithoutExposingEvidence(t *testing.T) {
	rows, err := (Loader{}).Load(t.Context(), "")
	if err != nil || len(rows) != 4 {
		t.Fatal(len(rows), err)
	}
	for _, row := range rows {
		for _, label := range []string{"has_answer", "answer_session_ids", "answer_january", "question_type"} {
			if bytes.Contains(row.Input, []byte(label)) {
				t.Fatal("input exposes", label)
			}
		}
		var history eval.DatedHistory
		if err := json.Unmarshal(row.Input, &history); err != nil {
			t.Fatal(err)
		}
		if len(history.Sessions) != 3 || history.Sessions[0].Date > history.Sessions[1].Date || history.Sessions[1].Date > history.Sessions[2].Date || history.Sessions[0].Messages[1].Role != "assistant" {
			t.Fatal("lost chronological session or speaker")
		}
	}
	if rows[2].Category != "abstention" {
		t.Fatal(rows[2].Category)
	}
	var source []record
	if err := json.Unmarshal(fixture, &source); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(t.TempDir(), "split.jsonl")
	f, err := os.Create(file)
	if err != nil {
		t.Fatal(err)
	}
	enc := json.NewEncoder(f)
	for _, r := range source {
		if err := enc.Encode(r); err != nil {
			t.Fatal(err)
		}
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	full, err := (Loader{UseJudge: true}).Load(t.Context(), filepath.Dir(file))
	if err != nil || len(full) != len(rows) || full[0].Grader != "llm-judge" || !bytes.Equal(full[0].Input, rows[0].Input) {
		t.Fatal("cannot read JSONL or select semantic grader", err)
	}
	source[0].Answer = json.RawMessage(`"ORACLE ONLY"`)
	source[0].Dates = source[0].Dates[:1]
	if _, err := (Loader{}).convert(source[0]); err == nil {
		t.Fatal("accepted misaligned timestamps")
	}
	tail := append(append([]byte(nil), fixture...), []byte(" garbage")...)
	if _, err := (Loader{}).decode(t.Context(), bytes.NewReader(tail)); err == nil {
		t.Fatal("accepted trailing data")
	}
	if _, err := (Loader{}).decode(t.Context(), strings.NewReader("[]")); err == nil {
		t.Fatal("accepted empty split")
	}
}
