package gaia

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/eval/runner"
)

func TestGAIALoaderSeparateGoldAndRestrictAttachment(t *testing.T) {
	dir := t.TempDir()
	split := filepath.Join(dir, "2023", "validation")
	if err := os.MkdirAll(split, 0755); err != nil {
		t.Fatal(err)
	}
	row := map[string]any{"task_id": "example", "Question": "Read the sample", "Level": 2, "Final answer": "gold-value", "Annotator Metadata": map[string]any{"Steps": "private method"}, "file_name": "sample.txt", "file_path": "2023/validation/sample.txt"}
	metadataFile := filepath.Join(split, "metadata.jsonl")
	writeRow := func() {
		t.Helper()
		b, _ := json.Marshal(row)
		if err := os.WriteFile(metadataFile, b, 0644); err != nil {
			t.Fatal(err)
		}
	}
	writeRow()
	path := filepath.Join(split, "sample.txt")
	if err := os.WriteFile(path, []byte("benign sample"), 0644); err != nil {
		t.Fatal(err)
	}
	var calls int
	s := New(dir, func(ctx context.Context, req eval.EpisodeRequest, question, name string, content []byte, fixture bool) (eval.EpisodeResult, error) {
		calls++
		if fixture || question != "Read the sample" || name != "sample.txt" || string(content) != "benign sample" || bytes.Contains(req.Input, []byte("gold-value")) || bytes.Contains(req.Input, []byte("private method")) {
			t.Fatal("unexpected GAIA episode input")
		}
		return eval.EpisodeResult{}, nil
	})
	ctx := context.Background()
	cases, err := s.Load(ctx, dir)
	if err != nil || len(cases) != 1 {
		t.Fatalf("load: %v, %v", cases, err)
	}
	r := eval.EpisodeRequest{CaseID: cases[0].ID, Input: cases[0].Input}
	if _, err = s.RunEpisode(ctx, r); err != nil || calls != 1 {
		t.Fatalf("episode: %d, %v", calls, err)
	}
	r.Input = json.RawMessage(`{"question":"Read the sample","file_name":"metadata.jsonl"}`)
	if _, err = s.RunEpisode(ctx, r); err == nil {
		t.Fatal("accepted a file outside the loaded task")
	}
	for _, bad := range []string{"../private.txt", "metadata.jsonl", "..\\x", "/absolute.txt"} {
		row["file_name"] = bad
		row["file_path"] = ""
		writeRow()
		if _, err = s.Load(ctx, ""); err == nil {
			t.Fatalf("accepted %q", bad)
		}
	}
	row["file_name"] = "sample.txt"
	row["Final answer"] = "?"
	writeRow()
	if _, err = s.Load(ctx, ""); err == nil {
		t.Fatal("scored a hidden test answer")
	}
}

func TestGAIARejectsAttachmentSymlink(t *testing.T) {
	split := t.TempDir()
	meta, _ := samples.ReadFile("testdata/metadata.jsonl")
	if err := os.WriteFile(filepath.Join(split, "metadata.jsonl"), meta, 0644); err != nil {
		t.Fatal(err)
	}
	elsewhere := filepath.Join(t.TempDir(), "external.txt")
	if err := os.WriteFile(elsewhere, []byte("external"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(elsewhere, filepath.Join(split, "manifest.json")); err != nil {
		t.Skip(err)
	}
	s := New(split, func(context.Context, eval.EpisodeRequest, string, string, []byte, bool) (eval.EpisodeResult, error) {
		t.Fatal("opened a symbolic file")
		return eval.EpisodeResult{}, nil
	})
	if _, err := s.Load(context.Background(), ""); err == nil {
		t.Fatal("accepted attachment symlink")
	}
}

type loadGAIACases func(context.Context, string) ([]eval.Case, error)

func (f loadGAIACases) Load(ctx context.Context, dir string) ([]eval.Case, error) { return f(ctx, dir) }

func TestGAIAAttachmentFingerprintsAndTrialError(t *testing.T) {
	ctx := context.Background()
	meta := []byte(`{"task_id":"parcel","Question":"Read the attachment","Level":1,"Final answer":"initial","file_name":"item.txt"}`)
	calls := 0
	turn := func(_ context.Context, _ eval.EpisodeRequest, _, _ string, contents []byte, _ bool) (eval.EpisodeResult, error) {
		calls++
		out, _ := json.Marshal(string(contents))
		return eval.EpisodeResult{Output: out}, nil
	}
	run := func(contents string, replaceAfterLoad bool) eval.RunResult {
		t.Helper()
		dir := t.TempDir()
		path := filepath.Join(dir, "item.txt")
		if err := os.WriteFile(path, []byte(contents), 0644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "metadata.jsonl"), meta, 0644); err != nil {
			t.Fatal(err)
		}
		s := New(dir, turn)
		loader := loadGAIACases(func(ctx context.Context, _ string) ([]eval.Case, error) {
			cases, err := s.Load(ctx, dir)
			if err != nil {
				return nil, err
			}
			var in input
			if err := json.Unmarshal(cases[0].Input, &in); err != nil {
				t.Fatal(err)
			}
			if want := fmt.Sprintf("%x", sha256.Sum256([]byte(contents))); in.SHA256 != want {
				t.Fatalf("case attachment SHA-256 %q, want %q", in.SHA256, want)
			}
			if replaceAfterLoad {
				err = os.WriteFile(path, []byte("changed"), 0644)
			}
			return cases, err
		})
		r, err := runner.Run(ctx, runner.Options{Suite: "gaia"}, loader, s, s)
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	first := run("initial", false)
	moved := run("initial", false)
	modified := run("changed", false)
	if first.DatasetSHA256 == "" || first.DatasetSHA256 != moved.DatasetSHA256 || first.DatasetSHA256 == modified.DatasetSHA256 {
		t.Fatalf("dataset SHA-256 original %s, moved %s, changed %s", first.DatasetSHA256, moved.DatasetSHA256, modified.DatasetSHA256)
	}
	stale := run("initial", true)
	trial := stale.Variants[0].Trials[0]
	if calls != 3 || trial.Status != eval.TrialError || trial.Grade != nil || stale.DatasetSHA256 != first.DatasetSHA256 {
		t.Fatalf("replaced attachment reached the model or grader: calls %d, trial %+v", calls, trial)
	}
}

func TestGAIAOfficialScoringModes(t *testing.T) {
	for _, tc := range []struct {
		want, got string
		match     bool
	}{
		{"2500", "$2,500.00", true}, {"13", "13%", true}, {"Cedar Slate", " CE-DAR.slate ", true},
		{"A-B, 2.5", "a-b ; $2.50", true}, {"A-B, 2.5", "ab ; $2.50", false},
		{"red,blue", "blue,red", false}, {"red,blue", "red,blue,", false}, {"42", "42.1", false},
	} {
		if matches(tc.want, tc.got) != tc.match {
			t.Errorf("matches(%q,%q) wanted %t", tc.want, tc.got, tc.match)
		}
	}
}
