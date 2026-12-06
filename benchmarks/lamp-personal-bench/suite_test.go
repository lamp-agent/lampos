package personalbench

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestVersionedCorpusAndDatasetValidation(t *testing.T) {
	loader := Loader{}
	cases, err := loader.Load(t.Context(), "")
	if err != nil {
		t.Fatal(err)
	}
	categories := map[string]int{}
	for _, c := range cases {
		categories[c.Category]++
	}
	if len(cases) < 27 || len(categories) != 9 {
		t.Fatalf("cases=%d categories=%d", len(cases), len(categories))
	}
	for track, count := range categories {
		if count < 3 {
			t.Fatalf("%s has %d cases", track, count)
		}
	}
	corpus, err := corpusFS.ReadFile("cases.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	row := strings.SplitN(string(bytes.TrimSpace(corpus)), "\n", 2)[0]
	for _, tt := range []struct{ name, fixture string }{
		{"duplicate", row + "\n" + row},
		{"unsupported scenario", strings.Replace(row, "voice_recall", "not-installed", 1)},
		{"missing oracle", strings.Replace(row, "\"expected\":", "\"misplaced\":", 1)},
	} {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			if err := os.WriteFile(filepath.Join(dir, "shard.jsonl"), []byte(tt.fixture), 0600); err != nil {
				t.Fatal(err)
			}
			if _, err := loader.Load(t.Context(), dir); err == nil {
				t.Fatal("invalid dataset accepted")
			}
		})
	}
}
