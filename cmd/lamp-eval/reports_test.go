package main

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/eval"
)

func TestFailedPublicationPreservesCompletedTrials(t *testing.T) {
	t.Setenv("LAMP_EVAL_TOKEN", "fixture")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusServiceUnavailable) }))
	defer server.Close()
	dir := t.TempDir()
	path := filepath.Join(dir, "matrix.md")
	err := command(t.Context(), []string{"run", "--suite", "gaia", "--gateway", server.URL, "--store-dir", dir, "--output", path}, io.Discard, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "HTTP 503") {
		t.Fatalf("publication error: %v", err)
	}
	recovered, err := filepath.Glob(filepath.Join(dir, "recovery", "*.json"))
	if err != nil || len(recovered) != 1 {
		t.Fatalf("missing recovered report: %v, %v", recovered, err)
	}
	b, err := os.ReadFile(recovered[0])
	if err != nil {
		t.Fatal(err)
	}
	var report eval.RunResult
	if err := json.Unmarshal(b, &report); err != nil {
		t.Fatal(err)
	}
	if len(report.Variants) != 1 || len(report.Variants[0].Trials) != 1 || report.Variants[0].Trials[0].Status != eval.TrialPassed {
		t.Fatal("incomplete recovered trials")
	}
	summary, err := os.ReadFile(path)
	if err != nil || !strings.Contains(string(summary), report.ID) {
		t.Fatal("requested export missing", err)
	}
}
