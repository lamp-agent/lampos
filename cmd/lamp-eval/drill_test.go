package main

import (
	"bytes"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestResilienceDrillCLI(t *testing.T) {
	var jsonOut bytes.Buffer
	if err := command(t.Context(), []string{"drill"}, &jsonOut, io.Discard); err != nil {
		t.Fatal(err, jsonOut.String())
	}
	var card struct {
		Environment string
		Passed      bool
		Suites      []struct{ Passed bool }
	}
	if json.Unmarshal(jsonOut.Bytes(), &card) != nil || !card.Passed || len(card.Suites) != 4 || card.Environment != "local_hermetic" {
		t.Fatal(jsonOut.String())
	}
	path := filepath.Join(t.TempDir(), "scorecard.md")
	if err := command(t.Context(), []string{"drill", "--format", "markdown", "--out", path}, io.Discard, io.Discard); err != nil {
		body, _ := os.ReadFile(path)
		t.Fatalf("%v:\n%s", err, body)
	}
	data, err := os.ReadFile(path)
	if err != nil || !strings.Contains(string(data), "**PASS**") {
		t.Fatalf("%v: %s", err, data)
	}
	if err := command(t.Context(), []string{"drill", "--url", "https://example.invalid"}, io.Discard, io.Discard); err == nil {
		t.Fatal("drill accepted an operator endpoint")
	}
}
