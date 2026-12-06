// Package swebench loads Lite and Verified JSONL exports without disclosing
// gold patches or grading tests to the candidate.
package swebench

import (
	"bufio"
	"context"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/eval"
	"io"
	"os"
	"path/filepath"
	"strings"
)

//go:embed testdata/instances.jsonl testdata/repo/src/scale.js testdata/repo/tests.json
var samples embed.FS

type Input struct {
	wire.SWERef
	Problem string `json:"problem_statement"`
}
type Loader struct{}
type testIDs []string

func (s *testIDs) UnmarshalJSON(raw []byte) error {
	if len(raw) > 0 && raw[0] == '"' {
		var v string
		if err := json.Unmarshal(raw, &v); err != nil {
			return err
		}
		raw = []byte(v)
	}
	var ids []string
	if err := json.Unmarshal(raw, &ids); err != nil {
		return err
	}
	if ids == nil {
		return api.ErrInvalid
	}
	*s = ids
	return nil
}
func (Loader) Load(ctx context.Context, dir string) ([]eval.Case, error) {
	var f io.ReadCloser
	var err error
	if dir == "" {
		f, err = samples.Open("testdata/instances.jsonl")
	} else {
		name := dir
		st, e := os.Stat(name)
		if e != nil {
			return nil, e
		}
		if st.IsDir() {
			name = filepath.Join(name, "instances.jsonl")
		}
		st, e = os.Lstat(name)
		if e != nil {
			return nil, e
		}
		if !st.Mode().IsRegular() || st.Size() > 512<<20 {
			return nil, api.ErrInvalid
		}
		f, err = os.Open(name)
	}
	if err != nil {
		return nil, err
	}
	defer f.Close()
	scan := bufio.NewScanner(f)
	scan.Buffer(make([]byte, 64<<10), 8<<20)
	seen := map[string]bool{}
	var cases []eval.Case
	for scan.Scan() {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		var row struct {
			Input
			Version    string  `json:"version"`
			TestPatch  string  `json:"test_patch"`
			FailToPass testIDs `json:"FAIL_TO_PASS"`
			PassToPass testIDs `json:"PASS_TO_PASS"`
		}
		if err := json.Unmarshal(scan.Bytes(), &row); err != nil {
			return nil, fmt.Errorf("invalid SWE-bench record %d: %w", len(cases)+1, err)
		}
		oracle := wire.SWEOracle{Version: row.Version, TestPatch: row.TestPatch, FailToPass: row.FailToPass, PassToPass: row.PassToPass}
		if !row.Valid() || strings.TrimSpace(row.Problem) == "" || len(row.Problem) > 1<<20 || row.PassToPass == nil || !oracle.Valid() || seen[row.InstanceID] || len(cases) >= 10000 {
			return nil, fmt.Errorf("%w: invalid or repeated SWE-bench instance at row %d", api.ErrInvalid, len(cases)+1)
		}
		seen[row.InstanceID] = true
		input, _ := json.Marshal(row.Input)
		expect, _ := json.Marshal(oracle)
		cases = append(cases, eval.Case{ID: row.InstanceID, Revision: 1, Category: "software_repair", Grader: "swebench", Input: input, Expected: expect})
	}
	if err := scan.Err(); err != nil {
		return nil, err
	}
	if len(cases) == 0 {
		return nil, errors.New("empty SWE-bench split")
	}
	return cases, nil
}
