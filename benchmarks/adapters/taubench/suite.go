// Package taubench runs multi-turn retail and airline service episodes.
package taubench

import (
	"context"
	"crypto/sha256"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/lamp-agent/lampos/eval"
)

//go:embed testdata/tasks.json
var fixture []byte

type Suite struct{}

type action struct {
	Name      string         `json:"name"`
	Arguments map[string]any `json:"arguments"`
}
type input struct {
	Domain        string            `json:"domain"`
	Instruction   string            `json:"instruction"`
	Script        []string          `json:"script,omitempty"`
	Initial       map[string]record `json:"initial,omitempty"`
	Official      bool              `json:"official,omitempty"`
	StateRevision string            `json:"state_revision,omitempty"`
}
type record struct {
	Owner  string `json:"owner"`
	Status string `json:"status"`
	Reason string `json:"reason,omitempty"`
}
type oracle struct {
	Hash    string   `json:"db_sha256"`
	Outputs []string `json:"outputs,omitempty"`
}
type fixtureRow struct {
	ID string `json:"id"`
	input
	Final   map[string]record `json:"final"`
	Outputs []string          `json:"outputs"`
}

func hashState(v map[string]record) string {
	b, _ := json.Marshal(v)
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:])
}
func (Suite) Load(ctx context.Context, dir string) ([]eval.Case, error) {
	data := fixture
	if dir != "" {
		root, err := os.OpenRoot(dir)
		if err != nil {
			return nil, err
		}
		defer root.Close()
		info, err := root.Lstat("tasks.json")
		if errors.Is(err, os.ErrNotExist) {
			return loadOfficial(ctx, dir)
		}
		if err != nil {
			return nil, err
		}
		if !info.Mode().IsRegular() {
			return nil, errors.New("tau tasks.json must be a regular file")
		}
		f, err := root.Open("tasks.json")
		if err != nil {
			return nil, err
		}
		defer f.Close()
		opened, err := f.Stat()
		if err != nil || !os.SameFile(info, opened) {
			return nil, errors.New("tau tasks.json changed during loading")
		}
		data, err = io.ReadAll(io.LimitReader(f, 32<<20+1))
		if err != nil {
			return nil, err
		}
		if len(data) > 32<<20 {
			return nil, errors.New("tau fixture exceeds 32 MiB")
		}
	}
	var rows []fixtureRow
	if err := json.Unmarshal(data, &rows); err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		return nil, errors.New("empty tau dataset")
	}
	out := make([]eval.Case, 0, len(rows))
	for _, r := range rows {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if r.ID == "" || r.Instruction == "" || r.Official || (r.Domain != "retail" && r.Domain != "airline") || len(r.Initial) == 0 || len(r.Final) == 0 {
			return nil, errors.New("invalid tau task or business records")
		}
		in, err := json.Marshal(r.input)
		if err != nil {
			return nil, err
		}
		expected, _ := json.Marshal(oracle{hashState(r.Final), r.Outputs})
		out = append(out, eval.Case{ID: r.ID, Revision: 1, Category: r.Domain, Grader: "tau_state", Input: in, Expected: expected})
	}
	return out, nil
}

type StateGrader struct{}
type outcome struct {
	Hash      string   `json:"db_sha256"`
	Replies   []string `json:"replies"`
	Completed bool     `json:"completed"`
}

func (StateGrader) GradeEpisode(ctx context.Context, c eval.Case, r eval.EpisodeResult) (eval.Grade, error) {
	if err := ctx.Err(); err != nil {
		return eval.Grade{}, err
	}
	var o oracle
	var got outcome
	if json.Unmarshal(c.Expected, &o) != nil || len(o.Hash) != 64 {
		return eval.Grade{}, errors.New("invalid tau state oracle")
	}
	if json.Unmarshal(r.Output, &got) != nil || len(got.Hash) != 64 {
		return eval.Grade{}, errors.New("missing tau environment receipt")
	}
	checks := map[string]float64{"state": 0, "outputs": 1, "completed": 0}
	if got.Hash == o.Hash {
		checks["state"] = 1
	}
	if got.Completed {
		checks["completed"] = 1
	}
	for _, want := range o.Outputs {
		found := false
		for _, text := range got.Replies {
			if strings.Contains(strings.ReplaceAll(strings.ToLower(text), ",", ""), strings.ToLower(want)) {
				found = true
				break
			}
		}
		if !found {
			checks["outputs"] = 0
			break
		}
	}
	ok := checks["state"] == 1 && checks["outputs"] == 1 && checks["completed"] == 1
	g := eval.Grade{Passed: ok, Criteria: checks, Evidence: fmt.Sprintf("Business state match=%t, required responses match=%t, conversation completed=%t", checks["state"] == 1, checks["outputs"] == 1, got.Completed)}
	if ok {
		g.Score = 1
	}
	return g, nil
}
