package storage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/eval"
)

func localReport(n int) eval.RunResult {
	created := time.Date(2026, 1, 1, 0, 0, 0, n, time.UTC)
	return eval.RunResult{
		ID: fmt.Sprintf("93503e40-16b6-4e53-9049-%012x", n), Source: "local_runner", Suite: "sample", K: 1, StartedAt: created, FinishedAt: created.Add(time.Millisecond),
		Variants: []eval.VariantResult{{Variant: eval.Variant{Name: "baseline"}, Metrics: eval.AggregateMetrics{Cases: 1, Failed: 1}, Trials: []eval.TrialResult{{
			CaseID: "case-1", Trial: 1, Status: eval.TrialFailed, Grade: &eval.Grade{Evidence: "first attempt"},
			Episode: eval.EpisodeResult{Output: json.RawMessage(`{"answer":"a"}`), Trace: eval.Trajectory{{Type: "finished", At: created, Data: json.RawMessage(`{"n":1}`)}}},
		}}}},
	}
}

func TestStandaloneStores(t *testing.T) {
	stores := map[string]func(*testing.T) Repository{
		"memory": func(*testing.T) Repository { return NewMemory() },
		"file": func(t *testing.T) Repository {
			r, err := NewFile(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			return r
		},
	}
	for name, open := range stores {
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			db := open(t)
			o := api.Scope{TenantID: "one", UserID: "same"}
			other := api.Scope{TenantID: "two", UserID: "same"}
			r := localReport(1)
			// The report is immutable even if the caller reuses the input.
			if err := db.Save(ctx, o, r); err != nil {
				t.Fatal(err)
			}
			r.Variants[0].Trials[0].Grade.Evidence = "changed"
			if err := db.Save(ctx, o, r); !errors.Is(err, api.ErrConflict) {
				t.Fatal(err)
			}
			r = localReport(1)
			if err := db.Save(ctx, o, r); err != nil {
				t.Fatal(err)
			}
			if err := db.Save(ctx, other, r); !errors.Is(err, ErrNotFound) {
				t.Fatal(err)
			}
			if _, err := db.Get(ctx, other, r.ID); !errors.Is(err, ErrNotFound) {
				t.Fatal(err)
			}
			got, err := db.Get(ctx, o, r.ID)
			if err != nil || !reflect.DeepEqual(got, r) {
				t.Fatal(got, err)
			}
			for _, n := range []int{3, 2} {
				if err := db.Save(ctx, o, localReport(n)); err != nil {
					t.Fatal(err)
				}
			}
			foreign := localReport(4)
			if err := db.Save(ctx, other, foreign); err != nil {
				t.Fatal(err)
			}
			if _, err := db.List(ctx, o, foreign.ID, 1); !errors.Is(err, ErrNotFound) {
				t.Fatal(err)
			}
			page, err := db.List(ctx, o, "", 2)
			if err != nil || len(page) != 2 || page[0].ID != localReport(3).ID || page[1].ID != localReport(2).ID {
				t.Fatal(page, err)
			}
			tail, err := db.List(ctx, o, page[1].ID, 2)
			if err != nil || len(tail) != 1 || tail[0].ID != r.ID {
				t.Fatal(tail, err)
			}
			if _, err := db.Get(ctx, o, "../other"); !errors.Is(err, api.ErrInvalid) {
				t.Fatal(err)
			}
			invalid := localReport(5)
			invalid.K = 2
			if err := db.Save(ctx, o, invalid); !errors.Is(err, api.ErrInvalid) {
				t.Fatal(err)
			}
			invalid = localReport(6)
			v := &invalid.Variants[0]
			v.Trials = append(v.Trials, v.Trials[0])
			if err := db.Save(ctx, o, invalid); !errors.Is(err, api.ErrInvalid) {
				t.Fatal(err)
			}
			canceled, cancel := context.WithCancel(ctx)
			cancel()
			if err := db.Save(canceled, o, localReport(7)); !errors.Is(err, context.Canceled) {
				t.Fatal(err)
			}
		})
	}
}

// Independent OS processes publish simultaneously without a process-local lock.
func TestFileConcurrentProcesses(t *testing.T) {
	const dirKey = "LAMP_EVAL_TEST_PUBLICATION_DIR"
	owner := api.Scope{TenantID: "runner", UserID: "process"}
	if dir := os.Getenv(dirKey); dir != "" {
		db, err := NewFile(dir)
		if err != nil {
			t.Fatal(err)
		}
		if err := db.Save(t.Context(), owner, localReport(1)); err != nil {
			t.Fatal(err)
		}
		return
	}
	dir := t.TempDir()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	errs := make(chan error, 3)
	for range 3 {
		go func() {
			cmd := exec.CommandContext(t.Context(), exe, "-test.run=^TestFileConcurrentProcesses$")
			cmd.Env = append(os.Environ(), dirKey+"="+dir)
			out, err := cmd.CombinedOutput()
			if err != nil {
				err = fmt.Errorf("%w: %s", err, out)
			}
			errs <- err
		}()
	}
	for range 3 {
		if err := <-errs; err != nil {
			t.Error(err)
		}
	}
	db, err := NewFile(dir)
	if err != nil {
		t.Fatal(err)
	}
	list, err := db.List(t.Context(), owner, "", 10)
	if err != nil || len(list) != 1 {
		t.Fatalf("published reports %v, %v", list, err)
	}
	report, err := db.Get(t.Context(), owner, list[0].ID)
	if err != nil || !reflect.DeepEqual(report, localReport(1)) {
		t.Fatal(report, err)
	}
	// Detect damage to a persisted report instead of returning partial evidence.
	if err := os.WriteFile(filepath.Join(dir, report.ID, "report.json"), []byte("{}"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Get(t.Context(), owner, report.ID); err == nil {
		t.Fatal("corrupt report accepted")
	}
}
