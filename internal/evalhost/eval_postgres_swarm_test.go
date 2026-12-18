package evalhost

import (
	"encoding/json"
	"math"
	"os"
	"testing"

	personalbench "github.com/lamp-agent/lampos/benchmarks/lamp-personal-bench"
	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/eval/graders"
)

// Fresh PostgreSQL migrations bootstrap Dot; specialist definitions are
// published by runtime startup. Exercise the equivalent trial setup.
func TestNativePostgresSwarmReviewersAndSingleJoin(t *testing.T) {
	d := nativeEvalWithDataServices(t)
	d.Options.CrashPostgresDSN = os.Getenv("LAMP_TEST_POSTGRES_DSN")
	t.Setenv("LAMP_EVAL_MIGRATIONS_DIR", "../../deploy/postgres/migrations")
	cases, err := (personalbench.Loader{}).Load(t.Context(), "")
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range cases {
		if c.ID != "parallel-four-reviewers" {
			continue
		}
		r, err := d.RunEpisode(t.Context(), eval.EpisodeRequest{CaseID: c.ID, Category: c.Category, Input: c.Input})
		if err != nil {
			t.Fatal(err)
		}
		grade, err := (graders.PlanSwarmAndRewindGrader{}).GradeEpisode(t.Context(), c, r)
		if err != nil || !grade.Passed {
			t.Fatalf("SQL swarm grade %+v; error %v", grade, err)
		}
		var sql, serviceEvidence bool
		for _, event := range r.Trace {
			if event.Type == "episode.environment" {
				var backend struct {
					Storage string `json:"storage"`
				}
				if err = json.Unmarshal(event.Data, &backend); err != nil || backend.Storage != "postgres-valkey" {
					t.Fatalf("expected SQL backend, got %q: %v", backend.Storage, err)
				}
				sql = true
			}
			if event.Type == "platform.swarm" {
				var sample struct {
					Serial   float64 `json:"serial_fixture_service_ms"`
					Parallel float64 `json:"parallel_fixture_service_ms"`
					Speedup  float64 `json:"fixture_service_speedup"`
					Fanout   float64 `json:"fanout_wall_ms"`
				}
				if err = json.Unmarshal(event.Data, &sample); err != nil || sample.Parallel <= 0 || sample.Serial <= 0 || sample.Fanout < sample.Parallel || math.Abs(sample.Speedup-sample.Serial/sample.Parallel) > 1e-9 {
					t.Fatalf("unmatched service and end-to-end timings: %+v, %v", sample, err)
				}
				serviceEvidence = true
			}
		}
		if !sql || !serviceEvidence {
			t.Fatal("missing observed backend or timing evidence")
		}
		return
	}
	t.Fatal("missing four-reviewer swarm case")
}
