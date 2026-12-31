package evalhost

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/benchmarks/adapters/longmemeval"
	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/eval/graders"
	"github.com/lamp-agent/lampos/providers"
)

func TestLongMemEvalColdEpisode(t *testing.T) {
	driver, err := NewNativeEvalDriver(NativeEvalOptions{})
	if err != nil {
		t.Fatal(err)
	}
	testLongMemEvalCold(t, driver)
}

type notebookRoutingAudit struct {
	role providers.Role
	seen map[providers.Role]int
	t    *testing.T
}

func (a notebookRoutingAudit) check(req providers.ChatRequest) {
	a.t.Helper()
	data, err := json.Marshal(req)
	if err != nil {
		a.t.Fatal(err)
	}
	for _, forbidden := range []string{"grading-only-canary", "has_answer", "answer_hidden_source", "answer_session_ids"} {
		if strings.Contains(string(data), forbidden) {
			a.t.Fatalf("%s received grading metadata %s", a.role, forbidden)
		}
	}
	if a.role == providers.Compactor && strings.Contains(string(data), "What is my latest record for venue?") {
		a.t.Fatal("compactor could see future question during history import")
	}
	a.seen[a.role]++
}
func (a notebookRoutingAudit) Complete(ctx context.Context, r providers.ChatRequest) (providers.ChatResult, error) {
	a.check(r)
	return (datedEvalChat{}).Complete(ctx, r)
}
func (a notebookRoutingAudit) Stream(ctx context.Context, r providers.ChatRequest, emit func(providers.ChatDelta) error) error {
	a.check(r)
	return (datedEvalChat{}).Stream(ctx, r, emit)
}

func TestMountedLongMemEvalModelCannotReadGradingLabels(t *testing.T) {
	seen := map[providers.Role]int{}
	runtime, err := NewNativeEvalDriver(NativeEvalOptions{Chat: func(_ context.Context, role providers.Role) (providers.ChatProvider, error) {
		return notebookRoutingAudit{role, seen, t}, nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	suite := longmemeval.New(runtime, true)
	path := filepath.Join(t.TempDir(), "split.json")
	var history []map[string]any
	history = append(history, map[string]any{"role": "user", "content": "Notes on venue: Amber Theatre", "has_answer": true})
	for range 12 {
		history = append(history, map[string]any{"role": "assistant", "content": "Acknowledged."}, map[string]any{"role": "user", "content": "Workshop notes recorded."})
	}
	row := map[string]any{"question_id": "test-question", "question_type": "knowledge-update", "question_date": "2025/01/12", "question": "What is my latest record for venue?", "answer": "grading-only-canary", "haystack_dates": []string{"2025/01/10"}, "haystack_session_ids": []string{"answer_hidden_source"}, "haystack_sessions": []any{history}, "answer_session_ids": []string{"answer_hidden_source"}}
	raw, err := json.Marshal([]any{row})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	cases, err := suite.Load(t.Context(), path)
	if err != nil || len(cases) != 1 {
		t.Fatal(err)
	}
	result, err := suite.RunEpisode(t.Context(), eval.EpisodeRequest{CaseID: cases[0].ID, Input: cases[0].Input})
	if err != nil || string(result.Output) != `"Amber Theatre"` || seen[providers.Compactor] == 0 || seen[providers.DotChat] < 2 {
		t.Fatal("configured chat/compactor behavior", string(result.Output), seen, err)
	}
}

func TestLongMemEvalPostgresValkey(t *testing.T) {
	testLongMemEvalCold(t, nativeEvalWithDataServices(t))
}

func testLongMemEvalCold(t *testing.T, driver *NativeEvalDriver) {
	t.Helper()
	cases, err := (longmemeval.Loader{}).Load(t.Context(), "")
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range cases {
		t.Run(c.ID, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			req := eval.EpisodeRequest{Input: c.Input}
			res, err := (longmemeval.Driver{Runtime: driver}).RunEpisode(ctx, req)
			if err != nil {
				t.Fatal(err)
			}
			grade, err := (graders.ExactAndSchemaGrader{}).GradeEpisode(ctx, c, res)
			if err != nil || !grade.Passed {
				t.Fatalf("grade=%v err=%v actual=%s", grade, err, res.Output)
			}
			var recall struct {
				Sessions int    `json:"source_sessions"`
				Reads    int    `json:"cold_reads"`
				Covered  uint64 `json:"summary_covered_through"`
				Refilled bool   `json:"cache_refilled"`
			}
			memoryQueries := 0
			for _, obs := range res.Trace {
				if obs.Type == "longmemeval.memory_search" {
					var data map[string]int
					if err := json.Unmarshal(obs.Data, &data); err != nil || len(data) != 1 {
						t.Fatal("search observation must contain only the match count")
					}
					if n, ok := data["matches"]; !ok || n < 0 {
						t.Fatal("missing or invalid match count")
					}
					memoryQueries++
				}
				if obs.Type == "longmemeval.recall" {
					if err := json.Unmarshal(obs.Data, &recall); err != nil {
						t.Fatal(err)
					}
				}
			}
			if recall.Sessions != 3 || recall.Reads != 1 || recall.Covered == 0 || !recall.Refilled || memoryQueries != 1 {
				t.Fatalf("missing measured summary recall or memory lookup %#v, queries %d", recall, memoryQueries)
			}
			if c.Category == "multi-session" {
				req.Input = bytes.ReplaceAll(req.Input, []byte("Cedar Gallery"), []byte("Cobalt Station"))
				res, err = driver.RunLongMemory(ctx, req)
				if err != nil || string(res.Output) != `"Cobalt Station, Juniper Hall"` {
					t.Fatal("answer did not follow changed historical evidence", err, string(res.Output))
				}
			}
		})
	}
}
