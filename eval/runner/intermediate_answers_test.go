package runner

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"math"
	"testing"

	"github.com/lamp-agent/lampos/eval"
)

func TestIntermediateAnswersNeverPersist(t *testing.T) {
	const secret = "private-pre-final-reply"
	leak := []byte(secret)
	for _, scenario := range []string{"passed", "failed", "driver", "grader", "cleanup", "bad-output", "bad-trace", "bad-score", "bad-criteria", "interrupt"} {
		t.Run(scenario, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			privateErr := errors.New(secret)
			cleaned, graded := false, false
			driver := driverFunc(func(context.Context, eval.EpisodeRequest) (eval.EpisodeResult, error) {
				r := eval.EpisodeResult{
					Output:              json.RawMessage(`"final"`),
					IntermediateAnswers: []string{secret, "second"},
					Cleanup: func(context.Context) error {
						cleaned = true
						if scenario == "cleanup" {
							return privateErr
						}
						return nil
					},
				}
				serialized, err := json.Marshal(r)
				if err != nil || bytes.Contains(serialized, leak) {
					return r, errors.New("unsafe serialization")
				}
				switch scenario {
				case "driver", "interrupt":
					r.Output, _ = json.Marshal(secret)
					if scenario == "interrupt" {
						cancel()
					}
					return r, privateErr
				case "bad-output":
					r.Output = json.RawMessage("invalid JSON")
				case "bad-trace":
					r.Trace = eval.Trajectory{{Type: "test", Data: json.RawMessage("invalid JSON")}}
				}
				return r, nil
			})
			grader := graderFunc(func(_ context.Context, _ eval.Case, r eval.EpisodeResult) (eval.Grade, error) {
				graded = true
				if len(r.IntermediateAnswers) != 2 || r.IntermediateAnswers[0] != secret || r.IntermediateAnswers[1] != "second" {
					return eval.Grade{}, errors.New("grader lost the intermediate turns")
				}
				switch scenario {
				case "grader":
					return eval.Grade{}, privateErr
				case "bad-score":
					return eval.Grade{Score: math.NaN()}, nil
				case "bad-criteria":
					return eval.Grade{Criteria: map[string]float64{"turn_checks": 2}}, nil
				case "failed":
					return eval.Grade{}, nil
				}
				return eval.Grade{Passed: true, Score: 1}, nil
			})
			cases := loader{{ID: "conversation", Input: json.RawMessage(`{"capture_turns":true,"followups":["two","three"]}`)}}
			report, err := Run(ctx, Options{Suite: "transient", Concurrency: 1}, cases, driver, grader)
			if scenario == "interrupt" {
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("runner failed to interrupt")
				}
			} else if err != nil {
				t.Fatalf("unexpected runner error")
			}
			if len(report.Variants) != 1 || len(report.Variants[0].Trials) != 1 || !cleaned {
				t.Fatal("missing trial or cleanup")
			}
			result := report.Variants[0].Trials[0]
			want := eval.TrialError
			switch scenario {
			case "passed":
				want = eval.TrialPassed
			case "failed":
				want = eval.TrialFailed
			}
			wantGraded := scenario != "driver" && scenario != "interrupt" && scenario != "bad-output" && scenario != "bad-trace"
			if graded != wantGraded || result.Status != want {
				t.Fatalf("graded=%t, status=%s", graded, result.Status)
			}
			data, err := json.Marshal(report)
			if err != nil || result.Episode.IntermediateAnswers != nil || bytes.Contains(data, leak) {
				t.Fatal("runner retained private intermediate evidence")
			}
			if want != eval.TrialError && string(result.Episode.Output) != `"final"` {
				t.Fatal("lost final output")
			}
		})
	}
}
