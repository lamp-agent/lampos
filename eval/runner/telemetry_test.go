package runner

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

func TestRunnerOnlyAttachesFinalValidatedScore(t *testing.T) {
	t.Setenv("LAMP_TELEMETRY_EXPORTER", "memory")
	p, err := telemetry.Init(t.Context(), "lamp-eval", telemetry.Config{})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Shutdown(context.Background())
	for _, tt := range []struct {
		name    string
		score   float64
		cleanup error
		valid   bool
	}{
		{"failed grade", 0.4, nil, true},
		{"invalid score", math.NaN(), nil, false},
		{"failed cleanup", 1, errors.New("private-cleanup"), false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var driverSpan, graderSpan trace.SpanContext
			driver := driverFunc(func(ctx context.Context, _ eval.EpisodeRequest) (eval.EpisodeResult, error) {
				driverSpan = trace.SpanContextFromContext(ctx)
				return eval.EpisodeResult{Cleanup: func(context.Context) error { return tt.cleanup }}, nil
			})
			grader := graderFunc(func(ctx context.Context, _ eval.Case, _ eval.EpisodeResult) (eval.Grade, error) {
				graderSpan = trace.SpanContextFromContext(ctx)
				return eval.Grade{Score: tt.score, Evidence: "private-evidence"}, nil
			})
			before := len(p.Recorder.Ended())
			r, err := Run(t.Context(), Options{Suite: "fixture"}, loader{{ID: "private-case", Input: json.RawMessage(`"private-input"`)}}, driver, grader)
			if err != nil {
				t.Fatal(err)
			}
			spans := p.Recorder.Ended()[before:]
			if len(spans) != 1 || spans[0].Name() != "lamp.eval.trial" || !driverSpan.IsValid() || !driverSpan.Equal(graderSpan) || !driverSpan.Equal(spans[0].SpanContext()) {
				t.Fatal("driver and grader lost trial context")
			}
			s := spans[0]
			attrs := attribute.NewSet(s.Attributes()...)
			run, _ := attrs.Value("lamp.run_id")
			caseID, _ := attrs.Value("lamp.eval.case_sha256")
			variant, _ := attrs.Value("lamp.eval.variant_sha256")
			if len(caseID.AsString()) != 64 || len(variant.AsString()) != 64 || caseID.AsString() == variant.AsString() {
				t.Fatal("missing case or variant identity")
			}
			score, ok := attrs.Value("lamp.eval.score")
			if run.AsString() != r.ID || ok != tt.valid || (s.Status().Code == codes.Error) == tt.valid {
				t.Fatal("unexpected trial status or score")
			}
			if tt.valid {
				if score.AsFloat64() != tt.score || len(s.Events()) != 1 || s.Events()[0].Name != "gen_ai.evaluation.result" {
					t.Fatal("missing grader attachment")
				}
			} else if len(s.Events()) != 0 {
				t.Fatal("invalid grade emitted a score event")
			}
			if strings.Contains(fmt.Sprint(s.Attributes(), s.Events(), s.Status()), "private-") {
				t.Fatal("trial revealed private data")
			}
		})
	}
}
