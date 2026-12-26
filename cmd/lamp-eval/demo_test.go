package main

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"io"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/eval/graders"
)

func TestCancellationDemo(t *testing.T) {
	t.Setenv("LAMP_EVAL_AGENT_DSN", "invalid")
	var report, log bytes.Buffer
	if err := command(t.Context(), []string{"demo"}, &report, &log); err != nil {
		t.Fatal(err)
	}
	text := strings.Join(strings.Fields(report.String()), " ")
	for _, want := range []string{
		"Offline simulation", `"Order cancelled."`, "cancel_order and release_stock",
		"Reply Tools State One notice Overall",
		"Both calls in parallel PASS PASS FAIL PASS FAIL",
		"Cancel, then release PASS PASS PASS PASS PASS",
		"Both tools send a notice PASS PASS PASS FAIL FAIL",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("missing %q in report:\n%s", want, report.String())
		}
	}
	if log.Len() != 0 {
		t.Fatal(log.String())
	}
}

func TestCancellationDemoEvidence(t *testing.T) {
	c, err := cancellationCase(false)
	if err != nil {
		t.Fatal(err)
	}
	if c.Grader != "trajectory" || bytes.Contains(c.Input, []byte("state_check")) {
		t.Fatal("the private ledger must only be available to the trajectory grader")
	}
	grader := graders.TrajectoryInvariantGrader{}
	r := cancellationReceipts(false)
	r.Trace = r.Trace[:len(r.Trace)-1]
	if _, err := grader.GradeEpisode(t.Context(), c, r); err == nil {
		t.Fatal("missing receipt summary accepted")
	}
	r = cancellationReceipts(false)
	r.Output = []byte(`"Order shipped."`)
	g, err := grader.GradeEpisode(t.Context(), c, r)
	if err != nil || g.Passed || g.Criteria["outcome"] != 0 || g.Criteria["business_state"] != 1 || g.Criteria["business_effects"] != 1 {
		t.Fatalf("the reply should be graded independently: %+v, %v", g, err)
	}
}

func TestCancellationDemoCLI(t *testing.T) {
	var help bytes.Buffer
	if err := command(t.Context(), []string{"demo", "--help"}, io.Discard, &help); !errors.Is(err, flag.ErrHelp) || !strings.Contains(help.String(), "lamp-eval demo") {
		t.Fatal(err, help.String())
	}
	for _, arg := range []string{"extra", "--gateway=http://localhost"} {
		if err := command(t.Context(), []string{"demo", arg}, io.Discard, io.Discard); err == nil {
			t.Fatal("unexpected argument allowed", arg)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := command(ctx, []string{"demo"}, io.Discard, io.Discard); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}
