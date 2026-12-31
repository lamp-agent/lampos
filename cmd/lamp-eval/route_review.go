package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"

	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/eval/runner"
	"github.com/lamp-agent/lampos/providers"
)

type routeProposal struct {
	From providers.ModelTier `json:"from_tier"`
	To   providers.ModelTier `json:"proposed_tier"`
	runner.RouteReview
}

func routeReview(ctx context.Context, args []string, out, log io.Writer) error {
	f := flags("route-review", log)
	left := f.String("baseline", "", "baseline JSON file or local run ID")
	right := f.String("candidate", "", "candidate JSON file or local run ID (defaults to the same report)")
	dir := f.String("store-dir", "var/eval", "existing private report directory for local run IDs")
	from := f.String("from-tier", "", "tier whose role executed both variants (economy, standard, frontier)")
	to := f.String("to-tier", "", "proposed tier for manual review (economy, standard, frontier)")
	policy := f.String("policy", "", "local JSON plan for training and independent holdout review")
	dataset := f.String("dataset-dir", "", "original native JSONL file or directory for --policy")
	var q runner.RouteSelection
	f.StringVar(&q.Baseline, "baseline-variant", "", "baseline matrix variant with explicit model")
	f.StringVar(&q.Candidate, "candidate-variant", "", "candidate matrix variant with explicit model")
	f.StringVar(&q.Workload, "workload", "", "non-security case category to review")
	if err := f.Parse(args); err != nil {
		return err
	}
	p := routeProposal{From: providers.ModelTier(*from), To: providers.ModelTier(*to)}
	if *right == "" {
		*right = *left
	}
	q.Role = string(p.From.Role())
	var experiment, pair bool
	f.Visit(func(item *flag.Flag) {
		switch item.Name {
		case "policy", "dataset-dir":
			experiment = true
		case "candidate-variant", "to-tier":
			pair = true
		}
	})
	common := f.NArg() == 0 && *left != "" && q.Workload != "" && q.Baseline != "" && q.Role != ""
	if experiment {
		if !common || pair || *policy == "" || *dataset == "" {
			return errors.New("route-review --policy requires --dataset-dir, --baseline, --baseline-variant, --workload and --from-tier. Specify candidate variants and tiers in the plan")
		}
		return routeExperiment(ctx, out, *left, *right, *dir, *policy, *dataset, p.From, q)
	}
	if !common || q.Candidate == "" || p.From == p.To || p.To.Role() == "" {
		return errors.New("route-review requires --baseline, both variant names, --workload and two distinct explicit tiers")
	}
	write := func() error {
		if err := json.NewEncoder(out).Encode(p); err != nil {
			return err
		}
		if p.Decision != runner.ReviewForCanary {
			return fmt.Errorf("route review: %s", p.Reason)
		}
		return nil
	}
	p.RouteReview = runner.RouteReview{Decision: runner.InsufficientRoute, Reason: "unreadable_or_invalid_report", Limits: runner.RouteReviewLimits()}
	a, b, err := localRouteReports(ctx, *left, *right, *dir)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return write()
	}
	p.RouteReview = runner.ReviewRoute(a, b, q)
	return write()
}

func localRouteReports(ctx context.Context, left, right, dir string) (eval.RunResult, eval.RunResult, error) {
	// Keep both modes local and read-only. NewFile would create a missing store.
	if validID(left) || validID(right) {
		if info, err := os.Stat(dir); err != nil || !info.IsDir() {
			return eval.RunResult{}, eval.RunResult{}, errors.New("missing local report store")
		}
	}
	return reportPair(ctx, reportFlags{backend: "file", dir: dir}, left, right)
}
