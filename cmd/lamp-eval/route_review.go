package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"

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
	var q runner.RouteSelection
	f.StringVar(&q.Baseline, "baseline-variant", "", "baseline matrix variant with explicit model")
	f.StringVar(&q.Candidate, "candidate-variant", "", "candidate matrix variant with explicit model")
	f.StringVar(&q.Workload, "workload", "", "non-security case category to review")
	if err := f.Parse(args); err != nil {
		return err
	}
	p := routeProposal{From: providers.ModelTier(*from), To: providers.ModelTier(*to)}
	if f.NArg() != 0 || *left == "" || q.Workload == "" || q.Baseline == "" || q.Candidate == "" || p.From == p.To || p.From.Role() == "" || p.To.Role() == "" {
		return errors.New("route-review requires --baseline, both variant names, --workload and two distinct explicit tiers")
	}
	if *right == "" {
		*right = *left
	}
	q.Role = string(p.From.Role())
	write := func() error {
		if err := json.NewEncoder(out).Encode(p); err != nil {
			return err
		}
		if p.Decision != runner.ReviewForCanary {
			return fmt.Errorf("route review: %s", p.Reason)
		}
		return nil
	}
	// Keep this command local and read-only. NewFile, which is also used by
	// the writer, would create a report directory on a miss.
	p.RouteReview = runner.RouteReview{Decision: runner.InsufficientRoute, Reason: "unreadable_or_invalid_report", Limits: runner.RouteReviewLimits()}
	if validID(*left) || validID(*right) {
		if info, err := os.Stat(*dir); err != nil || !info.IsDir() {
			return write()
		}
	}
	a, b, err := reportPair(ctx, reportFlags{backend: "file", dir: *dir}, *left, *right)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return write()
	}
	p.RouteReview = runner.ReviewRoute(a, b, q)
	return write()
}
