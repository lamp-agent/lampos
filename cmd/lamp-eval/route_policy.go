package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"

	personalbench "github.com/lamp-agent/lampos/benchmarks/lamp-personal-bench"
	"github.com/lamp-agent/lampos/eval/runner"
	"github.com/lamp-agent/lampos/providers"
)

func routeExperiment(ctx context.Context, out io.Writer, left, right, dir, path, dataset string, from providers.ModelTier, q runner.RouteSelection) error {
	result := struct {
		From providers.ModelTier `json:"from_tier"`
		runner.RouteExperiment
	}{From: from}
	result.Decision, result.Reason = runner.InsufficientRoute, "unreadable_or_invalid_plan"
	write := func() error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := json.NewEncoder(out).Encode(result); err != nil {
			return err
		}
		if result.Decision != runner.ReviewForCanary {
			return fmt.Errorf("route experiment: %s", result.Reason)
		}
		return nil
	}
	plan, err := readRoutePlan(path, from)
	if err != nil {
		return write()
	}
	a, b, err := localRouteReports(ctx, left, right, dir)
	if err != nil {
		result.Reason = "unreadable_or_invalid_report"
		return write()
	}
	cases, err := (personalbench.Loader{}).Load(ctx, dataset)
	if err != nil {
		result.Reason = "unreadable_or_invalid_dataset"
		return write()
	}
	result.RouteExperiment = runner.ReviewRoutePolicy(a, b, cases, q, plan)
	return write()
}

func readRoutePlan(path string, from providers.ModelTier) (runner.RoutePlan, error) {
	var p runner.RoutePlan
	f, err := os.Open(path)
	if err != nil {
		return p, err
	}
	defer f.Close()
	data, err := readBounded(f, 1<<20)
	if err != nil {
		return p, err
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if !json.Valid(data) || dec.Decode(&p) != nil {
		return p, errors.New("invalid route plan")
	}
	// An omitted quote cannot turn an unknown price into a free service.
	var fields struct {
		Prices map[string]struct {
			Input  *float64 `json:"input_usd_per_million"`
			Output *float64 `json:"output_usd_per_million"`
		} `json:"prices"`
	}
	if err := json.Unmarshal(data, &fields); err != nil {
		return p, err
	}
	for _, quote := range fields.Prices {
		if quote.Input == nil || quote.Output == nil {
			return p, errors.New("missing input or output price")
		}
	}
	// An explicit destination names a proposal. The trace must still prove
	// that the same source role actually executed every measured override.
	seen := map[providers.ModelTier]bool{from: true}
	for _, c := range p.Candidates {
		tier := providers.ModelTier(c.ToTier)
		if tier.Role() == "" || seen[tier] {
			return p, errors.New("expected a distinct proposed tier per candidate")
		}
		seen[tier] = true
	}
	return p, nil
}
