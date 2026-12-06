package lifecycle

import (
	"context"
	"errors"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"
)

var ErrPreflight = errors.New("dependency preflight failed")

// ErrNotConfigured marks an optional dependency the deployment has disabled.
var ErrNotConfigured = errors.New("dependency not configured")

// PreflightCheck runs an owner-supplied read-only probe after its prerequisites.
// Report names and modes are operator-visible labels, never endpoints or errors.
type PreflightCheck struct {
	Name      string
	Mode      string
	DependsOn []string
	Probe     func(context.Context) error
}

type CheckResult struct {
	Name   string `json:"name"`
	Mode   string `json:"mode"`
	Status string `json:"status"`
	Code   string `json:"code,omitempty"`
}

var checkLabel = regexp.MustCompile(`^[a-z][a-z0-9.-]{0,95}$`)

// RunPreflight validates the complete DAG before executing any probe. A failed
// prerequisite blocks only its dependants. All started probes have returned
// before this function returns and the report is always in stable name order.
func RunPreflight(ctx context.Context, checks []PreflightCheck, perCheck time.Duration) ([]CheckResult, error) {
	if perCheck <= 0 || len(checks) == 0 || len(checks) > 256 {
		return nil, errors.New("invalid preflight plan")
	}
	ordered := slices.Clone(checks)
	slices.SortFunc(ordered, func(a, b PreflightCheck) int { return strings.Compare(a.Name, b.Name) })
	index := make(map[string]int, len(ordered))
	report := make([]CheckResult, len(ordered))
	for i, c := range ordered {
		if _, dup := index[c.Name]; dup || !checkLabel.MatchString(c.Name) || !checkLabel.MatchString(c.Mode) || c.Probe == nil {
			return nil, errors.New("invalid preflight check")
		}
		index[c.Name] = i
		report[i] = CheckResult{Name: c.Name, Mode: c.Mode}
	}
	remaining := make([]int, len(ordered))
	next := make([][]int, len(ordered))
	var ready []int
	for i, c := range ordered {
		remaining[i] = len(c.DependsOn)
		if remaining[i] == 0 {
			ready = append(ready, i)
		}
		for _, dep := range c.DependsOn {
			j, ok := index[dep]
			if !ok {
				return nil, errors.New("unknown preflight prerequisite")
			}
			next[j] = append(next[j], i)
		}
	}
	var levels [][]int
	visited := 0
	for len(ready) > 0 {
		current := ready
		ready = nil
		levels = append(levels, current)
		visited += len(current)
		for _, i := range current {
			for _, j := range next[i] {
				remaining[j]--
				if remaining[j] == 0 {
					ready = append(ready, j)
				}
			}
		}
	}
	if visited != len(ordered) {
		return nil, errors.New("cyclic preflight dependency")
	}
	result := func(i int) string {
		c := ordered[i]
		for _, dep := range c.DependsOn {
			if report[index[dep]].Status != "ok" {
				return "blocked"
			}
		}
		child, stop := context.WithTimeout(ctx, perCheck)
		defer stop()
		err := child.Err()
		if err == nil {
			err = c.Probe(child)
		}
		if child.Err() != nil {
			err = child.Err()
		}
		if errors.Is(err, ErrNotConfigured) {
			return "skipped"
		}
		if err != nil {
			switch {
			case errors.Is(err, context.DeadlineExceeded):
				report[i].Code = "timeout"
			case errors.Is(err, context.Canceled):
				report[i].Code = "canceled"
			case errors.Is(err, ErrSchemaMismatch):
				report[i].Code = "schema_mismatch"
			case errors.Is(err, ErrSchemaUnavailable):
				report[i].Code = "schema_unavailable"
			default:
				report[i].Code = "probe_failed"
			}
			return "failed"
		}
		return "ok"
	}
	for _, level := range levels {
		var wg sync.WaitGroup
		workers := make(chan struct{}, 4)
		for _, i := range level {
			workers <- struct{}{}
			wg.Add(1)
			go func() {
				defer wg.Done()
				defer func() { <-workers }()
				report[i].Status = result(i)
			}()
		}
		wg.Wait()
	}
	for _, r := range report {
		if r.Status != "ok" && r.Status != "skipped" {
			return report, ErrPreflight
		}
	}
	return report, nil
}
