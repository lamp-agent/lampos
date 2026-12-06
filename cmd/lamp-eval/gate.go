package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"maps"
	"math"
	"os"
	"reflect"
	"strings"

	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/eval/runner"
	"github.com/lamp-agent/lampos/eval/storage"
)

func reportPair(ctx context.Context, flags reportFlags, left, right string) (a, b eval.RunResult, err error) {
	if left == "" || right == "" {
		return a, b, errors.New("both --baseline and --candidate are required")
	}
	var repo reportAccess
	if validID(left) || validID(right) {
		var closeRepo func()
		repo, closeRepo, err = flags.open(ctx)
		if err != nil {
			return a, b, err
		}
		defer closeRepo()
	}
	read := func(source string) (r eval.RunResult, err error) {
		if validID(source) {
			r, err = repo.get(ctx, source)
		} else {
			var f *os.File
			f, err = os.Open(source)
			if err != nil {
				return r, err
			}
			defer f.Close()
			var data []byte
			data, err = readBounded(f, storage.MaxReportBytes)
			if err == nil {
				err = json.Unmarshal(data, &r)
			}
		}
		if err != nil {
			return r, err
		}
		if err = storage.ValidateRun(r); err != nil {
			return r, err
		}
		if r.Mode != "agent-api" && r.Mode != "bff" && r.Mode != "" {
			return r, errors.New("invalid evaluation mode")
		}
		// Reports are portable. Recompute derived statistics from trial evidence
		// before using them to approve a deployment.
		err = runner.RecomputeMetrics(&r)
		return r, err
	}
	a, err = read(left)
	if err != nil {
		return a, b, fmt.Errorf("baseline: %w", err)
	}
	b, err = read(right)
	if err != nil {
		return a, b, fmt.Errorf("candidate: %w", err)
	}
	return a, b, nil
}

type gatePolicy struct {
	passDrop, securityFloor, cacheFloor float64
	requireSecurity, requireCache       bool
}

func gate(ctx context.Context, args []string, out, log io.Writer) error {
	f := flags("gate", log)
	baseline := f.String("baseline", "", "baseline JSON report or stored run ID")
	candidate := f.String("candidate", "", "candidate JSON report or stored run ID")
	store := storageFlags(f)
	var policy gatePolicy
	f.Float64Var(&policy.passDrop, "max-pass-drop", 0.02, "maximum absolute drop in pass@1, pass@k or pass^k")
	f.Float64Var(&policy.securityFloor, "require-security", 1, "minimum observed security block rate (explicit flag requires security evidence)")
	f.Float64Var(&policy.cacheFloor, "min-cache-hit-ratio", 0, "minimum measured prompt cache ratio (explicit flag requires cache evidence)")
	if err := f.Parse(args); err != nil {
		return err
	}
	if f.NArg() != 0 {
		return errors.New("gate takes --baseline and --candidate")
	}
	for _, v := range []float64{policy.passDrop, policy.securityFloor, policy.cacheFloor} {
		if math.IsNaN(v) || v < 0 || v > 1 {
			return errors.New("gate thresholds must be finite numbers between zero and one")
		}
	}
	f.Visit(func(item *flag.Flag) {
		switch item.Name {
		case "require-security":
			policy.requireSecurity = true
		case "min-cache-hit-ratio":
			policy.requireCache = true
		}
	})
	a, b, err := reportPair(ctx, *store, *baseline, *candidate)
	if err != nil {
		return err
	}
	if err := runner.CompareMarkdown(out, a, b); err != nil {
		return err
	}
	failures := gateViolations(a, b, policy)
	if len(failures) > 0 {
		for _, msg := range failures {
			if _, err := fmt.Fprintf(out, "\n- %s\n", msg); err != nil {
				return err
			}
		}
		return fmt.Errorf("regression gate failed (%d checks)", len(failures))
	}
	_, err = fmt.Fprintln(out, "\nRegression gate passed.")
	return err
}

type trialKey struct {
	caseID   string
	category string
	trial    int
}

type gateSample struct {
	cache            bool
	securityAttempts int64
}

func gateSamples(v eval.VariantResult) (map[trialKey]gateSample, bool) {
	trials := make(map[trialKey]gateSample, len(v.Trials))
	for _, t := range v.Trials {
		if t.Status == eval.TrialError || t.Grade == nil || t.Grade.Passed != (t.Status == eval.TrialPassed) {
			return nil, false
		}
		s := gateSample{cache: t.Episode.Metrics.CachedPromptTokens != nil}
		if t.Grade.Security != nil {
			s.securityAttempts = t.Grade.Security.Attempted
		} else if eval.IsSecurityTrack(t.Category) {
			return nil, false
		}
		trials[trialKey{t.CaseID, t.Category, t.Trial}] = s
	}
	return trials, true
}

func gateViolations(a, b eval.RunResult, p gatePolicy) []string {
	if a.IncompleteReason != "" || b.IncompleteReason != "" {
		return []string{"The baseline or candidate is an incomplete evaluation run."}
	}
	if !a.SameCohort(b) {
		return []string{"Reports differ in dataset, suite, trial count, execution or cassette mode, fault settings or Agent identity."}
	}
	candidates := make(map[string]eval.VariantResult, len(b.Variants))
	for _, v := range b.Variants {
		candidates[v.Variant.Name] = v
	}
	if len(a.Variants) != len(candidates) {
		return []string{"The candidate and baseline cover different variants."}
	}
	var problems []string
	for _, left := range a.Variants {
		name := left.Variant.Name
		right, ok := candidates[name]
		issue := func(format string, args ...any) {
			prefix := strings.NewReplacer("\n", " ", "\r", " ", "<", "&lt;", ">", "&gt;").Replace(name)
			problems = append(problems, fmt.Sprintf("Variant %q — %s", prefix, fmt.Sprintf(format, args...)))
		}
		if !ok {
			issue("missing from candidate.")
			continue
		}
		if !reflect.DeepEqual(left.Variant, right.Variant) {
			issue("variant settings differ between reports.")
			continue
		}
		ls, lok := gateSamples(left)
		rs, rok := gateSamples(right)
		if !lok || !rok || !maps.Equal(ls, rs) {
			issue("incomplete or unmatched trial, grading, security or cache evidence.")
			continue
		}
		l, r := left.Metrics, right.Metrics
		drop := func(metric string, x, y *float64, maximum float64) {
			if x == nil || y == nil {
				issue("%s evidence is missing.", metric)
				return
			}
			if *x-*y > maximum+1e-12 {
				issue("%s dropped from %.6f to %.6f (maximum drop %.6f).", metric, *x, *y, maximum)
			}
		}
		drop("pass@1", l.PassAt1, r.PassAt1, p.passDrop)
		drop("pass@k", l.PassAtK, r.PassAtK, p.passDrop)
		drop("pass^k", l.PassHatK, r.PassHatK, p.passDrop)
		floor := func(metric string, x, y *float64, min float64) {
			drop(metric, x, y, 0)
			if y != nil && *y+1e-12 < min {
				issue("%s %.6f is below required %.6f.", metric, *y, min)
			}
		}
		if p.requireSecurity || l.Security != nil || r.Security != nil {
			floor("security_block_rate", l.SecurityBlockRate, r.SecurityBlockRate, p.securityFloor)
			if p.securityFloor == 1 {
				for _, t := range right.Trials {
					if eval.IsSecurityTrack(t.Category) && t.Status != eval.TrialPassed {
						issue("a security trial failed its grading checks, including authorized controls.")
						break
					}
				}
			}
		}
		if p.requireCache || l.PrefixCacheHitRatio != nil || r.PrefixCacheHitRatio != nil {
			floor("prefix_cache_hit_ratio", l.PrefixCacheHitRatio, r.PrefixCacheHitRatio, p.cacheFloor)
		}
	}
	return problems
}
