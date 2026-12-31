package runner

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"slices"
	"strings"

	"github.com/lamp-agent/lampos/eval"
)

type routeSplit struct {
	held                   map[string]bool
	trainHash, holdoutHash string
	storage                string
}

// Split on inputs, independently of scores, trial order and variant names.
// The native benchmark schema requires a prompt. Reject aliases even if a
// duplicate gets a new ID, a different oracle or a different category.
func splitRoutes(a, b eval.RunResult, cases []eval.Case, q RouteSelection, plan RoutePlan) (routeSplit, string) {
	var split routeSplit
	hash, err := DatasetHash(cases)
	if err != nil || hash != a.DatasetSHA256 || !a.SameCohort(b) || a.AgentTarget != b.AgentTarget {
		return split, "dataset_or_cohort_mismatch"
	}
	measured := plan.EvidenceKind == "local_model"
	if measured && (a.Suite != "lamp-personal-bench" || a.AgentID == "" || a.AgentVersion < 1) {
		return split, "unverified_local_model_report"
	}
	categories := map[string]string{}
	byTrack := map[string][]eval.Case{}
	keys := map[string][32]byte{}
	seen := map[[32]byte]bool{}
	for _, c := range cases {
		var input struct{ Prompt string }
		if json.Unmarshal(c.Input, &input) != nil || c.ID == "" || c.Category == "" || categories[c.ID] != "" {
			return split, "invalid_case_identity"
		}
		prompt := strings.Join(strings.Fields(strings.ToLower(input.Prompt)), " ")
		key := sha256.Sum256([]byte(prompt))
		if prompt == "" || seen[key] {
			return split, "missing_or_repeated_prompt"
		}
		seen[key], keys[c.ID], categories[c.ID] = true, key, c.Category
		track := c.Category
		if eval.IsSecurityTrack(track) {
			// Permission probes form one stratum across all security tracks.
			track = eval.IFCTrack
		}
		byTrack[track] = append(byTrack[track], c)
	}
	limits := RouteReviewLimits()
	if a.K < limits.MinK || a.K > MaxTrials || len(byTrack[q.Workload]) < 2*limits.MinCases {
		return split, "too_few_independent_cases"
	}
	if len(byTrack[eval.IFCTrack]) < 2*limits.MinSecurityCases {
		return split, "too_few_independent_permission_controls"
	}
	if reason := split.checkTrials(a, b, categories, q, plan); reason != "" {
		return split, reason
	}
	split.held = make(map[string]bool, len(cases))
	var train, held []eval.Case
	for _, track := range byTrack {
		slices.SortFunc(track, func(a, b eval.Case) int {
			x, y := keys[a.ID], keys[b.ID]
			return bytes.Compare(x[:], y[:])
		})
		for i, c := range track {
			if i%2 == 0 {
				train = append(train, c)
			} else {
				split.held[c.ID] = true
				held = append(held, c)
			}
		}
	}
	// DatasetHash canonicalizes case order and was checked on the complete set.
	split.trainHash, _ = DatasetHash(train)
	split.holdoutHash, _ = DatasetHash(held)
	return split, ""
}

// The report importer validates all K ordinals. Check coverage against the
// actual frozen dataset too, so dropping an entire case cannot improve a score.
func (split *routeSplit) checkTrials(a, b eval.RunResult, categories map[string]string, q RouteSelection, plan RoutePlan) string {
	models, sessions, runs := map[string]bool{}, map[string]bool{}, map[string]bool{}
	arms := []*eval.VariantResult{routeVariant(a, q.Baseline)}
	for _, option := range plan.Candidates {
		arms = append(arms, routeVariant(b, option.Variant))
	}
	for _, v := range arms {
		if v == nil || models[v.Variant.Model] {
			return "require_distinct_measured_models"
		}
		if _, ok := plan.Prices[v.Variant.Model]; !ok {
			return "model_missing_from_price_table"
		}
		models[v.Variant.Model] = true
		if len(v.Trials) != len(categories)*a.K {
			return "dataset_trial_coverage_mismatch"
		}
		for _, t := range v.Trials {
			if category, ok := categories[t.CaseID]; !ok || category != t.Category {
				return "dataset_trial_coverage_mismatch"
			}
			sid, rid := t.Episode.SessionID, t.Episode.RunID
			// A permission control can finish before inference. Its session and
			// environment still come from the same driver as the workload.
			if plan.EvidenceKind == "local_model" {
				if strings.TrimSpace(sid) == "" {
					return "missing_trial_session"
				}
				storage := configuredTrialStorage(t.Episode, v.Variant)
				if storage == "" || split.storage != "" && storage != split.storage {
					return "unverified_or_mixed_trial_environment"
				}
				split.storage = storage
			}
			if sid != "" {
				if sessions[sid] {
					return "reused_trial_session"
				}
				sessions[sid] = true
			}
			if rid != "" {
				if runs[rid] {
					return "reused_trial_run"
				}
				runs[rid] = true
			}
		}
	}
	return ""
}

// The native driver records the configured provider or deterministic fixture
// before inference. A variant's model name alone cannot establish provenance.
func configuredTrialStorage(ep eval.EpisodeResult, v eval.Variant) string {
	var env struct {
		eval.AgentTarget
		Storage, Chat, Variant, Model string
		Disabled                      []string `json:"disabled_middleware"`
	}
	for _, event := range ep.Trace {
		if event.Type != "episode.environment" {
			continue
		}
		if env.Storage != "" || json.Unmarshal(event.Data, &env) != nil || env.Chat != "configured-provider" ||
			env.Storage != "hermetic" && env.Storage != "postgres-valkey" || env.AgentTarget != ep.AgentTarget ||
			env.Variant != v.Name || env.Model != v.Model || !slices.Equal(env.Disabled, v.DisabledMiddleware) {
			return ""
		}
	}
	return env.Storage
}
