package mutator

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"slices"
	"strings"

	"github.com/lamp-agent/lampos/api"
	evo "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/api/skillbundle"
	"github.com/lamp-agent/lampos/harness/skills/bundler"
	"github.com/lamp-agent/lampos/providers"
)

func reject(reason string) (evo.Proposal, error) { return evo.Proposal{Rejection: reason}, nil }

// Use the baseline JSON as a template. Untouched fields include any future
// security controls unknown to this mutator and every nested tool binding.
func (s Service) materialize(ctx context.Context, q evo.SynthesisRequest, b blueprint, raw json.RawMessage) (evo.Proposal, error) {
	return assembleProposal(ctx, q, b, raw, s.verifyAndPublish)
}

func (s Service) verifyAndPublish(ctx context.Context, spec skillSpec, archive bundler.Bundle) (string, error) {
	if spec.Script != "" {
		if s.VerifySkill == nil {
			return "skill_verifier_unavailable", nil
		}
		source := bundler.CanonicalFile(programmableScriptPath, spec.Script)
		if err := s.VerifySkill(ctx, source, spec.TestCases); err != nil {
			if ctx.Err() != nil {
				return "", ctx.Err()
			}
			return "skill_verification_failed", nil
		}
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if s.Bundles == nil {
		return "", fmt.Errorf("%w: evolution skill CAS unavailable", api.ErrInvalid)
	}
	key, _ := skillbundle.ObjectKey(archive.Digest)
	if err := s.Bundles.PutImmutable(ctx, key, skillbundle.MediaType, archive.Data); err != nil {
		return "", fmt.Errorf("publish crystallized skill: %w", err)
	}
	return "", nil
}

func assembleProposal(ctx context.Context, q evo.SynthesisRequest, b blueprint, raw json.RawMessage, publish func(context.Context, skillSpec, bundler.Bundle) (string, error)) (evo.Proposal, error) {
	var change patch
	if strictJSON(raw, &change) != nil {
		return reject("mutation_outside_allowlist")
	}
	prompt := strings.TrimSpace(change.Prompt)
	hasPrompt := prompt != "" || change.Guidance != nil
	if !hasPrompt && len(change.Tools) == 0 && change.Steps == nil && change.Recent == nil && change.Skill == nil {
		return reject("empty_mutation")
	}
	grants := q.Policy.AllowedTargets
	if (hasPrompt || len(change.Tools) > 0) && !slices.Contains(grants, evo.Prompt) || (change.Steps != nil || change.Recent != nil) && !slices.Contains(grants, evo.HarnessTuning) || change.Skill != nil && !slices.Contains(grants, evo.SkillCrystallization) {
		return reject("mutation_target_not_allowed")
	}
	var next map[string]json.RawMessage
	if err := json.Unmarshal(q.Baseline, &next); err != nil {
		return evo.Proposal{}, err
	}
	prefixBytes := len(b.SystemPrompt)
	growth := 0
	promptTokens := providers.EstimateTextTokens(b.SystemPrompt)
	prefixTokens := promptTokens
	tokenGrowth := 0
	if hasPrompt {
		value, reason := applyGuidance(b.SystemPrompt, prompt, change.Guidance)
		if reason != "" {
			return reject(reason)
		}
		// Compression cannot subsidize a larger tool prefix.
		growth = max(0, len(value)-len(b.SystemPrompt))
		next["system_prompt"], _ = json.Marshal(value)
		tokenGrowth = max(0, providers.EstimateTextTokens(value)-promptTokens)
		if exceedsBudget(tokenGrowth, promptTokens, q.Policy.MaxPromptGrowthPct) || exceedsBudget(growth, len(b.SystemPrompt), q.Policy.MaxPromptGrowthPct) {
			return reject("prompt_growth_exceeded")
		}
	}
	for _, r := range b.RemoteTools {
		prefixBytes += len(r.Description)
		prefixTokens += providers.EstimateTextTokens(r.Description)
	}
	if len(change.Tools) > 0 {
		var tools []map[string]json.RawMessage
		if err := json.Unmarshal(next["remote_tools"], &tools); err != nil {
			return reject("remote_tool_not_allowed")
		}
		applied := 0
		for i, t := range b.RemoteTools {
			v, ok := change.Tools[t.Name]
			if !ok {
				continue
			}
			if !b.grants(t.Name) || !textOK(v, 2048) {
				return reject("remote_tool_not_allowed")
			}
			v = strings.TrimSpace(v)
			newDescription := t.Description + "\n" + v
			if len(newDescription) > 4096 {
				return reject("tool_description_too_long")
			}
			tools[i]["description"], _ = json.Marshal(newDescription)
			applied++
			growth += 1 + len(v)
			tokenGrowth += providers.EstimateTextTokens(newDescription) - providers.EstimateTextTokens(t.Description)
		}
		if applied != len(change.Tools) {
			return reject("remote_tool_not_allowed")
		}
		next["remote_tools"], _ = json.Marshal(tools)
	}
	if exceedsBudget(growth, prefixBytes, q.Policy.MaxPromptGrowthPct) || exceedsBudget(tokenGrowth, prefixTokens, q.Policy.MaxPromptGrowthPct) {
		return reject("prompt_growth_exceeded")
	}
	if change.Steps != nil || change.Recent != nil {
		var defaults map[string]json.RawMessage
		if json.Unmarshal(next["harness_defaults"], &defaults) != nil || defaults == nil {
			return reject("missing_harness_limits")
		}
		for _, limit := range []struct {
			name  string
			old   int
			value *int
		}{
			{"max_steps", b.Defaults.Steps, change.Steps}, {"max_recent_turns", b.Defaults.Recent, change.Recent},
		} {
			if limit.value != nil {
				if *limit.value < 1 || *limit.value >= limit.old {
					return reject("harness_limit_not_narrowed")
				}
				defaults[limit.name], _ = json.Marshal(*limit.value)
			}
		}
		next["harness_defaults"], _ = json.Marshal(defaults)
	}
	var out evo.Proposal
	if change.Skill != nil {
		index := slices.IndexFunc(b.Mounted, func(m api.MountedSkill) bool { return m.SkillName == change.Skill.Name })
		if !b.grants("load_skills") || (index < 0 && len(b.Mounted) >= 128) {
			return reject("skill_grant_unavailable")
		}
		archive, reason, err := buildSkill(ctx, b, *change.Skill)
		if err != nil {
			return out, err
		}
		if reason != "" {
			return reject(reason)
		}
		if index >= 0 && b.Mounted[index].BundleDigest == archive.Digest {
			return reject("unchanged_skill")
		}
		if publish != nil {
			reason, err := publish(ctx, *change.Skill, archive)
			if reason != "" || err != nil {
				return evo.Proposal{Rejection: reason}, err
			}
		}
		mounts := slices.Clone(b.Mounted)
		if index >= 0 {
			mounts[index].BundleDigest = archive.Digest
		} else {
			mounts = append(mounts, api.MountedSkill{SkillName: change.Skill.Name, BundleDigest: archive.Digest})
		}
		next["mounted_skills"], _ = json.Marshal(mounts)
		out.SkillDigests = []string{archive.Digest}
	}
	out.MutationDiff, _ = json.Marshal(change)
	out.Blueprint, _ = json.Marshal(next)
	return out, nil
}

func exceedsBudget(added, baseline int, maxPct float64) bool {
	return float64(added)*100 > float64(baseline)*maxPct
}

// ValidateProposal is the second check at the persistence boundary. Rebuild
// from the authorized baseline and inspect the complete candidate, including
// nested security fields that the offline architect never sees.
func ValidateProposal(baseline json.RawMessage, policy evo.Policy, p evo.Proposal) error {
	normalized, err := policy.Normalized()
	if err != nil || !normalized.Enabled || p.Rejection != "" {
		return api.ErrForbidden
	}
	var b blueprint
	if json.Unmarshal(baseline, &b) != nil || b.AgentID == "" || b.Version < 1 || len(p.Blueprint) > 2<<20 || len(p.MutationDiff) > 64<<10 {
		return api.ErrInvalid
	}
	// Rebuild the exact digest and check the blueprint without re-executing
	// scripts or writing objects inside the fenced persistence transaction.
	check, err := assembleProposal(context.Background(), evo.SynthesisRequest{Baseline: baseline, Policy: normalized}, b, p.MutationDiff, nil)
	if err != nil || check.Rejection != "" || !slices.Equal(check.SkillDigests, p.SkillDigests) {
		return api.ErrUnauthorizedForAgent
	}
	decode := func(raw json.RawMessage) (any, error) {
		if !json.Valid(raw) {
			return nil, api.ErrInvalid
		}
		d := json.NewDecoder(bytes.NewReader(raw))
		d.UseNumber()
		var value any
		err := d.Decode(&value)
		return value, err
	}
	want, err := decode(check.Blueprint)
	if err != nil {
		return err
	}
	got, err := decode(p.Blueprint)
	if err != nil {
		return err
	}
	if !reflect.DeepEqual(want, got) {
		return api.ErrUnauthorizedForAgent
	}
	return nil
}
