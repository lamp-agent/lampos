// Package workflow mounts verified browser skills without extending the
// agent's permissions. Storage reconstructs the same candidate at commit.
package workflow

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"slices"
	"strings"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/browserflow"
	wire "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/api/skillbundle"
	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/evolution/crystallizer"
)

// Evidence contains a single committed creator-owned episode. The compiler
// sees only the trusted prompt and the credential-scrubbed action records.
type Evidence struct {
	Request      crystallizer.Request
	BrokenDigest string
}

type Source interface {
	BrowserEvidence(context.Context, wire.Lease, string) (Evidence, error)
}

type Archive interface {
	OpenBundle(context.Context, string) (io.ReadCloser, error)
	PutImmutable(context.Context, string, string, []byte) error
}

type Stage struct {
	Source   Source
	Bundles  Archive
	Compiler crystallizer.BrowserTraceCrystallizer
	Harvest  func(context.Context, wire.Signal) (eval.Case, error)
}

type blueprint struct {
	AgentID string `json:"agent_id"`
	Version int    `json:"version"`
	Tools   struct {
		Allowed []string `json:"allowed_tools"`
		Eager   []string `json:"always_loaded_tools"`
	} `json:"tool_policy"`
	Sandbox string             `json:"sandbox_policy"`
	Mounted []api.MountedSkill `json:"mounted_skills"`
}

func (b blueprint) grants(tool string) bool {
	return slices.Contains(b.Tools.Allowed, tool) || slices.Contains(b.Tools.Eager, tool)
}

func (b blueprint) enabled(p wire.Policy) bool {
	return p.Enabled && slices.Contains(p.AllowedTargets, wire.SkillCrystallization) &&
		b.Sandbox == api.AgentSandboxPersonal &&
		b.grants("load_skills") && b.grants("run_skill_script")
}

func (s Stage) Propose(ctx context.Context, l wire.Lease) ([]wire.Proposal, error) {
	var b blueprint
	if json.Unmarshal(l.Baseline, &b) != nil || b.AgentID != l.Campaign.AgentID || b.Version != l.Campaign.BaselineVersion {
		return nil, api.ErrInvalid
	}
	if !b.enabled(l.Campaign.Policy) {
		return nil, nil
	}
	if s.Harvest == nil || s.Source == nil || s.Bundles == nil {
		return nil, api.ErrInvalid
	}
	cases := make(map[string]bool)
	for _, raw := range l.Cases {
		var c struct {
			ID string `json:"id"`
		}
		if json.Unmarshal(raw, &c) != nil || c.ID == "" {
			return nil, api.ErrInvalid
		}
		cases[c.ID] = true
	}
	var out []wire.Proposal
	used := make(map[string]bool)
	attempts := 0
	// A negative or unresolved episode cannot borrow another run's oracle.
	// Prioritize repairs over fresh optimizations within the campaign budget.
	for _, kind := range []string{wire.CrystallizedSkillDrift, wire.BrowserWorkflowReady} {
		for _, signal := range l.Signals {
			if signal.Kind != kind || used[signal.RunID] {
				continue
			}
			if signal.Owner != l.Owner || signal.AgentID != b.AgentID || signal.AgentVersion != b.Version {
				return nil, api.ErrForbidden
			}
			c, err := s.Harvest(ctx, signal)
			if errors.Is(err, wire.ErrUnresolvedEvidence) {
				continue
			}
			if err != nil {
				return nil, err
			}
			if !cases[c.ID] {
				continue
			}
			e, err := s.Source.BrowserEvidence(ctx, l, signal.ID)
			if errors.Is(err, wire.ErrUnresolvedEvidence) {
				continue
			}
			if err != nil {
				return nil, err
			}
			if e.BrokenDigest != "" {
				if !slices.ContainsFunc(b.Mounted, func(m api.MountedSkill) bool { return m.BundleDigest == e.BrokenDigest }) {
					continue
				}
				previous, err := s.previous(ctx, e.BrokenDigest)
				if err != nil {
					return nil, err
				}
				e.Request.Previous = previous
				e.Request.Name = previous.Name
			}
			if attempts >= l.Campaign.Policy.CandidateCount {
				return out, nil
			}
			attempts++
			result, err := s.Compiler.Compile(ctx, e.Request)
			if errors.Is(err, api.ErrInvalid) || errors.Is(err, api.ErrForbidden) {
				continue
			}
			if err != nil {
				return nil, err
			}
			private := &wire.BrowserProposal{SignalID: signal.ID, CaseID: c.ID, Manifest: result.Workflow, Previous: e.Request.Previous}
			proposal, err := construct(l.Baseline, l.Campaign.Policy, e, private, result.Digest)
			if errors.Is(err, api.ErrForbidden) {
				continue
			}
			if err != nil {
				return nil, err
			}
			if slices.ContainsFunc(out, func(other wire.Proposal) bool { return other.SkillDigests[0] == result.Digest }) {
				continue
			}
			key, err := skillbundle.ObjectKey(result.Digest)
			if err != nil {
				return nil, err
			}
			if err = s.Bundles.PutImmutable(ctx, key, skillbundle.MediaType, result.Data); err != nil {
				return nil, err
			}
			out = append(out, proposal)
			used[signal.RunID] = true
			if len(out) == l.Campaign.Policy.CandidateCount {
				return out, nil
			}
		}
	}
	return out, nil
}

func (s Stage) previous(ctx context.Context, digest string) (*browserflow.Manifest, error) {
	r, err := s.Bundles.OpenBundle(ctx, digest)
	if err != nil {
		return nil, err
	}
	defer r.Close()
	var w browserflow.Manifest
	name, err := skillbundle.ReadManifest(ctx, digest, r, func(path string, _ int64, src io.Reader) error {
		if path != browserflow.ManifestPath {
			_, err := io.Copy(io.Discard, src)
			return err
		}
		data, err := io.ReadAll(src)
		if err != nil {
			return err
		}
		w, err = browserflow.ParseManifest(data)
		return err
	})
	if err != nil {
		return nil, err
	}
	// Rebuilding the entire archive also rejects alternate scripts, extra
	// entries, or a manifest with inconsistent front matter.
	if w.Name != name || crystallizer.ValidateResult(w, digest) != nil {
		return nil, api.ErrForbidden
	}
	return &w, nil
}

func construct(base json.RawMessage, policy wire.Policy, e Evidence, x *wire.BrowserProposal, digest string) (wire.Proposal, error) {
	var b blueprint
	var empty wire.Proposal
	if x == nil || x.CaseID == "" || x.SignalID == "" || json.Unmarshal(base, &b) != nil || !b.enabled(policy) {
		return empty, api.ErrForbidden
	}
	w := x.Manifest
	if crystallizer.ValidateResult(w, digest) != nil || digest == e.BrokenDigest {
		return empty, api.ErrForbidden
	}
	for _, step := range w.Steps {
		action := step.Action
		if action == "fill" {
			action = "type"
		}
		if !b.grants("computer_browser_" + action) {
			return empty, api.ErrForbidden
		}
	}
	index := slices.IndexFunc(b.Mounted, func(m api.MountedSkill) bool { return m.SkillName == w.Name })
	if e.BrokenDigest != "" {
		if index < 0 || b.Mounted[index].BundleDigest != e.BrokenDigest || x.Previous == nil || x.Previous.Name != w.Name || crystallizer.ValidateResult(*x.Previous, e.BrokenDigest) != nil {
			return empty, api.ErrForbidden
		}
		e.Request.Previous = x.Previous
		e.Request.Name = w.Name
		b.Mounted[index].BundleDigest = digest
	} else {
		if x.Previous != nil || index >= 0 || len(b.Mounted) >= 128 {
			return empty, api.ErrForbidden
		}
		b.Mounted = append(b.Mounted, api.MountedSkill{SkillName: w.Name, BundleDigest: digest})
		slices.SortFunc(b.Mounted, func(a, b api.MountedSkill) int { return strings.Compare(a.SkillName, b.SkillName) })
	}
	if err := crystallizer.ValidateSource(e.Request, w); err != nil {
		return empty, api.ErrForbidden
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(base, &obj); err != nil {
		return empty, err
	}
	obj["mounted_skills"], _ = json.Marshal(b.Mounted)
	next, err := json.Marshal(obj)
	if err != nil {
		return empty, err
	}
	meta := map[string]any{"skill_name": w.Name, "target_domains": w.TargetDomains}
	if e.BrokenDigest != "" {
		meta["replaces_digest"] = e.BrokenDigest
	}
	diff, _ := json.Marshal(map[string]any{"browser_workflow": meta})
	return wire.Proposal{Browser: x, Blueprint: next, MutationDiff: diff, SkillDigests: []string{digest}}, nil
}

// Validate rebuilds from the locked baseline and independently reloaded
// evidence, including typed parameters, selectors and the prior digest.
func Validate(base json.RawMessage, p wire.Policy, e Evidence, proposal wire.Proposal) error {
	if len(proposal.SkillDigests) != 1 || proposal.Rejection != "" {
		return api.ErrInvalid
	}
	expected, err := construct(base, p, e, proposal.Browser, proposal.SkillDigests[0])
	if err != nil {
		return err
	}
	if !bytes.Equal(expected.Blueprint, proposal.Blueprint) || !bytes.Equal(expected.MutationDiff, proposal.MutationDiff) {
		return api.ErrForbidden
	}
	return nil
}
