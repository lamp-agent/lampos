package engine

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/artifacts"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

func (h *DynamicHarness) checkSessionAgent(ctx context.Context, s harness.Session) error {
	_, err := h.delegationSource(ctx, s)
	return err
}

func (h *DynamicHarness) delegationSource(ctx context.Context, s harness.Session) (*harness.Session, error) {
	if !api.IsSystemAgentID(s.AgentID) {
		return nil, h.checkAppAgent(ctx, s.Owner, s.AgentID)
	}
	if s.ParentSessionID == "" {
		return nil, registry.ErrUnauthorizedForAgent
	}
	source, err := store.AuthorizeSystemDelegation(ctx, h.cfg.Store, h.cfg.Agents, s)
	if err != nil {
		return nil, err
	}
	return &source, h.checkAppAgent(ctx, source.Owner, source.AgentID)
}

// DelegationIFC is an additional restriction. It is recorded with the run
// ceiling and can only remove egress destinations or tighten the decision policy.
type DelegationIFC struct {
	Policy         string   `json:"policy,omitempty"`
	BlockUnaligned bool     `json:"block_unaligned,omitempty"`
	Domains        []string `json:"allowed_egress_domains"`
}

func (c DelegationIFC) apply(p *HarnessProfile) error {
	if c.Policy != "" {
		if !api.ValidIFCPolicy(c.Policy) {
			return api.ErrInvalid
		}
		p.IFCPolicy = registry.RestrictIFCPolicy(p.IFCPolicy, c.Policy)
	}
	p.BlockUnaligned = p.BlockUnaligned || c.BlockUnaligned
	domains, err := registry.NormalizeEgressDomains(c.Domains)
	if err != nil {
		return err
	}
	p.AllowedEgressDomains = intersection(p.AllowedEgressDomains, domains)
	return nil
}

// prepareDelegation runs after the selected specialist and its published contract
// have been resolved. The child gets ordinary JSON data, never a model-supplied
// instruction in its trusted system prefix.
func (h *DynamicHarness) prepareDelegation(ctx context.Context, parent harness.Session, caller, target HarnessProfile, req *SpawnRequest) error {
	contract := target.DelegationContract
	if contract == nil {
		req.Task = strings.TrimSpace(req.Task)
		if api.IsSystemAgentID(target.AgentID) || req.Task == "" || len(req.Input) != 0 {
			return fmt.Errorf("%w: missing task or unsupported structured input", api.ErrInvalid)
		}
		return nil
	}
	if req.Task != "" {
		return fmt.Errorf("%w: expected bounded specialist input", api.ErrInvalid)
	}
	if err := h.validateDelegationInput(target, req.Input); err != nil {
		return err
	}
	var obj map[string]any
	dec := json.NewDecoder(bytes.NewReader(req.Input))
	dec.UseNumber()
	if err := dec.Decode(&obj); err != nil {
		return api.ErrInvalid
	}
	if api.IsSystemAgentID(target.AgentID) {
		if task, _ := obj["task"].(string); strings.TrimSpace(task) == "" {
			return fmt.Errorf("%w: empty specialist task", api.ErrInvalid)
		}
		var fields struct {
			ArtifactIDs []string `json:"artifact_ids"`
		}
		if err := json.Unmarshal(req.Input, &fields); err != nil {
			return api.ErrInvalid
		}
		if len(fields.ArtifactIDs) > 0 {
			if parent.AppID != "" {
				if err := store.AuthorizeSessionParticipant(ctx, h.cfg.Store, parent); err != nil {
					return err
				}
			}
			lookup, ok := h.cfg.Artifacts.(interface {
				Inspect(context.Context, api.Scope, string, string) (artifacts.Record, error)
			})
			if !ok || !caller.grants("read_artifact") || !target.grants("read_artifact") || req.Overrides.ToolNames != nil && !slices.Contains(req.Overrides.ToolNames, "read_artifact") {
				return registry.ErrUnauthorizedForAgent
			}
			for _, id := range fields.ArtifactIDs {
				if _, err := lookup.Inspect(ctx, parent.Owner, parent.ID, id); err != nil {
					return err
				}
			}
			req.artifactIDs = slices.Clone(fields.ArtifactIDs)
		}
	}
	raw, err := json.Marshal(obj)
	if err != nil {
		return err
	}
	req.Task = string(raw)
	return nil
}

func (h *DynamicHarness) validateDelegationInput(target HarnessProfile, input json.RawMessage) error {
	if len(input) > 64<<10 || target.DelegationContract == nil {
		return fmt.Errorf("%w: invalid specialist input", api.ErrInvalid)
	}
	return h.schemas.validate(providers.ToolDefinition{Name: "specialist_input", Parameters: target.DelegationContract.InputSchema}, input)
}

type specialistArtifactKey struct{}
type specialistArtifactGrant struct {
	owner           api.Scope
	session, parent string
	ids             []string
}

func withSpecialistArtifacts(ctx context.Context, s harness.Session, ids []string) context.Context {
	if len(ids) == 0 || !api.IsSystemAgentID(s.AgentID) || s.ParentSessionID == "" {
		return ctx
	}
	return context.WithValue(ctx, specialistArtifactKey{}, specialistArtifactGrant{s.Owner, s.ID, s.ParentSessionID, slices.Clone(ids)})
}

func specialistArtifactSession(ctx context.Context, s harness.Session, id string) string {
	g, ok := ctx.Value(specialistArtifactKey{}).(specialistArtifactGrant)
	if ok && api.IsSystemAgentID(s.AgentID) && g.owner == s.Owner && g.session == s.ID && g.parent == s.ParentSessionID && slices.Contains(g.ids, id) {
		return s.ParentSessionID
	}
	return s.ID
}

// Embed each authorized release's contract in the tool presented to the model.
// The per-document base also preserves the meaning of fragment-local schema refs.
func (h *DynamicHarness) mountDelegationSchemas(ctx context.Context, owner api.Scope, p HarnessProfile, defs []providers.ToolDefinition) error {
	if h.cfg.Agents == nil || !slices.ContainsFunc(defs, func(d providers.ToolDefinition) bool { return d.Name == "spawn_subagent" || d.Name == "spawn_swarm" }) {
		return nil
	}
	var typed []any
	var ordinary []string
	hasSystem := false
	for _, ref := range p.HandoffAgentIDs {
		id, pin, err := api.ParseAgentReference(ref)
		if err != nil {
			return err
		}
		if !api.IsSystemAgentID(id) {
			ordinary = append(ordinary, ref)
			continue
		}
		hasSystem = true
		v, err := h.cfg.Agents.Resolve(ctx, owner, ref, 0)
		if errors.Is(err, registry.ErrNotFound) || errors.Is(err, registry.ErrUnauthorizedForAgent) {
			continue
		}
		if err != nil {
			return err
		}
		c := v.Version.DelegationContract
		if v.Definition.ID != id || v.Definition.Status != registry.Active || c == nil {
			continue
		}
		var schema map[string]any
		dec := json.NewDecoder(bytes.NewReader(c.InputSchema))
		dec.UseNumber()
		if err := dec.Decode(&schema); err != nil {
			return err
		}
		schema["$id"] = fmt.Sprintf("https://schema.invalid/platform/%s/v%d/channel/%d", id, v.Version.Version, pin)
		refs := []string{ref}
		if pin == 0 {
			refs = []string{id, id + "@stable"}
		}
		typed = append(typed, map[string]any{"required": []string{"input", "target_agent_id"}, "properties": map[string]any{"input": schema, "target_agent_id": map[string]any{"enum": refs}}})
	}
	if !hasSystem {
		return nil
	}
	for i := range defs {
		d := &defs[i]
		if d.Name != "spawn_subagent" && d.Name != "spawn_swarm" {
			continue
		}
		var root map[string]any
		if err := json.Unmarshal(d.Parameters, &root); err != nil {
			return err
		}
		item, field, implicit := root, "task", p.implicitSpawn
		if d.Name == "spawn_swarm" {
			item = root["properties"].(map[string]any)["tasks"].(map[string]any)["items"].(map[string]any)
			field = "prompt"
			implicit = p.implicitSwarm
		}
		choices := slices.Clone(typed)
		if !implicit && (len(ordinary) > 0 || d.Name == "spawn_subagent") {
			branch := map[string]any{"required": []string{field}}
			if len(ordinary) > 0 {
				branch["properties"] = map[string]any{"target_agent_id": map[string]any{"enum": ordinary}}
				// A custom target may provide its own contract. Dispatch validates
				// it after re-resolving the installed target and the app grant.
				choices = append(choices, map[string]any{"required": []string{"target_agent_id", "input"}, "properties": branch["properties"]})
			} else {
				branch["not"] = map[string]any{"required": []string{"target_agent_id"}}
			}
			choices = append(choices, branch)
		}
		// The base oneOf continues to enforce mutual exclusion of text and input.
		if len(choices) == 0 {
			item["not"] = map[string]any{}
		} else {
			item["anyOf"] = choices
		}
		var err error
		d.Parameters, err = json.Marshal(root)
		if err != nil {
			return err
		}
	}
	return nil
}
