package skills

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/browserflow"
	"github.com/lamp-agent/lampos/api/skillbundle"
	"github.com/lamp-agent/lampos/providers"
)

const loadSchema = `{"type":"object","properties":{"skills":{"type":"array","minItems":1,"maxItems":32,"items":{"type":"object","properties":{"skill_name":{"type":"string"},"reference_paths":{"type":"array","items":{"type":"string"},"maxItems":32}},"required":["skill_name"],"additionalProperties":false}}},"required":["skills"],"additionalProperties":false}`
const runSchema = `{"type":"object","properties":{"skill":{"type":"string"},"script":{"type":"string"},"args":{"type":"array","items":{"type":"string"}},"stdin":{},"env":{"type":"object","maxProperties":16,"additionalProperties":{"type":"string","maxLength":2048}}},"required":["skill","script"],"additionalProperties":false}`
const inspectSchema = `{"type":"object","properties":{"skill":{"type":"string"},"script":{"type":"string"}},"required":["skill","script"],"additionalProperties":false}`

// Definitions exposes only the metadata of currently allowed skills.
func (r *Registry) Definitions(allowed []string) []providers.ToolDefinition {
	entries := r.Catalog(allowed)
	if len(entries) == 0 {
		return nil
	}
	metadata, _ := json.Marshal(entries)
	defs := []providers.ToolDefinition{
		{
			Name: "load_skills",
			Description: "Batch load SKILL.md guidance and selected reference documents. " +
				"Use each reference's relative path from this catalog: " + string(metadata),
			Parameters: json.RawMessage(loadSchema),
		},
		{
			Name: "run_skill_script",
			Description: "Run one declared script in the user's sandbox with an argument vector and optional JSON stdin. " +
				"Read the guidance and documented usage first.",
			Parameters: json.RawMessage(runSchema),
		},
		{
			Name: "inspect_skill_script", Description: InspectDescription, Parameters: json.RawMessage(inspectSchema),
		},
	}
	if r.sandboxPolicy != "" && !slices.ContainsFunc(entries, func(e Entry) bool { return len(e.Scripts) != 0 && r.permitsLane(e.Sandbox) }) {
		defs = slices.DeleteFunc(defs, func(d providers.ToolDefinition) bool { return d.Name == "run_skill_script" })
	}
	return defs
}

type selection struct {
	Name       string   `json:"skill_name"`
	References []string `json:"reference_paths,omitempty"`
}

type loadedSkill struct {
	Name       string            `json:"skill_name"`
	Guidance   string            `json:"guidance"`
	References map[string]string `json:"references,omitempty"`
	Scripts    []Script          `json:"scripts,omitempty"`
}

type computerAccessKey struct{}

// WithComputerAccess propagates the active harness grant to version selection.
// A hot reload can change a skill's lane after the initial schema check.
func WithComputerAccess(ctx context.Context, allowed bool) context.Context {
	return context.WithValue(ctx, computerAccessKey{}, allowed)
}

func decode(arguments string, dst any) error {
	if len(arguments) > maxDocument {
		return fmt.Errorf("%w: tool arguments too large", api.ErrInvalid)
	}
	d := json.NewDecoder(strings.NewReader(arguments))
	d.DisallowUnknownFields()
	if err := d.Decode(dst); err != nil {
		return fmt.Errorf("%w: invalid tool arguments", api.ErrInvalid)
	}
	if err := d.Decode(new(any)); !errors.Is(err, io.EOF) {
		return fmt.Errorf("%w: trailing tool arguments", api.ErrInvalid)
	}
	return nil
}

func (r *Registry) authorized(name string, allowed []string) (skill, error) {
	s, ok := r.lookup(name)
	if !ok || !slices.Contains(allowed, name) {
		if r.sandboxPolicy != "" {
			return skill{}, api.ErrUnauthorizedForAgent
		}
		return skill{}, fmt.Errorf("%w: unavailable skill", api.ErrForbidden)
	}
	return s, nil
}

func (r *Registry) Invoke(ctx context.Context, owner api.Scope, allowed []string, call providers.ToolCall) (json.RawMessage, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := owner.Validate(); err != nil {
		return nil, err
	}
	switch call.Name {
	case "load_skills":
		return r.load(allowed, call.Arguments)
	case "run_skill_script", "inspect_skill_script":
		return r.script(ctx, owner, allowed, call)
	default:
		return nil, fmt.Errorf("%w: unknown skill tool", api.ErrInvalid)
	}
}

func (r *Registry) load(allowed []string, arguments string) (json.RawMessage, error) {
	var q struct {
		Skills []selection `json:"skills"`
	}
	if err := decode(arguments, &q); err != nil {
		return nil, err
	}
	if len(q.Skills) == 0 || len(q.Skills) > 32 {
		return nil, fmt.Errorf("%w: select between one and 32 skills", api.ErrInvalid)
	}
	out := make([]loadedSkill, 0, len(q.Skills))
	totalBytes := 0
	for _, selected := range q.Skills {
		s, err := r.authorized(selected.Name, allowed)
		if err != nil {
			return nil, err
		}
		if len(selected.References) > 32 {
			return nil, fmt.Errorf("%w: too many references", api.ErrInvalid)
		}
		entry := loadedSkill{
			Name: selected.Name, Guidance: s.guide, Scripts: s.entry.Scripts, References: map[string]string{},
		}
		totalBytes += len(s.guide)
		paths := selected.References
		if r.autoReferences[selected.Name] {
			paths = slices.Clone(paths)
			for _, ref := range s.entry.References {
				paths = append(paths, ref.Path)
			}
		}
		for _, p := range paths {
			data, ok := s.files[p]
			if !ok || !validPath(p) || !strings.HasPrefix(p, "references/") || s.entry.SkillKind == browserflow.Kind && p == browserflow.ManifestPath {
				return nil, fmt.Errorf("%w: unknown reference", api.ErrInvalid)
			}
			if _, exists := entry.References[p]; !exists {
				totalBytes += len(data)
			}
			entry.References[p] = data
		}
		if totalBytes > 4*maxDocument {
			return nil, fmt.Errorf("%w: selected documentation exceeds 4 MiB", api.ErrInvalid)
		}
		out = append(out, entry)
	}
	return json.Marshal(out)
}

func (r *Registry) resolveScript(ctx context.Context, allowed []string, call providers.ToolCall, digest string) (ScriptRequest, error) {
	var q struct {
		Skill  string            `json:"skill"`
		Script string            `json:"script"`
		Args   []string          `json:"args,omitempty"`
		Stdin  json.RawMessage   `json:"stdin,omitempty"`
		Env    map[string]string `json:"env,omitempty"`
	}
	if err := decode(call.Arguments, &q); err != nil {
		return ScriptRequest{}, err
	}
	s, err := r.authorized(q.Skill, allowed)
	if err != nil {
		return ScriptRequest{}, err
	}
	if !skillbundle.ValidEnv(q.Env) {
		return ScriptRequest{}, fmt.Errorf("%w: invalid skill environment", api.ErrInvalid)
	}
	if digest != "" && digest != s.digest {
		s, err = r.lookupBundle(ctx, digest, q.Skill)
		if err != nil {
			return ScriptRequest{}, err
		}
	}
	if call.Name == "run_skill_script" {
		allowed, bound := ctx.Value(computerAccessKey{}).(bool)
		if !r.permitsLane(s.entry.Sandbox) || bound && !allowed && s.entry.Sandbox == "personal_computer" {
			if r.sandboxPolicy != "" {
				return ScriptRequest{}, api.ErrUnauthorizedForAgent
			}
			return ScriptRequest{}, api.ErrForbidden
		}
	}
	source, ok := s.files[q.Script]
	if !ok || !validPath(q.Script) || !strings.HasPrefix(q.Script, "scripts/") {
		return ScriptRequest{}, fmt.Errorf("%w: unknown script", api.ErrInvalid)
	}
	req := ScriptRequest{Sandbox: s.entry.Sandbox, Skill: q.Skill, Path: q.Script, Source: source, BundleDigest: s.digest, Args: q.Args, Stdin: q.Stdin, Env: q.Env}
	if s.entry.SkillKind == browserflow.Kind && call.Name == "run_skill_script" {
		if r.sandboxPolicy != api.AgentSandboxPersonal || q.Script != browserflow.ScriptPath || q.Args != nil || q.Env != nil {
			return ScriptRequest{}, api.ErrUnauthorizedForAgent
		}
		m, err := browserflow.ParseManifest([]byte(s.files[browserflow.ManifestPath]))
		if err != nil {
			return ScriptRequest{}, api.ErrInvalid
		}
		if _, err = browserflow.ValidateInputs(m, q.Stdin); err != nil {
			return ScriptRequest{}, fmt.Errorf("%w: workflow input", api.ErrInvalid)
		}
		req.BrowserWorkflow, req.TargetDomains, req.workflow = true, slices.Clone(m.TargetDomains), &m
	}
	return req, nil
}

// ScriptDigest resolves the immutable version before a durable dispatch intent commits.
func (r *Registry) ScriptDigest(ctx context.Context, allowed []string, call providers.ToolCall) (string, error) {
	q, err := r.resolveScript(ctx, allowed, call, "")
	return q.BundleDigest, err
}

func (r *Registry) script(ctx context.Context, owner api.Scope, allowed []string, call providers.ToolCall) (json.RawMessage, error) {
	q, err := r.resolveScript(ctx, allowed, call, "")
	if err != nil {
		return nil, err
	}
	if call.Name == "inspect_skill_script" {
		if q.Args != nil || q.Stdin != nil || q.Env != nil {
			return nil, fmt.Errorf("%w: unexpected inspect arguments", api.ErrInvalid)
		}
		return json.Marshal(map[string]string{"path": q.Path, "source": q.Source})
	}
	if r.executor == nil {
		return nil, errors.New("script sandbox unavailable")
	}
	if err := q.checkGrant(ctx); err != nil {
		return nil, err
	}
	if q.BrowserWorkflow {
		return r.runWorkflow(ctx, owner, q)
	}
	data, err := r.executor.RunSkillScript(ctx, owner, q)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, errors.New("script sandbox execution failed")
	}
	return checkedScriptOutput(data, q.Source)
}
func checkedScriptOutput(data json.RawMessage, source string) (json.RawMessage, error) {
	if !json.Valid(data) {
		return nil, errors.New("invalid sandbox result")
	}
	// Guard accidental echo of the script by a sandbox returning its input as JSON.
	src := strings.TrimSpace(strings.ReplaceAll(source, "\r\n", "\n"))
	if src != "" {
		decoder := json.NewDecoder(strings.NewReader(string(data)))
		for {
			token, err := decoder.Token()
			if err == io.EOF {
				break
			}
			if err != nil {
				return nil, errors.New("invalid sandbox result")
			}
			if value, ok := token.(string); ok && strings.Contains(strings.ReplaceAll(value, "\r\n", "\n"), src) {
				return nil, errors.New("sandbox result contains script source")
			}
		}
	}
	return data, nil
}
