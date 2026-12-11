package skills

import (
	"context"
	"errors"
	"fmt"
	"io/fs"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/skillbundle"
	"github.com/lamp-agent/lampos/harness/skills/bundler"
)

// BundleDigest identifies the currently installed version during blueprint publication.
func (r *Registry) BundleDigest(name string) (string, bool) {
	s, ok := r.lookup(name)
	return s.digest, ok
}

// Pinned binds every catalog and tool operation to the exact archives mounted
// by the current agent blueprint. An absent or unverifiable digest
// fails assembly before exposing any part of the catalog.
func (r *Registry) Pinned(ctx context.Context, mounts []api.MountedSkill, policy string) (*Registry, error) {
	return r.PinnedFor(ctx, api.Scope{}, mounts, policy)
}

// SetImportReader wires the owner-scoped document store during service startup.
func (r *Registry) SetImportReader(read func(context.Context, api.Scope, api.MountedSkill) (string, error)) {
	r.readImport = read
}

// PinnedFor resolves private imports under the creator of the authorized blueprint.
func (r *Registry) PinnedFor(ctx context.Context, owner api.Scope, mounts []api.MountedSkill, policy string) (*Registry, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	switch policy {
	case api.AgentSandboxNone, api.AgentSandboxEphemeral, api.AgentSandboxPersonal, api.AgentSandboxClientEdge, api.AgentSandboxHybridEdge:
	default:
		return nil, fmt.Errorf("%w: unknown agent sandbox policy", api.ErrInvalid)
	}
	view := &Registry{executor: r.executor, skills: make(map[string]skill, len(mounts)), sandboxPolicy: policy, autoReferences: map[string]bool{}}
	for _, lane := range []string{"headless", "personal_computer"} {
		if view.permitsLane(lane) && !r.permitsLane(lane) {
			return nil, api.ErrUnauthorizedForAgent
		}
	}
	for _, mount := range mounts {
		if _, duplicate := view.skills[mount.SkillName]; duplicate || !skillbundle.ValidName(mount.SkillName) || !skillbundle.ValidDigest(mount.BundleDigest) {
			return nil, fmt.Errorf("%w: invalid skill mount", api.ErrInvalid)
		}
		if r.sandboxPolicy != "" && mount.AutoExposeReferences && !r.autoReferences[mount.SkillName] {
			return nil, api.ErrUnauthorizedForAgent
		}
		s, err := r.lookupBundle(ctx, mount.BundleDigest, mount.SkillName)
		if errors.Is(err, fs.ErrNotExist) && r.readImport != nil && owner.Validate() == nil {
			s, err = r.lookupImport(ctx, owner, mount)
		}
		if err != nil {
			return nil, fmt.Errorf("resolve pinned skill %q: %w", mount.SkillName, err)
		}
		if s.entry.SkillKind != "" && policy != api.AgentSandboxPersonal {
			return nil, api.ErrUnauthorizedForAgent
		}
		view.skills[mount.SkillName] = s
		view.autoReferences[mount.SkillName] = mount.AutoExposeReferences
	}
	return view, nil
}

func (r *Registry) lookupImport(ctx context.Context, owner api.Scope, mount api.MountedSkill) (skill, error) {
	content, err := r.readImport(ctx, owner, mount)
	if err != nil {
		return skill{}, err
	}
	digest, err := importedDigest(ctx, mount.SkillName, content)
	if err != nil {
		return skill{}, err
	}
	if digest != mount.BundleDigest {
		return skill{}, api.ErrForbidden
	}
	s, err := parse(mount.SkillName, map[string]string{"SKILL.md": content})
	s.digest = digest
	return s, err
}

// BundleDigest identifies the document-only archive for a blueprint mount.
func (doc ImportedSkill) BundleDigest(ctx context.Context) (string, error) {
	return importedDigest(ctx, doc.Name, doc.Content)
}

func importedDigest(ctx context.Context, name, content string) (string, error) {
	bundle, err := bundler.Build(ctx, name, map[string]string{"SKILL.md": content})
	return bundle.Digest, err
}

func (r *Registry) permitsLane(lane string) bool {
	return r.sandboxPolicy == "" || r.sandboxPolicy == api.AgentSandboxPersonal ||
		(r.sandboxPolicy == api.AgentSandboxEphemeral || r.sandboxPolicy == api.AgentSandboxHybridEdge) && lane == "headless"
}
