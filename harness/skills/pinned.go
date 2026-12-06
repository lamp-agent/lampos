package skills

import (
	"context"
	"fmt"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/skillbundle"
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

func (r *Registry) permitsLane(lane string) bool {
	return r.sandboxPolicy == "" || r.sandboxPolicy == api.AgentSandboxPersonal ||
		(r.sandboxPolicy == api.AgentSandboxEphemeral || r.sandboxPolicy == api.AgentSandboxHybridEdge) && lane == "headless"
}
