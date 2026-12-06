package registry

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"slices"
	"strconv"
	"strings"

	"github.com/lamp-agent/lampos/api"
)

type CurrentResolver interface {
	Resolve(context.Context, api.Scope, string, int) (Snapshot, error)
}

type SessionResolver interface {
	ResolveSession(context.Context, api.Scope, string, string, int) (Snapshot, error)
	RouteNewSession(context.Context, api.Scope, string, string) (Snapshot, error)
}

// ResolveSession checks a revision against this authenticated session's actual
// assignment. Standalone current-only registries cannot return historical policy.
func ResolveSession(ctx context.Context, src CurrentResolver, owner api.Scope, agent, session string, expected int) (Snapshot, error) {
	if src == nil || session == "" || expected < 0 {
		return Snapshot{}, api.ErrInvalid
	}
	if r, ok := src.(SessionResolver); ok {
		return r.ResolveSession(ctx, owner, agent, session, expected)
	}
	return src.Resolve(ctx, owner, agent, expected)
}

// RouteNewSession predicts the assignment for an ID before insertion. The store
// repeats this decision under the definition lock and rejects stale admissions.
func RouteNewSession(ctx context.Context, src CurrentResolver, owner api.Scope, agent, session string) (Snapshot, error) {
	if src == nil || session == "" {
		return Snapshot{}, api.ErrInvalid
	}
	if r, ok := src.(SessionResolver); ok {
		return r.RouteNewSession(ctx, owner, agent, session)
	}
	return src.Resolve(ctx, owner, agent, 0)
}

// CanaryBucket uses the public subject and canonical session UUID. The PostgreSQL
// session creation trigger uses the same unsigned big-endian SHA-256 prefix.
func CanaryBucket(subject, session string) int {
	d := sha256.Sum256([]byte(subject + "\x00" + strings.ToLower(session)))
	return int(binary.BigEndian.Uint32(d[:4]) % 100)
}

// RestrictIFCPolicy combines the Agent's mode with an optional stricter
// deployment policy. An Agent without an explicit mode requires approval.
func RestrictIFCPolicy(mode, floor string) string {
	if mode == "" || floor == api.IFCStrictHITL {
		return api.IFCStrictHITL
	}
	if mode == api.IFCAuditOnly && floor == api.IFCCleanRoom {
		return api.IFCCleanRoom
	}
	return mode
}

func intersectConnectorScopes(granted, current map[string][]string) map[string][]string {
	var grants map[string][]string
	for provider, scopes := range granted {
		for _, scope := range scopes {
			if !slices.Contains(current[provider], scope) {
				continue
			}
			if grants == nil {
				grants = make(map[string][]string)
			}
			grants[provider] = append(grants[provider], scope)
		}
	}
	return grants
}

// Present the pinned prompt and tuning over today's active grants. An
// explicitly gated live canary may add an approved CAS mount. After promotion
// old pins keep only mounts still present in the active release.
func sessionBehavior(active, pin Version, liveCanary bool) Version {
	if active.Version == pin.Version {
		return active
	}
	v := cloneVersion(active)
	v.ToolPolicy.ConnectorScopes = intersectConnectorScopes(pin.ToolPolicy.ConnectorScopes, active.ToolPolicy.ConnectorScopes)
	v.IFCPolicy = RestrictIFCPolicy(active.IFCPolicy, pin.IFCPolicy)
	v.BlockUnaligned = active.BlockUnaligned || pin.BlockUnaligned
	v.AllowedEgressDomains = slices.DeleteFunc(v.AllowedEgressDomains, func(domain string) bool {
		return !slices.Contains(pin.AllowedEgressDomains, domain)
	})
	v.Version, v.CreatedAt, v.SystemPrompt = pin.Version, pin.CreatedAt, pin.SystemPrompt
	v.HarnessDefaults.MaxRecentTurns = min(pin.HarnessDefaults.MaxRecentTurns, active.HarnessDefaults.MaxRecentTurns)
	v.HarnessDefaults.MaxSteps = min(pin.HarnessDefaults.MaxSteps, active.HarnessDefaults.MaxSteps)
	v.HarnessDefaults.CodeModeEnabled = pin.HarnessDefaults.CodeModeEnabled && active.HarnessDefaults.CodeModeEnabled
	v.HarnessDefaults.SyncCallContext = pin.HarnessDefaults.SyncCallContext && active.HarnessDefaults.SyncCallContext
	v.MountedSkills = nil
	for _, m := range pin.MountedSkills {
		if liveCanary || slices.Contains(active.MountedSkills, m) {
			v.MountedSkills = append(v.MountedSkills, m)
		}
	}
	for i := range v.RemoteTools {
		for _, prior := range pin.RemoteTools {
			if prior.Name == v.RemoteTools[i].Name {
				v.RemoteTools[i].Description = prior.Description
				break
			}
		}
	}
	return v
}

func projectSession(s Snapshot, raw []byte, canary bool, expected int) (Snapshot, error) {
	if len(raw) > 0 && string(raw) != "null" {
		var pin Version
		if err := json.Unmarshal(raw, &pin); err != nil {
			return Snapshot{}, err
		}
		if pin.AgentID != s.Definition.ID || pin.Version < 1 {
			return Snapshot{}, api.ErrConflict
		}
		s.Version = sessionBehavior(s.Version, pin, canary)
		s.IsCanary = canary
	}
	if expected != 0 && expected != s.Version.Version {
		return Snapshot{}, api.ErrConflict
	}
	return s, nil
}

// BindSessionReader connects the development or isolated evaluation registry to
// its own session repository. These registries use the current publication.
func (m *Memory) BindSessionReader(read func(api.Scope, string, string) bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.hasSession = read
}
func (m *Memory) ResolveSession(ctx context.Context, o api.Scope, id, sid string, n int) (Snapshot, error) {
	if err := authorize(ctx, o); err != nil {
		return Snapshot{}, err
	}
	m.mu.Lock()
	read, versionReader := m.hasSession, m.specialistVersion
	m.mu.Unlock()
	if !api.ValidAgentID(id) || sid == "" || n < 0 {
		return Snapshot{}, api.ErrInvalid
	}
	if read != nil && !read(o, id, sid) {
		return Snapshot{}, ErrNotFound
	}
	if api.IsSystemAgentID(id) {
		// A platform binding is implicit, so only the session repository can prove
		// this owner's child exists and supplies the immutable release selection.
		if read == nil || versionReader == nil {
			return Snapshot{}, ErrNotFound
		}
		pin, ok := versionReader(o, sid)
		if !ok {
			return Snapshot{}, ErrNotFound
		}
		if pin > 0 {
			id = id + "@v" + strconv.Itoa(pin)
		}
	}
	return m.Resolve(ctx, o, id, n)
}
func (m *Memory) BindSpecialistVersionReader(read func(api.Scope, string) (int, bool)) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.specialistVersion = read
}
func (m *Memory) RouteNewSession(ctx context.Context, o api.Scope, id, sid string) (Snapshot, error) {
	if sid == "" {
		return Snapshot{}, api.ErrInvalid
	}
	return m.Resolve(ctx, o, id, 0)
}
