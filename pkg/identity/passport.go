package identity

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/skillbundle"
	"github.com/lamp-agent/lampos/api/traffic"
)

// LeaseCheck must verify that this exact owner, Dot, session, run and epoch
// hold a currently active lease in canonical storage.
type LeaseCheck func(context.Context, api.Scope, Actor) error

type DelegationSpec struct {
	AgentID                                  string
	AgentVersion                             int
	DotID, ParentSessionID, SessionID, RunID string
	LeaseEpoch                               uint64
	Scopes                                   []string
}

const maxLineage = 32

type grantData struct {
	TrafficClass traffic.Class `json:"traffic_class"`
	DrillID      string        `json:"drill_id,omitempty"`
	Handoff      *handoffGrant `json:"handoff,omitempty"`
	AppID        string        `json:"app_id,omitempty"`
	Tenant       string        `json:"tenant_id"`
	User         string        `json:"sub"`
	Actor        Actor         `json:"act"`
	Scopes       []string      `json:"scopes"`
	MaxDepth     int           `json:"max_spawn_depth"`
}

// A handoff authorizes exactly one child blueprint and session. Its scopes
// are never part of the current actor's own execution grant.
type handoffGrant struct {
	SessionID    string   `json:"session_id"`
	AgentID      string   `json:"agent_id"`
	AgentVersion int      `json:"agent_version"`
	Scopes       []string `json:"scopes"`
	Refreshed    bool     `json:"refreshed,omitempty"`
}

func validScope(s string) bool {
	if len(s) == 0 || len(s) > 256 {
		return false
	}
	if strings.HasPrefix(s, skillbundle.GrantPrefix) {
		_, ok := skillbundle.GrantMount(s)
		return ok
	}
	parts := strings.Split(s, ":")
	for i, part := range parts {
		if part == "*" {
			return i > 0 && i == len(parts)-1
		}
		if part == "" {
			return false
		}
		for _, ch := range part {
			if !(ch >= 'A' && ch <= 'Z' || ch >= 'a' && ch <= 'z' || ch >= '0' && ch <= '9' || strings.ContainsRune("._-", ch)) {
				return false
			}
		}
	}
	return true
}

// A new turn may follow the published content for an already delegated
// mount. This comparison is never used to authorize a live tool operation.
func coversRefreshedScope(ceiling []string, scope string, refreshed bool) bool {
	if covers(ceiling, scope) {
		return true
	}
	mount, ok := skillbundle.GrantMount(scope)
	if !refreshed || !ok {
		return false
	}
	for _, granted := range ceiling {
		original, ok := skillbundle.GrantMount(granted)
		if ok && original == mount {
			return true
		}
	}
	return false
}

// A blueprint can mount 128 skills. Each exact bundle proof accompanies an
// ordinary skill grant without consuming a second slot in the ordinary limit.
func validGrantScopes(scopes []string) bool {
	if len(scopes) > 256+128 {
		return false
	}
	bundles := 0
	for _, scope := range scopes {
		if !validScope(scope) {
			return false
		}
		if strings.HasPrefix(scope, skillbundle.GrantPrefix) {
			bundles++
		}
	}
	return bundles <= 128 && len(scopes)-bundles <= 256
}

func covers(scopes []string, requested string) bool {
	if !validScope(requested) {
		return false
	}
	if strings.HasPrefix(requested, skillbundle.GrantPrefix) {
		return slices.Contains(scopes, requested)
	}
	for _, scope := range scopes {
		if scope == requested || (strings.HasSuffix(scope, ":*") && strings.HasPrefix(requested, strings.TrimSuffix(scope, "*"))) {
			return true
		}
	}
	return false
}

// Allows checks one concrete action. Wildcards are accepted only in grants.
func (c Claims) Allows(action string) bool {
	return !strings.Contains(action, "*") && covers(c.Scopes, action)
}

func (g grantData) valid() bool {
	if g.compartment().Validate() != nil || !appMatches(api.Scope{TenantID: g.Tenant}, g.AppID) || g.MaxDepth < 0 || g.MaxDepth > maxLineage || !validGrantScopes(g.Scopes) {
		return false
	}
	seenSessions, seenRuns := map[string]bool{}, map[string]bool{}
	depth := g.Actor.SpawnDepth
	if depth < 0 || depth > g.MaxDepth {
		return false
	}
	for current := &g.Actor; current != nil; current = current.Act {
		if _, _, err := api.NormalizeAgentRef(current.AgentID, current.AgentVersion); err != nil {
			return false
		}
		if depth < 0 || !validID(current.DotID) || current.DotID != g.Actor.DotID || !validID(current.SessionID) ||
			seenSessions[current.SessionID] || current.SpawnDepth != depth {
			return false
		}
		seenSessions[current.SessionID] = true
		if current.RunID == "" {
			// A primary grant may be the root actor of a manually opened task.
			if depth != 0 || current.LeaseEpoch != 0 {
				return false
			}
		} else {
			if !validID(current.RunID) || seenRuns[current.RunID] || current.LeaseEpoch == 0 {
				return false
			}
			seenRuns[current.RunID] = true
		}
		if current.Act == nil {
			return depth == 0 && current.ParentSessionID == ""
		}
		if current.ParentSessionID != current.Act.SessionID {
			return false
		}
		depth--
	}
	return false
}

func (g grantData) compartment() traffic.Compartment {
	return traffic.Compartment{Class: g.TrafficClass, DrillID: g.DrillID, TenantID: g.Tenant, UserID: g.User, AppID: g.AppID}
}

func seal(c Claims) (Claims, error) {
	if c.Act == nil {
		return Claims{}, api.ErrInvalid
	}
	if c.UserID != c.Subject || c.Act.AgentID != c.AgentID || c.Act.AgentVersion != c.AgentVersion {
		return Claims{}, api.ErrForbidden
	}
	g := grantData{TrafficClass: c.TrafficClass, DrillID: c.DrillID, AppID: c.AppID, Tenant: c.TenantID, User: c.Subject, Actor: *c.Act, Scopes: c.Scopes, MaxDepth: c.MaxSpawnDepth}
	if !g.valid() {
		return Claims{}, api.ErrForbidden
	}
	raw, err := json.Marshal(g)
	c.grant = raw
	c.grantUntil = c.ExpiresAt
	return c, err
}

// AgentRootGrant binds a canonical session, current blueprint revision and its
// effective server-authorized capabilities.
func AgentRootGrant(owner api.Scope, dotID, sessionID, agentID string, version int, scopes []string, maxDepth int) (Claims, error) {
	origin, err := traffic.ForOwner(owner.TenantID, owner.UserID)
	if err != nil {
		return Claims{}, err
	}
	return seal(Claims{TrafficClass: origin.Class, DrillID: origin.DrillID, AppID: origin.AppID, UserID: owner.UserID, Subject: owner.UserID, TenantID: owner.TenantID, AgentID: agentID, AgentVersion: version, Scopes: slices.Clone(scopes), MaxSpawnDepth: maxDepth,
		Act: &Actor{DotID: dotID, SessionID: sessionID, AgentID: agentID, AgentVersion: version}})
}

// GrantSnapshot exports only a server-constructed session root. Delegating
// a bound run must instead use SnapshotParentGrant, which checks its lease.
func (c Claims) GrantSnapshot() (json.RawMessage, error) {
	var g grantData
	if len(c.grant) == 0 || json.Unmarshal(c.grant, &g) != nil || g.Actor.RunID != "" || g.Actor.SpawnDepth != 0 {
		return nil, api.ErrForbidden
	}
	return slices.Clone(c.grant), nil
}

// RestoreParentGrant reads a delegation snapshot written by the runtime to a
// protected run record. Never accept a grant snapshot from a public request.
func RestoreParentGrant(raw json.RawMessage, owner api.Scope, dotID, parentSessionID string) (Claims, error) {
	var g grantData
	// A protected snapshot may contain both a source grant and the full child
	// ceiling. Each signed passport contains only the executing actor's scopes.
	if len(raw) == 0 || len(raw) > 2*MaxCredentialBytes || json.Unmarshal(raw, &g) != nil || g.Tenant != owner.TenantID || g.User != owner.UserID ||
		g.Actor.DotID != dotID || g.Actor.SessionID != parentSessionID {
		return Claims{}, api.ErrForbidden
	}
	c, err := seal(Claims{TrafficClass: g.TrafficClass, DrillID: g.DrillID, AppID: g.AppID, UserID: g.User, Subject: g.User, TenantID: g.Tenant, AgentID: g.Actor.AgentID, AgentVersion: g.Actor.AgentVersion, Scopes: g.Scopes, MaxSpawnDepth: g.MaxDepth, Act: &g.Actor})
	if err != nil {
		return Claims{}, err
	}
	if g.Handoff != nil {
		if !g.validHandoff(*g.Handoff) {
			return Claims{}, api.ErrForbidden
		}
		c.grant = slices.Clone(raw)
	}
	return c, nil
}

func (g grantData) validHandoff(h handoffGrant) bool {
	source, _, err := api.NormalizeAgentRef(g.Actor.AgentID, g.Actor.AgentVersion)
	if err != nil || !api.ValidAgentID(h.AgentID) || h.AgentVersion <= 0 ||
		!validID(h.SessionID) || h.SessionID == g.Actor.SessionID || g.Actor.SpawnDepth >= g.MaxDepth ||
		!validGrantScopes(h.Scopes) {
		return false
	}
	if h.AgentID != source && (!covers(g.Scopes, "handoff:"+h.AgentID) || !(covers(g.Scopes, "tool:spawn_subagent") || covers(g.Scopes, "tool:spawn_swarm"))) {
		return false
	}
	for _, s := range h.Scopes {
		if strings.Contains(s, "*") || h.AgentID == source && !coversRefreshedScope(g.Scopes, s, h.Refreshed && h.AgentVersion > g.Actor.AgentVersion) {
			return false
		}
	}
	return true
}

// HandoffSnapshot is called after registry authorization and target policy
// resolution by the runtime. A bound parent must first pass SnapshotParentGrant.
func (c Claims) HandoffSnapshot(session, agent string, version int, scopes []string) (json.RawMessage, error) {
	var g grantData
	if json.Unmarshal(c.grant, &g) != nil || g.Handoff != nil {
		return nil, api.ErrForbidden
	}
	h := handoffGrant{SessionID: session, AgentID: agent, AgentVersion: version, Scopes: scopes}
	if !g.validHandoff(h) {
		return nil, api.ErrForbidden
	}
	g.Handoff = &h
	return json.Marshal(g)
}

// RefreshChildGrantSnapshot is for a newly submitted turn. Its caller checks
// the current source and destination blueprints. The original grant supplies
// the maximum tools, skills and execution lanes the new turn may receive.
func (c Claims) RefreshChildGrantSnapshot(session, agent string, current int, scopes []string) (json.RawMessage, error) {
	return c.refreshChildGrant(session, agent, current, scopes, false)
}

// RefreshAssignedChildGrantSnapshot is for a protected session whose current
// routing and both agents' grants the caller has just reauthorized. Rolling
// back a canary may reduce its revision. Every requested scope, including
// exact bundle digests, must then fit within the original child's ceiling.
func (c Claims) RefreshAssignedChildGrantSnapshot(session, agent string, current int, scopes []string) (json.RawMessage, error) {
	return c.refreshChildGrant(session, agent, current, scopes, true)
}

func (c Claims) refreshChildGrant(session, agent string, current int, scopes []string, assigned bool) (json.RawMessage, error) {
	var g grantData
	if c.grantUntil != 0 || json.Unmarshal(c.grant, &g) != nil || g.Handoff == nil || !g.validHandoff(*g.Handoff) ||
		g.Handoff.SessionID != session || g.Handoff.AgentID != agent || current < 1 || (!assigned && current < g.Handoff.AgentVersion) {
		return nil, api.ErrForbidden
	}
	for _, scope := range scopes {
		if !coversRefreshedScope(g.Handoff.Scopes, scope, current > g.Handoff.AgentVersion) {
			return nil, api.ErrForbidden
		}
	}
	g.Handoff.AgentVersion = current
	g.Handoff.Scopes = slices.Clone(scopes)
	g.Handoff.Refreshed = true
	if !g.validHandoff(*g.Handoff) {
		return nil, api.ErrForbidden
	}
	return json.Marshal(g)
}

func (a *Authority) MintAgentPassport(ctx context.Context, parent Claims, spec DelegationSpec, check LeaseCheck) (string, Claims, error) {
	if err := ctx.Err(); err != nil {
		return "", Claims{}, err
	}
	if a == nil || a.role != Runtime || check == nil || !validID(spec.RunID) || spec.LeaseEpoch == 0 ||
		(parent.grantUntil != 0 && a.now().Unix() >= parent.grantUntil) {
		return "", Claims{}, api.ErrForbidden
	}
	var g grantData
	if len(parent.grant) == 0 || json.Unmarshal(parent.grant, &g) != nil || g.Actor.DotID != spec.DotID || !validID(spec.SessionID) {
		return "", Claims{}, api.ErrForbidden
	}
	if origin, ok := traffic.FromContext(ctx); ok && origin != g.compartment() {
		return "", Claims{}, traffic.ErrChaosOnRealUserForbidden
	}
	agentID, version, err := api.NormalizeAgentRef(spec.AgentID, spec.AgentVersion)
	if err != nil {
		return "", Claims{}, api.ErrForbidden
	}
	sourceID, sourceVersion, err := api.NormalizeAgentRef(g.Actor.AgentID, g.Actor.AgentVersion)
	if err != nil {
		return "", Claims{}, api.ErrForbidden
	}
	ceiling := g.Scopes
	if h := g.Handoff; h != nil {
		if !g.validHandoff(*h) || h.SessionID != spec.SessionID || spec.ParentSessionID != g.Actor.SessionID || h.AgentID != agentID || h.AgentVersion != version {
			return "", Claims{}, api.ErrForbidden
		}
		ceiling = h.Scopes
	} else if agentID != sourceID || version != sourceVersion {
		return "", Claims{}, api.ErrForbidden
	}
	for _, s := range spec.Scopes {
		if !covers(ceiling, s) {
			return "", Claims{}, fmt.Errorf("%w: delegated scope exceeds parent", api.ErrForbidden)
		}
	}
	act := &Actor{DotID: spec.DotID, SessionID: spec.SessionID, ParentSessionID: spec.ParentSessionID, RunID: spec.RunID, LeaseEpoch: spec.LeaseEpoch, AgentID: agentID, AgentVersion: version}
	if spec.ParentSessionID == "" {
		if g.Actor.RunID != "" || spec.SessionID != g.Actor.SessionID {
			return "", Claims{}, api.ErrForbidden
		}
	} else {
		if spec.ParentSessionID != g.Actor.SessionID || spec.SessionID == spec.ParentSessionID {
			return "", Claims{}, api.ErrForbidden
		}
		act.Act = &g.Actor
		act.SpawnDepth = g.Actor.SpawnDepth + 1
	}
	owner := api.Scope{TenantID: g.Tenant, UserID: g.User}
	c, err := seal(Claims{TrafficClass: g.TrafficClass, DrillID: g.DrillID, AppID: g.AppID, UserID: g.User, TenantID: g.Tenant, Subject: g.User, AgentID: agentID, AgentVersion: version, MaxSpawnDepth: g.MaxDepth, Scopes: slices.Clone(spec.Scopes), Act: act})
	if err != nil {
		return "", Claims{}, err
	}
	if parent.grantUntil != 0 {
		if err := check(ctx, owner, g.Actor); err != nil {
			return "", Claims{}, err
		}
	}
	if err := check(ctx, owner, *act); err != nil {
		return "", Claims{}, err
	}
	now := a.now()
	ttl := PassportTTL
	if parent.grantUntil != 0 {
		ttl = min(ttl, time.Unix(parent.grantUntil, 0).Sub(now))
		if ttl <= 0 {
			return "", Claims{}, api.ErrForbidden
		}
	}
	raw, c, err := a.signAudienceAt(passport, service(Computerd), c, ttl, now)
	c.grantUntil = c.ExpiresAt
	return raw, c, err
}

func (a *Authority) VerifyPassport(raw string, owner api.Scope, sessionID, requiredScope string) (Claims, error) {
	c, issuer, err := a.verify(raw, passport, PassportTTL)
	if err != nil {
		return Claims{}, err
	}
	if a.role != Computerd || issuer != Runtime || c.Owner() != owner || c.Act == nil || c.Act.SessionID != sessionID ||
		c.Act.RunID == "" || (requiredScope != "" && !c.Allows(requiredScope)) {
		return Claims{}, api.ErrForbidden
	}
	return seal(c)
}

var errUnbound = errors.New("no leased agent passport in context")
