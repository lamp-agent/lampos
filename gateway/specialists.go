package gateway

import (
	"context"
	"net/http"
	"slices"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/specialists"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/catalog"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
)

type specialistCard struct {
	AgentID      string                  `json:"agent_id"`
	Version      int                     `json:"version"`
	DisplayName  string                  `json:"display_name"`
	Description  string                  `json:"description"`
	Capabilities []string                `json:"capabilities"`
	Skills       []string                `json:"skills"`
	Contract     *api.DelegationContract `json:"delegation_contract"`
	Benchmark    *specialists.Badge      `json:"benchmark,omitempty"`
}

// Use the release metadata only for descriptions. Show the active database
// revision and its measured badge. An offline reference applies to v1 only.
func (s *service) specialistCards(ctx context.Context, owner api.Scope) ([]specialistCard, error) {
	specs, err := catalog.Builtins()
	if err != nil {
		return nil, err
	}
	cards := make([]specialistCard, 0, len(specs))
	for _, spec := range specs {
		snap, err := s.agents.Get(ctx, owner, spec.ID, 0)
		if err != nil {
			return nil, err
		}
		v := snap.Version
		if snap.Definition.Visibility != registry.PublicPlatform || snap.Definition.Status != registry.Active || v.AgentID != spec.ID || v.Version < 1 || v.DelegationContract == nil {
			return nil, api.ErrConflict
		}
		caps := append(slices.Clone(v.ToolPolicy.AllowedTools), v.ToolPolicy.AlwaysLoadedTools...)
		slices.Sort(caps)
		skills := make([]string, 0, len(v.MountedSkills))
		for _, m := range v.MountedSkills {
			skills = append(skills, m.SkillName)
		}
		slices.Sort(skills)
		b := v.SpecialistBadge
		if b == nil {
			b = specialists.Reference(spec.ID, v.Version)
		} else if b.Version != v.Version || b.Track != specialists.Track(spec.ID) || b.Source != "candidate" {
			return nil, api.ErrConflict
		}
		cards = append(cards, specialistCard{spec.ID, v.Version, spec.DisplayName, spec.Description, slices.Compact(caps), skills, v.DelegationContract, b})
	}
	return cards, nil
}

func (s *service) listSpecialists(w http.ResponseWriter, r *http.Request, owner api.Scope) {
	w.Header().Set("Cache-Control", "private, no-store")
	if r.URL.RawQuery != "" {
		fail(w, api.ErrInvalid)
		return
	}
	ctx := r.Context()
	if deadline := authorizationDeadline(ctx); !deadline.IsZero() {
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, deadline)
		defer cancel()
	}
	res, err := s.agentControl(ctx, agentRequest{Owner: owner, Action: "specialists"})
	if err != nil {
		workbenchError(w, err)
		return
	}
	if ctx.Err() != nil {
		fail(w, api.ErrForbidden)
		return
	}
	writeJSON(w, 200, map[string]any{"specialists": res.Specialists})
}

// The catalog is readable by every authenticated app. Execution authority
// belongs to the original installed parent and its current explicit handoff.
func (s *service) authorizeSpecialistSession(ctx context.Context, room harness.Session) error {
	if s.repo == nil || s.agents == nil {
		return api.ErrForbidden
	}
	for depth := 0; api.IsSystemAgentID(room.AgentID); depth++ {
		if depth >= 32 {
			return api.ErrForbidden
		}
		parent, e := store.AuthorizeSystemDelegation(ctx, s.repo, s.agents, room)
		if e != nil {
			return e
		}
		room = parent
	}
	return s.authorizeAppAgent(ctx, room.Owner, room.AgentID)
}
