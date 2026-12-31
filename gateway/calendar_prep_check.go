package gateway

import (
	"context"
	"errors"
	"slices"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/pulse"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
)

// Use the same installed session assignment as execution, including the
// intersection between an experimental version and the current publication.
// This RPC never requests a credential, an OAuth token or provider data.
func (s *service) calendarPrepCheck(ctx context.Context, owner api.Scope, spec pulse.Spec) *pulse.CalendarPrepCheck {
	check := &pulse.CalendarPrepCheck{}
	if strings.HasPrefix(owner.TenantID, "app.") || api.IsSystemAgentID(spec.AgentID) ||
		!s.config.supportsPulseSnapshotKind(pulse.SnapshotCalendarPrep) {
		return check
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	out, err := s.agentControl(ctx, agentRequest{
		Action: "resolve.session", Owner: owner, ID: spec.AgentID, SessionID: spec.SessionID,
	})
	if err != nil {
		check.Unavailable = !errors.Is(err, api.ErrForbidden) && !errors.Is(err, api.ErrUnauthorizedForAgent) &&
			!errors.Is(err, store.ErrNotFound) && !errors.Is(err, registry.ErrNotFound) && !errors.Is(err, api.ErrInvalid)
		return check
	}
	d, v := out.Snapshot.Definition, out.Snapshot.Version
	if d.ID != spec.AgentID || v.AgentID != spec.AgentID || d.Status != registry.Active ||
		out.Snapshot.Binding.AgentID != spec.AgentID || d.LatestVersion < 1 || v.Version < 1 {
		return check
	}
	p := v.ToolPolicy
	for _, name := range []string{"gcal_list_events", "gcal_create_event"} {
		if !slices.Contains(p.AlwaysLoadedTools, name) && !slices.Contains(p.AllowedTools, name) {
			return check
		}
	}
	if !slices.Contains(p.ConnectorScopes["google"], pulse.CalendarRead) {
		return check
	}
	check.PublishedVersion, check.SessionVersion = d.LatestVersion, v.Version
	for _, provider := range s.config.Connectors {
		if provider.Provider == "google" {
			allowed := func(scope string) bool {
				return slices.Contains(provider.Scopes, scope) && slices.Contains(p.ConnectorScopes["google"], scope)
			}
			check.Owned, check.Editable = allowed(pulse.CalendarOwned), allowed(pulse.CalendarEditable)
			break
		}
	}
	return check
}
