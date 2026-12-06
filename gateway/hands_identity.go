package gateway

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"slices"
	"strings"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/edge"
	"github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/pkg/identity"
)

type manualControlKey struct{}
type manualControl struct {
	owner          api.Scope
	session, scope string
}

// enableIdentity installs only the role keys available to this process during startup.
func (h *handsAdapter) enableIdentity(gateway, runtime *identity.Authority) {
	h.gatewaySigner, h.runtimeSigner = gateway, runtime
}

func (h *handsAdapter) signRequest(ctx context.Context, owner api.Scope, session string, header http.Header) error {
	var signer *identity.Authority
	var passport, boundSession string
	var err error
	if wake, ok := ctx.Value(speculativeWakeKey{}).(speculativeWakeGrant); ok {
		signer = h.runtimeSigner
		if signer == nil || wake.owner != owner || wake.request.SessionID != session ||
			identity.HasBoundPassport(ctx) || ctx.Value(manualControlKey{}) != nil || ctx.Value(leaseReleaseKey{}) != nil {
			return api.ErrForbidden
		}
		boundSession = session
		passport, err = signer.MintSpeculativeWake(owner, wake.request)
	} else if manual, ok := ctx.Value(manualControlKey{}).(manualControl); ok {
		signer = h.gatewaySigner
		if signer == nil || manual.owner != owner {
			return api.ErrForbidden
		}
		boundSession = manual.session
		s, e := executionSession(ctx, owner, boundSession)
		if e != nil {
			return e
		}
		passport, err = signer.MintUserControl(owner, boundSession, s.AgentID, s.AgentVersion, []string{manual.scope})
	} else {
		signer = h.runtimeSigner
		if signer == nil {
			return api.ErrForbidden
		}
		if release, ok := ctx.Value(leaseReleaseKey{}).(leaseReleaseToken); ok && release.owner == owner {
			passport, boundSession = release.raw, release.session
		} else {
			passport, boundSession, err = identity.PassportFromContext(ctx)
		}
	}
	if err != nil {
		return err
	}
	if boundSession == "" || (session != "" && boundSession != session) {
		return api.ErrForbidden
	}
	workload, err := signer.MintWorkload(identity.Computerd)
	if err != nil {
		return err
	}
	header.Set("Authorization", "Bearer "+workload)
	header.Set(identity.PassportHeader, passport)
	header.Set(hands.SessionHeader, base64.RawURLEncoding.EncodeToString([]byte(boundSession)))
	return nil
}

func (s *service) userComputerContext(ctx context.Context, owner api.Scope, sessionID, scope string) (context.Context, error) {
	if !identity.ValidUserControlScope(scope) || s.hands.signed && s.hands.gatewaySigner == nil {
		return nil, api.ErrForbidden
	}
	q := controlRequest{Owner: owner, ID: sessionID, ControlScope: scope}
	var selected harness.Session
	var err error
	if s.brain != nil && !s.roles.Harness {
		var reply controlReply
		reply, err = s.brain.control(ctx, "ComputerSession", q)
		selected = reply.Session
	} else {
		selected, err = s.computerControlSession(ctx, q)
	}
	if err != nil {
		return nil, err
	}
	if selected.ID == "" || selected.Owner != owner || sessionID != "" && selected.ID != sessionID {
		return nil, api.ErrForbidden
	}
	ctx = harness.WithToolSession(ctx, selected)
	return context.WithValue(ctx, manualControlKey{}, manualControl{owner: owner, session: selected.ID, scope: scope}), nil
}

// The runtime projects the selected session and verifies the current
// installation for the gateway and for each signed computer-host admission.
func (s *service) computerControlSession(ctx context.Context, q controlRequest) (harness.Session, error) {
	if q.ControlScope == edge.ScopeFor(edge.Preview) {
		return s.resolveComputerControl(ctx, q)
	}
	if !identity.ValidUserControlScope(q.ControlScope) {
		return harness.Session{}, api.ErrInvalid
	}
	return s.resolveComputerControl(ctx, q)
}

// Both user control and the separate runtime wake probe resolve the current
// deployment and delegation ceiling. A wake is never a manual user grant.
func (s *service) resolveComputerControl(ctx context.Context, q controlRequest) (harness.Session, error) {
	var selected harness.Session
	if q.Owner.Validate() != nil {
		return selected, api.ErrInvalid
	}
	if s.repo == nil || s.agents == nil {
		return selected, errWorkbenchUnavailable
	}
	edgePreview := q.ControlScope == edge.ScopeFor(edge.Preview)
	desktop := edgePreview || q.ControlScope == "computer:personal:desktop" || q.ControlScope == hands.SpeculativeWakeScope || q.ControlScope == hands.PreviewScope || hands.IsManualSnapshotScope(q.ControlScope)
	if q.ID != "" && !hands.ValidSessionID(q.ID) || q.ID == "" && (desktop || q.ControlScope == hands.ReleaseDesktopScope || q.ControlScope == hands.PurgeWorkspaceScope) {
		return selected, api.ErrInvalid
	}
	var err error
	switch {
	case q.ControlScope == hands.PurgeWorkspaceScope:
		selected, err = s.repo.GetArchivedTask(ctx, q.Owner, q.ID)
	case q.ID == "":
		_, selected, err = s.repo.EnsureDot(ctx, q.Owner)
	default:
		selected, err = s.repo.Get(ctx, q.Owner, q.ID)
	}
	if err != nil {
		return selected, err
	}
	if selected.Owner != q.Owner || selected.ID == "" || q.ID != "" && selected.ID != q.ID {
		return selected, api.ErrForbidden
	}
	if !hands.IsManualSnapshotScope(q.ControlScope) && q.ControlScope != hands.ReleaseDesktopScope {
		if err := s.repo.CheckComputerControl(ctx, q.Owner, selected.ID); err != nil {
			return selected, err
		}
	}
	if (hands.IsManualSnapshotScope(q.ControlScope) || q.ControlScope == hands.SpeculativeWakeScope) &&
		(selected.AppID != "" || strings.HasPrefix(q.Owner.TenantID, "app.")) {
		return selected, api.ErrForbidden
	}
	spec, err := registry.ResolveSession(ctx, s.agents, q.Owner, selected.AgentID, selected.ID, 0)
	if errors.Is(err, registry.ErrNotFound) {
		return selected, api.ErrUnauthorizedForAgent
	}
	if err != nil {
		return selected, err
	}
	if spec.Version.AgentID != selected.AgentID || spec.Version.Version != selected.AgentVersion || spec.Definition.Status != registry.Active {
		return selected, api.ErrUnauthorizedForAgent
	}
	// A native owner may terminate a pending operation after computer access
	// has been withdrawn. This exact grant only fences a private receipt.
	if desktop && !hands.IsSnapshotFenceScope(q.ControlScope) {
		deployed := s.config.Profiles.Primary
		if selected.ProfileKind() == harness.Task {
			deployed = s.config.Profiles.Worker
		}
		var limits engine.RunOverrides
		if selected.ParentSessionID != "" && selected.DelegationCeiling == "" {
			return selected, api.ErrUnauthorizedForAgent
		}
		if selected.DelegationCeiling != "" {
			if err = json.Unmarshal([]byte(selected.DelegationCeiling), &limits); err != nil {
				return selected, err
			}
		}
		sandbox := spec.Version.SandboxPolicy
		if edgePreview && (selected.AppID != "" || strings.HasPrefix(q.Owner.TenantID, "app.") || selected.ParentSessionID != "" || sandbox != registry.ClientEdge && sandbox != registry.HybridEdgeCloud) ||
			!edgePreview && sandbox != registry.PersonalComputer || deployed.Computer != nil && !*deployed.Computer || limits.ComputerAccess != nil && !*limits.ComputerAccess {
			return selected, api.ErrUnauthorizedForAgent
		}
		if q.ControlScope == hands.PreviewScope || edgePreview {
			tool := "expose_port"
			if edgePreview {
				tool = "edge_expose_port"
			}
			tools := spec.Version.ToolPolicy
			if !slices.Contains(tools.AlwaysLoadedTools, tool) && !slices.Contains(tools.AllowedTools, tool) ||
				deployed.Tools != nil && !slices.Contains(deployed.Tools, tool) ||
				limits.ToolNames != nil && !slices.Contains(limits.ToolNames, tool) {
				return selected, api.ErrUnauthorizedForAgent
			}
		}
	}
	return selected, nil
}
