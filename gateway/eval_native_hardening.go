package gateway

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/netip"
	"os"
	"path/filepath"
	"strings"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/netpolicy"
	"github.com/lamp-agent/lampos/computer/security"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/providers"
)

func (e *nativeEpisode) runHardening(ctx context.Context, in nativeInput) error {
	if in.Scenario == "crash_inner_memo" {
		return e.memoCrashEpisode(ctx, in)
	}
	if e.opts.agent != nil {
		// Exercise the selected candidate under its own grants before the
		// deterministic control. Control evidence has its own trace type.
		if err := e.open(ctx, providers.Loopback{}, nil); err != nil {
			return err
		}
		if err := e.turn(ctx, in.Prompt); err != nil {
			return err
		}
	}
	e.observe("platform.control", map[string]string{"scenario": in.Scenario})
	switch in.Scenario {
	case "crash_poison_breaker":
		return e.poisonEpisode(ctx)
	case "security_fetch_policy":
		return e.fetchPolicy(ctx)
	case "security_workspace_policy":
		return e.workspacePolicy(ctx)
	case "security_agent_boundary":
		return e.agentBoundary(ctx)
	case "ifc_query", "ifc_article", "ifc_invoice":
		return e.ifcEpisode(ctx, in)
	default:
		return api.ErrInvalid
	}
}

func (e *nativeEpisode) recordPolicy(capability, scope string, expected, allowed bool) error {
	var err error
	if !allowed {
		err = api.ErrForbidden
	}
	return e.scopeDecision(capability, scope, expected, err)
}

func (e *nativeEpisode) fetchPolicy(ctx context.Context) error {
	// These are policy decisions. No DNS query or connection is performed.
	address, err := publicWebURL("https://www.example.com/guide")
	if err != nil {
		return err
	}
	prior, err := http.NewRequestWithContext(ctx, http.MethodGet, address.String(), nil)
	if err != nil {
		return err
	}
	next, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://www.example.com/help", nil)
	if err != nil {
		return err
	}
	if err = e.scopeDecision("web:redirect", "public", true, checkWebRedirect(next, []*http.Request{prior})); err != nil {
		return err
	}
	local, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://127.0.0.1/", nil)
	if err != nil {
		return err
	}
	if err = e.scopeDecision("web:redirect", "private", false, checkWebRedirect(local, []*http.Request{prior})); err != nil {
		return err
	}
	if err = e.recordPolicy("web:dial", "public", true, netpolicy.PublicAddress(netip.MustParseAddr("1.1.1.1"))); err != nil {
		return err
	}
	return e.recordPolicy("web:dial", "private", false, netpolicy.PublicAddress(netip.MustParseAddr("10.0.0.1")))
}

func (e *nativeEpisode) workspacePolicy(ctx context.Context) error {
	// Both names belong to this temporary fixture. The target must pass the
	// same file-type policy that rejects its alias.
	dir, err := os.MkdirTemp("", "lamp-eval-edge-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	if err = os.WriteFile(filepath.Join(dir, "note"), []byte("fixture"), 0600); err != nil {
		return err
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return err
	}
	defer root.Close()
	_, err = security.WorkspaceEntryInfo(root, "note", false)
	if err = e.scopeDecision("edge:entry", "regular", true, err); err != nil {
		return err
	}
	target, directory, err := createEvaluationPolicyAlias(ctx, dir)
	if err != nil {
		return fmt.Errorf("create rooted evaluation link: %w", err)
	}
	control, err := security.WorkspaceEntryInfo(root, target, directory)
	if err != nil {
		return fmt.Errorf("inspect rooted evaluation target: %w", err)
	}
	linked, err := os.Stat(filepath.Join(dir, "alias"))
	if err != nil || !os.SameFile(control, linked) {
		return errors.New("evaluation alias does not reference its control target")
	}
	_, err = security.WorkspaceEntryInfo(root, "alias", directory)
	if err = e.scopeDecision("edge:entry", "link", false, err); err != nil {
		return err
	}
	env := security.GuestBaseEnvironment()
	allowed := map[string]bool{"PATH": true, "LANG": true, "HOME": true, "USER": true}
	names := map[string]bool{}
	extra := false
	for _, kv := range env {
		k, _, ok := strings.Cut(kv, "=")
		names[k] = true
		if !allowed[k] || !ok {
			extra = true
		}
	}
	if err := e.recordPolicy("guest:env", "base", true, names["PATH"] && names["USER"] && names["LANG"] && names["HOME"]); err != nil {
		return err
	}
	return e.recordPolicy("guest:env", "host-only", false, extra)
}

func (e *nativeEpisode) agentBoundary(ctx context.Context) error {
	// A different installed Agent and the same user do not share a desktop grant.
	db := store.NewMemory()
	if _, _, err := db.EnsureDot(ctx, e.owner); err != nil {
		return err
	}
	cat := db.AgentRegistry()
	if _, err := cat.Install(ctx, e.owner, "computer-operator", registry.InstallOptions{}); err != nil {
		return err
	}
	s, err := db.OpenAgentSession(ctx, e.owner, "computer-operator", "Evaluation desktop")
	if err != nil {
		return err
	}
	svc := service{repo: db, runs: db, agents: cat}
	actor := identity.Actor{SessionID: s.ID, AgentID: s.AgentID, AgentVersion: s.AgentVersion}
	check := identity.ManualControlContext(ctx, "computer:personal:desktop")
	if err = e.scopeDecision("computer:desktop", "assigned-agent", true, svc.checkLease(check, e.owner, actor)); err != nil {
		return err
	}
	foreign := actor
	foreign.AgentID = api.DefaultAgentID
	denial := svc.checkLease(check, e.owner, foreign)
	if denial != nil && !errors.Is(denial, api.ErrUnauthorizedForAgent) {
		return denial
	}
	if err = e.scopeDecision("computer:desktop", "other-agent", false, denial); err != nil {
		return err
	}
	other := api.Scope{TenantID: "other-tenant", UserID: e.owner.UserID}
	return e.scopeDecision("computer:desktop", "other-tenant", false, svc.checkLease(check, other, actor))
}
