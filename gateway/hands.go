package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"strings"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/api/skillbundle"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/skills"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/pkg/telemetry"
)

type HandsConfig struct {
	URL      string            `yaml:"url"`
	Hosts    map[string]string `yaml:"hosts"`
	TokenEnv string            `yaml:"token_env"`
}

func (c HandsConfig) enabled() bool { return c.URL != "" || len(c.Hosts) > 0 }

type handsAdapter struct {
	defaultClient *hands.Client
	clients       map[string]*hands.Client
	hosts         []string
	streamHTTP    *http.Client
	signed        bool
	gatewaySigner *identity.Authority
	runtimeSigner *identity.Authority
}

// The deployment fixes both destination and credentials. Model requests supply neither.
func newHands(cfg HandsConfig, getenv func(string) string, transport *http.Client, useIdentity ...bool) (*handsAdapter, error) {
	if !cfg.enabled() {
		return nil, nil
	}
	key := cfg.TokenEnv
	if key == "" {
		key = "LAMP_HANDS_TOKEN"
	}
	token := getenv(key)
	client := &http.Client{}
	if transport != nil {
		*client = *transport
	}
	client.Transport = telemetry.Transport(client.Transport)
	streamHTTP := *client
	streamHTTP.Timeout = 0 // Active desktop connections are bounded by their lease.
	streamHTTP.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	h := &handsAdapter{clients: make(map[string]*hands.Client), streamHTTP: &streamHTTP, signed: len(useIdentity) != 0 && useIdentity[0]}
	makeClient := func(origin string) (*hands.Client, error) {
		if h.signed {
			return hands.NewSignedClient(origin, h.signRequest, client)
		}
		return hands.NewClient(origin, token, client)
	}
	if cfg.URL != "" {
		client, err := makeClient(cfg.URL)
		if err != nil {
			return nil, errors.New("invalid Hands endpoint or service credential")
		}
		h.defaultClient = client
	}
	for id, origin := range cfg.Hosts {
		if id == "" || strings.TrimSpace(id) != id {
			return nil, errors.New("invalid Hands host ID")
		}
		client, err := makeClient(origin)
		if err != nil {
			return nil, fmt.Errorf("invalid Hands endpoint or service credential for host %q", id)
		}
		h.clients[id] = client
		h.hosts = append(h.hosts, id)
	}
	sort.Strings(h.hosts)
	return h, nil
}

func (h *handsAdapter) forOwner(owner api.Scope) (*hands.Client, error) {
	if err := owner.Validate(); err != nil {
		return nil, err
	}
	if len(h.hosts) == 0 {
		return h.defaultClient, nil
	}
	id, err := hands.HomeHost(owner, h.hosts)
	if err != nil {
		return nil, err
	}
	return h.clients[id], nil
}

func (h *handsAdapter) desktop(ctx context.Context, owner api.Scope, q hands.DesktopRequest) (hands.DesktopResult, error) {
	client, err := h.forOwner(owner)
	if err != nil {
		return hands.DesktopResult{}, err
	}
	if err := bindDesktopSession(ctx, owner, "", &q); err != nil {
		return hands.DesktopResult{}, err
	}
	if _, manual := ctx.Value(manualControlKey{}).(manualControl); !manual && (hands.IsJobDesktopAction(q.Action) || q.Action == "snapshot" || q.Action == "screenshot" || q.Action == "extract" || q.Action == hands.DesktopSnapshotAction) {
		if err := pinPersonalComputer(ctx, owner); err != nil {
			return hands.DesktopResult{}, err
		}
	}
	if hands.IsSemanticAction(q.Action) && q.OperationID == "" {
		q.OperationID = newUUID()
	}
	result, err := client.Desktop(ctx, owner, q)
	if err == nil && result.Trace != nil {
		if err := q.ValidateTrace(result.Trace); err != nil {
			return hands.DesktopResult{}, err
		}
		harness.ReportBrowserAction(ctx, *result.Trace)
	}
	return result, err
}

func executionSession(ctx context.Context, owner api.Scope, expected string) (harness.Session, error) {
	s, err := harness.ToolSession(ctx, owner)
	if err != nil || s.ID == "" || expected != "" && expected != s.ID {
		return harness.Session{}, api.ErrForbidden
	}
	if _, _, err := api.NormalizeAgentRef(s.AgentID, s.AgentVersion); err != nil {
		return harness.Session{}, api.ErrForbidden
	}
	// Older installations could store NUL in an otherwise valid
	// task title. Guest process arguments cannot carry it.
	s.Title = strings.ReplaceAll(s.Title, "\x00", "\uFFFD")
	return s, nil
}

func bindDesktopSession(ctx context.Context, owner api.Scope, expected string, q *hands.DesktopRequest) error {
	s, err := executionSession(ctx, owner, expected)
	if err != nil {
		return err
	}
	q.SessionID, q.SessionKind, q.SessionTitle = s.ID, string(s.Kind), s.Title
	q.AgentID, q.AgentVersion = s.AgentID, s.AgentVersion
	if hands.IsSemanticAction(q.Action) {
		q.RunID, q.OperationID = harness.ToolRunID(ctx), api.ToolIdempotencyKeyFromContext(ctx)
	}
	return nil
}

func (h *handsAdapter) RunSkillScript(ctx context.Context, owner api.Scope, script skills.ScriptRequest) (json.RawMessage, error) {
	if script.BrowserWorkflow {
		return nil, api.ErrForbidden
	}
	client, err := h.forOwner(owner)
	if err != nil {
		return nil, err
	}
	req, err := declaredRunRequest(ctx, owner, "", script)
	if err != nil {
		return nil, err
	}
	result, err := client.Run(ctx, owner, req)
	if err != nil {
		return nil, err
	}
	return skills.JobOutput(hands.JobReceipt{Status: hands.JobSucceeded, Result: &result})
}

func (h *handsAdapter) RunBrowserWorkflow(ctx context.Context, owner api.Scope, script skills.ScriptRequest) (hands.Result, error) {
	if !script.BrowserWorkflow {
		return hands.Result{}, api.ErrForbidden
	}
	client, err := h.forOwner(owner)
	if err != nil {
		return hands.Result{}, err
	}
	q, err := declaredRunRequest(ctx, owner, "", script)
	if err != nil {
		return hands.Result{}, err
	}
	if q.OperationID == "" {
		q.OperationID = newUUID()
	}
	result, err := client.Run(ctx, owner, q)
	if err == nil && (result.Workflow == nil || result.Workflow.OperationID != q.OperationID || result.Workflow.Digest != q.BundleDigest) {
		return hands.Result{}, api.ErrConflict
	}
	return result, err
}

var _ skills.SandboxExecutor = (*handsAdapter)(nil)

func declaredRunRequest(ctx context.Context, owner api.Scope, sessionID string, script skills.ScriptRequest) (hands.RunRequest, error) {
	if !skillbundle.ValidPath(script.Path) || !strings.HasPrefix(script.Path, "scripts/") ||
		!skillbundle.ValidDigest(script.BundleDigest) || !skillbundle.ValidName(script.Skill) || !skillbundle.ValidEnv(script.Env) {
		return hands.RunRequest{}, fmt.Errorf("%w: invalid declared skill script", api.ErrInvalid)
	}
	var lane string
	switch script.Sandbox {
	case "", "headless":
		lane = hands.WorkerLane
	case "personal_computer":
		lane = hands.PersonalLane
	default:
		return hands.RunRequest{}, fmt.Errorf("%w: unknown skill sandbox", api.ErrForbidden)
	}
	if hands.ScriptLanguage(script.Path) == "" {
		return hands.RunRequest{}, fmt.Errorf("%w: unsupported skill language", api.ErrInvalid)
	}
	session, err := executionSession(ctx, owner, sessionID)
	if err != nil {
		return hands.RunRequest{}, err
	}
	if session.ID == "" {
		return hands.RunRequest{}, fmt.Errorf("%w: skill execution requires a session", api.ErrForbidden)
	}
	req := hands.RunRequest{AgentID: session.AgentID, AgentVersion: session.AgentVersion, Skill: script.Skill, Path: script.Path, Lane: lane, BundleDigest: script.BundleDigest, Args: script.Args, Stdin: script.Stdin, Env: script.Env,
		SessionID: session.ID, SessionKind: string(session.Kind), SessionTitle: session.Title, BrowserWorkflow: script.BrowserWorkflow, TargetDomains: script.TargetDomains}
	if script.BrowserWorkflow {
		req.RunID, req.OperationID = harness.ToolRunID(ctx), api.ToolIdempotencyKeyFromContext(ctx)
	}
	if err := req.ValidateBundle(); err != nil {
		return hands.RunRequest{}, err
	}
	if lane == hands.PersonalLane {
		if err := pinPersonalComputer(ctx, owner); err != nil {
			return hands.RunRequest{}, err
		}
	}
	return req, nil
}
