package connectors

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"regexp"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/pulse"
	"github.com/lamp-agent/lampos/gateway/authn"
	"github.com/lamp-agent/lampos/gateway/channels"
	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
	"github.com/lamp-agent/lampos/scheduler/adapters"
)

// GitHubIssueHookConfig binds issues (default), workflow failures, pull
// requests or reviews from a single repository to an existing, signed
// personal event trigger. Neither a URL nor a webhook body chooses an owner,
// agent, trigger or signing key. No OAuth permission is required for ingress.
type GitHubIssueHookConfig struct {
	ID                string `yaml:"id"`
	RepositoryID      int64  `yaml:"repository_id"`
	Event             string `yaml:"event"`
	RepositoryOwnerID int64  `yaml:"repository_owner_id"`
	WorkflowID        int64  `yaml:"workflow_id"`
	TenantID          string `yaml:"tenant_id"`
	UserID            string `yaml:"user_id"`
	AgentID           string `yaml:"agent_id"`
	TriggerID         string `yaml:"trigger_id"`
	TriggerRevision   int64  `yaml:"trigger_revision"`
	WebhookSecretEnv  string `yaml:"webhook_secret_env"`
	StreamKeyEnv      string `yaml:"stream_key_env"`
}

type githubIssueHook struct {
	cfg       GitHubIssueHookConfig
	caller    pulse.Caller
	secret    string
	streamKey []byte
}

var githubHookID = regexp.MustCompile("^[a-z][a-z0-9_-]{0,63}$")

func (c Config) issueHooks(getenv func(string) string) (map[string]githubIssueHook, error) {
	if len(c.GitHubIssueHooks) == 0 {
		return nil, nil
	}
	if len(c.GitHubIssueHooks) > 256 || c.StorageDriver != "postgres" {
		return nil, errors.New("github issue webhooks require PostgreSQL and at most 256 bindings")
	}
	hooks := make(map[string]githubIssueHook, len(c.GitHubIssueHooks))
	seen := make(map[[32]byte]bool)
	for _, cfg := range c.GitHubIssueHooks {
		owner := api.Scope{TenantID: cfg.TenantID, UserID: cfg.UserID}
		if !githubHookID.MatchString(cfg.ID) || hooks[cfg.ID].secret != "" || cfg.RepositoryID < 1 ||
			owner.Validate() != nil || !authn.LiveTicketOwner(owner) || strings.HasPrefix(cfg.TenantID, "app.") ||
			!api.ValidAgentID(cfg.AgentID) || api.IsSystemAgentID(cfg.AgentID) || !ValidID(cfg.TriggerID) || cfg.TriggerRevision < 1 ||
			!api.ValidRemoteSecretRef(cfg.WebhookSecretEnv) || !api.ValidRemoteSecretRef(cfg.StreamKeyEnv) {
			return nil, errors.New("invalid github issue webhook binding")
		}
		switch cfg.Event {
		case "", "issues":
			if cfg.RepositoryOwnerID != 0 || cfg.WorkflowID != 0 {
				return nil, errors.New("issues hooks do not take repository_owner_id or workflow_id")
			}
		case "workflow_run":
			if cfg.RepositoryOwnerID < 1 || cfg.WorkflowID < 1 {
				return nil, errors.New("workflow_run requires repository_owner_id and workflow_id")
			}
		case "pull_request", "pull_request_review":
			if cfg.RepositoryOwnerID < 1 || cfg.WorkflowID != 0 {
				return nil, errors.New("pull request hooks require repository_owner_id and cannot specify workflow_id")
			}
		default:
			return nil, errors.New("unsupported github webhook event")
		}
		secret, key := getenv(cfg.WebhookSecretEnv), getenv(cfg.StreamKeyEnv)
		digest := sha256.Sum256([]byte(secret))
		if len(secret) < 32 || len(secret) > 1024 || len(key) < 32 || len(key) > 1024 || seen[digest] {
			return nil, errors.New("github issue webhooks require separate webhook and stream keys")
		}
		seen[digest] = true
		hooks[cfg.ID] = githubIssueHook{cfg: cfg, caller: pulse.Caller{Owner: owner}, secret: secret, streamKey: []byte(key)}
	}
	for _, hook := range hooks {
		if seen[sha256.Sum256(hook.streamKey)] {
			return nil, errors.New("github webhook secrets cannot sign scheduler events")
		}
	}
	return hooks, nil
}

// Project before sending to Scheduler. Provider bodies, links, comments,
// actor metadata and arbitrary webhook fields stay out of durable storage.
type githubIssueEvent struct {
	Action     string `json:"action"`
	Repository struct {
		ID       int64  `json:"id"`
		FullName string `json:"full_name"`
	} `json:"repository"`
	Issue struct {
		Number int64  `json:"number"`
		Title  string `json:"title"`
	} `json:"issue"`
	Sender struct {
		Login string `json:"login"`
	} `json:"sender"`
}

func (s HTTP) receiveGitHubIssue(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	binding, ok := s.Vault.githubIssueHooks[r.PathValue("hook_id")]
	if !ok {
		http.NotFound(w, r)
		return
	}
	media, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || media != "application/json" || len(r.Header.Values("X-GitHub-Event")) != 1 {
		s.Fail(w, api.ErrInvalid)
		return
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 1<<20))
	if err != nil {
		s.RejectBody(w, err)
		return
	}
	if !channels.VerifySignature(r.Header, "X-Hub-Signature-256", binding.secret, body) {
		s.Problem(w, http.StatusUnauthorized, "invalid_webhook_signature")
		return
	}
	var envelope struct {
		Repository githubRepository `json:"repository"`
	}
	if json.Unmarshal(body, &envelope) != nil || envelope.Repository.ID != binding.cfg.RepositoryID ||
		binding.cfg.RepositoryOwnerID != 0 && envelope.Repository.Owner.ID != binding.cfg.RepositoryOwnerID {
		s.Fail(w, api.ErrForbidden)
		return
	}
	if !s.Admit(w, r, binding.caller.Owner) {
		return
	}
	if r.Header.Get("X-GitHub-Event") == "ping" {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	event, err := binding.project(r.Header.Get("X-GitHub-Event"), body)
	if err != nil {
		s.Fail(w, err)
		return
	}
	if event.ExternalEventID == "" {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	if err := defcon.CheckWrite(); err != nil {
		s.Fail(w, err)
		return
	}
	if s.Pulse == nil {
		s.Problem(w, http.StatusServiceUnavailable, "scheduler_unavailable")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 6*time.Second)
	defer cancel()
	if err := s.Vault.policy.GuardOrgRole(ctx, binding.caller.Owner, "member"); err != nil {
		s.WorkbenchError(w, err)
		return
	}
	rc, err := binding.admit(ctx, s.Pulse, event)
	if err != nil {
		s.PulseError(w, err)
		return
	}
	s.WriteJSON(w, http.StatusAccepted, rc)
}

func (b githubIssueHook) project(kind string, body []byte) (pulse.Event, error) {
	if b.cfg.Event != "" && kind != b.cfg.Event {
		return pulse.Event{}, api.ErrInvalid
	}
	switch b.cfg.Event {
	case "workflow_run":
		return b.workflowFailure(body)
	case "pull_request", "pull_request_review":
		return b.pullRequest(body)
	}
	var input githubIssueEvent
	if kind != "issues" || json.Unmarshal(body, &input) != nil || input.Issue.Number < 1 ||
		strings.TrimSpace(input.Issue.Title) == "" || len(input.Issue.Title) > 4096 ||
		input.Repository.FullName == "" || len(input.Repository.FullName) > 256 || len(input.Sender.Login) > 128 {
		return pulse.Event{}, api.ErrInvalid
	}
	switch input.Action {
	case "opened", "reopened", "closed":
	default:
		return pulse.Event{}, nil
	}
	payload, err := json.Marshal(input)
	// X-GitHub-Delivery is unsigned. Keep existing issue receipts stable.
	return pulse.Event{ExternalEventID: "github-" + sha256Hex(body), TriggerRevision: b.cfg.TriggerRevision, Adapter: adapters.GitHub, Payload: payload}, err
}

func (b githubIssueHook) admit(ctx context.Context, control pulse.Control, input pulse.Event) (pulse.Receipt, error) {
	t, err := control.Get(ctx, b.caller, b.cfg.TriggerID)
	if err != nil {
		return pulse.Receipt{}, err
	}
	if t.ID != b.cfg.TriggerID || t.AgentID != b.cfg.AgentID || t.Kind != pulse.EventStream || !t.SignedEvents || t.Status != "ACTIVE" {
		return pulse.Receipt{}, api.ErrForbidden
	}
	if t.Revision != b.cfg.TriggerRevision {
		return pulse.Receipt{}, pulse.ErrRevisionConflict
	}
	if pulse.IsGitHubNotificationID(input.ExternalEventID) && (t.MaxBatchSize != 1 || t.ContextMode != "") {
		return pulse.Receipt{}, api.ErrForbidden
	}
	event, err := json.Marshal(input)
	if err != nil {
		return pulse.Receipt{}, err
	}
	mac := hmac.New(sha256.New, b.streamKey)
	mac.Write(event)
	caller := b.caller
	caller.GitHubWorkflow = b.cfg.Event == "workflow_run"
	caller.GitHubPullRequest = b.cfg.Event == "pull_request" || b.cfg.Event == "pull_request_review"
	return control.Ingest(ctx, caller, t.ID, event, "sha256="+hex.EncodeToString(mac.Sum(nil)))
}
