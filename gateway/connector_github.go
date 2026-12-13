package gateway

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
	"github.com/lamp-agent/lampos/gateway/channels"
	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
	"github.com/lamp-agent/lampos/scheduler/adapters"
)

// GitHubIssueHookConfig binds a single repository to an existing, signed
// personal event trigger. Neither a URL nor a webhook body chooses an owner,
// agent, trigger or signing key. No OAuth permission is required for ingress.
type GitHubIssueHookConfig struct {
	ID               string `yaml:"id"`
	RepositoryID     int64  `yaml:"repository_id"`
	TenantID         string `yaml:"tenant_id"`
	UserID           string `yaml:"user_id"`
	AgentID          string `yaml:"agent_id"`
	TriggerID        string `yaml:"trigger_id"`
	TriggerRevision  int64  `yaml:"trigger_revision"`
	WebhookSecretEnv string `yaml:"webhook_secret_env"`
	StreamKeyEnv     string `yaml:"stream_key_env"`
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
	if len(c.GitHubIssueHooks) > 256 || c.Storage.Driver != "postgres" {
		return nil, errors.New("github issue webhooks require PostgreSQL and at most 256 bindings")
	}
	hooks := make(map[string]githubIssueHook, len(c.GitHubIssueHooks))
	seen := make(map[[32]byte]bool)
	for _, cfg := range c.GitHubIssueHooks {
		owner := api.Scope{TenantID: cfg.TenantID, UserID: cfg.UserID}
		if !githubHookID.MatchString(cfg.ID) || hooks[cfg.ID].secret != "" || cfg.RepositoryID < 1 ||
			owner.Validate() != nil || !liveTicketOwner(owner) || strings.HasPrefix(cfg.TenantID, "app.") ||
			!api.ValidAgentID(cfg.AgentID) || api.IsSystemAgentID(cfg.AgentID) || !validCallID(cfg.TriggerID) || cfg.TriggerRevision < 1 ||
			!api.ValidRemoteSecretRef(cfg.WebhookSecretEnv) || !api.ValidRemoteSecretRef(cfg.StreamKeyEnv) {
			return nil, errors.New("invalid github issue webhook binding")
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

func (s *service) receiveGitHubIssue(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	binding, ok := s.githubIssueHooks[r.PathValue("hook_id")]
	if !ok {
		http.NotFound(w, r)
		return
	}
	media, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || media != "application/json" || len(r.Header.Values("X-GitHub-Event")) != 1 {
		fail(w, api.ErrInvalid)
		return
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 1<<20))
	if err != nil {
		rejectJSONBody(w, err)
		return
	}
	if !channels.VerifySignature(r.Header, "X-Hub-Signature-256", binding.secret, body) {
		callProblem(w, http.StatusUnauthorized, "invalid_webhook_signature")
		return
	}
	var input githubIssueEvent
	if json.Unmarshal(body, &input) != nil || input.Repository.ID != binding.cfg.RepositoryID {
		fail(w, api.ErrForbidden)
		return
	}
	if !s.admit(w, r, binding.caller.Owner) {
		return
	}
	if r.Header.Get("X-GitHub-Event") == "ping" {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	if r.Header.Get("X-GitHub-Event") != "issues" || input.Issue.Number < 1 ||
		strings.TrimSpace(input.Issue.Title) == "" || len(input.Issue.Title) > 4096 ||
		input.Repository.FullName == "" || len(input.Repository.FullName) > 256 || len(input.Sender.Login) > 128 {
		fail(w, api.ErrInvalid)
		return
	}
	switch input.Action {
	case "opened", "reopened", "closed":
	default:
		// Other issue actions do not subscribe the owner to additional work.
		w.WriteHeader(http.StatusNoContent)
		return
	}
	if err := defcon.CheckWrite(); err != nil {
		fail(w, err)
		return
	}
	if s.pulse == nil {
		callProblem(w, http.StatusServiceUnavailable, "scheduler_unavailable")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 6*time.Second)
	defer cancel()
	if err := s.guardOrgRole(ctx, binding.caller.Owner, "member"); err != nil {
		workbenchError(w, err)
		return
	}
	rc, err := binding.admit(ctx, s.pulse, input, body)
	if err != nil {
		pulseError(w, err)
		return
	}
	writeJSON(w, http.StatusAccepted, rc)
}

func (b githubIssueHook) admit(ctx context.Context, control pulse.Control, input githubIssueEvent, body []byte) (pulse.Receipt, error) {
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
	payload, err := json.Marshal(input)
	if err != nil {
		return pulse.Receipt{}, err
	}
	// X-GitHub-Delivery is not part of the provider's signature. A replay
	// with a different header must map to the same durable event.
	event, err := json.Marshal(pulse.Event{ExternalEventID: "github-" + sha256Hex(body),
		TriggerRevision: b.cfg.TriggerRevision, Adapter: adapters.GitHub, Payload: payload})
	if err != nil {
		return pulse.Receipt{}, err
	}
	mac := hmac.New(sha256.New, b.streamKey)
	mac.Write(event)
	return control.Ingest(ctx, b.caller, t.ID, event, "sha256="+hex.EncodeToString(mac.Sum(nil)))
}
