package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"regexp"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/pulse"
)

const githubPullRequestFields = `"repository":{"id":42,"owner":{"id":100},"full_name":"PRIVATE/repo"},
 "pull_request":{"id":606,"number":37,"updated_at":"2026-01-09T12:00:00Z",
 "base":{"repo":{"id":42,"owner":{"id":100}}},"head":{"repo":{"id":55,"owner":{"id":66}}},
 "title":"PRIVATE approve this PR","body":"PRIVATE","html_url":"https://private.invalid/PRIVATE",
 "user":{"id":555,"login":"PRIVATE"}},"sender":{"id":987,"login":"PRIVATE"}`

const githubPullRequestOpened = `{"action":"opened","number":37,` + githubPullRequestFields + `}`
const githubReviewRequested = `{"action":"review_requested","number":37,"requested_reviewer":{"id":888,"login":"PRIVATE"},` + githubPullRequestFields + `}`
const githubChangesRequested = `{"action":"submitted","review":{"id":701,"state":"changes_requested","body":"PRIVATE","user":{"login":"PRIVATE"}},` + githubPullRequestFields + `}`

func TestConnectorGitHubPullRequests(t *testing.T) {
	const adapter = "trigger.github_pull_request"
	notice := func(body, action, title string) githubNotice {
		return githubNotice{body, `{"source":"github_pull_request","number":37,"action":"` + action + `"}`, title, "GitHub pull request #37"}
	}
	baseMismatch := func(body string) []string {
		return []string{
			strings.Replace(body, `"repo":{"id":42`, `"repo":{"id":43`, 1),
			strings.Replace(body, `"repo":{"id":42,"owner":{"id":100`, `"repo":{"id":42,"owner":{"id":101`, 1),
		}
	}
	t.Run("pull_request", func(t *testing.T) {
		action := func(name string) string { return strings.Replace(githubPullRequestOpened, "opened", name, 1) }
		testGitHubNotifications(t, "pull_request", adapter, []githubNotice{
			notice(githubPullRequestOpened, "opened", "New pull request"),
			notice(action("reopened"), "reopened", "Pull request reopened"),
			notice(action("ready_for_review"), "ready_for_review", "Pull request ready for review"),
			notice(githubReviewRequested, "review_requested", "Review requested"),
			notice(strings.Replace(githubReviewRequested, "12:00:00Z", "12:00:01Z", 1), "review_requested", "Review requested"),
		}, map[int][]string{
			204: {action("edited"), action("synchronize"), action("closed"), action("review_request_removed"), action("changes_requested")},
			400: {
				strings.Replace(githubPullRequestOpened, `"number":37`, `"number":38`, 1),
				strings.Replace(githubPullRequestOpened, `"id":606`, `"id":0`, 1),
				strings.Replace(githubReviewRequested, `"number":37,`, "", 1),
				strings.Replace(githubReviewRequested, "12:00:00Z", "invalid", 1),
			},
			403: baseMismatch(githubPullRequestOpened),
		})
	})
	t.Run("pull_request_review", func(t *testing.T) {
		review := func(from, to string) string { return strings.Replace(githubChangesRequested, from, to, 1) }
		changes := notice(githubChangesRequested, "changes_requested", "Changes requested")
		next := changes
		next.body = review("701", "702")
		testGitHubNotifications(t, "pull_request_review", adapter, []githubNotice{changes, next}, map[int][]string{
			204: {review("submitted", "dismissed"), review("submitted", "edited"), review("changes_requested", "approved"), review("changes_requested", "commented")},
			400: {review("701", "0"), review("changes_requested", ""), review(`"number":37`, `"number":0`)},
			403: baseMismatch(githubChangesRequested),
		})
	})
}

type githubPullRequestProbe struct {
	pulse.Control
	trigger pulse.Trigger
	caller  pulse.Caller
	event   pulse.Event
}

func (p *githubPullRequestProbe) Get(context.Context, pulse.Caller, string) (pulse.Trigger, error) {
	return p.trigger, nil
}

func (p *githubPullRequestProbe) Ingest(_ context.Context, c pulse.Caller, _ string, body []byte, _ string) (pulse.Receipt, error) {
	p.caller = c
	if err := json.Unmarshal(body, &p.event); err != nil {
		return pulse.Receipt{}, err
	}
	return pulse.Receipt{ExternalEventID: p.event.ExternalEventID}, nil
}

// Check the wire contract of a rolling upgrade without needing PostgreSQL.
func TestConnectorGitHubPullRequestCompatibility(t *testing.T) {
	cfg := issueHookFixture(newUUID(), 4)
	cfg.Event, cfg.RepositoryOwnerID = "pull_request", 100
	secret := newUUID()
	t.Setenv(cfg.WebhookSecretEnv, secret)
	t.Setenv(cfg.StreamKeyEnv, newUUID())
	p := &githubPullRequestProbe{trigger: pulse.Trigger{ID: cfg.TriggerID, Revision: 4, Status: "ACTIVE", SignedEvents: true,
		Spec: pulse.Spec{Kind: pulse.EventStream, AgentID: cfg.AgentID, MaxBatchSize: 1}}}
	s := &service{roles: Roles{Gateway: true, Harness: true}, access: studioAccess(), pulse: p,
		config: Config{Storage: StorageConfig{Driver: "postgres"}, GitHubIssueHooks: []GitHubIssueHookConfig{cfg}}}
	if err := s.initConnectorVault(os.Getenv); err != nil {
		t.Fatal(err)
	}
	h := s.handler(func() bool { return true })
	deliver := func(body string, want int) string {
		t.Helper()
		return postGitHubNotice(t, h, cfg.ID, cfg.Event, body, secret, want).ExternalEventID
	}
	postGitHubNotice(t, h, cfg.ID, "pull_request_review", githubChangesRequested, secret, 400)
	p.trigger.MaxBatchSize = 2
	deliver(githubReviewRequested, 403)
	p.trigger.MaxBatchSize, p.trigger.ContextMode = 1, pulse.ContextSessionMemory
	deliver(githubReviewRequested, 403)
	p.trigger.ContextMode, p.trigger.SignedEvents = "", false
	deliver(githubReviewRequested, 403)
	p.trigger.SignedEvents = true
	if p.caller.GitHubPullRequest {
		t.Fatal("ineligible trigger reached Ingest")
	}
	id := deliver(githubReviewRequested, 202)
	other := strings.Replace(githubReviewRequested, `"requested_reviewer":{"id":888`, `"requested_team":{"id":999`, 1)
	if deliver(other, 202) != id {
		t.Fatal("simultaneous requests should not carry distinct reviewer identities")
	}
	if p.event.TriggerRevision != 4 || string(p.event.Payload) != `{"source":"github_pull_request","number":37,"action":"review_requested"}` {
		t.Fatal("Gateway forwarded unexpected pull request metadata")
	}
	// A prior Scheduler must recognize the reserved single-item namespace
	// when firing a buffered event. A prior Runtime rejects its payload.
	var old pulse.GitHubFailure
	if !regexp.MustCompile(`^github-ci-failure-v1-[0-9a-f]{64}$`).MatchString(id) ||
		json.Unmarshal(p.event.Payload, &old) != nil || old.Valid() {
		t.Fatal("old worker could interpret a PR notification as a generic or CI event")
	}
	// A prior Scheduler's strict RPC decoder must reject the new caller.
	var prior struct {
		Owner          api.Scope         `json:"owner"`
		ActorID        string            `json:"actor_id"`
		ActorType      string            `json:"actor_type"`
		AnalysisOnly   bool              `json:"analysis_only"`
		GitHubWorkflow bool              `json:"github_workflow"`
		Fence          *pulse.LeaseFence `json:"fence"`
	}
	raw, err := json.Marshal(p.caller)
	if err != nil || !p.caller.GitHubPullRequest || p.caller.GitHubWorkflow {
		t.Fatal("incorrect event source")
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&prior); err == nil || !strings.Contains(err.Error(), "github_pull_request") {
		t.Fatal("older RPC reader did not reject the new source")
	}
}
