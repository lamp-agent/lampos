package gateway

import (
	"context"
	"database/sql"
	"encoding/json"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/gateway/agenteval"
	"github.com/lamp-agent/lampos/gateway/calls"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/providers"
	"github.com/redis/go-redis/v9"
)

// Keep the public gateway API while binding the trial engine to live policy.
type (
	TrialOptions      = agenteval.TrialOptions[ProfileConfig]
	TrialDriver       = agenteval.TrialDriver[ProfileConfig]
	EvalTrial         = agenteval.EvalTrial[ProfileConfig]
	NativeChatSession = agenteval.NativeChatSession[ProfileConfig]
	TrialInput        = agenteval.TrialInput
)

const (
	EvalReferencePrefix = agenteval.EvalReferencePrefix
	EvalHandoffPrefix   = agenteval.EvalHandoffPrefix
)

type evalHost struct{}

func (ProfileConfig) EvalHost() agenteval.Host { return evalHost{} }

func (p ProfileConfig) EvalProfile(worker bool, base engine.HarnessProfile) engine.HarnessProfile {
	if worker {
		return p.Worker.apply(base)
	}
	return p.Primary.apply(base)
}

func (evalHost) CheckLease(ctx context.Context, db *store.Memory, owner api.Scope, actor identity.Actor) error {
	s := service{repo: db, runs: db, agents: db.AgentRegistry()}
	return s.checkLease(ctx, owner, actor)
}

func (evalHost) ContinuationCipher() (engine.ContinuationCipher, error) {
	return ephemeralContinuationCipher()
}

func (evalHost) Frame(event store.RunEvent) (string, json.RawMessage) {
	return neutralEvent(event)
}

func NewTrialDriver(o TrialOptions) (*TrialDriver, error) {
	return agenteval.NewTrialDriver(o)
}

func OpenIsolatedEvalSchema(ctx context.Context, dsn string) (*sql.DB, *sql.DB, func() error, error) {
	return agenteval.OpenIsolatedEvalSchema(ctx, dsn)
}

func NewEvalWindow(repo store.Repository, valkey redis.UniversalClient) (*agenteval.EvalWindowProbe, error) {
	return agenteval.NewEvalWindow(repo, valkey)
}

func ContextEvalChat(scenario, question string) providers.ChatProvider {
	return agenteval.ContextEvalChat(scenario, question)
}

func EvalReference(messages []providers.Message) string {
	return agenteval.EvalReference(messages)
}

func ConfigureEvalCompaction(c *engine.Config, repo store.Repository) {
	agenteval.ConfigureEvalCompaction(c, repo)
}

func WithReviewer(ctx context.Context, id string) context.Context {
	return agenteval.WithReviewer(ctx, id)
}

func NewReviewerActivity(n int) *agenteval.ReviewerActivity {
	return agenteval.NewReviewerActivity(n)
}

func FixtureReviewWork(ctx context.Context) error {
	return agenteval.FixtureReviewWork(ctx)
}

// EvalFrame uses the same presentation projection as the live session stream.
func EvalFrame(frame store.RunEvent) (string, json.RawMessage) { return neutralEvent(frame) }

// EvalRunScopes derives the passport ceiling from a resolved trial profile.
func EvalRunScopes(profile engine.HarnessProfile) []string { return runScopes(profile) }

// EvalDesktopTool returns fresh schema bytes for a tool from the production catalog.
func EvalDesktopTool(name string) providers.ToolDefinition {
	tool := computerTools[name]
	return providers.ToolDefinition{Name: name, Description: tool.description, Parameters: json.RawMessage(tool.schema),
		UntrustedOutput: hands.BrowserTool(name) || name == "computer_desktop_snapshot"}
}

// EvalDesktopCall applies the ordinary argument and screenshot checks to
// a call already authorized for a trial's isolated desktop.
func EvalDesktopCall(ctx context.Context, workspace eval.DesktopComputerWorkspace, call providers.ToolCall) (json.RawMessage, error) {
	q, err := desktopToolRequest(call.Name, call.Arguments)
	if err != nil {
		return nil, err
	}
	out, err := workspace.Computer(ctx, q)
	if err != nil {
		return nil, err
	}
	if call.Name == "computer_browser_screenshot" {
		if _, err = checkedScreenshot(out); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// VideoIngress uses the live frame sampler with an episode-local clock.
func (evalHost) VideoIngress(owner api.Scope, session, id string, now func() time.Time) func(context.Context, providers.RealtimeEvent) (providers.RealtimeEvent, bool, error) {
	media := calls.NewMedia(owner, session, id, providers.Video, false, nil)
	media.Now = now
	return media.Input
}
