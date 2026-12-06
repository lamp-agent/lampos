// Package quota reserves and settles token and tool usage across application,
// agent, user and run budgets before work is sent to an external service.
package quota

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/ownerkeys"
	"github.com/lamp-agent/lampos/api/traffic"
)

var ErrQuotaExceeded = api.ErrQuotaExceeded

// Keep arithmetic exact in Valkey's Lua environment as well as in Go.
const maximum int64 = 1 << 40
const retention = 90 * 24 * time.Hour

type Limits struct {
	AppDailyTokens      int64 `yaml:"app_daily_tokens" json:"app_daily_tokens,omitempty"`
	AgentDailyTokens    int64 `yaml:"agent_daily_tokens" json:"agent_daily_tokens,omitempty"`
	UserDailyTokens     int64 `yaml:"user_daily_tokens" json:"user_daily_tokens,omitempty"`
	MaxRunTokens        int64 `yaml:"max_run_tokens" json:"max_run_tokens,omitempty"`
	MaxRunSteps         int64 `yaml:"max_run_steps" json:"max_run_steps,omitempty"`
	MaxRunToolCalls     int64 `yaml:"max_run_tool_calls" json:"max_run_tool_calls,omitempty"`
	MaxCompletionTokens int64 `yaml:"max_completion_tokens" json:"max_completion_tokens,omitempty"`
	MaxPromptTokens     int64 `yaml:"max_prompt_tokens" json:"max_prompt_tokens,omitempty"`
	AppDailyMediaUnits  int64 `yaml:"app_daily_media_units" json:"app_daily_media_units,omitempty"`
	UserDailyMediaUnits int64 `yaml:"user_daily_media_units" json:"user_daily_media_units,omitempty"`
	MaxRunMediaUnits    int64 `yaml:"max_run_media_units" json:"max_run_media_units,omitempty"`
}

func (l Limits) Validate() error {
	for _, n := range []int64{l.AppDailyTokens, l.AgentDailyTokens, l.UserDailyTokens, l.MaxRunTokens, l.MaxRunSteps, l.MaxRunToolCalls, l.MaxPromptTokens, l.MaxCompletionTokens, l.AppDailyMediaUnits, l.UserDailyMediaUnits, l.MaxRunMediaUnits} {
		if n < 0 || n > maximum {
			return fmt.Errorf("%w: quota limit outside supported range", api.ErrInvalid)
		}
	}
	return nil
}
func (l Limits) TokenLimited() bool {
	return l.AppDailyTokens > 0 || l.AgentDailyTokens > 0 || l.UserDailyTokens > 0 || l.MaxRunTokens > 0
}
func (l Limits) MediaLimited() bool {
	return l.AppDailyMediaUnits > 0 || l.UserDailyMediaUnits > 0 || l.MaxRunMediaUnits > 0
}
func (l Limits) Enabled() bool {
	return l.TokenLimited() || l.MediaLimited() || l.MaxRunSteps > 0 || l.MaxRunToolCalls > 0
}

type Scope struct {
	Tenant, App, Agent, User, Run string
	CreatedAt                     time.Time
}

// Operation is unique per billable inference attempt. For a journaled tool it
// identifies a logical dispatch, including any attachment to the same remote job.
type Charge struct {
	Operation      string
	Prompt, Output int64
	Tool           bool
	Embedding      bool
}

type Reservation struct {
	Scope  Scope
	Charge Charge
	Day    int64
	Output int64 // Negotiated completion cap after accounting for other reservations.
}

type Ledger interface {
	// Check reads the same balances as Reserve. An empty Run checks only the
	// daily tiers. No quota, receipt, account or TTL is created by this probe.
	Check(context.Context, Scope, Limits) error
	Reserve(context.Context, Scope, Limits, Charge) (Reservation, error)
	Settle(context.Context, Reservation, int64) error
}

// Groups may meter an acting participant while the session is owned by the room.
func (s Scope) validateCompartment(ctx context.Context) error {
	bound, hasBound := traffic.FromContext(ctx)
	tenant := strings.TrimPrefix(s.Tenant, "app.")
	if !traffic.Reserved(tenant) && !traffic.Reserved(s.User) && !traffic.Reserved(s.App) && (!hasBound || bound.Class == traffic.Live) {
		return nil
	}
	resolved, err := traffic.ForOwner(s.Tenant, s.User)
	if err != nil || resolved.Class != traffic.DrillShadow || resolved.AppID != s.App {
		return traffic.ErrChaosOnRealUserForbidden
	}
	if hasBound && (bound.Class != resolved.Class || bound.TenantID != s.Tenant || (s.App == "" && bound.UserID != s.User)) {
		return traffic.ErrChaosOnRealUserForbidden
	}
	return nil
}

func (s Scope) keyRoot() string {
	if id := strings.TrimPrefix(s.Tenant, "app."); traffic.ValidSyntheticID(id) {
		return ownerkeys.DrillCacheNamespace(id) + "quota:"
	}
	return "lamp:quota:"
}

func validate(ctx context.Context, s Scope, l Limits, c Charge) error {
	if err := s.validateCompartment(ctx); err != nil {
		return err
	}
	if err := l.Validate(); err != nil {
		return err
	}
	if s.Tenant == "" || s.User == "" || s.Agent == "" || s.Run == "" || s.CreatedAt.IsZero() || c.Operation == "" || c.Prompt < 0 || c.Output < 0 || c.Prompt > maximum || c.Output > maximum-c.Prompt || (c.Tool && (c.Prompt != 0 || c.Output != 0 || c.Embedding)) || (c.Embedding && c.Output != 0) || (!c.Tool && !c.Embedding && l.TokenLimited() && c.Output == 0) {
		return fmt.Errorf("%w: invalid quota reservation", api.ErrInvalid)
	}
	return nil
}
func hash(parts ...string) string {
	b, _ := json.Marshal(parts)
	d := sha256.Sum256(b)
	return hex.EncodeToString(d[:])
}
func prefix(s Scope) string {
	if s.App != "" {
		return s.keyRoot() + "{" + hash("app", s.App) + "}"
	}
	return s.keyRoot() + "{" + hash("tenant", s.Tenant) + "}"
}
func runKey(s Scope) string            { return prefix(s) + ":run:" + hash(s.Run) }
func dayKey(s Scope, day int64) string { return fmt.Sprintf("%s:d:%d", prefix(s), day) }
func fields(s Scope) [3]string {
	return [3]string{"app", "agent:" + hash(s.Agent), "user:" + hash(s.User)}
}
func effective(n int64) int64 {
	if n == 0 {
		return maximum
	}
	return n
}
func budgetError() error { return fmt.Errorf("%w: budget exhausted", ErrQuotaExceeded) }

var errReceipt = errors.New("inconsistent or missing quota reservation")
