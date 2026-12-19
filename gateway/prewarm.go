package gateway

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/api/ownerkeys"
	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/lamp-agent/lampos/gateway/speculative"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
	"github.com/lamp-agent/lampos/pkg/telemetry"
)

const prewarmRoute = "POST " + agentAPIPrefix + "/sessions/{session_id}/prewarm"
const maxDraftBytes = 8192

type SpeculativeConfig struct {
	MinDraftChars      int           `yaml:"min_draft_chars"`
	SpeculativeHoldTTL time.Duration `yaml:"speculative_hold_ttl"`
}

func (c *SpeculativeConfig) defaults() error {
	if c.MinDraftChars == 0 {
		c.MinDraftChars = 8
	}
	if c.SpeculativeHoldTTL == 0 {
		c.SpeculativeHoldTTL = hands.DefaultSpeculativeHoldTTL
	}
	if c.MinDraftChars < 1 || c.MinDraftChars > maxDraftBytes || c.SpeculativeHoldTTL < hands.MinSpeculativeHoldTTL || c.SpeculativeHoldTTL > hands.MaxSpeculativeHoldTTL || c.SpeculativeHoldTTL%time.Millisecond != 0 {
		return fmt.Errorf("%w: invalid speculative settings", api.ErrInvalid)
	}
	return nil
}

// No draft crosses an RPC on speech start. The caller clock is deliberately
// absent here. Only server time controls admission and hold expiry.
type prewarmRequest struct {
	Owner     api.Scope `json:"owner"`
	SessionID string    `json:"session_id"`
	ActorID   string    `json:"actor_id,omitempty"`
	ActorType string    `json:"actor_type,omitempty"`
	Speech    bool      `json:"speech,omitempty"`
	Draft     string    `json:"draft_text,omitempty"`
}

func (s *service) prewarmHTTP(w http.ResponseWriter, r *http.Request, o api.Scope) {
	if err := traffic.RequireLive(r.Context(), o.TenantID, o.UserID); err != nil {
		fail(w, err)
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	var in struct {
		Draft     *string `json:"draft_text"`
		Timestamp *int64  `json:"client_timestamp_ms"`
	}
	if decodeCallJSON(http.MaxBytesReader(w, r.Body, 64<<10), &in) != nil ||
		in.Draft == nil || len(*in.Draft) > maxDraftBytes || in.Timestamp == nil ||
		*in.Timestamp < 0 || !hands.ValidSessionID(r.PathValue("session_id")) {
		fail(w, api.ErrInvalid)
		return
	}
	q := prewarmRequest{Owner: o, SessionID: r.PathValue("session_id"), Draft: *in.Draft}
	if p, ok := appCaller(r.Context()); ok {
		q.ActorID = p.Actor
		q.ActorType = p.ActorType
	}
	if !s.allowSpeculation() || !s.ingressHints.Admit(o) {
		shedPrewarm(r.Context())
		w.WriteHeader(http.StatusNoContent)
		return
	}
	if err := s.forwardPrewarm(r.Context(), q); err != nil {
		workbenchError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *service) prewarmSpeech(ctx context.Context, session harness.Session) {
	if traffic.RequireLive(ctx, session.Owner.TenantID, session.Owner.UserID) != nil {
		return
	}
	if !s.allowSpeculation() || !s.ingressHints.Admit(session.Owner) {
		shedPrewarm(ctx)
		return
	}
	_ = s.forwardPrewarm(ctx, prewarmRequest{Owner: session.Owner, SessionID: session.ID, Speech: true})
}

func (s *service) forwardPrewarm(ctx context.Context, q prewarmRequest) error {
	if err := traffic.RequireLive(ctx, q.Owner.TenantID, q.Owner.UserID); err != nil {
		return err
	}
	ctx, stop := context.WithTimeout(ctx, 2*time.Second)
	defer stop()
	if s.brain == nil || s.roles.Harness {
		return s.localPrewarm(ctx, q)
	}
	caller := s.brain.Client
	if q.Speech && s.config.authorities[identity.Realtime] != nil {
		caller = caller.WithAuthority(s.config.authorities[identity.Realtime])
	}
	body, err := caller.Post(ctx, "Prewarm", q)
	if err != nil {
		return err
	}
	defer body.Close()
	_, err = io.Copy(io.Discard, io.LimitReader(body, 1024))
	return err
}

func (s *service) rpcPrewarm(w http.ResponseWriter, r *http.Request) {
	var q prewarmRequest
	if decodeCallJSON(http.MaxBytesReader(w, r.Body, 64<<10), &q) != nil {
		fail(w, api.ErrInvalid)
		return
	}
	caller := identity.Gateway
	if q.Speech {
		caller = identity.Realtime
	}
	if !s.verifyBrainCaller(r, caller) {
		callProblem(w, http.StatusUnauthorized, "invalid_service_identity")
		return
	}
	if err := s.localPrewarm(r.Context(), q); err != nil {
		workbenchError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, struct{}{})
}

func shedPrewarm(ctx context.Context) {
	for _, stage := range []string{"window", "memory", "computer"} {
		telemetry.RecordPrewarm(ctx, stage, "shed")
	}
}

func (s *service) stopPrewarm() { s.prewarms.Close() }

func (s *service) allowSpeculation() bool {
	return defcon.Current() < defcon.ShedLuxury && (s.budget == nil || s.budget.Allow())
}

func (s *service) admitRuntimeHint(ctx context.Context, o api.Scope) bool {
	if !s.allowSpeculation() || !s.runtimeHints.Admit(o) {
		return false
	}
	if s.cache == nil {
		return true
	}
	// A shared short lease coalesces requests reaching different replicas.
	key := ownerkeys.Prewarm(o)
	fast, stop := context.WithTimeout(ctx, 100*time.Millisecond)
	defer stop()
	return speculative.CacheOwnerValue(fast, s.cache, key, "1", speculative.Debounce, true)
}

func (s *service) localPrewarm(ctx context.Context, q prewarmRequest) error {
	if err := traffic.RequireLive(ctx, q.Owner.TenantID, q.Owner.UserID); err != nil {
		return err
	}
	if q.Owner.Validate() != nil || !hands.ValidSessionID(q.SessionID) || len(q.Draft) > maxDraftBytes || q.Speech && (q.Draft != "" || q.ActorID != "" || q.ActorType != "") {
		return api.ErrInvalid
	}
	if s.repo == nil || s.kernel == nil {
		return errWorkbenchUnavailable
	}
	session, err := s.repo.Get(ctx, q.Owner, q.SessionID)
	if err != nil {
		return err
	}
	if session.Owner != q.Owner || session.ID != q.SessionID {
		return api.ErrForbidden
	}
	if q.Speech && (session.Kind != harness.Primary || session.AppID != "") {
		return api.ErrForbidden
	}
	if session.AppID != "" {
		actor := api.Participant{ActorID: q.ActorID, ActorType: q.ActorType}
		ctx = api.WithInitiatingParticipant(ctx, actor)
	} else if q.ActorID != "" || q.ActorType != "" {
		return api.ErrForbidden
	}
	if err := store.AuthorizeSessionParticipant(ctx, s.repo, session); err != nil {
		return err
	}
	if !s.admitRuntimeHint(ctx, q.Owner) {
		shedPrewarm(ctx)
		return nil
	}
	p, specialist, err := s.kernel.PrewarmProfile(ctx, session)
	if err != nil {
		return err
	}
	session.AgentVersion = p.AgentVersion
	cfg := s.config.Speculative
	if err := cfg.defaults(); err != nil {
		return err
	}
	window := speculative.Stage{Name: "window", Run: func(task context.Context) (bool, error) {
		_, err := s.repo.Recall(task, session.Owner, session.ID)
		return err == nil, err
	}}
	memory := speculative.Stage{Name: "memory"}
	draft := strings.TrimSpace(q.Draft)
	if session.AppID == "" && utf8.RuneCountInString(draft) >= cfg.MinDraftChars {
		memory.Run = func(task context.Context) (bool, error) {
			return s.kernel.PrewarmMemory(task, session.Owner, session.ID, draft)
		}
	}
	computer := speculative.Stage{Name: "computer"}
	if session.AppID == "" && p.SandboxPolicy == registry.PersonalComputer && p.ComputerAccess &&
		(specialist || (speculative.IntentClassifier{}).Actionable(draft)) {
		computer.Run = func(task context.Context) (bool, error) {
			return s.wakeSpeculatively(task, session, cfg.SpeculativeHoldTTL)
		}
	}
	if !s.prewarms.Start(ctx, session.Owner, s.allowSpeculation, window, memory, computer) {
		shedPrewarm(ctx)
	}
	return nil
}
