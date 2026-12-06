package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/quota"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/harness/swarm"
	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	"github.com/lamp-agent/lampos/providers"
)

type swarmTurnKey struct{}

type swarmStorage interface {
	store.SwarmStore
	store.SwarmBudgetStore
}

func (h *DynamicHarness) swarmEnabled() bool {
	_, stored := h.cfg.Durable.(swarmStorage)
	_, billed := h.cfg.Quota.(quota.SwarmLedger)
	return stored && billed && h.cfg.ChildGrant != nil && h.cfg.Agents != nil
}

type swarmBudget struct {
	Parent   quota.Scope        `json:"parent"`
	Children []quota.Allocation `json:"children"`
}

// One replica-level poller handles abandoned reservations and all terminal children,
// including late completions after a quorum or timeout already resumed the parent.
func (h *DynamicHarness) runSwarmAccounting(ctx context.Context, db store.SwarmBudgetStore, ledger quota.SwarmLedger) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for ctx.Err() == nil {
		jobs, err := db.PendingSwarmBudgets(ctx, 32)
		if err != nil && ctx.Err() == nil {
			h.cfg.Logger.Warn("swarm quota reconciliation unavailable", "error_kind", fmt.Sprintf("%T", err))
		}
		for _, j := range jobs {
			if ctx.Err() != nil {
				return
			}
			err = applySwarmBudget(ctx, ledger, j)
			if err == nil {
				err = db.AckSwarmBudget(ctx, j.GroupID, j.ChildRunID)
			}
			if err != nil && ctx.Err() == nil && !errors.Is(err, quota.ErrSwarmChildrenRunning) {
				h.cfg.Logger.Warn("swarm quota reconciliation deferred", "group_id", j.GroupID, "error_kind", fmt.Sprintf("%T", err))
			}
		}
		if len(jobs) == 32 {
			continue
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func applySwarmBudget(ctx context.Context, ledger quota.SwarmLedger, j store.SwarmBudgetWork) error {
	var b swarmBudget
	if err := json.Unmarshal(j.Payload, &b); err != nil {
		return err
	}
	if j.ChildRunID == "" {
		return ledger.AbortSwarm(ctx, b.Parent, j.GroupID, b.Children)
	}
	for _, a := range b.Children {
		if a.Run == j.ChildRunID {
			child := b.Parent
			child.Agent, child.Run = a.Agent, a.Run
			return ledger.SettleSwarmChild(ctx, child, b.Parent.Run)
		}
	}
	return api.ErrInvalid
}

func swarmDefinition(max int, targets []string) providers.ToolDefinition {
	return providers.ToolDefinition{Name: "spawn_swarm", Description: "Delegate independent tasks to specialist Agents in parallel and resume with their results. Valid targets: " + strings.Join(targets, ", ") + ".", Parameters: swarm.Schema(max)}
}

func (s *runStep) spawnSwarm(ctx context.Context, call providers.ToolCall, originID string) (swarmErr error) {
	db, ok := s.h.cfg.Durable.(swarmStorage)
	if !ok || s.h.cfg.ChildGrant == nil || s.h.cfg.Agents == nil || !s.h.canDelegate(s.session) || ctx.Value(swarmTurnKey{}) != true {
		return s.toolError(ctx, call, api.ErrForbidden)
	}
	group := dispatchID("swarm", s.run.ID, s.c.ToolIntent.Key)
	if len(s.c.SwarmResult) > 0 {
		var result struct {
			ID      string `json:"swarm_group_id"`
			Members []struct {
				Run    string `json:"child_run_id"`
				Agent  string `json:"target_agent_id"`
				Status string `json:"status"`
			} `json:"members"`
		}
		if json.Unmarshal(s.c.SwarmResult, &result) != nil || result.ID != group {
			return errInvalidCheckpoint
		}
		if telemetry.Enabled() {
			resumed, span := s.resumeSwarm(ctx, group)
			ctx = resumed
			defer func() { telemetry.End(span, swarmErr) }()
		}
		for _, member := range result.Members {
			switch store.RunStatus(member.Status) {
			case store.RunCompleted, store.RunFailed, store.RunCanceled, store.RunQuarantined, store.RunCompletedSuppressed:
				if err := s.settleSwarmChild(ctx, s.run.ID, member.Run, member.Agent); err != nil && !errors.Is(err, quota.ErrSwarmChildrenRunning) {
					return fmt.Errorf("%w: settle child allocation: %w", errCheckpointIO, err)
				}
			}
		}
		resultBytes, err := s.specialistSwarmResults(ctx, s.c.SwarmResult)
		if err != nil {
			return err
		}
		if err := observeIFCOutput(ctx, call.Name, resultBytes); err != nil {
			return err
		}
		s.c.SwarmResult = nil
		return s.finishTool(ctx, call, resultBytes, activity{})
	}
	var input swarm.Request
	if err := parseArgs(call.Arguments, &input); err != nil {
		return s.toolError(ctx, call, err)
	}
	if err := input.Validate(defcon.Current().Fanout(s.h.cfg.MaxSwarmFanout)); err != nil {
		return s.toolError(ctx, call, err)
	}
	if err := s.h.checkAgentRevision(ctx, s.session, s.profile); err != nil {
		return err
	}
	origin := harness.SessionEvent{ID: originID, Seq: s.c.OriginSeq, Owner: s.run.Owner, DotID: s.session.DotID, SessionID: s.session.ID}
	req := store.SwarmRequest{GroupID: group, ToolCallID: call.ID, Policy: input.Policy, Quorum: input.Quorum, TimeoutAt: time.Now().UTC().Add(time.Duration(input.TimeoutSec) * time.Second)}
	var allocations []quota.Allocation
	for _, task := range input.Tasks {
		child, allocation, err := s.swarmChild(ctx, origin, group, task)
		if err != nil {
			return s.toolError(ctx, call, err)
		}
		req.Children = append(req.Children, child)
		allocations = append(allocations, allocation)
	}
	var err error
	req.Checkpoint, err = json.Marshal(s.c)
	if err != nil {
		return err
	}
	ledger, ok := s.h.cfg.Quota.(quota.SwarmLedger)
	if !ok {
		return api.ErrForbidden
	}
	billing := quota.Scope{Tenant: s.run.Owner.TenantID, User: s.run.Owner.UserID, App: s.session.AppID, Agent: s.profile.AgentID, Run: s.run.ID, CreatedAt: s.run.CreatedAt}
	limits := s.h.cfg.QuotaLimits
	if m := meter(ctx); m != nil {
		billing, limits = m.scope, m.limits
	} else if s.session.AppID != "" && s.in.Participant != nil && s.in.Participant.ActorType == "HUMAN" {
		billing.User = s.in.Participant.ActorID
	}
	payload, err := json.Marshal(swarmBudget{Parent: billing, Children: allocations})
	if err != nil {
		return err
	}
	if err = db.RecordSwarmBudget(ctx, s.run, group, payload); err != nil {
		if errors.Is(err, api.ErrConflict) {
			return s.toolError(ctx, call, err)
		}
		return fmt.Errorf("%w: persist swarm quota intent: %w", errCheckpointIO, err)
	}
	if err = ledger.ReserveSwarm(ctx, billing, limits, group, allocations); err != nil {
		if errors.Is(err, api.ErrConflict) || errors.Is(err, api.ErrInvalid) {
			return s.toolError(ctx, call, err)
		}
		if errors.Is(err, api.ErrQuotaExceeded) {
			return err
		}
		// The ledger may have accepted the hold before its reply was lost.
		// Retry the same fenced ticket instead of failing an otherwise valid run.
		return fmt.Errorf("%w: reserve swarm allocation: %w", errCheckpointIO, err)
	}
	err = db.StartSwarm(store.WithDispatchLimits(ctx, s.h.cfg.MaxWorkers, s.h.cfg.QueueCapacity), s.run, req)
	if err != nil {
		if errors.Is(err, store.ErrStaleLeaseFence) {
			return err
		}
		if errors.Is(err, api.ErrConflict) || errors.Is(err, api.ErrForbidden) || errors.Is(err, api.ErrInvalid) {
			if rollback := ledger.AbortSwarm(ctx, billing, group, allocations); rollback != nil {
				return fmt.Errorf("%w: abort swarm hold: %w", errCheckpointIO, rollback)
			}
			return s.toolError(ctx, call, err)
		}
		return fmt.Errorf("%w: persist swarm: %w", errCheckpointIO, err)
	}
	// The SQL fence released this claim. The scheduler will stop this worker
	// immediately, even when a very fast group has already requeued the parent.
	for _, child := range req.Children {
		recordDelegation(ctx, s.run.ID, child.Run.ID, child.Session.AgentID, "spawn_swarm", child.MaxTokens)
	}
	s.run.Status = store.RunWaitingSubagents
	s.run.LeaseOwner = ""
	s.run.LeaseExpiresAt = time.Time{}
	s.run.Checkpoint = req.Checkpoint
	s.run.CheckpointStep++
	s.h.scheduler.Wake()
	return nil
}

func (s *runStep) swarmChild(ctx context.Context, origin harness.SessionEvent, group string, t swarm.Task) (store.SwarmChild, quota.Allocation, error) {
	var none store.SwarmChild
	var alloc quota.Allocation
	child, err := harness.Spawn(s.session, origin, dispatchID("swarm-session", group, t.Key))
	if err != nil {
		return none, alloc, err
	}
	target, err := s.h.delegationToolTarget(ctx, &child, s.profile, t.Agent, "spawn_swarm", true)
	if err != nil {
		return none, alloc, err
	}
	req := SpawnRequest{TargetAgentID: t.Agent, Task: t.Prompt, Input: t.Input, Mode: harness.Immediate}
	if err = s.h.prepareDelegation(ctx, s.session, s.profile, target, &req); err != nil {
		return none, alloc, err
	}
	req.Overrides, err = delegatedOverrides(target, s.profile, t.Agent, RunOverrides{MaxRunTokens: &t.MaxTokens})
	if err != nil {
		return none, alloc, err
	}
	profile, err := narrowAgent(target, req.Overrides)
	if err != nil {
		return none, alloc, err
	}
	ceiling, err := json.Marshal(req.Overrides)
	if err != nil {
		return none, alloc, err
	}
	child.DelegationCeiling = string(ceiling)
	r, err := s.h.delegatedRun(ctx, s.session, child, req, profile, store.Run{}, s.run.ID)
	if err != nil {
		return none, alloc, err
	}
	alloc = quota.Allocation{Run: r.ID, Agent: child.AgentID, Tokens: t.MaxTokens, AgentDaily: tighter(target.QuotaLimits.AgentDailyTokens, s.h.cfg.QuotaLimits.AgentDailyTokens)}
	return store.SwarmChild{TaskKey: t.Key, Session: child, Run: r, MaxTokens: t.MaxTokens}, alloc, nil
}

func (s *runStep) swarmOutput(ctx context.Context, delta *store.RunStep) error {
	db, ok := s.h.cfg.Durable.(store.SwarmStore)
	if !ok {
		return nil
	}
	member, err := db.IsSwarmMember(ctx, s.run.Owner, s.run.ID)
	if err != nil {
		return fmt.Errorf("%w: lookup swarm member: %w", errCheckpointIO, err)
	}
	if !member {
		return nil
	}
	for _, e := range delta.Events {
		if e.Role != api.Assistant || e.Modality != api.Text {
			continue
		}
		delta.SwarmSummary = swarm.Summary(e.Text)
		if len(e.Text) > 4096 {
			if s.h.cfg.Artifacts == nil {
				return errors.New("swarm detail artifact storage unavailable")
			}
			ref, err := s.h.cfg.Artifacts.Put(ctx, s.run.Owner, s.run.ParentSessionID, "text/plain", []byte(e.Text))
			if err != nil {
				return fmt.Errorf("%w: publish swarm detail: %w", errCheckpointIO, err)
			}
			delta.SwarmDetailURI = ref.URI
			delta.SwarmDetailBytes = int64(len(e.Text))
		}
	}
	return nil
}

func (s *runStep) settleSwarmChild(ctx context.Context, parentID, run, agent string) error {
	ledger, ok := s.h.cfg.Quota.(quota.SwarmLedger)
	if !ok {
		return api.ErrForbidden
	}
	billing := quota.Scope{Tenant: s.run.Owner.TenantID, User: s.run.Owner.UserID, App: s.session.AppID, Run: run, Agent: agent}
	if s.session.AppID != "" && s.in.Participant != nil && s.in.Participant.ActorType == "HUMAN" {
		billing.User = s.in.Participant.ActorID
	}
	return ledger.SettleSwarmChild(ctx, billing, parentID)
}
