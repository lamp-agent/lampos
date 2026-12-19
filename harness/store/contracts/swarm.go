package contracts

import (
	"context"
	"encoding/json"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
)

type SwarmStore interface {
	StartSwarm(context.Context, Run, SwarmRequest) error
	IsSwarmMember(context.Context, api.Scope, string) (bool, error)
}

type SwarmChild struct {
	TaskKey   string
	Session   harness.Session
	Run       Run
	MaxTokens int64
}

type SwarmRequest struct {
	parentVersion               int
	GroupID, ToolCallID, Policy string
	Quorum                      int
	TimeoutAt                   time.Time
	Checkpoint                  json.RawMessage
	Children                    []SwarmChild
}

// ParentVersion returns the revision observed in the validated checkpoint.
func (q SwarmRequest) ParentVersion() int { return q.parentVersion }

func (q *SwarmRequest) Validate(r Run, maxChildren int) error {
	q.Children = append([]SwarmChild(nil), q.Children...)
	var cp map[string]json.RawMessage
	if !ValidID(q.GroupID) || strings.TrimSpace(q.ToolCallID) == "" || len(q.ToolCallID) > 256 || q.TimeoutAt.IsZero() || len(q.Children) == 0 || len(q.Children) > maxChildren ||
		json.Unmarshal(q.Checkpoint, &cp) != nil || cp == nil || cp["swarm_result"] != nil {
		return api.ErrInvalid
	}
	if json.Unmarshal(cp["agent_version"], &q.parentVersion) != nil || q.parentVersion <= 0 {
		return api.ErrInvalid
	}
	if q.Policy == "ALL" {
		q.Quorum = len(q.Children)
	} else if q.Policy != "QUORUM" || q.Quorum < 1 || q.Quorum > len(q.Children) {
		return api.ErrInvalid
	}
	keys, sessions, runs := map[string]bool{}, map[string]bool{}, map[string]bool{}
	for i := range q.Children {
		c := &q.Children[i]
		if strings.TrimSpace(c.TaskKey) == "" || len(c.TaskKey) > 128 || c.MaxTokens <= 0 ||
			c.Session.Validate() != nil || keys[c.TaskKey] || sessions[c.Session.ID] || runs[c.Run.ID] || !ValidID(c.Session.ID) || !ValidID(c.Run.ID) ||
			c.Session.ID == r.SessionID || c.Run.ID == r.ID || c.Session.Owner != r.Owner || c.Session.ParentSessionID != r.SessionID ||
			c.Session.DotID != r.DotID || c.Session.Kind != harness.Task || !ValidID(c.Session.SpawnedFromEventID) || c.Run.ID == "" {
			return api.ErrInvalid
		}
		keys[c.TaskKey], sessions[c.Session.ID], runs[c.Run.ID] = true, true, true
		c.Run.Mode = harness.Queued
		child, err := NewRun(c.Run)
		if err != nil {
			return err
		}
		if err = BindRunSession(&child, c.Session); err != nil {
			return err
		}
		child.DelegationKind = "spawn_swarm"
		child.AllocatedTokenBudget = c.MaxTokens
		c.Run = child
	}
	return nil
}

func ValidateSwarmOutput(step RunStep) error {
	_, validArtifact := api.ParseArtifactURI(step.SwarmDetailURI)
	if step.DelegatedDetailBytes < 0 || step.DelegatedSummaryChars < 0 || ((step.DelegatedDetailBytes != 0 || step.DelegatedSummaryChars != 0) && (step.Status != RunCompleted || step.SwarmSummary != "" || step.SwarmDetailURI != "" || step.SwarmDetailBytes != 0)) || step.SwarmDetailBytes < 0 || !utf8.ValidString(step.SwarmSummary) || len(step.SwarmSummary) > 4096 || len(step.SwarmDetailURI) > 2048 ||
		(step.SwarmDetailURI != "" && !validArtifact) {
		return api.ErrInvalid
	}
	return nil
}

type SwarmBudgetWork struct {
	GroupID    string
	ChildRunID string
	Payload    json.RawMessage
}

// Empty ChildRunID releases an allocation whose parent left the dispatch step
// before committing the group. The ledger operation is idempotent and precedes Ack.
type SwarmBudgetStore interface {
	RecordSwarmBudget(context.Context, Run, string, json.RawMessage) error
	PendingSwarmBudgets(context.Context, int) ([]SwarmBudgetWork, error)
	AckSwarmBudget(context.Context, string, string) error
}

func ValidBudget(g string, p json.RawMessage) bool {
	return ValidID(g) && len(p) > 0 && len(p) <= 64<<10 && p[0] == '{' && json.Valid(p)
}
