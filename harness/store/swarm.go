package store

import (
	"context"
	"encoding/json"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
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

func (q *SwarmRequest) validate(r Run) error {
	if err := defcon.CheckWrite(); err != nil {
		return err
	}
	q.Children = append([]SwarmChild(nil), q.Children...)
	var cp map[string]json.RawMessage
	if !validID(q.GroupID) || strings.TrimSpace(q.ToolCallID) == "" || len(q.ToolCallID) > 256 || q.TimeoutAt.IsZero() || len(q.Children) == 0 || len(q.Children) > defcon.Current().Fanout(64) ||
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
			c.Session.Validate() != nil || keys[c.TaskKey] || sessions[c.Session.ID] || runs[c.Run.ID] || !validID(c.Session.ID) || !validID(c.Run.ID) ||
			c.Session.ID == r.SessionID || c.Run.ID == r.ID || c.Session.Owner != r.Owner || c.Session.ParentSessionID != r.SessionID ||
			c.Session.DotID != r.DotID || c.Session.Kind != harness.Task || !validID(c.Session.SpawnedFromEventID) || c.Run.ID == "" {
			return api.ErrInvalid
		}
		keys[c.TaskKey], sessions[c.Session.ID], runs[c.Run.ID] = true, true, true
		c.Run.Mode = harness.Queued
		child, err := newRun(c.Run)
		if err != nil {
			return err
		}
		if err = bindRunSession(&child, c.Session); err != nil {
			return err
		}
		child.DelegationKind = "spawn_swarm"
		child.AllocatedTokenBudget = c.MaxTokens
		c.Run = child
	}
	return nil
}
func validateSwarmOutput(step RunStep) error {
	_, validArtifact := api.ParseArtifactURI(step.SwarmDetailURI)
	if step.DelegatedDetailBytes < 0 || step.DelegatedSummaryChars < 0 || ((step.DelegatedDetailBytes != 0 || step.DelegatedSummaryChars != 0) && (step.Status != RunCompleted || step.SwarmSummary != "" || step.SwarmDetailURI != "" || step.SwarmDetailBytes != 0)) || step.SwarmDetailBytes < 0 || !utf8.ValidString(step.SwarmSummary) || len(step.SwarmSummary) > 4096 || len(step.SwarmDetailURI) > 2048 ||
		(step.SwarmDetailURI != "" && !validArtifact) {
		return api.ErrInvalid
	}
	return nil
}

type swarmMember struct {
	TaskKey   string    `json:"task_key"`
	AgentID   string    `json:"target_agent_id"`
	SessionID string    `json:"child_session_id"`
	RunID     string    `json:"child_run_id"`
	MaxTokens int64     `json:"max_token_budget"`
	Status    RunStatus `json:"status"`
	Summary   string    `json:"summary_text"`
	DetailURI string    `json:"detail_artifact_uri"`
}
type memorySwarm struct {
	completions         map[string]SwarmMemberTiming
	createdAt, joinedAt time.Time
	ID                  string        `json:"swarm_group_id"`
	ToolCallID          string        `json:"parent_tool_call_id"`
	Policy              string        `json:"join_policy"`
	Quorum              int           `json:"quorum_count"`
	Status              string        `json:"status"`
	Timeout             time.Time     `json:"timeout_at"`
	Members             []swarmMember `json:"members"`
	parent              string
	step                int
}
