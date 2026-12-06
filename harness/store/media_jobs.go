package store

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
)

// A parked run has no worker. Poll leases are independent from run leases.
type MediaJob struct {
	Operation, RunID, SessionID, AgentID, ToolCallID, Route, ProviderJobID string
	Owner                                                                  api.Scope
	AgentVersion, StepNo                                                   int
	PollToken                                                              string
	Attempts                                                               int
	CreatedAt                                                              time.Time
}
type MediaJobStore interface {
	ClaimMediaJob(context.Context, time.Duration) (*MediaJob, error)
	CheckMediaClaim(context.Context, MediaJob) error
	SettleMediaJob(context.Context, MediaJob, json.RawMessage, time.Duration) error
	MediaResult(context.Context, Run, string) (json.RawMessage, error)
}

func validMediaJob(j MediaJob, r Run, step RunStep) bool {
	return j.Owner == r.Owner && j.SessionID == r.SessionID && j.RunID == r.ID && api.ValidAgentID(j.AgentID) && j.AgentVersion > 0 && j.StepNo > 0 &&
		len(j.ToolCallID) > 0 && len(j.ToolCallID) <= 256 && api.ValidExternalID(j.Route) && len(j.Route) <= 128 &&
		j.ProviderJobID != "" && len(j.ProviderJobID) <= 256 && !strings.ContainsAny(j.ProviderJobID, "/:?#@% \t\n\r") &&
		j.Operation == api.ToolIdempotencyKey(r.ID, j.StepNo, j.ToolCallID) && step.PendingRemoteJobID == j.Operation && step.Status == RunWaitingRemoteJob && step.WakeAt.IsZero()
}
func validMediaSettle(raw json.RawMessage, delay time.Duration) bool {
	return (len(raw) == 0 && delay > 0 && delay <= 5*time.Minute) || (len(raw) > 0 && len(raw) <= 32<<10 && json.Valid(raw) && delay == 0)
}

type memoryMediaJob struct {
	MediaJob
	state      string
	result     json.RawMessage
	due, until time.Time
}

func (m *Memory) claimMediaLocked(j MediaJob) bool {
	v := m.mediaJobs[j.Operation]
	if v == nil || v.state != "PENDING" || v.PollToken != j.PollToken || v.Owner != j.Owner || v.RunID != j.RunID || j.PollToken == "" || !v.until.After(time.Now()) {
		return false
	}
	r := m.runs[v.RunID]
	return r.Status == RunWaitingRemoteJob && r.PendingRemoteJobID == v.Operation
}
func (m *Memory) ClaimMediaJob(ctx context.Context, ttl time.Duration) (*MediaJob, error) {
	if ttl < time.Second || ttl > 5*time.Minute {
		return nil, api.ErrInvalid
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	now := time.Now()
	var first *memoryMediaJob
	for _, v := range m.mediaJobs {
		if !mayWorkFor(ctx, v.Owner) {
			continue
		}
		r := m.runs[v.RunID]
		if v.state != "PENDING" || r.Status != RunWaitingRemoteJob || r.PendingRemoteJobID != v.Operation || v.due.After(now) || v.until.After(now) {
			continue
		}
		if first == nil || v.due.Before(first.due) || (v.due.Equal(first.due) && v.Operation < first.Operation) {
			first = v
		}
	}
	if first == nil {
		return nil, nil
	}
	first.PollToken = newID()
	first.Attempts++
	first.until = now.Add(ttl)
	j := first.MediaJob
	return &j, nil
}
func (m *Memory) CheckMediaClaim(ctx context.Context, j MediaJob) error {
	if !mayWorkFor(ctx, j.Owner) {
		return ErrStaleLeaseFence
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if !m.claimMediaLocked(j) {
		return ErrStaleLeaseFence
	}
	return nil
}
func (m *Memory) SettleMediaJob(ctx context.Context, j MediaJob, result json.RawMessage, delay time.Duration) error {
	if !mayWorkFor(ctx, j.Owner) {
		return ErrStaleLeaseFence
	}
	if !validMediaSettle(result, delay) {
		return api.ErrInvalid
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if !m.claimMediaLocked(j) {
		return ErrStaleLeaseFence
	}
	v := m.mediaJobs[j.Operation]
	v.PollToken = ""
	v.until = time.Time{}
	v.due = time.Now().Add(delay)
	if len(result) > 0 {
		v.result = bytes.Clone(result)
		v.state = "DONE"
		r := m.runs[j.RunID]
		r.Status = RunQueued
		m.storeStatusLocked(r)
	}
	return nil
}
func (m *Memory) MediaResult(ctx context.Context, r Run, key string) (json.RawMessage, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if _, err := m.leaseLocked(ctx, r); err != nil {
		return nil, err
	}
	v := m.mediaJobs[key]
	if v == nil || v.RunID != r.ID || v.Owner != r.Owner || v.SessionID != r.SessionID || v.state != "DONE" {
		return nil, ErrNotFound
	}
	return bytes.Clone(v.result), nil
}
