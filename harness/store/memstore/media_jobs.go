package memstore

import (
	"bytes"
	"context"
	"encoding/json"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/store/contracts"
)

type memoryMediaJob struct {
	contracts.MediaJob
	state      string
	result     json.RawMessage
	due, until time.Time
}

func (m *Memory) claimMediaLocked(j contracts.MediaJob) bool {
	v := m.mediaJobs[j.Operation]
	if v == nil || v.state != "PENDING" || v.PollToken != j.PollToken || v.Owner != j.Owner || v.RunID != j.RunID || j.PollToken == "" || !v.until.After(time.Now()) {
		return false
	}
	r := m.runs[v.RunID]
	return r.Status == contracts.RunWaitingRemoteJob && r.PendingRemoteJobID == v.Operation
}

func (m *Memory) ClaimMediaJob(ctx context.Context, ttl time.Duration) (*contracts.MediaJob, error) {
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
		if !contracts.MayWorkFor(ctx, v.Owner) {
			continue
		}
		r := m.runs[v.RunID]
		if v.state != "PENDING" || r.Status != contracts.RunWaitingRemoteJob || r.PendingRemoteJobID != v.Operation || v.due.After(now) || v.until.After(now) {
			continue
		}
		if first == nil || v.due.Before(first.due) || (v.due.Equal(first.due) && v.Operation < first.Operation) {
			first = v
		}
	}
	if first == nil {
		return nil, nil
	}
	first.PollToken = contracts.NewID()
	first.Attempts++
	first.until = now.Add(ttl)
	j := first.MediaJob
	return &j, nil
}

func (m *Memory) CheckMediaClaim(ctx context.Context, j contracts.MediaJob) error {
	if !contracts.MayWorkFor(ctx, j.Owner) {
		return contracts.ErrStaleLeaseFence
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if !m.claimMediaLocked(j) {
		return contracts.ErrStaleLeaseFence
	}
	return nil
}

func (m *Memory) SettleMediaJob(ctx context.Context, j contracts.MediaJob, result json.RawMessage, delay time.Duration) error {
	if !contracts.MayWorkFor(ctx, j.Owner) {
		return contracts.ErrStaleLeaseFence
	}
	if !contracts.ValidMediaSettle(result, delay) {
		return api.ErrInvalid
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if !m.claimMediaLocked(j) {
		return contracts.ErrStaleLeaseFence
	}
	v := m.mediaJobs[j.Operation]
	v.PollToken = ""
	v.until = time.Time{}
	v.due = time.Now().Add(delay)
	if len(result) > 0 {
		v.result = bytes.Clone(result)
		v.state = "DONE"
		r := m.runs[j.RunID]
		r.Status = contracts.RunQueued
		m.storeStatusLocked(r)
	}
	return nil
}

func (m *Memory) MediaResult(ctx context.Context, r contracts.Run, key string) (json.RawMessage, error) {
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
		return nil, contracts.ErrNotFound
	}
	return bytes.Clone(v.result), nil
}
