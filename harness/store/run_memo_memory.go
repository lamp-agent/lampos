package store

import (
	"bytes"
	"context"
	"encoding/json"

	"github.com/lamp-agent/lampos/api"
)

func (m *Memory) checkStepLeaseLocked(ctx context.Context, claim Run) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	locked, err := m.leaseLocked(ctx, claim)
	if err != nil {
		return err
	}
	if h := m.sessions[locked.SessionID]; h == nil || h.archived {
		return ErrStaleLeaseFence
	}
	if locked.CheckpointStep != claim.CheckpointStep {
		return api.ErrConflict
	}
	return nil
}

func (m *Memory) BeginInnerCall(ctx context.Context, claim Run, call InnerCall) (InnerCallResult, bool, error) {
	fp := InnerCallFingerprint(call)
	if fp == "" {
		return InnerCallResult{}, false, api.ErrInvalid
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.checkStepLeaseLocked(ctx, claim); err != nil {
		return InnerCallResult{}, false, err
	}
	group := innerMemoGroup{claim.ID, call.ModelStep, call.OuterCallID}
	records := m.innerCalls[group]
	if call.Index <= len(records) {
		record := &records[call.Index-1]
		if fp != record.fingerprint {
			return InnerCallResult{}, false, api.ErrConflict
		}
		if record.retryAuthorized {
			record.retryAuthorized = false
			record.dispatchEpoch = claim.LeaseEpoch
			return InnerCallResult{}, true, nil
		}
		return InnerCallResult{Output: bytes.Clone(record.result.Output), IsError: record.result.IsError}, false, nil
	}
	if call.Index != len(records)+1 || (len(records) > 0 && records[len(records)-1].result.Output == nil) {
		return InnerCallResult{}, false, api.ErrConflict
	}
	if m.innerCalls == nil {
		m.innerCalls = make(map[innerMemoGroup][]innerMemoRecord)
	}
	m.innerCalls[group] = append(records, innerMemoRecord{fingerprint: fp, effectClass: call.SideEffectClass, dispatchEpoch: claim.LeaseEpoch})
	return InnerCallResult{}, true, nil
}

func (m *Memory) CompleteInnerCall(ctx context.Context, claim Run, call InnerCall, output json.RawMessage, isError bool) error {
	fp := InnerCallFingerprint(call)
	if fp == "" || !validInnerOutput(output) {
		return api.ErrInvalid
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.checkStepLeaseLocked(ctx, claim); err != nil {
		return err
	}
	records := m.innerCalls[innerMemoGroup{claim.ID, call.ModelStep, call.OuterCallID}]
	if call.Index > len(records) || records[call.Index-1].fingerprint != fp {
		return api.ErrConflict
	}
	record := &records[call.Index-1]
	if record.result.Output != nil {
		if isError != record.result.IsError || !bytes.Equal(record.result.Output, output) {
			return api.ErrConflict
		}
		return nil
	}
	if record.retryAuthorized || (record.effectClass == string(api.ExternalMutation) && record.dispatchEpoch != claim.LeaseEpoch && !rejectedInnerReceipt(m.runs[claim.ID], call, output, isError)) {
		return api.ErrConflict
	}
	size := len(output)
	for _, r := range records {
		size += len(r.result.Output)
	}
	if size > maxInnerBytes {
		return api.ErrInvalid
	}
	record.result = InnerCallResult{Output: bytes.Clone(output), IsError: isError}
	return nil
}

func (m *Memory) CheckInnerCallCount(ctx context.Context, claim Run, modelStep int, outerCallID string, count int) error {
	if !validInnerGroup(modelStep, outerCallID) || count < 0 || count > maxInnerCalls {
		return api.ErrInvalid
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	if err := m.checkStepLeaseLocked(ctx, claim); err != nil {
		return err
	}
	records := m.innerCalls[innerMemoGroup{claim.ID, modelStep, outerCallID}]
	if count != len(records) || (count > 0 && records[count-1].result.Output == nil) {
		return api.ErrConflict
	}
	return nil
}

// Called only under the waiting run's scoped approval lock, after validating
// the approval checkpoint. Only the exact pending final mutation can be retried.
func (m *Memory) rearmInnerCallLocked(runID string, modelStep int, outerID string, index int, fingerprint string) error {
	group := innerMemoGroup{runID, modelStep, outerID}
	records := m.innerCalls[group]
	if index <= 0 || index != len(records) {
		return api.ErrConflict
	}
	last := &records[index-1]
	if last.effectClass != string(api.ExternalMutation) || last.fingerprint != fingerprint || last.result.Output != nil || last.retryAuthorized {
		return api.ErrConflict
	}
	last.retryAuthorized = true
	return nil
}
