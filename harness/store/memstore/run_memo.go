package memstore

import (
	"bytes"
	"context"
	"encoding/json"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/store/contracts"
)

type innerMemoGroup struct {
	runID     string
	modelStep int
	outerID   string
}

func (m *Memory) checkStepLeaseLocked(ctx context.Context, claim contracts.Run) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	locked, err := m.leaseLocked(ctx, claim)
	if err != nil {
		return err
	}
	if h := m.sessions[locked.SessionID]; h == nil || h.archived {
		return contracts.ErrStaleLeaseFence
	}
	if locked.CheckpointStep != claim.CheckpointStep {
		return api.ErrConflict
	}
	return nil
}

func (m *Memory) BeginInnerCall(ctx context.Context, claim contracts.Run, call contracts.InnerCall) (contracts.InnerCallResult, bool, error) {
	fp := contracts.InnerCallFingerprint(call)
	if fp == "" {
		return contracts.InnerCallResult{}, false, api.ErrInvalid
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.checkStepLeaseLocked(ctx, claim); err != nil {
		return contracts.InnerCallResult{}, false, err
	}
	group := innerMemoGroup{claim.ID, call.ModelStep, call.OuterCallID}
	records := m.innerCalls[group]
	if call.Index <= len(records) {
		record := &records[call.Index-1]
		if fp != record.Fingerprint {
			return contracts.InnerCallResult{}, false, api.ErrConflict
		}
		if record.RetryAuthorized {
			record.RetryAuthorized = false
			record.DispatchEpoch = claim.LeaseEpoch
			return contracts.InnerCallResult{}, true, nil
		}
		return contracts.InnerCallResult{Output: bytes.Clone(record.Result.Output), IsError: record.Result.IsError}, false, nil
	}
	if call.Index != len(records)+1 || (len(records) > 0 && records[len(records)-1].Result.Output == nil) {
		return contracts.InnerCallResult{}, false, api.ErrConflict
	}
	if m.innerCalls == nil {
		m.innerCalls = make(map[innerMemoGroup][]contracts.InnerMemoRecord)
	}
	m.innerCalls[group] = append(records, contracts.InnerMemoRecord{Fingerprint: fp, EffectClass: call.SideEffectClass, DispatchEpoch: claim.LeaseEpoch})
	return contracts.InnerCallResult{}, true, nil
}

func (m *Memory) CompleteInnerCall(ctx context.Context, claim contracts.Run, call contracts.InnerCall, output json.RawMessage, isError bool) error {
	fp := contracts.InnerCallFingerprint(call)
	if fp == "" || !contracts.ValidInnerOutput(output) {
		return api.ErrInvalid
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.checkStepLeaseLocked(ctx, claim); err != nil {
		return err
	}
	records := m.innerCalls[innerMemoGroup{claim.ID, call.ModelStep, call.OuterCallID}]
	if call.Index > len(records) || records[call.Index-1].Fingerprint != fp {
		return api.ErrConflict
	}
	record := &records[call.Index-1]
	if record.Result.Output != nil {
		if isError != record.Result.IsError || !bytes.Equal(record.Result.Output, output) {
			return api.ErrConflict
		}
		return nil
	}
	if record.RetryAuthorized || (record.EffectClass == string(api.ExternalMutation) && record.DispatchEpoch != claim.LeaseEpoch && !contracts.RejectedInnerReceipt(m.runs[claim.ID], call, output, isError)) {
		return api.ErrConflict
	}
	size := len(output)
	for _, r := range records {
		size += len(r.Result.Output)
	}
	if size > contracts.MaxInnerBytes {
		return api.ErrInvalid
	}
	record.Result = contracts.InnerCallResult{Output: bytes.Clone(output), IsError: isError}
	return nil
}

func (m *Memory) CheckInnerCallCount(ctx context.Context, claim contracts.Run, modelStep int, outerCallID string, count int) error {
	if !contracts.ValidInnerGroup(modelStep, outerCallID) || count < 0 || count > contracts.MaxInnerCalls {
		return api.ErrInvalid
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	if err := m.checkStepLeaseLocked(ctx, claim); err != nil {
		return err
	}
	records := m.innerCalls[innerMemoGroup{claim.ID, modelStep, outerCallID}]
	if count != len(records) || (count > 0 && records[count-1].Result.Output == nil) {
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
	if last.EffectClass != string(api.ExternalMutation) || last.Fingerprint != fingerprint || last.Result.Output != nil || last.RetryAuthorized {
		return api.ErrConflict
	}
	last.RetryAuthorized = true
	return nil
}
