package memstore

import (
	"bytes"
	"context"
	"encoding/json"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/lamp-agent/lampos/harness/security/ifc"
	"github.com/lamp-agent/lampos/harness/store/contracts"
)

func futureCheckpoint(raw json.RawMessage, origin string, input json.RawMessage) bool {
	if !bytes.Contains(raw, []byte(`"checkpoint_version"`)) {
		return false
	}
	var header struct {
		Version uint64 `json:"checkpoint_version"`
	}
	if json.Unmarshal(raw, &header) != nil || header.Version <= contracts.MaxRunCheckpointVersion {
		return false
	}
	var run struct {
		AnalysisOnly bool `json:"analysis_only"`
	}
	return header.Version != api.BriefingCheckpointVersion || origin != contracts.OriginProactiveEventBatch ||
		json.Unmarshal(input, &run) != nil || !run.AnalysisOnly
}

func (m *Memory) CheckRunCancellation(ctx context.Context, owner api.Scope, runID, sessionID, agentID string, epoch uint64) error {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	r, ok := m.runs[runID]
	h := m.sessions[sessionID]
	if !ok || h == nil || owner != r.Owner || sessionID != r.SessionID || agentID != h.session.AgentID || epoch == 0 || epoch > r.LeaseEpoch {
		return api.ErrForbidden
	}
	if r.Status == contracts.RunCanceled {
		return api.ErrRunCanceled
	}
	return nil
}

func (m *Memory) SaveTaint(ctx context.Context, claim contracts.Run, update ifc.State) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.checkStepLeaseLocked(ctx, claim); err != nil {
		return err
	}
	r := m.runs[claim.ID]
	state, err := r.TaintState.Merge(update)
	if err != nil {
		return err
	}
	if !time.Now().Before(r.LeaseExpiresAt) {
		return contracts.ErrStaleLeaseFence
	}
	r.TaintState = state
	m.runs[r.ID] = r
	return nil
}

// Live owners contribute to the optional cluster cap even when called with a
// user-bound context. Shadow admission counts only the dedicated owner.
func sameDispatchPool(ctx context.Context, owner api.Scope) bool {
	if contracts.WorkerCompartment(ctx).Class == traffic.DrillShadow {
		return contracts.MayWorkFor(ctx, owner)
	}
	c, err := traffic.ForOwner(owner.TenantID, owner.UserID)
	return err == nil && c.Class == traffic.Live
}
