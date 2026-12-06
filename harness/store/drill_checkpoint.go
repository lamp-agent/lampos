package store

import (
	"context"
	"encoding/json"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/security/ifc"
)

// The public drill routes expose only Dot turns, app room ingress, and their
// history and journals. Their isolated loopback workers share this bounded
// checkpoint. A checkpoint can only be opened as its original compartment.
const MaxDrillCheckpointBytes = 16 << 20

type drillCheckpoint struct {
	Compartment traffic.Compartment
	Primary     string
	Sessions    []drillSession
	Runs        []drillRun
	Usage       []drillUsage
	Webhooks    []drillWebhookReceipt `json:",omitempty"`
}
type drillSession struct {
	Session    harness.Session
	Events     []harness.SessionEvent
	Stream     []RunEvent
	Ingress    map[string]drillIngress
	Queue      []string
	QueueItems map[string]QueueItem
	Tools      []traffic.ToolReceipt
}
type drillIngress struct {
	Receipt IngressReceipt
	Digest  [32]byte
}
type drillRun struct {
	Run                          Run
	Input, Overrides, Checkpoint json.RawMessage
	Taint                        ifc.State
	Version, BotHopCount         int
	SelfUsage, SubtreeUsage      api.RunUsage
}
type drillUsage struct {
	RunID     string
	Operation [32]byte
	Usage     api.RunUsage
}

// DrillActivity inspects small in-memory heads. A nil scheduler claim can
// still append a quarantine transition to the journal.
func (m *Memory) DrillActivity() (journal uint64, pending bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	for _, h := range m.sessions {
		journal += uint64(len(h.stream))
	}
	for _, r := range m.runs {
		if drillRunPending(r.Status) {
			return journal, true
		}
	}
	return journal, false
}

func drillRunPending(s RunStatus) bool {
	return s == RunQueued || s == RunRunning || s == RunWaitingTimer || s == RunWaitingRemoteJob
}

// DrillCheckpoint takes one consistent snapshot. Idle indicates the public
// worker has no queued or executing turns that still need its local grant.
func (m *Memory) DrillCheckpoint(c traffic.Compartment) (data []byte, idle bool, err error) {
	if c.Class != traffic.DrillShadow || c.Validate() != nil {
		return nil, false, api.ErrForbidden
	}
	owner := api.Scope{TenantID: c.TenantID, UserID: c.UserID}
	m.mu.RLock()
	defer m.mu.RUnlock()
	snapshot := drillCheckpoint{Compartment: c, Primary: m.primaries[owner], Webhooks: m.drillWebhooks}
	for _, h := range m.sessions {
		if h.session.Owner != owner || h.session.AgentID != api.DefaultAgentID || h.session.AppID != "" && h.session.AppID != c.AppID {
			return nil, false, api.ErrForbidden
		}
		entry := drillSession{Session: h.session, Events: h.events, Stream: h.stream, Queue: h.queue, QueueItems: h.queueItems}
		if len(h.ingress) > 0 {
			entry.Ingress = make(map[string]drillIngress, len(h.ingress))
		}
		for id, item := range h.ingress {
			entry.Ingress[id] = drillIngress{item.receipt, item.hash}
		}
		if h.drill != nil {
			for _, r := range h.drill.calls {
				entry.Tools = append(entry.Tools, r)
			}
		}
		snapshot.Sessions = append(snapshot.Sessions, entry)
	}
	idle = true
	for _, id := range m.runOrder {
		r := m.runs[id]
		if r.Owner != owner {
			return nil, false, api.ErrForbidden
		}
		if drillRunPending(r.Status) {
			idle = false
		}
		snapshot.Runs = append(snapshot.Runs, drillRun{Run: r, Input: r.Input, Overrides: r.Overrides, Checkpoint: r.Checkpoint, Taint: r.TaintState, Version: r.AgentVersion, BotHopCount: r.BotHopCount, SelfUsage: r.SelfUsage, SubtreeUsage: r.SubtreeUsage})
	}
	for key, u := range m.usageReceipts {
		snapshot.Usage = append(snapshot.Usage, drillUsage{key.runID, key.operation, u})
	}
	data, err = json.Marshal(snapshot)
	if len(data) > MaxDrillCheckpointBytes {
		return nil, false, api.ErrQuotaExceeded
	}
	return data, idle, err
}

// OpenDrillCheckpoint creates an isolated repository, including a new catalog.
// Restoring a damaged or foreign checkpoint never mutates a serving repository.
func OpenDrillCheckpoint(ctx context.Context, c traffic.Compartment, data []byte) (*Memory, error) {
	if bound, ok := traffic.FromContext(ctx); !ok || bound != c || c.Class != traffic.DrillShadow || c.Validate() != nil {
		return nil, api.ErrForbidden
	}
	m := NewMemory()
	m.captureSharedDrillWebhooks(c)
	if len(data) == 0 {
		return m, nil
	}
	var snap drillCheckpoint
	if len(data) > MaxDrillCheckpointBytes || json.Unmarshal(data, &snap) != nil || snap.Compartment != c {
		return nil, api.ErrForbidden
	}
	owner := api.Scope{TenantID: c.TenantID, UserID: c.UserID}
	for _, entry := range snap.Sessions {
		s := entry.Session
		if s.Owner != owner || s.ValidateIdentity() != nil || s.AgentID != api.DefaultAgentID || s.AppID != "" && s.AppID != c.AppID || (s.Kind == harness.Primary) != (s.ID == snap.Primary) || m.sessions[s.ID] != nil || uint64(len(entry.Events)) != s.LastSeq {
			return nil, api.ErrForbidden
		}
		h := newHistory(s)
		h.events, h.stream, h.queue, h.queueItems = entry.Events, entry.Stream, entry.Queue, entry.QueueItems
		for i, ev := range h.events {
			if ev.Owner != owner || ev.SessionID != s.ID || ev.DotID != s.DotID || ev.Seq != uint64(i+1) {
				return nil, api.ErrForbidden
			}
			m.byEvent[ev.ID] = ev
			if ev.Modality == api.Summary {
				h.coverage = ev.CoveredThrough
				h.summaryIndexes = append(h.summaryIndexes, i)
			}
		}
		if len(entry.Ingress) > 0 {
			h.ingress = make(map[string]memoryIngressReceipt, len(entry.Ingress))
		}
		for id, item := range entry.Ingress {
			if item.Receipt.SessionID != s.ID {
				return nil, api.ErrForbidden
			}
			h.ingress[id] = memoryIngressReceipt{item.Receipt, item.Digest}
		}
		if len(entry.Tools) > 0 {
			h.drill = &drillHistory{calls: make(map[drillToolKey]traffic.ToolReceipt)}
		}
		for _, r := range entry.Tools {
			if r.Compartment != c || r.SessionID != s.ID {
				return nil, api.ErrForbidden
			}
			h.drill.calls[drillToolKey{r.RunID, r.OperationID}] = r
			h.drill.bytes += len(r.Arguments) + len(r.Result)
		}
		m.sessions[s.ID] = h
	}
	if snap.Primary != "" {
		if s := m.sessions[snap.Primary]; s == nil || s.session.Kind != harness.Primary {
			return nil, api.ErrForbidden
		}
		m.primaries[owner] = snap.Primary
		if err := m.AgentRegistry().WithSessionBinding(ctx, owner, api.DefaultAgentID, func(registry.Definition, registry.Binding, int) (string, error) { return snap.Primary, nil }); err != nil {
			return nil, err
		}
	}
	m.runs = make(map[string]Run, len(snap.Runs))
	for _, v := range snap.Runs {
		r := v.Run
		h := m.sessions[r.SessionID]
		if h == nil || h.session.DotID != r.DotID || !validID(r.ID) || v.Taint.Validate() != nil {
			return nil, api.ErrForbidden
		}
		r.Owner, r.agentID, r.AgentVersion, r.BotHopCount = owner, h.session.AgentID, v.Version, v.BotHopCount
		r.Input, r.Overrides, r.Checkpoint = v.Input, v.Overrides, v.Checkpoint
		r.TaintState, r.SelfUsage, r.SubtreeUsage = v.Taint, v.SelfUsage, v.SubtreeUsage
		m.runs[r.ID] = r
		m.runOrder = append(m.runOrder, r.ID)
	}
	m.usageReceipts = make(map[runUsageKey]api.RunUsage, len(snap.Usage))
	for _, u := range snap.Usage {
		m.usageReceipts[runUsageKey{u.RunID, u.Operation}] = u.Usage
	}
	if err := m.restoreDrillWebhooks(c, snap.Webhooks); err != nil {
		return nil, err
	}
	return m, nil
}
