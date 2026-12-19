package memstore

import (
	"context"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store/contracts"
	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
	"github.com/lamp-agent/lampos/pkg/telemetry"
)

type memoryIngressReceipt struct {
	receipt contracts.IngressReceipt
	hash    [32]byte
}

func (m *Memory) LookupIngressReceipt(ctx context.Context, q contracts.ExternalMessage) (contracts.IngressReceipt, bool, error) {
	if err := q.Normalize(); err != nil {
		return contracts.IngressReceipt{}, false, err
	}
	if err := ctx.Err(); err != nil {
		return contracts.IngressReceipt{}, false, err
	}
	m.mu.RLock()
	h := m.sessions[q.SessionID]
	if h == nil || h.archived || h.session.Owner != q.Owner || h.session.AppID != q.AppID || h.session.AgentID != q.AgentID || h.session.ExternalSessionKey == "" {
		m.mu.RUnlock()
		return contracts.IngressReceipt{}, false, nil
	}
	old, ok := h.ingress[q.ExternalMessageID]
	topology := h.session.Topology
	m.mu.RUnlock()
	if !ok {
		return contracts.IngressReceipt{}, false, nil
	}
	err := m.AgentRegistry().WithInstalledAgents(ctx, q.Owner, []string{q.AgentID}, func(map[string]registry.Snapshot) error {
		if old.hash != q.Digest() || q.Topology != "" && topology != q.Topology {
			return api.ErrConflict
		}
		return nil
	})
	if err != nil {
		return contracts.IngressReceipt{}, false, err
	}
	rec := old.receipt
	rec.Duplicate = true
	return rec, true, nil
}

func (m *Memory) Ingress(ctx context.Context, q contracts.ExternalMessage) (contracts.IngressReceipt, error) {
	if err := q.Normalize(); err != nil {
		return contracts.IngressReceipt{}, err
	}
	dot, _, err := m.EnsureDot(ctx, q.Owner)
	if err != nil {
		return contracts.IngressReceipt{}, err
	}
	var rec contracts.IngressReceipt
	err = m.AgentRegistry().WithInstalledAgents(ctx, q.Owner, []string{q.AgentID}, func(current map[string]registry.Snapshot) error {
		m.mu.Lock()
		defer m.mu.Unlock()
		if err := ctx.Err(); err != nil {
			return err
		}
		h := m.sessions[q.SessionID]
		version := current[q.AgentID].Version.Version
		fresh := h == nil
		if fresh {
			if !q.UpsertSession {
				return contracts.ErrNotFound
			}
			topology := q.Topology
			if topology == "" {
				topology = "DIRECT"
			}
			h = newHistory(harness.Session{ID: q.SessionID, DotID: dot.ID, Owner: q.Owner, Kind: harness.Task, AgentID: q.AgentID, AppID: q.AppID, ExternalSessionKey: q.ExternalSessionKey, Topology: topology})
		}
		s := h.session
		if h.archived || s.Owner != q.Owner || s.AgentID != q.AgentID || s.AppID != q.AppID || s.ExternalSessionKey == "" {
			return contracts.ErrNotFound
		}
		if q.Topology != "" && s.Topology != q.Topology {
			return api.ErrConflict
		}
		hash := q.Digest()
		if old, ok := h.ingress[q.ExternalMessageID]; ok {
			if old.hash != hash {
				return api.ErrConflict
			}
			rec = old.receipt
			rec.Duplicate = true
			return nil
		}
		if q.ExpectedVersion != 0 && q.ExpectedVersion != version || q.EffectiveVersion != 0 && q.EffectiveVersion != version {
			return api.ErrConflict
		}
		parentHop := -1
		if q.Participant.ActorType == "AGENT" && q.Participant.ReplyToExternalMessageID != "" {
			reply := q.Participant.ReplyToExternalMessageID
			if id := contracts.PlatformParentID(reply); id != "" {
				e, ok := m.byEvent[id]
				if ok && e.DotID == s.DotID && e.Role == api.Assistant && e.ExternalMessageID == reply {
					room := m.sessions[e.SessionID]
					if room != nil && room.session.AppID == s.AppID && room.session.ExternalSessionKey == s.ExternalSessionKey {
						parentHop = e.BotHopCount
					}
				}
			} else {
				for _, e := range h.events {
					if e.ExternalMessageID == reply {
						parentHop = e.BotHopCount
						break
					}
				}
			}
		}
		e, mode := q.MakeEvent(s, parentHop)
		e, err := contracts.PrepareEvent(s, e, s.LastSeq, h.coverage)
		if err != nil {
			return err
		}
		if _, ok := m.byEvent[e.ID]; ok {
			return api.ErrConflict
		}
		rec = contracts.IngressReceipt{SessionID: s.ID, EventID: e.ID, Seq: e.Seq, DeliveryMode: mode}
		var run contracts.Run
		if mode == contracts.TriggerRun {
			if err := defcon.CheckWrite(); err != nil {
				return err
			}
			run, err = q.MakeRun(s, e)
			if err != nil {
				return err
			}
			if _, ok := m.runs[run.ID]; ok {
				return api.ErrConflict
			}
			if err = m.admitTurnLocked(ctx, h, run, contracts.ExplicitQueue(ctx)); err != nil {
				return err
			}
		}
		if fresh {
			m.sessions[s.ID] = h
		}
		// All fallible validations precede mutations. Appended entries and
		// the run reservation become visible together on releasing m.mu.
		committed, err := m.appendEventLocked(e, s.LastSeq)
		if err != nil {
			return err
		}
		if mode == contracts.TriggerRun {
			run.TraceParent, run.TraceState = telemetry.Serialize(ctx)
			run.BoundAgentID = s.AgentID
			run.CreatedAt = time.Now().UTC()
			if m.runs == nil {
				m.runs = make(map[string]contracts.Run)
			}
			m.runOrder = append(m.runOrder, run.ID)
			m.storeStatusLocked(run)
			if item, ok := h.queueItems[run.ID]; ok {
				m.streamLocked(run, contracts.QueueEvent(run, run.ID, item.Status))
			}
			rec.RunID = run.ID
		}
		if h.ingress == nil {
			h.ingress = map[string]memoryIngressReceipt{}
		}
		h.ingress[q.ExternalMessageID] = memoryIngressReceipt{receipt: rec, hash: hash}
		rec.Event = committed
		return nil
	})
	return rec, err
}

func (m *Memory) sessionParticipant(ctx context.Context, room harness.Session, actor api.Participant) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.sessionParticipantLocked(ctx, room, actor)
}

func (m *Memory) sessionParticipantLocked(ctx context.Context, room harness.Session, actor api.Participant) (bool, error) {
	h, err := m.find(room.Owner, room.ID)
	if err != nil {
		return false, err
	}
	matches := func(p *api.Participant) bool {
		return p != nil && p.ActorID == actor.ActorID && p.ActorType == actor.ActorType
	}
	if h.session.AppID != room.AppID {
		return false, nil
	}
	if h.session.ExternalSessionKey != "" {
		found := false
		h.visibleEvents(0, h.session.ActiveHead(), func(e harness.SessionEvent) bool {
			found = e.SourceSessionID == "" && e.Role == api.User && e.ExternalMessageID != "" && matches(e.Participant)
			return !found
		})
		return found, nil
	}
	if h.session.ParentSessionID != "" {
		for _, r := range m.runs {
			if r.Owner == room.Owner && r.SessionID == room.ID && r.ParentSessionID == room.ParentSessionID && matches(contracts.ContentOf(r).Participant) {
				return true, nil
			}
		}
	}
	return false, nil
}
