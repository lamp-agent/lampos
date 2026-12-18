package store

import (
	"context"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/pkg/telemetry"
)

type memoryIngressReceipt struct {
	receipt IngressReceipt
	hash    [32]byte
}

func (m *Memory) LookupIngressReceipt(ctx context.Context, q ExternalMessage) (IngressReceipt, bool, error) {
	if err := q.normalize(); err != nil {
		return IngressReceipt{}, false, err
	}
	if err := ctx.Err(); err != nil {
		return IngressReceipt{}, false, err
	}
	m.mu.RLock()
	h := m.sessions[q.SessionID]
	if h == nil || h.archived || h.session.Owner != q.Owner || h.session.AppID != q.AppID || h.session.AgentID != q.AgentID || h.session.ExternalSessionKey == "" {
		m.mu.RUnlock()
		return IngressReceipt{}, false, nil
	}
	old, ok := h.ingress[q.ExternalMessageID]
	topology := h.session.Topology
	m.mu.RUnlock()
	if !ok {
		return IngressReceipt{}, false, nil
	}
	err := m.AgentRegistry().WithInstalledAgents(ctx, q.Owner, []string{q.AgentID}, func(map[string]registry.Snapshot) error {
		if old.hash != q.digest() || q.Topology != "" && topology != q.Topology {
			return api.ErrConflict
		}
		return nil
	})
	if err != nil {
		return IngressReceipt{}, false, err
	}
	rec := old.receipt
	rec.Duplicate = true
	return rec, true, nil
}

func (m *Memory) Ingress(ctx context.Context, q ExternalMessage) (IngressReceipt, error) {
	if err := q.normalize(); err != nil {
		return IngressReceipt{}, err
	}
	dot, _, err := m.EnsureDot(ctx, q.Owner)
	if err != nil {
		return IngressReceipt{}, err
	}
	var rec IngressReceipt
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
				return ErrNotFound
			}
			topology := q.Topology
			if topology == "" {
				topology = "DIRECT"
			}
			h = newHistory(harness.Session{ID: q.SessionID, DotID: dot.ID, Owner: q.Owner, Kind: harness.Task, AgentID: q.AgentID, AppID: q.AppID, ExternalSessionKey: q.ExternalSessionKey, Topology: topology})
		}
		s := h.session
		if h.archived || s.Owner != q.Owner || s.AgentID != q.AgentID || s.AppID != q.AppID || s.ExternalSessionKey == "" {
			return ErrNotFound
		}
		if q.Topology != "" && s.Topology != q.Topology {
			return api.ErrConflict
		}
		hash := q.digest()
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
			if id := platformParentID(reply); id != "" {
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
		e, mode := q.makeEvent(s, parentHop)
		e, err := prepare(s, e, s.LastSeq, h.coverage)
		if err != nil {
			return err
		}
		if _, ok := m.byEvent[e.ID]; ok {
			return api.ErrConflict
		}
		rec = IngressReceipt{SessionID: s.ID, EventID: e.ID, Seq: e.Seq, DeliveryMode: mode}
		var run Run
		if mode == TriggerRun {
			run, err = q.makeRun(s, e)
			if err != nil {
				return err
			}
			if _, ok := m.runs[run.ID]; ok {
				return api.ErrConflict
			}
			if err = m.admitTurnLocked(ctx, h, run, explicitQueue(ctx)); err != nil {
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
		if mode == TriggerRun {
			run.TraceParent, run.TraceState = telemetry.Serialize(ctx)
			run.agentID = s.AgentID
			run.CreatedAt = time.Now().UTC()
			if m.runs == nil {
				m.runs = make(map[string]Run)
			}
			m.runOrder = append(m.runOrder, run.ID)
			m.storeStatusLocked(run)
			if item, ok := h.queueItems[run.ID]; ok {
				m.streamLocked(run, queueEvent(run, run.ID, item.Status))
			}
			rec.RunID = run.ID
		}
		if h.ingress == nil {
			h.ingress = map[string]memoryIngressReceipt{}
		}
		h.ingress[q.ExternalMessageID] = memoryIngressReceipt{receipt: rec, hash: hash}
		rec.event = committed
		return nil
	})
	return rec, err
}
