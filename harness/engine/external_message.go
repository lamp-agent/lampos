package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
)

// SubmitExternalMessage shares admission with model steps, call writes and
// compaction. The deterministic external ID allows admission before a room's
// first row exists. Room, canonical event and optional run share one store commit.
func (h *DynamicHarness) SubmitExternalMessage(ctx context.Context, q store.ExternalMessage, in TurnInput) (store.IngressReceipt, error) {
	var receipt store.IngressReceipt
	db, ok := h.cfg.Store.(store.ExternalIngress)
	if !ok || h.scheduler == nil {
		return receipt, fmt.Errorf("%w: external ingress requires durable storage", api.ErrConflict)
	}
	if q.AppID == "" || q.Owner.TenantID != "app."+q.AppID || in.Overrides.TargetEdgeDeviceID != "" || in.Overrides.TargetMountID != "" {
		return receipt, api.ErrForbidden
	}
	if err := q.Owner.Validate(); err != nil {
		return receipt, err
	}
	if !api.ValidAgentID(q.AgentID) || !api.ValidExternalID(q.ExternalMessageID) || q.Participant.Validate() != nil || strings.TrimSpace(in.Text) == "" && len(in.Images) == 0 {
		return receipt, api.ErrInvalid
	}
	for _, img := range in.Images {
		if !strings.HasPrefix(img.URI, "s3://") || !strings.HasPrefix(img.MIME, "image/") {
			return receipt, api.ErrInvalid
		}
	}
	q.Text, q.Images, q.CanvasSelection = in.Text, in.Images, in.CanvasSelection
	q.UntrustedInterop = harness.UntrustedInterop(ctx)
	ctx = api.WithInitiatingParticipant(ctx, q.Participant)
	if in.CanvasSelection != nil && (q.SessionID == "" || q.DeliveryMode == store.IngestOnly) {
		return receipt, api.ErrInvalid
	}
	var err error
	q.Overrides, err = json.Marshal(in.Overrides)
	if err != nil {
		return receipt, err
	}
	if err = h.checkAppAgent(ctx, q.Owner, q.AgentID); err != nil {
		return receipt, err
	}
	if known, found, err := db.LookupIngressReceipt(ctx, q); found || err != nil {
		return known, err
	}
	if err := defcon.CheckWrite(); err != nil {
		return receipt, err
	}
	id := q.SessionID
	if id == "" {
		if !api.ValidExternalID(q.ExternalSessionKey) {
			return receipt, api.ErrInvalid
		}
		id = store.ExternalSessionID(q.AppID, q.AgentID, q.ExternalSessionKey)
	}
	err = h.cfg.Admission.WithSessionWrite(ctx, q.Owner, id, func(owned context.Context) error {
		if err := h.checkAppAgent(owned, q.Owner, q.AgentID); err != nil {
			return err
		}
		// A competing submission may have committed while this writer waited.
		// Its receipt survives subsequent publication of a new Agent version.
		if known, found, err := db.LookupIngressReceipt(owned, q); found || err != nil {
			receipt = known
			return err
		}
		session, err := h.cfg.Store.Get(owned, q.Owner, id)
		newRoom := errors.Is(err, store.ErrNotFound) && q.UpsertSession && q.ExternalSessionKey != ""
		if newRoom {
			dot, err := store.EnsureExternalDot(owned, h.cfg.Store, q.Owner)
			if err != nil {
				return err
			}
			if h.cfg.Agents != nil {
				installer, ok := h.cfg.Agents.(interface {
					EnsureInstalled(context.Context, api.Scope, string) (registry.Binding, error)
				})
				if !ok {
					return api.ErrUnauthorizedForAgent
				}
				if _, err = installer.EnsureInstalled(owned, q.Owner, q.AgentID); err != nil {
					return err
				}
			}
			session = harness.Session{ID: id, Owner: q.Owner, DotID: dot.ID, AgentID: q.AgentID, Kind: harness.Task, Topology: q.Topology, AppID: q.AppID, ExternalSessionKey: q.ExternalSessionKey}
		} else if err != nil {
			return err
		}
		if session.Owner != q.Owner || session.AppID != q.AppID || session.AgentID != q.AgentID || session.ExternalSessionKey == "" || session.ParentSessionID != "" {
			return api.ErrForbidden
		}
		target := queuedBusinessTurn
		if newRoom {
			target = proposedSession
		}
		p, err := h.executionSpec(owned, session, in.Overrides, target)
		if err != nil {
			return err
		}
		session.AgentVersion = p.AgentVersion
		if q.ExpectedVersion != 0 && q.ExpectedVersion != p.AgentVersion {
			return api.ErrConflict
		}
		if _, err := h.canvasContext(owned, session, p, in.CanvasSelection); err != nil {
			return err
		}
		q.EffectiveVersion = p.AgentVersion
		if q.DeliveryMode != store.IngestOnly {
			q.DrillBinding, err = h.cfg.DrillChaos.BindRun(owned, q.Owner, id, store.ExternalRunID(q.Owner, id, q.ExternalMessageID))
			if err != nil {
				return err
			}
		}
		receipt, err = db.Ingress(owned, q)
		if err != nil || receipt.Duplicate || receipt.RunID == "" {
			h.cfg.DrillChaos.ForgetRun(q.DrillBinding)
		}
		return err
	})
	if err == nil && receipt.RunID != "" {
		h.NotifyRunReady(ctx, q.Owner)
	}
	return receipt, err
}
