package store

import (
	"bytes"
	"context"
	"slices"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
)

// Proposals are created by CommitRunStep. Approval is part of CreateRun, so a
// failed queue admission always leaves the proposal available for a retry.
type ProactiveInboxStore interface {
	CommitRunStep(context.Context, Run, RunStep) (Run, error)
	CreateRun(context.Context, Run) (Run, error)
	ListInbox(context.Context, api.Scope, string, int) ([]api.ProactiveInboxItem, error)
	GetInboxItem(context.Context, api.Scope, string) (api.ProactiveInboxItem, error)
	DismissInboxItem(context.Context, api.Scope, string) (api.ProactiveInboxItem, error)
}

var _ ProactiveInboxStore = (*Memory)(nil)
var _ ProactiveInboxStore = (*Postgres)(nil)

// InboxApproval is the private audit link carried by the admitted turn.
type InboxApproval struct {
	ItemID             string `json:"item_id"`
	ExpectedActionHash string `json:"expected_action_hash"`
	TargetConnector    string `json:"target_connector,omitempty"`
	TargetAccountLabel string `json:"target_account_label,omitempty"`
}

func inboxPage(owner api.Scope, status string, limit int) (int, error) {
	if err := owner.Validate(); err != nil {
		return 0, err
	}
	switch status {
	case "", api.InboxPendingApproval, api.InboxInfoOnly, api.InboxApproved, api.InboxDismissed, api.InboxExpired:
	default:
		return 0, api.ErrInvalid
	}
	if limit == 0 {
		limit = 50
	}
	return limit, validPage(limit)
}

func prepareInboxItem(r Run, session harness.Session, step RunStep) (api.ProactiveInboxItem, error) {
	i := *step.InboxItem
	if session.AppID != "" || session.Owner != r.Owner || session.ID != r.SessionID {
		return i, api.ErrForbidden
	}
	_, version := runCheckpointMetadata(step.Checkpoint)
	if i.AgentVersion < 1 || (version > 0 && i.AgentVersion != version) || (i.AgentID != "" && i.AgentID != session.AgentID) {
		return i, api.ErrInvalid
	}
	i.ItemID, i.SessionID, i.SourceRunID, i.AgentID = newID(), session.ID, r.ID, session.AgentID
	i.CreatedAt = time.Now().UTC()
	i.ApprovalRunID, i.DecidedAt = "", time.Time{}
	i.SourceEvents = append([]string{}, i.SourceEvents...)
	if i.Urgency == "" {
		i.Urgency = "NORMAL"
	}
	switch i.Status {
	case api.InboxPendingApproval:
		if err := i.ValidateProposal(); err != nil {
			return i, err
		}
		if len(i.DraftPayload) == 0 {
			i.DraftPayload = []byte("{}")
		} else {
			i.DraftPayload = canonicalJSON(i.DraftPayload)
		}
		if i.ExpiresAt.IsZero() {
			i.ExpiresAt = i.CreatedAt.Add(72 * time.Hour)
		}
		hash, err := api.InboxActionHash(r.Owner, i)
		if err != nil {
			return i, err
		}
		i.ActionHash = hash
	case api.InboxInfoOnly:
		if len(step.Events) != 1 || i.Summary != step.Events[0].Text || strings.TrimSpace(i.Title) == "" ||
			(i.Urgency != "NORMAL" && i.Urgency != "LOW" && i.Urgency != "HIGH") {
			return i, api.ErrInvalid
		}
		i.ActionKind, i.TargetConnector, i.TargetAccountLabel, i.ForegroundPrompt, i.ActionHash = "", "", "", "", ""
		i.ExpiresAt, i.DraftPayload = time.Time{}, []byte("{}")
	default:
		return i, api.ErrInvalid
	}
	return i, nil
}

func checkInboxApproval(r Run, in queueContent, item api.ProactiveInboxItem) error {
	a := in.InboxApproval
	if item.Status != api.InboxPendingApproval || item.ActionHash != a.ExpectedActionHash ||
		r.Origin != OriginUserTurn || r.SessionID != item.SessionID || r.AgentID() != item.AgentID ||
		in.Text != item.ForegroundPrompt || in.CanvasSelection != nil || len(in.Images) != 0 ||
		a.TargetConnector != item.TargetConnector || a.TargetAccountLabel != item.TargetAccountLabel {
		return api.ErrConflict
	}
	hash, err := api.InboxActionHash(r.Owner, item)
	if err != nil || hash != item.ActionHash {
		return api.ErrConflict
	}
	return nil
}

func copyInboxItem(i api.ProactiveInboxItem) api.ProactiveInboxItem {
	i.DraftPayload = bytes.Clone(i.DraftPayload)
	i.SourceEvents = slices.Clone(i.SourceEvents)
	return i
}

func (m *Memory) putInboxLocked(owner api.Scope, i api.ProactiveInboxItem) {
	if m.inbox == nil {
		m.inbox = make(map[api.Scope]map[string]api.ProactiveInboxItem)
	}
	if m.inbox[owner] == nil {
		m.inbox[owner] = make(map[string]api.ProactiveInboxItem)
	}
	m.inbox[owner][i.ItemID] = i
}

func inboxAt(i api.ProactiveInboxItem, now time.Time) api.ProactiveInboxItem {
	if i.Status == api.InboxPendingApproval && !now.Before(i.ExpiresAt) {
		i.Status = api.InboxExpired
	}
	return i
}

func (m *Memory) ListInbox(ctx context.Context, owner api.Scope, status string, limit int) ([]api.ProactiveInboxItem, error) {
	limit, err := inboxPage(owner, status, limit)
	if err != nil {
		return nil, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	items := make([]api.ProactiveInboxItem, 0, limit)
	now := time.Now()
	for _, item := range m.inbox[owner] {
		i := inboxAt(item, now)
		if status == "" || i.Status == status {
			items = append(items, i)
		}
	}
	slices.SortFunc(items, func(a, b api.ProactiveInboxItem) int {
		if d := b.CreatedAt.Compare(a.CreatedAt); d != 0 {
			return d
		}
		return strings.Compare(b.ItemID, a.ItemID)
	})
	out := make([]api.ProactiveInboxItem, min(limit, len(items)))
	for j := range out {
		out[j] = copyInboxItem(items[j])
	}
	return out, ctx.Err()
}

func (m *Memory) inboxLocked(ctx context.Context, owner api.Scope, id string) (api.ProactiveInboxItem, error) {
	if err := owner.Validate(); err != nil {
		return api.ProactiveInboxItem{}, err
	}
	if err := ctx.Err(); err != nil {
		return api.ProactiveInboxItem{}, err
	}
	i, ok := m.inbox[owner][id]
	if !ok {
		return api.ProactiveInboxItem{}, ErrNotFound
	}
	return inboxAt(i, time.Now()), nil
}

func (m *Memory) GetInboxItem(ctx context.Context, owner api.Scope, id string) (api.ProactiveInboxItem, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	i, err := m.inboxLocked(ctx, owner, id)
	return copyInboxItem(i), err
}

func (m *Memory) DismissInboxItem(ctx context.Context, owner api.Scope, id string) (api.ProactiveInboxItem, error) {
	if err := defcon.CheckWrite(); err != nil {
		return api.ProactiveInboxItem{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	i, err := m.inboxLocked(ctx, owner, id)
	if err != nil {
		return i, err
	}
	now := time.Now().UTC()
	if (i.Status != api.InboxPendingApproval || !now.Before(i.ExpiresAt)) && i.Status != api.InboxInfoOnly {
		return api.ProactiveInboxItem{}, api.ErrConflict
	}
	i.Status, i.DecidedAt = api.InboxDismissed, now
	m.putInboxLocked(owner, i)
	return copyInboxItem(i), nil
}
