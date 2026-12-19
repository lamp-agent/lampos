package contracts

import (
	"context"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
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

// InboxApproval is the private audit link carried by the admitted turn.
type InboxApproval struct {
	ItemID             string `json:"item_id"`
	ExpectedActionHash string `json:"expected_action_hash"`
	TargetConnector    string `json:"target_connector,omitempty"`
	TargetAccountLabel string `json:"target_account_label,omitempty"`
}

func InboxPage(owner api.Scope, status string, limit int) (int, error) {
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
	return limit, ValidPage(limit)
}

func PrepareInboxItem(r Run, session harness.Session, step RunStep) (api.ProactiveInboxItem, error) {
	i := *step.InboxItem
	if session.AppID != "" || session.Owner != r.Owner || session.ID != r.SessionID {
		return i, api.ErrForbidden
	}
	_, version := RunCheckpointMetadata(step.Checkpoint)
	if i.AgentVersion < 1 || (version > 0 && i.AgentVersion != version) || (i.AgentID != "" && i.AgentID != session.AgentID) {
		return i, api.ErrInvalid
	}
	i.ItemID, i.SessionID, i.SourceRunID, i.AgentID = NewID(), session.ID, r.ID, session.AgentID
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
			i.DraftPayload = CanonicalJSON(i.DraftPayload)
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

func CheckInboxApproval(r Run, in QueueContent, item api.ProactiveInboxItem) error {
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
