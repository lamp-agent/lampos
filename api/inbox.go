package api

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

const (
	InboxInfoOnly        = "INFO_ONLY"
	InboxPendingApproval = "PENDING_APPROVAL"
	InboxApproved        = "APPROVED"
	InboxDismissed       = "DISMISSED"
	InboxExpired         = "EXPIRED"
)

type ProactiveInboxItem struct {
	ItemID             string          `json:"item_id"`
	SessionID          string          `json:"session_id"`
	SourceRunID        string          `json:"source_run_id"`
	AgentID            string          `json:"agent_id"`
	AgentVersion       int             `json:"agent_version"`
	Title              string          `json:"title"`
	Summary            string          `json:"summary"`
	Urgency            string          `json:"urgency"`
	Status             string          `json:"status"`
	ActionKind         string          `json:"action_kind,omitempty"`
	TargetConnector    string          `json:"target_connector,omitempty"`
	TargetAccountLabel string          `json:"target_account_label,omitempty"`
	DraftPayload       json.RawMessage `json:"draft_payload"`
	ForegroundPrompt   string          `json:"foreground_prompt,omitempty"`
	SourceEvents       []string        `json:"source_events"`
	ActionHash         string          `json:"action_hash,omitempty"`
	ExecutionStatus    string          `json:"execution_status,omitempty"`
	ApprovalRunID      string          `json:"approval_run_id,omitempty"`
	CreatedAt          time.Time       `json:"created_at"`
	ExpiresAt          time.Time       `json:"expires_at,omitzero"`
	DecidedAt          time.Time       `json:"decided_at,omitzero"`
}

type ApproveInboxItemRequest struct {
	ExpectedActionHash string `json:"expected_action_hash"`
}

type InboxActionResponse struct {
	Item           ProactiveInboxItem `json:"item"`
	ExecutionRunID string             `json:"execution_run_id,omitempty"`
	SessionID      string             `json:"session_id"`
}

// ValidateProposal checks the model-supplied fields before a terminal Pulse step.
func (i ProactiveInboxItem) ValidateProposal() error {
	valid := func(s string, limit int) bool {
		return strings.TrimSpace(s) != "" && utf8.ValidString(s) && !strings.ContainsRune(s, 0) && utf8.RuneCountInString(s) <= limit
	}
	if !valid(i.Title, 200) || !valid(i.Summary, 4000) || !valid(i.ForegroundPrompt, 16000) ||
		(i.Urgency != "" && i.Urgency != "LOW" && i.Urgency != "NORMAL" && i.Urgency != "HIGH") {
		return ErrInvalid
	}
	switch i.ActionKind {
	case "foreground_task":
		if i.TargetConnector != "" || i.TargetAccountLabel != "" {
			return ErrInvalid
		}
	case "connector_action":
		if !valid(i.TargetConnector, 128) || !valid(i.TargetAccountLabel, 256) {
			return ErrInvalid
		}
	default:
		return ErrInvalid
	}
	return validateInboxDraft(i.DraftPayload)
}

// InboxActionHash binds the execution fields to the authenticated owner. JSON
// array framing makes each string unambiguous even when it contains delimiters.
func InboxActionHash(owner Scope, i ProactiveInboxItem) (string, error) {
	if err := owner.Validate(); err != nil {
		return "", err
	}
	draft := json.RawMessage("{}")
	if len(i.DraftPayload) != 0 {
		draft = CanonicalApprovalArguments(i.DraftPayload)
		if draft == nil {
			return "", ErrInvalid
		}
	}
	fields := []any{owner.TenantID, owner.UserID, i.AgentID, i.ActionKind,
		i.TargetConnector, i.TargetAccountLabel, i.ForegroundPrompt, draft}
	if i.ActionKind == CalendarPrep {
		// Two meetings can move to identical times. The trusted item ID
		// commits to the exact calendar, instance and approved interval.
		fields = append(fields, i.ItemID, i.SourceRunID, i.SessionID, i.AgentVersion)
	}
	payload, err := json.Marshal(fields)
	if err != nil {
		return "", err
	}
	digest := sha256.Sum256(payload)
	return hex.EncodeToString(digest[:]), nil
}

// Account for decimal expansion when PostgreSQL returns the preview. A
// compact exponent in model output must not turn into an unbounded response.
func validateInboxDraft(raw json.RawMessage) error {
	if len(raw) == 0 {
		return nil
	}
	const maxDraft = 32 << 10
	if len(raw) > maxDraft || !utf8.Valid(raw) || !json.Valid(raw) || bytes.TrimSpace(raw)[0] != '{' {
		return ErrInvalid
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	budget := maxDraft - len(raw)
	for {
		token, err := d.Token()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return ErrInvalid
		}
		switch value := token.(type) {
		case string:
			if strings.ContainsRune(value, 0) {
				return ErrInvalid
			}
		case json.Number:
			if pos := strings.IndexAny(string(value), "Ee"); pos >= 0 {
				power, err := strconv.ParseInt(string(value)[pos+1:], 10, 32)
				if err != nil || power < -16383 || power > int64(budget) || -power > int64(budget) {
					return ErrInvalid
				}
				budget -= int(max(power, -power))
			}
		}
	}
}
