package store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/tools"
	"github.com/lamp-agent/lampos/providers"
)

const (
	RunWaitingUserInput RunStatus = "WAITING_USER_INPUT"
	InteractionAsk                = "ask_user"
	InteractionHITL               = "hitl_required"
	Respond                       = "RESPOND"
	Approve                       = "APPROVE"
	ModifyAndApprove              = "MODIFY_AND_APPROVE"
	Reject                        = "REJECT"
	decisionEvent                 = "agent.interaction.resolved"
)

type QuestionOption struct {
	ID          string `json:"id"`
	Label       string `json:"label"`
	Description string `json:"description,omitempty"`
}
type Question struct {
	Question      string           `json:"question,omitempty"`
	Options       []QuestionOption `json:"options,omitempty"`
	AllowMultiple bool             `json:"allow_multiple,omitempty"`
	AllowFreeform bool             `json:"allow_freeform,omitempty"`
}

func boundedText(s string, n int) bool {
	return utf8.ValidString(s) && len(s) <= n && !strings.ContainsRune(s, 0)
}
func (q Question) Validate() error {
	if strings.TrimSpace(q.Question) == "" || !boundedText(q.Question, 4096) || len(q.Options) > 32 || len(q.Options) == 0 && !q.AllowFreeform {
		return api.ErrInvalid
	}
	ids := map[string]bool{}
	for _, o := range q.Options {
		if strings.TrimSpace(o.ID) == "" || strings.TrimSpace(o.Label) == "" || !boundedText(o.ID, 128) || !boundedText(o.Label, 512) || !boundedText(o.Description, 2048) || ids[o.ID] {
			return api.ErrInvalid
		}
		ids[o.ID] = true
	}
	return nil
}

type Interaction struct {
	AllowedDecisions []string        `json:"allowed_decisions,omitempty"`
	InteractionID    string          `json:"interaction_id"`
	Kind             string          `json:"kind"`
	CallID           string          `json:"call_id"`
	ToolName         string          `json:"tool_name"`
	ProposedArgs     json.RawMessage `json:"proposed_args,omitempty"`
	RiskReason       string          `json:"risk_reason,omitempty"`
	Severity         string          `json:"severity,omitempty"`
	SecurityWarning  string          `json:"security_warning,omitempty"`
	Question
}

// Both full run views and compact Mission Control inboxes expose the same
// warning, even when the inbox omits a large proposed argument object.
func (i Interaction) MarshalJSON() ([]byte, error) {
	type wire Interaction
	i.Severity, i.SecurityWarning = api.InteractionWarning(i.Kind, i.InteractionID, i.CallID, i.RiskReason)
	return json.Marshal(wire(i))
}

type InteractionDecision struct {
	// Set by the authenticated ingress context, never by the decision JSON.
	untrustedInterop bool
	InteractionID    string          `json:"interaction_id"`
	CallID           string          `json:"call_id"`
	Decision         string          `json:"decision"`
	ModifiedArgs     json.RawMessage `json:"modified_args,omitempty"`
	Feedback         string          `json:"feedback,omitempty"`
	Selected         []string        `json:"option_ids,omitempty"`
	Freeform         string          `json:"freeform,omitempty"`
}

type InteractionStore interface {
	DecideInteraction(context.Context, api.Scope, string, InteractionDecision) (Run, error)
}

type interactionCheckpoint struct {
	Interaction         *Interaction         `json:"interaction"`
	Schema              json.RawMessage      `json:"interaction_schema"`
	Decision            *InteractionDecision `json:"interaction_decision"`
	InnerEffectClass    api.SideEffectClass  `json:"inner_effect_class"`
	InnerIndex          *int                 `json:"uncertain_inner_index"`
	InnerHash           string               `json:"uncertain_inner_hash"`
	Phase               string               `json:"phase"`
	Dispatch            *ToolDispatchIntent  `json:"tool_intent"`
	InnerArgsHash       string               `json:"uncertain_inner_args_hash"`
	EffectiveArgs       string               `json:"effective_args"`
	EffectiveInnerArgs  string               `json:"effective_inner_args"`
	EffectiveInnerIndex int                  `json:"effective_inner_index"`
	IntentEpoch         uint64
	JobID               string
	Calls               []struct{ ID, Name, Arguments string }
	NextCall            int
	ModelStep           int
}

func (r Run) interactionView() *Interaction {
	if r.Status != RunWaitingApproval && r.Status != RunWaitingUserInput {
		return nil
	}
	var c interactionCheckpoint
	if json.Unmarshal(r.Checkpoint, &c) != nil || c.Interaction == nil || c.Decision != nil {
		return nil
	}
	return c.Interaction
}

var decisionSchemas tools.SchemaCache

func decisionCheckpoint(r Run, d InteractionDecision) (json.RawMessage, interactionCheckpoint, error) {
	var c interactionCheckpoint
	if d.untrustedInterop && d.Decision != Respond && d.Decision != Reject {
		return nil, c, api.ErrForbidden
	}
	if r.Status != RunWaitingApproval && r.Status != RunWaitingUserInput || json.Unmarshal(r.Checkpoint, &c) != nil || c.Interaction == nil || c.Decision != nil {
		return nil, c, api.ErrConflict
	}
	p := c.Interaction
	if (r.LastError == UncertainSideEffect || p.RiskReason == UncertainSideEffect) && !c.matchesRecoveryIntent(r) {
		return nil, c, api.ErrConflict
	}
	if d.InteractionID != p.InteractionID || d.CallID != p.CallID {
		return nil, c, api.ErrConflict
	}
	if !boundedText(d.Feedback, 4096) || !boundedText(d.Freeform, 8192) {
		return nil, c, api.ErrInvalid
	}
	switch p.Kind {
	case InteractionAsk:
		if r.Status != RunWaitingUserInput || d.Decision != Respond || len(d.ModifiedArgs) != 0 || d.Feedback != "" || !p.AllowFreeform && d.Freeform != "" || !p.AllowMultiple && len(d.Selected) > 1 || len(d.Selected) > len(p.Options) || len(d.Selected) == 0 && strings.TrimSpace(d.Freeform) == "" {
			return nil, c, api.ErrInvalid
		}
		for i, id := range d.Selected {
			if slices.Contains(d.Selected[:i], id) || !slices.ContainsFunc(p.Options, func(o QuestionOption) bool { return o.ID == id }) {
				return nil, c, api.ErrInvalid
			}
		}
	case InteractionHITL:
		if !slices.Contains(p.AllowedDecisions, d.Decision) {
			return nil, c, api.ErrConflict
		}
		if r.Status != RunWaitingApproval || len(d.Selected) > 0 || d.Freeform != "" || (d.Decision != Reject && d.Feedback != "") {
			return nil, c, api.ErrInvalid
		}
		switch d.Decision {
		case ModifyAndApprove:
			if len(d.ModifiedArgs) == 0 || len(d.ModifiedArgs) > 256<<10 || len(c.Schema) == 0 {
				return nil, c, api.ErrInvalid
			}
			if err := decisionSchemas.Validate(providers.ToolDefinition{Name: p.ToolName, Parameters: c.Schema}, d.ModifiedArgs); err != nil {
				return nil, c, err
			}
		case Approve, Reject:
			if len(d.ModifiedArgs) != 0 {
				return nil, c, api.ErrInvalid
			}
		default:
			return nil, c, api.ErrInvalid
		}
	default:
		return nil, c, api.ErrConflict
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(r.Checkpoint, &fields); err != nil {
		return nil, c, err
	}
	fields["interaction_decision"], _ = json.Marshal(d)
	if d.untrustedInterop {
		fields["untrusted_reply"] = json.RawMessage("true")
		// After the reply is consumed, execution remains restricted even
		// when the bounded IFC source list had already reached its limit.
		fields["interop_restricted"] = json.RawMessage("true")
	}
	raw, err := json.Marshal(fields)
	return raw, c, err
}

// The original human action and its author remain in the scoped stream journal.
// Replaying the same action is safe even after the run has moved on to another prompt.
type decisionReceipt struct {
	RequestHash string `json:"request_hash"`
	InteractionDecision
	Actor        api.Scope       `json:"actor"`
	Time         time.Time       `json:"decided_at"`
	ProposedArgs json.RawMessage `json:"proposed_args,omitempty"`
	ToolName     string          `json:"tool_name"`
}

func (d InteractionDecision) validIdentity() bool {
	return validID(d.InteractionID) && strings.TrimSpace(d.CallID) != "" && boundedText(d.CallID, 4096)
}
func compareDecision(raw []byte, d InteractionDecision) error {
	var accepted decisionReceipt
	if err := json.Unmarshal(raw, &accepted); err != nil {
		return err
	}
	if accepted.RequestHash == "" || accepted.RequestHash != decisionHash(d) {
		return api.ErrConflict
	}
	return nil
}

// Hash the original normalized request before PostgreSQL jsonb rewrites numbers.
func decisionHash(d InteractionDecision) string {
	d.ModifiedArgs = canonicalJSON(d.ModifiedArgs)
	raw, err := json.Marshal(d)
	if err != nil {
		return ""
	}
	if d.untrustedInterop {
		raw = append([]byte("interop_external\x00"), raw...)
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}
func receiptFor(r Run, c interactionCheckpoint, d InteractionDecision) RunEvent {
	raw, _ := json.Marshal(decisionReceipt{RequestHash: decisionHash(d), InteractionDecision: d, Actor: r.Owner, Time: time.Now().UTC(), ProposedArgs: c.Interaction.ProposedArgs, ToolName: c.Interaction.ToolName})
	return RunEvent{Type: decisionEvent, Data: raw}
}

func (m *Memory) DecideInteraction(ctx context.Context, o api.Scope, id string, d InteractionDecision) (Run, error) {
	d.untrustedInterop = harness.UntrustedInterop(ctx)
	if o.Validate() != nil || !d.validIdentity() {
		return Run{}, api.ErrInvalid
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return Run{}, err
	}
	r, ok := m.runs[id]
	if !ok || r.Owner != o {
		return Run{}, ErrNotFound
	}
	raw, c, err := decisionCheckpoint(r, d)
	if err != nil {
		if !errors.Is(err, api.ErrConflict) {
			return Run{}, err
		}
		for _, e := range m.sessions[r.SessionID].stream {
			if e.RunID != id || e.Type != decisionEvent {
				continue
			}
			var a decisionReceipt
			if json.Unmarshal(e.Data, &a) == nil && a.InteractionID == d.InteractionID {
				return copyRun(r), compareDecision(e.Data, d)
			}
		}
		return Run{}, err
	}
	if c.InnerIndex != nil && c.InnerEffectClass == api.ExternalMutation && d.Decision != Reject {
		if c.NextCall < 0 || c.NextCall >= len(c.Calls) {
			return Run{}, api.ErrConflict
		}
		if err = m.rearmInnerCallLocked(r.ID, c.ModelStep, c.Calls[c.NextCall].ID, *c.InnerIndex, c.InnerHash); err != nil {
			return Run{}, err
		}
	}
	r.Checkpoint, r.Status, r.LastError = raw, RunQueued, ""
	r.CheckpointStep++
	m.streamLocked(r, receiptFor(r, c, d))
	return m.storeStatusLocked(r), nil
}

func (p *Postgres) DecideInteraction(ctx context.Context, o api.Scope, id string, d InteractionDecision) (Run, error) {
	d.untrustedInterop = harness.UntrustedInterop(ctx)
	if o.Validate() != nil || !d.validIdentity() {
		return Run{}, api.ErrInvalid
	}
	tx, err := p.db.BeginTx(ctx, nil)
	if err != nil {
		return Run{}, err
	}
	defer tx.Rollback()
	r, err := pgReadRun(ctx, tx, o, id, true)
	if err != nil {
		return Run{}, err
	}
	raw, c, err := decisionCheckpoint(r, d)
	if err != nil {
		if !errors.Is(err, api.ErrConflict) {
			return Run{}, err
		}
		var saved []byte
		if e := tx.QueryRowContext(ctx, "SELECT data FROM run_stream_events WHERE session_id=$1 AND run_id=$2 AND event_type='agent.interaction.resolved' AND data->>'interaction_id'=$3", r.SessionID, id, d.InteractionID).Scan(&saved); e != nil {
			if errors.Is(e, sql.ErrNoRows) {
				return Run{}, err
			}
			return Run{}, pgError(e)
		}
		return r, compareDecision(saved, d)
	}
	if c.InnerIndex != nil && c.InnerEffectClass == api.ExternalMutation && d.Decision != Reject {
		if c.NextCall < 0 || c.NextCall >= len(c.Calls) {
			return Run{}, api.ErrConflict
		}
		if err = pgRearmInnerCall(ctx, tx, r.ID, c.ModelStep, c.Calls[c.NextCall].ID, *c.InnerIndex, c.InnerHash); err != nil {
			return Run{}, err
		}
	}
	_, err = tx.ExecContext(ctx, "UPDATE agent_runs SET checkpoint=$2,checkpoint_step=checkpoint_step+1,status='QUEUED',last_error='',updated_at=clock_timestamp() WHERE id=$1", id, string(raw))
	if err != nil {
		return Run{}, pgError(err)
	}
	r, err = pgRunByID(ctx, tx, id)
	if err != nil {
		return Run{}, err
	}
	if err = pgRunEvent(ctx, tx, r, receiptFor(r, c, d)); err == nil {
		err = pgRunEvent(ctx, tx, r, runStatusEvent(r))
	}
	if err != nil {
		return Run{}, err
	}
	return r, pgError(tx.Commit())
}

// Rejections are model-visible tool receipts, never dispatch permissions.
// After a lease takeover, only the exact saved human rejection may close a
// prior epoch's unfinished mutation without a new execution permit.
func rejectedInnerReceipt(r Run, call InnerCall, output json.RawMessage, isError bool) bool {
	var c interactionCheckpoint
	if isError || json.Unmarshal(r.Checkpoint, &c) != nil || c.InnerIndex == nil || *c.InnerIndex != call.Index || c.InnerHash != InnerCallFingerprint(call) || c.Decision == nil || c.Interaction == nil {
		return false
	}
	d := c.Decision
	return d.Decision == Reject && d.InteractionID == c.Interaction.InteractionID && d.CallID == call.IdempotencyKey && c.Interaction.CallID == d.CallID && c.Interaction.ToolName == call.Name && bytes.Equal(output, d.ToolResult())
}

// ToolResult supplies the authenticated answer or rejection as a tool result
// for the saved call ID.
func (d InteractionDecision) ToolResult() json.RawMessage {
	var result any
	if d.Decision == Respond {
		result = map[string]any{"status": "ANSWERED", "option_ids": d.Selected, "freeform": d.Freeform}
	} else {
		result = map[string]string{"status": "REJECTED", "feedback": d.Feedback}
	}
	raw, _ := json.Marshal(result)
	return raw
}
