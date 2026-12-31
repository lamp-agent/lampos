package contracts

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"strings"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/canvas"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/pkg/runqueue"
)

const MaxPendingTurns = runqueue.MaxPending

const maxSteerBytes = 64 << 10

type QueueItem struct {
	ID              string `json:"id"`
	SessionID       string `json:"session_id"`
	Position        int    `json:"position"`
	Text            string `json:"text"`
	Status          string `json:"status"`
	AttachmentCount int    `json:"attachment_count"`
}

type QueuePatch struct {
	Position *int    `json:"position,omitempty"`
	Text     *string `json:"text,omitempty"`
}

type SteerItem struct {
	ID        string `json:"id"`
	SessionID string `json:"session_id"`
	RunID     string `json:"run_id"`
	Text      string `json:"text"`
	Status    string `json:"status"`
}

// AppliedSteer carries the private selection from the original submission to
// the worker. Public steering events contain the user's instruction only.
type AppliedSteer struct {
	harness.SessionEvent
	CanvasSelection *canvas.Selection
}

type TurnQueueStore interface {
	ListQueue(context.Context, api.Scope, string) ([]QueueItem, error)
	EditQueue(context.Context, api.Scope, string, string, QueuePatch) (QueueItem, error)
	DeleteQueue(context.Context, api.Scope, string, string) error
	PromoteQueue(context.Context, api.Scope, string, string) (SteerItem, error)
	AddSteer(context.Context, api.Scope, string, string, string) (SteerItem, error)
	DrainSteers(context.Context, Run) ([]AppliedSteer, error)
	CancelTurn(context.Context, api.Scope, string, bool) (Run, error)
}

type queueModeKey struct{}

// WithTurnQueue requests explicit enqueue on idle sessions; busy sessions always queue.
func WithTurnQueue(ctx context.Context, explicit bool) context.Context {
	return context.WithValue(ctx, queueModeKey{}, explicit)
}

func ExplicitQueue(ctx context.Context) bool { v, _ := ctx.Value(queueModeKey{}).(bool); return v }

func QueueEvent(r Run, id, status string) RunEvent {
	data, _ := json.Marshal(map[string]string{"item_id": id, "session_id": r.SessionID, "status": status})
	return RunEvent{Type: "agent.queue.updated", Data: data}
}

func SteerEvent(s SteerItem, seq uint64) RunEvent {
	data, _ := json.Marshal(struct {
		SteerItem
		Seq uint64 `json:"event_seq"`
	}{s, seq})
	kind := "agent.steer.applied"
	if s.Status == "EXPIRED" {
		kind = "agent.steer.expired"
	}
	return RunEvent{Type: kind, Data: data}
}

func SteerID(namespace string, owner api.Scope, sid, key string) string {
	raw, _ := json.Marshal([]string{namespace, owner.TenantID, owner.UserID, sid, key})
	b := sha256.Sum256(raw)
	b[6] = b[6]&15 | 128
	b[8] = b[8]&63 | 128
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

func ValidateSteer(key, text string) error {
	if key == "" || len(key) > 256 || !utf8.ValidString(key) || strings.ContainsRune(key, 0) || !validTurnText(text) || strings.TrimSpace(text) == "" {
		return api.ErrInvalid
	}
	return nil
}

func validTurnText(s string) bool {
	return len(s) <= maxSteerBytes && utf8.ValidString(s) && !strings.ContainsRune(s, 0)
}

func ValidatePatch(q QueueItem, n int, p QueuePatch) error {
	if p.Text == nil && p.Position == nil {
		return api.ErrInvalid
	}
	if p.Position != nil && (*p.Position < 1 || *p.Position > n) {
		return api.ErrInvalid
	}
	if p.Text != nil && (!validTurnText(*p.Text) || strings.TrimSpace(*p.Text) == "" && q.AttachmentCount == 0) {
		return api.ErrInvalid
	}
	return nil
}

func (p QueuePatch) Unchanged(q QueueItem) bool {
	return (p.Position == nil || *p.Position == q.Position) && (p.Text == nil || *p.Text == q.Text)
}

type QueueContent struct {
	CallHandoff      *api.CallHandoff  `json:"call_handoff,omitempty"`
	InboxApproval    *InboxApproval    `json:"inbox_approval,omitempty"`
	UntrustedInterop bool              `json:"untrusted_interop,omitempty"`
	CanvasSelection  *canvas.Selection `json:"canvas_selection,omitempty"`
	Participant      *api.Participant  `json:"participant,omitempty"`
	Text             string
	Images           []api.Attachment
	ParentGrant      json.RawMessage `json:"parent_grant,omitempty"`
}

// AllowsInitiatingActor fences a group control to the actor who initiated the
// original run, including a delegated task that inherited that participant.
func (r Run) AllowsInitiatingActor(ctx context.Context) bool {
	actor, ok := api.InitiatingParticipant(ctx)
	if !ok {
		return true
	}
	return r.InitiatedBy(actor)
}

// InitiatedBy identifies the exact room principal behind a durable run.
func (r Run) InitiatedBy(actor api.Participant) bool {
	p := ContentOf(r).Participant
	return actor.ActorID != "" && actor.ActorType != "" && p != nil && p.ActorID == actor.ActorID && p.ActorType == actor.ActorType
}

func ContentOf(r Run) QueueContent {
	var v QueueContent
	_ = json.Unmarshal(r.Input, &v)
	return v
}

// During dispatch the worker sees the latest queued text. The original input
// remains available to compare a retried submission even after edits.
func ApplyQueuedText(r *Run, text string) error {
	in := ContentOf(*r)
	if in.Text == text {
		return nil
	}
	if in.InboxApproval != nil || in.CallHandoff != nil {
		return api.ErrConflict
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(r.Input, &fields); err != nil || fields == nil {
		return api.ErrInvalid
	}
	for key := range fields {
		if strings.EqualFold(key, "text") {
			delete(fields, key)
		}
	}
	fields["Text"], _ = json.Marshal(text)
	var err error
	r.Input, err = json.Marshal(fields)
	return err
}

// Promotion adopts the active run's policy. Every explicit setting on the
// queued turn must already apply to this run, including its presentation contract.
func CanPromote(queued, active Run) bool {
	// The steer inbox contains owner-authored instructions. An external turn
	// keeps its own provenance and must execute as a separate queued turn.
	input := ContentOf(queued)
	if queued.OriginEventSeq > 0 || input.UntrustedInterop || input.InboxApproval != nil || input.CallHandoff != nil {
		return false
	}
	grant := CanonicalJSON(input.ParentGrant)
	if len(grant) > 0 && !bytes.Equal(grant, []byte("null")) && !bytes.Equal(grant, CanonicalJSON(ContentOf(active).ParentGrant)) {
		return false
	}
	var requested, current map[string]json.RawMessage
	if len(queued.Overrides) == 0 {
		return true
	}
	if json.Unmarshal(queued.Overrides, &requested) != nil {
		return false
	}
	if len(active.Overrides) > 0 && json.Unmarshal(active.Overrides, &current) != nil {
		return false
	}
	for key, value := range requested {
		other, ok := current[key]
		if !ok || !bytes.Equal(CanonicalJSON(value), CanonicalJSON(other)) {
			return false
		}
	}
	return true
}

func Steerable(r Run) bool {
	return r.Status == RunRunning || r.Status == RunWaitingRemoteJob || r.Status == RunWaitingTimer
}

func SteerCanonical(r Run, item SteerItem, images []api.Attachment) harness.SessionEvent {
	modality := api.Text
	if len(images) > 0 {
		modality = api.Image
	}
	return harness.SessionEvent{ID: item.ID, SessionID: r.SessionID, DotID: r.DotID, Owner: r.Owner, Role: api.User, Modality: modality, Subtype: "STEER", Text: item.Text, Media: images, Participant: ContentOf(r).Participant}
}
