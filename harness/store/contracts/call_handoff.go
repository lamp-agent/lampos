package contracts

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/edge"
	"github.com/lamp-agent/lampos/harness"
)

// CallEventID is shared with StreamDriver. An ordinary text message, a
// generated answer and a forwarded branch event cannot establish a call.
func CallEventID(sessionID, callID, turnID string, role api.Role) string {
	b := sha256.Sum256([]byte(sessionID + "\x00" + callID + "\x00" + turnID + "\x00" + string(role)))
	b[6] = b[6]&15 | 80
	b[8] = b[8]&63 | 128
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

// The identity excludes target and task text. Conflicting confirmations of
// one final must collide even if a client generates a fresh operation key.
func CallTaskRunID(owner api.Scope, q api.CallTask) string {
	return harness.OperationID("call-handoff-v1", owner.TenantID, owner.UserID, q.SourceSessionID, q.SourceEventID)
}

func ValidCallTask(q api.CallTask, text string) bool {
	if !ValidID(q.SessionID) || !ValidID(q.SourceSessionID) || !ValidID(q.SourceEventID) ||
		q.SourceSeq == 0 || len(text) > 8192 || !utf8.ValidString(text) || strings.TrimSpace(text) == "" || strings.ContainsRune(text, 0) {
		return false
	}
	f := q.EdgeRead
	return f == nil || edge.ValidBindingID(f.DeviceID) && edge.ValidBindingID(f.MountID) && f.Path != "." && edge.ValidPath(f.Path)
}

// ReviewCallTask must receive the active, owner-authorized source row. Fetch
// the row again under the session lock on admission, even after a preview.
func ReviewCallTask(source, target harness.Session, page []harness.SessionEvent, q api.CallTask, text string) (api.CallHandoff, error) {
	var h api.CallHandoff
	if !ValidCallTask(q, text) {
		return h, api.ErrInvalid
	}
	if source.ID != q.SourceSessionID || target.ID != q.SessionID || target.Owner != source.Owner || source.DotID != target.DotID ||
		source.Kind != harness.Primary || source.AppID != "" || target.AppID != "" || target.ParentSessionID != "" || target.ForkedFromSessionID != "" ||
		target.AgentVersion < 1 || api.IsSystemAgentID(target.AgentID) || api.IsSystemAgentID(source.AgentID) || strings.HasPrefix(source.Owner.TenantID, "app.") ||
		len(page) != 1 {
		return h, ErrNotFound
	}
	e := page[0]
	if e.ID != q.SourceEventID || e.Seq != q.SourceSeq || e.Seq > source.ActiveHead() || e.SessionID != source.ID || e.Owner != source.Owner || e.DotID != source.DotID ||
		e.SourceSessionID != "" || e.Call == nil || e.Call.CallID == "" || e.Call.TurnID == "" || e.Role != api.User ||
		e.Modality != api.AudioCall && e.Modality != api.VideoCall || strings.TrimSpace(e.Text) == "" ||
		e.ID != CallEventID(source.ID, e.Call.CallID, e.Call.TurnID, api.User) {
		return h, ErrNotFound
	}
	h = api.CallHandoff{CallTask: q, SourceAgentID: source.AgentID, SourceLineage: source.LineageRevision,
		CallID: e.Call.CallID, TurnID: e.Call.TurnID, Modality: e.Modality, AgentID: target.AgentID, AgentVersion: target.AgentVersion, TargetLineage: target.LineageRevision}
	body, err := json.Marshal([]any{"lamp.call-handoff.v1", source.Owner.TenantID, source.Owner.UserID, source.DotID, h, e.Text, text})
	if err != nil {
		return h, err
	}
	h.ActionHash = fmt.Sprintf("%x", sha256.Sum256(body))
	return h, nil
}

func CheckCallAdmission(r Run, in QueueContent, source, target harness.Session, page []harness.SessionEvent) error {
	h := in.CallHandoff
	if h == nil || in.InboxApproval != nil || r.Origin != OriginUserTurn || r.Kind != KindTurn || r.ParentRunID != "" ||
		r.Owner != target.Owner || r.SessionID != target.ID || r.DotID != target.DotID || r.ID != CallTaskRunID(r.Owner, h.CallTask) ||
		len(in.Images) != 0 || in.UntrustedInterop || in.CanvasSelection != nil || in.Participant != nil {
		return api.ErrForbidden
	}
	current, err := ReviewCallTask(source, target, page, h.CallTask, in.Text)
	if err != nil {
		return err
	}
	if !reflect.DeepEqual(*h, current) || target.ActiveHeadSeqNo != nil {
		return api.ErrConflict
	}
	return nil
}
