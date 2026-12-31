package gateway

import (
	"encoding/json"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/memory"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/boundary"
)

type sessionInfo struct {
	ForkedFrom         string       `json:"forked_from_session_id,omitempty"`
	ForkPoint          uint64       `json:"fork_point_seq_no"`
	ActiveHead         uint64       `json:"active_head_seq_no"`
	LastSeq            uint64       `json:"last_seq_no"`
	LineageRevision    uint64       `json:"lineage_revision"`
	AppID              string       `json:"app_id,omitempty"`
	ExternalSessionKey string       `json:"external_session_key,omitempty"`
	Topology           string       `json:"topology,omitempty"`
	AgentID            string       `json:"agent_id"`
	AgentVersion       int          `json:"agent_version"`
	ID                 string       `json:"id"`
	DotID              string       `json:"dot_id"`
	Kind               harness.Kind `json:"kind"`
	Status             string       `json:"status"`
	Title              string       `json:"title,omitempty"`
	Parent             string       `json:"parent_session_id,omitempty"`
	Origin             string       `json:"spawned_from_event_id,omitempty"`
}

func sessionJSON(s harness.Session) sessionInfo {
	return sessionInfo{
		ID: s.ID, AgentID: s.AgentID, AgentVersion: s.AgentVersion, DotID: s.DotID, Kind: s.Kind,
		Status: "ACTIVE", Title: s.Title, Parent: s.ParentSessionID, Origin: s.SpawnedFromEventID,
		AppID: s.AppID, ExternalSessionKey: s.ExternalSessionKey, Topology: s.Topology,
		ForkedFrom: s.ForkedFromSessionID, ForkPoint: s.ForkPointSeqNo,
		ActiveHead: s.ActiveHead(), LastSeq: s.LastSeq, LineageRevision: s.LineageRevision,
	}
}

func (s *service) bootstrap(w http.ResponseWriter, r *http.Request, owner api.Scope) {
	dot, primary, err := s.control().EnsureDot(r.Context(), owner)
	if err != nil {
		fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"user_id": owner.UserID, "dot_id": dot.ID, "primary_session": sessionJSON(primary)})
}

func readTitle(w http.ResponseWriter, r *http.Request) (string, error) {
	var body struct {
		Title string `json:"title"`
	}
	if err := decodeCallJSON(http.MaxBytesReader(w, r.Body, 4096), &body); err != nil {
		return "", api.ErrInvalid
	}
	title := strings.TrimSpace(body.Title)
	if title == "" || utf8.RuneCountInString(title) > 200 || strings.ContainsRune(title, 0) {
		return "", api.ErrInvalid
	}
	return title, nil
}

func (s *service) createTask(w http.ResponseWriter, r *http.Request, owner api.Scope) {
	title, err := readTitle(w, r)
	if err != nil {
		fail(w, err)
		return
	}
	task, err := s.createManualTask(r.Context(), owner, title)
	if err != nil {
		fail(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, sessionJSON(task))
}

func pageSize(r *http.Request) (int, error) {
	raw := r.URL.Query().Get("limit")
	if raw == "" {
		return 50, nil
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n < 1 || n > store.MaxPageSize {
		return 0, api.ErrInvalid
	}
	return n, nil
}

func (s *service) listTasks(w http.ResponseWriter, r *http.Request, owner api.Scope) {
	limit, err := pageSize(r)
	if err != nil {
		fail(w, err)
		return
	}
	tasks, err := s.control().ListTasks(r.Context(), owner, r.URL.Query().Get("after"), limit)
	if err != nil {
		fail(w, err)
		return
	}
	out := make([]sessionInfo, 0, len(tasks))
	for _, task := range tasks {
		out = append(out, sessionJSON(task))
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *service) task(w http.ResponseWriter, r *http.Request, owner api.Scope) {
	id := r.PathValue("session_id")
	if r.Method == http.MethodDelete {
		s.deleteTask(w, r, owner, id)
		return
	}
	task, err := s.control().Get(r.Context(), owner, id)
	if err != nil {
		fail(w, err)
		return
	}
	if task.Kind != harness.Task {
		fail(w, api.ErrForbidden)
		return
	}
	switch r.Method {
	case http.MethodPatch:
		title, err := readTitle(w, r)
		if err != nil {
			fail(w, err)
			return
		}
		if err = s.control().RenameTask(r.Context(), owner, id, title); err != nil {
			fail(w, err)
			return
		}
		task.Title = title
	}
	writeJSON(w, http.StatusOK, sessionJSON(task))
}

type callTurnInfo struct {
	CallID string `json:"call_id"`
	TurnID string `json:"turn_id"`
	TTFAMs *int64 `json:"ttfa_ms,omitempty"`
}

type eventInfo struct {
	RunID              string              `json:"run_id,omitempty"`
	PersonalPulse      bool                `json:"personal_pulse,omitempty"`
	Proactive          bool                `json:"proactive,omitempty"`
	SourceSessionID    string              `json:"source_session_id,omitempty"`
	Participant        *api.Participant    `json:"participant,omitempty"`
	ExternalMessageID  string              `json:"external_message_id,omitempty"`
	BotHopCount        int                 `json:"bot_hop_count,omitempty"`
	ID                 string              `json:"id"`
	SessionID          string              `json:"session_id"`
	Seq                uint64              `json:"seq_no"`
	Coverage           uint64              `json:"covered_through,omitempty"`
	CachedPromptTokens uint64              `json:"cached_prompt_tokens"`
	InputTokens        uint64              `json:"input_tokens"`
	OutputTokens       uint64              `json:"output_tokens"`
	Role               api.Role            `json:"role"`
	Modality           api.Modality        `json:"modality"`
	Subtype            string              `json:"subtype,omitempty"`
	Text               string              `json:"text,omitempty"`
	Media              []map[string]string `json:"media,omitempty"`
	Tool               json.RawMessage     `json:"tool,omitempty"`
	Call               *callTurnInfo       `json:"call,omitempty"`
}

func (s *service) history(w http.ResponseWriter, r *http.Request, owner api.Scope) {
	after := uint64(0)
	limit, err := pageSize(r)
	if err != nil {
		fail(w, err)
		return
	}
	if value := r.URL.Query().Get("after_seq"); value != "" {
		after, err = strconv.ParseUint(value, 10, 64)
		if err != nil {
			fail(w, api.ErrInvalid)
			return
		}
	}
	events, err := s.control().History(r.Context(), owner, r.PathValue("session_id"), after, limit)
	if err != nil {
		fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, publicEvents(events))
}

func publicEvents(events []harness.SessionEvent) []eventInfo {
	out := make([]eventInfo, 0, len(events))
	tools := make(memory.ToolHistory)
	for _, e := range events {
		item := eventInfo{SourceSessionID: e.SourceSessionID,
			Participant: e.Participant, ExternalMessageID: e.ExternalMessageID, BotHopCount: e.BotHopCount,
			ID: e.ID, SessionID: e.SessionID, Seq: e.Seq, Coverage: e.CoveredThrough,
			InputTokens: e.InputTokens, OutputTokens: e.OutputTokens, CachedPromptTokens: e.CachedPromptTokens,
			Role: e.Role, Modality: e.Modality, Subtype: e.Subtype, Text: e.Text, Tool: tools.Project(e),
		}
		// Final assistant metadata contains private execution provenance used by
		// the authenticated harvester. Public messages expose only tool receipts.
		if e.Role == api.Assistant && e.Modality != api.ToolUse {
			var meta struct {
				PersonalPulse bool   `json:"lamp_personal_pulse"`
				Proactive     bool   `json:"lamp_eval_proactive"`
				Origin        uint64 `json:"lamp_eval_origin_seq"`
				FeedbackRunID string `json:"lamp_feedback_run_id"`
			}
			if e.Modality == api.Text && json.Unmarshal(e.Tool, &meta) == nil {
				item.PersonalPulse = meta.PersonalPulse
				item.Proactive = meta.Proactive
				// Inherited rows describe the source branch. Never infer a run
				// from adjacent messages, text, or the current session's last run.
				if e.SourceSessionID == "" && e.Call == nil && e.Participant == nil && e.BotHopCount == 0 &&
					e.ExternalMessageID == "" && e.Subtype == "" && !meta.PersonalPulse && !meta.Proactive &&
					meta.Origin > 0 && meta.Origin < e.Seq && validCallID(meta.FeedbackRunID) {
					item.RunID = meta.FeedbackRunID
				}
			}
			item.Tool = nil
		}
		for _, a := range e.Media {
			item.Media = append(item.Media, map[string]string{"uri": a.URI, "mime": a.MIME})
		}
		if e.Call != nil {
			item.Call = &callTurnInfo{CallID: e.Call.CallID, TurnID: e.Call.TurnID, TTFAMs: e.Call.TTFAMs}
		}
		out = append(out, item)
	}
	return out
}

func (s *service) upload(w http.ResponseWriter, r *http.Request, owner api.Scope) {
	if s.objects == nil && (s.media.directory == "" || erasureEnabled()) {
		callProblem(w, http.StatusServiceUnavailable, "media_unavailable")
		return
	}
	ctrl := http.NewResponseController(w)
	_ = ctrl.SetReadDeadline(time.Now().Add(45 * time.Second))
	defer ctrl.SetReadDeadline(time.Time{})
	r.Body = http.MaxBytesReader(w, r.Body, mediaLimit+(32<<10))
	image, err := readImageUpload(r)
	if err != nil {
		fail(w, api.ErrInvalid)
		return
	}
	// Recheck the erasure fence after reading the complete bounded request.
	if !s.allowMediaUpload(w, r, owner) {
		return
	}
	attachment, id, err := s.saveMedia(r.Context(), owner, image)
	if err != nil {
		fail(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, map[string]string{"attachment_id": id, "media_type": attachment.MIME})
}

func readImageUpload(r *http.Request) (boundary.VerifiedMedia, error) {
	var image boundary.VerifiedMedia
	parts, err := r.MultipartReader()
	if err != nil {
		return image, err
	}
	for {
		part, err := parts.NextPart()
		if err == io.EOF {
			break
		}
		if err != nil {
			return boundary.VerifiedMedia{}, err
		}
		if part.FileName() != "" {
			if part.FormName() != "file" || image.MIME() != "" {
				return boundary.VerifiedMedia{}, api.ErrInvalid
			}
			image, err = inspectAttachment(part)
		} else {
			_, err = io.Copy(io.Discard, part)
		}
		if err != nil {
			return boundary.VerifiedMedia{}, err
		}
	}
	if image.MIME() == "" {
		return image, api.ErrInvalid
	}
	// A multipart epilogue counts towards the request byte limit as well.
	_, err = io.Copy(io.Discard, r.Body)
	return image, err
}
