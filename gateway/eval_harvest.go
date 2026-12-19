package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/evaltrace"
	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/eval/harvester"
	"github.com/lamp-agent/lampos/gateway/agenteval"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/store"
)

const (
	harvestPageSize  = 100
	maxHarvestEvents = 4096
	maxHarvestBytes  = 8 << 20
)

func (s *service) harvestEvalSession(ctx context.Context, owner api.Scope, id string) (eval.Case, error) {
	c, err := harvester.HarvestSessionToCase(ctx, id, harvester.Options{Owner: owner, Source: s, AdditionalRedactions: s.evalRedactions})
	if err != nil {
		return c, err
	}
	var input agenteval.ReplayInput
	if err := json.Unmarshal(c.Input, &input); err != nil {
		return eval.Case{}, err
	}
	if err := input.Validate(); err != nil {
		return eval.Case{}, err
	}
	return c, nil
}

// Only canonical, final events are eligible. The stream cursor covers a
// different sequence space and is intentionally ignored. Page reads are
// bounded and may include archived task sessions with preserved history.
func (s *service) LoadEvalTrace(ctx context.Context, owner api.Scope, id string) (harvester.Trace, error) {
	return s.loadEvalTrace(ctx, owner, id, 0, nil, nil)
}

type evolutionTurnEvidence struct {
	originalPrompt string
	steers         []string
	attemptTools   []string
	historyBefore  uint64
}

// An explicit range must match the originating user event and the committed
// assistant receipt on the active lineage. The public session exporter uses
// zeroes to request the last complete conversational turn.
func (s *service) loadEvalTrace(ctx context.Context, owner api.Scope, id string, originSeq uint64, window []uint64, evidence *evolutionTurnEvidence) (harvester.Trace, error) {
	var trace harvester.Trace
	var answerSeq uint64
	if len(window) != 0 {
		answerSeq = window[len(window)-1]
	}
	if s.repo == nil {
		return trace, errEvalUnavailable
	}
	room, err := s.repo.Get(ctx, owner, id)
	if errors.Is(err, store.ErrNotFound) {
		room, err = s.repo.GetArchivedTask(ctx, owner, id)
	}
	if err != nil {
		return trace, err
	}
	if room.ID != id || room.Owner != owner {
		return trace, api.ErrForbidden
	}
	if err = s.authorizeAppAgent(ctx, owner, room.AgentID); err != nil {
		return trace, err
	}
	if err = store.AuthorizeSessionParticipant(ctx, s.repo, room); err != nil {
		return trace, err
	}
	var all []harness.SessionEvent
	total := 0
	var after uint64
	revision := room.LineageRevision
	for {
		var page []harness.SessionEvent
		var err error
		if s.workbenchHistory != nil {
			snapshot, loadErr := s.workbenchHistory.WorkbenchHistoryPage(ctx, owner, id, after, harvestPageSize)
			if loadErr != nil {
				return trace, loadErr
			}
			if revision != snapshot.LineageRevision {
				return trace, api.ErrConflict
			}
			page = snapshot.Events
		} else {
			page, err = s.repo.History(ctx, owner, id, after, harvestPageSize)
		}
		if err != nil {
			return trace, err
		}
		for _, event := range page {
			if answerSeq != 0 && event.Seq > answerSeq {
				break
			}
			if event.Owner != owner || event.SessionID != id {
				return trace, api.ErrForbidden
			}
			if event.Seq <= after {
				return trace, api.ErrConflict
			}
			total += len(event.Text) + len(event.Tool)
			if len(all) >= maxHarvestEvents || total > maxHarvestBytes {
				return trace, fmt.Errorf("%w: session exceeds export limit", api.ErrInvalid)
			}
			event.Media = nil
			all = append(all, event)
			after = event.Seq
		}
		if len(page) < harvestPageSize || (answerSeq != 0 && page[len(page)-1].Seq >= answerSeq) {
			break
		}
	}
	// Pair conversational events within a call (or within the text channel).
	// A trailing unfinished turn must not become the prompt for a past answer.
	pending := make(map[string]int)
	userAt := make(map[uint64]int)
	prompt, answer := -1, -1
	for i, e := range all {
		if !conversational(e) {
			continue
		}
		channel := harvestChannel(e)
		switch e.Role {
		case api.User:
			delete(pending, channel)
			if e.Modality != api.Image && strings.TrimSpace(e.Text) != "" {
				pending[channel] = i
				userAt[e.Seq] = i
			}
		case api.Assistant:
			user, ok := pending[channel]
			var receipt struct {
				Origin    uint64 `json:"lamp_eval_origin_seq"`
				Proactive bool   `json:"lamp_eval_proactive"`
			}
			if len(e.Tool) > 0 {
				if err := json.Unmarshal(e.Tool, &receipt); err != nil {
					return trace, err
				}
			}
			if receipt.Proactive {
				continue
			}
			if receipt.Origin != 0 {
				user, ok = userAt[receipt.Origin]
				if !ok || harvestChannel(all[user]) != channel {
					return trace, api.ErrConflict
				}
			}
			if ok && e.Modality != api.Image && strings.TrimSpace(e.Text) != "" &&
				(answerSeq == 0 || (e.Seq == answerSeq && receipt.Origin == originSeq)) {
				prompt, answer = user, i
				delete(pending, channel)
			}
		}
	}
	if prompt < 0 {
		return trace, fmt.Errorf("%w: session has no complete text turn", api.ErrConflict)
	}
	trace = harvester.Trace{Owner: owner, SessionID: id, Prompt: all[prompt].Text, Answer: all[answer].Text, Tools: []string{}, Skills: []string{}}
	if evidence != nil {
		origin := all[prompt]
		if room.AppID != "" || origin.Modality != api.Text || origin.Participant != nil || origin.BotHopCount != 0 || origin.Subtype != "" || origin.ExternalMessageID != "" {
			return harvester.Trace{}, api.ErrConflict
		}
		evidence.originalPrompt = trace.Prompt
	}
	if answerSeq != 0 {
		if all[prompt].SourceSessionID != "" || all[answer].SourceSessionID != "" {
			return harvester.Trace{}, api.ErrConflict
		}
		applied := make(map[uint64]bool, len(window))
		for _, seq := range window {
			applied[seq] = true
		}
		var task strings.Builder
		task.WriteString(trace.Prompt)
		for _, e := range all[prompt+1 : answer] {
			if !applied[e.Seq] {
				continue
			}
			if evidence != nil && len(evidence.steers) == 0 && e.Role == api.Assistant && e.Modality == api.ToolUse && e.SourceSessionID == "" {
				var proposal struct{ ToolCalls []struct{ Name string } }
				if json.Unmarshal(e.Tool, &proposal) == nil {
					for _, call := range proposal.ToolCalls {
						if call.Name != "" && len(call.Name) <= 128 && len(evidence.attemptTools) < 8 && !slices.Contains(evidence.attemptTools, call.Name) {
							evidence.attemptTools = append(evidence.attemptTools, call.Name)
						}
					}
				}
			}
			if e.Role != api.User || e.Subtype != "STEER" {
				continue
			}
			if e.Modality != api.Text || e.SourceSessionID != "" {
				return harvester.Trace{}, api.ErrConflict
			}
			if evidence != nil {
				if e.Participant != nil || e.BotHopCount != 0 || e.ExternalMessageID != "" {
					return harvester.Trace{}, api.ErrConflict
				}
				evidence.steers = append(evidence.steers, e.Text)
			}
			task.WriteString("\n\nUser correction: ")
			task.WriteString(e.Text)
		}
		trace.Prompt = task.String()
	}
	for _, e := range all[:prompt] {
		if evidence != nil && evidence.historyBefore != 0 && e.Seq >= evidence.historyBefore {
			break
		}
		if conversational(e) && (e.Role == api.User || e.Role == api.Assistant) && strings.TrimSpace(e.Text) != "" {
			trace.History = append(trace.History, harvester.Message{Role: e.Role, Text: e.Text})
			trace.Participants = append(trace.Participants, e.Participant)
		}
	}
	trace.Participants = append(trace.Participants, all[prompt].Participant)
	for _, e := range all[:answer+1] {
		if e.Participant != nil {
			trace.OtherSpeakers = append(trace.OtherSpeakers, e.Participant)
		}
	}
	if err := s.harvestInitialState(ctx, &trace, room, all[prompt], all[answer]); err != nil {
		return harvester.Trace{}, err
	}
	evidenceEnd := answer
	if evidence != nil {
		// Later working memory may already contain the correction or answer.
		evidenceEnd = prompt + 1
	}
	captureEvalEvidence(&trace, all[:evidenceEnd], prompt)
	if source, ok := s.runs.(interface {
		RunOverridesAt(context.Context, api.Scope, string, uint64) (json.RawMessage, error)
	}); ok {
		raw, err := source.RunOverridesAt(ctx, owner, id, all[prompt].Seq)
		if err != nil {
			return trace, err
		}
		if len(raw) > 0 && json.Unmarshal(raw, &trace.Overrides) != nil {
			return trace, errors.New("invalid stored run overrides")
		}
	}
	return trace, nil
}

func (s *service) harvestInitialState(ctx context.Context, t *harvester.Trace, room harness.Session, prompt, answer harness.SessionEvent) error {
	source, ok := s.repo.(interface {
		EvalDocumentStateAt(context.Context, api.Scope, string, uint64, uint64) (store.HarvestDocumentState, error)
	})
	if !ok {
		return errEvalUnavailable
	}
	docs, err := source.EvalDocumentStateAt(ctx, room.Owner, room.ID, prompt.Seq, room.LineageRevision)
	if err != nil {
		return err
	}
	for _, c := range docs.Canvases {
		t.State.Canvas = append(t.State.Canvas, harvester.Canvas{ID: c.ID, Revision: c.CurrentRevision, Title: c.Title, Kind: c.Kind, Language: c.Language, Content: c.Content})
	}
	if p := docs.Plan; p != nil {
		plan := &harvester.Plan{Revision: p.Revision, Goal: p.Goal}
		for _, it := range p.Items {
			plan.Items = append(plan.Items, harvester.PlanItem{ID: it.ID, Title: it.Title, Required: it.Required, Status: it.Status, Note: it.Note, Criteria: it.Criteria})
		}
		t.State.Plan = plan
	}
	var saved struct {
		Agent *evaltrace.AgentConfig `json:"lamp_eval_agent"`
	}
	if len(answer.Tool) > 0 && json.Unmarshal(answer.Tool, &saved) != nil {
		return api.ErrInvalid
	}
	if saved.Agent != nil && (saved.Agent.AgentID != room.AgentID || saved.Agent.AgentVersion < 1) {
		return api.ErrConflict
	}
	if saved.Agent == nil {
		// Manually appended conversation fixtures have no model execution receipt.
		saved.Agent = &evaltrace.AgentConfig{AgentID: room.AgentID, AgentVersion: room.AgentVersion, PromptStatus: "session_metadata_only"}
	}
	t.State.Agent = saved.Agent
	return nil
}

func conversational(e harness.SessionEvent) bool {
	switch e.Modality {
	case api.Text, api.Image, api.AudioCall, api.VideoCall:
		return true
	}
	return false
}

func harvestChannel(e harness.SessionEvent) string {
	if e.Call != nil {
		return e.Call.CallID
	}
	return ""
}

// Extract named projections and explicitly identified search_memory results.
// Unrelated tool payloads, arbitrary arguments, attachments and identities
// never become part of an exported benchmark.
func captureEvalEvidence(trace *harvester.Trace, events []harness.SessionEvent, prompt int) {
	var state struct {
		Projection struct {
			Mounted map[string]bool
			Leases  map[string]json.RawMessage
		} `json:"lamp_projection"`
	}
	if json.Unmarshal(events[prompt].Tool, &state) == nil {
		for name, active := range state.Projection.Mounted {
			if active {
				trace.Tools = append(trace.Tools, name)
			}
		}
		for name := range state.Projection.Leases {
			trace.Skills = append(trace.Skills, name)
		}
	}
	memoryRequests := map[string]map[string]bool{}
	targetChannel := harvestChannel(events[prompt])
	for i, e := range events {
		channel := harvestChannel(e)
		if i > prompt && channel != targetChannel {
			continue
		}
		if e.Role == api.User {
			delete(memoryRequests, channel)
		}
		if e.Modality != api.ToolUse {
			continue
		}
		var receipt struct {
			ToolCalls  []struct{ ID, Name string }
			ToolCallID string
			Parts      []struct{ Text string }
			Activity   struct{ Loaded, Used, Mounted []string } `json:"lamp_activity"`
		}
		if json.Unmarshal(e.Tool, &receipt) != nil {
			continue
		}
		if e.Role == api.Assistant {
			if memoryRequests[channel] == nil {
				memoryRequests[channel] = map[string]bool{}
			}
			for _, call := range receipt.ToolCalls {
				if i > prompt {
					trace.Tools = append(trace.Tools, call.Name)
				}
				if call.ID != "" {
					memoryRequests[channel][call.ID] = call.Name == "search_memory"
				}
			}
			continue
		}
		if e.Role != api.Tool {
			continue
		}
		if i > prompt {
			trace.Tools = append(trace.Tools, receipt.Activity.Mounted...)
			trace.Skills = append(trace.Skills, receipt.Activity.Loaded...)
			trace.Skills = append(trace.Skills, receipt.Activity.Used...)
		}
		if !memoryRequests[channel][receipt.ToolCallID] {
			continue
		}
		delete(memoryRequests[channel], receipt.ToolCallID)
		for _, part := range receipt.Parts {
			var matches []struct {
				Fact string `json:"fact"`
			}
			if json.Unmarshal([]byte(part.Text), &matches) != nil {
				continue
			}
			for _, match := range matches {
				if match.Fact != "" {
					trace.Memories = append(trace.Memories, match.Fact)
				}
			}
		}
	}
}
