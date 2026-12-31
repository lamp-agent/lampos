package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/sse"
	"github.com/lamp-agent/lampos/harness/memory"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/admission"
	delivery "github.com/lamp-agent/lampos/pkg/stream"
)

// Read the same committed journal for catch-up and live data. A replica
// handoff or an append between polls cannot lose the transition to live.
func (s *service) workbenchStream(w http.ResponseWriter, r *http.Request, owner api.Scope) {
	s.sessionEventStream(w, r, owner, false)
}

func (s *service) sessionEventStream(w http.ResponseWriter, r *http.Request, owner api.Scope, neutral bool) {
	cursor, err := workbenchCursor(r, true)
	if err != nil {
		fail(w, err)
		return
	}
	lease := s.streams.AdmitHTTP(w, owner, admission.EventStream)
	if lease == nil {
		return
	}
	defer lease.Release()
	life := sse.NewLifetime(r.Context(), authorizationDeadline(r.Context()))
	defer life.Close()
	r = r.WithContext(life.Context())
	q := workbenchRequest{Action: "stream", Owner: owner, ID: r.PathValue("session_id"), After: cursor, Limit: store.MaxPageSize}
	// Register before the snapshot so a commit racing that read can't leave
	// us asleep. A hint never authorizes a read or advances the SSE cursor.
	wake, unwatch := s.watermarks.watch(q.ID)
	defer unwatch()
	page, err := s.workbench(r.Context(), q)
	if err != nil {
		workbenchError(w, err)
		return
	}
	principal, app := appCaller(r.Context())
	verify := func() bool {
		if s.shadowOnly {
			check, ok := r.Context().Value(drillRecheckKey{}).(func() bool)
			return ok && check() && life.Context().Err() == nil
		}
		if app {
			p, e := s.authenticatedApp(r)
			if e != nil || p.Owner != owner || p.Actor != principal.Actor || p.ActorType != principal.ActorType || !slices.Contains(p.Policy.Allowed, principal.AgentID) || s.guardAppRoute(r, &p) != nil {
				return false
			}
			life.Tighten(p.Deadline)
		} else {
			who, d, ok := s.access.authenticateDeadline(r)
			if !ok || who != owner || s.guardOrgRole(r.Context(), owner, "viewer") != nil {
				return false
			}
			life.Tighten(d)
		}
		return life.Active()
	}
	if !verify() {
		callProblem(w, http.StatusUnauthorized, "stream_authorization_lost")
		return
	}
	if !setAuthorizationTTL(w, life.Deadline()) {
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Accel-Buffering", "no")
	ctrl := http.NewResponseController(w)
	flush := func() error {
		if !life.Active() {
			return context.Canceled
		}
		if err := ctrl.Flush(); err != nil {
			return err
		}
		_ = ctrl.SetWriteDeadline(time.Time{})
		return nil
	}
	if !life.Active() {
		return
	}
	if err = ctrl.SetWriteDeadline(life.WriteDeadline(10 * time.Second)); err != nil {
		callProblem(w, http.StatusServiceUnavailable, "stream_deadline_unavailable")
		return
	}
	if _, err = fmt.Fprint(w, ": connected\n\n"); err != nil || flush() != nil {
		return
	}
	batch := delivery.NewBatch(lease.QueueBytes)
	idle := 250 * time.Millisecond
	lastWrite := time.Now()
	refreshPolicyAt := lastWrite.Add(5 * time.Second)
	for {
		if !life.Active() {
			return
		}
		// A long-lived watch must relinquish its authorization when the
		// access token expires. Reconnecting resumes after the last SSE id.
		if app {
			now := time.Now()
			if principal.ExpiresAt != 0 && now.Unix() >= principal.ExpiresAt {
				return
			}
			if len(page.Events) > 0 || !now.Before(refreshPolicyAt) {
				if !verify() {
					return
				}
				refreshPolicyAt = now.Add(5 * time.Second)
			}
		} else if !verify() {
			return
		}
		if len(page.Events) > 0 {
			if ctrl.SetWriteDeadline(life.WriteDeadline(10*time.Second)) != nil {
				return
			}
			for _, ev := range page.Events {
				if ev.Seq != q.After+1 || ev.Type == "" || strings.ContainsAny(ev.Type, "\r\n\x00") {
					return
				}
				if ev.Type == "tool.result" {
					ev.Data = memory.PublicJournal(ev.Data)
				}
				wire := workbenchStreamEvent{Seq: ev.Seq, SessionID: q.ID, RunID: ev.RunID, Type: ev.Type, Data: ev.Data}
				if neutral {
					wire.Type, wire.Data = neutralEvent(ev)
				}
				data, err := json.Marshal(wire)
				if err != nil {
					return
				}
				if !life.Active() {
					return
				}
				if err = batch.Event(w, ev.Seq, wire.Type, data, ev.Type == "text.delta" || ev.Type == "assistant.thinking.delta"); err != nil {
					return
				}
				q.After = ev.Seq
			}
			if !life.Active() || batch.Drain(w) != nil || flush() != nil {
				return
			}
			lastWrite = time.Now()
			idle = 250 * time.Millisecond
		} else if time.Since(lastWrite) >= 10*time.Second {
			if !life.Active() {
				return
			}
			if ctrl.SetWriteDeadline(life.WriteDeadline(10*time.Second)) != nil {
				return
			}
			if _, err = fmt.Fprint(w, ": keepalive\n\n"); err != nil || flush() != nil {
				return
			}
			lastWrite = time.Now()
		}
		if len(page.Events) < q.Limit {
			select {
			case <-r.Context().Done():
				return
			case <-wake:
			case <-time.After(idle):
				if len(page.Events) == 0 {
					idle = min(2*idle, time.Second)
				}
			}
		}
		page, err = s.workbench(r.Context(), q)
		if err != nil {
			return
		}
	}
}

type eventProjection struct {
	name, fields string
}

const (
	runStatusFields = "status checkpoint_step lease_epoch crash_takeover_count phase"
	steerFields     = "id session_id run_id text status event_seq"
	toolFields      = "call_id tool_name step event_id"
)

// Only documented fields leave the platform. Unknown journal records still
// advance the public cursor, so a reconnect can resume on any replica.
var neutralEvents = map[string]eventProjection{
	"agent.canvas.created":            {"agent.canvas.created", "canvas_id session_id current_revision title kind language updated_by"},
	"agent.canvas.patched":            {"agent.canvas.patched", "canvas_id session_id current_revision title kind language updated_by"},
	"agent.canvas.user_updated":       {"agent.canvas.user_updated", "canvas_id session_id current_revision title kind language updated_by"},
	"agent.workspace.checkpoint":      {"agent.workspace.checkpoint", "checkpoint_id seq_no step_no target_kind files_changed_count lines_added lines_deleted"},
	"swarm.updated":                   {"agent.swarm.updated", "swarm_group_id parent_tool_call_id status join_policy quorum_count timeout_at members"},
	"agent.preview.ready":             {"agent.preview.ready", "port label visibility"},
	"agent.plan.updated":              {"agent.plan.updated", "session_id run_id revision goal items"},
	"text.delta":                      {"agent.message.delta", "step text"},
	"assistant.thinking.delta":        {"agent.thinking.delta", "step text"},
	"model.started":                   {"agent.model.started", "step"},
	"model.usage":                     {"agent.model.usage", "step usage"},
	"turn.started":                    {"agent.run.started", "step event_id"},
	"turn.completed":                  {"agent.run.completed", "step event_id text personal_pulse"},
	"turn.failed":                     {"agent.run.failed", "step event_id code"},
	"tool.call":                       {"agent.tool.proposed", toolFields},
	"tool.result":                     {"agent.tool.completed", toolFields + " result"},
	"agent.tool.started":              {"agent.tool.started", toolFields},
	"run.status":                      {"agent.run.status", runStatusFields},
	"run.resuming":                    {"agent.run.resuming", runStatusFields},
	"run.quarantined":                 {"agent.run.quarantined", runStatusFields},
	"session.call_turn":               {"agent.session.call_turn", "event_id seq_no call_id turn_id role modality"},
	"agent.queue.updated":             {"agent.queue.updated", "item_id session_id status"},
	"agent.steer.applied":             {"agent.steer.applied", steerFields},
	"agent.steer.expired":             {"agent.steer.expired", steerFields},
	"agent.interaction.ask_user":      {"agent.interaction.ask_user", "kind interaction_id call_id tool_name question options allow_multiple allow_freeform"},
	"agent.interaction.hitl_required": {"agent.interaction.hitl_required", "kind interaction_id call_id tool_name proposed_args risk_reason allowed_decisions"},
	"agent.interaction.resolved":      {"agent.interaction.resolved", "interaction_id call_id tool_name decision modified_args feedback option_ids freeform decided_at"},
}

func neutralEvent(ev store.RunEvent) (string, json.RawMessage) {
	p, ok := neutralEvents[ev.Type]
	if !ok {
		return "agent.stream.cursor", nil
	}
	var stored map[string]json.RawMessage
	if json.Unmarshal(ev.Data, &stored) != nil {
		return p.name, nil
	}
	public := make(map[string]json.RawMessage)
	if ev.Type == "agent.preview.ready" {
		public["preview_id"], _ = json.Marshal(strconv.FormatUint(ev.Seq, 10))
	}
	for field := range strings.FieldsSeq(p.fields) {
		if raw, ok := stored[field]; ok {
			switch {
			case ev.Type == "swarm.updated" && field == "members":
				raw = publicRows(raw, "task_key target_agent_id child_session_id child_run_id max_token_budget status summary_text detail_artifact_uri")
			case ev.Type == "agent.plan.updated" && field == "items":
				raw = publicRows(raw, "item_id position title status required assigned_agent_id acceptance_criteria outcome_note")
			case ev.Type == "swarm.updated" || ev.Type == "agent.plan.updated" || ev.Type == "agent.preview.ready" || ev.Type == "agent.workspace.checkpoint" || strings.HasPrefix(ev.Type, "agent.canvas."):
				raw = bytes.TrimSpace(raw)
				if len(raw) == 0 || raw[0] == '{' || raw[0] == '[' {
					continue
				}
			}
			if len(raw) > 0 {
				public[field] = raw
			}
		}
	}
	if ev.Type == "agent.interaction.hitl_required" {
		api.SetInteractionWarning(public)
	}
	data, _ := json.Marshal(public)
	return p.name, data
}

func publicRows(raw json.RawMessage, columns string) json.RawMessage {
	var records []map[string]json.RawMessage
	if json.Unmarshal(raw, &records) != nil {
		return nil
	}
	allowed := strings.Fields(columns)
	for _, record := range records {
		for name, value := range record {
			value = bytes.TrimSpace(value)
			if !slices.Contains(allowed, name) || len(value) == 0 || value[0] == '{' || value[0] == '[' {
				delete(record, name)
			} else if name == "detail_artifact_uri" {
				var ref string
				_ = json.Unmarshal(value, &ref)
				if _, ok := api.ParseArtifactURI(ref); !ok {
					delete(record, name)
				}
			}
		}
	}
	out, _ := json.Marshal(records)
	return out
}
