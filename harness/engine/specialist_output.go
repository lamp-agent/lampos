package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/artifacts"
	"github.com/lamp-agent/lampos/harness/engine/internal/specialist"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

// SpecialistSynthesis preserves the type used by the public engine result.
type SpecialistSynthesis = specialist.Synthesis

var errSpecialistOutput = specialist.ErrOutput

func (s *runStep) specialistReportContext(ctx context.Context) (context.Context, error) {
	child, run := s.session, s.run
	if !api.IsSystemAgentID(child.AgentID) || child.Kind != harness.Task || child.Owner != run.Owner || child.DotID != run.DotID ||
		child.ID != run.SessionID || run.ParentSessionID == "" || child.ParentSessionID != run.ParentSessionID ||
		child.SpawnedFromEventID == "" || s.h.cfg.Durable == nil || s.h.cfg.Agents == nil {
		return ctx, api.ErrForbidden
	}
	check := func() error {
		if err := s.h.cfg.Durable.CheckRunLease(ctx, run); err != nil {
			return err
		}
		if err := s.h.checkAgentRevision(ctx, child, s.profile); err != nil {
			return err
		}
		if child.AppID != "" {
			actor, ok := api.InitiatingParticipant(ctx)
			if !ok || !run.InitiatedBy(actor) {
				return api.ErrForbidden
			}
			if err := store.AuthorizeSessionParticipant(ctx, s.h.cfg.Store, child); err != nil {
				return err
			}
			// The initiating run proves who started the child. The parent
			// room must still admit that participant on its active history.
			parent, err := s.h.cfg.Store.Get(ctx, run.Owner, run.ParentSessionID)
			if err != nil {
				return err
			}
			if parent.ID != run.ParentSessionID || parent.Owner != run.Owner || parent.DotID != child.DotID || parent.AppID != child.AppID {
				return api.ErrForbidden
			}
			if err = store.AuthorizeSessionParticipant(ctx, s.h.cfg.Store, parent); err != nil {
				return err
			}
		}
		return nil
	}
	if err := check(); err != nil {
		return ctx, err
	}
	return artifacts.WithRegistrationFence(ctx, check), nil
}

// The published schema governs which result the model may produce.
func (h *DynamicHarness) specialistAnswer(raw string, contract *api.DelegationContract) (SpecialistSynthesis, string, error) {
	if contract == nil || !utf8.ValidString(raw) || h.schemas.Validate(providers.ToolDefinition{Name: "specialist_result", Parameters: contract.OutputSchema}, []byte(raw)) != nil {
		return SpecialistSynthesis{}, "", errSpecialistOutput
	}
	return specialist.ModelAnswer(raw)
}

func (s *runStep) specialistOutput(ctx context.Context, raw string) (string, string, int64, error) {
	ctx, err := s.specialistReportContext(ctx)
	if err != nil {
		return "", "", 0, err
	}
	contract := s.profile.DelegationContract
	if s.session.AgentID == travelSpecialist || s.session.AgentID == analystSpecialist {
		// Removing the itinerary via a map must not hide duplicate keys.
		if !specialist.UniqueJSON(raw) {
			return "", "", 0, errSpecialistOutput
		}
		// Validate the provider's actual response before the host replaces its
		// numerical claims. The travel validator owns the additional itinerary.
		var model map[string]json.RawMessage
		if json.Unmarshal([]byte(raw), &model) != nil {
			return "", "", 0, errSpecialistOutput
		}
		if s.session.AgentID == travelSpecialist {
			delete(model, "itinerary")
		}
		base, _ := json.Marshal(model)
		if _, _, err := s.h.specialistAnswer(string(base), contract); err != nil {
			return "", "", 0, err
		}
		raw, err = s.verifySpecialistComputation(ctx, raw)
		if err != nil {
			return "", "", 0, err
		}
	}
	return s.h.projectSpecialistOutput(ctx, s.run.Owner, s.run.ParentSessionID, raw, contract)
}

func (h *DynamicHarness) projectSpecialistOutput(ctx context.Context, owner api.Scope, parentID, raw string, contract *api.DelegationContract) (string, string, int64, error) {
	answer, detail, err := h.specialistAnswer(raw, contract)
	if err != nil {
		return "", "", 0, err
	}
	limit := contract.MaxSummaryTokens
	if limit == 0 {
		limit = 800
	}
	limit = min(limit, specialist.MaxSummaryBytes)
	body, _ := json.Marshal(answer)
	if len(raw) <= specialist.MaxSummaryBytes && detail == "" && len(body) <= limit {
		return string(body), "", 0, nil
	}
	if h.cfg.Artifacts == nil {
		return "", "", 0, errors.New("specialist detail artifact storage unavailable")
	}
	mime, payload := "text/plain", detail
	// When a summary itself has to shrink, preserve every field and source in
	// the full document. A short summary can point directly at a report.
	if detail == "" || len(body)+len("artifact://")+36 > limit {
		mime, payload = "application/json", raw
	}
	// All host artifact URIs have the same encoded length. Check the budget
	// before publishing so an impossible contract cannot leave an unused object.
	if _, err := answer.Compact(limit - len("artifact://") - 36); err != nil {
		return "", "", 0, err
	}
	ref, err := h.cfg.Artifacts.Put(ctx, owner, parentID, mime, []byte(payload))
	if err != nil {
		if errors.Is(err, api.ErrForbidden) || errors.Is(err, registry.ErrUnauthorizedForAgent) || errors.Is(err, api.ErrInvalid) || errors.Is(err, store.ErrStaleLeaseFence) {
			return "", "", 0, err
		}
		return "", "", 0, fmt.Errorf("%w: publish specialist detail: %w", errCheckpointIO, err)
	}
	if _, ok := api.ParseArtifactURI(ref.URI); !ok {
		return "", "", 0, errSpecialistOutput
	}
	answer.DetailArtifactURI = ref.URI
	compact, err := answer.Compact(limit)
	return compact, ref.URI, int64(len(payload)), err
}

func specialistReceipt(text string) (*SpecialistSynthesis, error) {
	summary, err := specialist.Receipt(text)
	if err != nil {
		return nil, errInvalidCheckpoint
	}
	return summary, nil
}

// Rehydrate host-produced specialist receipts as nested JSON. The persisted
// swarm snapshot keeps its compact string representation for journal replay.
func (s *runStep) specialistSwarmResults(ctx context.Context, raw json.RawMessage) (json.RawMessage, error) {
	var snapshot map[string]json.RawMessage
	var members []map[string]json.RawMessage
	if json.Unmarshal(raw, &snapshot) != nil || json.Unmarshal(snapshot["members"], &members) != nil {
		return nil, errInvalidCheckpoint
	}
	changed := false
	for _, m := range members {
		var id, sid, status, text, uri string
		if json.Unmarshal(m["target_agent_id"], &id) != nil || !api.IsSystemAgentID(id) {
			continue
		}
		if json.Unmarshal(m["status"], &status) != nil {
			return nil, errInvalidCheckpoint
		}
		if status != string(store.RunCompleted) {
			continue
		}
		if json.Unmarshal(m["child_session_id"], &sid) != nil || json.Unmarshal(m["summary_text"], &text) != nil || json.Unmarshal(m["detail_artifact_uri"], &uri) != nil {
			return nil, errInvalidCheckpoint
		}
		child, err := s.h.cfg.Store.Get(ctx, s.run.Owner, sid)
		if err != nil {
			return nil, err
		}
		if child.AgentID != id || child.ParentSessionID != s.session.ID || child.Owner != s.session.Owner || child.DotID != s.session.DotID || child.AppID != s.session.AppID {
			return nil, api.ErrForbidden
		}
		if err = s.h.checkSessionAgent(ctx, child); err != nil {
			return nil, err
		}
		if err = store.AuthorizeSessionParticipant(ctx, s.h.cfg.Store, child); err != nil {
			return nil, err
		}
		answer, err := specialistReceipt(text)
		if err != nil || answer.DetailArtifactURI != uri {
			return nil, errInvalidCheckpoint
		}
		m["synthesis"], _ = json.Marshal(answer)
		delete(m, "summary_text")
		delete(m, "detail_artifact_uri")
		changed = true
	}
	if !changed {
		return raw, nil
	}
	snapshot["members"], _ = json.Marshal(members)
	return json.Marshal(snapshot)
}
