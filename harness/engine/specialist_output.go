package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/artifacts"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

// SpecialistSynthesis is the only successful specialist result exposed to a
// coordinator. DetailArtifactURI comes from a host receipt in that parent's
// namespace. It is never an address supplied by the model.
type SpecialistSynthesis struct {
	Status            string   `json:"status"`
	Confidence        float64  `json:"confidence"`
	ExecutiveSummary  string   `json:"executive_summary"`
	Citations         []string `json:"citations"`
	DetailArtifactURI string   `json:"detail_artifact_uri"`
}

const maxSpecialistSummaryBytes = 4096

var errSpecialistOutput = fmt.Errorf("%w: invalid specialist output", api.ErrInvalid)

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

// Decode with unique member names, including nested computational evidence.
func uniqueSpecialistJSON(raw string) bool {
	if !utf8.ValidString(raw) || !json.Valid([]byte(raw)) {
		return false
	}
	d := json.NewDecoder(strings.NewReader(raw))
	d.UseNumber()
	var value func() bool
	value = func() bool {
		t, err := d.Token()
		if err != nil {
			return false
		}
		delim, ok := t.(json.Delim)
		if !ok {
			return true
		}
		if delim != '{' && delim != '[' {
			return false
		}
		var keys map[string]bool
		if delim == '{' {
			keys = map[string]bool{}
		}
		for d.More() {
			if keys != nil {
				t, e := d.Token()
				k, ok := t.(string)
				if e != nil || !ok || keys[k] {
					return false
				}
				keys[k] = true
			}
			if !value() {
				return false
			}
		}
		_, err = d.Token()
		return err == nil
	}
	if !value() {
		return false
	}
	_, err := d.Token()
	return err == io.EOF
}

// Validate the delivered model object, including the contract's required
// fields. Reject duplicate keys before any projection can silently choose a
// different value than the schema validator or the downstream consumer.
func (h *DynamicHarness) specialistAnswer(raw string, contract *api.DelegationContract) (SpecialistSynthesis, string, error) {
	var answer SpecialistSynthesis
	if contract == nil || !utf8.ValidString(raw) || h.schemas.validate(providers.ToolDefinition{Name: "specialist_result", Parameters: contract.OutputSchema}, []byte(raw)) != nil {
		return answer, "", errSpecialistOutput
	}
	d := json.NewDecoder(strings.NewReader(raw))
	if _, err := d.Token(); err != nil {
		return answer, "", errSpecialistOutput
	}
	seen := make(map[string]bool, 5)
	var detail string
	for d.More() {
		key, err := d.Token()
		name, _ := key.(string)
		if err != nil || seen[name] {
			return answer, "", errSpecialistOutput
		}
		seen[name] = true
		var field any
		switch name {
		case "status":
			field = &answer.Status
		case "confidence":
			field = &answer.Confidence
		case "executive_summary":
			field = &answer.ExecutiveSummary
		case "citations":
			field = &answer.Citations
		case "detail":
			field = &detail
		default:
			return answer, "", errSpecialistOutput
		}
		if d.Decode(field) != nil {
			return answer, "", errSpecialistOutput
		}
	}
	if !seen["confidence"] || answer.Confidence < 0 || answer.Confidence > 1 || strings.TrimSpace(answer.Status) == "" ||
		strings.TrimSpace(answer.ExecutiveSummary) == "" || answer.Citations == nil || len(answer.Citations) > 16 {
		return answer, "", errSpecialistOutput
	}
	for _, cite := range answer.Citations {
		if strings.TrimSpace(cite) == "" {
			return answer, "", errSpecialistOutput
		}
	}
	return answer, detail, nil
}

// Count the serialized object, including escaping, metadata and citations.
// A UTF-8 byte per token is the same conservative bound used for core memory.
// Retain a prefix of complete citations and clip only at code point boundaries.
func compactSynthesis(answer SpecialistSynthesis, limit int) (string, error) {
	encoded := func() string { b, _ := json.Marshal(answer); return string(b) }
	if full := encoded(); len(full) <= limit {
		return full, nil
	}
	original := answer.ExecutiveSummary
	answer.ExecutiveSummary = "…"
	for len(answer.Citations) > 0 && len(encoded())+min(128, len(original)) > limit {
		answer.Citations = answer.Citations[:len(answer.Citations)-1]
	}
	if len(encoded()) > limit {
		return "", errSpecialistOutput
	}
	answer.ExecutiveSummary = original
	if full := encoded(); len(full) <= limit {
		return full, nil
	}
	if len(original) > limit {
		original = original[:limit]
		for !utf8.ValidString(original) {
			original = original[:len(original)-1]
		}
	}
	runes := []rune(original)
	low, high := 0, len(runes)
	for low < high {
		mid := (low + high + 1) / 2
		answer.ExecutiveSummary = string(runes[:mid]) + "…"
		if len(encoded()) <= limit {
			low = mid
		} else {
			high = mid - 1
		}
	}
	if low == 0 {
		return "", errSpecialistOutput
	}
	answer.ExecutiveSummary = string(runes[:low]) + "…"
	return encoded(), nil
}

func (s *runStep) specialistOutput(ctx context.Context, raw string) (string, string, int64, error) {
	ctx, err := s.specialistReportContext(ctx)
	if err != nil {
		return "", "", 0, err
	}
	contract := s.profile.DelegationContract
	if !uniqueSpecialistJSON(raw) {
		return "", "", 0, errSpecialistOutput
	}
	if s.session.AgentID == travelSpecialist || s.session.AgentID == analystSpecialist {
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
	limit = min(limit, maxSpecialistSummaryBytes)
	body, _ := json.Marshal(answer)
	if len(raw) <= maxSpecialistSummaryBytes && detail == "" && len(body) <= limit {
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
	if _, err := compactSynthesis(answer, limit-len("artifact://")-36); err != nil {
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
	compact, err := compactSynthesis(answer, limit)
	return compact, ref.URI, int64(len(payload)), err
}

func specialistReceipt(text string) (*SpecialistSynthesis, error) {
	var fields map[string]json.RawMessage
	if len(text) > maxSpecialistSummaryBytes || !uniqueSpecialistJSON(text) || json.Unmarshal([]byte(text), &fields) != nil || len(fields) != 5 {
		return nil, errInvalidCheckpoint
	}
	for _, k := range []string{"status", "confidence", "executive_summary", "citations", "detail_artifact_uri"} {
		if len(fields[k]) == 0 || string(fields[k]) == "null" {
			return nil, errInvalidCheckpoint
		}
	}
	var answer SpecialistSynthesis
	d := json.NewDecoder(strings.NewReader(text))
	d.DisallowUnknownFields()
	if d.Decode(&answer) != nil || answer.Citations == nil || len(answer.Citations) > 16 ||
		strings.TrimSpace(answer.Status) == "" || strings.TrimSpace(answer.ExecutiveSummary) == "" || answer.Confidence < 0 || answer.Confidence > 1 {
		return nil, errInvalidCheckpoint
	}
	for _, cite := range answer.Citations {
		if strings.TrimSpace(cite) == "" {
			return nil, errInvalidCheckpoint
		}
	}
	if _, ok := api.ParseArtifactURI(answer.DetailArtifactURI); !ok && answer.DetailArtifactURI != "" {
		return nil, errInvalidCheckpoint
	}
	return &answer, nil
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
