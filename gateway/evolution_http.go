package gateway

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"slices"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/api/evolution/controlrpc"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/pkg/telemetry"
)

const evolutionPrefix = agentAPIPrefix + "/agents/{agent_id}/evolution"

func (s *service) initEvolutionControl() error {
	if !s.roles.Gateway || s.config.EvolutionURL == "" {
		return nil
	}
	if s.config.EvolutionControl != nil {
		return errors.New("configure one evolution control backend")
	}
	auth := s.config.authorities[identity.Gateway]
	if auth == nil {
		return errors.New("missing gateway signer for evolution control")
	}
	client, err := controlrpc.NewClient(s.config.EvolutionURL, func() (string, error) { return auth.MintWorkload(identity.Evolved) }, telemetry.Transport(nil))
	if err != nil {
		return err
	}
	s.config.EvolutionControl = client
	return nil
}

func (s *service) mountEvolution(m *http.ServeMux) {
	s.mountAgentQuality(m)
	for pattern, action := range map[string]string{
		"GET " + evolutionPrefix + "/campaigns":                  "list",
		"GET " + evolutionPrefix + "/browser-workflows":          "list-browser-workflows",
		"POST " + evolutionPrefix + "/trigger":                   "trigger",
		"PUT " + evolutionPrefix + "/policy":                     "set-policy",
		"GET " + evolutionPrefix + "/policy":                     "get-policy",
		"POST " + evolutionPrefix + "/{campaign_id}/approve":     "approve",
		"POST " + evolutionPrefix + "/{campaign_id}/reject":      "reject",
		"POST " + evolutionPrefix + "/{campaign_id}/rollback":    "rollback",
		"POST " + evolutionPrefix + "/{campaign_id}/start-trial": "start-trial",
	} {
		m.HandleFunc(pattern, s.authenticated(func(w http.ResponseWriter, r *http.Request, owner api.Scope) {
			s.evolutionHTTP(w, r, owner, action)
		}))
	}
}

func evolutionHTTPError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, evolution.ErrNotFound):
		callProblem(w, http.StatusNotFound, "evolution_not_found")
	case errors.Is(err, api.ErrForbidden), errors.Is(err, api.ErrInvalid), errors.Is(err, api.ErrConflict):
		fail(w, err)
	default:
		callProblem(w, http.StatusServiceUnavailable, "evolution_unavailable")
	}
}

func (s *service) evolutionHTTP(w http.ResponseWriter, r *http.Request, owner api.Scope, action string) {
	w.Header().Set("Cache-Control", "no-store")
	agent, id := r.PathValue("agent_id"), r.PathValue("campaign_id")
	history := action == "list" && r.URL.RawQuery != ""
	if !api.ValidAgentID(agent) || id != "" && !controlrpc.ValidUUID(id) || r.URL.RawQuery != "" && !history {
		fail(w, api.ErrInvalid)
		return
	}
	_, app := appCaller(r.Context())
	if action == "start-trial" && app || history && (app || api.IsSystemAgentID(agent)) {
		fail(w, api.ErrForbidden)
		return
	}
	if api.IsSystemAgentID(agent) {
		deadline, signed := r.Context().Value(accessDeadlineKey{}).(time.Time)
		if app || !signed || !time.Now().Before(deadline) || !evolution.SpecialistAdmin(os.Getenv("LAMP_SPECIALIST_ADMINS"), owner) ||
			(action != "trigger" && action != "list" && action != "approve" && action != "reject" && action != "rollback") {
			fail(w, api.ErrForbidden)
			return
		}
	}
	c := s.config.EvolutionControl
	if c == nil {
		evolutionHTTPError(w, controlrpc.ErrUnavailable)
		return
	}
	ctx := r.Context()
	if action == "set-policy" {
		var in *evolution.Policy
		if err := decodeCallJSON(http.MaxBytesReader(w, r.Body, 16<<10), &in); err != nil || in == nil {
			fail(w, api.ErrInvalid)
			return
		}
		policy, err := in.Normalized()
		if err != nil {
			evolutionHTTPError(w, err)
			return
		}
		store, ok := c.(evolution.PolicyControl)
		if !ok {
			evolutionHTTPError(w, controlrpc.ErrUnavailable)
			return
		}
		result, err := store.ConfigurePolicy(ctx, owner, agent, policy)
		if err != nil {
			evolutionHTTPError(w, err)
			return
		}
		writeJSON(w, http.StatusOK, result)
		return
	}
	var selected *suitePrecondition
	if action == "trigger" && r.ContentLength != 0 {
		var err error
		selected, err = readSuitePrecondition(http.MaxBytesReader(w, r.Body, 1024))
		if err != nil || selected != nil && (app || api.IsSystemAgentID(agent)) {
			fail(w, api.ErrInvalid)
			return
		}
	} else if r.ContentLength != 0 {
		raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 1024))
		var obj map[string]json.RawMessage
		if err != nil || r.Method != http.MethodPost || json.Unmarshal(raw, &obj) != nil || obj == nil || len(obj) != 0 {
			fail(w, api.ErrInvalid)
			return
		}
	}
	switch action {
	case "list":
		rows, err := controlrpc.ListCampaigns(ctx, c, owner, agent, r.URL.RawQuery)
		if err != nil {
			evolutionHTTPError(w, err)
			return
		}
		if history {
			writeWorkbenchList(w, rows)
			return
		}
		result := make([]evolution.Campaign, 0, len(rows))
		for _, row := range rows {
			if app {
				row.Trial = nil
			}
			result = append(result, publicCampaign(row))
		}
		writeWorkbenchList(w, result)
	case "list-browser-workflows":
		reader, ok := c.(evolution.BrowserWorkflowReader)
		if !ok {
			evolutionHTTPError(w, controlrpc.ErrUnavailable)
			return
		}
		rows, err := reader.ListBrowserWorkflows(ctx, owner, agent)
		if err != nil {
			evolutionHTTPError(w, err)
			return
		}
		for _, row := range rows {
			if row.AgentID != agent {
				evolutionHTTPError(w, controlrpc.ErrUnavailable)
				return
			}
		}
		writeWorkbenchList(w, rows)
	case "get-policy":
		store, ok := c.(evolution.PolicyControl)
		if !ok {
			evolutionHTTPError(w, controlrpc.ErrUnavailable)
			return
		}
		policy, err := store.GetPolicy(ctx, owner, agent)
		if err != nil {
			evolutionHTTPError(w, err)
			return
		}
		writeJSON(w, http.StatusOK, policy)
	case "trigger":
		keys := r.Header.Values("Idempotency-Key")
		if len(keys) != 1 || !controlrpc.ValidUUID(keys[0]) {
			callProblem(w, http.StatusBadRequest, "evolution_operation_id_required")
			return
		}
		var result evolution.Campaign
		var err error
		if selected != nil {
			trigger, ok := c.(controlrpc.SuiteTrigger)
			if !ok {
				evolutionHTTPError(w, controlrpc.ErrUnavailable)
				return
			}
			result, err = trigger.TriggerForSuite(ctx, owner, agent, keys[0], selected.Version, selected.Digest)
		} else {
			result, err = c.Trigger(ctx, owner, agent, keys[0])
		}
		if err != nil {
			evolutionHTTPError(w, err)
			return
		}
		writeJSON(w, http.StatusAccepted, publicCampaign(result))
	default:
		row, err := c.Decide(ctx, owner, agent, id, action)
		if err != nil {
			evolutionHTTPError(w, err)
			return
		}
		writeJSON(w, http.StatusOK, publicCampaign(row))
	}
}

func publicCampaign(row evolution.Campaign) evolution.Campaign {
	row.History = nil
	row.Candidates = slices.Clone(row.Candidates)
	for i := range row.Candidates {
		c := &row.Candidates[i]
		c.Blueprint = nil
		if c.Score != nil {
			score := *c.Score
			score.Evidence = nil
			c.Score = &score
		}
	}
	return row
}
