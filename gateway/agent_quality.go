package gateway

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/api/evolution/controlrpc"
)

type suitePrecondition struct {
	Version int    `json:"suite_version"`
	Digest  string `json:"suite_sha256"`
}

// An empty object is the original trigger contract. A malformed or partial
// precondition must never silently opt the caller into the latest version.
func readSuitePrecondition(body io.Reader) (*suitePrecondition, error) {
	var obj map[string]json.RawMessage
	if decodeCallJSON(body, &obj) != nil || obj == nil {
		return nil, api.ErrInvalid
	}
	if len(obj) == 0 {
		return nil, nil
	}
	var selected suitePrecondition
	if len(obj) != 2 || json.Unmarshal(obj["suite_version"], &selected.Version) != nil ||
		json.Unmarshal(obj["suite_sha256"], &selected.Digest) != nil ||
		!controlrpc.ValidSuiteReference(selected.Version, selected.Digest) {
		return nil, api.ErrInvalid
	}
	return &selected, nil
}

func (s *service) mountAgentQuality(m *http.ServeMux) {
	const prefix = agentAPIPrefix + "/agents/{agent_id}"
	for route, action := range map[string]string{
		"GET " + prefix + "/eval-suites":           "list-suites",
		"POST " + prefix + "/eval-suites":          "publish-suite",
		"GET " + prefix + "/eval-suites/{version}": "get-suite",
		"GET " + prefix + "/eval-jobs":             "list-jobs",
		"POST " + prefix + "/eval-jobs":            "create-job",
		"GET " + prefix + "/eval-jobs/{job_id}":    "get-job",
		"DELETE " + prefix + "/eval-jobs/{job_id}": "cancel-job",
	} {
		m.HandleFunc(route, s.authenticated(func(w http.ResponseWriter, r *http.Request, o api.Scope) {
			w.Header().Set("Cache-Control", "no-store")
			agent := r.PathValue("agent_id")
			if _, app := appCaller(r.Context()); app || api.IsSystemAgentID(agent) {
				fail(w, api.ErrForbidden)
				return
			}
			if !api.ValidAgentID(agent) || r.URL.RawQuery != "" || (r.Method != http.MethodPost && r.ContentLength != 0) {
				fail(w, api.ErrInvalid)
				return
			}
			switch action {
			case "list-suites", "get-suite", "publish-suite":
				s.agentSuiteHTTP(w, r, o, agent, action)
			default:
				s.agentJobHTTP(w, r, o, agent, action)
			}
		}))
	}
}

func qualityPage[T any](rows []T) any {
	if rows == nil {
		rows = []T{}
	}
	return struct {
		Items []T `json:"items"`
	}{rows}
}

func (s *service) agentSuiteHTTP(w http.ResponseWriter, r *http.Request, o api.Scope, agent, action string) {
	c, ok := s.config.EvolutionControl.(evolution.AgentSuiteControl)
	if !ok {
		evolutionHTTPError(w, controlrpc.ErrUnavailable)
		return
	}
	ctx := r.Context()
	var result any
	var err error
	status := http.StatusOK
	switch action {
	case "publish-suite":
		// Zero explicitly means "first version". Missing and JSON null must
		// not accidentally satisfy that optimistic concurrency precondition.
		in := evolution.AgentSuiteInput{ExpectedVersion: -1}
		if decodeCallJSON(http.MaxBytesReader(w, r.Body, 1<<20), &in) != nil || !controlrpc.ValidUUID(in.OperationID) {
			fail(w, api.ErrInvalid)
			return
		}
		if _, err = in.Normalized(); err == nil {
			result, err = c.PublishAgentSuite(ctx, o, agent, in)
		}
		status = http.StatusCreated
	case "get-suite":
		v, e := strconv.ParseInt(r.PathValue("version"), 10, 32)
		if e != nil || v < 1 || strconv.FormatInt(v, 10) != r.PathValue("version") {
			fail(w, api.ErrInvalid)
			return
		}
		result, err = c.GetAgentSuite(ctx, o, agent, int(v))
	case "list-suites":
		var refs []evolution.AgentSuiteRef
		refs, err = c.ListAgentSuites(ctx, o, agent)
		result = qualityPage(refs)
	}
	if err != nil {
		evolutionHTTPError(w, err)
		return
	}
	writeJSON(w, status, result)
}

func (s *service) agentJobHTTP(w http.ResponseWriter, r *http.Request, o api.Scope, agent, action string) {
	ctx := r.Context()
	id := r.PathValue("job_id")
	if id != "" && !controlrpc.ValidUUID(id) {
		fail(w, api.ErrInvalid)
		return
	}
	var result any
	var err error
	status := http.StatusOK
	switch action {
	case "list-jobs":
		var rows []evolution.AgentEvalJob
		rows, err = s.listAgentEvalJobs(ctx, o, agent)
		result = qualityPage(rows)
	case "get-job":
		result, err = s.getAgentEvalJob(ctx, o, agent, id)
	case "create-job":
		var in evolution.AgentEvalJobInput
		if decodeCallJSON(http.MaxBytesReader(w, r.Body, 4096), &in) != nil || !controlrpc.ValidUUID(in.OperationID) ||
			in.AgentVersion < 1 || in.AgentVersion > 1<<31-1 || !controlrpc.ValidSuiteReference(in.SuiteVersion, in.SuiteSHA256) {
			fail(w, api.ErrInvalid)
			return
		}
		result, err = s.createAgentEvalJob(ctx, o, agent, in)
		status = http.StatusAccepted
	case "cancel-job":
		err = s.cancelAgentEvalJob(ctx, o, agent, id)
		status = http.StatusNoContent
	}
	if err != nil {
		if errors.Is(err, evolution.ErrNotFound) {
			evolutionHTTPError(w, err)
		} else {
			evalError(w, err)
		}
		return
	}
	if status == http.StatusNoContent {
		w.WriteHeader(status)
		return
	}
	writeJSON(w, status, result)
}
