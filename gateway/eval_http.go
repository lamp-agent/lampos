package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/eval/runner"
	evalstorage "github.com/lamp-agent/lampos/eval/storage"
	"github.com/lamp-agent/lampos/gateway/agenteval"
	"github.com/lamp-agent/lampos/harness/store"
)

const maxEvalImportBytes = 8 << 20

var errEvalUnavailable = agenteval.ErrUnavailable

type evalRequest struct {
	Action    string
	Owner     api.Scope
	AgentID   string                  `json:",omitempty"`
	Job       *wire.AgentEvalJobInput `json:",omitempty"`
	ID        string                  `json:",omitempty"`
	Before    string                  `json:",omitempty"`
	Limit     int                     `json:",omitempty"`
	Report    []byte                  `json:",omitempty"`
	ActorID   string                  `json:",omitempty"`
	ActorType string                  `json:",omitempty"`
}

func (s *service) mountEval(mux *http.ServeMux) {
	for pattern, action := range map[string]string{
		"GET /v1/eval/suites": "suites", "GET /v1/eval/runs": "list", "GET /v1/eval/runs/{id}": "get",
		"POST /v1/eval/runs": "import", "POST /v1/eval/harvest": "harvest",
	} {
		mux.HandleFunc(pattern, s.authenticated(func(w http.ResponseWriter, r *http.Request, owner api.Scope) {
			q := evalRequest{Action: action, Owner: owner}
			status := http.StatusOK
			switch action {
			case "list":
				q.Limit = 50
				if raw := r.URL.Query().Get("limit"); raw != "" {
					limit, err := strconv.Atoi(raw)
					if err != nil || limit < 1 || limit > 100 {
						fail(w, api.ErrInvalid)
						return
					}
					q.Limit = limit
				}
				q.Before = r.URL.Query().Get("before")
				if q.Before != "" && !validCallID(q.Before) {
					fail(w, api.ErrInvalid)
					return
				}
			case "get":
				q.ID = r.PathValue("id")
				if !validCallID(q.ID) {
					fail(w, store.ErrNotFound)
					return
				}
			case "import":
				raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxEvalImportBytes))
				if err != nil {
					var tooLarge *http.MaxBytesError
					if errors.As(err, &tooLarge) {
						callProblem(w, http.StatusRequestEntityTooLarge, "report_too_large")
					} else {
						fail(w, api.ErrInvalid)
					}
					return
				}
				q.Report = raw
				status = http.StatusCreated
			case "harvest":
				if p, ok := appCaller(r.Context()); ok {
					q.ActorID, q.ActorType = p.Actor, p.ActorType
				}
				var input struct {
					SessionID string `json:"session_id"`
					Redact    *bool  `json:"redact_pii"`
				}
				if decodeCallJSON(http.MaxBytesReader(w, r.Body, 1024), &input) != nil || !validCallID(input.SessionID) || (input.Redact != nil && !*input.Redact) {
					fail(w, api.ErrInvalid)
					return
				}
				q.ID = input.SessionID
			}
			out, err := s.evalCall(r.Context(), q)
			if err != nil {
				evalError(w, err)
				return
			}
			writeJSON(w, status, out)
		}))
	}
}

func evalError(w http.ResponseWriter, err error) {
	var remote brainFailure
	switch {
	case errors.Is(err, errEvalUnavailable) || (errors.As(err, &remote) && remote.Code == "eval_unavailable"):
		callProblem(w, http.StatusServiceUnavailable, "eval_unavailable")
	case errors.Is(err, evalstorage.ErrNotFound):
		fail(w, store.ErrNotFound)
	default:
		fail(w, err)
	}
}

func (s *service) evalCall(ctx context.Context, q evalRequest) (any, error) {
	if s.roles.Harness {
		return s.localEval(ctx, q)
	}
	if s.brain == nil {
		return nil, errEvalUnavailable
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	body, err := s.brain.post(ctx, "Eval", q)
	if err != nil {
		return nil, err
	}
	defer body.Close()
	// A CLI may have stored a 64 MiB report directly. The REST upload limit
	// is intentionally smaller than the authorized report retrieval limit.
	var value json.RawMessage
	if err := decodeCallJSON(io.LimitReader(body, 65<<20), &value); err != nil {
		return nil, err
	}
	return value, nil
}

func (s *service) rpcEval(w http.ResponseWriter, r *http.Request) {
	var q evalRequest
	// Import bytes travel in a base64 field, preserving the user's exact
	// bounded JSON without decoding or reserializing a trace at the edge.
	if err := decodeCallJSON(http.MaxBytesReader(w, r.Body, 2*maxEvalImportBytes), &q); err != nil {
		fail(w, api.ErrInvalid)
		return
	}
	out, err := s.localEval(r.Context(), q)
	if err != nil {
		evalError(w, err)
		return
	}
	writeJSON(w, 200, out)
}

func (s *service) localEval(ctx context.Context, q evalRequest) (any, error) {
	if err := q.Owner.Validate(); err != nil {
		return nil, err
	}
	role := "viewer"
	if q.Action == "import" || q.Action == "harvest" || q.Action == "job-create" || q.Action == "job-cancel" {
		role = "member"
	}
	if err := s.guardOrgRole(ctx, q.Owner, role); err != nil {
		return nil, err
	}
	switch q.Action {
	case "job-create", "job-get", "job-list", "job-cancel":
		return s.localAgentEvalJob(ctx, q)
	case "suites":
		return eval.SuiteCatalog(), nil
	case "harvest":
		if !validCallID(q.ID) {
			return nil, api.ErrInvalid
		}
		if strings.HasPrefix(q.Owner.TenantID, "app.") {
			p := api.Participant{ActorID: q.ActorID, DisplayName: q.ActorID, ActorType: q.ActorType}
			if p.ActorType != "HUMAN" || p.Validate() != nil {
				return nil, api.ErrForbidden
			}
			ctx = api.WithInitiatingParticipant(ctx, p)
		} else if q.ActorID != "" || q.ActorType != "" {
			return nil, api.ErrForbidden
		}
		return s.harvestEvalSession(ctx, q.Owner, q.ID)
	case "get", "list", "import":
		if s.evalReports == nil {
			return nil, errEvalUnavailable
		}
	default:
		return nil, api.ErrInvalid
	}
	switch q.Action {
	case "get":
		return s.evalReports.Get(ctx, q.Owner, q.ID)
	case "list":
		rows, err := s.evalReports.List(ctx, q.Owner, q.Before, q.Limit)
		if rows == nil {
			rows = []evalstorage.Summary{}
		}
		return rows, err
	default:
		var report eval.RunResult
		if len(q.Report) > maxEvalImportBytes || decodeCallJSON(bytes.NewReader(q.Report), &report) != nil ||
			!validCallID(report.ID) || report.K < 1 || report.K > runner.MaxTrials {
			return nil, api.ErrInvalid
		}
		report.Source = "user_import"
		if err := runner.RecomputeMetrics(&report); err != nil {
			return nil, api.ErrInvalid
		}
		if err := s.evalReports.Save(ctx, q.Owner, report); err != nil {
			return nil, err
		}
		return map[string]string{"id": report.ID, "source": report.Source}, nil
	}
}
