package calls

import (
	"context"
	"io"
	"net/http"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/gateway/internalrpc"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/harness/memory"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store/contracts"
)

// Runtime derives the Dot, agent, version and grants from its canonical session.
type callMemoryRequest struct {
	Owner         api.Scope            `json:"owner"`
	SessionID     string               `json:"session_id"`
	Revision      int                  `json:"revision"`
	Operation     string               `json:"operation"`
	Query         string               `json:"query,omitempty"`
	IncludeGlobal bool                 `json:"include_global,omitempty"`
	History       bool                 `json:"include_superseded_history,omitempty"`
	Range         *harness.MemoryRange `json:"time_range,omitempty"`
	ID            string               `json:"id,omitempty"`
	Scope         string               `json:"scope,omitempty"`
	Fact          string               `json:"fact,omitempty"`
}

type remoteCallMemory struct {
	brain   *internalrpc.Client
	session harness.Session
}

func MemoryForSession(b *internalrpc.Client, s harness.Session) harness.AgentMemoryStore {
	return remoteCallMemory{b, s}
}

func (m remoteCallMemory) request(ctx context.Context, q callMemoryRequest) ([]harness.Memory, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	q.SessionID, q.Owner, q.Revision = m.session.ID, m.session.Owner, m.session.AgentVersion
	r, err := m.brain.Post(ctx, "CallMemory", q)
	if err != nil {
		return nil, err
	}
	defer r.Close()
	var rows []harness.Memory
	// Up to 50 SQL TEXT facts, including the worst-case JSON escape expansion.
	if err := internalrpc.DecodeStrict(io.LimitReader(r, 24<<20), &rows); err != nil || len(rows) > contracts.MemorySearchLimit {
		return nil, api.ErrInvalid
	}
	return rows, nil
}

func (m remoteCallMemory) SearchAgent(ctx context.Context, o api.Scope, dot, agent string, global bool, query string) ([]harness.Memory, error) {
	return m.SearchAgentRange(ctx, o, dot, agent, global, query, false, nil)
}

func (m remoteCallMemory) SearchAgentRange(ctx context.Context, o api.Scope, dot, agent string, global bool, query string, history bool, window *harness.MemoryRange) ([]harness.Memory, error) {
	id, _, err := api.NormalizeAgentRef(m.session.AgentID, m.session.AgentVersion)
	if err != nil || o != m.session.Owner || dot != m.session.DotID || agent != id {
		return nil, api.ErrForbidden
	}
	return m.request(ctx, callMemoryRequest{Operation: "search_memory", Query: query, IncludeGlobal: global, History: history, Range: window})
}

func (m remoteCallMemory) Put(ctx context.Context, fact harness.Memory) error {
	id, _, err := api.NormalizeAgentRef(m.session.AgentID, m.session.AgentVersion)
	if err != nil || fact.Owner != m.session.Owner || fact.DotID != m.session.DotID ||
		(fact.Scope == harness.AgentScoped && fact.AgentID != id) || (fact.Scope == harness.UserGlobal && fact.AgentID != "") {
		return api.ErrForbidden
	}
	_, err = m.request(ctx, callMemoryRequest{Operation: "save_memory", ID: fact.ID, Scope: fact.Scope, Fact: fact.Fact})
	return err
}

func (s Runtime) ServeMemory(w http.ResponseWriter, r *http.Request) {
	var q callMemoryRequest
	if err := internalrpc.DecodeStrict(http.MaxBytesReader(w, r.Body, 96<<10), &q); err != nil || q.Owner.Validate() != nil || q.SessionID == "" || len(q.SessionID) > 128 {
		s.Fail(w, api.ErrInvalid)
		return
	}
	rows, err := s.applyCallMemory(r.Context(), q)
	if err != nil {
		s.Fail(w, err)
		return
	}
	s.WriteJSON(w, http.StatusOK, rows)
}

func (s Runtime) applyCallMemory(ctx context.Context, q callMemoryRequest) ([]harness.Memory, error) {
	if q.Operation != "search_memory" && q.Operation != "save_memory" {
		return nil, api.ErrInvalid
	}
	if err := s.GuardOrgRole(ctx, q.Owner, "member"); err != nil {
		return nil, err
	}
	session, err := s.Repo.Get(ctx, q.Owner, q.SessionID)
	if err != nil {
		return nil, err
	}
	if session.AgentVersion != q.Revision {
		return nil, api.ErrConflict
	}
	if session.Kind != harness.Primary || session.ID != q.SessionID || session.Owner != q.Owner {
		return nil, api.ErrForbidden
	}
	profile, err := s.Kernel.ResolveExecutionSpec(ctx, session, engine.RunOverrides{})
	if err != nil {
		return nil, err
	}
	global := profile.MemoryPolicy == registry.GlobalAndAgent
	if (!global && profile.MemoryPolicy != registry.AgentOnly) || !slices.Contains(profile.ToolNames, q.Operation) {
		return nil, api.ErrForbidden
	}
	switch q.Operation {
	case "search_memory":
		if strings.TrimSpace(q.Query) == "" || utf8.RuneCountInString(q.Query) > 512 || !q.Range.Valid() {
			return nil, api.ErrInvalid
		}
		if q.IncludeGlobal && !global {
			return nil, api.ErrForbidden
		}
		if q.History || q.Range != nil {
			if s.HybridSearch != nil {
				return s.HybridSearch(ctx, session, q.IncludeGlobal, memory.Query{Text: q.Query, IncludeSupersededHistory: q.History, Range: q.Range})
			}
			if temporal, ok := s.Repo.(harness.TemporalAgentMemoryStore); ok {
				return temporal.SearchAgentRange(ctx, session.Owner, session.DotID, profile.AgentID, q.IncludeGlobal, q.Query, q.History, q.Range)
			}
			return nil, api.ErrInvalid
		}
		return s.Repo.SearchAgent(ctx, session.Owner, session.DotID, profile.AgentID, q.IncludeGlobal, q.Query)
	default:
		if strings.TrimSpace(q.Fact) == "" || utf8.RuneCountInString(q.Fact) > 8192 {
			return nil, api.ErrInvalid
		}
		fact := harness.Memory{ID: q.ID, Owner: session.Owner, DotID: session.DotID, Fact: q.Fact, Scope: q.Scope}
		switch q.Scope {
		case harness.UserGlobal:
			if !global {
				return nil, api.ErrForbidden
			}
		case harness.AgentScoped:
			fact.AgentID = profile.AgentID
		default:
			return nil, api.ErrInvalid
		}
		return nil, s.Repo.Put(ctx, fact)
	}
}
