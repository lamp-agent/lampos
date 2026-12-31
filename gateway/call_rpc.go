package gateway

import (
	"context"
	"net/http"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/gateway/calls"
	"github.com/lamp-agent/lampos/gateway/internalrpc"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/artifacts"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/harness/memory"
	"github.com/lamp-agent/lampos/pkg/identity"
)

func (s *service) callRuntime() calls.Runtime {
	rt := calls.Runtime{
		Repo: s.repo, Kernel: s.kernel, Artifacts: s.artifacts, GuardOrgRole: s.guardOrgRole,
		AuthorizeMedia: s.authorizeOwnerFile,
		Admission:      s.admission, Compact: s.compactCall,
		Failure: func(err error) *internalrpc.Failure {
			return (*internalrpc.Failure)(runtimeFailure(err))
		},
		Fail: fail, WriteJSON: writeJSON,
	}
	if s.db != nil {
		rt.HybridSearch = (memory.Postgres{DB: s.db}).HybridSearch
	}
	return rt
}

func newCallFixture(repo remoteWindowStore) (calls.FixtureStore, artifacts.Store) {
	return calls.NewFixture(repo, repo.brain.Client)
}

func (s *service) rpcMemoryCallWriter(w http.ResponseWriter, r *http.Request) {
	if !s.verifyBrainCaller(r, identity.Realtime) {
		callProblem(w, 401, "invalid_service_identity")
		return
	}
	s.callRuntime().ServeFixtureWriter(w, r)
}

func (s *service) rpcCallFixtureMedia(w http.ResponseWriter, r *http.Request) {
	s.callRuntime().ServeFixtureMedia(w, r)
}

func (s *service) rpcCallMemory(w http.ResponseWriter, r *http.Request) {
	s.callRuntime().ServeMemory(w, r)
}

func (s *service) rpcCallTaskStatus(w http.ResponseWriter, r *http.Request) {
	s.callRuntime().ServeTaskStatus(w, r)
}

func (s *service) rpcReadCallMedia(w http.ResponseWriter, r *http.Request) {
	s.callRuntime().ServeArchivedMedia(w, r)
}

func (s *service) readCallMedia(w http.ResponseWriter, r *http.Request, o api.Scope) {
	if d := authorizationDeadline(r.Context()); !d.IsZero() {
		ctx, cancel := context.WithDeadline(r.Context(), d)
		defer cancel()
		r = r.WithContext(ctx)
	}
	var client *internalrpc.Client
	if s.brain != nil && !s.roles.Harness {
		client = s.brain.Client
	}
	s.callRuntime().ServeMedia(w, r, o, client)
}

func (b *brainClient) callMemoryForSession(s harness.Session) harness.AgentMemoryStore {
	return calls.MemoryForSession(b.Client, s)
}

func (b *brainClient) callTaskStatus(ctx context.Context, p harness.Session, childID string) (engine.CallTaskStatus, error) {
	return calls.TaskStatus(ctx, b.Client, p, childID)
}
