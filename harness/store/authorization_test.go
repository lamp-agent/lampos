package store

import (
	"context"
	"errors"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
)

// These exported methods deliberately disagree with the embedded store.
type permissiveAdapter struct{ *Memory }

func (permissiveAdapter) SessionParticipant(context.Context, harness.Session, api.Participant) (bool, error) {
	return true, nil
}

func (permissiveAdapter) AdvancedCanvasHead(_ context.Context, s harness.Session) (harness.Session, error) {
	return s, nil
}

func TestSessionChecksUseEmbeddedStore(t *testing.T) {
	db := permissiveAdapter{NewMemory()}
	ctx := t.Context()
	owner := api.Scope{TenantID: "app.test-im", UserID: "shared"}
	alice := api.Participant{ActorID: "alice", ActorType: "HUMAN", DisplayName: "Alice"}
	receipt, err := db.Ingress(ctx, ExternalMessage{AppID: "test-im", Owner: owner, ExternalSessionKey: "room", UpsertSession: true, AgentID: api.DefaultAgentID, ExternalMessageID: "first", Topology: "GROUP", DeliveryMode: IngestOnly, Text: "joined", Participant: alice})
	if err != nil {
		t.Fatal(err)
	}
	room, err := db.Get(ctx, owner, receipt.SessionID)
	if err != nil {
		t.Fatal(err)
	}
	for _, repo := range []Repository{db, &Cached{Repository: db}} {
		if err := AuthorizeSessionParticipant(api.WithInitiatingParticipant(ctx, alice), repo, room); err != nil {
			t.Fatal(err)
		}
		other := api.Participant{ActorID: "bob", ActorType: "HUMAN"}
		if err := AuthorizeSessionParticipant(api.WithInitiatingParticipant(ctx, other), repo, room); !errors.Is(err, api.ErrForbidden) {
			t.Fatalf("adapter authorized an unrelated participant: %v", err)
		}
		if _, err := AdvancedCanvasHead(ctx, repo, room); !errors.Is(err, api.ErrConflict) {
			t.Fatalf("adapter advanced the head without a canvas edit: %v", err)
		}
	}
}

type guardedBootstrap struct{ *Postgres }

func (guardedBootstrap) EnsureDot(context.Context, api.Scope) (harness.Dot, harness.Session, error) {
	return harness.Dot{}, harness.Session{}, api.ErrForbidden
}

func TestExternalOwnerPreservesCustomBootstrap(t *testing.T) {
	owner := api.Scope{TenantID: "app.test-im", UserID: "shared"}
	for _, repo := range []Repository{guardedBootstrap{}, &Cached{Repository: guardedBootstrap{}}} {
		if _, err := EnsureExternalDot(t.Context(), repo, owner); !errors.Is(err, api.ErrForbidden) {
			t.Fatalf("bypassed custom bootstrap: %v", err)
		}
	}
}
