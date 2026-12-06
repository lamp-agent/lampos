package hands

import (
	"context"
	"encoding/base64"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/pkg/identity"
)

func TestSnapshotRPCBindsSignedOperationAndWorkspace(t *testing.T) {
	keys, err := identity.NewDevelopmentAuthorities()
	if err != nil {
		t.Fatal(err)
	}
	h := fixture(t, NewMock(), Config{})
	check := func(ctx context.Context, owner api.Scope, actor identity.Actor) error {
		if owner != alice || actor.AgentID != api.DefaultAgentID || actor.AgentVersion != 1 || !wire.IsManualSnapshotScope(identity.ManualControlScope(ctx)) {
			return api.ErrForbidden
		}
		return nil
	}
	handler, err := h.SignedHandler(keys[identity.Computerd], check)
	if err != nil {
		t.Fatal(err)
	}
	node := httptest.NewServer(handler)
	defer node.Close()
	send := func(o api.Scope, auth, request wire.SnapshotRequest) (wire.SnapshotResult, error) {
		t.Helper()
		client, err := wire.NewSignedClient(node.URL, func(ctx context.Context, _ api.Scope, _ string, h http.Header) error {
			grant, e := keys[identity.Gateway].MintUserControl(o, auth.SessionID, auth.AgentID, auth.AgentVersion, []string{wire.ManualSnapshotScope(auth)})
			if e != nil {
				return e
			}
			token, e := keys[identity.Gateway].MintWorkload(identity.Computerd)
			if e != nil {
				return e
			}
			h.Set(identity.PassportHeader, grant)
			h.Set("Authorization", "Bearer "+token)
			h.Set(wire.SessionHeader, base64.RawURLEncoding.EncodeToString([]byte(auth.SessionID)))
			return nil
		}, node.Client())
		if err != nil {
			t.Fatal(err)
		}
		return client.WorkspaceSnapshot(t.Context(), o, request)
	}
	q := wire.SnapshotRequest{Action: "capture", SessionID: "source", AgentID: api.DefaultAgentID, AgentVersion: 1, OperationID: "first"}
	out, err := send(alice, q, q)
	if err != nil || len(out.Digest) != 64 {
		t.Fatal(out, err)
	}
	if _, err = send(bob, q, q); err == nil {
		t.Fatal("foreign owner accepted")
	}
	changed := q
	changed.OperationID = "new-key"
	if _, err = send(alice, q, changed); err == nil {
		t.Fatal("signed operation substituted")
	}
	clone := wire.SnapshotRequest{Action: "clone", SessionID: "branch", SourceSessionID: q.SessionID, AgentID: q.AgentID, AgentVersion: 1, OperationID: "fork", TargetDigest: out.Digest}
	if _, err = send(alice, q, clone); err == nil {
		t.Fatal("source passport accepted for a different session")
	}
	got, err := send(alice, clone, clone)
	if err != nil || got.Digest != out.Digest {
		t.Fatal(got, err)
	}
	changed = clone
	changed.SourceSessionID = "other"
	if _, err = send(alice, clone, changed); err == nil {
		t.Fatal("signed source substituted")
	}
}
