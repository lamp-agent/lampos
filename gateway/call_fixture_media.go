package gateway

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/artifacts"
)

// Memory fixtures keep finalized call media on the same runtime as their
// canonical session. Persistent deployments already share the artifact store.
type memoryCallArtifacts struct {
	artifacts.Store
	brain *brainClient
}
type fixtureMediaRequest struct {
	Action    string
	Scope     artifacts.CallScope
	URI, MIME string
	Data      []byte
}
type fixtureMediaReply struct {
	Ref  artifacts.Reference
	Data []byte
}

func (m memoryCallArtifacts) exchange(ctx context.Context, q fixtureMediaRequest) (fixtureMediaReply, error) {
	var out fixtureMediaReply
	ctx, stop := context.WithTimeout(ctx, 30*time.Second)
	defer stop()
	body, err := m.brain.post(ctx, "CallFixtureMedia", q)
	if err != nil {
		return out, err
	}
	defer body.Close()
	err = json.NewDecoder(io.LimitReader(body, 9<<20)).Decode(&out)
	return out, err
}
func (m memoryCallArtifacts) PutCall(ctx context.Context, scope artifacts.CallScope, mime string, data []byte) (artifacts.Reference, error) {
	if scope.Validate() != nil || len(data) == 0 || len(data) > artifacts.MaxCallMediaBytes {
		return artifacts.Reference{}, api.ErrInvalid
	}
	r, err := m.exchange(ctx, fixtureMediaRequest{Action: "put", Scope: scope, MIME: mime, Data: data})
	return r.Ref, err
}
func (m memoryCallArtifacts) ReadCall(ctx context.Context, scope artifacts.CallScope, uri string) (artifacts.Reference, []byte, error) {
	r, err := m.exchange(ctx, fixtureMediaRequest{Action: "read", Scope: scope, URI: uri})
	return r.Ref, r.Data, err
}
func (m memoryCallArtifacts) ValidateCallReference(ctx context.Context, scope artifacts.CallScope, media api.Attachment) error {
	_, err := m.exchange(ctx, fixtureMediaRequest{Action: "validate", Scope: scope, URI: media.URI, MIME: media.MIME})
	return err
}
func (s *service) rpcCallFixtureMedia(w http.ResponseWriter, r *http.Request) {
	var q fixtureMediaRequest
	if decodeCallJSON(http.MaxBytesReader(w, r.Body, 9<<20), &q) != nil || q.Scope.Validate() != nil {
		fail(w, api.ErrInvalid)
		return
	}
	ctx := r.Context()
	session, err := s.repo.Get(ctx, q.Scope.Owner, q.Scope.SessionID)
	if err != nil {
		fail(w, err)
		return
	}
	if session.Kind != harness.Primary {
		fail(w, api.ErrForbidden)
		return
	}
	archive, ok := s.artifacts.(interface {
		artifacts.CallStore
		ValidateCallReference(context.Context, artifacts.CallScope, api.Attachment) error
	})
	if !ok {
		fail(w, api.ErrForbidden)
		return
	}
	var out fixtureMediaReply
	switch q.Action {
	case "put":
		out.Ref, err = archive.PutCall(ctx, q.Scope, q.MIME, q.Data)
	case "read":
		out.Ref, out.Data, err = archive.ReadCall(ctx, q.Scope, q.URI)
	case "validate":
		err = archive.ValidateCallReference(ctx, q.Scope, api.Attachment{URI: q.URI, MIME: q.MIME})
	default:
		err = api.ErrInvalid
	}
	if err != nil {
		fail(w, err)
		return
	}
	writeJSON(w, 200, out)
}
