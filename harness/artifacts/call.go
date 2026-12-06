package artifacts

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"strings"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
)

// A call attachment is readable only with the authenticated scope and the
// original call, turn and speaker. Plain tool-artifact reads cannot open it.
type CallScope struct {
	Owner                     api.Scope
	SessionID, CallID, TurnID string
	Role                      api.Role
}

const MaxCallMediaBytes = 6 << 20

type CallStore interface {
	PutCall(context.Context, CallScope, string, []byte) (Reference, error)
	ReadCall(context.Context, CallScope, string) (Reference, []byte, error)
}

func (s CallScope) Validate() error {
	if err := s.Owner.Validate(); err != nil {
		return err
	}
	for _, id := range []string{s.SessionID, s.CallID, s.TurnID} {
		if strings.TrimSpace(id) == "" || len(id) > 255 || !utf8.ValidString(id) || strings.ContainsRune(id, 0) {
			return api.ErrInvalid
		}
	}
	if s.Role != api.User && s.Role != api.Assistant {
		return api.ErrInvalid
	}
	return nil
}

func callLocation(s CallScope, mime, digest string) (string, string) {
	space := hashTuple("lamp.call.media.v1", s.SessionID, s.CallID, s.TurnID, string(s.Role))
	return location(s.Owner, "call/"+hex.EncodeToString(space[:]), mime, digest)
}

func (r *Repository) PutCall(ctx context.Context, s CallScope, mime string, data []byte) (Reference, error) {
	if err := s.Validate(); err != nil {
		return Reference{}, err
	}
	if (mime != "image/jpeg" && mime != "audio/wav") || len(data) < 1 || len(data) > MaxCallMediaBytes {
		return Reference{}, api.ErrInvalid
	}
	if err := r.authorize(ctx, s.Owner, s.SessionID); err != nil {
		return Reference{}, err
	}
	sum := sha256.Sum256(data)
	digest := hex.EncodeToString(sum[:])
	id, key := callLocation(s, mime, digest)
	ref := Reference{ID: id, URI: URI(id), MIME: mime, Size: int64(len(data)), SHA256: digest}
	if err := r.publish(ctx, s.Owner, s.SessionID, Record{ref, key}, func(ctx context.Context) error {
		return r.blobs.Put(ctx, key, mime, data)
	}); err != nil {
		return Reference{}, err
	}
	return ref, nil
}

func (r *Repository) callRecord(ctx context.Context, s CallScope, uri string) (Record, error) {
	if err := s.Validate(); err != nil {
		return Record{}, err
	}
	id, ok := api.ParseArtifactURI(uri)
	if !ok {
		return Record{}, api.ErrInvalid
	}
	if err := r.authorize(ctx, s.Owner, s.SessionID); err != nil {
		return Record{}, err
	}
	rec, err := r.metadata.Lookup(ctx, s.Owner, s.SessionID, id)
	if err != nil {
		return Record{}, err
	}
	wantID, wantKey := callLocation(s, rec.MIME, rec.SHA256)
	if wantID != id || wantKey != rec.ObjectKey || rec.ID != id || rec.URI != uri || !digestPattern.MatchString(rec.SHA256) ||
		(rec.MIME != "audio/wav" && rec.MIME != "image/jpeg") || rec.Size <= 0 || rec.Size > MaxCallMediaBytes {
		return Record{}, ErrNotFound
	}
	return rec, nil
}

func (r *Repository) ValidateCallReference(ctx context.Context, s CallScope, a api.Attachment) error {
	rec, err := r.callRecord(ctx, s, a.URI)
	if err != nil {
		return err
	}
	if rec.MIME != a.MIME {
		return api.ErrInvalid
	}
	return nil
}

func (r *Repository) ReadCall(ctx context.Context, s CallScope, uri string) (Reference, []byte, error) {
	rec, err := r.callRecord(ctx, s, uri)
	if err != nil {
		return Reference{}, nil, err
	}
	raw, err := r.blobs.GetRange(ctx, rec.ObjectKey, 0, rec.Size)
	if err != nil {
		return Reference{}, nil, err
	}
	sum := sha256.Sum256(raw)
	want, _ := hex.DecodeString(rec.SHA256)
	if int64(len(raw)) != rec.Size || !bytes.Equal(sum[:], want) {
		return Reference{}, nil, api.ErrConflict
	}
	return rec.Reference, raw, nil
}
