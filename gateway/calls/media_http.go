package calls

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/gateway/internalrpc"
	"github.com/lamp-agent/lampos/harness/artifacts"
	"github.com/lamp-agent/lampos/harness/store/contracts"
)

type MediaQuery struct {
	Scope    artifacts.CallScope
	URI      string
	EventSeq uint64 `json:"event_seq,omitempty"`
}

func (s Runtime) archivedCallMedia(ctx context.Context, q MediaQuery) (string, []byte, error) {
	if s.AuthorizeMedia == nil || s.Repo == nil {
		return "", nil, api.ErrForbidden
	}
	if err := s.AuthorizeMedia(ctx, q.Scope.Owner, q.Scope.SessionID); err != nil {
		return "", nil, err
	}
	reader, ok := s.Artifacts.(artifacts.CallStore)
	if !ok {
		return "", nil, contracts.ErrNotFound
	}
	ref, raw, err := reader.ReadCall(ctx, q.Scope, q.URI)
	if errors.Is(err, artifacts.ErrNotFound) {
		return "", nil, contracts.ErrNotFound
	}
	if err == nil && q.EventSeq > 0 {
		err = s.selectedTurn(ctx, q, ref.MIME)
	}
	return ref.MIME, raw, err
}

// A user-selected download must still refer to a visible, committed turn
// on this exact session. A fork does not inherit the parent's media access.
func (s Runtime) selectedTurn(ctx context.Context, q MediaQuery, mime string) error {
	scope := q.Scope
	rows, err := s.Repo.History(ctx, scope.Owner, scope.SessionID, q.EventSeq-1, 1)
	if err != nil {
		return err
	}
	if len(rows) != 1 {
		return contracts.ErrNotFound
	}
	e := rows[0]
	if e.Seq != q.EventSeq || e.SourceSessionID != "" || e.Owner != scope.Owner ||
		e.SessionID != scope.SessionID || e.Role != scope.Role || e.Call == nil ||
		e.Call.CallID != scope.CallID || e.Call.TurnID != scope.TurnID {
		return contracts.ErrNotFound
	}
	for _, item := range e.Media {
		if item.URI == q.URI && item.MIME == mime {
			return s.AuthorizeMedia(ctx, scope.Owner, scope.SessionID)
		}
	}
	return contracts.ErrNotFound
}

// The internal binary reply prefixes a one-byte media type to the immutable
// object. The edge never has to load or forward storage credentials.
func (s Runtime) ServeArchivedMedia(w http.ResponseWriter, r *http.Request) {
	var q MediaQuery
	if internalrpc.DecodeStrict(http.MaxBytesReader(w, r.Body, 4096), &q) != nil {
		s.Fail(w, api.ErrInvalid)
		return
	}
	mime, raw, err := s.archivedCallMedia(r.Context(), q)
	if err != nil {
		s.Fail(w, err)
		return
	}
	var code byte
	switch mime {
	case "audio/wav":
		code = 1
	case "image/jpeg":
		code = 2
	default:
		s.Fail(w, api.ErrInvalid)
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Cache-Control", "no-store")
	if _, err = w.Write([]byte{code}); err == nil {
		_, _ = w.Write(raw)
	}
}

func ReadMedia(ctx context.Context, b *internalrpc.Client, q MediaQuery) (string, []byte, error) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	body, err := b.Post(ctx, "ReadCallMedia", q)
	if err != nil {
		return "", nil, err
	}
	defer body.Close()
	var tag [1]byte
	if _, err := io.ReadFull(body, tag[:]); err != nil {
		return "", nil, err
	}
	var mime string
	switch tag[0] {
	case 1:
		mime = "audio/wav"
	case 2:
		mime = "image/jpeg"
	default:
		return "", nil, errors.New("unknown archived media format")
	}
	raw, err := io.ReadAll(io.LimitReader(body, artifacts.MaxCallMediaBytes+1))
	if err != nil {
		return "", nil, err
	}
	if len(raw) == 0 || len(raw) > artifacts.MaxCallMediaBytes {
		return "", nil, errors.New("invalid archived media length")
	}
	return mime, raw, nil
}

func (s Runtime) ServeMedia(w http.ResponseWriter, r *http.Request, o api.Scope, client *internalrpc.Client) {
	values, parseErr := url.ParseQuery(r.URL.RawQuery)
	for _, key := range []string{"session_id", "turn_id", "role", "uri"} {
		if parseErr != nil || len(values[key]) != 1 {
			s.Fail(w, api.ErrInvalid)
			return
		}
	}
	q := MediaQuery{Scope: artifacts.CallScope{Owner: o, SessionID: values.Get("session_id"), CallID: r.PathValue("call_id"),
		TurnID: values.Get("turn_id"), Role: api.Role(values.Get("role"))}, URI: values.Get("uri")}
	if err := q.Scope.Validate(); err != nil || len(q.URI) > 80 || q.URI == "" {
		s.Fail(w, api.ErrInvalid)
		return
	}
	if values.Has("event_seq") {
		n, e := strconv.ParseUint(values.Get("event_seq"), 10, 63)
		if e != nil || n == 0 || len(values["event_seq"]) != 1 {
			s.Fail(w, api.ErrInvalid)
			return
		}
		q.EventSeq = n
	}
	var mime string
	var raw []byte
	var err error
	if client != nil {
		mime, raw, err = ReadMedia(r.Context(), client, q)
	} else {
		mime, raw, err = s.archivedCallMedia(r.Context(), q)
	}
	if err != nil {
		s.Fail(w, err)
		return
	}
	if r.Context().Err() != nil {
		s.Fail(w, api.ErrForbidden)
		return
	}
	if q.EventSeq > 0 {
		id, _ := api.ParseArtifactURI(q.URI)
		name, ok := api.DownloadName(id, mime)
		if !ok {
			s.Fail(w, api.ErrInvalid)
			return
		}
		sum := sha256.Sum256(raw)
		w.Header().Set("Content-Disposition", "attachment; filename="+name)
		w.Header().Set("X-Lamp-Artifact-SHA256", hex.EncodeToString(sum[:]))
	}
	w.Header().Set("Content-Type", mime)
	w.Header().Set("Content-Length", strconv.Itoa(len(raw)))
	w.Header().Set("Cache-Control", "private, no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	_, _ = w.Write(raw)
}
