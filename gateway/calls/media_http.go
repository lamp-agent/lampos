package calls

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strconv"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/gateway/internalrpc"
	"github.com/lamp-agent/lampos/harness/artifacts"
	"github.com/lamp-agent/lampos/harness/store/contracts"
)

type MediaQuery struct {
	Scope artifacts.CallScope
	URI   string
}

func (s Runtime) archivedCallMedia(ctx context.Context, q MediaQuery) (string, []byte, error) {
	reader, ok := s.Artifacts.(artifacts.CallStore)
	if !ok {
		return "", nil, contracts.ErrNotFound
	}
	ref, raw, err := reader.ReadCall(ctx, q.Scope, q.URI)
	if errors.Is(err, artifacts.ErrNotFound) {
		return "", nil, contracts.ErrNotFound
	}
	return ref.MIME, raw, err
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
	values := r.URL.Query()
	q := MediaQuery{Scope: artifacts.CallScope{Owner: o, SessionID: values.Get("session_id"), CallID: r.PathValue("call_id"),
		TurnID: values.Get("turn_id"), Role: api.Role(values.Get("role"))}, URI: values.Get("uri")}
	if err := q.Scope.Validate(); err != nil || len(q.URI) > 80 || q.URI == "" {
		s.Fail(w, api.ErrInvalid)
		return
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
	w.Header().Set("Content-Type", mime)
	w.Header().Set("Content-Length", strconv.Itoa(len(raw)))
	w.Header().Set("Cache-Control", "private, no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	_, _ = w.Write(raw)
}
