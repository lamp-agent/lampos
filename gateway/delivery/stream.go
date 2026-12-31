// Package delivery streams an explicitly requested, immutable attachment.
// Authorization and storage stay with the runtime that supplies each part.
package delivery

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"net/http"
	"strconv"
	"time"

	"github.com/lamp-agent/lampos/api"
)

type File struct {
	ID, MIME, SHA256 string
	Size             int64
}

type ReadPart func(ctx context.Context, offset int64) (File, []byte, error)

var (
	transfers = make(chan struct{}, 8)
	ErrBusy   = errors.New("artifact downloads at capacity")
)

// Stream returns whether the response has started. A failed transfer after
// that point must end short of Content-Length, never append a JSON error.
func Stream(w http.ResponseWriter, r *http.Request, id string, expires time.Time, read ReadPart) (bool, error) {
	if _, ok := api.ParseArtifactURI("artifact://" + id); !ok || r.Method != http.MethodGet ||
		r.URL.RawQuery != "" || r.ContentLength != 0 || len(r.TransferEncoding) != 0 || len(r.Header.Values("Range")) != 0 {
		return false, api.ErrInvalid
	}
	select {
	case transfers <- struct{}{}:
		defer func() { <-transfers }()
	default:
		return false, ErrBusy
	}
	end := time.Now().Add(4 * time.Minute)
	if !expires.IsZero() && expires.Before(end) {
		end = expires
	}
	if d, ok := r.Context().Deadline(); ok && d.Before(end) {
		end = d
	}
	ctx, cancel := context.WithDeadline(r.Context(), end)
	defer cancel()
	if ctx.Err() != nil {
		return false, api.ErrForbidden
	}
	ctrl := http.NewResponseController(w)
	if ctrl.SetWriteDeadline(end) == nil {
		defer ctrl.SetWriteDeadline(time.Time{})
	}

	var file File
	var name string
	hash := sha256.New()
	for offset := int64(0); ; {
		started := offset != 0
		if err := ctx.Err(); err != nil {
			return started, err
		}
		part, data, err := read(ctx, offset)
		if err != nil {
			return started, err
		}
		if !started {
			file = part
			var ok bool
			name, ok = api.DownloadName(file.ID, file.MIME)
			sum, digestErr := hex.DecodeString(file.SHA256)
			if !ok || file.ID != id || file.Size < 1 || file.Size > api.MaxDownloadBytes ||
				digestErr != nil || len(sum) != sha256.Size || hex.EncodeToString(sum) != file.SHA256 {
				return false, api.ErrConflict
			}
		}
		if part != file || int64(len(data)) != min(api.MaxDownloadPart, file.Size-offset) {
			return started, api.ErrConflict
		}
		_, _ = hash.Write(data)
		offset += int64(len(data))
		// Hold the last part until the complete digest matches. Consumers
		// can commit only a complete file, even on a corrupt object store.
		if offset == file.Size && hex.EncodeToString(hash.Sum(nil)) != file.SHA256 {
			return started, api.ErrConflict
		}
		if err := ctx.Err(); err != nil {
			return started, err
		}
		if !started {
			h := w.Header()
			h.Set("Cache-Control", "private, no-store, no-transform")
			h.Set("X-Content-Type-Options", "nosniff")
			h.Set("Content-Security-Policy", "sandbox; default-src 'none'")
			h.Set("Referrer-Policy", "no-referrer")
			h.Set("Content-Type", file.MIME)
			h.Set("Content-Disposition", "attachment; filename="+name)
			h.Set("Content-Length", strconv.FormatInt(file.Size, 10))
			h.Set("X-Lamp-Artifact-SHA256", file.SHA256)
		}
		if n, err := w.Write(data); err != nil {
			return true, err
		} else if n != len(data) {
			return true, io.ErrShortWrite
		}
		if offset == file.Size {
			return true, nil
		}
	}
}
