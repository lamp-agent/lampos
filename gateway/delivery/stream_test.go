package delivery

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
)

const id = "12345678-1234-8123-8234-123456789abc"

func TestDownloadStreamVerifiesBeforeFinalWrite(t *testing.T) {
	data := bytes.Repeat([]byte{1}, api.MaxDownloadPart*2+17)
	file := File{ID: id, MIME: "video/mp4", Size: int64(len(data)), SHA256: fmt.Sprintf("%x", sha256.Sum256(data))}
	for _, mode := range []string{"ok", "corrupt", "truncated", "changed", "revoked", "canceled"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			w := httptest.NewRecorder()
			r := httptest.NewRequestWithContext(ctx, "GET", "/download", nil)
			reads := 0
			started, err := Stream(w, r, id, time.Time{}, func(ctx context.Context, offset int64) (File, []byte, error) {
				if offset != int64(w.Body.Len()) {
					t.Fatal("download read ahead of its consumer")
				}
				reads++
				value := file
				body := bytes.Clone(data[offset:min(offset+api.MaxDownloadPart, file.Size)])
				if reads == 2 {
					switch mode {
					case "corrupt":
						body[0] ^= 1
					case "truncated":
						body = body[:len(body)-1]
					case "changed":
						value.MIME = "video/webm"
					case "revoked":
						return File{}, nil, api.ErrForbidden
					case "canceled":
						cancel()
					}
				}
				return value, body, nil
			})
			if !started || w.Header().Get("Content-Length") != strconv.Itoa(len(data)) ||
				w.Header().Get("Content-Disposition") != "attachment; filename=LampOS-"+id+".mp4" ||
				w.Header().Get("X-Lamp-Artifact-SHA256") != file.SHA256 {
				t.Fatal("invalid attachment headers", w.Header())
			}
			if mode == "ok" {
				if err != nil || reads != 3 || !bytes.Equal(w.Body.Bytes(), data) {
					t.Fatal("incomplete download", err, reads)
				}
			} else if err == nil || w.Body.Len() >= len(data) || (mode != "corrupt" && w.Body.Len() != api.MaxDownloadPart) {
				t.Fatal("invalid transfer completed", mode, reads, w.Body.Len(), err)
			}
		})
	}
}

func TestDownloadRefusesIncompleteAndUnverifiedInputs(t *testing.T) {
	for _, mode := range []string{"ticket", "range", "expired", "wrong-id", "unsafe-type", "oversize", "mismatch"} {
		t.Run(mode, func(t *testing.T) {
			w := httptest.NewRecorder()
			r := httptest.NewRequest(http.MethodGet, "/download", nil)
			file := File{ID: id, MIME: "text/csv", Size: 1, SHA256: fmt.Sprintf("%x", sha256.Sum256([]byte{0}))}
			var expiry time.Time
			switch mode {
			case "ticket":
				r.URL.RawQuery = "ticket=unused"
			case "range":
				r.Header.Set("Range", "bytes=0-0")
			case "expired":
				expiry = time.Now().Add(-time.Second)
			case "wrong-id":
				file.ID = "not-the-requested-id"
			case "unsafe-type":
				file.MIME = "text/html"
			case "oversize":
				file.Size = api.MaxDownloadBytes + 1
			}
			started, err := Stream(w, r, id, expiry, func(context.Context, int64) (File, []byte, error) {
				if mode == "ticket" || mode == "range" || mode == "expired" {
					t.Fatal("source opened for invalid request")
				}
				return file, []byte{1}, nil
			})
			if started || err == nil || w.Body.Len() != 0 || w.Header().Get("Content-Disposition") != "" {
				t.Fatal("unverified response", err, w.Body.Len())
			}
			if mode == "expired" && !errors.Is(err, api.ErrForbidden) {
				t.Fatal("expired grant", err)
			}
		})
	}
}
