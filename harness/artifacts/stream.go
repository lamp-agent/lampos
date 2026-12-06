package artifacts

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"strings"

	"github.com/lamp-agent/lampos/api"
)

// AssetStore exposes immutable streams to model adapters after resolving their
// owner and session. Object keys and URLs never cross that boundary.
type AssetStore interface {
	Generated(context.Context, api.Scope, string, Generation) (Reference, bool, error)
	PutReader(context.Context, api.Scope, string, string, io.Reader, int64) (Reference, error)
	OpenReference(context.Context, api.Scope, string, string, int64) (Reference, io.ReadCloser, error)
}
type Generation struct{ OperationHash, RequestHash string }
type generationKey struct{}
type registrationFenceKey struct{}

func WithRegistrationFence(ctx context.Context, check func() error) context.Context {
	return context.WithValue(ctx, registrationFenceKey{}, check)
}

func WithGeneration(ctx context.Context, g Generation) context.Context {
	return context.WithValue(ctx, generationKey{}, g)
}
func GenerationFromContext(ctx context.Context) (Generation, bool) {
	g, ok := ctx.Value(generationKey{}).(Generation)
	return g, ok
}

type generationCatalog interface {
	GenerationID(context.Context, api.Scope, string, Generation) (string, error)
}

func (r *Repository) Generated(ctx context.Context, o api.Scope, sid string, g Generation) (Reference, bool, error) {
	if err := r.authorize(ctx, o, sid); err != nil {
		return Reference{}, false, err
	}
	catalog, ok := r.metadata.(generationCatalog)
	if !ok {
		return Reference{}, false, errors.New("missing generated artifact receipts")
	}
	id, err := catalog.GenerationID(ctx, o, sid, g)
	if errors.Is(err, ErrNotFound) {
		return Reference{}, false, nil
	}
	if err != nil {
		return Reference{}, false, err
	}
	rec, err := r.Inspect(ctx, o, sid, id)
	return rec.Reference, err == nil, err
}

type streamBlobs interface {
	PutStream(context.Context, string, string, io.Reader, int64, string) error
	OpenStream(context.Context, string, int64) (io.ReadCloser, error)
}

type lineCounter struct {
	lines int64
	last  byte
}

func (c *lineCounter) Write(p []byte) (int, error) {
	if len(p) > 0 {
		c.last = p[len(p)-1]
		c.lines += int64(bytes.Count(p, []byte{'\n'}))
	}
	return len(p), nil
}

// spool uses bounded private storage so a signed S3 PUT can use the exact
// content length and digest, even for chunked provider responses.
func spool(ctx context.Context, src io.Reader, maxBytes int64) (*os.File, int64, string, int64, error) {
	if src == nil || maxBytes <= 0 || maxBytes > 1<<30 {
		return nil, 0, "", 0, api.ErrInvalid
	}
	tmp, err := privateMediaFile()
	if err != nil {
		return nil, 0, "", 0, err
	}
	hash := sha256.New()
	count := &lineCounter{}
	n, err := io.Copy(io.MultiWriter(tmp, hash, count), io.LimitReader(src, maxBytes+1))
	if err == nil {
		err = ctx.Err()
	}
	if err == nil && (n == 0 || n > maxBytes) {
		err = api.ErrInvalid
	}
	if err == nil {
		_, err = tmp.Seek(0, io.SeekStart)
	}
	if err != nil {
		tmp.Close()
		return nil, 0, "", 0, err
	}
	if count.last != '\n' {
		count.lines++
	}
	return tmp, n, hex.EncodeToString(hash.Sum(nil)), count.lines, nil
}

func (r *Repository) PutReader(ctx context.Context, o api.Scope, sid, mime string, src io.Reader, maxBytes int64) (Reference, error) {
	if err := r.authorize(ctx, o, sid); err != nil {
		return Reference{}, err
	}
	mime = strings.ToLower(mime)
	if !mediaType.MatchString(mime) {
		return Reference{}, api.ErrInvalid
	}
	blobs, ok := r.blobs.(streamBlobs)
	if !ok {
		return Reference{}, errors.New("artifact storage does not support streams")
	}
	tmp, n, digest, lines, err := spool(ctx, src, maxBytes)
	if err != nil {
		return Reference{}, err
	}
	defer tmp.Close()
	id, key := location(o, sid, mime, digest)
	ref := Reference{ID: id, URI: URI(id), MIME: mime, Size: n, LineCount: lines, SHA256: digest}
	ref.MediaInfo = InspectMedia(mime, tmp, n)
	if _, generated := GenerationFromContext(ctx); generated && strings.HasPrefix(mime, "image/") && ref.Width == 0 {
		return Reference{}, errors.New("generated image has no verifiable dimensions")
	}
	if err := r.publish(ctx, o, sid, Record{Reference: ref, ObjectKey: key}, func(ctx context.Context) error {
		return blobs.PutStream(ctx, key, mime, tmp, n, digest)
	}); err != nil {
		return Reference{}, err
	}
	return ref, nil
}

func (r *Repository) OpenReference(ctx context.Context, o api.Scope, sid, id string, maxBytes int64) (Reference, io.ReadCloser, error) {
	rec, err := r.Inspect(ctx, o, sid, id)
	if err != nil {
		return Reference{}, nil, err
	}
	if rec.Size <= 0 || rec.Size > maxBytes {
		return Reference{}, nil, api.ErrInvalid
	}
	blobs, ok := r.blobs.(streamBlobs)
	if !ok {
		return Reference{}, nil, errors.New("artifact storage does not support streams")
	}
	body, err := blobs.OpenStream(ctx, rec.ObjectKey, rec.Size)
	if err != nil {
		return Reference{}, nil, err
	}
	defer body.Close()
	tmp, n, digest, _, err := spool(ctx, body, rec.Size)
	if err != nil {
		return Reference{}, nil, err
	}
	if n != rec.Size || digest != rec.SHA256 {
		tmp.Close()
		return Reference{}, nil, api.ErrConflict
	}
	return rec.Reference, tmp, nil
}

func (m *memory) PutStream(ctx context.Context, key, mime string, src io.Reader, size int64, digest string) error {
	b, err := io.ReadAll(io.LimitReader(src, size+1))
	if err != nil {
		return err
	}
	sum := sha256.Sum256(b)
	if int64(len(b)) != size || hex.EncodeToString(sum[:]) != digest {
		return api.ErrConflict
	}
	return m.Put(ctx, key, mime, b)
}
func (m *memory) OpenStream(ctx context.Context, key string, size int64) (io.ReadCloser, error) {
	b, err := m.GetRange(ctx, key, 0, size)
	if err != nil {
		return nil, err
	}
	return io.NopCloser(bytes.NewReader(b)), nil
}
