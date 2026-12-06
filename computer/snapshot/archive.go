package snapshot

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"os"
	"regexp"
	"strings"
	"unicode/utf8"

	"github.com/klauspost/compress/zstd"
	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/ownerkeys"
	"github.com/lamp-agent/lampos/api/s3"
)

type Ref struct {
	URI    string `json:"uri"`
	SHA256 string `json:"sha256"`
	Size   int64  `json:"size"`
}

type Objects interface {
	PutStream(ctx context.Context, key, mime string, body io.Reader, size int64, digest string) error
	OpenStream(ctx context.Context, key string, size int64) (io.ReadCloser, error)
}

type Archive struct {
	objects Objects
	bucket  string
	limits  Limits
}

var validBucket = regexp.MustCompile(`^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$`)

func bucketOK(s string) bool {
	return validBucket.MatchString(s) && !strings.Contains(s, "..") && net.ParseIP(s) == nil
}

func New(objects Objects, bucket string, limits Limits) (*Archive, error) {
	if objects == nil || !bucketOK(bucket) {
		return nil, fmt.Errorf("%w: invalid snapshot storage", api.ErrInvalid)
	}
	if bound, ok := objects.(interface{ Bucket() string }); ok && bound.Bucket() != bucket {
		return nil, fmt.Errorf("%w: snapshot bucket binding", api.ErrInvalid)
	}
	l, err := limits.bounded()
	if err != nil {
		return nil, err
	}
	return &Archive{objects: objects, bucket: bucket, limits: l}, nil
}

func objectPrefix(owner api.Scope, id string) (string, error) {
	if err := owner.Validate(); err != nil {
		return "", err
	}
	if strings.TrimSpace(id) == "" || !utf8.ValidString(id) || len(id) > 512 || len(owner.TenantID) > 512 || len(owner.UserID) > 512 {
		return "", api.ErrInvalid
	}
	return fmt.Sprintf("%s%x/", ownerkeys.Sandboxes(owner), sha256.Sum256([]byte(id))), nil
}

type boundedWriter struct {
	dst      io.Writer
	n, limit int64
}

// Unlink while open when the filesystem supports it. The kernel then reclaims
// both incomplete uploads and verified restore spools even after process exit.
func privateSpool(pattern string) (*os.File, func() error, error) {
	f, err := os.CreateTemp("", pattern)
	if err != nil {
		return nil, nil, err
	}
	name := f.Name()
	if os.Remove(name) == nil {
		name = ""
	}
	return f, func() error {
		err := f.Close()
		if name != "" {
			err = errors.Join(err, os.Remove(name))
		}
		return err
	}, nil
}

func (w *boundedWriter) Write(p []byte) (int, error) {
	if int64(len(p)) > w.limit-w.n {
		return 0, errLimit
	}
	n, err := w.dst.Write(p)
	w.n += int64(n)
	return n, err
}

// Save validates and compresses the input with bounded memory. A private disk
// spool supplies the Content-Length and payload signature for a single atomic
// S3 PUT. The resulting immutable URI is safe to publish after success.
func (a *Archive) Save(ctx context.Context, owner api.Scope, id string, src io.Reader) (Ref, error) {
	prefix, err := objectPrefix(owner, id)
	if err != nil {
		return Ref{}, err
	}
	if err := ctx.Err(); err != nil {
		return Ref{}, err
	}
	f, cleanup, err := privateSpool("lamp-snapshot-upload-*")
	if err != nil {
		return Ref{}, err
	}
	defer cleanup()
	h := sha256.New()
	out := &boundedWriter{dst: io.MultiWriter(f, h), limit: a.limits.MaxCompressedBytes}
	z, err := zstd.NewWriter(out, zstd.WithEncoderConcurrency(1), zstd.WithWindowSize(1<<20))
	if err != nil {
		return Ref{}, err
	}
	err = cleanTar(ctx, src, z, a.limits)
	err = errors.Join(err, z.Close())
	if err != nil {
		return Ref{}, err
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return Ref{}, err
	}
	digest := hex.EncodeToString(h.Sum(nil))
	key := prefix + digest + ".tar.zst"
	if err := a.objects.PutStream(ctx, key, "application/zstd", contextReader{ctx, f}, out.n, digest); err != nil {
		return Ref{}, err
	}
	if err := ctx.Err(); err != nil {
		return Ref{}, err
	}
	return Ref{URI: "s3://" + a.bucket + "/" + key, SHA256: digest, Size: out.n}, nil
}

// Validate checks that a node's receipt belongs to this owner and sandbox.
// Restore additionally binds the receipt to the configured bucket and quota.
func (ref Ref) Validate(owner api.Scope, sandboxID string) error {
	_, _, err := ref.location(owner, sandboxID)
	return err
}

func (ref Ref) location(owner api.Scope, id string) (string, string, error) {
	p, err := objectPrefix(owner, id)
	if err != nil {
		return "", "", err
	}
	b, err := hex.DecodeString(ref.SHA256)
	if err != nil || len(b) != sha256.Size || ref.SHA256 != strings.ToLower(ref.SHA256) || ref.Size <= 0 || ref.Size > 5<<30 {
		return "", "", api.ErrInvalid
	}
	loc, s3 := strings.CutPrefix(ref.URI, "s3://")
	bucket, path, hasKey := strings.Cut(loc, "/")
	if !s3 || !hasKey || !bucketOK(bucket) {
		return "", "", api.ErrInvalid
	}
	key := p + ref.SHA256 + ".tar.zst"
	if path != key {
		return "", "", api.ErrForbidden
	}
	return bucket, key, nil
}

func (a *Archive) key(owner api.Scope, id string, ref Ref) (string, error) {
	bucket, key, err := ref.location(owner, id)
	if err != nil {
		return "", err
	}
	if bucket != a.bucket {
		return "", api.ErrForbidden
	}
	if ref.Size > a.limits.MaxCompressedBytes {
		return "", api.ErrInvalid
	}
	return key, nil
}

// ErrObjectMismatch identifies an absent or corrupt object bound to an
// otherwise valid receipt. Transport and authorization errors stay distinct.
var ErrObjectMismatch = errors.New("snapshot object missing or inconsistent with receipt")

// Verify streams exactly the compressed object covered by a previously
// published receipt. No plaintext spool or decompression is needed to prove
// that those same validated bytes are still available before local eviction.
func (a *Archive) Verify(ctx context.Context, owner api.Scope, id string, ref Ref) error {
	key, err := a.key(owner, id, ref)
	if err != nil {
		return err
	}
	body, err := a.objects.OpenStream(ctx, key, ref.Size)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) || errors.Is(err, s3.ErrSizeMismatch) {
			return errors.Join(ErrObjectMismatch, err)
		}
		return err
	}
	h := sha256.New()
	n, err := io.Copy(h, io.LimitReader(contextReader{ctx, body}, ref.Size+1))
	err = errors.Join(err, body.Close(), ctx.Err())
	if err != nil {
		return err
	}
	if n != ref.Size || hex.EncodeToString(h.Sum(nil)) != ref.SHA256 {
		return ErrObjectMismatch
	}
	return nil
}

type verifiedTar struct {
	io.Reader
	close func() error
}

func (t *verifiedTar) Close() error { return t.close() }

// Open verifies ownership, digest, exact length, decompression quotas and
// archive structure before returning a readable tar. Close releases the spool.
func (a *Archive) Open(ctx context.Context, owner api.Scope, id string, ref Ref) (io.ReadCloser, error) {
	key, err := a.key(owner, id, ref)
	if err != nil {
		return nil, err
	}
	body, err := a.objects.OpenStream(ctx, key, ref.Size)
	if err != nil {
		return nil, err
	}
	defer body.Close()
	f, cleanup, err := privateSpool("lamp-snapshot-restore-*")
	if err != nil {
		return nil, err
	}
	if err = a.verifyTar(ctx, body, ref, f); err == nil {
		_, err = f.Seek(0, io.SeekStart)
	}
	if err != nil {
		return nil, errors.Join(err, cleanup())
	}
	return &verifiedTar{Reader: contextReader{ctx, f}, close: cleanup}, nil
}

func (a *Archive) verifyTar(ctx context.Context, body io.Reader, ref Ref, dst io.Writer) error {
	h := sha256.New()
	blob := &counted{Reader: io.TeeReader(io.LimitReader(contextReader{ctx, body}, ref.Size+1), h)}
	z, err := zstd.NewReader(blob, zstd.WithDecoderConcurrency(1), zstd.WithDecoderMaxMemory(64<<20), zstd.WithDecoderMaxWindow(16<<20))
	if err != nil {
		return err
	}
	err = cleanTar(ctx, z, &boundedWriter{dst: dst, limit: a.limits.tarLimit()}, a.limits)
	z.Close()
	if err != nil {
		return err
	}
	if _, err := io.Copy(io.Discard, blob); err != nil {
		return err
	}
	if blob.n != ref.Size || hex.EncodeToString(h.Sum(nil)) != ref.SHA256 {
		return fmt.Errorf("%w: snapshot integrity check failed", api.ErrInvalid)
	}
	return ctx.Err()
}

// Restore copies the verified workspace into dst.
func (a *Archive) Restore(ctx context.Context, owner api.Scope, id string, ref Ref, dst io.Writer) error {
	if dst == nil {
		if _, err := a.key(owner, id, ref); err != nil {
			return err
		}
		return api.ErrInvalid
	}
	r, err := a.Open(ctx, owner, id, ref)
	if err != nil {
		return err
	}
	_, err = io.Copy(dst, r)
	return errors.Join(err, r.Close())
}
