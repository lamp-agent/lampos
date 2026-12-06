package skillbundle

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"
	"time"
)

// Directory is a shared development CAS for publishers and computer services
// running as separate processes. Its directory is owned by the service user.
type Directory struct{ dir string }

func NewDirectory(dir string) (*Directory, error) {
	if dir == "" {
		return nil, errInvalid
	}
	dir, err := filepath.Abs(dir)
	if err != nil {
		return nil, err
	}
	dir = filepath.Join(dir, "skills", "bundles")
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	return &Directory{dir}, nil
}
func (d *Directory) Put(ctx context.Context, key, mime string, data []byte) error {
	return d.publish(ctx, key, mime, data, true)
}

// PutImmutable atomically creates a new key. A concurrent identical object
// succeeds after verification. A damaged prior object is left for its owner.
func (d *Directory) PutImmutable(ctx context.Context, key, mime string, data []byte) error {
	return d.publish(ctx, key, mime, data, false)
}

func (d *Directory) publish(ctx context.Context, key, mime string, data []byte, repair bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(data) == 0 || len(data) > MaxCompressed || mime != MediaType {
		return errInvalid
	}
	digest := Digest(data)
	expected, _ := ObjectKey(digest)
	if key != expected {
		return errInvalid
	}
	dst := filepath.Join(d.dir, filepath.Base(key))
	f, err := os.CreateTemp(d.dir, ".publish-")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	defer f.Close()
	if _, err := f.Write(data); err != nil {
		return err
	}
	if err := f.Sync(); err != nil {
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	// Publish without replacing a valid object; readers may already hold it.
	// Only an explicitly repairing writer may replace damaged bytes.
	until := time.Now().Add(2 * time.Second)
	for delay := time.Millisecond; ; delay = min(delay*2, 50*time.Millisecond) {
		if err := ctx.Err(); err != nil {
			return err
		}
		installErr := installNew(f.Name(), dst)
		if installErr == nil {
			return nil
		}
		match, readErr := d.matches(ctx, digest, len(data))
		if match {
			return nil
		}
		if repair && (readErr == nil || errors.Is(readErr, errInvalid) || errors.Is(readErr, os.ErrNotExist)) {
			installErr = os.Rename(f.Name(), dst)
			if installErr == nil {
				return nil
			}
		} else if readErr != nil {
			installErr = errors.Join(installErr, readErr)
		}
		if !sharingConflict(installErr) || !time.Now().Before(until) {
			return installErr
		}
		// Windows can temporarily deny both opens and replacements while an
		// existing handle is closing. Verify the winner again on each retry.
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(delay):
		}
	}
}

func (d *Directory) matches(ctx context.Context, digest string, size int) (bool, error) {
	current, err := d.OpenBundle(ctx, digest)
	if err != nil {
		return false, err
	}
	defer current.Close()
	h := sha256.New()
	n, err := io.Copy(h, io.LimitReader(contextReader{ctx, current}, int64(size)+1))
	if err != nil {
		return false, err
	}
	return n == int64(size) && "sha256:"+hex.EncodeToString(h.Sum(nil)) == digest, nil
}

func (d *Directory) OpenBundle(ctx context.Context, digest string) (io.ReadCloser, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	key, err := ObjectKey(digest)
	if err != nil {
		return nil, err
	}
	name := filepath.Join(d.dir, filepath.Base(key))
	info, err := os.Lstat(name)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() || info.Size() <= 0 || info.Size() > MaxCompressed {
		return nil, errInvalid
	}
	return os.Open(name)
}
