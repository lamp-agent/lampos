package storage

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/eval"
)

// File is the standalone CLI store. Each immutable directory is published in
// one rename after its report and owner-bound summary have reached disk.
type File struct{ dir string }

type manifest struct {
	Owner   string  `json:"owner_sha256"`
	Digest  string  `json:"report_sha256"`
	Summary Summary `json:"summary"`
}

func NewFile(dir string) (*File, error) {
	if dir == "" {
		return nil, fmt.Errorf("%w: missing evaluation store directory", api.ErrInvalid)
	}
	dir, err := filepath.Abs(dir)
	if err != nil {
		return nil, err
	}
	if err = os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	return &File{dir: dir}, nil
}

func hashBytes(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func ownerKey(owner api.Scope) string {
	b, _ := json.Marshal([2]string{owner.TenantID, owner.UserID})
	return hashBytes(b)
}

func writeSynced(path string, b []byte) error {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	_, writeErr := f.Write(b)
	if writeErr == nil {
		writeErr = f.Sync()
	}
	return errors.Join(writeErr, f.Close())
}

func syncDirectory(dir string) error {
	// Windows flushes regular file handles. It does not support fsync on a
	// directory handle opened through os.Open.
	if runtime.GOOS == "windows" {
		return nil
	}
	f, err := os.Open(dir)
	if err != nil {
		return err
	}
	return errors.Join(f.Sync(), f.Close())
}

func readBounded(path string) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	b, err := io.ReadAll(io.LimitReader(f, MaxReportBytes+1))
	if err == nil && len(b) > MaxReportBytes {
		return nil, errors.New("stored evaluation file exceeds size bound")
	}
	return b, err
}

func (f *File) manifest(id string) (manifest, error) {
	var m manifest
	b, err := readBounded(filepath.Join(f.dir, id, "summary.json"))
	if errors.Is(err, os.ErrNotExist) {
		return m, ErrNotFound
	}
	if err == nil {
		err = json.Unmarshal(b, &m)
	}
	if err == nil && (m.Summary.ID != id || len(m.Digest) != 64 || len(m.Owner) != 64) {
		err = errors.New("invalid evaluation manifest")
	}
	return m, err
}

func (f *File) Save(ctx context.Context, owner api.Scope, r eval.RunResult) error {
	if err := validateOwner(owner); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	data, err := encodeRun(r)
	if err != nil {
		return err
	}
	m := manifest{ownerKey(owner), hashBytes(data), summarize(r)}
	summary, err := json.Marshal(m)
	if err != nil {
		return err
	}
	stage, err := os.MkdirTemp(f.dir, ".pending-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(stage)
	if err := writeSynced(filepath.Join(stage, "report.json"), data); err != nil {
		return err
	}
	if err := writeSynced(filepath.Join(stage, "summary.json"), summary); err != nil {
		return err
	}
	if err := syncDirectory(stage); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := os.Rename(stage, filepath.Join(f.dir, r.ID)); err != nil {
		// Concurrent writers race on nonempty directories. Only one can win.
		old, readErr := f.manifest(r.ID)
		if errors.Is(readErr, ErrNotFound) {
			return err
		}
		if readErr != nil {
			return readErr
		}
		if old.Owner != m.Owner {
			return ErrNotFound
		}
		if old.Digest != m.Digest {
			return api.ErrConflict
		}
	}
	return syncDirectory(f.dir)
}

func (f *File) Get(ctx context.Context, owner api.Scope, id string) (eval.RunResult, error) {
	var out eval.RunResult
	if err := validateOwner(owner); err != nil {
		return out, err
	}
	if err := validateID(id); err != nil {
		return out, err
	}
	if err := ctx.Err(); err != nil {
		return out, err
	}
	m, err := f.manifest(id)
	if err != nil {
		return out, err
	}
	if m.Owner != ownerKey(owner) {
		return out, ErrNotFound
	}
	b, err := readBounded(filepath.Join(f.dir, id, "report.json"))
	if err != nil {
		return out, err
	}
	if hashBytes(b) != m.Digest {
		return out, errors.New("stored evaluation report checksum mismatch")
	}
	if err := ctx.Err(); err != nil {
		return out, err
	}
	err = json.Unmarshal(b, &out)
	return out, err
}

func (f *File) List(ctx context.Context, owner api.Scope, before string, limit int) ([]Summary, error) {
	if err := validateList(owner, before, limit); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	dir, err := os.Open(f.dir)
	if err != nil {
		return nil, err
	}
	defer dir.Close()
	o := ownerKey(owner)
	out := make([]Summary, 0)
	for {
		entries, readErr := dir.ReadDir(128)
		for _, e := range entries {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			if !e.IsDir() || !uuidPattern.MatchString(e.Name()) {
				continue
			}
			m, err := f.manifest(e.Name())
			if err != nil {
				return nil, err
			}
			if m.Owner == o {
				out = append(out, m.Summary)
			}
		}
		if errors.Is(readErr, io.EOF) {
			break
		}
		if readErr != nil {
			return nil, readErr
		}
	}
	return page(out, before, limit)
}

var _ Repository = (*File)(nil)
