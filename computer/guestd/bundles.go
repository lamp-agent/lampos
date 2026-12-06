package guestd

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"syscall"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/api/skillbundle"
	"github.com/lamp-agent/lampos/pkg/telemetry"
)

// BundleCommand identifies a verified script in this guest's daemon-owned
// store. Its verified script path determines the interpreter.
type BundleCommand struct {
	Name   string            `json:"skill_name"`
	Digest string            `json:"bundle_digest"`
	Path   string            `json:"script_rel_path"`
	Args   []string          `json:"args,omitempty"`
	Env    map[string]string `json:"env,omitempty"`
}

func (q BundleCommand) valid() bool {
	return skillbundle.ValidName(q.Name) && skillbundle.ValidDigest(q.Digest) &&
		skillbundle.ValidPath(q.Path) && strings.HasPrefix(q.Path, "scripts/") &&
		wire.ScriptLanguage(q.Path) != "" && skillbundle.ValidEnv(q.Env) && len(q.Args) <= 130
}

// Production guests use a bounded tmpfs. Charge directory entries and small
// files as well as payloads so portable mock guests also have a finite bound.
const bundleCapacity = 64 << 20

func bundleCharge(bytes int64) int64 {
	return max(4096, (bytes+4095)/4096*4096)
}

type bundleStore struct {
	root    string
	install chan struct{} // serializes staging and bounds concurrent disk usage
	used    int64         // only the installer updates this
}

func openBundleStore(dir string, native bool) (*bundleStore, error) {
	if !filepath.IsAbs(dir) || filepath.Clean(dir) != dir || filepath.Dir(dir) == dir {
		return nil, api.ErrInvalid
	}
	parent := filepath.Dir(dir)
	real, err := canonicalGuestDir(parent)
	if err != nil {
		return nil, err
	}
	dir = filepath.Join(real, filepath.Base(dir))
	if err := secureGuestParents(dir, native); err != nil {
		return nil, err
	}
	err = os.Mkdir(dir, 0755)
	if err == nil && native {
		// guestd can start under umask 077. Only its newly created,
		// root-controlled directory receives the guest traversal permission.
		created, err := openWorkspaceDir(dir)
		if err != nil {
			return nil, err
		}
		if err := errors.Join(created.Chmod(0755), created.Close()); err != nil {
			return nil, err
		}
	} else if err != nil && !errors.Is(err, os.ErrExist) {
		return nil, err
	}
	info, err := os.Lstat(dir)
	if err != nil || !info.IsDir() {
		return nil, fmt.Errorf("%w: invalid guest skill directory", api.ErrInvalid)
	}
	if err := secureBundleRoot(dir, native); err != nil {
		return nil, err
	}
	b := &bundleStore{root: dir, install: make(chan struct{}, 1)}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	for _, entry := range entries {
		p := filepath.Join(dir, entry.Name())
		if strings.HasPrefix(entry.Name(), ".incoming-") && entry.IsDir() {
			if err := removeStaging(p); err != nil {
				return nil, err
			}
			continue
		}
		if !entry.IsDir() || !skillbundle.ValidDigest("sha256:"+entry.Name()) {
			return nil, fmt.Errorf("%w: unexpected file in guest skill directory", api.ErrInvalid)
		}
		if err := filepath.WalkDir(p, func(_ string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if !d.IsDir() && !d.Type().IsRegular() {
				return api.ErrInvalid
			}
			info, err := d.Info()
			if err != nil {
				return err
			}
			if native && !sealedBundleEntry(info) {
				return fmt.Errorf("%w: unsealed entry in guest skill directory", api.ErrForbidden)
			}
			if d.IsDir() {
				b.used += bundleCharge(0)
			} else {
				b.used += bundleCharge(info.Size())
			}
			if b.used > bundleCapacity {
				return errQuota
			}
			return nil
		}); err != nil {
			return nil, err
		}
	}
	return b, nil
}

// Interrupted writes never publish the staging name. A mock daemon may be
// running without root permissions and needs write access to remove its tree.
func removeStaging(p string) error {
	err := filepath.WalkDir(p, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() || d.Type().IsRegular() {
			return os.Chmod(path, 0700)
		}
		return api.ErrInvalid
	})
	if err != nil {
		return err
	}
	return os.RemoveAll(p)
}

func (b *bundleStore) directory(digest string) string {
	return filepath.Join(b.root, strings.TrimPrefix(digest, "sha256:"))
}

func (b *bundleStore) ready(digest string) (bool, error) {
	if !skillbundle.ValidDigest(digest) {
		return false, api.ErrInvalid
	}
	info, err := os.Lstat(filepath.Join(b.directory(digest), ".ready"))
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if !info.Mode().IsRegular() || info.Size() <= 0 || info.Size() > 192 {
		return false, api.ErrInvalid
	}
	return true, nil
}

func (b *bundleStore) ensure(ctx context.Context, digest string, src io.Reader) (err error) {
	if exists, err := b.ready(digest); exists || err != nil {
		return err
	}
	select {
	case b.install <- struct{}{}:
		defer func() { <-b.install }()
	case <-ctx.Done():
		return ctx.Err()
	}
	if exists, err := b.ready(digest); exists || err != nil {
		return err
	}
	ctx, span := telemetry.Start(ctx, "guestd.skill.install")
	defer func() { telemetry.End(span, err) }()
	stage, err := os.MkdirTemp(b.root, ".incoming-")
	if err != nil {
		return err
	}
	published := false
	defer func() {
		if !published {
			_ = removeStaging(stage)
		}
	}()
	dirs := map[string]bool{stage: true}
	charged := int64(8192) // staging root and the final ready marker
	name, err := skillbundle.ReadManifest(ctx, digest, src, func(name string, size int64, contents io.Reader) error {
		dest := filepath.Join(stage, filepath.FromSlash(name))
		for dir := filepath.Dir(dest); !dirs[dir]; dir = filepath.Dir(dir) {
			dirs[dir] = true
			charged += bundleCharge(0)
		}
		charged += bundleCharge(size)
		if charged > bundleCapacity-b.used {
			return errQuota
		}
		if err := os.MkdirAll(filepath.Dir(dest), 0700); err != nil {
			return err
		}
		f, err := os.OpenFile(dest, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
		if err != nil {
			return err
		}
		_, err = io.CopyN(f, contents, size)
		if err == nil {
			err = f.Chmod(0555)
		}
		return errors.Join(err, f.Close())
	})
	if err != nil {
		var pathError *os.PathError
		// A file/directory collision may surface from the staging filesystem
		// before the decoder finishes verifying the full list of names.
		collision := errors.Is(err, os.ErrExist) || errors.Is(err, syscall.ENOTDIR)
		if ctx.Err() != nil || errors.Is(err, errQuota) || !collision && errors.As(err, &pathError) {
			return err
		}
		return fmt.Errorf("%w: decode skill bundle: %w", api.ErrInvalid, err)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	marker := filepath.Join(stage, ".ready")
	if err := os.WriteFile(marker, []byte(name), 0555); err != nil {
		return err
	}
	if err := os.Chmod(marker, 0555); err != nil {
		return err
	}
	for dir := range dirs {
		if err := os.Chmod(dir, 0555); err != nil {
			return err
		}
	}
	if err := os.Rename(stage, b.directory(digest)); err != nil {
		return err
	}
	published = true
	b.used += charged
	return nil
}

func (b *bundleStore) argv(q BundleCommand) ([]string, error) {
	if b == nil {
		return nil, api.ErrForbidden
	}
	dir := b.directory(q.Digest)
	name, err := os.ReadFile(filepath.Join(dir, ".ready"))
	if err != nil {
		return nil, err
	}
	if string(name) != q.Name {
		return nil, api.ErrForbidden
	}
	path := filepath.Join(dir, filepath.FromSlash(q.Path))
	info, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, api.ErrInvalid
	}
	return append([]string{wire.ScriptLanguage(q.Path), path}, q.Args...), nil
}

func (s *Server) handleBundle(w http.ResponseWriter, r *http.Request) {
	if s.bundles == nil {
		w.WriteHeader(http.StatusNotImplemented)
		return
	}
	digest := r.URL.Query().Get("digest")
	done := s.beginActivity()
	defer done()
	if r.Method == http.MethodHead {
		ok, err := s.bundles.ready(digest)
		if err != nil {
			writeError(w, err)
		} else if !ok {
			w.WriteHeader(http.StatusNotFound)
		} else {
			w.WriteHeader(http.StatusNoContent)
		}
		return
	}
	if err := s.bundles.ensure(r.Context(), digest, http.MaxBytesReader(w, r.Body, skillbundle.MaxCompressed+1)); err != nil {
		writeError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func bundleURL(digest string) string {
	return "/v1/skills/bundle?digest=" + url.QueryEscape(digest)
}

func (c *Client) SkillBundleReady(ctx context.Context, digest string) (bool, error) {
	if !skillbundle.ValidDigest(digest) {
		return false, api.ErrInvalid
	}
	res, err := c.do(ctx, http.MethodHead, bundleURL(digest), nil)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, res.Body.Close()
}

// EnsureSkillBundle does not consume src when the guest already has digest.
func (c *Client) EnsureSkillBundle(ctx context.Context, digest string, src io.Reader) error {
	if ok, err := c.SkillBundleReady(ctx, digest); ok || err != nil {
		return err
	}
	return c.UploadSkillBundle(ctx, digest, src)
}

// UploadSkillBundle is used when a cache coordinator has already probed the guest.
func (c *Client) UploadSkillBundle(ctx context.Context, digest string, src io.Reader) error {
	if src == nil || !skillbundle.ValidDigest(digest) {
		return api.ErrInvalid
	}
	res, err := c.do(ctx, http.MethodPut, bundleURL(digest), src)
	if err != nil {
		return err
	}
	return res.Body.Close()
}
