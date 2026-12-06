package shadow

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path"
	"slices"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
)

// dirAt opens every directory component through its verified parent descriptor.
// The returned root is owned by the caller, even for ".".
func (s *Store) dirAt(root *os.Root, name string, create bool) (*os.Root, error) {
	d, e := openDir(root, ".")
	if e != nil {
		return nil, e
	}
	if name == "." {
		return d, nil
	}
	for part := range strings.SplitSeq(name, "/") {
		child, err := openDir(d, part)
		if create && errors.Is(err, fs.ErrNotExist) {
			if err = s.makeDirectory(d, part); err == nil {
				child, err = openDir(d, part)
			}
		}
		d.Close()
		if err != nil {
			return nil, err
		}
		d = child
	}
	return d, nil
}

// Publish guest ownership with the directory name. A process interruption
// cannot leave a root-owned directory at a path the guest must be able to edit.
func (s *Store) makeDirectory(parent *os.Root, name string) error {
	if s.owner == nil {
		if err := parent.Mkdir(name, 0755); err != nil {
			return err
		}
		return syncDirectory(parent)
	}
	tmp, err := tempName()
	if err != nil {
		return err
	}
	if err = parent.Mkdir(tmp, 0700); err != nil {
		return err
	}
	defer parent.Remove(tmp)
	dir, err := openDir(parent, tmp)
	if err != nil {
		return err
	}
	fd, err := dir.Open(".")
	if err == nil {
		err = fd.Chown(s.owner.uid, s.owner.gid)
		if err == nil {
			err = fd.Chmod(0755)
		}
		fd.Close()
	}
	dir.Close()
	if err != nil {
		return err
	}
	return renameIn(parent, tmp, name, true)
}
func (s *Store) verifyBlobs(ctx context.Context, trees ...manifest) error {
	sizes := map[string]int64{}
	for _, m := range trees {
		for _, v := range m.Files {
			if n, ok := sizes[v.Digest]; ok {
				if n != v.Size {
					return ErrIntegrity
				}
				continue
			}
			raw, e := s.blob(ctx, v.Digest)
			if e != nil {
				return e
			}
			if int64(len(raw)) != v.Size {
				return ErrIntegrity
			}
			sizes[v.Digest] = v.Size
		}
	}
	return nil
}
func (s *Store) matches(ctx context.Context, dir *os.Root, name string, v Entry) error {
	f, st, e := regular(dir, name)
	if e != nil {
		return e
	}
	defer f.Close()
	if s.isPrivate(st) {
		return api.ErrForbidden
	}
	if st.Size() != v.Size || uint32(st.Mode().Perm()) != v.Mode || st.ModTime().UnixNano() != v.MTimeNS {
		return api.ErrConflict
	}
	raw, e := contents(ctx, f, v.Size)
	if e != nil {
		return e
	}
	if sum(raw) != v.Digest {
		return api.ErrConflict
	}
	return nil
}

func (s *Store) Restore(ctx context.Context, work *os.Root, targetDigest, safetyDigest string) error {
	if safetyDigest == "" {
		return api.ErrInvalid
	}
	return s.materialize(ctx, work, targetDigest, safetyDigest)
}

// Clone populates a caller-reserved branch root. A repeated operation may find
// matching target files already present. Divergent destination content fails.
func (s *Store) Clone(ctx context.Context, dest *os.Root, targetDigest string) error {
	return s.materialize(ctx, dest, targetDigest, "")
}
func (s *Store) materialize(ctx context.Context, work *os.Root, targetDigest, safetyDigest string) error {
	if e := s.separate(work); e != nil {
		return e
	}
	lock, e := s.lock(ctx)
	if e != nil {
		return e
	}
	defer lock.Close()
	target, e := s.load(ctx, targetDigest)
	if e != nil {
		return e
	}
	var safety manifest
	if safetyDigest != "" {
		safety, e = s.load(ctx, safetyDigest)
		if e != nil {
			return e
		}
	}
	if e = s.verifyBlobs(ctx, target, safety); e != nil {
		return e
	}
	live, e := scan(ctx, s, work, false)
	if e != nil {
		return e
	}
	wanted, before, now := indexed(target), indexed(safety), indexed(live.m)
	if safetyDigest == "" {
		for p, actual := range now {
			if v, ok := wanted[p]; !ok || actual != v {
				return api.ErrConflict
			}
		}
	}
	// Validate the complete transition before writing. A retry may see either
	// side of each file operation; unrelated edits never become deletion targets.
	union := map[string]bool{}
	for p := range wanted {
		union[p] = true
	}
	for p := range before {
		union[p] = true
	}
	removed := []string{}
	write := []string{}
	prune := map[string]bool{}
	for _, p := range sortedKeys(union) {
		old, had := before[p]
		to, want := wanted[p]
		actual, exists := now[p]
		if exists && want && actual == to {
			continue
		}
		if !want && !exists {
			continue
		}
		if live.excluded(p) {
			return api.ErrConflict
		}
		if exists && (!had || actual != old) {
			return api.ErrConflict
		}
		if !exists && had && want {
			return api.ErrConflict
		}
		if !want {
			removed = append(removed, p)
			continue
		}
		for parent := path.Dir(p); parent != "."; parent = path.Dir(parent) {
			if ancestor, ok := now[parent]; ok {
				if ancestor != before[parent] || wanted[parent].Path != "" {
					return api.ErrConflict
				}
			}
		}
		if live.dirs[p] {
			prefix := p + "/"
			// A file may replace directories created by the old snapshot, but never
			// an unrelated empty directory or a subtree containing excluded material.
			parents := map[string]bool{}
			for q := range before {
				if strings.HasPrefix(q, prefix) {
					for d := path.Dir(q); d != "." && (d == p || strings.HasPrefix(d, prefix)); d = path.Dir(d) {
						parents[d] = true
					}
				}
			}
			for q := range live.skipped {
				if strings.HasPrefix(q, prefix) {
					return api.ErrConflict
				}
			}
			for q := range now {
				if strings.HasPrefix(q, prefix) && now[q] != before[q] {
					return api.ErrConflict
				}
			}
			for q := range live.dirs {
				if q == p || strings.HasPrefix(q, prefix) {
					if !parents[q] {
						return api.ErrConflict
					}
					prune[q] = true
				}
			}
		}
		write = append(write, p)
	}
	for _, p := range removed {
		if e := ctx.Err(); e != nil {
			return e
		}
		dir, e := s.dirAt(work, path.Dir(p), false)
		if e != nil {
			return e
		}
		e = s.matches(ctx, dir, path.Base(p), before[p])
		if e == nil {
			e = removeIn(dir, path.Base(p), false)
		}
		dir.Close()
		if e != nil {
			return e
		}
	}
	dirs := sortedKeys(prune)
	slices.Reverse(dirs)
	for _, p := range dirs {
		dir, e := s.dirAt(work, path.Dir(p), false)
		if e != nil {
			return e
		}
		e = removeIn(dir, path.Base(p), true)
		dir.Close()
		if e != nil {
			return e
		}
	}
	// Publish ignore rules last; retries continue to see prior rules until their
	// corresponding content has been restored.
	slices.SortStableFunc(write, func(a, b string) int {
		if path.Base(a) == ".gitignore" && path.Base(b) != ".gitignore" {
			return 1
		}
		if path.Base(b) == ".gitignore" && path.Base(a) != ".gitignore" {
			return -1
		}
		return 0
	})
	for _, p := range write {
		if e := ctx.Err(); e != nil {
			return e
		}
		to := wanted[p]
		raw, e := s.blob(ctx, to.Digest)
		if e != nil {
			return e
		}
		dir, e := s.dirAt(work, path.Dir(p), true)
		if e != nil {
			return e
		}
		name := path.Base(p)
		if v, exists := now[p]; exists {
			e = s.matches(ctx, dir, name, v)
		} else {
			_, err := dir.Lstat(name)
			if !errors.Is(err, fs.ErrNotExist) {
				e = api.ErrConflict
			}
		}
		if e == nil {
			mt := time.Unix(0, to.MTimeNS)
			e = publish(dir, name, raw, fs.FileMode(to.Mode), &mt, s.owner, nil)
		}
		dir.Close()
		if e != nil {
			return e
		}
	}
	return nil
}
