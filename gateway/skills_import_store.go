package gateway

import (
	"context"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sync"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/ownerkeys"
	"github.com/lamp-agent/lampos/api/s3"
	"github.com/lamp-agent/lampos/api/skillbundle"
	"github.com/lamp-agent/lampos/harness/skills"
)

// Imports are documents only. The mutable name and immutable revisions belong
// to one owner. A published blueprint can continue reading its pinned revision.
type importedSkillStore struct {
	dir     string
	objects *s3.Client
	mu      sync.RWMutex
	owners  map[api.Scope]*memorySkillShelf
}

type memorySkillShelf struct {
	names     map[string]string
	revisions map[string]string
}

func (s *importedSkillStore) save(ctx context.Context, owner api.Scope, doc skills.ImportedSkill, digest string, overwrite bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.objects != nil {
		prefix := ownerkeys.Artifacts(owner) + "skills/"
		name := prefix + "names/" + doc.Name
		revision := prefix + "revisions/" + digest[7:]
		// Commit the name before exposing the revision. A losing concurrent
		// create cannot acquire a mount just by calculating the digest.
		write := s.objects.PutIfAbsent
		if overwrite {
			write = s.objects.Put
		}
		err := write(ctx, name, "text/markdown", []byte(doc.Content))
		if errors.Is(err, fs.ErrExist) {
			current, readErr := s.objects.Get(ctx, name, skills.MaxSkillMDSize)
			if readErr != nil {
				return readErr
			}
			if string(current) != doc.Content {
				return fs.ErrExist
			}
			// Repair a lost archive write for this exact head. A complete
			// duplicate still gets the conditional-write conflict.
			return s.objects.PutIfAbsent(ctx, revision, "text/markdown", current)
		}
		if err != nil {
			return err
		}
		return s.objects.PutImmutable(ctx, revision, "text/markdown", []byte(doc.Content))
	}
	if s.dir != "" {
		root, err := openImportDirectory(s.dir, true, ".imports", ownerkeys.Digest(owner))
		if err != nil {
			return err
		}
		defer root.Close()
		nameErr := skills.MaterializeSkillBundleAt(root, doc, overwrite)
		if errors.Is(nameErr, fs.ErrExist) {
			current, err := readImportFile(root, filepath.Join(doc.Name, "SKILL.md"))
			if err != nil {
				return err
			}
			if current != doc.Content {
				return fs.ErrExist
			}
		} else if nameErr != nil {
			return nameErr
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		revision, err := openImportDirectory(s.dir, true, ".imports", ownerkeys.Digest(owner), ".revisions", digest[7:])
		if err != nil {
			return err
		}
		defer revision.Close()
		err = skills.MaterializeSkillBundleAt(revision, doc, false)
		if errors.Is(err, fs.ErrExist) && nameErr == nil {
			return nil
		}
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.owners == nil {
		s.owners = make(map[api.Scope]*memorySkillShelf)
	}
	shelf := s.owners[owner]
	if shelf == nil {
		shelf = &memorySkillShelf{names: make(map[string]string), revisions: make(map[string]string)}
		s.owners[owner] = shelf
	}
	if _, exists := shelf.names[doc.Name]; exists && !overwrite {
		return fs.ErrExist
	}
	shelf.revisions[digest] = doc.Content
	shelf.names[doc.Name] = digest
	return nil
}

func openImportDirectory(base string, create bool, parts ...string) (*os.Root, error) {
	root, err := os.OpenRoot(base)
	if err != nil {
		return nil, err
	}
	for _, part := range parts {
		if create {
			err = root.Mkdir(part, 0700)
			if err != nil && !errors.Is(err, fs.ErrExist) {
				root.Close()
				return nil, err
			}
		}
		info, err := root.Lstat(part)
		if err == nil && !info.IsDir() {
			err = fs.ErrInvalid
		}
		if err != nil {
			root.Close()
			return nil, err
		}
		next, err := root.OpenRoot(part)
		root.Close()
		if err != nil {
			return nil, err
		}
		root = next
	}
	return root, nil
}

func (s *importedSkillStore) readRevision(ctx context.Context, owner api.Scope, mount api.MountedSkill) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if !skillbundle.ValidDigest(mount.BundleDigest) || !skillbundle.ValidName(mount.SkillName) || owner.Validate() != nil {
		return "", api.ErrInvalid
	}
	hash := mount.BundleDigest[7:]
	if s.objects != nil {
		prefix := ownerkeys.Artifacts(owner) + "skills/"
		body, err := s.objects.Get(ctx, prefix+"revisions/"+hash, skills.MaxSkillMDSize)
		if errors.Is(err, fs.ErrNotExist) {
			// A write interrupted after name admission still has a complete
			// document. PinnedFor verifies its digest before exposing it.
			body, err = s.objects.Get(ctx, prefix+"names/"+mount.SkillName, skills.MaxSkillMDSize)
		}
		return string(body), err
	}
	if s.dir != "" {
		root, err := openImportDirectory(s.dir, false, ".imports", ownerkeys.Digest(owner), ".revisions", hash, mount.SkillName)
		if errors.Is(err, fs.ErrNotExist) {
			root, err = openImportDirectory(s.dir, false, ".imports", ownerkeys.Digest(owner), mount.SkillName)
		}
		if err != nil {
			return "", err
		}
		defer root.Close()
		return readImportFile(root, "SKILL.md")
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if shelf := s.owners[owner]; shelf != nil {
		if content, ok := shelf.revisions[mount.BundleDigest]; ok {
			return content, nil
		}
	}
	return "", fs.ErrNotExist
}

func readImportFile(root *os.Root, path string) (string, error) {
	info, err := root.Lstat(path)
	if err != nil {
		return "", err
	}
	if !info.Mode().IsRegular() {
		return "", fs.ErrInvalid
	}
	f, err := root.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	actual, err := f.Stat()
	if err != nil || !os.SameFile(info, actual) {
		return "", fs.ErrInvalid
	}
	body, err := io.ReadAll(io.LimitReader(f, skills.MaxSkillMDSize+1))
	if len(body) > skills.MaxSkillMDSize {
		return "", api.ErrInvalid
	}
	return string(body), err
}
