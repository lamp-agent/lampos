package shadow

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"os"
	"path"
	"slices"
	"strings"

	"github.com/lamp-agent/lampos/api"
)

type tree struct {
	m                             manifest
	dirs                          map[string]bool
	skipped                       map[string]bool
	rules                         map[string][]rule
	entries, ruleCount, ruleBytes int
	size                          int64
}

func scan(ctx context.Context, s *Store, root *os.Root, save bool) (*tree, error) {
	if root == nil {
		return nil, api.ErrInvalid
	}
	t := &tree{m: manifest{Version: 1}, dirs: map[string]bool{}, skipped: map[string]bool{}, rules: map[string][]rule{}}
	e := t.walk(ctx, s, root, "", nil, save)
	if e != nil {
		return nil, e
	}
	slices.SortFunc(t.m.Files, func(a, b Entry) int { return strings.Compare(a.Path, b.Path) })
	slices.Sort(t.m.Warnings)
	return t, nil
}
func (t *tree) skip(name, reason string) {
	t.skipped[name] = true
	t.m.Warnings = append(t.m.Warnings, name+": "+reason)
}
func (t *tree) readRules(ctx context.Context, s *Store, dir *os.Root, base string, parentRules []rule) ([]rule, error) {
	rules := parentRules[:len(parentRules):len(parentRules)]
	ig, st, e := regular(dir, ".gitignore")
	if e == nil {
		if s.isPrivate(st) {
			ig.Close()
			return nil, api.ErrForbidden
		}
		if st.Size() > 64<<10 {
			ig.Close()
			return nil, ErrLimit
		}
		raw, e := contents(ctx, ig, st.Size())
		ig.Close()
		if e != nil {
			return nil, e
		}
		t.ruleBytes += len(raw)
		if t.ruleBytes > 256<<10 {
			return nil, ErrLimit
		}
		for line := range strings.SplitSeq(string(raw), "\n") {
			if len(line) > 4096 {
				return nil, ErrLimit
			}
			r, ok, e := compileRule(base, line)
			if e != nil {
				return nil, e
			}
			if ok {
				t.ruleCount++
				if t.ruleCount > 2048 {
					return nil, ErrLimit
				}
				rules = append(rules, r)
			}
		}
	} else if !errors.Is(e, fs.ErrNotExist) {
		return nil, e
	}
	return rules, nil
}
func (t *tree) walk(ctx context.Context, s *Store, dir *os.Root, base string, parentRules []rule, save bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	rules, e := t.readRules(ctx, s, dir, base, parentRules)
	if e != nil {
		return e
	}
	t.rules[base] = rules
	t.dirs[base] = true
	d, e := dir.Open(".")
	if e != nil {
		return e
	}
	entries, e := d.ReadDir(maxEntries - t.entries + 1)
	d.Close()
	if e != nil && e != io.EOF {
		return e
	}
	t.entries += len(entries)
	if t.entries > maxEntries {
		return ErrLimit
	}
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return err
		}
		basename := entry.Name()
		name := path.Join(base, basename)
		if heavy(basename, entry.IsDir()) || ignored(rules, name, entry.IsDir()) {
			t.skipped[name] = true
			continue
		}
		if !portable(name) {
			t.skip(name, "unsupported path")
			continue
		}
		if entry.IsDir() {
			child, e := openDir(dir, basename)
			if e != nil {
				return e
			}
			e = t.walk(ctx, s, child, name, rules, save)
			child.Close()
			if e != nil {
				return e
			}
			continue
		}
		if !entry.Type().IsRegular() {
			t.skip(name, "special file or symbolic link")
			continue
		}
		f, st, e := regular(dir, basename)
		if errors.Is(e, api.ErrForbidden) {
			t.skip(name, "linked file")
			continue
		}
		if e != nil {
			return e
		}
		if s.isPrivate(st) {
			f.Close()
			t.skipped[name] = true
			continue
		}
		if st.Size() > MaxFileBytes {
			f.Close()
			t.skip(name, "file exceeds 25 MiB")
			continue
		}
		t.size += st.Size()
		if t.size > maxTreeBytes {
			f.Close()
			return ErrLimit
		}
		raw, e := contents(ctx, f, st.Size())
		after, statErr := f.Stat()
		f.Close()
		if e != nil {
			return e
		}
		if statErr != nil || st.ModTime() != after.ModTime() || st.Mode() != after.Mode() {
			return api.ErrConflict
		}
		digest := sum(raw)
		if save {
			if e = s.saveBlob(ctx, digest, raw); e != nil {
				return e
			}
		}
		t.m.Files = append(t.m.Files, Entry{name, uint32(st.Mode().Perm()), st.Size(), st.ModTime().UnixNano(), digest})
	}
	return nil
}
func (t *tree) excluded(name string) bool {
	p := name
	dir := false
	for p != "." {
		if t.skipped[p] || heavy(path.Base(p), dir) {
			return true
		}
		for b := path.Dir(p); ; b = path.Dir(b) {
			k := b
			if k == "." {
				k = ""
			}
			if rules, ok := t.rules[k]; ok {
				if ignored(rules, p, dir) {
					return true
				}
				break
			}
			if b == "." {
				break
			}
		}
		p = path.Dir(p)
		dir = true
	}
	return false
}

type receipt struct {
	Previous string `json:"previous"`
	Result   Result `json:"result"`
}

func (s *Store) Capture(ctx context.Context, work *os.Root, operationID, previousDigest string) (Result, error) {
	if work == nil || operationID == "" || len(operationID) > 1024 || previousDigest != "" && !validDigest(previousDigest) {
		return Result{}, api.ErrInvalid
	}
	if e := s.separate(work); e != nil {
		return Result{}, e
	}
	lock, e := s.lock(ctx)
	if e != nil {
		return Result{}, e
	}
	defer lock.Close()
	name := sum([]byte(operationID)) + ".json"
	raw, e := s.get(ctx, "operations", name, maxManifest)
	if e == nil {
		var op receipt
		if json.Unmarshal(raw, &op) != nil || op.Previous != previousDigest {
			return Result{}, api.ErrConflict
		}
		if _, e = s.load(ctx, op.Result.Digest); e != nil {
			return Result{}, e
		}
		return op.Result, nil
	}
	if !errors.Is(e, fs.ErrNotExist) {
		return Result{}, e
	}
	var prev manifest
	if previousDigest != "" {
		prev, e = s.load(ctx, previousDigest)
		if e != nil {
			return Result{}, e
		}
	}
	t, e := scan(ctx, s, work, true)
	if e != nil {
		return Result{}, e
	}
	id, e := s.saveManifest(ctx, t.m)
	if e != nil {
		return Result{}, e
	}
	res, e := s.diff(ctx, prev, t.m)
	if e != nil {
		return Result{}, e
	}
	res.Digest = id
	res.Warnings = t.m.Warnings
	raw, e = json.Marshal(receipt{previousDigest, res})
	if e != nil {
		return Result{}, e
	}
	if len(raw) > maxManifest {
		return Result{}, ErrLimit
	}
	if e = s.put("operations", name, raw); e != nil {
		return Result{}, e
	}
	return res, nil
}

func (s *Store) saveManifest(ctx context.Context, m manifest) (string, error) {
	raw, err := json.Marshal(m)
	if err != nil {
		return "", err
	}
	if len(raw) > maxManifest {
		return "", ErrLimit
	}
	id := sum(raw)
	stored, err := s.get(ctx, "manifests", id+".json", maxManifest)
	if errors.Is(err, fs.ErrNotExist) {
		err = s.put("manifests", id+".json", raw)
	} else if err == nil && !bytes.Equal(stored, raw) {
		err = ErrIntegrity
	}
	return id, err
}
