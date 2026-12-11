// Package skills discovers skill packages and serves their authorized tools.
package skills

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"maps"
	"os"
	"path"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/browserflow"
	"github.com/lamp-agent/lampos/api/skillbundle"
	"github.com/lamp-agent/lampos/harness/skills/bundler"
	"gopkg.in/yaml.v3"
)

const InspectDescription = "LAST RESORT ONLY: Do NOT inspect script source code by default. Always rely on SKILL.md and references first, and call this tool ONLY if documentation is missing/ambiguous or after a script execution failure."
const maxDocument = skillbundle.MaxFile

type Reference struct {
	Path  string `json:"path"`
	Title string `json:"title"`
}

type Script struct {
	Name  string `json:"name"`
	Path  string `json:"path"`
	Usage string `json:"usage,omitempty"`
}

type Entry struct {
	SkillKind       string          `json:"skill_kind,omitempty"`
	TargetDomains   []string        `json:"target_domains,omitempty"`
	InputSchema     json.RawMessage `json:"input_schema,omitempty"`
	FallbackOnDrift bool            `json:"fallback_on_drift,omitempty"`
	Name            string          `json:"name"`
	Description     string          `json:"description"`
	References      []Reference     `json:"references,omitempty"`
	Scripts         []Script        `json:"scripts,omitempty"`
	Tools           []string        `json:"tools,omitempty"`
	Sandbox         string          `json:"sandbox"`
}

type ScriptRequest struct {
	BrowserWorkflow bool     `json:"browser_workflow,omitempty"`
	TargetDomains   []string `json:"target_domains,omitempty"`
	workflow        *browserflow.Manifest
	Sandbox         string            `json:"sandbox"`
	Skill           string            `json:"skill"`
	Path            string            `json:"path"`
	Source          string            `json:"-"`
	BundleDigest    string            `json:"bundle_digest"`
	Env             map[string]string `json:"env,omitempty"`
	Args            []string          `json:"args"`
	Stdin           json.RawMessage   `json:"stdin,omitempty"`
}

// SandboxExecutor runs a declared script in the authenticated user's isolated computer.
type SandboxExecutor interface {
	RunSkillScript(context.Context, api.Scope, ScriptRequest) (json.RawMessage, error)
}

type skill struct {
	entry  Entry
	digest string
	guide  string
	files  map[string]string
}

// BundlePublisher receives immutable objects under their canonical content keys.
type BundlePublisher interface {
	Put(context.Context, string, string, []byte) error
}

type Registry struct {
	mu        sync.RWMutex
	refreshMu sync.Mutex
	skills    map[string]skill
	executor  SandboxExecutor
	store     BundlePublisher
	directory string
	// Nonempty only for an immutable projection of an agent blueprint.
	sandboxPolicy  string
	autoReferences map[string]bool
	builtins       map[string]skill
	readImport     func(context.Context, api.Scope, api.MountedSkill) (string, error)
}

// NewMemory snapshots and bundles the packages in a private development CAS.
func NewMemory(packages map[string]map[string]string, executor SandboxExecutor) (*Registry, error) {
	return NewMemoryWithStore(context.Background(), packages, executor, skillbundle.NewMemory())
}

func NewMemoryWithStore(ctx context.Context, packages map[string]map[string]string, executor SandboxExecutor, store BundlePublisher) (*Registry, error) {
	r := &Registry{executor: executor, store: store}
	if err := r.install(ctx, packages); err != nil {
		return nil, err
	}
	return r, nil
}

func (r *Registry) install(ctx context.Context, packages map[string]map[string]string) error {
	if r.store == nil {
		return fmt.Errorf("%w: missing skill bundle store", api.ErrInvalid)
	}
	next := make(map[string]skill, len(r.builtins)+len(packages))
	maps.Copy(next, r.builtins)
	for name, files := range packages {
		if err := ctx.Err(); err != nil {
			return err
		}
		// Only copy declared resources. Unrelated repository files and hidden
		// directories never enter tool discovery or the shared object store.
		declared := make(map[string]string)
		total := 0
		for p, body := range files {
			if !validPath(p) {
				return fmt.Errorf("%w: invalid resource path", api.ErrInvalid)
			}
			if bundledFile(p) {
				if !skillbundle.ValidPath(p) || len(body) > skillbundle.MaxFile || len(declared) >= skillbundle.MaxFiles || total > skillbundle.MaxExpanded-len(body) {
					return fmt.Errorf("%w: invalid skill resource or package size", api.ErrInvalid)
				}
				total += len(body)
				declared[p] = bundler.CanonicalFile(p, body)
			}
		}
		prior, ok := r.lookup(name)
		if ok && maps.Equal(prior.files, declared) {
			next[name] = prior
			continue
		}
		s, err := parse(name, declared)
		if err != nil {
			return fmt.Errorf("skill %q: %w", name, err)
		}
		bundle, err := bundler.Build(ctx, name, declared)
		if err != nil {
			return fmt.Errorf("bundle skill %q: %w", name, err)
		}
		s.digest = bundle.Digest
		if prior.digest != bundle.Digest {
			key, _ := skillbundle.ObjectKey(bundle.Digest)
			if err := r.store.Put(ctx, key, skillbundle.MediaType, bundle.Data); err != nil {
				return fmt.Errorf("publish skill %q: %w", name, err)
			}
		}
		next[name] = s
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	r.mu.Lock()
	r.skills = next
	r.mu.Unlock()
	return nil
}

func (r *Registry) lookup(name string) (skill, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	s, ok := r.skills[name]
	return s, ok
}

// lookupBundle resolves an earlier version from a trusted receipt after deployment or restart.
func (r *Registry) lookupBundle(ctx context.Context, digest, name string) (skill, error) {
	if !skillbundle.ValidDigest(digest) || !skillbundle.ValidName(name) {
		return skill{}, api.ErrInvalid
	}
	if s, ok := r.lookup(name); ok && s.digest == digest {
		return s, nil
	}
	if r.sandboxPolicy != "" {
		return skill{}, api.ErrUnauthorizedForAgent
	}
	var src io.ReadCloser
	var err error
	switch store := r.store.(type) {
	case interface {
		OpenBundle(context.Context, string) (io.ReadCloser, error)
	}:
		src, err = store.OpenBundle(ctx, digest)
	case interface {
		Get(context.Context, string, int64) ([]byte, error)
	}:
		key, _ := skillbundle.ObjectKey(digest)
		var data []byte
		data, err = store.Get(ctx, key, skillbundle.MaxCompressed)
		src = io.NopCloser(bytes.NewReader(data))
	default:
		return skill{}, fmt.Errorf("pinned bundle unavailable: %w", fs.ErrNotExist)
	}
	if err != nil {
		return skill{}, fmt.Errorf("read pinned bundle: %w", err)
	}
	defer src.Close()
	files := map[string]string{}
	boundName, err := skillbundle.ReadManifest(ctx, digest, src, func(p string, _ int64, reader io.Reader) error {
		data, err := io.ReadAll(reader)
		if err == nil {
			files[p] = string(data)
		}
		return err
	})
	if err != nil {
		return skill{}, err
	}
	if boundName != name {
		return skill{}, api.ErrForbidden
	}
	s, err := parse(name, files)
	if err != nil {
		return skill{}, err
	}
	s.digest = digest
	return s, nil
}

// confinedFS exposes the traversal-resistant os.Root to io/fs without relying on
// dirfd-relative paths that os.DirEntry.Info can misresolve on earlier Go 1.24 releases.
type confinedFS struct {
	root *os.Root
}

func (c confinedFS) Open(name string) (fs.File, error) {
	return c.root.Open(name)
}

func (c confinedFS) Stat(name string) (fs.FileInfo, error) {
	return c.root.Lstat(name)
}

// NewFS reads one skill per child directory. Each package is confined to its own root.
func NewFS(directory string, executor SandboxExecutor) (*Registry, error) {
	return NewFSWithStore(context.Background(), directory, executor, skillbundle.NewMemory())
}

func NewFSWithStore(ctx context.Context, directory string, executor SandboxExecutor, store BundlePublisher) (*Registry, error) {
	r := &Registry{directory: directory, executor: executor, store: store}
	if err := r.Refresh(ctx); err != nil {
		return nil, err
	}
	return r, nil
}

// NewWithPackages publishes built-ins alongside an optional deployment catalog.
// A local package with the same name retains its discovery entry. Its presence
// leaves the original built-in digest available to pinned agent blueprints.
func NewWithPackages(ctx context.Context, directory string, executor SandboxExecutor, store BundlePublisher, packages map[string]map[string]string) (*Registry, error) {
	r, err := NewMemoryWithStore(ctx, packages, executor, store)
	if err != nil || directory == "" {
		return r, err
	}
	r.builtins = r.skills
	r.directory = directory
	if err := r.Refresh(ctx); err != nil {
		return nil, err
	}
	return r, nil
}

// Watch republishes changed development packages and retains the previous complete catalog on failures.
func (r *Registry) Watch(ctx context.Context, interval time.Duration) {
	if interval <= 0 || r.directory == "" {
		return
	}
	tick := time.NewTicker(interval)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			if err := r.Refresh(ctx); err != nil && ctx.Err() == nil {
				slog.WarnContext(ctx, "skill refresh failed; retaining installed packages")
			}
		}
	}
}

func (r *Registry) Refresh(ctx context.Context) error {
	if r.sandboxPolicy != "" {
		return api.ErrUnauthorizedForAgent
	}
	r.refreshMu.Lock()
	defer r.refreshMu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	packages, err := scanPackages(ctx, r.directory)
	if err != nil {
		return err
	}
	return r.install(ctx, packages)
}

func scanPackages(ctx context.Context, directory string) (map[string]map[string]string, error) {
	root, err := os.OpenRoot(directory)
	if err != nil {
		return nil, fmt.Errorf("open skill directory: %w", err)
	}
	defer root.Close()
	entries, err := fs.ReadDir(confinedFS{root}, ".")
	if err != nil {
		return nil, fmt.Errorf("list skills: %w", err)
	}
	packages := map[string]map[string]string{}
	for _, entry := range entries {
		if !entry.IsDir() || strings.HasPrefix(entry.Name(), ".") {
			continue
		}
		name := entry.Name()
		if !skillbundle.ValidName(name) {
			return nil, fmt.Errorf("%w: invalid skill directory %q", api.ErrInvalid, name)
		}
		pkg, err := root.OpenRoot(name)
		if err != nil {
			return nil, fmt.Errorf("open skill %q: %w", name, err)
		}
		files, err := packageFiles(ctx, confinedFS{pkg})
		pkg.Close()
		if err != nil {
			return nil, fmt.Errorf("scan skill %q: %w", name, err)
		}
		packages[name] = files
	}
	return packages, nil
}

func packageFiles(ctx context.Context, filesystem fs.FS) (map[string]string, error) {
	files := map[string]string{}
	total := 0
	err := fs.WalkDir(filesystem, ".", func(p string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if p != "." && strings.HasPrefix(d.Name(), ".") {
			if d.IsDir() {
				return fs.SkipDir
			}
			return nil
		}
		resource := strings.HasPrefix(p, "references/") || strings.HasPrefix(p, "scripts/")
		if d.IsDir() {
			if p == "." || p == "references" || p == "scripts" || resource {
				return nil
			}
			return fs.SkipDir
		}
		if p == "scripts" || p == "references" {
			return fmt.Errorf("%w: invalid resource directory", api.ErrInvalid)
		}
		if p != "SKILL.md" && !resource {
			return nil
		}
		if !skillbundle.ValidPath(p) || len(files) >= skillbundle.MaxFiles {
			return fmt.Errorf("%w: skill resource limit or name", api.ErrInvalid)
		}
		if !d.Type().IsRegular() {
			return fmt.Errorf("%w: non-regular skill file %q", api.ErrInvalid, p)
		}
		file, err := filesystem.Open(p)
		if err != nil {
			return err
		}
		defer file.Close()
		before, err := fs.Stat(filesystem, p)
		if err != nil {
			return err
		}
		after, err := file.Stat()
		if err != nil {
			return err
		}
		if !after.Mode().IsRegular() || !os.SameFile(before, after) {
			return fmt.Errorf("%w: resource changed during scan", api.ErrInvalid)
		}
		content, err := io.ReadAll(io.LimitReader(file, maxDocument+1))
		total += len(content)
		if err != nil {
			return err
		}
		if len(content) > maxDocument || total > skillbundle.MaxExpanded {
			return fmt.Errorf("%w: oversized file %q", api.ErrInvalid, p)
		}
		files[p] = string(content)
		return nil
	})
	return files, err
}

func validPath(p string) bool {
	return fs.ValidPath(p) && p != "." && !strings.ContainsAny(p, "\\:\x00")
}

func bundledFile(p string) bool {
	if p != "SKILL.md" && !strings.HasPrefix(p, "scripts/") && !strings.HasPrefix(p, "references/") {
		return false
	}
	for c := range strings.SplitSeq(p, "/") {
		if strings.HasPrefix(c, ".") {
			return false
		}
	}
	return true
}

func parse(name string, files map[string]string) (skill, error) {
	if !skillbundle.ValidName(name) {
		return skill{}, fmt.Errorf("%w: skill name", api.ErrInvalid)
	}
	guide := strings.ReplaceAll(files["SKILL.md"], "\r\n", "\n")
	first, rest, ok := strings.Cut(guide, "\n")
	if !ok || first != "---" {
		return skill{}, fmt.Errorf("%w: SKILL.md needs YAML frontmatter", api.ErrInvalid)
	}
	metadata, body, ok := strings.Cut(rest, "\n---\n")
	if !ok || strings.TrimSpace(body) == "" {
		return skill{}, fmt.Errorf("%w: SKILL.md needs guidance", api.ErrInvalid)
	}
	var fields struct {
		Name, Description string
		SkillKind         string `yaml:"skill_kind"`
		Sandbox           string
		Tools             []string
	}
	if err := yaml.Unmarshal([]byte(metadata), &fields); err != nil {
		return skill{}, fmt.Errorf("decode skill metadata: %w", err)
	}
	if fields.Name != name || strings.TrimSpace(fields.Description) == "" {
		return skill{}, fmt.Errorf("%w: name or description", api.ErrInvalid)
	}
	lane := "headless"
	if fields.Sandbox == "personal_computer" {
		lane = fields.Sandbox
	}
	tools := slices.Clone(fields.Tools)
	slices.Sort(tools)
	s := skill{
		entry: Entry{Name: name, Description: fields.Description, Tools: slices.Compact(tools), Sandbox: lane},
		guide: body,
		files: files,
	}
	if fields.SkillKind != "" || files[browserflow.ManifestPath] != "" || files[browserflow.ScriptPath] != "" {
		m, err := browserflow.ParseManifest([]byte(files[browserflow.ManifestPath]))
		if err != nil || fields.SkillKind != browserflow.Kind || m.Name != name || lane != "personal_computer" || browserflow.VerifyFiles(m, files) != nil {
			return skill{}, fmt.Errorf("%w: invalid browser workflow bundle", api.ErrInvalid)
		}
		s.entry.SkillKind, s.entry.TargetDomains = m.SkillKind, m.TargetDomains
		s.entry.InputSchema, s.entry.FallbackOnDrift = m.InputSchema, m.FallbackOnDrift
	}
	for p, content := range files {
		if !validPath(p) || len(content) > maxDocument {
			return skill{}, fmt.Errorf("%w: invalid document %q", api.ErrInvalid, p)
		}
		switch {
		case s.entry.SkillKind == browserflow.Kind && p == browserflow.ManifestPath:
			// The private replay plan contains trace identifiers and selectors.
			continue
		case strings.HasPrefix(p, "references/"):
			title := path.Base(p)
			for line := range strings.SplitSeq(content, "\n") {
				if v, ok := strings.CutPrefix(strings.TrimSpace(line), "# "); ok && strings.TrimSpace(v) != "" {
					title = strings.TrimSpace(v)
					break
				}
			}
			s.entry.References = append(s.entry.References, Reference{Path: p, Title: title})
		case strings.HasPrefix(p, "scripts/"):
			s.entry.Scripts = append(s.entry.Scripts, Script{Name: path.Base(p), Path: p, Usage: usageOf(content)})
		default:
			continue
		}
	}
	slices.SortFunc(s.entry.References, func(a, b Reference) int {
		return strings.Compare(a.Path, b.Path)
	})
	slices.SortFunc(s.entry.Scripts, func(a, b Script) int {
		return strings.Compare(a.Path, b.Path)
	})
	return s, nil
}

func usageOf(source string) string {
	for line := range strings.SplitSeq(source, "\n") {
		line = strings.TrimSpace(line)
		// Only a documentation comment with an explicit Usage marker enters discovery.
		for _, prefix := range []string{"#", "//", "--", "*"} {
			comment, ok := strings.CutPrefix(line, prefix)
			if !ok {
				continue
			}
			key, value, ok := strings.Cut(strings.TrimSpace(comment), ":")
			if ok && strings.EqualFold(strings.TrimSpace(key), "usage") {
				return strings.TrimSpace(value)
			}
		}
	}
	return ""
}

func (r *Registry) Catalog(allowed []string) []Entry {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]Entry, 0, len(allowed))
	seen := map[string]bool{}
	for _, name := range allowed {
		s, ok := r.skills[name]
		if !ok || seen[name] {
			continue
		}
		seen[name] = true
		entry := s.entry
		entry.TargetDomains = slices.Clone(entry.TargetDomains)
		entry.InputSchema = slices.Clone(entry.InputSchema)
		entry.References = slices.Clone(entry.References)
		if r.sandboxPolicy != "" && !r.autoReferences[name] {
			entry.References = nil
		}
		entry.Scripts = slices.Clone(entry.Scripts)
		entry.Tools = slices.Clone(entry.Tools)
		out = append(out, entry)
	}
	slices.SortFunc(out, func(a, b Entry) int {
		return strings.Compare(a.Name, b.Name)
	})
	return out
}

// DeclaredTools returns catalog names, never additional grants.
func (r *Registry) DeclaredTools(name string) []string {
	s, _ := r.lookup(name)
	return slices.Clone(s.entry.Tools)
}

func (r *Registry) SandboxFor(name string) string {
	s, _ := r.lookup(name)
	return s.entry.Sandbox
}
