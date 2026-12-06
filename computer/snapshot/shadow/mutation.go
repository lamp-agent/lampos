package shadow

import (
	"context"
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path"
	"strconv"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/edge"
)

// A mutation has two single-file manifests. Keeping both outside the mount
// makes create, replace and delete recoverable without rewinding other files.
type mutationReceipt struct {
	Owner       api.Scope
	Device      string
	Mount       string
	Session     string
	Run         string
	Call        string
	Path        string
	RequestHash string
	Before      string
	After       string
	Applied     bool
	Restoring   bool
	Restored    bool
}

func hashFields(fields ...string) string {
	encoded, _ := json.Marshal(fields)
	return sum(encoded)
}

func (r mutationReceipt) id() string {
	return hashFields("lamp:edge:mutation:v1", r.Owner.TenantID, r.Owner.UserID, r.Device, r.Mount, r.Session, r.Run, r.Call)
}

func (r mutationReceipt) checkpoint() edge.SnapshotCheckpoint {
	return edge.SnapshotCheckpoint{
		ID: r.id(), SessionID: r.Session, RunID: r.Run, Kind: "PRE_MUTATION",
		TargetKind: "CLIENT_EDGE", TargetID: r.Mount, ManifestDigest: r.Before,
	}
}

func (s *Store) mutationReceipt(ctx context.Context, id string) (mutationReceipt, error) {
	var r mutationReceipt
	if !validDigest(id) {
		return r, api.ErrInvalid
	}
	b, err := s.get(ctx, "operations", "mutation-"+id+".json", 16<<10)
	if err != nil {
		return r, err
	}
	if json.Unmarshal(b, &r) != nil || r.id() != id || !edge.ValidMutationPath(r.Path) ||
		!validDigest(r.RequestHash) || !validDigest(r.Before) || !validDigest(r.After) {
		return r, ErrIntegrity
	}
	return r, nil
}

func (s *Store) saveMutation(r mutationReceipt) error {
	b, err := json.Marshal(r)
	if err != nil {
		return err
	}
	return s.put("operations", "mutation-"+r.id()+".json", b)
}

// mutationParent walks from verified directory descriptors. Check the same
// ignore rules and protected paths that govern ordinary shadow checkpoints.
func (s *Store) mutationParent(ctx context.Context, work *os.Root, name string, restoring bool) (*os.Root, error) {
	if !edge.ValidMutationPath(name) || !portable(name) {
		return nil, api.ErrForbidden
	}
	dir, err := openDir(work, ".")
	if err != nil {
		return nil, err
	}
	var t tree
	var rules []rule
	var base string
	for remaining := name; ; {
		component, rest, isDir := strings.Cut(remaining, "/")
		// A change to .gitignore can exclude its own path or introduce an
		// invalid pattern. Its exact receipt still permits owner recovery.
		if !restoring || isDir || !strings.EqualFold(component, ".gitignore") {
			rules, err = t.readRules(ctx, s, dir, base, rules)
		}
		base = path.Join(base, component)
		if err != nil || ignored(rules, base, isDir) {
			dir.Close()
			if err != nil {
				return nil, err
			}
			return nil, api.ErrForbidden
		}
		if !isDir {
			return dir, nil
		}
		child, err := openDir(dir, component)
		dir.Close()
		if err != nil {
			return nil, err
		}
		dir, remaining = child, rest
	}
}

func (s *Store) liveFile(ctx context.Context, dir *os.Root, name string, save bool) (*Entry, error) {
	f, st, err := regular(dir, path.Base(name))
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer f.Close()
	if s.isPrivate(st) || st.Mode()&(fs.ModeSetuid|fs.ModeSetgid|fs.ModeSticky) != 0 {
		return nil, api.ErrForbidden
	}
	if st.Size() > MaxFileBytes {
		return nil, ErrLimit
	}
	data, err := contents(ctx, f, st.Size())
	if err != nil {
		return nil, err
	}
	after, err := f.Stat()
	if err != nil || after.ModTime() != st.ModTime() || after.Mode() != st.Mode() || !singleLink(f, after) {
		return nil, api.ErrConflict
	}
	ent := &Entry{name, uint32(st.Mode().Perm()), st.Size(), st.ModTime().UnixNano(), sum(data)}
	if save {
		err = s.saveBlob(ctx, ent.Digest, data)
	}
	return ent, err
}

func (s *Store) singleManifest(ctx context.Context, ent *Entry) (string, error) {
	m := manifest{Version: 1}
	if ent != nil {
		m.Files = []Entry{*ent}
	}
	return s.saveManifest(ctx, m)
}

func (s *Store) loadSingle(ctx context.Context, name, digest string) (*Entry, error) {
	m, err := s.load(ctx, digest)
	if err != nil || len(m.Files) == 0 {
		return nil, err
	}
	if len(m.Files) != 1 || m.Files[0].Path != name {
		return nil, ErrIntegrity
	}
	return &m.Files[0], nil
}

func sameEntry(a, b *Entry) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}

func (s *Store) transitionFile(ctx context.Context, dir *os.Root, name string, from, to *Entry) error {
	check := func() error {
		live, err := s.liveFile(ctx, dir, name, false)
		if err != nil {
			return err
		}
		if !sameEntry(live, from) {
			return api.ErrConflict
		}
		return ctx.Err()
	}
	if to == nil {
		if err := check(); err != nil {
			return err
		}
		return removeIn(dir, path.Base(name), false)
	}
	raw, err := s.blob(ctx, to.Digest)
	if err != nil {
		return err
	}
	mt := time.Unix(0, to.MTimeNS)
	return publish(dir, path.Base(name), raw, fs.FileMode(to.Mode), &mt, nil, check)
}

// ApplyEdgeMutation requires an authenticated request and an explicitly
// writable mount. The private CAS lock spans preimage capture, journal fsync,
// atomic publication and completion. A prepared but uncertain replay may
// acknowledge an already-published result, but cannot repeat the edit.
func (s *Store) ApplyEdgeMutation(ctx context.Context, work *os.Root, q edge.Request) (edge.SnapshotCheckpoint, error) {
	var empty edge.SnapshotCheckpoint
	if err := q.Validate(); err != nil {
		return empty, err
	}
	if q.Operation != edge.Write && q.Operation != edge.Delete {
		return empty, api.ErrForbidden
	}
	if err := s.CheckMutationRoot(work); err != nil {
		return empty, err
	}
	lock, err := s.lock(ctx)
	if err != nil {
		return empty, err
	}
	defer lock.Close()
	r := mutationReceipt{
		Owner: q.Owner, Device: q.DeviceID, Mount: q.MountID, Session: q.SessionID, Run: q.RunID, Call: q.ToolCallID,
		Path: q.Path, RequestHash: hashFields(q.Operation, q.AgentID, strconv.Itoa(q.AgentVersion), q.Path, sum(q.Content)),
	}
	stored, err := s.mutationReceipt(ctx, r.id())
	retry := err == nil
	if retry {
		if stored.RequestHash != r.RequestHash {
			return empty, api.ErrConflict
		}
		if stored.Applied {
			return stored.checkpoint(), nil
		}
		r = stored
	} else if !errors.Is(err, fs.ErrNotExist) {
		return empty, err
	}
	dir, err := s.mutationParent(ctx, work, q.Path, false)
	if err != nil {
		return empty, err
	}
	defer dir.Close()
	before, err := s.liveFile(ctx, dir, q.Path, !retry)
	if err != nil {
		return empty, err
	}
	if retry {
		after, err := s.loadSingle(ctx, r.Path, r.After)
		if err != nil {
			return empty, err
		}
		if !sameEntry(before, after) {
			return empty, api.ErrConflict
		}
	} else {
		if q.Operation == edge.Delete && before == nil {
			return empty, fs.ErrNotExist
		}
		r.Before, err = s.singleManifest(ctx, before)
		if err != nil {
			return empty, err
		}
		var after *Entry
		if q.Operation == edge.Write {
			// Whole seconds are representable across supported filesystems.
			after = &Entry{q.Path, newFileMode, int64(len(q.Content)), time.Now().Truncate(2 * time.Second).UnixNano(), sum(q.Content)}
			if before != nil {
				after.Mode = before.Mode
			}
			if err = s.saveBlob(ctx, after.Digest, q.Content); err != nil {
				return empty, err
			}
		}
		r.After, err = s.singleManifest(ctx, after)
		if err != nil {
			return empty, err
		}
		if err = s.saveMutation(r); err != nil {
			return empty, err
		}
		if err = s.transitionFile(ctx, dir, q.Path, before, after); err != nil {
			return empty, err
		}
	}
	r.Applied = true
	if err := s.saveMutation(r); err != nil {
		return empty, err
	}
	return r.checkpoint(), nil
}

type MutationPlan struct {
	Path, TargetDigest, SafetyDigest, CommandHash string
	Applied                                       bool
}

// RestoreEdgeMutation is invoked by the paired owner on the device. Both
// manifests and the original scope are bound into the reviewed command.
func (s *Store) RestoreEdgeMutation(ctx context.Context, work *os.Root, owner api.Scope, device, mount, session, id, approved string) (MutationPlan, error) {
	var plan MutationPlan
	if err := s.CheckMutationRoot(work); err != nil {
		return plan, err
	}
	lock, err := s.lock(ctx)
	if err != nil {
		return plan, err
	}
	defer lock.Close()
	r, err := s.mutationReceipt(ctx, id)
	if err != nil {
		return plan, err
	}
	if r.Owner != owner || r.Device != device || r.Mount != mount || r.Session != session {
		return plan, api.ErrForbidden
	}
	plan = MutationPlan{Path: r.Path, TargetDigest: r.Before, SafetyDigest: r.After, Applied: r.Restored,
		CommandHash: hashFields("lamp:edge:restore-mutation:v1", id, r.Path, r.Before, r.After, r.RequestHash)}
	if approved != "" && approved != plan.CommandHash {
		return MutationPlan{}, api.ErrForbidden
	}
	if r.Restored {
		return plan, nil
	}
	dir, err := s.mutationParent(ctx, work, r.Path, true)
	if err != nil {
		return plan, err
	}
	defer dir.Close()
	before, err := s.loadSingle(ctx, r.Path, r.Before)
	if err != nil {
		return plan, err
	}
	after, err := s.loadSingle(ctx, r.Path, r.After)
	if err != nil {
		return plan, err
	}
	live, err := s.liveFile(ctx, dir, r.Path, false)
	if err != nil {
		return plan, err
	}
	recovering := r.Restoring && sameEntry(live, before)
	if !recovering && !sameEntry(live, after) {
		return plan, api.ErrConflict
	}
	if approved == "" {
		return plan, nil
	}
	if !recovering {
		r.Restoring, r.Applied = true, true
		if err := s.saveMutation(r); err != nil {
			return plan, err
		}
		if err := s.transitionFile(ctx, dir, r.Path, after, before); err != nil {
			return plan, err
		}
	}
	r.Restored = true
	if err := s.saveMutation(r); err != nil {
		return plan, err
	}
	plan.Applied = true
	return plan, nil
}
