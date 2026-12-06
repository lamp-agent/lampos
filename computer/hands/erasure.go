package hands

import (
	"context"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"strings"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/pkg/identity"
)

// Erasure is never authorized by a runtime passport, a user reset grant or a
// development bearer. The scheduler is the only caller of this private RPC.
func (s *Service) eraseHandler(authority *identity.Authority) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		bearer, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		if _, err := authority.VerifyWorkload(bearer, identity.Scheduler); !ok || err != nil {
			respond(w, nil, api.ErrForbidden)
			return
		}
		owner, ok := requestOwner(r)
		if !ok {
			respond(w, nil, api.ErrInvalid)
			return
		}
		var q wire.ResetComputerRequest
		if !decodeLimit(w, r, &q, 1024) {
			return
		}
		respond(w, q, s.eraseOwner(r.Context(), owner, q.OperationID))
	}
}

// The per-owner barrier outlives an RPC, process restart and the SQL purge.
// Its filename and contents are one-way digests, with no identity or job output.
func (j *jobJournal) barrier(subject string) (string, error) {
	if j.memory != nil {
		return j.erasures[subject], nil
	}
	b, err := os.ReadFile(filepath.Join(j.dir, ".erased-"+subject))
	if errors.Is(err, os.ErrNotExist) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	if len(b) != 65 || b[0] != '!' && b[0] != '+' || !validMaintenanceDigest(string(b[1:])) {
		return "", ErrUnavailable
	}
	return string(b), nil
}

func (j *jobJournal) fence(subject, value string) error {
	if j.memory != nil {
		j.erasures[subject] = value
		return nil
	}
	f, err := os.CreateTemp(j.dir, ".erasure-")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if _, err = f.WriteString(value); err == nil {
		err = f.Sync()
	}
	if err = errors.Join(err, f.Close()); err != nil {
		return err
	}
	if err = os.Rename(f.Name(), filepath.Join(j.dir, ".erased-"+subject)); err != nil {
		return err
	}
	return syncJournalDir(j.dir)
}

func (j *jobJournal) permitLocked(subject string) error {
	marker, err := j.barrier(subject)
	if err != nil {
		return err
	}
	if marker != "" {
		return api.ErrForbidden
	}
	return nil
}

// Count requests before checking the live lease. A request admitted just before
// the deletion fence must drain before any removal can be acknowledged.
func (j *jobJournal) enter(subject string) (func(), error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if err := j.permitLocked(subject); err != nil {
		return nil, err
	}
	j.visiting[subject]++
	return func() {
		j.mu.Lock()
		defer j.mu.Unlock()
		j.visiting[subject]--
		if j.visiting[subject] == 0 {
			delete(j.visiting, subject)
		}
	}, nil
}

func (s *Service) eraseOwner(ctx context.Context, owner api.Scope, operation string) error {
	if !wire.ValidMaintenanceID(operation) {
		return api.ErrInvalid
	}
	ref, err := s.ref(ctx, owner)
	if err != nil {
		return err
	}
	subject := ref.OwnerKey
	key := digest("owner-erasure", subject, operation)
	j := s.jobs
	j.mu.Lock()
	marker, err := j.barrier(subject)
	if err == nil && marker == "" {
		err = j.fence(subject, "!"+key)
	}
	if err == nil && marker != "" && marker[1:] != key {
		err = api.ErrConflict
	}
	if err != nil || marker == "+"+key {
		j.mu.Unlock()
		return err
	}
	if j.removing[subject] {
		j.mu.Unlock()
		return api.ErrConflict
	}
	j.removing[subject] = true
	defer func() { j.mu.Lock(); delete(j.removing, subject); j.mu.Unlock() }()
	busy := j.visiting[subject] != 0
	for _, r := range j.active {
		if r.SubjectKey == subject && r.Receipt.Status == wire.JobRunning {
			busy = true
		}
	}
	j.mu.Unlock()
	// Disconnect streaming clients so a held viewer cannot stall a retry forever.
	s.mu.Lock()
	s.revokeLocked(ref.ID)
	if d := s.desks[ref.ID]; d != nil {
		d.runLeases = nil
	}
	s.mu.Unlock()
	if busy {
		return api.ErrConflict
	}
	// The generation-fenced reset destroys HOT/WARM instances, releases their
	// resource charges, and retires the archive epoch. Offline nodes fail closed.
	if s.cfg.Cluster != nil {
		pool, ok := s.cfg.Cluster.(interface {
			RetireOwnerWorkers(context.Context, api.Scope) error
		})
		if !ok {
			return ErrUnavailable
		}
		if err = pool.RetireOwnerWorkers(ctx, owner); err != nil {
			return err
		}
	}
	if err = s.ResetComputer(ctx, owner, key); err != nil {
		return err
	}
	j.mu.Lock()
	for id, r := range j.active {
		if r.SubjectKey == subject {
			delete(j.active, id)
		}
	}
	if j.memory != nil {
		for id, r := range j.memory {
			if r.SubjectKey == subject {
				delete(j.memory, id)
			}
		}
	}
	j.mu.Unlock()
	if j.memory == nil {
		// Only host-generated receipt files live here. The directory name is the
		// fixed-length owner digest, never an external filesystem path.
		if !validMaintenanceDigest(subject) {
			return api.ErrInvalid
		}
		if err = os.RemoveAll(filepath.Join(j.dir, subject)); err != nil {
			return err
		}
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.fence(subject, "+"+key)
}
