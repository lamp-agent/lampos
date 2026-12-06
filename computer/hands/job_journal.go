package hands

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"sync"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
)

// Only the scoped request fingerprint and its bounded outcome are durable.
// An unfinished receipt survives a crash without retaining an executable request.
type jobRecord struct {
	SubjectKey  string          `json:"subject_key"`
	OwnerKey    string          `json:"owner_key"`
	SessionID   string          `json:"session_id"`
	RequestHash string          `json:"request_hash"`
	Receipt     wire.JobReceipt `json:"receipt"`
}

type jobJournal struct {
	removing map[string]bool
	erasures map[string]string
	visiting map[string]int
	mu       sync.Mutex
	dir      string
	lock     *os.File
	memory   map[string]jobRecord
	active   map[string]jobRecord
}

func openJobJournal(dir, host string) (*jobJournal, error) {
	j := &jobJournal{removing: map[string]bool{}, erasures: map[string]string{}, visiting: map[string]int{}, active: make(map[string]jobRecord)}
	if dir == "" {
		j.memory = make(map[string]jobRecord)
		return j, nil
	}
	j.dir = filepath.Join(dir, digest(host))
	if err := os.MkdirAll(j.dir, 0700); err != nil {
		return nil, fmt.Errorf("prepare Hands job directory: %w", err)
	}
	f, err := lockJobJournal(filepath.Join(j.dir, ".lock"))
	if err != nil {
		return nil, fmt.Errorf("lock Hands job journal: %w", err)
	}
	j.lock = f
	return j, nil
}

func (j *jobJournal) close() {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.lock != nil {
		_ = j.lock.Close()
		j.lock = nil
	}
}

func (j *jobJournal) load(subject, id string) (jobRecord, bool, error) {
	if j.memory != nil {
		r, ok := j.memory[id]
		return r, ok, nil
	}
	f, err := os.Open(filepath.Join(j.dir, subject, id+".json"))
	if errors.Is(err, os.ErrNotExist) {
		return jobRecord{}, false, nil
	}
	if err != nil {
		return jobRecord{}, false, err
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, wire.MaxReplyBytes+1))
	if err != nil {
		return jobRecord{}, false, err
	}
	var r jobRecord
	if len(data) > wire.MaxReplyBytes || json.Unmarshal(data, &r) != nil || r.Receipt.ID != id ||
		r.SubjectKey != subject || r.RequestHash == "" || r.OwnerKey == "" || r.SessionID == "" {
		return jobRecord{}, false, ErrUnavailable
	}
	switch r.Receipt.Status {
	case wire.JobRunning, wire.JobSucceeded, wire.JobFailed, wire.JobInterrupted, wire.JobCanceled:
		return r, true, nil
	default:
		return jobRecord{}, false, ErrUnavailable
	}
}

func (j *jobJournal) save(r jobRecord) error {
	if j.memory != nil {
		j.memory[r.Receipt.ID] = r
		return nil
	}
	if !validMaintenanceDigest(r.SubjectKey) {
		return api.ErrInvalid
	}
	folder := filepath.Join(j.dir, r.SubjectKey)
	if err := os.Mkdir(folder, 0700); err == nil {
		// Persist the new owner directory before publishing a dispatch intent.
		if err := syncJournalDir(j.dir); err != nil {
			return err
		}
	} else if !errors.Is(err, os.ErrExist) {
		return err
	}
	f, err := os.CreateTemp(folder, ".receipt-")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if err = json.NewEncoder(f).Encode(r); err == nil {
		err = f.Sync()
	}
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	if err := os.Rename(f.Name(), filepath.Join(folder, r.Receipt.ID+".json")); err != nil {
		return err
	}
	return syncJournalDir(folder)
}

func syncJournalDir(folder string) error {
	if runtime.GOOS == "windows" {
		return nil
	}
	dir, err := os.Open(folder)
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}

// The journal has one exclusive controller. A RUNNING receipt absent from its
// active set belongs to a previous process and must never execute again.
func (j *jobJournal) lookup(subject, id, ownerKey, sessionID string) (jobRecord, bool, error) {
	r, active := j.active[id]
	if !active {
		var ok bool
		var err error
		r, ok, err = j.load(subject, id)
		if err != nil || !ok {
			return jobRecord{}, false, err
		}
	}
	if r.SubjectKey != subject || r.OwnerKey != ownerKey || r.SessionID != sessionID {
		return jobRecord{}, false, api.ErrForbidden
	}
	if _, _, err := api.NormalizeAgentRef(r.Receipt.AgentID, r.Receipt.AgentVersion); err != nil {
		return jobRecord{}, false, api.ErrForbidden
	}
	if v := r.Receipt; v.Action == "script" {
		ref := wire.RunRequest{Skill: v.Skill, Path: v.Path, BundleDigest: v.BundleDigest, Lane: v.Lane}
		if ref.ValidateBundle() != nil || v.SourceHash != wire.BundleScriptFingerprint(v.BundleDigest, v.Path) {
			return jobRecord{}, false, api.ErrConflict
		}
	}
	if !active && r.Receipt.Status == wire.JobRunning {
		r.Receipt.Status = wire.JobInterrupted
	} else if !active || r.Receipt.Status == wire.JobRunning {
		return r, true, nil
	}
	if err := j.save(r); err != nil {
		return jobRecord{}, false, err
	}
	delete(j.active, id)
	return r, true, nil
}
