// Package recorder keeps guest-owned, session-bound semantic browser receipts.
// Raw browser events and user input are never part of the journal format.
package recorder

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"sync"

	"github.com/lamp-agent/lampos/api"
	flow "github.com/lamp-agent/lampos/api/browserflow"
	"github.com/lamp-agent/lampos/api/hands"
)

const (
	MaxRunBytes   = 1 << 20
	maxSteps      = 256
	maxRuns       = 4096
	maxTotalBytes = 32 << 20
)

var operation = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_.:-]{0,191}$`)
var ErrFull = errors.New("browser trace quota reached")

type Scope struct {
	SessionID    string `json:"session_id"`
	AgentID      string `json:"agent_id"`
	RunID        string `json:"run_id"`
	AgentVersion int    `json:"agent_version"`
}

func (s Scope) Valid() bool {
	return hands.ValidSessionID(s.SessionID) && hands.ValidSessionID(s.RunID) && api.ValidAgentID(s.AgentID) && s.AgentVersion > 0
}

func (s Scope) TraceID(op string) string {
	if !s.Valid() || !operation.MatchString(op) {
		return ""
	}
	return flow.TraceID(s.RunID, s.SessionID, s.AgentID, s.AgentVersion, op)
}

// The guest creates this directory before starting any unprivileged jobs.
// It is not exposed through guestd's general file service.
type Journal struct {
	mu        sync.Mutex
	dir       string
	used, max int64
	sessions  map[string]string // filename -> owning session for selective purge
}

func Open(dir string, quota int64) (*Journal, error) {
	j := &Journal{dir: dir, max: min(quota, maxTotalBytes), sessions: make(map[string]string)}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	for _, e := range entries {
		info, err := e.Info()
		if err != nil {
			return nil, err
		}
		if !privateFile(info) {
			return nil, api.ErrForbidden
		}
		if strings.HasPrefix(e.Name(), ".pending-") {
			if err := os.Remove(filepath.Join(dir, e.Name())); err != nil {
				return nil, err
			}
			continue
		}
		if !strings.HasSuffix(e.Name(), ".jsonl") || !hands.ValidSessionID(strings.TrimSuffix(e.Name(), ".jsonl")) {
			return nil, api.ErrInvalid
		}
		if info.Size() > MaxRunBytes || len(j.sessions) >= maxRuns {
			return nil, api.ErrConflict
		}
		f, err := os.Open(filepath.Join(dir, e.Name()))
		if err != nil {
			return nil, err
		}
		var row flow.BrowserActionTrace
		err = json.NewDecoder(io.LimitReader(f, MaxRunBytes)).Decode(&row)
		_ = f.Close()
		if err != nil || row.Validate() != nil || row.RunID+".jsonl" != e.Name() || !hands.ValidSessionID(row.SessionID) {
			return nil, api.ErrConflict
		}
		j.used += info.Size()
		j.sessions[e.Name()] = row.SessionID
	}
	return j, nil
}

func (j *Journal) read(ctx context.Context, s Scope) ([]flow.BrowserActionTrace, []byte, error) {
	if !s.Valid() {
		return nil, nil, api.ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	path := filepath.Join(j.dir, s.RunID+".jsonl")
	stat, err := os.Lstat(path)
	if err != nil {
		return nil, nil, err
	}
	if !privateFile(stat) || stat.Size() > MaxRunBytes {
		return nil, nil, api.ErrForbidden
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, nil, err
	}
	defer f.Close()
	b, err := io.ReadAll(io.LimitReader(f, MaxRunBytes+1))
	if err != nil {
		return nil, nil, err
	}
	if len(b) == 0 || len(b) > MaxRunBytes || b[len(b)-1] != '\n' {
		return nil, nil, api.ErrConflict
	}
	rows := make([]flow.BrowserActionTrace, 0, 8)
	seen := make(map[string]bool)
	for line := range bytes.SplitSeq(b[:len(b)-1], []byte{'\n'}) {
		var row flow.BrowserActionTrace
		if len(rows) >= maxSteps || json.Unmarshal(line, &row) != nil || row.Step != len(rows)+1 || seen[row.OperationID] || row.Validate() != nil {
			return nil, nil, api.ErrConflict
		}
		if row.SessionID != s.SessionID || row.RunID != s.RunID || row.TraceID != s.TraceID(row.OperationID) {
			return nil, nil, api.ErrForbidden
		}
		seen[row.OperationID] = true
		rows = append(rows, row)
	}
	return rows, b, nil
}

func (j *Journal) Read(ctx context.Context, s Scope) ([]flow.BrowserActionTrace, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	rows, _, err := j.read(ctx, s)
	return rows, err
}

// CheckOperation runs under the session's tab lock. The Hands job receipt
// handles application retries. Never repeat a committed action at the guest,
// where its transient output (e.g. extracted text) is deliberately not saved.
func (j *Journal) CheckOperation(ctx context.Context, s Scope, op string) error {
	if s.TraceID(op) == "" {
		return api.ErrInvalid
	}
	rows, err := j.Read(ctx, s)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	for _, row := range rows {
		if row.OperationID == op {
			return api.ErrConflict
		}
	}
	return nil
}

// Append atomically replaces the bounded JSONL file. A crash never leaves a
// torn final record. Refuse to splice together runs, agent revisions or owners.
func (j *Journal) Append(ctx context.Context, s Scope, t *flow.BrowserActionTrace) error {
	if t == nil || t.RunID != s.RunID || t.SessionID != s.SessionID || t.TraceID == "" || t.TraceID != s.TraceID(t.OperationID) {
		return api.ErrInvalid
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	rows, b, err := j.read(ctx, s)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	RedactInputEchoes(t, rows)
	for _, old := range rows {
		if old.OperationID == t.OperationID {
			if old.Action != t.Action || old.TargetDomain != t.TargetDomain || old.ValueHash != t.ValueHash || old.URL != t.URL || old.Key != t.Key || old.Selector != t.Selector {
				return api.ErrConflict
			}
			*t = old
			return nil
		}
	}
	t.Step = len(rows) + 1
	if t.Step > maxSteps {
		return ErrFull
	}
	if t.Validate() != nil {
		return api.ErrInvalid
	}
	line, err := json.Marshal(t)
	if err != nil {
		return err
	}
	line = append(line, '\n')
	if len(b)+len(line) > MaxRunBytes || j.used+int64(len(line)) > j.max || len(rows) == 0 && len(j.sessions) >= maxRuns {
		return ErrFull
	}
	tmp, err := os.CreateTemp(j.dir, ".pending-")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	_, err = tmp.Write(append(b, line...))
	if err == nil {
		err = tmp.Sync()
	}
	if err = errors.Join(err, tmp.Close()); err != nil {
		return err
	}
	if err = ctx.Err(); err != nil {
		return err
	}
	if err = os.Rename(tmp.Name(), filepath.Join(j.dir, s.RunID+".jsonl")); err != nil {
		return err
	}
	j.sessions[s.RunID+".jsonl"] = s.SessionID
	j.used += int64(len(line))
	return j.sync()
}

// Purge runs after the workspace tombstone commits. Repeating it at startup
// completes a deletion that was interrupted between the two durable writes.
func (j *Journal) Purge(session string) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	changed := false
	for file, owner := range j.sessions {
		if owner != session {
			continue
		}
		path := filepath.Join(j.dir, file)
		info, err := os.Lstat(path)
		if err != nil {
			return err
		}
		if !privateFile(info) {
			return api.ErrForbidden
		}
		if err = os.Remove(path); err != nil {
			return err
		}
		j.used -= info.Size()
		delete(j.sessions, file)
		changed = true
	}
	if !changed {
		return nil
	}
	return j.sync()
}

func (j *Journal) sync() error {
	if runtime.GOOS == "windows" {
		return nil
	}
	dir, err := os.Open(j.dir)
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}
