package guestd

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
)

const privateSessionIndex = "session-index-v1.json"
const maxSessionIndexBytes = 16 << 20

type sessionEntry struct {
	ID           string    `json:"session_id"`
	AgentID      string    `json:"agent_id,omitempty"`
	AgentVersion int       `json:"agent_version,omitempty"`
	Kind         string    `json:"session_kind"`
	Title        string    `json:"title"`
	UpdatedAt    time.Time `json:"updated_at"`
	Purged       bool      `json:"purged,omitempty"`
}

type sessionWorkspace struct {
	mu       sync.Mutex
	work     string
	state    string
	isolated bool
	// The daemon owns the parent and index; the guest owns each working directory.
	parent  *os.File
	agents  *os.File
	closed  bool
	entries map[string]sessionEntry
	active  map[string]int
}

func validSessionID(id string) bool { return wire.ValidSessionID(id) }

func validSessionMetadata(id, kind, title string) bool {
	return validSessionID(id) && (kind == "" || kind == "PRIMARY_DOT" || kind == "TASK_SUBSESSION") &&
		utf8.ValidString(title) && utf8.RuneCountInString(title) <= 255
}

func managedDir(parent *os.File, name string, uid, gid int, mode os.FileMode, isolated bool) (*os.File, error) {
	path := filepath.Join(pinnedDirPath(parent), name)
	if err := os.Mkdir(path, 0700); err != nil && !errors.Is(err, os.ErrExist) {
		return nil, err
	}
	dir, err := openWorkspaceDir(path)
	if err != nil {
		return nil, err
	}
	if err = protectWorkspaceDir(dir, uid, gid, mode, isolated); err != nil {
		dir.Close()
		return nil, err
	}
	return dir, nil
}

func newSessionWorkspace(work, state string, isolated bool) (*sessionWorkspace, error) {
	if err := secureGuestParents(work, isolated); err != nil {
		return nil, err
	}
	root, err := openWorkspaceDir(work)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	if err = protectWorkspaceDir(root, 0, 1000, os.ModeSticky|0770, isolated); err != nil {
		return nil, err
	}
	for _, name := range []string{"shared", "env", "browser-profile"} {
		dir, err := managedDir(root, name, 1000, 1000, 0700, isolated)
		if err != nil {
			return nil, err
		}
		dir.Close()
	}
	parent, err := managedDir(root, "sessions", 0, 0, 0755, isolated)
	if err != nil {
		return nil, err
	}
	s := &sessionWorkspace{work: work, state: state, isolated: isolated, parent: parent, entries: make(map[string]sessionEntry), active: make(map[string]int)}
	if err := s.restore(); err != nil {
		parent.Close()
		return nil, err
	}
	s.agents, err = managedDir(root, "agents", 0, 0, 0755, isolated)
	if err != nil {
		parent.Close()
		return nil, err
	}
	return s, nil
}

func (s *sessionWorkspace) restore() error {
	f, err := os.Open(filepath.Join(s.state, privateSessionIndex))
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if errors.Is(err, os.ErrNotExist) {
		// A new disk has no session directory entries. Never replace an index
		// or adopt an unrecorded session when restoring a damaged disk.
		if _, err := s.parent.Readdirnames(1); !errors.Is(err, io.EOF) {
			if err != nil {
				return err
			}
			return api.ErrInvalid
		}
		if _, err := writeSessionJSON(s.state, privateSessionIndex, []byte("{}"), 0600); err != nil {
			return err
		}
	} else {
		defer f.Close()
		b, err := io.ReadAll(io.LimitReader(f, maxSessionIndexBytes+1))
		if err != nil {
			return err
		}
		if len(b) > maxSessionIndexBytes || json.Unmarshal(b, &s.entries) != nil || s.entries == nil {
			return api.ErrInvalid
		}
		for key, entry := range s.entries {
			if !entry.Purged && (!api.ValidAgentID(entry.AgentID) || entry.AgentVersion < 1) {
				return api.ErrInvalid
			}
			if strings.ToLower(entry.ID) != key || !validSessionMetadata(entry.ID, entry.Kind, entry.Title) || entry.UpdatedAt.IsZero() {
				return api.ErrInvalid
			}
			if entry.Purged {
				if err := s.unlink(entry.ID); err != nil {
					return err
				}
			}
		}
	}
	return s.writePublic()
}

func (s *sessionWorkspace) close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
	return errors.Join(s.agents.Close(), s.parent.Close())
}

// Every replacement is staged on the destination filesystem. Sync the file
// before rename and the containing directory before reporting success.
func writeSessionJSON(dir, name string, data []byte, mode os.FileMode) (published bool, err error) {
	f, err := os.CreateTemp(dir, ".index-")
	if err != nil {
		return false, err
	}
	defer os.Remove(f.Name())
	if _, err = f.Write(data); err == nil {
		err = f.Chmod(mode)
	}
	if err == nil {
		err = f.Sync()
	}
	if err = errors.Join(err, f.Close()); err != nil {
		return false, err
	}
	if err = os.Rename(f.Name(), filepath.Join(dir, name)); err != nil {
		return false, err
	}
	return true, syncDirectory(dir)
}

func (s *sessionWorkspace) writePublic() error {
	entries := make([]sessionEntry, 0, len(s.entries))
	for _, entry := range s.entries {
		if !entry.Purged {
			entries = append(entries, entry)
		}
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].ID < entries[j].ID })
	b, err := json.Marshal(entries)
	if err != nil {
		return err
	}
	_, err = writeSessionJSON(pinnedDirPath(s.parent), "index.json", b, 0644)
	return err
}

func (s *sessionWorkspace) save(key string, entry sessionEntry) error {
	old, ok := s.entries[key]
	s.entries[key] = entry
	b, err := json.Marshal(s.entries)
	if len(b) > maxSessionIndexBytes {
		err = errQuota
	}
	published := false
	if err == nil {
		published, err = writeSessionJSON(s.state, privateSessionIndex, b, 0600)
	}
	// A failed directory sync can still leave the new record visible. Keep
	// its tombstone in memory and retry its durability barrier on the next purge.
	if err != nil && !published {
		if ok {
			s.entries[key] = old
		} else {
			delete(s.entries, key)
		}
	}
	return err
}

func (s *sessionWorkspace) acquireForAgent(id, kind, title, agent string, version int) (string, func(), error) {
	if !api.ValidAgentID(agent) || version < 1 || !validSessionMetadata(id, kind, title) {
		return "", nil, api.ErrInvalid
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return "", nil, os.ErrClosed
	}
	key := strings.ToLower(id)
	entry := s.entries[key]
	if entry.Purged || entry.ID != "" && (entry.ID != id || entry.AgentID != agent || entry.AgentVersion > version) || entry.Kind != "" && kind != "" && entry.Kind != kind {
		return "", nil, api.ErrConflict
	}
	agentDir, err := managedDir(s.agents, agent, 1000, 1000, 0700, s.isolated)
	if err != nil {
		return "", nil, err
	}
	if err := agentDir.Close(); err != nil {
		return "", nil, err
	}
	dir, err := managedDir(s.parent, id, 1000, 1000, 0700, s.isolated)
	if err != nil {
		return "", nil, err
	}
	dir.Close()
	entry.ID, entry.UpdatedAt = id, time.Now().UTC()
	entry.AgentID, entry.AgentVersion = agent, version
	if kind != "" {
		entry.Kind = kind
	}
	if title != "" {
		entry.Title = title
	}
	if err = s.save(key, entry); err != nil {
		return "", nil, err
	}
	if err = s.writePublic(); err != nil {
		return "", nil, err
	}
	s.active[id]++
	release := func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.active[id]--
		if s.active[id] == 0 {
			delete(s.active, id)
		}
	}
	return filepath.Join(s.work, "sessions", id), release, nil
}

func (s *sessionWorkspace) unlink(id string) error {
	parent := pinnedDirPath(s.parent)
	deleting := filepath.Join(parent, ".purge-"+id)
	// A pending directory can only belong to this tombstoned session.
	if err := os.RemoveAll(deleting); err != nil {
		return err
	}
	if err := os.Rename(filepath.Join(parent, id), deleting); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err := os.RemoveAll(deleting); err != nil {
		return err
	}
	return syncDirectory(parent)
}

func (s *sessionWorkspace) purge(id string) error {
	if !validSessionID(id) {
		return api.ErrInvalid
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return os.ErrClosed
	}
	key := strings.ToLower(id)
	entry := s.entries[key]
	if s.active[id] != 0 || entry.ID != "" && id != entry.ID {
		return api.ErrConflict
	}
	if entry.Kind == "PRIMARY_DOT" {
		return api.ErrForbidden
	}
	// Commit the tombstone first. A boot after any interruption finishes
	// removing the directory and recreates the discoverable index.
	if !entry.Purged {
		entry = sessionEntry{ID: id, UpdatedAt: time.Now().UTC(), Purged: true}
		if err := s.save(key, entry); err != nil {
			return err
		}
	} else if err := syncDirectory(s.state); err != nil {
		return err
	}
	if err := s.unlink(id); err != nil {
		return err
	}
	return s.writePublic()
}

func (s *Server) workspaceSession(w http.ResponseWriter, r *http.Request) {
	id := r.URL.Query().Get("id")
	defer s.beginActivity()()
	var err error
	if r.Method == http.MethodDelete {
		s.filesMu.Lock()
		err = s.sessions.purge(id)
		s.filesMu.Unlock()
		if err == nil {
			s.tabs.closeSession(r.Context(), s.cfg.BrowserURL, id)
			if s.traces != nil {
				err = s.traces.Purge(id)
			}
		}
	} else {
		var release func()
		q := r.URL.Query()
		version, _ := strconv.Atoi(q.Get("agent_version"))
		if !validSessionID(id) {
			writeError(w, api.ErrInvalid)
			return
		}
		_, release, err = s.sessions.acquireForAgent(id, q.Get("kind"), q.Get("title"), q.Get("agent_id"), version)
		if err == nil {
			release()
		}
	}
	if err != nil {
		writeError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (c *Client) EnsureSession(ctx context.Context, id, kind, title, agent string, version int) error {
	if !validSessionMetadata(id, kind, title) || !api.ValidAgentID(agent) || version < 1 {
		return api.ErrInvalid
	}
	query := url.Values{"id": {id}, "kind": {kind}, "title": {title}, "agent_id": {agent}, "agent_version": {strconv.Itoa(version)}}
	resp, err := c.do(ctx, http.MethodPut, "/v1/workspace/session?"+query.Encode(), nil)
	if err != nil {
		return err
	}
	return resp.Body.Close()
}

func (c *Client) PurgeSession(ctx context.Context, id string) error {
	if !validSessionID(id) {
		return api.ErrInvalid
	}
	resp, err := c.do(ctx, http.MethodDelete, "/v1/workspace/session?id="+url.QueryEscape(id), nil)
	if err != nil {
		return err
	}
	return resp.Body.Close()
}
