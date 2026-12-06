// Package guestd implements the instance-private RPC service inside a sandbox.
package guestd

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/computer/guestd/recorder"
	"github.com/lamp-agent/lampos/pkg/lifecycle"
	"github.com/lamp-agent/lampos/pkg/telemetry"
)

type Config struct {
	// QuiesceGuestUsers is enabled by the dedicated Linux guest init process.
	QuiesceGuestUsers bool
	// DiskID is stable for this owner and logical workspace across relocation.
	// InstanceID authenticates the specific placement generation.
	DiskID                                             string
	InstanceID, Token, Workspace, StateDir, BrowserURL string
	WorkspaceQuotaBytes                                int64
	// SkillDir is the daemon-owned ephemeral store, outside the portable disk.
	SkillDir string
	// Only the in-guest process enables native command execution. Host-side
	// fixtures use the file APIs without exposing the development machine.
	EnableExec    bool
	EnableDesktop bool
	// Only local integration fixtures may replay against an HTTP loopback server.
	AllowLoopbackWorkflow bool
}

type Activity struct {
	LastActivity time.Time `json:"last_activity"`
	Active       int       `json:"active"`
	MemoryBytes  int64     `json:"memory_bytes"`
	CPUUsec      int64     `json:"cpu_usec"`
}

type Server struct {
	cfg         Config
	tokenHash   [32]byte
	root        *os.Root
	jobs        *jobStore
	sessions    *sessionWorkspace
	bundles     *bundleStore
	framebuffer func(context.Context, string, string) (net.Conn, error)
	desktopGate chan struct{}
	desktopRun  func(context.Context, string, []byte, int) ([]byte, error)
	tabs        browserTabs
	traces      *recorder.Journal
	http        *http.Server
	filesMu     sync.Mutex
	mu          sync.Mutex
	lifecycleMu sync.Mutex
	frozen      bool
	admitted    int
	last        time.Time
	active      int
	closeOnce   sync.Once
	closeErr    error
}

var validID = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.:-]{0,191}$`)

func validSecret(s string) bool {
	if len(s) < 32 || len(s) > 1024 {
		return false
	}
	for _, c := range s {
		if c < 33 || c > 126 {
			return false
		}
	}
	return true
}

// Windows may return a long directory name for a short (8.3) spelling and
// macOS publishes its temporary directory below the system /var alias.
// Accept those host spellings without accepting user-created link components.
func canonicalGuestDir(dir string) (string, error) {
	dir = filepath.Clean(dir)
	real, err := filepath.EvalSymlinks(dir)
	if err != nil || real == dir {
		return real, err
	}
	for p := dir; ; p = filepath.Dir(p) {
		info, err := os.Lstat(p)
		if err != nil {
			return "", err
		}
		if !info.IsDir() || info.Mode()&(os.ModeSymlink|os.ModeIrregular) != 0 {
			if runtime.GOOS != "darwin" || p != "/var" && p != "/tmp" && p != "/etc" {
				return "", api.ErrInvalid
			}
			target, err := os.Readlink(p)
			if err != nil || strings.TrimPrefix(target, "/") != "private"+p {
				return "", api.ErrInvalid
			}
		}
		if p == filepath.Dir(p) {
			return real, nil
		}
	}
}

func New(ctx context.Context, c Config) (*Server, error) {
	if c.DiskID == "" {
		c.DiskID = c.InstanceID
	}
	if !validID.MatchString(c.DiskID) {
		return nil, api.ErrInvalid
	}
	if !validID.MatchString(c.InstanceID) || !validSecret(c.Token) || !filepath.IsAbs(c.Workspace) || !filepath.IsAbs(c.StateDir) || c.WorkspaceQuotaBytes < 0 {
		return nil, api.ErrInvalid
	}
	if c.WorkspaceQuotaBytes == 0 {
		c.WorkspaceQuotaBytes = 1 << 30
	}
	for _, p := range []string{c.StateDir, c.Workspace} {
		if err := os.MkdirAll(p, 0700); err != nil {
			return nil, err
		}
	}
	work, err := canonicalGuestDir(c.Workspace)
	if err != nil {
		return nil, err
	}
	state, err := canonicalGuestDir(c.StateDir)
	if err != nil {
		return nil, err
	}
	contains := func(parent, child string) bool {
		rel, e := filepath.Rel(parent, child)
		return e == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(os.PathSeparator))
	}
	if contains(work, state) || contains(state, work) {
		return nil, api.ErrInvalid
	}
	c.Workspace, c.StateDir = work, state
	if c.SkillDir != "" {
		if !filepath.IsAbs(c.SkillDir) || filepath.Clean(c.SkillDir) != c.SkillDir || filepath.Dir(c.SkillDir) == c.SkillDir {
			return nil, api.ErrInvalid
		}
		resolved, err := canonicalGuestDir(c.SkillDir)
		if errors.Is(err, os.ErrNotExist) {
			parent, parentErr := canonicalGuestDir(filepath.Dir(c.SkillDir))
			resolved, err = filepath.Join(parent, filepath.Base(c.SkillDir)), parentErr
		}
		if err != nil {
			return nil, err
		}
		c.SkillDir = resolved
		if contains(work, resolved) || contains(resolved, work) || contains(state, resolved) || contains(resolved, state) {
			return nil, fmt.Errorf("%w: bundle directory overlaps the portable disk", api.ErrInvalid)
		}
	}
	if err = secureState(state, c.EnableExec); err != nil {
		return nil, err
	}
	if err = bindIdentity(state, c.DiskID); err != nil {
		return nil, err
	}
	root, err := os.OpenRoot(work)
	if err != nil {
		return nil, err
	}
	s := &Server{cfg: c, root: root, last: time.Now().UTC(), tokenHash: sha256.Sum256([]byte(c.Token))}
	if c.EnableDesktop {
		s.desktopGate = make(chan struct{}, 1)
		s.desktopRun = runDesktopHelper
	}
	s.cfg.Token = ""
	if c.EnableExec {
		s.jobs, err = newJobs(ctx, state, work, s.beginActivity)
		if err != nil {
			root.Close()
			return nil, err
		}
	}
	if c.SkillDir != "" {
		s.bundles, err = openBundleStore(c.SkillDir, c.EnableExec)
		if err != nil {
			if s.jobs != nil {
				s.jobs.Close()
			}
			root.Close()
			return nil, err
		}
		if s.jobs != nil {
			s.jobs.bundles = s.bundles
		}
	}
	s.sessions, err = newSessionWorkspace(work, state, c.EnableExec)
	if err != nil {
		if s.jobs != nil {
			s.jobs.Close()
		}
		root.Close()
		return nil, err
	}
	if c.BrowserURL != "" {
		s.traces, err = privateTraceJournal(c)
		if err == nil {
			for _, entry := range s.sessions.entries {
				if entry.Purged {
					if err = s.traces.Purge(entry.ID); err != nil {
						break
					}
				}
			}
		}
		if err != nil {
			if s.jobs != nil {
				s.jobs.Close()
			}
			_ = s.sessions.close()
			_ = root.Close()
			return nil, err
		}
	}
	if s.jobs != nil {
		s.jobs.sessions = s.sessions
		if c.BrowserURL != "" {
			s.jobs.replay = s.replayWorkflow
			s.jobs.allowLoopbackWorkflow = c.AllowLoopbackWorkflow
		}
	}
	protocols := new(http.Protocols)
	protocols.SetHTTP1(true) // WebSocket upgrade on a private instance transport
	protocols.SetUnencryptedHTTP2(true)
	s.http = &http.Server{Handler: s.Handler(), Protocols: protocols, ReadHeaderTimeout: 10 * time.Second, IdleTimeout: 2 * time.Minute, MaxHeaderBytes: 16 << 10}
	return s, nil
}

func bindIdentity(dir, id string) error {
	p := filepath.Join(dir, "instance")
	read := func() error {
		b, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		if string(b) != id {
			return api.ErrConflict
		}
		return nil
	}
	if err := read(); !errors.Is(err, os.ErrNotExist) {
		return err
	}
	f, err := os.CreateTemp(dir, ".identity-")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if _, err = f.WriteString(id); err == nil {
		err = f.Sync()
	}
	cerr := f.Close()
	if err != nil {
		return err
	}
	if cerr != nil {
		return cerr
	}
	if err = os.Link(f.Name(), p); errors.Is(err, os.ErrExist) {
		return read()
	} else if err != nil {
		return err
	}
	return syncDirectory(dir)
}

func (s *Server) Handler() http.Handler {
	return telemetry.Middleware("guestd.rpc", http.HandlerFunc(s.handle))
}

// Serve is used by an embedded guest whose lifetime is managed by Close.
func (s *Server) Serve(l net.Listener) error { return s.http.Serve(l) }

// ServeContext runs the standalone guest daemon with HTTP admission and drain.
func (s *Server) ServeContext(ctx context.Context, l net.Listener) error {
	return lifecycle.Serve(ctx, s.http, l, lifecycle.Options{DefaultProbes: true})
}
func (s *Server) Close() error {
	s.closeOnce.Do(func() {
		s.closeErr = s.http.Close()
		if s.jobs != nil {
			s.jobs.Close()
		}
		s.closeErr = errors.Join(s.closeErr, s.sessions.close(), s.root.Close())
	})
	return s.closeErr
}
func (s *Server) beginActivity() func() {
	s.mu.Lock()
	s.active++
	s.last = time.Now().UTC()
	s.mu.Unlock()
	return func() { s.mu.Lock(); s.active--; s.last = time.Now().UTC(); s.mu.Unlock() }
}
func (s *Server) activity() Activity {
	s.mu.Lock()
	a := Activity{LastActivity: s.last, Active: s.active}
	s.mu.Unlock()
	a.MemoryBytes, a.CPUUsec = resourceUsage()
	return a
}
func (s *Server) handle(w http.ResponseWriter, r *http.Request) {
	token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	sum := sha256.Sum256([]byte(token))
	if !ok || subtle.ConstantTimeCompare(sum[:], s.tokenHash[:]) != 1 || r.Header.Get("X-Lamp-Instance") != s.cfg.InstanceID {
		w.WriteHeader(http.StatusForbidden)
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	if r.Method == http.MethodGet && r.URL.Path == "/v1/archive" {
		s.lifecycleMu.Lock()
		defer s.lifecycleMu.Unlock()
		s.mu.Lock()
		ready := s.frozen
		s.mu.Unlock()
		if !ready {
			writeError(w, api.ErrConflict)
			return
		}
		s.exportFrozen(w, r)
		return
	}
	if r.Method == "POST" && (r.URL.Path == "/v1/quiesce" || r.URL.Path == "/v1/thaw") {
		s.lifecycleMu.Lock()
		defer s.lifecycleMu.Unlock()
		freeze := r.URL.Path == "/v1/quiesce"
		s.mu.Lock()
		if freeze == s.frozen {
			s.mu.Unlock()
			w.WriteHeader(204)
			return
		}
		if freeze && (s.admitted != 0 || s.active != 0) {
			s.mu.Unlock()
			writeError(w, api.ErrConflict)
			return
		}
		s.frozen = true
		s.mu.Unlock()
		err := s.freezeFS(freeze)
		s.mu.Lock()
		if err == nil {
			s.frozen = freeze
		} else {
			s.frozen = !freeze
		}
		s.mu.Unlock()
		if err != nil {
			writeError(w, err)
			return
		}
		w.WriteHeader(204)
		return
	}
	if r.URL.Path == workspaceSnapshotPath && r.Method == http.MethodPost {
		s.workspaceSnapshot(w, r)
		return
	}
	if r.URL.Path != "/v1/activity" && r.URL.Path != "/v1/health" {
		s.mu.Lock()
		if s.frozen {
			s.mu.Unlock()
			writeError(w, api.ErrConflict)
			return
		}
		s.admitted++
		s.mu.Unlock()
		defer func() { s.mu.Lock(); s.admitted--; s.mu.Unlock() }()
	}
	switch r.Method + " " + r.URL.Path {
	case "GET /v1/health":
		writeJSON(w, map[string]bool{"ready": true})
	case "GET /v1/activity":
		writeJSON(w, s.activity())
	case "POST /v1/activity/ui":
		done := s.beginActivity()
		done()
		w.WriteHeader(http.StatusNoContent)
	case "GET /v1/files", "PUT /v1/files":
		s.files(w, r)
	case "PUT /v1/workspace/session", "DELETE /v1/workspace/session":
		s.workspaceSession(w, r)
	case "GET /v1/stat":
		s.stat(w, r)
	case "HEAD /v1/skills/bundle", "PUT /v1/skills/bundle":
		s.handleBundle(w, r)
	case "GET /v1/browser/health", "GET /v1/browser/screenshot", "GET /v1/browser/cdp", "POST /v1/browser/cdp":
		s.browser(w, r)
	case "POST /v1/browser/action":
		s.browser(w, r)
	case "POST /v1/browser/trace":
		s.getBrowserTrace(w, r)
	case "POST /v1/desktop/view", "POST /v1/desktop/control":
		s.desktop(w, r)
	case "POST /v1/desktop/gui":
		s.desktopGUI(w, r)
	case "POST /v1/preview/stream", "GET /v1/preview/ports":
		s.preview(w, r)
	case "POST /v1/jobs", "POST /v1/jobs/cancel", "GET /v1/jobs", "GET /v1/jobs/stream":
		s.handleJobs(w, r)
	default:
		w.WriteHeader(http.StatusNotFound)
	}
}
func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}
func writeError(w http.ResponseWriter, err error) {
	code := http.StatusInternalServerError
	switch {
	case errors.Is(err, api.ErrInvalid):
		code = 400
	case errors.Is(err, api.ErrForbidden), errors.Is(err, os.ErrPermission):
		code = 403
	case errors.Is(err, os.ErrNotExist):
		code = 404
	case errors.Is(err, api.ErrConflict):
		code = 409
	case errors.Is(err, context.DeadlineExceeded):
		code = 504
	case errors.Is(err, context.Canceled):
		code = 408
	case errors.Is(err, errQuota):
		code = 413
	case errors.Is(err, ErrJobCapacity):
		code = http.StatusTooManyRequests
	}
	http.Error(w, http.StatusText(code), code)
}
func (s *Server) handleJobs(w http.ResponseWriter, r *http.Request) {
	if s.jobs == nil {
		w.WriteHeader(http.StatusNotImplemented)
		return
	}
	id := r.URL.Query().Get("id")
	switch {
	case r.URL.Path == "/v1/jobs/cancel":
		var q CancelJobRequest
		d := json.NewDecoder(http.MaxBytesReader(w, r.Body, 512))
		d.DisallowUnknownFields()
		if d.Decode(&q) != nil || d.Decode(&struct{}{}) != io.EOF {
			writeError(w, api.ErrInvalid)
			return
		}
		job, err := s.jobs.Cancel(r.Context(), q)
		if err != nil {
			writeError(w, err)
			return
		}
		writeJSON(w, job)
	case r.Method == http.MethodPost:
		var q ExecRequest
		// A guest job accepts 2 MiB stdin (base64 on the wire) and
		// bounded argv which may expand to six bytes per JSON escape.
		d := json.NewDecoder(http.MaxBytesReader(w, r.Body, 10<<20))
		d.DisallowUnknownFields()
		if d.Decode(&q) != nil || d.Decode(&struct{}{}) != io.EOF {
			writeError(w, api.ErrInvalid)
			return
		}
		job, err := s.jobs.Start(r.Context(), q)
		if err != nil {
			writeError(w, err)
			return
		}
		writeJSON(w, job)
	case r.URL.Path == "/v1/jobs":
		job, err := s.jobs.Get(id)
		if err != nil {
			writeError(w, err)
			return
		}
		writeJSON(w, job)
	default:
		after := int64(0)
		if val := r.URL.Query().Get("after"); val != "" {
			var err error
			after, err = strconv.ParseInt(val, 10, 64)
			if err != nil || after < 0 {
				writeError(w, api.ErrInvalid)
				return
			}
		}
		w.Header().Set("Content-Type", "application/x-ndjson")
		w.Header().Set("Trailer", "X-Lamp-Stream-Complete")
		enc := json.NewEncoder(w)
		controller := http.NewResponseController(w)
		sent := false
		err := s.jobs.streamReady(r.Context(), id, after, func() error {
			sent = true
			return controller.Flush()
		}, func(e Event) error {
			if err := enc.Encode(e); err != nil {
				return err
			}
			return controller.Flush()
		})
		if err != nil && !sent {
			writeError(w, err)
		} else if err == nil {
			w.Header().Set("X-Lamp-Stream-Complete", "1")
		}
	}
}

func resourceUsage() (int64, int64) {
	var memory, cpu int64 = -1, -1
	if b, err := os.ReadFile("/sys/fs/cgroup/memory.current"); err == nil {
		if v, e := strconv.ParseInt(strings.TrimSpace(string(b)), 10, 64); e == nil {
			memory = v
		}
	}
	if b, err := os.ReadFile("/sys/fs/cgroup/cpu.stat"); err == nil {
		for _, line := range strings.Split(string(b), "\n") {
			if _, e := fmt.Sscanf(line, "usage_usec %d", &cpu); e == nil {
				break
			}
		}
	}
	return memory, cpu
}
