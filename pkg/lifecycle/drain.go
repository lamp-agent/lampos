// Package lifecycle coordinates process startup, HTTP admission and shutdown.
package lifecycle

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net"
	"net/http"
	"os"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/lamp-agent/lampos/api/faultwire"
	"github.com/lamp-agent/lampos/api/sse"
)

var ErrDraining = sse.ErrDraining

// ConfigureMemory changes the Go runtime's soft limit only when explicitly set.
// Preserve a native GOMEMLIMIT set by the deployment in all other cases.
func ConfigureMemory() error {
	raw, set := os.LookupEnv("LAMP_GOMEMLIMIT_MB")
	if !set {
		return nil
	}
	mb, err := strconv.ParseUint(raw, 10, 43)
	if err != nil || mb == 0 {
		return errors.New("LAMP_GOMEMLIMIT_MB must be a positive integer fitting int64 bytes")
	}
	debug.SetMemoryLimit(int64(mb) << 20)
	return nil
}

// MustConfigureMemory runs before a command starts background work.
func MustConfigureMemory() {
	if err := ConfigureMemory(); err != nil {
		slog.Error("invalid memory limit", "error", err)
		os.Exit(2)
	}
}

func Window(config time.Duration, getenv func(string) string) (time.Duration, error) {
	if config == 0 {
		config = time.Second
	}
	if raw := getenv("LAMP_DRAIN_WINDOW"); raw != "" {
		d, err := time.ParseDuration(raw)
		if err != nil || d <= 0 {
			return 0, errors.New("LAMP_DRAIN_WINDOW must be a positive duration")
		}
		config = d
	}
	if config <= 0 {
		return 0, errors.New("drain_window must be positive")
	}
	return config, nil
}

type Options struct {
	Window time.Duration
	TLS    bool
	// DefaultProbes is for services without their own dependency-aware probes.
	DefaultProbes bool
	// StopAdmission stops background claims after HTTP admission has closed.
	// The callback returns immediately so existing work can finish in Drain.
	StopAdmission func()
	// Drain runs concurrently with stream cancellation. Its owner bounds any
	// step-level grace period independently from the reconnect window.
	Drain func(context.Context) error
}

// Keep a fixed number of batches even when millions of streams are active.
// No per-request goroutine, ticker or timer is needed for drain scheduling.
const batches = 128

type request struct {
	cancel context.CancelCauseFunc
	limit  sse.DeadlineLimit
}
type gate struct {
	sync.Mutex
	draining bool
	active   [batches]map[*request]struct{}
	n        int
	empty    chan struct{}
}

// trackLocked and finish share one accounting path for HTTP requests and raw tunnels.
func (g *gate) trackLocked(parent context.Context) (context.Context, *request, int) {
	ctx, cancel := context.WithCancelCause(parent)
	req := &request{cancel: cancel}
	group := rand.IntN(batches)
	if g.active[group] == nil {
		g.active[group] = make(map[*request]struct{})
	}
	g.active[group][req] = struct{}{}
	g.n++
	return ctx, req, group
}

func (g *gate) finish(group int, req *request) {
	req.cancel(nil)
	g.Lock()
	defer g.Unlock()
	if !g.draining {
		delete(g.active[group], req)
	}
	g.n--
	if g.draining && g.n == 0 {
		close(g.empty)
	}
}

func (g *gate) wrap(signal context.Context, next http.Handler, defaults bool) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Absolute-form requests on an egress proxy address a remote service.
		probe := !r.URL.IsAbs() && (r.Method == http.MethodGet || r.Method == http.MethodHead)
		g.Lock()
		if g.draining || signal.Err() != nil {
			g.Unlock()
			// A request may already be on the wire when idle connections
			// retire. Do not let the caller pool this draining HTTP/1 peer.
			if r.ProtoMajor == 1 {
				w.Header().Set("Connection", "close")
			}
			if probe && r.URL.Path == "/healthz" {
				w.WriteHeader(http.StatusOK)
				return
			}
			faultwire.WriteDraining(w)
			return
		}
		if defaults && probe && (r.URL.Path == "/healthz" || r.URL.Path == "/readyz") {
			g.Unlock()
			w.WriteHeader(http.StatusOK)
			return
		}
		ctx, req, group := g.trackLocked(r.Context())
		g.Unlock()
		defer g.finish(group, req)
		next.ServeHTTP(w, r.WithContext(req.limit.Bind(ctx)))
		// Only the original writer goroutine emits the control frame, after the
		// stream producer has stopped. Do not allocate an event ID or advance a cursor.
		if context.Cause(ctx) != ErrDraining {
			return
		}
		media, _, _ := strings.Cut(w.Header().Get("Content-Type"), ";")
		if w.Header().Get("Content-Encoding") == "" && strings.EqualFold(strings.TrimSpace(media), "text/event-stream") {
			rc := http.NewResponseController(w)
			until := req.limit.Clamp(time.Now().Add(250 * time.Millisecond))
			if !time.Now().Before(until) || rc.SetWriteDeadline(until) != nil {
				return
			}
			if _, err := fmt.Fprintf(w, "retry: %d\n: lamp draining\n\n", 250+rand.IntN(1751)); err == nil {
				_ = rc.Flush()
			}
		}
	})
}

func (g *gate) begin(window time.Duration, stopAdmission func()) <-chan struct{} {
	g.Lock()
	g.draining = true
	if g.n == 0 {
		close(g.empty)
	}
	// No handler can modify the maps once draining starts.
	pending := g.active
	g.active = [batches]map[*request]struct{}{}
	g.Unlock()
	if stopAdmission != nil {
		stopAdmission()
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		start := time.Now()
		for i, group := range pending {
			if len(group) == 0 {
				continue
			}
			time.Sleep(time.Until(start.Add(window / batches * time.Duration(i))))
			for req := range group {
				req.cancel(ErrDraining)
			}
		}
		// Keep probes reachable for the entire load balancer propagation window.
		time.Sleep(time.Until(start.Add(window)))
	}()
	return done
}

// Serve owns server and listener until all handlers, including hijacked
// WebSockets, have returned or the final shutdown deadline has elapsed.
func Serve(ctx context.Context, server *http.Server, listener net.Listener, opts Options) error {
	defer listener.Close()
	window, err := Window(opts.Window, os.Getenv)
	if err != nil {
		return err
	}
	g := gate{empty: make(chan struct{})}
	server.Handler = g.wrap(ctx, server.Handler, opts.DefaultProbes)
	if server.BaseContext == nil {
		server.BaseContext = func(net.Listener) context.Context { return context.WithoutCancel(ctx) }
	}
	stopped := make(chan error, 1)
	go func() {
		if opts.TLS {
			stopped <- server.ServeTLS(listener, "", "")
		} else {
			stopped <- server.Serve(listener)
		}
	}()
	var serveErr error
	select {
	case <-ctx.Done():
	case serveErr = <-stopped:
		if errors.Is(serveErr, http.ErrServerClosed) {
			serveErr = nil
		}
		window = 0
	}
	finished := g.begin(window, opts.StopAdmission)
	// Removing a pod from Service endpoints only affects new connections.
	// Release idle HTTP/1 clients now, and retire in-flight connections after
	// their current response. Keep the listener and stream drain window intact.
	server.SetKeepAlivesEnabled(false)
	base := context.WithoutCancel(ctx)
	if opts.Drain != nil {
		serveErr = errors.Join(serveErr, opts.Drain(base))
	}
	<-finished
	drain, finish := context.WithTimeout(base, 10*time.Second)
	defer finish()
	if err := server.Shutdown(drain); err != nil {
		_ = server.Close()
		return errors.Join(serveErr, fmt.Errorf("drain HTTP server: %w", err))
	}
	select {
	case <-g.empty:
		return serveErr
	case <-drain.Done():
		return errors.Join(serveErr, fmt.Errorf("drain active requests: %w", drain.Err()))
	}
}
