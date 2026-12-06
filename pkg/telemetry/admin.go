package telemetry

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"runtime/pprof"
	"runtime/trace"
	"strconv"
	"strings"
	"time"
)

// Avoid net/http/pprof's init-time registration on the global DefaultServeMux.
// The profiler is reachable only through this dedicated authenticated listener.
func startAdmin(ctx context.Context, cfg Config) (func(), error) {
	address := os.Getenv("LAMP_ADMIN_LISTEN")
	if address == "" {
		address = cfg.AdminListen
	}
	if address == "" {
		return nil, nil
	}
	host, _, err := net.SplitHostPort(address)
	if err != nil || !net.ParseIP(host).IsLoopback() {
		return nil, errors.New("admin listener requires a numeric loopback address")
	}
	key := cfg.AdminTokenEnv
	if key == "" {
		key = "LAMP_ADMIN_TOKEN"
	}
	token := os.Getenv(key)
	if len(token) < 32 || strings.ContainsAny(token, " \t\r\n") {
		return nil, errors.New("admin listener requires a bearer token of at least 32 bytes")
	}
	var lc net.ListenConfig
	ln, err := lc.Listen(ctx, "tcp", address)
	if err != nil {
		return nil, fmt.Errorf("listen for admin profiling: %w", err)
	}
	serving, cancel := context.WithCancel(ctx)
	server := &http.Server{
		Handler:           adminHandler(token),
		BaseContext:       func(net.Listener) context.Context { return serving },
		ReadHeaderTimeout: 5 * time.Second, WriteTimeout: 35 * time.Second, IdleTimeout: 15 * time.Second, MaxHeaderBytes: 16 << 10,
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		if err := server.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			slog.Error("admin profiling listener stopped")
		}
	}()
	return func() {
		cancel()
		drain, finish := context.WithTimeout(context.Background(), 2*time.Second)
		defer finish()
		if err := server.Shutdown(drain); err != nil {
			_ = server.Close()
		}
		<-done
	}, nil
}

func adminHandler(token string) http.Handler {
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", adminMetrics())
	mux.HandleFunc("GET /debug/pprof/{$}", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		fmt.Fprint(w, "<title>lamp profiles</title>")
		for _, name := range []string{"allocs", "block", "goroutine", "heap", "mutex", "threadcreate", "profile", "trace"} {
			fmt.Fprintf(w, "<p><a href=%q>%s</a></p>", name, name)
		}
	})
	// Cap expensive profiles at one per process. Release on disconnect as well
	// as normal completion and service shutdown.
	busy := make(chan struct{}, 1)
	mux.HandleFunc("GET /debug/pprof/{name}", func(w http.ResponseWriter, r *http.Request) {
		select {
		case busy <- struct{}{}:
			defer func() { <-busy }()
		default:
			http.Error(w, "profile in progress", http.StatusTooManyRequests)
			return
		}
		name := r.PathValue("name")
		w.Header().Set("Content-Type", "application/octet-stream")
		switch name {
		case "profile", "trace":
			start, stop, seconds := pprof.StartCPUProfile, pprof.StopCPUProfile, 30
			if name == "trace" {
				start, stop, seconds = trace.Start, trace.Stop, 1
			}
			if raw := r.URL.Query().Get("seconds"); raw != "" {
				n, err := strconv.Atoi(raw)
				if err != nil || n < 1 || n > 30 {
					http.Error(w, "seconds must be between 1 and 30", http.StatusBadRequest)
					return
				}
				seconds = n
			}
			if err := start(w); err != nil {
				http.Error(w, "profile unavailable", http.StatusConflict)
				return
			}
			defer stop()
			timer := time.NewTimer(time.Duration(seconds) * time.Second)
			defer timer.Stop()
			select {
			case <-timer.C:
			case <-r.Context().Done():
			}
		case "allocs", "block", "goroutine", "heap", "mutex", "threadcreate":
			debug := 0
			if d := r.URL.Query().Get("debug"); d == "1" || d == "2" {
				debug, _ = strconv.Atoi(d)
				w.Header().Set("Content-Type", "text/plain; charset=utf-8")
			}
			_ = pprof.Lookup(name).WriteTo(w, debug)
		default:
			http.NotFound(w, r)
		}
	})
	want := sha256.Sum256([]byte("Bearer " + token))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		if !directLoopback(r) {
			http.NotFound(w, r)
			return
		}
		got := sha256.Sum256([]byte(r.Header.Get("Authorization")))
		if len(r.Header.Values("Authorization")) != 1 || subtle.ConstantTimeCompare(got[:], want[:]) != 1 {
			w.Header().Set("WWW-Authenticate", "Bearer")
			http.Error(w, "authentication required", http.StatusUnauthorized)
			return
		}
		mux.ServeHTTP(w, r)
	})
}
