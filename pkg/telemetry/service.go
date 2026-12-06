package telemetry

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"
)

// StartService owns one process's SDK and optional metrics and profiling listeners.
// Defer the returned function before opening workers so they drain first.
func StartService(ctx context.Context, name string, cfg Config) (func(), error) {
	p, err := Init(ctx, name, cfg)
	if err != nil {
		return nil, fmt.Errorf("initialize telemetry: %w", err)
	}
	var metricsServer *http.Server
	var stopAudit func()
	var stopAdmin func()
	stop := sync.OnceFunc(func() {
		if stopAudit != nil {
			defer stopAudit()
		}
		// The process context has usually been canceled by SIGTERM.
		if stopAdmin != nil {
			stopAdmin()
		}
		if metricsServer != nil {
			drain, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			if err := metricsServer.Shutdown(drain); err != nil {
				_ = metricsServer.Close()
			}
			cancel()
		}
		flush, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := p.Shutdown(flush); err != nil {
			slog.Warn("telemetry shutdown incomplete", "service", name)
		}
	})
	stopAudit, err = StartAudit(name)
	if err != nil {
		stop()
		return nil, err
	}
	if addr := os.Getenv("LAMP_METRICS_LISTEN"); addr != "" && Enabled() {
		var lc net.ListenConfig
		ln, err := lc.Listen(ctx, "tcp", addr)
		if err != nil {
			stop()
			return nil, fmt.Errorf("listen for metrics: %w", err)
		}
		mux := http.NewServeMux()
		mux.Handle("GET /metrics", MetricsHandler())
		metricsServer = &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second, WriteTimeout: 15 * time.Second, IdleTimeout: 30 * time.Second, MaxHeaderBytes: 16 << 10}
		go func() {
			if err := metricsServer.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
				slog.Error("metrics listener stopped", "service", name)
			}
		}()
	}
	stopAdmin, err = startAdmin(ctx, cfg)
	if err != nil {
		stop()
		return nil, err
	}
	return stop, nil
}

// WithLocalMetrics provides the development scrape endpoint on a health port.
// Public or reverse-proxied requests must never see per-Agent metrics. Remote
// scrapers use a separately bound and network-restricted LAMP_METRICS_LISTEN.
func WithLocalMetrics(next http.Handler) http.Handler {
	if !Enabled() || os.Getenv("LAMP_METRICS_LISTEN") != "" {
		return next
	}
	metrics := MetricsHandler()
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/metrics" && (r.Method == http.MethodGet || r.Method == http.MethodHead) && directLoopback(r) {
			metrics.ServeHTTP(w, r)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func directLoopback(r *http.Request) bool {
	peer, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil || !net.ParseIP(peer).IsLoopback() {
		return false
	}
	host := r.URL.Hostname()
	if host == "" {
		host = r.Host
		if h, _, err := net.SplitHostPort(host); err == nil {
			host = h
		}
	}
	if !strings.EqualFold(host, "localhost") && !net.ParseIP(host).IsLoopback() {
		return false
	}
	for key := range r.Header {
		if strings.EqualFold(key, "Forwarded") || strings.HasPrefix(strings.ToLower(key), "x-forwarded-") || strings.EqualFold(key, "X-Real-IP") {
			return false
		}
	}
	return true
}
