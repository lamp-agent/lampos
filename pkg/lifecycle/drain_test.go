package lifecycle

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"runtime/debug"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api/faultwire"
	"github.com/lamp-agent/lampos/api/sse"
	"go.uber.org/goleak"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

func TestProbesAreLocalToProxyListener(t *testing.T) {
	signal, stop := context.WithCancel(t.Context())
	g := gate{}
	handler := g.wrap(signal, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusForbidden)
	}), true)
	check := func(target string, want int) {
		t.Helper()
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, httptest.NewRequest(http.MethodGet, target, nil))
		if w.Code != want {
			t.Errorf("%s returned %d, want %d", target, w.Code, want)
		}
	}
	check("/readyz", http.StatusOK)
	check("http://downstream.test/readyz", http.StatusForbidden)
	stop()
	check("/healthz", http.StatusOK)
	check("http://downstream.test/healthz", http.StatusServiceUnavailable)
}

func TestMemoryLimitAndWindow(t *testing.T) {
	previous := debug.SetMemoryLimit(-1)
	defer debug.SetMemoryLimit(previous)
	t.Setenv("LAMP_GOMEMLIMIT_MB", "512")
	if err := ConfigureMemory(); err != nil || debug.SetMemoryLimit(-1) != 512<<20 {
		t.Fatal("runtime memory limit was not installed", err)
	}
	for _, raw := range []string{"", "0", "-1", "garbage", "8796093022208"} {
		t.Setenv("LAMP_GOMEMLIMIT_MB", raw)
		if err := ConfigureMemory(); err == nil || debug.SetMemoryLimit(-1) != 512<<20 {
			t.Errorf("invalid limit %q changed live setting", raw)
		}
	}
	for _, tc := range []struct {
		config time.Duration
		env    string
		want   time.Duration
	}{
		{0, "", time.Second}, {2 * time.Second, "", 2 * time.Second}, {2 * time.Second, "15ms", 15 * time.Millisecond}, {time.Second, "-1s", 0}, {0, "0", 0}, {0, "xx", 0}, {-1, "", 0},
	} {
		got, err := Window(tc.config, func(k string) string {
			if k != "LAMP_DRAIN_WINDOW" {
				t.Fatal(k)
			}
			return tc.env
		})
		if got != tc.want || (err == nil) != (tc.want > 0) {
			t.Errorf("Window(%v,%q)=%v, %v", tc.config, tc.env, got, err)
		}
	}
}

func TestDrainProbesAdmissionAndStaggeredSSERetry(t *testing.T) {
	t.Setenv("LAMP_DRAIN_WINDOW", "350ms")
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	signal, stop := context.WithCancel(t.Context())
	defer stop()
	var admissions atomic.Int32
	const n = 16
	canceled := make(chan time.Time, n)
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		admissions.Add(1)
		if r.URL.Path != "/stream" {
			t.Error("unexpected admission")
			return
		}
		w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
		fmt.Fprint(w, "id: 1\ndata: ok\n\n")
		_ = http.NewResponseController(w).Flush()
		<-r.Context().Done()
		if context.Cause(r.Context()) != ErrDraining {
			t.Error("missing drain cause")
		}
		canceled <- time.Now()
	})}
	done := make(chan error, 1)
	entered := make(chan struct{})
	go func() {
		claimsStopped := false
		done <- Serve(signal, srv, ln, Options{DefaultProbes: true, StopAdmission: func() { claimsStopped = true }, Drain: func(ctx context.Context) error {
			if !claimsStopped {
				t.Error("worker drain started while new claims were still admitted")
			}
			close(entered)
			return ctx.Err()
		}})
	}()
	base := "http://" + ln.Addr().String()
	client := http.Client{Timeout: 5 * time.Second}
	defer client.CloseIdleConnections()
	probe := func(path string, want int) {
		t.Helper()
		res, err := client.Get(base + path)
		if err != nil {
			t.Fatal(err)
		}
		if want == http.StatusServiceUnavailable {
			var f faultwire.Envelope
			if err := json.NewDecoder(res.Body).Decode(&f); err != nil || f.Code != "draining" || f.Category != "TRANSIENT_UPSTREAM" || !f.Retryable || f.RetryAfterSeconds != 1 ||
				f.TraceID == "" || res.Header.Get("X-Lamp-Trace-Id") != f.TraceID || res.Header.Get("Retry-After") != "1" {
				t.Fatalf("invalid public drain response: %v, %v", f, err)
			}
		}
		io.Copy(io.Discard, res.Body)
		res.Body.Close()
		if res.StatusCode != want {
			t.Fatalf("%s status %d, want %d", path, res.StatusCode, want)
		}
	}
	probe("/readyz", 200)
	readers := make([]*bufio.Reader, n)
	for i := range readers {
		res, err := client.Get(base + "/stream")
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		readers[i] = bufio.NewReader(res.Body)
		if line, err := readers[i].ReadString('\n'); err != nil || line != "id: 1\n" {
			t.Fatal("initial stream", line, err)
		}
	}
	stop()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("drain did not start")
	}
	probe("/readyz", 503)
	probe("/healthz", 200)
	probe("/run", 503)
	retries := map[int]bool{}
	for _, r := range readers {
		rest, err := io.ReadAll(r)
		var retry int
		if _, scanErr := fmt.Sscanf(string(rest), "data: ok\n\nretry: %d", &retry); err != nil || scanErr != nil || retry < 250 || retry > 2000 || !strings.HasSuffix(string(rest), "\n: lamp draining\n\n") {
			t.Fatalf("bad final SSE control frame %q, %v", rest, err)
		}
		retries[retry] = true
	}
	if len(retries) < 2 || admissions.Load() != n {
		t.Fatal("missing jitter or admitted new work")
	}
	first, last := <-canceled, time.Time{}
	for range n - 1 {
		last = <-canceled
	}
	if last.Sub(first) < 10*time.Millisecond {
		t.Fatal("connections canceled simultaneously")
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestDrainCannotExtendVerifiedStreamDeadline(t *testing.T) {
	t.Setenv("LAMP_DRAIN_WINDOW", "30ms")
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	signal, stop := context.WithCancel(t.Context())
	defer stop()
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		life := sse.NewLifetime(r.Context(), time.Now().Add(time.Hour))
		defer life.Close()
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, "data: authorized\n\n")
		_ = http.NewResponseController(w).Flush()
		life.Tighten(time.Now().Add(-time.Second))
		// A later, more permissive credential must not extend the first bound.
		sse.ObserveDeadline(r.Context(), time.Now().Add(time.Hour))
		stop()
		<-r.Context().Done()
	})}
	done := make(chan error, 1)
	go func() { done <- Serve(signal, srv, ln, Options{}) }()
	client := http.Client{Timeout: 2 * time.Second}
	defer client.CloseIdleConnections()
	res, err := client.Get("http://" + ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	body, err := io.ReadAll(res.Body)
	if err != nil || string(body) != "data: authorized\n\n" {
		t.Fatalf("write after authorization expiry %q, %v", body, err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}
