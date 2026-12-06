// Package streamtest exercises the actual HTTP and TCP boundaries of SSE
// subscribers. Only tests import this package.
package streamtest

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"
)

const Deltas = 1000

type connKey struct{}

// Shorten, never lengthen, the handler's socket deadline for the test.
// Without a production SetWriteDeadline call a stalled client hangs the test.
type stalledWriter struct {
	http.ResponseWriter
	timeout bool
	release <-chan struct{}
	ctx     context.Context
}

func (w *stalledWriter) SetWriteDeadline(d time.Time) error {
	if !d.IsZero() {
		cap := time.Now().Add(time.Second)
		if d.After(cap) {
			d = cap
		}
	}
	return http.NewResponseController(w.ResponseWriter).SetWriteDeadline(d)
}

// Even if the transport times out early, no stalled write may return to
// its publisher before every fast reader finishes. This is a causal
// assertion about waiting, independent of wall-clock speed under -race.
func (w *stalledWriter) observe(err error) {
	if e, ok := err.(net.Error); ok && e.Timeout() {
		w.timeout = true
		select {
		case <-w.release:
		case <-w.ctx.Done():
		}
	}
}

func (w *stalledWriter) Write(p []byte) (int, error) {
	n, err := w.ResponseWriter.Write(p)
	w.observe(err)
	return n, err
}

func (w *stalledWriter) FlushError() error {
	err := http.NewResponseController(w.ResponseWriter).Flush()
	w.observe(err)
	return err
}

func Fanout(t *testing.T, h http.Handler, path, event string, after int, publish func()) {
	t.Helper()
	const fast, slow = 50, 5
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	release := make(chan struct{})
	stopped := make(chan bool, slow)
	host := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Test-Stalled") != "1" {
			h.ServeHTTP(w, r)
			return
		}
		tcp := r.Context().Value(connKey{}).(*net.TCPConn)
		if err := tcp.SetWriteBuffer(4096); err != nil {
			t.Error(err)
		}
		out := &stalledWriter{ResponseWriter: w, release: release, ctx: ctx}
		h.ServeHTTP(out, r)
		stopped <- out.timeout
	}))
	host.Config.ConnContext = func(ctx context.Context, c net.Conn) context.Context { return context.WithValue(ctx, connKey{}, c) }
	host.Start()
	defer host.Close()
	defer cancel()
	transport := &http.Transport{DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
		c, err := (&net.Dialer{}).DialContext(ctx, network, addr)
		if err == nil {
			if err = c.(*net.TCPConn).SetReadBuffer(2048); err != nil {
				_ = c.Close()
				return nil, err
			}
		}
		return c, err
	}}
	defer transport.CloseIdleConnections()
	stalled := &http.Client{Transport: transport}
	open := func(isSlow bool, cursor int) io.ReadCloser {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, host.URL+path, nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer user")
		req.Header.Set("Last-Event-ID", strconv.Itoa(cursor))
		client := host.Client()
		if isSlow {
			client = stalled
			req.Header.Set("X-Test-Stalled", "1")
		}
		res, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		if res.StatusCode != 200 || res.Header.Get("Content-Type") != "text/event-stream" {
			res.Body.Close()
			t.Fatalf("open SSE: %s", res.Status)
		}
		return res.Body
	}
	read := func(body io.ReadCloser, start int) error {
		defer body.Close()
		sc := bufio.NewScanner(body)
		next := start + 1
		var id, kind string
		for sc.Scan() {
			line := sc.Text()
			switch {
			case strings.HasPrefix(line, "id: "):
				id = line[4:]
			case strings.HasPrefix(line, "event: "):
				kind = line[7:]
			case strings.HasPrefix(line, "data: "):
				if id != strconv.Itoa(next) || kind != event || !strings.Contains(line, fmt.Sprintf("delta-%04d-", next-after)) {
					return fmt.Errorf("invalid event %s/%s, expected %s/%d", kind, id, event, next)
				}
				if next == after+Deltas {
					return nil
				}
				next++
			}
		}
		return fmt.Errorf("disconnected at %d: %v", next, sc.Err())
	}
	// Both sets complete admission before the first event. Slow sockets
	// never consume any body bytes, including while the fast clients finish.
	for range slow {
		body := open(true, after)
		defer body.Close()
	}
	results := make(chan error, fast)
	for range fast {
		body := open(false, after)
		go func() { results <- read(body, after) }()
	}
	publish()
	for range fast {
		select {
		case err := <-results:
			if err != nil {
				t.Fatal(err)
			}
		case <-ctx.Done():
			t.Fatal("fast readers blocked by stalled subscriptions")
		}
	}
	close(release)
	for range slow {
		select {
		case timedOut := <-stopped:
			if !timedOut {
				t.Fatal("stalled socket exited without write timeout")
			}
		case <-ctx.Done():
			t.Fatal("dead TCP window retained by server")
		}
	}
	last := after + Deltas - 1
	if err := read(open(false, last), last); err != nil {
		t.Fatal("resume:", err)
	}
}
