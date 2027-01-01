package lifecycle

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
)

// Hold the server's final Shutdown until we have observed the drain itself.
func drainingServer(t *testing.T, handler http.Handler) (string, <-chan struct{}, func()) {
	t.Helper()
	t.Setenv("LAMP_DRAIN_WINDOW", "30ms")
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithCancel(t.Context())
	idle := make(chan struct{}, 8)
	srv := &http.Server{Handler: handler, ConnState: func(_ net.Conn, state http.ConnState) {
		if state == http.StateIdle {
			idle <- struct{}{}
		}
	}}
	draining, finish := make(chan struct{}), make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- Serve(ctx, srv, ln, Options{Drain: func(context.Context) error {
			close(draining)
			<-finish
			return nil
		}})
	}()
	t.Cleanup(func() {
		stop()
		close(finish)
		if err := <-done; err != nil {
			t.Error(err)
		}
	})
	return ln.Addr().String(), idle, func() {
		stop()
		select {
		case <-draining:
		case <-time.After(3 * time.Second):
			t.Fatal("drain did not start")
		}
	}
}

func TestDrainRetiresIdleHTTP1BeforeShutdown(t *testing.T) {
	addr, idle, stop := drainingServer(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprint(w, "serving")
	}))
	conn, err := net.DialTimeout("tcp", addr, 3*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if err := conn.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	reader := bufio.NewReader(conn)
	for range 2 {
		_, err = fmt.Fprint(conn, "GET /v1/system/Capabilities HTTP/1.1\r\nHost: service\r\n\r\n")
		if err != nil {
			t.Fatal(err)
		}
		res, err := http.ReadResponse(reader, nil)
		if err != nil {
			t.Fatal(err)
		}
		raw, err := io.ReadAll(res.Body)
		res.Body.Close()
		if err != nil || res.Close || string(raw) != "serving" {
			t.Fatal("could not reuse the live peer", err)
		}
		select {
		case <-idle:
		case <-time.After(3 * time.Second):
			t.Fatal("connection never became idle")
		}
	}
	stop()
	if _, err := reader.ReadByte(); !errors.Is(err, io.EOF) {
		t.Fatalf("draining peer remained pooled until Shutdown: %v", err)
	}
	client := http.Client{Timeout: 3 * time.Second}
	defer client.CloseIdleConnections()
	for path, code := range map[string]int{"/healthz": 200, "/readyz": 503, "/v1/system/Capabilities": 503} {
		res, err := client.Get("http://" + addr + path)
		if err != nil {
			t.Fatal(err)
		}
		res.Body.Close()
		if res.StatusCode != code || !res.Close {
			t.Fatalf("%s returned %d, close=%t", path, res.StatusCode, res.Close)
		}
	}
}

func TestDrainFinishesAnActiveHTTP1Response(t *testing.T) {
	resume := make(chan struct{})
	addr, _, stop := drainingServer(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprint(w, "before")
		_ = http.NewResponseController(w).Flush()
		<-resume
		fmt.Fprint(w, "-after")
	}))
	finish := sync.OnceFunc(func() { close(resume) })
	t.Cleanup(finish)
	client := http.Client{Timeout: 5 * time.Second}
	defer client.CloseIdleConnections()
	res, err := client.Get("http://" + addr + "/active")
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	stop()
	finish()
	body, err := io.ReadAll(res.Body)
	if err != nil || string(body) != "before-after" {
		t.Fatalf("active response was cut short: %q, %v", body, err)
	}
}

func TestDrainingResponseConnectionHeaderFollowsHTTPVersion(t *testing.T) {
	ctx, stop := context.WithCancel(t.Context())
	stop()
	handler := (&gate{}).wrap(ctx, http.NotFoundHandler(), false)
	for major, want := range map[int]string{1: "close", 2: ""} {
		r := httptest.NewRequest(http.MethodGet, "/readyz", nil)
		r.ProtoMajor = major
		recorder := httptest.NewRecorder()
		handler.ServeHTTP(recorder, r)
		if recorder.Code != http.StatusServiceUnavailable || recorder.Header().Get("Connection") != want {
			t.Fatalf("unexpected draining response on HTTP/%d", major)
		}
	}
}
