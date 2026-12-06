package preview

import (
	"bufio"
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

type upgradedSocket struct {
	http.ResponseWriter
	conn net.Conn
}

func (u upgradedSocket) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	return u.conn, bufio.NewReadWriter(bufio.NewReader(u.conn), bufio.NewWriter(u.conn)), nil
}

func TestRelayJoinsBothDirectionsOnCancellation(t *testing.T) {
	browser, front := net.Pipe()
	guest, up := net.Pipe()
	defer browser.Close()
	defer guest.Close()
	deadline := time.Now().Add(5 * time.Second)
	_ = browser.SetDeadline(deadline)
	_ = guest.SetDeadline(deadline)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		relay(ctx, upgradedSocket{httptest.NewRecorder(), front}, up, http.Header{"Upgrade": {"websocket"}})
	}()
	reader := bufio.NewReader(browser)
	for {
		line, err := reader.ReadString('\n')
		if err != nil {
			t.Fatal(err)
		}
		if line == "\r\n" {
			break
		}
	}
	for _, direction := range []struct {
		writer io.Writer
		reader io.Reader
	}{{browser, guest}, {guest, reader}} {
		if _, err := direction.writer.Write([]byte("test")); err != nil {
			t.Fatal(err)
		}
		p := make([]byte, 4)
		if _, err := io.ReadFull(direction.reader, p); err != nil || string(p) != "test" {
			t.Fatal("tunnel relay", string(p), err)
		}
	}
	cancel()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("relay kept blocked copies alive")
	}
}
