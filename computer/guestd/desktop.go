package guestd

import (
	"context"
	"io"
	"net"
	"net/http"
	"sync"
	"time"
)

func (s *Server) desktop(w http.ResponseWriter, r *http.Request) {
	if !s.cfg.EnableDesktop || r.ProtoMajor != 2 {
		w.WriteHeader(http.StatusNotImplemented)
		return
	}
	port := "5901"
	if r.URL.Path == "/v1/desktop/control" {
		port = "5900"
	}
	s.loopbackStream(w, r, port, s.framebuffer)
}

func (s *Server) loopbackStream(w http.ResponseWriter, r *http.Request, port string, dial func(context.Context, string, string) (net.Conn, error)) {
	if r.ProtoMajor != 2 {
		w.WriteHeader(http.StatusHTTPVersionNotSupported)
		return
	}
	if dial == nil {
		d := net.Dialer{Timeout: 5 * time.Second}
		dial = d.DialContext
	}
	up, err := dial(r.Context(), "tcp4", "127.0.0.1:"+port)
	if err != nil {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	defer up.Close()
	defer s.beginActivity()()
	stop := context.AfterFunc(r.Context(), func() { up.Close() })
	defer stop()
	rc := http.NewResponseController(w)
	w.Header().Set("Content-Type", "application/octet-stream")
	w.WriteHeader(200)
	if rc.Flush() != nil {
		return
	}
	go func() {
		_, _ = io.Copy(up, r.Body)
		if tcp, ok := up.(*net.TCPConn); ok {
			_ = tcp.CloseWrite()
		}
	}()
	buf := make([]byte, 32<<10)
	for {
		n, err := up.Read(buf)
		if n > 0 {
			if _, e := w.Write(buf[:n]); e != nil {
				return
			}
			if e := rc.Flush(); e != nil {
				return
			}
		}
		if err != nil {
			return
		}
	}
}

type desktopStream struct {
	io.ReadCloser
	writer *io.PipeWriter
	cancel context.CancelFunc
	once   sync.Once
}

func (s *desktopStream) Write(b []byte) (int, error) { return s.writer.Write(b) }
func (s *desktopStream) Close() error {
	s.once.Do(func() { s.cancel(); s.writer.Close(); s.ReadCloser.Close() })
	return nil
}
func (c *Client) StreamDesktop(ctx context.Context, control bool) (io.ReadWriteCloser, error) {
	p := "/v1/desktop/view"
	if control {
		p = "/v1/desktop/control"
	}
	return c.stream(ctx, p)
}

func (c *Client) stream(ctx context.Context, p string) (io.ReadWriteCloser, error) {
	ctx, cancel := context.WithCancel(ctx)
	pr, pw := io.Pipe()
	res, err := c.do(ctx, "POST", p, pr)
	if err != nil {
		cancel()
		pr.Close()
		pw.Close()
		return nil, err
	}
	return &desktopStream{ReadCloser: res.Body, writer: pw, cancel: cancel}, nil
}
