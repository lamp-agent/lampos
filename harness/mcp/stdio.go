package mcp

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"sync"
	"sync/atomic"
)

type incoming struct {
	message Message
	err     error
}

type stdio struct {
	pipe     io.ReadWriteCloser
	in       chan incoming
	done     chan struct{}
	once     sync.Once
	dead     atomic.Bool
	modern   bool
	revision atomic.Uint64
}

func (t *stdio) CatalogRevision() uint64 { return t.revision.Load() }

// NewStdio uses an already isolated peer's byte streams. Closing the stream
// must unblock pending reads and writes. No server process is started here.
func NewStdio(pipe io.ReadWriteCloser) Transport {
	t := &stdio{pipe: pipe, in: make(chan incoming), done: make(chan struct{})}
	go t.read()
	return t
}

func (t *stdio) read() {
	defer close(t.in)
	defer t.dead.Store(true)
	scanner := bufio.NewScanner(t.pipe)
	scanner.Buffer(make([]byte, 4096), MaxMessage)
	for scanner.Scan() {
		var m Message
		if err := json.Unmarshal(scanner.Bytes(), &m); err != nil || m.JSONRPC != "2.0" {
			select {
			case t.in <- incoming{err: errors.New("invalid MCP stdio frame")}:
			case <-t.done:
			}
			return
		}
		if m.Method == "notifications/tools/list_changed" && len(m.ID) == 0 {
			t.revision.Add(1)
			continue
		}
		select {
		case t.in <- incoming{message: m}:
		case <-t.done:
			return
		}
	}
	if err := scanner.Err(); err != nil {
		select {
		case t.in <- incoming{err: errors.New("MCP stdio read failed")}:
		case <-t.done:
		}
	}
}

func (t *stdio) write(ctx context.Context, m Message) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	b, err := json.Marshal(m)
	if err != nil || len(b) > MaxMessage {
		return errors.New("invalid outbound MCP frame")
	}
	b = append(b, '\n')
	result := make(chan error, 1)
	go func() {
		n, err := t.pipe.Write(b)
		if n != len(b) && err == nil {
			err = io.ErrShortWrite
		}
		result <- err
	}()
	select {
	case <-ctx.Done():
		t.Close()
		return ctx.Err()
	case <-t.done:
		return io.ErrClosedPipe
	case err := <-result:
		return err
	}
}

func (t *stdio) Exchange(ctx context.Context, req Message) (json.RawMessage, error) {
	if err := t.write(ctx, req); err != nil {
		return nil, err
	}
	if len(req.ID) == 0 {
		return nil, nil
	}
	for {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-t.done:
			return nil, io.ErrClosedPipe
		case e, ok := <-t.in:
			if !ok {
				return nil, io.ErrUnexpectedEOF
			}
			if e.err != nil {
				return nil, e.err
			}
			m := e.message
			if m.Method == "" {
				return m.Reply(req.ID)
			}
			if len(m.ID) != 0 {
				if t.modern {
					return nil, errors.New("unexpected stateless MCP server request")
				}
				if err := t.write(ctx, m.ServerReply()); err != nil {
					return nil, err
				}
			}
		}
	}
}

func (t *stdio) Close() error {
	var err error
	t.once.Do(func() {
		close(t.done)
		err = t.pipe.Close()
	})
	return err
}
