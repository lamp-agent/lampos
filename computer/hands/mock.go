package hands

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"image"
	"image/png"
	"io"
	"net"
	"sync"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
)

type mockDesktop struct {
	ref   Resource
	state string
}

// Mock is an explicit fixture. It records lifecycle transitions in memory and
// acknowledges operations without interpreting user commands or scripts.
type Mock struct {
	snapshotRoot string
	eval         map[string]*mockEval
	mu           sync.Mutex
	items        map[string]mockDesktop
	dropped      int
}

func NewMock() *Mock {
	return &Mock{items: map[string]mockDesktop{}}
}

func (m *Mock) Recover(ctx context.Context, host string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for k, v := range m.items {
		if v.ref.Host != host {
			continue
		}
		if v.ref.Lane == wire.WorkerLane || v.ref.Lane == wire.EvalLane {
			delete(m.eval, k)
			delete(m.items, k)
		} else if v.state == Running {
			v.state = Stopped
			m.items[k] = v
		}
	}
	return ctx.Err()
}

func (m *Mock) Warm(ctx context.Context, r Resource) error {
	return m.EnsureDesktop(ctx, r)
}

func (m *Mock) Remove(ctx context.Context, r Resource) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if v, ok := m.items[r.ID]; ok {
		if v.ref != r || (r.Lane != wire.WorkerLane && r.Lane != wire.EvalLane) {
			return api.ErrForbidden
		}
		delete(m.items, r.ID)
		delete(m.eval, r.ID)
		m.dropped++
	}
	return ctx.Err()
}

func (m *Mock) EnsureDesktop(ctx context.Context, r Resource) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if v, ok := m.items[r.ID]; ok && v.ref != r {
		return api.ErrForbidden
	}
	m.items[r.ID] = mockDesktop{ref: r, state: Running}
	return nil
}

func (m *Mock) State(ctx context.Context, r Resource) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	v, ok := m.items[r.ID]
	if !ok {
		return Stopped, ctx.Err()
	}
	if v.ref != r {
		return "", api.ErrForbidden
	}
	return v.state, ctx.Err()
}

func (m *Mock) Transition(ctx context.Context, r Resource, a string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	v, ok := m.items[r.ID]
	if !ok {
		return ctx.Err()
	}
	if v.ref != r {
		return api.ErrForbidden
	}
	switch a {
	case "pause":
		if v.state == Running {
			v.state = Paused
		}
	case "stop":
		v.state = Stopped
	default:
		return api.ErrInvalid
	}
	m.items[r.ID] = v
	return ctx.Err()
}

func (m *Mock) RunBundle(ctx context.Context, r Resource, q wire.RunRequest, src BundleSource) (wire.Result, error) {
	if q.BrowserWorkflow {
		return wire.Result{}, BeforeDispatch(api.ErrForbidden)
	}
	if err := validateRun(&q); err != nil {
		return wire.Result{}, err
	}
	if _, err := verifiedArchive(ctx, q, src); err != nil {
		return wire.Result{}, BeforeDispatch(err)
	}
	state, err := m.State(ctx, r)
	if err != nil {
		return wire.Result{}, err
	}
	if state != Running {
		return wire.Result{}, ErrUnavailable
	}
	return wire.Result{Stdout: `{"mock":true}` + "\n"}, nil
}

func (m *Mock) Operate(ctx context.Context, r Resource, q wire.DesktopRequest) (wire.DesktopResult, error) {
	state, err := m.State(ctx, r)
	if err != nil {
		return wire.DesktopResult{}, err
	}
	if state != Running {
		return wire.DesktopResult{}, ErrUnavailable
	}
	if q.Action == "exec" || q.Action == "install" {
		return wire.DesktopResult{Result: &wire.Result{Stdout: "mock\n"}}, nil
	}
	if wire.IsDesktopGUIAction(q.Action) {
		return mockDesktopGUI(q)
	}
	if q.Action == "screenshot" {
		return wire.DesktopResult{Data: json.RawMessage(`{"mime_type":"image/png","data":"iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAIAAACQd1PeAAAADElEQVR4nGNwSOgHAAITATAtHdvvAAAAAElFTkSuQmCC"}`)}, nil
	}
	return wire.DesktopResult{Data: json.RawMessage(`{"mock":true}`)}, nil
}

func mockDesktopGUI(q wire.DesktopRequest) (wire.DesktopResult, error) {
	var out wire.DesktopResult
	if _, err := q.MarshalDesktopGUI(); err != nil {
		return out, err
	}
	const screenWidth, screenHeight = 1600, 900
	if q.Action == wire.DesktopInputAction {
		a := q.DesktopAction
		if a.X != nil && (*a.X >= screenWidth || *a.Y >= screenHeight) || a.ToX != nil && (*a.ToX >= screenWidth || *a.ToY >= screenHeight) {
			return out, api.ErrInvalid
		}
		out.Data = json.RawMessage(`{"ok":true}`)
		return out, nil
	}
	opts := q.DesktopSnapshot
	width, height := screenWidth, screenHeight
	if opts.Width > 0 && opts.Width < width {
		width, height = opts.Width, max(1, height*opts.Width/width)
	}
	if opts.Height > 0 && opts.Height < height {
		width, height = max(1, width*opts.Height/height), opts.Height
	}
	var buf bytes.Buffer
	if err := png.Encode(&buf, image.NewGray(image.Rect(0, 0, width, height))); err != nil {
		return out, err
	}
	data, err := json.Marshal(wire.DesktopSnapshotResult{MIMEType: "image/png", Data: base64.StdEncoding.EncodeToString(buf.Bytes()),
		Width: width, Height: height, ScreenWidth: screenWidth, ScreenHeight: screenHeight})
	out.Data = data
	return out, err
}

func (m *Mock) Stream(ctx context.Context, r Resource, control bool) (io.ReadWriteCloser, error) {
	state, err := m.State(ctx, r)
	if err != nil {
		return nil, err
	}
	if state != Running {
		return nil, ErrUnavailable
	}
	local, peer := net.Pipe()
	stop := context.AfterFunc(ctx, func() {
		_ = peer.Close()
	})
	go func() {
		defer stop()
		defer peer.Close()
		_, _ = io.WriteString(peer, "RFB 003.008\n")
		_, _ = io.Copy(io.Discard, peer)
	}()
	return local, nil
}
