package guestd

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"sync"
	"time"

	"github.com/coder/websocket"
)

const browserSessionHeader = "X-Lamp-Browser-Session"
const maxSessionTabs = 128

type browserTarget struct {
	Type, ID, WebSocketDebuggerURL string
}

type browserTabs struct {
	mu        sync.Mutex
	bySession map[string]browserTarget
	locks     map[string]*tabLock
	grounding map[string]browserGrounding
	capture   chan struct{}
}

type tabLock struct {
	held chan struct{}
	refs int
}

// An interactive action and a replay must never interleave on the same tab.
// Waiters are cancellable, and unrelated sessions share no execution lock.
func (b *browserTabs) lock(ctx context.Context, session string) (func(), error) {
	if !validSessionID(session) {
		return nil, errBrowser
	}
	b.mu.Lock()
	l := b.locks[session]
	if l == nil {
		if len(b.locks) >= maxSessionTabs {
			b.mu.Unlock()
			return nil, ErrJobCapacity
		}
		if b.locks == nil {
			b.locks = make(map[string]*tabLock)
		}
		l = &tabLock{held: make(chan struct{}, 1)}
		b.locks[session] = l
	}
	l.refs++
	b.mu.Unlock()
	drop := func() {
		b.mu.Lock()
		l.refs--
		if l.refs == 0 {
			delete(b.locks, session)
		}
		b.mu.Unlock()
	}
	select {
	case <-ctx.Done():
		drop()
		return nil, ctx.Err()
	case l.held <- struct{}{}:
		return sync.OnceFunc(func() { <-l.held; drop() }), nil
	}
}

// Viewport capture shares one browser window across tabs; serialize tab
// activation and capture so concurrent tabs do not occlude one another.
func (b *browserTabs) lockCapture(ctx context.Context) (func(), error) {
	b.mu.Lock()
	if b.capture == nil {
		b.capture = make(chan struct{}, 1)
	}
	ch := b.capture
	b.mu.Unlock()
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case ch <- struct{}{}:
		return sync.OnceFunc(func() { <-ch }), nil
	}
}

// Discovery traffic stays on the configured loopback origin, even if Chromium
// advertises an unexpected address. The caller never supplies a target ID.
func targetRequest(ctx context.Context, method string, endpoint *url.URL, result any) error {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, method, endpoint.String(), nil)
	if err != nil {
		return errBrowser
	}
	resp, err := localBrowserHTTP.Do(req)
	if err != nil {
		return errBrowser
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return errBrowser
	}
	if result == nil {
		return nil
	}
	const limit = 1 << 20
	body, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	if err != nil || len(body) > limit || json.Unmarshal(body, result) != nil {
		return errBrowser
	}
	return nil
}

func (t browserTarget) valid(base *url.URL) bool {
	ws := base.JoinPath("devtools/page", t.ID)
	ws.Scheme = "ws"
	return t.Type == "page" && browserID.MatchString(t.ID) && ws.String() == t.WebSocketDebuggerURL
}

func (t browserTarget) dial(ctx context.Context) (*websocket.Conn, error) {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	conn, _, err := websocket.Dial(ctx, t.WebSocketDebuggerURL, &websocket.DialOptions{HTTPClient: localBrowserHTTP})
	if err != nil {
		return nil, errBrowser
	}
	conn.SetReadLimit(browserReplyLimit)
	return conn, nil
}

func listBrowserPages(ctx context.Context, base *url.URL) ([]browserTarget, error) {
	var targets []browserTarget
	if err := targetRequest(ctx, http.MethodGet, base.JoinPath("json/list"), &targets); err != nil {
		return nil, err
	}
	pages := targets[:0]
	for _, t := range targets {
		if t.valid(base) {
			pages = append(pages, t)
		}
	}
	return pages, nil
}

// A health probe may connect to any page. It sends no commands.
func dialBrowserPage(ctx context.Context, raw string) (*websocket.Conn, error) {
	base, err := browserOrigin(raw)
	if err != nil {
		return nil, err
	}
	pages, err := listBrowserPages(ctx, base)
	if err != nil || len(pages) == 0 {
		return nil, errBrowser
	}
	return pages[0].dial(ctx)
}

func (b *browserTabs) dial(ctx context.Context, raw, session string) (*websocket.Conn, error) {
	base, err := browserOrigin(raw)
	if err != nil {
		return nil, err
	}
	b.mu.Lock()
	cached, ok := b.bySession[session]
	b.mu.Unlock()
	if ok {
		if c, err := cached.dial(ctx); err == nil {
			return c, nil
		}
	}
	target, err := b.resolve(ctx, base, session, cached.ID)
	if err != nil {
		return nil, err
	}
	return target.dial(ctx)
}

func (b *browserTabs) resolve(ctx context.Context, base *url.URL, session, failedID string) (browserTarget, error) {
	if !validSessionID(session) {
		return browserTarget{}, errBrowser
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if assigned, ok := b.bySession[session]; ok && assigned.ID != failedID {
		// A concurrent caller already assigned or replaced this tab.
		return assigned, nil
	}
	// Called only on first use, tab closure, or browser restart. Prune stale
	// IDs and serialize target allocation while established tabs keep working.
	pages, err := listBrowserPages(ctx, base)
	if err != nil {
		return browserTarget{}, err
	}
	live := make(map[string]bool, len(pages))
	for _, page := range pages {
		live[page.ID] = true
	}
	for id, target := range b.bySession {
		if !live[target.ID] {
			delete(b.bySession, id)
			delete(b.grounding, id)
		}
	}
	if target, ok := b.bySession[session]; ok {
		return target, nil
	}
	if len(b.bySession) >= maxSessionTabs {
		return browserTarget{}, ErrJobCapacity
	}
	if b.bySession == nil {
		b.bySession = make(map[string]browserTarget)
	}
	var target browserTarget
	endpoint := base.JoinPath("json/new")
	endpoint.RawQuery = "about:blank"
	err = targetRequest(ctx, http.MethodPut, endpoint, &target)
	if err != nil || !target.valid(base) {
		return browserTarget{}, errBrowser
	}
	for _, page := range pages {
		if page.ID == target.ID {
			return browserTarget{}, errBrowser
		}
	}
	b.bySession[session] = target
	return target, nil
}

func (b *browserTabs) closeSession(ctx context.Context, raw, session string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	target, ok := b.bySession[session]
	if !ok {
		return
	}
	base, err := browserOrigin(raw)
	if err == nil && target.valid(base) {
		// Keep the binding if closing its live page failed.
		if targetRequest(ctx, http.MethodGet, base.JoinPath("json/close", target.ID), nil) == nil {
			delete(b.bySession, session)
			delete(b.grounding, session)
		}
	}
}
