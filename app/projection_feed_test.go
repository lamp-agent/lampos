package app

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/sse"
)

func TestSharedProjectionResumesFromNeutralCursorAfterLastReader(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	type subscription struct {
		source  string
		input   chan neutralEvent
		stopped chan struct{}
	}
	const path = "/v1/agent-api/sessions/session"
	const bearer = "Bearer personal-stream-private"
	var subscriptions, authorizations atomic.Int32
	opened := make(chan subscription, 8)
	gw := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != bearer || r.Header.Get("Last-Event-ID") != "" {
			t.Error("gateway received wrong authority or view cursor")
		}
		w.Header().Set(api.AuthorizationTTLHeader, "unbounded")
		switch r.URL.Path {
		case path:
			authorizations.Add(1)
			writeJSON(w, map[string]any{"id": "session", "agent_id": "agent", "viewer": api.SessionViewer{TenantID: "tenant", UserID: "user"}})
		case path + "/stream":
			subscriptions.Add(1)
			sub := subscription{source: r.URL.Query().Get("after_seq"), input: make(chan neutralEvent), stopped: make(chan struct{})}
			defer close(sub.stopped)
			opened <- sub
			w.Header().Set("Content-Type", "text/event-stream")
			ctrl := http.NewResponseController(w)
			if ctrl.Flush() != nil {
				return
			}
			for {
				select {
				case <-r.Context().Done():
					return
				case <-ctx.Done():
					return
				case e := <-sub.input:
					data, _ := json.Marshal(e)
					fmt.Fprintf(w, "id: %d\ndata: %s\n\n", e.Seq, data)
					if ctrl.Flush() != nil {
						return
					}
				}
			}
		default:
			http.NotFound(w, r)
		}
	}))
	defer gw.Close()
	server, err := Open(ctx, Config{GatewayURL: gw.URL, ViewDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	host := httptest.NewServer(server)
	defer host.Close()
	defer cancel()
	open := func(after int) *http.Response {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, host.URL+"/bff/v1/sessions/session/stream?limit=1", nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", bearer)
		req.Header.Set("Last-Event-ID", strconv.Itoa(after))
		res, err := host.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		if res.StatusCode != 200 {
			res.Body.Close()
			t.Fatalf("subscribe status %d", res.StatusCode)
		}
		return res
	}
	getUpstream := func(want string) subscription {
		t.Helper()
		select {
		case <-ctx.Done():
			t.Fatal("no upstream")
		case s := <-opened:
			if s.source != want {
				t.Fatalf("gateway cursor %q want %q", s.source, want)
			}
			return s
		}
		return subscription{}
	}
	send := func(s subscription, seq uint64, typ, text string) {
		t.Helper()
		data, _ := json.Marshal(map[string]string{"text": text})
		select {
		case s.input <- neutralEvent{Seq: seq, Session: "session", Run: "run", Type: typ, Data: data}:
		case <-s.stopped:
			t.Fatal("upstream ended before its final reader")
		case <-ctx.Done():
			t.Fatal("upstream stalled")
		}
	}
	read := func(sc *bufio.Scanner, n uint64, want string) {
		t.Helper()
		e := nextPresentationEvent(t, sc, n)
		if got := streamEventData(t, e).Text; got != want {
			t.Fatalf("view %d text %q, want %q", n, got, want)
		}
	}
	first := open(0)
	defer first.Body.Close()
	upstream := getUpstream("0")
	// The first neutral event advances only the source cursor.
	send(upstream, 1, "agent.unknown", "hidden")
	send(upstream, 2, "agent.message.delta", "one")
	read(bufio.NewScanner(first.Body), 1, "one")
	second := open(1)
	defer second.Body.Close()
	secondReader := bufio.NewScanner(second.Body)
	replay := open(0)
	defer replay.Body.Close()
	replayReader := bufio.NewScanner(replay.Body)
	read(replayReader, 1, "one")
	if subscriptions.Load() != 1 || authorizations.Load() != 3 {
		t.Fatalf("got %d upstreams and %d viewer checks", subscriptions.Load(), authorizations.Load())
	}
	first.Body.Close()
	send(upstream, 3, "agent.message.delta", "two")
	read(secondReader, 2, "two")
	read(replayReader, 2, "two")
	second.Body.Close()
	replay.Body.Close()
	select {
	case <-upstream.stopped:
	case <-ctx.Done():
		t.Fatal("last tab did not close its gateway subscription")
	}
	resumed := open(2)
	defer resumed.Body.Close()
	next := getUpstream("3")
	send(next, 4, "agent.message.delta", "three")
	read(bufio.NewScanner(resumed.Body), 3, "three")
	if subscriptions.Load() != 2 {
		t.Fatalf("unexpected gateway opens: %d", subscriptions.Load())
	}
}

func TestProjectionReplayWakesLocalReadersOnEachReplica(t *testing.T) {
	ctx := t.Context()
	j, err := openJournal(ctx, t.TempDir(), "")
	if err != nil {
		t.Fatal(err)
	}
	defer j.close()
	o := principal{viewer: api.SessionViewer{TenantID: "tenant", UserID: "owner"}, session: "s"}
	life := sse.NewLifetime(ctx, time.Time{})
	defer life.Close()
	const frame = "id: 1\ndata: " + `{"seq_no":1,"type":"agent.message.delta","session_id":"s","run_id":"r","data":{"text":"hello"}}` + "\n\n"

	// Share the durable view but give each replica its own browser watch.
	// The second ingestion is a duplicate and must still wake local readers.
	for i := range 2 {
		a := &Server{store: j, watches: make(map[string]*watch)}
		defer a.watch(o.key())()
		wake := a.signal(o.key())
		if err := a.ingest(life, o, strings.NewReader(frame)); err != nil {
			t.Fatal(err)
		}
		select {
		case <-wake:
		default:
			t.Fatalf("replica %d left its readers waiting for the polling fallback", i)
		}
		p, cp, err := j.read(ctx, o.key(), 0, 2)
		if err != nil || len(p.Events) != 1 || cp.Source != 1 || cp.Head != 1 {
			t.Fatalf("replica %d got page %+v and checkpoint %+v, err %v", i, p, cp, err)
		}
	}
}

func TestProjectionFeedGrantIsolationAndCanceledOpener(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	handshake := make(chan struct{})
	var calls atomic.Int32
	gw := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		select {
		case <-handshake:
		case <-r.Context().Done():
			return
		case <-ctx.Done():
			return
		}
		w.Header().Set(api.AuthorizationTTLHeader, "unbounded")
		w.Header().Set("Content-Type", "text/event-stream")
		_ = http.NewResponseController(w).Flush()
		select {
		case <-r.Context().Done():
		case <-ctx.Done():
		}
	}))
	defer gw.Close()
	server, err := Open(ctx, Config{GatewayURL: gw.URL, ViewDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	until := time.Now().Add(time.Hour).Truncate(time.Second).Add(130 * time.Millisecond)
	o := principal{viewer: api.SessionViewer{TenantID: "app.x", UserID: "room", AppID: "x", ActorID: "alex", ActorType: "HUMAN"}, session: "s", agent: "agent", auth: "Bearer very-private-grant", expires: until}
	if grant, bound := o.streamGrant(); bound.After(until) || until.Sub(bound) >= 100*time.Millisecond || strings.Contains(fmt.Sprint(grant), o.auth) {
		t.Fatal("unsafe grant key or upper bound")
	}
	type attached struct {
		feed    *projectionFeed
		life    *sse.Lifetime
		release func()
	}
	attach := func(p principal, source uint64) attached {
		stop := server.watch(p.key())
		life := sse.NewLifetime(ctx, p.expires)
		f, leave := server.joinProjection(life, p, source)
		return attached{f, life, func() { life.Close(); leave(); stop() }}
	}
	opener := attach(o, 17)
	siblingGrant := o
	siblingGrant.expires = until.Add(10 * time.Millisecond)
	sibling := attach(siblingGrant, 18)
	defer sibling.release()
	opener.release()
	if opener.feed != sibling.feed || !sibling.feed.life.Active() {
		t.Fatal("concurrent equivalent handshake lost its second reader")
	}
	// All of these changes require a new gateway admission.
	for _, change := range []func(*principal){
		func(p *principal) { p.viewer.ActorID = "blair" },
		func(p *principal) { p.viewer.ActorType = "AGENT" },
		func(p *principal) { p.viewer.TenantID = "different" },
		func(p *principal) { p.viewer.UserID = "new-room" },
		func(p *principal) { p.viewer.AppID = "y" },
		func(p *principal) { p.agent = "other-agent" },
		func(p *principal) { p.session = "other-session" },
		func(p *principal) { p.auth = "Bearer different" },
		func(p *principal) { p.expires = until.Add(-time.Minute) },
		func(p *principal) { p.expires = time.Time{} },
	} {
		changed := o
		change(&changed)
		different := attach(changed, 17)
		defer different.release()
		if different.feed == sibling.feed {
			t.Fatal("non-equivalent authorization shared a gateway subscription")
		}
	}
	other := attach(o, 16)
	defer other.release()
	if other.feed == sibling.feed {
		t.Fatal("newer upstream cannot cover missing prefix")
	}
	close(handshake)
	select {
	case <-sibling.feed.ready:
	case <-ctx.Done():
		t.Fatal("surviving handshake stalled")
	}
	if sibling.feed.status != http.StatusOK || calls.Load() == 0 {
		t.Fatal("gateway handshake failed")
	}
	// A tighter authority cancels only this feed. The separate cursor admission
	// remains active, and the browser lifetime is never extended.
	shortened := time.Now().Add(200 * time.Millisecond)
	server.tightenProjection(sibling.feed, shortened)
	server.tightenProjection(sibling.feed, until)
	if sibling.life.Deadline().After(shortened) || sibling.feed.life.Deadline().After(shortened) || !other.feed.life.Deadline().After(shortened) {
		t.Fatal("reauthorization did not isolate lifetimes")
	}
	server.tightenProjection(sibling.feed, time.Now())
	if sibling.life.Active() || sibling.feed.life.Active() || !other.feed.life.Active() {
		t.Fatal("revocation escaped its feed or retained a reader")
	}
}

func TestSharedProjectionRechecksBothBusinessReadersBeforeDelivery(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
	defer cancel()
	var checks, opens atomic.Int32
	start, both := make(chan struct{}), make(chan struct{})
	gw := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set(api.AuthorizationTTLHeader, "unbounded")
		if strings.HasSuffix(r.URL.Path, "/stream") {
			opens.Add(1)
			w.Header().Set("Content-Type", "text/event-stream")
			if http.NewResponseController(w).Flush() != nil {
				return
			}
			select {
			case <-start:
			case <-ctx.Done():
				return
			}
			fmt.Fprint(w, "id: 1\ndata: "+`{"seq_no":1,"type":"agent.message.delta","session_id":"s","run_id":"r","data":{"text":"must-not-display"}}`+"\n\n")
			_ = http.NewResponseController(w).Flush()
			select {
			case <-r.Context().Done():
			case <-ctx.Done():
			}
			return
		}
		switch checks.Add(1) {
		case 1, 2:
			writeJSON(w, map[string]any{"id": "s", "app_id": "shop", "agent_id": "alice",
				"viewer": api.SessionViewer{TenantID: "app.shop", UserID: "room", AppID: "shop", ActorID: "alex", ActorType: "HUMAN"}})
			return
		case 4:
			close(both)
		}
		select {
		case <-both:
			w.WriteHeader(http.StatusForbidden)
		case <-ctx.Done():
		}
	}))
	defer gw.Close()
	server, err := Open(ctx, Config{GatewayURL: gw.URL, ViewDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	host := httptest.NewServer(server)
	defer host.Close()
	defer cancel()
	var readers []*http.Response
	for range 2 {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, host.URL+"/bff/v1/sessions/s/stream", nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer room-grant")
		res, err := host.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		readers = append(readers, res)
	}
	close(start)
	for _, res := range readers {
		raw, err := io.ReadAll(res.Body)
		if err != nil || res.StatusCode != 200 || string(raw) != ": connected\n\n" {
			t.Fatalf("reader delivered bytes outside current authority: status %d bytes %d error %v", res.StatusCode, len(raw), err)
		}
	}
	if opens.Load() != 1 || checks.Load() != 4 {
		t.Fatalf("gateway opens %d viewer checks %d", opens.Load(), checks.Load())
	}
}
